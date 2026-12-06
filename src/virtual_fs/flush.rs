use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, Once, RwLock};
use std::time::{Duration, Instant, SystemTime};

use tokio::sync::mpsc;
use tracing::{debug, error, info, warn};
use xet_data::processing::XetFileInfo;

use crate::error::{Error, Result};
use crate::hub_api::{BatchOp, HubOps};
use crate::xet::XetOps;

use super::inode::{InodeKind, InodeTable};
use super::staging::StagingCoordinator;

enum FlushSignal {
    /// Flush a dirty inode.
    Dirty(u64),
    /// Wake the loop to drain pending remote deletes (no dirty inode attached).
    WakeDeletes,
    /// Close the batch being collected now (periodic flush), instead of
    /// waiting for the debounce to expire.
    Tick,
}

/// An upload batch still running after this logs an error: the mount is not
/// persisting, and writers to these files wait on their staging locks.
const UPLOAD_SLOW_AFTER: Duration = Duration::from_secs(60);
/// Bound on one `upload_files` call: above xet-core's own retry budget
/// (6 min), plus the batch size at `UPLOAD_MIN_RATE`, so a request that never
/// answers cannot stall every later flush, and a large batch still has time.
#[cfg(not(test))]
const UPLOAD_TIMEOUT: Duration = Duration::from_secs(10 * 60);
#[cfg(test)]
const UPLOAD_TIMEOUT: Duration = Duration::from_secs(2);
const UPLOAD_MIN_RATE: u64 = 1024 * 1024;

async fn upload_with_timeout(
    xet_sessions: &dyn XetOps,
    staging_paths: &[&Path],
    bytes: u64,
) -> Result<Vec<XetFileInfo>> {
    let timeout = UPLOAD_TIMEOUT + Duration::from_secs(bytes / UPLOAD_MIN_RATE);
    let upload = xet_sessions.upload_files(staging_paths);
    tokio::pin!(upload);
    let slow_after = UPLOAD_SLOW_AFTER.min(timeout);
    if let Ok(result) = tokio::time::timeout(slow_after, &mut upload).await {
        return result;
    }
    error!(
        "Batch upload of {} file(s) still running after {:?}, flushes are blocked",
        staging_paths.len(),
        slow_after
    );
    tokio::time::timeout(timeout - slow_after, upload)
        .await
        .unwrap_or_else(|_| Err(Error::Xet(format!("upload timed out after {timeout:?}"))))
}

// ── FlushManager ──────────────────────────────────────────────────────

pub(crate) struct FlushManager {
    tx: Mutex<Option<mpsc::UnboundedSender<FlushSignal>>>,
    handle: Mutex<Option<tokio::task::JoinHandle<()>>>,
    errors: Arc<Mutex<HashMap<u64, String>>>,
    /// Queued remote delete paths. Shared with flush_loop, flushed in batch cycle and shutdown.
    pending_deletes: Arc<Mutex<Vec<String>>>,
    hub_client: Arc<dyn HubOps>,
    inodes: Arc<RwLock<InodeTable>>,
    /// Ensures shutdown runs exactly once. Subsequent calls are no-ops.
    shutdown_once: Once,
}

impl FlushManager {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        xet_sessions: Arc<dyn XetOps>,
        staging: Arc<StagingCoordinator>,
        hub_client: Arc<dyn HubOps>,
        inodes: Arc<RwLock<InodeTable>>,
        runtime: &tokio::runtime::Handle,
        debounce: Duration,
        max_batch_window: Duration,
        interval: Duration,
    ) -> Self {
        let errors = Arc::new(Mutex::new(HashMap::new()));
        let pending_deletes = Arc::new(Mutex::new(Vec::new()));

        let (tx, rx) = mpsc::unbounded_channel::<FlushSignal>();
        if !interval.is_zero() {
            // Periodic flush of open dirty files (long-lived writers never
            // release()). A weak sender so this task cannot keep the channel
            // open past shutdown; it exits once the flush loop is gone.
            let weak_tx = tx.downgrade();
            let inodes = inodes.clone();
            runtime.spawn(async move {
                loop {
                    tokio::time::sleep(interval).await;
                    let Some(tx) = weak_tx.upgrade() else { return };
                    let dirty = inodes.read().expect("inodes poisoned").dirty_inos();
                    let signals = dirty.into_iter().map(FlushSignal::Dirty).chain([FlushSignal::Tick]);
                    for signal in signals {
                        if tx.send(signal).is_err() {
                            return;
                        }
                    }
                }
            });
        }
        let bg_errors = errors.clone();
        let bg_deletes = pending_deletes.clone();
        let bg_hub = hub_client.clone();
        let handle = runtime.spawn(flush_loop(
            rx,
            xet_sessions,
            staging,
            bg_hub,
            inodes.clone(),
            bg_errors,
            debounce,
            max_batch_window,
            bg_deletes,
        ));

        Self {
            tx: Mutex::new(Some(tx)),
            handle: Mutex::new(Some(handle)),
            errors,
            pending_deletes,
            hub_client,
            inodes,
            shutdown_once: Once::new(),
        }
    }

    /// Enqueue a dirty inode for flush.
    pub(crate) fn enqueue(&self, ino: u64) {
        if let Some(tx) = self.tx.lock().expect("flush_tx poisoned").as_ref()
            && tx.send(FlushSignal::Dirty(ino)).is_err()
        {
            error!("Flush channel closed, cannot enqueue ino={}", ino);
        }
    }

    pub(crate) fn check_error(&self, ino: u64) -> Option<String> {
        self.errors.lock().expect("flush_errors poisoned").remove(&ino)
    }

    // ── Remote delete queue ─────────────────────────────────────────

    /// Queue a path for batched remote deletion (flushed in next flush_loop cycle).
    pub(crate) fn enqueue_delete(&self, path: String) {
        self.pending_deletes
            .lock()
            .expect("pending_deletes poisoned")
            .push(path);
        // Wake flush_loop so it drains pending_deletes even without dirty inodes.
        if let Some(tx) = self.tx.lock().expect("flush_tx poisoned").as_ref() {
            let _ = tx.send(FlushSignal::WakeDeletes);
        }
    }

    /// Cancel a queued delete (e.g. when a new file is created at the same path).
    pub(crate) fn cancel_delete(&self, path: &str) {
        let mut q = self.pending_deletes.lock().expect("pending_deletes poisoned");
        if !q.is_empty() {
            q.retain(|p| p != path);
        }
    }

    /// Cancel all queued deletes under a directory prefix (e.g. `rm -rf dir && mv newdir dir`).
    pub(crate) fn cancel_delete_prefix(&self, prefix: &str) {
        let mut q = self.pending_deletes.lock().expect("pending_deletes poisoned");
        if !q.is_empty() {
            q.retain(|p| !p.starts_with(prefix));
        }
    }

    /// Flush all queued remote deletes in a single batch API call.
    pub(crate) async fn flush_deletes(&self) {
        flush_pending_deletes(&self.pending_deletes, &*self.hub_client, &self.inodes).await;
    }

    // ── Shutdown ────────────────────────────────────────────────────

    /// Graceful shutdown drain, **bounded by `timeout`**.
    ///
    /// On SIGTERM the sidecar drives this to persist dirty data before the
    /// process exits. The drain MUST be bounded: if the Hub/CAS upload backend
    /// is slow or hung, an unbounded wait keeps the process alive past the pod's
    /// termination grace period, the FUSE fd never closes, the kernel never
    /// tears down the connection, and any process touching the mount stays
    /// blocked in uninterruptible (`D`-state) I/O — which strands the pod
    /// (kubelet `FailedKillPod`) and leaks the node. On timeout we abandon the
    /// remaining dirty data and return so the caller can exit; losing unflushed
    /// data is strictly better than wedging the pod indefinitely.
    pub(crate) fn shutdown(&self, dirty_inos: Vec<u64>, runtime: &tokio::runtime::Handle, timeout: Duration) {
        // Run shutdown exactly once. Subsequent calls (e.g. signal handler
        // racing with destroy()) are no-ops.
        self.shutdown_once.call_once(|| {
            let dirty_count = dirty_inos.len();
            // Enqueue all remaining dirty files
            if let Some(tx) = self.tx.lock().expect("flush_tx poisoned").as_ref() {
                for ino in dirty_inos {
                    let _ = tx.send(FlushSignal::Dirty(ino));
                }
            }
            // Drop the sender to signal the flush loop to drain and exit
            self.tx.lock().expect("flush_tx poisoned").take();

            // Single deadline shared across both drain phases so total shutdown
            // time is bounded by `timeout`, not 2×`timeout`.
            let deadline = Instant::now() + timeout;

            // Take the handle then drop the guard before blocking.
            let handle = self.handle.lock().expect("flush_handle poisoned").take();
            if let Some(handle) = handle {
                let abort = handle.abort_handle();
                // Use block_in_place so this is safe even when called from within
                // the tokio runtime (e.g. NFS shutdown path).
                run_blocking(|| {
                    runtime.block_on(async {
                        match tokio::time::timeout(timeout, handle).await {
                            Ok(Ok(())) => {},
                            Ok(Err(err)) if err.is_cancelled() => {},
                            Ok(Err(err)) => error!("Flush task panicked: {}", err),
                            Err(_) => {
                                warn!(
                                    "Flush drain exceeded shutdown timeout ({:?}); abandoning ~{} dirty inode(s) so the process can exit and the FUSE connection is torn down. Unflushed data for this mount is lost.",
                                    timeout, dirty_count
                                );
                                abort.abort();
                            },
                        }
                    });
                });
            }
            // Flush remaining queued deletes within whatever time is left.
            let remaining = deadline.saturating_duration_since(Instant::now());
            run_blocking(|| {
                runtime.block_on(async {
                    if tokio::time::timeout(remaining, self.flush_deletes()).await.is_err() {
                        warn!("Remote-delete flush exceeded shutdown timeout; abandoning queued deletes.");
                    }
                });
            });
        });
    }
}

/// Run a blocking closure, using `block_in_place` when called from within the
/// Tokio runtime (e.g. NFS shutdown) and directly otherwise (e.g. FUSE destroy).
pub(super) fn run_blocking<F: FnOnce()>(f: F) {
    if tokio::runtime::Handle::try_current().is_ok() {
        tokio::task::block_in_place(f);
    } else {
        f();
    }
}

// ── Background tasks ──────────────────────────────────────────────────

#[allow(clippy::too_many_arguments)]
async fn flush_loop(
    mut rx: mpsc::UnboundedReceiver<FlushSignal>,
    xet_sessions: Arc<dyn XetOps>,
    staging: Arc<StagingCoordinator>,
    hub_client: Arc<dyn HubOps>,
    inodes: Arc<RwLock<InodeTable>>,
    flush_errors: Arc<Mutex<HashMap<u64, String>>>,
    debounce: Duration,
    max_batch_window: Duration,
    pending_deletes: Arc<Mutex<Vec<String>>>,
) {
    loop {
        // Wait for the first signal
        let first = match rx.recv().await {
            Some(FlushSignal::Tick) => continue, // nothing was dirty
            Some(sig) => sig,
            None => return, // channel closed, exit
        };

        let mut signals = vec![first];

        // Debounce: keep collecting for debounce duration after each new item,
        // but cap total wait at max_batch_window to avoid unbounded delay.
        let window_deadline = tokio::time::Instant::now() + max_batch_window;
        loop {
            let remaining = window_deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                break;
            }
            let timeout = debounce.min(remaining);
            match tokio::time::timeout(timeout, rx.recv()).await {
                Ok(Some(FlushSignal::Tick)) => break, // periodic flush: batch closes now
                Ok(Some(sig)) => signals.push(sig),
                _ => break, // timeout (debounce expired) or channel closed
            }
        }

        // Flush queued remote deletes alongside dirty writes.
        flush_pending_deletes(&pending_deletes, &*hub_client, &inodes).await;

        // Extract dirty inode IDs (WakeDeletes signals carry no inode).
        let dirty_inos: Vec<u64> = signals
            .into_iter()
            .filter_map(|sig| match sig {
                FlushSignal::Dirty(ino) => Some(ino),
                FlushSignal::WakeDeletes | FlushSignal::Tick => None,
            })
            .collect();

        if !dirty_inos.is_empty() {
            info!("Flushing batch of {} dirty file(s)", dirty_inos.len());
            flush_batch(
                dirty_inos,
                &*xet_sessions,
                &staging,
                &*hub_client,
                &inodes,
                &flush_errors,
            )
            .await;
        }
    }
}

/// Drain delete queue and send as a single batch_operations call.
/// Re-queues paths on transient failure.
///
/// Note: there is a small race window between `take()` and the Hub response where
/// `cancel_delete` cannot revoke an in-flight delete. The same race exists for dirty
/// writes (flush_batch reads inode state, then a concurrent rename can change the path).
/// In both cases the next flush cycle corrects the state: recreated files are dirty and
/// get re-uploaded, clean renames send their own batch ops. The window is bounded by a
/// single Hub round-trip (~100ms). Could be fixed with an in-flight set, but not worth
/// the complexity given the self-healing behavior.
async fn flush_pending_deletes(queue: &Mutex<Vec<String>>, hub_client: &dyn HubOps, inodes: &RwLock<InodeTable>) {
    let paths: Vec<String> = {
        let mut pending = queue.lock().expect("pending_deletes poisoned");
        if pending.is_empty() {
            return;
        }
        std::mem::take(&mut *pending)
    };
    let count = paths.len();
    let ops: Vec<BatchOp> = paths.into_iter().map(|path| BatchOp::DeleteFile { path }).collect();
    info!("Flushing {count} queued remote deletes");
    if let Err(e) = hub_client.batch_operations(&ops).await {
        error!("Batch remote delete failed: {}", e);
        // Re-queue paths from the failed ops for retry, except those a new
        // file or symlink took meanwhile (`rm f && echo > f`): its add may
        // already be committed, and the retry would delete it.
        let inode_table = inodes.read().expect("inodes poisoned");
        let mut pending = queue.lock().expect("pending_deletes poisoned");
        let mut requeued = 0;
        for op in ops {
            if let BatchOp::DeleteFile { path } = op
                && !inode_table
                    .get_by_path(&path)
                    .is_some_and(|entry| entry.kind != InodeKind::Directory && entry.nlink > 0)
            {
                pending.push(path);
                requeued += 1;
            }
        }
        warn!("{requeued} of {count} remote delete(s) re-queued for retry");
    }
}

struct FlushItem {
    ino: u64,
    full_path: String,
    staging_path: PathBuf,
    pending_deletes: Vec<String>,
    dirty_generation: u64,
    size: u64,
    /// Hash from the last successful commit, used to skip redundant Hub commits
    /// when the CAS upload produces the same hash (content unchanged).
    prev_xet_hash: Option<String>,
    /// Committed along with the content (last write or explicit setattr).
    mtime: SystemTime,
    mode: Option<u32>,
    /// Mode/mtime changed since the last commit: commit even when unchanged.
    meta_dirty: bool,
}

/// A clean file whose mode and/or mtime changed: sent as `updateMetadata`,
/// without an upload.
struct MetadataItem {
    ino: u64,
    full_path: String,
    mtime: Option<SystemTime>,
    mode: Option<Option<u32>>,
}

#[allow(clippy::too_many_arguments)]
async fn flush_batch(
    pending: Vec<u64>,
    xet_sessions: &dyn XetOps,
    staging: &StagingCoordinator,
    hub_client: &dyn HubOps,
    inodes: &RwLock<InodeTable>,
    flush_errors: &Mutex<HashMap<u64, String>>,
) {
    let staging_dir = staging.dir().expect("flush_batch requires staging directory");
    // Walk backwards so the last request per ino wins, then reverse in-place.
    let mut seen = HashSet::new();
    let mut deduped: Vec<u64> = pending.into_iter().rev().filter(|ino| seen.insert(*ino)).collect();
    deduped.reverse();

    debug!("flush_batch: deduped inos = {:?}", deduped);

    // Hold per-inode staging locks across snapshot + upload + commit so concurrent
    // O_TRUNC (open_advanced_write, setattr) and unlink/rename → drop_staging
    // can't truncate or remove the file xet-core is reading. Acquired before the
    // snapshot to also catch unlink that races between snapshot and upload.
    // Acquired in deduped order, which is consistent across concurrent callers.
    let mut _staging_guards: Vec<tokio::sync::OwnedMutexGuard<()>> = Vec::with_capacity(deduped.len());
    for ino in &deduped {
        _staging_guards.push(staging.lock(*ino).lock_owned().await);
    }

    // Snapshot dirty_generation so we only clear dirty if no concurrent writer advanced it.
    let mut to_flush: Vec<FlushItem> = Vec::new();
    let mut metadata_items: Vec<MetadataItem> = Vec::new();
    {
        let inode_table = inodes.read().expect("inodes poisoned");
        for ino in deduped {
            let Some(entry) = inode_table.get(ino) else {
                debug!("flush: ino={} not found in inode table, skipping", ino);
                continue;
            };
            if entry.nlink == 0 {
                debug!("flush: ino={} unlinked, skipping", ino);
                continue;
            }
            if !entry.is_dirty() {
                if entry.meta_dirty() && entry.xet_hash.is_some() {
                    metadata_items.push(MetadataItem {
                        ino,
                        full_path: entry.full_path.to_string(),
                        mtime: entry.mtime_dirty.then_some(entry.mtime),
                        mode: entry.mode_dirty.then(|| entry.stored_mode()),
                    });
                } else {
                    debug!("flush: ino={} path={} not dirty, skipping", ino, entry.full_path);
                }
                continue;
            }
            let staging_path = staging_dir.path(ino);
            if !staging_path.exists() {
                let msg = format!("staging file missing for {}", entry.full_path);
                error!("flush: ino={} {}, skipping", ino, msg);
                flush_errors.lock().expect("flush_errors poisoned").insert(ino, msg);
                continue;
            }
            to_flush.push(FlushItem {
                ino,
                full_path: entry.full_path.to_string(),
                staging_path,
                pending_deletes: entry.pending_deletes.clone(),
                dirty_generation: entry.dirty_generation,
                size: entry.size,
                prev_xet_hash: entry.xet_hash.clone(),
                mtime: entry.mtime,
                mode: entry.stored_mode(),
                meta_dirty: entry.meta_dirty(),
            });
        }
    }

    if to_flush.is_empty() && metadata_items.is_empty() {
        // Drop guards before gc — gc_one acquires the same per-inode locks.
        drop(_staging_guards);
        // Still reclaim if other clean staging files pushed us over budget.
        staging.gc(inodes).await;
        return;
    }

    // Upload in chunks to bound FD usage (xet-core opens all staging files per
    // upload session), but accumulate all batch ops for a single Hub commit to
    // preserve the global adds-before-deletes ordering required by the Hub API.
    const UPLOAD_CHUNK_SIZE: usize = 500;
    let mut upload_results = Vec::with_capacity(to_flush.len());

    for (chunk_idx, chunk) in to_flush.chunks(UPLOAD_CHUNK_SIZE).enumerate() {
        let staging_paths: Vec<&Path> = chunk.iter().map(|item| item.staging_path.as_path()).collect();
        let bytes: u64 = chunk.iter().map(|item| item.size).sum();
        match upload_with_timeout(xet_sessions, &staging_paths, bytes).await {
            Ok(results) => {
                assert_eq!(
                    results.len(),
                    chunk.len(),
                    "upload_files returned {} results for {} inputs",
                    results.len(),
                    chunk.len()
                );
                upload_results.extend(results);
            }
            Err(e) => {
                // Abort the entire batch: committing partial results could apply
                // deletes without the corresponding adds from this failed chunk.
                error!("Batch upload failed (chunk {}), aborting flush: {}", chunk_idx, e);
                let msg = format!("upload failed: {e}");
                let mut errs = flush_errors.lock().expect("flush_errors poisoned");
                for item in &to_flush {
                    errs.insert(item.ino, msg.clone());
                }
                return;
            }
        }
    }

    // Uploads are done — drop the staging locks so unlink/truncate and the
    // gc() calls below (which acquire the same per-inode locks) can proceed.
    drop(_staging_guards);

    if upload_results.is_empty() && metadata_items.is_empty() {
        return;
    }

    // Hub API requires all adds before all deletes.
    let mut ops = Vec::new();
    let mut delete_ops = Vec::new();
    let mut unchanged = vec![false; to_flush.len()];

    for (i, (item, file_info)) in to_flush.iter().zip(upload_results.iter()).enumerate() {
        if item.pending_deletes.is_empty()
            && !item.meta_dirty
            && item.prev_xet_hash.as_deref() == Some(file_info.hash())
        {
            debug!(
                "flush_batch: unchanged ino={} path={} (hash {})",
                item.ino,
                item.full_path,
                file_info.hash()
            );
            unchanged[i] = true;
            continue;
        }
        info!(
            "Uploaded file ino={} path={} xet_hash={} size={}",
            item.ino,
            item.full_path,
            file_info.hash(),
            file_info.file_size().expect("upload returned XetFileInfo without size")
        );
        ops.push(BatchOp::add_file(
            item.full_path.clone(),
            file_info.hash().to_string(),
            item.mtime,
            item.mode,
        ));
        for old_path in &item.pending_deletes {
            delete_ops.push(BatchOp::DeleteFile { path: old_path.clone() });
        }
    }

    // Clear dirty on unchanged files without waiting for the Hub round-trip.
    {
        let mut inode_table = inodes.write().expect("inodes poisoned");
        for (i, (item, file_info)) in to_flush.iter().zip(upload_results.iter()).enumerate() {
            if unchanged[i]
                && let Some(entry) = inode_table.get_mut(item.ino)
            {
                entry.apply_commit(
                    file_info.hash(),
                    file_info.file_size().expect("upload returned XetFileInfo without size"),
                    item.dirty_generation,
                );
            }
        }
    }

    for item in &metadata_items {
        ops.push(BatchOp::update_metadata(
            item.full_path.clone(),
            item.mtime,
            item.mode.flatten(),
        ));
    }
    ops.append(&mut delete_ops);

    if ops.is_empty() {
        let gc_count = staging.gc(inodes).await;
        info!(
            "Batch flush: all {} file(s) unchanged, no Hub commit needed, {} staging file(s) reclaimed",
            to_flush.len(),
            gc_count
        );
        return;
    }

    if let Err(e) = hub_client.batch_operations(&ops).await {
        error!("Batch commit failed: {}", e);
        let msg = format!("commit failed: {e}");
        let mut errs = flush_errors.lock().expect("flush_errors poisoned");
        for (i, item) in to_flush.iter().enumerate() {
            if !unchanged[i] {
                errs.insert(item.ino, msg.clone());
            }
        }
        return;
    }

    {
        let mut inode_table = inodes.write().expect("inodes poisoned");
        for (i, (item, file_info)) in to_flush.iter().zip(upload_results.iter()).enumerate() {
            if !unchanged[i]
                && let Some(entry) = inode_table.get_mut(item.ino)
            {
                entry.apply_commit(
                    file_info.hash(),
                    file_info.file_size().expect("upload returned XetFileInfo without size"),
                    item.dirty_generation,
                );
                entry.committed_metadata(Some(item.mtime), Some(item.mode));
            }
        }
        for item in &metadata_items {
            if let Some(entry) = inode_table.get_mut(item.ino) {
                entry.committed_metadata(item.mtime, item.mode);
            }
        }
    }

    let gc_count = staging.gc(inodes).await;

    let changed_count = unchanged.iter().filter(|u| !**u).count();
    let unchanged_count = unchanged.len() - changed_count;
    info!(
        "Batch flush completed: {} file(s) committed, {} metadata update(s), {} unchanged, {} staging file(s) reclaimed",
        changed_count,
        metadata_items.len(),
        unchanged_count,
        gc_count
    );
}
