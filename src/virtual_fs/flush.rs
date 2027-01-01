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
            inodes,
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
        flush_pending_deletes(&self.pending_deletes, &*self.hub_client).await;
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
    // Inodes the last batch could not settle because a rename moved them.
    let mut signals: Vec<FlushSignal> = Vec::new();
    loop {
        if signals.is_empty() {
            // Wait for the first signal
            match rx.recv().await {
                Some(FlushSignal::Tick) => continue, // nothing was dirty
                Some(sig) => signals.push(sig),
                None => return, // channel closed, exit
            }
        }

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
        flush_pending_deletes(&pending_deletes, &*hub_client).await;

        // Extract dirty inode IDs (WakeDeletes signals carry no inode).
        let dirty_inos: Vec<u64> = std::mem::take(&mut signals)
            .into_iter()
            .filter_map(|sig| match sig {
                FlushSignal::Dirty(ino) => Some(ino),
                FlushSignal::WakeDeletes | FlushSignal::Tick => None,
            })
            .collect();

        if !dirty_inos.is_empty() {
            info!("Flushing batch of {} dirty file(s)", dirty_inos.len());
            let moved = flush_batch(
                dirty_inos,
                &*xet_sessions,
                &staging,
                &*hub_client,
                &inodes,
                &flush_errors,
                &pending_deletes,
            )
            .await;
            signals.extend(moved.into_iter().map(FlushSignal::Dirty));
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
async fn flush_pending_deletes(queue: &Mutex<Vec<String>>, hub_client: &dyn HubOps) {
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
        // Re-queue paths from the failed ops for retry.
        let mut pending = queue.lock().expect("pending_deletes poisoned");
        for op in ops {
            if let BatchOp::DeleteFile { path } = op {
                pending.push(path);
            }
        }
        warn!("{count} remote delete(s) re-queued for retry");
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
}

async fn upload_chunks(xet: &dyn XetOps, items: &[FlushItem]) -> Result<Vec<XetFileInfo>> {
    const CHUNK_SIZE: usize = 500;
    const MAX_UPLOADS: usize = 8;
    const MAX_BYTES: u64 = 64 * 1024 * 1024;

    let mut results = Vec::with_capacity(items.len());
    let mut chunks = items.chunks(CHUNK_SIZE).peekable();
    while chunks.peek().is_some() {
        let mut uploads = Vec::new();
        let mut bytes = 0u64;
        while uploads.len() < MAX_UPLOADS
            && let Some(&chunk) = chunks.peek()
        {
            let size: u64 = chunk.iter().map(|item| item.size).sum();
            // Always admit the first chunk, even when it exceeds the budget.
            if !uploads.is_empty() && bytes.saturating_add(size) > MAX_BYTES {
                break;
            }
            chunks.next();
            bytes += size;
            uploads.push(async move {
                let paths: Vec<_> = chunk.iter().map(|item| item.staging_path.as_path()).collect();
                let files = upload_with_timeout(xet, &paths, size).await?;
                if files.len() != chunk.len() {
                    return Err(Error::Xet(format!(
                        "upload returned {} results for {} files",
                        files.len(),
                        chunk.len()
                    )));
                }
                Ok(files)
            });
        }
        // Keep input order and finish all active reads before releasing staging locks on error.
        for files in futures::future::join_all(uploads).await {
            results.extend(files?);
        }
    }
    Ok(results)
}

/// Upload and commit the dirty inodes in `pending`.
///
/// Renames don't wait for a flush, so a file can move while it is uploaded or
/// committed. Returns the inodes that must be flushed again for that reason:
/// they are still dirty.
#[allow(clippy::too_many_arguments)]
async fn flush_batch(
    pending: Vec<u64>,
    xet_sessions: &dyn XetOps,
    staging: &StagingCoordinator,
    hub_client: &dyn HubOps,
    inodes: &RwLock<InodeTable>,
    flush_errors: &Mutex<HashMap<u64, String>>,
    pending_deletes: &Mutex<Vec<String>>,
) -> Vec<u64> {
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
    let to_flush: Vec<FlushItem> = {
        let inode_table = inodes.read().expect("inodes poisoned");
        deduped
            .into_iter()
            .filter_map(|ino| {
                let entry = match inode_table.get(ino) {
                    Some(e) => e,
                    None => {
                        debug!("flush: ino={} not found in inode table, skipping", ino);
                        return None;
                    }
                };
                if entry.nlink == 0 {
                    debug!("flush: ino={} unlinked, skipping", ino);
                    return None;
                }
                if !entry.is_dirty() {
                    debug!("flush: ino={} path={} not dirty, skipping", ino, entry.full_path);
                    return None;
                }
                let staging_path = staging_dir.path(ino);
                if !staging_path.exists() {
                    let msg = format!("staging file missing for {}", entry.full_path);
                    error!("flush: ino={} {}, skipping", ino, msg);
                    flush_errors.lock().expect("flush_errors poisoned").insert(ino, msg);
                    return None;
                }
                Some(FlushItem {
                    ino,
                    full_path: entry.full_path.to_string(),
                    staging_path,
                    pending_deletes: entry.pending_deletes.clone(),
                    dirty_generation: entry.dirty_generation,
                    size: entry.size,
                    prev_xet_hash: entry.xet_hash.clone(),
                    mtime: entry.mtime,
                    mode: entry.stored_mode(),
                })
            })
            .collect()
    };

    if to_flush.is_empty() {
        // Drop guards before gc — gc_one acquires the same per-inode locks.
        drop(_staging_guards);
        // Still reclaim if other clean staging files pushed us over budget.
        staging.gc(inodes).await;
        return Vec::new();
    }

    let upload_results = match upload_chunks(xet_sessions, &to_flush).await {
        Ok(files) => files,
        Err(e) => {
            error!("Batch upload failed, aborting flush: {}", e);
            let msg = format!("upload failed: {e}");
            let mut errs = flush_errors.lock().expect("flush_errors poisoned");
            for item in &to_flush {
                errs.insert(item.ino, msg.clone());
            }
            return Vec::new();
        }
    };

    // Uploads are done — drop the staging locks so unlink/truncate and the
    // gc() calls below (which acquire the same per-inode locks) can proceed.
    drop(_staging_guards);

    let mut flush_again = Vec::new();
    let mut to_commit = Vec::with_capacity(to_flush.len());
    let mut unchanged_count = 0;
    // Hub API requires all adds before all deletes.
    let mut ops = Vec::new();
    {
        let mut inode_table = inodes.write().expect("inodes poisoned");
        for (mut item, file_info) in to_flush.into_iter().zip(upload_results) {
            // The file may have been renamed or unlinked during the upload.
            match inode_table.get(item.ino) {
                Some(entry) if entry.nlink > 0 => {
                    item.full_path = entry.full_path.to_string();
                    item.pending_deletes = entry.pending_deletes.clone();
                }
                _ => {
                    debug!("flush: ino={} unlinked during upload, skipping", item.ino);
                    continue;
                }
            }
            // The rename took this file for dirty: it neither moves it on the
            // Hub nor expects it there. Commit once the new path is known.
            if inode_table.in_rename(&item.full_path) {
                debug!("flush: ino={} path={} is being renamed", item.ino, item.full_path);
                flush_again.push(item.ino);
                continue;
            }
            let size = file_info.file_size().expect("upload returned XetFileInfo without size");
            if item.pending_deletes.is_empty() && item.prev_xet_hash.as_deref() == Some(file_info.hash()) {
                debug!(
                    "flush_batch: unchanged ino={} path={} (hash {})",
                    item.ino,
                    item.full_path,
                    file_info.hash()
                );
                // Clear dirty without waiting for the Hub round-trip.
                if let Some(entry) = inode_table.get_mut(item.ino) {
                    entry.apply_commit(file_info.hash(), size, item.dirty_generation);
                }
                unchanged_count += 1;
                continue;
            }
            info!(
                "Uploaded file ino={} path={} xet_hash={} size={}",
                item.ino,
                item.full_path,
                file_info.hash(),
                size
            );
            ops.push(BatchOp::add_file(
                item.full_path.clone(),
                file_info.hash().to_string(),
                item.mtime,
                item.mode,
            ));
            to_commit.push((item, file_info.hash().to_string(), size));
        }

        let mut deleted = HashSet::new();
        for old_path in to_commit.iter().flat_map(|(item, ..)| &item.pending_deletes) {
            // Another file may have taken the old path since the rename.
            let reused = inode_table
                .get_by_path(old_path)
                .is_some_and(|entry| entry.kind == InodeKind::File);
            if !reused && deleted.insert(old_path) {
                ops.push(BatchOp::DeleteFile { path: old_path.clone() });
            }
        }
    }

    if ops.is_empty() {
        let gc_count = staging.gc(inodes).await;
        info!(
            "Batch flush: no Hub commit needed, {} file(s) unchanged, {} staging file(s) reclaimed",
            unchanged_count, gc_count
        );
        return flush_again;
    }

    if let Err(e) = hub_client.batch_operations(&ops).await {
        error!("Batch commit failed: {}", e);
        let msg = format!("commit failed: {e}");
        let mut errs = flush_errors.lock().expect("flush_errors poisoned");
        for (item, ..) in &to_commit {
            errs.insert(item.ino, msg.clone());
        }
        return flush_again;
    }

    {
        let mut inode_table = inodes.write().expect("inodes poisoned");
        for (item, hash, size) in &to_commit {
            // Unlinked during the commit. The unlink saw no remote file at this
            // path, so delete it here, unless another file took the path.
            if inode_table.get(item.ino).is_none_or(|entry| entry.nlink == 0) {
                if inode_table.get_by_path(&item.full_path).is_none() && !inode_table.in_rename(&item.full_path) {
                    let mut queue = pending_deletes.lock().expect("pending_deletes poisoned");
                    if !queue.contains(&item.full_path) {
                        queue.push(item.full_path.clone());
                    }
                }
                continue;
            }
            let renaming = inode_table.in_rename(&item.full_path);
            let Some(entry) = inode_table.get_mut(item.ino) else {
                continue;
            };
            if renaming || *entry.full_path != *item.full_path {
                // Renamed during the commit: the Hub has the file at its old
                // path. Keep it dirty so the next flush moves it.
                entry.set_dirty();
                entry.pending_deletes.push(item.full_path.clone());
                flush_again.push(item.ino);
            }
            entry.apply_commit(hash, *size, item.dirty_generation);
        }
    }
    flush_pending_deletes(pending_deletes, hub_client).await;

    let gc_count = staging.gc(inodes).await;

    info!(
        "Batch flush completed: {} file(s) committed, {} unchanged, {} staging file(s) reclaimed",
        to_commit.len(),
        unchanged_count,
        gc_count
    );
    flush_again
}

#[tokio::test]
async fn upload_chunks_preserves_order_and_limits_parallel_bytes() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("data");
    std::fs::write(&path, b"x").unwrap();
    let mut items: Vec<_> = (0..501)
        .map(|ino| FlushItem {
            ino,
            full_path: ino.to_string(),
            staging_path: path.clone(),
            pending_deletes: Vec::new(),
            dirty_generation: 1,
            size: 1,
            prev_xet_hash: None,
            mtime: SystemTime::UNIX_EPOCH,
            mode: None,
        })
        .collect();

    for (first_size, last_hash) in [(1, "mock_hash_1"), (64 * 1024 * 1024, "mock_hash_501")] {
        items[0].size = first_size;
        let xet = crate::test_mocks::MockXet::new();
        let gate = xet.install_upload_gate();
        let mut upload = std::pin::pin!(upload_chunks(xet.as_ref(), &items));
        // Block chunk one. Chunk two can finish first only if it fits the budget.
        assert!(futures::poll!(&mut upload).is_pending());
        gate.release.notify_one();
        let files = upload.await.unwrap();
        assert_eq!(files.len(), items.len());
        assert_eq!(files[500].hash(), last_hash);
    }
}
