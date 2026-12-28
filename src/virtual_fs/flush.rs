use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, Once, RwLock};
use std::time::{Duration, Instant, SystemTime};

use tokio::sync::mpsc;
use tracing::{debug, error, info, warn};
use xet_data::processing::XetFileInfo;

use crate::error::{Error, Result};
use crate::hub_api::{BatchFailure, BatchOp, BatchResult, HubOps};
use crate::xet::XetOps;

use super::inode::InodeTable;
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

/// A queued remote delete: `(path, if_match)`.
type PendingDelete = (String, Option<String>);

pub(crate) struct FlushManager {
    tx: Mutex<Option<mpsc::UnboundedSender<FlushSignal>>>,
    handle: Mutex<Option<tokio::task::JoinHandle<()>>>,
    errors: Arc<Mutex<HashMap<u64, String>>>,
    /// Queued remote `(path, if_match)` deletes. Shared with flush_loop, flushed in batch cycle and shutdown.
    pending_deletes: Arc<Mutex<Vec<PendingDelete>>>,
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
        let bg_inodes = inodes.clone();
        let handle = runtime.spawn(flush_loop(
            rx,
            xet_sessions,
            staging,
            bg_hub,
            bg_inodes,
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

    /// Queue a path (with optional `if_match` hash) for batched remote deletion
    /// (flushed in next flush_loop cycle).
    pub(crate) fn enqueue_delete(&self, path: String, if_match: Option<String>) {
        self.pending_deletes
            .lock()
            .expect("pending_deletes poisoned")
            .push((path, if_match));
        // Wake flush_loop so it drains pending_deletes even without dirty inodes.
        if let Some(tx) = self.tx.lock().expect("flush_tx poisoned").as_ref() {
            let _ = tx.send(FlushSignal::WakeDeletes);
        }
    }

    /// Cancel a queued delete (e.g. when a new file is created at the same path).
    pub(crate) fn cancel_delete(&self, path: &str) {
        let mut q = self.pending_deletes.lock().expect("pending_deletes poisoned");
        if !q.is_empty() {
            q.retain(|(p, _)| p != path);
        }
    }

    /// Cancel all queued deletes under a directory prefix (e.g. `rm -rf dir && mv newdir dir`).
    pub(crate) fn cancel_delete_prefix(&self, prefix: &str) {
        let mut q = self.pending_deletes.lock().expect("pending_deletes poisoned");
        if !q.is_empty() {
            q.retain(|(p, _)| !p.starts_with(prefix));
        }
    }

    /// True when a remote delete for `path` is still queued locally.
    pub(crate) fn has_pending_delete(&self, path: &str) -> bool {
        self.pending_deletes
            .lock()
            .expect("pending_deletes poisoned")
            .iter()
            .any(|(p, _)| p == path)
    }

    /// True when any queued remote delete lies under `prefix` (including trailing `/`).
    pub(crate) fn has_pending_delete_prefix(&self, prefix: &str) -> bool {
        self.pending_deletes
            .lock()
            .expect("pending_deletes poisoned")
            .iter()
            .any(|(p, _)| p.starts_with(prefix))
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
    pending_deletes: Arc<Mutex<Vec<PendingDelete>>>,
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
async fn flush_pending_deletes(
    queue: &Mutex<Vec<PendingDelete>>,
    hub_client: &dyn HubOps,
    inodes: &RwLock<InodeTable>,
) {
    let entries: Vec<PendingDelete> = {
        let mut pending = queue.lock().expect("pending_deletes poisoned");
        if pending.is_empty() {
            return;
        }
        std::mem::take(&mut *pending)
    };
    let count = entries.len();
    let ops: Vec<BatchOp> = entries
        .into_iter()
        .map(|(path, if_match)| BatchOp::delete_file(path, if_match))
        .collect();
    info!("Flushing {count} queued remote deletes");
    let to_requeue: Vec<PendingDelete> = match hub_client.batch_operations(&ops).await {
        Ok(res) if res.is_ok() => return,
        Ok(res) => {
            let failed_by_path: HashMap<&str, &BatchFailure> =
                res.failed.iter().map(|f| (f.path.as_str(), f)).collect();
            let mut retry = Vec::new();
            for op in ops {
                if let BatchOp::DeleteFile { path, if_match } = op
                    && let Some(failure) = failed_by_path.get(path.as_str())
                {
                    if failure.is_precondition_failed() || failure.is_not_found() {
                        info!(
                            "Dropping queued remote delete for {}: already modified or removed ({})",
                            path, failure
                        );
                    } else {
                        error!("Queued remote delete failed for {}: {}", path, failure);
                        retry.push((path, if_match));
                    }
                }
            }
            retry
        }
        Err(e) if matches!(e.status(), Some(404 | 412)) => {
            info!("Dropping {count} queued remote delete(s): already modified or removed ({e})");
            return;
        }
        Err(e) => {
            error!("Batch remote delete failed: {}", e);
            ops.into_iter()
                .filter_map(|op| match op {
                    BatchOp::DeleteFile { path, if_match } => Some((path, if_match)),
                    _ => None,
                })
                .collect()
        }
    };
    if to_requeue.is_empty() {
        return;
    }
    // Skip re-queueing any path already reclaimed by a newly created/renamed local file.
    let live_check = inodes.read().expect("inodes poisoned");
    let filtered: Vec<PendingDelete> = to_requeue
        .into_iter()
        .filter(|(path, _)| live_check.get_by_path(path).is_none())
        .collect();
    drop(live_check);
    if !filtered.is_empty() {
        let requeued = filtered.len();
        let mut pending = queue.lock().expect("pending_deletes poisoned");
        pending.extend(filtered);
        warn!("{requeued} remote delete(s) re-queued for retry");
    }
}

struct FlushItem {
    ino: u64,
    full_path: String,
    staging_path: PathBuf,
    pending_deletes: Vec<(String, Option<String>)>,
    dirty_generation: u64,
    size: u64,
    /// Hash from the last successful commit, used to skip redundant Hub commits
    /// when the CAS upload produces the same hash (content unchanged).
    prev_xet_hash: Option<String>,
    /// Committed along with the content (last write or explicit setattr).
    mtime: SystemTime,
    mode: Option<u32>,
    /// Mode/mtime changed since the last commit: commit even when content hash
    /// is unchanged.
    meta_dirty: bool,
}

/// A clean file whose mode and/or mtime changed: sent as `updateMetadata`,
/// without an upload.
struct MetadataItem {
    ino: u64,
    full_path: String,
    xet_hash: String,
    mtime: Option<SystemTime>,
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

    // Phase 1: snapshot and upload content-dirty files under per-inode staging locks.
    // Metadata-only updates are snapshotted in phase 2 (after uploads) so a file
    // renamed or unlinked during upload_chunks is never sent stale, and a missing
    // remote path in `updateMetadata` can never abort content commits.
    let to_flush: Vec<FlushItem> = {
        let inode_table = inodes.read().expect("inodes poisoned");
        deduped
            .iter()
            .filter_map(|&ino| {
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
                    meta_dirty: entry.meta_dirty(),
                })
            })
            .collect()
    };

    let upload_results = if to_flush.is_empty() {
        None
    } else {
        match upload_chunks(xet_sessions, &to_flush).await {
            Ok(files) => Some(files),
            Err(e) => {
                error!("Batch upload failed, aborting content flush: {}", e);
                let msg = format!("upload failed: {e}");
                let mut errs = flush_errors.lock().expect("flush_errors poisoned");
                for item in &to_flush {
                    errs.insert(item.ino, msg.clone());
                }
                None
            }
        }
    };

    // Uploads are done — drop the staging locks so unlink/truncate and the
    // gc() calls below (which acquire the same per-inode locks) can proceed.
    drop(_staging_guards);

    let mut changed_count = 0usize;
    let mut unchanged_count = 0usize;

    if let Some(upload_results) = upload_results
        && !upload_results.is_empty()
    {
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
            for (old_path, if_match) in &item.pending_deletes {
                delete_ops.push(BatchOp::delete_file(old_path.clone(), if_match.clone()));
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

        ops.append(&mut delete_ops);
        unchanged_count = unchanged.iter().filter(|u| **u).count();

        if !ops.is_empty() {
            match hub_client.batch_operations(&ops).await {
                Err(e) => {
                    error!("Batch commit failed: {}", e);
                    let msg = format!("commit failed: {e}");
                    let mut errs = flush_errors.lock().expect("flush_errors poisoned");
                    for (i, item) in to_flush.iter().enumerate() {
                        if !unchanged[i] {
                            errs.insert(item.ino, msg.clone());
                        }
                    }
                }
                Ok(res) => {
                    // Identify failed AddFile paths while ignoring precondition_failed /
                    // not_found errors from deferred pending_deletes DeleteFile ops.
                    let pending_delete_paths: HashSet<&str> = to_flush
                        .iter()
                        .enumerate()
                        .filter(|(i, _)| !unchanged[*i])
                        .flat_map(|(_, item)| item.pending_deletes.iter().map(|(p, _)| p.as_str()))
                        .collect();
                    let mut failed_adds: HashMap<&str, &BatchFailure> = HashMap::new();
                    for failure in &res.failed {
                        if pending_delete_paths.contains(failure.path.as_str())
                            && (failure.is_precondition_failed() || failure.is_not_found())
                        {
                            debug!(
                                "flush_batch: deferred delete {} already modified or removed ({})",
                                failure.path, failure
                            );
                            continue;
                        }
                        failed_adds.insert(failure.path.as_str(), failure);
                    }

                    let mut inode_table = inodes.write().expect("inodes poisoned");
                    let mut errs = flush_errors.lock().expect("flush_errors poisoned");
                    for (i, (item, file_info)) in to_flush.iter().zip(upload_results.iter()).enumerate() {
                        if unchanged[i] {
                            continue;
                        }
                        if let Some(failure) = failed_adds.get(item.full_path.as_str()) {
                            error!("Batch commit failed for {}: {}", item.full_path, failure);
                            errs.insert(item.ino, format!("commit failed: {failure}"));
                            continue;
                        }
                        if let Some(entry) = inode_table.get_mut(item.ino) {
                            entry.apply_commit(
                                file_info.hash(),
                                file_info.file_size().expect("upload returned XetFileInfo without size"),
                                item.dirty_generation,
                            );
                            entry.committed_metadata(Some(item.mtime), Some(item.mode));
                        }
                        changed_count += 1;
                    }
                }
            }
        }
    }

    // Phase 2: snapshot and commit metadata-only changes (`updateMetadata`) on
    // clean files, isolated from content uploads so a remotely deleted/renamed
    // file cannot poison content commits or other metadata updates.
    let metadata_items: Vec<MetadataItem> = {
        let inode_table = inodes.read().expect("inodes poisoned");
        deduped
            .iter()
            .filter_map(|&ino| {
                let entry = inode_table.get(ino)?;
                if entry.nlink == 0 || entry.is_dirty() || !entry.meta_dirty() {
                    return None;
                }
                let xet_hash = entry.xet_hash.clone()?;
                let mtime = entry.mtime_dirty.then_some(entry.mtime);
                let mode = entry.mode_dirty.then(|| entry.stored_mode()).flatten();
                if mtime.is_none() && mode.is_none() {
                    return None;
                }
                Some(MetadataItem {
                    ino,
                    full_path: entry.full_path.to_string(),
                    xet_hash,
                    mtime,
                    mode,
                })
            })
            .collect()
    };

    let meta_committed = if metadata_items.is_empty() {
        0
    } else {
        flush_metadata_items(&metadata_items, hub_client, inodes, flush_errors).await
    };

    let gc_count = staging.gc(inodes).await;

    if changed_count > 0 || meta_committed > 0 || unchanged_count > 0 {
        info!(
            "Batch flush completed: {} file(s) committed, {} metadata update(s), {} unchanged, {} staging file(s) reclaimed",
            changed_count, meta_committed, unchanged_count, gc_count
        );
    }
}

/// Returns true for permanent path/payload rejections (400/404/412/422, e.g.
/// when a clean file was deleted, replaced, or renamed remotely before its
/// metadata update flushed). Auth errors (401/403) are excluded so token
/// rotation can recover.
fn is_permanent_client_error(e: &Error) -> bool {
    matches!(e.status(), Some(400 | 404 | 412 | 422))
}

fn apply_metadata_batch_result(
    items: &[MetadataItem],
    res: &BatchResult,
    inodes: &RwLock<InodeTable>,
    flush_errors: &Mutex<HashMap<u64, String>>,
) -> usize {
    let failed_by_path: HashMap<&str, &BatchFailure> = res.failed.iter().map(|f| (f.path.as_str(), f)).collect();
    let mut committed = 0;
    let mut inode_table = inodes.write().expect("inodes poisoned");
    let mut errs = flush_errors.lock().expect("flush_errors poisoned");
    for item in items {
        if let Some(failure) = failed_by_path.get(item.full_path.as_str()) {
            if failure.is_precondition_failed() || failure.is_not_found() {
                warn!(
                    "Dropping rejected metadata update for {} ({}): {}",
                    item.full_path, item.ino, failure
                );
                if let Some(entry) = inode_table.get_mut(item.ino) {
                    entry.clear_meta_dirty(item.mtime, item.mode);
                    entry.last_revalidated = None;
                }
            } else {
                error!("Metadata update commit failed for {}: {}", item.full_path, failure);
                errs.insert(item.ino, format!("commit failed: {failure}"));
            }
        } else {
            if let Some(entry) = inode_table.get_mut(item.ino) {
                entry.committed_metadata(item.mtime, item.mode.map(Some));
            }
            committed += 1;
        }
    }
    committed
}

async fn flush_metadata_items(
    items: &[MetadataItem],
    hub_client: &dyn HubOps,
    inodes: &RwLock<InodeTable>,
    flush_errors: &Mutex<HashMap<u64, String>>,
) -> usize {
    let ops: Vec<BatchOp> = items
        .iter()
        .map(|item| {
            BatchOp::update_metadata(item.full_path.clone(), item.mtime, item.mode).with_if_match(item.xet_hash.clone())
        })
        .collect();

    match hub_client.batch_operations(&ops).await {
        Ok(res) => apply_metadata_batch_result(items, &res, inodes, flush_errors),
        Err(e) if is_permanent_client_error(&e) => {
            if items.len() == 1 {
                let item = &items[0];
                warn!(
                    "Dropping rejected metadata update for {} ({}): {}",
                    item.full_path, item.ino, e
                );
                if let Some(entry) = inodes.write().expect("inodes poisoned").get_mut(item.ino) {
                    entry.clear_meta_dirty(item.mtime, item.mode);
                    entry.last_revalidated = None;
                }
                return 0;
            }
            // Retry individually so one missing/renamed path doesn't block the rest.
            let mut committed = 0;
            for (item, op) in items.iter().zip(ops) {
                match hub_client.batch_operations(&[op]).await {
                    Ok(item_res) => {
                        committed +=
                            apply_metadata_batch_result(std::slice::from_ref(item), &item_res, inodes, flush_errors);
                    }
                    Err(item_err) if is_permanent_client_error(&item_err) => {
                        warn!(
                            "Dropping rejected metadata update for {} ({}): {}",
                            item.full_path, item.ino, item_err
                        );
                        if let Some(entry) = inodes.write().expect("inodes poisoned").get_mut(item.ino) {
                            entry.clear_meta_dirty(item.mtime, item.mode);
                            entry.last_revalidated = None;
                        }
                    }
                    Err(item_err) => {
                        error!("Metadata update commit failed for {}: {}", item.full_path, item_err);
                        flush_errors
                            .lock()
                            .expect("flush_errors poisoned")
                            .insert(item.ino, format!("commit failed: {item_err}"));
                    }
                }
            }
            committed
        }
        Err(e) => {
            error!("Batch metadata commit failed: {}", e);
            let msg = format!("commit failed: {e}");
            let mut errs = flush_errors.lock().expect("flush_errors poisoned");
            for item in items {
                errs.insert(item.ino, msg.clone());
            }
            0
        }
    }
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
            meta_dirty: false,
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
