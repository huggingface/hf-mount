use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, Once, RwLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use tokio::sync::mpsc;
use tracing::{debug, error, info, warn};
use xet_data::processing::XetFileInfo;

use crate::error::{Error, Result};
use crate::hub_api::{BatchOp, HubOps};
use crate::xet::XetOps;

use super::inode::InodeTable;
use super::staging::StagingCoordinator;

enum FlushSignal {
    /// Flush a dirty inode.
    Dirty(u64),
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

// ── DeleteQueue ───────────────────────────────────────────────────────

/// Grace period a deleted path is remembered after its remote delete is
/// confirmed. Covers listings fetched *before* the delete landed but applied
/// *after* it: they are at most one poll/metadata TTL old, so keeping the
/// tombstone this long stops such a listing from resurrecting the file. A path
/// re-created through the mount cancels its tombstone immediately.
pub(crate) const TOMBSTONE_GRACE: Duration = Duration::from_secs(60);
/// How often the batcher re-tries a delete that failed, and sweeps expired
/// tombstones. Keeps `rm` eventual-but-bounded instead of waiting for the next
/// enqueue to flush a rejected batch.
pub(crate) const RETRY_INTERVAL: Duration = Duration::from_secs(5);
/// Debounce after the first enqueue so a burst of unlinks lands in one batch.
const DELETE_DEBOUNCE: Duration = Duration::from_millis(200);
const DELETE_CHUNK_SIZE: usize = 1000;
/// One reserved delete: the path plus the tombstone generation it was reserved
/// for. A chunk is a list of these.
type Reserved = Vec<(String, u64)>;
/// Attempts `drain` makes at a delete batch before giving up at shutdown. Small
/// and bounded: shutdown has a hard deadline, and a Hub that keeps rejecting the
/// batch would otherwise hold the mount open. Covers the ordinary case (a single
/// transient 5xx / rate limit) without turning teardown into a retry loop.
const DRAIN_ATTEMPTS: u32 = 3;

/// What the queue remembers about one path between `enqueue` and the sweep
/// that forgets it after the delete is confirmed.
struct Tombstone {
    /// Bumped by every `enqueue`/`cancel` of the path. A flush attempt records
    /// the generation it sent and only retries a path whose generation is
    /// unchanged: a path re-created (then perhaps re-deleted) while the request
    /// was in flight must not be deleted by the retry of the stale attempt.
    generation: u64,
    /// When the deletion was confirmed. `None` while the delete is still
    /// queued or being retried — such a tombstone must NOT expire (the
    /// reviewer's "swept 60 s after enqueue while the Hub still rejects it"
    /// resurrection). The grace window starts at confirmation.
    confirmed_at: Option<Instant>,
}

/// What the queue held for a path when a caller settled its delete, so a
/// rollback can restore exactly that state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SettledState {
    /// No delete existed for the path: a rollback must restore nothing. This
    /// is distinct from [`Self::Confirmed`] — inventing a tombstone for a path
    /// that never had a delete hides a destination that still exists.
    None,
    /// A delete was still queued (not yet sent) and was cancelled: a rollback
    /// must re-queue it.
    Queued,
    /// The delete had already landed (or a concurrent caller settled it): only
    /// the grace window needs restoring, never a re-queue (which could delete
    /// a newer object at the path).
    Confirmed,
}

impl SettledState {
    /// The state to restore once every claimant on a path failed: a delete that
    /// was never sent (`Queued`) must still be sent, so it outranks one that
    /// had already landed (`Confirmed`), and both outrank `None` (nothing was
    /// settled, so a rollback must not invent a delete).
    fn merge(self, other: Self) -> Self {
        if self.rank() >= other.rank() { self } else { other }
    }

    fn rank(self) -> u8 {
        match self {
            SettledState::None => 0,
            SettledState::Confirmed => 1,
            SettledState::Queued => 2,
        }
    }
}

/// A settled delete plus this caller's claim on the path.
///
/// The claim is what lets a rollback tell "the delete I cancelled is still the
/// newest state" from "another caller re-created the path while my request was
/// in flight". Every [`DeleteQueue::cancel_and_settle`] pushes a fresh claim
/// for the path in the same critical section that removes the tombstone, and
/// [`DeleteQueue::commit_settled`] discards the whole stack once a caller's
/// remote operation succeeded (every older claim is invalidated, so none of
/// them can delete the new content). Without this, a slow failed rename would
/// re-queue the delete of a path a faster concurrent rename already recreated,
/// and that re-queued delete would then remove the replacement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SettledDelete {
    path: String,
    token: u64,
}

/// One caller's claim on a path, oldest first in [`DeleteState::claims`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Claim {
    token: u64,
    /// What this caller settled. A rollback restores only once *every* claimant
    /// on the path has failed, and then only the strongest state any of them
    /// settled (see [`SettledState::merge`]).
    state: SettledState,
    /// The caller's remote operation failed. The restore is deferred while a
    /// newer claim is unresolved: that caller may still publish new content at
    /// the path, which the restored delete would then remove. When it fails
    /// too, the deferred restore runs on its behalf.
    rolled_back: bool,
}

#[derive(Default)]
struct DeleteState {
    /// Paths waiting to be sent, in enqueue order, tagged with the tombstone
    /// generation they were enqueued for. A flush sends a path only while its
    /// tombstone still carries that generation, so an entry left behind by a
    /// cancelled delete can never acquire authority to delete a newer object
    /// that later appeared at the same path. Duplicates are possible; the
    /// flush dedupes before sending.
    queue: Vec<(String, u64)>,
    tombstones: HashMap<String, Tombstone>,
    /// Paths whose delete request is currently inside the Hub: a flush chunk, or
    /// a streaming `unlink` sending its own delete. `cancel` leaves them in
    /// flight (the request cannot be recalled) but drops the tombstone, so
    /// `flush` will not re-queue them.
    inflight: HashSet<String>,
    /// Settle claims per path, oldest first (see [`Claim`]). A later settle of
    /// the same path pushes on top; a rollback restores only once every claim
    /// has rolled back, and a commit discards the whole stack. Empty vectors
    /// are pruned.
    claims: HashMap<String, Vec<Claim>>,
}

/// Coalesces remote deletes (both write modes) into Hub `batch_operations`
/// calls and guarantees a queued delete is durable.
///
/// `unlink` used to delete synchronously — one Hub round-trip
/// (~50 ms) per file, which dominates `rm -rf` of many small files. Instead the
/// path is queued (and locally removed immediately) and drained in the
/// background, so a burst of unlinks pays a handful of calls rather than one per
/// file. Durability is preserved three ways:
///
/// - a failed `batch_operations` is re-queued and retried on a timer, not only
///   on the next enqueue, so a transient Hub error does not lose the delete;
/// - the path is a *tombstone* from `enqueue` until `TOMBSTONE_GRACE` after the
///   delete is confirmed. `lookup` and directory listing reconciliation treat a
///   tombstoned path as absent, so a listing fetched before the delete cannot
///   resurrect it. The tombstone does not expire while the delete is still
///   pending, and re-creating the path through the mount cancels it;
/// - `drain` on shutdown waits for an in-flight attempt and retries what it
///   left queued (bounded by the caller's timeout).
///
/// The trade-off is explicit: `unlink` returns once the local entry is gone and
/// the remote delete is queued, not when the Hub acknowledges it. The delete is
/// then retried until it lands.
pub(crate) struct DeleteQueue {
    state: Mutex<DeleteState>,
    hub_client: Arc<dyn HubOps>,
    shutdown: Arc<AtomicBool>,
    /// Serializes flush attempts, and `drain` with them, so shutdown cannot
    /// return while an earlier attempt is still inside the Hub request. Direct
    /// deletes (streaming `unlink`) deliberately do *not* take it: they are
    /// ordered per path instead (see [`DeleteState::inflight`]), so one stalled
    /// `unlink` cannot hold up deletes — or settles — for other paths.
    flush_lock: tokio::sync::Mutex<()>,
    /// Broadcast wake-up for settle callers waiting on an in-flight delete. The
    /// completion side does not know which paths have waiters, so every
    /// completion wakes all of them; a spurious wake just re-checks its own
    /// path's in-flight state and waits again.
    settled: tokio::sync::Notify,
    /// Next tombstone generation.
    next_generation: std::sync::atomic::AtomicU64,
    /// `Arc` so the background task can wait on a notification without holding
    /// an `Arc<Self>` (which would keep the queue — and the task — alive after
    /// `VirtualFs` drops it).
    wake: Arc<tokio::sync::Notify>,
    /// How long a confirmed tombstone outlives the confirmation.
    /// `TOMBSTONE_GRACE` in production; shrinkable in tests.
    grace: Duration,
}

/// A direct delete registered with [`DeleteQueue::begin_direct_delete`].
///
/// While it lives, the path is tombstoned and marked in flight, so a settle of
/// that path waits for the request (and no other path does). Finish it with
/// [`Self::confirm`] or [`Self::release`]; dropping it unreported (the caller's
/// future was cancelled) is treated as a failure.
pub(crate) struct DirectDelete<'a> {
    queue: &'a DeleteQueue,
    path: String,
    /// The tombstone generation this request installed, so a late completion
    /// cannot clobber a newer delete of the same path.
    generation: u64,
    /// Set once the outcome is recorded, so `Drop` does not clean up twice.
    reported: bool,
}

impl DirectDelete<'_> {
    /// The delete landed: start the tombstone's grace window.
    pub(crate) fn confirm(mut self) {
        self.reported = true;
        self.finish(true);
    }

    /// The delete failed: drop the tombstone so the object stays visible.
    pub(crate) fn release(mut self) {
        self.reported = true;
        self.finish(false);
    }

    fn finish(&mut self, confirmed: bool) {
        let mut st = self.queue.state.lock().expect("delete queue poisoned");
        match st.tombstones.get(&self.path) {
            // A newer delete for the path replaced ours: its state, not ours.
            Some(t) if t.generation != self.generation => return,
            Some(_) if confirmed => {
                st.tombstones.get_mut(&self.path).expect("checked above").confirmed_at = Some(Instant::now());
            }
            Some(_) => {
                st.tombstones.remove(&self.path);
            }
            None => {}
        }
        st.inflight.remove(&self.path);
        drop(st);
        self.queue.settled.notify_waiters();
    }
}

impl Drop for DirectDelete<'_> {
    fn drop(&mut self) {
        if self.reported {
            return;
        }
        // The future was dropped mid-request. Report the delete as failed
        // rather than leaving the path in flight forever, which would make
        // every later settle on it wait for a request that no longer exists.
        self.finish(false);
    }
}

/// Every delete a [`DeleteQueue::flush`] batch has marked in flight.
///
/// The whole batch is marked in the *same* critical section that takes it out
/// of the queue, so a path is always either queued-with-tombstone or in flight,
/// never neither. That invariant is what makes `drain`'s single "queue and
/// in-flight both empty?" observation sound: if it observes both empty, no other
/// flush can have a taken-but-unmarked path that it is about to send. (Marking
/// per chunk re-opens the hole: between taking the queue and marking the chunk,
/// and between one chunk finishing and the next being marked, the paths belong
/// to neither set.)
///
/// Outcomes are recorded per chunk as they complete. Whatever is still pending
/// when this is dropped unreported — `FlushManager::shutdown` aborts the flush
/// loop on its timeout — is reported as a transient failure, so an aborted
/// flush cannot leave paths in flight forever.
struct FlushChunk<'a> {
    queue: &'a DeleteQueue,
    /// Paths marked in flight by this batch that have no outcome yet, with the
    /// generation they were taken for.
    pending: Vec<(String, u64)>,
}

impl FlushChunk<'_> {
    /// Record the outcome for `paths`, a subset of the marked batch.
    fn record(&mut self, paths: &[(String, u64)], outcome: ChunkOutcome) {
        let mut st = self.queue.state.lock().expect("delete queue poisoned");
        let mut retry = Vec::new();
        let mut dropped = 0usize;
        for (path, generation) in paths {
            st.inflight.remove(path);
            match outcome {
                ChunkOutcome::Landed => {
                    // Confirmed: the grace window starts now, not at enqueue.
                    // A cancel during the request already removed the
                    // tombstone; do not resurrect it.
                    if let Some(t) = st.tombstones.get_mut(path)
                        && t.generation == *generation
                    {
                        t.confirmed_at = Some(Instant::now());
                    }
                }
                // Cancelled or re-created while the request was in flight: the
                // stale attempt must not touch it.
                ChunkOutcome::Retry => {
                    if st.tombstones.get(path).map(|t| t.generation) == Some(*generation) {
                        retry.push((path.clone(), *generation));
                    }
                }
                ChunkOutcome::Dropped => {
                    if st.tombstones.get(path).map(|t| t.generation) == Some(*generation) {
                        st.tombstones.remove(path);
                        dropped += 1;
                    }
                }
                // Cancelled before the send: the in-flight mark is the only
                // state left to clear (done above), and no retry is wanted.
                ChunkOutcome::Cancelled => {}
            }
        }
        // Re-queue for the next attempt (timer tick or `drain`), not this one,
        // so a failed Hub does not spin.
        st.queue.extend(retry);
        drop(st);

        let done: HashSet<&str> = paths.iter().map(|(path, _)| path.as_str()).collect();
        self.pending.retain(|(path, _)| !done.contains(path.as_str()));
        self.queue.settled.notify_waiters();

        if matches!(outcome, ChunkOutcome::Dropped) {
            error!(
                "PERMANENT remote delete failure, dropping {} delete(s). \
                 The objects may still exist on the Hub and will reappear on a re-list.",
                dropped
            );
        }
    }
}

impl Drop for FlushChunk<'_> {
    fn drop(&mut self) {
        if self.pending.is_empty() {
            return;
        }
        // Aborted mid-batch (shutdown timeout): the Hub may or may not have
        // applied it, but nothing will retry it on this object's behalf and the
        // paths must not stay in flight — treat it as a transient failure so a
        // later flush or `drain` sends them again.
        let pending = std::mem::take(&mut self.pending);
        self.record(&pending, ChunkOutcome::Retry);
    }
}

/// What [`DeleteQueue::drain`] still has to wait for, observed in one lock.
#[derive(Clone, Copy, PartialEq, Eq)]
enum DrainState {
    /// A delete request is inside the Hub: wait for its outcome.
    InFlight,
    /// Deletes are queued but not being sent: retry them.
    Queued,
    /// Nothing queued and nothing in flight.
    Done,
}

#[derive(Clone, Copy)]
enum ChunkOutcome {
    /// The Hub accepted the batch: confirm the tombstones' grace windows.
    Landed,
    /// Transient failure (or an aborted flush): re-queue for another attempt.
    Retry,
    /// The Hub will never accept this delete: drop the tombstone.
    Dropped,
    /// The path was cancelled after the batch was reserved and before its
    /// chunk was sent: no request was made, and nothing is re-queued. It is
    /// still a completion (it leaves `inflight`), so `record` wakes any settle
    /// waiting on the path.
    Cancelled,
}

impl DeleteQueue {
    /// A queue that owns its background retry/debounce loop: it flushes on
    /// enqueue (debounced), retries every `tick`, and sweeps expired tombstones
    /// each pass. Both streaming and advanced mode use this same driver, so
    /// tombstone expiry and transient-retry behave identically in both.
    pub(crate) fn new(hub_client: Arc<dyn HubOps>, runtime: &tokio::runtime::Handle, tick: Duration) -> Arc<Self> {
        let queue = Self::with_grace(hub_client, TOMBSTONE_GRACE);
        queue.spawn_loop(runtime, tick);
        queue
    }

    /// A queue with the given tombstone grace but no background loop. Only
    /// tests use this, driving `flush_now`/`sweep_tombstones_now` directly.
    #[cfg(test)]
    pub(crate) fn direct_with_grace(hub_client: Arc<dyn HubOps>, grace: Duration) -> Arc<Self> {
        Self::with_grace(hub_client, grace)
    }

    fn with_grace(hub_client: Arc<dyn HubOps>, grace: Duration) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(DeleteState::default()),
            hub_client,
            shutdown: Arc::new(AtomicBool::new(false)),
            flush_lock: tokio::sync::Mutex::new(()),
            settled: tokio::sync::Notify::new(),
            next_generation: std::sync::atomic::AtomicU64::new(1),
            wake: Arc::new(tokio::sync::Notify::new()),
            grace,
        })
    }

    fn spawn_loop(self: &Arc<Self>, runtime: &tokio::runtime::Handle, tick: Duration) {
        let weak = Arc::downgrade(self);
        let wake = self.wake.clone();
        runtime.spawn(async move {
            let mut ticker = tokio::time::interval(tick);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                tokio::select! {
                    _ = wake.notified() => {
                        tokio::time::sleep(DELETE_DEBOUNCE).await;
                    }
                    _ = ticker.tick() => {}
                }
                let Some(queue) = weak.upgrade() else { return };
                queue.flush().await;
                queue.sweep_tombstones();
                if queue.shutdown.load(Ordering::Relaxed) && queue.is_idle() {
                    return;
                }
            }
        });
    }

    /// Queue a remote delete, making the path a tombstone so no concurrently
    /// applied listing resurrects it before the delete lands.
    pub(crate) fn enqueue(&self, path: String) {
        let generation = self.next_generation.fetch_add(1, Ordering::Relaxed);
        let mut st = self.state.lock().expect("delete queue poisoned");
        if let Some(t) = st.tombstones.get_mut(&path) {
            // Already tombstoned: only the queued delete needs no change, but
            // the generation must move so an in-flight attempt cannot re-queue
            // a delete that was cancelled and re-enqueued.
            t.generation = generation;
            t.confirmed_at = None;
        } else {
            st.tombstones.insert(
                path.clone(),
                Tombstone {
                    generation,
                    confirmed_at: None,
                },
            );
        }
        // No de-duplication scan here: a backlog of 10k distinct deletes would
        // make each enqueue O(n) (50M comparisons). `flush` dedupes the batch
        // it takes, so duplicates in the queue are harmless. The enqueue-time
        // generation is stored so a stale entry left by a cancelled delete can
        // never be matched against a newer tombstone for the same path.
        st.queue.push((path, generation));
        drop(st);
        self.wake.notify_one();
    }

    /// Register a delete that a caller sends itself (streaming-mode `unlink`):
    /// hide `path` behind a tombstone and mark it in flight, so a concurrent
    /// [`Self::cancel_and_settle`] waits for this request instead of mistaking
    /// it for a queued delete it could cancel and restore. Restoring one would
    /// make the *rename* own the delete: its rollback would re-queue a delete
    /// the unlink already reported as failed, and the background flusher would
    /// then delete the file.
    ///
    /// Only this *path* is marked in flight — unlinks of different paths run
    /// (and are settled) independently, so one stalled request cannot hold up
    /// the rest of the mount.
    ///
    /// The returned handle must be finished with [`DirectDelete::confirm`] or
    /// [`DirectDelete::release`]; dropping it unreported is treated as a
    /// failure.
    pub(crate) fn begin_direct_delete(&self, path: &str) -> DirectDelete<'_> {
        let generation = self.next_generation.fetch_add(1, Ordering::Relaxed);
        {
            let mut st = self.state.lock().expect("delete queue poisoned");
            st.tombstones.insert(
                path.to_string(),
                Tombstone {
                    generation,
                    confirmed_at: None,
                },
            );
            st.inflight.insert(path.to_string());
        }
        DirectDelete {
            queue: self,
            path: path.to_string(),
            generation,
            reported: false,
        }
    }

    /// Cancel any delete state for `path` (the path was re-created through the
    /// mount, or a rename replaced it): the queued entry is dropped at the next
    /// flush because it no longer has a tombstone, and removing the tombstone
    /// stops an in-flight attempt from re-queueing a retry. O(1) — no scan of
    /// the queue.
    #[cfg(test)]
    pub(crate) fn cancel(&self, path: &str) {
        self.state
            .lock()
            .expect("delete queue poisoned")
            .tombstones
            .remove(path);
    }

    /// Cancel the delete for `path` and, if an attempt already took it out of
    /// the queue (or a streaming `unlink` is sending it directly), wait for
    /// that Hub request to finish, so a caller that is about to write the path
    /// again (`create`, `rename`/`link` onto it) does so after the delete
    /// settles instead of racing it.
    ///
    /// The wait is scoped to this path: a settle never blocks on a delete of a
    /// different path, so a slow `unlink` in one directory cannot stall writes
    /// elsewhere. While a request is in flight the state stays untouched: every
    /// caller reusing the path observes it and waits too, so none of them can
    /// re-add the path ahead of the outstanding delete, and none of them
    /// records a claim before knowing what the attempt left behind. A queued
    /// retry that has not been sent is cancelled without any wait.
    ///
    /// Returns what the queue held, so a failed caller can restore exactly that
    /// (never inventing a delete that did not exist).
    pub(crate) async fn cancel_and_settle(&self, path: &str) -> SettledDelete {
        loop {
            // Registered before checking the state, so a completion that lands
            // between the check and the wait is not missed.
            let finished = self.settled.notified();
            tokio::pin!(finished);
            finished.as_mut().enable();
            let settled = {
                let mut st = self.state.lock().expect("delete queue poisoned");
                if st.inflight.contains(path) {
                    // Leave the state alone while the request runs: other
                    // callers must still see it, and our claim must reflect
                    // what the attempt leaves behind.
                    None
                } else {
                    let state = match st.tombstones.remove(path) {
                        None => SettledState::None,
                        Some(t) if t.confirmed_at.is_some() => SettledState::Confirmed,
                        Some(_) => SettledState::Queued,
                    };
                    // Recording the claim in the same critical section as the
                    // tombstone removal is what makes the settle atomic: a
                    // concurrent caller that commits in between (its add
                    // landed, the path now holds its content) must clear this
                    // claim too. Recording it in a second critical section
                    // leaves a window in which that commit clears an empty
                    // stack and the claim pushed afterwards survives to restore
                    // a delete over the replacement.
                    let token = self.next_generation.fetch_add(1, Ordering::Relaxed);
                    st.claims.entry(path.to_string()).or_default().push(Claim {
                        token,
                        state,
                        rolled_back: false,
                    });
                    Some(SettledDelete {
                        path: path.to_string(),
                        token,
                    })
                }
            };
            if let Some(settled) = settled {
                return settled;
            }
            // Waits for any delete completion; a wake for another path just
            // re-checks ours and waits again.
            finished.await;
        }
    }

    /// Forget the settle claims for `settled.path` after the caller's remote
    /// operation landed: the path now holds new content, so no caller that
    /// settled it earlier may restore a delete over it.
    ///
    /// Clearing the whole stack is deliberate — every older claim has been
    /// superseded. Any tombstone currently on the path must go too: it can only
    /// come from a later caller's rollback that ran before our add landed
    /// (they settled a delete we had already cancelled, then failed), and their
    /// re-queued delete would remove the content we just published. Removing
    /// the tombstone also invalidates those queue entries, which are sent only
    /// while their generation still matches.
    pub(crate) fn commit_settled(&self, settled: &SettledDelete) {
        let mut st = self.state.lock().expect("delete queue poisoned");
        st.claims.remove(&settled.path);
        st.tombstones.remove(&settled.path);
    }

    /// Undo [`Self::cancel_and_settle`] after the caller's own remote operation
    /// failed: re-queue a delete that was still pending, or restore the grace
    /// window of one that had already landed.
    ///
    /// The restore is deferred while another caller holds a newer claim on the
    /// path: that caller may still publish new content, and the restored delete
    /// would remove it. When it fails too, the deferred claims are flushed
    /// together and the strongest settled state wins — two overlapping failed
    /// renames over the same destination must still leave the delete `rm`
    /// queued in place. A success instead discards the whole stack, so nothing
    /// is restored.
    pub(crate) fn restore_settled(&self, settled: &SettledDelete) {
        let mut st = self.state.lock().expect("delete queue poisoned");
        let restore = {
            let Some(claims) = st.claims.get_mut(&settled.path) else {
                debug!("delete rollback for {} skipped: a commit superseded it", settled.path);
                return;
            };
            let Some(claim) = claims.iter_mut().find(|c| c.token == settled.token) else {
                debug!("delete rollback for {} skipped: a commit superseded it", settled.path);
                return;
            };
            claim.rolled_back = true;
            if claims.iter().any(|c| !c.rolled_back) {
                debug!(
                    "delete rollback for {} deferred: a newer caller still owns the path",
                    settled.path
                );
                return;
            }
            claims
                .iter()
                .map(|c| c.state)
                .fold(SettledState::None, SettledState::merge)
        };
        st.claims.remove(&settled.path);
        if restore == SettledState::None {
            return;
        }
        // A tombstone that reappeared since we settled belongs to a newer delete
        // (another `rm` after our settle). Leave it alone: overwriting it would
        // change its generation and strand the delete its queued entry carries.
        let mut re_queued = false;
        if !st.tombstones.contains_key(&settled.path) {
            let generation = self.next_generation.fetch_add(1, Ordering::Relaxed);
            let confirmed_at = (restore == SettledState::Confirmed).then(Instant::now);
            st.tombstones.insert(
                settled.path.clone(),
                Tombstone {
                    generation,
                    confirmed_at,
                },
            );
            if restore == SettledState::Queued {
                // Re-insert both the tombstone and the queued entry so the
                // batch flush sends it again.
                st.queue.push((settled.path.clone(), generation));
                re_queued = true;
            }
        }
        drop(st);
        if re_queued {
            self.wake.notify_one();
        }
    }

    /// True while `path` is tombstoned and its delete has not been confirmed
    /// yet (still queued, in flight, or waiting for a retry).
    #[cfg(test)]
    pub(crate) fn is_pending_delete(&self, path: &str) -> bool {
        self.state
            .lock()
            .expect("delete queue poisoned")
            .tombstones
            .get(path)
            .is_some_and(|t| t.confirmed_at.is_none())
    }

    /// True while `path` is a pending/grace tombstone. Readers treat such a
    /// path as absent so a pre-delete listing cannot bring it back.
    pub(crate) fn is_tombstoned(&self, path: &str) -> bool {
        self.state
            .lock()
            .expect("delete queue poisoned")
            .tombstones
            .contains_key(path)
    }

    /// Snapshot the tombstoned paths. Listing reconciliation takes this once
    /// per directory instead of locking the map for every entry.
    pub(crate) fn tombstones_snapshot(&self) -> std::collections::HashSet<String> {
        self.state
            .lock()
            .expect("delete queue poisoned")
            .tombstones
            .keys()
            .cloned()
            .collect()
    }

    #[cfg(test)]
    pub(crate) fn queued_paths_for_test(&self) -> Vec<String> {
        self.state
            .lock()
            .expect("delete queue poisoned")
            .queue
            .iter()
            .map(|(path, _)| path.clone())
            .collect()
    }

    #[cfg(test)]
    pub(crate) fn queued_paths_empty_for_test(&self) -> bool {
        self.is_idle()
    }

    /// Whether `path` is marked in flight. A cancelled path must stay marked
    /// until it is reported: only the reporting step may clear it, and that is
    /// also what wakes a settle waiting on it.
    #[cfg(test)]
    pub(crate) fn is_inflight_for_test(&self, path: &str) -> bool {
        self.state
            .lock()
            .expect("delete queue poisoned")
            .inflight
            .contains(path)
    }

    /// Take the whole queue and mark it in flight, exactly like [`Self::flush`]'s
    /// reservation scope, without sending anything. Lets a test park a settle on
    /// a reserved path and then drive [`Self::skip_for_test`] on it.
    #[cfg(test)]
    pub(crate) fn reserve_for_test(&self) -> Reserved {
        let mut st = self.state.lock().expect("delete queue poisoned");
        let batch: Reserved = std::mem::take(&mut st.queue);
        for (path, _) in &batch {
            st.inflight.insert(path.clone());
        }
        batch
    }

    /// Report `reserved` through the same path [`Self::flush`] uses: paths whose
    /// tombstone is gone are skipped, the rest are recorded as landed.
    #[cfg(test)]
    pub(crate) fn skip_for_test(&self, reserved: &[(String, u64)]) {
        let mut chunk = FlushChunk {
            queue: self,
            pending: Vec::new(),
        };
        let (send, cancelled) = self.separate_cancelled(reserved);
        if !cancelled.is_empty() {
            chunk.record(&cancelled, ChunkOutcome::Cancelled);
        }
        if !send.is_empty() {
            chunk.record(&send, ChunkOutcome::Landed);
        }
    }

    /// Nothing queued and no attempt in flight.
    fn is_idle(&self) -> bool {
        let st = self.state.lock().expect("delete queue poisoned");
        st.queue.is_empty() && st.inflight.is_empty()
    }

    /// Drop confirmed tombstones past their grace period. Pending tombstones
    /// (delete still queued or retrying) never expire: the path is not deleted
    /// yet, so expiring it would let the next listing resurrect the file.
    fn sweep_tombstones(&self) {
        let now = Instant::now();
        let grace = self.grace;
        let mut st = self.state.lock().expect("delete queue poisoned");
        st.tombstones.retain(|_, t| match t.confirmed_at {
            Some(at) => now.duration_since(at) < grace,
            None => true,
        });
    }

    #[cfg(test)]
    pub(crate) fn sweep_tombstones_now(&self) {
        self.sweep_tombstones();
    }

    /// Flush the queue as one or more Hub batch calls.
    ///
    /// A transient failure (5xx, rate limit, transport) is re-queued for the
    /// next retry. A permanent failure (403/404/413/507: the Hub will never
    /// accept this delete) is dropped, its tombstone removed, and logged
    /// loudly — retrying it forever would hide the path and keep the batch
    /// stuck.
    async fn flush(&self) {
        let _attempt = self.flush_lock.lock().await;

        // Take the queue and mark every path in flight in ONE critical section.
        // Two things depend on that:
        // - a settle must never observe a path as "still queued": its tombstone
        //   removal here makes the entry drop, or it sees the in-flight mark and
        //   waits for this request;
        // - `drain`'s "queue and in-flight both empty" observation must be
        //   sound, so nothing may be taken-but-unmarked (see `FlushChunk`).
        //
        // Duplicates are collapsed and entries whose tombstone is gone or
        // carries a different generation are dropped (cancelled: re-created or
        // renamed over), comparing the *enqueue-time* generation.
        let mut chunk_guard = {
            let mut st = self.state.lock().expect("delete queue poisoned");
            if st.queue.is_empty() {
                return;
            }
            let queued: Vec<(String, u64)> = std::mem::take(&mut st.queue);
            let mut seen = HashSet::with_capacity(queued.len());
            let batch: Vec<(String, u64)> = queued
                .into_iter()
                // Filter by generation *before* deduping: an earlier stale
                // entry for the path must not shadow the current enqueue.
                .filter(|(path, generation)| {
                    st.tombstones
                        .get(path)
                        .is_some_and(|t| t.confirmed_at.is_none() && t.generation == *generation)
                })
                .filter(|(path, _)| seen.insert(path.clone()))
                .collect();
            if batch.is_empty() {
                return;
            }
            for (path, _) in &batch {
                st.inflight.insert(path.clone());
            }
            FlushChunk {
                queue: self,
                pending: batch,
            }
        };
        debug!("delete queue: flushing {} remote delete(s)", chunk_guard.pending.len());

        // Chunk the Hub calls so a huge `rm -rf` cannot exceed the API's
        // per-request op limit. The paths stay marked in flight between chunks,
        // so the invariant above holds for the whole batch.
        while !chunk_guard.pending.is_empty() {
            let reserved: Reserved = chunk_guard.pending.iter().take(DELETE_CHUNK_SIZE).cloned().collect();
            // Drop any path cancelled since the batch was reserved. Because the
            // whole batch is marked in flight (not just the chunk about to be
            // sent), the tombstone re-check has to happen here.
            let (send, cancelled) = self.separate_cancelled(&reserved);
            // A skipped path leaves `inflight` without a Hub call; reporting it
            // through `record` is what wakes a settle that is waiting on it.
            if !cancelled.is_empty() {
                chunk_guard.record(&cancelled, ChunkOutcome::Cancelled);
            }
            if !send.is_empty() {
                let ops: Vec<BatchOp> = send
                    .iter()
                    .map(|(path, _)| BatchOp::DeleteFile { path: path.clone() })
                    .collect();
                let outcome = match self.hub_client.batch_operations(&ops).await {
                    Ok(()) => ChunkOutcome::Landed,
                    // Only an explicit non-retryable HTTP status is permanent; an
                    // error with no status (transport, unwrapped) is retried rather
                    // than dropping a delete we might still land.
                    Err(e) if e.status().is_some() && !e.is_transient() => {
                        error!("batch remote delete rejected: {}", e);
                        ChunkOutcome::Dropped
                    }
                    Err(e) => {
                        error!("batch remote delete failed, will retry: {}", e);
                        ChunkOutcome::Retry
                    }
                };
                chunk_guard.record(&send, outcome);
            }
        }
    }

    /// Split a reserved chunk into the paths still wanted and the ones whose
    /// tombstone was cancelled since the batch was reserved.
    ///
    /// The cancelled paths still carry their in-flight mark; the caller reports
    /// them through [`FlushChunk::record`], which clears the mark and wakes any
    /// settle waiting on them.
    fn separate_cancelled(&self, reserved: &[(String, u64)]) -> (Reserved, Reserved) {
        let st = self.state.lock().expect("delete queue poisoned");
        let mut send = Vec::with_capacity(reserved.len());
        let mut cancelled = Vec::new();
        for (path, generation) in reserved {
            if st
                .tombstones
                .get(path)
                .is_some_and(|t| t.confirmed_at.is_none() && t.generation == *generation)
            {
                send.push((path.clone(), *generation));
            } else {
                cancelled.push((path.clone(), *generation));
            }
        }
        (send, cancelled)
    }

    /// Flush the queue and stop the loop (shutdown path), retrying a transient
    /// failure a bounded number of times.
    ///
    /// A single attempt is not enough: shutdown is the last chance to land a
    /// delete the caller already saw succeed (`rm` returns once the local entry
    /// is gone and the delete is queued). If the batch is rejected here, nothing
    /// retries it — the background loop is exiting and the process is about to
    /// close the mount — so the object would silently stay on the Hub.
    ///
    /// Waits for any delete already inside the Hub too, including a streaming
    /// direct delete, which no longer holds the flush lock.
    pub(crate) async fn drain(&self) {
        self.shutdown.store(true, Ordering::Relaxed);
        let mut attempts = 0;
        loop {
            // Armed before the attempt: a completion that races it must not be
            // missed, and a failed attempt notifies no one.
            let finished = self.settled.notified();
            tokio::pin!(finished);
            finished.as_mut().enable();
            self.flush().await;
            match self.idle_state() {
                // A delete is still inside the Hub (a streaming `unlink`, or a
                // batch another flush attempt started): wait for its outcome,
                // then flush whatever it re-queued.
                DrainState::InFlight => finished.await,
                // One observation of the state, so a path a flush just took out
                // of the queue is either back in it or visible as in flight —
                // never invisible between two separate checks.
                DrainState::Queued => {
                    // The attempt failed transiently and nothing else will
                    // retry it: this is shutdown, and the background loop is
                    // exiting.
                    attempts += 1;
                    if attempts >= DRAIN_ATTEMPTS {
                        warn!(
                            "{} remote delete(s) still queued after {} drain attempt(s); abandoning them at shutdown",
                            self.queued_len(),
                            attempts
                        );
                        return;
                    }
                    // The Hub call itself was the backoff; just let other tasks
                    // run.
                    tokio::task::yield_now().await;
                }
                DrainState::Done => return,
            }
        }
    }

    /// Which of the three drain states the queue is in, observed atomically.
    fn idle_state(&self) -> DrainState {
        let st = self.state.lock().expect("delete queue poisoned");
        if !st.inflight.is_empty() {
            DrainState::InFlight
        } else if !st.queue.is_empty() {
            DrainState::Queued
        } else {
            DrainState::Done
        }
    }

    fn queued_len(&self) -> usize {
        self.state.lock().expect("delete queue poisoned").queue.len()
    }

    /// Flush now without entering the shutdown state (used by callers that
    /// already drive a loop: the FlushManager's flush cycle).
    pub(crate) async fn flush_now(&self) {
        self.flush().await;
    }
}

pub(crate) struct FlushManager {
    tx: Mutex<Option<mpsc::UnboundedSender<FlushSignal>>>,
    handle: Mutex<Option<tokio::task::JoinHandle<()>>>,
    errors: Arc<Mutex<HashMap<u64, String>>>,
    /// Remote deletes (retry + tombstones), drained each flush cycle and at
    /// shutdown. Shared with the flush loop.
    delete_queue: Arc<DeleteQueue>,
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
        // The queue owns its own retry/debounce loop (same as streaming mode),
        // so tombstones expire and transient deletes retry even when
        // `--flush-interval-ms` is 0 and the FlushManager loop is otherwise idle.
        let delete_queue = DeleteQueue::new(hub_client.clone(), runtime, RETRY_INTERVAL);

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
        let bg_deletes = delete_queue.clone();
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
            delete_queue,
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

    /// Handle shared with the flush loop and `VirtualFs` (tombstone checks).
    pub(crate) fn delete_queue_handle(&self) -> Arc<DeleteQueue> {
        self.delete_queue.clone()
    }

    /// Flush all queued remote deletes in a single batch API call. Used by
    /// callers that just want to drain opportunistically (`rmdir`); shutdown
    /// must use [`Self::drain`] instead, or a transient failure at teardown
    /// leaves the delete queued with no one left to retry it.
    pub(crate) async fn flush_deletes(&self) {
        self.delete_queue.flush_now().await;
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
            // Drain remaining queued deletes within whatever time is left.
            // `drain` (not a single `flush_deletes` attempt): a transient
            // failure here must be retried while the deadline allows, or a
            // `rm` that already returned success to the caller would leave the
            // object on the Hub — the process exits right after this and the
            // background retry loop is gone.
            let remaining = deadline.saturating_duration_since(Instant::now());
            run_blocking(|| {
                runtime.block_on(async {
                    if tokio::time::timeout(remaining, self.delete_queue.drain()).await.is_err() {
                        warn!("Remote-delete drain exceeded shutdown timeout; abandoning queued deletes.");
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
    delete_queue: Arc<DeleteQueue>,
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
        delete_queue.flush_now().await;

        // Extract dirty inode IDs (Tick signals carry no inode).
        let dirty_inos: Vec<u64> = signals
            .into_iter()
            .filter_map(|sig| match sig {
                FlushSignal::Dirty(ino) => Some(ino),
                FlushSignal::Tick => None,
            })
            .collect();

        if !dirty_inos.is_empty() {
            info!("Flushing batch of {} dirty file(s)", dirty_inos.len());
            flush_batch(
                dirty_inos,
                xet_sessions.clone(),
                &staging,
                &*hub_client,
                &inodes,
                &flush_errors,
            )
            .await;
        }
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
}

#[allow(clippy::too_many_arguments)]
async fn flush_batch(
    pending: Vec<u64>,
    xet_sessions: Arc<dyn XetOps>,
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
                })
            })
            .collect()
    };

    if to_flush.is_empty() {
        // Drop guards before gc — gc_one acquires the same per-inode locks.
        drop(_staging_guards);
        // Still reclaim if other clean staging files pushed us over budget.
        staging.gc(inodes).await;
        return;
    }

    // Upload in chunks (xet-core opens all staging files of a session) and run
    // the chunks CONCURRENTLY: a chunk's cost is dominated by its one session
    // finalize (a network round-trip), so overlapping them amortizes the
    // per-file finalize across the batch instead of paying it once per chunk.
    // Each chunk uploads disjoint staging files (guarded above); results are
    // collected per chunk index so ordering into the Hub commit is unchanged.
    // Small in tests so the scheduling/fail-fast logic is exercised with a
    // handful of files (and file descriptors).
    #[cfg(not(test))]
    const UPLOAD_CHUNK_SIZE: usize = 500;
    #[cfg(test)]
    const UPLOAD_CHUNK_SIZE: usize = 2;
    #[cfg(not(test))]
    const UPLOAD_CONCURRENCY: usize = 8;
    #[cfg(test)]
    const UPLOAD_CONCURRENCY: usize = 2;
    let mut upload_results = Vec::with_capacity(to_flush.len());

    let mut next_chunk = 0usize;
    let mut inflight: tokio::task::JoinSet<(usize, Result<Vec<XetFileInfo>>)> = tokio::task::JoinSet::new();
    let chunk_count = to_flush.len().div_ceil(UPLOAD_CHUNK_SIZE);
    let mut ordered: Vec<Option<Result<Vec<XetFileInfo>>>> = (0..chunk_count).map(|_| None).collect();
    // First failure aborts the batch: scheduling more chunks would keep the
    // staging locks held (and the network busy) for uploads whose results are
    // discarded, delaying the writers waiting on those files.
    let mut failed = false;
    while next_chunk < chunk_count || !inflight.is_empty() {
        // `failed` gates new work only: chunks already in flight are awaited
        // so their staging reads finish before the locks are dropped.
        while !failed && next_chunk < chunk_count && inflight.len() < UPLOAD_CONCURRENCY {
            let base = next_chunk * UPLOAD_CHUNK_SIZE;
            let end = (base + UPLOAD_CHUNK_SIZE).min(to_flush.len());
            let paths: Vec<PathBuf> = to_flush[base..end].iter().map(|i| i.staging_path.clone()).collect();
            let bytes: u64 = to_flush[base..end].iter().map(|i| i.size).sum();
            let xet = xet_sessions.clone();
            let idx = next_chunk;
            next_chunk += 1;
            inflight.spawn(async move {
                let refs: Vec<&Path> = paths.iter().map(|p| p.as_path()).collect();
                (idx, upload_with_timeout(xet.as_ref(), &refs, bytes).await)
            });
        }
        match inflight.join_next().await {
            Some(Ok((idx, result))) => {
                failed |= result.is_err();
                ordered[idx] = Some(result);
            }
            Some(Err(join_err)) => {
                // A panicked upload task: fail the whole batch.
                failed = true;
                warn!("upload task failed: {join_err}");
            }
            None => break,
        }
    }
    if failed {
        let msg = "upload failed: not all batch chunks uploaded".to_string();
        // Surface the concrete error of the first failed chunk.
        let detail = ordered
            .iter()
            .flatten()
            .find_map(|r| r.as_ref().err().map(|e| e.to_string()));
        let msg = match detail {
            Some(e) => format!("upload failed: {e}"),
            None => msg,
        };
        error!("Batch upload failed, aborting flush: {}", msg);
        let mut errs = flush_errors.lock().expect("flush_errors poisoned");
        for item in &to_flush {
            errs.insert(item.ino, msg.clone());
        }
        return;
    }

    for (chunk_idx, result) in ordered.into_iter().enumerate() {
        let chunks_len = (to_flush.len() - chunk_idx * UPLOAD_CHUNK_SIZE).min(UPLOAD_CHUNK_SIZE);
        match result.expect("every chunk produced a result") {
            Ok(results) => {
                assert_eq!(
                    results.len(),
                    chunks_len,
                    "upload_files returned {} results for {} inputs",
                    results.len(),
                    chunks_len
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

    if upload_results.is_empty() {
        return;
    }

    let mtime_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64;

    // Hub API requires all adds before all deletes.
    let mut ops = Vec::new();
    let mut delete_ops = Vec::new();
    let mut unchanged = vec![false; to_flush.len()];

    for (i, (item, file_info)) in to_flush.iter().zip(upload_results.iter()).enumerate() {
        if item.pending_deletes.is_empty() && item.prev_xet_hash.as_deref() == Some(file_info.hash()) {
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
        ops.push(BatchOp::AddFile {
            path: item.full_path.clone(),
            xet_hash: file_info.hash().to_string(),
            mtime: mtime_ms,
            content_type: None,
        });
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
            }
        }
    }

    let gc_count = staging.gc(inodes).await;

    let changed_count = unchanged.iter().filter(|u| !**u).count();
    let unchanged_count = unchanged.len() - changed_count;
    info!(
        "Batch flush completed: {} file(s) committed, {} unchanged, {} staging file(s) reclaimed",
        changed_count, unchanged_count, gc_count
    );
}
