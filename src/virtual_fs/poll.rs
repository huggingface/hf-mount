use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant, SystemTime};

use futures::stream::{FuturesUnordered, StreamExt};
use tracing::{debug, info, warn};

use crate::error::Error;
use crate::follow::{FollowChange, FollowEvent, FollowOp};
use crate::hub_api::HubOps;

use super::inode::{self, InodeKind, InodeTable, ROOT_INODE};
use super::{InvalKind, Invalidator};

/// Exponential backoff shared by the remote-change loops: `base * 2^exp`,
/// with the exponent capped so a Hub that keeps failing with 401 (token
/// expired) or a transient status (429/5xx — polling harder only feeds the
/// storm and starves interactive lookups of quota) is retried at most every
/// `base * 64` (32 min for the 30s poll interval, ~10 min for the 10s
/// live-follow connect retry).
struct Backoff {
    base: Duration,
    exp: u32,
}

impl Backoff {
    const MAX_EXP: u32 = 6;

    fn new(base: Duration) -> Self {
        Self { base, exp: 0 }
    }

    /// Delay for the next attempt at the current level.
    fn delay(&self) -> Duration {
        self.base.saturating_mul(1u32 << self.exp)
    }

    /// Delay to sleep now, then escalate for the attempt after it.
    fn next(&mut self) -> Duration {
        let delay = self.delay();
        self.exp = (self.exp + 1).min(Self::MAX_EXP);
        delay
    }

    /// Ceiling for server-hinted waits in this loop.
    fn max_delay(&self) -> Duration {
        self.base.saturating_mul(1u32 << Self::MAX_EXP)
    }

    fn is_backing_off(&self) -> bool {
        self.exp > 0
    }

    fn reset(&mut self) {
        self.exp = 0;
    }
}

/// Queue the kernel invalidation for a file whose remote metadata changed.
/// An inode with open handles may have an in-flight read holding its folio
/// locks; a full page invalidation would block in the kernel waiting on
/// that lock and deadlock against the read (#195), so such inodes get an
/// attribute-only invalidation that never touches pages.
fn queue_file_invalidation(inode_table: &InodeTable, ino: u64, inos_to_invalidate: &mut Vec<(u64, InvalKind)>) {
    let kind = if inode_table.has_open_handles(ino) {
        InvalKind::AttrOnly
    } else {
        InvalKind::Pages
    };
    inos_to_invalidate.push((ino, kind));
}

/// Drop a remotely deleted file from the inode table and queue the parent
/// directory + inode invalidations. Returns the parent directory, or `None`
/// when the inode is gone, dirty (local writes take precedence until flushed)
/// or being renamed (the deletion is the rename's own commit).
fn remove_remote_file(
    inode_table: &mut InodeTable,
    ino: u64,
    inos_to_invalidate: &mut Vec<(u64, InvalKind)>,
) -> Option<u64> {
    let (parent_ino, name) = match inode_table.get(ino) {
        Some(entry) if inode_table.is_held_locally(entry) => return None,
        Some(entry) => (entry.parent, entry.name.clone()),
        None => return None,
    };
    inos_to_invalidate.push((parent_ino, InvalKind::Pages));
    // Decide the invalidation kind while the inode is still in the table.
    queue_file_invalidation(inode_table, ino, inos_to_invalidate);
    if inode_table.has_open_handles(ino) {
        // Unlink the pathname but keep the inode as orphan (nlink=0)
        // so open handles can still read/fstat. release() will clean
        // up the orphan. Without this, the file stays visible by name
        // and a recreated file at the same path would collide.
        inode_table.unlink_one(parent_ino, &name);
        debug!("Remote deletion of ino={ino}: unlinked path, kept orphan (open handles)");
    } else {
        inode_table.remove(ino);
    }
    Some(parent_ino)
}

/// A bucket has no directory objects: a directory exists only while a file
/// sits under it. After a remote deletion in `dir_ino`, walk up while the
/// directory may have lost its last file (no file child left, or not listed
/// at all) and drop the listing of each loaded parent, so the next re-list
/// prunes the vanished directory. Stops at the first directory that still
/// holds a file, at a directory created by a local `mkdir`, or at a directory
/// an earlier walk of the same batch already went through (`visited`).
fn invalidate_vanished_dir_parents(
    inode_table: &InodeTable,
    mut dir_ino: u64,
    visited: &mut HashSet<u64>,
    dirs_to_invalidate: &mut HashSet<u64>,
) {
    while dir_ino != ROOT_INODE && visited.insert(dir_ino) {
        let Some(entry) = inode_table.get(dir_ino) else { return };
        if entry.created_locally {
            return;
        }
        if entry.children_loaded() && entry.has_non_dir_child() {
            return;
        }
        if inode_table.is_children_loaded(entry.parent) {
            dirs_to_invalidate.insert(entry.parent);
        }
        dir_ino = entry.parent;
    }
}

/// Outcome of one `poll_round`.
pub(super) struct PollRound {
    /// A listing failed with a status the caller should back off on
    /// (401/transient).
    pub backoff_error: Option<Error>,
    /// Every loaded prefix was listed or confirmed deleted, so the inode
    /// table now mirrors the remote for the directories it has loaded.
    pub complete: bool,
}

/// Statuses that should slow the poll loop down: expired token (401) or any
/// transient failure (rate limit / server overload) where re-polling at full
/// rate only makes things worse.
fn should_back_off(e: &Error) -> bool {
    matches!(e.status(), Some(401)) || e.is_transient()
}

/// A rate limit sets a lower bound on the next poll, even with a short poll interval.
fn poll_delay(delay: Duration, error: &Error) -> Duration {
    if error.status() == Some(429) {
        return delay.max(error.retry_after().unwrap_or_default());
    }
    delay
}

impl super::VirtualFs {
    /// Background task: polls Hub API tree listing to detect remote changes.
    ///
    /// `listing_concurrency` caps concurrent tree-listing requests per poll
    /// round. Without this, every loaded directory prefix is fetched in
    /// parallel, which produces a thundering-herd burst against the Hub API
    /// and triggers 504s on large mounts (e.g. transformers/docs). It is also
    /// the main knob to throttle hf-mount's load on the Hub `/api` endpoint
    /// when many mounts share the same upstream (e.g. Spaces).
    pub(super) async fn poll_remote_changes(
        hub_client: Arc<dyn HubOps>,
        inodes: Arc<RwLock<InodeTable>>,
        negative_cache: Arc<RwLock<HashMap<String, Instant>>>,
        invalidator: Invalidator,
        interval: Option<Duration>,
        listing_concurrency: usize,
        live_follow: bool,
    ) {
        // None forces a full fan-out next round; primed with an initial probe so
        // a freshly mounted source doesn't redundantly re-list once.
        let mut last_revision = match hub_client.probe_revision().await {
            Ok(rev) => Some(rev),
            Err(e) => {
                if e.status() == Some(429)
                    && let Some(delay) = e.retry_after()
                {
                    warn!("Initial revision probe saw {e}; waiting {delay:?}");
                    tokio::time::sleep(delay).await;
                }
                None
            }
        };

        // Prefer the Hub's bucket live-follow SSE feed: while the stream is
        // healthy, per-file changes are applied as they happen and the
        // probe + fan-out below never runs. `follow_remote_changes` returns
        // only when the feed is unusable for this source (older Hub
        // deployment, repo source, refused subscribe) — then the interval
        // poll below takes over unchanged. The follow loop uses the probe
        // above as its own baseline and doesn't re-probe before the first
        // connect.
        if live_follow {
            Self::follow_remote_changes(
                &hub_client,
                &inodes,
                &negative_cache,
                &invalidator,
                listing_concurrency,
                &mut last_revision,
            )
            .await;
        }
        let Some(interval) = interval else {
            warn!(
                "Live-follow feed unavailable for this source and polling is disabled; remote changes won't be detected"
            );
            return;
        };
        if live_follow {
            info!("Live-follow feed unavailable for this source; using interval polling");
        }

        // Slows the rounds down while the Hub keeps failing (401 or transient
        // statuses); reset as soon as we see a successful round.
        let mut backoff = Backoff::new(interval);
        let mut delay = interval;
        loop {
            tokio::time::sleep(delay).await;
            delay = interval;

            match hub_client.probe_revision().await {
                Ok(rev) => {
                    // A successful probe means the Hub recovered: reset the
                    // backoff even when the revision is unchanged, otherwise a
                    // healthy-but-quiet mount stays at the max poll interval
                    // until the next remote change.
                    if backoff.is_backing_off() {
                        info!("Revision probe recovered, resetting backoff");
                        backoff.reset();
                    }
                    if last_revision.as_ref() == Some(&rev) {
                        debug!("Revision unchanged ({rev}); skipping tree fan-out");
                        continue;
                    }
                    debug!("Revision changed to {rev}; running full poll");
                    last_revision = Some(rev);
                }
                Err(e) => {
                    if should_back_off(&e) {
                        backoff.next();
                        delay = poll_delay(backoff.delay(), &e);
                        warn!("Revision probe saw {e}; backing off next poll to {delay:?}");
                        continue;
                    }
                    warn!("Revision probe failed, falling back to full poll: {e}");
                }
            }

            let round =
                Self::poll_round(&hub_client, &inodes, &negative_cache, &invalidator, listing_concurrency).await;
            if let Some(e) = round.backoff_error {
                if e.status() == Some(429) {
                    // Retry the skipped prefixes even if the revision hasn't moved.
                    last_revision = None;
                }
                backoff.next();
                delay = poll_delay(backoff.delay(), &e);
                warn!("Remote poll saw {e}; backing off next poll to {delay:?}");
            } else if backoff.is_backing_off() {
                info!("Remote poll recovered, resetting backoff");
                backoff.reset();
            }
        }
    }

    /// One full reconcile round: list every loaded directory prefix and diff
    /// the result against the inode table.
    pub(super) async fn poll_round(
        hub_client: &Arc<dyn HubOps>,
        inodes: &Arc<RwLock<InodeTable>>,
        negative_cache: &Arc<RwLock<HashMap<String, Instant>>>,
        invalidator: &Invalidator,
        listing_concurrency: usize,
    ) -> PollRound {
        // Only poll directories the user has actually visited (children_loaded).
        // This avoids fetching the entire tree for large repos where most
        // directories have never been accessed.
        let mut pending = VecDeque::from(inodes.read().expect("inodes poisoned").loaded_dir_prefixes());
        let mut in_flight = FuturesUnordered::new();
        let mut all_entries = Vec::new();
        let mut polled_prefixes = HashSet::new();
        let mut failed_prefixes = Vec::new();
        let mut backoff_error = None;
        let mut rate_limit: Option<Error> = None;
        let mut pending_at_reset = None;
        loop {
            // After a 429, drain requests already in flight without starting any more.
            while rate_limit.is_none()
                && in_flight.len() < listing_concurrency
                && let Some(prefix) = pending.pop_front()
            {
                in_flight.push(async move {
                    let result = hub_client.list_tree_for_poll(&prefix).await;
                    (prefix, result)
                });
            }
            let Some((prefix, result)) = in_flight.next().await else {
                if let Some(e) = rate_limit.take() {
                    // Keep completed listings across windows. If a whole window
                    // made no progress, let the outer loop handle the backoff.
                    if let Some(delay) = e.retry_after()
                        && pending_at_reset != Some(pending.len())
                    {
                        pending_at_reset = Some(pending.len());
                        warn!(
                            "Remote poll saw HTTP 429; resuming {} prefixes in {delay:?}",
                            pending.len()
                        );
                        tokio::time::sleep(delay).await;
                        continue;
                    }
                    backoff_error = Some(e);
                }
                break;
            };
            match result {
                Ok(entries) => {
                    polled_prefixes.insert(prefix);
                    all_entries.extend(entries);
                }
                Err(e) if e.status() == Some(429) => {
                    pending.push_back(prefix);
                    if rate_limit
                        .as_ref()
                        .is_none_or(|previous| previous.retry_after() < e.retry_after())
                    {
                        rate_limit = Some(e);
                    }
                }
                Err(e) => {
                    warn!("Remote poll failed for prefix '{prefix}': {e}");
                    if should_back_off(&e) {
                        backoff_error = Some(e);
                    }
                    failed_prefixes.push(prefix);
                }
            }
        }
        // For failed prefixes, check if the parent was polled successfully
        // and the dir no longer appears in its listing. If so, the dir was
        // deleted remotely — mark it as polled so its files get cleaned up.
        // Sort by depth (parents first) so nested deletions cascade correctly.
        failed_prefixes.sort_by_key(|p| p.matches('/').count());
        for failed in &failed_prefixes {
            let parent = failed.rsplit_once('/').map_or("", |(p, _)| p);
            if polled_prefixes.contains(parent) {
                let dir_still_exists = all_entries
                    .iter()
                    .any(|e| e.entry_type == "directory" && e.path == *failed);
                if !dir_still_exists {
                    info!("Remote directory deletion detected: {}", failed);
                    polled_prefixes.insert(failed.clone());
                }
            }
        }
        // A failed prefix that wasn't confirmed deleted leaves its files
        // unreconciled this round.
        let complete = pending.is_empty() && failed_prefixes.iter().all(|p| polled_prefixes.contains(p));
        Self::apply_poll_diff(all_entries, &polled_prefixes, inodes, negative_cache, invalidator);
        PollRound {
            backoff_error,
            complete,
        }
    }

    /// Drive the bucket live-follow SSE feed (see `crate::follow`). Returns
    /// only when the feed is unusable for this source — not served (repo
    /// source, older Hub, non-SSE answer), a bare subscribe refused (400),
    /// or streams that keep ending before `ready` — so the caller can fall
    /// back to interval polling; every other failure retries here with
    /// exponential backoff. While a stream is healthy this fully replaces
    /// the periodic probe + fan-out.
    ///
    /// Resume protocol: reconnect with the last received cursor (the server
    /// resumes strictly after it). Without one, re-probe `updatedAt`: if the
    /// bucket moved since `last_revision`, one full poll round reconciles
    /// (retried until complete), then the subscription starts from the fresh
    /// `updatedAt` (`since=`) so nothing between the round and the
    /// subscription is missed.
    async fn follow_remote_changes(
        hub_client: &Arc<dyn HubOps>,
        inodes: &Arc<RwLock<InodeTable>>,
        negative_cache: &Arc<RwLock<HashMap<String, Instant>>>,
        invalidator: &Invalidator,
        listing_concurrency: usize,
        last_revision: &mut Option<String>,
    ) {
        /// Where the next subscription resumes from.
        enum Resume {
            /// Strictly after this server cursor.
            Cursor(String),
            /// From `last_revision` (`since=`), after a probe + reconcile.
            Since,
            /// Live only: the server refused `since=`. One-shot — the next
            /// session goes back to `Since` so a dropped stream reconciles.
            Live,
        }
        /// Base delay while the feed keeps failing (connect error,
        /// incomplete reconcile, stream dead before `ready`), escalated by
        /// [`Backoff`] and reset by a `ready`.
        const RETRY_BASE: Duration = Duration::from_secs(10);
        /// Minimum pause before any reconnect, server-directed included, so a
        /// pod rotating clients in a tight loop can't drive a hot loop.
        const RECONNECT_FLOOR: Duration = Duration::from_secs(1);
        /// Streams that connect but end without ever sending `ready` (a
        /// buffering proxy hitting the read timeout, a pod closing on accept)
        /// this many times in a row mean the feed is unusable here.
        const MAX_SESSIONS_WITHOUT_READY: u32 = 3;

        let mut resume = Resume::Since;
        // The caller primed `last_revision` right before the first connect;
        // only re-probe there if that priming failed.
        let mut skip_probe = last_revision.is_some();
        let mut backoff = Backoff::new(RETRY_BASE);
        let mut sessions_without_ready: u32 = 0;
        loop {
            if matches!(resume, Resume::Since) && !std::mem::take(&mut skip_probe) {
                match hub_client.probe_revision().await {
                    Ok(rev) => {
                        if last_revision.as_ref() != Some(&rev) {
                            debug!("live-follow: no cursor and revision moved; running a full poll round");
                            let round =
                                Self::poll_round(hub_client, inodes, negative_cache, invalidator, listing_concurrency)
                                    .await;
                            if !round.complete {
                                let mut delay = backoff.next();
                                if let Some(e) = &round.backoff_error {
                                    delay = poll_delay(delay, e);
                                    warn!("live-follow: reconcile failed with {e}; retrying in {delay:?}");
                                } else {
                                    warn!("live-follow: reconcile round incomplete; retrying in {delay:?}");
                                }
                                tokio::time::sleep(delay).await;
                                continue;
                            }
                        }
                        *last_revision = Some(rev);
                    }
                    Err(e) if e.status() == Some(429) => {
                        let delay = poll_delay(backoff.next(), &e);
                        warn!("live-follow: revision probe saw {e}; retrying in {delay:?}");
                        tokio::time::sleep(delay).await;
                        continue;
                    }
                    Err(e) => debug!("live-follow: revision probe failed ({e}); resuming from the last known one"),
                }
            }
            let (cursor, since) = match &resume {
                Resume::Cursor(c) => (Some(c.as_str()), None),
                Resume::Since => (None, last_revision.as_deref()),
                Resume::Live => (None, None),
            };
            let mut stream = match hub_client.follow_events(cursor, since).await {
                Ok(Some(stream)) => stream,
                // Repo source, older Hub deployment, or a non-SSE answer: the
                // feed will not appear mid-mount, fall back for good.
                Ok(None) => return,
                // The server refused the request itself. A refused resume
                // point (cursor encoding changed by a deploy, `since` too
                // old/unparseable) is retried one step further back; a bare
                // subscribe refused means the feed isn't usable here.
                Err(e) if e.status() == Some(400) => {
                    resume = match resume {
                        Resume::Cursor(_) => Resume::Since,
                        Resume::Since => Resume::Live,
                        Resume::Live => {
                            warn!("live-follow: subscribe refused ({e}); falling back to polling");
                            return;
                        }
                    };
                    warn!("live-follow: resume point refused ({e}); re-subscribing further back");
                    continue;
                }
                Err(e) => {
                    let delay = e
                        .retry_after()
                        .map(|hint| hint.min(backoff.max_delay()))
                        .unwrap_or_else(|| backoff.next());
                    warn!("live-follow: connect failed ({e}); retrying in {delay:?}");
                    tokio::time::sleep(delay).await;
                    continue;
                }
            };
            // A session is healthy once the server sent `ready`; reset and
            // reconnect are server-directed ends and count as healthy too.
            let mut got_ready = false;
            let healthy = loop {
                match stream.next_event().await {
                    // An absent cursor on ready/reconnect means the feed has
                    // seen no change yet: keep the current resume point.
                    Ok(Some(FollowEvent::Ready { cursor: c })) => {
                        debug!("live-follow: ready (cursor={c:?})");
                        if let Some(c) = c {
                            resume = Resume::Cursor(c);
                        }
                        got_ready = true;
                        backoff.reset();
                        sessions_without_ready = 0;
                    }
                    Ok(Some(FollowEvent::Changes { cursor: c, changes })) => {
                        debug!("live-follow: applying {} change(s)", changes.len());
                        Self::apply_follow_changes(&changes, inodes, negative_cache, invalidator);
                        resume = Resume::Cursor(c);
                    }
                    Ok(Some(FollowEvent::Reset)) => {
                        info!("live-follow: resume point older than the server buffer; re-listing");
                        resume = Resume::Since;
                        break true;
                    }
                    Ok(Some(FollowEvent::Reconnect { cursor: c })) => {
                        debug!("live-follow: server asked to reconnect (cursor={c:?})");
                        if let Some(c) = c {
                            resume = Resume::Cursor(c);
                        }
                        break true;
                    }
                    // Any other end of stream (TCP close, read timeout after
                    // missed pings, transport error) = reconnect with the
                    // last cursor received.
                    Ok(None) => {
                        debug!("live-follow: stream ended; reconnecting");
                        break got_ready;
                    }
                    Err(e) => {
                        warn!("live-follow: stream error ({e}); reconnecting");
                        break got_ready;
                    }
                }
            };
            if matches!(resume, Resume::Live) {
                resume = Resume::Since;
            }
            if healthy {
                tokio::time::sleep(RECONNECT_FLOOR).await;
                continue;
            }
            // Ended before `ready` without the server directing it: the feed
            // isn't healthy. Back off, and give up on it after a few in a row.
            sessions_without_ready += 1;
            if sessions_without_ready >= MAX_SESSIONS_WITHOUT_READY {
                warn!("live-follow: {sessions_without_ready} streams ended before `ready`; falling back to polling");
                return;
            }
            let delay = backoff.next();
            warn!("live-follow: stream ended before `ready`; reconnecting in {delay:?}");
            tokio::time::sleep(delay).await;
        }
    }

    /// Apply one live-follow `changes` batch.
    ///
    /// v1 semantics, mirroring what `apply_poll_diff` derives from a full
    /// re-list — but per changed path instead of per loaded directory:
    /// - Files already materialized in the inode table are updated/removed
    ///   in place through the same mutation primitives as the poll diff
    ///   (including the open-handles `AttrOnly` invalidation rule from #195)
    ///   so content hand-off doesn't wait for a TTL. Dirty inodes are never
    ///   touched — local writes win until flushed.
    /// - Every other path (not materialized, or a directory) drops the
    ///   cached listing of its nearest *loaded* ancestor directory
    ///   (`invalidate_children`), so the next lookup/readdir re-lists just
    ///   that directory. In-place mutations keep the listing consistent, so
    ///   a hot directory isn't re-listed on every batch.
    /// - `add`/`update` clear negative-cache entries for the path and every
    ///   ancestor, so a consumer that probed the path before it existed sees
    ///   it on the next lookup instead of after `--negative-ttl-ms`.
    pub(super) fn apply_follow_changes(
        changes: &[FollowChange],
        inodes: &Arc<RwLock<InodeTable>>,
        negative_cache: &Arc<RwLock<HashMap<String, Instant>>>,
        invalidator: &Invalidator,
    ) {
        let mut inos_to_invalidate: Vec<(u64, InvalKind)> = Vec::new();
        let mut dirs_to_invalidate: HashSet<u64> = HashSet::new();
        // Directories that lost a file: checked once the whole batch is applied.
        let mut emptied_dirs: HashSet<u64> = HashSet::new();
        let mut applied: Vec<(&str, &str)> = Vec::new();
        {
            let mut inode_table = inodes.write().expect("inodes poisoned");
            for change in changes {
                let materialized = inode_table
                    .get_by_path(&change.path)
                    .filter(|e| e.kind == InodeKind::File)
                    .map(|e| (e.inode, e.is_dirty()));
                let Some((ino, is_dirty)) = materialized else {
                    // Not materialized: an entry appeared or vanished in the
                    // nearest existing ancestor directory (possibly behind an
                    // intermediate dir we never listed), so its cached listing
                    // is stale. Unloaded dirs need nothing: their first listing
                    // will be fresh.
                    let (dir_ino, _) = inode_table.nearest_dir_ancestor(&change.path);
                    if inode_table.is_children_loaded(dir_ino) {
                        dirs_to_invalidate.insert(dir_ino);
                    }
                    if change.op == FollowOp::Delete {
                        emptied_dirs.insert(dir_ino);
                    }
                    continue;
                };
                if is_dirty {
                    continue; // local writes take precedence until flushed
                }
                match change.op {
                    FollowOp::Delete => {
                        if let Some(parent_ino) = remove_remote_file(&mut inode_table, ino, &mut inos_to_invalidate) {
                            applied.push(("deletion", &change.path));
                            emptied_dirs.insert(parent_ino);
                        }
                    }
                    FollowOp::Add | FollowOp::Update => {
                        // An update carries only the fields that changed;
                        // absent fields keep their current value (an omitted
                        // xetHash means "unchanged or not readable with this
                        // token", never "cleared"). A file without a stored
                        // mtime shows its upload time.
                        let uploaded_at = || change.uploaded_at.as_deref().map(crate::hub_api::mtime_from_str);
                        let mtime = match &change.mtime {
                            Some(Some(mtime)) => Some(crate::hub_api::mtime_with_nanos(mtime, change.mtime_nanos)),
                            Some(None) => uploaded_at(),
                            None if change.op == FollowOp::Add => uploaded_at(),
                            None => None,
                        };
                        // `Add` carries the file's full state (absent `mode` means no
                        // stored mode), while `Update` is a partial delta (absent `mode`
                        // means unchanged).
                        let mode = match change.op {
                            FollowOp::Add => Some(change.mode.flatten()),
                            FollowOp::Update => change.mode,
                            FollowOp::Delete => unreachable!(),
                        };
                        let content_changed = change.op == FollowOp::Add
                            || change.xet_hash.is_some()
                            || change.size.is_some()
                            || change.uploaded_at.is_some();
                        if inode_table.merge_remote_file(
                            ino,
                            change.xet_hash.clone(),
                            change.size,
                            mtime,
                            mode,
                            content_changed,
                        ) {
                            if content_changed {
                                queue_file_invalidation(&inode_table, ino, &mut inos_to_invalidate);
                            } else {
                                inos_to_invalidate.push((ino, InvalKind::AttrOnly));
                            }
                            applied.push(("update", &change.path));
                        }
                    }
                }
            }

            let mut visited = HashSet::new();
            for dir_ino in emptied_dirs {
                invalidate_vanished_dir_parents(&inode_table, dir_ino, &mut visited, &mut dirs_to_invalidate);
            }
            for dir_ino in &dirs_to_invalidate {
                inode_table.invalidate_children(*dir_ino);
            }
        }
        for (what, path) in applied {
            info!("live-follow: remote {what} of {path}");
        }

        // An added/updated path must be visible on the next lookup: clear
        // the negative cache for the path and every ancestor dir (any of
        // them may have been probed and cached as missing before existing).
        {
            let mut nc = negative_cache.write().expect("neg_cache poisoned");
            for change in changes.iter().filter(|c| c.op != FollowOp::Delete) {
                if nc.is_empty() {
                    break;
                }
                let mut path: &str = &change.path;
                loop {
                    nc.remove(path);
                    match path.rsplit_once('/') {
                        Some((parent, _)) => path = parent,
                        None => break,
                    }
                }
            }
        }

        // Kernel invalidation outside the lock scope (see apply_poll_diff):
        // directories drop their cached readdir pages so the next readdir
        // re-fetches through the now-invalidated listing.
        if let Some(invalidate) = invalidator.get() {
            for (ino, kind) in &inos_to_invalidate {
                invalidate(*ino, *kind);
            }
            for dir_ino in &dirs_to_invalidate {
                invalidate(*dir_ino, InvalKind::Pages);
            }
        }
    }

    /// Apply a single poll diff: compare remote entries against the inode table,
    /// detect updates/deletions/creations, and invalidate affected directories.
    /// Extracted from the poll loop for testability.
    /// `polled_prefixes`: the set of directory prefixes that were successfully fetched.
    /// Only files under these prefixes are eligible for deletion detection. This prevents
    /// spurious deletions when a prefix fetch fails or when a directory was invalidated
    /// between poll cycles.
    pub(super) fn apply_poll_diff(
        remote_entries: Vec<crate::hub_api::TreeEntry>,
        polled_prefixes: &HashSet<String>,
        inodes: &Arc<RwLock<InodeTable>>,
        negative_cache: &Arc<RwLock<HashMap<String, Instant>>>,
        invalidator: &Invalidator,
    ) {
        let remote_map: HashMap<String, _> = remote_entries
            .iter()
            .filter(|e| e.entry_type == "file")
            .map(|e| (e.path.clone(), e))
            .collect();

        // All remote paths (including directories) for new-entry detection.
        // Non-recursive listings return subdirs as directory entries, not nested file paths.
        let all_remote_paths: HashSet<&str> = remote_entries.iter().map(|e| e.path.as_str()).collect();

        // Take snapshot under lock, then release to avoid blocking VFS ops
        let snapshot = inodes.read().expect("inodes poisoned").file_snapshot();

        // Phase 1: Compute diff (no lock held)
        struct Update {
            ino: u64,
            path: Arc<str>,
            hash: Option<String>,
            etag: Option<String>,
            size: u64,
            mtime: Option<SystemTime>,
            mode: Option<u32>,
            /// False for a metadata-only change (e.g. a remote chmod or
            /// touch): the cached pages stay valid.
            content_changed: bool,
        }
        let mut updates = Vec::new();
        let mut deletions = Vec::new();

        for local in &snapshot {
            let path = &local.path;
            // Skip locally-modified files: local writes take precedence until flushed.
            if local.dirty {
                continue;
            }
            match remote_map.get(path.as_ref()) {
                Some(remote) => {
                    let remote_hash = remote.xet_hash.as_deref();
                    let remote_oid = remote.oid.as_deref();
                    let remote_size = remote.size.unwrap_or(0);
                    // Detect changes via xet_hash (preferred) or oid (= etag).
                    let changed = if local.xet_hash.is_some() || remote_hash.is_some() {
                        remote_hash != local.xet_hash.as_deref()
                    } else {
                        remote_oid != local.etag.as_deref()
                    };

                    let content_changed = changed || remote_size != local.size;
                    let remote_mtime = remote.stored_mtime();
                    let meta_changed = inode::normalize_stored_mode(remote.mode) != local.stored_mode
                        || remote_mtime.is_some_and(|mtime| mtime != local.mtime);

                    if content_changed || meta_changed {
                        let mtime = if content_changed {
                            Some(remote_mtime.unwrap_or_else(SystemTime::now))
                        } else {
                            remote_mtime
                        };
                        updates.push(Update {
                            ino: local.ino,
                            path: path.clone(),
                            hash: remote_hash.map(|s| s.to_string()),
                            etag: remote_oid.map(|s| s.to_string()),
                            size: remote_size,
                            mtime,
                            mode: remote.mode,
                            content_changed,
                        });
                        info!("Remote update detected: {}", path);
                    }
                }
                None => {
                    // Only treat as deleted if the file's parent directory was
                    // successfully polled. Otherwise the file is simply in a dir
                    // whose fetch failed or that was invalidated between cycles.
                    let parent_prefix = path.rsplit_once('/').map_or("", |(p, _)| p);
                    if polled_prefixes.contains(parent_prefix) {
                        info!("Remote deletion detected: {}", path);
                        deletions.push((local.ino, path.clone()));
                    }
                }
            }
        }

        // Phase 2: Apply mutations under lock, collect inodes to invalidate.
        let mut inos_to_invalidate: Vec<(u64, InvalKind)> = Vec::new();
        let dirs_to_invalidate_kernel: Vec<u64>;
        {
            let mut inode_table = inodes.write().expect("inodes poisoned");

            // The diff was computed from a snapshot: an inode renamed since
            // then sits at another path, which the listing says nothing about.
            let at_path =
                |table: &InodeTable, ino: u64, path: &str| table.get(ino).is_some_and(|e| &*e.full_path == path);
            for update in updates {
                if !at_path(&inode_table, update.ino, &update.path) {
                    continue;
                }
                inode_table.update_remote_file(
                    update.ino,
                    update.hash,
                    update.etag,
                    update.size,
                    update.mtime,
                    update.mode,
                );
                if update.content_changed {
                    queue_file_invalidation(&inode_table, update.ino, &mut inos_to_invalidate);
                } else {
                    inos_to_invalidate.push((update.ino, InvalKind::AttrOnly));
                }
            }

            // Re-checked under the write lock by the helper: the inode may
            // have been removed or dirtied since the read-lock snapshot.
            for (ino, path) in &deletions {
                if at_path(&inode_table, *ino, path) {
                    remove_remote_file(&mut inode_table, *ino, &mut inos_to_invalidate);
                }
            }

            // Phase 3: New remote entries (files AND directories) -> invalidate parent dir.
            // Use all_remote_paths (not just files) so new subdirectories also trigger
            // parent invalidation. Only invalidate directories whose children have been
            // loaded — unloaded dirs contain entries that are simply unexplored, not new.
            let mut dirs_to_invalidate = HashSet::new();
            let mut dir_paths_to_invalidate = Vec::new();
            for path in &all_remote_paths {
                if inode_table.get_by_path(path).is_none() {
                    let (dir_ino, dir_path) = inode_table.nearest_dir_ancestor(path);
                    // Only invalidate if this directory was already loaded.
                    // If not loaded, the "missing" file is just unexplored.
                    if inode_table.is_children_loaded(dir_ino) && dirs_to_invalidate.insert(dir_ino) {
                        dir_paths_to_invalidate.push(dir_path.to_string());
                    }
                }
            }
            // Vanished remote subdirectories: a polled directory still lists a
            // subdirectory its fresh listing no longer has (it lost its last file).
            for prefix in polled_prefixes {
                let Some(dir_ino) = inode_table.get_dir_ino(prefix) else {
                    continue;
                };
                let Some(dir) = inode_table.get(dir_ino) else { continue };
                let lists_vanished_dir = dir.children_loaded()
                    && dir.children.iter().any(|c| {
                        inode_table.get(c.ino).is_some_and(|e| {
                            e.kind == InodeKind::Directory
                                && !e.created_locally
                                && !all_remote_paths.contains(e.full_path.as_ref())
                        })
                    });
                if lists_vanished_dir && dirs_to_invalidate.insert(dir_ino) {
                    dir_paths_to_invalidate.push(prefix.clone());
                }
            }

            // Clear cached children so next readdir re-fetches from Hub API,
            // then invalidate kernel page cache (done outside lock).
            dirs_to_invalidate_kernel = dirs_to_invalidate.into_iter().collect();
            for dir_ino in &dirs_to_invalidate_kernel {
                inode_table.invalidate_children(*dir_ino);
            }

            // Invalidate negative cache entries under changed directories
            if !dir_paths_to_invalidate.is_empty() {
                let mut nc = negative_cache.write().expect("neg_cache poisoned");
                for dir_path in &dir_paths_to_invalidate {
                    let prefix = if dir_path.is_empty() {
                        String::new()
                    } else {
                        format!("{}/", dir_path)
                    };
                    nc.retain(|k, _| {
                        if dir_path.is_empty() {
                            false
                        } else {
                            !k.starts_with(&prefix) && k != dir_path
                        }
                    });
                }
            }
        }

        // Phase 4: Invalidate kernel page cache (outside lock scope)
        if let Some(invalidate) = invalidator.get() {
            for (ino, kind) in &inos_to_invalidate {
                invalidate(*ino, *kind);
            }
            // Directories: drop the cached readdir so the next readdir re-fetches.
            // readdir doesn't hold the folio-read locks that make page drops
            // deadlock, so a full invalidation is safe here.
            for dir_ino in &dirs_to_invalidate_kernel {
                invalidate(*dir_ino, InvalKind::Pages);
            }
        }
    }
}
