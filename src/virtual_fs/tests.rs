use std::time::Duration;

use super::inode::ROOT_INODE;
use super::*;
use crate::follow::{FollowChange, FollowEvent, FollowOp};
use crate::hub_api::HeadFileInfo;
use crate::test_mocks::{MockHub, MockXet, TestOpts, make_overlay_test_vfs_with_root, make_test_vfs};

/// Create a fresh overlay temp dir, removing any stale contents from previous runs.
fn fresh_overlay_dir(name: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("hf_overlay_{}_{}", name, std::process::id()));
    if dir.exists() {
        std::fs::remove_dir_all(&dir).expect("failed to clean stale overlay dir");
    }
    std::fs::create_dir_all(&dir).expect("failed to create overlay dir");
    dir
}

fn new_runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap()
}

/// Call VirtualFs::write from a blocking thread (required because write() uses
/// blocking_send() which panics if called from within the tokio runtime).
async fn write_blocking(
    vfs: &std::sync::Arc<VirtualFs>,
    ino: u64,
    fh: u64,
    offset: u64,
    data: &[u8],
) -> VirtualFsResult<u32> {
    let vfs = vfs.clone();
    let data = data.to_vec();
    tokio::task::spawn_blocking(move || vfs.write(ino, fh, offset, &data))
        .await
        .unwrap()
}

/// Poll write_blocking until an in-flight commit rejects the write with EIO
/// (the channel flipped to Committing). Until the flip a write may still
/// legally succeed (it lands ahead of Finish and joins the commit), so this
/// keeps writing from `offset` and returns the offset after the accepted
/// writes.
async fn wait_for_commit_in_flight(vfs: &std::sync::Arc<VirtualFs>, ino: u64, fh: u64, mut offset: u64) -> u64 {
    for _ in 0..200 {
        match write_blocking(vfs, ino, fh, offset, b"more").await {
            Err(err) => {
                assert_eq!(err, libc::EIO);
                return offset;
            }
            Ok(written) => offset += written as u64,
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    panic!("commit never went in flight (writes still accepted)");
}

/// Build a VFS with default settings (simple write mode, bucket source).
fn vfs_simple(
    hub: &std::sync::Arc<MockHub>,
    xet: &std::sync::Arc<MockXet>,
) -> (tokio::runtime::Runtime, std::sync::Arc<VirtualFs>) {
    let rt = new_runtime();
    let vfs = make_test_vfs(hub.clone(), xet.clone(), TestOpts::default(), &rt);
    (rt, vfs)
}

/// Build a VFS with advanced writes enabled.
fn vfs_advanced(
    hub: &std::sync::Arc<MockHub>,
    xet: &std::sync::Arc<MockXet>,
) -> (tokio::runtime::Runtime, std::sync::Arc<VirtualFs>) {
    let rt = new_runtime();
    let vfs = make_test_vfs(
        hub.clone(),
        xet.clone(),
        TestOpts {
            advanced_writes: true,
            ..Default::default()
        },
        &rt,
    );
    (rt, vfs)
}

/// Build a read-only VFS.
fn vfs_readonly(
    hub: &std::sync::Arc<MockHub>,
    xet: &std::sync::Arc<MockXet>,
) -> (tokio::runtime::Runtime, std::sync::Arc<VirtualFs>) {
    let rt = new_runtime();
    let vfs = make_test_vfs(
        hub.clone(),
        xet.clone(),
        TestOpts {
            read_only: true,
            ..Default::default()
        },
        &rt,
    );
    (rt, vfs)
}

/// Build a VFS with the LRU evictor enabled at `soft_limit`.
fn vfs_with_lru(
    hub: &std::sync::Arc<MockHub>,
    xet: &std::sync::Arc<MockXet>,
    soft_limit: usize,
) -> (tokio::runtime::Runtime, std::sync::Arc<VirtualFs>) {
    let rt = new_runtime();
    let vfs = make_test_vfs(
        hub.clone(),
        xet.clone(),
        TestOpts {
            inode_soft_limit: soft_limit,
            ..Default::default()
        },
        &rt,
    );
    (rt, vfs)
}

// ── Commit lifecycle ────────────────────────────────────────────────

/// Open(O_TRUNC) -> write -> flush -> release commits to Hub and clears dirty flag.
#[test]
fn streaming_write_happy_path() {
    let hub = MockHub::new();
    hub.add_file("hello.txt", 100, Some("old_hash"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let attr = vfs.lookup(ROOT_INODE, "hello.txt").await.unwrap();
        let ino = attr.ino;
        let fh = vfs.open(ino, true, true, Some(42)).await.unwrap();

        let written = write_blocking(&vfs, ino, fh, 0, b"hello world").await.unwrap();
        assert_eq!(written, 11);

        vfs.flush(ino, fh, Some(42)).await.unwrap();
        vfs.release(fh).await.unwrap();

        let inodes = vfs.inode_table.read().unwrap();
        let entry = inodes.get(ino).unwrap();
        assert!(!entry.is_dirty());
        assert!(entry.xet_hash.is_some());
    });

    let logs = hub.take_batch_log();
    assert_eq!(logs.len(), 1);
}

/// The whole-file cache counts the bytes reads take from it, not the size of
/// the files it opens. `XetSessions` counts the miss bytes; `MockXet` does not.
#[test]
fn file_cache_counts_the_bytes_read() {
    let hub = MockHub::new();
    let content = vec![b'f'; 4096];
    hub.add_file("big.bin", content.len() as u64, Some("hash1"), None);
    let xet = MockXet::new();
    xet.add_file("hash1", &content);
    let cache_dir = tempfile::tempdir().unwrap();
    let file_cache = crate::file_cache::FileCache::new(cache_dir.path(), 1 << 30).unwrap();
    let rt = new_runtime();
    let opts = TestOpts {
        file_cache: Some(file_cache.clone()),
        ..TestOpts::default()
    };
    let vfs = make_test_vfs(hub.clone(), xet.clone(), opts, &rt);

    rt.block_on(async {
        let ino = vfs.lookup(ROOT_INODE, "big.bin").await.unwrap().ino;

        // First open: a miss, read lazily from remote while the cache fills.
        let fh = vfs.open(ino, false, false, None).await.unwrap();
        let (data, _) = vfs.read(fh, 0, 100).await.unwrap();
        assert_eq!(data.len(), 100);
        vfs.release(fh).await.unwrap();
        for _ in 0..100 {
            if file_cache.contains("hash1").await {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(file_cache.contains("hash1").await, "the background populate finished");

        // Second open: a hit; only the 10 bytes read count, not the 4 KiB file.
        let fh = vfs.open(ino, false, false, None).await.unwrap();
        let (data, _) = vfs.read(fh, 50, 10).await.unwrap();
        assert_eq!(data.len(), 10);
        vfs.release(fh).await.unwrap();

        assert_eq!(file_cache.stats.snapshot(), [1, 1, 10, 0]);
    });
}

/// In streaming mode, unlink of a CLEAN file with open handles follows POSIX
/// unlink-while-open semantics: the entry goes away immediately (remote
/// delete included) and the open handle keeps working until release().
/// This is what object_store writers (Lance, Delta) rely on for staging
/// cleanup and recursive dataset deletes.
#[test]
fn unlink_clean_file_with_open_handle_is_posix() {
    let hub = MockHub::new();
    let content = b"still readable after unlink";
    hub.add_file("clean.txt", content.len() as u64, Some("hash1"), None);
    let xet = MockXet::new();
    xet.add_file("hash1", content);
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let attr = vfs.lookup(ROOT_INODE, "clean.txt").await.unwrap();
        let ino = attr.ino;
        let fh = vfs.open(ino, false, false, Some(42)).await.unwrap();

        vfs.unlink(ROOT_INODE, "clean.txt").await.unwrap();

        // Entry is gone; the remote delete is queued and drained by the
        // background batcher. Handle stays open.
        {
            let inodes = vfs.inode_table.read().unwrap();
            assert!(inodes.lookup_child(ROOT_INODE, "clean.txt").is_none());
        }
        vfs.delete_queue.drain().await;
        let logs = hub.take_batch_log();
        let has_delete = logs
            .iter()
            .flatten()
            .any(|op| matches!(op, BatchOp::DeleteFile { path } if path == "clean.txt"));
        assert!(has_delete, "remote delete sent after drain");
        assert!(vfs.has_open_handles(ino), "open handle survives the unlink");

        // The POSIX promise: the open handle still reads the content.
        let (data, eof) = vfs.read(fh, 0, 100).await.unwrap();
        assert_eq!(&data[..], content);
        assert!(eof);

        vfs.release(fh).await.unwrap();
        assert!(!vfs.has_open_handles(ino));
    });
}

/// In streaming mode, unlink of a DIRTY file with open handles stays blocked:
/// deleting out from under an editor mid-rewrite would silently lose the
/// un-committed bytes (the vim unlink+recreate fallback).
#[test]
fn unlink_blocked_dirty_with_open_handles_streaming() {
    let hub = MockHub::new();
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let (attr, fh) = vfs
            .create(ROOT_INODE, "editing.txt", 0o644, 1000, 1000, Some(42))
            .await
            .unwrap();
        let ino = attr.ino;
        write_blocking(&vfs, ino, fh, 0, b"uncommitted").await.unwrap();

        let err = vfs.unlink(ROOT_INODE, "editing.txt").await.unwrap_err();
        assert_eq!(err, libc::EPERM, "dirty file with open handle stays protected");

        // Commit + close, then the unlink goes through.
        vfs.flush(ino, fh, Some(42)).await.unwrap();
        vfs.release(fh).await.unwrap();
        vfs.unlink(ROOT_INODE, "editing.txt").await.unwrap();
    });
}

/// flush() from a different PID (dup'd fd) defers commit; release() commits.
#[test]
fn flush_deferred_pid_mismatch() {
    let hub = MockHub::new();
    hub.add_file("file.txt", 100, Some("hash1"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let attr = vfs.lookup(ROOT_INODE, "file.txt").await.unwrap();
        let ino = attr.ino;
        let fh = vfs.open(ino, true, true, Some(100)).await.unwrap();
        write_blocking(&vfs, ino, fh, 0, b"data").await.unwrap();

        // Flush from different PID -> deferred
        vfs.flush(ino, fh, Some(200)).await.unwrap();
        assert!(hub.take_batch_log().is_empty());

        // Release commits
        vfs.release(fh).await.unwrap();
        let logs = hub.take_batch_log();
        assert_eq!(logs.len(), 1);
    });
}

/// flush() with zero bytes written defers commit; release() commits the empty file.
#[test]
fn flush_deferred_zero_bytes() {
    let hub = MockHub::new();
    hub.add_file("empty.txt", 100, Some("hash1"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let attr = vfs.lookup(ROOT_INODE, "empty.txt").await.unwrap();
        let ino = attr.ino;
        let fh = vfs.open(ino, true, true, Some(42)).await.unwrap();

        vfs.flush(ino, fh, Some(42)).await.unwrap();
        assert!(hub.take_batch_log().is_empty());

        vfs.release(fh).await.unwrap();
        let logs = hub.take_batch_log();
        assert_eq!(logs.len(), 1);
    });
}

/// CAS streaming writer failure after N bytes surfaces as EIO on next write().
#[test]
fn worker_error_propagates_eio() {
    let hub = MockHub::new();
    hub.add_file("fail.txt", 100, Some("hash1"), None);
    let xet = MockXet::new();
    xet.fail_writer_after(5);
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let attr = vfs.lookup(ROOT_INODE, "fail.txt").await.unwrap();
        let ino = attr.ino;
        let fh = vfs.open(ino, true, true, Some(42)).await.unwrap();

        write_blocking(&vfs, ino, fh, 0, b"hi").await.unwrap();
        write_blocking(&vfs, ino, fh, 2, b"this is too long").await.unwrap();

        tokio::time::sleep(Duration::from_millis(50)).await;

        let result = write_blocking(&vfs, ino, fh, 18, b"more").await;
        assert_eq!(result.unwrap_err(), libc::EIO);

        // release returns EIO because the streaming worker died
        assert_eq!(vfs.release(fh).await.unwrap_err(), libc::EIO);
    });
}

/// Hub batch_operations fails once -> flush returns EIO, release retries successfully.
#[test]
fn hub_commit_fail_retry_in_release() {
    let hub = MockHub::new();
    hub.add_file("retry.txt", 100, Some("hash1"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let attr = vfs.lookup(ROOT_INODE, "retry.txt").await.unwrap();
        let ino = attr.ino;
        let fh = vfs.open(ino, true, true, Some(42)).await.unwrap();
        write_blocking(&vfs, ino, fh, 0, b"data").await.unwrap();

        hub.fail_next_batch(1);
        let result = vfs.flush(ino, fh, Some(42)).await;
        assert_eq!(result.unwrap_err(), libc::EIO);

        // release() retries and succeeds
        vfs.release(fh).await.unwrap();

        let logs = hub.take_batch_log();
        assert_eq!(logs.len(), 1);

        let inodes = vfs.inode_table.read().unwrap();
        let entry = inodes.get(ino).unwrap();
        assert!(!entry.is_dirty());
        assert!(entry.xet_hash.is_some());
    });
}

/// Permanent commit failure on a newly created file removes the inode entirely.
#[test]
fn revert_inode_new_file_removed() {
    let hub = MockHub::new();
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let (attr, fh) = vfs
            .create(ROOT_INODE, "new_file.txt", 0o644, 1000, 1000, Some(42))
            .await
            .unwrap();
        let ino = attr.ino;
        write_blocking(&vfs, ino, fh, 0, b"data").await.unwrap();

        // flush(1) + release attempt(1) + release retry(1) = 3 failures
        hub.fail_next_batch(3);
        let _ = vfs.flush(ino, fh, Some(42)).await;
        // release returns EIO because all commit attempts failed
        assert_eq!(vfs.release(fh).await.unwrap_err(), libc::EIO);

        let inodes = vfs.inode_table.read().unwrap();
        assert!(inodes.get(ino).is_none());
    });
}

/// Permanent commit failure on an overwritten file restores original hash/size.
#[test]
fn revert_inode_overwrite_restored() {
    let hub = MockHub::new();
    hub.add_file("exist.txt", 100, Some("original_hash"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let attr = vfs.lookup(ROOT_INODE, "exist.txt").await.unwrap();
        let ino = attr.ino;
        let fh = vfs.open(ino, true, true, Some(42)).await.unwrap();
        write_blocking(&vfs, ino, fh, 0, b"overwrite").await.unwrap();

        hub.fail_next_batch(3);
        let _ = vfs.flush(ino, fh, Some(42)).await;
        // release returns EIO because all commit attempts failed
        assert_eq!(vfs.release(fh).await.unwrap_err(), libc::EIO);

        let inodes = vfs.inode_table.read().unwrap();
        let entry = inodes.get(ino).unwrap();
        assert!(!entry.is_dirty());
        assert_eq!(entry.xet_hash.as_deref(), Some("original_hash"));
        assert_eq!(entry.size, 100);
    });
}

/// open(O_TRUNC) on a file with a deferred commit awaits the commit via hook.
#[test]
fn commit_hook_notifies_waiting_open() {
    let hub = MockHub::new();
    hub.add_file("file.txt", 100, Some("hash1"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let attr = vfs.lookup(ROOT_INODE, "file.txt").await.unwrap();
        let ino = attr.ino;

        let fh1 = vfs.open(ino, true, true, Some(100)).await.unwrap();
        write_blocking(&vfs, ino, fh1, 0, b"data").await.unwrap();
        vfs.flush(ino, fh1, Some(200)).await.unwrap(); // deferred (pid mismatch)

        let vfs2 = vfs.clone();
        let open_task = tokio::spawn(async move { vfs2.open(ino, true, true, Some(300)).await });

        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(!open_task.is_finished(), "open should be blocked waiting for commit");

        // Release fulfills the commit hook, unblocking the second open
        vfs.release(fh1).await.unwrap();

        let fh2 = open_task.await.unwrap().unwrap();
        vfs.release(fh2).await.unwrap();
    });
}

/// Second flush() after a successful commit is a no-op (idempotent).
#[test]
fn flush_idempotent_on_committed() {
    let hub = MockHub::new();
    hub.add_file("file.txt", 100, Some("hash1"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let attr = vfs.lookup(ROOT_INODE, "file.txt").await.unwrap();
        let ino = attr.ino;
        let fh = vfs.open(ino, true, true, Some(42)).await.unwrap();
        write_blocking(&vfs, ino, fh, 0, b"data").await.unwrap();

        vfs.flush(ino, fh, Some(42)).await.unwrap();
        vfs.flush(ino, fh, Some(42)).await.unwrap(); // idempotent

        let logs = hub.take_batch_log();
        assert_eq!(logs.len(), 1); // only one batch

        vfs.release(fh).await.unwrap();
    });
}

/// release() without prior flush() still commits the streaming write.
#[test]
fn release_commits_without_flush() {
    let hub = MockHub::new();
    hub.add_file("file.txt", 100, Some("hash1"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let attr = vfs.lookup(ROOT_INODE, "file.txt").await.unwrap();
        let ino = attr.ino;
        let fh = vfs.open(ino, true, true, Some(42)).await.unwrap();
        write_blocking(&vfs, ino, fh, 0, b"data").await.unwrap();

        vfs.release(fh).await.unwrap();

        let logs = hub.take_batch_log();
        assert_eq!(logs.len(), 1);

        let inodes = vfs.inode_table.read().unwrap();
        let entry = inodes.get(ino).unwrap();
        assert!(!entry.is_dirty());
    });
}

// ── Rename / Unlink / Rmdir ─────────────────────────────────────────

/// Rename to the same path is a no-op (no remote batch ops).
#[test]
fn rename_noop_same_path() {
    let hub = MockHub::new();
    hub.add_file("file.txt", 100, Some("hash1"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let _ = vfs.lookup(ROOT_INODE, "file.txt").await.unwrap();
        vfs.rename(ROOT_INODE, "file.txt", ROOT_INODE, "file.txt", false)
            .await
            .unwrap();
        assert!(hub.take_batch_log().is_empty());
    });
}

/// RENAME_NOREPLACE with an existing destination returns EEXIST.
#[test]
fn rename_noreplace_eexist() {
    let hub = MockHub::new();
    hub.add_file("a.txt", 10, Some("h1"), None);
    hub.add_file("b.txt", 20, Some("h2"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let _ = vfs.lookup(ROOT_INODE, "a.txt").await.unwrap();
        let _ = vfs.lookup(ROOT_INODE, "b.txt").await.unwrap();
        let result = vfs.rename(ROOT_INODE, "a.txt", ROOT_INODE, "b.txt", true).await;
        assert_eq!(result.unwrap_err(), libc::EEXIST);
    });
}

/// Moving a directory into its own subtree returns EINVAL (cycle detection).
#[test]
fn rename_cycle_detection() {
    let hub = MockHub::new();
    hub.add_dir("parent");
    hub.add_dir("parent/child");
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let parent_attr = vfs.lookup(ROOT_INODE, "parent").await.unwrap();
        let child_attr = vfs.lookup(parent_attr.ino, "child").await.unwrap();

        let result = vfs.rename(ROOT_INODE, "parent", child_attr.ino, "parent", false).await;
        assert_eq!(result.unwrap_err(), libc::EINVAL);
    });
}

/// `rm -rf dst && mv src dst` must still delete `dst/old`.
///
/// With `dst/old` unlinked and the old `dst` directory removed, `dst` exists
/// only locally when `src` is renamed onto it. The rename re-adds `dst/new`
/// and deletes `src/new`; it must NOT drop the pending delete for `dst/old`
/// (the previous prefix cancel did, leaving that object on the Hub).
#[test]
fn rename_does_not_cancel_destination_files_it_does_not_recreate() {
    let hub = MockHub::new();
    hub.add_file("src/new", 10, Some("h_new"), None);
    hub.add_file("dst/old", 10, Some("h_old"), None);
    let xet = MockXet::new();
    // Advanced mode: unlink queues the delete and removes the local entry, so
    // `dst` is empty locally while its delete is still pending.
    let (rt, vfs) = vfs_advanced(&hub, &xet);

    rt.block_on(async {
        let src = vfs.lookup(ROOT_INODE, "src").await.unwrap();
        let dst = vfs.lookup(ROOT_INODE, "dst").await.unwrap();
        vfs.lookup(src.ino, "new").await.unwrap();
        vfs.lookup(dst.ino, "old").await.unwrap();

        // `rm -rf dst`: unlink dst/old and leave the delete queued, then move
        // src onto the now-empty dst.
        vfs.unlink(dst.ino, "old").await.unwrap();
        assert!(vfs.delete_queue.is_tombstoned("dst/old"));
        vfs.rename(ROOT_INODE, "src", ROOT_INODE, "dst", false).await.unwrap();

        vfs.delete_queue.drain().await;
        let all_ops: Vec<BatchOp> = hub.take_batch_log().into_iter().flatten().collect();
        let deleted = |path: &str| {
            all_ops
                .iter()
                .any(|op| matches!(op, BatchOp::DeleteFile { path: p } if p == path))
        };
        assert!(deleted("src/new"), "rename must delete the source path: {all_ops:?}");
        assert!(!deleted("dst/new"), "the destination add must not be deleted");
        assert!(
            deleted("dst/old"),
            "the old destination file must still be deleted: {all_ops:?}"
        );
    });
}

/// `rm a && mv b a` must re-create `a`: the pending delete for `a` has to be
/// cancelled before the rename's add lands, not only in the local phase.
#[test]
fn rename_cancels_a_pending_delete_for_the_path_it_recreates() {
    let hub = MockHub::new();
    hub.add_file("a", 10, Some("h_a"), None);
    hub.add_file("b", 20, Some("h_b"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_advanced(&hub, &xet);

    rt.block_on(async {
        vfs.lookup(ROOT_INODE, "a").await.unwrap();
        vfs.lookup(ROOT_INODE, "b").await.unwrap();

        // Queue (but do not flush) the delete of `a`, as `rm a` would.
        vfs.unlink(ROOT_INODE, "a").await.unwrap();
        let q = vfs.flush_manager.as_ref().unwrap().delete_queue_handle();
        assert!(q.is_tombstoned("a"));

        vfs.rename(ROOT_INODE, "b", ROOT_INODE, "a", false).await.unwrap();
        assert!(!q.is_tombstoned("a"), "the rename re-creates `a`");

        q.flush_now().await;
        let all_ops: Vec<BatchOp> = hub.take_batch_log().into_iter().flatten().collect();
        assert!(
            !all_ops
                .iter()
                .any(|op| matches!(op, BatchOp::DeleteFile { path } if path == "a")),
            "the re-created path must not be deleted: {all_ops:?}"
        );
        assert!(
            all_ops
                .iter()
                .any(|op| matches!(op, BatchOp::AddFile { path, .. } if path == "a")),
            "the rename add must have been sent"
        );
    });
}

/// Renaming a dirty file (advanced mode) records old path in pending_deletes
/// instead of sending immediate remote batch ops.
#[test]
fn rename_dirty_file_pending_deletes() {
    let hub = MockHub::new();
    hub.add_file("old.txt", 100, Some("hash1"), None);
    let xet = MockXet::new();
    xet.add_file("hash1", b"original content for download");
    let (rt, vfs) = vfs_advanced(&hub, &xet);

    rt.block_on(async {
        let attr = vfs.lookup(ROOT_INODE, "old.txt").await.unwrap();
        let ino = attr.ino;

        let fh = vfs.open(ino, true, false, Some(42)).await.unwrap();
        write_blocking(&vfs, ino, fh, 0, b"modified").await.unwrap();

        vfs.rename(ROOT_INODE, "old.txt", ROOT_INODE, "new.txt", false)
            .await
            .unwrap();

        {
            let inodes = vfs.inode_table.read().unwrap();
            let entry = inodes.get(ino).unwrap();
            assert!(entry.pending_deletes.contains(&"old.txt".to_string()));
            assert_eq!(entry.full_path.as_ref(), "new.txt");
        }

        assert!(hub.take_batch_log().is_empty());

        vfs.release(fh).await.unwrap();
    });
}

/// Renaming a directory sends batch add+delete for each clean descendant file.
#[test]
fn rename_dir_clean_descendants_batch() {
    let hub = MockHub::new();
    hub.add_dir("src");
    hub.add_file("src/a.txt", 10, Some("ha"), None);
    hub.add_file("src/b.txt", 20, Some("hb"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let _ = vfs.lookup(ROOT_INODE, "src").await.unwrap();
        let src_attr = vfs.lookup(ROOT_INODE, "src").await.unwrap();
        let _ = vfs.lookup(src_attr.ino, "a.txt").await.unwrap();
        let _ = vfs.lookup(src_attr.ino, "b.txt").await.unwrap();

        vfs.rename(ROOT_INODE, "src", ROOT_INODE, "dst", false).await.unwrap();

        let logs = hub.take_batch_log();
        assert_eq!(logs.len(), 1);
        assert_eq!(logs[0].len(), 4); // 2 adds + 2 deletes

        let inodes = vfs.inode_table.read().unwrap();
        assert!(inodes.get_by_path("dst/a.txt").is_some());
        assert!(inodes.get_by_path("dst/b.txt").is_some());
        assert!(inodes.get_by_path("src/a.txt").is_none());
    });
}

/// Rename of a clean file sends add+delete batch ops and updates inode path.
#[test]
fn rename_clean_file() {
    let hub = MockHub::new();
    hub.add_file("src.txt", 100, Some("hash1"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let attr = vfs.lookup(ROOT_INODE, "src.txt").await.unwrap();
        let ino = attr.ino;

        vfs.rename(ROOT_INODE, "src.txt", ROOT_INODE, "dst.txt", false)
            .await
            .unwrap();

        let logs = hub.take_batch_log();
        assert_eq!(logs.len(), 1);
        assert_eq!(logs[0].len(), 2);

        let inodes = vfs.inode_table.read().unwrap();
        let entry = inodes.get(ino).unwrap();
        assert_eq!(entry.full_path.as_ref(), "dst.txt");
        assert_eq!(&*entry.name, "dst.txt");
    });
}

/// Rename without NOREPLACE replaces the destination file, removing its inode.
#[test]
fn rename_replaces_destination() {
    let hub = MockHub::new();
    hub.add_file("src.txt", 10, Some("h_src"), None);
    hub.add_file("dst.txt", 20, Some("h_dst"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let src = vfs.lookup(ROOT_INODE, "src.txt").await.unwrap();
        let dst = vfs.lookup(ROOT_INODE, "dst.txt").await.unwrap();
        let src_ino = src.ino;
        let dst_ino = dst.ino;

        vfs.rename(ROOT_INODE, "src.txt", ROOT_INODE, "dst.txt", false)
            .await
            .unwrap();

        // Inode-level check
        {
            let inodes = vfs.inode_table.read().unwrap();
            let entry = inodes.get(src_ino).unwrap();
            assert_eq!(entry.full_path.as_ref(), "dst.txt");
            assert!(inodes.get(dst_ino).is_none());
        }

        // Lookup-level check: src gone, dst resolves to src_ino
        assert_eq!(vfs.lookup(ROOT_INODE, "src.txt").await.unwrap_err(), libc::ENOENT);
        let dst_attr = vfs.lookup(ROOT_INODE, "dst.txt").await.unwrap();
        assert_eq!(dst_attr.ino, src_ino);
    });
}

/// Streaming-mode `unlink` deletes synchronously, so a refused delete fails the
/// unlink with the Hub's errno instead of "succeeding" and never landing. The
/// file stays visible (the tombstone is dropped on failure).
#[test]
fn unlink_remote_fail_is_synchronous_and_keeps_the_file() {
    let hub = MockHub::new();
    hub.add_file("file.txt", 100, Some("hash1"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        vfs.lookup(ROOT_INODE, "file.txt").await.unwrap();

        hub.fail_batch_with_status(403, 1);
        let err = vfs.unlink(ROOT_INODE, "file.txt").await.unwrap_err();
        assert_eq!(err, libc::EACCES, "caller must see the Hub's refusal");

        // The delete did not land: nothing is hidden and nothing is queued.
        assert!(!vfs.delete_queue.is_tombstoned("file.txt"));
        assert!(vfs.delete_queue.queued_paths_empty_for_test());
        vfs.lookup(ROOT_INODE, "file.txt").await.unwrap();
    });
}

/// A transient streaming delete failure maps to EAGAIN (retryable), not EIO.
#[test]
fn unlink_remote_transient_fail_is_eagain() {
    let hub = MockHub::new();
    hub.add_file("file.txt", 100, Some("hash1"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        vfs.lookup(ROOT_INODE, "file.txt").await.unwrap();
        hub.fail_batch_with_status(503, 1);
        assert_eq!(vfs.unlink(ROOT_INODE, "file.txt").await.unwrap_err(), libc::EAGAIN);
        vfs.lookup(ROOT_INODE, "file.txt").await.unwrap();
    });
}

/// A queued delete makes the path a tombstone so a listing fetched before the
/// delete landed cannot re-insert it (the resurrection the reviewer flagged).
#[test]
fn tombstoned_path_is_not_resurrected_by_a_stale_listing() {
    let hub = MockHub::new();
    hub.add_file("gone.txt", 10, Some("hash1"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        // Load the root listing (materializes gone.txt).
        vfs.lookup(ROOT_INODE, "gone.txt").await.unwrap();
        vfs.unlink(ROOT_INODE, "gone.txt").await.unwrap();

        // The Hub still lists the object (the batched delete has not landed).
        // A lookup must not resurrect it while the tombstone is live.
        let err = vfs.lookup(ROOT_INODE, "gone.txt").await.unwrap_err();
        assert_eq!(err, libc::ENOENT);

        // Re-creating the path cancels the tombstone, so it is usable again.
        vfs.create(ROOT_INODE, "gone.txt", 0o644, 1000, 1000, Some(42))
            .await
            .unwrap();
        assert!(!vfs.delete_queue.is_tombstoned("gone.txt"));
        vfs.lookup(ROOT_INODE, "gone.txt").await.unwrap();
    });
}

/// Unlink sends remote delete synchronously in simple mode.
#[test]
fn unlink_sends_remote_delete() {
    let hub = MockHub::new();
    hub.add_file("file.txt", 100, Some("hash1"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let attr = vfs.lookup(ROOT_INODE, "file.txt").await.unwrap();
        let ino = attr.ino;

        vfs.unlink(ROOT_INODE, "file.txt").await.unwrap();

        // Inode is gone locally.
        {
            let inodes = vfs.inode_table.read().unwrap();
            assert!(inodes.get(ino).is_none());
        }

        vfs.delete_queue.drain().await;
        let logs = hub.take_batch_log();
        assert!(!logs.is_empty(), "delete should have been sent to remote");
    });
}

/// Unlink a locally-created file (committed after release) removes inode + sends delete.
#[test]
fn unlink_locally_created_file() {
    let hub = MockHub::new();
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let (attr, fh) = vfs
            .create(ROOT_INODE, "local.txt", 0o644, 1000, 1000, Some(42))
            .await
            .unwrap();
        let ino = attr.ino;
        write_blocking(&vfs, ino, fh, 0, b"data").await.unwrap();
        vfs.release(fh).await.unwrap();

        hub.take_batch_log(); // clear commit log

        vfs.unlink(ROOT_INODE, "local.txt").await.unwrap();

        {
            let inodes = vfs.inode_table.read().unwrap();
            assert!(inodes.get(ino).is_none());
        }

        // Verify a delete batch op was sent to Hub (drained from the batcher).
        vfs.delete_queue.drain().await;
        let logs = hub.take_batch_log();
        assert!(!logs.is_empty(), "unlink should send batch delete");
        let has_delete = logs
            .iter()
            .flatten()
            .any(|op| matches!(op, BatchOp::DeleteFile { path } if path == "local.txt"));
        assert!(has_delete, "expected DeleteFile for local.txt");
    });
}

/// rmdir on a directory with unloaded remote children loads them and returns ENOTEMPTY.
#[test]
fn rmdir_enotempty_lazy_children() {
    let hub = MockHub::new();
    hub.add_dir("mydir");
    hub.add_file("mydir/file.txt", 10, Some("h"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let _ = vfs.lookup(ROOT_INODE, "mydir").await.unwrap();
        let result = vfs.rmdir(ROOT_INODE, "mydir").await;
        assert_eq!(result.unwrap_err(), libc::ENOTEMPTY);
    });
}

/// rmdir on a locally-created empty directory succeeds and removes the inode.
#[test]
fn rmdir_empty_succeeds() {
    let hub = MockHub::new();
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let attr = vfs.mkdir(ROOT_INODE, "empty_dir", 0o755, 1000, 1000).await.unwrap();
        let ino = attr.ino;
        vfs.rmdir(ROOT_INODE, "empty_dir").await.unwrap();

        let inodes = vfs.inode_table.read().unwrap();
        assert!(inodes.get(ino).is_none());
    });
}

/// create() rolls back the inode if the streaming writer fails to initialize.
#[test]
fn create_rollback_streaming_writer_fail() {
    let hub = MockHub::new();
    let xet = MockXet::new();
    xet.fail_next_writer_create();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let result = vfs.create(ROOT_INODE, "fail.txt", 0o644, 1000, 1000, Some(42)).await;
        assert_eq!(result.unwrap_err(), libc::EIO);

        let inodes = vfs.inode_table.read().unwrap();
        assert!(inodes.lookup_child(ROOT_INODE, "fail.txt").is_none());
    });
}

/// create() on an existing file returns EEXIST.
#[test]
fn create_eexist_duplicate() {
    let hub = MockHub::new();
    hub.add_file("exist.txt", 10, Some("h"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let _ = vfs.lookup(ROOT_INODE, "exist.txt").await.unwrap();
        let result = vfs.create(ROOT_INODE, "exist.txt", 0o644, 1000, 1000, Some(42)).await;
        assert_eq!(result.unwrap_err(), libc::EEXIST);
    });
}

/// Two concurrent create() calls for the same name: first succeeds, second gets EEXIST.
#[test]
fn concurrent_create_eexist() {
    let hub = MockHub::new();
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let (_, fh1) = vfs
            .create(ROOT_INODE, "race.txt", 0o644, 1000, 1000, Some(42))
            .await
            .unwrap();
        let result = vfs.create(ROOT_INODE, "race.txt", 0o644, 1000, 1000, Some(43)).await;
        assert_eq!(result.unwrap_err(), libc::EEXIST);
        vfs.release(fh1).await.unwrap();
    });
}

// ── OS junk file filtering ──────────────────────────────────────────

/// create/mkdir/rename reject OS junk file names with EACCES.
#[test]
fn os_junk_files_rejected() {
    let hub = MockHub::new();
    hub.add_file("legit.txt", 10, Some("h"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        for name in [".DS_Store", "._metadata", "Thumbs.db", "desktop.ini", "__MACOSX"] {
            assert_eq!(
                vfs.create(ROOT_INODE, name, 0o644, 1000, 1000, Some(1))
                    .await
                    .unwrap_err(),
                libc::EACCES,
                "create({name})"
            );
            assert_eq!(
                vfs.mkdir(ROOT_INODE, name, 0o755, 1000, 1000).await.unwrap_err(),
                libc::EACCES,
                "mkdir({name})"
            );
        }
        // rename to a junk destination name is also blocked
        let _ = vfs.lookup(ROOT_INODE, "legit.txt").await.unwrap();
        assert_eq!(
            vfs.rename(ROOT_INODE, "legit.txt", ROOT_INODE, ".DS_Store", false)
                .await
                .unwrap_err(),
            libc::EACCES
        );
    });
}

// ── Lookup / revalidation / poll ────────────────────────────────────

/// HEAD failure is silently ignored (graceful degradation, cached data served).
#[test]
fn revalidate_head_fails_graceful() {
    let hub = MockHub::new();
    hub.add_file("file.txt", 100, Some("hash1"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let attr = vfs.lookup(ROOT_INODE, "file.txt").await.unwrap();
        let ino = attr.ino;

        hub.fail_next_head();
        {
            let mut inodes = vfs.inode_table.write().unwrap();
            if let Some(e) = inodes.get_mut(ino) {
                e.last_revalidated = None;
            }
        }

        let attr = vfs.lookup(ROOT_INODE, "file.txt").await.unwrap();
        assert_eq!(attr.size, 100);
    });
}

/// With serve_lookup_from_cache=true, HEAD is skipped within the metadata TTL window.
#[test]
fn lookup_ttl_skips_head_within_window() {
    let hub = MockHub::new();
    hub.add_file("cached.txt", 100, Some("hash1"), None);
    let xet = MockXet::new();
    let rt = new_runtime();
    let vfs = make_test_vfs(
        hub.clone(),
        xet.clone(),
        TestOpts {
            serve_lookup_from_cache: true,
            metadata_ttl: Duration::from_secs(60),
            ..Default::default()
        },
        &rt,
    );

    rt.block_on(async {
        let _ = vfs.lookup(ROOT_INODE, "cached.txt").await.unwrap();

        hub.set_head(
            "cached.txt",
            Some(HeadFileInfo {
                xet_hash: Some("new_hash".to_string()),
                etag: None,
                size: Some(200),
                last_modified: None,
            }),
        );

        // Within TTL: HEAD skipped, stale size returned
        let attr = vfs.lookup(ROOT_INODE, "cached.txt").await.unwrap();
        assert_eq!(attr.size, 100);
    });
}

/// A `lookup(parent, name)` under an unloaded directory resolves the single
/// file via HEAD without listing its siblings — the doc-site workload never
/// calls `readdir`, so paying for a list_tree on every cold lookup would
/// bloat the table with sibling inodes the caller never asked for.
#[test]
fn lookup_uses_head_not_list_tree() {
    let hub = MockHub::new();
    for i in 0..50 {
        hub.add_file(&format!("subdir/file_{i:02}.txt"), 10, Some(&format!("h{i}")), None);
    }
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        // Root is materialized at startup; `subdir` is a lazy directory child.
        let subdir = vfs.lookup(ROOT_INODE, "subdir").await.unwrap();
        assert_eq!(subdir.kind, InodeKind::Directory);

        let pre_list = hub.list_tree_call_count();
        let pre_head = hub.head_file_call_count();
        let pre_len = vfs.inode_table.read().unwrap().len();

        let attr = vfs.lookup(subdir.ino, "file_07.txt").await.unwrap();
        assert_eq!(attr.size, 10);

        assert_eq!(
            hub.list_tree_call_count(),
            pre_list,
            "lookup under an unloaded dir must not trigger list_tree"
        );
        assert_eq!(
            hub.head_file_call_count(),
            pre_head + 1,
            "one HEAD for the point lookup"
        );
        assert_eq!(
            vfs.inode_table.read().unwrap().len(),
            pre_len + 1,
            "only the requested file should be materialized"
        );
    });
}

/// Opening siblings in an unloaded directory never escalates into a full
/// parent listing: each file resolves with a HEAD, so a large directory is not
/// materialized by point lookups. `readdir` is the way to get the one listing
/// that serves every sibling.
#[test]
fn lookup_of_many_siblings_never_lists_the_directory() {
    let hub = MockHub::new();
    for i in 0..20 {
        hub.add_file(&format!("d/f_{i:02}.txt"), 10, Some(&format!("h{i}")), None);
    }
    let xet = MockXet::new();
    let (rt, vfs) = vfs_with_metadata_ttl(&hub, &xet, Duration::from_secs(60));

    rt.block_on(async {
        let dir = vfs.lookup(ROOT_INODE, "d").await.unwrap();
        let pre_list = hub.list_tree_call_count();
        let pre_len = vfs.inode_table.read().unwrap().len();

        for i in 0..20 {
            vfs.lookup(dir.ino, &format!("f_{i:02}.txt")).await.unwrap();
        }

        assert_eq!(
            hub.list_tree_call_count(),
            pre_list,
            "point lookups must not list the directory"
        );
        assert_eq!(
            vfs.inode_table.read().unwrap().len(),
            pre_len + 20,
            "only the requested files are materialized"
        );

        // `readdir` is the explicit way to list once.
        vfs.readdir(dir.ino).await.unwrap();
        assert_eq!(hub.list_tree_call_count(), pre_list + 1);
    });
}

/// A name that is a raw key-prefix of an existing file must not resolve as
/// a directory (`1.manifest` vs the `1.manifest#1` staging convention of
/// object_store writers). The raw-prefix filtering itself lives in
/// `HubApiClient::list_tree` (see `test_strict_descendant_rel`); this covers
/// the consumer side: an empty listing is ENOENT, not a phantom directory.
#[test]
fn lookup_prefix_of_existing_file_is_enoent() {
    let hub = MockHub::new();
    hub.add_file("_versions/1.manifest#1", 10, Some("h"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let dir = vfs.lookup(ROOT_INODE, "_versions").await.unwrap();
        // Load children so the miss goes through the loaded-parent fallback.
        let _ = vfs.readdir(dir.ino).await.unwrap();

        let err = vfs.lookup(dir.ino, "1.manifest").await.unwrap_err();
        assert_eq!(err, libc::ENOENT, "prefix of an existing file is not a directory");

        // The sibling itself still resolves as a plain file.
        let attr = vfs.lookup(dir.ino, "1.manifest#1").await.unwrap();
        assert_eq!(attr.size, 10);
    });
}

/// Missing name under an unloaded parent: HEAD returns 404, list_tree
/// confirms the name isn't there, negative cache is populated, and the
/// follow-up lookup short-circuits without re-hitting the Hub.
#[test]
fn lookup_missing_under_unloaded_parent_populates_negative_cache() {
    let hub = MockHub::new();
    hub.add_file("subdir/exists.txt", 1, Some("h"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let subdir = vfs.lookup(ROOT_INODE, "subdir").await.unwrap();

        let pre_head = hub.head_file_call_count();
        let pre_list = hub.list_tree_call_count();

        let err = vfs.lookup(subdir.ino, "ghost.txt").await.unwrap_err();
        assert_eq!(err, libc::ENOENT);
        // Slow path: HEAD probe + list_tree fallback.
        assert_eq!(hub.head_file_call_count(), pre_head + 1);
        assert_eq!(hub.list_tree_call_count(), pre_list + 1);
        assert!(vfs.negative_cache_check("subdir/ghost.txt"));

        // Second lookup should hit the negative cache: no extra Hub calls.
        let err2 = vfs.lookup(subdir.ino, "ghost.txt").await.unwrap_err();
        assert_eq!(err2, libc::ENOENT);
        assert_eq!(hub.head_file_call_count(), pre_head + 1, "neg-cache should skip HEAD");
        assert_eq!(
            hub.list_tree_call_count(),
            pre_list + 1,
            "neg-cache should skip list_tree"
        );
    });
}

/// A file appears remotely after the parent's listing was cached. A lookup
/// hitting `FastResult::Miss` must re-validate via HEAD and surface the new
/// entry instead of trusting the stale cache.
#[test]
fn lookup_miss_finds_remotely_added_file() {
    let hub = MockHub::new();
    hub.add_file("subdir/known.txt", 5, Some("h_k"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let subdir = vfs.lookup(ROOT_INODE, "subdir").await.unwrap();
        // Warm parent.children_loaded by listing it.
        let _ = vfs.readdir(subdir.ino).await.unwrap();
        assert!(vfs.inode_table.read().unwrap().is_children_loaded(subdir.ino));

        // Simulate a remote concurrent upload after we listed.
        hub.add_file("subdir/freshly_added.txt", 9, Some("h_fresh"), None);
        hub.set_head(
            "subdir/freshly_added.txt",
            Some(HeadFileInfo {
                xet_hash: Some("h_fresh".to_string()),
                etag: None,
                size: Some(9),
                last_modified: None,
            }),
        );

        // Miss arm should HEAD-probe and discover the entry.
        let attr = vfs.lookup(subdir.ino, "freshly_added.txt").await.unwrap();
        assert_eq!(attr.size, 9);
        assert_eq!(attr.kind, InodeKind::File);
    });
}

/// A directory appears remotely after the parent's listing was cached. A
/// lookup hitting `FastResult::Miss` must fall back to the targeted list_tree
/// probe (resolve endpoint returns 404 for dirs) and surface the new entry.
#[test]
fn lookup_miss_finds_remotely_added_dir() {
    let hub = MockHub::new();
    hub.add_file("repo/v1.0.0/file.txt", 3, Some("h_v1"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let repo = vfs.lookup(ROOT_INODE, "repo").await.unwrap();
        // Warm parent.children_loaded; the only known sub-dir is v1.0.0.
        let _ = vfs.readdir(repo.ino).await.unwrap();

        // Simulate a remote upload of a new version directory.
        hub.add_file("repo/v2.0.0/file.txt", 4, Some("h_v2"), None);

        // Miss arm: HEAD on `repo/v2.0.0` returns 404 (it's a dir), list_tree
        // probe finds entries under it, and we insert the dir non-destructively.
        let attr = vfs.lookup(repo.ino, "v2.0.0").await.unwrap();
        assert_eq!(attr.kind, InodeKind::Directory);

        // Sibling listing must still be intact: v1.0.0 should not have been evicted.
        let inodes = vfs.inode_table.read().unwrap();
        assert!(inodes.lookup_child(repo.ino, "v1.0.0").is_some());
    });
}

/// A name absent from a cached parent listing AND from the remote: ENOENT
/// is served and the negative cache short-circuits subsequent lookups.
#[test]
fn lookup_miss_truly_absent_populates_neg_cache() {
    let hub = MockHub::new();
    hub.add_file("subdir/known.txt", 1, Some("h"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let subdir = vfs.lookup(ROOT_INODE, "subdir").await.unwrap();
        let _ = vfs.readdir(subdir.ino).await.unwrap();

        let pre_head = hub.head_file_call_count();
        let pre_list = hub.list_tree_call_count();

        let err = vfs.lookup(subdir.ino, "ghost.txt").await.unwrap_err();
        assert_eq!(err, libc::ENOENT);
        assert_eq!(hub.head_file_call_count(), pre_head + 1, "HEAD probed once");
        assert_eq!(hub.list_tree_call_count(), pre_list + 1, "list_tree probed once");
        assert!(vfs.negative_cache_check("subdir/ghost.txt"));

        // Second lookup should hit neg cache, no extra Hub calls.
        let err2 = vfs.lookup(subdir.ino, "ghost.txt").await.unwrap_err();
        assert_eq!(err2, libc::ENOENT);
        assert_eq!(hub.head_file_call_count(), pre_head + 1);
        assert_eq!(hub.list_tree_call_count(), pre_list + 1);
    });
}

/// unlink seeds the negative cache so a lookup right after — before the
/// remote delete is flushed — doesn't resurrect the file via the new
/// HEAD-on-miss probe.
#[test]
fn unlink_populates_neg_cache() {
    let hub = MockHub::new();
    hub.add_file("doomed.txt", 5, Some("h"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let _ = vfs.lookup(ROOT_INODE, "doomed.txt").await.unwrap();

        vfs.unlink(ROOT_INODE, "doomed.txt").await.unwrap();
        assert!(vfs.negative_cache_check("doomed.txt"));

        // Even though MockHub still has the file (remote delete is async),
        // the lookup must return ENOENT via the negative cache.
        let pre_head = hub.head_file_call_count();
        let err = vfs.lookup(ROOT_INODE, "doomed.txt").await.unwrap_err();
        assert_eq!(err, libc::ENOENT);
        assert_eq!(hub.head_file_call_count(), pre_head, "neg cache should skip HEAD");
    });
}

/// rmdir seeds the negative cache for the removed directory path.
#[test]
fn rmdir_populates_neg_cache() {
    let hub = MockHub::new();
    hub.add_dir("emptydir");
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let _ = vfs.lookup(ROOT_INODE, "emptydir").await.unwrap();
        vfs.rmdir(ROOT_INODE, "emptydir").await.unwrap();
        assert!(vfs.negative_cache_check("emptydir"));
    });
}

/// On a writable mount the children list also holds locally-created entries
/// that have not yet propagated to the remote tree listing. A Miss-arm
/// lookup of a different name must NOT evict those local entries — it should
/// probe the new name in isolation.
#[test]
fn lookup_miss_does_not_evict_local_uploads_on_writable_mount() {
    let hub = MockHub::new();
    let xet = MockXet::new();
    let (rt, vfs) = vfs_advanced(&hub, &xet);

    rt.block_on(async {
        // Locally create + flush a file. After flush it is "clean" but not
        // yet visible in the remote tree listing (Xet propagation gap).
        let (attr, fh) = vfs
            .create(ROOT_INODE, "local_upload.txt", 0o644, 1000, 1000, None)
            .await
            .unwrap();
        write_blocking(&vfs, attr.ino, fh, 0, b"data").await.unwrap();
        vfs.flush(attr.ino, fh, None).await.unwrap();
        vfs.release(fh).await.unwrap();

        // Trigger a Miss-arm lookup for an unrelated name. Old behavior
        // (invalidate + relist) would have dropped local_upload.txt because
        // the mock tree doesn't know about it yet.
        let _ = vfs.lookup(ROOT_INODE, "ghost.txt").await.unwrap_err();

        // The local upload must still resolve.
        let still_there = vfs.lookup(ROOT_INODE, "local_upload.txt").await.unwrap();
        assert_eq!(still_there.ino, attr.ino);
    });
}

/// rename seeds the negative cache for the source path so the HEAD-on-miss
/// probe doesn't resurrect it from a not-yet-flushed remote delete.
#[test]
fn rename_populates_neg_cache_for_old_path() {
    let hub = MockHub::new();
    hub.add_file("src.txt", 3, Some("h"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let _ = vfs.lookup(ROOT_INODE, "src.txt").await.unwrap();
        vfs.rename(ROOT_INODE, "src.txt", ROOT_INODE, "dst.txt", false)
            .await
            .unwrap();
        assert!(vfs.negative_cache_check("src.txt"));

        // Lookup of old path must not resurrect via HEAD.
        let pre_head = hub.head_file_call_count();
        let err = vfs.lookup(ROOT_INODE, "src.txt").await.unwrap_err();
        assert_eq!(err, libc::ENOENT);
        assert_eq!(hub.head_file_call_count(), pre_head, "neg cache should skip HEAD");
    });
}

/// Sequence: point-lookup (HEAD slow path) → readdir on the same parent
/// (list_tree populates `children_loaded`) → re-lookup the file. The HEAD-
/// inserted inode must survive the listing reconciliation and the re-lookup
/// must return the same ino without re-fetching.
#[test]
fn lookup_then_readdir_then_lookup_preserves_inode() {
    let hub = MockHub::new();
    hub.add_file("subdir/keep.txt", 7, Some("h_keep"), None);
    hub.add_file("subdir/sib.txt", 3, Some("h_sib"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let subdir = vfs.lookup(ROOT_INODE, "subdir").await.unwrap();

        // 1. HEAD-based point lookup of one file (parent not listed yet).
        let first = vfs.lookup(subdir.ino, "keep.txt").await.unwrap();
        let inserted_ino = first.ino;
        assert_eq!(first.size, 7);
        assert!(
            !vfs.inode_table.read().unwrap().is_children_loaded(subdir.ino),
            "HEAD path must not flip children_loaded"
        );

        // 2. readdir runs list_tree → reconciles the full listing.
        let entries = vfs.readdir(subdir.ino).await.unwrap();
        let names: std::collections::HashSet<_> = entries.into_iter().map(|e| e.name).collect();
        assert!(names.contains("keep.txt"));
        assert!(names.contains("sib.txt"));
        assert!(vfs.inode_table.read().unwrap().is_children_loaded(subdir.ino));

        // 3. Re-lookup the original file → fast path, same ino, no extra HEAD.
        let pre_head = hub.head_file_call_count();
        let again = vfs.lookup(subdir.ino, "keep.txt").await.unwrap();
        assert_eq!(again.ino, inserted_ino, "inode must be stable across readdir");
        assert_eq!(again.size, 7);
        // Fast path may revalidate via HEAD (TTL-gated); at most one extra call.
        assert!(hub.head_file_call_count() <= pre_head + 1);
    });
}

/// HEAD responses without size can't be trusted for the inode (open_readonly
/// would take the empty-file shortcut), so fall back to list_tree which has
/// the authoritative size from the tree index.
#[test]
fn lookup_falls_back_to_list_when_head_has_no_size() {
    let hub = MockHub::new();
    hub.add_file("sub/sized.txt", 42, Some("h"), None);
    hub.set_head(
        "sub/sized.txt",
        Some(HeadFileInfo {
            xet_hash: Some("h".to_string()),
            etag: None,
            size: None,
            last_modified: None,
        }),
    );
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let sub = vfs.lookup(ROOT_INODE, "sub").await.unwrap();
        let pre_list = hub.list_tree_call_count();
        let attr = vfs.lookup(sub.ino, "sized.txt").await.unwrap();
        assert_eq!(attr.size, 42, "size must come from the listing, not the HEAD");
        assert_eq!(
            hub.list_tree_call_count(),
            pre_list + 1,
            "HEAD without size should trigger a list_tree"
        );
    });
}

/// A cached directory entry under an unloaded parent must be re-resolved
/// rather than served from memory — without a fresh listing we can't tell
/// whether the dir was removed or replaced remotely.
#[test]
fn lookup_rechecks_cached_directory_when_parent_unloaded() {
    let hub = MockHub::new();
    hub.add_file("area/nested/file.txt", 10, Some("h"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let area = vfs.lookup(ROOT_INODE, "area").await.unwrap();
        // Prime `area`'s children so `nested` is in the table.
        let _ = vfs.readdir(area.ino).await.unwrap();
        assert!(vfs.inode_table.read().unwrap().is_children_loaded(area.ino));

        // Invalidate the parent's listing (mirrors what LRU eviction does).
        if let Some(e) = vfs.inode_table.write().unwrap().get_mut(area.ino) {
            e.children_loaded_at = None;
        }

        let pre_list = hub.list_tree_call_count();
        let pre_head = hub.head_file_call_count();

        let nested = vfs.lookup(area.ino, "nested").await.unwrap();
        assert_eq!(nested.kind, InodeKind::Directory);

        // Must re-resolve via the slow path: one HEAD probe (404, it's a dir)
        // and one list_tree to confirm.
        assert_eq!(hub.head_file_call_count(), pre_head + 1);
        assert_eq!(hub.list_tree_call_count(), pre_list + 1);
    });
}

/// If a previously-cached directory has been replaced by a file on the
/// remote, the HEAD slow path must evict the stale dir and expose the new
/// file instead of returning the old cached entry.
#[test]
fn lookup_replaces_stale_directory_with_file_via_head() {
    let hub = MockHub::new();
    hub.add_file("swap/child.txt", 1, Some("h_inner"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        // Cache `swap` as a directory + one child.
        let swap_dir = vfs.lookup(ROOT_INODE, "swap").await.unwrap();
        assert_eq!(swap_dir.kind, InodeKind::Directory);
        let _ = vfs.readdir(swap_dir.ino).await.unwrap();

        // Remote replaces the directory with a file at the same path.
        hub.remove_file("swap/child.txt");
        hub.add_file("swap", 99, Some("h_file"), None);

        // Invalidate root's listing so lookup takes the slow path.
        if let Some(e) = vfs.inode_table.write().unwrap().get_mut(ROOT_INODE) {
            e.children_loaded_at = None;
        }

        let attr = vfs.lookup(ROOT_INODE, "swap").await.unwrap();
        assert_eq!(
            attr.kind,
            InodeKind::File,
            "stale directory must be replaced by the file"
        );
        assert_eq!(attr.size, 99);
    });
}

/// If the stale cached directory has an open file handle on one of its
/// descendants, the HEAD path must NOT evict it — doing so would drop
/// local state still referenced by FUSE. The lookup returns the stale
/// directory entry in place; correctness yields to data safety in this
/// narrow race.
#[test]
fn lookup_preserves_stale_directory_with_open_descendant() {
    let hub = MockHub::new();
    hub.add_file("swap/child.txt", 5, Some("h_inner"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let swap_dir = vfs.lookup(ROOT_INODE, "swap").await.unwrap();
        let _ = vfs.readdir(swap_dir.ino).await.unwrap();

        // Keep a file handle on a descendant of the cached dir.
        let child = vfs.lookup(swap_dir.ino, "child.txt").await.unwrap();
        let fh = vfs.open(child.ino, false, false, None).await.unwrap();

        // Remote swap: dir → file.
        hub.remove_file("swap/child.txt");
        hub.add_file("swap", 99, Some("h_file"), None);

        // Invalidate root's listing so lookup hits the slow path.
        if let Some(e) = vfs.inode_table.write().unwrap().get_mut(ROOT_INODE) {
            e.children_loaded_at = None;
        }

        let attr = vfs.lookup(ROOT_INODE, "swap").await.unwrap();
        // Fallback to list_tree, which keeps the stale dir alive because
        // descendants are still open — safer than losing the open handle.
        assert_eq!(attr.kind, InodeKind::Directory);

        vfs.release(fh).await.unwrap();
    });
}

/// When the HEAD probe returns 404 the name could be a directory — fall
/// back to a full listing so dir traversal still works.
#[test]
fn lookup_falls_back_to_list_for_directory() {
    let hub = MockHub::new();
    hub.add_file("outer/inner/file.txt", 10, Some("h"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let outer = vfs.lookup(ROOT_INODE, "outer").await.unwrap();
        let pre_list = hub.list_tree_call_count();
        let pre_head = hub.head_file_call_count();

        let inner = vfs.lookup(outer.ino, "inner").await.unwrap();
        assert_eq!(inner.kind, InodeKind::Directory);

        assert_eq!(hub.head_file_call_count(), pre_head + 1, "HEAD probed first");
        assert_eq!(
            hub.list_tree_call_count(),
            pre_list + 1,
            "404 on HEAD falls back to a single list_tree"
        );
    });
}

/// Lookup of nonexistent path returns ENOENT and populates the negative cache.
#[test]
fn negative_cache_insert() {
    let hub = MockHub::new();
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let result = vfs.lookup(ROOT_INODE, "nope.txt").await;
        assert_eq!(result.unwrap_err(), libc::ENOENT);
        assert!(vfs.negative_cache_check("nope.txt"));
    });
}

/// A path probed before it exists remotely (consumer ahead of producer) must
/// surface once `negative_ttl` elapses.
#[test]
fn negative_cache_expires_after_negative_ttl() {
    let hub = MockHub::new();
    let xet = MockXet::new();
    let rt = new_runtime();
    let vfs = make_test_vfs(
        hub.clone(),
        xet.clone(),
        TestOpts {
            negative_ttl: Duration::from_millis(50),
            ..Default::default()
        },
        &rt,
    );

    rt.block_on(async {
        assert_eq!(vfs.lookup(ROOT_INODE, "late.txt").await.unwrap_err(), libc::ENOENT);
        assert!(vfs.negative_cache_check("late.txt"));

        // Producer lands the file while the negative entry is still fresh.
        hub.add_file("late.txt", 100, Some("h"), None);
        let pre_head = hub.head_file_call_count();
        assert_eq!(vfs.lookup(ROOT_INODE, "late.txt").await.unwrap_err(), libc::ENOENT);
        assert_eq!(
            hub.head_file_call_count(),
            pre_head,
            "within TTL the neg cache skips HEAD"
        );

        tokio::time::sleep(Duration::from_millis(80)).await;
        assert!(!vfs.negative_cache_check("late.txt"));
        let attr = vfs
            .lookup(ROOT_INODE, "late.txt")
            .await
            .expect("visible after negative_ttl");
        assert_eq!(attr.size, 100);
    });
}

/// update_remote_file() skips dirty inodes (local writes not overwritten by poll).
#[test]
fn poll_dirty_files_skipped() {
    let hub = MockHub::new();
    hub.add_file("dirty.txt", 100, Some("hash1"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let attr = vfs.lookup(ROOT_INODE, "dirty.txt").await.unwrap();
        let ino = attr.ino;

        {
            let mut inodes = vfs.inode_table.write().unwrap();
            inodes.get_mut(ino).unwrap().set_dirty();
        }

        let mut inodes = vfs.inode_table.write().unwrap();
        let updated = inodes.update_remote_file(ino, Some("new_hash".to_string()), None, 999, SystemTime::now());
        assert!(!updated);
        assert_eq!(inodes.get(ino).unwrap().xet_hash.as_deref(), Some("hash1"));
    });
}

// ── Read/write handle management ────────────────────────────────────

/// Streaming write at a non-sequential offset returns EINVAL.
#[test]
fn write_streaming_nonsequential_einval() {
    let hub = MockHub::new();
    hub.add_file("file.txt", 100, Some("hash1"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let attr = vfs.lookup(ROOT_INODE, "file.txt").await.unwrap();
        let fh = vfs.open(attr.ino, true, true, Some(42)).await.unwrap();

        let result = write_blocking(&vfs, attr.ino, fh, 10, b"data").await;
        assert_eq!(result.unwrap_err(), libc::EINVAL);

        vfs.release(fh).await.unwrap();
    });
}

/// write() to a read-only file handle returns EBADF.
#[test]
fn write_readonly_handle_ebadf() {
    let hub = MockHub::new();
    hub.add_file("file.txt", 100, Some("hash1"), None);
    let xet = MockXet::new();
    xet.add_file("hash1", b"hello world test data padding for read");
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let attr = vfs.lookup(ROOT_INODE, "file.txt").await.unwrap();
        let fh = vfs.open(attr.ino, false, false, None).await.unwrap();

        let result = write_blocking(&vfs, attr.ino, fh, 0, b"data").await;
        assert_eq!(result.unwrap_err(), libc::EBADF);

        vfs.release(fh).await.unwrap();
    });
}

/// read() from a streaming (write-only) handle returns EBADF.
#[test]
fn read_streaming_handle_ebadf() {
    let hub = MockHub::new();
    hub.add_file("file.txt", 100, Some("hash1"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let attr = vfs.lookup(ROOT_INODE, "file.txt").await.unwrap();
        let fh = vfs.open(attr.ino, true, true, Some(42)).await.unwrap();

        let result = vfs.read(fh, 0, 10).await;
        assert_eq!(result.unwrap_err(), libc::EBADF);

        vfs.release(fh).await.unwrap();
    });
}

/// read/write with a bogus file handle returns EBADF.
#[test]
fn read_write_invalid_handle_ebadf() {
    let hub = MockHub::new();
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let result = vfs.read(999, 0, 10).await;
        assert_eq!(result.unwrap_err(), libc::EBADF);

        let result = write_blocking(&vfs, 1, 999, 0, b"data").await;
        assert_eq!(result.unwrap_err(), libc::EBADF);
    });
}

/// Opening a remote xet-backed file for read returns correct data via CAS range reads.
#[test]
fn read_remote_file_range() {
    let hub = MockHub::new();
    let content = b"hello world from CAS storage";
    hub.add_file("remote.txt", content.len() as u64, Some("xet_hash_1"), None);
    let xet = MockXet::new();
    xet.add_file("xet_hash_1", content);
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let attr = vfs.lookup(ROOT_INODE, "remote.txt").await.unwrap();
        let fh = vfs.open(attr.ino, false, false, None).await.unwrap();

        let (data, eof) = vfs.read(fh, 0, 100).await.unwrap();
        assert_eq!(&data[..], content);
        assert!(eof);

        vfs.release(fh).await.unwrap();
    });
}

// ── Mode matrix + edge cases ────────────────────────────────────────

/// open(writable) on a read-only VFS returns EROFS.
#[test]
fn open_readonly_fs_erofs() {
    let hub = MockHub::new();
    hub.add_file("file.txt", 100, Some("hash1"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_readonly(&hub, &xet);

    rt.block_on(async {
        let attr = vfs.lookup(ROOT_INODE, "file.txt").await.unwrap();
        let result = vfs.open(attr.ino, true, true, Some(42)).await;
        assert_eq!(result.unwrap_err(), libc::EROFS);
    });
}

/// open(writable, !truncate) in simple mode returns EPERM (append-only semantics).
#[test]
fn open_simple_no_truncate_eperm() {
    let hub = MockHub::new();
    hub.add_file("file.txt", 100, Some("hash1"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let attr = vfs.lookup(ROOT_INODE, "file.txt").await.unwrap();
        let result = vfs.open(attr.ino, true, false, Some(42)).await;
        assert_eq!(result.unwrap_err(), libc::EPERM);
    });
}

/// setattr(size) in simple mode is a silent noop (size unchanged).
#[test]
fn setattr_simple_mode_noop() {
    let hub = MockHub::new();
    hub.add_file("file.txt", 100, Some("hash1"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let attr = vfs.lookup(ROOT_INODE, "file.txt").await.unwrap();
        let result = vfs.setattr(attr.ino, Some(50), None, None, None, None, None).await;
        assert!(result.is_ok(), "ftruncate should succeed (noop)");
        let inodes = vfs.inode_table.read().unwrap();
        let entry = inodes.get(attr.ino).unwrap();
        assert_eq!(entry.size, 100, "size should be unchanged (noop)");
    });
}

/// setattr(size) on an empty file in simple mode is a silent noop.
#[test]
fn setattr_simple_mode_empty_file_noop() {
    let hub = MockHub::new();
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let (attr, _fh) = vfs
            .create(ROOT_INODE, "new.txt", 0o644, 1000, 1000, Some(1))
            .await
            .unwrap();
        // ftruncate(fd, N) in simple mode succeeds but is a noop
        let result = vfs.setattr(attr.ino, Some(100), None, None, None, None, None).await;
        assert!(result.is_ok(), "ftruncate should succeed (noop): {:?}", result);
        let inodes = vfs.inode_table.read().unwrap();
        let entry = inodes.get(attr.ino).unwrap();
        assert_eq!(entry.size, 0, "size should be unchanged (noop)");
    });
}

/// setattr(size) on a directory returns EISDIR.
#[test]
fn setattr_directory_eisdir() {
    let hub = MockHub::new();
    hub.add_dir("mydir");
    let xet = MockXet::new();
    let (rt, vfs) = vfs_advanced(&hub, &xet);

    rt.block_on(async {
        let attr = vfs.lookup(ROOT_INODE, "mydir").await.unwrap();
        let result = vfs.setattr(attr.ino, Some(0), None, None, None, None, None).await;
        assert_eq!(result.unwrap_err(), libc::EISDIR);
    });
}

/// setattr truncate to 0 in advanced mode creates an empty staging file, marks dirty.
#[test]
fn setattr_advanced_truncate_zero() {
    let hub = MockHub::new();
    hub.add_file("file.txt", 100, Some("hash1"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_advanced(&hub, &xet);

    rt.block_on(async {
        let attr = vfs.lookup(ROOT_INODE, "file.txt").await.unwrap();
        let ino = attr.ino;

        let result = vfs.setattr(ino, Some(0), None, None, None, None, None).await.unwrap();
        assert_eq!(result.size, 0);

        let inodes = vfs.inode_table.read().unwrap();
        let entry = inodes.get(ino).unwrap();
        assert!(entry.is_dirty());
        assert!(entry.xet_hash.is_none());
    });
}

/// Regression: truncating an unstaged remote file to 0 must not debit the
/// staging budget for bytes that were never added (it was never staged).
#[test]
fn setattr_truncate_unstaged_does_not_debit_budget() {
    let hub = MockHub::new();
    hub.add_file("file.txt", 100, Some("hash1"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_advanced(&hub, &xet);

    rt.block_on(async {
        let sd = vfs.staging.dir().unwrap();
        // Simulate other live staging files consuming budget.
        sd.resize_bytes(0, 500);
        assert_eq!(sd.bytes_used(), 500);

        let attr = vfs.lookup(ROOT_INODE, "file.txt").await.unwrap();
        // Truncate to 0 without ever staging the remote file.
        vfs.setattr(attr.ino, Some(0), None, None, None, None, None)
            .await
            .unwrap();

        // The 500 bytes belonging to other files must remain accounted; this
        // inode's 100 bytes were never added so they must not be subtracted.
        assert_eq!(sd.bytes_used(), 500);
    });
}

/// setattr on a read-only VFS returns EROFS.
#[test]
fn setattr_readonly_erofs() {
    let hub = MockHub::new();
    hub.add_file("file.txt", 100, Some("hash1"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_readonly(&hub, &xet);

    rt.block_on(async {
        let attr = vfs.lookup(ROOT_INODE, "file.txt").await.unwrap();
        let result = vfs.setattr(attr.ino, Some(0), None, None, None, None, None).await;
        assert_eq!(result.unwrap_err(), libc::EROFS);
    });
}

/// FlushManager surfaces upload errors via check_error() after debounce.
#[test]
fn flush_manager_check_error_surfaces() {
    let hub = MockHub::new();
    hub.add_file("file.txt", 100, Some("hash1"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_advanced(&hub, &xet);

    rt.block_on(async {
        let attr = vfs.lookup(ROOT_INODE, "file.txt").await.unwrap();
        let ino = attr.ino;

        let fh = vfs.open(ino, true, true, Some(42)).await.unwrap();
        write_blocking(&vfs, ino, fh, 0, b"data").await.unwrap();

        xet.fail_upload();
        vfs.release(fh).await.unwrap();

        // Wait for flush debounce (100ms in test config) + processing
        tokio::time::sleep(Duration::from_secs(3)).await;

        let err = vfs.flush_manager.as_ref().unwrap().check_error(ino);
        assert!(err.is_some(), "flush manager should have recorded an error");
    });
}

/// Regression test for #221: a hung upload times out, records an error, and
/// does not block later flushes.
#[test]
fn flush_hung_upload_times_out() {
    let hub = MockHub::new();
    hub.add_file("file.txt", 100, Some("hash1"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_advanced(&hub, &xet);

    rt.block_on(async {
        let ino = vfs.lookup(ROOT_INODE, "file.txt").await.unwrap().ino;
        let fh = vfs.open(ino, true, true, Some(42)).await.unwrap();
        write_blocking(&vfs, ino, fh, 0, b"first").await.unwrap();
        // Never released: the upload hangs.
        let _gate = xet.install_upload_gate();
        vfs.release(fh).await.unwrap();

        let flush_manager = vfs.flush_manager.as_ref().unwrap();
        let mut err = None;
        assert!(
            wait_until(|| {
                err = flush_manager.check_error(ino);
                err.is_some()
            })
            .await,
            "hung upload never timed out"
        );
        assert!(err.unwrap().contains("timed out"));

        let fh = vfs.open(ino, true, false, Some(42)).await.unwrap();
        write_blocking(&vfs, ino, fh, 0, b"second").await.unwrap();
        vfs.release(fh).await.unwrap();
        assert!(
            wait_until(|| hub
                .take_batch_log()
                .iter()
                .flatten()
                .any(|op| matches!(op, BatchOp::AddFile { path, .. } if path == "file.txt")))
            .await,
            "flush after the timeout never committed"
        );
    });

    vfs.shutdown();
}

/// Concurrent shutdown calls must not deadlock. Reproduces the scenario where
/// destroy() and the signal handler both call shutdown() simultaneously.
#[test]
fn concurrent_shutdown_no_deadlock() {
    let hub = MockHub::new();
    hub.add_file("file.txt", 100, Some("hash1"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_advanced(&hub, &xet);

    rt.block_on(async {
        let attr = vfs.lookup(ROOT_INODE, "file.txt").await.unwrap();
        let fh = vfs.open(attr.ino, true, true, Some(42)).await.unwrap();
        write_blocking(&vfs, attr.ino, fh, 0, b"dirty data").await.unwrap();
        vfs.release(fh).await.unwrap();
    });

    // Spawn two threads calling shutdown concurrently (simulates destroy + signal handler).
    let vfs1 = vfs.clone();
    let vfs2 = vfs.clone();

    let (done_tx, done_rx) = std::sync::mpsc::channel();
    let done_tx2 = done_tx.clone();

    std::thread::spawn(move || {
        vfs1.shutdown();
        let _ = done_tx.send(());
    });
    std::thread::spawn(move || {
        // Small delay to overlap with the first shutdown.
        std::thread::sleep(Duration::from_millis(10));
        vfs2.shutdown();
        let _ = done_tx2.send(());
    });

    // Both must complete within 10s, otherwise we have a deadlock.
    for _ in 0..2 {
        done_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("shutdown deadlocked: thread did not complete within 10s");
    }
}

/// getattr on a nonexistent inode returns ENOENT.
#[test]
fn getattr_nonexistent_enoent() {
    let hub = MockHub::new();
    let xet = MockXet::new();
    let (_, vfs) = vfs_simple(&hub, &xet);

    let result = vfs.getattr(9999);
    assert_eq!(result.unwrap_err(), libc::ENOENT);
}

/// getattr on root inode returns a valid directory attr.
#[test]
fn getattr_root_inode() {
    let hub = MockHub::new();
    let xet = MockXet::new();
    let (_, vfs) = vfs_simple(&hub, &xet);

    let attr = vfs.getattr(ROOT_INODE).unwrap();
    assert_eq!(attr.ino, ROOT_INODE);
    assert_eq!(attr.kind, InodeKind::Directory);
}

/// readdir on a file inode returns ENOTDIR.
#[test]
fn readdir_on_file_enotdir() {
    let hub = MockHub::new();
    hub.add_file("file.txt", 100, Some("hash1"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let attr = vfs.lookup(ROOT_INODE, "file.txt").await.unwrap();
        let result = vfs.readdir(attr.ino).await;
        assert_eq!(result.unwrap_err(), libc::ENOTDIR);
    });
}

/// readdir includes . and .. entries plus child files.
#[test]
fn readdir_returns_dot_entries() {
    let hub = MockHub::new();
    hub.add_file("a.txt", 10, Some("h1"), None);
    hub.add_file("b.txt", 20, Some("h2"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let entries = vfs.readdir(ROOT_INODE).await.unwrap();
        let names: Vec<&str> = entries.iter().map(|e| e.name.as_str()).collect();
        assert!(names.contains(&"."));
        assert!(names.contains(&".."));
        assert!(names.contains(&"a.txt"));
        assert!(names.contains(&"b.txt"));
        assert_eq!(entries.len(), 4);
    });
}

/// mkdir on an existing name returns EEXIST; mkdir on a read-only VFS returns EROFS.
#[test]
fn mkdir_eexist_and_erofs() {
    let hub = MockHub::new();
    hub.add_dir("existing");
    let xet = MockXet::new();

    {
        let (rt, vfs) = vfs_simple(&hub, &xet);
        rt.block_on(async {
            let _ = vfs.lookup(ROOT_INODE, "existing").await.unwrap();
            let result = vfs.mkdir(ROOT_INODE, "existing", 0o755, 1000, 1000).await;
            assert_eq!(result.unwrap_err(), libc::EEXIST);
        });
    }

    {
        let (rt, vfs) = vfs_readonly(&hub, &xet);
        rt.block_on(async {
            let result = vfs.mkdir(ROOT_INODE, "newdir", 0o755, 1000, 1000).await;
            assert_eq!(result.unwrap_err(), libc::EROFS);
        });
    }
}

/// Batch ops are ordered: AddFile first, then DeleteFile (Hub API requirement).
#[test]
fn flush_batch_ordering_adds_before_deletes() {
    let hub = MockHub::new();
    hub.add_file("file.txt", 100, Some("hash1"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let attr = vfs.lookup(ROOT_INODE, "file.txt").await.unwrap();
        let ino = attr.ino;

        let fh = vfs.open(ino, true, true, Some(42)).await.unwrap();
        write_blocking(&vfs, ino, fh, 0, b"data").await.unwrap();

        // Inject pending_deletes to test ordering
        {
            let mut inodes = vfs.inode_table.write().unwrap();
            if let Some(entry) = inodes.get_mut(ino) {
                entry.pending_deletes.push("old_path.txt".to_string());
            }
        }

        vfs.flush(ino, fh, Some(42)).await.unwrap();

        let logs = hub.take_batch_log();
        assert_eq!(logs.len(), 1);
        let ops = &logs[0];
        assert!(ops.len() >= 2);
        assert!(matches!(ops.first().unwrap(), BatchOp::AddFile { .. }));
        assert!(matches!(ops.last().unwrap(), BatchOp::DeleteFile { .. }));

        vfs.release(fh).await.unwrap();
    });
}

/// create() + write in advanced mode writes to a staging file (supports random writes).
#[test]
fn create_and_write_advanced_mode() {
    let hub = MockHub::new();
    let xet = MockXet::new();
    let (rt, vfs) = vfs_advanced(&hub, &xet);

    rt.block_on(async {
        let (attr, fh) = vfs
            .create(ROOT_INODE, "new.txt", 0o644, 1000, 1000, Some(42))
            .await
            .unwrap();
        let ino = attr.ino;
        assert_eq!(attr.size, 0);

        let written = write_blocking(&vfs, ino, fh, 0, b"hello staging").await.unwrap();
        assert_eq!(written, 13);

        let (data, _eof) = vfs.read(fh, 0, 100).await.unwrap();
        assert_eq!(&data[..], b"hello staging");

        vfs.release(fh).await.unwrap();

        let inodes = vfs.inode_table.read().unwrap();
        let entry = inodes.get(ino).unwrap();
        assert!(entry.is_dirty());
    });
}

/// shutdown() completes without panic even with no dirty files or poll task.
#[test]
fn shutdown_aborts_poll() {
    let hub = MockHub::new();
    let xet = MockXet::new();
    let (_, vfs) = vfs_simple(&hub, &xet);
    vfs.shutdown();
}

// ── Read-only mode guards ───────────────────────────────────────────

/// unlink() on a directory returns EISDIR.
#[test]
fn unlink_directory_eisdir() {
    let hub = MockHub::new();
    hub.add_dir("mydir");
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let _ = vfs.lookup(ROOT_INODE, "mydir").await.unwrap();
        let result = vfs.unlink(ROOT_INODE, "mydir").await;
        assert_eq!(result.unwrap_err(), libc::EISDIR);
    });
}

/// Read-only VFS reports 0o444 for files and 0o555 for directories.
#[test]
fn readonly_permissions() {
    let hub = MockHub::new();
    hub.add_file("file.txt", 100, Some("hash1"), None);
    hub.add_dir("mydir");
    let xet = MockXet::new();
    let (rt, vfs) = vfs_readonly(&hub, &xet);

    rt.block_on(async {
        let file_attr = vfs.lookup(ROOT_INODE, "file.txt").await.unwrap();
        assert_eq!(file_attr.perm, 0o444);

        let dir_attr = vfs.lookup(ROOT_INODE, "mydir").await.unwrap();
        assert_eq!(dir_attr.perm, 0o555);
    });
}

/// Writable VFS reports 0o644 for files and 0o755 for directories.
#[test]
fn writable_permissions() {
    let hub = MockHub::new();
    hub.add_file("file.txt", 100, Some("hash1"), None);
    hub.add_dir("mydir");
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let file_attr = vfs.lookup(ROOT_INODE, "file.txt").await.unwrap();
        assert_eq!(file_attr.perm, 0o644);

        let dir_attr = vfs.lookup(ROOT_INODE, "mydir").await.unwrap();
        assert_eq!(dir_attr.perm, 0o755);
    });
}

/// `dir_mode` / `file_mode` override the mode reported for remote-listed
/// entries (including the root), while entries created through the mount
/// keep the mode they were created with.
#[test]
fn custom_remote_modes() {
    let hub = MockHub::new();
    hub.add_file("file.txt", 100, Some("hash1"), None);
    hub.add_dir("mydir");
    let xet = MockXet::new();
    let rt = new_runtime();
    let vfs = make_test_vfs(
        hub.clone(),
        xet.clone(),
        TestOpts {
            dir_mode: 0o777,
            file_mode: 0o666,
            ..Default::default()
        },
        &rt,
    );

    rt.block_on(async {
        assert_eq!(vfs.getattr(ROOT_INODE).unwrap().perm, 0o777);
        assert_eq!(vfs.lookup(ROOT_INODE, "file.txt").await.unwrap().perm, 0o666);
        assert_eq!(vfs.lookup(ROOT_INODE, "mydir").await.unwrap().perm, 0o777);

        let (created, _fh) = vfs
            .create(ROOT_INODE, "new.txt", 0o640, 1001, 1001, None)
            .await
            .unwrap();
        assert_eq!(created.perm, 0o640);
        assert_eq!(created.uid, 1001);
        let mkdir = vfs.mkdir(ROOT_INODE, "newdir", 0o750, 1001, 1001).await.unwrap();
        assert_eq!(mkdir.perm, 0o750);
    });
}

/// Read-only mounts ignore `dir_mode` / `file_mode`.
#[test]
fn custom_remote_modes_ignored_when_readonly() {
    let hub = MockHub::new();
    hub.add_file("file.txt", 100, Some("hash1"), None);
    let xet = MockXet::new();
    let rt = new_runtime();
    let vfs = make_test_vfs(
        hub.clone(),
        xet.clone(),
        TestOpts {
            read_only: true,
            dir_mode: 0o777,
            file_mode: 0o666,
            ..Default::default()
        },
        &rt,
    );

    rt.block_on(async {
        assert_eq!(vfs.getattr(ROOT_INODE).unwrap().perm, 0o555);
        assert_eq!(vfs.lookup(ROOT_INODE, "file.txt").await.unwrap().perm, 0o444);
    });
}

/// unlink/rename/rmdir on a read-only VFS all return EROFS.
#[test]
fn mutation_ops_readonly_erofs() {
    let hub = MockHub::new();
    hub.add_file("file.txt", 100, Some("hash1"), None);
    hub.add_dir("mydir");
    let xet = MockXet::new();
    let (rt, vfs) = vfs_readonly(&hub, &xet);

    rt.block_on(async {
        let _ = vfs.lookup(ROOT_INODE, "file.txt").await.unwrap();
        let _ = vfs.lookup(ROOT_INODE, "mydir").await.unwrap();

        assert_eq!(vfs.unlink(ROOT_INODE, "file.txt").await.unwrap_err(), libc::EROFS);
        assert_eq!(
            vfs.rename(ROOT_INODE, "file.txt", ROOT_INODE, "new.txt", false)
                .await
                .unwrap_err(),
            libc::EROFS
        );
        assert_eq!(vfs.rmdir(ROOT_INODE, "mydir").await.unwrap_err(), libc::EROFS);
    });
}

// ── same_process ────────────────────────────────────────────────────

/// same_process: equal PIDs → true, different process → false, nonexistent PID → false.
#[test]
fn same_process_cases() {
    let pid = std::process::id();
    assert!(super::same_process(pid, pid));
    assert!(!super::same_process(pid, 1)); // PID 1 = init/launchd
    assert!(!super::same_process(pid, 4_000_000_000));
}

// ── repo lazy tree loading ─────────────────────────────────────────

/// Build a VFS backed by a repo MockHub (lazy-loads directories on access).
fn vfs_repo(
    hub: &std::sync::Arc<MockHub>,
    xet: &std::sync::Arc<MockXet>,
) -> (tokio::runtime::Runtime, std::sync::Arc<VirtualFs>) {
    let rt = new_runtime();
    let vfs = make_test_vfs(
        hub.clone(),
        xet.clone(),
        TestOpts {
            read_only: true,
            ..Default::default()
        },
        &rt,
    );
    (rt, vfs)
}

/// Repo mode lazy-loads nested dirs: lookup triggers ensure_children_loaded.
#[test]
fn repo_lazy_load_nested_dirs() {
    let hub = MockHub::new_repo();
    hub.add_file("a/b/c/file.txt", 42, Some("h1"), None);
    hub.add_file("a/b/other.txt", 10, Some("h2"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_repo(&hub, &xet);

    rt.block_on(async {
        // Intermediate dirs "a", "a/b", "a/b/c" should exist.
        let a = vfs.lookup(ROOT_INODE, "a").await.unwrap();
        assert_eq!(a.kind, InodeKind::Directory);

        let b = vfs.lookup(a.ino, "b").await.unwrap();
        assert_eq!(b.kind, InodeKind::Directory);

        let c = vfs.lookup(b.ino, "c").await.unwrap();
        assert_eq!(c.kind, InodeKind::Directory);

        let file = vfs.lookup(c.ino, "file.txt").await.unwrap();
        assert_eq!(file.size, 42);

        let other = vfs.lookup(b.ino, "other.txt").await.unwrap();
        assert_eq!(other.size, 10);
    });
}

/// Repo mode loads root files on startup.
#[test]
fn repo_root_files_loaded() {
    let hub = MockHub::new_repo();
    hub.add_file("README.md", 100, Some("h1"), None);
    hub.add_file("config.json", 50, Some("h2"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_repo(&hub, &xet);

    rt.block_on(async {
        let readme = vfs.lookup(ROOT_INODE, "README.md").await.unwrap();
        assert_eq!(readme.size, 100);

        let config = vfs.lookup(ROOT_INODE, "config.json").await.unwrap();
        assert_eq!(config.size, 50);
    });
}

/// Repo mode lazy-loads subdirectory children on readdir.
#[test]
fn repo_lazy_load_subdirs() {
    let hub = MockHub::new_repo();
    hub.add_file("models/bert/config.json", 10, Some("h1"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_repo(&hub, &xet);

    rt.block_on(async {
        let models = vfs.lookup(ROOT_INODE, "models").await.unwrap();
        // readdir should work without any additional API calls
        let entries = vfs.readdir(models.ino).await.unwrap();
        // ".", "..", "bert"
        assert_eq!(entries.len(), 3);
    });
}

/// Repo mode preserves oid as etag on file inodes (loaded via lookup).
#[test]
fn repo_preserves_oid() {
    let hub = MockHub::new_repo();
    hub.add_file("file.txt", 100, Some("xet_h"), Some("oid_123"));
    let xet = MockXet::new();
    let (rt, vfs) = vfs_repo(&hub, &xet);

    rt.block_on(async {
        let _ = vfs.lookup(ROOT_INODE, "file.txt").await.unwrap();
        let inodes = vfs.inode_table.read().unwrap();
        let entry = inodes.lookup_child(ROOT_INODE, "file.txt").unwrap();
        assert_eq!(entry.etag.as_deref(), Some("oid_123"));
    });
}

// ── ensure_children_loaded ──────────────────────────────────────────

/// ensure_children_loaded creates subdirectory entries from the Hub tree listing.
#[test]
fn ensure_children_loaded_with_subdirs() {
    let hub = MockHub::new();
    hub.add_dir("subdir");
    hub.add_file("subdir/file.txt", 50, Some("h1"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let subdir = vfs.lookup(ROOT_INODE, "subdir").await.unwrap();
        assert_eq!(subdir.kind, InodeKind::Directory);

        // Load children of subdir
        let file = vfs.lookup(subdir.ino, "file.txt").await.unwrap();
        assert_eq!(file.size, 50);
    });
}

/// ensure_children_loaded is idempotent: calling twice doesn't duplicate children.
#[test]
fn ensure_children_loaded_idempotent() {
    let hub = MockHub::new();
    hub.add_file("a.txt", 10, Some("h1"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        // First call loads children (happens implicitly in lookup)
        let _ = vfs.lookup(ROOT_INODE, "a.txt").await.unwrap();
        // Second call is a no-op (children already loaded)
        let entries = vfs.readdir(ROOT_INODE).await.unwrap();
        let file_count = entries.iter().filter(|e| e.name == "a.txt").count();
        assert_eq!(file_count, 1);
    });
}

/// Build a VFS that trusts cached metadata and listings for `metadata_ttl`.
fn vfs_with_metadata_ttl(
    hub: &std::sync::Arc<MockHub>,
    xet: &std::sync::Arc<MockXet>,
    metadata_ttl: Duration,
) -> (tokio::runtime::Runtime, std::sync::Arc<VirtualFs>) {
    let rt = new_runtime();
    let vfs = make_test_vfs(
        hub.clone(),
        xet.clone(),
        TestOpts {
            serve_lookup_from_cache: true,
            metadata_ttl,
            ..Default::default()
        },
        &rt,
    );
    (rt, vfs)
}

async fn dir_names(vfs: &VirtualFs, ino: u64) -> Vec<String> {
    let mut names: Vec<String> = vfs
        .readdir(ino)
        .await
        .unwrap()
        .into_iter()
        .map(|e| e.name)
        .filter(|n| n != "." && n != "..")
        .collect();
    names.sort();
    names
}

/// Without polling or live-follow, a directory listing expires after
/// `metadata_ttl`: remotely removed and added subdirectories show up.
#[test]
fn listing_refetched_after_metadata_ttl_without_remote_sync() {
    let hub = MockHub::new();
    hub.add_file("main/de/_toctree.yml", 10, Some("h1"), None);
    hub.add_file("main/en/_toctree.yml", 10, Some("h2"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_with_metadata_ttl(&hub, &xet, Duration::from_millis(300));

    rt.block_on(async {
        let main = vfs.lookup(ROOT_INODE, "main").await.unwrap().ino;
        assert_eq!(dir_names(&vfs, main).await, ["de", "en"]);

        hub.remove_file("main/de/_toctree.yml");
        hub.add_file("main/zh/_toctree.yml", 10, Some("h3"), None);
        assert_eq!(
            dir_names(&vfs, main).await,
            ["de", "en"],
            "listing trusted within the TTL"
        );

        tokio::time::sleep(Duration::from_millis(400)).await;
        assert_eq!(vfs.lookup(main, "de").await.unwrap_err(), libc::ENOENT);
        assert_eq!(dir_names(&vfs, main).await, ["en", "zh"]);
    });
}

/// With a remote sync mechanism running, listings are not refetched on access.
#[test]
fn listing_not_refetched_with_remote_sync() {
    let hub = MockHub::new();
    hub.add_file("main/en/_toctree.yml", 10, Some("h1"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_with_metadata_ttl(&hub, &xet, Duration::from_millis(50));
    vfs.remote_sync.store(true, Ordering::Relaxed);

    rt.block_on(async {
        let main = vfs.lookup(ROOT_INODE, "main").await.unwrap().ino;
        dir_names(&vfs, main).await;
        let calls = hub.list_tree_call_count();

        tokio::time::sleep(Duration::from_millis(100)).await;
        dir_names(&vfs, main).await;
        assert_eq!(hub.list_tree_call_count(), calls);
    });
}

// ── open_readonly dispatch ──────────────────────────────────────────

/// Opening an empty file (size=0, no hash) read-only succeeds.
#[test]
fn open_readonly_empty_file() {
    let hub = MockHub::new();
    hub.add_file("empty.txt", 0, None, None);
    // Need to set head response for revalidation
    hub.set_head(
        "empty.txt",
        Some(HeadFileInfo {
            xet_hash: None,
            etag: None,
            size: Some(0),
            last_modified: None,
        }),
    );
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let attr = vfs.lookup(ROOT_INODE, "empty.txt").await.unwrap();
        let fh = vfs.open(attr.ino, false, false, None).await.unwrap();
        let (data, eof) = vfs.read(fh, 0, 100).await.unwrap();
        assert!(data.is_empty());
        assert!(eof);
        vfs.release(fh).await.unwrap();
    });
}

/// Opening a dirty file with staging file reads from local staging (advanced mode).
#[test]
fn open_readonly_dirty_staging() {
    let hub = MockHub::new();
    hub.add_file("file.txt", 100, Some("old_hash"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_advanced(&hub, &xet);

    rt.block_on(async {
        let attr = vfs.lookup(ROOT_INODE, "file.txt").await.unwrap();
        let ino = attr.ino;

        // Open for write + truncate to create staging file
        let wfh = vfs.open(ino, true, true, None).await.unwrap();
        write_blocking(&vfs, ino, wfh, 0, b"local content").await.unwrap();
        vfs.release(wfh).await.unwrap();

        // Now open read-only — should read from staging file
        let rfh = vfs.open(ino, false, false, None).await.unwrap();
        let (data, _) = vfs.read(rfh, 0, 100).await.unwrap();
        assert_eq!(&data[..], b"local content");
        vfs.release(rfh).await.unwrap();
    });
}

/// Opening a non-Xet file (no xet_hash) uses HTTP download.
#[test]
fn open_readonly_http_download() {
    let hub = MockHub::new_repo();
    // File with no xet_hash but size > 0 — triggers HTTP download path
    hub.add_file("lfs_file.bin", 500, None, Some("oid_abc"));
    hub.set_head(
        "lfs_file.bin",
        Some(HeadFileInfo {
            xet_hash: None,
            etag: Some("oid_abc".to_string()),
            size: Some(500),
            last_modified: None,
        }),
    );
    let xet = MockXet::new();
    let (rt, vfs) = vfs_repo(&hub, &xet);

    rt.block_on(async {
        let attr = vfs.lookup(ROOT_INODE, "lfs_file.bin").await.unwrap();
        // The HTTP download mock writes nothing, so open will succeed
        // (download_file_http is a no-op in MockHub), but the file will be empty.
        // The point is that the HTTP download path is exercised without error.
        let fh = vfs.open(attr.ino, false, false, None).await.unwrap();
        vfs.release(fh).await.unwrap();
    });
}

/// HTTP download failure returns EIO.
#[test]
fn open_readonly_http_download_fail() {
    let hub = MockHub::new_repo();
    hub.add_file("fail.bin", 500, None, Some("oid_abc"));
    hub.set_head(
        "fail.bin",
        Some(HeadFileInfo {
            xet_hash: None,
            etag: Some("oid_abc".to_string()),
            size: Some(500),
            last_modified: None,
        }),
    );
    hub.fail_next_download();
    let xet = MockXet::new();
    let (rt, vfs) = vfs_repo(&hub, &xet);

    rt.block_on(async {
        let attr = vfs.lookup(ROOT_INODE, "fail.bin").await.unwrap();
        let result = vfs.open(attr.ino, false, false, None).await;
        assert_eq!(result.unwrap_err(), libc::EIO);
    });
}

// ── open_advanced_write ─────────────────────────────────────────────

/// Advanced write with truncate creates empty staging file.
#[test]
fn open_advanced_write_truncate() {
    let hub = MockHub::new();
    hub.add_file("file.txt", 100, Some("old_hash"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_advanced(&hub, &xet);

    rt.block_on(async {
        let attr = vfs.lookup(ROOT_INODE, "file.txt").await.unwrap();
        let ino = attr.ino;

        let fh = vfs.open(ino, true, true, None).await.unwrap();
        // File should be truncated to 0
        {
            let inodes = vfs.inode_table.read().unwrap();
            assert_eq!(inodes.get(ino).unwrap().size, 0);
            assert!(inodes.get(ino).unwrap().is_dirty());
        }
        vfs.release(fh).await.unwrap();
    });
}

/// Reusing a dirty staging file without truncate skips download.
#[test]
fn open_advanced_write_reuse_dirty_staging() {
    let hub = MockHub::new();
    hub.add_file("file.txt", 100, Some("old_hash"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_advanced(&hub, &xet);

    rt.block_on(async {
        let attr = vfs.lookup(ROOT_INODE, "file.txt").await.unwrap();
        let ino = attr.ino;

        // First open: truncate + write
        let fh1 = vfs.open(ino, true, true, None).await.unwrap();
        write_blocking(&vfs, ino, fh1, 0, b"modified").await.unwrap();
        vfs.release(fh1).await.unwrap();

        // Second open without truncate: should reuse the existing staging file
        let fh2 = vfs.open(ino, true, false, None).await.unwrap();
        let (data, _) = vfs.read(fh2, 0, 100).await.unwrap();
        assert_eq!(&data[..], b"modified");
        vfs.release(fh2).await.unwrap();
    });
}

// ── setattr truncate ────────────────────────────────────────────────

/// setattr truncate to non-zero downloads remote then truncates staging.
#[test]
fn setattr_truncate_nonzero() {
    let hub = MockHub::new();
    hub.add_file("file.txt", 100, Some("hash1"), None);
    let xet = MockXet::new();
    xet.add_file("hash1", &[b'X'; 100]);
    let (rt, vfs) = vfs_advanced(&hub, &xet);

    rt.block_on(async {
        let attr = vfs.lookup(ROOT_INODE, "file.txt").await.unwrap();
        let ino = attr.ino;

        let new_attr = vfs.setattr(ino, Some(50), None, None, None, None, None).await.unwrap();
        assert_eq!(new_attr.size, 50);

        let inodes = vfs.inode_table.read().unwrap();
        let entry = inodes.get(ino).unwrap();
        assert!(entry.is_dirty());
    });
}

/// setattr on a nonexistent inode returns ENOENT (advanced mode required to reach the check).
#[test]
fn setattr_nonexistent_enoent() {
    let hub = MockHub::new();
    let xet = MockXet::new();
    let (rt, vfs) = vfs_advanced(&hub, &xet);

    rt.block_on(async {
        let result = vfs.setattr(99999, Some(0), None, None, None, None, None).await;
        assert_eq!(result.unwrap_err(), libc::ENOENT);
    });
}

// ── rename_validate edge cases ──────────────────────────────────────

/// Renaming a file over a directory returns EISDIR.
#[test]
fn rename_file_over_dir_eisdir() {
    let hub = MockHub::new();
    hub.add_file("file.txt", 100, Some("h1"), None);
    hub.add_dir("target");
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let _ = vfs.lookup(ROOT_INODE, "file.txt").await.unwrap();
        let _ = vfs.lookup(ROOT_INODE, "target").await.unwrap();
        let result = vfs.rename(ROOT_INODE, "file.txt", ROOT_INODE, "target", false).await;
        assert_eq!(result.unwrap_err(), libc::EISDIR);
    });
}

/// Renaming a directory over a file returns ENOTDIR.
#[test]
fn rename_dir_over_file_enotdir() {
    let hub = MockHub::new();
    hub.add_dir("mydir");
    hub.add_file("file.txt", 100, Some("h1"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let _ = vfs.lookup(ROOT_INODE, "mydir").await.unwrap();
        let _ = vfs.lookup(ROOT_INODE, "file.txt").await.unwrap();
        let result = vfs.rename(ROOT_INODE, "mydir", ROOT_INODE, "file.txt", false).await;
        assert_eq!(result.unwrap_err(), libc::ENOTDIR);
    });
}

/// Renaming a directory over a non-empty directory returns ENOTEMPTY.
#[test]
fn rename_dir_over_nonempty_dir() {
    let hub = MockHub::new();
    hub.add_dir("src");
    hub.add_dir("dst");
    hub.add_file("dst/child.txt", 10, Some("h1"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let _ = vfs.lookup(ROOT_INODE, "src").await.unwrap();
        let dst = vfs.lookup(ROOT_INODE, "dst").await.unwrap();
        // Load dst's children so the emptiness check sees the child
        let _ = vfs.readdir(dst.ino).await.unwrap();
        let result = vfs.rename(ROOT_INODE, "src", ROOT_INODE, "dst", false).await;
        assert_eq!(result.unwrap_err(), libc::ENOTEMPTY);
    });
}

/// Renaming a source that doesn't exist returns ENOENT.
#[test]
fn rename_source_enoent() {
    let hub = MockHub::new();
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let result = vfs.rename(ROOT_INODE, "nope.txt", ROOT_INODE, "dest.txt", false).await;
        assert_eq!(result.unwrap_err(), libc::ENOENT);
    });
}

// ── read range / read-ahead ─────────────────────────────────────────

/// Sequential reads from a xet file.
#[test]
fn read_sequential_xet_file() {
    let hub = MockHub::new();
    let content = vec![b'A'; 8192];
    hub.add_file("big.bin", content.len() as u64, Some("big_hash"), None);
    let xet = MockXet::new();
    xet.add_file("big_hash", &content);
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let attr = vfs.lookup(ROOT_INODE, "big.bin").await.unwrap();
        let fh = vfs.open(attr.ino, false, false, None).await.unwrap();

        // Read in two chunks
        let (data1, _) = vfs.read(fh, 0, 4096).await.unwrap();
        assert_eq!(data1.len(), 4096);
        assert!(data1.iter().all(|&b| b == b'A'));

        let (data2, _) = vfs.read(fh, 4096, 4096).await.unwrap();
        assert_eq!(data2.len(), 4096);

        vfs.release(fh).await.unwrap();
    });
}

/// Reading past EOF returns empty data.
#[test]
fn read_past_eof() {
    let hub = MockHub::new();
    hub.add_file("small.txt", 5, Some("small_hash"), None);
    let xet = MockXet::new();
    xet.add_file("small_hash", b"hello");
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let attr = vfs.lookup(ROOT_INODE, "small.txt").await.unwrap();
        let fh = vfs.open(attr.ino, false, false, None).await.unwrap();

        let (data, eof) = vfs.read(fh, 100, 100).await.unwrap();
        assert!(data.is_empty());
        assert!(eof);

        vfs.release(fh).await.unwrap();
    });
}

/// A read before the previous one (a backward seek) returns its own bytes.
#[test]
fn read_seek_backward() {
    let hub = MockHub::new();
    let content: Vec<u8> = (0..128).collect();
    hub.add_file("data.bin", content.len() as u64, Some("data_hash"), None);
    let xet = MockXet::new();
    xet.add_file("data_hash", &content);
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let attr = vfs.lookup(ROOT_INODE, "data.bin").await.unwrap();
        let fh = vfs.open(attr.ino, false, false, None).await.unwrap();

        // Read from offset 64 first
        let (data1, _) = vfs.read(fh, 64, 32).await.unwrap();
        assert_eq!(data1[0], 64);

        // Then seek backward to offset 0
        let (data2, _) = vfs.read(fh, 0, 32).await.unwrap();
        assert_eq!(data2[0], 0);
        assert_eq!(data2.len(), 32);

        vfs.release(fh).await.unwrap();
    });
}

/// Regression test for #243: after reads in the middle of the file, a read at
/// offset 0 returns the start of the file, not bytes fetched for those reads.
#[test]
fn read_at_start_after_mid_file_reads() {
    let hub = MockHub::new();
    let content: Vec<u8> = (0..1_000_000u32).map(|i| (i % 251) as u8).collect();
    hub.add_file("model.bin", content.len() as u64, Some("model_hash"), None);
    let xet = MockXet::new();
    xet.add_file("model_hash", &content);
    let (rt, vfs) = vfs_readonly(&hub, &xet);

    rt.block_on(async {
        let attr = vfs.lookup(ROOT_INODE, "model.bin").await.unwrap();
        let fh = vfs.open(attr.ino, false, false, None).await.unwrap();

        // A read far from 0, then a backward seek and the read after it.
        vfs.read(fh, 600_000, 4096).await.unwrap();
        vfs.read(fh, 200_000, 8192).await.unwrap();
        vfs.read(fh, 208_192, 4096).await.unwrap();

        let (data, _) = vfs.read(fh, 0, 4096).await.unwrap();
        assert!(
            data[..] == content[..4096],
            "offset 0 returned bytes starting with {:?}",
            &data[..8]
        );

        vfs.release(fh).await.unwrap();
    });
}

/// Range download that fails once then succeeds on retry.
#[test]
fn read_range_retry_on_error() {
    let hub = MockHub::new();
    let content: Vec<u8> = (0..=255).collect();
    hub.add_file("data.bin", content.len() as u64, Some("h1"), None);
    let xet = MockXet::new();
    xet.add_file("h1", &content);
    // First range download fails, second succeeds
    xet.fail_range_downloads(1);
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let attr = vfs.lookup(ROOT_INODE, "data.bin").await.unwrap();
        let fh = vfs.open(attr.ino, false, false, None).await.unwrap();

        // The first fetch fails, and its retry returns the data.
        let (data, _) = vfs.read(fh, 64, 32).await.unwrap();
        assert_eq!(data[0], 64);
        assert_eq!(data.len(), 32);

        vfs.release(fh).await.unwrap();
    });
}

/// Range download that returns empty once then succeeds on retry.
#[test]
fn read_range_retry_on_empty() {
    let hub = MockHub::new();
    let content: Vec<u8> = (0..=255).collect();
    hub.add_file("data.bin", content.len() as u64, Some("h2"), None);
    let xet = MockXet::new();
    xet.add_file("h2", &content);
    // First range download returns empty, second succeeds
    xet.empty_range_downloads(1);
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let attr = vfs.lookup(ROOT_INODE, "data.bin").await.unwrap();
        let fh = vfs.open(attr.ino, false, false, None).await.unwrap();

        let (data, _) = vfs.read(fh, 64, 32).await.unwrap();
        assert_eq!(data[0], 64);
        assert_eq!(data.len(), 32);

        vfs.release(fh).await.unwrap();
    });
}

/// Range download that fails all 3 attempts returns EIO.
#[test]
fn read_range_all_retries_exhausted() {
    let hub = MockHub::new();
    let content: Vec<u8> = (0..=255).collect();
    hub.add_file("data.bin", content.len() as u64, Some("h3"), None);
    let xet = MockXet::new();
    xet.add_file("h3", &content);
    // All 3 attempts fail
    xet.fail_range_downloads(3);
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let attr = vfs.lookup(ROOT_INODE, "data.bin").await.unwrap();
        let fh = vfs.open(attr.ino, false, false, None).await.unwrap();

        let result = vfs.read(fh, 64, 32).await;
        assert_eq!(result.unwrap_err(), libc::EIO);

        vfs.release(fh).await.unwrap();
    });
}

/// A stalled CAS/CDN stream must not park the read forever: the read-fetch
/// timeout fails it with EIO. Without the timeout, the read and every later
/// read of its blocks would wait forever. The outer `timeout` guard turns a
/// regression (unbounded wait) into a deterministic test failure instead of a
/// hung CI run.
#[test]
fn read_stalled_stream_times_out_with_eio() {
    let hub = MockHub::new();
    let content: Vec<u8> = (0..=255).collect();
    hub.add_file("data.bin", content.len() as u64, Some("h_stall"), None);
    let xet = MockXet::new();
    xet.add_file("h_stall", &content);
    // Every opened stream hangs on next() (stalled connection).
    xet.stall_stream_reads();

    let rt = new_runtime();
    let vfs = make_test_vfs(
        hub.clone(),
        xet.clone(),
        TestOpts {
            read_fetch_timeout: Duration::from_millis(150),
            ..Default::default()
        },
        &rt,
    );

    rt.block_on(async {
        let attr = vfs.lookup(ROOT_INODE, "data.bin").await.unwrap();
        let fh = vfs.open(attr.ino, false, false, None).await.unwrap();

        // Bound the whole read so a regression fails the test
        // deterministically rather than hanging.
        let result = tokio::time::timeout(Duration::from_secs(10), vfs.read(fh, 64, 32)).await;
        let read_result = result.expect("read() did not return — fetch was not bounded by the timeout");
        assert_eq!(read_result.unwrap_err(), libc::EIO);

        vfs.release(fh).await.unwrap();
    });
}

// ── advanced write local read/write ─────────────────────────────────

/// Advanced mode write at arbitrary offset (random write).
#[test]
fn advanced_write_random_offset() {
    let hub = MockHub::new();
    hub.add_file("file.txt", 10, Some("hash1"), None);
    let xet = MockXet::new();
    xet.add_file("hash1", b"0123456789");
    let (rt, vfs) = vfs_advanced(&hub, &xet);

    rt.block_on(async {
        let attr = vfs.lookup(ROOT_INODE, "file.txt").await.unwrap();
        let ino = attr.ino;

        // Open without truncate — downloads remote content
        let fh = vfs.open(ino, true, false, None).await.unwrap();

        // Overwrite bytes 5..8
        write_blocking(&vfs, ino, fh, 5, b"ABC").await.unwrap();

        // Read back full content
        let (data, _) = vfs.read(fh, 0, 20).await.unwrap();
        assert_eq!(&data[..], b"01234ABC89");

        vfs.release(fh).await.unwrap();
    });
}

// ── unlink cleans staging file ──────────────────────────────────────

/// unlink() in advanced mode removes the staging file.
#[test]
fn unlink_cleans_staging() {
    let hub = MockHub::new();
    hub.add_file("file.txt", 0, None, None);
    hub.set_head(
        "file.txt",
        Some(HeadFileInfo {
            xet_hash: None,
            etag: None,
            size: Some(0),
            last_modified: None,
        }),
    );
    let xet = MockXet::new();
    let (rt, vfs) = vfs_advanced(&hub, &xet);

    rt.block_on(async {
        let attr = vfs.lookup(ROOT_INODE, "file.txt").await.unwrap();
        let ino = attr.ino;

        // Create a staging file by opening for write
        let fh = vfs.open(ino, true, true, None).await.unwrap();
        write_blocking(&vfs, ino, fh, 0, b"data").await.unwrap();
        vfs.release(fh).await.unwrap();

        // Unlink — should also clean up staging
        vfs.unlink(ROOT_INODE, "file.txt").await.unwrap();

        // Verify inode is gone
        let result = vfs.lookup(ROOT_INODE, "file.txt").await;
        assert_eq!(result.unwrap_err(), libc::ENOENT);
    });
}

// ── poll_remote_changes ─────────────────────────────────────────────

/// Run `poll_remote_changes` (10ms interval) in the background until the
/// returned `Notify` fires.
fn spawn_poll_loop(
    vfs: &std::sync::Arc<VirtualFs>,
    hub: &std::sync::Arc<MockHub>,
    live_follow: bool,
) -> (Arc<tokio::sync::Notify>, tokio::task::JoinHandle<()>) {
    let stop = Arc::new(tokio::sync::Notify::new());
    let stop_clone = stop.clone();
    let hub_dyn: Arc<dyn crate::hub_api::HubOps> = hub.clone();
    let inodes = vfs.inode_table.clone();
    let neg = vfs.negative_cache.clone();
    let inv = vfs.invalidator.clone();
    let handle = tokio::spawn(async move {
        tokio::select! {
            _ = VirtualFs::poll_remote_changes(
                hub_dyn, inodes, neg, inv,
                Some(Duration::from_millis(10)), 4, live_follow,
            ) => {}
            _ = stop_clone.notified() => {}
        }
    });
    (stop, handle)
}

/// Poll `cond` every 10ms for up to 5s. Returns whether it became true.
async fn wait_until(mut cond: impl FnMut() -> bool) -> bool {
    for _ in 0..500 {
        if cond() {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    false
}

/// poll_remote_changes calls probe_revision once per round and skips the
/// tree-listing fan-out when the value is unchanged. When the revision
/// advances, list_tree fires again. When the probe returns a non-401 error,
/// the loop falls back to a full fan-out.
#[test]
fn poll_skips_list_tree_when_revision_unchanged() {
    let hub = MockHub::new_repo();
    hub.add_file("file.txt", 10, Some("h1"), None);
    hub.set_revision("rev-a");
    let xet = MockXet::new();
    let (rt, vfs) = vfs_repo(&hub, &xet);

    rt.block_on(async {
        // Mark root as loaded so loaded_dir_prefixes() returns at least one prefix.
        let _ = vfs.lookup(ROOT_INODE, "file.txt").await.unwrap();
        // The lookup above triggered ensure_children_loaded -> 1 list_tree call.
        let baseline_list_tree = hub.list_tree_call_count();

        let (stop, handle) = spawn_poll_loop(&vfs, &hub, false);

        // Let 5 rounds run with identical revision -> probe fires, list_tree does not.
        tokio::time::sleep(Duration::from_millis(80)).await;
        assert!(hub.probe_revision_call_count() >= 3, "probe should run each round");
        assert_eq!(
            hub.list_tree_call_count(),
            baseline_list_tree,
            "list_tree must not fire when revision is unchanged"
        );

        // Advance the revision -> next round fans out.
        let probes_before = hub.probe_revision_call_count();
        hub.set_revision("rev-b");
        // Wait until at least one more probe + one fan-out.
        wait_until(|| {
            hub.probe_revision_call_count() > probes_before && hub.list_tree_call_count() > baseline_list_tree
        })
        .await;
        assert!(
            hub.list_tree_call_count() > baseline_list_tree,
            "list_tree must fire after revision change"
        );

        // Probe error (non-401) -> fall back to full fan-out.
        let lists_before = hub.list_tree_call_count();
        hub.fail_revision(None, "simulated probe failure");
        wait_until(|| hub.list_tree_call_count() > lists_before).await;
        assert!(
            hub.list_tree_call_count() > lists_before,
            "list_tree must fire when probe fails (fallback)"
        );

        stop.notify_one();
        let _ = handle.await;
    });
}

// ── live-follow ─────────────────────────────────────────────────────

fn follow_change(path: &str, op: FollowOp) -> FollowChange {
    FollowChange {
        path: path.to_string(),
        op,
        size: None,
        xet_hash: None,
        uploaded_at: None,
        mtime: None,
    }
}

/// An `add` in a loaded directory drops that directory's cached listing and
/// clears the negative-cache entries for the path (and its ancestors), so
/// the next lookup re-lists just the affected directory and finds the file.
#[test]
fn follow_add_invalidates_loaded_dir_and_negative_cache() {
    let hub = MockHub::new();
    hub.add_file("dir/a.txt", 10, Some("h1"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        // Load "dir" and populate the negative cache with a miss under it.
        let dir = vfs.lookup(ROOT_INODE, "dir").await.unwrap();
        vfs.readdir(dir.ino).await.unwrap();
        assert_eq!(vfs.lookup(dir.ino, "new.txt").await.unwrap_err(), libc::ENOENT);
        assert!(vfs.negative_cache.read().unwrap().contains_key("dir/new.txt"));

        // A producer commits dir/new.txt; the follow feed reports it.
        hub.add_file("dir/new.txt", 5, Some("h2"), None);
        let mut change = follow_change("dir/new.txt", FollowOp::Add);
        change.size = Some(5);
        change.xet_hash = Some("h2".to_string());
        VirtualFs::apply_follow_changes(&[change], &vfs.inode_table, &vfs.negative_cache, &vfs.invalidator);

        assert!(!vfs.negative_cache.read().unwrap().contains_key("dir/new.txt"));
        assert!(
            !vfs.inode_table.read().unwrap().is_children_loaded(dir.ino),
            "dir's cached listing must be dropped"
        );
        let attr = vfs.lookup(dir.ino, "new.txt").await.unwrap();
        assert_eq!(attr.size, 5);
    });
}

/// A late follow event for a path that is no longer materialized drops the
/// root listing. The re-list must not prune a directory created locally by
/// `mkdir`: the Hub has no object for an empty directory, so it is never in
/// the listing (regression: `test_fuse_simple_writes` hit ENOENT on
/// `rmdir` because the directory vanished between `mkdir` and `rmdir`).
#[test]
fn follow_relist_keeps_locally_created_empty_dir() {
    let hub = MockHub::new();
    hub.add_file("a.txt", 3, Some("h1"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        vfs.readdir(ROOT_INODE).await.unwrap();
        let dir = vfs.mkdir(ROOT_INODE, "rmtest", 0o755, 1000, 1000).await.unwrap();

        let change = follow_change("old_name.txt", FollowOp::Delete);
        VirtualFs::apply_follow_changes(&[change], &vfs.inode_table, &vfs.negative_cache, &vfs.invalidator);
        assert!(!vfs.inode_table.read().unwrap().is_children_loaded(ROOT_INODE));

        let attr = vfs.lookup(ROOT_INODE, "rmtest").await.unwrap();
        assert_eq!(attr.ino, dir.ino);
        assert!(vfs.inode_table.read().unwrap().is_children_loaded(ROOT_INODE));
        vfs.rmdir(ROOT_INODE, "rmtest").await.unwrap();
        assert!(vfs.inode_table.read().unwrap().get(dir.ino).is_none());
    });
}

/// An `update` for an already-materialized clean file is applied in place;
/// fields absent from the change keep their current value (a bare re-upload
/// carries only `uploadedAt` and must not clear the hash, size or mtime).
#[test]
fn follow_update_applies_in_place_and_merges_fields() {
    let hub = MockHub::new();
    hub.add_file("file.txt", 10, Some("h1"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let attr = vfs.lookup(ROOT_INODE, "file.txt").await.unwrap();

        let mut change = follow_change("file.txt", FollowOp::Update);
        change.size = Some(99);
        change.xet_hash = Some("h2".to_string());
        change.uploaded_at = Some("2026-05-01T00:00:00Z".to_string());
        VirtualFs::apply_follow_changes(&[change], &vfs.inode_table, &vfs.negative_cache, &vfs.invalidator);
        {
            let inodes = vfs.inode_table.read().unwrap();
            let entry = inodes.get(attr.ino).unwrap();
            assert_eq!(entry.size, 99);
            assert_eq!(entry.xet_hash.as_deref(), Some("h2"));
        }

        // Identical re-upload: only uploadedAt — hash and size unchanged.
        let mut change = follow_change("file.txt", FollowOp::Update);
        change.uploaded_at = Some("2026-05-01T00:00:01Z".to_string());
        VirtualFs::apply_follow_changes(&[change], &vfs.inode_table, &vfs.negative_cache, &vfs.invalidator);
        let mtime_after_reupload = vfs.inode_table.read().unwrap().get(attr.ino).unwrap().mtime;
        assert_eq!(
            mtime_after_reupload,
            crate::hub_api::mtime_from_str("2026-05-01T00:00:01Z")
        );

        // Size-only delta: no mtime nor uploadedAt keeps the current mtime.
        let mut change = follow_change("file.txt", FollowOp::Update);
        change.size = Some(100);
        VirtualFs::apply_follow_changes(&[change], &vfs.inode_table, &vfs.negative_cache, &vfs.invalidator);
        let inodes = vfs.inode_table.read().unwrap();
        let entry = inodes.get(attr.ino).unwrap();
        assert_eq!(entry.size, 100);
        assert_eq!(entry.xet_hash.as_deref(), Some("h2"));
        assert_eq!(
            entry.mtime, mtime_after_reupload,
            "absent mtime must keep the current one"
        );
        // Applied in place: the parent listing is still consistent, so a hot
        // directory isn't re-listed on every batch.
        assert!(
            inodes.is_children_loaded(ROOT_INODE),
            "in-place update must keep root's listing"
        );
    });
}

/// A `delete` removes a clean materialized file but never a dirty one
/// (local writes win until flushed).
#[test]
fn follow_delete_removes_clean_file_keeps_dirty() {
    let hub = MockHub::new();
    hub.add_file("a.txt", 10, Some("h1"), None);
    hub.add_file("b.txt", 10, Some("h2"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let a = vfs.lookup(ROOT_INODE, "a.txt").await.unwrap();
        let b = vfs.lookup(ROOT_INODE, "b.txt").await.unwrap();
        vfs.inode_table.write().unwrap().get_mut(b.ino).unwrap().set_dirty();

        VirtualFs::apply_follow_changes(
            &[
                follow_change("a.txt", FollowOp::Delete),
                follow_change("b.txt", FollowOp::Delete),
            ],
            &vfs.inode_table,
            &vfs.negative_cache,
            &vfs.invalidator,
        );

        let inodes = vfs.inode_table.read().unwrap();
        assert!(inodes.get(a.ino).is_none(), "clean file must be removed");
        assert!(inodes.get(b.ino).is_some(), "dirty file must be kept");
    });
}

/// Deleting every file of a directory makes the directory vanish (a bucket
/// has no directory objects), so its parent's listing must be dropped even
/// though each file was removed in place. Regression: a doc-builder run
/// deleted `transformers/main/de`, and the Hub doc pods kept listing `de`
/// (ENOENT on `de/_toctree.yml`, a 500) until a pod restart.
#[test]
fn follow_delete_of_last_files_drops_parent_listing() {
    let hub = MockHub::new();
    hub.add_file("lib/main/de/_toctree.yml", 10, Some("h1"), None);
    hub.add_file("lib/main/de/_app/x.js", 10, Some("h2"), None);
    hub.add_file("lib/main/en/_toctree.yml", 10, Some("h3"), None);
    hub.add_file("lib/_versions.yml", 10, Some("h4"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let lib = vfs.lookup(ROOT_INODE, "lib").await.unwrap();
        let main = vfs.lookup(lib.ino, "main").await.unwrap();
        vfs.readdir(main.ino).await.unwrap();
        let de = vfs.lookup(main.ino, "de").await.unwrap();
        vfs.readdir(de.ino).await.unwrap();

        hub.remove_file("lib/main/de/_toctree.yml");
        hub.remove_file("lib/main/de/_app/x.js");
        VirtualFs::apply_follow_changes(
            &[
                follow_change("lib/main/de/_toctree.yml", FollowOp::Delete),
                follow_change("lib/main/de/_app/x.js", FollowOp::Delete),
            ],
            &vfs.inode_table,
            &vfs.negative_cache,
            &vfs.invalidator,
        );

        let names: Vec<String> = vfs
            .readdir(main.ino)
            .await
            .unwrap()
            .into_iter()
            .map(|e| e.name)
            .collect();
        assert!(names.contains(&"en".to_string()));
        assert!(
            !names.contains(&"de".to_string()),
            "vanished 'de' still listed: {names:?}"
        );
        let inodes = vfs.inode_table.read().unwrap();
        assert!(
            !inodes.is_children_loaded(lib.ino),
            "'main' holds no file, so it may have vanished too: 'lib' re-lists"
        );
        assert!(
            inodes.is_children_loaded(ROOT_INODE),
            "'lib' still holds _versions.yml: the walk stops there"
        );
    });
}

/// When a remote directory loses its last file, a directory created inside
/// it by a local `mkdir` keeps it alive: the re-list of the grandparent must
/// not prune the subtree.
#[test]
fn follow_delete_keeps_dir_holding_a_local_mkdir() {
    let hub = MockHub::new();
    hub.add_file("a/b/file.txt", 10, Some("h1"), None);
    hub.add_file("a/c.txt", 10, Some("h2"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let a = vfs.lookup(ROOT_INODE, "a").await.unwrap();
        let b = vfs.lookup(a.ino, "b").await.unwrap();
        vfs.readdir(b.ino).await.unwrap();
        let local = vfs.mkdir(b.ino, "local", 0o755, 1000, 1000).await.unwrap();

        hub.remove_file("a/b/file.txt");
        VirtualFs::apply_follow_changes(
            &[follow_change("a/b/file.txt", FollowOp::Delete)],
            &vfs.inode_table,
            &vfs.negative_cache,
            &vfs.invalidator,
        );
        assert!(!vfs.inode_table.read().unwrap().is_children_loaded(a.ino));

        let names: Vec<String> = vfs.readdir(a.ino).await.unwrap().into_iter().map(|e| e.name).collect();
        assert!(names.contains(&"b".to_string()), "'b' holds a local mkdir: {names:?}");
        assert_eq!(vfs.lookup(b.ino, "local").await.unwrap().ino, local.ino);
    });
}

/// A deletion that leaves a file in the directory keeps the parent listing:
/// a hot directory is not re-listed on every deletion.
#[test]
fn follow_delete_keeps_parent_listing_when_dir_still_holds_a_file() {
    let hub = MockHub::new();
    hub.add_file("dir/a.txt", 10, Some("h1"), None);
    hub.add_file("dir/b.txt", 10, Some("h2"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let dir = vfs.lookup(ROOT_INODE, "dir").await.unwrap();
        vfs.readdir(dir.ino).await.unwrap();

        VirtualFs::apply_follow_changes(
            &[follow_change("dir/a.txt", FollowOp::Delete)],
            &vfs.inode_table,
            &vfs.negative_cache,
            &vfs.invalidator,
        );

        let inodes = vfs.inode_table.read().unwrap();
        assert!(inodes.is_children_loaded(dir.ino), "dir's listing stays consistent");
        assert!(inodes.is_children_loaded(ROOT_INODE), "root keeps its listing");
    });
}

/// Changes under directories that were never loaded are no-ops: their first
/// listing will be fresh anyway, and loaded ancestors above them stay valid.
#[test]
fn follow_change_under_unloaded_dir_is_noop() {
    let hub = MockHub::new();
    hub.add_file("a/b.txt", 10, Some("h1"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        // Root is pre-loaded at mount; "a" exists as an entry but is unloaded.
        VirtualFs::apply_follow_changes(
            &[follow_change("a/b.txt", FollowOp::Update)],
            &vfs.inode_table,
            &vfs.negative_cache,
            &vfs.invalidator,
        );
        let inodes = vfs.inode_table.read().unwrap();
        assert!(
            inodes.is_children_loaded(ROOT_INODE),
            "root listing untouched: the change is under 'a', not in root"
        );
        let a_ino = inodes.get_dir_ino("a").unwrap();
        assert!(!inodes.is_children_loaded(a_ino), "'a' stays unloaded");
    });
}

/// End-to-end follow-loop transitions against the scripted mock feed:
/// changes apply while the stream is healthy (no probe/fan-out), a plain
/// end of stream (TCP close) and a server-directed reconnect both resume
/// with the last received cursor, and a `reset` runs one full poll round
/// before re-subscribing from the fresh `updatedAt`.
#[test]
fn follow_stream_reconnects_with_cursor_and_relists_on_reset() {
    let hub = MockHub::new();
    hub.add_file("file.txt", 10, Some("h1"), None);
    hub.set_revision("rev-a");
    hub.enable_follow();
    // Session 1: ready → one change batch → the connection drops.
    hub.push_follow(FollowEvent::Ready {
        cursor: Some("c1".to_string()),
    });
    hub.push_follow(FollowEvent::Changes {
        cursor: "c2".to_string(),
        changes: vec![follow_change("new.txt", FollowOp::Add)],
    });
    hub.end_follow_stream();
    // Session 2: ready → server-directed reconnect with a newer cursor.
    hub.push_follow(FollowEvent::Ready {
        cursor: Some("c2".to_string()),
    });
    hub.push_follow(FollowEvent::Reconnect {
        cursor: Some("c5".to_string()),
    });
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        // Root was pre-loaded at mount → loaded_dir_prefixes is non-empty.
        let baseline_list_tree = hub.list_tree_call_count();
        let baseline_probes = hub.probe_revision_call_count();

        let (stop, handle) = spawn_poll_loop(&vfs, &hub, true);

        // Wait for session 3 (after the drop and the server-directed reconnect).
        wait_until(|| hub.follow_connect_log().len() >= 3).await;
        let log = hub.follow_connect_log();
        assert!(log.len() >= 3, "expected two reconnects, got {log:?}");
        // First connect: no cursor yet → since = last known updatedAt.
        assert_eq!(log[0], (None, Some("rev-a".to_string())));
        // A dropped stream resumes strictly after the last received cursor.
        assert_eq!(log[1], (Some("c2".to_string()), None));
        // A server-directed reconnect resumes from the cursor it carried.
        assert_eq!(log[2], (Some("c5".to_string()), None));
        // The change batch was applied (root's cached listing dropped) and no
        // probe or poll fan-out ran while the stream was healthy: the startup
        // probe primed the baseline, cursor reconnects don't re-probe.
        assert!(!vfs.inode_table.read().unwrap().is_children_loaded(ROOT_INODE));
        assert_eq!(
            hub.list_tree_call_count(),
            baseline_list_tree,
            "no fan-out while the stream is healthy"
        );
        assert_eq!(
            hub.probe_revision_call_count(),
            baseline_probes + 1,
            "only the startup probe"
        );

        // Re-load root so the reset's reconcile round has a prefix to list.
        vfs.readdir(ROOT_INODE).await.unwrap();
        let lists_before_reset = hub.list_tree_call_count();

        // The server buffer expired while the bucket moved on.
        hub.set_revision("rev-b");
        hub.push_follow(FollowEvent::Reset);
        wait_until(|| hub.follow_connect_log().len() >= 4).await;
        let log = hub.follow_connect_log();
        assert!(log.len() >= 4, "expected a re-subscribe after reset, got {log:?}");
        assert!(
            hub.list_tree_call_count() > lists_before_reset,
            "reset must trigger one full re-list"
        );
        // The new subscription starts from the fresh updatedAt.
        assert_eq!(log[3], (None, Some("rev-b".to_string())));

        stop.notify_one();
        let _ = handle.await;
    });
}

/// A 400 on a resume point (cursor or `since` the server no longer accepts)
/// doesn't disable live-follow: the client re-lists if the bucket moved and
/// re-subscribes from scratch, first with `since`, then live. Only a bare
/// subscribe refused falls back to polling.
#[test]
fn follow_resume_point_refused_resubscribes_from_scratch() {
    let hub = MockHub::new();
    hub.add_file("file.txt", 10, Some("h1"), None);
    hub.set_revision("rev-a");
    hub.enable_follow();
    hub.push_follow(FollowEvent::Ready {
        cursor: Some("c1".to_string()),
    });
    hub.end_follow_stream();
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let (stop, handle) = spawn_poll_loop(&vfs, &hub, true);
        wait_until(|| !hub.follow_connect_log().is_empty()).await;
        // The next two connects (cursor, then since) are refused.
        hub.fail_next_follow_connect(400);
        hub.fail_next_follow_connect(400);
        wait_until(|| hub.follow_connect_log().len() >= 4).await;
        let log = hub.follow_connect_log();
        assert!(log.len() >= 4, "expected the resume cascade, got {log:?}");
        assert_eq!(log[1], (Some("c1".to_string()), None), "cursor resume refused");
        assert_eq!(log[2], (None, Some("rev-a".to_string())), "since resume refused");
        assert_eq!(log[3], (None, None), "live subscribe accepted");

        // The live session becomes healthy and the loop is still following:
        // a later change lands.
        hub.push_follow(FollowEvent::Ready { cursor: None });
        hub.push_follow(FollowEvent::Changes {
            cursor: "c9".to_string(),
            changes: vec![follow_change("new.txt", FollowOp::Add)],
        });
        assert!(
            wait_until(|| !vfs.inode_table.read().unwrap().is_children_loaded(ROOT_INODE)).await,
            "changes must still apply after the resume cascade"
        );

        stop.notify_one();
        let _ = handle.await;
    });
}

/// A Hub without the live-follow endpoint (404) falls back permanently to
/// the interval poll loop: probes keep firing and a revision change still
/// triggers the fan-out.
#[test]
fn follow_unsupported_falls_back_to_polling() {
    let hub = MockHub::new();
    hub.add_file("file.txt", 10, Some("h1"), None);
    hub.set_revision("rev-a");
    // follow NOT enabled → follow_events reports 404.
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let baseline_list_tree = hub.list_tree_call_count();
        let (stop, handle) = spawn_poll_loop(&vfs, &hub, true);

        // The poll loop takes over: probes fire per round (beyond the
        // startup probe), no fan-out while the revision holds still.
        assert!(
            wait_until(|| hub.probe_revision_call_count() >= 5).await,
            "poll loop must keep probing"
        );
        assert_eq!(hub.list_tree_call_count(), baseline_list_tree);

        // A revision change still triggers the fan-out.
        hub.set_revision("rev-b");
        assert!(
            wait_until(|| hub.list_tree_call_count() > baseline_list_tree).await,
            "fan-out must fire on revision change"
        );

        stop.notify_one();
        let _ = handle.await;
    });
}

/// Revalidation detects remote file content change (hash changed via HEAD).
#[test]
fn revalidation_detects_hash_change() {
    let hub = MockHub::new();
    hub.add_file("file.txt", 100, Some("hash_v1"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        // Load the file into inode table
        let _ = vfs.lookup(ROOT_INODE, "file.txt").await.unwrap();

        // Simulate remote change: update HEAD response
        hub.set_head(
            "file.txt",
            Some(HeadFileInfo {
                xet_hash: Some("hash_v2".to_string()),
                etag: None,
                size: Some(200),
                last_modified: None,
            }),
        );

        // Lookup triggers revalidation → detects hash change
        let attr = vfs.lookup(ROOT_INODE, "file.txt").await.unwrap();
        let inodes = vfs.inode_table.read().unwrap();
        let entry = inodes.get(attr.ino).unwrap();
        assert_eq!(entry.xet_hash.as_deref(), Some("hash_v2"));
        assert_eq!(entry.size, 200);
    });
}

/// Revalidation detects remote deletion (HEAD returns None).
#[test]
fn poll_detects_remote_deletion_via_revalidation() {
    let hub = MockHub::new();
    hub.add_file("file.txt", 100, Some("hash1"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let _ = vfs.lookup(ROOT_INODE, "file.txt").await.unwrap();

        // Simulate remote deletion
        hub.remove_file("file.txt");
        hub.set_head("file.txt", None);

        // Lookup again triggers revalidation → detects deletion
        let result = vfs.lookup(ROOT_INODE, "file.txt").await;
        assert_eq!(result.unwrap_err(), libc::ENOENT);
    });
}

/// Dirty files are not overwritten by revalidation (uses advanced mode to avoid streaming hangs).
#[test]
fn revalidation_skips_dirty_files() {
    let hub = MockHub::new();
    hub.add_file("file.txt", 100, Some("hash1"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_advanced(&hub, &xet);

    rt.block_on(async {
        let attr = vfs.lookup(ROOT_INODE, "file.txt").await.unwrap();
        let ino = attr.ino;

        // Make the file dirty via advanced write (truncate)
        let fh = vfs.open(ino, true, true, None).await.unwrap();
        write_blocking(&vfs, ino, fh, 0, b"local").await.unwrap();
        vfs.release(fh).await.unwrap();

        // Change remote HEAD response
        hub.set_head(
            "file.txt",
            Some(HeadFileInfo {
                xet_hash: Some("hash_v2".to_string()),
                etag: None,
                size: Some(500),
                last_modified: None,
            }),
        );

        // Lookup triggers revalidation — but dirty files skip it
        let attr2 = vfs.lookup(ROOT_INODE, "file.txt").await.unwrap();
        let inodes = vfs.inode_table.read().unwrap();
        let entry = inodes.get(attr2.ino).unwrap();
        assert!(entry.is_dirty());
        // Hash and size must remain unchanged (not overwritten by remote)
        assert_eq!(entry.xet_hash.as_deref(), Some("hash1"));
        assert_ne!(entry.size, 500, "dirty file size should not be updated from remote");
    });
}

/// A polled directory whose fresh listing no longer has a subdirectory (it
/// lost its last file) drops its listing, so the next readdir prunes it.
#[test]
fn poll_drops_listing_with_vanished_subdirectory() {
    let hub = MockHub::new_repo();
    hub.add_file("main/de/_toctree.yml", 10, Some("h1"), None);
    hub.add_file("main/en/_toctree.yml", 10, Some("h2"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_repo(&hub, &xet);

    rt.block_on(async {
        let main = vfs.lookup(ROOT_INODE, "main").await.unwrap();
        vfs.readdir(main.ino).await.unwrap();
        hub.remove_file("main/de/_toctree.yml");

        let prefixes = vfs.inode_table.read().unwrap().loaded_dir_prefixes();
        let mut remote = Vec::new();
        for prefix in &prefixes {
            remote.extend(hub.list_tree(prefix).await.unwrap());
        }
        let polled: std::collections::HashSet<String> = prefixes.into_iter().collect();
        VirtualFs::apply_poll_diff(remote, &polled, &vfs.inode_table, &vfs.negative_cache, &vfs.invalidator);

        let names: Vec<String> = vfs
            .readdir(main.ino)
            .await
            .unwrap()
            .into_iter()
            .map(|e| e.name)
            .collect();
        assert!(names.contains(&"en".to_string()));
        assert!(
            !names.contains(&"de".to_string()),
            "vanished 'de' still listed: {names:?}"
        );
    });
}

/// Poll skips unloaded directories: files under unexplored dirs don't trigger invalidation.
#[test]
fn poll_skips_unloaded_directories() {
    let hub = MockHub::new_repo();
    hub.add_file("root.txt", 10, Some("h1"), None);
    hub.add_file("a/deep/file.txt", 20, Some("h2"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_repo(&hub, &xet);

    rt.block_on(async {
        // Only explore root — dir "a" is known but "a/deep" is NOT loaded.
        let _ = vfs.lookup(ROOT_INODE, "root.txt").await.unwrap();
        let a = vfs.lookup(ROOT_INODE, "a").await.unwrap();

        // Confirm "a" children are NOT loaded (never did readdir/lookup inside "a").
        {
            let inodes = vfs.inode_table.read().unwrap();
            assert!(!inodes.is_children_loaded(a.ino), "dir 'a' should not be loaded yet");
            assert!(inodes.is_children_loaded(ROOT_INODE), "root should be loaded");
        }

        // Simulate a poll cycle (same as poll_remote_changes: list each loaded prefix).
        let prefixes = vfs.inode_table.read().unwrap().loaded_dir_prefixes();
        let mut remote = Vec::new();
        for prefix in &prefixes {
            remote.extend(hub.list_tree(prefix).await.unwrap());
        }
        let polled: std::collections::HashSet<String> = prefixes.into_iter().collect();
        VirtualFs::apply_poll_diff(remote, &polled, &vfs.inode_table, &vfs.negative_cache, &vfs.invalidator);

        // Dir "a" should still NOT have children_loaded set (unchanged).
        // Root should still be loaded (not invalidated).
        {
            let inodes = vfs.inode_table.read().unwrap();
            assert!(
                !inodes.is_children_loaded(a.ino),
                "dir 'a' should still be unloaded after poll"
            );
            assert!(
                inodes.is_children_loaded(ROOT_INODE),
                "root should still be loaded (no new root-level files)"
            );
        }
    });
}

/// Poll detects new files in loaded directories and invalidates them.
#[test]
fn poll_invalidates_loaded_dir_with_new_file() {
    let hub = MockHub::new_repo();
    hub.add_file("file.txt", 10, Some("h1"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_repo(&hub, &xet);

    rt.block_on(async {
        // Load root fully.
        let _ = vfs.lookup(ROOT_INODE, "file.txt").await.unwrap();
        assert!(vfs.inode_table.read().unwrap().is_children_loaded(ROOT_INODE));

        // Add a new file remotely.
        hub.add_file("new.txt", 50, Some("h2"), None);

        let prefixes = vfs.inode_table.read().unwrap().loaded_dir_prefixes();
        let mut remote = Vec::new();
        for prefix in &prefixes {
            remote.extend(hub.list_tree(prefix).await.unwrap());
        }
        let polled: std::collections::HashSet<String> = prefixes.into_iter().collect();
        VirtualFs::apply_poll_diff(remote, &polled, &vfs.inode_table, &vfs.negative_cache, &vfs.invalidator);

        // Root should be invalidated because it's loaded and has a new file.
        assert!(
            !vfs.inode_table.read().unwrap().is_children_loaded(ROOT_INODE),
            "root should be invalidated after new file detected"
        );
    });
}

/// Poll detects a remote file update (hash change) in a loaded directory.
#[test]
fn poll_detects_file_update_in_loaded_dir() {
    let hub = MockHub::new_repo();
    hub.add_file("data.txt", 10, Some("old_hash"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_repo(&hub, &xet);

    rt.block_on(async {
        let attr = vfs.lookup(ROOT_INODE, "data.txt").await.unwrap();
        let ino = attr.ino;
        assert_eq!(attr.size, 10);

        // Simulate remote update: same path, new hash and size.
        hub.add_file("data.txt", 99, Some("new_hash"), None);

        let prefixes = vfs.inode_table.read().unwrap().loaded_dir_prefixes();
        let mut remote = Vec::new();
        for prefix in &prefixes {
            remote.extend(hub.list_tree(prefix).await.unwrap());
        }
        let polled: std::collections::HashSet<String> = prefixes.into_iter().collect();
        VirtualFs::apply_poll_diff(remote, &polled, &vfs.inode_table, &vfs.negative_cache, &vfs.invalidator);

        let inodes = vfs.inode_table.read().unwrap();
        let entry = inodes.get(ino).unwrap();
        assert_eq!(entry.size, 99, "poll should update size");
        assert_eq!(entry.xet_hash.as_deref(), Some("new_hash"), "poll should update hash");
    });
}

/// Regression for #160: poll calls the invalidator with the changed inode.
///
/// The NFS adapter relies on this callback to evict its pooled file handle —
/// pooled handles bind to the xet_hash captured at open() time, so without
/// eviction subsequent reads serve pre-update content while `stat` already
/// reports the new size.
#[test]
fn poll_calls_invalidator_for_updated_file() {
    let hub = MockHub::new_repo();
    hub.add_file("data.txt", 10, Some("old_hash"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_repo(&hub, &xet);

    let invalidated: Arc<std::sync::Mutex<Vec<u64>>> = Arc::new(std::sync::Mutex::new(Vec::new()));
    {
        let sink = invalidated.clone();
        vfs.set_invalidator(Box::new(move |ino, _kind| {
            sink.lock().unwrap().push(ino);
        }));
    }

    rt.block_on(async {
        let attr = vfs.lookup(ROOT_INODE, "data.txt").await.unwrap();
        let ino = attr.ino;

        // Remote update: same path, new hash and size.
        hub.add_file("data.txt", 99, Some("new_hash"), None);

        let prefixes = vfs.inode_table.read().unwrap().loaded_dir_prefixes();
        let mut remote = Vec::new();
        for prefix in &prefixes {
            remote.extend(hub.list_tree(prefix).await.unwrap());
        }
        let polled: std::collections::HashSet<String> = prefixes.into_iter().collect();
        VirtualFs::apply_poll_diff(remote, &polled, &vfs.inode_table, &vfs.negative_cache, &vfs.invalidator);

        let calls = invalidated.lock().unwrap();
        assert!(
            calls.contains(&ino),
            "invalidator must be called for the updated inode (got {:?})",
            *calls,
        );
    });
}

/// Poll detects a remote file deletion in a loaded directory.
#[test]
fn poll_detects_file_deletion_in_loaded_dir() {
    let hub = MockHub::new_repo();
    hub.add_file("ephemeral.txt", 10, Some("h1"), None);
    hub.add_file("keeper.txt", 20, Some("h2"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_repo(&hub, &xet);

    rt.block_on(async {
        let _ = vfs.lookup(ROOT_INODE, "ephemeral.txt").await.unwrap();
        let _ = vfs.lookup(ROOT_INODE, "keeper.txt").await.unwrap();

        // Remove the file remotely.
        hub.remove_file("ephemeral.txt");

        let prefixes = vfs.inode_table.read().unwrap().loaded_dir_prefixes();
        let mut remote = Vec::new();
        for prefix in &prefixes {
            remote.extend(hub.list_tree(prefix).await.unwrap());
        }
        let polled: std::collections::HashSet<String> = prefixes.into_iter().collect();
        VirtualFs::apply_poll_diff(remote, &polled, &vfs.inode_table, &vfs.negative_cache, &vfs.invalidator);

        // ephemeral.txt should be gone, keeper.txt should remain.
        assert_eq!(vfs.lookup(ROOT_INODE, "ephemeral.txt").await.unwrap_err(), libc::ENOENT);
        vfs.lookup(ROOT_INODE, "keeper.txt").await.unwrap();
    });
}

/// Poll skips deletion of inodes with open file handles.
#[test]
fn poll_skips_deletion_with_open_handles() {
    let hub = MockHub::new_repo();
    hub.add_file("open.txt", 10, Some("h1"), None);
    hub.add_file("closed.txt", 20, Some("h2"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_repo(&hub, &xet);

    rt.block_on(async {
        let open_attr = vfs.lookup(ROOT_INODE, "open.txt").await.unwrap();
        let _ = vfs.lookup(ROOT_INODE, "closed.txt").await.unwrap();

        // Open a handle on open.txt (lazy read handle)
        let fh = vfs.open(open_attr.ino, false, false, None).await.unwrap();

        // Remove both files remotely
        hub.remove_file("open.txt");
        hub.remove_file("closed.txt");

        let prefixes = vfs.inode_table.read().unwrap().loaded_dir_prefixes();
        let mut remote = Vec::new();
        for prefix in &prefixes {
            remote.extend(hub.list_tree(prefix).await.unwrap());
        }
        let polled: std::collections::HashSet<String> = prefixes.into_iter().collect();
        VirtualFs::apply_poll_diff(remote, &polled, &vfs.inode_table, &vfs.negative_cache, &vfs.invalidator);

        // closed.txt should be deleted (no open handles)
        assert_eq!(vfs.lookup(ROOT_INODE, "closed.txt").await.unwrap_err(), libc::ENOENT);

        // open.txt: inode survives as orphan (nlink=0), but path is unlinked
        {
            let inodes = vfs.inode_table.read().unwrap();
            let entry = inodes.get(open_attr.ino).expect("orphan inode should survive");
            assert_eq!(entry.nlink, 0, "inode should be orphaned (nlink=0)");
            assert!(
                inodes.lookup_child(ROOT_INODE, "open.txt").is_none(),
                "open.txt should not be visible by name"
            );
        }

        // Release the handle: release() cleans up the orphan
        vfs.release(fh).await.unwrap();

        let inodes = vfs.inode_table.read().unwrap();
        assert!(
            inodes.get(open_attr.ino).is_none(),
            "orphan should be removed after release"
        );
    });
}

/// Regression for #195: a remote deletion of a file with open handles must
/// invalidate that inode with `AttrOnly` (never a blocking page drop, which
/// would deadlock against the in-flight read holding the inode's folio lock),
/// while a file with no open handles is invalidated with `Pages`. The unlinked
/// parent directory is always invalidated with `Pages`.
#[test]
fn poll_deletion_uses_attr_only_for_open_handles() {
    let hub = MockHub::new_repo();
    hub.add_file("open.txt", 10, Some("h1"), None);
    hub.add_file("closed.txt", 20, Some("h2"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_repo(&hub, &xet);

    let calls: Arc<std::sync::Mutex<Vec<(u64, InvalKind)>>> = Arc::new(std::sync::Mutex::new(Vec::new()));
    {
        let sink = calls.clone();
        vfs.set_invalidator(Box::new(move |ino, kind| {
            sink.lock().unwrap().push((ino, kind));
        }));
    }

    rt.block_on(async {
        let open_attr = vfs.lookup(ROOT_INODE, "open.txt").await.unwrap();
        let closed_attr = vfs.lookup(ROOT_INODE, "closed.txt").await.unwrap();

        // Hold an open handle on open.txt; closed.txt has none.
        let fh = vfs.open(open_attr.ino, false, false, None).await.unwrap();

        hub.remove_file("open.txt");
        hub.remove_file("closed.txt");

        let prefixes = vfs.inode_table.read().unwrap().loaded_dir_prefixes();
        let mut remote = Vec::new();
        for prefix in &prefixes {
            remote.extend(hub.list_tree(prefix).await.unwrap());
        }
        let polled: std::collections::HashSet<String> = prefixes.into_iter().collect();
        VirtualFs::apply_poll_diff(remote, &polled, &vfs.inode_table, &vfs.negative_cache, &vfs.invalidator);

        // Snapshot (releasing the lock) so the guard isn't held across the await below.
        let recorded = calls.lock().unwrap().clone();
        assert!(
            recorded.contains(&(open_attr.ino, InvalKind::AttrOnly)),
            "orphaned open inode must be invalidated AttrOnly (got {:?})",
            recorded,
        );
        assert!(
            !recorded
                .iter()
                .any(|&(ino, k)| ino == open_attr.ino && k == InvalKind::Pages),
            "orphaned open inode must never get a blocking Pages drop (got {:?})",
            recorded,
        );
        assert!(
            recorded.contains(&(closed_attr.ino, InvalKind::Pages)),
            "deleted inode without handles must be invalidated Pages (got {:?})",
            recorded,
        );
        assert!(
            recorded.contains(&(ROOT_INODE, InvalKind::Pages)),
            "unlinked parent dir must be invalidated Pages (got {:?})",
            recorded,
        );

        vfs.release(fh).await.unwrap();
    });
}

/// Regression for #195: a remote *update* of a file with open handles must also
/// use `AttrOnly` — an updated open file deadlocks the same way as a deleted one
/// if a full page invalidation races the in-flight read. A file with no open
/// handle gets `Pages` so its stale cache is dropped.
#[test]
fn poll_update_uses_attr_only_for_open_handles() {
    let hub = MockHub::new_repo();
    hub.add_file("open.txt", 10, Some("old_a"), None);
    hub.add_file("closed.txt", 10, Some("old_b"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_repo(&hub, &xet);

    let calls: Arc<std::sync::Mutex<Vec<(u64, InvalKind)>>> = Arc::new(std::sync::Mutex::new(Vec::new()));
    {
        let sink = calls.clone();
        vfs.set_invalidator(Box::new(move |ino, kind| {
            sink.lock().unwrap().push((ino, kind));
        }));
    }

    rt.block_on(async {
        let open_attr = vfs.lookup(ROOT_INODE, "open.txt").await.unwrap();
        let closed_attr = vfs.lookup(ROOT_INODE, "closed.txt").await.unwrap();
        let fh = vfs.open(open_attr.ino, false, false, None).await.unwrap();

        // Remote content changes on both files.
        hub.add_file("open.txt", 99, Some("new_a"), None);
        hub.add_file("closed.txt", 99, Some("new_b"), None);

        let prefixes = vfs.inode_table.read().unwrap().loaded_dir_prefixes();
        let mut remote = Vec::new();
        for prefix in &prefixes {
            remote.extend(hub.list_tree(prefix).await.unwrap());
        }
        let polled: std::collections::HashSet<String> = prefixes.into_iter().collect();
        VirtualFs::apply_poll_diff(remote, &polled, &vfs.inode_table, &vfs.negative_cache, &vfs.invalidator);

        // Snapshot (releasing the lock) so the guard isn't held across the await below.
        let recorded = calls.lock().unwrap().clone();
        assert!(
            recorded.contains(&(open_attr.ino, InvalKind::AttrOnly)),
            "updated open inode must be invalidated AttrOnly (got {:?})",
            recorded,
        );
        assert!(
            recorded.contains(&(closed_attr.ino, InvalKind::Pages)),
            "updated inode without handles must be invalidated Pages (got {:?})",
            recorded,
        );

        vfs.release(fh).await.unwrap();
    });
}

/// Poll with multiple loaded directories fetches each independently.
#[test]
fn poll_multiple_loaded_dirs() {
    let hub = MockHub::new_repo();
    hub.add_file("root.txt", 10, Some("h1"), None);
    hub.add_file("sub/nested.txt", 20, Some("h2"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_repo(&hub, &xet);

    rt.block_on(async {
        // Load both root and sub directory via readdir — lookup alone no
        // longer populates the full children listing (it uses HEAD for point
        // resolution), but the poll loop only watches dirs that have been
        // readdir'd.
        let _ = vfs.readdir(ROOT_INODE).await.unwrap();
        let sub = vfs.lookup(ROOT_INODE, "sub").await.unwrap();
        let _ = vfs.readdir(sub.ino).await.unwrap();

        // Both dirs should be loaded.
        {
            let inodes = vfs.inode_table.read().unwrap();
            assert!(inodes.is_children_loaded(ROOT_INODE));
            assert!(inodes.is_children_loaded(sub.ino));
        }

        // Update file in sub, add file in root.
        hub.add_file("sub/nested.txt", 99, Some("h2_new"), None);
        hub.add_file("new_root.txt", 5, Some("h3"), None);

        let prefixes = vfs.inode_table.read().unwrap().loaded_dir_prefixes();
        assert!(prefixes.len() >= 2, "should poll at least 2 dirs");

        let mut remote = Vec::new();
        for prefix in &prefixes {
            remote.extend(hub.list_tree(prefix).await.unwrap());
        }
        let polled: std::collections::HashSet<String> = prefixes.into_iter().collect();
        VirtualFs::apply_poll_diff(remote, &polled, &vfs.inode_table, &vfs.negative_cache, &vfs.invalidator);

        // sub/nested.txt should be updated.
        let nested_ino = vfs.lookup(sub.ino, "nested.txt").await.unwrap().ino;
        let inodes = vfs.inode_table.read().unwrap();
        let entry = inodes.get(nested_ino).unwrap();
        assert_eq!(entry.size, 99);
        assert_eq!(entry.xet_hash.as_deref(), Some("h2_new"));
    });
}

/// Poll with a failed prefix fetch does not spuriously delete files in that dir.
#[test]
fn poll_failed_prefix_no_spurious_deletion() {
    let hub = MockHub::new_repo();
    hub.add_file("root.txt", 10, Some("h1"), None);
    hub.add_file("sub/file.txt", 20, Some("h2"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_repo(&hub, &xet);

    rt.block_on(async {
        // Load both dirs
        let _ = vfs.lookup(ROOT_INODE, "root.txt").await.unwrap();
        let sub = vfs.lookup(ROOT_INODE, "sub").await.unwrap();
        let _ = vfs.lookup(sub.ino, "file.txt").await.unwrap();

        // Simulate poll where "sub" prefix failed (only root succeeded)
        let root_entries = hub.list_tree("").await.unwrap();
        let polled: std::collections::HashSet<String> = ["".to_string()].into_iter().collect();
        VirtualFs::apply_poll_diff(
            root_entries,
            &polled,
            &vfs.inode_table,
            &vfs.negative_cache,
            &vfs.invalidator,
        );

        // sub/file.txt must NOT be deleted (its prefix wasn't polled)
        vfs.lookup(sub.ino, "file.txt").await.unwrap();
    });
}

/// Poll after invalidation does not delete files from invalidated dirs.
#[test]
fn poll_after_invalidation_no_spurious_deletion() {
    let hub = MockHub::new_repo();
    hub.add_file("a.txt", 10, Some("h1"), None);
    hub.add_file("b.txt", 20, Some("h2"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_repo(&hub, &xet);

    rt.block_on(async {
        let _ = vfs.lookup(ROOT_INODE, "a.txt").await.unwrap();
        let _ = vfs.lookup(ROOT_INODE, "b.txt").await.unwrap();

        // First poll: add a new file → root gets invalidated
        hub.add_file("new.txt", 5, Some("h3"), None);
        let prefixes = vfs.inode_table.read().unwrap().loaded_dir_prefixes();
        let mut remote = Vec::new();
        for prefix in &prefixes {
            remote.extend(hub.list_tree(prefix).await.unwrap());
        }
        let polled: std::collections::HashSet<String> = prefixes.into_iter().collect();
        VirtualFs::apply_poll_diff(remote, &polled, &vfs.inode_table, &vfs.negative_cache, &vfs.invalidator);

        // Root is now invalidated (children_loaded=false).
        // Second poll: root is NOT in loaded_dir_prefixes anymore.
        let prefixes2 = vfs.inode_table.read().unwrap().loaded_dir_prefixes();
        let mut remote2 = Vec::new();
        for prefix in &prefixes2 {
            remote2.extend(hub.list_tree(prefix).await.unwrap());
        }
        let polled2: std::collections::HashSet<String> = prefixes2.into_iter().collect();
        VirtualFs::apply_poll_diff(
            remote2,
            &polled2,
            &vfs.inode_table,
            &vfs.negative_cache,
            &vfs.invalidator,
        );

        // a.txt and b.txt must still exist (not spuriously deleted)
        let inodes = vfs.inode_table.read().unwrap();
        assert!(inodes.get_by_path("a.txt").is_some(), "a.txt must survive invalidation");
        assert!(inodes.get_by_path("b.txt").is_some(), "b.txt must survive invalidation");
    });
}

/// When a subdirectory is deleted remotely, its files are cleaned up.
/// The parent listing no longer shows the dir, so its prefix is marked
/// as polled (deleted dir) and its files are removed.
#[test]
fn poll_detects_deleted_subdirectory() {
    let hub = MockHub::new_repo();
    hub.add_file("root.txt", 10, Some("h1"), None);
    hub.add_file("sub/child.txt", 20, Some("h2"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_repo(&hub, &xet);

    rt.block_on(async {
        // Load both dirs
        let _ = vfs.lookup(ROOT_INODE, "root.txt").await.unwrap();
        let sub = vfs.lookup(ROOT_INODE, "sub").await.unwrap();
        let _ = vfs.lookup(sub.ino, "child.txt").await.unwrap();

        // Delete the subdir remotely
        hub.remove_file("sub/child.txt");

        // Simulate poll: root succeeds, "sub" fails (404 → removed from Hub).
        // The parent listing (root) no longer shows "sub" as a directory.
        let root_entries = hub.list_tree("").await.unwrap();
        // "sub" is not in root_entries anymore (no files under "sub/" means no dir entry).
        // Mark "sub" as polled since its parent confirmed it's gone.
        let polled: std::collections::HashSet<String> = ["".to_string(), "sub".to_string()].into_iter().collect();

        // Also include root entries
        VirtualFs::apply_poll_diff(
            root_entries,
            &polled,
            &vfs.inode_table,
            &vfs.negative_cache,
            &vfs.invalidator,
        );

        // sub/child.txt should be deleted
        let inodes = vfs.inode_table.read().unwrap();
        assert!(
            inodes.get_by_path("sub/child.txt").is_none(),
            "deleted dir's files must be removed"
        );
    });
}

// ── negative cache ──────────────────────────────────────────────────

/// Negative cache prevents repeated ENOENT lookups from hitting the Hub.
#[test]
fn negative_cache_prevents_repeated_lookups() {
    let hub = MockHub::new();
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        // First lookup: ENOENT, populates negative cache
        let r1 = vfs.lookup(ROOT_INODE, "missing.txt").await;
        assert_eq!(r1.unwrap_err(), libc::ENOENT);
        assert!(
            vfs.negative_cache_check("missing.txt"),
            "path should be in negative cache"
        );

        // Second lookup: should hit negative cache (no Hub call)
        let r2 = vfs.lookup(ROOT_INODE, "missing.txt").await;
        assert_eq!(r2.unwrap_err(), libc::ENOENT);
    });
}

/// create() clears negative cache entry for the created path.
#[test]
fn negative_cache_cleared_on_create() {
    let hub = MockHub::new();
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        // Populate negative cache
        let _ = vfs.lookup(ROOT_INODE, "new.txt").await;

        // Create the file
        let (attr, fh) = vfs
            .create(ROOT_INODE, "new.txt", 0o644, 1000, 1000, Some(1))
            .await
            .unwrap();

        // Lookup should now succeed (negative cache was cleared)
        let found = vfs.lookup(ROOT_INODE, "new.txt").await.unwrap();
        assert_eq!(found.ino, attr.ino);

        vfs.release(fh).await.unwrap();
    });
}

/// write() on a read-only VFS returns EROFS.
#[test]
fn write_readonly_vfs_erofs() {
    let hub = MockHub::new();
    hub.add_file("file.txt", 100, Some("h1"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_readonly(&hub, &xet);

    rt.block_on(async {
        let attr = vfs.lookup(ROOT_INODE, "file.txt").await.unwrap();
        // Can't even open writable on RO vfs, so use a fake fh
        let result = write_blocking(&vfs, attr.ino, 99999, 0, b"x").await;
        assert_eq!(result.unwrap_err(), libc::EROFS);
    });
}

// ── getattr ─────────────────────────────────────────────────────────

/// getattr on a file returns correct attributes.
#[test]
fn getattr_file() {
    let hub = MockHub::new();
    hub.add_file("file.txt", 42, Some("h1"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let lookup = vfs.lookup(ROOT_INODE, "file.txt").await.unwrap();
        let attr = vfs.getattr(lookup.ino).unwrap();
        assert_eq!(attr.size, 42);
        assert_eq!(attr.kind, InodeKind::File);
        assert_eq!(attr.perm, 0o644);
    });
}

// ── mkdir ───────────────────────────────────────────────────────────

/// mkdir creates a new directory with children_loaded=true.
#[test]
fn mkdir_children_loaded() {
    let hub = MockHub::new();
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let attr = vfs.mkdir(ROOT_INODE, "newdir", 0o755, 1000, 1000).await.unwrap();
        assert_eq!(attr.kind, InodeKind::Directory);

        // Should be able to readdir immediately (children_loaded = true)
        let entries = vfs.readdir(attr.ino).await.unwrap();
        // Only . and ..
        assert_eq!(entries.len(), 2);
    });
}

/// mkdir on a nonexistent parent returns ENOENT.
#[test]
fn mkdir_parent_enoent() {
    let hub = MockHub::new();
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let result = vfs.mkdir(99999, "newdir", 0o755, 1000, 1000).await;
        assert_eq!(result.unwrap_err(), libc::ENOENT);
    });
}

// ── ensure_subtree_loaded ───────────────────────────────────────────

/// Renaming a directory with nested children moves all descendants.
/// Uses serve_lookup_from_cache to avoid revalidation interference.
#[test]
fn rename_dir_with_nested_children() {
    let hub = MockHub::new();
    hub.add_dir("a");
    hub.add_dir("a/b");
    hub.add_file("a/b/deep.txt", 10, Some("h1"), None);
    let xet = MockXet::new();
    let rt = new_runtime();
    let vfs = make_test_vfs(
        hub.clone(),
        xet.clone(),
        TestOpts {
            serve_lookup_from_cache: true,
            metadata_ttl: Duration::from_secs(600),
            ..Default::default()
        },
        &rt,
    );

    rt.block_on(async {
        // Pre-load the full tree
        let a = vfs.lookup(ROOT_INODE, "a").await.unwrap();
        let b = vfs.lookup(a.ino, "b").await.unwrap();
        let deep = vfs.lookup(b.ino, "deep.txt").await.unwrap();
        assert_eq!(deep.size, 10);

        // Rename "a" -> "x"
        vfs.rename(ROOT_INODE, "a", ROOT_INODE, "x", false).await.unwrap();

        // Descendants should still be accessible under new name
        let x = vfs.lookup(ROOT_INODE, "x").await.unwrap();
        assert_eq!(x.ino, a.ino);

        let b2 = vfs.lookup(x.ino, "b").await.unwrap();
        let deep2 = vfs.lookup(b2.ino, "deep.txt").await.unwrap();
        assert_eq!(deep2.size, 10);
    });
}

// ── short-read protection ────────────────────────────────────────────

/// Reads at a fetch boundary must NOT return a short read (fewer
/// bytes than the kernel requested) unless the read reaches real EOF.
/// The Linux FUSE kernel module shrinks i_size on short reads
/// (fuse_read_update_size), which truncates the file from the app's view.
#[test]
fn read_no_short_read_at_buffer_boundary() {
    let hub = MockHub::new();
    // File larger than the first read-ahead windows, so that reads cross
    // fetch boundaries and must wait for more data rather than returning a
    // short read.
    let file_size: usize = 10 * 1024 * 1024;
    let content: Vec<u8> = (0..file_size).map(|i| (i % 251) as u8).collect();
    hub.add_file("big.bin", file_size as u64, Some("big_hash"), None);
    let xet = MockXet::new();
    xet.add_file("big_hash", &content);
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let attr = vfs.lookup(ROOT_INODE, "big.bin").await.unwrap();
        let fh = vfs.open(attr.ino, false, false, None).await.unwrap();

        // Simulate sequential reads of 128 KiB (typical FUSE read size).
        // They cross several fetch boundaries; a read that crosses one must
        // still return a full 128 KiB, not a short read.
        let chunk_size: u32 = 128 * 1024;
        let mut offset: u64 = 0;
        while offset < file_size as u64 {
            let (data, eof) = vfs.read(fh, offset, chunk_size).await.unwrap();
            let remaining = file_size as u64 - offset;
            if remaining >= chunk_size as u64 {
                // Must return full chunk, never a short read
                assert_eq!(
                    data.len(),
                    chunk_size as usize,
                    "short read at offset {}: got {} bytes, expected {} (file_size={})",
                    offset,
                    data.len(),
                    chunk_size,
                    file_size,
                );
                // eof may be true when this read reaches exactly file_size
                if remaining > chunk_size as u64 {
                    assert!(!eof, "unexpected eof at offset {} (remaining={})", offset, remaining);
                }
            } else {
                // Final read at EOF — short is fine
                assert_eq!(data.len(), remaining as usize);
                assert!(eof);
            }
            // Verify content correctness
            for (i, &b) in data.iter().enumerate() {
                let expected = ((offset as usize + i) % 251) as u8;
                assert_eq!(b, expected, "wrong byte at offset {}", offset as usize + i);
            }
            offset += data.len() as u64;
        }
        assert_eq!(offset, file_size as u64);

        vfs.release(fh).await.unwrap();
    });
}

// ── shutdown ────────────────────────────────────────────────────────

/// `drain` must not return while another flush has a batch in flight, however
/// the two interleave.
///
/// The failure mode: shutdown observes "nothing in flight" and "queue empty" as
/// two separate checks. A flush between them takes the retry out of the queue
/// (so the queue reads empty) but has not marked its paths in flight yet, so
/// shutdown concludes there is nothing left and returns while the Hub request is
/// still on the wire — leaving a successfully `rm`'d object on the Hub.
///
/// This races a background retrying flush against `drain` and requires that at
/// least one attempt reaches the Hub after the retry was picked up.
#[test]
fn drain_does_not_return_while_a_retry_is_being_sent() {
    let hub = MockHub::new();
    let q = super::flush::DeleteQueue::direct_with_grace(hub.clone(), Duration::from_secs(60));
    let rt = new_runtime();

    rt.block_on(async {
        q.enqueue("a".to_string());
        // First attempt is rejected, so the delete is queued again for `drain`.
        hub.fail_batch_with_status(503, 1);

        // Hold the batch that carries the retry, before the Hub applies it, and
        // return from `drain` only after it is released.
        let gate = hub.install_presend_gate();
        let drain = tokio::spawn({
            let q = q.clone();
            async move { q.drain().await }
        });
        gate.wait_reached().await;

        // The retry is on the wire: `drain` must not have returned yet.
        assert!(
            !drain.is_finished(),
            "drain returned while the retry was still in flight"
        );

        gate.release();
        tokio::time::timeout(Duration::from_secs(5), drain)
            .await
            .expect("drain did not return after the retry landed")
            .unwrap();

        let ops = all_ops(&hub.take_batch_log());
        assert!(
            ops.iter()
                .any(|op| matches!(op, BatchOp::DeleteFile { path } if path == "a")),
            "the retried delete must land before shutdown returns: {ops:?}"
        );
    });
}

/// A `rm` in advanced mode returns success once the delete is *queued*. If the
/// mount shuts down right after and the first batch is rejected (a 503), that
/// queued delete is the last chance to land it: shutdown must retry, or the
/// caller is told the file is gone while it stays on the Hub.
///
/// Regression: shutdown used to make a single `flush_deletes` attempt, which
/// re-queued the delete and then exited without retrying.
#[test]
fn shutdown_retries_a_delete_the_hub_rejected() {
    let hub = MockHub::new();
    let xet = MockXet::new();
    let (rt, vfs) = vfs_advanced(&hub, &xet);

    rt.block_on(async {
        hub.add_file("a", 4, Some("h_a"), None);
        vfs.lookup(ROOT_INODE, "a").await.unwrap();
        // `rm a`: success, delete queued.
        vfs.unlink(ROOT_INODE, "a").await.unwrap();
    });

    // The first batch is rejected transiently; later attempts succeed.
    hub.fail_batch_with_status(503, 1);
    vfs.shutdown();

    let ops = all_ops(&hub.take_batch_log());
    let deletes = ops
        .iter()
        .filter(|op| matches!(op, BatchOp::DeleteFile { path } if path == "a"))
        .count();
    assert_eq!(
        deletes, 1,
        "shutdown must retry the rejected delete and land it exactly once: {ops:?}"
    );
}

/// `drain` gives up after a bounded number of attempts instead of spinning
/// against a Hub that keeps rejecting the batch: shutdown has a deadline.
#[test]
fn drain_gives_up_after_bounded_retries() {
    let hub = MockHub::new();
    let q = super::flush::DeleteQueue::direct_with_grace(hub.clone(), Duration::from_secs(60));
    let rt = new_runtime();

    rt.block_on(async {
        q.enqueue("a".to_string());
        // Always transient-fail: every attempt is rejected.
        hub.fail_batch_with_status(503, 1000);

        // Must return (not hang) rather than retry forever.
        tokio::time::timeout(Duration::from_secs(5), q.drain())
            .await
            .expect("drain must give up on a permanently failing Hub");

        let attempts = hub.take_batch_log().len();
        assert_eq!(attempts, 0, "rejected batches are not logged");
        // Still queued, for a later retry or an explicit give-up log.
        assert!(q.queued_paths_for_test().iter().any(|p| p == "a"));
    });
}

/// Several consecutive transient rejections during shutdown are still retried
/// (up to the bound), so a brief Hub outage at teardown does not lose the delete.
#[test]
fn shutdown_retries_repeated_delete_rejections() {
    let hub = MockHub::new();
    let xet = MockXet::new();
    let (rt, vfs) = vfs_advanced(&hub, &xet);

    rt.block_on(async {
        hub.add_file("a", 4, Some("h_a"), None);
        vfs.lookup(ROOT_INODE, "a").await.unwrap();
        vfs.unlink(ROOT_INODE, "a").await.unwrap();
    });

    // Two rejections: both drain attempts absorb them.
    hub.fail_batch_with_status(503, 2);
    vfs.shutdown();

    let ops = all_ops(&hub.take_batch_log());
    assert_eq!(
        ops.iter()
            .filter(|op| matches!(op, BatchOp::DeleteFile { path } if path == "a"))
            .count(),
        1,
        "the delete must land once after the retries: {ops:?}"
    );
}

/// Streaming mode routes through the same shutdown drain: a rejected delete is
/// retried there too.
#[test]
fn shutdown_retries_a_rejected_streaming_delete() {
    let hub = MockHub::new();
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        hub.add_file("a", 4, Some("h_a"), None);
        vfs.lookup(ROOT_INODE, "a").await.unwrap();
        // Queue the delete without sending it: advanced-mode `unlink` semantics
        // are what the shutdown drain has to cover.
        vfs.delete_queue.enqueue("a".to_string());
    });

    hub.fail_batch_with_status(503, 1);
    vfs.shutdown();

    let ops = all_ops(&hub.take_batch_log());
    assert!(
        ops.iter()
            .any(|op| matches!(op, BatchOp::DeleteFile { path } if path == "a")),
        "streaming shutdown must retry the rejected delete: {ops:?}"
    );
}

/// `shutdown()` with dirty files flushes them before completing.
#[test]
fn shutdown_flushes_dirty() {
    let hub = MockHub::new();
    let xet = MockXet::new();
    let (rt, vfs) = vfs_advanced(&hub, &xet);

    rt.block_on(async {
        let (attr, fh) = vfs
            .create(ROOT_INODE, "dirty.txt", 0o644, 1000, 1000, None)
            .await
            .unwrap();
        write_blocking(&vfs, attr.ino, fh, 0, b"unflushed data").await.unwrap();
        vfs.release(fh).await.unwrap();
    });

    // File should be dirty
    {
        let inodes = vfs.inode_table.read().unwrap();
        let dirty_count = inodes.dirty_inos().len();
        assert!(dirty_count > 0);
    }

    // Shutdown should flush dirty files
    vfs.shutdown();

    // After shutdown, batch log should show the flush
    let logs = hub.take_batch_log();
    assert!(!logs.is_empty());
}

/// Pins the load-bearing `InvalKind → (offset, len)` contract for #195. The
/// kernel skips page invalidation when `offset < 0`, so `AttrOnly` MUST map to a
/// negative offset and `Pages` to `offset = 0`. Inverting these would silently
/// reintroduce the deadlock (a blocking page drop on a busy inode), so lock it
/// down here — the live mapping has no other unit coverage.
#[cfg(feature = "fuse")]
#[test]
fn inval_kind_offset_len_mapping() {
    // AttrOnly: negative offset → kernel never touches pages.
    let (off, _len) = InvalKind::AttrOnly.offset_len();
    assert!(off < 0, "AttrOnly must use a negative offset, got {}", off);

    // Pages: non-negative offset, full-file length.
    assert_eq!(InvalKind::Pages.offset_len(), (0, -1));
}

/// The kernel-cache invalidator must stop firing once shutdown begins. This
/// mirrors the flag-gated closure installed in `fuse.rs::mount_fuse` and guards
/// the unkillable-pod regression: an `inval_inode` writev issued during teardown
/// can wedge a thread in uninterruptible D-state.
#[test]
fn invalidator_disarmed_on_shutdown() {
    use std::sync::atomic::Ordering;

    let hub = MockHub::new();
    let xet = MockXet::new();
    let (_rt, vfs) = vfs_advanced(&hub, &xet);

    let calls = std::sync::Arc::new(std::sync::Mutex::new(Vec::<u64>::new()));
    // Build the same flag-gated closure shape used in production.
    let flag = vfs.shutdown_flag();
    let rec = calls.clone();
    vfs.set_invalidator(Box::new(move |ino, _kind| {
        if flag.load(Ordering::SeqCst) {
            return;
        }
        rec.lock().unwrap().push(ino);
    }));

    let invalidate = vfs.invalidator.get().expect("invalidator set");

    // Before shutdown: invalidations go through.
    invalidate(42, InvalKind::Pages);
    assert_eq!(*calls.lock().unwrap(), vec![42]);

    // After signalling shutdown: invalidations are no-ops.
    vfs.signal_shutting_down();
    invalidate(43, InvalKind::Pages);
    assert_eq!(
        *calls.lock().unwrap(),
        vec![42],
        "invalidator must be disarmed during shutdown"
    );
}

/// Helper: create VFS with advanced writes + staging GC enabled (low limit).
fn vfs_advanced_with_gc(
    hub: &std::sync::Arc<MockHub>,
    xet: &std::sync::Arc<MockXet>,
) -> (tokio::runtime::Runtime, std::sync::Arc<VirtualFs>) {
    let rt = new_runtime();
    let vfs = make_test_vfs(
        hub.clone(),
        xet.clone(),
        TestOpts {
            advanced_writes: true,
            max_staging_size: 1, // 1 byte = always over limit, GC always runs
            ..Default::default()
        },
        &rt,
    );
    (rt, vfs)
}

/// After a successful flush, the staging file for a clean inode should be
/// garbage-collected (deleted from disk).
#[test]
fn staging_gc_after_flush() {
    let hub = MockHub::new();
    let xet = MockXet::new();
    let (rt, vfs) = vfs_advanced_with_gc(&hub, &xet);

    rt.block_on(async {
        let (attr, fh) = vfs
            .create(ROOT_INODE, "gc_test.txt", 0o644, 1000, 1000, None)
            .await
            .unwrap();
        let ino = attr.ino;

        write_blocking(&vfs, ino, fh, 0, b"some data").await.unwrap();

        // Staging file should exist before release
        let staging_path = vfs.staging.dir().unwrap().path(ino);
        assert!(staging_path.exists(), "staging file should exist after write");

        vfs.release(fh).await.unwrap();

        // Wait for flush debounce (100ms) + processing
        tokio::time::sleep(Duration::from_secs(3)).await;

        // After flush, inode should be clean
        let is_clean = vfs.inode_table.read().unwrap().get(ino).is_some_and(|e| !e.is_dirty());
        assert!(is_clean, "inode should be clean after flush");

        // Staging file should have been GC'd
        assert!(
            !staging_path.exists(),
            "staging file should be deleted after successful flush"
        );
    });
}

/// After fsync schedules a commit and the handle is released, the staging file
/// should be GC'd once the background flush completes (inode becomes clean).
#[test]
fn staging_gc_after_fsync_then_release() {
    let hub = MockHub::new();
    let xet = MockXet::new();
    let (rt, vfs) = vfs_advanced_with_gc(&hub, &xet);

    rt.block_on(async {
        let (attr, fh) = vfs
            .create(ROOT_INODE, "fsync_gc.txt", 0o644, 1000, 1000, None)
            .await
            .unwrap();
        let ino = attr.ino;

        write_blocking(&vfs, ino, fh, 0, b"fsync data").await.unwrap();

        let staging_path = vfs.staging.dir().unwrap().path(ino);
        assert!(staging_path.exists(), "staging file should exist after write");

        // fsync is async (schedules a flush); staging must survive while the handle is open.
        vfs.fsync(ino, fh, None).await.unwrap();
        assert!(
            staging_path.exists(),
            "staging file should survive fsync (handle still open)"
        );

        // Release the handle and wait for the background flush + GC to complete.
        vfs.release(fh).await.unwrap();
        tokio::time::sleep(Duration::from_secs(3)).await;

        let is_clean = vfs.inode_table.read().unwrap().get(ino).is_some_and(|e| !e.is_dirty());
        assert!(is_clean, "inode should be clean after flush");
        assert!(
            !staging_path.exists(),
            "staging file should be GC'd after flush completes"
        );
    });
}

/// Partial reclaim: GC stops as soon as usage drops back under the limit
/// instead of evicting every candidate. Validates the "while over_limit"
/// loop, not a blanket sweep.
#[test]
fn staging_gc_stops_once_under_limit() {
    let hub = MockHub::new();
    let xet = MockXet::new();
    let rt = new_runtime();
    // 10-byte budget; each file below is 8 bytes — room for exactly one.
    let vfs = make_test_vfs(
        hub.clone(),
        xet.clone(),
        TestOpts {
            advanced_writes: true,
            max_staging_size: 10,
            ..Default::default()
        },
        &rt,
    );

    rt.block_on(async {
        for i in 0..3 {
            let name = format!("f{i}.txt");
            let (attr, fh) = vfs.create(ROOT_INODE, &name, 0o644, 1000, 1000, None).await.unwrap();
            write_blocking(&vfs, attr.ino, fh, 0, b"xxxxxxxx").await.unwrap();
            vfs.release(fh).await.unwrap();
        }
        tokio::time::sleep(Duration::from_secs(3)).await;

        let sd = vfs.staging.dir().unwrap();
        assert!(
            sd.bytes_used() <= 10,
            "usage should be at or below budget, got {}",
            sd.bytes_used()
        );
        assert!(
            sd.bytes_used() > 0,
            "GC should have stopped once under budget, not evicted everything"
        );
    });
}

/// LRU order: oldest-touched files are reclaimed first. Creates three files
/// sequentially (each successive `create` bumps the touch counter), flushes,
/// and verifies that only the most-recently-created staging file survives
/// under a one-file budget.
#[test]
fn staging_gc_evicts_least_recently_touched_first() {
    let hub = MockHub::new();
    let xet = MockXet::new();
    let rt = new_runtime();
    let vfs = make_test_vfs(
        hub.clone(),
        xet.clone(),
        TestOpts {
            advanced_writes: true,
            max_staging_size: 10,
            ..Default::default()
        },
        &rt,
    );

    rt.block_on(async {
        let mut inos = Vec::new();
        for i in 0..3 {
            let name = format!("f{i}.txt");
            let (attr, fh) = vfs.create(ROOT_INODE, &name, 0o644, 1000, 1000, None).await.unwrap();
            write_blocking(&vfs, attr.ino, fh, 0, b"xxxxxxxx").await.unwrap();
            vfs.release(fh).await.unwrap();
            inos.push(attr.ino);
        }
        tokio::time::sleep(Duration::from_secs(3)).await;

        let sd = vfs.staging.dir().unwrap();
        assert!(!sd.path(inos[0]).exists(), "oldest (f0) should be reclaimed");
        assert!(!sd.path(inos[1]).exists(), "middle (f1) should be reclaimed");
        assert!(sd.path(inos[2]).exists(), "newest (f2) should survive");
    });
}

/// The first read at offset 0 fetches its block plus read-ahead through the
/// chunk cache; a far read fetches only the block it covers, without it.
#[test]
fn stream_calls_record_read_ahead_and_seek_ranges() {
    const FILE_SIZE: u64 = 80 * 1_048_576; // 80 MiB
    let block = super::remote_reader::BLOCK_SIZE;

    let hub = MockHub::new();
    hub.add_file("file.bin", FILE_SIZE, Some("hash_xyz"), None);
    let xet = MockXet::new();
    let data: Vec<u8> = (0..FILE_SIZE as usize).map(|i| (i % 251) as u8).collect();
    xet.add_file("hash_xyz", &data);

    let (rt, vfs) = vfs_readonly(&hub, &xet);

    rt.block_on(async {
        let attr = vfs.lookup(ROOT_INODE, "file.bin").await.unwrap();
        let fh = vfs.open(attr.ino, false, false, None).await.unwrap();

        let (chunk, _) = vfs.read(fh, 0, 4096).await.unwrap();
        assert_eq!(chunk.len(), 4096);

        // Beyond the forward-scan gap: a random read, not the next tensor.
        let far_offset = 70 * 1_048_576u64 + 100;
        let (chunk2, _) = vfs.read(fh, far_offset, 4096).await.unwrap();
        assert_eq!(chunk2.len(), 4096);
        assert_eq!(chunk2[0], (far_offset as usize % 251) as u8);

        // Fetch tasks run on several threads and record their calls in any
        // order: find each call by its range.
        let calls = xet.stream_calls.lock().unwrap().clone();
        assert!(
            calls.iter().any(|call| call.0 == 0),
            "a fetch should start at offset 0, got {calls:?}"
        );
        let read_ahead: u64 = calls
            .iter()
            .filter(|call| call.2 && call.1 <= 16 * 1_048_576)
            .map(|call| call.1 - call.0)
            .sum();
        assert!(
            read_ahead > block,
            "first read should fetch read-ahead through the cache, got {calls:?}"
        );
        let far_block = far_offset / block * block;
        let far_calls: Vec<_> = calls.iter().filter(|call| call.1 > far_block).copied().collect();
        assert_eq!(far_calls, vec![(far_block, far_block + block, false)]);

        vfs.release(fh).await.unwrap();
    });
}

/// fsync on a streaming handle is a no-op (doesn't tear down the writer).
/// Writes after fsync must still succeed.
#[test]
fn fsync_streaming_noop() {
    let hub = MockHub::new();
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let (_, fh) = vfs.create(ROOT_INODE, "fsync_test", 0o644, 0, 0, None).await.unwrap();
        let ino = ROOT_INODE + 1;

        // Write some data
        write_blocking(&vfs, ino, fh, 0, b"hello").await.unwrap();

        // fsync should succeed (no-op for streaming)
        vfs.fsync(ino, fh, None).await.unwrap();

        // Write more data after fsync -- must not fail
        write_blocking(&vfs, ino, fh, 5, b" world").await.unwrap();

        // flush + release commit the full data
        vfs.flush(ino, fh, None).await.unwrap();
        vfs.release(fh).await.unwrap();

        let entry = vfs.inode_table.read().unwrap().get(ino).unwrap().clone();
        assert!(!entry.is_dirty());
        assert!(entry.xet_hash.is_some());
    });
}

/// fsync on an advanced-writes handle enqueues for background flush (async).
/// The inode stays dirty until the background loop processes it.
#[test]
fn fsync_advanced_writes_enqueues() {
    let hub = MockHub::new();
    let xet = MockXet::new();
    let (rt, vfs) = vfs_advanced(&hub, &xet);

    rt.block_on(async {
        let (_, fh) = vfs.create(ROOT_INODE, "fsync_adv", 0o644, 0, 0, None).await.unwrap();
        let ino = ROOT_INODE + 1;

        // Write data (goes to staging file)
        write_blocking(&vfs, ino, fh, 0, b"advanced data").await.unwrap();

        // Before fsync: inode is dirty
        assert!(vfs.inode_table.read().unwrap().get(ino).unwrap().is_dirty());

        // fsync enqueues for background flush but returns immediately
        vfs.fsync(ino, fh, None).await.unwrap();

        // After fsync: inode is still dirty (flush is async)
        assert!(vfs.inode_table.read().unwrap().get(ino).unwrap().is_dirty());

        vfs.release(fh).await.unwrap();
    });
}

/// fsync on an empty file enqueues for background flush like any other file.
#[test]
fn fsync_empty_file_enqueues() {
    let hub = MockHub::new();
    let xet = MockXet::new();
    let (rt, vfs) = vfs_advanced(&hub, &xet);

    rt.block_on(async {
        let (_, fh) = vfs.create(ROOT_INODE, "empty", 0o644, 0, 0, None).await.unwrap();
        let ino = ROOT_INODE + 1;

        // No write — staging file stays empty (0 bytes)
        assert!(vfs.inode_table.read().unwrap().get(ino).unwrap().is_dirty());

        // fsync enqueues but doesn't flush synchronously
        vfs.fsync(ino, fh, None).await.unwrap();

        // Inode is still dirty (background flush hasn't run yet)
        assert!(vfs.inode_table.read().unwrap().get(ino).unwrap().is_dirty());

        vfs.release(fh).await.unwrap();
    });
}

/// Async fsync doesn't commit synchronously. Writes before and after
/// fsync all leave the inode dirty for the background flush loop.
#[test]
fn fsync_between_writes_stays_dirty() {
    let hub = MockHub::new();
    let xet = MockXet::new();
    let (rt, vfs) = vfs_advanced(&hub, &xet);

    rt.block_on(async {
        let (_, fh) = vfs.create(ROOT_INODE, "redirty", 0o644, 0, 0, None).await.unwrap();
        let ino = ROOT_INODE + 1;

        write_blocking(&vfs, ino, fh, 0, b"initial").await.unwrap();
        assert!(vfs.inode_table.read().unwrap().get(ino).unwrap().is_dirty());

        vfs.fsync(ino, fh, None).await.unwrap();
        assert!(vfs.inode_table.read().unwrap().get(ino).unwrap().is_dirty());

        let result = vfs.write(ino, fh, 0, b"more");
        assert!(result.is_ok(), "write after fsync should succeed");
        assert!(vfs.inode_table.read().unwrap().get(ino).unwrap().is_dirty());

        vfs.release(fh).await.unwrap();
    });
}

/// When a file is flushed and then re-dirtied without content change,
/// the background flush should skip the Hub commit (same xet_hash).
#[test]
fn flush_skips_hub_commit_when_hash_unchanged() {
    use std::sync::atomic::Ordering;

    let hub = MockHub::new();
    let xet = MockXet::new();
    let (rt, vfs) = vfs_advanced(&hub, &xet);

    rt.block_on(async {
        let (_, fh) = vfs.create(ROOT_INODE, "f.txt", 0o644, 0, 0, None).await.unwrap();
        let ino = ROOT_INODE + 1;

        write_blocking(&vfs, ino, fh, 0, b"hello").await.unwrap();
        vfs.release(fh).await.unwrap();

        // Wait for background flush (debounce = 100ms).
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;

        // First flush committed to Hub.
        let logs = hub.take_batch_log();
        assert_eq!(logs.len(), 1, "first flush should commit");

        let entry = vfs.inode_table.read().unwrap().get(ino).unwrap().clone();
        assert!(!entry.is_dirty());
        let hash = entry.xet_hash.unwrap();

        // Reset MockXet's counter so next upload returns the same hash.
        // e.g. hash = "mock_hash_1" → store 1 so next_hash_string() returns "mock_hash_1".
        let counter: u64 = hash.strip_prefix("mock_hash_").unwrap().parse().unwrap();
        xet.next_hash.store(counter, Ordering::SeqCst);

        // Re-dirty the inode (simulates a write that didn't change content).
        vfs.inode_table.write().unwrap().get_mut(ino).unwrap().set_dirty();
        vfs.schedule_flush(ino);

        // Wait for second flush.
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;

        // Second flush should NOT commit (same hash → skipped).
        let logs2 = hub.take_batch_log();
        assert!(logs2.is_empty(), "unchanged file should skip Hub commit");

        // Inode should be clean again.
        assert!(!vfs.inode_table.read().unwrap().get(ino).unwrap().is_dirty());
    });

    vfs.shutdown();
}

/// Regression test for the flush ↔ unlink race that produced
/// "No such file or directory" / "failed to fill whole buffer" errors in
/// xfstests CI.
///
/// flush_batch reads each staging file by path; without the per-inode
/// staging lock, a concurrent unlink can drop the file mid-read. The test
/// gates `MockXet::upload_files` to hold the upload at the exact point
/// where the file is being read, then issues an unlink. The unlink must
/// wait on the staging lock until the upload completes, and the upload
/// must succeed (no errors recorded in the FlushManager).
#[test]
fn flush_unlink_race_serializes_via_staging_lock() {
    let hub = MockHub::new();
    let xet = MockXet::new();
    let (rt, vfs) = vfs_advanced(&hub, &xet);

    rt.block_on(async {
        // Install the gate before triggering the flush.
        let gate = xet.install_upload_gate();

        let (_, fh) = vfs.create(ROOT_INODE, "racy.txt", 0o644, 0, 0, None).await.unwrap();
        let ino = ROOT_INODE + 1;
        write_blocking(&vfs, ino, fh, 0, b"payload").await.unwrap();
        vfs.release(fh).await.unwrap();

        // Wait for flush_batch to enter `upload_files` (gate.entered).
        // At this point flush holds the per-inode staging lock.
        gate.entered.notified().await;
        assert_eq!(xet.uploads_inflight.load(std::sync::atomic::Ordering::SeqCst), 1);

        // Issue a concurrent unlink. With the fix it blocks on
        // `staging.drop_locked` (same per-inode lock). Without the fix it
        // would unlink the staging file immediately and the upload below
        // would fail with ENOENT or short read.
        let vfs_clone = vfs.clone();
        let unlink_task = tokio::spawn(async move { vfs_clone.unlink(ROOT_INODE, "racy.txt").await });

        // Give the unlink a chance to reach `drop_locked`. If the lock
        // weren't held it would have completed by now.
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        assert!(!unlink_task.is_finished(), "unlink must wait for in-flight upload");

        // Release the upload. flush completes, drops the lock, unlink
        // proceeds to remove the staging file.
        gate.release.notify_one();
        unlink_task.await.unwrap().unwrap();

        // Wait for the flush_batch to finish (post-upload commit + GC).
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;

        // The upload must have succeeded — no flush error recorded for ino.
        assert!(
            vfs.flush_manager.as_ref().unwrap().check_error(ino).is_none(),
            "upload should have succeeded (the lock prevented the race)"
        );

        // Hub commit (AddFile) ran before the unlink's pending delete drained.
        let logs = hub.take_batch_log();
        assert!(
            logs.iter()
                .flatten()
                .any(|op| matches!(op, crate::hub_api::BatchOp::AddFile { path, .. } if path == "racy.txt")),
            "AddFile should appear in the Hub log: {logs:?}"
        );
    });

    vfs.shutdown();
}

/// In a batch with mixed changed/unchanged files, only changed files
/// appear in the Hub commit. Unchanged files still get cleared dirty.
#[test]
fn flush_mixed_changed_and_unchanged() {
    use std::sync::atomic::Ordering;

    let hub = MockHub::new();
    let xet = MockXet::new();
    let (rt, vfs) = vfs_advanced(&hub, &xet);

    rt.block_on(async {
        // Create two files and flush them.
        let (_, fh1) = vfs.create(ROOT_INODE, "file1.txt", 0o644, 0, 0, None).await.unwrap();
        let ino1 = ROOT_INODE + 1;
        write_blocking(&vfs, ino1, fh1, 0, b"content1").await.unwrap();

        let (_, fh2) = vfs.create(ROOT_INODE, "file2.txt", 0o644, 0, 0, None).await.unwrap();
        let ino2 = ROOT_INODE + 2;
        write_blocking(&vfs, ino2, fh2, 0, b"content2").await.unwrap();

        vfs.release(fh1).await.unwrap();
        vfs.release(fh2).await.unwrap();

        // Wait for background flush.
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;

        let logs = hub.take_batch_log();
        assert_eq!(logs.len(), 1, "both files in one batch");
        assert_eq!(logs[0].len(), 2, "both files committed");

        // Grab hash for file1 (will be "unchanged").
        let hash1 = vfs
            .inode_table
            .read()
            .unwrap()
            .get(ino1)
            .unwrap()
            .xet_hash
            .clone()
            .unwrap();
        let counter1: u64 = hash1.strip_prefix("mock_hash_").unwrap().parse().unwrap();

        // Reset counter so file1 gets the same hash (unchanged).
        // File2's prev hash is changed to force a mismatch (simulates changed content).
        xet.next_hash.store(counter1, Ordering::SeqCst);

        {
            let mut inodes = vfs.inode_table.write().unwrap();
            inodes.get_mut(ino1).unwrap().set_dirty();
            inodes.get_mut(ino2).unwrap().xet_hash = Some("stale_hash".to_string());
            inodes.get_mut(ino2).unwrap().set_dirty();
        }
        vfs.schedule_flush(ino1);
        vfs.schedule_flush(ino2);

        // Wait for second flush.
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;

        let logs2 = hub.take_batch_log();
        assert_eq!(logs2.len(), 1, "should still make one Hub commit");
        // Only file2 (changed) should be in the commit.
        assert_eq!(logs2[0].len(), 1, "only changed file should be committed");

        // Both inodes should be clean.
        assert!(!vfs.inode_table.read().unwrap().get(ino1).unwrap().is_dirty());
        assert!(!vfs.inode_table.read().unwrap().get(ino2).unwrap().is_dirty());
    });

    vfs.shutdown();
}

/// If streaming writer creation fails on open(O_TRUNC), the inode must NOT
/// be truncated. Before the fix, the inode was mutated before writer setup,
/// leaving it stuck at size=0 with no handle to recover.
#[test]
fn failed_writer_create_preserves_inode() {
    let hub = MockHub::new();
    hub.add_file("existing.txt", 1000, Some("original_hash"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let attr = vfs.lookup(ROOT_INODE, "existing.txt").await.unwrap();
        let ino = attr.ino;
        assert_eq!(attr.size, 1000);

        // Make the next streaming writer creation fail
        xet.fail_next_writer_create();

        // Open with O_TRUNC should fail (writer creation error -> EIO)
        let result = vfs.open(ino, true, true, None).await;
        assert_eq!(result.unwrap_err(), libc::EIO);

        // Inode must be preserved: original hash, original size, NOT dirty
        let entry = vfs.inode_table.read().unwrap().get(ino).unwrap().clone();
        assert_eq!(entry.xet_hash.as_deref(), Some("original_hash"));
        assert_eq!(entry.size, 1000);
        assert!(!entry.is_dirty(), "inode should not be dirty after failed open");
    });
}

// ── FD leak: open handles cleaned up on unlink/release ────────────────

/// Unlink a file with an open handle (advanced writes) releases the handle on close.
/// Verifies that open_files is empty after release (no FD leak).
#[test]
fn unlink_with_open_handle_cleans_open_files() {
    let hub = MockHub::new();
    hub.add_file("file.txt", 0, None, None);
    hub.set_head(
        "file.txt",
        Some(HeadFileInfo {
            xet_hash: None,
            etag: None,
            size: Some(0),
            last_modified: None,
        }),
    );
    let xet = MockXet::new();
    let (rt, vfs) = vfs_advanced(&hub, &xet);

    rt.block_on(async {
        let attr = vfs.lookup(ROOT_INODE, "file.txt").await.unwrap();
        let ino = attr.ino;

        // Open for write → creates entry in open_files
        let fh = vfs.open(ino, true, true, None).await.unwrap();
        assert!(vfs.has_open_handles(ino), "should have open handle after open");

        // Unlink while handle is open → inode stays as orphan
        vfs.unlink(ROOT_INODE, "file.txt").await.unwrap();
        assert!(vfs.has_open_handles(ino), "handle should still be open after unlink");

        // Release → handle removed, orphan cleaned up, no FD leak
        vfs.release(fh).await.unwrap();
        assert!(!vfs.has_open_handles(ino), "handle should be gone after release");

        // open_files should be empty
        let count = vfs.open_files.read().unwrap().len();
        assert_eq!(count, 0, "open_files should be empty after unlink+release");
    });
}

/// Creating and deleting many files (advanced writes) leaves no orphan open_files entries.
#[test]
fn bulk_create_delete_no_open_files_leak() {
    let hub = MockHub::new();
    let xet = MockXet::new();
    let (rt, vfs) = vfs_advanced(&hub, &xet);

    rt.block_on(async {
        // Create 100 files, release handles, then delete
        let mut inos = Vec::new();
        for i in 0..100 {
            let name = format!("file_{i}.txt");
            let (attr, fh) = vfs.create(ROOT_INODE, &name, 0o644, 1000, 1000, None).await.unwrap();
            inos.push(attr.ino);
            vfs.release(fh).await.unwrap();
        }

        for i in 0..100 {
            let name = format!("file_{i}.txt");
            vfs.unlink(ROOT_INODE, &name).await.unwrap();
        }

        // All handles released, all inodes unlinked → open_files should be empty
        let count = vfs.open_files.read().unwrap().len();
        assert_eq!(count, 0, "open_files should be empty after bulk create+delete");

        // All inodes should be gone
        let inodes = vfs.inode_table.read().unwrap();
        for ino in &inos {
            assert!(inodes.get(*ino).is_none(), "ino={ino} should be removed after unlink");
        }
    });
}

/// When an inode is LRU-evicted via forget(), its staging file must be removed
/// too. Otherwise a long-lived mount accumulates orphaned staging files on disk.
#[test]
fn staging_file_removed_on_inode_eviction() {
    let hub = MockHub::new();
    let xet = MockXet::new();
    let (rt, vfs) = vfs_advanced(&hub, &xet);

    rt.block_on(async {
        let (attr, fh) = vfs
            .create(ROOT_INODE, "evict_me.txt", 0o644, 1000, 1000, None)
            .await
            .unwrap();
        let ino = attr.ino;
        write_blocking(&vfs, ino, fh, 0, b"staging data").await.unwrap();

        let staging_path = vfs.staging.dir().unwrap().path(ino);
        assert!(staging_path.exists(), "staging file should exist after write");

        vfs.release(fh).await.unwrap();
        tokio::time::sleep(Duration::from_secs(3)).await;

        let is_clean = vfs.inode_table.read().unwrap().get(ino).is_some_and(|e| !e.is_dirty());
        assert!(is_clean, "inode should be clean after flush");

        // Simulate the FUSE kernel dropping the dentry, triggering LRU eviction.
        vfs.bump_nlookup(ino);
        vfs.forget(ino, 1);

        assert!(
            vfs.inode_table.read().unwrap().get(ino).is_none(),
            "inode should be evicted after forget"
        );
        assert!(
            !staging_path.exists(),
            "staging file should be removed when the inode is evicted"
        );
    });
}

/// LRU sweep variant: a clean staging file must be removed when the sweep
/// itself evicts the inode (the kernel never sends `forget()` for inodes
/// that came from a readdir, so the sweep's drop_staging is the only path).
#[test]
fn lru_sweep_drops_clean_staging_file() {
    let hub = MockHub::new();
    let xet = MockXet::new();
    let (rt, vfs) = vfs_advanced(&hub, &xet);

    rt.block_on(async {
        let (attr, fh) = vfs
            .create(ROOT_INODE, "swept.txt", 0o644, 1000, 1000, None)
            .await
            .unwrap();
        let ino = attr.ino;
        write_blocking(&vfs, ino, fh, 0, b"data").await.unwrap();
        let staging_path = vfs.staging.dir().unwrap().path(ino);
        assert!(staging_path.exists());

        vfs.release(fh).await.unwrap();
        tokio::time::sleep(Duration::from_secs(3)).await;
        assert!(
            vfs.inode_table.read().unwrap().get(ino).is_some_and(|e| !e.is_dirty()),
            "inode should be clean after flush"
        );
        assert!(
            staging_path.exists(),
            "clean staging file must still be on disk pre-sweep"
        );

        // Wire a no-op invalidator so lru_evict_sweep can run.
        vfs.set_entry_invalidator(Box::new(|_, _| true));

        // Force the sweep to consider every file as overflow.
        let evicted = vfs.lru_evict_sweep(0).await;
        assert!(evicted >= 1, "sweep should evict the clean file");
        assert!(vfs.inode_table.read().unwrap().get(ino).is_none());
        assert!(!staging_path.exists(), "sweep must drop the staging file");
    });
}

/// Truncating a hashed remote file produces an empty staging file, which does
/// not match the remote. `staging_is_current` must stay false — otherwise the
/// next open would reuse empty staging as if it held the remote content.
#[test]
fn truncate_open_does_not_flag_staging_current() {
    let hub = MockHub::new();
    hub.add_file("dst.txt", 11, Some("remote_hash"), None);
    let xet = MockXet::new();
    xet.add_file("remote_hash", b"hello world");
    let (rt, vfs) = vfs_advanced(&hub, &xet);

    rt.block_on(async {
        let attr = vfs.lookup(ROOT_INODE, "dst.txt").await.unwrap();
        let ino = attr.ino;

        let fh = vfs.open(ino, true, true, None).await.unwrap();
        vfs.release(fh).await.unwrap();

        let flagged = vfs
            .inode_table
            .read()
            .unwrap()
            .get(ino)
            .is_some_and(|e| e.staging_is_current);
        assert!(
            !flagged,
            "truncate of a hashed file must not flag empty staging as current"
        );
    });
}

/// After a flush, the staging file is kept on disk and flagged as current.
/// Reopening the file for write must reuse that staging cache without
/// issuing a new download.
#[test]
fn open_advanced_write_reuses_staging_cache_after_flush() {
    use std::sync::atomic::Ordering;

    let hub = MockHub::new();
    let xet = MockXet::new();
    let (rt, vfs) = vfs_advanced(&hub, &xet);

    rt.block_on(async {
        let (attr, fh1) = vfs
            .create(ROOT_INODE, "cache_me.txt", 0o644, 1000, 1000, None)
            .await
            .unwrap();
        let ino = attr.ino;
        write_blocking(&vfs, ino, fh1, 0, b"hello world").await.unwrap();
        vfs.release(fh1).await.unwrap();

        tokio::time::sleep(Duration::from_secs(3)).await;
        let is_clean = vfs.inode_table.read().unwrap().get(ino).is_some_and(|e| !e.is_dirty());
        assert!(is_clean, "inode should be clean after flush");

        let downloads_before = xet.download_to_file_calls.load(Ordering::SeqCst);
        let fh2 = vfs.open(ino, true, false, None).await.unwrap();
        let downloads_after = xet.download_to_file_calls.load(Ordering::SeqCst);
        assert_eq!(
            downloads_before, downloads_after,
            "re-opening for write should reuse staging cache, not re-download"
        );
        vfs.release(fh2).await.unwrap();
    });
}

/// Rename overwriting a destination cleans up the destination inode.
#[test]
fn rename_overwrite_cleans_destination() {
    let hub = MockHub::new();
    hub.add_file("src.txt", 100, Some("hash_src"), None);
    hub.add_file("dst.txt", 200, Some("hash_dst"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_advanced(&hub, &xet);

    rt.block_on(async {
        let src_attr = vfs.lookup(ROOT_INODE, "src.txt").await.unwrap();
        let dst_attr = vfs.lookup(ROOT_INODE, "dst.txt").await.unwrap();
        let dst_ino = dst_attr.ino;

        // Rename src -> dst (overwrites dst)
        vfs.rename(ROOT_INODE, "src.txt", ROOT_INODE, "dst.txt", false)
            .await
            .unwrap();

        // dst_ino should be gone (overwritten)
        let inodes = vfs.inode_table.read().unwrap();
        assert!(inodes.get(dst_ino).is_none(), "overwritten dst inode should be removed");

        // src_ino should now be at dst.txt
        let entry = inodes.lookup_child(ROOT_INODE, "dst.txt").unwrap();
        assert_eq!(entry.inode, src_attr.ino, "dst.txt should now be src's inode");
    });
}

// ── setattr truncate + write serialization ────────────────────────────

/// After setattr(truncate=0) followed by a write, inode.size must reflect the
/// write. This exercises the fix for REVIEW.md #4: setattr now holds
/// inode_table.write() during file truncation, so a concurrent write's size
/// update is serialized rather than clobbered.
#[test]
fn setattr_truncate_then_write_size_consistent() {
    let hub = MockHub::new();
    hub.add_file("data.txt", 100, Some("hash1"), None);
    let xet = MockXet::new();
    xet.add_file("hash1", &[0u8; 100]);
    let (rt, vfs) = vfs_advanced(&hub, &xet);

    rt.block_on(async {
        let attr = vfs.lookup(ROOT_INODE, "data.txt").await.unwrap();
        let ino = attr.ino;
        let fh = vfs.open(ino, true, true, None).await.unwrap();

        // Truncate to 0
        vfs.setattr(ino, Some(0), None, None, None, None, None).await.unwrap();
        let attr = vfs.getattr(ino).unwrap();
        assert_eq!(attr.size, 0, "size should be 0 after truncate");

        // Write 10 bytes at offset 0
        let data = b"helloworld";
        write_blocking(&vfs, ino, fh, 0, data).await.unwrap();

        // inode.size must reflect the write, not the prior truncation
        let attr = vfs.getattr(ino).unwrap();
        assert_eq!(attr.size, 10, "size should match write length after truncate+write");

        let _ = vfs.release(fh).await;
    });
}

// ── rename phase 2/3 divergence ───────────────────────────────────────

/// Rename of a clean file sends remote batch ops (Phase 2) and applies locally
/// (Phase 3). Verifies the happy path still works after the Phase 2/3 error
/// handling refactor.
#[test]
fn rename_clean_file_remote_and_local() {
    let hub = MockHub::new();
    hub.add_file("src.txt", 100, Some("hash1"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let src_attr = vfs.lookup(ROOT_INODE, "src.txt").await.unwrap();
        let src_ino = src_attr.ino;

        vfs.rename(ROOT_INODE, "src.txt", ROOT_INODE, "dst.txt", false)
            .await
            .unwrap();

        // Phase 2 should have sent batch ops
        let logs = hub.take_batch_log();
        assert_eq!(logs.len(), 1, "Phase 2 should have sent batch ops");

        // Phase 3 should have applied locally
        let inodes = vfs.inode_table.read().unwrap();
        let entry = inodes.get(src_ino).unwrap();
        assert_eq!(entry.full_path.as_ref(), "dst.txt");
    });
}

// ── link(): server-side copy ─────────────────────────────────────────────

/// link() on a clean remote file commits one AddFile with the source's xet
/// hash (no data upload) and inserts a separate alias inode locally.
#[test]
fn link_clean_file_creates_server_side_copy() {
    let hub = MockHub::new();
    hub.add_file("src.txt", 100, Some("hash1"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let src_attr = vfs.lookup(ROOT_INODE, "src.txt").await.unwrap();

        let alias_attr = vfs.link(src_attr.ino, ROOT_INODE, "alias.txt").await.unwrap();
        assert_ne!(alias_attr.ino, src_attr.ino, "alias gets its own inode");
        assert_eq!(alias_attr.size, 100);

        let logs = hub.take_batch_log();
        assert_eq!(logs.len(), 1, "exactly one batch commit");
        assert_eq!(logs[0].len(), 1, "a single AddFile, no delete");
        match &logs[0][0] {
            BatchOp::AddFile { path, xet_hash, .. } => {
                assert_eq!(path, "alias.txt");
                assert_eq!(xet_hash, "hash1");
            }
            other => panic!("expected AddFile, got {other:?}"),
        }

        // The alias is a real entry: resolvable, right hash, source untouched.
        let inodes = vfs.inode_table.read().unwrap();
        let alias = inodes.get(alias_attr.ino).unwrap();
        assert_eq!(alias.full_path.as_ref(), "alias.txt");
        assert_eq!(alias.xet_hash.as_deref(), Some("hash1"));
        assert!(!alias.is_dirty());
        let src = inodes.get(src_attr.ino).unwrap();
        assert_eq!(src.full_path.as_ref(), "src.txt");
    });
}

/// link() on a dirty source with an open streaming handle commits the source
/// synchronously, then aliases the committed hash. This is the atomic-rename
/// emulation of object_store writers (Lance, Delta): write → hard_link →
/// unlink → close, so the link arrives before the close-time commit.
#[test]
fn link_dirty_streaming_source_commits_then_aliases() {
    let hub = MockHub::new();
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let (attr, fh) = vfs
            .create(ROOT_INODE, "staging#1", 0o644, 1000, 1000, Some(42))
            .await
            .unwrap();
        let ino = attr.ino;
        write_blocking(&vfs, ino, fh, 0, b"manifest bytes").await.unwrap();

        // Hard-link while the handle is still open and the inode dirty.
        let alias_attr = vfs.link(ino, ROOT_INODE, "final.manifest").await.unwrap();
        assert_ne!(alias_attr.ino, ino, "alias gets its own inode");
        assert_eq!(alias_attr.size, 14);

        {
            let inodes = vfs.inode_table.read().unwrap();
            let source = inodes.get(ino).unwrap();
            assert!(!source.is_dirty(), "link must have committed the source");
            let source_hash = source.xet_hash.clone().expect("source hash set by commit");
            let alias = inodes.get(alias_attr.ino).unwrap();
            assert_eq!(
                alias.xet_hash.as_ref(),
                Some(&source_hash),
                "alias points at the committed hash"
            );
        }

        // The staging unlink lands while the handle is still open, but the
        // link() above committed the source, so the clean-file POSIX path
        // applies: entry gone now, handle valid until release.
        vfs.unlink(ROOT_INODE, "staging#1").await.unwrap();
        vfs.release(fh).await.unwrap();

        let inodes = vfs.inode_table.read().unwrap();
        assert!(inodes.lookup_child(ROOT_INODE, "final.manifest").is_some());
        assert!(inodes.lookup_child(ROOT_INODE, "staging#1").is_none());
    });
}

/// A link() that fails destination validation must not have committed the
/// dirty source: a failed syscall must leave no observable remote mutation.
#[test]
fn link_failed_destination_does_not_commit_source() {
    let hub = MockHub::new();
    hub.add_file("taken.txt", 5, Some("hash0"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let (attr, fh) = vfs
            .create(ROOT_INODE, "staging#1", 0o644, 1000, 1000, Some(42))
            .await
            .unwrap();
        let ino = attr.ino;
        write_blocking(&vfs, ino, fh, 0, b"manifest bytes").await.unwrap();
        hub.take_batch_log();

        let err = vfs.link(ino, ROOT_INODE, "taken.txt").await.unwrap_err();
        assert_eq!(err, libc::EEXIST);
        assert!(
            hub.take_batch_log().is_empty(),
            "failed link must not commit the source"
        );
        {
            let inodes = vfs.inode_table.read().unwrap();
            assert!(
                inodes.get(ino).unwrap().is_dirty(),
                "source stays dirty for the close-time commit"
            );
        }

        vfs.release(fh).await.unwrap();
    });
}

/// Writes racing a commit IN FLIGHT are rejected too: streaming_commit flips
/// the channel to Committing (under the same mutex write() enqueues under)
/// before sending Finish, so a write can never land behind Finish and be
/// silently dropped by the exiting worker.
#[test]
fn write_during_inflight_commit_is_rejected() {
    let hub = MockHub::new();
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let (attr, fh) = vfs
            .create(ROOT_INODE, "racing.txt", 0o644, 1000, 1000, Some(42))
            .await
            .unwrap();
        let ino = attr.ino;
        write_blocking(&vfs, ino, fh, 0, b"payload").await.unwrap();

        // Park the commit at the Hub batch call: the channel is Committing
        // (Finish already enqueued) while flush() waits on the barrier.
        let barrier = Arc::new(tokio::sync::Barrier::new(2));
        hub.set_batch_barrier(barrier.clone());
        let vfs_flush = vfs.clone();
        let flush_task = tokio::spawn(async move { vfs_flush.flush(ino, fh, Some(42)).await });

        wait_for_commit_in_flight(&vfs, ino, fh, 7).await;

        barrier.wait().await;
        flush_task.await.unwrap().unwrap();
        vfs.release(fh).await.unwrap();
    });
}

/// Writes after the streaming channel has committed (flush(), or link() on a
/// dirty source) are rejected instead of being silently dropped after Finish.
#[test]
fn write_after_streaming_commit_is_rejected() {
    let hub = MockHub::new();
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let (attr, fh) = vfs
            .create(ROOT_INODE, "once.txt", 0o644, 1000, 1000, Some(42))
            .await
            .unwrap();
        let ino = attr.ino;
        write_blocking(&vfs, ino, fh, 0, b"payload").await.unwrap();
        vfs.flush(ino, fh, Some(42)).await.unwrap();

        let err = write_blocking(&vfs, ino, fh, 7, b"more").await.unwrap_err();
        assert_eq!(err, libc::EIO);

        vfs.release(fh).await.unwrap();
    });
}

/// A second O_TRUNC writer supersedes the first: the old handle's bytes can
/// never commit (generation mismatch), so its writes and flush must fail
/// loudly with EIO instead of acknowledging bytes that are then silently
/// discarded. The new writer commits normally.
#[test]
fn otrunc_reopen_supersedes_old_streaming_writer() {
    let hub = MockHub::new();
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let (attr, fh_old) = vfs
            .create(ROOT_INODE, "super.txt", 0o644, 1000, 1000, Some(42))
            .await
            .unwrap();
        let ino = attr.ino;
        write_blocking(&vfs, ino, fh_old, 0, b"old bytes").await.unwrap();

        // Second O_TRUNC writer supersedes the first.
        let fh_new = vfs.open(ino, true, true, Some(42)).await.unwrap();

        let err = write_blocking(&vfs, ino, fh_old, 9, b"more").await.unwrap_err();
        assert_eq!(err, libc::EIO, "superseded writes must fail loudly");
        let err = vfs.flush(ino, fh_old, Some(42)).await.unwrap_err();
        assert_eq!(err, libc::EIO, "superseded flush must fail loudly");
        vfs.release(fh_old).await.unwrap();

        // The new writer is unaffected and commits its bytes.
        write_blocking(&vfs, ino, fh_new, 0, b"new bytes").await.unwrap();
        vfs.flush(ino, fh_new, Some(42)).await.unwrap();
        vfs.release(fh_new).await.unwrap();

        let committed = hub
            .take_batch_log()
            .iter()
            .flatten()
            .filter(|op| matches!(op, BatchOp::AddFile { path, .. } if path == "super.txt"))
            .count();
        assert_eq!(committed, 1, "only the new writer's commit lands");
    });
}

/// A superseding writer inherits the superseded writer's rollback snapshot:
/// its own open sees an already-dirty inode (xet_hash stripped), so a
/// permanently failed commit must revert to the last committed state, not a
/// hashless ghost.
#[test]
fn superseded_writer_failed_commit_reverts_to_original() {
    let hub = MockHub::new();
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        // Commit v1.
        let (attr, fh) = vfs
            .create(ROOT_INODE, "revert.txt", 0o644, 1000, 1000, Some(42))
            .await
            .unwrap();
        let ino = attr.ino;
        write_blocking(&vfs, ino, fh, 0, b"v1").await.unwrap();
        vfs.flush(ino, fh, Some(42)).await.unwrap();
        vfs.release(fh).await.unwrap();
        let original_hash = {
            let inodes = vfs.inode_table.read().unwrap();
            inodes.get(ino).unwrap().xet_hash.clone().unwrap()
        };

        // Writer A truncates, writer B supersedes A. B's worker fails
        // mid-write -> its commit fails permanently, and the revert must
        // restore v1, not a hashless ghost from A's dirty window.
        let fh_a = vfs.open(ino, true, true, Some(42)).await.unwrap();
        write_blocking(&vfs, ino, fh_a, 0, b"aaa").await.unwrap();
        xet.fail_writer_after(1);
        let fh_b = vfs.open(ino, true, true, Some(42)).await.unwrap();
        vfs.release(fh_a).await.unwrap();

        let _ = write_blocking(&vfs, ino, fh_b, 0, b"bbb").await;
        assert!(vfs.release(fh_b).await.is_err());

        let inodes = vfs.inode_table.read().unwrap();
        let entry = inodes.get(ino).unwrap();
        assert_eq!(entry.xet_hash.as_deref(), Some(original_hash.as_str()));
        assert_eq!(entry.size, 2, "reverted to v1's size");
        assert!(!entry.is_dirty(), "revert clears the dirty flag");
    });
}

/// A failed O_TRUNC reopen must not supersede the active writer: failing the
/// old channel for a stillborn replacement would strand its acknowledged
/// bytes for nothing.
#[test]
fn failed_otrunc_reopen_leaves_active_writer_intact() {
    let hub = MockHub::new();
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let (attr, fh) = vfs
            .create(ROOT_INODE, "keep.txt", 0o644, 1000, 1000, Some(42))
            .await
            .unwrap();
        let ino = attr.ino;
        write_blocking(&vfs, ino, fh, 0, b"payload").await.unwrap();

        xet.fail_next_writer_create();
        assert!(vfs.open(ino, true, true, Some(42)).await.is_err());

        // The original writer still works end to end.
        write_blocking(&vfs, ino, fh, 7, b" more").await.unwrap();
        vfs.flush(ino, fh, Some(42)).await.unwrap();
        vfs.release(fh).await.unwrap();

        let committed = hub
            .take_batch_log()
            .iter()
            .flatten()
            .any(|op| matches!(op, BatchOp::AddFile { path, .. } if path == "keep.txt"));
        assert!(committed, "original writer's commit must land");
    });
}

/// A dup'd-fd flush (PID mismatch) racing a commit IN FLIGHT must not demote
/// Committing back to Deferred: that would let a subsequent write pass the
/// Writing|Deferred gate, land behind Finish, and be silently dropped by the
/// exiting worker.
#[test]
fn flush_from_other_pid_does_not_demote_inflight_commit() {
    let hub = MockHub::new();
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let (attr, fh) = vfs
            .create(ROOT_INODE, "demote.txt", 0o644, 1000, 1000, Some(42))
            .await
            .unwrap();
        let ino = attr.ino;
        write_blocking(&vfs, ino, fh, 0, b"payload").await.unwrap();

        // Park the commit at the Hub batch call: state is Committing.
        let barrier = Arc::new(tokio::sync::Barrier::new(2));
        hub.set_batch_barrier(barrier.clone());
        let vfs_flush = vfs.clone();
        let flush_task = tokio::spawn(async move { vfs_flush.flush(ino, fh, Some(42)).await });

        let offset = wait_for_commit_in_flight(&vfs, ino, fh, 7).await;

        // Dup'd-fd flush while the commit is in flight: defers without
        // touching the Committing state.
        vfs.flush(ino, fh, Some(999)).await.unwrap();

        // Still rejected — a Deferred demotion would accept these bytes and
        // silently drop them behind the in-flight Finish.
        let err = write_blocking(&vfs, ino, fh, offset, b"lost").await.unwrap_err();
        assert_eq!(err, libc::EIO);

        barrier.wait().await;
        flush_task.await.unwrap().unwrap();
        vfs.release(fh).await.unwrap();
    });
}

/// release() racing a link()-initiated commit must wait for it (commit_lock)
/// instead of re-running the commit against the in-flight one — the re-run
/// found no worker and no pending_info, returned a spurious EIO at close, and
/// reverted the inode while the commit was succeeding.
#[test]
fn release_waits_for_inflight_link_commit() {
    let hub = MockHub::new();
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let (attr, fh) = vfs
            .create(ROOT_INODE, "staging#1", 0o644, 1000, 1000, Some(42))
            .await
            .unwrap();
        let ino = attr.ino;
        write_blocking(&vfs, ino, fh, 0, b"manifest bytes").await.unwrap();

        // Park link()'s synchronous source commit at the Hub batch call.
        let barrier = Arc::new(tokio::sync::Barrier::new(2));
        hub.set_batch_barrier(barrier.clone());
        let vfs_link = vfs.clone();
        let link_task = tokio::spawn(async move { vfs_link.link(ino, ROOT_INODE, "final.manifest").await });

        // Wait until the commit is in flight (writes rejected).
        wait_for_commit_in_flight(&vfs, ino, fh, 14).await;

        // release() must block on the commit lock, not re-run the commit.
        let vfs_release = vfs.clone();
        let release_task = tokio::spawn(async move { vfs_release.release(fh).await });
        tokio::time::sleep(Duration::from_millis(50)).await;

        barrier.wait().await; // unpark the source commit
        barrier.wait().await; // unpark the alias commit
        link_task.await.unwrap().unwrap();
        release_task
            .await
            .unwrap()
            .expect("release must not fail after a successful commit");

        // The source inode survived: no revert raced the commit.
        {
            let inodes = vfs.inode_table.read().unwrap();
            let entry = inodes.get(ino).unwrap();
            assert!(!entry.is_dirty(), "source stays committed after release");
        }
    });
}

/// When the synchronous commit inside link() fails, the error propagates and
/// no alias is committed — pending_info stays parked for the release() retry
/// (same failure contract as flush()).
#[test]
fn link_commit_failure_leaves_no_alias() {
    let hub = MockHub::new();
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let (attr, fh) = vfs
            .create(ROOT_INODE, "staging#1", 0o644, 1000, 1000, Some(42))
            .await
            .unwrap();
        let ino = attr.ino;
        write_blocking(&vfs, ino, fh, 0, b"manifest bytes").await.unwrap();

        hub.fail_next_batch(1);
        assert!(vfs.link(ino, ROOT_INODE, "final.manifest").await.is_err());

        let logs = hub.take_batch_log();
        let has_alias = logs
            .iter()
            .flatten()
            .any(|op| matches!(op, BatchOp::AddFile { path, .. } if path == "final.manifest"));
        assert!(!has_alias, "no alias committed after a failed source commit");
        {
            let inodes = vfs.inode_table.read().unwrap();
            assert!(inodes.lookup_child(ROOT_INODE, "final.manifest").is_none());
        }

        // release() retries the commit (hub no longer failing) and succeeds.
        vfs.release(fh).await.unwrap();
    });
}

/// link() on a dirty source must not alias a stale hash: ENOTSUP so the
/// caller falls back to a regular copy.
#[test]
fn link_dirty_source_not_supported() {
    let hub = MockHub::new();
    hub.add_file("src.txt", 100, Some("hash1"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let src_attr = vfs.lookup(ROOT_INODE, "src.txt").await.unwrap();
        {
            let mut inodes = vfs.inode_table.write().unwrap();
            inodes.get_mut(src_attr.ino).unwrap().set_dirty();
        }

        let err = vfs.link(src_attr.ino, ROOT_INODE, "alias.txt").await.unwrap_err();
        assert_eq!(err, libc::ENOTSUP);
        assert!(hub.take_batch_log().is_empty(), "no remote op for a rejected link");
    });
}

/// link() onto an existing name is EEXIST and sends no remote op.
#[test]
fn link_existing_target_eexist() {
    let hub = MockHub::new();
    hub.add_file("src.txt", 100, Some("hash1"), None);
    hub.add_file("dst.txt", 50, Some("hash2"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let src_attr = vfs.lookup(ROOT_INODE, "src.txt").await.unwrap();
        let err = vfs.link(src_attr.ino, ROOT_INODE, "dst.txt").await.unwrap_err();
        assert_eq!(err, libc::EEXIST);
        assert!(hub.take_batch_log().is_empty());
    });
}

/// link() on a directory is EPERM (POSIX).
#[test]
fn link_directory_eperm() {
    let hub = MockHub::new();
    hub.add_file("d/x.txt", 10, Some("hash1"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let dir_attr = vfs.lookup(ROOT_INODE, "d").await.unwrap();
        let err = vfs.link(dir_attr.ino, ROOT_INODE, "d2").await.unwrap_err();
        assert_eq!(err, libc::EPERM);
        assert!(hub.take_batch_log().is_empty());
    });
}

/// link() on a clean file whose committed hash is missing/empty returns
/// ENOTSUP (we never alias a hashless entry), with no remote op.
#[test]
fn link_no_committed_hash_not_supported() {
    let hub = MockHub::new();
    hub.add_file("src.txt", 100, Some("hash1"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let src_attr = vfs.lookup(ROOT_INODE, "src.txt").await.unwrap();
        {
            let mut inodes = vfs.inode_table.write().unwrap();
            inodes.get_mut(src_attr.ino).unwrap().xet_hash = None;
        }

        let err = vfs.link(src_attr.ino, ROOT_INODE, "alias.txt").await.unwrap_err();
        assert_eq!(err, libc::ENOTSUP);
        assert!(hub.take_batch_log().is_empty(), "no remote op for a rejected link");
    });
}

/// link() into a missing parent directory is ENOENT, with no remote op.
#[test]
fn link_missing_parent_enoent() {
    let hub = MockHub::new();
    hub.add_file("src.txt", 100, Some("hash1"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let src_attr = vfs.lookup(ROOT_INODE, "src.txt").await.unwrap();
        let err = vfs.link(src_attr.ino, 999_999, "alias.txt").await.unwrap_err();
        assert_eq!(err, libc::ENOENT);
        assert!(hub.take_batch_log().is_empty());
    });
}

/// link() into a non-directory parent is ENOTDIR, with no remote op.
#[test]
fn link_nondir_parent_enotdir() {
    let hub = MockHub::new();
    hub.add_file("src.txt", 100, Some("hash1"), None);
    hub.add_file("file.txt", 50, Some("hash2"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let src_attr = vfs.lookup(ROOT_INODE, "src.txt").await.unwrap();
        let file_attr = vfs.lookup(ROOT_INODE, "file.txt").await.unwrap();
        let err = vfs.link(src_attr.ino, file_attr.ino, "alias.txt").await.unwrap_err();
        assert_eq!(err, libc::ENOTDIR);
        assert!(hub.take_batch_log().is_empty());
    });
}

/// link() to an OS junk name is rejected with EACCES, with no remote op.
#[test]
fn link_os_junk_name_eacces() {
    let hub = MockHub::new();
    hub.add_file("src.txt", 100, Some("hash1"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let src_attr = vfs.lookup(ROOT_INODE, "src.txt").await.unwrap();
        let err = vfs.link(src_attr.ino, ROOT_INODE, ".DS_Store").await.unwrap_err();
        assert_eq!(err, libc::EACCES);
        assert!(hub.take_batch_log().is_empty());
    });
}

/// link() on a read-only mount is EROFS, with no remote op.
#[test]
fn link_read_only_erofs() {
    let hub = MockHub::new();
    hub.add_file("src.txt", 100, Some("hash1"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_readonly(&hub, &xet);

    rt.block_on(async {
        let src_attr = vfs.lookup(ROOT_INODE, "src.txt").await.unwrap();
        let err = vfs.link(src_attr.ino, ROOT_INODE, "alias.txt").await.unwrap_err();
        assert_eq!(err, libc::EROFS);
        assert!(hub.take_batch_log().is_empty());
    });
}

/// link() in overlay mode is ENOTSUP (committing an alias would mutate the
/// remote behind the overlay's back), with no remote op.
#[test]
fn link_overlay_not_supported() {
    let hub = MockHub::new();
    hub.add_file("src.txt", 100, Some("hash1"), None);
    let xet = MockXet::new();

    let overlay_root = fresh_overlay_dir("link");
    let t = make_overlay_test_vfs_with_root(hub.clone(), xet, overlay_root);

    t.runtime.block_on(async {
        let src_attr = t.vfs.lookup(ROOT_INODE, "src.txt").await.unwrap();
        let err = t.vfs.link(src_attr.ino, ROOT_INODE, "alias.txt").await.unwrap_err();
        assert_eq!(err, libc::ENOTSUP);
        assert!(hub.take_batch_log().is_empty());
    });
}

// ── LRU eviction: end-to-end memory bound ───────────────────────────────

/// End-to-end test of the forget-driven eviction path on a hierarchical
/// tree — the realistic shape for a Hub repo crawl. Walks
/// `SUBDIRS × FILES_PER_DIR` files through the full FUSE-style protocol
/// (lookup → bump_nlookup → forget) under a soft limit of 100.
///
/// Exercises the production reclamation chain: async LRU sweep →
/// `inval_entry` callback → kernel drops the dentry → `forget()` →
/// `evict_if_safe` removes the inode. The `inval_entry` callback is
/// simulated here (no real FUSE), but it drives `forget` synchronously,
/// which is the only part of the kernel's behavior the table depends on.
///
/// We drive one sweep per dir to keep the test deterministic — in prod
/// the sweep runs on an interval and the table overshoots between ticks.
#[test]
fn lru_keeps_inode_table_bounded_under_lookup_churn() {
    const SUBDIRS: usize = 20;
    const FILES_PER_DIR: usize = 40;
    const SOFT_LIMIT: usize = 100;
    // Peak = steady state after a sweep (~SOFT_LIMIT) + one bulk dir
    // load + headroom for the trailing dir entries the sweep can't
    // evict (non-leaf dirs are protected).
    const MAX_EXPECTED: usize = SOFT_LIMIT + FILES_PER_DIR + SUBDIRS + 32;

    let hub = MockHub::new();
    for d in 0..SUBDIRS {
        for f in 0..FILES_PER_DIR {
            hub.add_file(&format!("d{d:02}/f{f:02}.txt"), 0, Some("hash"), None);
        }
    }
    let xet = MockXet::new();
    let (rt, vfs) = vfs_with_lru(&hub, &xet, SOFT_LIMIT);

    // Simulate the FUSE kernel's response to `inval_entry`: drop all
    // outstanding nlookup refs on the child. `forget` then runs
    // `evict_if_safe` and removes the inode if nothing else holds it.
    let vfs_cb = vfs.clone();
    vfs.set_entry_invalidator(Box::new(move |parent, name| {
        use std::sync::atomic::Ordering;
        let ino_and_lookup = {
            let inodes = vfs_cb.inode_table.read().expect("inodes poisoned");
            inodes
                .lookup_child(parent, name)
                .map(|e| (e.inode, e.eviction.nlookup.load(Ordering::Relaxed)))
        };
        if let Some((ino, nlookup)) = ino_and_lookup
            && nlookup > 0
        {
            vfs_cb.forget(ino, nlookup);
        }
        true
    }));

    rt.block_on(async {
        let mut peak = 0;
        for d in 0..SUBDIRS {
            let dir_name = format!("d{d:02}");
            let dir_attr = vfs
                .lookup(ROOT_INODE, &dir_name)
                .await
                .unwrap_or_else(|e| panic!("lookup({dir_name}) failed: errno={e}"));
            vfs.bump_nlookup(dir_attr.ino);

            for f in 0..FILES_PER_DIR {
                let file_name = format!("f{f:02}.txt");
                let attr = vfs
                    .lookup(dir_attr.ino, &file_name)
                    .await
                    .unwrap_or_else(|e| panic!("lookup({dir_name}/{file_name}) failed: errno={e}"));
                vfs.bump_nlookup(attr.ino);
            }

            // Drive one sweep per completed directory, matching the prod
            // cadence (sweep runs on an interval, not per insert).
            vfs.lru_evict_sweep(SOFT_LIMIT).await;

            let len = vfs.inode_table.read().unwrap().len();
            peak = peak.max(len);
            assert!(
                len < MAX_EXPECTED,
                "table overshoot after {dir_name}: len={len} > {MAX_EXPECTED}"
            );
        }

        // After every file has been looked up and the sweep has run,
        // the table sits near the soft limit — well below the total
        // workload.
        let final_len = vfs.inode_table.read().unwrap().len();
        let total_lookups = SUBDIRS * FILES_PER_DIR;
        assert!(
            final_len < MAX_EXPECTED,
            "table not bounded: final_len={final_len}, peak={peak}, total_lookups={total_lookups}"
        );
    });
}

// ── Flush pipeline ─────────────────────────────────────────────────

/// A failed chunk stops the batch from scheduling further uploads: the later
/// chunks would keep the staging locks held for uploads whose results are
/// discarded. (Test builds upload 2 files per chunk with 2 in flight, so 8
/// files is 4 chunks.)
#[test]
fn upload_failure_stops_scheduling_later_chunks() {
    let hub = MockHub::new();
    let xet = MockXet::new();
    let (rt, vfs) = vfs_advanced(&hub, &xet);

    rt.block_on(async {
        let mut opened = Vec::new();
        for i in 0..8 {
            let (attr, fh) = vfs
                .create(ROOT_INODE, &format!("f_{i}.txt"), 0o644, 1000, 1000, Some(42))
                .await
                .unwrap();
            write_blocking(&vfs, attr.ino, fh, 0, b"data").await.unwrap();
            opened.push((attr.ino, fh));
        }

        // Every chunk fails from now on.
        xet.fail_uploads_after(0);
        let fm = vfs.flush_manager.as_ref().unwrap();
        for (ino, _) in &opened {
            fm.enqueue(*ino);
        }

        use std::sync::atomic::Ordering;
        for _ in 0..100 {
            if xet.uploads_seen.load(Ordering::SeqCst) > 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let seen_at_failure = xet.uploads_seen.load(Ordering::SeqCst);
        tokio::time::sleep(Duration::from_millis(300)).await;
        let seen_later = xet.uploads_seen.load(Ordering::SeqCst);

        assert_eq!(seen_at_failure, 2, "both in-flight chunks upload before the failure");
        assert_eq!(
            seen_later, seen_at_failure,
            "no chunk may be scheduled after the first failure (saw {seen_at_failure} -> {seen_later})"
        );
    });
}

/// Multiple enqueues for the same inode collapse to a single upload.
#[test]
fn flush_dedup_same_inode() {
    let hub = MockHub::new();
    hub.add_file("file.txt", 100, Some("hash1"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_advanced(&hub, &xet);

    rt.block_on(async {
        let attr = vfs.lookup(ROOT_INODE, "file.txt").await.unwrap();
        let ino = attr.ino;

        let fh = vfs.open(ino, true, true, Some(42)).await.unwrap();
        write_blocking(&vfs, ino, fh, 0, b"hello").await.unwrap();

        let fm = vfs.flush_manager.as_ref().unwrap();
        fm.enqueue(ino);
        fm.enqueue(ino);
        fm.enqueue(ino);

        tokio::time::sleep(Duration::from_millis(1500)).await;

        let logs = hub.take_batch_log();
        let add_count = logs
            .iter()
            .flatten()
            .filter(|op| matches!(op, BatchOp::AddFile { path, .. } if path == "file.txt"))
            .count();
        assert_eq!(add_count, 1, "dedup should yield exactly 1 hub commit");

        vfs.release(fh).await.unwrap();
    });
}

#[test]
fn flush_cancel_delete() {
    let hub = MockHub::new();
    let xet = MockXet::new();
    let (rt, vfs) = vfs_advanced(&hub, &xet);

    rt.block_on(async {
        let fm = vfs.flush_manager.as_ref().unwrap();
        fm.delete_queue_handle().enqueue("old/path.txt".to_string());
        fm.delete_queue_handle().cancel("old/path.txt");

        tokio::time::sleep(Duration::from_millis(1500)).await;

        let logs = hub.take_batch_log();
        let has_delete = logs
            .iter()
            .flatten()
            .any(|op| matches!(op, BatchOp::DeleteFile { path } if path == "old/path.txt"));
        assert!(!has_delete, "cancelled delete should not appear in batch log");
    });
}

/// Cancelling one path must not cancel its siblings: each queued delete is
/// independent.
#[test]
fn flush_cancel_delete_leaves_siblings_queued() {
    let hub = MockHub::new();
    let xet = MockXet::new();
    let (rt, vfs) = vfs_advanced(&hub, &xet);

    rt.block_on(async {
        let fm = vfs.flush_manager.as_ref().unwrap();
        let q = fm.delete_queue_handle();
        q.enqueue("dir/a.txt".to_string());
        q.enqueue("dir/b.txt".to_string());
        fm.delete_queue_handle().cancel("dir/a.txt");

        tokio::time::sleep(Duration::from_millis(1500)).await;

        let all_ops: Vec<BatchOp> = hub.take_batch_log().into_iter().flatten().collect();
        assert!(
            !all_ops
                .iter()
                .any(|op| matches!(op, BatchOp::DeleteFile { path } if path == "dir/a.txt")),
            "cancelled delete must not be sent"
        );
        assert!(
            all_ops
                .iter()
                .any(|op| matches!(op, BatchOp::DeleteFile { path } if path == "dir/b.txt")),
            "sibling delete must still be sent"
        );
    });
}

/// A failed streaming `unlink` must not leave a retry behind: the caller saw
/// EAGAIN and may rewrite + flush the path, and a background retry would then
/// delete the new contents.
#[test]
fn failed_streaming_unlink_does_not_delete_a_later_write() {
    let hub = MockHub::new();
    hub.add_file("a", 4, Some("h_old"), None);
    let xet = MockXet::new();
    xet.add_file("h_old", b"old!");
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let attr = vfs.lookup(ROOT_INODE, "a").await.unwrap();
        let ino = attr.ino;

        // The delete is refused transiently: the caller must retry itself.
        hub.fail_batch_with_status(503, 1);
        assert_eq!(vfs.unlink(ROOT_INODE, "a").await.unwrap_err(), libc::EAGAIN);
        assert!(!vfs.delete_queue.is_tombstoned("a"), "failure leaves no tombstone");
        assert!(vfs.delete_queue.queued_paths_empty_for_test(), "and no retry");

        // The caller rewrites the file and it commits.
        let fh = vfs.open(ino, true, true, Some(42)).await.unwrap();
        write_blocking(&vfs, ino, fh, 0, b"new").await.unwrap();
        vfs.release(fh).await.unwrap();
        hub.take_batch_log();

        // Nothing may delete it afterwards.
        tokio::time::sleep(Duration::from_millis(700)).await;
        vfs.delete_queue.drain().await;
        let all_ops: Vec<BatchOp> = hub.take_batch_log().into_iter().flatten().collect();
        assert!(
            !all_ops
                .iter()
                .any(|op| matches!(op, BatchOp::DeleteFile { path } if path == "a")),
            "a failed unlink must not delete the rewritten file: {all_ops:?}"
        );
        vfs.lookup(ROOT_INODE, "a").await.unwrap();
    });
}

/// An advanced-mode delete already sent for `a` must finish before a rename
/// re-adds `a`, or the Hub applies `delete a` after `add a`.
#[test]
fn rename_waits_for_an_in_flight_delete_of_the_destination() {
    let hub = MockHub::new();
    hub.add_file("a", 4, Some("h_a"), None);
    hub.add_file("b", 4, Some("h_b"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_advanced(&hub, &xet);

    rt.block_on(async {
        vfs.lookup(ROOT_INODE, "a").await.unwrap();
        vfs.lookup(ROOT_INODE, "b").await.unwrap();
        vfs.unlink(ROOT_INODE, "a").await.unwrap();

        let q = vfs.flush_manager.as_ref().unwrap().delete_queue_handle();
        // Pause the delete of `a` inside the Hub request.
        let gate = hub.install_batch_gate();
        let attempt = tokio::spawn({
            let q = q.clone();
            async move { q.flush_now().await }
        });
        gate.wait_entered().await;

        // The rename must not complete while that delete is in flight.
        let mut rename = Box::pin(vfs.rename(ROOT_INODE, "b", ROOT_INODE, "a", false));
        assert!(
            tokio::time::timeout(Duration::from_millis(100), &mut rename)
                .await
                .is_err(),
            "rename must wait for the in-flight delete of its destination"
        );

        gate.release();
        attempt.await.unwrap();
        rename.await.unwrap();

        let all_ops: Vec<BatchOp> = hub.take_batch_log().into_iter().flatten().collect();
        // Order matters: the delete of `a` precedes the rename's add of `a`.
        let del_a = all_ops
            .iter()
            .position(|op| matches!(op, BatchOp::DeleteFile { path } if path == "a"))
            .expect("delete of a");
        let add_a = all_ops
            .iter()
            .position(|op| matches!(op, BatchOp::AddFile { path, .. } if path == "a"))
            .expect("add of a");
        assert!(del_a < add_a, "delete a must land before add a: {all_ops:?}");
    });
}

/// A batch must not send a path that was cancelled while the previous batch
/// was in flight. Driven without the background loop, so the gate is consumed
/// by this flush and not by the queue's debounce tick.
#[test]
fn cancelled_path_is_not_sent_by_a_later_chunk() {
    let hub = MockHub::new();
    let q = super::flush::DeleteQueue::direct_with_grace(hub.clone(), Duration::from_secs(60));
    let rt = new_runtime();

    rt.block_on(async {
        // More than one chunk (DELETE_CHUNK_SIZE = 1000) so the second chunk is
        // still unsent when the cancel happens.
        for i in 0..1001 {
            q.enqueue(format!("bulk/f_{i:04}"));
        }
        let gate = hub.install_batch_gate();
        let attempt = tokio::spawn({
            let q = q.clone();
            async move { q.flush_now().await }
        });
        gate.wait_entered().await; // first chunk is in flight

        // Cancel a path in the not-yet-sent second chunk.
        q.cancel("bulk/f_1000");
        gate.release();
        attempt.await.unwrap();
    });

    let all_ops: Vec<BatchOp> = hub.take_batch_log().into_iter().flatten().collect();
    assert!(
        !all_ops
            .iter()
            .any(|op| matches!(op, BatchOp::DeleteFile { path } if path == "bulk/f_1000")),
        "a cancelled path must not be sent by a later chunk"
    );
    assert!(
        all_ops
            .iter()
            .any(|op| matches!(op, BatchOp::DeleteFile { path } if path == "bulk/f_0000")),
        "the first chunk is still sent"
    );
}

/// A path skipped out of an already-reserved batch is a *completion* for it:
/// the flush clears its in-flight mark without sending a Hub call, so a settle
/// parked on that path must be woken there. Otherwise a rename that reached
/// `cancel_and_settle` while the batch was reserved sleeps forever on a delete
/// that is never sent.
///
/// The reservation is the `flush` batch scope; after it, the tombstone is gone
/// (a rename's `commit_settled` does that) and the chunk is reported through the
/// same `record` path the flush uses. The waiter is genuinely parked, and
/// nothing is sent, so only the skip's own wake can release it.
#[test]
fn skipping_a_cancelled_path_wakes_the_settle_waiting_on_it() {
    let hub = MockHub::new();
    let q = super::flush::DeleteQueue::direct_with_grace(hub.clone(), Duration::from_secs(60));
    let rt = new_runtime();

    rt.block_on(async {
        q.enqueue("a".to_string());
        let reserved = q.reserve_for_test();
        assert_eq!(reserved.len(), 1, "the batch holds the only delete");

        // A rename arriving now parks on `a`'s reserved delete.
        let mut settle = tokio::spawn({
            let q = q.clone();
            async move { q.cancel_and_settle("a").await }
        });
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!settle.is_finished(), "the settle must wait on the in-flight delete");

        // The delete is cancelled before its chunk is sent. Only the skip's
        // report may clear the in-flight mark, and that same step must wake
        // the parked settle: this is the reported hang.
        q.cancel("a");
        assert!(q.is_inflight_for_test("a"), "still reserved until the skip");
        q.skip_for_test(&reserved);

        tokio::time::timeout(Duration::from_secs(5), &mut settle)
            .await
            .expect("the settle waiting on a skipped path must be woken")
            .expect("the settle task must not panic");
        assert!(!q.is_inflight_for_test("a"), "the skip cleared the mark");
    });

    let all_ops: Vec<BatchOp> = hub.take_batch_log().into_iter().flatten().collect();
    assert!(
        !all_ops
            .iter()
            .any(|op| matches!(op, BatchOp::DeleteFile { path } if path == "a")),
        "the cancelled path must not be sent: {all_ops:?}"
    );
}

/// `rm b && ln a b` in advanced mode: the delete of the link name must settle
/// before the add, or the Hub applies `delete b` after `add b`.
#[test]
fn link_waits_for_an_in_flight_delete_of_the_link_name() {
    let hub = MockHub::new();
    hub.add_file("a", 4, Some("h_a"), None);
    hub.add_file("b", 4, Some("h_b"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_advanced(&hub, &xet);

    rt.block_on(async {
        let src = vfs.lookup(ROOT_INODE, "a").await.unwrap();
        vfs.lookup(ROOT_INODE, "b").await.unwrap();
        vfs.unlink(ROOT_INODE, "b").await.unwrap();

        let q = vfs.flush_manager.as_ref().unwrap().delete_queue_handle();
        let gate = hub.install_batch_gate();
        let attempt = tokio::spawn({
            let q = q.clone();
            async move { q.flush_now().await }
        });
        gate.wait_entered().await; // delete of "b" is in flight

        let mut link = Box::pin(vfs.link(src.ino, ROOT_INODE, "b"));
        assert!(
            tokio::time::timeout(Duration::from_millis(100), &mut link)
                .await
                .is_err(),
            "link must wait for an in-flight delete of the link name"
        );

        gate.release();
        attempt.await.unwrap();
        link.await.unwrap();

        let all_ops: Vec<BatchOp> = hub.take_batch_log().into_iter().flatten().collect();
        let del_b = all_ops
            .iter()
            .position(|op| matches!(op, BatchOp::DeleteFile { path } if path == "b"))
            .expect("delete of b");
        let add_b = all_ops
            .iter()
            .position(|op| matches!(op, BatchOp::AddFile { path, .. } if path == "b"))
            .expect("add of b");
        assert!(del_b < add_b, "delete b must land before add b: {all_ops:?}");
    });
}

/// The reviewer's case: `rm a` fully lands (tombstone confirmed, in its 60 s
/// grace window), then `mv b a` re-creates `a` — a directory refresh must not
/// drop it because of that confirmed tombstone.
#[test]
fn confirmed_tombstone_does_not_hide_the_renamed_replacement() {
    let hub = MockHub::new();
    hub.add_file("a", 4, Some("h_a"), None);
    hub.add_file("b", 4, Some("h_b"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_advanced(&hub, &xet);

    rt.block_on(async {
        vfs.lookup(ROOT_INODE, "a").await.unwrap();
        vfs.lookup(ROOT_INODE, "b").await.unwrap();
        vfs.unlink(ROOT_INODE, "a").await.unwrap();

        // `rm a` lands: the tombstone is confirmed (grace window) and the Hub
        // no longer lists "a".
        let q = vfs.flush_manager.as_ref().unwrap().delete_queue_handle();
        q.flush_now().await;
        assert!(!q.is_pending_delete("a"), "the delete is confirmed");
        hub.remove_file("a");

        // `mv b a`.
        vfs.rename(ROOT_INODE, "b", ROOT_INODE, "a", false).await.unwrap();
        assert!(!q.is_tombstoned("a"), "a confirmed tombstone must be cleared");

        // The Hub lists the new "a" (the rename's add landed) and a refresh of
        // the mount must keep it.
        hub.add_file("a", 4, Some("h_b"), None);
        {
            let mut inodes = vfs.inode_table.write().unwrap();
            inodes.invalidate_children(ROOT_INODE);
        }
        let names: Vec<String> = vfs
            .readdir(ROOT_INODE)
            .await
            .unwrap()
            .into_iter()
            .map(|e| e.name.to_string())
            .collect();
        assert!(names.contains(&"a".to_string()), "renamed entry vanished: {names:?}");
        let attr = vfs.lookup(ROOT_INODE, "a").await.unwrap();
        assert_eq!(attr.size, 4);
    });
}

/// A rename that fails must keep the delete it settled: a pending delete is
/// re-queued, and one that had already landed regains its grace window (so a
/// stale listing cannot resurrect the removed object).
#[test]
fn failed_rename_restores_the_settled_delete_grace() {
    let hub = MockHub::new();
    hub.add_file("a", 4, Some("h_a"), None);
    hub.add_file("b", 4, Some("h_b"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_advanced(&hub, &xet);

    rt.block_on(async {
        vfs.lookup(ROOT_INODE, "a").await.unwrap();
        vfs.lookup(ROOT_INODE, "b").await.unwrap();
        vfs.unlink(ROOT_INODE, "a").await.unwrap();

        // Confirm the delete of "a" so its tombstone is in the grace window.
        let q = vfs.flush_manager.as_ref().unwrap().delete_queue_handle();
        q.flush_now().await;
        assert!(q.is_tombstoned("a"));
        assert!(!q.is_pending_delete("a"), "delete landed: grace window");

        // The rename's remote call fails.
        hub.fail_next_batch(1);
        assert!(vfs.rename(ROOT_INODE, "b", ROOT_INODE, "a", false).await.is_err());

        // The grace window is restored rather than dropped.
        assert!(
            q.is_tombstoned("a"),
            "a settled confirmed tombstone must be restored on failure"
        );
        assert!(!q.is_pending_delete("a"));
        assert!(
            q.queued_paths_empty_for_test(),
            "a delete that already landed must not be re-queued"
        );
    });
}

/// A delete that was already taken out of the queue and is in flight when the
/// path is re-created must not be retried: the retry would delete the
/// replacement file. The in-flight attempt itself cannot be recalled, but its
/// `503` must not be re-queued.
#[test]
fn in_flight_delete_retry_does_not_delete_a_replacement() {
    let hub = MockHub::new();
    let xet = MockXet::new();
    let (rt, vfs) = vfs_advanced(&hub, &xet);

    rt.block_on(async {
        let q = vfs.flush_manager.as_ref().unwrap().delete_queue_handle();
        // The delete is refused transiently, so the queue wants to retry it.
        hub.fail_batch_with_status(503, 1);

        q.enqueue("race/file.txt".to_string());

        // Hold the first attempt inside the Hub call.
        let barrier = std::sync::Arc::new(tokio::sync::Barrier::new(2));
        hub.set_batch_barrier(barrier.clone());
        let attempt = tokio::spawn({
            let q = q.clone();
            async move { q.flush_now().await }
        });
        barrier.wait().await;

        // The path is re-created while the delete request is in flight.
        q.cancel("race/file.txt");
        hub.set_batch_barrier(std::sync::Arc::new(tokio::sync::Barrier::new(1)));

        attempt.await.unwrap();
        // Retry without the debounce loop so the test is deterministic.
        q.flush_now().await;

        let all_ops: Vec<BatchOp> = hub.take_batch_log().into_iter().flatten().collect();
        assert!(
            !all_ops
                .iter()
                .any(|op| matches!(op, BatchOp::DeleteFile { path } if path == "race/file.txt")),
            "the retry of a stale attempt must not delete the replacement: {all_ops:?}"
        );
        assert!(q.queued_paths_empty_for_test());
        assert!(!q.is_tombstoned("race/file.txt"));
    });
}

/// A transient delete failure in advanced mode retries on the queue's own
/// background loop — no flush signal is needed.
#[test]
fn advanced_mode_transient_delete_retries_without_a_wake() {
    let hub = MockHub::new();
    let xet = MockXet::new();
    let (rt, vfs) = vfs_advanced(&hub, &xet);

    rt.block_on(async {
        let q = vfs.flush_manager.as_ref().unwrap().delete_queue_handle();
        // First attempt fails transiently (503), later attempts succeed.
        hub.fail_batch_with_status(503, 1);
        q.enqueue("retry/file.txt".to_string());

        // No flush signal / no new enqueue: the queue's 5 s ticker must retry.
        let mut landed = false;
        for _ in 0..40 {
            tokio::time::sleep(Duration::from_millis(250)).await;
            let has = hub
                .take_batch_log()
                .iter()
                .flatten()
                .any(|op| matches!(op, BatchOp::DeleteFile { path } if path == "retry/file.txt"));
            if has {
                landed = true;
                break;
            }
        }
        assert!(landed, "transient delete must retry on the queue's own timer");
    });
}

/// A confirmed tombstone expires after the grace period, so a listing no longer
/// filters the path and another client's re-creation of it becomes visible
/// again (no permanent black hole). The VFS-level "a live tombstone hides the
/// path from a listing" half is covered by
/// `tombstoned_path_is_not_resurrected_by_a_stale_listing`.
#[test]
fn tombstone_expires_after_grace() {
    let hub = MockHub::new();
    // Short grace so the test does not sleep 60 s.
    let q = super::flush::DeleteQueue::direct_with_grace(hub, Duration::from_millis(150));
    q.enqueue("phoenix.txt".to_string());
    assert!(q.is_tombstoned("phoenix.txt"));
    // A listing built now (snapshot) filters the path.
    assert!(q.tombstones_snapshot().contains("phoenix.txt"));

    // The grace starts when the delete is confirmed, not at enqueue.
    let rt = new_runtime();
    rt.block_on(q.flush_now());

    std::thread::sleep(Duration::from_millis(250));
    q.sweep_tombstones_now();
    assert!(!q.is_tombstoned("phoenix.txt"), "tombstone must expire after the grace");
    // A fresh listing no longer filters it: the path can reappear.
    assert!(!q.tombstones_snapshot().contains("phoenix.txt"));
}

/// A tombstone whose delete is still being retried must never expire: doing so
/// would let the next listing resurrect the file while the Hub still holds it.
#[test]
fn tombstone_survives_the_grace_while_the_delete_is_still_pending() {
    let hub = MockHub::new();
    let q = super::flush::DeleteQueue::direct_with_grace(hub.clone(), Duration::from_millis(50));
    let rt = new_runtime();
    rt.block_on(async {
        hub.fail_next_batch(1000);
        q.enqueue("stuck.txt".to_string());
        q.flush_now().await; // transient failure: still queued
        assert!(q.is_pending_delete("stuck.txt"));
    });

    // Several grace periods later the delete is still not landed.
    std::thread::sleep(Duration::from_millis(150));
    q.sweep_tombstones_now();
    assert!(
        q.is_tombstoned("stuck.txt"),
        "a pending delete must not expire its tombstone"
    );
    assert!(q.queued_paths_for_test().iter().any(|p| p == "stuck.txt"));

    rt.block_on(async {
        hub.allow_batches();
        q.flush_now().await;
        assert!(!q.is_pending_delete("stuck.txt"), "confirmed once it lands");
    });
}

/// `drain` must wait for an attempt already inside the Hub request instead of
/// returning while it is still in flight (a shutdown could otherwise exit with
/// the delete unconfirmed).
#[test]
fn drain_waits_for_an_in_flight_delete() {
    let hub = MockHub::new();
    let xet = MockXet::new();
    let (rt, vfs) = vfs_advanced(&hub, &xet);

    rt.block_on(async {
        let q = vfs.flush_manager.as_ref().unwrap().delete_queue_handle();

        let gate = hub.install_batch_gate();
        q.enqueue("slow.txt".to_string());
        let attempt = tokio::spawn({
            let q = q.clone();
            async move { q.flush_now().await }
        });
        gate.wait_entered().await; // the Hub request is now in flight

        // `drain` must block: it takes the same flush lock.
        let mut drain = Box::pin(q.drain());
        assert!(
            tokio::time::timeout(Duration::from_millis(100), &mut drain)
                .await
                .is_err(),
            "drain returned while a delete was still in flight"
        );

        gate.release();
        attempt.await.unwrap();
        drain.await;

        let all_ops: Vec<BatchOp> = hub.take_batch_log().into_iter().flatten().collect();
        assert!(
            all_ops
                .iter()
                .any(|op| matches!(op, BatchOp::DeleteFile { path } if path == "slow.txt"))
        );
    });
}

/// `drain` must also wait for a streaming *direct* delete: it no longer holds
/// the flush lock (direct deletes are ordered per path), so shutdown would
/// otherwise return while the Hub request is still in flight.
#[test]
fn drain_waits_for_an_in_flight_direct_delete() {
    let hub = MockHub::new();
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        hub.add_file("slow.txt", 4, Some("h_slow"), None);
        vfs.lookup(ROOT_INODE, "slow.txt").await.unwrap();

        let gate = hub.install_batch_gate();
        let unlink = tokio::spawn({
            let vfs = vfs.clone();
            async move { vfs.unlink(ROOT_INODE, "slow.txt").await }
        });
        gate.wait_entered().await; // the Hub request is now in flight

        let mut drain = Box::pin(vfs.delete_queue.drain());
        assert!(
            tokio::time::timeout(Duration::from_millis(100), &mut drain)
                .await
                .is_err(),
            "drain returned while a direct delete was still in flight"
        );

        gate.release();
        unlink.await.unwrap().unwrap();
        // The completion that ends the delete also releases drain.
        tokio::time::timeout(Duration::from_secs(5), drain)
            .await
            .expect("drain never returned after the direct delete completed");
    });
}

/// Looking up a deleted path after both the parent listing and the negative
/// cache expired must not revive it via the slow HEAD path while the delete is
/// pending.
#[test]
fn tombstoned_path_is_not_resurrected_by_the_slow_lookup_path() {
    let hub = MockHub::new();
    hub.add_file("phoenix.txt", 10, Some("hash1"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_with_metadata_ttl(&hub, &xet, Duration::from_millis(1));

    rt.block_on(async {
        vfs.lookup(ROOT_INODE, "phoenix.txt").await.unwrap();
        vfs.unlink(ROOT_INODE, "phoenix.txt").await.unwrap();
        assert!(vfs.delete_queue.is_tombstoned("phoenix.txt"));

        // Expire the parent listing, the entry, and the negative cache, so the
        // lookup falls through to the slow HEAD path.
        {
            let mut inodes = vfs.inode_table.write().unwrap();
            inodes.invalidate_children(ROOT_INODE);
        }
        vfs.negative_cache_clear_for_test();
        tokio::time::sleep(Duration::from_millis(10)).await;

        let pre_head = hub.head_file_call_count();
        assert_eq!(vfs.lookup(ROOT_INODE, "phoenix.txt").await.unwrap_err(), libc::ENOENT);
        assert_eq!(
            hub.head_file_call_count(),
            pre_head,
            "a tombstoned path must not be HEAD-probed back to life"
        );
    });
}

/// A handful of point lookups into a huge directory must not materialize the
/// whole directory: escalation is not triggered by three unrelated names.
#[test]
fn sparse_lookups_do_not_materialize_a_large_directory() {
    let hub = MockHub::new();
    const FILES: usize = 2000;
    for i in 0..FILES {
        hub.add_file(&format!("big/f_{i:04}.txt"), 10, Some("h"), None);
    }
    let xet = MockXet::new();
    let (rt, vfs) = vfs_with_metadata_ttl(&hub, &xet, Duration::from_secs(60));

    rt.block_on(async {
        let dir = vfs.lookup(ROOT_INODE, "big").await.unwrap();
        let pre_list = hub.list_tree_call_count();
        let pre_len = vfs.inode_table.read().unwrap().len();

        for name in ["f_0000.txt", "f_1000.txt", "f_1999.txt"] {
            vfs.lookup(dir.ino, name).await.unwrap();
        }

        assert_eq!(
            hub.list_tree_call_count(),
            pre_list,
            "three point lookups must not list the directory"
        );
        assert_eq!(
            vfs.inode_table.read().unwrap().len(),
            pre_len + 3,
            "only the three requested files should be materialized"
        );
    });
}

/// The production grace is non-zero and bounded (a regression to "never expires"
/// would surface here as a zero/infinite constant).
#[test]
fn tombstone_grace_is_bounded() {
    assert!(super::flush::TOMBSTONE_GRACE > Duration::ZERO);
    assert!(super::flush::TOMBSTONE_GRACE <= Duration::from_secs(300));
}

/// In advanced mode a *permanent* delete failure drops the tombstone (rather
/// than hiding the path for the whole grace window and then resurrecting it).
#[test]
fn flush_permanent_delete_failure_drops_tombstone() {
    let hub = MockHub::new();
    let xet = MockXet::new();
    let (rt, vfs) = vfs_advanced(&hub, &xet);

    rt.block_on(async {
        let q = vfs.flush_manager.as_ref().unwrap().delete_queue_handle();
        hub.fail_batch_with_status(403, 5);
        q.enqueue("forbidden.txt".to_string());
        assert!(q.is_tombstoned("forbidden.txt"));
        q.flush_now().await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        // Permanent failure: tombstone dropped so the path is not black-holed.
        assert!(
            !q.is_tombstoned("forbidden.txt"),
            "permanent failure must drop the tombstone"
        );
    });
}

fn all_ops(log: &[Vec<BatchOp>]) -> Vec<BatchOp> {
    log.iter().flatten().cloned().collect()
}

fn position_of_delete(ops: &[BatchOp], path: &str) -> Option<usize> {
    ops.iter()
        .position(|op| matches!(op, BatchOp::DeleteFile { path: p } if p == path))
}

fn position_of_add(ops: &[BatchOp], path: &str) -> Option<usize> {
    ops.iter()
        .position(|op| matches!(op, BatchOp::AddFile { path: p, .. } if p == path))
}

/// Blocker 1: a stale queue entry left by a cancelled delete must never acquire
/// authority to delete a newer file at the same path.
///
/// `rm a` queues the delete, `mv b a` re-creates `a` (cancelling the tombstone
/// but leaving the queued entry), then `mv c a` fails. Restoring "the delete"
/// for a path that had none must not revive that stale entry: the final `a` is
/// still `b`, and the Hub never sees `delete a`.
#[test]
fn failed_rename_does_not_revive_a_stale_delete_for_the_destination() {
    let hub = MockHub::new();
    hub.add_file("a", 4, Some("h_a"), None);
    hub.add_file("b", 8, Some("h_b"), None);
    hub.add_file("c", 12, Some("h_c"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_advanced(&hub, &xet);

    rt.block_on(async {
        vfs.lookup(ROOT_INODE, "a").await.unwrap();
        vfs.lookup(ROOT_INODE, "b").await.unwrap();
        vfs.lookup(ROOT_INODE, "c").await.unwrap();

        // `rm a`: the delete is queued, `a` is gone locally.
        vfs.unlink(ROOT_INODE, "a").await.unwrap();
        let q = vfs.flush_manager.as_ref().unwrap().delete_queue_handle();
        assert!(q.is_pending_delete("a"));

        // `mv b a` succeeds: the queued delete for `a` is cancelled, but the
        // stale queue entry is still there.
        vfs.rename(ROOT_INODE, "b", ROOT_INODE, "a", false).await.unwrap();
        assert!(!q.is_tombstoned("a"), "the rename re-creates `a`");

        // `mv c a` fails at the Hub.
        hub.fail_batch_with_status(403, 1);
        assert!(vfs.rename(ROOT_INODE, "c", ROOT_INODE, "a", false).await.is_err());

        // Drain everything: neither the failed rename's rollback nor the stale
        // queue entry may delete the `a` that now holds `b`.
        q.flush_now().await;
        q.flush_now().await;

        let ops = all_ops(&hub.take_batch_log());
        assert_eq!(
            position_of_delete(&ops, "a"),
            None,
            "a stale cancelled delete must not delete the newer `a`: {ops:?}"
        );
        // The caller still sees `b`'s content under `a`: the inode at path `a`
        // is the moved `b`, never removed by the failed rename's rollback.
        let inodes = vfs.inode_table.read().unwrap();
        let entry = inodes.get_by_path("a").expect("`a` must still be visible");
        assert_eq!(
            entry.xet_hash.as_deref(),
            Some("h_b"),
            "the final `a` must still contain `b`"
        );
    });
}

/// A slow failed rename must not roll back over a replacement another caller
/// published meanwhile.
///
/// `rm a`, then `mv b a` is paused inside the Hub request, `mv c a` settles the
/// same (now absent) destination, succeeds and publishes `c`, and only then the
/// first `mv b a` fails with 403. Its rollback must not re-queue the delete it
/// settled when it started: at that point `a` holds `c`, and the Hub would see
/// `add a` (from the successful rename) followed by `delete a`.
#[test]
fn failed_rename_does_not_delete_a_replacement_published_meanwhile() {
    let hub = MockHub::new();
    hub.add_file("a", 4, Some("h_a"), None);
    hub.add_file("b", 8, Some("h_b"), None);
    hub.add_file("c", 12, Some("h_c"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_advanced(&hub, &xet);

    rt.block_on(async {
        vfs.lookup(ROOT_INODE, "a").await.unwrap();
        vfs.lookup(ROOT_INODE, "b").await.unwrap();
        vfs.lookup(ROOT_INODE, "c").await.unwrap();

        // `rm a`: the delete is queued (and unsettled), `a` is gone locally.
        vfs.unlink(ROOT_INODE, "a").await.unwrap();
        let q = vfs.flush_manager.as_ref().unwrap().delete_queue_handle();
        assert!(q.is_pending_delete("a"));

        // Pause the first `mv b a` inside its Hub request. It has already
        // settled the queued delete for `a` by then.
        let gate = hub.install_batch_gate();
        let slow = tokio::spawn({
            let vfs = vfs.clone();
            async move { vfs.rename(ROOT_INODE, "b", ROOT_INODE, "a", false).await }
        });
        gate.wait_entered().await;

        // `mv c a` settles the destination after the first rename did, then
        // succeeds: `a` now holds `c`.
        vfs.rename(ROOT_INODE, "c", ROOT_INODE, "a", false).await.unwrap();

        // The first rename now fails permanently and rolls back.
        hub.fail_batch_with_status(403, 1);
        gate.release();
        assert!(slow.await.unwrap().is_err(), "the paused rename must fail");

        // Nothing may delete the replacement. The successful rename's `add a`
        // is the last word for that path.
        q.flush_now().await;
        q.flush_now().await;
        let ops = all_ops(&hub.take_batch_log());
        assert_eq!(
            position_of_delete(&ops, "a"),
            None,
            "a replacement published after our settle must not be deleted: {ops:?}"
        );
        let inodes = vfs.inode_table.read().unwrap();
        assert_eq!(
            inodes
                .get_by_path("a")
                .expect("`a` must be visible")
                .xet_hash
                .as_deref(),
            Some("h_c"),
            "the final `a` must hold the successful rename's `c`"
        );
    });
}

/// Two overlapping renames onto the path whose delete `rm` queued must not
/// lose that delete when both fail.
///
/// The older rename settles the queued delete, the newer one settles the (now
/// absent) destination and both are rejected. The older rollback must not run
/// while the newer caller still owns the path — but it must not be dropped
/// either: once the newer one fails too, the delete `rm` queued has to be sent.
#[test]
fn two_failed_renames_keep_the_delete_queued_by_rm() {
    let hub = MockHub::new();
    hub.add_file("a", 4, Some("h_a"), None);
    hub.add_file("b", 8, Some("h_b"), None);
    hub.add_file("c", 12, Some("h_c"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_advanced(&hub, &xet);

    rt.block_on(async {
        vfs.lookup(ROOT_INODE, "a").await.unwrap();
        vfs.lookup(ROOT_INODE, "b").await.unwrap();
        vfs.lookup(ROOT_INODE, "c").await.unwrap();

        // `rm a`: the delete is queued, `a` is gone locally.
        vfs.unlink(ROOT_INODE, "a").await.unwrap();
        let q = vfs.flush_manager.as_ref().unwrap().delete_queue_handle();
        assert!(q.is_pending_delete("a"));

        // The older rename settles that delete and pauses in its Hub request.
        let gate_older = hub.install_batch_gate();
        let older = tokio::spawn({
            let vfs = vfs.clone();
            async move { vfs.rename(ROOT_INODE, "b", ROOT_INODE, "a", false).await }
        });
        gate_older.wait_entered().await;

        // The newer rename settles the destination after it (nothing left to
        // settle) and pauses in its own request.
        let gate_newer = hub.install_batch_gate();
        let newer = tokio::spawn({
            let vfs = vfs.clone();
            async move { vfs.rename(ROOT_INODE, "c", ROOT_INODE, "a", false).await }
        });
        gate_newer.wait_entered().await;

        // Both fail, the older one first. Its rollback is deferred: the newer
        // caller may still publish `a`.
        hub.fail_batch_with_status(503, 2);
        gate_older.release();
        assert_eq!(older.await.unwrap().unwrap_err(), libc::EAGAIN);
        assert!(
            !q.is_tombstoned("a"),
            "the deferred rollback must not restore a delete while the newer rename is active"
        );
        // The stale queue entry from `rm a` is cancelled (its tombstone is
        // gone): flushing it now must send nothing.
        q.flush_now().await;
        assert_eq!(
            position_of_delete(&all_ops(&hub.take_batch_log()), "a"),
            None,
            "the cancelled delete must not be sent"
        );

        // The newer one fails too: the delete settled by the older rename is
        // restored, so `rm a` is not silently undone.
        gate_newer.release();
        assert_eq!(newer.await.unwrap().unwrap_err(), libc::EAGAIN);
        assert!(
            q.is_pending_delete("a"),
            "the delete queued by rm must be restored once every settle failed"
        );

        q.flush_now().await;
        let ops = all_ops(&hub.take_batch_log());
        assert!(
            position_of_delete(&ops, "a").is_some(),
            "the delete queued by rm must still land: {ops:?}"
        );
    });
}

/// The transition from "queued with a tombstone" to "in flight" must be one
/// critical section. If the generation re-check and the in-flight mark are two
/// scopes, a settle can run in between: it sees the path as still queued,
/// reports the delete as cancelled, and the flush then sends it anyway.
///
/// The symptom is observable without peeking at internals: a rollback of that
/// settle re-queues the delete it thought it had cancelled, so the Hub receives
/// `delete a` twice (or once after the caller was told it was cancelled). The
/// rounds race a flush against a settle to hit the window.
#[test]
fn a_settle_cannot_slip_between_the_queued_and_in_flight_states() {
    let hub = MockHub::new();
    let q = super::flush::DeleteQueue::direct_with_grace(hub.clone(), Duration::from_secs(60));
    let rt = new_runtime();

    rt.block_on(async {
        const ROUNDS: usize = 20_000;
        for round in 0..ROUNDS {
            q.enqueue("a".to_string());

            let flush = tokio::spawn({
                let q = q.clone();
                async move { q.flush_now().await }
            });
            let settle = tokio::spawn({
                let q = q.clone();
                async move { q.cancel_and_settle("a").await }
            });
            flush.await.unwrap();
            let settled = settle.await.unwrap();

            let sent_by_flush = position_of_delete(&all_ops(&hub.take_batch_log()), "a").is_some();

            // Roll the settle back: `Confirmed` restores only the grace window,
            // while `Queued` re-queues the delete it believed was cancelled.
            q.restore_settled(&settled);
            q.flush_now().await;
            let resent = position_of_delete(&all_ops(&hub.take_batch_log()), "a").is_some();

            assert!(
                !(sent_by_flush && resent),
                "round {round}: the settle reported the delete as cancelled (so its rollback \
                 re-queued it) while the flush had already sent it"
            );
        }
    });
}

/// A flush aborted mid-request (shutdown's timeout drops the future) must clear
/// the paths it marked in flight, or every later settle on them waits forever
/// and `drain` can never finish.
#[test]
fn an_aborted_flush_does_not_leave_paths_in_flight() {
    let hub = MockHub::new();
    let q = super::flush::DeleteQueue::direct_with_grace(hub.clone(), Duration::from_secs(60));
    let rt = new_runtime();

    rt.block_on(async {
        q.enqueue("a".to_string());

        // Stop the batch before the Hub applies it, then drop the flush future.
        let gate = hub.install_presend_gate();
        let flush = tokio::spawn({
            let q = q.clone();
            async move { q.flush_now().await }
        });
        gate.wait_reached().await;
        flush.abort();
        let _ = flush.await;

        // The failed attempt must be retried, not leave the path in flight...
        assert!(
            q.queued_paths_for_test().iter().any(|p| p == "a"),
            "an aborted flush must re-queue its deletes"
        );
        // ...and a settle must return instead of waiting for a request that no
        // longer exists.
        let settled = tokio::time::timeout(Duration::from_millis(200), q.cancel_and_settle("a")).await;
        assert!(
            settled.is_ok(),
            "a settle must not wait on an aborted flush's leftovers"
        );
        q.commit_settled(&settled.unwrap());

        // `drain` must terminate too.
        tokio::time::timeout(Duration::from_secs(5), q.drain())
            .await
            .expect("drain never finished after an aborted flush");
    });
}

/// A stalled `unlink` must only hold up the path it deletes. Streaming mode
/// used to take the queue's flush lock for the whole Hub request, so one slow
/// delete serialized every other delete across the mount.
#[test]
fn a_stalled_unlink_does_not_block_deletes_of_other_paths() {
    let hub = MockHub::new();
    hub.add_file("slow.txt", 4, Some("h_slow"), None);
    hub.add_file("fast.txt", 4, Some("h_fast"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        vfs.lookup(ROOT_INODE, "slow.txt").await.unwrap();
        vfs.lookup(ROOT_INODE, "fast.txt").await.unwrap();

        // The delete of `slow.txt` is in flight and will not be answered yet.
        let gate = hub.install_batch_gate();
        let slow = tokio::spawn({
            let vfs = vfs.clone();
            async move { vfs.unlink(ROOT_INODE, "slow.txt").await }
        });
        gate.wait_entered().await;

        // An unrelated delete must complete while that request is stalled.
        let fast = tokio::time::timeout(Duration::from_millis(500), vfs.unlink(ROOT_INODE, "fast.txt")).await;
        assert!(fast.is_ok(), "an unrelated unlink must not wait for a stalled one");
        fast.unwrap().unwrap();

        gate.release();
        slow.await.unwrap().unwrap();

        let ops = all_ops(&hub.take_batch_log());
        assert!(
            position_of_delete(&ops, "fast.txt").is_some(),
            "the unrelated delete landed: {ops:?}"
        );
        assert!(
            position_of_delete(&ops, "slow.txt").is_some(),
            "the stalled delete landed: {ops:?}"
        );
    });
}

/// A streaming `unlink` that the Hub rejects is not a queued delete: a rename
/// overlapping it must wait for the request and, on its own failure, restore
/// nothing. Previously the rename settled the unlink's in-flight tombstone and
/// re-queued the delete, so the background flusher deleted `a` afterwards.
#[test]
fn failed_streaming_unlink_is_not_restored_by_a_failed_rename() {
    let hub = MockHub::new();
    hub.add_file("a", 4, Some("h_a"), None);
    hub.add_file("b", 4, Some("h_b"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        vfs.lookup(ROOT_INODE, "a").await.unwrap();
        vfs.lookup(ROOT_INODE, "b").await.unwrap();

        // `rm a`: the delete is in flight in the Hub.
        let gate = hub.install_batch_gate();
        let unlink = tokio::spawn({
            let vfs = vfs.clone();
            async move { vfs.unlink(ROOT_INODE, "a").await }
        });
        gate.wait_entered().await;

        // `mv b a` must wait for that delete rather than settle it.
        let mut rename = Box::pin(vfs.rename(ROOT_INODE, "b", ROOT_INODE, "a", false));
        assert!(
            tokio::time::timeout(Duration::from_millis(100), &mut rename)
                .await
                .is_err(),
            "rename must wait for the in-flight unlink's delete"
        );

        // The Hub rejects both calls transiently, the unlink first.
        hub.fail_batch_with_status(503, 2);
        gate.release();
        assert_eq!(unlink.await.unwrap().unwrap_err(), libc::EAGAIN);
        assert_eq!(rename.await.unwrap_err(), libc::EAGAIN);

        // The failed unlink left nothing for the rename to restore.
        let q = vfs.delete_queue.clone();
        assert!(!q.is_tombstoned("a"), "a failed unlink leaves no tombstone");
        assert!(q.queued_paths_empty_for_test(), "and nothing to retry");

        // Nothing may delete `a` afterwards.
        tokio::time::sleep(Duration::from_millis(700)).await;
        q.drain().await;
        let ops = all_ops(&hub.take_batch_log());
        assert_eq!(
            position_of_delete(&ops, "a"),
            None,
            "a failed unlink must not delete `a` later: {ops:?}"
        );
        vfs.lookup(ROOT_INODE, "a").await.unwrap();
    });
}

/// A settle must record its claim atomically with cancelling the delete.
///
/// Two callers race on the same path: one settles the queued delete and then
/// fails (`mv b a` rolling back), the other settles and publishes (`mv c a`
/// succeeding). If the first caller's claim is recorded in a second critical
/// section instead, the second caller can settle *and commit* in between: the
/// commit clears an empty stack, the late claim survives, and its rollback
/// re-queues `delete a` over the published replacement.
///
/// The window is two instructions wide, so this drives it by racing the two
/// tasks repeatedly; detection is therefore probabilistic. Measured: against the
/// two-critical-section version it fails 13/13 runs at 50 000 rounds (typically
/// within the first few hundred), while the fixed version passes 10/10 (and the
/// rounds it does run cost ~1 s in total, since nothing ever fails).
#[test]
fn a_settle_claim_cannot_land_after_a_racing_commit() {
    let hub = MockHub::new();
    let q = super::flush::DeleteQueue::direct_with_grace(hub.clone(), Duration::from_secs(60));
    let rt = new_runtime();

    rt.block_on(async {
        const ROUNDS: usize = 50_000;
        for round in 0..ROUNDS {
            q.enqueue("a".to_string());

            // `mv b a`: settles the queued delete, then fails.
            let rollback = tokio::spawn({
                let q = q.clone();
                async move {
                    let settled = q.cancel_and_settle("a").await;
                    q.restore_settled(&settled);
                }
            });
            // `mv c a`: settles the same path and publishes.
            let commit = tokio::spawn({
                let q = q.clone();
                async move {
                    let settled = q.cancel_and_settle("a").await;
                    q.commit_settled(&settled);
                }
            });
            rollback.await.unwrap();
            commit.await.unwrap();

            q.flush_now().await;
            let ops = all_ops(&hub.take_batch_log());
            assert_eq!(
                position_of_delete(&ops, "a"),
                None,
                "round {round}: a failed settle must not delete the replacement its race published: {ops:?}"
            );
            assert!(
                !q.is_tombstoned("a"),
                "round {round}: the published path must not be tombstoned"
            );
        }
    });
}

/// Queue-level ordering guarantee behind the two-caller rename bug: the settle
/// claim of a caller is superseded by any later settle of the same path, so an
/// older caller's rollback never restores a delete over a newer caller's work.
/// A successful commit discards the whole claim stack, and a rollback restores
/// once the newer caller's claim is gone.
#[test]
fn settle_claims_invalidate_older_rollbacks() {
    let hub = MockHub::new();
    let q = super::flush::DeleteQueue::direct_with_grace(hub.clone(), Duration::from_secs(60));
    let rt = new_runtime();

    rt.block_on(async {
        // Two callers settle a queued delete for the same path. The first
        // cancels it (the stale queue entry stays but is generation-filtered);
        // the second finds nothing left to settle.
        q.enqueue("a".to_string());
        let older = q.cancel_and_settle("a").await;
        let newer = q.cancel_and_settle("a").await;

        // The newer caller succeeds after the older one is still in flight: its
        // commit discards every claim. The older caller's rollback must then
        // restore nothing, or it would re-queue a delete over the new content.
        q.commit_settled(&newer);
        q.restore_settled(&older);
        assert!(
            !q.is_tombstoned("a"),
            "a superseded rollback must not restore the delete"
        );
        q.flush_now().await;
        assert!(
            !all_ops(&hub.take_batch_log())
                .iter()
                .any(|op| matches!(op, BatchOp::DeleteFile { path } if path == "a")),
            "the stale queue entry must never be sent"
        );

        // Now the newer caller fails instead: it has nothing of its own to
        // restore (it settled no delete), but the older caller's settle is
        // still valid because no one committed in between.
        q.enqueue("b".to_string());
        let older = q.cancel_and_settle("b").await;
        let newer = q.cancel_and_settle("b").await;
        q.restore_settled(&newer);
        assert!(!q.is_tombstoned("b"), "the newer caller settled no delete");
        q.restore_settled(&older);
        assert!(q.is_pending_delete("b"), "the older caller restores the settled delete");
    });
}

/// Blocker 1 (ordinary case): a failed rename over an existing destination with
/// no prior unlink must not invent a tombstone. The destination stays visible
/// after a listing refresh.
#[test]
fn failed_rename_over_existing_destination_keeps_it_visible() {
    let hub = MockHub::new();
    hub.add_file("a", 4, Some("h_a"), None);
    hub.add_file("b", 8, Some("h_b"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_advanced(&hub, &xet);

    rt.block_on(async {
        vfs.lookup(ROOT_INODE, "a").await.unwrap();
        vfs.lookup(ROOT_INODE, "b").await.unwrap();

        hub.fail_batch_with_status(403, 1);
        assert!(vfs.rename(ROOT_INODE, "b", ROOT_INODE, "a", false).await.is_err());

        let q = vfs.flush_manager.as_ref().unwrap().delete_queue_handle();
        assert!(
            !q.is_tombstoned("a"),
            "a destination that had no delete must not gain a tombstone"
        );

        // A listing refresh must keep the still-existing destination.
        vfs.inode_table.write().unwrap().invalidate_children(ROOT_INODE);
        let names: Vec<String> = vfs
            .readdir(ROOT_INODE)
            .await
            .unwrap()
            .into_iter()
            .map(|e| e.name.to_string())
            .collect();
        assert!(names.contains(&"a".to_string()), "destination vanished: {names:?}");
        let attr = vfs.lookup(ROOT_INODE, "a").await.unwrap();
        assert_eq!(attr.size, 4, "the destination still holds `a`'s content");
    });
}

/// Blocker 2: a delete already sent for `a` stays visible to every caller
/// reusing the path until the Hub request finishes. A concurrent create waits,
/// and a rename onto `a` sees the pending delete instead of publishing `a`
/// ahead of it.
#[test]
fn in_flight_delete_blocks_every_caller_reusing_the_path() {
    let hub = MockHub::new();
    hub.add_file("a", 4, Some("h_a"), None);
    hub.add_file("c", 12, Some("h_c"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_advanced(&hub, &xet);

    rt.block_on(async {
        vfs.lookup(ROOT_INODE, "a").await.unwrap();
        vfs.lookup(ROOT_INODE, "c").await.unwrap();

        vfs.unlink(ROOT_INODE, "a").await.unwrap();
        let q = vfs.flush_manager.as_ref().unwrap().delete_queue_handle();

        // Pause the delete of `a` inside the Hub request.
        let gate = hub.install_batch_gate();
        let attempt = tokio::spawn({
            let q = q.clone();
            async move { q.flush_now().await }
        });
        gate.wait_entered().await;

        // A create of `a` reaches the wait for that delete.
        let mut create = Box::pin(vfs.create(ROOT_INODE, "a", 0o644, 1000, 1000, Some(42)));
        assert!(
            tokio::time::timeout(Duration::from_millis(100), &mut create)
                .await
                .is_err(),
            "create must wait for the in-flight delete it reuses"
        );

        // A rename onto `a` must also wait instead of publishing `a` first.
        let mut rename = Box::pin(vfs.rename(ROOT_INODE, "c", ROOT_INODE, "a", false));
        assert!(
            tokio::time::timeout(Duration::from_millis(100), &mut rename)
                .await
                .is_err(),
            "rename must wait for the in-flight delete of its destination"
        );

        // An unrelated create still proceeds while the gate is held.
        let unrelated = tokio::time::timeout(
            Duration::from_millis(500),
            vfs.create(ROOT_INODE, "unrelated", 0o644, 1000, 1000, Some(7)),
        )
        .await;
        assert!(unrelated.is_ok(), "an unrelated create must not block on the gate");
        if let Ok((_, fh)) = unrelated.unwrap() {
            vfs.release(fh).await.unwrap();
        }

        gate.release();
        attempt.await.unwrap();
        let (_, fh) = create.await.unwrap();
        vfs.release(fh).await.unwrap();
        rename.await.unwrap();

        let ops = all_ops(&hub.take_batch_log());
        let del_a = position_of_delete(&ops, "a").expect("delete of a");
        let add_a = position_of_add(&ops, "a").expect("add of a");
        assert!(
            del_a < add_a,
            "the Hub delete for `a` must finish before the replacement add: {ops:?}"
        );
        // The rename won the name: the inode at path `a` is the moved `c`.
        let inodes = vfs.inode_table.read().unwrap();
        let entry = inodes.get_by_path("a").expect("`a` must be visible");
        assert_eq!(
            entry.xet_hash.as_deref(),
            Some("h_c"),
            "the replacement must not be deleted"
        );
    });
}

/// Blocker 3: a local symlink re-occupying a path does not cancel a promised
/// remote delete. The queued delete still lands, and the local symlink stays
/// usable through the mount.
#[test]
fn local_symlink_does_not_cancel_the_promised_remote_delete() {
    let hub = MockHub::new();
    hub.add_file("a", 4, Some("h_a"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_advanced(&hub, &xet);

    rt.block_on(async {
        vfs.lookup(ROOT_INODE, "a").await.unwrap();
        vfs.unlink(ROOT_INODE, "a").await.unwrap();

        // `rm a && ln -s target a`: the symlink exists only locally, but the
        // old remote object still has a delete promised.
        let link = vfs.symlink(ROOT_INODE, "a", "target", 0o777, 1000, 1000).await.unwrap();

        let q = vfs.flush_manager.as_ref().unwrap().delete_queue_handle();
        q.flush_now().await;
        q.flush_now().await;

        let ops = all_ops(&hub.take_batch_log());
        assert!(
            position_of_delete(&ops, "a").is_some(),
            "the promised remote delete must still land: {ops:?}"
        );

        // The local symlink stays usable: readable, and present in readdir even
        // after a stale remote listing that still lists the old `a`.
        assert_eq!(vfs.readlink(link.ino).unwrap(), "target");
        assert_eq!(vfs.lookup(ROOT_INODE, "a").await.unwrap().kind, InodeKind::Symlink);

        vfs.inode_table.write().unwrap().invalidate_children(ROOT_INODE);
        let names: Vec<String> = vfs
            .readdir(ROOT_INODE)
            .await
            .unwrap()
            .into_iter()
            .map(|e| e.name.to_string())
            .collect();
        assert!(
            names.contains(&"a".to_string()),
            "the local symlink vanished: {names:?}"
        );
    });
}

/// The hard-link rollback uses the same helper: a failed `ln` over a queued
/// delete re-queues it, while one over a path with no delete state invents
/// nothing.
#[test]
fn failed_link_restores_only_the_delete_it_settled() {
    let hub = MockHub::new();
    hub.add_file("a", 4, Some("h_a"), None);
    hub.add_file("b", 8, Some("h_b"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_advanced(&hub, &xet);

    rt.block_on(async {
        let src = vfs.lookup(ROOT_INODE, "a").await.unwrap();
        vfs.lookup(ROOT_INODE, "b").await.unwrap();

        // `rm b && ln a b`, but the link's add fails: the queued delete is
        // restored and still lands.
        vfs.unlink(ROOT_INODE, "b").await.unwrap();
        let q = vfs.flush_manager.as_ref().unwrap().delete_queue_handle();
        hub.fail_batch_with_status(403, 1);
        assert!(vfs.link(src.ino, ROOT_INODE, "b").await.is_err());
        q.flush_now().await;
        let ops = all_ops(&hub.take_batch_log());
        assert!(
            position_of_delete(&ops, "b").is_some(),
            "the settled delete must be re-queued: {ops:?}"
        );

        // `ln a newname` with no prior delete: a failure must not invent a
        // tombstone or a delete for a path that never had one.
        hub.fail_batch_with_status(403, 1);
        assert!(vfs.link(src.ino, ROOT_INODE, "newname").await.is_err());
        assert!(
            !q.is_tombstoned("newname"),
            "a failed link over a path without a delete must not create a tombstone"
        );
        q.flush_now().await;
        let ops = all_ops(&hub.take_batch_log());
        assert!(
            position_of_delete(&ops, "newname").is_none(),
            "a failed link must not delete a path that had no delete: {ops:?}"
        );
    });
}

// ── Symlinks ────────────────────────────────────────────────────────

#[test]
fn symlink_create_and_readlink() {
    let hub = MockHub::new();
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let attr = vfs
            .symlink(ROOT_INODE, "link", "target.txt", 0o777, 1000, 1000)
            .await
            .unwrap();
        let ino = attr.ino;

        let looked_up = vfs.lookup(ROOT_INODE, "link").await.unwrap();
        assert_eq!(looked_up.ino, ino);

        let target = vfs.readlink(ino).unwrap();
        assert_eq!(target, "target.txt");
        assert_eq!(attr.kind, super::inode::InodeKind::Symlink);
    });
}

#[test]
fn readlink_regular_file_returns_error() {
    let hub = MockHub::new();
    hub.add_file("regular.txt", 100, Some("hash1"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let attr = vfs.lookup(ROOT_INODE, "regular.txt").await.unwrap();
        let result = vfs.readlink(attr.ino);
        assert_eq!(result.unwrap_err(), libc::EINVAL);
    });
}

// ── Overlay mode tests ─────────────────────────────────────────────

/// Overlay mode forces advanced_writes inside the VFS constructor.
#[test]
fn overlay_constructor_forces_advanced_writes() {
    let hub = MockHub::new();
    let xet = MockXet::new();
    let rt = new_runtime();
    let vfs = make_test_vfs(
        hub,
        xet,
        TestOpts {
            overlay: true,
            advanced_writes: false,
            ..Default::default()
        },
        &rt,
    );

    assert!(vfs.overlay());
    assert!(vfs.advanced_writes);
    assert!(vfs.flush_manager.is_none());
}

/// Readdir merges remote bucket entries with local overlay files.
#[test]
fn overlay_readdir_merges_local_and_remote() {
    let hub = MockHub::new();
    hub.add_file("remote.txt", 5, Some("rhash"), None);
    let xet = MockXet::new();

    // Pre-populate overlay root BEFORE VFS creation
    let overlay_root = fresh_overlay_dir("readdir");
    std::fs::write(overlay_root.join("local.txt"), b"local data").unwrap();

    let t = make_overlay_test_vfs_with_root(hub, xet, overlay_root);

    t.runtime.block_on(async {
        let entries = t.vfs.readdir(ROOT_INODE).await.unwrap();
        let names: Vec<&str> = entries.iter().map(|e| e.name.as_str()).collect();
        assert!(names.contains(&"remote.txt"), "missing remote.txt: {names:?}");
        assert!(names.contains(&"local.txt"), "missing local.txt: {names:?}");
    });
}

/// Read a file that only exists locally in the overlay dir.
#[test]
fn overlay_read_local_file() {
    let hub = MockHub::new();
    let xet = MockXet::new();

    let overlay_root = fresh_overlay_dir("readlocal");
    std::fs::write(overlay_root.join("data.txt"), b"hello overlay").unwrap();

    let t = make_overlay_test_vfs_with_root(hub, xet, overlay_root);

    t.runtime.block_on(async {
        let entries = t.vfs.readdir(ROOT_INODE).await.unwrap();
        let ino = entries
            .iter()
            .find(|e| e.name == "data.txt")
            .expect("data.txt not in readdir")
            .ino;

        let fh = t.vfs.open(ino, false, false, None).await.unwrap();
        let (data, _eof) = t.vfs.read(fh, 0, 1024).await.unwrap();
        assert_eq!(data.as_ref(), b"hello overlay");
    });
}

/// Local file takes precedence over remote file with the same name.
#[test]
fn overlay_local_overrides_remote() {
    let hub = MockHub::new();
    hub.add_file("conflict.txt", 6, Some("remote_hash"), None);
    let xet = MockXet::new();
    xet.add_file("remote_hash", b"remote");

    let overlay_root = fresh_overlay_dir("conflict");
    std::fs::write(overlay_root.join("conflict.txt"), b"local wins").unwrap();

    let t = make_overlay_test_vfs_with_root(hub, xet, overlay_root);

    t.runtime.block_on(async {
        let entries = t.vfs.readdir(ROOT_INODE).await.unwrap();
        let ino = entries.iter().find(|e| e.name == "conflict.txt").unwrap().ino;

        // Size should reflect local file
        let attr = t.vfs.getattr(ino).unwrap();
        assert_eq!(attr.size, 10); // "local wins" = 10 bytes

        let fh = t.vfs.open(ino, false, false, None).await.unwrap();
        let (data, _eof) = t.vfs.read(fh, 0, 1024).await.unwrap();
        assert_eq!(data.as_ref(), b"local wins");
    });
}

/// Writes via VFS land at the original path in the overlay root dir.
#[test]
fn overlay_write_lands_at_original_path() {
    let hub = MockHub::new();
    let xet = MockXet::new();

    let overlay_root = fresh_overlay_dir("write");
    let t = make_overlay_test_vfs_with_root(hub, xet, overlay_root);

    t.runtime.block_on(async {
        let (attr, fh) = t
            .vfs
            .create(ROOT_INODE, "new.txt", 0o644, 1000, 1000, None)
            .await
            .unwrap();
        write_blocking(&t.vfs, attr.ino, fh, 0, b"written via vfs")
            .await
            .unwrap();
        t.vfs.release(fh).await.unwrap();
    });

    let on_disk = std::fs::read_to_string(t.overlay_root.join("new.txt")).unwrap();
    assert_eq!(on_disk, "written via vfs");
}

/// mkdir via VFS creates a real directory in the overlay root.
#[test]
fn overlay_mkdir_creates_local_dir() {
    let hub = MockHub::new();
    let xet = MockXet::new();

    let overlay_root = fresh_overlay_dir("mkdir");
    let t = make_overlay_test_vfs_with_root(hub, xet, overlay_root);

    t.runtime.block_on(async {
        t.vfs.mkdir(ROOT_INODE, "subdir", 0o755, 1000, 1000).await.unwrap();
    });

    assert!(t.overlay_root.join("subdir").is_dir());
}

/// In overlay mode, no batch ops are sent to the remote hub.
#[test]
fn overlay_no_flush_manager() {
    let hub = MockHub::new();
    let xet = MockXet::new();

    let overlay_root = fresh_overlay_dir("noflush");
    let t = make_overlay_test_vfs_with_root(hub.clone(), xet, overlay_root);

    t.runtime.block_on(async {
        let (attr, fh) = t
            .vfs
            .create(ROOT_INODE, "nopush.txt", 0o644, 1000, 1000, None)
            .await
            .unwrap();
        write_blocking(&t.vfs, attr.ino, fh, 0, b"data").await.unwrap();
        t.vfs.release(fh).await.unwrap();
    });

    let log = hub.take_batch_log();
    assert!(log.is_empty(), "expected no remote ops, got: {log:?}");
}

/// fsync in overlay mode does not upload to remote.
#[test]
fn overlay_fsync_no_upload() {
    let hub = MockHub::new();
    let xet = MockXet::new();

    let overlay_root = fresh_overlay_dir("fsync");
    let t = make_overlay_test_vfs_with_root(hub.clone(), xet, overlay_root);

    t.runtime.block_on(async {
        let (attr, fh) = t
            .vfs
            .create(ROOT_INODE, "synced.txt", 0o644, 1000, 1000, None)
            .await
            .unwrap();
        write_blocking(&t.vfs, attr.ino, fh, 0, b"data").await.unwrap();
        t.vfs.fsync(attr.ino, fh, None).await.unwrap();
        t.vfs.release(fh).await.unwrap();
    });

    let log = hub.take_batch_log();
    assert!(log.is_empty(), "expected no remote ops after fsync, got: {log:?}");
}

/// Nested local directories are discovered through readdir.
#[test]
fn overlay_nested_readdir() {
    let hub = MockHub::new();
    let xet = MockXet::new();

    let overlay_root = fresh_overlay_dir("nested");
    std::fs::create_dir_all(overlay_root.join("dir1")).unwrap();
    std::fs::write(overlay_root.join("dir1/file1.txt"), b"nested content").unwrap();

    let t = make_overlay_test_vfs_with_root(hub, xet, overlay_root);

    t.runtime.block_on(async {
        // Root should list dir1
        let root_entries = t.vfs.readdir(ROOT_INODE).await.unwrap();
        let dir1_entry = root_entries
            .iter()
            .find(|e| e.name == "dir1")
            .expect("dir1 not in root readdir");

        // dir1 should list file1.txt
        let dir1_entries = t.vfs.readdir(dir1_entry.ino).await.unwrap();
        let names: Vec<&str> = dir1_entries.iter().map(|e| e.name.as_str()).collect();
        assert!(names.contains(&"file1.txt"), "missing file1.txt in dir1: {names:?}");
    });
}

/// Remote files are still readable when no local override exists.
#[test]
fn overlay_read_remote_file() {
    let hub = MockHub::new();
    hub.add_file("remote_only.txt", 11, Some("xhash"), None);
    let xet = MockXet::new();
    xet.add_file("xhash", b"remote data");

    let overlay_root = fresh_overlay_dir("remote");
    let t = make_overlay_test_vfs_with_root(hub, xet, overlay_root);

    t.runtime.block_on(async {
        let entries = t.vfs.readdir(ROOT_INODE).await.unwrap();
        let ino = entries.iter().find(|e| e.name == "remote_only.txt").unwrap().ino;

        let fh = t.vfs.open(ino, false, false, None).await.unwrap();
        let (data, _eof) = t.vfs.read(fh, 0, 1024).await.unwrap();
        assert_eq!(data.as_ref(), b"remote data");
    });

    // File should NOT appear in overlay root
    assert!(!t.overlay_root.join("remote_only.txt").exists());
}

/// Remote-only files cannot be opened writable in overlay mode.
#[test]
fn overlay_open_remote_write_eperm() {
    let hub = MockHub::new();
    hub.add_file("remote.txt", 11, Some("xhash"), None);
    let xet = MockXet::new();
    xet.add_file("xhash", b"remote data");

    let overlay_root = fresh_overlay_dir("openremote");
    let t = make_overlay_test_vfs_with_root(hub, xet, overlay_root);

    t.runtime.block_on(async {
        let entries = t.vfs.readdir(ROOT_INODE).await.unwrap();
        let ino = entries.iter().find(|e| e.name == "remote.txt").unwrap().ino;

        let err = t.vfs.open(ino, true, false, None).await.unwrap_err();
        assert_eq!(err, libc::EPERM);
    });

    assert!(!t.overlay_root.join("remote.txt").exists());
}

/// O_TRUNC on a remote-only file is rejected in overlay mode.
#[test]
fn overlay_open_remote_truncate_eperm() {
    let hub = MockHub::new();
    hub.add_file("remote.txt", 11, Some("xhash"), None);
    let xet = MockXet::new();
    xet.add_file("xhash", b"remote data");

    let overlay_root = fresh_overlay_dir("truncremote");
    let t = make_overlay_test_vfs_with_root(hub, xet, overlay_root);

    t.runtime.block_on(async {
        let entries = t.vfs.readdir(ROOT_INODE).await.unwrap();
        let ino = entries.iter().find(|e| e.name == "remote.txt").unwrap().ino;

        let err = t.vfs.open(ino, true, true, None).await.unwrap_err();
        assert_eq!(err, libc::EPERM);
    });

    assert!(!t.overlay_root.join("remote.txt").exists());
}

/// Data written via VFS is readable back in the same session.
#[test]
fn overlay_write_persists_after_reread() {
    let hub = MockHub::new();
    let xet = MockXet::new();

    let overlay_root = fresh_overlay_dir("reread");
    let t = make_overlay_test_vfs_with_root(hub, xet, overlay_root);

    t.runtime.block_on(async {
        let (attr, fh) = t
            .vfs
            .create(ROOT_INODE, "reread.txt", 0o644, 1000, 1000, None)
            .await
            .unwrap();
        write_blocking(&t.vfs, attr.ino, fh, 0, b"hello").await.unwrap();
        t.vfs.release(fh).await.unwrap();

        // Re-open read-only
        let fh2 = t.vfs.open(attr.ino, false, false, None).await.unwrap();
        let (data, _eof) = t.vfs.read(fh2, 0, 1024).await.unwrap();
        assert_eq!(data.as_ref(), b"hello");
    });
}

/// Reloading a directory should not keep bumping dirty_generation for the same
/// overlay-local entry when nothing changed on disk.
#[test]
fn overlay_reread_does_not_bump_dirty_generation() {
    let hub = MockHub::new();
    let xet = MockXet::new();

    let overlay_root = fresh_overlay_dir("dirtyreload");
    std::fs::write(overlay_root.join("local.txt"), b"stable").unwrap();

    let t = make_overlay_test_vfs_with_root(hub, xet, overlay_root);

    t.runtime.block_on(async {
        let entries = t.vfs.readdir(ROOT_INODE).await.unwrap();
        let ino = entries
            .iter()
            .find(|e| e.name == "local.txt")
            .expect("local.txt not in readdir")
            .ino;

        let first_generation = {
            let inodes = t.vfs.inode_table.read().unwrap();
            inodes.get(ino).unwrap().dirty_generation
        };
        assert!(first_generation > 0, "overlay-local entries should be marked dirty");

        {
            let mut inodes = t.vfs.inode_table.write().unwrap();
            inodes.get_mut(ROOT_INODE).unwrap().children_loaded_at = None;
        }

        let entries = t.vfs.readdir(ROOT_INODE).await.unwrap();
        let ino_after_reload = entries
            .iter()
            .find(|e| e.name == "local.txt")
            .expect("local.txt missing after reload")
            .ino;
        let second_generation = {
            let inodes = t.vfs.inode_table.read().unwrap();
            inodes.get(ino_after_reload).unwrap().dirty_generation
        };

        assert_eq!(ino_after_reload, ino);
        assert_eq!(second_generation, first_generation);
    });
}

/// Unlink of a remote-only file returns EPERM in overlay mode.
#[test]
fn overlay_unlink_remote_only_eperm() {
    let hub = MockHub::new();
    hub.add_file("remote.txt", 5, Some("rhash"), None);
    let xet = MockXet::new();

    let overlay_root = fresh_overlay_dir("unlinkremote");
    let t = make_overlay_test_vfs_with_root(hub, xet, overlay_root);

    t.runtime.block_on(async {
        t.vfs.readdir(ROOT_INODE).await.unwrap();
        let err = t.vfs.unlink(ROOT_INODE, "remote.txt").await.unwrap_err();
        assert_eq!(err, libc::EPERM);
    });
}

/// Unlink of a locally-created file succeeds in overlay mode.
#[test]
fn overlay_unlink_local_file_ok() {
    let hub = MockHub::new();
    let xet = MockXet::new();

    let overlay_root = fresh_overlay_dir("unlinklocal");
    let t = make_overlay_test_vfs_with_root(hub.clone(), xet, overlay_root);

    t.runtime.block_on(async {
        let (attr, fh) = t
            .vfs
            .create(ROOT_INODE, "local.txt", 0o644, 1000, 1000, None)
            .await
            .unwrap();
        write_blocking(&t.vfs, attr.ino, fh, 0, b"data").await.unwrap();
        t.vfs.release(fh).await.unwrap();

        t.vfs.unlink(ROOT_INODE, "local.txt").await.unwrap();
    });

    let log = hub.take_batch_log();
    assert!(log.is_empty(), "unlink should not send remote ops in overlay: {log:?}");
}

/// Rename of a remote-only file returns EPERM in overlay mode.
#[test]
fn overlay_rename_remote_only_eperm() {
    let hub = MockHub::new();
    hub.add_file("remote.txt", 5, Some("rhash"), None);
    let xet = MockXet::new();

    let overlay_root = fresh_overlay_dir("renameremote");
    let t = make_overlay_test_vfs_with_root(hub, xet, overlay_root);

    t.runtime.block_on(async {
        t.vfs.readdir(ROOT_INODE).await.unwrap();
        let err = t
            .vfs
            .rename(ROOT_INODE, "remote.txt", ROOT_INODE, "moved.txt", false)
            .await
            .unwrap_err();
        assert_eq!(err, libc::EPERM);
    });
}

/// Rename of a locally-created file moves the on-disk overlay file.
#[test]
fn overlay_rename_local_moves_on_disk() {
    let hub = MockHub::new();
    let xet = MockXet::new();

    let overlay_root = fresh_overlay_dir("renamedisk");
    let t = make_overlay_test_vfs_with_root(hub.clone(), xet, overlay_root);

    t.runtime.block_on(async {
        let (attr, fh) = t
            .vfs
            .create(ROOT_INODE, "src.txt", 0o644, 1000, 1000, None)
            .await
            .unwrap();
        write_blocking(&t.vfs, attr.ino, fh, 0, b"rename me").await.unwrap();
        t.vfs.release(fh).await.unwrap();

        t.vfs
            .rename(ROOT_INODE, "src.txt", ROOT_INODE, "dst.txt", false)
            .await
            .unwrap();
    });

    assert!(!t.overlay_root.join("src.txt").exists(), "old path should be gone");
    assert_eq!(
        std::fs::read_to_string(t.overlay_root.join("dst.txt")).unwrap(),
        "rename me"
    );

    let log = hub.take_batch_log();
    assert!(log.is_empty(), "rename should not send remote ops in overlay: {log:?}");
}

/// setattr truncation in overlay mode writes to the correct overlay path.
#[test]
fn overlay_setattr_truncate_uses_overlay_path() {
    let hub = MockHub::new();
    let xet = MockXet::new();

    let overlay_root = fresh_overlay_dir("setattr");
    let t = make_overlay_test_vfs_with_root(hub, xet, overlay_root);

    t.runtime.block_on(async {
        let (attr, fh) = t
            .vfs
            .create(ROOT_INODE, "trunc.txt", 0o644, 1000, 1000, None)
            .await
            .unwrap();
        write_blocking(&t.vfs, attr.ino, fh, 0, b"hello world").await.unwrap();
        t.vfs.release(fh).await.unwrap();

        // Truncate via setattr
        t.vfs
            .setattr(attr.ino, Some(5), None, None, None, None, None)
            .await
            .unwrap();

        // Re-read: should be 5 bytes
        let fh2 = t.vfs.open(attr.ino, false, false, None).await.unwrap();
        let (data, _eof) = t.vfs.read(fh2, 0, 1024).await.unwrap();
        assert_eq!(data.len(), 5);
    });

    // The truncated file should exist at the overlay path, not an inode-based path
    assert!(t.overlay_root.join("trunc.txt").exists());
}

/// Overlay create/chmod mode changes persist to disk and survive a directory reload.
#[test]
fn overlay_mode_changes_persist_on_disk() {
    use std::os::unix::fs::PermissionsExt;

    let hub = MockHub::new();
    let xet = MockXet::new();

    let overlay_root = fresh_overlay_dir("modepersist");
    let t = make_overlay_test_vfs_with_root(hub, xet, overlay_root);

    t.runtime.block_on(async {
        let (attr, fh) = t
            .vfs
            .create(ROOT_INODE, "mode.txt", 0o600, 1000, 1000, None)
            .await
            .unwrap();
        t.vfs.release(fh).await.unwrap();

        let created_mode = std::fs::metadata(t.overlay_root.join("mode.txt"))
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(created_mode, 0o600);

        t.vfs
            .setattr(attr.ino, None, Some(0o700), None, None, None, None)
            .await
            .unwrap();

        let updated_mode = std::fs::metadata(t.overlay_root.join("mode.txt"))
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(updated_mode, 0o700);

        {
            let mut inodes = t.vfs.inode_table.write().unwrap();
            inodes.get_mut(ROOT_INODE).unwrap().children_loaded_at = None;
        }
        t.vfs.readdir(ROOT_INODE).await.unwrap();
        assert_eq!(t.vfs.getattr(attr.ino).unwrap().perm, 0o700);
    });
}

/// setattr truncation of a clean remote file is rejected in overlay mode.
#[test]
fn overlay_setattr_remote_truncate_eperm() {
    let hub = MockHub::new();
    hub.add_file("remote.txt", 11, Some("xhash"), None);
    let xet = MockXet::new();

    let overlay_root = fresh_overlay_dir("setattrremote");
    let t = make_overlay_test_vfs_with_root(hub, xet, overlay_root);

    t.runtime.block_on(async {
        let entries = t.vfs.readdir(ROOT_INODE).await.unwrap();
        let ino = entries.iter().find(|e| e.name == "remote.txt").unwrap().ino;

        let err = t
            .vfs
            .setattr(ino, Some(0), None, None, None, None, None)
            .await
            .unwrap_err();
        assert_eq!(err, libc::EPERM);

        let err = t
            .vfs
            .setattr(ino, None, Some(0o600), None, None, None, None)
            .await
            .unwrap_err();
        assert_eq!(err, libc::EPERM);
    });

    assert!(!t.overlay_root.join("remote.txt").exists());
}

/// When a local file shadows a remote file, xet_hash is cleared so the
/// shadowed entry is treated as local (not remote-only). This means
/// unlink succeeds instead of returning EPERM.
#[test]
fn overlay_local_shadow_clears_xet_hash() {
    let hub = MockHub::new();
    hub.add_file("config.txt", 6, Some("remote_hash"), None);
    let xet = MockXet::new();
    xet.add_file("remote_hash", b"remote");

    let overlay_root = fresh_overlay_dir("shadow");
    std::fs::write(overlay_root.join("config.txt"), b"local override").unwrap();

    let t = make_overlay_test_vfs_with_root(hub.clone(), xet, overlay_root);

    t.runtime.block_on(async {
        t.vfs.readdir(ROOT_INODE).await.unwrap();
        // Unlink should succeed — the local shadow cleared xet_hash,
        // so this is treated as a local (dirty) file, not remote-only.
        t.vfs.unlink(ROOT_INODE, "config.txt").await.unwrap();
    });

    let log = hub.take_batch_log();
    assert!(log.is_empty(), "no remote ops for shadowed file: {log:?}");
}

/// OS junk files in the overlay directory are filtered out of readdir.
#[test]
fn overlay_filters_os_junk() {
    let hub = MockHub::new();
    let xet = MockXet::new();

    let overlay_root = fresh_overlay_dir("junk");
    std::fs::write(overlay_root.join(".DS_Store"), b"junk").unwrap();
    std::fs::write(overlay_root.join("real.txt"), b"keep").unwrap();

    let t = make_overlay_test_vfs_with_root(hub, xet, overlay_root);

    t.runtime.block_on(async {
        let entries = t.vfs.readdir(ROOT_INODE).await.unwrap();
        let names: Vec<&str> = entries.iter().map(|e| e.name.as_str()).collect();
        assert!(names.contains(&"real.txt"), "real.txt should be visible");
        assert!(!names.contains(&".DS_Store"), ".DS_Store should be filtered");
    });
}

/// Symlinks in the overlay directory are skipped during readdir merge.
#[test]
fn overlay_skips_symlinks() {
    let hub = MockHub::new();
    let xet = MockXet::new();

    let overlay_root = fresh_overlay_dir("symlink");
    std::fs::write(overlay_root.join("real.txt"), b"content").unwrap();
    // Create a symlink — should be ignored by overlay merge
    if let Err(e) = std::os::unix::fs::symlink(overlay_root.join("real.txt"), overlay_root.join("link.txt")) {
        match e.kind() {
            std::io::ErrorKind::Unsupported | std::io::ErrorKind::PermissionDenied => {
                eprintln!("skipping overlay_skips_symlinks: unable to create symlink: {e}");
                return;
            }
            _ => panic!("failed to create test symlink: {e}"),
        }
    }

    let t = make_overlay_test_vfs_with_root(hub, xet, overlay_root);

    t.runtime.block_on(async {
        let entries = t.vfs.readdir(ROOT_INODE).await.unwrap();
        let names: Vec<&str> = entries.iter().map(|e| e.name.as_str()).collect();
        assert!(names.contains(&"real.txt"), "real.txt should be visible");
        assert!(!names.contains(&"link.txt"), "symlinks should be skipped");
    });
}

/// Rename of a clean remote directory returns EPERM in overlay mode.
#[test]
fn overlay_rename_remote_dir_eperm() {
    let hub = MockHub::new();
    hub.add_file("subdir/file.txt", 5, Some("rhash"), None);
    let xet = MockXet::new();

    let overlay_root = fresh_overlay_dir("renamedir");
    let t = make_overlay_test_vfs_with_root(hub, xet, overlay_root);

    t.runtime.block_on(async {
        // Load root to discover subdir
        t.vfs.readdir(ROOT_INODE).await.unwrap();
        let err = t
            .vfs
            .rename(ROOT_INODE, "subdir", ROOT_INODE, "moved", false)
            .await
            .unwrap_err();
        assert_eq!(err, libc::EPERM);
    });
}

/// mkdir in overlay mode marks the directory as dirty so it survives
/// stale-child pruning on reload.
#[test]
fn overlay_mkdir_marks_dirty() {
    let hub = MockHub::new();
    let xet = MockXet::new();

    let overlay_root = fresh_overlay_dir("mkdirdirty");
    let t = make_overlay_test_vfs_with_root(hub, xet, overlay_root);

    t.runtime.block_on(async {
        let attr = t.vfs.mkdir(ROOT_INODE, "newdir", 0o755, 1000, 1000).await.unwrap();
        let inodes = t.vfs.inode_table.read().expect("inodes poisoned");
        let entry = inodes.get(attr.ino).expect("directory inode should exist");
        assert!(entry.is_dirty(), "overlay mkdir should mark directory as dirty");
    });
}

/// rmdir in overlay mode removes the on-disk directory.
#[test]
fn overlay_rmdir_removes_on_disk() {
    let hub = MockHub::new();
    let xet = MockXet::new();

    let overlay_root = fresh_overlay_dir("rmdir");
    let t = make_overlay_test_vfs_with_root(hub, xet, overlay_root);

    t.runtime.block_on(async {
        t.vfs.mkdir(ROOT_INODE, "mydir", 0o755, 1000, 1000).await.unwrap();
        assert!(t.overlay_root.join("mydir").is_dir());

        t.vfs.rmdir(ROOT_INODE, "mydir").await.unwrap();
    });

    assert!(
        !t.overlay_root.join("mydir").exists(),
        "rmdir should remove on-disk overlay directory"
    );
}

/// Overlay merge handles type conflicts: local dir shadows remote file.
#[test]
fn overlay_type_conflict_local_dir_wins() {
    let hub = MockHub::new();
    hub.add_file("conflict", 5, Some("rhash"), None);
    let xet = MockXet::new();

    let overlay_root = fresh_overlay_dir("typeconflict");
    // Local has a directory where remote has a file
    std::fs::create_dir_all(overlay_root.join("conflict")).unwrap();
    std::fs::write(overlay_root.join("conflict/inner.txt"), b"data").unwrap();

    let t = make_overlay_test_vfs_with_root(hub, xet, overlay_root);

    t.runtime.block_on(async {
        let entries = t.vfs.readdir(ROOT_INODE).await.unwrap();
        let entry = entries
            .iter()
            .find(|e| e.name == "conflict")
            .expect("conflict should exist");
        // Local directory should win over remote file
        assert_eq!(entry.kind, InodeKind::Directory);
    });
}

/// rmdir of a clean remote directory returns EPERM in overlay mode.
#[test]
fn overlay_rmdir_remote_dir_eperm() {
    let hub = MockHub::new();
    hub.add_file("subdir/file.txt", 5, Some("rhash"), None);
    let xet = MockXet::new();

    let overlay_root = fresh_overlay_dir("rmdirremote");
    let t = make_overlay_test_vfs_with_root(hub, xet, overlay_root);

    t.runtime.block_on(async {
        // Load root to discover subdir, then load subdir children
        let entries = t.vfs.readdir(ROOT_INODE).await.unwrap();
        let subdir = entries.iter().find(|e| e.name == "subdir").unwrap();
        t.vfs.readdir(subdir.ino).await.unwrap();

        // Unlink the child first so dir is empty
        t.vfs.unlink(subdir.ino, "file.txt").await.unwrap_err(); // EPERM: clean remote file

        // rmdir should also fail: clean remote directory
        let err = t.vfs.rmdir(ROOT_INODE, "subdir").await.unwrap_err();
        assert_eq!(err, libc::EPERM);
    });
}

/// Regression: when a streaming write fails, the worker must surface the real Hub
/// error (including its HTTP status) on Finish, not a hardcoded generic. A quota
/// reject (HTTP 413) was previously logged as "Hub API error: streaming write failed"
/// and mapped to a blanket EIO, hiding the actual cause and making the importing app
/// (Radarr/Sonarr) retry into a quota wall instead of stopping.
#[test]
fn streaming_worker_surfaces_real_hub_error_on_failed_write() {
    struct FailingWriter;

    #[async_trait::async_trait]
    impl StreamingWriterOps for FailingWriter {
        async fn write(&mut self, _data: &[u8]) -> crate::error::Result<()> {
            Err(crate::error::Error::hub_status(413, "storage quota exceeded"))
        }
        async fn finish_boxed(self: Box<Self>) -> crate::error::Result<XetFileInfo> {
            unreachable!("finish must not be called after a failed write");
        }
        fn len(&self) -> u64 {
            0
        }
        fn is_empty(&self) -> bool {
            true
        }
    }

    new_runtime().block_on(async {
        let (tx, rx) = tokio::sync::mpsc::channel::<WriteMsg>(4);
        let error = Arc::new(std::sync::Mutex::new(None));
        let worker = tokio::spawn(streaming_worker(Box::new(FailingWriter), rx, error.clone()));

        tx.send(WriteMsg::Data(vec![0u8; 8])).await.unwrap();
        let (result_tx, result_rx) = tokio::sync::oneshot::channel();
        tx.send(WriteMsg::Finish(result_tx)).await.unwrap();

        let result = result_rx.await.expect("worker dropped reply");
        let err = result.expect_err("failed write must produce an error");
        let msg = err.to_string();
        assert!(msg.contains("413"), "lost HTTP status: {msg}");
        assert!(msg.contains("storage quota exceeded"), "lost real detail: {msg}");
        // Structured status must survive so it maps to a meaningful errno, not blanket EIO.
        assert_eq!(err.status(), Some(413));
        assert_eq!(err.to_errno(), libc::ENOSPC);

        worker.await.unwrap();
    });
}

/// `ckpt/model/__0_0.distcp` on `hub`, with `ckpt/model` resolved through
/// point lookups (its children stay unloaded). Returns the model dir inode.
fn ckpt_model_vfs(hub: &std::sync::Arc<MockHub>) -> (tokio::runtime::Runtime, std::sync::Arc<VirtualFs>, u64) {
    hub.add_file("ckpt/model/__0_0.distcp", 100, Some("hash1"), None);
    let (rt, vfs) = vfs_simple(hub, &MockXet::new());
    let model_ino = rt.block_on(async {
        let ckpt = vfs.lookup(ROOT_INODE, "ckpt").await.unwrap();
        vfs.lookup(ckpt.ino, "model").await.unwrap().ino
    });
    (rt, vfs, model_ino)
}

// ── Cross-cloud checkpoint workload: transient-failure behavior ────────
//
// A writer commits PyTorch DCP checkpoints while readers in another cloud
// stat/load them, with the reader's HF user rate-limited (429) on the tree
// API.

/// `stat()` on a non-existent path (DCP probes `<ckpt>/model/model`, which
/// never exists) under Hub rate limiting.
///
/// The parent directory's children are not loaded (point lookups only, or
/// invalidated by the poll loop after a remote commit), so lookup takes the
/// slow path: HEAD → 404 (Ok(None)), then ensure_children_loaded →
/// list_tree → 429. A transient 429 must surface as EAGAIN (Error::to_errno),
/// never as EIO — EIO reads as hard data loss and aborts distributed jobs.
#[test]
fn lookup_surfaces_eagain_when_tree_listing_rate_limited() {
    let hub = MockHub::new();
    let (rt, vfs, model_ino) = ckpt_model_vfs(&hub);

    rt.block_on(async {
        // Hub starts rate-limiting tree listings (send_with_retry exhausted).
        hub.fail_next_list_tree_with_status(429);

        let errno = vfs.lookup(model_ino, "model").await.unwrap_err();
        assert_eq!(errno, libc::EAGAIN, "transient 429 must map to EAGAIN, not EIO");

        // Once the rate limit clears, the same lookup resolves normally.
        let errno = vfs.lookup(model_ino, "model").await.unwrap_err();
        assert_eq!(errno, libc::ENOENT, "path truly doesn't exist once Hub is healthy");
    });
}

/// Negative-cache poisoning: a reader polls for
/// `_READY` while the Hub is rate-limiting. The lookup miss path must NOT
/// cache the transient failure as "does not exist" — once the writer commits
/// `_READY` and the Hub recovers, the marker must be visible immediately,
/// not after NEG_CACHE_TTL.
#[test]
fn transient_429_does_not_poison_negative_cache() {
    let hub = MockHub::new();
    let (rt, vfs, model_ino) = ckpt_model_vfs(&hub);

    rt.block_on(async {
        // Reader listed the checkpoint dir → children_loaded = true.
        vfs.readdir(model_ino).await.unwrap();

        // _READY not committed yet; the reader polls for it while the Hub
        // rate-limits the miss-path listing probe. The transient failure
        // surfaces as EAGAIN instead of being cached as a false ENOENT.
        hub.fail_next_list_tree_with_status(429);
        assert_eq!(vfs.lookup(model_ino, "_READY").await.unwrap_err(), libc::EAGAIN);

        // Writer commits _READY; Hub is healthy again.
        hub.add_file("ckpt/model/_READY", 0, None, Some("etag-ready"));
        hub.set_head(
            "ckpt/model/_READY",
            Some(HeadFileInfo {
                xet_hash: None,
                etag: Some("etag-ready".to_string()),
                size: Some(0),
                last_modified: None,
            }),
        );

        // The committed marker is visible immediately — no poisoned entry.
        let attr = vfs.lookup(model_ino, "_READY").await.expect("marker must resolve");
        assert_eq!(attr.size, 0);
    });
}

/// On SIGTERM the sidecar calls `vfs.shutdown()` then `exit(0)`. Both write
/// modes must drain data the application already wrote before the process
/// exits — otherwise exit(0) aborts the FUSE connection under the writer and
/// silently drops the bytes. Exercises open-but-unclosed handles (the app is
/// killed by the same signal and never calls close()).
fn assert_shutdown_drains_inflight_write(advanced: bool) {
    let hub = MockHub::new();
    hub.add_file("ckpt.distcp", 100, Some("hash1"), None);
    let xet = MockXet::new();
    let (rt, vfs) = if advanced {
        vfs_advanced(&hub, &xet)
    } else {
        vfs_simple(&hub, &xet)
    };
    rt.block_on(async {
        let ino = vfs.lookup(ROOT_INODE, "ckpt.distcp").await.unwrap().ino;
        let fh = vfs.open(ino, true, true, Some(1)).await.unwrap();
        write_blocking(&vfs, ino, fh, 0, b"checkpoint bytes").await.unwrap();
    });
    vfs.shutdown();
    assert!(
        !hub.take_batch_log().is_empty(),
        "shutdown (advanced={advanced}) must commit the in-flight write"
    );
}

#[test]
fn shutdown_drains_inflight_streaming_write() {
    assert_shutdown_drains_inflight_write(false);
}

#[test]
fn shutdown_drains_inflight_advanced_write() {
    assert_shutdown_drains_inflight_write(true);
}

/// The repo tree endpoint returns 404 for a nonexistent path (buckets return
/// an empty listing). A 404 on the miss-probe listing is an authoritative
/// "does not exist": it must stay ENOENT and seed the negative cache — not
/// surface as EIO like other non-transient failures.
#[test]
fn miss_probe_404_stays_enoent_and_seeds_negative_cache() {
    let hub = MockHub::new_repo();
    let (rt, vfs, model_ino) = ckpt_model_vfs(&hub);

    rt.block_on(async {
        vfs.readdir(model_ino).await.unwrap();

        hub.fail_next_list_tree_with_status(404);
        assert_eq!(vfs.lookup(model_ino, "missing").await.unwrap_err(), libc::ENOENT);

        // The authoritative miss is negative-cached: no further Hub probes.
        let listings = hub.list_tree_call_count();
        assert_eq!(vfs.lookup(model_ino, "missing").await.unwrap_err(), libc::ENOENT);
        assert_eq!(
            hub.list_tree_call_count(),
            listings,
            "second lookup must hit the negative cache"
        );
    });
}

/// A PERMANENT HEAD failure must not kill the lookup: the targeted listing
/// below can still resolve the path when it is a directory (the resolve
/// endpoint is file-only). Only transient failures early-return.
#[test]
fn miss_probe_permanent_head_failure_still_resolves_dir_via_listing() {
    let hub = MockHub::new();
    let (rt, vfs, model_ino) = ckpt_model_vfs(&hub);

    rt.block_on(async {
        vfs.readdir(model_ino).await.unwrap();

        // Directory added remotely after the listing was cached.
        hub.add_file("ckpt/model/step-100/__0_0.distcp", 100, Some("hash2"), None);

        // HEAD fails permanently (statusless error); the listing rescues.
        hub.fail_next_head();
        let attr = vfs
            .lookup(model_ino, "step-100")
            .await
            .expect("dir must resolve via listing");
        assert_eq!(attr.kind, InodeKind::Directory);
    });
}

/// Two concurrent commit attempts on the same handle (shutdown drain
/// overlapping a normal flush) must both succeed with a single Hub commit.
/// The worker replies to a single Finish: without serialization the loser
/// races a second Finish into a dead channel, reports a false EIO, and the
/// subsequent release reverts the inode of a successfully committed file.
#[test]
fn concurrent_streaming_commits_are_serialized() {
    let hub = MockHub::new();
    hub.add_file("ckpt.distcp", 100, Some("hash1"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let ino = vfs.lookup(ROOT_INODE, "ckpt.distcp").await.unwrap().ino;
        let fh = vfs.open(ino, true, true, Some(1)).await.unwrap();
        write_blocking(&vfs, ino, fh, 0, b"checkpoint bytes").await.unwrap();

        let (first, second) = tokio::join!(vfs.flush(ino, fh, Some(1)), vfs.flush(ino, fh, Some(1)));
        assert_eq!(first, Ok(()), "concurrent flush must not race the commit");
        assert_eq!(second, Ok(()), "concurrent flush must not race the commit");
        vfs.release(fh).await.unwrap();
    });
    assert_eq!(hub.take_batch_log().len(), 1, "exactly one Hub commit");
}

/// Slow-path lookup with a transiently failing HEAD probe, while the parent
/// listing is loaded by a concurrent task (simulated by holding the
/// dir-loading lock and marking the listing loaded before releasing it).
/// That listing may predate a remote commit and the HEAD probe that would
/// have caught a newer file was rate-limited: the miss must surface EAGAIN,
/// not a false ENOENT.
#[test]
fn slow_path_lookup_surfaces_transient_head_failure_on_concurrent_listing() {
    let hub = MockHub::new();
    let (rt, vfs, model_ino) = ckpt_model_vfs(&hub);

    rt.block_on(async {
        // Park the lookup's ensure_children_loaded on the dir-loading lock.
        let dir_lock = vfs.dir_loading_lock(model_ino);
        let guard = dir_lock.lock().await;

        hub.fail_next_head_with_status(429);
        let heads_before = hub.head_file_call_count();
        let vfs_task = vfs.clone();
        let lookup = tokio::spawn(async move { vfs_task.lookup(model_ino, "_READY").await });

        // Wait until the lookup ran its HEAD probe (the dir lock comes next).
        while hub.head_file_call_count() == heads_before {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }

        // The "concurrent task" publishes a listing that predates _READY.
        {
            let mut inodes = vfs.inode_table.write().unwrap();
            let entry = inodes.get_mut(model_ino).unwrap();
            entry.children_loaded_at = Some(std::time::Instant::now());
            entry.children_from_remote = true;
        }
        drop(guard);

        let errno = lookup.await.unwrap().unwrap_err();
        assert_eq!(
            errno,
            libc::EAGAIN,
            "stale-listing miss under rate limiting must not be ENOENT"
        );
    });
}

/// Same transient HEAD failure, but the lookup itself fetches a fresh
/// listing: the miss is authoritative — ENOENT, and negative-cached.
#[test]
fn slow_path_lookup_fresh_listing_wins_over_transient_head_failure() {
    let hub = MockHub::new();
    let (rt, vfs, model_ino) = ckpt_model_vfs(&hub);

    rt.block_on(async {
        hub.fail_next_head_with_status(429);
        let errno = vfs.lookup(model_ino, "_READY").await.unwrap_err();
        assert_eq!(
            errno,
            libc::ENOENT,
            "fresh listing is authoritative despite the HEAD failure"
        );

        // The authoritative miss is negative-cached: no further Hub probes.
        let listings = hub.list_tree_call_count();
        assert_eq!(vfs.lookup(model_ino, "_READY").await.unwrap_err(), libc::ENOENT);
        assert_eq!(hub.list_tree_call_count(), listings);
    });
}

/// Installing a commit hook on a channel that already reached a terminal
/// state must fulfill it on the spot: nothing else would ever fulfill it
/// (release fast-paths terminal channels) and a live pending_commits entry
/// would wedge every later open of the inode.
#[test]
fn install_commit_hook_on_terminal_channel_does_not_wedge_pending_commits() {
    let hub = MockHub::new();
    hub.add_file("ckpt.distcp", 100, Some("hash1"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let ino = vfs.lookup(ROOT_INODE, "ckpt.distcp").await.unwrap().ino;
        let fh = vfs.open(ino, true, true, Some(1)).await.unwrap();
        write_blocking(&vfs, ino, fh, 0, b"checkpoint bytes").await.unwrap();
        vfs.flush(ino, fh, Some(1)).await.unwrap();
        // streaming_channel_for() deliberately skips terminal channels;
        // fetch the (still open) handle's channel directly.
        let channel = match vfs.open_files.read().unwrap().get(&fh) {
            Some(OpenFile::Streaming { channel, .. }) => channel.clone(),
            _ => panic!("streaming handle still open"),
        };
        assert!(channel_is_terminal(&channel));

        // A late deferral (dup'd fd flush racing the commit) installs after
        // the winner fulfilled; the install must settle its own hook.
        vfs.defer_commit(ino, &channel);
        assert!(
            vfs.pending_commits.lock().unwrap().get(&ino).is_none(),
            "hook installed on a terminal channel must not linger in pending_commits"
        );
        vfs.await_pending_commit(ino).await.unwrap();
        vfs.release(fh).await.unwrap();
    });
}

/// A rename commits on the Hub (add the new paths, delete the old ones)
/// before it moves the entries locally. Live-follow can report the deletion
/// of an old path in between: it must not drop the entry the rename is about
/// to move, or the renamed directory loses its file (ENOENT on read).
#[test]
fn remote_delete_during_rename_keeps_the_moved_entries() {
    let hub = MockHub::new();
    hub.add_dir("src");
    hub.add_file("src/a.txt", 10, Some("ha"), None);
    hub.add_file("solo.txt", 10, Some("hs"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let src = vfs.lookup(ROOT_INODE, "src").await.unwrap();
        vfs.lookup(src.ino, "a.txt").await.unwrap();
        vfs.lookup(ROOT_INODE, "solo.txt").await.unwrap();

        let barrier = Arc::new(tokio::sync::Barrier::new(2));
        hub.set_batch_barrier(barrier.clone());
        for (old, new, old_file, new_file) in [
            ("src", "dst", "src/a.txt", "dst/a.txt"),
            ("solo.txt", "moved.txt", "solo.txt", "moved.txt"),
        ] {
            let renaming = {
                let vfs = vfs.clone();
                let (old, new) = (old.to_string(), new.to_string());
                tokio::spawn(async move { vfs.rename(ROOT_INODE, &old, ROOT_INODE, &new, false).await })
            };
            // Let the rename reach the Hub batch call, then deliver the
            // feed's deletion of the old path before the call returns.
            tokio::time::sleep(Duration::from_millis(50)).await;
            VirtualFs::apply_follow_changes(
                &[follow_change(old_file, FollowOp::Delete)],
                &vfs.inode_table,
                &vfs.negative_cache,
                &vfs.invalidator,
            );
            barrier.wait().await;
            renaming.await.unwrap().unwrap();

            let inodes = vfs.inode_table.read().unwrap();
            assert!(inodes.get_by_path(new_file).is_some(), "{new_file} lost by the rename");
            assert!(inodes.get_by_path(old_file).is_none());
        }
    });
}

/// Live-follow reports each commit of a file after the commit returns. When a
/// file is rewritten quickly, the report of an earlier commit can arrive after
/// a later one: it must not roll the file back to the earlier content.
#[test]
fn follow_echo_of_an_earlier_own_commit_is_ignored() {
    let hub = MockHub::new();
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        let (attr, fh) = vfs
            .create(ROOT_INODE, "counter.txt", 0o644, 1000, 1000, Some(42))
            .await
            .unwrap();
        let ino = attr.ino;
        let mut hashes = Vec::new();
        for (round, content) in [b"1", b"2", b"3"].into_iter().enumerate() {
            let fh = if round == 0 {
                fh
            } else {
                vfs.open(ino, true, true, Some(42)).await.unwrap()
            };
            write_blocking(&vfs, ino, fh, 0, content).await.unwrap();
            vfs.flush(ino, fh, Some(42)).await.unwrap();
            vfs.release(fh).await.unwrap();
            hashes.push(
                vfs.inode_table
                    .read()
                    .unwrap()
                    .get(ino)
                    .unwrap()
                    .xet_hash
                    .clone()
                    .unwrap(),
            );
        }
        assert_ne!(hashes[0], hashes[2]);
        let mut stale = follow_change("counter.txt", FollowOp::Update);
        stale.xet_hash = Some(hashes[0].clone());
        stale.size = Some(1);
        VirtualFs::apply_follow_changes(&[stale], &vfs.inode_table, &vfs.negative_cache, &vfs.invalidator);

        let inodes = vfs.inode_table.read().unwrap();
        let entry = inodes.get_by_path("counter.txt").unwrap();
        assert_eq!(
            entry.xet_hash.as_deref(),
            Some(hashes[2].as_str()),
            "rolled back to an earlier commit"
        );
    });
}

/// A listing taken while a rename is between its Hub commit and its local
/// move already holds the destination. It must not materialize it, or the
/// local move finds the destination taken (EEXIST with RENAME_NOREPLACE).
#[test]
fn listing_during_rename_does_not_take_the_destination() {
    let hub = MockHub::new();
    hub.add_file("a.txt", 10, Some("ha"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        vfs.lookup(ROOT_INODE, "a.txt").await.unwrap();
        let barrier = Arc::new(tokio::sync::Barrier::new(2));
        hub.set_batch_barrier(barrier.clone());
        let renaming = {
            let vfs = vfs.clone();
            tokio::spawn(async move { vfs.rename(ROOT_INODE, "a.txt", ROOT_INODE, "b.txt", true).await })
        };
        tokio::time::sleep(Duration::from_millis(50)).await;
        // The Hub holds the destination now; the root listing is re-read.
        hub.add_file("b.txt", 10, Some("ha"), None);
        vfs.inode_table.write().unwrap().invalidate_children(ROOT_INODE);
        vfs.readdir(ROOT_INODE).await.unwrap();
        assert!(
            !vfs.inode_table.read().unwrap().is_children_loaded(ROOT_INODE),
            "a listing that skipped a rename destination must stay stale"
        );
        barrier.wait().await;
        renaming.await.unwrap().unwrap();

        let inodes = vfs.inode_table.read().unwrap();
        assert!(inodes.get_by_path("b.txt").is_some());
    });
}

/// While a rename is between its Hub commit and its local move: a remote
/// update of the old path does not change the moved file, a listing does not
/// prune the destination it replaces, and the entries under a renamed
/// directory (also those without a xet hash, and subdirectories) stay.
#[test]
fn rename_in_flight_is_safe_from_updates_prunes_and_entries_without_hash() {
    let hub = MockHub::new();
    hub.add_file("a.txt", 10, Some("ha"), None);
    hub.add_file("b.txt", 20, Some("hb"), None);
    hub.add_dir("src");
    hub.add_dir("src/sub");
    hub.add_file("src/sub/nohash.txt", 5, None, Some("oid1"));
    // A file with a hash, so that the directory rename commits on the Hub.
    hub.add_file("src/sub/h.txt", 5, Some("hh"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_simple(&hub, &xet);

    rt.block_on(async {
        vfs.readdir(ROOT_INODE).await.unwrap();
        let src = vfs.lookup(ROOT_INODE, "src").await.unwrap();
        let sub = vfs.lookup(src.ino, "sub").await.unwrap();
        vfs.lookup(sub.ino, "nohash.txt").await.unwrap();
        vfs.lookup(sub.ino, "h.txt").await.unwrap();
        let barrier = Arc::new(tokio::sync::Barrier::new(2));
        hub.set_batch_barrier(barrier.clone());

        // a.txt replaces b.txt.
        let renaming = {
            let vfs = vfs.clone();
            tokio::spawn(async move { vfs.rename(ROOT_INODE, "a.txt", ROOT_INODE, "b.txt", false).await })
        };
        tokio::time::sleep(Duration::from_millis(50)).await;
        let mut update = follow_change("a.txt", FollowOp::Update);
        update.xet_hash = Some("stale".to_string());
        VirtualFs::apply_follow_changes(&[update], &vfs.inode_table, &vfs.negative_cache, &vfs.invalidator);
        barrier.wait().await;
        renaming.await.unwrap().unwrap();
        {
            let inodes = vfs.inode_table.read().unwrap();
            let b = inodes.get_by_path("b.txt").expect("b.txt lost");
            assert_eq!(
                b.xet_hash.as_deref(),
                Some("ha"),
                "remote update applied to the moved file"
            );
        }

        // c.txt replaces d.txt, but the Hub call fails: a listing taken
        // meanwhile skips the destination, and must not prune the d.txt the
        // Hub still holds.
        hub.add_file("c.txt", 10, Some("hc"), None);
        hub.add_file("d.txt", 20, Some("hd"), None);
        vfs.inode_table.write().unwrap().invalidate_children(ROOT_INODE);
        vfs.readdir(ROOT_INODE).await.unwrap();
        hub.fail_next_batch(1);
        let renaming = {
            let vfs = vfs.clone();
            tokio::spawn(async move { vfs.rename(ROOT_INODE, "c.txt", ROOT_INODE, "d.txt", false).await })
        };
        tokio::time::sleep(Duration::from_millis(50)).await;
        vfs.inode_table.write().unwrap().invalidate_children(ROOT_INODE);
        vfs.readdir(ROOT_INODE).await.unwrap();
        barrier.wait().await;
        assert!(renaming.await.unwrap().is_err());
        {
            let inodes = vfs.inode_table.read().unwrap();
            let d = inodes
                .get_by_path("d.txt")
                .expect("d.txt pruned during the failed rename");
            assert_eq!(d.xet_hash.as_deref(), Some("hd"));
            assert!(inodes.get_by_path("c.txt").is_some());
        }

        // A directory with a subdirectory and a file without a xet hash.
        let renaming = {
            let vfs = vfs.clone();
            tokio::spawn(async move { vfs.rename(ROOT_INODE, "src", ROOT_INODE, "dst", false).await })
        };
        tokio::time::sleep(Duration::from_millis(50)).await;
        hub.remove_file("src/sub/nohash.txt");
        vfs.inode_table.write().unwrap().invalidate_children(sub.ino);
        vfs.readdir(sub.ino).await.unwrap();
        barrier.wait().await;
        renaming.await.unwrap().unwrap();
        let inodes = vfs.inode_table.read().unwrap();
        assert!(inodes.get_by_path("dst/sub").is_some(), "subdirectory lost");
        assert!(
            inodes.get_by_path("dst/sub/nohash.txt").is_some(),
            "file without hash lost"
        );
    });
}

/// The background loop retries a failed delete on its own timer, without a new
/// unlink to wake it — otherwise a rejected `rm` would only land on the next
/// unrelated delete or at shutdown. (Advanced mode: streaming unlink is
/// synchronous.)
#[test]
fn delete_batcher_retries_on_its_timer() {
    let hub = MockHub::new();
    hub.add_file("retry.txt", 10, Some("hash1"), None);
    let xet = MockXet::new();
    let (rt, vfs) = vfs_advanced(&hub, &xet);

    rt.block_on(async {
        vfs.lookup(ROOT_INODE, "retry.txt").await.unwrap();

        let q = vfs.flush_manager.as_ref().unwrap().delete_queue_handle();
        // Fail every batch call, unlink, and confirm the delete stays queued.
        hub.fail_next_batch(1000);
        vfs.unlink(ROOT_INODE, "retry.txt").await.unwrap();
        tokio::time::sleep(Duration::from_millis(700)).await;
        assert!(
            !q.queued_paths_empty_for_test() || q.is_pending_delete("retry.txt"),
            "a rejected delete must stay queued for retry"
        );

        // Let the next retry timer tick succeed, without enqueueing anything
        // new: the queued delete must land on its own.
        hub.allow_batches();
        let mut landed = false;
        for _ in 0..40 {
            tokio::time::sleep(Duration::from_millis(250)).await;
            if q.queued_paths_empty_for_test() && !q.is_pending_delete("retry.txt") {
                landed = true;
                break;
            }
        }
        assert!(landed, "timer retry never flushed the queued delete");
    });
}
