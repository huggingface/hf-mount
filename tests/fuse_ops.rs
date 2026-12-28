mod common;

/// Test default (simple/streaming) write mode: append-only, synchronous close.
#[tokio::test]
async fn test_fuse_simple_writes() {
    let test_content = common::test_content();
    let remote_file = format!("test_{}.txt", std::process::id());
    let guard = match common::setup_bucket_with_file("fuse-simple", &remote_file, test_content.as_bytes()).await {
        Some(g) => g,
        None => return,
    };

    let mount_point = format!("/tmp/hf-mount-fuse-simple-{}", std::process::id());
    let cache_dir = format!("/tmp/hf-mount-fuse-simple-cache-{}", std::process::id());

    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let child = common::mount_bucket(&guard.bucket_id, &mount_point, &cache_dir, &[]);
        let r = common::fs_tests::run_read_tests(&mount_point, &remote_file, &test_content)
            .and_then(|_| common::fs_tests::run_simple_write_tests(&mount_point, &remote_file));
        common::unmount(&mount_point, child, 30);
        r
    }));

    let hub_check =
        common::fs_tests::verify_simple_hub_state(&guard.hub, &remote_file, test_content.len() as u64).await;

    std::fs::remove_dir_all(&mount_point).ok();
    std::fs::remove_dir_all(&cache_dir).ok();

    match result {
        Ok(Ok(())) => {}
        Ok(Err(e)) => panic!("FUSE simple write test failed: {}", e),
        Err(e) => std::panic::resume_unwind(e),
    }
    if let Err(e) = hub_check {
        panic!("Hub state check failed: {}", e);
    }
}

/// Test --advanced-writes mode: staging files, async flush, truncate, overwrite.
#[tokio::test]
async fn test_fuse_advanced_writes() {
    let test_content = common::test_content();
    let remote_file = format!("test_{}.txt", std::process::id());
    let guard = match common::setup_bucket_with_file("fuse-adv", &remote_file, test_content.as_bytes()).await {
        Some(g) => g,
        None => return,
    };

    let mount_point = format!("/tmp/hf-mount-fuse-adv-{}", std::process::id());
    let cache_dir = format!("/tmp/hf-mount-fuse-adv-cache-{}", std::process::id());

    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let child = common::mount_bucket(&guard.bucket_id, &mount_point, &cache_dir, &["--advanced-writes"]);
        let r = common::fs_tests::run_read_tests(&mount_point, &remote_file, &test_content)
            .and_then(|_| common::fs_tests::run_write_tests(&mount_point, &remote_file, &test_content));
        common::unmount(&mount_point, child, 30);
        r
    }));

    let trunc_size = test_content.find("BBBB_MIDDLE_BBBB").unwrap() as u64;
    let hub_check = common::fs_tests::verify_hub_state(&guard.hub, &remote_file, trunc_size).await;

    std::fs::remove_dir_all(&mount_point).ok();
    std::fs::remove_dir_all(&cache_dir).ok();

    match result {
        Ok(Ok(())) => {}
        Ok(Err(e)) => panic!("FUSE advanced write test failed: {}", e),
        Err(e) => std::panic::resume_unwind(e),
    }
    if let Err(e) = hub_check {
        panic!("Hub state check failed: {}", e);
    }
}

/// Read a file under a large subdir without any prior `readdir`: the VFS
/// slow path should resolve the file via HEAD alone, without materializing
/// the sibling inodes. A successful content match proves the HEAD path
/// wires up correctly end-to-end.
#[tokio::test]
async fn test_fuse_point_lookup_skips_list_tree() {
    let guard = match common::setup_bucket("fuse-point-lookup").await {
        Some(g) => g,
        None => return,
    };
    let (target_rel, target_content) = common::seed_big_dir_with_target(&guard.hub, "fuse-pl").await;

    let mount_point = format!("/tmp/hf-mount-pl-mnt-{}", std::process::id());
    let cache_dir = format!("/tmp/hf-mount-pl-cache-{}", std::process::id());

    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let child = common::mount_bucket(&guard.bucket_id, &mount_point, &cache_dir, &["--read-only"]);
        let op = common::fs_tests::assert_point_read(&mount_point, &target_rel, target_content);
        common::unmount(&mount_point, child, 30);
        op
    }));

    std::fs::remove_dir_all(&mount_point).ok();
    std::fs::remove_dir_all(&cache_dir).ok();

    match result {
        Ok(Ok(())) => {}
        Ok(Err(e)) => panic!("point lookup test failed: {}", e),
        Err(e) => std::panic::resume_unwind(e),
    }
}

/// Read a file via a cold deep path — every intermediate directory must
/// resolve correctly through the HEAD-then-list-tree fallback chain.
#[tokio::test]
async fn test_fuse_deep_cold_read() {
    let guard = match common::setup_bucket("fuse-deep-read").await {
        Some(g) => g,
        None => return,
    };
    let (deep_rel, payload) = common::seed_deep_tree(&guard.hub, "fuse-dr").await;

    let mount_point = format!("/tmp/hf-mount-dr-mnt-{}", std::process::id());
    let cache_dir = format!("/tmp/hf-mount-dr-cache-{}", std::process::id());

    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let child = common::mount_bucket(&guard.bucket_id, &mount_point, &cache_dir, &["--read-only"]);
        let op = common::fs_tests::assert_deep_read_and_intermediate_readdir(&mount_point, &deep_rel, payload);
        common::unmount(&mount_point, child, 30);
        op
    }));

    std::fs::remove_dir_all(&mount_point).ok();
    std::fs::remove_dir_all(&cache_dir).ok();

    match result {
        Ok(Ok(())) => {}
        Ok(Err(e)) => panic!("deep cold read test failed: {}", e),
        Err(e) => std::panic::resume_unwind(e),
    }
}

/// Parallel page faults on one memory-mapped remote file (how transformers
/// and torch load checkpoints) are served concurrently and correctly, even
/// with few FUSE worker threads.
#[tokio::test]
async fn test_fuse_parallel_mmap_read() {
    let mut content = vec![0u8; 48 << 20];
    common::PseudoRandomBytes::new(0).fill(&mut content);
    let guard = match common::setup_bucket_with_file("fuse-mmap-read", "model.bin", &content).await {
        Some(g) => g,
        None => return,
    };

    let mount_point = format!("/tmp/hf-mount-mmap-mnt-{}", std::process::id());
    let cache_dir = format!("/tmp/hf-mount-mmap-cache-{}", std::process::id());

    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let child = common::mount_bucket(
            &guard.bucket_id,
            &mount_point,
            &cache_dir,
            &["--read-only", "--max-threads", "4", "--no-disk-cache"],
        );
        let op = common::fs_tests::assert_parallel_mmap_read(&mount_point, "model.bin", &content, 16);
        common::unmount(&mount_point, child, 30);
        op
    }));

    std::fs::remove_dir_all(&mount_point).ok();
    std::fs::remove_dir_all(&cache_dir).ok();

    match result {
        Ok(Ok(())) => {}
        Ok(Err(e)) => panic!("parallel mmap read test failed: {}", e),
        Err(e) => std::panic::resume_unwind(e),
    }
}

/// Test HEAD revalidation: remote file changes are detected via lookup() HEAD
/// A directory uploaded remotely after the parent's listing was cached
/// (poll disabled, so no background refresh) must still be discoverable
/// via a path lookup. Exercises the FastResult::Miss → list_tree probe
/// path against a real bucket.
#[tokio::test]
async fn test_fuse_remote_dir_appears_after_listing() {
    let guard = match common::setup_bucket_with_file("fuse-new-dir", "initial.txt", b"initial content").await {
        Some(g) => g,
        None => return,
    };

    let mount_point = format!("/tmp/hf-mount-fuse-new-dir-{}", std::process::id());
    let cache_dir = format!("/tmp/hf-mount-fuse-new-dir-cache-{}", std::process::id());

    let child = common::mount_bucket(&guard.bucket_id, &mount_point, &cache_dir, &["--read-only"]);

    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        // Cache the root listing (and prove the initial file is visible).
        let entries: Vec<String> = std::fs::read_dir(&mount_point)?
            .filter_map(|e| e.ok())
            .map(|e| e.file_name().to_string_lossy().to_string())
            .collect();
        assert!(entries.contains(&"initial.txt".to_string()));
        assert!(!entries.contains(&"newdir".to_string()));
        Ok::<_, std::io::Error>(())
    }));

    if let Ok(Err(e)) = &result {
        common::unmount(&mount_point, child, 30);
        panic!("initial readdir failed: {}", e);
    }

    // Add a directory remotely (a file under a previously-absent prefix).
    let write_config = common::build_write_config(&guard.hub).await;
    let tmp_dir = std::env::temp_dir().join(format!("hf-mount-newdir-stage-{}", std::process::id()));
    std::fs::create_dir_all(&tmp_dir).ok();
    let staging = tmp_dir.join("payload.txt");
    std::fs::write(&staging, b"new content").unwrap();
    let info = common::upload_file(write_config, &staging).await;
    guard
        .hub
        .batch_operations(&[hf_mount::hub_api::BatchOp::AddFile {
            path: "newdir/payload.txt".to_string(),
            xet_hash: info.hash().to_string(),
            mtime: 0,
            mtime_nanos: 0,
            content_type: None,
            mode: None,
            if_match: None,
            if_none_match: None,
        }])
        .await
        .expect("batch add failed");
    std::fs::remove_dir_all(&tmp_dir).ok();

    let probe = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        // `ls newdir/` triggers lookup(parent=root, name="newdir"). The Miss
        // arm probes via list_tree, finds entries, and inserts the dir.
        let listed: Vec<String> = std::fs::read_dir(format!("{}/newdir", mount_point))?
            .filter_map(|e| e.ok())
            .map(|e| e.file_name().to_string_lossy().to_string())
            .collect();
        assert_eq!(listed, vec!["payload.txt".to_string()]);
        let content = std::fs::read_to_string(format!("{}/newdir/payload.txt", mount_point))?;
        assert_eq!(content, "new content");
        Ok::<_, std::io::Error>(())
    }));

    common::unmount(&mount_point, child, 30);
    std::fs::remove_dir_all(&mount_point).ok();
    std::fs::remove_dir_all(&cache_dir).ok();

    match probe {
        Ok(Ok(())) => {}
        Ok(Err(e)) => panic!("post-add probe failed: {}", e),
        Err(e) => std::panic::resume_unwind(e),
    }
}

/// and the kernel page cache is invalidated so re-reads return fresh content.
#[tokio::test]
async fn test_fuse_revalidation() {
    let test_content = common::test_content();
    let remote_file = format!("test_{}.txt", std::process::id());
    let guard = match common::setup_bucket_with_file("fuse-reval", &remote_file, test_content.as_bytes()).await {
        Some(g) => g,
        None => return,
    };

    let mount_point = format!("/tmp/hf-mount-fuse-reval-{}", std::process::id());
    let cache_dir = format!("/tmp/hf-mount-fuse-reval-cache-{}", std::process::id());

    let child = common::mount_bucket(
        &guard.bucket_id,
        &mount_point,
        &cache_dir,
        &["--metadata-ttl-ms", "100"],
    );

    let result = common::fs_tests::run_revalidation_test(
        &mount_point,
        &remote_file,
        &test_content,
        &guard.hub,
        100, // metadata_ttl_ms
    )
    .await;

    common::unmount(&mount_point, child, 30);
    std::fs::remove_dir_all(&mount_point).ok();
    std::fs::remove_dir_all(&cache_dir).ok();

    if let Err(e) = result {
        panic!("FUSE revalidation test failed: {}", e);
    }
}

/// Many cold sequential readers at once, more readers than FUSE worker
/// threads, each file read in many fetches under the shared read-ahead
/// budget. Regression test for #234: readers must not starve each other for
/// download buffer, and no read may time out or fail.
#[tokio::test]
async fn test_fuse_parallel_cold_reads() {
    const FILE_COUNT: usize = 24;
    const CHUNK: usize = 1 << 20;
    const FILE_SIZE: usize = 64 * CHUNK;

    let guard = match common::setup_bucket("fuse-par-read").await {
        Some(g) => g,
        None => return,
    };
    let rel_paths = common::seed_parallel_read_files(&guard.hub, "fuse-pr", FILE_COUNT, FILE_SIZE).await;

    let mount_point = format!("/tmp/hf-mount-pr-mnt-{}", std::process::id());
    let cache_dir = format!("/tmp/hf-mount-pr-cache-{}", std::process::id());
    let log_path = format!("/tmp/hf-mount-pr-log-{}.txt", std::process::id());

    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let child = common::mount_bucket_logged(
            &guard.bucket_id,
            &mount_point,
            &cache_dir,
            // Few workers and a short fetch timeout so a wedge shows up as
            // EIO within seconds instead of minutes.
            &["--read-only", "--max-threads", "4", "--read-fetch-timeout-ms", "5000"],
            &log_path,
        );

        let started = std::time::Instant::now();
        let readers: Vec<_> = rel_paths
            .iter()
            .enumerate()
            .map(|(i, rel)| {
                let path = format!("{}/{}", mount_point, rel);
                std::thread::spawn(move || -> Result<(), String> {
                    use std::io::Read;
                    let mut file = std::fs::File::open(&path).map_err(|e| format!("{path}: open: {e}"))?;
                    let mut expected_gen = common::PseudoRandomBytes::new(i as u64);
                    let mut got = vec![0u8; CHUNK];
                    let mut expected = vec![0u8; CHUNK];
                    for chunk in 0..FILE_SIZE / CHUNK {
                        file.read_exact(&mut got)
                            .map_err(|e| format!("{path}: read at {}: {e}", chunk * CHUNK))?;
                        expected_gen.fill(&mut expected);
                        if got != expected {
                            return Err(format!("{path}: content mismatch at {}", chunk * CHUNK));
                        }
                    }
                    if file.read(&mut got).map_err(|e| format!("{path}: read at eof: {e}"))? != 0 {
                        return Err(format!("{path}: longer than {FILE_SIZE}"));
                    }
                    Ok(())
                })
            })
            .collect();

        let mut errors = Vec::new();
        for reader in readers {
            match reader.join() {
                Ok(Ok(())) => {}
                Ok(Err(e)) => errors.push(e),
                Err(_) => errors.push("reader thread panicked".to_string()),
            }
        }
        eprintln!(
            "{} readers x {} MiB done in {:?}",
            FILE_COUNT,
            FILE_SIZE / CHUNK,
            started.elapsed()
        );

        common::unmount(&mount_point, child, 30);

        // A single timeout is retried and would otherwise be invisible.
        let log_text = std::fs::read_to_string(&log_path).unwrap_or_default();
        let timeouts = log_text.matches("reader: no data for").count();
        if !errors.is_empty() || timeouts > 0 {
            let log_tail: Vec<&str> = log_text.lines().rev().take(20).collect();
            return Err(format!(
                "{} read errors, {} stream timeouts\nerrors: {:#?}\ndaemon log tail:\n{}",
                errors.len(),
                timeouts,
                errors,
                log_tail.into_iter().rev().collect::<Vec<_>>().join("\n"),
            ));
        }
        Ok(())
    }));

    std::fs::remove_dir_all(&mount_point).ok();
    std::fs::remove_dir_all(&cache_dir).ok();
    std::fs::remove_file(&log_path).ok();

    match result {
        Ok(Ok(())) => {}
        Ok(Err(e)) => panic!("parallel cold read test failed: {}", e),
        Err(e) => std::panic::resume_unwind(e),
    }
}

/// Regression test for #222: an open, never-closed file is published by the
/// periodic flush.
#[tokio::test]
async fn test_fuse_periodic_flush_publishes_open_file() {
    let guard = match common::setup_bucket("fuse-periodic-flush").await {
        Some(g) => g,
        None => return,
    };

    let mount_point = format!("/tmp/hf-mount-pf-mnt-{}", std::process::id());
    let cache_dir = format!("/tmp/hf-mount-pf-cache-{}", std::process::id());

    let child = common::mount_bucket(
        &guard.bucket_id,
        &mount_point,
        &cache_dir,
        &["--advanced-writes", "--flush-interval-ms", "1000"],
    );
    let result = common::fs_tests::run_periodic_flush_tests(&mount_point, &guard.hub).await;
    common::unmount(&mount_point, child, 30);
    std::fs::remove_dir_all(&mount_point).ok();
    std::fs::remove_dir_all(&cache_dir).ok();

    if let Err(e) = result {
        panic!("periodic flush test failed: {e}");
    }
}

/// Modes and mtimes (to the nanosecond) set through one mount are stored on
/// the Hub and come back on the next mount, in either write mode.
#[tokio::test]
async fn test_fuse_metadata_survives_remount() {
    use std::collections::HashMap;
    use std::os::unix::fs::PermissionsExt;
    use std::time::{Duration, SystemTime, UNIX_EPOCH};

    let guard = match common::setup_bucket("fuse-metadata").await {
        Some(g) => g,
        None => return,
    };
    let mount_point = format!("/tmp/hf-mount-meta-mnt-{}", std::process::id());
    let cache_dir = format!("/tmp/hf-mount-meta-cache-{}", std::process::id());
    let t1 = UNIX_EPOCH + Duration::new(1_700_000_000, 123_456_789);
    let t2 = UNIX_EPOCH + Duration::new(1_710_000_000, 987_654_321);

    let run = |extra_args: &[&str], phase: &dyn Fn(&str)| {
        std::fs::remove_dir_all(&cache_dir).ok();
        let child = common::mount_bucket(&guard.bucket_id, &mount_point, &cache_dir, extra_args);
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| phase(&mount_point)));
        common::unmount(&mount_point, child, 30);
        if let Err(e) = result {
            std::panic::resume_unwind(e);
        }
    };
    let set_mtime = |path: &str, t: SystemTime| std::fs::File::open(path).unwrap().set_modified(t).unwrap();
    let perm = |path: &str| std::fs::metadata(path).unwrap().permissions().mode() & 0o7777;
    let mtime = |path: &str| std::fs::metadata(path).unwrap().modified().unwrap();
    let hub_state = || async {
        let entries = common::fs_tests::list_tree_all(&guard.hub).await.unwrap();
        entries
            .into_iter()
            .filter(|e| e.entry_type == "file")
            .map(|e| (e.path.clone(), (e.mode, e.stored_mtime())))
            .collect::<HashMap<_, _>>()
    };

    run(&["--advanced-writes"], &|mp| {
        std::fs::write(format!("{mp}/run.sh"), b"#!/bin/sh\necho hi\n").unwrap();
        std::fs::set_permissions(format!("{mp}/run.sh"), std::fs::Permissions::from_mode(0o755)).unwrap();
        std::fs::write(format!("{mp}/data.txt"), b"data").unwrap();
        set_mtime(&format!("{mp}/data.txt"), t1);
        std::fs::create_dir(format!("{mp}/d")).unwrap();
        std::fs::write(format!("{mp}/d/f.txt"), b"inside").unwrap();
        std::fs::set_permissions(format!("{mp}/d/f.txt"), std::fs::Permissions::from_mode(0o700)).unwrap();
        std::fs::rename(format!("{mp}/d"), format!("{mp}/e")).unwrap();
    });
    let hub = hub_state().await;
    assert_eq!(hub["run.sh"].0, Some(0o100755), "{hub:?}");
    assert_eq!(hub["data.txt"].1, Some(t1), "{hub:?}");
    assert_eq!(hub["e/f.txt"].0, Some(0o100700), "{hub:?}");
    assert!(!hub.keys().any(|p| p.starts_with("d/")), "{hub:?}");

    run(&[], &|mp| {
        assert_eq!(perm(&format!("{mp}/run.sh")), 0o755);
        assert_eq!(mtime(&format!("{mp}/data.txt")), t1);
        assert_eq!(perm(&format!("{mp}/e/f.txt")), 0o700);

        std::fs::set_permissions(format!("{mp}/data.txt"), std::fs::Permissions::from_mode(0o600)).unwrap();
        set_mtime(&format!("{mp}/run.sh"), t2);
    });
    let hub = hub_state().await;
    assert_eq!(hub["data.txt"], (Some(0o100600), Some(t1)), "{hub:?}");
    assert_eq!(hub["run.sh"], (Some(0o100755), Some(t2)), "{hub:?}");

    run(&["--advanced-writes"], &|mp| {
        assert_eq!(perm(&format!("{mp}/data.txt")), 0o600);
        assert_eq!(mtime(&format!("{mp}/run.sh")), t2);

        // Standalone chmod & utimens on clean files in --advanced-writes mode
        // must also persist via batched UpdateMetadata on unmount.
        std::fs::set_permissions(format!("{mp}/data.txt"), std::fs::Permissions::from_mode(0o640)).unwrap();
        set_mtime(&format!("{mp}/e/f.txt"), t2);
    });
    let hub = hub_state().await;
    assert_eq!(hub["data.txt"], (Some(0o100640), Some(t1)), "{hub:?}");
    assert_eq!(hub["e/f.txt"], (Some(0o100700), Some(t2)), "{hub:?}");

    std::fs::remove_dir_all(&mount_point).ok();
    std::fs::remove_dir_all(&cache_dir).ok();
}
