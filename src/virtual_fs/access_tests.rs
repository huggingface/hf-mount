//! Losing access to a bucket must never read as "the file was deleted".
//!
//! These tests run the VFS on the real `HubApiClient`, against an HTTP server
//! that answers like the Hub: the distinction lives in the response headers,
//! which `MockHub` does not model.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt};

use super::inode::ROOT_INODE;
use super::*;
use crate::hub_api::HubApiClient;
use crate::test_mocks::{MockXet, TestOpts, make_test_vfs};

const ORIGINAL: &[u8] = b"original content\n";
const ADDED: &[u8] = b"added\n";

#[derive(Clone, Copy, Debug, PartialEq)]
enum Access {
    Full,
    /// Every route answers with this status, and `RepoNotFound` on a 404.
    Refused(u16),
    /// Only HEAD is refused: access comes back before the next request.
    HeadRefused(u16),
    /// Gated bucket: files and saves are refused, listings hide the hashes.
    MetadataOnly,
    /// The bucket moved: every route redirects to its new name.
    Renamed,
}

struct HubState {
    access: Access,
    /// Path to (xet hash, size).
    files: BTreeMap<String, (String, u64)>,
}

struct FakeHub {
    endpoint: String,
    state: Arc<Mutex<HubState>>,
    xet: Arc<MockXet>,
}

impl FakeHub {
    fn start(rt: &tokio::runtime::Runtime) -> Self {
        let listener = rt.block_on(tokio::net::TcpListener::bind("127.0.0.1:0")).unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let state = Arc::new(Mutex::new(HubState {
            access: Access::Full,
            files: BTreeMap::new(),
        }));
        let xet = MockXet::new();
        let (server_state, server_xet) = (state.clone(), xet.clone());
        rt.spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let mut stream = tokio::io::BufReader::new(stream);
                let mut request = String::new();
                stream.read_line(&mut request).await.unwrap();
                let mut length = 0;
                loop {
                    let mut header = String::new();
                    stream.read_line(&mut header).await.unwrap();
                    let header = header.trim().to_ascii_lowercase();
                    if header.is_empty() {
                        break;
                    }
                    if let Some(value) = header.strip_prefix("content-length:") {
                        length = value.trim().parse().unwrap();
                    }
                }
                let mut body = vec![0u8; length];
                stream.read_exact(&mut body).await.unwrap();
                let mut parts = request.split_whitespace();
                let (method, target) = (parts.next().unwrap(), parts.next().unwrap());
                let (status, headers, body) = respond(&server_state, &server_xet, method, target, &body);
                let length = body.len();
                let head = format!("HTTP/1.1 {status} Test\r\n{headers}content-length: {length}\r\n");
                let sent = if method == "HEAD" { "" } else { body.as_str() };
                let response = format!("{head}connection: close\r\n\r\n{sent}");
                stream.write_all(response.as_bytes()).await.ok();
                stream.shutdown().await.ok();
            }
        });
        Self { endpoint, state, xet }
    }

    fn set_access(&self, access: Access) {
        self.state.lock().unwrap().access = access;
    }

    fn add_file(&self, path: &str, content: &[u8]) {
        let hash = format!("hash-of-{path}");
        self.xet.add_file(&hash, content);
        let file = (hash, content.len() as u64);
        self.state.lock().unwrap().files.insert(path.to_string(), file);
    }

    fn remove_file(&self, path: &str) {
        self.state.lock().unwrap().files.remove(path);
    }

    /// What a download from the Hub returns.
    fn content(&self, path: &str) -> Option<Vec<u8>> {
        let hash = self.state.lock().unwrap().files.get(path)?.0.clone();
        // Streamed uploads are not stored by `MockXet`: any marker will do.
        Some(self.xet.content(&hash).map_or(b"<streamed>".to_vec(), |c| c.to_vec()))
    }

    fn mount(&self, rt: &tokio::runtime::Runtime, opts: TestOpts) -> Arc<VirtualFs> {
        let client = HubApiClient::new(&self.endpoint, None, "user/old", "test");
        make_test_vfs(client, self.xet.clone(), opts, rt)
    }
}

/// Status, extra headers and body of the Hub's answer.
fn respond(state: &Mutex<HubState>, xet: &MockXet, method: &str, target: &str, body: &[u8]) -> (u16, String, String) {
    let refuse = |status: u16| {
        let code = if status == 404 {
            "x-error-code: RepoNotFound\r\n"
        } else {
            ""
        };
        (status, code.to_string(), r#"{"error":"refused"}"#.to_string())
    };
    let mut state = state.lock().unwrap();
    let is_head = method == "HEAD";
    let is_tree = target.contains("/tree");
    match state.access {
        Access::Refused(status) => return refuse(status),
        Access::HeadRefused(status) if is_head => return refuse(status),
        Access::MetadataOnly if !is_tree => return refuse(403),
        Access::Renamed if target.contains("user/old") => {
            let location = target.replace("user/old", "user/new");
            return (307, format!("location: {location}\r\n"), "redirecting".to_string());
        }
        _ => {}
    }
    let path = target.split('?').next().unwrap();
    if is_head {
        let path = path.split_once("/resolve/").unwrap().1;
        return match state.files.get(path) {
            Some((hash, size)) => {
                let headers = format!("x-xet-hash: {hash}\r\nx-linked-size: {size}\r\nlocation: /cdn\r\n");
                (302, headers, String::new())
            }
            None => (
                404,
                "x-error-code: EntryNotFound\r\n".to_string(),
                "missing".to_string(),
            ),
        };
    }
    if is_tree {
        let prefix = path.split_once("/tree").unwrap().1.trim_start_matches('/');
        let mut entries = BTreeMap::new();
        for (path, (hash, size)) in &state.files {
            let Some(rest) = path.strip_prefix(prefix).map(|rest| rest.trim_start_matches('/')) else {
                continue;
            };
            let Some((dir, _)) = rest.split_once('/') else {
                let mut entry = serde_json::json!({ "type": "file", "path": path, "size": size });
                if state.access != Access::MetadataOnly {
                    entry["xetHash"] = hash.as_str().into();
                }
                entries.insert(path.clone(), entry);
                continue;
            };
            let dir = if prefix.is_empty() {
                dir.to_string()
            } else {
                format!("{prefix}/{dir}")
            };
            let entry = serde_json::json!({ "type": "directory", "path": dir });
            entries.insert(dir, entry);
        }
        let entries: Vec<_> = entries.into_values().collect();
        return (200, String::new(), serde_json::to_string(&entries).unwrap());
    }
    if method == "POST" {
        for line in std::str::from_utf8(body).unwrap().lines() {
            let op: serde_json::Value = serde_json::from_str(line).unwrap();
            let path = op["path"].as_str().unwrap().to_string();
            match op["xetHash"].as_str() {
                Some(hash) => {
                    let size = xet.content(hash).map_or(0, |c| c.len() as u64);
                    state.files.insert(path, (hash.to_string(), size));
                }
                None => {
                    state.files.remove(&path);
                }
            }
        }
        return (200, String::new(), r#"{"success":true,"failed":[]}"#.to_string());
    }
    (
        200,
        String::new(),
        r#"{"updatedAt":"2026-01-01T00:00:00.000Z"}"#.to_string(),
    )
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap()
}

fn opts(advanced_writes: bool) -> TestOpts {
    TestOpts {
        advanced_writes,
        ..Default::default()
    }
}

/// `echo added >> name`, as the kernel runs it: a create only follows ENOENT.
async fn append(vfs: &Arc<VirtualFs>, parent: u64, name: &str) -> VirtualFsResult<()> {
    let (ino, fh, offset) = match vfs.lookup(parent, name).await {
        Ok(attr) => (attr.ino, vfs.open(attr.ino, true, false, Some(1)).await?, attr.size),
        Err(libc::ENOENT) => {
            let (attr, fh) = vfs.create(parent, name, 0o644, 1000, 1000, Some(1)).await?;
            (attr.ino, fh, 0)
        }
        Err(errno) => return Err(errno),
    };
    let writer = vfs.clone();
    tokio::task::spawn_blocking(move || writer.write(ino, fh, offset, ADDED))
        .await
        .unwrap()?;
    let flushed = vfs.flush(ino, fh, Some(1)).await;
    vfs.release(fh).await?;
    flushed
}

const REFUSALS: [Access; 3] = [Access::Refused(404), Access::Refused(401), Access::Refused(403)];

/// The reported loss: access goes away, `>>` on a file the mount knows, access
/// comes back. The Hub ends with the whole file, with or without the addition.
#[test]
fn append_to_a_known_file_while_access_is_lost() {
    for advanced in [true, false] {
        for refusal in REFUSALS {
            let rt = runtime();
            let hub = FakeHub::start(&rt);
            hub.add_file("log.txt", ORIGINAL);
            let vfs = hub.mount(&rt, opts(advanced));
            rt.block_on(async {
                let ino = vfs.lookup(ROOT_INODE, "log.txt").await.unwrap().ino;
                hub.set_access(refusal);
                let appended = append(&vfs, ROOT_INODE, "log.txt").await;
                if !advanced {
                    assert_eq!(appended, Err(libc::EPERM), "streaming writes cannot append");
                }
                let kept = vfs
                    .lookup(ROOT_INODE, "log.txt")
                    .await
                    .expect("the mount keeps the file");
                assert_eq!(kept.ino, ino);
                hub.set_access(Access::Full);
            });
            vfs.shutdown();
            let expected = if advanced {
                [ORIGINAL, ADDED].concat()
            } else {
                ORIGINAL.to_vec()
            };
            assert_eq!(
                hub.content("log.txt"),
                Some(expected),
                "advanced={advanced} {refusal:?}"
            );
        }
    }
}

/// Same with a file the mount has never seen: `No such file` would turn `>>`
/// into a create, which replaces the file.
#[test]
fn append_to_an_unseen_file_while_access_is_lost() {
    let head_only = [
        Access::HeadRefused(404),
        Access::HeadRefused(401),
        Access::HeadRefused(403),
    ];
    for advanced in [true, false] {
        for refusal in REFUSALS.into_iter().chain(head_only) {
            let rt = runtime();
            let hub = FakeHub::start(&rt);
            hub.add_file("dir/known.txt", b"known");
            let vfs = hub.mount(&rt, opts(advanced));
            rt.block_on(async {
                let dir = vfs.lookup(ROOT_INODE, "dir").await.unwrap().ino;
                vfs.readdir(dir).await.unwrap();
                hub.add_file("dir/new.txt", ORIGINAL);
                hub.set_access(refusal);
                let errno = vfs.lookup(dir, "new.txt").await.unwrap_err();
                assert_ne!(errno, libc::ENOENT, "advanced={advanced} {refusal:?}");
                assert!(!vfs.negative_cache_check("dir/new.txt"));
                assert!(append(&vfs, dir, "new.txt").await.is_err());
                hub.set_access(Access::Full);
                let attr = vfs.lookup(dir, "new.txt").await.expect("visible once access is back");
                assert_eq!(attr.size, ORIGINAL.len() as u64);
            });
            vfs.shutdown();
            assert_eq!(hub.content("dir/new.txt"), Some(ORIGINAL.to_vec()));
        }
    }
}

/// A real deletion still removes the file, and a missing name is still a
/// cached `No such file`.
#[test]
fn deletion_and_missing_names_are_still_detected() {
    let rt = runtime();
    let hub = FakeHub::start(&rt);
    hub.add_file("log.txt", ORIGINAL);
    let vfs = hub.mount(&rt, opts(true));
    rt.block_on(async {
        let ino = vfs.lookup(ROOT_INODE, "log.txt").await.unwrap().ino;
        hub.remove_file("log.txt");
        assert_eq!(vfs.lookup(ROOT_INODE, "log.txt").await.unwrap_err(), libc::ENOENT);
        assert!(vfs.inode_table.read().unwrap().get(ino).is_none());
        assert_eq!(vfs.lookup(ROOT_INODE, "never.txt").await.unwrap_err(), libc::ENOENT);
        assert!(vfs.negative_cache_check("never.txt"));
    });
}

/// A renamed bucket redirects every route, and saves follow the redirect: a
/// file the mount has not seen must be found there, not created over.
#[test]
fn renamed_bucket_keeps_known_and_unseen_files() {
    let rt = runtime();
    let hub = FakeHub::start(&rt);
    hub.add_file("known.txt", ORIGINAL);
    let vfs = hub.mount(&rt, opts(true));
    rt.block_on(async {
        vfs.lookup(ROOT_INODE, "known.txt").await.unwrap();
        hub.add_file("unseen.txt", ORIGINAL);
        hub.set_access(Access::Renamed);
        append(&vfs, ROOT_INODE, "known.txt").await.unwrap();
        append(&vfs, ROOT_INODE, "unseen.txt").await.unwrap();
        append(&vfs, ROOT_INODE, "brand-new.txt").await.unwrap();
    });
    vfs.shutdown();
    let appended = [ORIGINAL, ADDED].concat();
    assert_eq!(hub.content("known.txt"), Some(appended.clone()));
    assert_eq!(hub.content("unseen.txt"), Some(appended));
    assert_eq!(hub.content("brand-new.txt"), Some(ADDED.to_vec()));
}

/// A gated bucket still lists its files, without their hashes. The content is
/// then unknown: an append or a partial truncate must fail instead of
/// starting from an empty file.
#[test]
fn listing_without_hashes_never_sends_a_partial_file() {
    let rt = runtime();
    let hub = FakeHub::start(&rt);
    hub.add_file("log.txt", ORIGINAL);
    let vfs = hub.mount(&rt, opts(true));
    let client: Arc<dyn HubOps> = HubApiClient::new(&hub.endpoint, None, "user/old", "test");
    rt.block_on(async {
        let ino = vfs.lookup(ROOT_INODE, "log.txt").await.unwrap().ino;
        hub.set_access(Access::MetadataOnly);
        VirtualFs::poll_round(&client, &vfs.inode_table, &vfs.negative_cache, &vfs.invalidator, 4).await;
        assert!(append(&vfs, ROOT_INODE, "log.txt").await.is_err());
        let truncated = vfs.setattr(ino, Some(4), None, None, None, None, None).await;
        assert!(truncated.is_err());
        hub.set_access(Access::Full);
    });
    vfs.shutdown();
    assert_eq!(hub.content("log.txt"), Some(ORIGINAL.to_vec()));
}

/// Polling keeps every file while the listings are refused.
#[test]
fn polling_keeps_files_while_access_is_lost() {
    for refusal in REFUSALS {
        let rt = runtime();
        let hub = FakeHub::start(&rt);
        hub.add_file("root.txt", ORIGINAL);
        hub.add_file("dir/nested.txt", ORIGINAL);
        let vfs = hub.mount(&rt, opts(true));
        let client: Arc<dyn HubOps> = HubApiClient::new(&hub.endpoint, None, "user/old", "test");
        rt.block_on(async {
            let dir = vfs.lookup(ROOT_INODE, "dir").await.unwrap().ino;
            vfs.readdir(dir).await.unwrap();
            hub.set_access(refusal);
            let round =
                VirtualFs::poll_round(&client, &vfs.inode_table, &vfs.negative_cache, &vfs.invalidator, 4).await;
            assert!(!round.complete, "{refusal:?}");
            let inodes = vfs.inode_table.read().unwrap();
            assert!(inodes.get_by_path("root.txt").is_some(), "{refusal:?}");
            assert!(inodes.get_by_path("dir/nested.txt").is_some(), "{refusal:?}");
        });
    }
}

/// A save refused while access is lost is sent again once it is back: by the
/// periodic flush when there is one, otherwise only when the mount stops.
#[test]
fn refused_save_is_sent_again_once_access_is_back() {
    for flush_interval in [Duration::from_millis(200), Duration::ZERO] {
        let rt = runtime();
        let hub = FakeHub::start(&rt);
        hub.add_file("log.txt", ORIGINAL);
        let vfs = hub.mount(
            &rt,
            TestOpts {
                flush_interval,
                ..opts(true)
            },
        );
        let appended = Some([ORIGINAL, ADDED].concat());
        rt.block_on(async {
            vfs.lookup(ROOT_INODE, "log.txt").await.unwrap();
            hub.set_access(Access::Refused(404));
            append(&vfs, ROOT_INODE, "log.txt").await.ok();
            tokio::time::sleep(Duration::from_millis(500)).await;
            assert_eq!(hub.content("log.txt"), Some(ORIGINAL.to_vec()));
            hub.set_access(Access::Full);
            tokio::time::sleep(Duration::from_millis(1000)).await;
            let resent = hub.content("log.txt") == appended;
            assert_eq!(resent, !flush_interval.is_zero(), "interval {flush_interval:?}");
        });
        vfs.shutdown();
        assert_eq!(hub.content("log.txt"), appended, "interval {flush_interval:?}");
    }
}
