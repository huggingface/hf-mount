use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use bytes::Bytes;
use tracing::warn;
use xet_client::cas_client::Client;
use xet_client::cas_types::{ChunkRange, FileRange, Key};
use xet_client::chunk_cache::error::ChunkCacheError;
use xet_client::chunk_cache::{CacheRange, ChunkCache};
use xet_core_structures::merklehash::MerkleHash;
use xet_data::file_reconstruction::{DownloadStream, FileReconstructor};
use xet_data::processing::configurations::TranslatorConfig;
use xet_data::processing::{FileDownloadSession, FileUploadSession, Sha256Policy, SingleFileCleaner, XetFileInfo};
use xet_runtime::core::XetContext;

use crate::error::{Error, Result};
use crate::window_plans::WindowPlans;

// ── Traits ───────────────────────────────────────────────────────────

/// Trait abstracting CAS operations used by VirtualFs and FlushManager.
#[async_trait::async_trait]
pub trait XetOps: Send + Sync {
    async fn create_streaming_writer(&self) -> Result<Box<dyn StreamingWriterOps>>;
    async fn download_to_file(&self, xet_hash: &str, file_size: u64, dest: &Path) -> Result<()>;
    async fn upload_files(&self, paths: &[&Path]) -> Result<Vec<XetFileInfo>>;
    /// Stream bytes `[offset, end)` of a file. `cached` routes the transfer
    /// through the on-disk chunk cache, when one is configured.
    fn download_stream_boxed(
        &self,
        file_info: &XetFileInfo,
        offset: u64,
        end: u64,
        cached: bool,
    ) -> Result<Box<dyn DownloadStreamOps>>;
    /// Pre-warm the reconstruction cache for a file by fetching its full plan.
    /// Errors are silently ignored — this is best-effort.
    async fn warm_reconstruction_cache(&self, xet_hash: &str);
}

/// Append-only streaming writer trait (abstracts StreamingWriter for testing).
#[async_trait::async_trait]
pub trait StreamingWriterOps: Send {
    async fn write(&mut self, data: &[u8]) -> Result<()>;
    async fn finish_boxed(self: Box<Self>) -> Result<XetFileInfo>;
    fn len(&self) -> u64;
    fn is_empty(&self) -> bool;
}

/// Streaming download trait (abstracts DownloadStream for testing).
#[async_trait::async_trait]
pub trait DownloadStreamOps: Send {
    async fn next(&mut self) -> Result<Option<Bytes>>;
}

// ── XetSessions ───────────────────────────────────────────────────────

/// Core xet-core sessions for CAS downloads and uploads.
/// Used by all write modes (simple streaming + advanced staging).
pub struct XetSessions {
    ctx: XetContext,
    session: Arc<FileDownloadSession>,
    upload_config: Option<Arc<TranslatorConfig>>,
    /// Kept separately from `session` for bounded range downloads via `FileReconstructor`.
    cas_client: Arc<dyn Client>,
    /// Chunk cache attached to downloads that ask for it (read-ahead).
    chunk_cache: Option<Arc<dyn ChunkCache>>,
    /// Window plans of `cas_client`, told the size of the files read.
    windows: Option<Arc<WindowPlans>>,
}

impl XetSessions {
    pub fn new(
        ctx: XetContext,
        session: Arc<FileDownloadSession>,
        upload_config: Option<Arc<TranslatorConfig>>,
        cas_client: Arc<dyn Client>,
        chunk_cache: Option<Arc<dyn ChunkCache>>,
        windows: Option<Arc<WindowPlans>>,
    ) -> Arc<Self> {
        Arc::new(Self {
            ctx,
            session,
            upload_config,
            cas_client,
            chunk_cache,
            windows,
        })
    }

    /// Start a streaming download of bytes `[offset, end)`. `cached` attaches
    /// the chunk cache: worth it for read-ahead, not for isolated random
    /// reads, which would fill the disk cache with ranges nobody re-reads.
    pub fn download_stream(
        &self,
        file_info: &XetFileInfo,
        offset: u64,
        end: u64,
        cached: bool,
    ) -> Result<DownloadStream> {
        let hash = file_info
            .merkle_hash()
            .map_err(|e| Error::Xet(format!("invalid hash: {e}")))?;
        if let (Some(windows), Some(size)) = (self.windows.as_ref(), file_info.file_size()) {
            windows.note_size(&hash, size);
        }
        let mut reconstructor =
            FileReconstructor::new(&self.ctx, &self.cas_client, hash).with_byte_range(FileRange::new(offset, end));
        if cached && let Some(cache) = self.chunk_cache.as_ref() {
            reconstructor = reconstructor.with_chunk_cache(cache.clone());
        }
        Ok(reconstructor.reconstruct_to_stream())
    }
}

#[async_trait::async_trait]
impl XetOps for XetSessions {
    async fn create_streaming_writer(&self) -> Result<Box<dyn StreamingWriterOps>> {
        let config = self
            .upload_config
            .as_ref()
            .ok_or_else(|| Error::hub("no upload config (read-only mode)"))?;
        let session = FileUploadSession::new(config.clone()).await?;
        let (_id, cleaner) = session.start_clean(None, None, Sha256Policy::Skip)?;
        Ok(Box::new(StreamingWriter {
            cleaner,
            session,
            bytes_written: 0,
        }))
    }

    async fn download_to_file(&self, xet_hash: &str, file_size: u64, dest: &Path) -> Result<()> {
        let file_info = XetFileInfo::new(xet_hash.to_string(), file_size);
        self.session.download_file(&file_info, dest).await?;
        Ok(())
    }

    async fn upload_files(&self, paths: &[&Path]) -> Result<Vec<XetFileInfo>> {
        let config = self
            .upload_config
            .as_ref()
            .ok_or_else(|| Error::hub("no upload config (read-only mode)"))?;

        let upload_session = FileUploadSession::new(config.clone()).await?;

        let files: Vec<(PathBuf, Sha256Policy)> = paths.iter().map(|p| (p.to_path_buf(), Sha256Policy::Skip)).collect();

        let results = upload_session.upload_files(files).await?;
        upload_session.finalize().await?;

        Ok(results)
    }

    fn download_stream_boxed(
        &self,
        file_info: &XetFileInfo,
        offset: u64,
        end: u64,
        cached: bool,
    ) -> Result<Box<dyn DownloadStreamOps>> {
        let stream = self.download_stream(file_info, offset, end, cached)?;
        Ok(Box::new(DownloadStreamWrapper(stream)))
    }

    async fn warm_reconstruction_cache(&self, xet_hash: &str) {
        if let Ok(hash) = MerkleHash::from_hex(xet_hash) {
            let _ = self.cas_client.get_reconstruction(&hash, None).await;
        }
    }
}

// ── DownloadStreamWrapper ─────────────────────────────────────────────

struct DownloadStreamWrapper(DownloadStream);

#[async_trait::async_trait]
impl DownloadStreamOps for DownloadStreamWrapper {
    async fn next(&mut self) -> Result<Option<Bytes>> {
        Ok(self.0.next().await?)
    }
}

// ── BoundedChunkCache ─────────────────────────────────────────────────

/// Longest a chunk cache operation may take before it is dropped.
pub const CHUNK_CACHE_TIMEOUT: Duration = Duration::from_secs(10);

/// A chunk cache whose operations end within `timeout`: a get that takes
/// longer is a miss, a put that takes longer is skipped.
///
/// xet-core's `DiskCache::put` can deadlock on its own state lock: when the
/// item it finds for the range is stale (its file is gone or does not match),
/// it takes the write lock to remove it while it still holds the read lock.
/// Every later get then waits behind that write lock, and so does every fetch
/// that reads through the cache, without end. Dropping the stuck put releases
/// its read lock.
pub struct BoundedChunkCache {
    inner: Arc<dyn ChunkCache>,
    timeout: Duration,
}

impl BoundedChunkCache {
    pub fn new(inner: Arc<dyn ChunkCache>, timeout: Duration) -> Arc<Self> {
        Arc::new(Self { inner, timeout })
    }
}

#[async_trait::async_trait]
impl ChunkCache for BoundedChunkCache {
    async fn get(&self, key: &Key, range: &ChunkRange) -> std::result::Result<Option<CacheRange>, ChunkCacheError> {
        tokio::time::timeout(self.timeout, self.inner.get(key, range))
            .await
            .unwrap_or_else(|_| {
                warn!(
                    "chunk cache: get of {key} {range} took over {:?}, reading from CAS",
                    self.timeout
                );
                Ok(None)
            })
    }

    async fn put(
        &self,
        key: &Key,
        range: &ChunkRange,
        chunk_byte_indices: &[u32],
        data: &[u8],
    ) -> std::result::Result<(), ChunkCacheError> {
        if let Ok(result) =
            tokio::time::timeout(self.timeout, self.inner.put(key, range, chunk_byte_indices, data)).await
        {
            return result;
        }
        warn!(
            "chunk cache: put of {key} {range} took over {:?}, dropped",
            self.timeout
        );
        // A get drops the stale item it finds for the range, so the next put
        // of the range does not stall on it again.
        let _ = self.get(key, range).await;
        Ok(())
    }
}

// ── StagingDir ────────────────────────────────────────────────────────

/// On-disk staging area for advanced writes (random seek, read-modify-write).
/// Not used in simple (append-only) mode.
///
/// Each mount gets its own random subdirectory under `cache_dir` so mounts
/// never observe each other's staging files — no session key suffix on file
/// names, no seeding of `bytes_used` from foreign entries, and a clean rm
/// when the last clone is dropped.
///
/// Tracks disk usage via `bytes_used`. When `max_bytes > 0` and usage exceeds
/// the limit, the flush loop garbage-collects flushed staging files. When
/// under the limit (or unlimited), staging files persist as a read-after-write
/// cache within the mount lifetime.
#[derive(Clone)]
pub struct StagingDir {
    /// Shared root so the directory is only deleted when the last clone drops.
    root: Arc<StagingRoot>,
    /// Approximate bytes used by staging files on disk.
    bytes_used: Arc<AtomicU64>,
    /// Maximum staging bytes before GC kicks in. 0 = unlimited.
    max_bytes: u64,
}

/// Owns the on-disk staging directory and removes it when dropped.
struct StagingRoot {
    dir: PathBuf,
}

impl Drop for StagingRoot {
    fn drop(&mut self) {
        if let Err(e) = std::fs::remove_dir_all(&self.dir) {
            tracing::warn!("staging: failed to remove {}: {}", self.dir.display(), e);
        }
    }
}

impl StagingDir {
    pub fn new(cache_dir: &Path, max_bytes: u64) -> Self {
        // Random per-mount subdir so two mounts sharing cache_dir, or a mount
        // started after a crashed previous one, never see each other's files.
        let dir = cache_dir.join(format!("staging-{:016x}", rand_u64()));
        std::fs::create_dir_all(&dir).unwrap_or_else(|e| panic!("Failed to create staging dir {:?}: {e}", dir));

        Self {
            root: Arc::new(StagingRoot { dir }),
            bytes_used: Arc::new(AtomicU64::new(0)),
            max_bytes,
        }
    }

    /// Root directory of the staging area.
    pub fn root(&self) -> &Path {
        &self.root.dir
    }

    /// Get the staging path for a given inode.
    pub fn path(&self, inode: u64) -> PathBuf {
        self.root.dir.join(format!("ino_{:x}", inode))
    }

    /// Size of the on-disk staging file for `inode`, or 0 if it doesn't exist.
    pub fn file_size(&self, inode: u64) -> u64 {
        std::fs::metadata(self.path(inode)).map(|m| m.len()).unwrap_or(0)
    }

    /// Remove the staging file for `inode`, ignoring NotFound.
    /// Returns `true` if the file was actually removed.
    pub fn try_remove(&self, inode: u64) -> bool {
        let path = self.path(inode);
        let size = self.file_size(inode);
        match std::fs::remove_file(&path) {
            Ok(()) => {
                self.resize_bytes(size, 0);
                true
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => false,
            Err(e) => {
                tracing::warn!("staging GC: failed to remove ino={}: {}", inode, e);
                false
            }
        }
    }

    /// Whether staging usage exceeds the configured limit.
    pub fn is_over_limit(&self) -> bool {
        self.max_bytes > 0 && self.bytes_used.load(Ordering::Relaxed) > self.max_bytes
    }

    /// Whether a non-zero disk budget was configured (i.e. GC is armed).
    pub fn has_budget(&self) -> bool {
        self.max_bytes > 0
    }

    #[cfg(test)]
    pub fn bytes_used(&self) -> u64 {
        self.bytes_used.load(Ordering::Relaxed)
    }

    /// Apply the net change when a staging file goes from `old` to `new` bytes.
    /// Saturates at zero on shrink to tolerate accounting drift. Covers
    /// plain add (old=0), plain remove (new=0), and in-place resize.
    pub fn resize_bytes(&self, old: u64, new: u64) {
        self.bytes_used
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
                Some(current.saturating_sub(old).saturating_add(new))
            })
            .ok();
    }

    pub fn local_exists(&self, inode: u64) -> std::io::Result<bool> {
        Ok(self.path(inode).exists())
    }

    pub fn open_local_file(
        &self,
        inode: u64,
        read: bool,
        write: bool,
        create: bool,
        truncate: bool,
    ) -> std::io::Result<std::fs::File> {
        let path = self.path(inode);
        let mut options = std::fs::OpenOptions::new();
        options.read(read).write(write);
        if create {
            options.create(true);
        }
        if truncate {
            options.truncate(true);
        }
        options.open(path)
    }

    pub fn remove_local_file(&self, inode: u64) -> std::io::Result<()> {
        std::fs::remove_file(self.path(inode))
    }
}

fn rand_u64() -> u64 {
    use std::hash::{Hash, Hasher};
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    std::time::Instant::now().hash(&mut hasher);
    std::process::id().hash(&mut hasher);
    hasher.finish()
}

// ── StreamingWriter ────────────────────────────────────────────────────

/// Append-only writer that streams data directly to CAS via SingleFileCleaner.
pub struct StreamingWriter {
    cleaner: SingleFileCleaner,
    session: Arc<FileUploadSession>,
    bytes_written: u64,
}

#[async_trait::async_trait]
impl StreamingWriterOps for StreamingWriter {
    async fn write(&mut self, data: &[u8]) -> Result<()> {
        self.cleaner.add_data(data).await?;
        self.bytes_written += data.len() as u64;
        Ok(())
    }

    async fn finish_boxed(self: Box<Self>) -> Result<XetFileInfo> {
        let (info, _metrics) = self.cleaner.finish().await?;
        self.session.finalize().await?;
        Ok(info)
    }

    fn len(&self) -> u64 {
        self.bytes_written
    }

    fn is_empty(&self) -> bool {
        self.bytes_written == 0
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use xet_data::processing::{CacheConfig, get_cache};
    use xet_runtime::config::XetConfig;

    use super::*;

    fn disk_cache(dir: &Path) -> Arc<dyn ChunkCache> {
        let config = CacheConfig {
            cache_directory: dir.to_path_buf(),
            cache_size: 1 << 30,
        };
        get_cache(&XetConfig::new(), &config).unwrap()
    }

    fn remove_files(dir: &Path) {
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                remove_files(&path);
            } else {
                std::fs::remove_file(path).unwrap();
            }
        }
    }

    /// A put over a cached item whose file is gone deadlocks xet-core's disk
    /// cache, and every get after it waits behind it. Bounded, the put ends,
    /// the stale item is dropped, and the cache serves again.
    #[tokio::test]
    async fn a_stuck_disk_cache_put_does_not_block_later_gets() {
        let dir = tempfile::tempdir().unwrap();
        let disk = disk_cache(dir.path());
        let cache = BoundedChunkCache::new(disk.clone(), Duration::from_millis(500));
        let key = Key {
            prefix: "default".into(),
            hash: MerkleHash::default(),
        };
        let range = ChunkRange::new(0, 2);
        cache.put(&key, &range, &[0, 4, 8], b"abcdefgh").await.unwrap();
        remove_files(dir.path());

        let stuck = {
            let (disk, key) = (disk.clone(), key.clone());
            tokio::spawn(async move { disk.put(&key, &range, &[0, 4, 8], b"abcdefgh").await })
        };
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(
            !stuck.is_finished(),
            "xet-core's DiskCache no longer deadlocks: drop BoundedChunkCache"
        );
        let other = ChunkRange::new(5, 6);
        let unbounded = tokio::time::timeout(Duration::from_secs(1), disk.get(&key, &other)).await;
        assert!(unbounded.is_err(), "a get behind the stuck put waits");
        stuck.abort();
        let _ = stuck.await;

        // The same put, bounded: it ends after the timeout and drops the
        // stale item, so the next put of the range stores it at once.
        cache.put(&key, &range, &[0, 4, 8], b"abcdefgh").await.unwrap();
        assert!(cache.get(&key, &other).await.unwrap().is_none());
        let started = std::time::Instant::now();
        cache.put(&key, &range, &[0, 4, 8], b"abcdefgh").await.unwrap();
        assert!(started.elapsed() < Duration::from_millis(500));
        let hit = cache.get(&key, &range).await.unwrap().expect("the cache serves again");
        assert_eq!(hit.data, b"abcdefgh");
    }
}
