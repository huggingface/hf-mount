//! Local disk cache counters, served in the Prometheus text format.
//!
//! Counters are process-wide: the sidecar runs several mounts in one process
//! and they all report into the same series, served on one endpoint.

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use async_trait::async_trait;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tracing::{info, warn};
use xet_client::cas_types::{ChunkRange, Key};
use xet_client::chunk_cache::error::ChunkCacheError;
use xet_client::chunk_cache::{CacheRange, ChunkCache};

/// Hits, misses and bytes of one cache layer.
pub struct CacheStats {
    hits: AtomicU64,
    misses: AtomicU64,
    hit_bytes: AtomicU64,
    miss_bytes: AtomicU64,
}

impl CacheStats {
    const fn new() -> Self {
        Self {
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
            hit_bytes: AtomicU64::new(0),
            miss_bytes: AtomicU64::new(0),
        }
    }

    pub fn hit(&self, bytes: u64) {
        self.hits.fetch_add(1, Ordering::Relaxed);
        self.hit_bytes.fetch_add(bytes, Ordering::Relaxed);
    }

    pub fn miss(&self) {
        self.misses.fetch_add(1, Ordering::Relaxed);
    }

    /// Bytes fetched from remote storage after a miss.
    pub fn fetched(&self, bytes: u64) {
        self.miss_bytes.fetch_add(bytes, Ordering::Relaxed);
    }

    /// Counter values, in the order of `FAMILIES`.
    pub fn snapshot(&self) -> [u64; 4] {
        [&self.hits, &self.misses, &self.hit_bytes, &self.miss_bytes].map(|c| c.load(Ordering::Relaxed))
    }
}

/// xet-core's xorb-range cache (`--cache-mode chunk`).
pub static CHUNK_CACHE: CacheStats = CacheStats::new();
/// hf-mount's whole-file cache (`--cache-mode file`).
pub static FILE_CACHE: CacheStats = CacheStats::new();

const LAYERS: [(&str, &CacheStats); 2] = [("chunk", &CHUNK_CACHE), ("file", &FILE_CACHE)];

/// Name and help of each counter, in the order of `CacheStats::snapshot`.
const FAMILIES: [(&str, &str); 4] = [
    ("hf_mount_cache_hits_total", "Lookups served from the local disk cache."),
    (
        "hf_mount_cache_misses_total",
        "Lookups not found in the local disk cache.",
    ),
    (
        "hf_mount_cache_hit_bytes_total",
        "Bytes served from the local disk cache.",
    ),
    (
        "hf_mount_cache_miss_bytes_total",
        "Bytes fetched from remote storage after a cache miss.",
    ),
];

/// All counters in the Prometheus text format.
pub fn render() -> String {
    let snapshots = LAYERS.map(|(layer, stats)| (layer, stats.snapshot()));
    let mut out = String::new();
    for (i, (name, help)) in FAMILIES.iter().enumerate() {
        out.push_str(&format!("# HELP {name} {help}\n# TYPE {name} counter\n"));
        for (layer, values) in &snapshots {
            out.push_str(&format!("{name}{{cache=\"{layer}\"}} {}\n", values[i]));
        }
    }
    out
}

/// `ChunkCache` wrapper that counts hits, misses and the bytes of each.
pub struct CountingChunkCache {
    inner: Arc<dyn ChunkCache>,
    stats: &'static CacheStats,
}

impl CountingChunkCache {
    pub fn new(inner: Arc<dyn ChunkCache>, stats: &'static CacheStats) -> Arc<Self> {
        Arc::new(Self { inner, stats })
    }
}

#[async_trait]
impl ChunkCache for CountingChunkCache {
    async fn get(&self, key: &Key, range: &ChunkRange) -> Result<Option<CacheRange>, ChunkCacheError> {
        let result = self.inner.get(key, range).await;
        // xet-core downloads the range on an error, as on a miss.
        match &result {
            Ok(Some(cached)) => self.stats.hit(cached.data.len() as u64),
            _ => self.stats.miss(),
        }
        result
    }

    async fn put(
        &self,
        key: &Key,
        range: &ChunkRange,
        chunk_byte_indices: &[u32],
        data: &[u8],
    ) -> Result<(), ChunkCacheError> {
        // xet-core puts every range it downloaded after a miss.
        self.stats.fetched(data.len() as u64);
        self.inner.put(key, range, chunk_byte_indices, data).await
    }
}

/// Serve the counters on `http://<addr>/metrics`. Call once per process.
pub async fn start(addr: SocketAddr) -> std::io::Result<()> {
    let listener = TcpListener::bind(addr).await?;
    info!("metrics: serving on http://{}/metrics", listener.local_addr()?);
    tokio::spawn(serve(listener));
    Ok(())
}

async fn serve(listener: TcpListener) {
    loop {
        match listener.accept().await {
            Ok((stream, _)) => {
                tokio::spawn(async move {
                    if let Err(e) = respond(stream).await {
                        warn!("metrics: request failed: {e}");
                    }
                });
            }
            Err(e) => warn!("metrics: accept failed: {e}"),
        }
    }
}

async fn respond(mut stream: TcpStream) -> std::io::Result<()> {
    // The request line is all we need; it fits in the first read.
    let mut buf = [0u8; 1024];
    let n = stream.read(&mut buf).await?;
    let request = String::from_utf8_lossy(&buf[..n]);
    let mut parts = request.split_whitespace();
    let (method, path) = (parts.next(), parts.next());
    let response = if method == Some("GET") && path.is_some_and(|p| p == "/metrics" || p.starts_with("/metrics?")) {
        let body = render();
        format!(
            "HTTP/1.1 200 OK\r\nContent-Type: text/plain; version=0.0.4\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        )
    } else {
        "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".to_string()
    };
    stream.write_all(response.as_bytes()).await?;
    stream.shutdown().await
}

#[cfg(test)]
mod tests {
    use super::*;
    use xet_client::chunk_cache::{CacheConfig, get_cache};
    use xet_core_structures::merklehash::MerkleHash;
    use xet_runtime::config::XetConfig;

    #[tokio::test]
    async fn counting_cache_counts_hits_misses_and_bytes() {
        let dir = tempfile::tempdir().unwrap();
        let config = CacheConfig {
            cache_directory: dir.path().to_path_buf(),
            cache_size: 1 << 30,
        };
        let stats = Box::leak(Box::new(CacheStats::new()));
        let cache = CountingChunkCache::new(get_cache(&XetConfig::new(), &config).unwrap(), stats);
        let key = Key {
            prefix: "default".into(),
            hash: MerkleHash::default(),
        };
        let range = ChunkRange::new(0, 2);

        assert!(cache.get(&key, &range).await.unwrap().is_none());
        cache.put(&key, &range, &[0, 3, 5], b"hello").await.unwrap();
        assert!(cache.get(&key, &range).await.unwrap().is_some());
        assert!(cache.get(&key, &range).await.unwrap().is_some());

        assert_eq!(stats.snapshot(), [2, 1, 10, 5]);
    }

    async fn get(addr: SocketAddr, path: &str) -> String {
        let mut stream = TcpStream::connect(addr).await.unwrap();
        stream
            .write_all(format!("GET {path} HTTP/1.1\r\nHost: localhost\r\n\r\n").as_bytes())
            .await
            .unwrap();
        let mut response = String::new();
        stream.read_to_string(&mut response).await.unwrap();
        response
    }

    #[tokio::test]
    async fn serves_metrics_and_404s_other_paths() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(serve(listener));

        let response = get(addr, "/metrics").await;
        assert!(response.starts_with("HTTP/1.1 200 OK\r\n"), "{response}");
        assert!(response.contains("Content-Type: text/plain; version=0.0.4\r\n"));
        for (name, _) in FAMILIES {
            assert!(response.contains(&format!("# TYPE {name} counter\n")));
            for layer in ["chunk", "file"] {
                assert!(
                    response.contains(&format!("{name}{{cache=\"{layer}\"}} ")),
                    "{name} {layer}"
                );
            }
        }

        assert!(get(addr, "/").await.starts_with("HTTP/1.1 404 Not Found\r\n"));
    }
}
