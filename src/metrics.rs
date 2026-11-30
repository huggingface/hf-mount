//! Local disk cache counters, served in the Prometheus text format.
//!
//! Counters are process-wide: the sidecar runs several mounts in one process
//! and they all report into the same series, served on one endpoint.

use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tracing::{info, warn};
use xet_client::cas_types::{ChunkRange, Key};
use xet_client::chunk_cache::error::ChunkCacheError;
use xet_client::chunk_cache::{CacheRange, ChunkCache};

/// Hits, misses and bytes of one cache layer.
#[derive(Default)]
pub struct CacheStats {
    hits: AtomicU64,
    misses: AtomicU64,
    hit_bytes: AtomicU64,
    miss_bytes: AtomicU64,
}

impl CacheStats {
    pub const fn new() -> Self {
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
}

/// xet-core's xorb-range cache (`--cache-mode chunk`).
pub static CHUNK_CACHE: CacheStats = CacheStats::new();
/// hf-mount's whole-file cache (`--cache-mode file`).
pub static FILE_CACHE: CacheStats = CacheStats::new();

/// Render the counters of each `(layer, stats)` pair in the Prometheus text format.
pub fn render(layers: &[(&str, &CacheStats)]) -> String {
    let families = [
        ("hits", "Lookups served from the local disk cache."),
        ("misses", "Lookups not found in the local disk cache."),
        ("hit_bytes", "Bytes served from the local disk cache."),
        ("miss_bytes", "Bytes fetched from remote storage after a cache miss."),
    ];
    let mut out = String::new();
    for (family, help) in families {
        let name = format!("hf_mount_cache_{family}_total");
        out.push_str(&format!("# HELP {name} {help}\n# TYPE {name} counter\n"));
        for (layer, stats) in layers {
            let counter = match family {
                "hits" => &stats.hits,
                "misses" => &stats.misses,
                "hit_bytes" => &stats.hit_bytes,
                _ => &stats.miss_bytes,
            };
            let value = counter.load(Ordering::Relaxed);
            out.push_str(&format!("{name}{{cache=\"{layer}\"}} {value}\n"));
        }
    }
    out
}

fn render_global() -> String {
    render(&[("chunk", &CHUNK_CACHE), ("file", &FILE_CACHE)])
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

/// Address the endpoint listens on, once started. Mounts of one process share it.
static SERVING: Mutex<Option<SocketAddr>> = Mutex::new(None);

/// Serve the counters on `http://<addr>/metrics`, once per process. Binding
/// errors are returned so a mount asked to expose metrics fails loudly.
pub async fn start(addr: SocketAddr) -> std::io::Result<()> {
    let listener = {
        let mut serving = SERVING.lock().expect("metrics poisoned");
        if let Some(current) = *serving {
            if current != addr {
                warn!("metrics: already served on {current}, ignoring --metrics-addr {addr}");
            }
            return Ok(());
        }
        let std_listener = std::net::TcpListener::bind(addr)?;
        std_listener.set_nonblocking(true)?;
        let listener = TcpListener::from_std(std_listener)?;
        *serving = Some(listener.local_addr()?);
        listener
    };
    info!("metrics: serving on http://{}/metrics", listener.local_addr()?);
    tokio::spawn(serve(listener, render_global));
    Ok(())
}

async fn serve(listener: TcpListener, body: fn() -> String) {
    loop {
        match listener.accept().await {
            Ok((stream, _)) => {
                tokio::spawn(async move {
                    if let Err(e) = respond(stream, body).await {
                        warn!("metrics: request failed: {e}");
                    }
                });
            }
            Err(e) => warn!("metrics: accept failed: {e}"),
        }
    }
}

async fn respond(mut stream: TcpStream, body: fn() -> String) -> std::io::Result<()> {
    // The request line is all we need; it fits in the first read.
    let mut buf = [0u8; 1024];
    let n = stream.read(&mut buf).await?;
    let request = String::from_utf8_lossy(&buf[..n]);
    let mut parts = request.split_whitespace();
    let (method, path) = (parts.next(), parts.next());
    let response = if method == Some("GET") && path.is_some_and(|p| p == "/metrics" || p.starts_with("/metrics?")) {
        let body = body();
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
    use xet_core_structures::merklehash::MerkleHash;

    /// Holds one range; hits only on the exact key and range it was given.
    #[derive(Default)]
    struct OneRangeCache(Mutex<Option<(Key, CacheRange)>>);

    #[async_trait]
    impl ChunkCache for OneRangeCache {
        async fn get(&self, key: &Key, range: &ChunkRange) -> Result<Option<CacheRange>, ChunkCacheError> {
            let held = self.0.lock().unwrap();
            Ok(held
                .as_ref()
                .filter(|(k, cached)| k == key && cached.range == *range)
                .map(|(_, cached)| CacheRange {
                    offsets: cached.offsets.clone(),
                    data: cached.data.clone(),
                    range: cached.range,
                }))
        }

        async fn put(
            &self,
            key: &Key,
            range: &ChunkRange,
            chunk_byte_indices: &[u32],
            data: &[u8],
        ) -> Result<(), ChunkCacheError> {
            let cached = CacheRange {
                offsets: chunk_byte_indices.to_vec(),
                data: data.to_vec(),
                range: *range,
            };
            *self.0.lock().unwrap() = Some((key.clone(), cached));
            Ok(())
        }
    }

    fn leaked_stats() -> &'static CacheStats {
        Box::leak(Box::new(CacheStats::new()))
    }

    #[tokio::test]
    async fn counting_cache_counts_hits_misses_and_bytes() {
        let stats = leaked_stats();
        let cache = CountingChunkCache::new(Arc::new(OneRangeCache::default()), stats);
        let key = Key {
            prefix: "default".to_string(),
            hash: MerkleHash::default(),
        };
        let range = ChunkRange::new(0, 2);

        assert!(cache.get(&key, &range).await.unwrap().is_none());
        cache.put(&key, &range, &[0, 3, 5], b"hello").await.unwrap();
        assert!(cache.get(&key, &range).await.unwrap().is_some());
        assert!(cache.get(&key, &range).await.unwrap().is_some());

        assert_eq!(stats.hits.load(Ordering::Relaxed), 2);
        assert_eq!(stats.misses.load(Ordering::Relaxed), 1);
        assert_eq!(stats.hit_bytes.load(Ordering::Relaxed), 10);
        assert_eq!(stats.miss_bytes.load(Ordering::Relaxed), 5);
    }

    #[test]
    fn render_writes_one_series_per_layer() {
        let chunk = CacheStats::new();
        chunk.hit(100);
        chunk.miss();
        chunk.fetched(40);
        let file = CacheStats::new();
        let text = render(&[("chunk", &chunk), ("file", &file)]);
        assert!(text.contains("# TYPE hf_mount_cache_hits_total counter\n"));
        assert!(text.contains("hf_mount_cache_hits_total{cache=\"chunk\"} 1\n"));
        assert!(text.contains("hf_mount_cache_misses_total{cache=\"chunk\"} 1\n"));
        assert!(text.contains("hf_mount_cache_hit_bytes_total{cache=\"chunk\"} 100\n"));
        assert!(text.contains("hf_mount_cache_miss_bytes_total{cache=\"chunk\"} 40\n"));
        assert!(text.contains("hf_mount_cache_hits_total{cache=\"file\"} 0\n"));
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
        tokio::spawn(serve(listener, || {
            "hf_mount_cache_hits_total{cache=\"chunk\"} 7\n".to_string()
        }));

        let response = get(addr, "/metrics").await;
        assert!(response.starts_with("HTTP/1.1 200 OK\r\n"), "{response}");
        assert!(response.contains("Content-Type: text/plain; version=0.0.4\r\n"));
        assert!(response.ends_with("\r\n\r\nhf_mount_cache_hits_total{cache=\"chunk\"} 7\n"));

        assert!(get(addr, "/").await.starts_with("HTTP/1.1 404 Not Found\r\n"));
    }
}
