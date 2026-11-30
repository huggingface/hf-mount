//! Local disk cache counters, served in the Prometheus text format.
//!
//! Each mount registers the counters of its cache with its source label. The
//! sidecar runs several mounts in one process; they share one endpoint and
//! each has its own series.

use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use http_body_util::Full;
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::{TokioIo, TokioTimer};
use tokio::net::TcpListener;
use tokio::sync::Semaphore;
use tracing::{debug, info, warn};
use xet_client::cas_types::{ChunkRange, Key};
use xet_client::chunk_cache::error::ChunkCacheError;
use xet_client::chunk_cache::{CacheRange, ChunkCache};

/// Longest a scrape connection may stay open, headers included.
const CONNECTION_TIMEOUT: Duration = Duration::from_secs(5);
/// Connections served at once; more are closed on accept.
const MAX_CONNECTIONS: usize = 16;
/// Pause after a failed `accept()` (e.g. EMFILE), so the loop does not spin.
const ACCEPT_BACKOFF: Duration = Duration::from_millis(100);

/// Hits, misses and bytes of one cache.
#[derive(Default)]
pub struct CacheStats {
    hits: AtomicU64,
    misses: AtomicU64,
    hit_bytes: AtomicU64,
    miss_bytes: AtomicU64,
}

impl CacheStats {
    pub fn hit(&self) {
        self.hits.fetch_add(1, Ordering::Relaxed);
    }

    pub fn miss(&self) {
        self.misses.fetch_add(1, Ordering::Relaxed);
    }

    /// Bytes served from the local cache.
    pub fn served(&self, bytes: u64) {
        self.hit_bytes.fetch_add(bytes, Ordering::Relaxed);
    }

    /// Bytes fetched from remote storage because the cache did not hold them.
    pub fn fetched(&self, bytes: u64) {
        self.miss_bytes.fetch_add(bytes, Ordering::Relaxed);
    }

    /// Counter values, in the order of `FAMILIES`.
    pub fn snapshot(&self) -> [u64; 4] {
        [&self.hits, &self.misses, &self.hit_bytes, &self.miss_bytes].map(|c| c.load(Ordering::Relaxed))
    }
}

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
        "Bytes fetched from remote storage because the local disk cache did not hold them.",
    ),
];

struct Registered {
    source: String,
    /// `chunk` (xet-core's xorb-range cache) or `file` (whole-file cache).
    layer: &'static str,
    stats: Arc<CacheStats>,
}

static REGISTRY: Mutex<Vec<Registered>> = Mutex::new(Vec::new());

/// Expose `stats` on the endpoint under the `source` and `cache` labels.
pub fn register(source: String, layer: &'static str, stats: Arc<CacheStats>) {
    REGISTRY
        .lock()
        .expect("metrics registry poisoned")
        .push(Registered { source, layer, stats });
}

/// All registered counters in the Prometheus text format. Mounts of the same
/// source and layer are summed, as Prometheus rejects duplicate series.
pub fn render() -> String {
    let mut series: Vec<(String, &'static str, [u64; 4])> = Vec::new();
    for entry in REGISTRY.lock().expect("metrics registry poisoned").iter() {
        let values = entry.stats.snapshot();
        match series
            .iter_mut()
            .find(|(source, layer, _)| *source == entry.source && *layer == entry.layer)
        {
            Some((_, _, total)) => total.iter_mut().zip(values).for_each(|(t, v)| *t += v),
            None => series.push((entry.source.clone(), entry.layer, values)),
        }
    }
    let mut out = String::new();
    for (i, (name, help)) in FAMILIES.iter().enumerate() {
        out.push_str(&format!("# HELP {name} {help}\n# TYPE {name} counter\n"));
        for (source, layer, values) in &series {
            let source = source.replace('\\', "\\\\").replace('"', "\\\"");
            out.push_str(&format!(
                "{name}{{source=\"{source}\",cache=\"{layer}\"}} {}\n",
                values[i]
            ));
        }
    }
    out
}

/// `ChunkCache` wrapper that counts hits, misses and the bytes of each.
pub struct CountingChunkCache {
    inner: Arc<dyn ChunkCache>,
    stats: Arc<CacheStats>,
}

impl CountingChunkCache {
    pub fn new(inner: Arc<dyn ChunkCache>, stats: Arc<CacheStats>) -> Arc<Self> {
        Arc::new(Self { inner, stats })
    }
}

#[async_trait]
impl ChunkCache for CountingChunkCache {
    async fn get(&self, key: &Key, range: &ChunkRange) -> Result<Option<CacheRange>, ChunkCacheError> {
        let result = self.inner.get(key, range).await;
        // xet-core downloads the range on an error, as on a miss.
        match &result {
            Ok(Some(cached)) => {
                self.stats.hit();
                self.stats.served(cached.data.len() as u64);
            }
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
    let permits = Arc::new(Semaphore::new(MAX_CONNECTIONS));
    loop {
        let stream = match listener.accept().await {
            Ok((stream, _)) => stream,
            Err(e) => {
                warn!("metrics: accept failed: {e}");
                tokio::time::sleep(ACCEPT_BACKOFF).await;
                continue;
            }
        };
        let Ok(permit) = permits.clone().try_acquire_owned() else {
            debug!("metrics: {MAX_CONNECTIONS} connections open, closing a new one");
            continue;
        };
        tokio::spawn(async move {
            let _permit = permit;
            let connection = http1::Builder::new()
                .timer(TokioTimer::new())
                .header_read_timeout(CONNECTION_TIMEOUT)
                .keep_alive(false)
                .serve_connection(TokioIo::new(stream), service_fn(respond));
            match tokio::time::timeout(CONNECTION_TIMEOUT, connection).await {
                Ok(Ok(())) => {}
                Ok(Err(e)) => debug!("metrics: connection failed: {e}"),
                Err(_) => debug!("metrics: connection timed out"),
            }
        });
    }
}

async fn respond(request: Request<Incoming>) -> Result<Response<Full<Bytes>>, Infallible> {
    let response = if request.method() == Method::GET && request.uri().path() == "/metrics" {
        Response::builder()
            .header("Content-Type", "text/plain; version=0.0.4")
            .body(Full::new(Bytes::from(render())))
    } else {
        Response::builder()
            .status(StatusCode::NOT_FOUND)
            .body(Full::new(Bytes::new()))
    };
    Ok(response.expect("static response parts are valid"))
}

#[cfg(test)]
mod tests {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;
    use xet_client::chunk_cache::{CacheConfig, get_cache};
    use xet_core_structures::merklehash::MerkleHash;
    use xet_runtime::config::XetConfig;

    use super::*;

    #[tokio::test]
    async fn counting_cache_counts_hits_misses_and_bytes() {
        let dir = tempfile::tempdir().unwrap();
        let config = CacheConfig {
            cache_directory: dir.path().to_path_buf(),
            cache_size: 1 << 30,
        };
        let stats = Arc::new(CacheStats::default());
        let cache = CountingChunkCache::new(get_cache(&XetConfig::new(), &config).unwrap(), stats.clone());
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

    fn line(text: &str, name: &str, source: &str, layer: &str) -> Option<u64> {
        let prefix = format!("{name}{{source=\"{source}\",cache=\"{layer}\"}} ");
        text.lines()
            .find_map(|l| l.strip_prefix(&prefix))
            .map(|v| v.parse().unwrap())
    }

    #[test]
    fn render_labels_each_source_and_sums_duplicates() {
        let first = Arc::new(CacheStats::default());
        let second = Arc::new(CacheStats::default());
        let other = Arc::new(CacheStats::default());
        register("model/render-test/a/main".into(), "chunk", first.clone());
        register("model/render-test/a/main".into(), "chunk", second.clone());
        register("bucket/render-test/b".into(), "file", other.clone());
        first.hit();
        first.served(100);
        second.hit();
        second.served(20);
        other.miss();
        other.fetched(7);

        let text = render();
        assert_eq!(text.matches("# TYPE hf_mount_cache_hits_total counter\n").count(), 1);
        let a = "model/render-test/a/main";
        assert_eq!(line(&text, "hf_mount_cache_hits_total", a, "chunk"), Some(2));
        assert_eq!(line(&text, "hf_mount_cache_hit_bytes_total", a, "chunk"), Some(120));
        assert_eq!(
            text.matches(&format!("hf_mount_cache_hits_total{{source=\"{a}\""))
                .count(),
            1
        );
        let b = "bucket/render-test/b";
        assert_eq!(line(&text, "hf_mount_cache_misses_total", b, "file"), Some(1));
        assert_eq!(line(&text, "hf_mount_cache_miss_bytes_total", b, "file"), Some(7));
    }

    async fn server() -> SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(serve(listener));
        addr
    }

    async fn send(addr: SocketAddr, parts: &[&str]) -> String {
        let mut stream = TcpStream::connect(addr).await.unwrap();
        for part in parts {
            stream.write_all(part.as_bytes()).await.unwrap();
            stream.flush().await.unwrap();
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let mut response = String::new();
        stream.read_to_string(&mut response).await.unwrap();
        response
    }

    #[tokio::test]
    async fn serves_metrics_and_404s_other_paths() {
        register(
            "model/serve-test/c/main".into(),
            "chunk",
            Arc::new(CacheStats::default()),
        );
        let addr = server().await;

        let response = send(addr, &["GET /metrics HTTP/1.1\r\nHost: localhost\r\n\r\n"]).await;
        assert!(response.starts_with("HTTP/1.1 200 OK\r\n"), "{response}");
        assert!(
            response.contains("content-type: text/plain; version=0.0.4\r\n"),
            "{response}"
        );
        assert!(response.contains("hf_mount_cache_hits_total{source=\"model/serve-test/c/main\",cache=\"chunk\"} 0\n"));

        let response = send(addr, &["GET / HTTP/1.1\r\nHost: localhost\r\n\r\n"]).await;
        assert!(response.starts_with("HTTP/1.1 404 Not Found\r\n"), "{response}");
    }

    #[tokio::test]
    async fn a_request_split_across_packets_is_served() {
        let addr = server().await;
        let response = send(
            addr,
            &["GE", "T /metr", "ics HTTP/1.1\r\nHo", "st: localhost\r\n", "\r\n"],
        )
        .await;
        assert!(response.starts_with("HTTP/1.1 200 OK\r\n"), "{response}");
    }

    #[tokio::test(start_paused = true)]
    async fn an_idle_connection_is_closed() {
        let addr = server().await;
        let mut stream = TcpStream::connect(addr).await.unwrap();
        stream.write_all(b"GET /metrics HTTP/1.1\r\n").await.unwrap();
        let mut response = Vec::new();
        tokio::time::timeout(CONNECTION_TIMEOUT * 2, stream.read_to_end(&mut response))
            .await
            .expect("the server closes a connection that never sends its headers")
            .unwrap();
    }
}
