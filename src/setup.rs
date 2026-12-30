use std::io::IsTerminal;
use std::path::{Path, PathBuf};
#[cfg(unix)]
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;

use clap::Parser;
use tracing::{info, warn};
use xet_client::chunk_cache::ChunkCache;
use xet_data::processing::configurations::TranslatorConfig;
use xet_data::processing::data_client::default_config;
use xet_data::processing::{CacheConfig, FileDownloadSession, create_remote_client, get_cache};
use xet_runtime::core::XetContext;

use crate::cached_xet_client::CachedXetClient;
use crate::file_cache::FileCache;
use crate::hub_api::{HubApiClient, HubTokenRefresher, SourceKind, parse_repo_id, split_path_prefix};
use crate::metrics::{self, CacheStats, CountingChunkCache};
use crate::overlay::OverlayBacking;
use crate::virtual_fs::{VfsConfig, VirtualFs};
use crate::window_plans::{WindowPlans, WindowPlansMode};
use crate::xet::{StagingDir, XetSessions};

/// Name hf-mount registers its FUSE mounts under (fuser `FSName`, i.e. the
/// mount source; the CSI helper uses it as the `fuse.<subtype>`). The
/// dead-mount detector matches on it, so the two must stay in sync.
pub const FS_NAME: &str = "hf-mount";

#[derive(Copy, Clone, Debug, PartialEq, Eq, clap::ValueEnum)]
pub enum CacheMode {
    /// xet-core's chunk_cache: caches xorb byte ranges on disk.
    Chunk,
    /// hf-mount's whole-file cache: caches reconstructed files keyed by xet hash.
    File,
}

#[derive(clap::Subcommand)]
pub enum Source {
    /// Mount a HuggingFace bucket (read-write by default)
    Bucket {
        /// Bucket ID, optionally with a subfolder (e.g. "user/bucket" or "user/bucket/path/to/dir")
        bucket_id: String,
        /// Local directory where the filesystem will be mounted
        mount_point: PathBuf,
    },
    /// Mount a HuggingFace repo read-only (type auto-detected from prefix)
    Repo {
        /// Repo ID, optionally with a subfolder (e.g. "user/model", "user/model/sub/dir", "datasets/user/ds/train")
        repo_id: String,
        /// Local directory where the filesystem will be mounted
        mount_point: PathBuf,
        /// Git revision to mount
        #[arg(long, default_value = "main", value_parser = validate_revision)]
        revision: String,
    },
}

/// Validate a repo revision against a git-ref-safe character allowlist. The
/// value flows into Hub URLs and the args file, where a `?` would split the URL
/// into a query string and smuggle the trailing text on. An allowlist refuses
/// anything unanticipated; branches, tags, slashed branches and SHAs all pass.
/// Parse an octal permission string such as `0755`, `755` or `0o777`.
fn parse_mode(s: &str) -> Result<u16, String> {
    let digits = s.strip_prefix("0o").unwrap_or(s);
    let mode = u16::from_str_radix(digits, 8).map_err(|_| format!("{s:?} is not an octal permission mode"))?;
    if mode > 0o7777 {
        return Err(format!("{s:?} exceeds the maximum permission mode 07777"));
    }
    Ok(mode)
}

fn validate_revision(s: &str) -> Result<String, String> {
    if s.is_empty() {
        return Err("revision must not be empty".to_string());
    }
    if let Some(c) = s
        .chars()
        .find(|c| !(c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.' | '/')))
    {
        return Err(format!("revision contains an invalid character: {c:?}"));
    }
    // `..` is invalid in a git ref and would let the revision traverse the Hub URL path.
    if s.contains("..") {
        return Err("revision must not contain '..'".to_string());
    }
    Ok(s.to_string())
}

impl Source {
    pub fn mount_point(&self) -> &Path {
        match self {
            Source::Bucket { mount_point, .. } | Source::Repo { mount_point, .. } => mount_point,
        }
    }

    /// Human-readable label matching `SourceKind::Display` format.
    pub fn label(&self) -> String {
        match self {
            Source::Bucket { bucket_id, .. } => format!("bucket/{bucket_id}"),
            Source::Repo { repo_id, revision, .. } => {
                let (repo_type, parsed_id) = parse_repo_id(repo_id);
                format!("{repo_type}/{parsed_id}/{revision}")
            }
        }
    }
}

/// Mount options shared across all binaries (FUSE, NFS, daemon).
#[derive(clap::Args)]
pub struct MountOptions {
    /// HuggingFace API token (also read from HF_TOKEN env var).
    /// Required for private repos/buckets, optional for public repos.
    #[arg(long, env = "HF_TOKEN")]
    pub hf_token: Option<String>,

    /// Path to a file containing the API token. The file is re-read before
    /// each Hub request, allowing external credential managers to refresh
    /// tokens without remounting. Takes precedence over --hf-token when
    /// the file exists and is non-empty.
    #[arg(long)]
    pub token_file: Option<PathBuf>,

    /// HuggingFace Hub endpoint URL
    #[arg(long, default_value = "https://huggingface.co")]
    pub hub_endpoint: String,

    /// Directory for on-disk caches (file chunks, staging files)
    #[arg(long, default_value = "/tmp/hf-mount-cache")]
    pub cache_dir: PathBuf,

    /// Override the UID for all files and directories (defaults to current user)
    #[arg(long)]
    pub uid: Option<u32>,

    /// Override the GID for all files and directories (defaults to current group)
    #[arg(long)]
    pub gid: Option<u32>,

    /// Permission bits (octal) reported for directories listed from the remote.
    /// Entries created through the mount keep the mode they were created with.
    #[arg(long, default_value = "0755", value_parser = parse_mode)]
    pub dir_mode: u16,

    /// Permission bits (octal) reported for files without a stored mode
    /// (default 0644). When passed, also added to every file's own mode, so
    /// e.g. 0666 keeps all files writable by any local user. Without it, files
    /// whose mode comes from the Hub stay readable by all; 0600 turns that off.
    #[arg(long, value_parser = parse_mode)]
    pub file_mode: Option<u16>,

    /// Mount in read-only mode (no writes allowed)
    #[arg(long, default_value_t = false)]
    pub read_only: bool,

    /// Use staging files + async flush for writes (supports random writes and seek).
    /// Default mode is append-only with synchronous close.
    #[arg(long, default_value_t = false)]
    pub advanced_writes: bool,

    /// Interval in seconds for polling remote changes (0 to disable).
    #[arg(long, default_value_t = 30)]
    pub poll_interval_secs: u64,

    /// Maximum number of concurrent tree-listing requests per poll round.
    /// Each loaded directory prefix issues one Hub API request; this cap
    /// prevents thundering-herd bursts on large mounts (e.g. transformers/docs)
    /// and is the main knob to throttle hf-mount's load on the Hub `/api`
    /// endpoint. Lower it in shared environments (e.g. Spaces) where many
    /// mounts poll in parallel.
    #[arg(long, default_value_t = 4, value_parser = clap::value_parser!(u32).range(1..))]
    pub poll_listing_concurrency: u32,

    /// Subscribe to the Hub's bucket live-follow event stream (SSE) so remote
    /// changes are applied as they happen instead of waiting for the next
    /// poll round. Falls back to interval polling automatically when the Hub
    /// doesn't serve the feed (older deployments, repo mounts). Works with
    /// `--poll-interval-secs 0` too (no fallback then). Disable with
    /// `--live-follow=false`.
    #[arg(long, default_value_t = true, action = clap::ArgAction::Set)]
    pub live_follow: bool,

    /// Maximum size in bytes for the on-disk chunk cache.
    #[arg(long, default_value_t = 10_000_000_000)]
    pub cache_size: u64,

    /// Maximum size in bytes for staging files (advanced writes).
    /// When exceeded, flushed staging files are garbage-collected to reclaim
    /// disk space. When not exceeded, staging files persist as a local cache
    /// for fast read-after-write. 0 = unlimited (no GC).
    #[arg(long, default_value_t = 0)]
    pub max_staging_size: u64,

    /// Disable the on-disk chunk cache. Every read fetches data from
    /// HF storage (no local disk caching between reads). Useful for
    /// benchmarking without cache effects.
    #[arg(long, default_value_t = false)]
    pub no_disk_cache: bool,

    /// Disk cache layer. `chunk` (default) uses xet-core's xorb-range cache;
    /// `file` uses a whole-file cache addressed by xet hash, sidestepping
    /// chunk-range fragmentation on warm reloads. The two are mutually
    /// exclusive — selecting `file` disables the chunk cache.
    #[arg(long, value_enum, default_value_t = CacheMode::Chunk)]
    pub cache_mode: CacheMode,

    /// Bypass the kernel page cache (FOPEN_DIRECT_IO). Every read goes
    /// through the FUSE handler instead of being served from cached pages.
    /// Useful for benchmarking; not recommended for production (disables
    /// efficient mmap caching).
    #[arg(long, default_value_t = false)]
    pub direct_io: bool,

    /// Kernel metadata cache TTL in milliseconds. Controls how long file
    /// attributes are trusted before re-checking via HEAD. Lower values
    /// give fresher metadata but increase latency on directory traversals
    /// (e.g. `du`, `find`, `ls -lR`) since each file lookup triggers a
    /// HEAD request after the TTL expires.
    #[arg(long, default_value_t = 10_000)]
    pub metadata_ttl_ms: u64,

    /// Always HEAD on every lookup (skip in-memory TTL cache).
    #[arg(long, default_value_t = false)]
    pub metadata_ttl_minimal: bool,

    /// How long a lookup miss (ENOENT) is remembered before the path is
    /// re-probed on the Hub, in milliseconds. This is a rate limit on HEAD
    /// requests for missing paths, and the upper bound on how long a file
    /// added remotely stays hidden from a client that probed it too early.
    #[arg(long, default_value_t = 1_000)]
    pub negative_ttl_ms: u64,

    /// Maximum number of FUSE worker threads
    #[arg(long, default_value_t = 16)]
    pub max_threads: usize,

    /// Maximum time (ms) a remote fetch may wait for its next chunk of data.
    /// A fetch that stalls longer (e.g. on a hung CDN connection) is cancelled
    /// and retried, and after its last attempt the reads that wait for its
    /// data fail with EIO instead of hanging forever. While other fetches of
    /// the mount receive data, a fetch waits in line up to four times longer.
    /// 0 disables the timeout (legacy unbounded behaviour).
    #[arg(long, default_value_t = 30_000)]
    pub read_fetch_timeout_ms: u64,

    /// Memory for read-ahead, shared by the files open on the mount, in MiB.
    /// Files read at once split it, and one file holds at most 512 MiB of
    /// it. Lower it where the daemon has a tight memory limit (with
    /// HF_XET_RECONSTRUCTION_DOWNLOAD_BUFFER_LIMIT, which bounds the download
    /// buffers of xet-core).
    #[arg(long, default_value_t = 1024)]
    pub read_ahead_mb: u64,

    /// Reconstruction plans from one CAS request per GiB of a file read, instead
    /// of three per 32 MiB fetch: hf-mount asks for the plan and the chunk layout
    /// of a 1 GiB window and derives the plans inside it. `check` derives them,
    /// compares them with the plans CAS returns, logs any difference, and uses
    /// the CAS plans. Plans stay exact when CAS does not serve chunk layouts.
    #[arg(long, value_enum, default_value_t = WindowPlansMode::Off)]
    pub window_plans: WindowPlansMode,

    /// Flush debounce delay in milliseconds. After the first dirty file is
    /// enqueued, the flush batch waits this long for more writes before firing.
    #[arg(long, default_value_t = 2_000)]
    pub flush_debounce_ms: u64,

    /// Advanced writes: also flush open dirty files every N milliseconds, so
    /// a long-lived writer (a training log, an incrementally written
    /// checkpoint) publishes without closing the file. Each cycle re-uploads
    /// the whole staging file (CAS dedup keeps the network cost to the new
    /// chunks) and may publish a partially written file. 0 disables (flush
    /// on close/fsync only).
    #[arg(long, default_value_t = 0)]
    pub flush_interval_ms: u64,

    /// Maximum flush batch window in milliseconds. A dirty file will be flushed
    /// within this time regardless of ongoing writes resetting the debounce.
    #[arg(long, default_value_t = 30_000)]
    pub flush_max_batch_window_ms: u64,

    /// Maximum time (ms) the SIGTERM shutdown drain may spend flushing dirty
    /// data before abandoning it to guarantee the process exits. MUST be set
    /// below the pod's terminationGracePeriodSeconds: an unbounded drain on a
    /// slow Hub/CAS backend keeps the FUSE connection alive past grace, leaving
    /// processes blocked on the mount unkillable and stranding the pod.
    #[arg(long, default_value_t = 45_000)]
    pub flush_shutdown_timeout_ms: u64,

    /// Disable filtering of OS junk files (.DS_Store, Thumbs.db, etc.).
    /// By default these files are rejected on create/mkdir/rename.
    #[arg(long, default_value_t = false)]
    pub no_filter_os_files: bool,

    /// Restrict mount access to the mounting user only (FUSE only).
    /// By default all users can access the mount.
    /// When not set, requires `user_allow_other` in /etc/fuse.conf on Linux.
    #[arg(long, default_value_t = false)]
    pub fuse_owner_only: bool,

    /// Soft cap on the number of inodes kept in memory. When exceeded, a
    /// background task asks the kernel (via FUSE `notify_inval_entry`) to
    /// drop the oldest-touched dentries so `forget()` fires and we can
    /// evict them. 0 disables the evictor (unbounded growth). Recommended:
    /// set below the working set you'd see under a full-tree scrape.
    #[arg(long, default_value_t = 0)]
    pub inode_soft_limit: usize,

    /// Interval in milliseconds between LRU evictor sweeps. Only matters
    /// when `--inode-soft-limit > 0`.
    #[arg(long, default_value_t = 5_000)]
    pub lru_sweep_interval_ms: u64,

    /// Enable overlay mode. The mount point directory serves as the local
    /// layer: pre-existing local files are visible through the mount, except
    /// symlinks, which are skipped/hidden. New writes persist there in their
    /// original path layout. Reads merge local files with remote bucket or
    /// repo contents (local takes precedence). Implies --advanced-writes.
    /// Writes are never pushed to remote.
    #[arg(long, default_value_t = false)]
    pub overlay: bool,
}

/// CLI args for the foreground FUSE/NFS binaries.
#[derive(Parser)]
#[command(about = "Mount a HuggingFace bucket or repo as a filesystem", version)]
pub struct Args {
    #[command(subcommand)]
    pub source: Source,

    #[command(flatten)]
    pub options: MountOptions,

    /// Serve local disk cache counters (hits, misses, bytes) in the
    /// Prometheus text format on `http://<addr>/metrics`, e.g.
    /// `127.0.0.1:9100`. Off by default.
    #[arg(long)]
    pub metrics_addr: Option<std::net::SocketAddr>,
}

/// Everything needed to run a mount backend (FUSE or NFS).
pub struct MountSetup {
    pub runtime: tokio::runtime::Handle,
    /// Owned runtime, kept alive for the lifetime of this MountSetup. `None`
    /// when the runtime is owned externally (sidecar mode shares one runtime
    /// across all volumes — see `build_with_runtime`).
    _owned_runtime: Option<tokio::runtime::Runtime>,
    pub virtual_fs: Arc<VirtualFs>,
    pub mount_point: PathBuf,
    pub read_only: bool,
    pub advanced_writes: bool,
    pub direct_io: bool,
    pub metadata_ttl: std::time::Duration,
    pub max_threads: usize,
    pub metadata_ttl_ms: u64,
    pub fuse_owner_only: bool,
}

// ── Tracing + env vars (no threads) ──────────────────────────────────

/// Upper bound on xet-core's adaptive upload concurrency. Each in-flight
/// upload pins one serialized ~64MiB xorb in memory, so xet-core's default
/// max of 64 lets a stalled CAS pin up to ~4GiB and get the FUSE daemon
/// OOM-killed mid-write. 8 × 64MiB bounds that backlog at ~512MiB while
/// still saturating healthy links. Set via env in `init_tracing` and read
/// back from the effective config to catch upstream env renames.
const XET_UPLOAD_CONCURRENCY_CAP: usize = 8;

/// Whether the user pinned a fixed upload concurrency, which the adaptive
/// cap must not override.
fn user_fixed_upload_concurrency() -> bool {
    std::env::var("HF_XET_FIXED_UPLOAD_CONCURRENCY").is_ok()
}

/// Whether the default for `key` must stay unset because the user pinned a
/// fixed concurrency (`is_set` tells which variables are set). xet-runtime
/// consults the HF_XET_FIXED_* aliases only when the canonical AC variables
/// are absent: defaulting the canonical names would silently turn a fixed
/// concurrency into an adaptive one.
fn defers_to_fixed_concurrency(key: &str, is_set: impl Fn(&str) -> bool) -> bool {
    (key.contains("UPLOAD_CONCURRENCY") && is_set("HF_XET_FIXED_UPLOAD_CONCURRENCY"))
        || (key.contains("DOWNLOAD_CONCURRENCY") && is_set("HF_XET_FIXED_DOWNLOAD_CONCURRENCY"))
}

/// xet-core settings tuned for interactive FUSE reads (not batch downloads),
/// applied as env defaults by `init_tracing`. xet-core ignores a value it
/// cannot parse, so durations need a unit (`30s`, not `30`).
fn xet_env_defaults(upload_cap: &str) -> Vec<(&'static str, &str)> {
    vec![
        ("HF_XET_CLIENT_AC_INITIAL_DOWNLOAD_CONCURRENCY", "16"),
        // Let the adaptive controller scale far enough to saturate fast links
        // under many concurrent readers (xet-core's default cap is 64).
        ("HF_XET_CLIENT_AC_MAX_DOWNLOAD_CONCURRENCY", "124"),
        ("HF_XET_CLIENT_AC_MIN_BYTES_REQUIRED_FOR_ADJUSTMENT", "4194304"),
        ("HF_XET_RECONSTRUCTION_MIN_RECONSTRUCTION_FETCH_SIZE", "8388608"),
        ("HF_XET_RECONSTRUCTION_MIN_PREFETCH_BUFFER", "8388608"),
        ("HF_XET_RECONSTRUCTION_TARGET_BLOCK_COMPLETION_TIME", "30s"),
        ("HF_XET_RECONSTRUCTION_DOWNLOAD_BUFFER_SIZE", "134217728"),
        // Downloads in flight across the mount. One fast remote reader alone
        // keeps up to 256 MiB in flight (virtual_fs/remote_reader.rs).
        ("HF_XET_RECONSTRUCTION_DOWNLOAD_BUFFER_LIMIT", "1073741824"),
        // Per-read inactivity timeout for CAS/CDN transfers (resets on every byte
        // received, so slow-but-progressing reads are fine). This governs the
        // DOWNLOAD/reconstruction path (term fetches and whole-file downloads);
        // shard uploads use a separate client with no read_timeout, so this no
        // longer needs to be large for their sake. Keep it short so a stalled
        // read fails fast and frees the FUSE worker thread instead of pinning it
        // for minutes — a long value here is what let stalled reads accumulate
        // and wedge the mount.
        ("HF_XET_CLIENT_READ_TIMEOUT", "30s"),
        // Upload tuning: skip slow adaptive concurrency ramp-up, but CAP the
        // adaptive controller's upper bound (see XET_UPLOAD_CONCURRENCY_CAP).
        ("HF_XET_CLIENT_AC_INITIAL_UPLOAD_CONCURRENCY", upload_cap),
        ("HF_XET_CLIENT_AC_MAX_UPLOAD_CONCURRENCY", upload_cap),
        // Larger ingestion blocks = fewer CDC calls
        ("HF_XET_DATA_INGESTION_BLOCK_SIZE", "16777216"),
        // Upload sessions await their terminal telemetry document (up to 2 s
        // by default) in finalize(), which a synchronous close() would pay on
        // every write. Send it detached instead: the daemon outlives the POST.
        ("HF_XET_TELEMETRY_FINAL_FLUSH_TIMEOUT", "0s"),
    ]
}

/// Initialize tracing and xet-core env vars.
/// No threads are spawned. Safe to fork() after this returns.
pub fn init_tracing(daemon: bool) {
    // Use RUST_LOG if set, otherwise default to hf_mount=info.
    let filter = if std::env::var("RUST_LOG").is_ok() {
        tracing_subscriber::EnvFilter::from_default_env()
    } else {
        tracing_subscriber::EnvFilter::new("hf_mount=info")
    };
    // Disable ANSI colors when daemonizing (output goes to a log file)
    // or when stderr is not a terminal.
    let ansi = !daemon && std::io::stderr().is_terminal();
    if std::env::var("RUST_LOG_FORMAT").as_deref() == Ok("json") {
        tracing_subscriber::fmt().json().with_env_filter(filter).init();
    } else {
        tracing_subscriber::fmt().with_env_filter(filter).with_ansi(ansi).init();
    }

    let upload_cap = XET_UPLOAD_CONCURRENCY_CAP.to_string();
    for (k, v) in xet_env_defaults(&upload_cap) {
        if defers_to_fixed_concurrency(k, |name| std::env::var(name).is_ok()) {
            continue;
        }
        if std::env::var(k).is_err() {
            // SAFETY: called before any threads are spawned.
            unsafe { std::env::set_var(k, v) };
        }
    }
}

// ── Build runtime + VFS (spawns threads) ─────────────────────────────

/// Build a multi-threaded tokio runtime suitable for hf-mount.
///
/// Async tasks live on the heap, so the per-thread stack only needs to fit
/// the deepest sync call. 512 KB is ample and shrinks the per-worker virtual
/// reservation from the 2 MB default.
pub fn build_runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .thread_stack_size(512 * 1024)
        .enable_all()
        .build()
        .expect("Failed to create tokio runtime")
}

/// Build tokio runtime, storage client, Hub client, and VFS.
/// `is_nfs` controls whether advanced writes are forced (NFS has no open/close).
///
/// Owns the runtime it creates. Use `build_with_runtime` to share one runtime
/// across multiple volumes (sidecar mode).
pub fn build(source: Source, options: MountOptions, is_nfs: bool) -> MountSetup {
    let runtime = build_runtime();
    let mut setup = build_with_runtime(source, options, is_nfs, runtime.handle().clone());
    setup._owned_runtime = Some(runtime);
    setup
}

/// Like `build`, but reuses an externally-owned runtime. The caller must keep
/// the corresponding `Runtime` alive for at least as long as the returned
/// `MountSetup`.
pub fn build_with_runtime(
    source: Source,
    options: MountOptions,
    is_nfs: bool,
    runtime: tokio::runtime::Handle,
) -> MountSetup {
    let (mount_point, source_kind, path_prefix) = match source {
        Source::Bucket { bucket_id, mount_point } => {
            let (id, prefix) = split_path_prefix(&bucket_id).unwrap_or_else(|e| panic!("invalid bucket path: {e}"));
            (
                mount_point,
                SourceKind::Bucket {
                    bucket_id: id.to_string(),
                },
                prefix.to_string(),
            )
        }
        Source::Repo {
            repo_id,
            mount_point,
            revision,
        } => {
            let (repo_type, rest) = parse_repo_id(&repo_id);
            let (id, prefix) = split_path_prefix(&rest).unwrap_or_else(|e| panic!("invalid repo path: {e}"));
            (
                mount_point,
                SourceKind::Repo {
                    repo_id: id.to_string(),
                    repo_type,
                    revision,
                },
                prefix.to_string(),
            )
        }
    };

    let backend = if is_nfs { "nfs" } else { "fuse" };
    let hub_client = runtime.block_on(async {
        retry_startup("Hub client init", || {
            HubApiClient::from_source(
                &options.hub_endpoint,
                options.hf_token.as_deref(),
                options.token_file.clone(),
                source_kind.clone(),
                path_prefix.clone(),
                backend,
            )
        })
        .await
        .unwrap_or_else(|e| panic!("Failed to initialize Hub client: {e}"))
    });

    if options.overlay && options.read_only {
        panic!(
            "--overlay with --read-only is pointless: overlay enables local writes, --read-only disables them. Use --read-only alone instead."
        );
    }

    let read_only = (options.read_only || hub_client.is_repo()) && !options.overlay;
    if hub_client.is_repo() && !options.read_only && !options.overlay {
        info!("Repo mounts are always read-only");
    }

    // Validate that the subfolder exists on the remote, but only for read-only
    // mounts. A bucket subfolder cannot be distinguished from a non-existent
    // one (both list as empty), so failing here would block the legitimate
    // case of mounting an empty/new subfolder to write into it. For write
    // mounts the folder is created by writing, so we skip the check entirely.
    // For read-only mounts a missing prefix just yields an empty mount, so we
    // warn instead of panicking the sidecar.
    if read_only && !hub_client.path_prefix().is_empty() {
        runtime.block_on(async {
            if let Err(e) = hub_client.validate_path_prefix().await {
                warn!("{e}");
            }
        });
    }

    // Overlay: local writes allowed, but no remote write token/upload.
    let remote_read_only = read_only || options.overlay;
    let refresher = hub_client.token_refresher(remote_read_only);
    let xet_ctx = XetContext::default().expect("Failed to create XetContext");
    // The memory ceiling of the write path depends on the upload-concurrency
    // cap set via env in `apply_xet_env_defaults`. The env names are owned by
    // xet-core: if one is ever renamed upstream, the cap silently stops
    // applying. Read back the effective value so that drift is loud instead
    // of resurfacing as unbounded RSS under a stalled CAS.
    if !user_fixed_upload_concurrency() && xet_ctx.config.client.ac_max_upload_concurrency > XET_UPLOAD_CONCURRENCY_CAP
    {
        warn!(
            "xet upload concurrency cap not applied (effective max {}); write-path memory \
             is not bounded — the HF_XET_CLIENT_AC_* env names may have changed upstream",
            xet_ctx.config.client.ac_max_upload_concurrency
        );
    }
    let cas_config = build_cas_config(&xet_ctx, &runtime, &refresher);

    // Ensure cache directory exists and is writable (needed for staging even without chunk cache).
    std::fs::create_dir_all(&options.cache_dir)
        .unwrap_or_else(|e| panic!("Failed to create cache dir {:?}: {e}", options.cache_dir));

    // The chunk cache and the whole-file cache are mutually exclusive: when
    // `cache_mode=file` we explicitly disable xet-core's chunk_cache so we
    // don't pay disk for both layers.
    if options.cache_mode == CacheMode::File && options.no_disk_cache {
        warn!(
            "--no-disk-cache overrides --cache-mode=file: both disk caches are disabled, every read \
             will go through CAS"
        );
    }
    let file_cache = if options.cache_mode == CacheMode::File && !options.no_disk_cache {
        Some(FileCache::new(&options.cache_dir, options.cache_size).expect("Failed to create file cache"))
    } else {
        None
    };

    let (xorb_cache, chunk_stats) = if options.no_disk_cache || file_cache.is_some() {
        (None, None)
    } else {
        let xorbs_dir = options.cache_dir.join("xorbs");
        std::fs::create_dir_all(&xorbs_dir)
            .unwrap_or_else(|e| panic!("Failed to create xorbs dir {:?}: {e}", xorbs_dir));
        let config = CacheConfig {
            cache_directory: xorbs_dir,
            cache_size: options.cache_size,
        };
        let cache = get_cache(&xet_ctx.config, &config).expect("Failed to create chunk cache");
        let stats = Arc::new(CacheStats::default());
        metrics::register(hub_client.source().to_string(), "chunk", stats.clone());
        (
            Some(CountingChunkCache::new(cache, stats.clone()) as Arc<dyn ChunkCache>),
            Some(stats),
        )
    };
    if let Some(fc) = &file_cache {
        metrics::register(hub_client.source().to_string(), "file", fc.stats.clone());
    }
    let miss_stats = chunk_stats.or_else(|| file_cache.as_ref().map(|fc| fc.stats.clone()));

    let raw_client = runtime
        .block_on(create_remote_client(
            &cas_config,
            &uuid::Uuid::new_v4().to_string(),
            false,
        ))
        .expect("Failed to create storage client");
    let window_plans = (options.window_plans != WindowPlansMode::Off)
        .then(|| WindowPlans::new(Arc::new(raw_client.clone()), options.window_plans));
    let cached_client = CachedXetClient::with_window_plans(raw_client, window_plans.clone(), miss_stats);
    let download_session = FileDownloadSession::from_client(&xet_ctx, cached_client.clone(), xorb_cache.clone());
    let upload_config = if remote_read_only { None } else { Some(cas_config) };
    let xet_sessions = XetSessions::new(
        xet_ctx,
        download_session,
        upload_config,
        cached_client,
        xorb_cache,
        window_plans,
    );

    let advanced_writes = options.advanced_writes || options.overlay || (is_nfs && !read_only);

    // A previous FUSE daemon may have died (OOM kill, crash) leaving a dead
    // mount at the mount point: every stat() on it returns ENOTCONN, which
    // would fail create_dir_all (below and in the overlay block) and the
    // mount itself, crash-looping the restarted container until someone
    // cleans the corpse up. Detach it so a fresh session can mount over a
    // clean path. Must run before the overlay pre-mount fd is opened.
    #[cfg(unix)]
    detach_dead_mount(&mount_point);

    // Overlay: open a pre-mount fd to the mount point directory. The fd is
    // held by OverlayBacking so overlay-local filesystem ops can stay rooted
    // at the covered directory after mount.
    let overlay_fd = if options.overlay {
        std::fs::create_dir_all(&mount_point)
            .unwrap_or_else(|e| panic!("Failed to create mount point {:?} for overlay: {e}", mount_point));
        Some(
            std::fs::File::open(&mount_point)
                .unwrap_or_else(|e| panic!("Failed to open mount point {:?} for overlay: {e}", mount_point)),
        )
    } else {
        None
    };

    let overlay_backing = overlay_fd.map(OverlayBacking::new);

    // Repos need a staging dir for HTTP download cache (open_readonly),
    // even when advanced_writes is disabled.
    let staging_dir = if advanced_writes || hub_client.is_repo() {
        Some(StagingDir::new(&options.cache_dir, options.max_staging_size))
    } else {
        None
    };

    let (default_uid, default_gid) = default_owner();
    let uid = options.uid.unwrap_or(default_uid);
    let gid = options.gid.unwrap_or(default_gid);

    // Ignore AlreadyExists: the directory may already exist from a previous
    // (possibly stale) mount. FUSE/NFS will fail at mount time if it's actually busy.
    if let Err(e) = std::fs::create_dir_all(&mount_point)
        && e.kind() != std::io::ErrorKind::AlreadyExists
    {
        panic!("Failed to create mount point {:?}: {e}", mount_point);
    }

    if is_nfs && options.direct_io {
        info!("--direct-io is ignored for NFS mounts (no NFS equivalent)");
    }
    if options.flush_interval_ms > 0 && (!advanced_writes || options.overlay) {
        panic!(
            "--flush-interval-ms requires --advanced-writes and no --overlay: streaming writes commit on close only, overlay writes never reach the Hub"
        );
    }

    let backend_name = if is_nfs { "nfs" } else { "fuse" };
    let subfolder_info = if hub_client.path_prefix().is_empty() {
        String::new()
    } else {
        format!(" (subfolder: {})", hub_client.path_prefix())
    };
    let access_mode = if options.overlay {
        "overlay: remote read-only, local writes enabled"
    } else if read_only {
        "read-only"
    } else {
        "read-write"
    };
    info!(
        "Mounting {}{} at {:?} ({}, backend={})",
        hub_client.source(),
        subfolder_info,
        mount_point,
        access_mode,
        backend_name,
    );
    info!(
        "Config: advanced_writes={} overlay={} remote_read_only={} direct_io={} poll_interval={}s \
         poll_listing_concurrency={} live_follow={} metadata_ttl={}ms negative_ttl={}ms \
         cache_dir={:?} cache_size={} no_disk_cache={} cache_mode={:?} max_staging_size={} max_threads={} \
         flush_debounce={}ms flush_max_batch={}ms read_fetch_timeout={}ms read_ahead={}MiB uid={} gid={} \
         dir_mode={:04o} file_mode={} filter_os_files={}",
        advanced_writes,
        options.overlay,
        remote_read_only,
        options.direct_io,
        options.poll_interval_secs,
        options.poll_listing_concurrency,
        options.live_follow,
        options.metadata_ttl_ms,
        options.negative_ttl_ms,
        options.cache_dir,
        options.cache_size,
        options.no_disk_cache,
        options.cache_mode,
        options.max_staging_size,
        options.max_threads,
        options.flush_debounce_ms,
        options.flush_max_batch_window_ms,
        options.read_fetch_timeout_ms,
        options.read_ahead_mb,
        uid,
        gid,
        options.dir_mode,
        options
            .file_mode
            .map_or_else(|| "default".to_string(), |mode| format!("{mode:04o}")),
        !options.no_filter_os_files,
    );

    let metadata_ttl = std::time::Duration::from_millis(options.metadata_ttl_ms);

    let virtual_fs = VirtualFs::new(
        runtime.clone(),
        hub_client,
        xet_sessions,
        staging_dir,
        file_cache,
        overlay_backing,
        VfsConfig {
            read_only,
            advanced_writes,
            uid,
            gid,
            dir_mode: options.dir_mode,
            file_mode: options.file_mode,
            poll_interval_secs: options.poll_interval_secs,
            poll_listing_concurrency: options.poll_listing_concurrency as usize,
            live_follow: options.live_follow,
            metadata_ttl,
            negative_ttl: std::time::Duration::from_millis(options.negative_ttl_ms),
            serve_lookup_from_cache: !options.metadata_ttl_minimal,
            filter_os_files: !options.no_filter_os_files,
            direct_io: options.direct_io && !is_nfs,
            flush_debounce: std::time::Duration::from_millis(options.flush_debounce_ms),
            flush_max_batch_window: std::time::Duration::from_millis(options.flush_max_batch_window_ms),
            flush_interval: std::time::Duration::from_millis(options.flush_interval_ms),
            flush_shutdown_timeout: std::time::Duration::from_millis(options.flush_shutdown_timeout_ms),
            read_fetch_timeout: std::time::Duration::from_millis(options.read_fetch_timeout_ms),
            read_ahead_bytes: options.read_ahead_mb * 1_048_576,
            // NFS clients use inode numbers as stable file IDs; evicting an
            // inode the client still holds would surface as NFS3ERR_STALE on
            // its next RPC. The eviction safety hooks (forget / inval_entry)
            // only exist on the FUSE side, so force the limit off here.
            inode_soft_limit: if is_nfs { 0 } else { options.inode_soft_limit },
            lru_sweep_interval: std::time::Duration::from_millis(options.lru_sweep_interval_ms),
        },
    );

    MountSetup {
        runtime,
        _owned_runtime: None,
        virtual_fs,
        mount_point,
        read_only,
        advanced_writes,
        direct_io: options.direct_io,
        metadata_ttl,
        max_threads: options.max_threads,
        metadata_ttl_ms: options.metadata_ttl_ms,
        fuse_owner_only: options.fuse_owner_only,
    }
}

// ── Combined entry point (foreground binaries) ──────────────────────

/// Parse CLI args, build VFS and all dependencies.
/// `is_nfs` controls whether advanced writes are forced (NFS has no open/close).
pub fn setup(is_nfs: bool) -> MountSetup {
    raise_fd_limit();
    let args = Args::parse();
    init_tracing(false);
    let setup = build(args.source, args.options, is_nfs);
    if let Some(addr) = args.metrics_addr {
        start_metrics(&setup.runtime, addr);
    }
    setup
}

/// Serve the cache counters on `addr`. A failure is logged, not fatal: the
/// mounts of the process keep working without metrics.
pub fn start_metrics(runtime: &tokio::runtime::Handle, addr: std::net::SocketAddr) {
    if let Err(e) = runtime.block_on(metrics::start(addr)) {
        tracing::error!("Failed to serve metrics on {addr}, continuing without them: {e}");
    }
}

/// Try to raise the soft file descriptor limit to avoid "Too many open files"
/// errors during large batch operations. Most FUSE/NFS filesystems do this.
/// No-op on Windows (handle limits are per-process and effectively unbounded).
pub fn raise_fd_limit() {
    #[cfg(unix)]
    {
        const TARGET_NOFILE: u64 = 65536;
        let mut rlim = libc::rlimit {
            rlim_cur: 0,
            rlim_max: 0,
        };
        // SAFETY: rlim is a plain C struct, getrlimit/setrlimit are standard POSIX.
        if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut rlim) } != 0 || rlim.rlim_cur >= TARGET_NOFILE {
            return;
        }
        rlim.rlim_cur = TARGET_NOFILE.min(rlim.rlim_max);
        if unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &rlim) } != 0 {
            eprintln!("warning: failed to raise file descriptor limit to {TARGET_NOFILE}");
        }
    }
}

/// Detect and lazily detach a dead FUSE mount left at `path` by a crashed
/// predecessor. A healthy path stats fine; a dead FUSE mountpoint fails with
/// ENOTCONN or EIO (the "corrupted mount" errnos k8s mount-utils also keys
/// on). Detaching is safe for consumers: bind mounts made from this path
/// reference the superblock directly and keep working.
#[cfg(unix)]
fn detach_dead_mount(path: &Path) {
    let Err(e) = std::fs::metadata(path) else { return };
    if !matches!(e.raw_os_error(), Some(libc::ENOTCONN) | Some(libc::EIO)) {
        return;
    }
    // Both errnos can also come from a foreign filesystem at this path (a
    // disconnected third-party FUSE mount, an NFS outage, a failing disk
    // behind a bind mount) — MNT_DETACH would tear down a mount that isn't
    // ours. Only detach when the mount table shows an hf-mount as the
    // active (topmost) mount at exactly this path.
    if !hf_mount_mounted_at(path) {
        warn!(
            "Mount point {:?} fails stat ({}) but the mount table shows no hf-mount there; leaving it alone",
            path, e
        );
        return;
    }
    warn!(
        "Dead mount detected at {:?} ({}); detaching it before mounting",
        path, e
    );
    if !unmount_fuse(path) {
        warn!("Failed to detach dead mount at {:?}; mount may fail", path);
    }
}

/// Whether the mount table shows an hf-mount FUSE mount as the active mount
/// at exactly `path`. Fail-closed: an unreadable mount table does not
/// authorize a detach.
#[cfg(target_os = "linux")]
fn hf_mount_mounted_at(path: &Path) -> bool {
    // Not read_to_string: a single non-UTF-8 mount path elsewhere in the
    // table would fail the whole read. Lossy conversion keeps our (UTF-8)
    // target comparable.
    let Ok(mountinfo) = std::fs::read("/proc/self/mountinfo") else {
        return false;
    };
    let Some(target) = resolve_mount_path(path) else {
        return false;
    };
    mountinfo_has_hf_mount(&String::from_utf8_lossy(&mountinfo), &target)
}

/// Resolve the configured mount point to the path the kernel (and thus
/// mountinfo) uses for it: trailing separators and `.` dropped, symlinks
/// and `..` in the ancestors resolved through the filesystem — a lexical
/// `..` collapse would name a different directory than the syscall when an
/// ancestor is a symlink. The mount point itself stats with an error, so
/// only its parent is canonicalized. `None` (fail closed) when the last
/// component is not a plain name or the parent cannot be resolved.
#[cfg(any(target_os = "linux", test))]
fn resolve_mount_path(path: &Path) -> Option<PathBuf> {
    let absolute: PathBuf = std::path::absolute(path).ok()?.components().collect();
    let name = absolute.file_name()?;
    let parent = std::fs::canonicalize(absolute.parent()?).ok()?;
    Some(parent.join(name))
}

/// No mount table to consult off Linux: fail closed (the dead-mount recovery
/// is a Kubernetes concern; macOS is a development platform).
#[cfg(all(unix, not(target_os = "linux")))]
fn hf_mount_mounted_at(_path: &Path) -> bool {
    false
}

/// Parse /proc/self/mountinfo content: is the active mount at exactly
/// `target` (already resolved, see `resolve_mount_path`) an hf-mount FUSE
/// mount? Mounts can be stacked on one path and `umount2` detaches the
/// visible (topmost) one, so a foreign filesystem overmounted on a dead
/// hf-mount must not get detached in its place. Line order is not stacking
/// order (a moved mount keeps its position), so the topmost is found by
/// topology: the entry at the path that no other entry at the path has as
/// parent. Anything ambiguous fails closed. Direct mounts show as fstype
/// "fuse" with source `FS_NAME` (fuser FSName); mountpod-mode mounts made
/// by the CSI helper show as fstype `fuse.<FS_NAME>`.
#[cfg(any(target_os = "linux", test))]
fn mountinfo_has_hf_mount(mountinfo: &str, target: &Path) -> bool {
    let target = target.to_string_lossy();
    // Fields: ID PARENT major:minor root MOUNT-POINT options... - FSTYPE SOURCE super_opts
    // (mount points octal-escape whitespace and backslash).
    let at_target: Vec<(&str, &str, &str, &str)> = mountinfo
        .lines()
        .filter_map(|line| {
            let mut fields = line.split(' ');
            let (id, parent) = (fields.next()?, fields.next()?);
            let mount_point = fields.nth(2)?;
            let unescaped = mount_point
                .replace("\\040", " ")
                .replace("\\011", "\t")
                .replace("\\012", "\n")
                .replace("\\134", "\\");
            if unescaped != target {
                return None;
            }
            let mut after_separator = fields.skip_while(|field| *field != "-").skip(1);
            Some((id, parent, after_separator.next()?, after_separator.next()?))
        })
        .collect();
    let mut topmost = at_target
        .iter()
        .filter(|(id, ..)| !at_target.iter().any(|(_, parent, ..)| parent == id));
    let (Some((_, _, fstype, source)), None) = (topmost.next(), topmost.next()) else {
        return false;
    };
    fstype.strip_prefix("fuse.") == Some(FS_NAME) || (fstype.starts_with("fuse") && source == &FS_NAME)
}

/// Retry window for Hub calls made during mount startup, before the FUSE
/// mount exists. A per-user 429 storm can outlast a single `send_with_retry`;
/// panicking here crash-loops the mount pod/sidecar and resets all startup
/// progress. Keep retrying transient failures for up to this window instead,
/// sleeping what the server asked for (`Error::retry_after`) when it said,
/// so the startup retries don't feed the storm they are waiting out.
const STARTUP_RETRY_DEADLINE: Duration = Duration::from_secs(300);

async fn retry_startup<T, Fut>(what: &str, attempt: impl Fn() -> Fut) -> crate::error::Result<T>
where
    Fut: std::future::Future<Output = crate::error::Result<T>>,
{
    let start = std::time::Instant::now();
    let mut attempt_no: u32 = 0;
    loop {
        // An attempt is itself several requests with internal retries; bound
        // it too, or the last one can overrun the deadline by minutes.
        let remaining = STARTUP_RETRY_DEADLINE.saturating_sub(start.elapsed());
        let Ok(result) = tokio::time::timeout(remaining, attempt()).await else {
            return Err(crate::error::Error::hub(format!(
                "{what}: still failing after {STARTUP_RETRY_DEADLINE:?} of transient errors"
            )));
        };
        let e = match result {
            Ok(v) => return Ok(v),
            Err(e) if !e.is_transient() => return Err(e),
            Err(e) => e,
        };
        attempt_no += 1;
        // Decide before sleeping so the deadline exit still carries the last
        // Hub error (status, endpoint) instead of a synthetic message. The
        // delay is never zero (t=0 hints parse as None), so this also covers
        // an already-consumed deadline.
        let delay = match (e.status(), e.retry_after()) {
            (Some(429), Some(reset)) => reset,
            (_, hint) => hint
                .unwrap_or_else(|| crate::hub_api::retry_delay(attempt_no))
                .min(crate::hub_api::MAX_RETRY_DELAY),
        };
        let remaining = STARTUP_RETRY_DEADLINE.saturating_sub(start.elapsed());
        if delay >= remaining {
            return Err(e);
        }
        warn!("{what}: transient startup failure ({e}); retrying in {delay:?} (deadline in {remaining:?})");
        tokio::time::sleep(delay).await;
    }
}

/// The owner reported for files when `--uid`/`--gid` are not set.
#[cfg(unix)]
fn default_owner() -> (u32, u32) {
    // SAFETY: getuid and getgid are thread-safe POSIX calls with no preconditions.
    unsafe { (libc::getuid(), libc::getgid()) }
}

/// The anonymous id the Windows NFS client mounts with (its default -2), so
/// files are owned by the client that writes them.
#[cfg(not(unix))]
fn default_owner() -> (u32, u32) {
    (u32::MAX - 1, u32::MAX - 1)
}

fn build_cas_config(
    ctx: &XetContext,
    runtime: &tokio::runtime::Handle,
    refresher: &Arc<HubTokenRefresher>,
) -> Arc<TranslatorConfig> {
    let jwt = runtime
        .block_on(retry_startup("storage token", || refresher.fetch_initial()))
        .unwrap_or_else(|e| panic!("Failed to get storage token: {e}"));
    info!("Got storage token for endpoint: {}", jwt.cas_url);
    Arc::new(
        default_config(
            ctx,
            jwt.cas_url,
            Some((jwt.access_token, jwt.exp)),
            Some(refresher.clone()),
            None,
        )
        .unwrap_or_else(|e| panic!("Failed to build TranslatorConfig: {e}")),
    )
}

/// Trigger FUSE unmount. Returns `true` on success. Uses libc as primary
/// method (no external process dependency), then falls back to fusermount/umount.
#[cfg(unix)]
pub(crate) fn unmount_fuse(mount_point: &Path) -> bool {
    use std::ffi::CString;

    let c_path = CString::new(mount_point.to_string_lossy().as_bytes()).ok();

    // Try libc unmount first.
    if let Some(ref c_path) = c_path {
        #[cfg(target_os = "linux")]
        {
            // MNT_DETACH: lazy unmount, detaches immediately.
            if unsafe { libc::umount2(c_path.as_ptr(), libc::MNT_DETACH) } == 0 {
                return true;
            }
        }
        #[cfg(target_os = "macos")]
        {
            // MNT_FORCE: force unmount even with open files.
            if unsafe { libc::unmount(c_path.as_ptr(), libc::MNT_FORCE) } == 0 {
                return true;
            }
        }
    }

    // Fallback: external command. Try fusermount3 first (FUSE3), then fusermount.
    #[cfg(target_os = "linux")]
    let cmd_ok = Command::new("fusermount3")
        .args(["-u", "-z", &mount_point.to_string_lossy()])
        .status()
        .is_ok_and(|s| s.success())
        || Command::new("fusermount")
            .args(["-u", "-z", &mount_point.to_string_lossy()])
            .status()
            .is_ok_and(|s| s.success());
    #[cfg(target_os = "macos")]
    let cmd_ok = Command::new("umount")
        .arg(mount_point)
        .status()
        .is_ok_and(|s| s.success());

    if !cmd_ok {
        warn!("Failed to unmount {:?}", mount_point);
        return false;
    }
    true
}

#[cfg(test)]
mod tests {
    use super::{
        XET_UPLOAD_CONCURRENCY_CAP, defers_to_fixed_concurrency, mountinfo_has_hf_mount, parse_mode, validate_revision,
        xet_env_defaults,
    };
    use std::path::Path;
    use xet_runtime::config::XetConfig;

    #[tokio::test]
    async fn startup_returns_rate_limit_error_when_reset_exceeds_deadline() {
        let retry = super::retry_startup::<(), _>("test", || async {
            Err(crate::error::Error::Hub {
                message: "rate limited".into(),
                status: Some(429),
                retry_after: Some(super::STARTUP_RETRY_DEADLINE),
            })
        });
        let err = tokio::time::timeout(std::time::Duration::from_secs(1), retry)
            .await
            .expect("the reset cannot fit in the startup window")
            .unwrap_err();
        assert_eq!(err.status(), Some(429));
    }

    #[test]
    fn mountinfo_matches_hf_mount_mounts_only() {
        let mountinfo = "\
36 25 0:31 / /data/nfs rw,relatime shared:1 - nfs4 10.0.0.1:/export rw,addr=10.0.0.1
37 25 0:32 / /mnt/hf rw,nosuid,nodev shared:2 - fuse hf-mount rw,user_id=0,group_id=0
38 25 0:33 / /mnt/pod rw,nosuid shared:4 - fuse.hf-mount hf-mount rw,user_id=0
39 25 0:35 / /mnt/other rw,relatime - fuse.sshfs user@host:/ rw
40 25 8:1 / /mnt/disk rw,relatime shared:3 - ext4 /dev/sda1 rw
41 25 0:34 / /mnt/with\\040space rw - fuse hf-mount rw
43 42 0:37 / /mnt/stacked rw shared:6 - nfs4 10.0.0.2:/export rw
42 25 0:36 / /mnt/stacked rw shared:5 - fuse.hf-mount hf-mount rw
44 25 0:38 / /mnt/covered rw shared:7 - nfs4 10.0.0.3:/export rw
45 44 0:39 / /mnt/covered rw shared:8 - fuse hf-mount rw
";
        // Direct mount (fuser FSName) and mountpod mount (CSI helper subtype).
        assert!(mountinfo_has_hf_mount(mountinfo, Path::new("/mnt/hf")));
        assert!(mountinfo_has_hf_mount(mountinfo, Path::new("/mnt/pod")));
        assert!(mountinfo_has_hf_mount(mountinfo, Path::new("/mnt/with space")));
        // A foreign FUSE filesystem is not ours.
        assert!(!mountinfo_has_hf_mount(mountinfo, Path::new("/mnt/other")));
        // Non-FUSE filesystems and non-mountpoints must not match.
        assert!(!mountinfo_has_hf_mount(mountinfo, Path::new("/data/nfs")));
        assert!(!mountinfo_has_hf_mount(mountinfo, Path::new("/mnt/disk")));
        assert!(!mountinfo_has_hf_mount(mountinfo, Path::new("/mnt/nothing")));
        // Exact match only — a parent of a mount is not itself one.
        assert!(!mountinfo_has_hf_mount(mountinfo, Path::new("/mnt")));
        // A foreign filesystem overmounted on a dead hf-mount is the active
        // mount: umount2 would detach it, so it must not qualify — even when
        // it is listed before the hf-mount it covers (topology, not order).
        assert!(!mountinfo_has_hf_mount(mountinfo, Path::new("/mnt/stacked")));
        // The reverse stack (hf-mount over a foreign mount) is ours to detach.
        assert!(mountinfo_has_hf_mount(mountinfo, Path::new("/mnt/covered")));
    }

    #[test]
    fn resolve_mount_path_follows_ancestor_symlinks_like_the_kernel() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().canonicalize().unwrap();
        std::fs::create_dir_all(root.join("b/c")).unwrap();
        std::os::unix::fs::symlink(root.join("b/c"), root.join("link")).unwrap();

        // `link/..` is b (through the symlink), not the tmp root as a lexical
        // collapse would say — the kernel resolves it the same way.
        assert_eq!(
            super::resolve_mount_path(&root.join("link/../hf")),
            Some(root.join("b/hf"))
        );
        // Trailing separators and `.` are dropped; the leaf need not exist.
        assert_eq!(
            super::resolve_mount_path(&root.join("b/./hf/")),
            Some(root.join("b/hf"))
        );
        // A leaf that is not a plain name, or an unresolvable parent, fails closed.
        assert_eq!(super::resolve_mount_path(&root.join("b/..")), None);
        assert_eq!(super::resolve_mount_path(&root.join("missing/hf")), None);
    }

    #[test]
    fn parse_mode_accepts_octal_forms() {
        assert_eq!(parse_mode("0755").unwrap(), 0o755);
        assert_eq!(parse_mode("777").unwrap(), 0o777);
        assert_eq!(parse_mode("0o666").unwrap(), 0o666);
        assert_eq!(parse_mode("1777").unwrap(), 0o1777);
    }

    #[test]
    fn parse_mode_rejects_invalid() {
        for bad in ["", "8", "0x1ff", "rwx", "10000"] {
            assert!(parse_mode(bad).is_err(), "should reject {bad:?}");
        }
    }

    #[test]
    fn accepts_plain_refs_and_shas() {
        for ok in [
            "main",
            "v1.0.0",
            "feature/foo",
            "refs/heads/dev",
            "0123456789abcdef0123456789abcdef01234567",
        ] {
            assert!(validate_revision(ok).is_ok(), "should accept {ok:?}");
        }
    }

    #[test]
    fn rejects_query_smuggling() {
        assert!(validate_revision("main?; /usr/bin/id > /tmp/x").is_err());
    }

    #[test]
    fn rejects_shell_and_url_metacharacters() {
        for bad in [
            "a?b", "a#b", "a;b", "a b", "a|b", "a&b", "a`b`", "a$b", "a>b", "a\\b", "",
        ] {
            assert!(validate_revision(bad).is_err(), "should reject {bad:?}");
        }
    }

    #[test]
    fn rejects_chars_outside_allowlist_and_dot_dot() {
        for bad in ["a@b", "a:b", "a~b", "a^b", "a%b", "a+b", "main/../etc"] {
            assert!(validate_revision(bad).is_err(), "should reject {bad:?}");
        }
    }

    /// Each default must parse as its `HF_XET_<GROUP>_<FIELD>` setting: xet-core
    /// ignores a value it cannot parse and a setting it no longer knows.
    #[test]
    fn xet_env_defaults_are_accepted_by_xet_core() {
        let upload_cap = XET_UPLOAD_CONCURRENCY_CAP.to_string();
        let rejected: Vec<String> = xet_env_defaults(&upload_cap)
            .into_iter()
            .filter_map(|(key, value)| {
                let (group, field) = key
                    .strip_prefix("HF_XET_")
                    .and_then(|rest| rest.split_once('_'))
                    .unwrap_or_else(|| panic!("{key} is not HF_XET_<GROUP>_<FIELD>"));
                let path = format!("{}.{}", group.to_lowercase(), field.to_lowercase());
                let result = XetConfig::default().with_config(&path, value);
                result.err().map(|err| format!("{key}={value}: {err}"))
            })
            .collect();
        assert!(rejected.is_empty(), "rejected by xet-core: {rejected:#?}");
    }

    /// A fixed download (or upload) concurrency set by the user keeps the
    /// adaptive defaults of that direction unset, and only of that direction.
    #[test]
    fn fixed_concurrency_keeps_its_direction_defaults_unset() {
        let upload_cap = XET_UPLOAD_CONCURRENCY_CAP.to_string();
        for fixed in ["HF_XET_FIXED_DOWNLOAD_CONCURRENCY", "HF_XET_FIXED_UPLOAD_CONCURRENCY"] {
            let direction = if fixed.contains("DOWNLOAD") {
                "DOWNLOAD"
            } else {
                "UPLOAD"
            };
            for (key, _) in xet_env_defaults(&upload_cap) {
                let deferred = defers_to_fixed_concurrency(key, |name| name == fixed);
                assert_eq!(
                    deferred,
                    key.contains(&format!("{direction}_CONCURRENCY")),
                    "{fixed} and {key}"
                );
            }
        }
        assert!(!defers_to_fixed_concurrency(
            "HF_XET_CLIENT_AC_MAX_DOWNLOAD_CONCURRENCY",
            |_| false
        ));
    }
}
