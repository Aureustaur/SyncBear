pub mod conflicts;
pub mod credentials;
pub mod engine;
pub mod filestatus;
pub mod listing_cache;
pub mod providers;
pub mod timeparse;
pub mod trash;
pub mod update_check;
pub mod watcher;

pub use conflicts::{
    parse_conflict_filename, resolve_conflict, scan_pair_conflicts, BulkConflictChoice,
    ConflictRecord, ConflictResolution,
};

pub use engine::{
    cleanup_deselected_local_only, preview_sync_pair, preview_sync_pair_async,
    preview_sync_pair_async_with_guard, preview_sync_pair_with_guard, run_sync_pair,
    run_sync_pair_async, run_sync_pair_async_with_options, run_sync_pair_async_with_progress,
    run_sync_pair_async_with_scan, run_sync_pair_async_with_scan_approved,
    run_sync_pair_with_guard, run_sync_pair_with_guard_and_approvals, SelectiveCleanupReport,
    SyncPlanPreview, SyncProgress,
};
pub use providers::{
    build_driver, list_endpoint_dir_children, list_endpoint_subdirs, test_endpoint_connection,
    DirChild, FileEntry, StorageDriver,
};
pub use watcher::{start_pair_watcher, PairWatcherHandle};

static INIT_RUSTLS: std::sync::Once = std::sync::Once::new();

/// Build a shared-config `reqwest::Client` using the `ring` rustls crypto provider.
pub fn build_http_client() -> std::result::Result<reqwest::Client, String> {
    INIT_RUSTLS.call_once(|| {
        // Use `ring` to avoid system aws-lc symbol-prefix mismatches on Arch/CachyOS.
        #[allow(deprecated)]
        let _ = rustls::crypto::ring::default_provider().install_default();
    });
    reqwest::Client::builder()
        .connect_timeout(std::time::Duration::from_secs(20))
        .read_timeout(std::time::Duration::from_secs(120))
        .build()
        .map_err(|e| format!("failed to build HTTP client: {e}"))
}

use rusqlite::{params, Connection, Result};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::io::{Read, Write};
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::{Mutex, OwnedSemaphorePermit, Semaphore};
use tracing::warn;

/// Memory, concurrency, and optional bandwidth budget enforced across every transfer.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RamBudget {
    pub max_buffer_pool_mb: usize,
    pub max_concurrent_transfers: usize,
    pub chunk_size_kb: usize,
    pub worker_threads: usize,
    /// Maximum aggregate transfer bandwidth in KB/s (`0` = unlimited).
    #[serde(default)]
    pub max_bandwidth_kbps: u64,
}

impl Default for RamBudget {
    fn default() -> Self {
        Self {
            max_buffer_pool_mb: 128,
            max_concurrent_transfers: 4,
            chunk_size_kb: 1024,
            worker_threads: 4,
            max_bandwidth_kbps: 0,
        }
    }
}

impl RamBudget {
    pub fn validate(&self) -> std::result::Result<(), String> {
        if self.max_buffer_pool_mb == 0 || self.max_buffer_pool_mb > 8192 {
            return Err("max_buffer_pool_mb must be between 1 and 8192".into());
        }
        if self.max_concurrent_transfers == 0 || self.max_concurrent_transfers > 64 {
            return Err("max_concurrent_transfers must be between 1 and 64".into());
        }
        if self.chunk_size_kb < 64 || self.chunk_size_kb > 16384 {
            return Err("chunk_size_kb must be between 64 and 16384".into());
        }
        if self.worker_threads == 0 || self.worker_threads > 64 {
            return Err("worker_threads must be between 1 and 64".into());
        }
        let total_chunks = self.total_chunk_permits();
        if total_chunks < self.max_concurrent_transfers {
            return Err(format!(
                "buffer pool ({} chunks) is smaller than max_concurrent_transfers ({})",
                total_chunks, self.max_concurrent_transfers
            ));
        }
        Ok(())
    }

    pub fn chunk_bytes(&self) -> usize {
        self.chunk_size_kb.saturating_mul(1024)
    }

    pub fn total_chunk_permits(&self) -> usize {
        let pool_bytes = self.max_buffer_pool_mb.saturating_mul(1024 * 1024);
        let chunk = self.chunk_bytes().max(1);
        (pool_bytes / chunk).max(1)
    }
}

struct BandwidthLimiter {
    bytes_per_sec: u64,
    next_slot: Mutex<tokio::time::Instant>,
}

/// Live count of the files and bytes a scan has looked at, so the UI can show
/// that a long scan is doing real work.
#[derive(Debug, Default)]
pub struct ScanCounter {
    files: AtomicU64,
    bytes: AtomicU64,
}

impl ScanCounter {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// Count one file the scan has looked at.
    pub fn add_file(&self, bytes: i64) {
        self.files.fetch_add(1, Ordering::Relaxed);
        if bytes > 0 {
            self.bytes.fetch_add(bytes as u64, Ordering::Relaxed);
        }
    }

    pub fn files(&self) -> u64 {
        self.files.load(Ordering::Relaxed)
    }

    pub fn bytes(&self) -> u64 {
        self.bytes.load(Ordering::Relaxed)
    }
}

/// Semaphore-backed transfer and chunk-buffer pool bounding RAM usage (and optional bandwidth).
#[derive(Clone)]
pub struct BufferPool {
    chunk_permits: Arc<Semaphore>,
    transfer_permits: Arc<Semaphore>,
    operation_permits: Arc<Semaphore>,
    max_operations: usize,
    chunk_size: usize,
    total_chunks: usize,
    limiter: Option<Arc<BandwidthLimiter>>,
    /// Payload bytes moved through this pool, for live speed and progress.
    live_bytes: Arc<AtomicU64>,
}

impl BufferPool {
    pub fn from_budget(budget: &RamBudget) -> std::result::Result<Self, String> {
        budget.validate()?;
        let total_chunks = budget.total_chunk_permits();
        let limiter = if budget.max_bandwidth_kbps > 0 {
            Some(Arc::new(BandwidthLimiter {
                bytes_per_sec: budget.max_bandwidth_kbps.saturating_mul(1024).max(1024),
                next_slot: Mutex::new(tokio::time::Instant::now()),
            }))
        } else {
            None
        };
        Ok(Self {
            chunk_permits: Arc::new(Semaphore::new(total_chunks)),
            transfer_permits: Arc::new(Semaphore::new(budget.max_concurrent_transfers)),
            operation_permits: Arc::new(Semaphore::new(budget.max_concurrent_transfers)),
            max_operations: budget.max_concurrent_transfers,
            chunk_size: budget.chunk_bytes(),
            total_chunks,
            limiter,
            live_bytes: Arc::new(AtomicU64::new(0)),
        })
    }

    /// Bytes moved through this pool so far. The GUI samples it to show speed
    /// and the time left, because progress events only fire per finished file.
    pub fn live_bytes(&self) -> u64 {
        self.live_bytes.load(Ordering::Relaxed)
    }

    pub async fn throttle_bytes(&self, bytes: usize) {
        if bytes > 0 {
            self.live_bytes.fetch_add(bytes as u64, Ordering::Relaxed);
        }
        let Some(lim) = &self.limiter else {
            return;
        };
        if bytes == 0 {
            return;
        }
        let nanos = ((bytes as u128).saturating_mul(1_000_000_000))
            / (lim.bytes_per_sec as u128).max(1);
        let dur = std::time::Duration::from_nanos(nanos.min(u64::MAX as u128) as u64);
        let wake_at = {
            let mut next = lim.next_slot.lock().await;
            let now = tokio::time::Instant::now();
            if *next < now {
                *next = now;
            }
            let target = *next + dur;
            *next = target;
            target
        };
        let now = tokio::time::Instant::now();
        if wake_at > now {
            tokio::time::sleep_until(wake_at).await;
        }
    }

    pub async fn acquire_transfer(
        &self,
    ) -> std::result::Result<OwnedSemaphorePermit, tokio::sync::AcquireError> {
        self.transfer_permits.clone().acquire_owned().await
    }

    pub async fn acquire_chunk(
        &self,
    ) -> std::result::Result<OwnedSemaphorePermit, tokio::sync::AcquireError> {
        self.chunk_permits.clone().acquire_owned().await
    }

    /// Bound how many engine operations run at the same time. This is separate
    /// from transfer permits because a transfer also takes one of those.
    pub async fn acquire_operation(
        &self,
    ) -> std::result::Result<OwnedSemaphorePermit, tokio::sync::AcquireError> {
        self.operation_permits.clone().acquire_owned().await
    }

    pub fn max_operations(&self) -> usize {
        self.max_operations
    }

    pub fn chunk_size(&self) -> usize {
        self.chunk_size
    }

    pub fn total_chunks(&self) -> usize {
        self.total_chunks
    }
}

/// Expand leading `~` or `~/` to the user's home directory.
pub fn expand_tilde(path: &Path) -> PathBuf {
    let raw = path.to_string_lossy();
    if raw == "~" {
        return dirs::home_dir().unwrap_or_else(|| path.to_path_buf());
    }
    if let Some(rest) = raw.strip_prefix("~/")
        && let Some(home) = dirs::home_dir()
    {
        return home.join(rest);
    }
    path.to_path_buf()
}

/// Build an atomic sibling temp path `.<filename>.syncbear-tmp` in `dst.parent()`.
pub fn temp_path_for(dst: &Path) -> PathBuf {
    let file_name = dst
        .file_name()
        .map(|n| n.to_string_lossy().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "file".to_string());
    let tmp_name = format!(".{file_name}.syncbear-tmp");
    match dst.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent.join(tmp_name),
        _ => PathBuf::from(tmp_name),
    }
}

/// Build a conflict-copy path `<stem>.syncbear-conflict-<YYYYMMDD-HHMMSS>.<ext>`.
pub fn conflict_path_for(path: &Path, epoch_secs: u64) -> PathBuf {
    let stamp = timeparse::format_utc_compact(epoch_secs);
    let file_name = path
        .file_name()
        .map(|n| n.to_string_lossy().to_string())
        .unwrap_or_else(|| "file".to_string());
    let conflict_name = if let Some((stem, ext)) = file_name.rsplit_once('.') {
        if stem.is_empty() {
            format!("{file_name}.syncbear-conflict-{stamp}")
        } else {
            format!("{stem}.syncbear-conflict-{stamp}.{ext}")
        }
    } else {
        format!("{file_name}.syncbear-conflict-{stamp}")
    };
    match path.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent.join(conflict_name),
        _ => PathBuf::from(conflict_name),
    }
}

/// Decode octal escapes in `/proc/mounts` (e.g. `\040` for space).
fn unescape_proc_mount_field(raw: &str) -> String {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'\\' && i + 3 < bytes.len() {
            let oct = &bytes[i + 1..i + 4];
            if oct.iter().all(|b| (b'0'..=b'7').contains(b))
                && let Ok(s) = std::str::from_utf8(oct)
                && let Ok(val) = u8::from_str_radix(s, 8)
            {
                out.push(val);
                i += 4;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// Check whether `path` resides on an active non-root mount in `/proc/mounts`.
pub fn is_mount_active(path: &Path) -> bool {
    let expanded = expand_tilde(path);
    if !expanded.exists() || !expanded.is_dir() {
        return false;
    }
    let Ok(canon) = std::fs::canonicalize(&expanded) else {
        return false;
    };
    let Ok(mounts_raw) = std::fs::read_to_string("/proc/mounts") else {
        // Non-Linux or unreadable procfs: fall back to directory existence check.
        return true;
    };

    let mut best_mount: Option<(usize, String, String)> = None;
    for line in mounts_raw.lines() {
        let mut parts = line.split_whitespace();
        let _device = parts.next();
        let Some(raw_mp) = parts.next() else { continue };
        let Some(fstype) = parts.next() else { continue };
        let mp_str = unescape_proc_mount_field(raw_mp);
        let mp_path = Path::new(&mp_str);
        if canon == mp_path || canon.starts_with(mp_path) {
            let depth = mp_str.len();
            if best_mount.as_ref().is_none_or(|(d, _, _)| depth > *d) {
                best_mount = Some((depth, mp_str, fstype.to_string()));
            }
        }
    }

    let Some((_, mp, fstype)) = best_mount else {
        return false;
    };
    let is_network_or_fuse = fstype.starts_with("cifs")
        || fstype.starts_with("smb")
        || fstype.starts_with("nfs")
        || fstype.starts_with("fuse")
        || fstype == "9p"
        || fstype == "sshfs";
    !((mp == "/" || mp == "/home") && !is_network_or_fuse)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Endpoint {
    Local {
        path: PathBuf,
    },
    NasSmb {
        mount_path: PathBuf,
        share_hint: Option<String>,
        require_mount: bool,
    },
    Nextcloud {
        base_url: String,
        remote_path: String,
        username: String,
    },
    WebDav {
        url: String,
        remote_path: String,
        username: String,
    },
    Dropbox {
        root_path: String,
        account_label: Option<String>,
    },
    GoogleDrive {
        folder_id: Option<String>,
        remote_path: String,
        account_label: Option<String>,
    },
}

impl Endpoint {
    pub fn is_ready(&self) -> bool {
        match self {
            Endpoint::Local { path } => {
                let p = expand_tilde(path);
                p.exists() || std::fs::create_dir_all(&p).is_ok()
            }
            Endpoint::NasSmb {
                mount_path,
                require_mount,
                ..
            } => {
                if *require_mount {
                    is_mount_active(mount_path)
                } else {
                    let p = expand_tilde(mount_path);
                    p.exists() && p.is_dir()
                }
            }
            Endpoint::Nextcloud { .. }
            | Endpoint::WebDav { .. }
            | Endpoint::Dropbox { .. }
            | Endpoint::GoogleDrive { .. } => true,
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum SyncDirection {
    Bidirectional,
    UploadOnly,
    DownloadOnly,
}

fn default_poll_interval_secs() -> u64 {
    60
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SyncPair {
    pub id: String,
    pub name: String,
    pub enabled: bool,
    pub direction: SyncDirection,
    pub source: Endpoint,
    pub target: Endpoint,
    pub db_path_override: Option<PathBuf>,
    pub ignore_patterns: Vec<String>,
    #[serde(default)]
    pub excluded_paths: Vec<String>,
    #[serde(default = "default_poll_interval_secs")]
    pub poll_interval_secs: u64,
    /// Start a sync when the app launches, in `LaunchSyncMode::Selected` mode.
    #[serde(default = "default_true")]
    pub start_on_launch: bool,
}

/// Default "Do not sync" patterns for an endpoint.
///
/// Each service has names it rejects or never needs. These patterns are only
/// the starting text for a new pair; the user can edit or clear the list.
pub fn default_ignore_patterns_for_endpoint(endpoint: &Endpoint) -> Vec<String> {
    let items: &[&str] = match endpoint {
        // Nextcloud blocks .htaccess and the .part/.filepart extensions.
        Endpoint::Nextcloud { .. } | Endpoint::WebDav { .. } => &[
            ".htaccess",
            "*.filepart",
            "*.part",
            "*.tmp",
            ".DS_Store",
        ],
        // Dropbox refuses system files and Office temporary files.
        Endpoint::Dropbox { .. } => &[
            ".dropbox",
            ".dropbox.attr",
            ".DS_Store",
            "Thumbs.db",
            "desktop.ini",
            "~$*",
            ".~*",
            "*.tmp",
        ],
        Endpoint::GoogleDrive { .. } => &[".DS_Store", "Thumbs.db", "desktop.ini", "*.tmp"],
        Endpoint::NasSmb { .. } | Endpoint::Local { .. } => &[
            "*.tmp",
            "*.part",
            ".DS_Store",
            "Thumbs.db",
            "desktop.ini",
            "~$*",
        ],
    };
    items.iter().map(|item| (*item).to_string()).collect()
}

impl SyncPair {
    /// Combined ignore patterns including selective-sync excluded paths (`path:<rel>`).
    pub fn effective_ignore_patterns(&self) -> Vec<String> {
        let mut combined = self.ignore_patterns.clone();
        for raw in &self.excluded_paths {
            let norm = normalize_rel_path(raw);
            if !norm.is_empty() {
                combined.push(format!("path:{norm}"));
            }
        }
        combined
    }
}

/// Normalize a relative path (`\` -> `/`, trimmed of whitespace and leading/trailing `/`).
pub fn normalize_rel_path(raw: &str) -> String {
    raw.trim()
        .replace('\\', "/")
        .split('/')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .collect::<Vec<_>>()
        .join("/")
}

/// Safely join a relative path from a remote provider or baseline onto a local root directory.
/// Rejects empty/traversal segments, leading roots, Windows prefixes, backslashes, and NUL bytes.
pub fn safe_join_rel(root: &Path, rel_path: &str) -> std::result::Result<PathBuf, String> {
    if rel_path.is_empty() || rel_path.contains('\0') || rel_path.contains('\\') {
        return Err(format!("unsafe relative path {rel_path:?}"));
    }
    let mut joined = root.to_path_buf();
    let mut count = 0usize;
    for seg in rel_path.split('/') {
        if seg.is_empty()
            || seg == "."
            || seg == ".."
            || (count == 0
                && seg.len() >= 2
                && seg.as_bytes()[0].is_ascii_alphabetic()
                && seg.as_bytes()[1] == b':')
        {
            return Err(format!("unsafe relative path {rel_path:?}: invalid segment"));
        }
        let mut comps = Path::new(seg).components();
        match (comps.next(), comps.next()) {
            (Some(Component::Normal(os_seg)), None) => {
                joined.push(os_seg);
                count += 1;
            }
            _ => {
                return Err(format!(
                    "unsafe relative path {rel_path:?}: invalid path component"
                ));
            }
        }
    }
    if count == 0 {
        return Err(format!("unsafe relative path {rel_path:?}: empty path"));
    }
    Ok(joined)
}

/// Check whether `rel_path` matches or sits inside any path in `excluded_paths`.
pub fn is_path_excluded(rel_path: &str, excluded_paths: &[String]) -> bool {
    let norm_rel = normalize_rel_path(rel_path);
    if norm_rel.is_empty() {
        return false;
    }
    excluded_paths.iter().any(|raw| {
        let norm_ex = normalize_rel_path(raw);
        !norm_ex.is_empty()
            && (norm_rel == norm_ex || norm_rel.starts_with(&format!("{norm_ex}/")))
    })
}

/// True for a conflict copy: a file SyncBear made, such as
/// `report.syncbear-conflict-20261213-012002.pdf`, or one the Nextcloud
/// client made, such as `report (conflicted copy 2026-12-08 180047).pdf`.
///
/// A copy is bookkeeping for the user, not a file to sync. Sending it to the
/// other side makes new conflicts, and a copy of a copy was seen on a real
/// tree, so the pair plan skips every such path.
pub fn is_conflict_copy_path(rel_path: &str) -> bool {
    crate::conflicts::parse_conflict_filename(rel_path).is_some()
        || crate::conflicts::has_client_conflict_suffix(rel_path)
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum ThemeMode {
    #[default]
    System,
    Light,
    Dark,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum DeletePolicy {
    #[default]
    MoveToTrash,
    ProtectNoDelete,
    PermanentDelete,
}

fn default_true() -> bool {
    true
}

fn default_memory_soft_mb() -> u64 {
    recommended_memory_cap().0
}

fn default_memory_hard_mb() -> u64 {
    recommended_memory_cap().1
}

fn default_memory_swap_mb() -> u64 {
    recommended_memory_cap().2
}

fn default_bulk_delete_limit() -> usize {
    25
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DeleteGuardConfig {
    #[serde(default)]
    pub policy: DeletePolicy,
    #[serde(default = "default_true")]
    pub bulk_guard_enabled: bool,
    #[serde(default = "default_bulk_delete_limit")]
    pub max_deletions_per_run: usize,
}

impl Default for DeleteGuardConfig {
    fn default() -> Self {
        Self {
            policy: DeletePolicy::MoveToTrash,
            bulk_guard_enabled: true,
            max_deletions_per_run: default_bulk_delete_limit(),
        }
    }
}

/// Which pairs start a sync when the app launches.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LaunchSyncMode {
    /// Start every enabled pair.
    #[default]
    All,
    /// Start only the pairs that have `SyncPair::start_on_launch` set.
    Selected,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AppConfig {
    pub db_path: PathBuf,
    pub minimize_to_tray: bool,
    pub autostart_enabled: bool,
    /// What starts a sync when the app opens.
    #[serde(default)]
    pub launch_sync: LaunchSyncMode,
    #[serde(default)]
    pub theme_mode: ThemeMode,
    #[serde(default = "default_true")]
    pub notifications_enabled: bool,
    /// Opt-in: run through XWayland on a Wayland session so Close can hide the
    /// window to the tray (native Wayland cannot hide a window).
    #[serde(default)]
    pub use_xwayland_for_tray: bool,
    #[serde(default)]
    pub delete_guard: DeleteGuardConfig,
    /// Ask GitHub for a newer release when the app starts. Off means the app
    /// sends nothing.
    #[serde(default = "default_true")]
    pub check_for_updates: bool,
    /// Allow the Updates card to download and install a newer release after
    /// the user clicks the install button. Off means only the release page opens.
    #[serde(default)]
    pub auto_update: bool,
    /// Soft memory cap for the whole app, in MB. Above this the kernel makes
    /// the app give memory back before it grows further.
    #[serde(default = "default_memory_soft_mb")]
    pub memory_soft_limit_mb: u64,
    /// Hard memory cap for the whole app, in MB. The app is stopped if it tries
    /// to grow past this, so other programs keep their memory.
    #[serde(default = "default_memory_hard_mb")]
    pub memory_hard_limit_mb: u64,
    /// How much swap the app may use, in MB. 0 means it may not swap at all.
    #[serde(default = "default_memory_swap_mb")]
    pub memory_swap_limit_mb: u64,
    pub ram_budget: RamBudget,
    pub pairs: Vec<SyncPair>,
}

impl Default for AppConfig {
    fn default() -> Self {
        let data_dir = dirs::data_local_dir()
            .unwrap_or_else(|| PathBuf::from("."))
            .join("syncbear");
        Self {
            db_path: data_dir.join("state.db"),
            minimize_to_tray: true,
            autostart_enabled: false,
            launch_sync: LaunchSyncMode::All,
            theme_mode: ThemeMode::System,
            notifications_enabled: true,
            use_xwayland_for_tray: false,
            delete_guard: DeleteGuardConfig::default(),
            check_for_updates: true,
            auto_update: false,
            memory_soft_limit_mb: default_memory_soft_mb(),
            memory_hard_limit_mb: default_memory_hard_mb(),
            memory_swap_limit_mb: default_memory_swap_mb(),
            ram_budget: RamBudget::default(),
            pairs: Vec::new(),
        }
    }
}

impl AppConfig {
    pub fn default_config_path() -> PathBuf {
        dirs::config_dir()
            .unwrap_or_else(|| PathBuf::from("."))
            .join("syncbear")
            .join("config.json")
    }

    pub fn load_or_default(path: &Path) -> Self {
        match std::fs::read_to_string(path) {
            Ok(raw) => match serde_json::from_str(&raw) {
                Ok(cfg) => cfg,
                Err(err) => {
                    let backup_name = format!(
                        "{}.corrupt-{}",
                        path.file_name()
                            .and_then(|n| n.to_str())
                            .unwrap_or("config.json"),
                        now_epoch_secs()
                    );
                    let backup_path = path.with_file_name(backup_name);
                    match std::fs::rename(path, &backup_path) {
                        Ok(()) => warn!(
                            "Failed to parse config {}: {err}; backed up corrupt file to {} and using defaults",
                            path.display(),
                            backup_path.display()
                        ),
                        Err(rename_err) => warn!(
                            "Failed to parse config {}: {err}; failed to back up corrupt file ({rename_err}); using defaults",
                            path.display()
                        ),
                    }
                    Self::default()
                }
            },
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Self::default(),
            Err(err) => {
                warn!(
                    "Failed to read config {}: {err}; using defaults",
                    path.display()
                );
                Self::default()
            }
        }
    }

    pub fn save(&self, path: &Path) -> std::result::Result<(), String> {
        self.ram_budget.validate()?;
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).map_err(|e| e.to_string())?;
        }
        let json = serde_json::to_string_pretty(self).map_err(|e| e.to_string())?;
        std::fs::write(path, json).map_err(|e| e.to_string())
    }
}

/// Summary report returned after executing a sync pair.
#[derive(Debug, Default, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SyncReport {
    pub pair_id: String,
    pub pair_name: String,
    pub uploaded: usize,
    pub downloaded: usize,
    pub deleted_local: usize,
    pub deleted_remote: usize,
    pub skipped: usize,
    pub conflicts: usize,
    pub bytes_transferred: u64,
    pub paused_reason: Option<String>,
    pub warnings: Vec<String>,
    /// Deletions blocked by Delete Guard in this run.
    #[serde(default)]
    pub planned_delete_local: Vec<String>,
    #[serde(default)]
    pub planned_delete_remote: Vec<String>,
}

impl SyncReport {
    pub fn total_transferred_files(&self) -> usize {
        self.uploaded + self.downloaded
    }
}

/// Baseline metadata stored in SQLite `file_states` for three-way comparison.
#[derive(Debug, Clone)]
pub struct BaselineState {
    pub rel_path: String,
    pub local_size: Option<i64>,
    pub local_mtime: Option<i64>,
    pub remote_size: Option<i64>,
    pub remote_mtime_ms: Option<i64>,
    pub remote_etag: Option<String>,
    pub status: String,
    pub last_synced_at: Option<i64>,
}

/// Blocked deletions the user selected to approve for the next sync.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ApprovedDeletions {
    /// Relative paths to delete from the source endpoint.
    pub local: HashSet<String>,
    /// Relative paths to delete from the target endpoint.
    pub remote: HashSet<String>,
}

/// Deletions blocked by Delete Guard, saved across app restarts.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BlockedDeletionsRecord {
    pub pair_id: String,
    pub reason: String,
    pub local_paths: Vec<String>,
    pub remote_paths: Vec<String>,
}

pub fn save_blocked_deletions(
    db_path: &Path,
    record: &BlockedDeletionsRecord,
) -> std::result::Result<(), String> {
    let conn = open_state_db(db_path).map_err(|e| e.to_string())?;
    let local_json = serde_json::to_string(&record.local_paths).map_err(|e| e.to_string())?;
    let remote_json = serde_json::to_string(&record.remote_paths).map_err(|e| e.to_string())?;
    conn.execute(
        "INSERT INTO blocked_deletions
            (pair_id, reason, local_paths_json, remote_paths_json, updated_at)
         VALUES (?1, ?2, ?3, ?4, ?5)
         ON CONFLICT(pair_id) DO UPDATE SET
            reason = excluded.reason,
            local_paths_json = excluded.local_paths_json,
            remote_paths_json = excluded.remote_paths_json,
            updated_at = excluded.updated_at",
        params![
            record.pair_id,
            record.reason,
            local_json,
            remote_json,
            now_epoch_secs() as i64
        ],
    )
    .map_err(|e| e.to_string())?;
    Ok(())
}

pub fn clear_blocked_deletions(
    db_path: &Path,
    pair_id: &str,
) -> std::result::Result<(), String> {
    let conn = open_state_db(db_path).map_err(|e| e.to_string())?;
    conn.execute(
        "DELETE FROM blocked_deletions WHERE pair_id = ?1",
        params![pair_id],
    )
    .map_err(|e| e.to_string())?;
    Ok(())
}

pub fn save_approved_deletions(
    db_path: &Path,
    pair_id: &str,
    approvals: &ApprovedDeletions,
) -> std::result::Result<(), String> {
    if approvals.local.is_empty() && approvals.remote.is_empty() {
        return Ok(());
    }
    let conn = open_state_db(db_path).map_err(|e| e.to_string())?;
    let now = now_epoch_secs() as i64;
    conn.execute_batch("BEGIN").map_err(|e| e.to_string())?;
    let res = (|| -> std::result::Result<(), String> {
        let mut stmt = conn
            .prepare(
                "INSERT OR IGNORE INTO approved_deletions
                    (pair_id, side, rel_path, approved_at)
                 VALUES (?1, ?2, ?3, ?4)",
            )
            .map_err(|e| e.to_string())?;
        for rel_path in &approvals.local {
            stmt.execute(params![pair_id, "local", rel_path, now])
                .map_err(|e| e.to_string())?;
        }
        for rel_path in &approvals.remote {
            stmt.execute(params![pair_id, "remote", rel_path, now])
                .map_err(|e| e.to_string())?;
        }
        Ok(())
    })();
    match res {
        Ok(()) => conn.execute_batch("COMMIT").map_err(|e| e.to_string()),
        Err(err) => {
            let _ = conn.execute_batch("ROLLBACK");
            Err(err)
        }
    }
}

pub fn load_approved_deletions(
    db_path: &Path,
    pair_id: &str,
) -> std::result::Result<ApprovedDeletions, String> {
    let conn = open_state_db(db_path).map_err(|e| e.to_string())?;
    let mut stmt = conn
        .prepare("SELECT side, rel_path FROM approved_deletions WHERE pair_id = ?1")
        .map_err(|e| e.to_string())?;
    let rows = stmt
        .query_map(params![pair_id], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })
        .map_err(|e| e.to_string())?;
    let mut approvals = ApprovedDeletions::default();
    for row in rows {
        let (side, rel_path) = row.map_err(|e| e.to_string())?;
        if side == "remote" {
            approvals.remote.insert(rel_path);
        } else if side == "local" {
            approvals.local.insert(rel_path);
        }
    }
    Ok(approvals)
}

pub fn clear_approved_deletions(
    db_path: &Path,
    pair_id: &str,
) -> std::result::Result<(), String> {
    let conn = open_state_db(db_path).map_err(|e| e.to_string())?;
    conn.execute(
        "DELETE FROM approved_deletions WHERE pair_id = ?1",
        params![pair_id],
    )
    .map_err(|e| e.to_string())?;
    Ok(())
}

pub fn remove_approved_deletion(
    conn: &Connection,
    pair_id: &str,
    is_remote: bool,
    rel_path: &str,
) -> Result<()> {
    let side = if is_remote { "remote" } else { "local" };
    conn.execute(
        "DELETE FROM approved_deletions WHERE pair_id = ?1 AND side = ?2 AND rel_path = ?3",
        params![pair_id, side, rel_path],
    )?;
    Ok(())
}

pub fn prune_blocked_deletions(
    db_path: &Path,
    pair_id: &str,
    deleted_local: &HashSet<String>,
    deleted_remote: &HashSet<String>,
) -> std::result::Result<Option<BlockedDeletionsRecord>, String> {
    let Some(mut rec) = load_blocked_deletions(db_path, pair_id)? else {
        return Ok(None);
    };
    rec.local_paths.retain(|p| !deleted_local.contains(p));
    rec.remote_paths.retain(|p| !deleted_remote.contains(p));
    if rec.local_paths.is_empty() && rec.remote_paths.is_empty() {
        clear_blocked_deletions(db_path, pair_id)?;
        Ok(None)
    } else {
        save_blocked_deletions(db_path, &rec)?;
        Ok(Some(rec))
    }
}

pub fn load_blocked_deletions(
    db_path: &Path,
    pair_id: &str,
) -> std::result::Result<Option<BlockedDeletionsRecord>, String> {
    let conn = open_state_db(db_path).map_err(|e| e.to_string())?;
    let mut stmt = conn
        .prepare(
            "SELECT reason, local_paths_json, remote_paths_json
             FROM blocked_deletions WHERE pair_id = ?1",
        )
        .map_err(|e| e.to_string())?;
    let mut rows = stmt.query(params![pair_id]).map_err(|e| e.to_string())?;
    let Some(row) = rows.next().map_err(|e| e.to_string())? else {
        return Ok(None);
    };
    let reason: String = row.get(0).map_err(|e| e.to_string())?;
    let local_json: String = row.get(1).map_err(|e| e.to_string())?;
    let remote_json: String = row.get(2).map_err(|e| e.to_string())?;
    let local_paths = serde_json::from_str(&local_json).map_err(|e| e.to_string())?;
    let remote_paths = serde_json::from_str(&remote_json).map_err(|e| e.to_string())?;
    Ok(Some(BlockedDeletionsRecord {
        pair_id: pair_id.to_string(),
        reason,
        local_paths,
        remote_paths,
    }))
}

pub fn open_state_db(db_path: &Path) -> Result<Connection> {
    if let Some(parent) = db_path.parent() {
        std::fs::create_dir_all(parent).ok();
    }
    let conn = Connection::open(db_path)?;
    conn.execute_batch(
        "
        PRAGMA journal_mode = WAL;
        PRAGMA synchronous = NORMAL;
        PRAGMA temp_store = FILE;
        PRAGMA busy_timeout = 5000;
        PRAGMA cache_size = -16000;
        PRAGMA journal_size_limit = 33554432;
        PRAGMA wal_autocheckpoint = 1000;
        CREATE TABLE IF NOT EXISTS schema_version (
            version INTEGER NOT NULL PRIMARY KEY
        );
        INSERT OR IGNORE INTO schema_version (version) VALUES (1);
        CREATE TABLE IF NOT EXISTS sync_pairs (
            id TEXT PRIMARY KEY,
            name TEXT NOT NULL,
            config_json TEXT NOT NULL,
            updated_at INTEGER NOT NULL
        );
        CREATE TABLE IF NOT EXISTS file_states (
            pair_id TEXT NOT NULL,
            rel_path TEXT NOT NULL,
            local_size INTEGER,
            local_mtime INTEGER,
            local_hash TEXT,
            remote_size INTEGER,
            remote_mtime_ms INTEGER,
            remote_etag TEXT,
            status TEXT NOT NULL DEFAULT 'synced',
            last_synced_at INTEGER,
            PRIMARY KEY (pair_id, rel_path)
        );
        CREATE INDEX IF NOT EXISTS idx_file_states_pair_status
            ON file_states (pair_id, status);
        CREATE TABLE IF NOT EXISTS folder_listings (
            cache_key TEXT NOT NULL,
            rel_dir TEXT NOT NULL,
            etag TEXT NOT NULL,
            children TEXT NOT NULL,
            run_id INTEGER NOT NULL,
            PRIMARY KEY (cache_key, rel_dir)
        );
        CREATE TABLE IF NOT EXISTS blocked_deletions (
            pair_id TEXT PRIMARY KEY,
            reason TEXT NOT NULL,
            local_paths_json TEXT NOT NULL,
            remote_paths_json TEXT NOT NULL,
            updated_at INTEGER NOT NULL
        );
        CREATE TABLE IF NOT EXISTS approved_deletions (
            pair_id TEXT NOT NULL,
            side TEXT NOT NULL,
            rel_path TEXT NOT NULL,
            approved_at INTEGER NOT NULL,
            PRIMARY KEY (pair_id, side, rel_path)
        );
    ",
    )?;
    Ok(conn)
}

pub fn record_local_file_state(
    conn: &Connection,
    pair_id: &str,
    rel_path: &str,
    size: i64,
    mtime: i64,
) -> Result<()> {
    conn.execute(
        "INSERT INTO file_states (pair_id, rel_path, local_size, local_mtime, status)
         VALUES (?1, ?2, ?3, ?4, 'pending')
         ON CONFLICT(pair_id, rel_path) DO UPDATE SET
             local_size = excluded.local_size,
             local_mtime = excluded.local_mtime,
             status = CASE WHEN file_states.local_size IS excluded.local_size
                           AND file_states.local_mtime IS excluded.local_mtime
                      THEN file_states.status ELSE 'pending' END",
        params![pair_id, rel_path, size, mtime],
    )?;
    Ok(())
}

/// The state of one synced file from the state database, if it is known.
pub fn file_state_status(
    conn: &Connection,
    pair_id: &str,
    rel_path: &str,
) -> Result<Option<String>> {
    let mut stmt = conn
        .prepare("SELECT status FROM file_states WHERE pair_id = ?1 AND rel_path = ?2")?;
    let mut rows = stmt.query(params![pair_id, rel_path])?;
    rows.next()?.map(|row| row.get(0)).transpose()
}

/// The state of a whole folder: `pending` if any file under it is not synced.
pub fn folder_state_status(
    conn: &Connection,
    pair_id: &str,
    rel_prefix: &str,
) -> Result<Option<String>> {
    let escaped = rel_prefix.replace('\\', "\\\\").replace('%', "\\%").replace('_', "\\_");
    let like = format!("{escaped}%");
    let mut stmt = conn.prepare(
        "SELECT COUNT(*), SUM(CASE WHEN status = 'synced' THEN 0 ELSE 1 END)
         FROM file_states WHERE pair_id = ?1 AND rel_path LIKE ?2 ESCAPE '\\'",
    )?;
    let (total, unsynced): (i64, i64) = stmt.query_row(params![pair_id, like], |row| {
        Ok((row.get(0)?, row.get::<_, Option<i64>>(1)?.unwrap_or(0)))
    })?;
    Ok(if total == 0 {
        None
    } else if unsynced > 0 {
        Some("pending".to_string())
    } else {
        Some("synced".to_string())
    })
}

pub fn load_pair_file_states(
    conn: &Connection,
    pair_id: &str,
) -> Result<HashMap<String, BaselineState>> {
    let mut stmt = conn.prepare(
        "SELECT rel_path, local_size, local_mtime, remote_size, remote_mtime_ms,
                remote_etag, status, last_synced_at
         FROM file_states WHERE pair_id = ?1",
    )?;
    let rows = stmt.query_map(params![pair_id], |row| {
        Ok(BaselineState {
            rel_path: row.get(0)?,
            local_size: row.get(1)?,
            local_mtime: row.get(2)?,
            remote_size: row.get(3)?,
            remote_mtime_ms: row.get(4)?,
            remote_etag: row.get(5)?,
            status: row.get(6)?,
            last_synced_at: row.get(7)?,
        })
    })?;
    let mut map = HashMap::new();
    for row in rows {
        let state = row?;
        map.insert(state.rel_path.clone(), state);
    }
    Ok(map)
}

#[allow(clippy::too_many_arguments)]
pub fn upsert_synced_state(
    conn: &Connection,
    pair_id: &str,
    rel_path: &str,
    local_size: i64,
    local_mtime: i64,
    remote_size: i64,
    remote_mtime_ms: i64,
    remote_etag: Option<&str>,
) -> Result<()> {
    let now = now_epoch_secs() as i64;
    conn.execute(
        "INSERT INTO file_states (
            pair_id, rel_path, local_size, local_mtime,
            remote_size, remote_mtime_ms, remote_etag, status, last_synced_at
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, 'synced', ?8)
         ON CONFLICT(pair_id, rel_path) DO UPDATE SET
            local_size = excluded.local_size,
            local_mtime = excluded.local_mtime,
            remote_size = excluded.remote_size,
            remote_mtime_ms = excluded.remote_mtime_ms,
            remote_etag = excluded.remote_etag,
            status = 'synced',
            last_synced_at = excluded.last_synced_at",
        params![
            pair_id,
            rel_path,
            local_size,
            local_mtime,
            remote_size,
            remote_mtime_ms,
            remote_etag,
            now
        ],
    )?;
    Ok(())
}

pub fn delete_file_state(conn: &Connection, pair_id: &str, rel_path: &str) -> Result<()> {
    conn.execute(
        "DELETE FROM file_states WHERE pair_id = ?1 AND rel_path = ?2",
        params![pair_id, rel_path],
    )?;
    Ok(())
}

pub fn now_epoch_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

/// Atomically copy `src` to `dst` in bounded chunks via a `.syncbear-tmp` sibling file.
pub fn stream_copy_blocking(src: &Path, dst: &Path, chunk_size: usize) -> std::io::Result<u64> {
    if let Some(parent) = dst.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let tmp_path = temp_path_for(dst);
    let result = (|| -> std::io::Result<u64> {
        let src_meta = std::fs::metadata(src)?;
        let mut reader = std::fs::File::open(src)?;
        let mut writer = std::fs::File::create(&tmp_path)?;
        let mut buf = vec![0u8; chunk_size.max(4096)];
        let mut total: u64 = 0;
        loop {
            let n = reader.read(&mut buf)?;
            if n == 0 {
                break;
            }
            writer.write_all(&buf[..n])?;
            total += n as u64;
        }
        writer.flush()?;
        if let Ok(mtime) = src_meta.modified() {
            let _ = writer.set_modified(mtime);
        }
        drop(writer);
        std::fs::rename(&tmp_path, dst)?;
        Ok(total)
    })();
    if result.is_err() {
        let _ = std::fs::remove_file(&tmp_path);
    }
    result
}

/// Async RAM-bounded streaming copy governed by `BufferPool` transfer and chunk permits.
pub async fn stream_copy_bounded(
    src: &Path,
    dst: &Path,
    pool: &BufferPool,
) -> std::result::Result<u64, String> {
    let _transfer_permit = pool
        .acquire_transfer()
        .await
        .map_err(|e| format!("transfer semaphore closed: {e}"))?;
    let _chunk_permit = pool
        .acquire_chunk()
        .await
        .map_err(|e| format!("chunk semaphore closed: {e}"))?;

    if let Some(parent) = dst.parent() {
        tokio::fs::create_dir_all(parent)
            .await
            .map_err(|e| e.to_string())?;
    }

    let tmp_path = temp_path_for(dst);
    let src_meta = tokio::fs::metadata(src)
        .await
        .map_err(|e| format!("stat {}: {e}", src.display()))?;
    let mut reader = tokio::fs::File::open(src)
        .await
        .map_err(|e| format!("open {}: {e}", src.display()))?;
    let mut writer = tokio::fs::File::create(&tmp_path)
        .await
        .map_err(|e| format!("create {}: {e}", tmp_path.display()))?;

    let mut buf = vec![0u8; pool.chunk_size().max(4096)];
    let mut total: u64 = 0;

    let copy_res: std::io::Result<()> = async {
        loop {
            let n = reader.read(&mut buf).await?;
            if n == 0 {
                break;
            }
            pool.throttle_bytes(n).await;
            writer.write_all(&buf[..n]).await?;
            total += n as u64;
        }
        writer.flush().await?;
        Ok(())
    }
    .await;

    if let Err(err) = copy_res {
        drop(writer);
        let _ = tokio::fs::remove_file(&tmp_path).await;
        return Err(format!("copy {} -> {}: {err}", src.display(), dst.display()));
    }

    if let Ok(mtime) = src_meta.modified() {
        let std_file = writer.into_std().await;
        let _ = std_file.set_modified(mtime);
    }

    if let Err(err) = tokio::fs::rename(&tmp_path, dst).await {
        let _ = tokio::fs::remove_file(&tmp_path).await;
        return Err(format!("rename {} -> {}: {err}", tmp_path.display(), dst.display()));
    }
    Ok(total)
}

pub fn file_mtime_epoch_secs(path: &Path) -> i64 {
    std::fs::metadata(path)
        .ok()
        .and_then(|m| m.modified().ok())
        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

pub fn systemd_unit_path() -> PathBuf {
    dirs::config_dir()
        .unwrap_or_else(|| PathBuf::from("."))
        .join("systemd/user/syncbear.service")
}

pub fn install_autostart_service(exec_path: &Path) -> std::result::Result<PathBuf, String> {
    let unit_path = systemd_unit_path();
    if let Some(parent) = unit_path.parent() {
        std::fs::create_dir_all(parent).map_err(|e| e.to_string())?;
    }
    let unit_content = format!(
        "[Unit]\nDescription=SyncBear RAM-Capped Sync Runner\nAfter=network-online.target\n\n[Service]\nType=simple\nExecStart=\"{}\"\nRestart=on-failure\nRestartSec=5\n\n[Install]\nWantedBy=default.target\n",
        exec_path.display()
    );
    std::fs::write(&unit_path, unit_content).map_err(|e| e.to_string())?;
    let _ = std::process::Command::new("systemctl")
        .args(["--user", "daemon-reload"])
        .status();
    // Enable only: a `start` here would launch a second instance next to the running app.
    let status = std::process::Command::new("systemctl")
        .args(["--user", "enable", "syncbear.service"])
        .status()
        .map_err(|e| e.to_string())?;
    if !status.success() {
        return Err("systemctl --user enable syncbear.service returned non-zero".into());
    }
    Ok(unit_path)
}

pub fn remove_autostart_service() -> std::result::Result<(), String> {
    let _ = std::process::Command::new("systemctl")
        .args(["--user", "disable", "--now", "syncbear.service"])
        .status();
    let unit_path = systemd_unit_path();
    if unit_path.exists() {
        std::fs::remove_file(&unit_path).map_err(|e| e.to_string())?;
    }
    let _ = std::process::Command::new("systemctl")
        .args(["--user", "daemon-reload"])
        .status();
    Ok(())
}

pub fn is_autostart_installed() -> bool {
    systemd_unit_path().exists()
}

/// Smallest soft cap a user may pick, in MB.
pub const MEMORY_SOFT_FLOOR_MB: u64 = 512;

/// Largest cap a user may pick, in MB. A bigger one stops protecting the machine.
pub const MEMORY_HARD_CEILING_MB: u64 = 16384;

/// The cap that fits a full scan with room to spare: (soft MB, hard MB, swap MB).
///
/// A scan of a folder with 780,000 files peaked near 1,700 MB. The soft limit
/// sits above that, so a normal scan is not slowed for nothing. The hard limit
/// adds half again, so a runaway scan stops before it can push other programs
/// out of memory. One gigabyte of swap covers the quiet moments without letting
/// the app fill the swap of the machine. All three sit far below the 30 GB this
/// machine has.
pub fn recommended_memory_cap() -> (u64, u64, u64) {
    (2048, 3072, 1024)
}

/// Check the three memory limits before they are used.
pub fn validate_memory_cap(
    soft_mb: u64,
    hard_mb: u64,
    swap_mb: u64,
) -> std::result::Result<(), String> {
    if !(MEMORY_SOFT_FLOOR_MB..=MEMORY_HARD_CEILING_MB).contains(&soft_mb) {
        return Err(format!(
            "the soft limit must be between {MEMORY_SOFT_FLOOR_MB} and {MEMORY_HARD_CEILING_MB} MB"
        ));
    }
    if hard_mb < soft_mb {
        return Err("the hard limit must be at least the soft limit".into());
    }
    if hard_mb > MEMORY_HARD_CEILING_MB {
        return Err(format!(
            "the hard limit must be at most {MEMORY_HARD_CEILING_MB} MB"
        ));
    }
    if swap_mb > MEMORY_HARD_CEILING_MB {
        return Err(format!(
            "the swap limit must be at most {MEMORY_HARD_CEILING_MB} MB"
        ));
    }
    Ok(())
}

/// Where a new memory cap can be put.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MemoryCapTarget {
    /// The app runs as `syncbear.service`, so systemd owns the cap and keeps
    /// it for the next boot.
    Service,
    /// The app has a memory group of its own; the cap holds until it stops.
    OwnCgroup(PathBuf),
    /// The app shares a memory group with other programs, so a cap would hit
    /// them too.
    NotPossible,
}

/// The cgroup directory of this process.
#[cfg(target_os = "linux")]
fn cgroup_dir() -> Option<PathBuf> {
    let memberships = std::fs::read_to_string("/proc/self/cgroup").ok()?;
    let rel = memberships.lines().find_map(|line| line.strip_prefix("0::"))?;
    Some(PathBuf::from("/sys/fs/cgroup").join(rel.trim().trim_start_matches('/')))
}

/// Find out where a cap on this process can be set.
#[cfg(target_os = "linux")]
pub fn memory_cap_target() -> MemoryCapTarget {
    let Some(dir) = cgroup_dir() else {
        return MemoryCapTarget::NotPossible;
    };
    let name = dir.file_name().and_then(|name| name.to_str()).unwrap_or("");
    if name.starts_with("syncbear.service") {
        return MemoryCapTarget::Service;
    }
    // A memory group of our own holds only this process, so a cap in it cannot
    // hit another program. A shared group, such as the terminal session, can.
    let own_pid = std::process::id().to_string();
    let only_us = std::fs::read_to_string(dir.join("cgroup.procs"))
        .map(|list| {
            let pids: Vec<&str> = list.split_whitespace().collect();
            pids == [own_pid.as_str()]
        })
        .unwrap_or(false);
    if only_us {
        MemoryCapTarget::OwnCgroup(dir)
    } else {
        MemoryCapTarget::NotPossible
    }
}

#[cfg(not(target_os = "linux"))]
pub fn memory_cap_target() -> MemoryCapTarget {
    MemoryCapTarget::NotPossible
}

/// Write the three limits into one cgroup directory.
#[cfg(target_os = "linux")]
fn write_memory_limits(
    dir: &Path,
    soft_mb: u64,
    hard_mb: u64,
    swap_mb: u64,
) -> std::result::Result<(), String> {
    let write = |file: &str, mb: u64| -> std::result::Result<(), String> {
        let bytes = mb.saturating_mul(1024 * 1024);
        std::fs::write(dir.join(file), bytes.to_string())
            .map_err(|e| format!("could not set {file}: {e}"))
    };
    write("memory.swap.max", swap_mb)?;
    write("memory.high", soft_mb)?;
    write("memory.max", hard_mb)
}

/// Set the memory cap of the running app.
///
/// As `syncbear.service` the cap goes through systemd, so it is live at once
/// and stays for the next boot. In a memory group of its own the cap is written
/// straight into that group and holds until the app stops. In a shared group
/// nothing is changed, because the cap would also hit the other programs there.
pub fn apply_memory_cap(
    soft_mb: u64,
    hard_mb: u64,
    swap_mb: u64,
) -> std::result::Result<String, String> {
    validate_memory_cap(soft_mb, hard_mb, swap_mb)?;
    match memory_cap_target() {
        MemoryCapTarget::NotPossible => Err(
            "SyncBear shares a memory group with other programs, so a cap here would \
             limit them too. Start SyncBear as the syncbear service to use a cap."
                .into(),
        ),
        MemoryCapTarget::OwnCgroup(dir) => {
            #[cfg(target_os = "linux")]
            {
                write_memory_limits(&dir, soft_mb, hard_mb, swap_mb)?;
                if read_memory_cap() != Some((soft_mb, hard_mb, swap_mb)) {
                    return Err("the kernel did not keep the new cap".into());
                }
            }
            #[cfg(not(target_os = "linux"))]
            let _ = &dir;
            Ok(format!(
                "Memory cap set to {soft_mb} MB soft, {hard_mb} MB hard and {swap_mb} MB \
                 swap. It holds until SyncBear stops."
            ))
        }
        MemoryCapTarget::Service => {
            let soft = format!("MemoryHigh={soft_mb}M");
            let hard = format!("MemoryMax={hard_mb}M");
            let swap = format!("MemorySwapMax={swap_mb}M");
            let out = std::process::Command::new("systemctl")
                .args([
                    "--user",
                    "set-property",
                    "syncbear.service",
                    &soft,
                    &hard,
                    &swap,
                ])
                .output()
                .map_err(|e| format!("could not run systemctl: {e}"))?;
            if !out.status.success() {
                let err = String::from_utf8_lossy(&out.stderr);
                let err = err.trim();
                return Err(if err.is_empty() {
                    "systemd did not accept the cap".to_string()
                } else {
                    format!("systemd did not accept the cap: {err}")
                });
            }
            Ok(format!(
                "Memory cap set to {soft_mb} MB soft, {hard_mb} MB hard and {swap_mb} MB \
                 swap. It is saved for the next boot too."
            ))
        }
    }
}

/// Read one cgroup memory limit in MB. `max` means no limit and reads as 0.
/// Only the Linux cgroup reader and its tests call it, so other targets see it
/// as unused.
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
fn parse_memory_limit_mb(raw: &str) -> Option<u64> {
    let raw = raw.trim();
    if raw == "max" {
        return Some(0);
    }
    raw.parse::<u64>().ok().map(|bytes| bytes / (1024 * 1024))
}

/// The live memory cap of this process as `(soft MB, hard MB, swap MB)`.
///
/// A value of 0 means no limit, or no swap for the swap value. `None` means the
/// limits cannot be read, for example when the program does not run on Linux.
#[cfg(target_os = "linux")]
pub fn read_memory_cap() -> Option<(u64, u64, u64)> {
    let memberships = std::fs::read_to_string("/proc/self/cgroup").ok()?;
    let rel = memberships.lines().find_map(|line| line.strip_prefix("0::"))?;
    let dir = PathBuf::from("/sys/fs/cgroup").join(rel.trim().trim_start_matches('/'));
    let read = |name: &str| -> Option<u64> {
        parse_memory_limit_mb(&std::fs::read_to_string(dir.join(name)).ok()?)
    };
    let soft = read("memory.high")?;
    let hard = read("memory.max")?;
    let swap = read("memory.swap.max")?;
    Some((soft, hard, swap))
}

#[cfg(not(target_os = "linux"))]
pub fn read_memory_cap() -> Option<(u64, u64, u64)> {
    None
}

/// True when this process runs inside `syncbear.service`.
#[cfg(target_os = "linux")]
pub fn runs_in_syncbear_service() -> bool {
    std::fs::read_to_string("/proc/self/cgroup")
        .map(|memberships| {
            memberships.lines().any(|line| {
                line.rsplit('/')
                    .next()
                    .is_some_and(|name| name.starts_with("syncbear.service"))
            })
        })
        .unwrap_or(false)
}

#[cfg(not(target_os = "linux"))]
pub fn runs_in_syncbear_service() -> bool {
    false
}

/// Put the saved cap on the running app when it starts.
///
/// It does nothing when the saved pair is out of range or already live, and
/// when this process is not the `syncbear` service: there is no unit to set.
pub fn apply_saved_memory_cap(
    soft_mb: u64,
    hard_mb: u64,
    swap_mb: u64,
) -> std::result::Result<(), String> {
    if validate_memory_cap(soft_mb, hard_mb, swap_mb).is_err() {
        return Ok(());
    }
    if read_memory_cap() == Some((soft_mb, hard_mb, swap_mb)) {
        return Ok(());
    }
    match memory_cap_target() {
        MemoryCapTarget::NotPossible => Ok(()),
        MemoryCapTarget::OwnCgroup(dir) => {
            #[cfg(target_os = "linux")]
            {
                write_memory_limits(&dir, soft_mb, hard_mb, swap_mb)
            }
            #[cfg(not(target_os = "linux"))]
            {
                let _ = &dir;
                Ok(())
            }
        }
        MemoryCapTarget::Service => apply_memory_cap(soft_mb, hard_mb, swap_mb).map(|_| ()),
    }
}

pub fn matches_ignore(rel_path: &str, patterns: &[String]) -> bool {
    let norm_rel = normalize_rel_path(rel_path);
    let file_name = norm_rel.rsplit('/').next().unwrap_or(&norm_rel);
    if file_name.ends_with(".syncbear-tmp") {
        return true;
    }
    for pat in patterns {
        if let Some(prefix_raw) = pat.strip_prefix("path:") {
            let prefix = normalize_rel_path(prefix_raw);
            if !prefix.is_empty()
                && (norm_rel == prefix || norm_rel.starts_with(&format!("{prefix}/")))
            {
                return true;
            }
        } else if let Some(ext) = pat.strip_prefix("*.") {
            if norm_rel.ends_with(&format!(".{ext}")) {
                return true;
            }
        } else if let Some(prefix) = pat
            .strip_suffix('*')
            .filter(|prefix| !prefix.is_empty() && !prefix.contains('/'))
        {
            if file_name.starts_with(prefix) {
                return true;
            }
        } else {
            let norm_pat = normalize_rel_path(pat);
            if !norm_pat.is_empty() {
                let matched = if norm_pat.contains('/') {
                    norm_rel == norm_pat
                        || norm_rel.starts_with(&format!("{norm_pat}/"))
                        || norm_rel.ends_with(&format!("/{norm_pat}"))
                        || norm_rel.contains(&format!("/{norm_pat}/"))
                } else {
                    norm_rel.split('/').any(|seg| seg == norm_pat)
                };
                if matched {
                    return true;
                }
            }
        }
    }
    false
}

/// Write this process's memory use to stderr while `SYNCBEAR_MEM_TRACE` is set.
///
/// One line per scan phase, so a long run shows which phase keeps the memory.
pub fn memory_trace(label: &str) {
    use std::sync::OnceLock;
    static ENABLED: OnceLock<bool> = OnceLock::new();
    if !*ENABLED.get_or_init(|| std::env::var_os("SYNCBEAR_MEM_TRACE").is_some()) {
        return;
    }
    #[cfg(target_os = "linux")]
    {
        let Ok(status) = std::fs::read_to_string("/proc/self/status") else {
            return;
        };
        let field = |name: &str| -> u64 {
            status
                .lines()
                .find_map(|line| line.strip_prefix(name))
                .and_then(|rest| rest.split_whitespace().next())
                .and_then(|n| n.parse().ok())
                .unwrap_or(0)
        };
        eprintln!(
            "[mem] {label}: rss={}kB data={}kB swap={}kB",
            field("VmRSS:"),
            field("VmData:"),
            field("VmSwap:")
        );
    }
    #[cfg(not(target_os = "linux"))]
    let _ = label;
}

#[derive(Debug, Clone)]
pub struct LocalScannedFile {
    pub rel_path: String,
    pub size: i64,
    pub mtime_secs: i64,
}

pub fn collect_local_files(
    root: &Path,
    ignores: &[String],
) -> std::io::Result<HashMap<String, LocalScannedFile>> {
    collect_local_files_with_scan(root, ignores, None)
}

/// Same as `collect_local_files`, but counts each file into `scan` as it walks.
pub fn collect_local_files_with_scan(
    root: &Path,
    ignores: &[String],
    scan: Option<&ScanCounter>,
) -> std::io::Result<HashMap<String, LocalScannedFile>> {
    // Fill the map as the walk goes, so the whole tree is not held in a list
    // and then copied into the map as a second full copy.
    let mut map = HashMap::new();
    if root.exists() {
        collect_files_recursive(root, root, ignores, &mut map, scan)?;
    }
    Ok(map)
}

fn collect_files_recursive(
    root: &Path,
    dir: &Path,
    ignores: &[String],
    out: &mut HashMap<String, LocalScannedFile>,
    scan: Option<&ScanCounter>,
) -> std::io::Result<()> {
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        let path = entry.path();
        let rel = path
            .strip_prefix(root)
            .unwrap_or(&path)
            .to_string_lossy()
            .replace('\\', "/");
        if rel.is_empty() || matches_ignore(&rel, ignores) {
            continue;
        }
        let meta = entry.metadata()?;
        if meta.is_dir() {
            collect_files_recursive(root, &path, ignores, out, scan)?;
        } else if meta.is_file() {
            let mtime = meta
                .modified()
                .ok()
                .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
                .map(|d| d.as_secs() as i64)
                .unwrap_or(0);
            if let Some(counter) = scan {
                counter.add_file(meta.len() as i64);
            }
            // Only the relative path is kept: the absolute path is a
            // PathBuf and its heap copy per file cost about 80 MB on a tree
            // of 780,000 files. It is rebuilt from the root when needed.
            out.insert(
                rel.clone(),
                LocalScannedFile {
                    rel_path: rel,
                    size: meta.len() as i64,
                    mtime_secs: mtime,
                },
            );
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    fn make_temp_dir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "syncbear-test-{name}-{}-{}",
            std::process::id(),
            now_epoch_secs()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn make_pair(id: &str, src: PathBuf, dst: PathBuf, direction: SyncDirection) -> SyncPair {
        SyncPair {
            id: id.to_string(),
            name: format!("Test {id}"),
            enabled: true,
            direction,
            source: Endpoint::Local { path: src },
            target: Endpoint::Local { path: dst },
            db_path_override: None,
            ignore_patterns: vec!["*.tmp".into()],
            excluded_paths: vec![],
            poll_interval_secs: 60,
            start_on_launch: true,
        }
    }

    #[test]
    fn test_ram_budget_validation() {
        let ok = RamBudget::default();
        assert!(ok.validate().is_ok());

        let too_small = RamBudget {
            max_buffer_pool_mb: 1,
            max_concurrent_transfers: 4,
            chunk_size_kb: 1024,
            worker_threads: 2,
            max_bandwidth_kbps: 0,
        };
        assert!(too_small.validate().is_err());
    }

    #[test]
    fn a_cgroup_memory_limit_reads_in_mb() {
        assert_eq!(parse_memory_limit_mb("2147483648\n"), Some(2048));
        assert_eq!(parse_memory_limit_mb("max\n"), Some(0));
        assert_eq!(parse_memory_limit_mb("nonsense"), None);
        // The cap reader must never panic, even outside a cgroup.
        let _ = read_memory_cap();
    }

    #[test]
    fn memory_cap_keeps_the_soft_limit_below_the_hard_one() {
        let (soft, hard, swap) = recommended_memory_cap();
        assert!(validate_memory_cap(soft, hard, swap).is_ok());
        // The recommendation must sit above the 1,700 MB scan peak we measured.
        assert!(soft >= 1_700);
        assert!(hard > soft);
        assert!(swap > 0 && swap < hard);
        assert!(validate_memory_cap(hard, soft, swap).is_err());
        assert!(validate_memory_cap(MEMORY_SOFT_FLOOR_MB - 1, hard, swap).is_err());
        assert!(validate_memory_cap(soft, MEMORY_HARD_CEILING_MB + 1, swap).is_err());
        // No swap at all is a valid choice.
        assert!(validate_memory_cap(soft, hard, 0).is_ok());
        assert!(validate_memory_cap(soft, hard, MEMORY_HARD_CEILING_MB + 1).is_err());
    }

    #[test]
    fn scan_counter_adds_files_and_bytes() {
        let counter = ScanCounter::new();
        assert_eq!(counter.files(), 0);
        counter.add_file(100);
        counter.add_file(0);
        assert_eq!(counter.files(), 2);
        assert_eq!(counter.bytes(), 100);
    }

    #[test]
    fn local_scan_counts_files_into_the_counter() {
        let dir = make_temp_dir("scan-count");
        std::fs::create_dir_all(dir.join("sub")).unwrap();
        std::fs::write(dir.join("a.txt"), b"hello").unwrap();
        std::fs::write(dir.join("sub/b.txt"), b"world!").unwrap();
        let counter = ScanCounter::new();
        let found = collect_local_files_with_scan(&dir, &[], Some(counter.as_ref())).unwrap();
        assert_eq!(found.len(), 2);
        assert_eq!(counter.files(), 2);
        assert_eq!(counter.bytes(), 11);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_buffer_pool_counts_live_bytes() {
        let pool = BufferPool::from_budget(&RamBudget::default()).unwrap();
        assert_eq!(pool.live_bytes(), 0);
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            pool.throttle_bytes(4096).await;
            pool.throttle_bytes(2048).await;
        });
        assert_eq!(pool.live_bytes(), 6144);
    }

    #[test]
    fn test_buffer_pool_bandwidth_throttle() {
        let budget = RamBudget {
            max_bandwidth_kbps: 100,
            ..RamBudget::default()
        };
        let pool = BufferPool::from_budget(&budget).unwrap();
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let start = std::time::Instant::now();
        rt.block_on(async {
            // 20 KB at 100 KB/s = ~200ms pacing across two calls.
            pool.throttle_bytes(10 * 1024).await;
            pool.throttle_bytes(10 * 1024).await;
        });
        assert!(start.elapsed() >= Duration::from_millis(150));
    }

    #[test]
    fn test_sync_pair_default_poll_interval_serde() {
        let raw = r#"{
            "id": "p1",
            "name": "Pair",
            "enabled": true,
            "direction": "bidirectional",
            "source": { "type": "local", "path": "/tmp/src" },
            "target": { "type": "local", "path": "/tmp/dst" },
            "db_path_override": null,
            "ignore_patterns": []
        }"#;
        let pair: SyncPair = serde_json::from_str(raw).unwrap();
        assert_eq!(pair.poll_interval_secs, 60);
        assert!(pair.excluded_paths.is_empty());
    }

    #[test]
    fn test_temp_and_conflict_paths() {
        let base = Path::new("/tmp/docs");
        let p = base.join("report.pdf");
        assert_eq!(temp_path_for(&p), base.join(".report.pdf.syncbear-tmp"));
        let c = conflict_path_for(&p, 1_700_000_000);
        assert_eq!(
            c,
            base.join("report.syncbear-conflict-20231114-221320.pdf")
        );
        assert!(matches_ignore("sub/.report.pdf.syncbear-tmp", &[]));
    }

    #[test]
    fn test_bidirectional_sync_delete_and_conflict() {
        let root = make_temp_dir("bidir");
        let src = root.join("src");
        let dst = root.join("dst");
        let db = root.join("state.db");
        std::fs::create_dir_all(&src).unwrap();
        std::fs::create_dir_all(&dst).unwrap();

        std::fs::write(src.join("alpha.txt"), b"hello alpha").unwrap();
        std::fs::write(dst.join("beta.txt"), b"hello beta").unwrap();

        let pair = make_pair("p1", src.clone(), dst.clone(), SyncDirection::Bidirectional);
        let budget = RamBudget::default();
        let delete_guard = DeleteGuardConfig {
            policy: DeletePolicy::PermanentDelete,
            ..Default::default()
        };

        // First sync: alpha uploaded, beta downloaded.
        let r1 = engine::run_sync_pair_with_guard(&db, &pair, &budget, &delete_guard).unwrap();
        assert_eq!(r1.uploaded, 1);
        assert_eq!(r1.downloaded, 1);
        assert_eq!(std::fs::read(dst.join("alpha.txt")).unwrap(), b"hello alpha");
        assert_eq!(std::fs::read(src.join("beta.txt")).unwrap(), b"hello beta");

        // Second sync: nothing changed -> all skipped.
        let r2 = engine::run_sync_pair_with_guard(&db, &pair, &budget, &delete_guard).unwrap();
        assert_eq!(r2.uploaded, 0);
        assert_eq!(r2.downloaded, 0);
        assert_eq!(r2.skipped, 2);

        // Delete alpha on target -> should propagate deletion to source.
        std::fs::remove_file(dst.join("alpha.txt")).unwrap();
        let r3 = engine::run_sync_pair_with_guard(&db, &pair, &budget, &delete_guard).unwrap();
        assert_eq!(r3.deleted_local, 1);
        assert!(!src.join("alpha.txt").exists());

        // Modify beta on both sides with different sizes & mtimes -> conflict copy created.
        std::thread::sleep(Duration::from_millis(50));
        std::fs::write(src.join("beta.txt"), b"source edit 12345").unwrap();
        let mut f_dst = std::fs::File::create(dst.join("beta.txt")).unwrap();
        f_dst.write_all(b"target edit longer content").unwrap();
        f_dst
            .set_modified(SystemTime::now() + Duration::from_secs(10))
            .unwrap();

        let r4 = engine::run_sync_pair_with_guard(&db, &pair, &budget, &delete_guard).unwrap();
        assert_eq!(r4.conflicts, 1);
        let conflict_count = std::fs::read_dir(&src)
            .unwrap()
            .filter_map(|e| e.ok())
            .filter(|e| e.file_name().to_string_lossy().contains("syncbear-conflict"))
            .count();
        assert_eq!(conflict_count, 1);

        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn test_upload_and_download_only_directions() {
        let root = make_temp_dir("dir");
        let src = root.join("src");
        let dst = root.join("dst");
        let db = root.join("state.db");
        std::fs::create_dir_all(&src).unwrap();
        std::fs::create_dir_all(&dst).unwrap();

        std::fs::write(src.join("up.txt"), b"upload me").unwrap();
        std::fs::write(dst.join("down.txt"), b"download me").unwrap();

        let up_pair = make_pair("up", src.clone(), dst.clone(), SyncDirection::UploadOnly);
        let budget = RamBudget::default();
        let guard = DeleteGuardConfig::default();

        let r_up = engine::run_sync_pair_with_guard(&db, &up_pair, &budget, &guard).unwrap();
        assert_eq!(r_up.uploaded, 1);
        assert_eq!(r_up.downloaded, 0);
        assert!(dst.join("up.txt").exists());
        assert!(!src.join("down.txt").exists());

        let down_pair = make_pair("down", src.clone(), dst.clone(), SyncDirection::DownloadOnly);
        let r_down = engine::run_sync_pair_with_guard(&db, &down_pair, &budget, &guard).unwrap();
        assert_eq!(r_down.downloaded, 1);
        assert!(src.join("down.txt").exists());

        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn test_unmounted_nas_pauses_without_deletion() {
        let root = make_temp_dir("nas");
        let src = root.join("src");
        let unmounted = root.join("not_mounted_nas");
        let db = root.join("state.db");
        std::fs::create_dir_all(&src).unwrap();
        std::fs::write(src.join("precious.txt"), b"keep me safe").unwrap();

        let pair = SyncPair {
            id: "nas1".into(),
            name: "NAS Test".into(),
            enabled: true,
            direction: SyncDirection::Bidirectional,
            source: Endpoint::Local { path: src.clone() },
            target: Endpoint::NasSmb {
                mount_path: unmounted,
                share_hint: Some("//nas/share".into()),
                require_mount: true,
            },
            db_path_override: None,
            ignore_patterns: vec![],
            excluded_paths: vec![],
            poll_interval_secs: 60,
            start_on_launch: true,
        };
        let report = engine::run_sync_pair_with_guard(
            &db,
            &pair,
            &RamBudget::default(),
            &DeleteGuardConfig::default(),
        )
        .unwrap();
        assert!(report.paused_reason.is_some());
        assert_eq!(report.deleted_local, 0);
        assert!(src.join("precious.txt").exists());

        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn test_is_path_excluded_boundaries() {
        let excluded = vec!["/Photos/".to_string(), "Work/Archive".to_string()];
        assert!(is_path_excluded("Photos", &excluded));
        assert!(is_path_excluded("Photos/2026/img.jpg", &excluded));
        assert!(!is_path_excluded("Photos2/img.jpg", &excluded));
        assert!(is_path_excluded("Work/Archive/old.zip", &excluded));
        assert!(!is_path_excluded("Work/Current/new.md", &excluded));
    }

    #[test]
    fn a_conflict_copy_is_not_synced() {
        assert!(is_conflict_copy_path(
            "Docs/report.syncbear-conflict-20261213-012002.pdf"
        ));
        assert!(is_conflict_copy_path(
            "Arduino/LICENSE.syncbear-conflict-20261213-012002.syncbear-conflict-20261213-082201"
        ));
        assert!(is_conflict_copy_path(
            "Docs/report (conflicted copy 2026-12-08 180047).pdf"
        ));
        assert!(!is_conflict_copy_path("Docs/report.pdf"));
        assert!(!is_conflict_copy_path("Docs/syncbear-conflict-.pdf"));
        assert!(!is_conflict_copy_path("Docs/report (conflicted copy).pdf"));
    }

    #[test]
    fn test_safe_join_rel_rejects_traversal() {
        let root = Path::new("/tmp/syncbear-safe-join-root");
        assert_eq!(
            safe_join_rel(root, "docs/report.pdf").unwrap(),
            root.join("docs").join("report.pdf")
        );
        assert_eq!(
            safe_join_rel(root, "..hidden/.gitignore").unwrap(),
            root.join("..hidden").join(".gitignore")
        );
        assert!(safe_join_rel(root, "").is_err());
        assert!(safe_join_rel(root, "../etc/passwd").is_err());
        assert!(safe_join_rel(root, "a/../../etc/passwd").is_err());
        assert!(safe_join_rel(root, "a/./b").is_err());
        assert!(safe_join_rel(root, "/abs/path").is_err());
        assert!(safe_join_rel(root, r"..\secret").is_err());
        assert!(safe_join_rel(root, "C:secret.txt").is_err());
        assert!(safe_join_rel(root, "bad\0file").is_err());
    }

    #[test]
    fn test_matches_ignore_segment_boundaries() {
        let patterns = vec![
            "target".to_string(),
            ".git".to_string(),
            "build/cache".to_string(),
            "*.tmp".to_string(),
        ];
        assert!(matches_ignore("target/debug/syncbear", &patterns));
        assert!(matches_ignore("crate/target/artifact", &patterns));
        assert!(!matches_ignore("docs/sales_target.xlsx", &patterns));

        assert!(matches_ignore(".git/config", &patterns));
        assert!(!matches_ignore(".github/workflows/ci.yml", &patterns));
        assert!(!matches_ignore(".gitignore", &patterns));

        assert!(matches_ignore("build/cache/index.bin", &patterns));
        assert!(matches_ignore("app/build/cache", &patterns));
        assert!(!matches_ignore("build/cache2/index.bin", &patterns));
        assert!(matches_ignore("notes/draft.tmp", &patterns));
    }

    #[test]
    fn test_matches_ignore_prefix_wildcard() {
        let patterns = vec!["~$*".to_string(), ".~*".to_string()];
        assert!(matches_ignore("Docs/~$report.docx", &patterns));
        assert!(matches_ignore(".~lock.file#", &patterns));
        assert!(!matches_ignore("Docs/report.docx", &patterns));
    }

    #[test]
    fn test_default_ignore_patterns_follow_service() {
        let nextcloud = Endpoint::Nextcloud {
            base_url: "https://cloud.example.com".into(),
            remote_path: "/".into(),
            username: "user".into(),
        };
        let nc = default_ignore_patterns_for_endpoint(&nextcloud);
        assert!(nc.iter().any(|p| p == ".htaccess"));
        assert!(nc.iter().any(|p| p == "*.filepart"));
        assert!(nc.iter().any(|p| p == "*.part"));

        let dropbox = Endpoint::Dropbox {
            root_path: "/".into(),
            account_label: None,
        };
        let dbx = default_ignore_patterns_for_endpoint(&dropbox);
        assert!(dbx.iter().any(|p| p == "desktop.ini"));
        assert!(dbx.iter().any(|p| p == "Thumbs.db"));
        assert!(dbx.iter().any(|p| p == "~$*"));
    }

    #[test]
    fn test_load_or_default_backs_up_corrupt_config() {
        let root = make_temp_dir("corrupt-cfg");
        let cfg_path = root.join("config.json");
        std::fs::write(&cfg_path, "{ not valid json").unwrap();

        let loaded = AppConfig::load_or_default(&cfg_path);
        assert!(loaded.pairs.is_empty());
        assert!(!cfg_path.exists());

        let backups: Vec<_> = std::fs::read_dir(&root)
            .unwrap()
            .filter_map(|e| e.ok())
            .filter(|e| {
                e.file_name()
                    .to_string_lossy()
                    .starts_with("config.json.corrupt-")
            })
            .collect();
        assert_eq!(backups.len(), 1);
        assert_eq!(
            std::fs::read_to_string(backups[0].path()).unwrap(),
            "{ not valid json"
        );

        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn blocked_deletions_persist_until_cleared() {
        let root = make_temp_dir("blocked-deletions");
        let db = root.join("state.db");
        let record = BlockedDeletionsRecord {
            pair_id: "pair-1".into(),
            reason: "Delete Guard triggered: 3 planned deletions exceed threshold of 2".into(),
            local_paths: vec!["Docs/a.txt".into(), "Docs/b.txt".into()],
            remote_paths: vec!["Server/c.txt".into()],
        };
        save_blocked_deletions(&db, &record).unwrap();
        let loaded = load_blocked_deletions(&db, "pair-1")
            .unwrap()
            .expect("the blocked list should survive a reopen");
        assert_eq!(loaded, record);

        clear_blocked_deletions(&db, "pair-1").unwrap();
        assert!(load_blocked_deletions(&db, "pair-1").unwrap().is_none());
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn approved_deletions_persist_merge_remove_and_clear() {
        let root = make_temp_dir("approved-deletions");
        let db = root.join("state.db");

        let first = ApprovedDeletions {
            local: ["a.txt".to_string(), "b.txt".to_string()]
                .into_iter()
                .collect(),
            remote: ["r1.txt".to_string()].into_iter().collect(),
        };
        save_approved_deletions(&db, "pair-1", &first).unwrap();

        let second = ApprovedDeletions {
            local: ["b.txt".to_string(), "c.txt".to_string()]
                .into_iter()
                .collect(),
            remote: ["r2.txt".to_string()].into_iter().collect(),
        };
        save_approved_deletions(&db, "pair-1", &second).unwrap();

        let loaded = load_approved_deletions(&db, "pair-1").unwrap();
        assert_eq!(
            loaded.local,
            ["a.txt", "b.txt", "c.txt"]
                .into_iter()
                .map(String::from)
                .collect()
        );
        assert_eq!(
            loaded.remote,
            ["r1.txt", "r2.txt"]
                .into_iter()
                .map(String::from)
                .collect()
        );

        let conn = open_state_db(&db).unwrap();
        remove_approved_deletion(&conn, "pair-1", false, "a.txt").unwrap();
        remove_approved_deletion(&conn, "pair-1", true, "r1.txt").unwrap();
        drop(conn);

        let after_remove = load_approved_deletions(&db, "pair-1").unwrap();
        assert!(!after_remove.local.contains("a.txt"));
        assert!(after_remove.local.contains("b.txt"));
        assert!(after_remove.local.contains("c.txt"));
        assert!(!after_remove.remote.contains("r1.txt"));
        assert!(after_remove.remote.contains("r2.txt"));

        clear_approved_deletions(&db, "pair-1").unwrap();
        let after_clear = load_approved_deletions(&db, "pair-1").unwrap();
        assert!(after_clear.local.is_empty());
        assert!(after_clear.remote.is_empty());
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn prune_blocked_deletions_updates_and_clears_when_empty() {
        let root = make_temp_dir("prune-blocked");
        let db = root.join("state.db");
        let record = BlockedDeletionsRecord {
            pair_id: "pair-1".into(),
            reason: "Delete Guard triggered".into(),
            local_paths: vec!["a.txt".into(), "b.txt".into()],
            remote_paths: vec!["r.txt".into()],
        };
        save_blocked_deletions(&db, &record).unwrap();

        let partial = prune_blocked_deletions(
            &db,
            "pair-1",
            &["a.txt".to_string()].into_iter().collect(),
            &HashSet::new(),
        )
        .unwrap()
        .expect("remaining paths should stay persisted");
        assert_eq!(partial.local_paths, vec!["b.txt".to_string()]);
        assert_eq!(partial.remote_paths, vec!["r.txt".to_string()]);

        let empty = prune_blocked_deletions(
            &db,
            "pair-1",
            &["b.txt".to_string()].into_iter().collect(),
            &["r.txt".to_string()].into_iter().collect(),
        )
        .unwrap();
        assert!(empty.is_none());
        assert!(load_blocked_deletions(&db, "pair-1").unwrap().is_none());
        let _ = std::fs::remove_dir_all(&root);
    }
}
