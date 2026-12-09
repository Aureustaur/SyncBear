pub mod conflicts;
pub mod credentials;
pub mod engine;
pub mod providers;
pub mod timeparse;
pub mod trash;
pub mod watcher;

pub use conflicts::{
    parse_conflict_filename, resolve_conflict, scan_pair_conflicts, ConflictRecord,
    ConflictResolution,
};

pub use engine::{
    cleanup_deselected_local_only, preview_sync_pair, preview_sync_pair_async,
    preview_sync_pair_async_with_guard, preview_sync_pair_with_guard, run_sync_pair,
    run_sync_pair_async, run_sync_pair_async_with_options, run_sync_pair_async_with_progress,
    run_sync_pair_with_guard, SelectiveCleanupReport, SyncPlanPreview, SyncProgress,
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
        .build()
        .map_err(|e| format!("failed to build HTTP client: {e}"))
}

use rusqlite::{params, Connection, Result};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeSet, HashMap};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::{Mutex, OwnedSemaphorePermit, Semaphore};
use tokio::task::JoinSet;
use tracing::{debug, info, warn};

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

/// Semaphore-backed transfer and chunk-buffer pool bounding RAM usage (and optional bandwidth).
#[derive(Clone)]
pub struct BufferPool {
    chunk_permits: Arc<Semaphore>,
    transfer_permits: Arc<Semaphore>,
    chunk_size: usize,
    total_chunks: usize,
    limiter: Option<Arc<BandwidthLimiter>>,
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
            chunk_size: budget.chunk_bytes(),
            total_chunks,
            limiter,
        })
    }

    pub async fn throttle_bytes(&self, bytes: usize) {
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
    if let Some(rest) = raw.strip_prefix("~/") {
        if let Some(home) = dirs::home_dir() {
            return home.join(rest);
        }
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
            if oct.iter().all(|b| (b'0'..=b'7').contains(b)) {
                if let Ok(s) = std::str::from_utf8(oct) {
                    if let Ok(val) = u8::from_str_radix(s, 8) {
                        out.push(val);
                        i += 4;
                        continue;
                    }
                }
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
    if (mp == "/" || mp == "/home") && !is_network_or_fuse {
        return false;
    }
    true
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

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AppConfig {
    pub db_path: PathBuf,
    pub minimize_to_tray: bool,
    pub autostart_enabled: bool,
    #[serde(default)]
    pub theme_mode: ThemeMode,
    #[serde(default = "default_true")]
    pub notifications_enabled: bool,
    #[serde(default)]
    pub delete_guard: DeleteGuardConfig,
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
            theme_mode: ThemeMode::System,
            notifications_enabled: true,
            delete_guard: DeleteGuardConfig::default(),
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
            Ok(raw) => serde_json::from_str(&raw).unwrap_or_default(),
            Err(_) => Self::default(),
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
        "[Unit]\nDescription=SyncBear RAM-Capped Sync Runner\nAfter=network-online.target\n\n[Service]\nType=simple\nExecStart={}\nRestart=on-failure\nRestartSec=5\n\n[Install]\nWantedBy=default.target\n",
        exec_path.display()
    );
    std::fs::write(&unit_path, unit_content).map_err(|e| e.to_string())?;
    let _ = std::process::Command::new("systemctl")
        .args(["--user", "daemon-reload"])
        .status();
    let status = std::process::Command::new("systemctl")
        .args(["--user", "enable", "--now", "syncbear.service"])
        .status()
        .map_err(|e| e.to_string())?;
    if !status.success() {
        return Err("systemctl --user enable --now syncbear.service returned non-zero".into());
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
        } else if !pat.is_empty() && norm_rel.contains(pat) {
            return true;
        }
    }
    false
}

#[derive(Debug, Clone)]
pub struct LocalScannedFile {
    pub rel_path: String,
    pub abs_path: PathBuf,
    pub size: i64,
    pub mtime_secs: i64,
}

pub fn collect_local_files(
    root: &Path,
    ignores: &[String],
) -> std::io::Result<HashMap<String, LocalScannedFile>> {
    let mut vec_out = Vec::new();
    if root.exists() {
        collect_files_recursive(root, root, ignores, &mut vec_out)?;
    }
    let mut map = HashMap::with_capacity(vec_out.len());
    for (rel_path, abs_path, size, mtime_secs) in vec_out {
        map.insert(
            rel_path.clone(),
            LocalScannedFile {
                rel_path,
                abs_path,
                size,
                mtime_secs,
            },
        );
    }
    Ok(map)
}

fn collect_files_recursive(
    root: &Path,
    dir: &Path,
    ignores: &[String],
    out: &mut Vec<(String, PathBuf, i64, i64)>,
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
            collect_files_recursive(root, &path, ignores, out)?;
        } else if meta.is_file() {
            let mtime = meta
                .modified()
                .ok()
                .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
                .map(|d| d.as_secs() as i64)
                .unwrap_or(0);
            out.push((rel, path, meta.len() as i64, mtime));
        }
    }
    Ok(())
}

#[derive(Debug, Clone)]
enum PlannedOp {
    Upload {
        rel_path: String,
        src: PathBuf,
        dst: PathBuf,
    },
    Download {
        rel_path: String,
        src: PathBuf,
        dst: PathBuf,
    },
    ConflictCopyAndSync {
        rel_path: String,
        winner_is_src: bool,
        src: PathBuf,
        dst: PathBuf,
        conflict_src: PathBuf,
        conflict_dst: Option<PathBuf>,
    },
    DeleteLocal {
        rel_path: String,
        path: PathBuf,
    },
    DeleteRemote {
        rel_path: String,
        path: PathBuf,
    },
    RefreshBaseline {
        rel_path: String,
        local_size: i64,
        local_mtime: i64,
        remote_size: i64,
        remote_mtime_ms: i64,
    },
    PruneBaseline {
        rel_path: String,
    },
}

#[derive(Debug)]
enum ExecutedOp {
    Uploaded {
        rel_path: String,
        bytes: u64,
        local_size: i64,
        local_mtime: i64,
        remote_size: i64,
        remote_mtime_ms: i64,
    },
    Downloaded {
        rel_path: String,
        bytes: u64,
        local_size: i64,
        local_mtime: i64,
        remote_size: i64,
        remote_mtime_ms: i64,
    },
    ConflictResolved {
        rel_path: String,
        bytes: u64,
        local_size: i64,
        local_mtime: i64,
        remote_size: i64,
        remote_mtime_ms: i64,
    },
    DeletedLocal {
        rel_path: String,
    },
    DeletedRemote {
        rel_path: String,
    },
}

fn baseline_synced(b: &BaselineState) -> Option<&BaselineState> {
    if b.status == "synced" && b.local_size.is_some() && b.remote_size.is_some() {
        Some(b)
    } else {
        None
    }
}

fn matches_src_baseline(src: &LocalScannedFile, base: &BaselineState) -> bool {
    base.local_size == Some(src.size)
        && base
            .local_mtime
            .is_some_and(|mt| (mt - src.mtime_secs).abs() <= 2)
}

fn matches_dst_baseline(dst: &LocalScannedFile, base: &BaselineState) -> bool {
    base.remote_size == Some(dst.size)
        && base
            .remote_mtime_ms
            .is_some_and(|ms| (ms / 1000 - dst.mtime_secs).abs() <= 2)
}

fn files_identical(src: &LocalScannedFile, dst: &LocalScannedFile) -> bool {
    src.size == dst.size && (src.mtime_secs - dst.mtime_secs).abs() <= 2
}

/// Run a local/NAS sync pair with explicit `RamBudget`, returning a detailed `SyncReport`.
pub fn run_local_or_nas_pair_with_budget(
    conn: &Connection,
    pair: &SyncPair,
    budget: &RamBudget,
) -> std::result::Result<SyncReport, String> {
    let mut report = SyncReport {
        pair_id: pair.id.clone(),
        pair_name: pair.name.clone(),
        ..Default::default()
    };

    if !pair.source.is_ready() || !pair.target.is_ready() {
        let msg = format!(
            "Endpoint not ready for pair [{}] (check path or NAS mount); paused safely without deleting files",
            pair.name
        );
        warn!("{msg}");
        report.paused_reason = Some(msg.clone());
        report.warnings.push(msg);
        return Ok(report);
    }

    let (src_root, dst_root) = match (&pair.source, &pair.target) {
        (Endpoint::Local { path: s }, Endpoint::Local { path: d }) => {
            (expand_tilde(s), expand_tilde(d))
        }
        (Endpoint::Local { path: s }, Endpoint::NasSmb { mount_path: d, .. }) => {
            (expand_tilde(s), expand_tilde(d))
        }
        (Endpoint::NasSmb { mount_path: s, .. }, Endpoint::Local { path: d }) => {
            (expand_tilde(s), expand_tilde(d))
        }
        (Endpoint::NasSmb { mount_path: s, .. }, Endpoint::NasSmb { mount_path: d, .. }) => {
            (expand_tilde(s), expand_tilde(d))
        }
        _ => {
            return Err(
                "run_local_or_nas_pair currently supports Local and NasSmb endpoints".into(),
            )
        }
    };

    if !src_root.exists() {
        return Err(format!("Source path does not exist: {}", src_root.display()));
    }
    if !dst_root.exists() {
        std::fs::create_dir_all(&dst_root).map_err(|e| e.to_string())?;
    }

    let effective_ignores = pair.effective_ignore_patterns();
    let pool = BufferPool::from_budget(budget)?;
    let src_files = collect_local_files(&src_root, &effective_ignores)
        .map_err(|e| format!("scan source {}: {e}", src_root.display()))?;
    let dst_files = collect_local_files(&dst_root, &effective_ignores)
        .map_err(|e| format!("scan target {}: {e}", dst_root.display()))?;
    let baselines = load_pair_file_states(conn, &pair.id).map_err(|e| e.to_string())?;

    let mut all_paths = BTreeSet::new();
    all_paths.extend(src_files.keys().cloned());
    all_paths.extend(dst_files.keys().cloned());
    all_paths.extend(baselines.keys().cloned());

    let now = now_epoch_secs();
    let mut ops = Vec::new();

    for rel in all_paths {
        if is_path_excluded(&rel, &pair.excluded_paths) {
            if baselines.contains_key(&rel) {
                ops.push(PlannedOp::PruneBaseline { rel_path: rel });
            }
            continue;
        }
        let src = src_files.get(&rel);
        let dst = dst_files.get(&rel);
        let base = baselines.get(&rel).and_then(baseline_synced);

        match (src, dst, base) {
            (Some(s), Some(d), b_opt) => {
                if files_identical(s, d) {
                    report.skipped += 1;
                    let needs_refresh = b_opt.is_none_or(|b| {
                        !matches_src_baseline(s, b) || !matches_dst_baseline(d, b)
                    });
                    if needs_refresh {
                        ops.push(PlannedOp::RefreshBaseline {
                            rel_path: rel,
                            local_size: s.size,
                            local_mtime: s.mtime_secs,
                            remote_size: d.size,
                            remote_mtime_ms: d.mtime_secs * 1000,
                        });
                    }
                    continue;
                }

                match (pair.direction, b_opt) {
                    (SyncDirection::UploadOnly, _) => {
                        ops.push(PlannedOp::Upload {
                            rel_path: rel,
                            src: s.abs_path.clone(),
                            dst: dst_root.join(&s.rel_path),
                        });
                    }
                    (SyncDirection::DownloadOnly, Some(b)) => {
                        let s_mod = !matches_src_baseline(s, b);
                        let d_mod = !matches_dst_baseline(d, b);
                        if d_mod && !s_mod {
                            ops.push(PlannedOp::Download {
                                rel_path: rel,
                                src: d.abs_path.clone(),
                                dst: src_root.join(&d.rel_path),
                            });
                        } else if d_mod && s_mod {
                            ops.push(PlannedOp::ConflictCopyAndSync {
                                rel_path: rel,
                                winner_is_src: false,
                                src: s.abs_path.clone(),
                                dst: d.abs_path.clone(),
                                conflict_src: conflict_path_for(&s.abs_path, now),
                                conflict_dst: None,
                            });
                        } else {
                            report.skipped += 1;
                        }
                    }
                    (SyncDirection::DownloadOnly, None) => {
                        ops.push(PlannedOp::ConflictCopyAndSync {
                            rel_path: rel,
                            winner_is_src: false,
                            src: s.abs_path.clone(),
                            dst: d.abs_path.clone(),
                            conflict_src: conflict_path_for(&s.abs_path, now),
                            conflict_dst: None,
                        });
                    }
                    (SyncDirection::Bidirectional, Some(b)) => {
                        let s_mod = !matches_src_baseline(s, b);
                        let d_mod = !matches_dst_baseline(d, b);
                        match (s_mod, d_mod) {
                            (true, false) => ops.push(PlannedOp::Upload {
                                rel_path: rel,
                                src: s.abs_path.clone(),
                                dst: dst_root.join(&s.rel_path),
                            }),
                            (false, true) => ops.push(PlannedOp::Download {
                                rel_path: rel,
                                src: d.abs_path.clone(),
                                dst: src_root.join(&d.rel_path),
                            }),
                            (true, true) => {
                                let winner_is_src = s.mtime_secs >= d.mtime_secs;
                                let conflict_rel_dst = conflict_path_for(&d.abs_path, now);
                                ops.push(PlannedOp::ConflictCopyAndSync {
                                    rel_path: rel,
                                    winner_is_src,
                                    src: s.abs_path.clone(),
                                    dst: d.abs_path.clone(),
                                    conflict_src: conflict_path_for(&s.abs_path, now),
                                    conflict_dst: Some(conflict_rel_dst),
                                });
                            }
                            (false, false) => report.skipped += 1,
                        }
                    }
                    (SyncDirection::Bidirectional, None) => {
                        let winner_is_src = s.mtime_secs >= d.mtime_secs;
                        ops.push(PlannedOp::ConflictCopyAndSync {
                            rel_path: rel,
                            winner_is_src,
                            src: s.abs_path.clone(),
                            dst: d.abs_path.clone(),
                            conflict_src: conflict_path_for(&s.abs_path, now),
                            conflict_dst: Some(conflict_path_for(&d.abs_path, now)),
                        });
                    }
                }
            }
            (Some(s), None, Some(b)) => {
                let s_mod = !matches_src_baseline(s, b);
                match pair.direction {
                    SyncDirection::UploadOnly => ops.push(PlannedOp::Upload {
                        rel_path: rel,
                        src: s.abs_path.clone(),
                        dst: dst_root.join(&s.rel_path),
                    }),
                    SyncDirection::Bidirectional => {
                        if s_mod {
                            ops.push(PlannedOp::Upload {
                                rel_path: rel,
                                src: s.abs_path.clone(),
                                dst: dst_root.join(&s.rel_path),
                            });
                        } else {
                            ops.push(PlannedOp::DeleteLocal {
                                rel_path: rel,
                                path: s.abs_path.clone(),
                            });
                        }
                    }
                    SyncDirection::DownloadOnly => {
                        if !s_mod {
                            ops.push(PlannedOp::DeleteLocal {
                                rel_path: rel,
                                path: s.abs_path.clone(),
                            });
                        } else {
                            report.warnings.push(format!(
                                "Skipped deleting locally modified file in DownloadOnly mode: {rel}"
                            ));
                            report.skipped += 1;
                        }
                    }
                }
            }
            (Some(s), None, None) => match pair.direction {
                SyncDirection::Bidirectional | SyncDirection::UploadOnly => {
                    ops.push(PlannedOp::Upload {
                        rel_path: rel,
                        src: s.abs_path.clone(),
                        dst: dst_root.join(&s.rel_path),
                    });
                }
                SyncDirection::DownloadOnly => {
                    report.skipped += 1;
                }
            },
            (None, Some(d), Some(b)) => {
                let d_mod = !matches_dst_baseline(d, b);
                match pair.direction {
                    SyncDirection::DownloadOnly => ops.push(PlannedOp::Download {
                        rel_path: rel,
                        src: d.abs_path.clone(),
                        dst: src_root.join(&d.rel_path),
                    }),
                    SyncDirection::Bidirectional => {
                        if d_mod {
                            ops.push(PlannedOp::Download {
                                rel_path: rel,
                                src: d.abs_path.clone(),
                                dst: src_root.join(&d.rel_path),
                            });
                        } else {
                            ops.push(PlannedOp::DeleteRemote {
                                rel_path: rel,
                                path: d.abs_path.clone(),
                            });
                        }
                    }
                    SyncDirection::UploadOnly => {
                        if !d_mod {
                            ops.push(PlannedOp::DeleteRemote {
                                rel_path: rel,
                                path: d.abs_path.clone(),
                            });
                        } else {
                            report.warnings.push(format!(
                                "Skipped deleting target-modified file in UploadOnly mode: {rel}"
                            ));
                            report.skipped += 1;
                        }
                    }
                }
            }
            (None, Some(d), None) => match pair.direction {
                SyncDirection::Bidirectional | SyncDirection::DownloadOnly => {
                    ops.push(PlannedOp::Download {
                        rel_path: rel,
                        src: d.abs_path.clone(),
                        dst: src_root.join(&d.rel_path),
                    });
                }
                SyncDirection::UploadOnly => {
                    report.skipped += 1;
                }
            },
            (None, None, Some(_)) | (None, None, None) => {
                if baselines.contains_key(&rel) {
                    ops.push(PlannedOp::PruneBaseline { rel_path: rel });
                }
            }
        }
    }

    // Apply pure DB metadata updates synchronously first, then execute filesystem ops concurrently.
    let mut io_ops = Vec::new();
    for op in ops {
        match op {
            PlannedOp::RefreshBaseline {
                rel_path,
                local_size,
                local_mtime,
                remote_size,
                remote_mtime_ms,
            } => {
                upsert_synced_state(
                    conn,
                    &pair.id,
                    &rel_path,
                    local_size,
                    local_mtime,
                    remote_size,
                    remote_mtime_ms,
                    None,
                )
                .map_err(|e| e.to_string())?;
            }
            PlannedOp::PruneBaseline { rel_path } => {
                delete_file_state(conn, &pair.id, &rel_path).map_err(|e| e.to_string())?;
            }
            other => io_ops.push(other),
        }
    }

    if io_ops.is_empty() {
        return Ok(report);
    }

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(budget.worker_threads)
        .enable_all()
        .build()
        .map_err(|e| format!("failed to build tokio runtime: {e}"))?;

    let executed = rt.block_on(execute_local_ops(io_ops, pool))?;

    for item in executed {
        match item {
            ExecutedOp::Uploaded {
                rel_path,
                bytes,
                local_size,
                local_mtime,
                remote_size,
                remote_mtime_ms,
            } => {
                upsert_synced_state(
                    conn,
                    &pair.id,
                    &rel_path,
                    local_size,
                    local_mtime,
                    remote_size,
                    remote_mtime_ms,
                    None,
                )
                .map_err(|e| e.to_string())?;
                report.uploaded += 1;
                report.bytes_transferred += bytes;
            }
            ExecutedOp::Downloaded {
                rel_path,
                bytes,
                local_size,
                local_mtime,
                remote_size,
                remote_mtime_ms,
            } => {
                upsert_synced_state(
                    conn,
                    &pair.id,
                    &rel_path,
                    local_size,
                    local_mtime,
                    remote_size,
                    remote_mtime_ms,
                    None,
                )
                .map_err(|e| e.to_string())?;
                report.downloaded += 1;
                report.bytes_transferred += bytes;
            }
            ExecutedOp::ConflictResolved {
                rel_path,
                bytes,
                local_size,
                local_mtime,
                remote_size,
                remote_mtime_ms,
            } => {
                upsert_synced_state(
                    conn,
                    &pair.id,
                    &rel_path,
                    local_size,
                    local_mtime,
                    remote_size,
                    remote_mtime_ms,
                    None,
                )
                .map_err(|e| e.to_string())?;
                report.conflicts += 1;
                report.bytes_transferred += bytes;
            }
            ExecutedOp::DeletedLocal { rel_path } => {
                delete_file_state(conn, &pair.id, &rel_path).map_err(|e| e.to_string())?;
                report.deleted_local += 1;
            }
            ExecutedOp::DeletedRemote { rel_path } => {
                delete_file_state(conn, &pair.id, &rel_path).map_err(|e| e.to_string())?;
                report.deleted_remote += 1;
            }
        }
    }

    info!(
        pair = %pair.name,
        uploaded = report.uploaded,
        downloaded = report.downloaded,
        deleted_local = report.deleted_local,
        deleted_remote = report.deleted_remote,
        conflicts = report.conflicts,
        skipped = report.skipped,
        "Local/NAS sync run complete"
    );

    Ok(report)
}

async fn execute_local_ops(
    ops: Vec<PlannedOp>,
    pool: BufferPool,
) -> std::result::Result<Vec<ExecutedOp>, String> {
    let mut join_set: JoinSet<std::result::Result<ExecutedOp, String>> = JoinSet::new();

    for op in ops {
        let pool_c = pool.clone();
        join_set.spawn(async move {
            match op {
                PlannedOp::Upload { rel_path, src, dst } => {
                    let bytes = stream_copy_bounded(&src, &dst, &pool_c).await?;
                    let (ls, lm) = read_size_mtime(&src).await?;
                    let (rs, rm) = read_size_mtime(&dst).await?;
                    debug!(rel = %rel_path, bytes, "Uploaded local/NAS file");
                    Ok(ExecutedOp::Uploaded {
                        rel_path,
                        bytes,
                        local_size: ls,
                        local_mtime: lm,
                        remote_size: rs,
                        remote_mtime_ms: rm * 1000,
                    })
                }
                PlannedOp::Download { rel_path, src, dst } => {
                    let bytes = stream_copy_bounded(&src, &dst, &pool_c).await?;
                    let (ls, lm) = read_size_mtime(&dst).await?;
                    let (rs, rm) = read_size_mtime(&src).await?;
                    debug!(rel = %rel_path, bytes, "Downloaded local/NAS file");
                    Ok(ExecutedOp::Downloaded {
                        rel_path,
                        bytes,
                        local_size: ls,
                        local_mtime: lm,
                        remote_size: rs,
                        remote_mtime_ms: rm * 1000,
                    })
                }
                PlannedOp::ConflictCopyAndSync {
                    rel_path,
                    winner_is_src,
                    src,
                    dst,
                    conflict_src,
                    conflict_dst,
                } => {
                    let mut total_bytes = 0u64;
                    if winner_is_src {
                        // Preserve target's older version as conflict copy, then push source to target.
                        total_bytes += stream_copy_bounded(&dst, &conflict_src, &pool_c).await?;
                        if let Some(cdst) = conflict_dst {
                            total_bytes += stream_copy_bounded(&dst, &cdst, &pool_c).await?;
                        }
                        total_bytes += stream_copy_bounded(&src, &dst, &pool_c).await?;
                    } else {
                        // Preserve source's older version as conflict copy, then pull target to source.
                        total_bytes += stream_copy_bounded(&src, &conflict_src, &pool_c).await?;
                        if let Some(cdst) = conflict_dst {
                            total_bytes += stream_copy_bounded(&src, &cdst, &pool_c).await?;
                        }
                        total_bytes += stream_copy_bounded(&dst, &src, &pool_c).await?;
                    }
                    let (ls, lm) = read_size_mtime(&src).await?;
                    let (rs, rm) = read_size_mtime(&dst).await?;
                    warn!(rel = %rel_path, "Resolved sync conflict with conflict copy");
                    Ok(ExecutedOp::ConflictResolved {
                        rel_path,
                        bytes: total_bytes,
                        local_size: ls,
                        local_mtime: lm,
                        remote_size: rs,
                        remote_mtime_ms: rm * 1000,
                    })
                }
                PlannedOp::DeleteLocal { rel_path, path } => {
                    if tokio::fs::try_exists(&path).await.unwrap_or(false) {
                        tokio::fs::remove_file(&path)
                            .await
                            .map_err(|e| format!("delete {}: {e}", path.display()))?;
                    }
                    Ok(ExecutedOp::DeletedLocal { rel_path })
                }
                PlannedOp::DeleteRemote { rel_path, path } => {
                    if tokio::fs::try_exists(&path).await.unwrap_or(false) {
                        tokio::fs::remove_file(&path)
                            .await
                            .map_err(|e| format!("delete {}: {e}", path.display()))?;
                    }
                    Ok(ExecutedOp::DeletedRemote { rel_path })
                }
                PlannedOp::RefreshBaseline { .. } | PlannedOp::PruneBaseline { .. } => {
                    unreachable!("metadata ops handled before spawning")
                }
            }
        });
    }

    let mut out = Vec::with_capacity(join_set.len());
    while let Some(res) = join_set.join_next().await {
        let item = res.map_err(|e| format!("worker task panicked: {e}"))??;
        out.push(item);
    }
    Ok(out)
}

async fn read_size_mtime(path: &Path) -> std::result::Result<(i64, i64), String> {
    let meta = tokio::fs::metadata(path)
        .await
        .map_err(|e| format!("stat {}: {e}", path.display()))?;
    let mtime = meta
        .modified()
        .ok()
        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0);
    Ok((meta.len() as i64, mtime))
}

/// Legacy wrapper returning total transferred file count for local/NAS pairs.
pub fn run_local_or_nas_pair(
    conn: &Connection,
    pair: &SyncPair,
    chunk_size: usize,
) -> std::result::Result<usize, String> {
    let chunk_kb = (chunk_size / 1024).clamp(64, 16384);
    let budget = RamBudget {
        chunk_size_kb: chunk_kb,
        ..RamBudget::default()
    };
    let report = run_local_or_nas_pair_with_budget(conn, pair, &budget)?;
    if let Some(reason) = report.paused_reason {
        return Err(reason);
    }
    Ok(report.total_transferred_files())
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
        let p = Path::new("/tmp/docs/report.pdf");
        assert_eq!(temp_path_for(p), PathBuf::from("/tmp/docs/.report.pdf.syncbear-tmp"));
        let c = conflict_path_for(p, 1_700_000_000);
        assert_eq!(
            c,
            PathBuf::from("/tmp/docs/report.syncbear-conflict-20231114-221320.pdf")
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

        let conn = open_state_db(&db).unwrap();
        let pair = make_pair("p1", src.clone(), dst.clone(), SyncDirection::Bidirectional);
        let budget = RamBudget::default();

        // First sync: alpha uploaded, beta downloaded.
        let r1 = run_local_or_nas_pair_with_budget(&conn, &pair, &budget).unwrap();
        assert_eq!(r1.uploaded, 1);
        assert_eq!(r1.downloaded, 1);
        assert_eq!(std::fs::read(dst.join("alpha.txt")).unwrap(), b"hello alpha");
        assert_eq!(std::fs::read(src.join("beta.txt")).unwrap(), b"hello beta");

        // Second sync: nothing changed -> all skipped.
        let r2 = run_local_or_nas_pair_with_budget(&conn, &pair, &budget).unwrap();
        assert_eq!(r2.uploaded, 0);
        assert_eq!(r2.downloaded, 0);
        assert_eq!(r2.skipped, 2);

        // Delete alpha on target -> should propagate deletion to source.
        std::fs::remove_file(dst.join("alpha.txt")).unwrap();
        let r3 = run_local_or_nas_pair_with_budget(&conn, &pair, &budget).unwrap();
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

        let r4 = run_local_or_nas_pair_with_budget(&conn, &pair, &budget).unwrap();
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

        let conn = open_state_db(&db).unwrap();
        let up_pair = make_pair("up", src.clone(), dst.clone(), SyncDirection::UploadOnly);
        let budget = RamBudget::default();

        let r_up = run_local_or_nas_pair_with_budget(&conn, &up_pair, &budget).unwrap();
        assert_eq!(r_up.uploaded, 1);
        assert_eq!(r_up.downloaded, 0);
        assert!(dst.join("up.txt").exists());
        assert!(!src.join("down.txt").exists());

        let down_pair = make_pair("down", src.clone(), dst.clone(), SyncDirection::DownloadOnly);
        let r_down = run_local_or_nas_pair_with_budget(&conn, &down_pair, &budget).unwrap();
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

        let conn = open_state_db(&db).unwrap();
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
        };
        let report =
            run_local_or_nas_pair_with_budget(&conn, &pair, &RamBudget::default()).unwrap();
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
}
