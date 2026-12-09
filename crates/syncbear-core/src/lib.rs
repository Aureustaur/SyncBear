use rusqlite::{params, Connection, Result};
use serde::{Deserialize, Serialize};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::UNIX_EPOCH;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RamBudget {
    pub max_buffer_pool_mb: usize,
    pub max_concurrent_transfers: usize,
    pub chunk_size_kb: usize,
    pub worker_threads: usize,
}

impl Default for RamBudget {
    fn default() -> Self {
        Self {
            max_buffer_pool_mb: 128,
            max_concurrent_transfers: 4,
            chunk_size_kb: 1024,
            worker_threads: 4,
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

#[derive(Clone)]
pub struct BufferPool {
    chunk_permits: Arc<Semaphore>,
    transfer_permits: Arc<Semaphore>,
    chunk_size: usize,
    total_chunks: usize,
}

impl BufferPool {
    pub fn from_budget(budget: &RamBudget) -> std::result::Result<Self, String> {
        budget.validate()?;
        let total_chunks = budget.total_chunk_permits();
        Ok(Self {
            chunk_permits: Arc::new(Semaphore::new(total_chunks)),
            transfer_permits: Arc::new(Semaphore::new(budget.max_concurrent_transfers)),
            chunk_size: budget.chunk_bytes(),
            total_chunks,
        })
    }

    pub async fn acquire_transfer(&self) -> Result<OwnedSemaphorePermit, tokio::sync::AcquireError> {
        self.transfer_permits.clone().acquire_owned().await
    }

    pub async fn acquire_chunk(&self) -> Result<OwnedSemaphorePermit, tokio::sync::AcquireError> {
        self.chunk_permits.clone().acquire_owned().await
    }

    pub fn chunk_size(&self) -> usize {
        self.chunk_size
    }

    pub fn total_chunks(&self) -> usize {
        self.total_chunks
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Endpoint {
    Local { path: PathBuf },
    NasSmb { mount_path: PathBuf, share_hint: Option<String>, require_mount: bool },
    Nextcloud { base_url: String, remote_path: String, username: String },
    Dropbox { root_path: String, account_label: Option<String> },
    GoogleDrive { folder_id: Option<String>, remote_path: String, account_label: Option<String> },
}

impl Endpoint {
    pub fn is_ready(&self) -> bool {
        match self {
            Endpoint::Local { path } => path.exists() || std::fs::create_dir_all(path).is_ok(),
            Endpoint::NasSmb { mount_path, require_mount, .. } => {
                if *require_mount {
                    mount_path.exists() && mount_path.is_dir()
                } else {
                    true
                }
            }
            Endpoint::Nextcloud { .. } | Endpoint::Dropbox { .. } | Endpoint::GoogleDrive { .. } => true,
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
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AppConfig {
    pub db_path: PathBuf,
    pub minimize_to_tray: bool,
    pub autostart_enabled: bool,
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

pub fn open_state_db(db_path: &Path) -> Result<Connection> {
    if let Some(parent) = db_path.parent() {
        std::fs::create_dir_all(parent).ok();
    }
    let conn = Connection::open(db_path)?;
    conn.execute_batch("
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
    ")?;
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

pub fn stream_copy_blocking(
    src: &Path,
    dst: &Path,
    chunk_size: usize,
) -> std::io::Result<u64> {
    if let Some(parent) = dst.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let tmp_path = dst.with_extension("syncbear-tmp");
    let mut reader = std::fs::File::open(src)?;
    let mut writer = std::fs::File::create(&tmp_path)?;
    let mut buf = vec![0u8; chunk_size.max(4096)];
    let mut total: u64 = 0;
    loop {
        let n = reader.read(&mut buf)?;
        if n == 0 { break; }
        writer.write_all(&buf[..n])?;
        total += n as u64;
    }
    writer.flush()?;
    std::fs::rename(&tmp_path, dst)?;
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
    let _ = std::process::Command::new("systemctl").args(["--user", "daemon-reload"]).status();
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
    let _ = std::process::Command::new("systemctl").args(["--user", "daemon-reload"]).status();
    Ok(())
}

pub fn is_autostart_installed() -> bool {
    systemd_unit_path().exists()
}

fn matches_ignore(rel_path: &str, patterns: &[String]) -> bool {
    for pat in patterns {
        if let Some(ext) = pat.strip_prefix("*.") {
            if rel_path.ends_with(&format!(".{ext}")) {
                return true;
            }
        } else if rel_path.contains(pat) {
            return true;
        }
    }
    false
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
        let rel = path.strip_prefix(root).unwrap_or(&path).to_string_lossy().replace("\", "/");
        if rel.is_empty() || matches_ignore(&rel, ignores) {
            continue;
        }
        let meta = entry.metadata()?;
        if meta.is_dir() {
            collect_files_recursive(root, &path, ignores, out)?;
        } else if meta.is_file() {
            let mtime = meta.modified().ok()
                .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
                .map(|d| d.as_secs() as i64)
                .unwrap_or(0);
            out.push((rel, path, meta.len() as i64, mtime));
        }
    }
    Ok(())
}

pub fn run_local_or_nas_pair(
    conn: &Connection,
    pair: &SyncPair,
    chunk_size: usize,
) -> std::result::Result<usize, String> {
    if !pair.source.is_ready() || !pair.target.is_ready() {
        return Err(format!("Endpoint not ready for pair [{}] (check path or NAS mount)", pair.name));
    }
    let (src_root, dst_root) = match (&pair.source, &pair.target) {
        (Endpoint::Local { path: s }, Endpoint::Local { path: d })
        | (Endpoint::Local { path: s }, Endpoint::NasSmb { mount_path: d, .. }) => (s.clone(), d.clone()),
        (Endpoint::NasSmb { mount_path: s, .. }, Endpoint::Local { path: d }) => (s.clone(), d.clone()),
        _ => return Err("run_local_or_nas_pair currently supports Local and NasSmb endpoints".into()),
    };
    if !src_root.exists() {
        return Err(format!("Source path does not exist: {}", src_root.display()));
    }
    let mut files = Vec::new();
    collect_files_recursive(&src_root, &src_root, &pair.ignore_patterns, &mut files)
        .map_err(|e| e.to_string())?;
    let mut copied = 0usize;
    for (rel, src_file, size, mtime) in files {
        record_local_file_state(conn, &pair.id, &rel, size, mtime).map_err(|e| e.to_string())?;
        let dst_file = dst_root.join(&rel);
        let needs_copy = match std::fs::metadata(&dst_file) {
            Ok(m) => m.len() as i64 != size || file_mtime_epoch_secs(&dst_file) < mtime,
            Err(_) => true,
        };
        if needs_copy {
            stream_copy_blocking(&src_file, &dst_file, chunk_size).map_err(|e| e.to_string())?;
            conn.execute(
                "UPDATE file_states SET status = ?1, remote_size = ?2, remote_mtime_ms = ?3 "
                 "WHERE pair_id = ?4 AND rel_path = ?5",
                params!["synced", size, mtime * 1000, pair.id, rel],
            ).map_err(|e| e.to_string())?;
            copied += 1;
        }
    }
    Ok(copied)
}
