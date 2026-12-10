//! The loopback status service. Desktop file-manager plugins ask it for the
//! state of one file or folder, so they can draw an overlay icon.
//!
//! One listener thread, one text line per question. It never touches the
//! window thread, so a slow answer cannot stall the app.

use crate::runner::{PairRunState, RunnerSnapshot};
use std::io::{BufRead, BufReader, Write};
use std::net::{Ipv4Addr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};
use syncbear_core::filestatus::{
    endpoint_path, format_endpoint, new_token, parse_endpoint, FileState,
};
use syncbear_core::{
    file_state_status, folder_state_status, is_path_excluded, matches_ignore, open_state_db,
    AppConfig, Endpoint, SyncPair,
};
use tokio::sync::watch;

/// Handle for the running service. Dropping it leaves the thread to exit when
/// the process ends; the endpoint file is rewritten on the next start.
#[allow(dead_code)] // The plugins and the tests read these; the window does not.
pub struct StatusServer {
    pub endpoint: PathBuf,
    pub port: u16,
}

/// Bind a free loopback port, write the endpoint file, and answer questions.
pub fn start(
    cfg_path: &Path,
    shared_cfg: Arc<RwLock<AppConfig>>,
    status_rx: watch::Receiver<RunnerSnapshot>,
) -> Option<StatusServer> {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).ok()?;
    let port = listener.local_addr().ok()?.port();
    let token = new_token();
    let endpoint = endpoint_path(cfg_path);
    if let Some(dir) = endpoint.parent() {
        let _ = std::fs::create_dir_all(dir);
    }
    std::fs::write(&endpoint, format_endpoint(port, &token)).ok()?;
    restrict_to_owner(&endpoint);

    let expected = token.clone();
    std::thread::Builder::new()
        .name("syncbear-status".into())
        .spawn(move || {
            for stream in listener.incoming().flatten() {
                answer_one(stream, &expected, &shared_cfg, &status_rx);
            }
        })
        .ok()?;

    Some(StatusServer { endpoint, port })
}

/// Remove the endpoint file at exit, so no dead port or secret stays behind.
impl Drop for StatusServer {
    fn drop(&mut self) {
        let still_ours = std::fs::read_to_string(&self.endpoint)
            .ok()
            .and_then(|raw| parse_endpoint(&raw))
            .is_some_and(|(port, _)| port == self.port);
        if still_ours {
            let _ = std::fs::remove_file(&self.endpoint);
        }
    }
}

/// The endpoint file holds a secret, so only the user may read it.
fn restrict_to_owner(path: &Path) {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600));
    }
    #[cfg(not(unix))]
    let _ = path;
}

fn answer_one(
    stream: TcpStream,
    expected: &str,
    shared_cfg: &Arc<RwLock<AppConfig>>,
    status_rx: &watch::Receiver<RunnerSnapshot>,
) {
    let mut writer = match stream.try_clone() {
        Ok(s) => s,
        Err(_) => return,
    };
    let mut line = String::new();
    if BufReader::new(stream).read_line(&mut line).is_err() {
        return;
    }
    let reply = match line.trim_end().strip_prefix("GET ") {
        None => "ERR bad request".to_string(),
        Some(rest) => match rest.split_once(' ') {
            Some((token, path)) if token == expected => {
                state_of(shared_cfg, status_rx, Path::new(path))
                    .as_str()
                    .to_string()
            }
            Some(_) => "ERR bad token".to_string(),
            None => "ERR bad request".to_string(),
        },
    };
    let _ = writeln!(writer, "{reply}");
}

/// The state of one path, as a plugin should draw it.
fn state_of(
    shared_cfg: &Arc<RwLock<AppConfig>>,
    status_rx: &watch::Receiver<RunnerSnapshot>,
    path: &Path,
) -> FileState {
    let cfg = match shared_cfg.read() {
        Ok(cfg) => cfg,
        Err(_) => return FileState::Unknown,
    };
    let snapshot = status_rx.borrow();
    let target = canonical_or_self(path);

    for pair in cfg.pairs.iter().filter(|pair| pair.enabled) {
        for root in local_roots(pair) {
            let root = canonical_or_self(root);
            let Ok(rel) = target.strip_prefix(&root) else {
                continue;
            };
            let rel = rel.to_string_lossy().replace('\\', "/");
            return state_in_pair(&cfg, &snapshot, pair, &target, &rel);
        }
    }
    FileState::Unknown
}

fn state_in_pair(
    cfg: &AppConfig,
    snapshot: &RunnerSnapshot,
    pair: &SyncPair,
    abs: &Path,
    rel: &str,
) -> FileState {
    if !rel.is_empty()
        && (is_path_excluded(rel, &pair.excluded_paths)
            || matches_ignore(rel, &pair.effective_ignore_patterns()))
    {
        return FileState::Ignored;
    }

    // Conflict paths come from the pair as it is configured, which may hold a
    // link or a trailing slash, so compare the real paths.
    if snapshot
        .conflicts
        .iter()
        .any(|c| canonical_or_self(&c.original_abs_path) == abs || canonical_or_self(&c.conflict_abs_path) == abs)
    {
        return FileState::Conflict;
    }

    if snapshot
        .active_progress
        .get(&pair.id)
        .is_some_and(|prog| prog.current_file == rel)
    {
        return FileState::Syncing;
    }

    let db_path = pair.db_path_override.as_deref().unwrap_or(&cfg.db_path);
    let known = open_state_db(db_path).ok().and_then(|conn| {
        if abs.is_dir() {
            let prefix = if rel.is_empty() {
                String::new()
            } else {
                format!("{rel}/")
            };
            folder_state_status(&conn, &pair.id, &prefix).ok().flatten()
        } else {
            file_state_status(&conn, &pair.id, rel).ok().flatten()
        }
    });
    match known.as_deref() {
        Some("synced") => return FileState::Synced,
        Some(_) => return FileState::Pending,
        None => {}
    }

    if snapshot.pair_statuses.get(&pair.id).map(|status| status.state) == Some(PairRunState::Error) {
        return FileState::Error;
    }
    if abs.exists() {
        FileState::Pending
    } else {
        FileState::Unknown
    }
}

/// Folders a pair may cover on this machine: the local side, and a local
/// target when the pair syncs between two folders here.
fn local_roots(pair: &SyncPair) -> impl Iterator<Item = &Path> {
    [&pair.source, &pair.target]
        .into_iter()
        .filter_map(|endpoint| match endpoint {
            Endpoint::Local { path } | Endpoint::NasSmb { mount_path: path, .. } => {
                Some(path.as_path())
            }
            _ => None,
        })
}

/// The real path, also when the item does not exist yet (a new file, or one
/// that an ignore rule hides): resolve the deepest folder that exists.
fn canonical_or_self(path: &Path) -> PathBuf {
    if let Ok(real) = std::fs::canonicalize(path) {
        return real;
    }
    match (path.parent(), path.file_name()) {
        (Some(parent), Some(name)) => canonical_or_self(parent).join(name),
        _ => path.to_path_buf(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use syncbear_core::filestatus::{query_port, FileState};
    use syncbear_core::{
        open_state_db, upsert_synced_state, Endpoint, SyncDirection, SyncPair,
    };

    fn temp_dir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "syncbear-status-{name}-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn pair(id: &str, src: PathBuf, dst: PathBuf) -> SyncPair {
        SyncPair {
            id: id.into(),
            name: id.into(),
            enabled: true,
            direction: SyncDirection::Bidirectional,
            source: Endpoint::Local { path: src },
            target: Endpoint::Local { path: dst },
            db_path_override: None,
            ignore_patterns: vec!["*.tmp".into()],
            excluded_paths: vec!["private".into()],
            poll_interval_secs: 60,
            start_on_launch: false,
        }
    }

    #[test]
    fn the_service_reports_a_synced_file_and_skips_ignored_ones() {
        let dir = temp_dir("answer");
        let src = dir.join("src");
        let dst = dir.join("dst");
        std::fs::create_dir_all(&src).unwrap();
        std::fs::create_dir_all(&dst).unwrap();
        std::fs::write(src.join("a.txt"), b"hello").unwrap();

        let cfg = AppConfig {
            db_path: dir.join("state.db"),
            pairs: vec![pair("p1", src.clone(), dst)],
            ..AppConfig::default()
        };
        let conn = open_state_db(&cfg.db_path).unwrap();
        upsert_synced_state(&conn, "p1", "a.txt", 5, 1, 5, 1, None).unwrap();

        let cfg_path = dir.join("config.json");
        let shared = Arc::new(RwLock::new(cfg.clone()));
        let (_tx, rx) = watch::channel(RunnerSnapshot::default());
        let server = start(&cfg_path, shared, rx).expect("service did not start");

        let file = src.join("a.txt");
        assert_eq!(
            query_port(server.port, "wrong-token", &file),
            Err("bad token".to_string())
        );

        let endpoint = server.endpoint.clone();
        let raw = std::fs::read_to_string(&endpoint).unwrap();
        let token = raw.split_whitespace().nth(1).unwrap().to_string();
        assert_eq!(
            query_port(server.port, &token, &file),
            Ok(FileState::Synced)
        );
        assert_eq!(
            query_port(server.port, &token, &src.join("notes.tmp")),
            Ok(FileState::Ignored)
        );
        // A new file is not in the database yet, so it waits for the next run.
        std::fs::write(src.join("new.txt"), b"new").unwrap();
        assert_eq!(
            query_port(server.port, &token, &src.join("new.txt")),
            Ok(FileState::Pending)
        );
        assert_eq!(
            query_port(server.port, &token, &dir.join("elsewhere.txt")),
            Ok(FileState::Unknown)
        );

        // Shutdown must not leave a dead port and the secret behind.
        drop(server);
        assert!(!endpoint.exists());

        let _ = std::fs::remove_dir_all(&dir);
    }
}
