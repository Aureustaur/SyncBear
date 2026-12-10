//! The small loopback service that desktop file-manager plugins ask for the
//! state of one file or folder.
//!
//! It works the same on Linux, Windows and macOS: the app listens on
//! `127.0.0.1` on a free port, writes the port and a random token into a file
//! next to the config, and answers one text line per question. The token stops
//! other local users (and web pages) from asking.

use std::io::{BufRead, BufReader, Write};
use std::net::{Ipv4Addr, SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::time::Duration;

/// Name of the file that holds the port and token, next to `config.json`.
pub const ENDPOINT_FILE: &str = "status-endpoint";

/// A plugin asks many files in a row, so the answer must come back fast.
pub const QUERY_TIMEOUT: Duration = Duration::from_millis(400);

/// The state a plugin draws as an overlay icon.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FileState {
    /// In step with the other side on the last run.
    Synced,
    /// Changed here and waiting for the next run.
    Pending,
    /// Moving right now.
    Syncing,
    /// Both sides changed, so the file needs a choice.
    Conflict,
    /// The last run failed on this pair.
    Error,
    /// Left out by an ignore pattern or an excluded folder.
    Ignored,
    /// Not in a pair folder, or the pair has not seen it yet.
    Unknown,
}

impl FileState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Synced => "synced",
            Self::Pending => "pending",
            Self::Syncing => "syncing",
            Self::Conflict => "conflict",
            Self::Error => "error",
            Self::Ignored => "ignored",
            Self::Unknown => "unknown",
        }
    }

    pub fn parse(raw: &str) -> Self {
        match raw.trim() {
            "synced" => Self::Synced,
            "pending" => Self::Pending,
            "syncing" => Self::Syncing,
            "conflict" => Self::Conflict,
            "error" => Self::Error,
            "ignored" => Self::Ignored,
            _ => Self::Unknown,
        }
    }
}

/// Path of the endpoint file for a given config file.
pub fn endpoint_path(config_path: &Path) -> PathBuf {
    config_path.with_file_name(ENDPOINT_FILE)
}

/// Text that goes into the endpoint file: `port token`.
pub fn format_endpoint(port: u16, token: &str) -> String {
    format!("{port} {token}\n")
}

pub fn parse_endpoint(raw: &str) -> Option<(u16, String)> {
    let mut parts = raw.split_whitespace();
    let port = parts.next()?.parse().ok()?;
    let token = parts.next()?.to_string();
    if token.is_empty() {
        return None;
    }
    Some((port, token))
}

/// A token that other processes cannot guess. 16 random bytes as hex.
pub fn new_token() -> String {
    use std::collections::hash_map::RandomState;
    use std::hash::{BuildHasher, Hasher};
    use std::time::{SystemTime, UNIX_EPOCH};

    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let mut out = String::with_capacity(32);
    for round in 0..4u64 {
        let mut hasher = RandomState::new().build_hasher();
        hasher.write_u128(now ^ ((round as u128) << 96));
        hasher.write_u32(std::process::id());
        out.push_str(&format!("{:08x}", hasher.finish() as u32));
    }
    out
}

/// Ask the running app for the state of `path`.
pub fn query(config_path: &Path, path: &Path) -> Result<FileState, String> {
    let raw = std::fs::read_to_string(endpoint_path(config_path))
        .map_err(|_| "SyncBear is not running".to_string())?;
    let (port, token) =
        parse_endpoint(&raw).ok_or_else(|| "SyncBear status file is unreadable".to_string())?;
    query_port(port, &token, path)
}

/// Ask a port and token that the caller already holds, without reading the
/// endpoint file again.
pub fn query_port(port: u16, token: &str, path: &Path) -> Result<FileState, String> {
    let addr = SocketAddr::from((Ipv4Addr::LOCALHOST, port));
    let mut stream = TcpStream::connect_timeout(&addr, QUERY_TIMEOUT)
        .map_err(|_| "SyncBear is not running".to_string())?;
    stream
        .set_read_timeout(Some(QUERY_TIMEOUT))
        .map_err(|e| e.to_string())?;
    stream
        .set_write_timeout(Some(QUERY_TIMEOUT))
        .map_err(|e| e.to_string())?;
    let line = format!("GET {token} {}\n", path.to_string_lossy());
    stream
        .write_all(line.as_bytes())
        .map_err(|e| format!("status ask failed: {e}"))?;
    let mut reply = String::new();
    BufReader::new(stream)
        .read_line(&mut reply)
        .map_err(|e| format!("status reply failed: {e}"))?;
    if let Some(reason) = reply.trim_end().strip_prefix("ERR ") {
        return Err(reason.to_string());
    }
    Ok(FileState::parse(&reply))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn endpoint_line_round_trips() {
        let line = format_endpoint(45678, "abc123");
        assert_eq!(parse_endpoint(&line), Some((45678, "abc123".to_string())));
    }

    #[test]
    fn a_broken_endpoint_line_is_rejected() {
        assert_eq!(parse_endpoint(""), None);
        assert_eq!(parse_endpoint("nope abc"), None);
        assert_eq!(parse_endpoint("1234"), None);
    }

    #[test]
    fn state_names_round_trip() {
        for state in [
            FileState::Synced,
            FileState::Pending,
            FileState::Syncing,
            FileState::Conflict,
            FileState::Error,
            FileState::Ignored,
            FileState::Unknown,
        ] {
            assert_eq!(FileState::parse(state.as_str()), state);
        }
        assert_eq!(FileState::parse("something else"), FileState::Unknown);
    }

    #[test]
    fn tokens_are_long_and_differ() {
        let a = new_token();
        let b = new_token();
        assert_eq!(a.len(), 32);
        assert_ne!(a, b);
    }

    #[test]
    fn endpoint_path_sits_next_to_the_config() {
        let path = endpoint_path(Path::new("/tmp/syncbear/config.json"));
        assert_eq!(path, PathBuf::from("/tmp/syncbear/status-endpoint"));
    }
}
