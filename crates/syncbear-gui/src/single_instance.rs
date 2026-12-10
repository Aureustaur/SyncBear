//! Single-instance guard.
//!
//! The first SyncBear window owns a local Unix socket. A later launch (from the
//! login unit or a manual start) connects to that socket, asks the open window to
//! come to the front, and then exits instead of opening a second window.

use eframe::egui;
#[cfg(unix)]
use std::path::{Path, PathBuf};
#[cfg(unix)]
use std::sync::mpsc;
use std::sync::mpsc::Receiver;

#[derive(Debug, Clone, Copy)]
pub enum InstanceEvent {
    /// Another launch asked this instance to show its window.
    #[cfg_attr(not(unix), allow(dead_code))]
    Show,
}

/// Removes the socket file when the app drops it on a normal quit.
#[cfg(unix)]
pub struct InstanceGuard {
    socket_path: PathBuf,
}

#[cfg(unix)]
impl Drop for InstanceGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.socket_path);
    }
}

/// Create `dir` with mode 0700 so only this user can use it.
#[cfg(unix)]
fn create_private_dir(dir: &Path) -> std::io::Result<()> {
    use std::os::unix::fs::{DirBuilderExt, PermissionsExt};

    std::fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(dir)?;
    std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700))
}

/// Per-user folder for the socket when `XDG_RUNTIME_DIR` is not set.
///
/// Order: the user's cache dir (`~/.cache/syncbear`), then a private
/// `syncbear-<uid>` folder in the temp dir. Both are per-user, so a fixed socket
/// name cannot point at another user's file.
#[cfg(unix)]
fn fallback_dir() -> Option<PathBuf> {
    if let Some(cache) = dirs::cache_dir() {
        let dir = cache.join("syncbear");
        create_private_dir(&dir).ok()?;
        return Some(dir);
    }

    use std::os::unix::fs::MetadataExt;
    let uid = std::env::current_exe()
        .ok()
        .and_then(|exe| std::fs::metadata(exe).ok())
        .map(|meta| meta.uid())?;
    let dir = std::env::temp_dir().join(format!("syncbear-{uid}"));
    create_private_dir(&dir).ok()?;
    // Refuse a folder that another user created first (temp dir has no owner check).
    let meta = std::fs::metadata(&dir).ok()?;
    if meta.uid() != uid {
        return None;
    }
    Some(dir)
}

#[cfg(unix)]
fn socket_path() -> Option<PathBuf> {
    let dir = match dirs::runtime_dir() {
        Some(dir) => dir,
        None => fallback_dir()?,
    };
    Some(dir.join("syncbear-gui.sock"))
}

/// True when an instance answers on `path`; it is asked to show its window.
#[cfg(unix)]
fn notify_path(path: &Path) -> bool {
    use std::io::Write;
    use std::os::unix::net::UnixStream;

    let Ok(mut stream) = UnixStream::connect(path) else {
        return false;
    };
    stream.write_all(b"show\n").is_ok() && stream.flush().is_ok()
}

/// True when another SyncBear already runs; it is asked to show its window.
#[cfg(unix)]
pub fn notify_existing() -> bool {
    socket_path().is_some_and(|path| notify_path(&path))
}

#[cfg(not(unix))]
pub fn notify_existing() -> bool {
    false
}

/// Bind `path` and listen for show requests, waking the egui loop on each one.
#[cfg(unix)]
fn start_listener_at(
    path: &Path,
    ctx: egui::Context,
) -> Option<(Receiver<InstanceEvent>, InstanceGuard)> {
    use std::io::Read;
    use std::os::unix::net::UnixListener;

    let listener = match UnixListener::bind(path) {
        Ok(listener) => listener,
        Err(_) => {
            // Lost a start race: raise the instance that won and stop.
            if notify_path(path) {
                println!("SyncBear is already running. Brought the open window to the front.");
                std::process::exit(0);
            }
            // Stale socket from a previous crash: remove it and bind again.
            let _ = std::fs::remove_file(path);
            UnixListener::bind(path).ok()?
        }
    };

    let (tx, rx) = mpsc::channel();
    std::thread::Builder::new()
        .name("syncbear-instance".into())
        .spawn(move || {
            for stream in listener.incoming() {
                let Ok(mut stream) = stream else { break };
                let mut buf = [0u8; 64];
                let n = stream.read(&mut buf).unwrap_or(0);
                if buf[..n].starts_with(b"show") {
                    if tx.send(InstanceEvent::Show).is_err() {
                        break;
                    }
                    ctx.request_repaint();
                }
            }
        })
        .ok()?;

    Some((
        rx,
        InstanceGuard {
            socket_path: path.to_path_buf(),
        },
    ))
}

/// Start the listener on the per-user socket. `None` means run without a guard.
#[cfg(unix)]
pub fn start_listener(ctx: egui::Context) -> Option<(Receiver<InstanceEvent>, InstanceGuard)> {
    let path = socket_path()?;
    start_listener_at(&path, ctx)
}

#[cfg(not(unix))]
pub fn start_listener(
    _ctx: egui::Context,
) -> Option<(Receiver<InstanceEvent>, InstanceGuard)> {
    None
}

#[cfg(not(unix))]
pub struct InstanceGuard;

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::time::Duration;

    fn temp_socket(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "{name}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir.join("gui.sock")
    }

    #[test]
    fn second_launch_notifies_the_running_instance() {
        let path = temp_socket("syncbear-instance");
        let (rx, guard) = start_listener_at(&path, egui::Context::default()).expect("listener");
        assert!(path.exists());

        assert!(notify_path(&path), "a second launch must reach the socket");
        let event = rx
            .recv_timeout(Duration::from_secs(5))
            .expect("running instance gets the show request");
        assert!(matches!(event, InstanceEvent::Show));

        drop(guard);
        assert!(!path.exists(), "a normal quit removes the socket file");

        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    #[test]
    fn private_socket_dir_is_owner_only() {
        use std::os::unix::fs::PermissionsExt;

        let dir = temp_socket("syncbear-private").parent().unwrap().join("private");
        create_private_dir(&dir).unwrap();
        let mode = std::fs::metadata(&dir).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o700);

        let _ = std::fs::remove_dir_all(dir.parent().unwrap());
    }
}
