//! Single-instance guard.
//!
//! The first SyncBear window owns a local Unix socket. A later launch (from the
//! login unit or a manual start) connects to that socket, asks the open window to
//! come to the front, and then exits instead of opening a second window.

use eframe::egui;
use std::sync::mpsc::{self, Receiver};

#[derive(Debug, Clone, Copy)]
pub enum InstanceEvent {
    /// Another launch asked this instance to show its window.
    Show,
}

#[cfg(unix)]
fn socket_path() -> std::path::PathBuf {
    let base = dirs::runtime_dir().unwrap_or_else(std::env::temp_dir);
    base.join("syncbear-gui.sock")
}

/// True when an instance answers on `path`; it is asked to show its window.
#[cfg(unix)]
fn notify_path(path: &std::path::Path) -> bool {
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
    notify_path(&socket_path())
}

#[cfg(not(unix))]
pub fn notify_existing() -> bool {
    false
}

/// Bind `path` and listen for show requests, waking the egui loop on each one.
#[cfg(unix)]
fn start_listener_at(
    path: &std::path::Path,
    ctx: egui::Context,
) -> Option<Receiver<InstanceEvent>> {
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

    Some(rx)
}

#[cfg(unix)]
pub fn start_listener(ctx: egui::Context) -> Option<Receiver<InstanceEvent>> {
    start_listener_at(&socket_path(), ctx)
}

#[cfg(not(unix))]
pub fn start_listener(_ctx: egui::Context) -> Option<Receiver<InstanceEvent>> {
    None
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn second_launch_notifies_the_running_instance() {
        let dir = std::env::temp_dir().join(format!(
            "syncbear-instance-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("gui.sock");

        let rx = start_listener_at(&path, egui::Context::default()).expect("listener binds");
        assert!(notify_path(&path), "a second launch must reach the socket");
        let event = rx
            .recv_timeout(Duration::from_secs(5))
            .expect("running instance gets the show request");
        assert!(matches!(event, InstanceEvent::Show));

        let _ = std::fs::remove_dir_all(&dir);
    }
}
