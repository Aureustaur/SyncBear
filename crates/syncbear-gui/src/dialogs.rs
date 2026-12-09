use eframe::egui;
use std::path::{Path, PathBuf};
use std::sync::mpsc::Sender;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DialogTarget {
    WizardLocalDir,
    WizardRemoteOrMountDir,
    SettingsDbPath,
}

#[derive(Debug, Clone)]
pub struct DialogResult {
    pub target: DialogTarget,
    pub path: PathBuf,
}

pub fn pick_folder_async(
    target: DialogTarget,
    initial_dir: Option<PathBuf>,
    tx: Sender<DialogResult>,
    ctx: egui::Context,
) {
    std::thread::spawn(move || {
        let mut dialog = rfd::FileDialog::new().set_title("Select Folder");
        if let Some(dir) = initial_dir.as_ref().filter(|d| d.exists()) {
            dialog = dialog.set_directory(dir);
        }
        let picked = match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            dialog.pick_folder()
        })) {
            Ok(Some(p)) => Some(p),
            Ok(None) => None,
            Err(_) => kdialog_pick_folder(initial_dir.as_deref()),
        };

        if let Some(path) = picked {
            let _ = tx.send(DialogResult { target, path });
            ctx.request_repaint();
        }
    });
}

pub fn pick_db_file_async(
    target: DialogTarget,
    initial_path: Option<PathBuf>,
    tx: Sender<DialogResult>,
    ctx: egui::Context,
) {
    std::thread::spawn(move || {
        let mut dialog = rfd::FileDialog::new()
            .set_title("Choose SQLite State DB Path")
            .add_filter("SQLite DB", &["db", "sqlite", "sqlite3"]);
        if let Some(p) = initial_path.as_ref() {
            if let Some(parent) = p.parent().filter(|d| d.exists()) {
                dialog = dialog.set_directory(parent);
            }
            if let Some(name) = p.file_name().and_then(|n| n.to_str()) {
                dialog = dialog.set_file_name(name);
            }
        }
        let picked = match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            dialog.save_file()
        })) {
            Ok(Some(p)) => Some(p),
            Ok(None) => None,
            Err(_) => kdialog_save_file(initial_path.as_deref()),
        };

        if let Some(path) = picked {
            let _ = tx.send(DialogResult { target, path });
            ctx.request_repaint();
        }
    });
}

pub fn open_folder_in_file_manager(path: &Path) {
    let target = path.to_path_buf();
    std::thread::spawn(move || {
        #[cfg(target_os = "linux")]
        let _ = std::process::Command::new("xdg-open").arg(&target).spawn();
        #[cfg(target_os = "macos")]
        let _ = std::process::Command::new("open").arg(&target).spawn();
        #[cfg(target_os = "windows")]
        let _ = std::process::Command::new("explorer").arg(&target).spawn();
    });
}

#[cfg(target_os = "linux")]
fn kdialog_pick_folder(initial_dir: Option<&Path>) -> Option<PathBuf> {
    let start = initial_dir
        .filter(|d| d.exists())
        .map(|d| d.to_string_lossy().to_string())
        .unwrap_or_else(|| ".".into());
    let out = std::process::Command::new("kdialog")
        .args(["--getexistingdirectory", &start])
        .output()
        .ok()?;
    if !out.status.success() {
        return None;
    }
    let s = String::from_utf8_lossy(&out.stdout).trim().to_string();
    if s.is_empty() {
        None
    } else {
        Some(PathBuf::from(s))
    }
}

#[cfg(not(target_os = "linux"))]
fn kdialog_pick_folder(_initial_dir: Option<&Path>) -> Option<PathBuf> {
    None
}

#[cfg(target_os = "linux")]
fn kdialog_save_file(initial_path: Option<&Path>) -> Option<PathBuf> {
    let start = initial_path
        .map(|p| p.to_string_lossy().to_string())
        .unwrap_or_else(|| "state.db".into());
    let out = std::process::Command::new("kdialog")
        .args(["--getsavefilename", &start, "*.db"])
        .output()
        .ok()?;
    if !out.status.success() {
        return None;
    }
    let s = String::from_utf8_lossy(&out.stdout).trim().to_string();
    if s.is_empty() {
        None
    } else {
        Some(PathBuf::from(s))
    }
}

#[cfg(not(target_os = "linux"))]
fn kdialog_save_file(_initial_path: Option<&Path>) -> Option<PathBuf> {
    None
}
