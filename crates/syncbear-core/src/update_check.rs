//! Optional check for a newer SyncBear release, and its download and install.
//!
//! The check asks the public GitHub releases page for the newest tag. It runs
//! only when the user turns it on in Settings. It sends nothing but the
//! request, and it never runs in the background loop. The download and install
//! run only after the user clicks the install button in Settings.

use sha2::{Digest, Sha256};
use std::io::Read;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::io::AsyncWriteExt;

/// Owner and name of the project on GitHub.
const REPO: &str = "Aureustaur/SyncBear";

/// Page a user opens to read about a new release.
pub const RELEASES_PAGE: &str = "https://github.com/Aureustaur/SyncBear/releases/latest";

const TIMEOUT: Duration = Duration::from_secs(15);
const DOWNLOAD_TIMEOUT: Duration = Duration::from_secs(600);

/// The version the release workflow baked into this build, when it did.
///
/// A build made from a plain `cargo build` has no tag, so this is `None`.
pub fn current_version() -> Option<&'static str> {
    option_env!("SYNCBEAR_VERSION")
        .map(|raw| raw.trim().trim_start_matches('v'))
        .filter(|raw| !raw.is_empty())
}

/// One file attached to a GitHub release.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReleaseAsset {
    pub name: String,
    pub download_url: String,
}

/// The answer of one check.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReleaseInfo {
    pub latest_version: String,
    pub release_url: String,
    /// `Some(true)` when this build is older than the newest release.
    /// `None` when this build carries no version to compare.
    pub newer_available: Option<bool>,
    pub assets: Vec<ReleaseAsset>,
}

impl ReleaseInfo {
    /// One short line for the Settings card.
    pub fn summary(&self) -> String {
        match self.newer_available {
            Some(true) => format!("Version {} is available.", self.latest_version),
            Some(false) => "You have the newest version.".to_string(),
            None => format!("Newest release: {}.", self.latest_version),
        }
    }
}

/// True when this build can install its own update for its platform.
pub fn self_update_supported() -> bool {
    platform_asset_suffix().is_some()
}

/// Ask GitHub for the newest release. This blocks, so call it from a worker
/// thread, not from the window thread.
pub fn check_latest() -> Result<ReleaseInfo, String> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| format!("could not start the check: {e}"))?;
    runtime.block_on(check_latest_async())
}

async fn check_latest_async() -> Result<ReleaseInfo, String> {
    let client = crate::build_http_client()?;
    let url = format!("https://api.github.com/repos/{REPO}/releases/latest");
    let response = client
        .get(url)
        .header("Accept", "application/vnd.github+json")
        .header("User-Agent", "SyncBear-update-check")
        .timeout(TIMEOUT)
        .send()
        .await
        .map_err(|e| format!("could not reach GitHub: {e}"))?;
    if !response.status().is_success() {
        return Err(format!("GitHub answered {}", response.status()));
    }
    let body = response
        .text()
        .await
        .map_err(|e| format!("could not read the answer: {e}"))?;
    parse_release(&body)
}

/// Read the tag, page link, and asset list from the GitHub answer.
fn parse_release(body: &str) -> Result<ReleaseInfo, String> {
    let value: serde_json::Value =
        serde_json::from_str(body).map_err(|e| format!("GitHub sent text that is not JSON: {e}"))?;
    let tag = value
        .get("tag_name")
        .and_then(|tag| tag.as_str())
        .ok_or_else(|| "the answer holds no tag_name".to_string())?;
    let latest_version = tag.trim().trim_start_matches('v').to_string();
    if latest_version.is_empty() {
        return Err("the answer holds an empty tag_name".to_string());
    }
    let release_url = value
        .get("html_url")
        .and_then(|url| url.as_str())
        .unwrap_or(RELEASES_PAGE)
        .to_string();
    let assets = value
        .get("assets")
        .and_then(|assets| assets.as_array())
        .map(|assets| {
            assets
                .iter()
                .filter_map(|asset| {
                    let name = asset.get("name")?.as_str()?.trim();
                    let download_url = asset.get("browser_download_url")?.as_str()?.trim();
                    if name.is_empty() || download_url.is_empty() {
                        return None;
                    }
                    Some(ReleaseAsset {
                        name: name.to_string(),
                        download_url: download_url.to_string(),
                    })
                })
                .collect()
        })
        .unwrap_or_default();
    let newer_available = match current_version().and_then(version_parts) {
        Some(current) => version_parts(&latest_version).map(|latest| latest > current),
        None => None,
    };
    Ok(ReleaseInfo {
        latest_version,
        release_url,
        newer_available,
        assets,
    })
}

/// `1.4.2` or `v1.4.2-rc1` as three numbers, so versions compare in order.
fn version_parts(raw: &str) -> Option<[u64; 3]> {
    let core = raw.trim().trim_start_matches('v');
    let core = core.split(['-', '+']).next().unwrap_or(core);
    let mut parts = core.split('.');
    let mut out = [0u64; 3];
    for slot in out.iter_mut() {
        *slot = parts.next()?.parse().ok()?;
    }
    Some(out)
}

/// Open the release page in the user's browser.
pub fn open_release_page(url: &str) {
    let target = if url.is_empty() { RELEASES_PAGE } else { url };
    let _ = webbrowser::open(target);
}

/// Download the newest release archive, check its checksum, and install the
/// two binaries beside the running desktop app. This blocks, so call it from
/// a worker thread. It returns a message for the Settings card on success.
pub fn install_latest(info: &ReleaseInfo) -> Result<String, String> {
    if info.newer_available != Some(true) {
        return Err("this build is already up to date, or has no version tag to compare".into());
    }
    let archive = select_archive_asset_for_platform(info)?;
    let checksum = select_checksum_asset(info, archive)?;
    let stamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    let temp_dir = std::env::temp_dir().join(format!(
        "syncbear-update-{}-{stamp}",
        std::process::id()
    ));
    let result = install_from_download(info, archive, checksum, &temp_dir);
    let _ = std::fs::remove_dir_all(&temp_dir);
    result
}

fn install_from_download(
    info: &ReleaseInfo,
    archive: &ReleaseAsset,
    checksum: &ReleaseAsset,
    temp_dir: &Path,
) -> Result<String, String> {
    std::fs::create_dir_all(temp_dir)
        .map_err(|e| format!("could not make the update folder: {e}"))?;
    let archive_path = temp_dir.join(&archive.name);
    let checksum_path = temp_dir.join(format!("{}.sha256", archive.name));
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| format!("could not start the update download: {e}"))?;
    runtime.block_on(async {
        let client = crate::build_http_client()?;
        download_file(&client, &checksum.download_url, &checksum_path).await?;
        download_file(&client, &archive.download_url, &archive_path).await?;
        Ok::<(), String>(())
    })?;
    let checksum_text = std::fs::read_to_string(&checksum_path)
        .map_err(|e| format!("could not read the checksum file: {e}"))?;
    let expected = parse_checksum(&checksum_text)?;
    let actual = sha256_file(&archive_path)?;
    if actual != expected {
        return Err(format!(
            "the downloaded file did not match its checksum ({}). It was not installed.",
            archive.name
        ));
    }
    let extract_dir = temp_dir.join("extract");
    std::fs::create_dir_all(&extract_dir)
        .map_err(|e| format!("could not make the unpack folder: {e}"))?;
    unpack_archive(&archive_path, &extract_dir)?;

    let gui_name = if cfg!(windows) {
        "syncbear-gui.exe"
    } else {
        "syncbear-gui"
    };
    let cli_name = if cfg!(windows) { "syncbear.exe" } else { "syncbear" };
    let staged_gui = find_file_named(&extract_dir, gui_name)
        .ok_or_else(|| format!("the update archive has no {gui_name}"))?;
    let staged_cli = find_file_named(&extract_dir, cli_name)
        .ok_or_else(|| format!("the update archive has no {cli_name}"))?;
    let current_exe = std::env::current_exe()
        .map_err(|e| format!("could not find the running SyncBear binary: {e}"))?;
    let current_name = current_exe
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or("");
    if current_name != gui_name {
        return Err("SyncBear can only install an update from the desktop app".into());
    }
    let bin_dir = current_exe
        .parent()
        .ok_or_else(|| "could not find the folder that holds SyncBear".to_string())?;
    install_binary(&staged_cli, &bin_dir.join(cli_name))?;
    install_binary(&staged_gui, &current_exe)?;
    Ok(format!(
        "Installed SyncBear {}. Restart SyncBear to use the new version.",
        info.latest_version
    ))
}

async fn download_file(
    client: &reqwest::Client,
    url: &str,
    destination: &Path,
) -> Result<(), String> {
    let mut response = client
        .get(url)
        .header("User-Agent", "SyncBear-updater")
        .timeout(DOWNLOAD_TIMEOUT)
        .send()
        .await
        .map_err(|e| format!("could not download the update: {e}"))?;
    if !response.status().is_success() {
        return Err(format!("the update download answered {}", response.status()));
    }
    let mut file = tokio::fs::File::create(destination)
        .await
        .map_err(|e| format!("could not create {}: {e}", destination.display()))?;
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|e| format!("the update download stopped early: {e}"))?
    {
        file.write_all(&chunk)
            .await
            .map_err(|e| format!("could not save the update: {e}"))?;
    }
    file.flush()
        .await
        .map_err(|e| format!("could not save the update: {e}"))?;
    Ok(())
}

fn unpack_archive(archive: &Path, destination: &Path) -> Result<(), String> {
    let mut command = std::process::Command::new("tar");
    if cfg!(windows) {
        command.arg("-xf");
    } else {
        command.arg("-xzf");
    }
    let output = command
        .arg(archive)
        .arg("-C")
        .arg(destination)
        .output()
        .map_err(|e| format!("could not start tar to unpack the update: {e}"))?;
    if !output.status.success() {
        let detail = String::from_utf8_lossy(&output.stderr);
        return Err(format!("could not unpack the update: {}", detail.trim()));
    }
    Ok(())
}

fn find_file_named(root: &Path, wanted: &str) -> Option<PathBuf> {
    let entries = std::fs::read_dir(root).ok()?;
    for entry in entries.flatten() {
        let path = entry.path();
        let Ok(file_type) = entry.file_type() else {
            continue;
        };
        if file_type.is_dir() {
            if let Some(found) = find_file_named(&path, wanted) {
                return Some(found);
            }
        } else if entry.file_name() == wanted {
            return Some(path);
        }
    }
    None
}

fn parse_checksum(text: &str) -> Result<String, String> {
    let token = text
        .split_whitespace()
        .next()
        .ok_or_else(|| "the checksum file is empty".to_string())?;
    if token.len() != 64 || !token.chars().all(|ch| ch.is_ascii_hexdigit()) {
        return Err("the checksum file does not hold a SHA-256 hash".into());
    }
    Ok(token.to_ascii_lowercase())
}

fn sha256_file(path: &Path) -> Result<String, String> {
    let mut file =
        std::fs::File::open(path).map_err(|e| format!("could not open the update file: {e}"))?;
    let mut hasher = Sha256::new();
    let mut buffer = [0u8; 64 * 1024];
    loop {
        let count = file
            .read(&mut buffer)
            .map_err(|e| format!("could not read the update file: {e}"))?;
        if count == 0 {
            break;
        }
        hasher.update(&buffer[..count]);
    }
    Ok(hasher
        .finalize()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect())
}

fn platform_asset_suffix() -> Option<&'static str> {
    if cfg!(all(target_os = "linux", target_arch = "x86_64")) {
        Some("linux-x86_64")
    } else if cfg!(all(target_os = "macos", target_arch = "aarch64")) {
        Some("macos-arm64")
    } else if cfg!(all(target_os = "macos", target_arch = "x86_64")) {
        Some("macos-x86_64")
    } else if cfg!(all(target_os = "windows", target_arch = "x86_64")) {
        Some("windows-x86_64")
    } else {
        None
    }
}

fn select_archive_asset_for_platform(info: &ReleaseInfo) -> Result<&ReleaseAsset, String> {
    let suffix = platform_asset_suffix()
        .ok_or_else(|| "automatic install is not supported on this platform".to_string())?;
    let extension = if cfg!(windows) { "zip" } else { "tar.gz" };
    select_archive_asset(info, suffix, extension)
}

fn select_archive_asset<'a>(
    info: &'a ReleaseInfo,
    suffix: &str,
    extension: &str,
) -> Result<&'a ReleaseAsset, String> {
    let ending = format!("-{suffix}.{extension}");
    info.assets
        .iter()
        .find(|asset| asset.name.ends_with(&ending))
        .ok_or_else(|| {
            format!(
                "release {} has no update file for {suffix}",
                info.latest_version
            )
        })
}

fn select_checksum_asset<'a>(
    info: &'a ReleaseInfo,
    archive: &ReleaseAsset,
) -> Result<&'a ReleaseAsset, String> {
    let wanted = format!("{}.sha256", archive.name);
    info.assets
        .iter()
        .find(|asset| asset.name == wanted)
        .ok_or_else(|| format!("release {} has no checksum for {wanted}", info.latest_version))
}

fn install_binary(staged: &Path, destination: &Path) -> Result<(), String> {
    let parent = destination.parent().ok_or_else(|| {
        format!(
            "could not find the folder for {}",
            destination.display()
        )
    })?;
    let name = destination
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or_else(|| format!("invalid update path {}", destination.display()))?;
    let pid = std::process::id();
    let new_path = parent.join(format!(".{name}.new-{pid}"));
    let backup_path = parent.join(format!(".{name}.old-{pid}"));
    let _ = std::fs::remove_file(&new_path);
    let _ = std::fs::remove_file(&backup_path);
    std::fs::copy(staged, &new_path).map_err(|e| write_error(destination, &e))?;
    set_executable(&new_path)?;
    let had_old = destination.exists();
    if had_old {
        std::fs::rename(destination, &backup_path).map_err(|e| write_error(destination, &e))?;
    }
    if let Err(err) = std::fs::rename(&new_path, destination) {
        if had_old {
            let _ = std::fs::rename(&backup_path, destination);
        }
        let _ = std::fs::remove_file(&new_path);
        return Err(write_error(destination, &err));
    }
    if had_old {
        // Windows keeps the old running app locked until it exits, so this
        // remove can fail there. The next start cleans the leftover file.
        let _ = std::fs::remove_file(&backup_path);
    }
    Ok(())
}

/// Remove syncbear update backups and staging files left in the app folder.
///
/// The old running binary cannot be deleted on Windows until it exits, so a
/// `.syncbear-gui.old-<pid>` file can stay behind after an update. It is only
/// an old copy, safe to remove once the new app starts.
pub fn cleanup_update_files() {
    let Ok(exe) = std::env::current_exe() else {
        return;
    };
    let Some(dir) = exe.parent() else {
        return;
    };
    let _ = cleanup_update_files_in(dir);
}

fn cleanup_update_files_in(dir: &Path) -> std::io::Result<usize> {
    let mut removed = 0;
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        if is_update_temp_name(name) && std::fs::remove_file(entry.path()).is_ok() {
            removed += 1;
        }
    }
    Ok(removed)
}

fn is_update_temp_name(name: &str) -> bool {
    let Some(rest) = name.strip_prefix('.') else {
        return false;
    };
    let Some(rest) = rest.strip_prefix("syncbear") else {
        return false;
    };
    let rest = rest.strip_prefix("-gui").unwrap_or(rest);
    let rest = rest.strip_prefix(".exe").unwrap_or(rest);
    let Some(pid) = rest
        .strip_prefix(".old-")
        .or_else(|| rest.strip_prefix(".new-"))
    else {
        return false;
    };
    !pid.is_empty() && pid.chars().all(|ch| ch.is_ascii_digit())
}

fn write_error(destination: &Path, err: &std::io::Error) -> String {
    format!(
        "could not write {}. If SyncBear came from a package manager, install the new package with it instead. ({err})",
        destination.display()
    )
}

#[cfg(unix)]
fn set_executable(path: &Path) -> Result<(), String> {
    use std::os::unix::fs::PermissionsExt;
    let metadata = std::fs::metadata(path)
        .map_err(|e| format!("could not read the new binary: {e}"))?;
    let mut permissions = metadata.permissions();
    permissions.set_mode(0o755);
    std::fs::set_permissions(path, permissions)
        .map_err(|e| format!("could not mark the new binary as executable: {e}"))
}

#[cfg(not(unix))]
fn set_executable(_path: &Path) -> Result<(), String> {
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn versions_compare_by_number() {
        assert!(version_parts("1.10.0") > version_parts("1.9.9"));
        assert_eq!(version_parts("v1.4.2"), Some([1, 4, 2]));
        assert_eq!(version_parts("1.4.2-rc1"), Some([1, 4, 2]));
        assert_eq!(version_parts("1.4"), None);
        assert_eq!(version_parts("nope"), None);
    }

    #[test]
    fn the_answer_yields_the_tag_the_page_and_assets() {
        let body = r#"{
            "tag_name": "v9.9.9",
            "html_url": "https://example.test/rel",
            "assets": [
                {"name": "syncbear-v9.9.9-linux-x86_64.tar.gz", "browser_download_url": "https://example.test/a.tar.gz"},
                {"name": "syncbear-v9.9.9-linux-x86_64.tar.gz.sha256", "browser_download_url": "https://example.test/a.sha256"}
            ]
        }"#;
        let info = parse_release(body).expect("the answer should parse");
        assert_eq!(info.latest_version, "9.9.9");
        assert_eq!(info.release_url, "https://example.test/rel");
        assert_eq!(info.assets.len(), 2);
        assert_eq!(info.assets[0].name, "syncbear-v9.9.9-linux-x86_64.tar.gz");
        assert_eq!(info.assets[1].download_url, "https://example.test/a.sha256");
    }

    #[test]
    fn a_broken_answer_is_rejected() {
        assert!(parse_release("not json").is_err());
        assert!(parse_release(r#"{"html_url":"x"}"#).is_err());
        assert!(parse_release(r#"{"tag_name":""}"#).is_err());
    }

    #[test]
    fn a_build_without_a_tag_says_nothing_about_newer() {
        // Plain local builds carry no version, so no claim is made.
        if current_version().is_none() {
            let info = parse_release(r#"{"tag_name":"1.2.3"}"#).unwrap();
            assert_eq!(info.newer_available, None);
            assert_eq!(info.summary(), "Newest release: 1.2.3.");
        }
    }

    #[test]
    fn the_right_archive_and_checksum_are_picked() {
        let info = ReleaseInfo {
            latest_version: "9.9.9".into(),
            release_url: String::new(),
            newer_available: Some(true),
            assets: vec![
                ReleaseAsset {
                    name: "syncbear-v9.9.9-windows-x86_64.zip".into(),
                    download_url: "https://example.test/win.zip".into(),
                },
                ReleaseAsset {
                    name: "syncbear-v9.9.9-linux-x86_64.tar.gz".into(),
                    download_url: "https://example.test/linux.tar.gz".into(),
                },
                ReleaseAsset {
                    name: "syncbear-v9.9.9-linux-x86_64.tar.gz.sha256".into(),
                    download_url: "https://example.test/linux.sha256".into(),
                },
            ],
        };
        let archive = select_archive_asset(&info, "linux-x86_64", "tar.gz").unwrap();
        assert_eq!(archive.name, "syncbear-v9.9.9-linux-x86_64.tar.gz");
        let checksum = select_checksum_asset(&info, archive).unwrap();
        assert_eq!(
            checksum.download_url,
            "https://example.test/linux.sha256"
        );
        assert!(select_archive_asset(&info, "macos-arm64", "tar.gz").is_err());
    }

    #[test]
    fn checksum_file_must_hold_a_sha256_hash() {
        let hash = "A".repeat(64);
        assert_eq!(parse_checksum(&format!("{hash}  archive.tar.gz\n")).unwrap(), "a".repeat(64));
        assert!(parse_checksum("").is_err());
        assert!(parse_checksum("not-a-hash archive.tar.gz").is_err());
        assert!(parse_checksum(&"z".repeat(64)).is_err());
    }

    #[test]
    fn only_updater_temp_files_are_removed() {
        let root = std::env::temp_dir().join(format!(
            "syncbear-update-cleanup-test-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();
        let temp_names = [
            ".syncbear-gui.old-1234",
            ".syncbear-gui.exe.old-1234",
            ".syncbear.old-99",
            ".syncbear-gui.new-1234",
        ];
        let keep_names = [
            ".syncbear-gui",
            ".syncbear-gui.old-abc",
            "syncbear-gui.old-1234",
            "syncbear-gui",
            ".syncbear-gui.old-1234.bak",
            ".syncbear.old-.new-7",
            "other.txt",
        ];
        for name in temp_names.iter().chain(keep_names.iter()) {
            std::fs::write(root.join(name), b"x").unwrap();
        }
        assert_eq!(cleanup_update_files_in(&root).unwrap(), 4);
        for name in temp_names {
            assert!(!root.join(name).exists(), "{name} should be removed");
        }
        for name in keep_names {
            assert!(root.join(name).exists(), "{name} should stay");
        }
        assert!(is_update_temp_name(".syncbear.new-0"));
        assert!(is_update_temp_name(".syncbear.exe.old-0"));
        assert!(!is_update_temp_name(".syncbear-gui.old-12x"));
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn install_binary_replaces_the_file() {
        let root = std::env::temp_dir().join(format!(
            "syncbear-update-install-test-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();
        let staged = root.join("staged");
        let destination = root.join("syncbear-gui");
        std::fs::write(&staged, b"new binary").unwrap();
        std::fs::write(&destination, b"old binary").unwrap();
        install_binary(&staged, &destination).unwrap();
        assert_eq!(std::fs::read(&destination).unwrap(), b"new binary");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&destination)
                .unwrap()
                .permissions()
                .mode();
            assert_eq!(mode & 0o111, 0o111);
        }
        let _ = std::fs::remove_dir_all(&root);
    }
}
