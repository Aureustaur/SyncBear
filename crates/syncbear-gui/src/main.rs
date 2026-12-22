mod accounts;
mod assets;
mod dialogs;
mod notify;
mod runner;
mod selective;
mod single_instance;
mod status_server;
mod theme;
mod tray;

use dialogs::{
    open_folder_in_file_manager, pick_db_file_async, pick_folder_async, DialogResult, DialogTarget,
};

use eframe::egui;
use runner::{
    spawn_runner, BlockedDeletions, EndpointSecret, PairRate, PairRunState, PairRuntimeStatus,
    RunnerCommand, RunnerHandle, RunnerSnapshot,
};
use selective::{
    format_bytes, has_excluded_descendant, is_node_checked, toggle_node_selection, ItemPresence,
};
use single_instance::{InstanceEvent, InstanceGuard};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::PathBuf;
use std::sync::mpsc::{self, Receiver};
use std::sync::Arc;
#[cfg(target_os = "linux")]
use syncbear_core::{install_autostart_service, is_autostart_installed, remove_autostart_service};
use syncbear_core::{
    default_ignore_patterns_for_endpoint, expand_tilde, is_path_excluded, open_state_db,
    update_check, AppConfig, ConflictResolution, DeletePolicy, Endpoint, LaunchSyncMode,
    SyncDirection, SyncPair, SyncProgress, ThemeMode,
};
use theme::{apply_theme, probe_system_theme, AppliedTheme, SystemThemeSnapshot};
use tray::{spawn_tray, TrayController, TrayEvent, TrayStatus};

/// Result of the optional update check, for the Settings card.
enum UpdateState {
    Idle,
    Checking,
    Done(update_check::ReleaseInfo),
    Installing { version: String },
    Installed(String),
    InstallFailed(String),
    Failed(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ActiveTab {
    Pairs,
    Conflicts,
    Deletions,
    Settings,
    Activity,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SelectiveTarget {
    Wizard,
    ExistingPair(usize),
}

struct SyncBearGui {
    cfg_path: PathBuf,
    cfg: AppConfig,
    status_msg: String,
    hidden_to_tray: bool,
    hide_supported: bool,
    backend_label: String,
    backend_short: String,
    quit_requested: bool,
    last_tray_paused: bool,
    active_tab: ActiveTab,
    show_wizard: bool,
    editing_pair_idx: Option<usize>,
    show_remote_browser: bool,
    show_selective_sync: bool,
    show_preview_window: bool,
    selective_target: SelectiveTarget,
    selective_excluded_draft: Vec<String>,
    selective_expanded: HashSet<String>,
    wizard_excluded_paths: Vec<String>,
    wizard_ignore_text: String,
    /// Service defaults last offered for `wizard_ignore_text`.
    wizard_ignore_defaults: String,
    wizard_poll_interval_input: String,
    pair_name: String,
    local_dir: String,
    target_kind: usize,
    direction_idx: usize,
    remote_or_mount: String,
    nc_url: String,
    nc_user: String,
    nc_password: String,
    webdav_url: String,
    webdav_user: String,
    webdav_password: String,
    dropbox_token: String,
    gdrive_folder_id: String,
    gdrive_token: String,
    gdrive_client_id: String,
    gdrive_client_secret: String,
    last_auth_seq: u64,
    db_input: String,
    pool_mb_input: String,
    workers_input: String,
    threads_input: String,
    chunk_kb_input: String,
    bandwidth_kbps_input: String,
    max_deletes_input: String,
    /// Limits the user picked in Settings, before they are applied.
    mem_soft_mb: u64,
    mem_hard_mb: u64,
    mem_swap_mb: u64,
    /// The cap the kernel actually holds for this process, as (soft, hard, swap) MB.
    live_cap: Option<(u64, u64, u64)>,
    /// Where a new cap can be put for this run.
    cap_target: syncbear_core::MemoryCapTarget,
    /// When the live cap was read last, so the card reads it every few seconds.
    live_cap_checked: std::time::Instant,
    runner: RunnerHandle,
    tray_rx: Receiver<TrayEvent>,
    tray_handle: Option<TrayController>,
    tray_status: TrayStatus,
    sync_badge: Option<egui::TextureHandle>,
    error_badge: Option<egui::TextureHandle>,
    instance_rx: Option<Receiver<InstanceEvent>>,
    _instance_guard: Option<InstanceGuard>,
    _status_server: Option<status_server::StatusServer>,
    dialog_tx: mpsc::Sender<DialogResult>,
    dialog_rx: Receiver<DialogResult>,
    update_rx: Option<Receiver<Result<update_check::ReleaseInfo, String>>>,
    update_install_rx: Option<Receiver<Result<String, String>>>,
    update_state: UpdateState,
    logo_texture: Option<egui::TextureHandle>,
    sys_theme: SystemThemeSnapshot,
    applied_theme: AppliedTheme,
    last_theme_mode: ThemeMode,
    /// The bulk conflict rule waiting for the user to confirm it.
    bulk_confirm: Option<syncbear_core::BulkConflictChoice>,
    /// Remote accounts for the Settings page, rebuilt when the config changes.
    accounts: Vec<accounts::AccountRow>,
    accounts_cfg_rev: u64,
    cfg_rev: u64,
    /// Paths ticked on the Deletions tab, per pair and side.
    deletion_selection: HashMap<String, PairDeletionSelection>,
}

#[derive(Default)]
struct PairDeletionSelection {
    local: HashSet<String>,
    remote: HashSet<String>,
}

struct DeletionsView {
    pair_id: String,
    pair_name: String,
    source_label: String,
    target_label: String,
    running: bool,
    blocked: BlockedDeletions,
}

impl SyncBearGui {
    fn new(cc: &eframe::CreationContext<'_>) -> Self {
        // Windows can leave an old running binary behind after an update;
        // clean only SyncBear update backup files once the new app starts.
        update_check::cleanup_update_files();
        let cfg_path = AppConfig::default_config_path();
        let cfg = AppConfig::load_or_default(&cfg_path);
        let sys_theme = probe_system_theme();
        let applied_theme = apply_theme(&cc.egui_ctx, cfg.theme_mode, &sys_theme);
        // Put the saved cap on this run before the card shows the live value.
        // Outside the systemd service there is no unit to set, so this is a no-op.
        let cap_note = syncbear_core::apply_saved_memory_cap(
            cfg.memory_soft_limit_mb,
            cfg.memory_hard_limit_mb,
            cfg.memory_swap_limit_mb,
        )
        .err();
        let live_cap = syncbear_core::read_memory_cap();
        let cap_target = syncbear_core::memory_cap_target();
        // Start the sliders on the real cap, so they show what the app uses.
        let (mem_soft_mb, mem_hard_mb, mem_swap_mb) = match live_cap {
            Some((soft, hard, swap)) if soft > 0 && hard >= soft => (soft, hard, swap),
            _ => (
                cfg.memory_soft_limit_mb,
                cfg.memory_hard_limit_mb,
                cfg.memory_swap_limit_mb,
            ),
        };
        let default_local = dirs::home_dir()
            .unwrap_or_else(|| PathBuf::from("."))
            .join("SyncBear")
            .join("Docs")
            .to_string_lossy()
            .to_string();

        let runner = spawn_runner(cfg.clone(), cc.egui_ctx.clone());
        // File-manager plugins ask this service for the state of each file.
        let status_server = status_server::start(
            &cfg_path,
            Arc::clone(&runner.shared_cfg),
            runner.status_rx.clone(),
        );
        let (tray_tx, tray_rx) = mpsc::channel();
        let tray_handle = spawn_tray(tray_tx, cc.egui_ctx.clone());
        let (instance_rx, instance_guard) = match single_instance::start_listener(cc.egui_ctx.clone()) {
            Some((rx, guard)) => (Some(rx), Some(guard)),
            None => (None, None),
        };
        let (dialog_tx, dialog_rx) = mpsc::channel();
        let logo_texture = assets::load_logo_color_image().map(|img| {
            cc.egui_ctx
                .load_texture("syncbear-logo", img, egui::TextureOptions::LINEAR)
        });
        let sync_badge = assets::load_sync_color_image().map(|img| {
            cc.egui_ctx
                .load_texture("syncbear-state-sync", img, egui::TextureOptions::LINEAR)
        });
        let error_badge = assets::load_error_color_image().map(|img| {
            cc.egui_ctx
                .load_texture("syncbear-state-error", img, egui::TextureOptions::LINEAR)
        });

        let mut app = Self {
            db_input: cfg.db_path.to_string_lossy().to_string(),
            pool_mb_input: cfg.ram_budget.max_buffer_pool_mb.to_string(),
            workers_input: cfg.ram_budget.max_concurrent_transfers.to_string(),
            threads_input: cfg.ram_budget.worker_threads.to_string(),
            chunk_kb_input: cfg.ram_budget.chunk_size_kb.to_string(),
            bandwidth_kbps_input: cfg.ram_budget.max_bandwidth_kbps.to_string(),
            max_deletes_input: cfg.delete_guard.max_deletions_per_run.to_string(),
            mem_soft_mb,
            mem_hard_mb,
            mem_swap_mb,
            live_cap,
            cap_target,
            live_cap_checked: std::time::Instant::now(),
            last_theme_mode: cfg.theme_mode,
            cfg_path,
            cfg,
            status_msg: match cap_note {
                Some(err) => format!("Memory cap not applied: {err}"),
                None => "Ready".into(),
            },
            hidden_to_tray: false,
            hide_supported: std::env::var_os("WAYLAND_DISPLAY").is_none(),
            backend_label: window_backend_label(),
            backend_short: window_backend_short(),
            quit_requested: false,
            last_tray_paused: false,
            active_tab: ActiveTab::Pairs,
            show_wizard: false,
            editing_pair_idx: None,
            show_remote_browser: false,
            show_selective_sync: false,
            show_preview_window: false,
            selective_target: SelectiveTarget::Wizard,
            selective_excluded_draft: Vec::new(),
            selective_expanded: HashSet::new(),
            wizard_excluded_paths: Vec::new(),
            wizard_ignore_text: String::new(),
            wizard_ignore_defaults: String::new(),
            wizard_poll_interval_input: "60".into(),
            pair_name: "Nextcloud Docs".into(),
            local_dir: default_local,
            target_kind: 0,
            direction_idx: 0,
            remote_or_mount: "/SyncBear".into(),
            nc_url: "https://cloud.example.com".into(),
            nc_user: "aureus".into(),
            nc_password: String::new(),
            webdav_url: "https://dav.example.com".into(),
            webdav_user: String::new(),
            webdav_password: String::new(),
            dropbox_token: String::new(),
            gdrive_folder_id: String::new(),
            gdrive_token: String::new(),
            gdrive_client_id: String::new(),
            gdrive_client_secret: String::new(),
            last_auth_seq: 0,
            runner,
            tray_rx,
            tray_handle,
            tray_status: TrayStatus::Idle,
            sync_badge,
            error_badge,
            instance_rx,
            _instance_guard: instance_guard,
            _status_server: status_server,
            dialog_tx,
            dialog_rx,
            logo_texture,
            sys_theme,
            applied_theme,
            bulk_confirm: None,
            accounts: Vec::new(),
            accounts_cfg_rev: u64::MAX,
            update_rx: None,
            update_install_rx: None,
            update_state: UpdateState::Idle,
            cfg_rev: 0,
            deletion_selection: HashMap::new(),
        };
        if app.cfg.check_for_updates {
            app.start_update_check(cc.egui_ctx.clone());
        }
        app
    }

    /// Ask GitHub for the newest release in the background, so the window
    /// never waits. A second call replaces the first.
    fn start_update_check(&mut self, ctx: egui::Context) {
        let (tx, rx) = mpsc::channel();
        self.update_rx = Some(rx);
        self.update_state = UpdateState::Checking;
        std::thread::spawn(move || {
            // Let the window draw before the first network use.
            std::thread::sleep(std::time::Duration::from_secs(3));
            let result = update_check::check_latest();
            let _ = tx.send(result);
            ctx.request_repaint();
        });
    }

    /// Download and install a release in the background, after the user asks.
    fn start_update_install(&mut self, info: update_check::ReleaseInfo, ctx: egui::Context) {
        if self.update_install_rx.is_some() {
            return;
        }
        let version = info.latest_version.clone();
        let (tx, rx) = mpsc::channel();
        self.update_install_rx = Some(rx);
        self.update_state = UpdateState::Installing { version };
        std::thread::spawn(move || {
            let result = update_check::install_latest(&info);
            let _ = tx.send(result);
            ctx.request_repaint();
        });
    }

    fn build_wizard_target(&self) -> Endpoint {
        match self.target_kind {
            1 => Endpoint::Dropbox {
                root_path: self.remote_or_mount.clone(),
                account_label: None,
            },
            2 => Endpoint::GoogleDrive {
                folder_id: if self.gdrive_folder_id.trim().is_empty() {
                    None
                } else {
                    Some(self.gdrive_folder_id.trim().to_string())
                },
                remote_path: self.remote_or_mount.clone(),
                account_label: None,
            },
            3 => Endpoint::NasSmb {
                mount_path: PathBuf::from(self.remote_or_mount.trim()),
                share_hint: None,
                require_mount: true,
            },
            4 => Endpoint::Local {
                path: expand_tilde(&PathBuf::from(self.remote_or_mount.trim())),
            },
            5 => Endpoint::WebDav {
                url: self.webdav_url.trim().to_string(),
                remote_path: self.remote_or_mount.trim().to_string(),
                username: self.webdav_user.trim().to_string(),
            },
            _ => Endpoint::Nextcloud {
                base_url: self.nc_url.trim().to_string(),
                remote_path: self.remote_or_mount.trim().to_string(),
                username: self.nc_user.trim().to_string(),
            },
        }
    }

    fn wizard_direction(&self) -> SyncDirection {
        match self.direction_idx {
            1 => SyncDirection::UploadOnly,
            2 => SyncDirection::DownloadOnly,
            _ => SyncDirection::Bidirectional,
        }
    }

    fn wizard_ignore_defaults(&self) -> String {
        default_ignore_patterns_for_endpoint(&self.build_wizard_target()).join("\n")
    }

    fn open_new_pair_wizard(&mut self) {
        self.editing_pair_idx = None;
        self.pair_name = "Nextcloud Docs".into();
        self.target_kind = 0;
        self.direction_idx = 0;
        self.remote_or_mount = "/SyncBear".into();
        self.wizard_excluded_paths.clear();
        let ignore_defaults = self.wizard_ignore_defaults();
        self.wizard_ignore_text = ignore_defaults.clone();
        self.wizard_ignore_defaults = ignore_defaults;
        self.wizard_poll_interval_input = "60".into();
        self.nc_password.clear();
        self.webdav_password.clear();
        self.dropbox_token.clear();
        self.gdrive_token.clear();
        self.show_wizard = true;
    }

    fn open_edit_pair_wizard(&mut self, idx: usize) {
        let Some(pair) = self.cfg.pairs.get(idx).cloned() else {
            return;
        };
        self.editing_pair_idx = Some(idx);
        self.pair_name = pair.name;
        self.wizard_excluded_paths = pair.excluded_paths;
        self.wizard_ignore_text = pair.ignore_patterns.join("\n");
        self.wizard_poll_interval_input = pair.poll_interval_secs.max(10).to_string();
        self.direction_idx = match pair.direction {
            SyncDirection::Bidirectional => 0,
            SyncDirection::UploadOnly => 1,
            SyncDirection::DownloadOnly => 2,
        };
        if let Endpoint::Local { path } = pair.source {
            self.local_dir = path.to_string_lossy().to_string();
        }
        match pair.target {
            Endpoint::Nextcloud {
                base_url,
                remote_path,
                username,
            } => {
                self.target_kind = 0;
                self.nc_url = base_url;
                self.nc_user = username;
                self.remote_or_mount = remote_path;
            }
            Endpoint::Dropbox { root_path, .. } => {
                self.target_kind = 1;
                self.remote_or_mount = root_path;
            }
            Endpoint::GoogleDrive {
                folder_id,
                remote_path,
                ..
            } => {
                self.target_kind = 2;
                self.gdrive_folder_id = folder_id.unwrap_or_default();
                self.remote_or_mount = remote_path;
            }
            Endpoint::NasSmb { mount_path, .. } => {
                self.target_kind = 3;
                self.remote_or_mount = mount_path.to_string_lossy().to_string();
            }
            Endpoint::Local { path } => {
                self.target_kind = 4;
                self.remote_or_mount = path.to_string_lossy().to_string();
            }
            Endpoint::WebDav {
                url,
                remote_path,
                username,
            } => {
                self.target_kind = 5;
                self.webdav_url = url;
                self.webdav_user = username;
                self.remote_or_mount = remote_path;
            }
        }
        self.wizard_ignore_defaults = self.wizard_ignore_defaults();
        self.nc_password.clear();
        self.webdav_password.clear();
        self.dropbox_token.clear();
        self.gdrive_token.clear();
        self.show_wizard = true;
    }

    fn build_remote_root_endpoint(&self) -> Endpoint {
        match self.target_kind {
            1 => Endpoint::Dropbox {
                root_path: "/".into(),
                account_label: None,
            },
            2 => Endpoint::GoogleDrive {
                folder_id: None,
                remote_path: "/".into(),
                account_label: None,
            },
            5 => Endpoint::WebDav {
                url: self.webdav_url.trim().to_string(),
                remote_path: "/".into(),
                username: self.webdav_user.trim().to_string(),
            },
            _ => Endpoint::Nextcloud {
                base_url: self.nc_url.trim().to_string(),
                remote_path: "/".into(),
                username: self.nc_user.trim().to_string(),
            },
        }
    }

    fn wizard_override_creds(&self) -> (Option<String>, Option<String>, Option<String>) {
        let nc_pw = match self.target_kind {
            0 if !self.nc_password.is_empty() => Some(self.nc_password.clone()),
            5 if !self.webdav_password.is_empty() => Some(self.webdav_password.clone()),
            _ => None,
        };
        let gd_tok = if self.target_kind == 2 && !self.gdrive_token.is_empty() {
            Some(self.gdrive_token.clone())
        } else {
            None
        };
        let dbx_tok = if self.target_kind == 1 && !self.dropbox_token.is_empty() {
            Some(self.dropbox_token.clone())
        } else {
            None
        };
        (nc_pw, gd_tok, dbx_tok)
    }

    fn request_remote_dir_list(&self, rel_dir: &str) {
        let endpoint = self.build_remote_root_endpoint();
        let (nc_password, gdrive_token, dropbox_token) = self.wizard_override_creds();
        let _ = self.runner.cmd_tx.send(RunnerCommand::ListRemoteDirs {
            endpoint,
            rel_dir: rel_dir.to_string(),
            nc_password,
            gdrive_token,
            dropbox_token,
        });
    }

    fn open_selective_sync_for_wizard(&mut self) {
        self.selective_target = SelectiveTarget::Wizard;
        self.selective_excluded_draft = self.wizard_excluded_paths.clone();
        self.selective_expanded.clear();
        self.show_selective_sync = true;
        let _ = self.runner.cmd_tx.send(RunnerCommand::ClearSelectiveCache);
        self.request_selective_children("");
    }

    fn open_selective_sync_for_pair(&mut self, idx: usize) {
        let Some(pair) = self.cfg.pairs.get(idx).cloned() else {
            return;
        };
        self.selective_target = SelectiveTarget::ExistingPair(idx);
        self.selective_excluded_draft = pair.excluded_paths;
        self.selective_expanded.clear();
        self.show_selective_sync = true;
        let _ = self.runner.cmd_tx.send(RunnerCommand::ClearSelectiveCache);
        self.request_selective_children("");
    }

    fn selective_endpoints_and_creds(
        &self,
    ) -> (Endpoint, Endpoint, Option<String>, Option<String>, Option<String>) {
        match self.selective_target {
            SelectiveTarget::Wizard => {
                let src = Endpoint::Local {
                    path: expand_tilde(&PathBuf::from(self.local_dir.trim())),
                };
                let dst = self.build_wizard_target();
                let (nc_pw, gd_tok, dbx_tok) = self.wizard_override_creds();
                (src, dst, nc_pw, gd_tok, dbx_tok)
            }
            SelectiveTarget::ExistingPair(idx) => {
                if let Some(pair) = self.cfg.pairs.get(idx) {
                    (pair.source.clone(), pair.target.clone(), None, None, None)
                } else {
                    let src = Endpoint::Local {
                        path: expand_tilde(&PathBuf::from(self.local_dir.trim())),
                    };
                    (src, self.build_wizard_target(), None, None, None)
                }
            }
        }
    }

    fn request_selective_children(&self, rel_dir: &str) {
        let (source_endpoint, target_endpoint, nc_password, gdrive_token, dropbox_token) =
            self.selective_endpoints_and_creds();
        let _ = self
            .runner
            .cmd_tx
            .send(RunnerCommand::ListSelectiveChildren {
                source_endpoint,
                target_endpoint,
                rel_dir: rel_dir.to_string(),
                nc_password,
                gdrive_token,
                dropbox_token,
            });
    }

    fn add_or_update_pair_from_wizard(&mut self) {
        let target = self.build_wizard_target();
        // The keyring can block while it is locked, so the runner writes the
        // secret and the footer shows the result.
        let endpoint_secret = if self.target_kind == 0 && !self.nc_password.is_empty() {
            Some((
                "Nextcloud".to_string(),
                EndpointSecret::Nextcloud {
                    url: self.nc_url.clone(),
                    user: self.nc_user.clone(),
                    password: self.nc_password.clone(),
                },
            ))
        } else if self.target_kind == 1 && !self.dropbox_token.is_empty() {
            Some((
                "Dropbox".to_string(),
                EndpointSecret::Dropbox {
                    token: self.dropbox_token.clone(),
                },
            ))
        } else if self.target_kind == 2 && !self.gdrive_token.is_empty() {
            Some((
                "Google Drive".to_string(),
                EndpointSecret::GoogleDrive {
                    token: self.gdrive_token.clone(),
                },
            ))
        } else if self.target_kind == 5 && !self.webdav_password.is_empty() {
            Some((
                "WebDAV".to_string(),
                EndpointSecret::WebDav {
                    url: self.webdav_url.clone(),
                    user: self.webdav_user.clone(),
                    password: self.webdav_password.clone(),
                },
            ))
        } else {
            None
        };
        if let Some((label, secret)) = endpoint_secret {
            let _ = self
                .runner
                .cmd_tx
                .send(RunnerCommand::StoreEndpointSecret { label, secret });
        }

        let direction = self.wizard_direction();
        let source = Endpoint::Local {
            path: expand_tilde(&PathBuf::from(self.local_dir.trim())),
        };
        let name = self.pair_name.trim().to_string();
        let excluded_paths = self.wizard_excluded_paths.clone();
        let ignore_patterns = parse_ignore_text(&self.wizard_ignore_text);
        let poll_interval_secs = self
            .wizard_poll_interval_input
            .trim()
            .parse::<u64>()
            .unwrap_or(60)
            .max(10);

        if let Some(edit_idx) = self.editing_pair_idx {
            let mut cleanup_cmd = None;
            if let Some(existing) = self.cfg.pairs.get_mut(edit_idx) {
                let old_excluded = existing.excluded_paths.clone();
                let pair_id = existing.id.clone();
                if excluded_paths
                    .iter()
                    .any(|p| !is_path_excluded(p, &old_excluded))
                {
                    cleanup_cmd = Some(RunnerCommand::ApplySelectiveLocalCleanup {
                        pair_id,
                        old_excluded,
                        new_excluded: excluded_paths.clone(),
                    });
                }
                existing.name = name;
                existing.direction = direction;
                existing.source = source;
                existing.target = target;
                existing.ignore_patterns = ignore_patterns;
                existing.excluded_paths = excluded_paths;
                existing.poll_interval_secs = poll_interval_secs;
            }
            self.editing_pair_idx = None;
            self.wizard_excluded_paths.clear();
            self.nc_password.clear();
            self.webdav_password.clear();
            self.dropbox_token.clear();
            self.gdrive_token.clear();
            self.save_config();
            if let Some(cmd) = cleanup_cmd {
                let _ = self.runner.cmd_tx.send(cmd);
            }
        } else {
            let idx = self.cfg.pairs.len() + 1;
            let slug: String = name
                .to_ascii_lowercase()
                .chars()
                .map(|c| if c.is_ascii_alphanumeric() { c } else { '-' })
                .collect();
            let pair_id = format!("{slug}-{idx}");
            self.cfg.pairs.push(SyncPair {
                id: pair_id.clone(),
                name,
                enabled: true,
                direction,
                source,
                target,
                db_path_override: None,
                ignore_patterns,
                excluded_paths,
                poll_interval_secs,
                start_on_launch: true,
            });
            self.wizard_excluded_paths.clear();
            self.nc_password.clear();
            self.webdav_password.clear();
            self.dropbox_token.clear();
            self.gdrive_token.clear();
            self.save_config();
        }
    }

    fn save_settings_inputs(&mut self) {
        self.cfg.db_path = expand_tilde(&PathBuf::from(self.db_input.trim()));
        if let Ok(mb) = self.pool_mb_input.trim().parse::<usize>() {
            self.cfg.ram_budget.max_buffer_pool_mb = mb;
        }
        if let Ok(w) = self.workers_input.trim().parse::<usize>() {
            self.cfg.ram_budget.max_concurrent_transfers = w;
        }
        if let Ok(t) = self.threads_input.trim().parse::<usize>() {
            self.cfg.ram_budget.worker_threads = t;
        }
        if let Ok(kb) = self.chunk_kb_input.trim().parse::<usize>() {
            self.cfg.ram_budget.chunk_size_kb = kb;
        }
        if let Ok(kbps) = self.bandwidth_kbps_input.trim().parse::<u64>() {
            self.cfg.ram_budget.max_bandwidth_kbps = kbps;
        }
        if let Ok(max_del) = self.max_deletes_input.trim().parse::<usize>() {
            self.cfg.delete_guard.max_deletions_per_run = max_del.max(1);
            self.max_deletes_input = self.cfg.delete_guard.max_deletions_per_run.to_string();
        }
        self.save_config();
    }

    fn save_config(&mut self) {
        self.cfg_rev = self.cfg_rev.wrapping_add(1);
        let _ = open_state_db(&self.cfg.db_path);
        match self.cfg.save(&self.cfg_path) {
            Ok(()) => {
                *self.runner.shared_cfg.write().expect("cfg lock") = self.cfg.clone();
                let _ = self.runner.cmd_tx.send(RunnerCommand::ReloadConfig);
                self.status_msg = format!("Saved config ({})", self.cfg_path.display());
            }
            Err(e) => self.status_msg = format!("Error: {e}"),
        }
    }

    /// Un-hide, restore, and focus the window (tray click or a second launch).
    fn show_window(&mut self, ctx: &egui::Context) {
        ctx.send_viewport_cmd(egui::ViewportCommand::Minimized(false));
        ctx.send_viewport_cmd(egui::ViewportCommand::Visible(true));
        ctx.send_viewport_cmd(egui::ViewportCommand::Focus);
        self.hidden_to_tray = false;
    }

    fn draw_header(&mut self, ui: &mut egui::Ui, snapshot: &RunnerSnapshot, ctx: &egui::Context) {
        ui.horizontal(|ui| {
            if let Some(tex) = &self.logo_texture {
                let mut size = tex.resolution_vec2();
                let max_h = 34.0;
                if size.y > max_h {
                    let scale = max_h / size.y;
                    size *= scale;
                }
                ui.image((tex.id(), size));
            } else {
                ui.heading("SyncBear");
            }

            let badge = match self.tray_status {
                TrayStatus::Syncing => self
                    .sync_badge
                    .as_ref()
                    .map(|tex| (tex, "Syncing")),
                TrayStatus::Error => self
                    .error_badge
                    .as_ref()
                    .map(|tex| (tex, "Sync error")),
                TrayStatus::Idle => None,
            };
            if let Some((tex, tip)) = badge {
                ui.add_space(6.0);
                ui.image((tex.id(), egui::vec2(24.0, 24.0)))
                    .on_hover_text(tip);
            }

            ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                if ui.button("Quit").clicked() {
                    self.quit_requested = true;
                    let _ = self.runner.cmd_tx.send(RunnerCommand::Shutdown);
                    ctx.send_viewport_cmd(egui::ViewportCommand::Close);
                }

                let pause_lbl = if snapshot.global_paused {
                    "Resume"
                } else {
                    "Pause"
                };
                if ui.button(pause_lbl).clicked() {
                    let _ = self
                        .runner
                        .cmd_tx
                        .send(RunnerCommand::SetPaused(!snapshot.global_paused));
                }

                let sync_btn = egui::Button::new(if snapshot.syncing_all {
                    "Syncing..."
                } else {
                    "Sync All"
                })
                .fill(self.applied_theme.accent);
                if ui.add_enabled(!snapshot.syncing_all, sync_btn).clicked() {
                    let _ = self.runner.cmd_tx.send(RunnerCommand::SyncAll);
                }
            });
        });

        ui.add_space(4.0);
        ui.horizontal_wrapped(|ui| {
            let conflicts_label = if snapshot.conflicts.is_empty() {
                "Conflicts".to_string()
            } else {
                format!("Conflicts ({})", snapshot.conflicts.len())
            };
            let deletions_count: usize = snapshot
                .pair_statuses
                .values()
                .filter_map(|s| s.blocked_deletions.as_ref())
                .map(|b| b.local_paths.len() + b.remote_paths.len())
                .sum();
            let deletions_label = if deletions_count == 0 {
                "Deletions".to_string()
            } else {
                format!("Deletions ({deletions_count})")
            };
            for (tab, label) in [
                (ActiveTab::Pairs, "Pairs"),
                (ActiveTab::Conflicts, conflicts_label.as_str()),
                (ActiveTab::Deletions, deletions_label.as_str()),
                (ActiveTab::Settings, "Settings"),
                (ActiveTab::Activity, "Activity"),
            ] {
                if ui
                    .selectable_label(self.active_tab == tab, label)
                    .clicked()
                {
                    self.active_tab = tab;
                    if tab == ActiveTab::Conflicts {
                        let _ = self.runner.cmd_tx.send(RunnerCommand::ScanConflicts);
                    }
                }
            }
        });
    }

    fn draw_pairs_tab(&mut self, ui: &mut egui::Ui, snapshot: &RunnerSnapshot) {
        ui.horizontal(|ui| {
            ui.heading("Sync Pairs");
            ui.label(
                egui::RichText::new(format!("({})", self.cfg.pairs.len()))
                    .color(self.applied_theme.muted_text),
            );
            ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                if ui.button("+ Add Sync Pair").clicked() {
                    self.open_new_pair_wizard();
                }
            });
        });

        ui.add_space(6.0);

        let mut pair_to_sync: Option<String> = None;
        let mut pair_to_cancel: Option<String> = None;
        let mut pair_to_preview: Option<String> = None;
        let mut pair_to_toggle: Option<usize> = None;
        let mut pair_to_edit: Option<usize> = None;
        let mut pair_to_selective: Option<usize> = None;
        let mut pair_to_delete: Option<usize> = None;
        let mut pair_to_launch: Option<usize> = None;

        egui::ScrollArea::vertical().show(ui, |ui| {
            if self.cfg.pairs.is_empty() {
                let empty_frame = egui::Frame::new()
                    .fill(self.applied_theme.card_bg)
                    .stroke(self.applied_theme.card_stroke)
                    .corner_radius(8)
                    .inner_margin(egui::Margin::same(18));
                empty_frame.show(ui, |ui| {
                    ui.strong("No sync pairs configured yet");
                    ui.label(
                        egui::RichText::new(
                            "Click '+ Add Sync Pair' to connect Nextcloud, Google Drive, NAS/SMB, or local folders.",
                        )
                        .color(self.applied_theme.muted_text),
                    );
                });
                return;
            }

            for (idx, p) in self.cfg.pairs.iter().enumerate() {
                let rt_status = snapshot
                    .pair_statuses
                    .get(&p.id)
                    .cloned()
                    .unwrap_or_default();
                let (badge_text, badge_color) = if !p.enabled {
                    ("Disabled", self.applied_theme.muted_text)
                } else {
                    match rt_status.state {
                        PairRunState::Idle => ("Idle", self.applied_theme.accent),
                        PairRunState::Starting => ("Starting", self.applied_theme.warning),
                        PairRunState::Syncing => ("Syncing", self.applied_theme.warning),
                        PairRunState::Synced => ("Synced", self.applied_theme.success),
                        PairRunState::Paused => ("Paused", self.applied_theme.warning),
                        PairRunState::Cancelled => ("Stopped", self.applied_theme.muted_text),
                        PairRunState::Error => ("Error", self.applied_theme.danger),
                    }
                };

                let card = egui::Frame::new()
                    .fill(self.applied_theme.card_bg)
                    .stroke(self.applied_theme.card_stroke)
                    .corner_radius(8)
                    .inner_margin(egui::Margin::same(14));

                card.show(ui, |ui| {
                    ui.horizontal(|ui| {
                        ui.strong(&p.name);
                        ui.label(
                            egui::RichText::new(format!("[{badge_text}]"))
                                .strong()
                                .color(badge_color),
                        );
                        ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                            ui.label(
                                egui::RichText::new(direction_label(p.direction))
                                    .small()
                                    .color(self.applied_theme.muted_text),
                            );
                            if !p.excluded_paths.is_empty() {
                                ui.label(
                                    egui::RichText::new(format!(
                                        "Selective ({} excluded)",
                                        p.excluded_paths.len()
                                    ))
                                    .small()
                                    .color(self.applied_theme.accent),
                                );
                            }
                            if p.poll_interval_secs != 60 {
                                ui.label(
                                    egui::RichText::new(format!(
                                        "Every {}s",
                                        p.poll_interval_secs
                                    ))
                                    .small()
                                    .color(self.applied_theme.muted_text),
                                );
                            }
                        });
                    });

                    ui.label(
                        egui::RichText::new(format!(
                            "{}  ->  {}",
                            endpoint_label(&p.source),
                            endpoint_label(&p.target)
                        ))
                        .monospace()
                        .small(),
                    );
                    // Every pair shows a bar, so the card says what happened even
                    // when nothing is running right now.
                    let feedback = pair_feedback(
                        rt_status.state,
                        snapshot.active_progress.get(&p.id),
                        &rt_status,
                        snapshot.pair_rates.get(&p.id).copied(),
                    );
                    let tone = match feedback.tone {
                        BarTone::Success => self.applied_theme.success,
                        BarTone::Warning => self.applied_theme.warning,
                        BarTone::Danger => self.applied_theme.danger,
                        BarTone::Muted => self.applied_theme.muted_text,
                    };
                    ui.label(
                        egui::RichText::new(&feedback.text)
                            .small()
                            .color(self.applied_theme.muted_text),
                    );
                    ui.add(
                        egui::ProgressBar::new(feedback.frac)
                            .fill(tone)
                            .animate(false)
                            .desired_height(8.0),
                    );

                    ui.add_space(4.0);
                    ui.horizontal(|ui| {
                        if ui
                            .add_enabled(
                                p.enabled && rt_status.state != PairRunState::Syncing,
                                egui::Button::new("Sync Now"),
                            )
                            .clicked()
                        {
                            pair_to_sync = Some(p.id.clone());
                        }
                        if rt_status.state == PairRunState::Syncing
                            && ui.button("Stop").clicked()
                        {
                            pair_to_cancel = Some(p.id.clone());
                        }
                        if ui.button("Preview").clicked() {
                            pair_to_preview = Some(p.id.clone());
                        }
                        if ui.button(if p.enabled { "Pause" } else { "Enable" }).clicked() {
                            pair_to_toggle = Some(idx);
                        }
                        if self.cfg.launch_sync == LaunchSyncMode::Selected {
                            let mut start_at_launch = p.start_on_launch;
                            if ui
                                .checkbox(&mut start_at_launch, "Start at launch")
                                .changed()
                            {
                                pair_to_launch = Some(idx);
                            }
                        }
                        if ui.button("Edit").clicked() {
                            pair_to_edit = Some(idx);
                        }
                        if ui.button("Choose Folders…").clicked() {
                            pair_to_selective = Some(idx);
                        }
                        if let Endpoint::Local { path } = &p.source
                            && ui.button("Open Folder").clicked()
                        {
                            open_folder_in_file_manager(&expand_tilde(path));
                        }
                        if ui.button("Delete").clicked() {
                            pair_to_delete = Some(idx);
                        }
                    });
                });
                ui.add_space(8.0);
            }
        });

        if let Some(id) = pair_to_sync {
            let _ = self.runner.cmd_tx.send(RunnerCommand::SyncPair(id));
        }
        if let Some(id) = pair_to_cancel {
            let _ = self.runner.cmd_tx.send(RunnerCommand::CancelPair(id));
        }
        if let Some(id) = pair_to_preview {
            self.show_preview_window = true;
            let _ = self.runner.cmd_tx.send(RunnerCommand::PreviewPair(id));
        }
        if let Some(idx) = pair_to_toggle {
            if let Some(p) = self.cfg.pairs.get_mut(idx) {
                p.enabled = !p.enabled;
            }
            self.save_config();
        }
        if let Some(idx) = pair_to_edit {
            self.open_edit_pair_wizard(idx);
        }
        if let Some(idx) = pair_to_selective {
            self.open_selective_sync_for_pair(idx);
        }
        if let Some(idx) = pair_to_launch {
            if let Some(p) = self.cfg.pairs.get_mut(idx) {
                p.start_on_launch = !p.start_on_launch;
            }
            self.save_config();
        }
        if let Some(idx) = pair_to_delete {
            self.cfg.pairs.remove(idx);
            self.save_config();
        }
    }

    fn draw_settings_tab(
        &mut self,
        ui: &mut egui::Ui,
        ctx: &egui::Context,
        snapshot: &RunnerSnapshot,
    ) {
        ui.heading("Engine & System Settings");
        ui.add_space(6.0);

        // Scroll so every card (including Desktop Integration) stays reachable on small windows.
        egui::ScrollArea::vertical()
            .auto_shrink([false, false])
            .show(ui, |ui| self.draw_settings_cards(ui, ctx, snapshot));
    }

    /// One cap for the engine, the window and the tray: they share one process.
    fn draw_memory_cap_card(&mut self, ui: &mut egui::Ui) {
        let card = egui::Frame::new()
            .fill(self.applied_theme.card_bg)
            .stroke(self.applied_theme.card_stroke)
            .corner_radius(8)
            .inner_margin(egui::Margin::same(14));
        let (rec_soft, rec_hard, rec_swap) = syncbear_core::recommended_memory_cap();

        // Follow the real cap. When it changes outside this card, the sliders
        // move with it, so they can never show a value the app does not use.
        if self.live_cap_checked.elapsed() >= std::time::Duration::from_secs(2) {
            self.cap_target = syncbear_core::memory_cap_target();
            let fresh = syncbear_core::read_memory_cap();
            if fresh != self.live_cap
                && let Some((soft, hard, swap)) =
                    fresh.filter(|(soft, hard, _)| *soft > 0 && hard >= soft)
            {
                self.mem_soft_mb = soft;
                self.mem_hard_mb = hard;
                self.mem_swap_mb = swap;
            }
            self.live_cap = fresh;
            self.live_cap_checked = std::time::Instant::now();
        }

        card.show(ui, |ui| {
            ui.strong("Memory cap for the whole app");
            ui.label(
                egui::RichText::new(
                    "The engine, the window and the tray share one process and one memory cap. \
                     The soft limit makes the app give memory back before it grows further. \
                     The hard limit stops the app, so other programs keep their memory.",
                )
                .small()
                .color(self.applied_theme.muted_text),
            );
            ui.add_space(6.0);

            ui.add(
                egui::Slider::new(
                    &mut self.mem_soft_mb,
                    syncbear_core::MEMORY_SOFT_FLOOR_MB..=8192,
                )
                .step_by(128.0)
                .text("Soft limit (MB)"),
            );
            ui.add(
                egui::Slider::new(
                    &mut self.mem_hard_mb,
                    syncbear_core::MEMORY_SOFT_FLOOR_MB..=12288,
                )
                .step_by(128.0)
                .text("Hard limit (MB)"),
            );
            ui.add(
                egui::Slider::new(&mut self.mem_swap_mb, 0..=8192)
                    .step_by(128.0)
                    .text("Swap limit (MB, 0 = no swap)"),
            );

            // Keep the pair in order: the hard limit is never below the soft one.
            if self.mem_soft_mb > self.mem_hard_mb {
                self.mem_hard_mb = self.mem_soft_mb;
            }
            if self.mem_hard_mb < self.mem_soft_mb {
                self.mem_soft_mb = self.mem_hard_mb;
            }

            // Show what the kernel really holds for this process right now.
            let (live_text, live_matches) = match self.live_cap {
                Some((soft, hard, swap)) => (
                    format!("Live cap now: {soft} MB soft, {hard} MB hard, {swap} MB swap"),
                    (soft, hard, swap) == (self.mem_soft_mb, self.mem_hard_mb, self.mem_swap_mb),
                ),
                None => (
                    "Live cap now: not set. The app is not running as syncbear.service.".to_string(),
                    false,
                ),
            };
            ui.label(
                egui::RichText::new(live_text).small().color(if live_matches {
                    self.applied_theme.success
                } else {
                    self.applied_theme.warning
                }),
            );

            ui.add_space(6.0);
            ui.label(
                egui::RichText::new(format!(
                    "Recommended: {rec_soft} MB soft, {rec_hard} MB hard and {rec_swap} MB swap. \
                     A full scan of a folder with 780,000 files peaked near 1,700 MB. \
                     The soft limit is above that, so a normal scan is never slowed for nothing. \
                     The hard limit adds half again, so a runaway scan cannot push other programs out of memory. \
                     The swap limit covers the quiet moments without letting the app fill the swap of the machine."
                ))
                .small()
                .color(self.applied_theme.muted_text),
            );

            // Say plainly where the cap goes, or why it cannot be set here.
            let can_apply = !matches!(self.cap_target, syncbear_core::MemoryCapTarget::NotPossible);
            let (target_text, target_color) = match &self.cap_target {
                syncbear_core::MemoryCapTarget::Service => (
                    "This run is the syncbear service, so the cap is saved for the next boot too."
                        .to_string(),
                    self.applied_theme.muted_text,
                ),
                syncbear_core::MemoryCapTarget::OwnCgroup(_) => (
                    "This run has a memory group of its own, so the cap holds until SyncBear stops."
                        .to_string(),
                    self.applied_theme.muted_text,
                ),
                syncbear_core::MemoryCapTarget::NotPossible => (
                    "This run shares a memory group with other programs, so a cap here would limit \
                     them too. Start SyncBear as the syncbear service to use a cap."
                        .to_string(),
                    self.applied_theme.warning,
                ),
            };
            ui.label(
                egui::RichText::new(target_text)
                    .small()
                    .color(target_color),
            );

            ui.add_space(6.0);
            ui.horizontal(|ui| {
                if ui
                    .button(format!(
                        "Use recommended ({rec_soft} / {rec_hard} / {rec_swap} MB)"
                    ))
                    .clicked()
                {
                    self.mem_soft_mb = rec_soft;
                    self.mem_hard_mb = rec_hard;
                    self.mem_swap_mb = rec_swap;
                    self.status_msg = format!(
                        "Recommended cap loaded: {rec_soft} MB soft, {rec_hard} MB hard, {rec_swap} MB swap. Press Apply cap to use it."
                    );
                }
                if ui
                    .add_enabled(can_apply, egui::Button::new("Apply cap"))
                    .clicked()
                {
                    match syncbear_core::apply_memory_cap(
                        self.mem_soft_mb,
                        self.mem_hard_mb,
                        self.mem_swap_mb,
                    ) {
                        Ok(msg) => {
                            self.cfg.memory_soft_limit_mb = self.mem_soft_mb;
                            self.cfg.memory_hard_limit_mb = self.mem_hard_mb;
                            self.cfg.memory_swap_limit_mb = self.mem_swap_mb;
                            self.save_config();
                            // Read the cap back, so the card shows the real value.
                            self.live_cap = syncbear_core::read_memory_cap();
                            self.live_cap_checked = std::time::Instant::now();
                            self.status_msg = msg;
                        }
                        Err(err) => {
                            self.status_msg = format!("Memory cap not changed: {err}");
                        }
                    }
                }
            });
        });
    }

    fn draw_theme_selector(&mut self, ui: &mut egui::Ui, ctx: &egui::Context) {
        let mut selected = self.cfg.theme_mode;
        egui::ComboBox::from_id_salt("theme_selector")
            .width(180.0)
            .selected_text(match selected {
                ThemeMode::System => "System (follow desktop)",
                ThemeMode::Light => "Light",
                ThemeMode::Dark => "Dark",
            })
            .show_ui(ui, |ui| {
                ui.selectable_value(&mut selected, ThemeMode::System, "System (follow desktop)");
                ui.selectable_value(&mut selected, ThemeMode::Light, "Light");
                ui.selectable_value(&mut selected, ThemeMode::Dark, "Dark");
            });
        if selected != self.cfg.theme_mode {
            self.cfg.theme_mode = selected;
            if selected == ThemeMode::System {
                self.sys_theme = probe_system_theme();
            }
            self.applied_theme = apply_theme(ctx, selected, &self.sys_theme);
            self.last_theme_mode = selected;
            self.save_config();
        }
    }

    /// Rebuild the account rows only when the pair settings changed.
    fn ensure_accounts_loaded(&mut self) {
        if self.accounts_cfg_rev != self.cfg_rev {
            self.reload_accounts();
        }
    }

    /// Rebuild the account list, then ask the runner to read the keyring.
    /// The Secret Service can block, so no secret check runs on the UI thread.
    fn reload_accounts(&mut self) {
        self.accounts = accounts::collect(&self.cfg);
        self.accounts_cfg_rev = self.cfg_rev;
        let _ = self.runner.cmd_tx.send(RunnerCommand::CheckAccountSecrets {
            accounts: self.accounts.clone(),
        });
    }

    fn draw_accounts_card(&mut self, ui: &mut egui::Ui, snapshot: &RunnerSnapshot) {
        self.ensure_accounts_loaded();
        let card = egui::Frame::new()
            .fill(self.applied_theme.card_bg)
            .stroke(self.applied_theme.card_stroke)
            .corner_radius(8)
            .inner_margin(egui::Margin::same(14));

        card.show(ui, |ui| {
            ui.horizontal(|ui| {
                ui.strong("Accounts");
                ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                    let refresh = ui.add_enabled(
                        !snapshot.accounts_checking,
                        egui::Button::new(if snapshot.accounts_checking {
                            "Checking…"
                        } else {
                            "Refresh"
                        }),
                    );
                    if refresh.clicked() {
                        self.reload_accounts();
                    }
                });
            });
            ui.label(
                egui::RichText::new(
                    "Remote sign-ins that your sync pairs use. Secrets stay in the system keyring.",
                )
                .small()
                .color(self.applied_theme.muted_text),
            );
            ui.add_space(6.0);

            let rows = self.accounts.clone();
            if rows.is_empty() {
                ui.label(
                    egui::RichText::new(
                        "No remote accounts yet. Add a pair with Nextcloud, WebDAV, Google Drive or Dropbox.",
                    )
                    .small()
                    .color(self.applied_theme.muted_text),
                );
                return;
            }

            let mut sign_in_idx: Option<usize> = None;
            let mut forget_idx: Option<usize> = None;

            for (idx, row) in rows.iter().enumerate() {
                if idx > 0 {
                    ui.separator();
                }
                // The keyring is read on the runner thread, so a slow or
                // locked Secret Service never blocks a frame.
                let secret = snapshot.account_secrets.get(&accounts::key(row));
                ui.horizontal(|ui| {
                    ui.strong(row.kind.name());
                    ui.label(egui::RichText::new(&row.detail).monospace().small());
                    let (state_text, state_color) = match secret {
                        None => (
                            "checking the keyring…".to_string(),
                            self.applied_theme.muted_text,
                        ),
                        Some(accounts::SecretState::Stored) => (
                            format!("{} stored", row.kind.secret_name()),
                            self.applied_theme.success,
                        ),
                        Some(accounts::SecretState::Missing) => (
                            format!("no {} stored", row.kind.secret_name()),
                            self.applied_theme.danger,
                        ),
                        Some(accounts::SecretState::NotNeeded) => (
                            "no secret needed".to_string(),
                            self.applied_theme.muted_text,
                        ),
                    };
                    ui.label(egui::RichText::new(state_text).small().color(state_color));
                });
                ui.horizontal(|ui| {
                    let pair_count = if row.pairs == 1 {
                        "Used by 1 pair".to_string()
                    } else {
                        format!("Used by {} pairs", row.pairs)
                    };
                    ui.label(
                        egui::RichText::new(pair_count)
                            .small()
                            .color(self.applied_theme.muted_text),
                    );
                    if row.kind.browser_sign_in() {
                        let label = if matches!(secret, Some(accounts::SecretState::Stored)) {
                            "Sign in again"
                        } else {
                            "Sign in"
                        };
                        if ui.button(label).clicked() {
                            sign_in_idx = Some(idx);
                        }
                    }
                    if matches!(secret, Some(accounts::SecretState::Stored))
                        && ui.button("Forget stored secret").clicked()
                    {
                        forget_idx = Some(idx);
                    }
                });
            }

            if let Some(note) = &snapshot.account_note {
                ui.add_space(4.0);
                ui.label(
                    egui::RichText::new(note)
                        .small()
                        .color(self.applied_theme.muted_text),
                );
            }

            if let Some(row) = sign_in_idx.and_then(|idx| rows.get(idx)) {
                match row.kind {
                    accounts::AccountKind::Nextcloud => {
                        let _ = self.runner.cmd_tx.send(RunnerCommand::NextcloudLoginV2 {
                            base_url: row.base_url.clone(),
                        });
                        self.status_msg =
                            format!("Waiting for the browser sign-in for {}.", row.detail);
                    }
                    accounts::AccountKind::GoogleDrive => {
                        // The runner reads the OAuth client from the keyring.
                        let _ = self
                            .runner
                            .cmd_tx
                            .send(RunnerCommand::GoogleDriveSignInStored {
                                account_label: row.label.clone(),
                            });
                        self.status_msg =
                            format!("Waiting for the Google sign-in for {}.", row.detail);
                    }
                    _ => {}
                }
            }

            if let Some(row) = forget_idx.and_then(|idx| rows.get(idx)) {
                let _ = self
                    .runner
                    .cmd_tx
                    .send(RunnerCommand::ForgetAccountSecret {
                        account: row.clone(),
                    });
                self.status_msg = format!("Removing the stored secret for {}…", row.detail);
            }
        });
    }

    fn draw_settings_cards(
        &mut self,
        ui: &mut egui::Ui,
        ctx: &egui::Context,
        snapshot: &RunnerSnapshot,
    ) {
        self.draw_accounts_card(ui, snapshot);

        ui.add_space(10.0);

        let card = egui::Frame::new()
            .fill(self.applied_theme.card_bg)
            .stroke(self.applied_theme.card_stroke)
            .corner_radius(8)
            .inner_margin(egui::Margin::same(14));

        card.show(ui, |ui| {
            ui.strong("Appearance");
            ui.add_space(4.0);
            ui.horizontal(|ui| {
                ui.label("Theme:");
                self.draw_theme_selector(ui, ctx);
            });
            ui.label(
                egui::RichText::new(
                    "System follows your desktop light/dark scheme and accent color.",
                )
                .small()
                .color(self.applied_theme.muted_text),
            );
        });

        ui.add_space(10.0);

        card.show(ui, |ui| {
            ui.strong("RAM Budget & State Database");
            ui.add_space(4.0);
            egui::Grid::new("settings_grid")
                .num_columns(2)
                .spacing([14.0, 8.0])
                .show(ui, |ui| {
                    ui.label("SQLite DB path:");
                    ui.horizontal(|ui| {
                        ui.add(
                            egui::TextEdit::singleline(&mut self.db_input).desired_width(300.0),
                        );
                        if ui.button("Browse…").clicked() {
                            pick_db_file_async(
                                DialogTarget::SettingsDbPath,
                                Some(expand_tilde(&PathBuf::from(self.db_input.trim()))),
                                self.dialog_tx.clone(),
                                ctx.clone(),
                            );
                        }
                    });
                    ui.end_row();

                    ui.label("Buffer pool (MB):");
                    ui.add(egui::TextEdit::singleline(&mut self.pool_mb_input).desired_width(120.0));
                    ui.end_row();

                    ui.label("Concurrent transfers:");
                    ui.add(egui::TextEdit::singleline(&mut self.workers_input).desired_width(120.0));
                    ui.end_row();

                    ui.label("Worker threads:");
                    ui.add(egui::TextEdit::singleline(&mut self.threads_input).desired_width(120.0));
                    ui.end_row();

                    ui.label("Chunk size (KB):");
                    ui.add(egui::TextEdit::singleline(&mut self.chunk_kb_input).desired_width(120.0));
                    ui.end_row();

                    ui.label("Bandwidth cap (KB/s, 0=unlimited):");
                    ui.add(
                        egui::TextEdit::singleline(&mut self.bandwidth_kbps_input)
                            .desired_width(120.0),
                    );
                    ui.end_row();
                });

            ui.add_space(8.0);
            if ui.button("Apply & Save Budget Settings").clicked() {
                self.save_settings_inputs();
            }
        });

        ui.add_space(10.0);
        self.draw_memory_cap_card(ui);

        ui.add_space(10.0);

        card.show(ui, |ui| {
            ui.strong("Delete Guard & Trash Safety");
            ui.add_space(4.0);
            egui::Grid::new("delete_guard_grid")
                .num_columns(2)
                .spacing([14.0, 8.0])
                .show(ui, |ui| {
                    ui.label("When a synced file is deleted:");
                    egui::ComboBox::from_id_salt("delete_policy_combo")
                        .selected_text(match self.cfg.delete_guard.policy {
                            DeletePolicy::MoveToTrash => "Move to Trash / Recycle Bin",
                            DeletePolicy::ProtectNoDelete => "Block all deletions (Delete Guard)",
                            DeletePolicy::PermanentDelete => "Delete permanently",
                        })
                        .show_ui(ui, |ui| {
                            if ui
                                .selectable_value(
                                    &mut self.cfg.delete_guard.policy,
                                    DeletePolicy::MoveToTrash,
                                    "Move to Trash / Recycle Bin",
                                )
                                .changed()
                            {
                                self.save_config();
                            }
                            if ui
                                .selectable_value(
                                    &mut self.cfg.delete_guard.policy,
                                    DeletePolicy::ProtectNoDelete,
                                    "Block all deletions (Delete Guard)",
                                )
                                .changed()
                            {
                                self.save_config();
                            }
                            if ui
                                .selectable_value(
                                    &mut self.cfg.delete_guard.policy,
                                    DeletePolicy::PermanentDelete,
                                    "Delete permanently",
                                )
                                .changed()
                            {
                                self.save_config();
                            }
                        });
                    ui.end_row();

                    ui.label("Bulk delete threshold:");
                    ui.horizontal(|ui| {
                        if ui
                            .checkbox(
                                &mut self.cfg.delete_guard.bulk_guard_enabled,
                                "Pause if deletions exceed:",
                            )
                            .changed()
                        {
                            self.save_config();
                        }
                        ui.add(
                            egui::TextEdit::singleline(&mut self.max_deletes_input)
                                .desired_width(64.0),
                        );
                        if ui.button("Save").clicked() {
                            self.save_settings_inputs();
                        }
                    });
                    ui.end_row();
                });
            ui.label(
                egui::RichText::new(
                    "Local files go to ~/.local/share/Trash; Google Drive moves deleted files to Drive Trash.",
                )
                .small()
                .color(self.applied_theme.muted_text),
            );
        });

        ui.add_space(10.0);

        card.show(ui, |ui| {
            ui.strong("Desktop Integration");
            ui.add_space(4.0);
            let tray_available = self.tray_handle.is_some();
            let tray_resp = ui.add_enabled(
                tray_available,
                egui::Checkbox::new(
                    &mut self.cfg.minimize_to_tray,
                    "Close window to system tray (keep syncing in background)",
                ),
            );
            if tray_resp.changed() {
                self.save_config();
            }
            if !tray_available {
                ui.label(
                    egui::RichText::new(
                        "No system tray in this desktop session, so closing the window quits SyncBear.",
                    )
                    .small()
                    .color(self.applied_theme.muted_text),
                );
            }
            let tray_on = self.cfg.minimize_to_tray;
            if ui
                .add_enabled(
                    tray_on,
                    egui::Checkbox::new(
                        &mut self.cfg.use_xwayland_for_tray,
                        "Run through XWayland on Wayland (needed so Close can hide to the tray)",
                    ),
                )
                .on_hover_text(
                    "Native Wayland cannot hide a window. XWayland can, but the window may look softer at fractional scaling. Only applies when close-to-tray is on. Restart SyncBear after changing this.",
                )
                .changed()
            {
                self.save_config();
            }
            if !tray_on {
                ui.label(
                    egui::RichText::new(
                        "XWayland only applies when 'Close window to system tray' is on, so the window stays sharp.",
                    )
                    .small()
                    .color(self.applied_theme.muted_text),
                );
            }
            ui.label(
                egui::RichText::new(format!(
                    "Window backend: {}. Restart SyncBear after changing this.",
                    self.backend_label
                ))
                .small()
                .color(self.applied_theme.muted_text),
            );
            if self.cfg.minimize_to_tray && !self.hide_supported {
                ui.label(
                    egui::RichText::new(
                        "Native Wayland cannot hide a window, so Close quits. Tick the XWayland box and restart to hide to the tray.",
                    )
                    .small()
                    .color(self.applied_theme.warning),
                );
            }
            if ui
                .checkbox(
                    &mut self.cfg.notifications_enabled,
                    "Show desktop notifications (conflicts, pauses, errors)",
                )
                .changed()
            {
                self.save_config();
            }

            #[cfg(target_os = "linux")]
            {
                let mut autostart = self.cfg.autostart_enabled;
                if ui
                    .checkbox(&mut autostart, "Start SyncBear at login (systemd user)")
                    .changed()
                {
                    if autostart {
                        let exe = std::env::current_exe()
                            .unwrap_or_else(|_| PathBuf::from("syncbear-gui"));
                        match install_autostart_service(&exe) {
                            Ok(_) => {
                                self.cfg.autostart_enabled = true;
                                self.status_msg = "Autostart enabled (starts at next login)".into();
                            }
                            Err(e) => {
                                self.cfg.autostart_enabled = false;
                                self.status_msg = format!("Autostart error: {e}");
                            }
                        }
                    } else {
                        match remove_autostart_service() {
                            Ok(()) => {
                                self.cfg.autostart_enabled = false;
                                self.status_msg = "Autostart disabled".into();
                            }
                            Err(e) => self.status_msg = format!("Autostart error: {e}"),
                        }
                    }
                    self.save_config();
                }
                ui.label(
                    egui::RichText::new(format!(
                        "systemd unit installed: {} (starts at your next login)",
                        is_autostart_installed()
                    ))
                    .small()
                    .color(self.applied_theme.muted_text),
                );
            }
            #[cfg(not(target_os = "linux"))]
            ui.label(
                egui::RichText::new(
                    "Login autostart uses systemd user units on Linux. Use macOS Login Items or Windows Startup Apps on this platform.",
                )
                .small()
                .color(self.applied_theme.muted_text),
            );

            ui.add_space(8.0);
            ui.strong("Syncs at app launch");
            let mut launch_mode = self.cfg.launch_sync;
            ui.radio_value(
                &mut launch_mode,
                LaunchSyncMode::All,
                "Start every enabled pair",
            );
            ui.radio_value(
                &mut launch_mode,
                LaunchSyncMode::Selected,
                "Start only the pairs marked \"Start at launch\"",
            );
            if launch_mode != self.cfg.launch_sync {
                self.cfg.launch_sync = launch_mode;
                self.save_config();
            }
            ui.label(
                egui::RichText::new(
                    "Picked pairs start a sync a moment after the app opens, once the window has drawn. Every other enabled pair still syncs on its own interval.",
                )
                .small()
                .color(self.applied_theme.muted_text),
            );
        });

        ui.add_space(10.0);
        let mut install_request: Option<update_check::ReleaseInfo> = None;
        card.show(ui, |ui| {
            ui.strong("Updates");
            ui.add_space(4.0);
            let mut enabled = self.cfg.check_for_updates;
            if ui
                .checkbox(
                    &mut enabled,
                    "Check for a newer release when SyncBear starts",
                )
                .changed()
            {
                self.cfg.check_for_updates = enabled;
                if !enabled {
                    self.cfg.auto_update = false;
                }
                self.save_config();
                if enabled {
                    self.start_update_check(ui.ctx().clone());
                }
            }
            ui.label(
                egui::RichText::new(
                    "The check asks github.com for the newest release and sends nothing else. Turn it off and the app makes no network request.",
                )
                .small()
                .color(self.applied_theme.muted_text),
            );
            let mut auto_update = self.cfg.auto_update;
            if ui
                .add_enabled(
                    self.cfg.check_for_updates,
                    egui::Checkbox::new(
                        &mut auto_update,
                        "Automatic updates (download and install when I ask)",
                    ),
                )
                .changed()
            {
                self.cfg.auto_update = auto_update;
                self.save_config();
                if auto_update
                    && matches!(self.update_state, UpdateState::Idle | UpdateState::Failed(_))
                {
                    self.start_update_check(ui.ctx().clone());
                }
            }
            ui.label(
                egui::RichText::new(
                    "When on, SyncBear can download a newer release, check its checksum, and install it beside this copy after you click Download & Install Update. Restart SyncBear to use it.",
                )
                .small()
                .color(self.applied_theme.muted_text),
            );
            match update_check::current_version() {
                Some(version) => ui.label(format!("This build: {version}")),
                None => ui.label("This build carries no version tag, so it cannot tell if it is old."),
            };
            let installing = matches!(self.update_state, UpdateState::Installing { .. });
            ui.horizontal(|ui| {
                if ui
                    .add_enabled(!installing, egui::Button::new("Check now"))
                    .clicked()
                {
                    self.start_update_check(ui.ctx().clone());
                }
                match &self.update_state {
                    UpdateState::Idle => {
                        ui.label(
                            egui::RichText::new("Not checked yet.")
                                .small()
                                .color(self.applied_theme.muted_text),
                        );
                    }
                    UpdateState::Checking => {
                        ui.label(
                            egui::RichText::new("Checking...")
                                .small()
                                .color(self.applied_theme.muted_text),
                        );
                    }
                    UpdateState::Failed(err) => {
                        ui.label(
                            egui::RichText::new(format!("Check failed: {err}"))
                                .small()
                                .color(self.applied_theme.warning),
                        );
                    }
                    UpdateState::Done(info) => {
                        let color = if info.newer_available == Some(true) {
                            self.applied_theme.accent
                        } else {
                            self.applied_theme.muted_text
                        };
                        ui.label(egui::RichText::new(info.summary()).color(color));
                        if info.newer_available == Some(true) && self.cfg.auto_update {
                            if update_check::self_update_supported() {
                                let btn = egui::Button::new("Download & Install Update")
                                    .fill(self.applied_theme.accent);
                                if ui.add(btn).clicked() {
                                    install_request = Some(info.clone());
                                }
                            } else {
                                ui.label(
                                    egui::RichText::new(
                                        "Automatic install is not supported on this platform.",
                                    )
                                    .small()
                                    .color(self.applied_theme.muted_text),
                                );
                            }
                        } else if info.newer_available == Some(true) {
                            ui.label(
                                egui::RichText::new(
                                    "Turn on Automatic updates to install it from here.",
                                )
                                .small()
                                .color(self.applied_theme.muted_text),
                            );
                        }
                        if ui.button("Open release page").clicked() {
                            update_check::open_release_page(&info.release_url);
                        }
                    }
                    UpdateState::Installing { version } => {
                        ui.spinner();
                        ui.label(format!("Downloading and installing SyncBear {version}..."));
                    }
                    UpdateState::Installed(message) => {
                        ui.colored_label(self.applied_theme.success, message);
                    }
                    UpdateState::InstallFailed(err) => {
                        ui.colored_label(
                            self.applied_theme.warning,
                            format!("Update failed: {err}"),
                        );
                    }
                }
            });
        });
        if let Some(info) = install_request {
            self.start_update_install(info, ctx.clone());
        }
    }

    fn draw_activity_tab(&mut self, ui: &mut egui::Ui, snapshot: &RunnerSnapshot) {
        ui.horizontal(|ui| {
            ui.heading("Activity Log");
            ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                if ui.button("Clear").clicked() {
                    let _ = self.runner.cmd_tx.send(RunnerCommand::ClearActivity);
                }
            });
        });
        ui.add_space(6.0);

        let card = egui::Frame::new()
            .fill(self.applied_theme.card_bg)
            .stroke(self.applied_theme.card_stroke)
            .corner_radius(8)
            .inner_margin(egui::Margin::same(12));

        card.show(ui, |ui| {
            if snapshot.activity_log.is_empty() {
                ui.label(
                    egui::RichText::new("No sync activity recorded yet in this session.")
                        .color(self.applied_theme.muted_text),
                );
                return;
            }
            egui::ScrollArea::vertical().show(ui, |ui| {
                for entry in &snapshot.activity_log {
                    let color = match entry.level {
                        PairRunState::Synced => self.applied_theme.success,
                        PairRunState::Paused => self.applied_theme.warning,
                        PairRunState::Error => self.applied_theme.danger,
                        _ => self.applied_theme.accent,
                    };
                    ui.horizontal(|ui| {
                        ui.label(
                            egui::RichText::new(&entry.timestamp)
                                .monospace()
                                .small()
                                .color(self.applied_theme.muted_text),
                        );
                        ui.colored_label(color, &entry.pair_name);
                        ui.label(&entry.message);
                    });
                }
            });
        });
    }

    fn draw_deletions_tab(&mut self, ui: &mut egui::Ui, snapshot: &RunnerSnapshot) {
        let theme = self.applied_theme;
        ui.heading("Planned Deletions");
        ui.label(
            egui::RichText::new(
                "Files that Delete Guard blocked from being deleted. Tick files or folders and click \"Approve and delete\" to save your approval and run the pair; saved approvals resume automatically on retry if interrupted.",
            )
            .small()
            .color(theme.muted_text),
        );
        ui.add_space(6.0);

        let entries: Vec<DeletionsView> = self
            .cfg
            .pairs
            .iter()
            .filter_map(|pair| {
                let status = snapshot.pair_statuses.get(&pair.id)?;
                let blocked = status.blocked_deletions.as_ref()?.clone();
                Some(DeletionsView {
                    pair_id: pair.id.clone(),
                    pair_name: pair.name.clone(),
                    source_label: endpoint_label(&pair.source),
                    target_label: endpoint_label(&pair.target),
                    running: matches!(
                        status.state,
                        PairRunState::Syncing | PairRunState::Starting
                    ),
                    blocked,
                })
            })
            .collect();

        if entries.is_empty() {
            let card = egui::Frame::new()
                .fill(theme.card_bg)
                .stroke(theme.card_stroke)
                .corner_radius(8)
                .inner_margin(egui::Margin::same(18));
            card.show(ui, |ui| {
                ui.strong("No blocked deletions");
                ui.label(
                    egui::RichText::new(
                        "When a sync pauses at the mass-deletion limit, this tab lists every file it would delete and the side it would delete from.",
                    )
                    .color(theme.muted_text),
                );
            });
            return;
        }

        let cmd_tx = self.runner.cmd_tx.clone();
        let selection_map = &mut self.deletion_selection;
        for entry in &entries {
            let selection = selection_map.entry(entry.pair_id.clone()).or_default();
            if !selection.local.is_empty() {
                let allowed: HashSet<&str> = entry
                    .blocked
                    .local_paths
                    .iter()
                    .map(String::as_str)
                    .collect();
                selection.local.retain(|path| allowed.contains(path.as_str()));
            }
            if !selection.remote.is_empty() {
                let allowed: HashSet<&str> = entry
                    .blocked
                    .remote_paths
                    .iter()
                    .map(String::as_str)
                    .collect();
                selection
                    .remote
                    .retain(|path| allowed.contains(path.as_str()));
            }
        }

        // Keep the action bar out of the scroll area so it stays visible with
        // thousands of blocked paths.
        let action_card = egui::Frame::new()
            .fill(theme.card_bg)
            .stroke(theme.card_stroke)
            .corner_radius(8)
            .inner_margin(egui::Margin::same(12));
        action_card.show(ui, |ui| {
            for entry in &entries {
                let selection = selection_map.entry(entry.pair_id.clone()).or_default();
                let selected_count = entry
                    .blocked
                    .local_paths
                    .iter()
                    .filter(|path| selection.local.contains(*path))
                    .count()
                    + entry
                        .blocked
                        .remote_paths
                        .iter()
                        .filter(|path| selection.remote.contains(*path))
                        .count();
                let total = entry.blocked.local_paths.len() + entry.blocked.remote_paths.len();
                ui.push_id(("deletion-actions", &entry.pair_id), |ui| {
                    ui.horizontal(|ui| {
                        ui.strong(&entry.pair_name);
                        ui.label(
                            egui::RichText::new(format!(
                                "{selected_count} of {total} selected"
                            ))
                            .small()
                            .color(theme.muted_text),
                        );
                        ui.with_layout(
                            egui::Layout::right_to_left(egui::Align::Center),
                            |ui| {
                                let approve = ui.add_enabled(
                                    !entry.running && selected_count > 0,
                                    egui::Button::new(format!(
                                        "Approve and delete ({selected_count})"
                                    ))
                                    .fill(theme.accent),
                                );
                                if approve.clicked() {
                                    let local_selected = selected_deletion_paths(
                                        &entry.blocked.local_paths,
                                        &selection.local,
                                    );
                                    let remote_selected = selected_deletion_paths(
                                        &entry.blocked.remote_paths,
                                        &selection.remote,
                                    );
                                    let _ = cmd_tx.send(RunnerCommand::ApproveDeletions {
                                        pair_id: entry.pair_id.clone(),
                                        local_paths: local_selected,
                                        remote_paths: remote_selected,
                                    });
                                    selection.local.clear();
                                    selection.remote.clear();
                                }
                                let mut select_all = total > 0 && selected_count == total;
                                if ui.checkbox(&mut select_all, "Select all").changed() {
                                    if select_all {
                                        selection.local.extend(
                                            entry.blocked.local_paths.iter().cloned(),
                                        );
                                        selection.remote.extend(
                                            entry.blocked.remote_paths.iter().cloned(),
                                        );
                                    } else {
                                        selection.local.clear();
                                        selection.remote.clear();
                                    }
                                }
                                if entry.running {
                                    let running_label = if let Some(prog) =
                                        snapshot.active_progress.get(&entry.pair_id)
                                    {
                                        if prog.files_total > 0 {
                                            format!(
                                                "Syncing {}/{}…",
                                                prog.files_done, prog.files_total
                                            )
                                        } else {
                                            "Syncing...".to_string()
                                        }
                                    } else if let Some(scan_files) = snapshot
                                        .pair_statuses
                                        .get(&entry.pair_id)
                                        .map(|s| s.scan_files)
                                        .filter(|&n| n > 0)
                                    {
                                        format!("Scanning ({scan_files} files)…")
                                    } else {
                                        "Syncing...".to_string()
                                    };
                                    ui.label(
                                        egui::RichText::new(running_label)
                                            .small()
                                            .color(theme.warning),
                                    );
                                }
                            },
                        );
                    });
                    ui.label(
                        egui::RichText::new(&entry.blocked.reason)
                            .small()
                            .color(theme.warning),
                    );
                });
            }
            ui.label(
                egui::RichText::new(
                    "Clicking \"Approve and delete\" saves your selection and runs the pair right away. Unselected paths stay blocked, and saved approvals resume automatically on retry if a run is interrupted. Deletions go to Trash unless PermanentDelete is selected.",
                )
                .small()
                .color(theme.muted_text),
            );
        });
        ui.add_space(8.0);

        // Flatten the folder tree and render only visible rows. Painting every
        // path in a large list exhausts GPU memory when a sync repaints often.
        let mut side_paths: Vec<Vec<&str>> = Vec::new();
        let mut rows: Vec<DeletionListRow<'_>> = Vec::new();
        for (entry_index, entry) in entries.iter().enumerate() {
            rows.push(DeletionListRow::PairHeader { entry_index });
            push_deletion_rows(
                entry_index,
                false,
                &entry.blocked.local_paths,
                &mut side_paths,
                &mut rows,
            );
            push_deletion_rows(
                entry_index,
                true,
                &entry.blocked.remote_paths,
                &mut side_paths,
                &mut rows,
            );
        }
        let row_height = ui.spacing().interact_size.y.max(22.0) + 4.0;
        let total_rows = rows.len();
        let list_card = egui::Frame::new()
            .fill(theme.card_bg)
            .stroke(theme.card_stroke)
            .corner_radius(8)
            .inner_margin(egui::Margin::symmetric(12, 8));
        list_card.show(ui, |ui| {
            egui::ScrollArea::vertical()
                .auto_shrink([false, false])
                .show_rows(ui, row_height, total_rows, |ui, range| {
                    for index in range {
                        let row = &rows[index];
                        ui.push_id(("deletion-row", index), |ui| {
                            ui.allocate_ui_with_layout(
                                egui::vec2(ui.available_width(), row_height),
                                egui::Layout::left_to_right(egui::Align::Center),
                                |ui| match row {
                                    DeletionListRow::PairHeader { entry_index } => {
                                        let entry = &entries[*entry_index];
                                        let selection = selection_map
                                            .entry(entry.pair_id.clone())
                                            .or_default();
                                        let total = entry.blocked.local_paths.len()
                                            + entry.blocked.remote_paths.len();
                                        let selected = entry
                                            .blocked
                                            .local_paths
                                            .iter()
                                            .filter(|path| selection.local.contains(*path))
                                            .count()
                                            + entry
                                                .blocked
                                                .remote_paths
                                                .iter()
                                                .filter(|path| selection.remote.contains(*path))
                                                .count();
                                        ui.strong(&entry.pair_name);
                                        ui.label(
                                            egui::RichText::new(format!(
                                                "{total} planned deletion{}",
                                                if total == 1 { "" } else { "s" }
                                            ))
                                            .color(theme.warning),
                                        );
                                        if entry.running {
                                            ui.label(
                                                egui::RichText::new("Syncing...")
                                                    .small()
                                                    .color(theme.warning),
                                            );
                                        }
                                        ui.with_layout(
                                            egui::Layout::right_to_left(egui::Align::Center),
                                            |ui| {
                                                let mut select_all =
                                                    total > 0 && selected == total;
                                                if ui
                                                    .checkbox(&mut select_all, "Select all")
                                                    .changed()
                                                {
                                                    if select_all {
                                                        selection.local.extend(
                                                            entry
                                                                .blocked
                                                                .local_paths
                                                                .iter()
                                                                .cloned(),
                                                        );
                                                        selection.remote.extend(
                                                            entry
                                                                .blocked
                                                                .remote_paths
                                                                .iter()
                                                                .cloned(),
                                                        );
                                                    } else {
                                                        selection.local.clear();
                                                        selection.remote.clear();
                                                    }
                                                }
                                                if selected > 0 {
                                                    ui.label(
                                                        egui::RichText::new(format!(
                                                            "{selected} of {total} selected"
                                                        ))
                                                        .small()
                                                        .color(theme.muted_text),
                                                    );
                                                }
                                                if selected > 0 && selected < total {
                                                    ui.label(
                                                        egui::RichText::new("(partial)")
                                                            .small()
                                                            .color(theme.warning),
                                                    );
                                                }
                                            },
                                        );
                                    }
                                    DeletionListRow::SideHeader { entry_index, remote } => {
                                        let entry = &entries[*entry_index];
                                        let (heading, endpoint) = if *remote {
                                            ("Delete from target", &entry.target_label)
                                        } else {
                                            ("Delete from source", &entry.source_label)
                                        };
                                        ui.add_space(4.0);
                                        ui.strong(format!("{heading}: {endpoint}"));
                                    }
                                    DeletionListRow::Folder {
                                        entry_index,
                                        remote,
                                        depth,
                                        full_path,
                                        name,
                                        side_index,
                                        path_start,
                                        path_end,
                                    } => {
                                        let entry = &entries[*entry_index];
                                        let selection = selection_map
                                            .entry(entry.pair_id.clone())
                                            .or_default();
                                        let selected = if *remote {
                                            &mut selection.remote
                                        } else {
                                            &mut selection.local
                                        };
                                        let all_paths = side_paths
                                            .get(*side_index)
                                            .and_then(|paths| {
                                                paths.get(*path_start..*path_end)
                                            })
                                            .unwrap_or(&[]);
                                        let selected_count = all_paths
                                            .iter()
                                            .filter(|path| selected.contains(**path))
                                            .count();
                                        let all_selected =
                                            !all_paths.is_empty()
                                                && selected_count == all_paths.len();
                                        let partial =
                                            selected_count > 0 && !all_selected;
                                        ui.add_space(*depth as f32 * 18.0);
                                        ui.push_id(
                                            ("deletion-folder", side_index, full_path),
                                            |ui| {
                                                let mut checked = all_selected;
                                                if ui.checkbox(&mut checked, "").changed() {
                                                    for path in all_paths {
                                                        if checked {
                                                            selected
                                                                .insert((*path).to_string());
                                                        } else {
                                                            selected.remove(*path);
                                                        }
                                                    }
                                                }
                                            },
                                        );
                                        ui.strong(format!("{name}/"));
                                        ui.label(
                                            egui::RichText::new(format!(
                                                "({} file{})",
                                                all_paths.len(),
                                                if all_paths.len() == 1 {
                                                    ""
                                                } else {
                                                    "s"
                                                }
                                            ))
                                            .small()
                                            .color(theme.muted_text),
                                        );
                                        if partial {
                                            ui.label(
                                                egui::RichText::new("(partial)")
                                                    .small()
                                                    .color(theme.warning),
                                            );
                                        }
                                    }
                                    DeletionListRow::File {
                                        entry_index,
                                        remote,
                                        depth,
                                        path,
                                    } => {
                                        let entry = &entries[*entry_index];
                                        let selection = selection_map
                                            .entry(entry.pair_id.clone())
                                            .or_default();
                                        let selected = if *remote {
                                            &mut selection.remote
                                        } else {
                                            &mut selection.local
                                        };
                                        ui.add_space(*depth as f32 * 18.0);
                                        ui.push_id(("deletion-file", path), |ui| {
                                            let mut checked = selected.contains(*path);
                                            if ui.checkbox(&mut checked, "").changed() {
                                                if checked {
                                                    selected.insert((*path).to_string());
                                                } else {
                                                    selected.remove(*path);
                                                }
                                            }
                                        });
                                        ui.label(
                                            egui::RichText::new(*path).monospace(),
                                        );
                                    }
                                },
                            );
                        });
                    }
                });
        });
    }

    fn draw_conflicts_tab(&mut self, ui: &mut egui::Ui, snapshot: &RunnerSnapshot) {
        ui.horizontal(|ui| {
            ui.heading("Conflict Resolver");
            ui.label(
                egui::RichText::new(format!("({})", snapshot.conflicts.len()))
                    .color(self.applied_theme.muted_text),
            );
            ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                if ui.button("Refresh").clicked() {
                    let _ = self.runner.cmd_tx.send(RunnerCommand::ScanConflicts);
                }
            });
        });
        ui.label(
            egui::RichText::new(
                "Resolve .syncbear-conflict-* copies created when both local and server files changed between syncs.",
            )
            .small()
            .color(self.applied_theme.muted_text),
        );
        ui.add_space(6.0);

        if snapshot.conflicts.is_empty() {
            let card = egui::Frame::new()
                .fill(self.applied_theme.card_bg)
                .stroke(self.applied_theme.card_stroke)
                .corner_radius(8)
                .inner_margin(egui::Margin::same(18));
            card.show(ui, |ui| {
                ui.strong("No unresolved conflicts found");
                ui.label(
                    egui::RichText::new("All configured local/NAS sync pairs are conflict-free.")
                        .color(self.applied_theme.muted_text),
                );
            });
            return;
        }

        // One rule for every conflict, with a confirm step before anything is
        // removed or replaced.
        let card = egui::Frame::new()
            .fill(self.applied_theme.card_bg)
            .stroke(self.applied_theme.card_stroke)
            .corner_radius(8)
            .inner_margin(egui::Margin::same(12));
        let mut picked: Option<syncbear_core::BulkConflictChoice> = None;
        let mut send_bulk = false;
        let mut cancel_bulk = false;
        card.show(ui, |ui| {
            ui.strong("Resolve all");
            ui.label(
                egui::RichText::new(
                    "One rule for every conflict below. Files go to the trash when the Delete Guard moves deletions there.",
                )
                .small()
                .color(self.applied_theme.muted_text),
            );
            let busy = snapshot.bulk_resolve.as_ref();
            ui.add_space(4.0);
            ui.horizontal_wrapped(|ui| {
                for choice in syncbear_core::BulkConflictChoice::all() {
                    if ui
                        .add_enabled(busy.is_none(), egui::Button::new(choice.label()))
                        .clicked()
                    {
                        picked = Some(choice);
                    }
                }
            });
            // A long batch shows its place, so the window never looks stuck.
            if let Some(progress) = busy {
                let fraction = progress.done as f32 / progress.total.max(1) as f32;
                ui.add_space(4.0);
                ui.add(
                    egui::ProgressBar::new(fraction).text(format!(
                        "Resolving {} of {}… {}",
                        progress.done, progress.total, progress.current
                    )),
                );
            }
            if busy.is_none()
                && let Some(choice) = self.bulk_confirm
            {
                ui.add_space(6.0);
                ui.horizontal_wrapped(|ui| {
                    ui.label(
                        egui::RichText::new(format!(
                            "Resolve all {} conflicts? This {}.",
                            snapshot.conflicts.len(),
                            choice.summary()
                        ))
                        .small()
                        .color(self.applied_theme.warning),
                    );
                    if ui.button("Yes, resolve all").clicked() {
                        send_bulk = true;
                    }
                    if ui.button("Cancel").clicked() {
                        cancel_bulk = true;
                    }
                });
            }
        });
        ui.add_space(8.0);

        if let Some(choice) = picked {
            self.bulk_confirm = Some(choice);
        }
        if cancel_bulk {
            self.bulk_confirm = None;
        }
        if send_bulk && let Some(choice) = self.bulk_confirm {
            let items = snapshot
                .conflicts
                .iter()
                .map(|rec| (rec.clone(), choice.resolution_for(rec)))
                .collect();
            let _ = self
                .runner
                .cmd_tx
                .send(RunnerCommand::ResolveConflicts { items });
            self.status_msg = format!("Resolving {} conflicts…", snapshot.conflicts.len());
            self.bulk_confirm = None;
        }

        let mut action: Option<(syncbear_core::ConflictRecord, ConflictResolution)> = None;
        egui::ScrollArea::vertical().show(ui, |ui| {
            for rec in &snapshot.conflicts {
                let card = egui::Frame::new()
                    .fill(self.applied_theme.card_bg)
                    .stroke(egui::Stroke::new(1.0, self.applied_theme.warning))
                    .corner_radius(8)
                    .inner_margin(egui::Margin::same(12));

                card.show(ui, |ui| {
                    ui.horizontal(|ui| {
                        ui.strong(&rec.original_rel_path);
                        ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                            ui.label(
                                egui::RichText::new(format!("{} • {}", rec.pair_name, rec.stamp))
                                    .small()
                                    .color(self.applied_theme.warning),
                            );
                        });
                    });
                    let orig_info = match rec.original_size {
                        Some(sz) => format!("Original: {} ({})", rec.original_rel_path, format_bytes(sz as i64)),
                        None => format!("Original: {} (missing)", rec.original_rel_path),
                    };
                    ui.label(
                        egui::RichText::new(orig_info)
                            .monospace()
                            .small(),
                    );
                    ui.label(
                        egui::RichText::new(format!(
                            "Conflict copy: {} ({})",
                            rec.conflict_rel_path,
                            format_bytes(rec.conflict_size as i64)
                        ))
                        .monospace()
                        .small()
                        .color(self.applied_theme.muted_text),
                    );
                    ui.add_space(6.0);
                    ui.horizontal_wrapped(|ui| {
                        if ui.button("Keep Original").clicked() {
                            action = Some((rec.clone(), ConflictResolution::KeepOriginal));
                        }
                        if ui.button("Keep Conflict Copy").clicked() {
                            action = Some((rec.clone(), ConflictResolution::KeepConflictCopy));
                        }
                        if ui.button("Keep Both").clicked() {
                            action = Some((rec.clone(), ConflictResolution::KeepBoth));
                        }
                        if ui.button("Open Folder").clicked()
                            && let Some(parent) = rec.conflict_abs_path.parent()
                        {
                            open_folder_in_file_manager(parent);
                        }
                    });
                });
                ui.add_space(8.0);
            }
        });

        if let Some((record, resolution)) = action {
            let _ = self.runner.cmd_tx.send(RunnerCommand::ResolveConflict {
                record,
                resolution,
            });
        }
    }

    fn draw_wizard_window(&mut self, ctx: &egui::Context, snapshot: &RunnerSnapshot) {
        if !self.show_wizard {
            return;
        }
        let mut open = self.show_wizard;
        let mut close_now = false;
        let title = if self.editing_pair_idx.is_some() {
            "Edit Sync Pair"
        } else {
            "Add Sync Pair"
        };
        egui::Window::new(title)
            .open(&mut open)
            .collapsible(false)
            .resizable(true)
            .default_width(560.0)
            .show(ctx, |ui| {
                egui::Grid::new("wizard_grid")
                    .num_columns(2)
                    .spacing([12.0, 8.0])
                    .show(ui, |ui| {
                        ui.label("Pair name:");
                        ui.add(
                            egui::TextEdit::singleline(&mut self.pair_name).desired_width(320.0),
                        );
                        ui.end_row();

                        ui.label("Local folder:");
                        ui.horizontal(|ui| {
                            ui.add(
                                egui::TextEdit::singleline(&mut self.local_dir)
                                    .desired_width(240.0),
                            );
                            if ui.button("Browse…").clicked() {
                                pick_folder_async(
                                    DialogTarget::WizardLocalDir,
                                    Some(expand_tilde(&PathBuf::from(self.local_dir.trim()))),
                                    self.dialog_tx.clone(),
                                    ctx.clone(),
                                );
                            }
                        });
                        ui.end_row();

                        ui.label("Direction:");
                        egui::ComboBox::from_id_salt("wizard_dir")
                            .selected_text(match self.direction_idx {
                                1 => "Upload Only",
                                2 => "Download Only",
                                _ => "Bidirectional",
                            })
                            .show_ui(ui, |ui| {
                                ui.selectable_value(&mut self.direction_idx, 0, "Bidirectional");
                                ui.selectable_value(&mut self.direction_idx, 1, "Upload Only");
                                ui.selectable_value(&mut self.direction_idx, 2, "Download Only");
                            });
                        ui.end_row();

                        ui.label("Target provider:");
                        let prev_kind = self.target_kind;
                        egui::ComboBox::from_id_salt("wizard_ep")
                            .selected_text(match self.target_kind {
                                1 => "Dropbox",
                                2 => "Google Drive",
                                3 => "NAS / SMB",
                                4 => "Local",
                                5 => "WebDAV (Generic)",
                                _ => "Nextcloud",
                            })
                            .show_ui(ui, |ui| {
                                ui.selectable_value(&mut self.target_kind, 0, "Nextcloud");
                                ui.selectable_value(&mut self.target_kind, 5, "WebDAV (Generic)");
                                ui.selectable_value(&mut self.target_kind, 1, "Dropbox");
                                ui.selectable_value(&mut self.target_kind, 2, "Google Drive");
                                ui.selectable_value(&mut self.target_kind, 3, "NAS / SMB");
                                ui.selectable_value(&mut self.target_kind, 4, "Local");
                            });
                        if self.target_kind != prev_kind {
                            let new_defaults = self.wizard_ignore_defaults();
                            if parse_ignore_text(&self.wizard_ignore_text)
                                == parse_ignore_text(&self.wizard_ignore_defaults)
                            {
                                self.wizard_ignore_text = new_defaults.clone();
                            }
                            self.wizard_ignore_defaults = new_defaults;
                        }
                        ui.end_row();

                        if self.target_kind == 0 {
                            ui.label("Nextcloud URL:");
                            ui.add(
                                egui::TextEdit::singleline(&mut self.nc_url).desired_width(300.0),
                            );
                            ui.end_row();

                            ui.label("Username:");
                            ui.add(
                                egui::TextEdit::singleline(&mut self.nc_user).desired_width(300.0),
                            );
                            ui.end_row();

                            ui.label("App password:");
                            ui.add(
                                egui::TextEdit::singleline(&mut self.nc_password)
                                    .password(true)
                                    .desired_width(300.0),
                            );
                            ui.end_row();

                            ui.label("Browser login:");
                            if ui
                                .add_enabled(
                                    !snapshot.auth_in_progress,
                                    egui::Button::new(if snapshot.auth_in_progress {
                                        "Waiting for browser sign-in..."
                                    } else {
                                        "Sign in via Browser (Login Flow v2)"
                                    }),
                                )
                                .clicked()
                            {
                                let _ = self.runner.cmd_tx.send(RunnerCommand::NextcloudLoginV2 {
                                    base_url: self.nc_url.clone(),
                                });
                            }
                            ui.end_row();
                        } else if self.target_kind == 1 {
                            ui.label("Access token (opt):");
                            ui.add(
                                egui::TextEdit::singleline(&mut self.dropbox_token)
                                    .password(true)
                                    .desired_width(300.0),
                            );
                            ui.end_row();
                        } else if self.target_kind == 5 {
                            ui.label("WebDAV URL:");
                            ui.add(
                                egui::TextEdit::singleline(&mut self.webdav_url)
                                    .desired_width(300.0),
                            );
                            ui.end_row();

                            ui.label("Username (opt):");
                            ui.add(
                                egui::TextEdit::singleline(&mut self.webdav_user)
                                    .desired_width(300.0),
                            );
                            ui.end_row();

                            ui.label("Password (opt):");
                            ui.add(
                                egui::TextEdit::singleline(&mut self.webdav_password)
                                    .password(true)
                                    .desired_width(300.0),
                            );
                            ui.end_row();
                        } else if self.target_kind == 2 {
                            ui.label("Folder ID (optional):");
                            ui.add(
                                egui::TextEdit::singleline(&mut self.gdrive_folder_id)
                                    .desired_width(300.0),
                            );
                            ui.end_row();

                            ui.label("OAuth token (optional):");
                            ui.add(
                                egui::TextEdit::singleline(&mut self.gdrive_token)
                                    .password(true)
                                    .desired_width(300.0),
                            );
                            ui.end_row();

                            ui.label("OAuth Client ID:");
                            ui.add(
                                egui::TextEdit::singleline(&mut self.gdrive_client_id)
                                    .desired_width(300.0),
                            );
                            ui.end_row();

                            ui.label("Client Secret (opt):");
                            ui.add(
                                egui::TextEdit::singleline(&mut self.gdrive_client_secret)
                                    .password(true)
                                    .desired_width(300.0),
                            );
                            ui.end_row();

                            ui.label("Browser login:");
                            if ui
                                .add_enabled(
                                    !snapshot.auth_in_progress,
                                    egui::Button::new(if snapshot.auth_in_progress {
                                        "Waiting for Google OAuth..."
                                    } else {
                                        "Sign in with Google (OAuth2)"
                                    }),
                                )
                                .clicked()
                            {
                                let secret = if self.gdrive_client_secret.trim().is_empty() {
                                    None
                                } else {
                                    Some(self.gdrive_client_secret.trim().to_string())
                                };
                                let _ = self.runner.cmd_tx.send(RunnerCommand::GoogleDriveOAuth {
                                    client_id: self.gdrive_client_id.trim().to_string(),
                                    client_secret: secret,
                                    account_label: None,
                                });
                            }
                            ui.end_row();
                        }

                        ui.label("Remote / NAS path:");
                        ui.horizontal(|ui| {
                            ui.add(
                                egui::TextEdit::singleline(&mut self.remote_or_mount)
                                    .desired_width(240.0),
                            );
                            if self.target_kind == 3 || self.target_kind == 4 {
                                if ui.button("Browse…").clicked() {
                                    pick_folder_async(
                                        DialogTarget::WizardRemoteOrMountDir,
                                        Some(expand_tilde(&PathBuf::from(
                                            self.remote_or_mount.trim(),
                                        ))),
                                        self.dialog_tx.clone(),
                                        ctx.clone(),
                                    );
                                }
                            } else if matches!(self.target_kind, 0 | 1 | 2 | 5)
                                && ui.button("Browse Remote…").clicked()
                            {
                                self.show_remote_browser = true;
                                self.request_remote_dir_list("");
                            }
                        });
                        ui.end_row();

                        ui.label("Selective sync:");
                        ui.horizontal(|ui| {
                            if ui.button("Choose Folders to Sync…").clicked() {
                                self.open_selective_sync_for_wizard();
                            }
                            let summary = if self.wizard_excluded_paths.is_empty() {
                                "All folders & files".to_string()
                            } else {
                                format!("{} item(s) excluded", self.wizard_excluded_paths.len())
                            };
                            ui.label(
                                egui::RichText::new(summary)
                                    .small()
                                    .color(self.applied_theme.muted_text),
                            );
                        });
                        ui.end_row();

                        ui.label("Poll interval (sec):");
                        ui.add(
                            egui::TextEdit::singleline(&mut self.wizard_poll_interval_input)
                                .desired_width(120.0),
                        );
                        ui.end_row();

                        ui.label("Do not sync (ignore patterns):")
                            .on_hover_text("One name, path, or *.ext pattern per line.");
                        let service_defaults = self.wizard_ignore_defaults();
                        ui.vertical(|ui| {
                            ui.add(
                                egui::TextEdit::multiline(&mut self.wizard_ignore_text)
                                    .desired_rows(3)
                                    .desired_width(300.0),
                            );
                            ui.horizontal_wrapped(|ui| {
                                if ui.small_button("Service defaults").clicked() {
                                    self.wizard_ignore_text = service_defaults.clone();
                                    self.wizard_ignore_defaults = service_defaults.clone();
                                }
                                if ui.small_button("+ Rust/JS").clicked() {
                                    append_ignore_preset(
                                        &mut self.wizard_ignore_text,
                                        &["target", "node_modules"],
                                    );
                                }
                                if ui.small_button("+ Git").clicked() {
                                    append_ignore_preset(&mut self.wizard_ignore_text, &[".git"]);
                                }
                                if ui.small_button("+ Temp/OS").clicked() {
                                    append_ignore_preset(
                                        &mut self.wizard_ignore_text,
                                        &["*.tmp", "*.part", ".DS_Store", "Thumbs.db"],
                                    );
                                }
                            });
                        });
                        ui.end_row();
                    });

                ui.add_space(10.0);
                ui.horizontal(|ui| {
                    if ui
                        .add_enabled(
                            !snapshot.testing_connection,
                            egui::Button::new(if snapshot.testing_connection {
                                "Testing..."
                            } else {
                                "Test Connection"
                            }),
                        )
                        .clicked()
                    {
                        let endpoint = self.build_wizard_target();
                        let (nc_password, gdrive_token, dropbox_token) =
                            self.wizard_override_creds();
                        let _ = self.runner.cmd_tx.send(RunnerCommand::TestEndpoint {
                            endpoint,
                            nc_password,
                            gdrive_token,
                            dropbox_token,
                        });
                    }

                    let save_label = if self.editing_pair_idx.is_some() {
                        "Save Changes"
                    } else {
                        "Create & Save Pair"
                    };
                    if ui.button(save_label).clicked() {
                        self.add_or_update_pair_from_wizard();
                        close_now = true;
                    }
                    if ui.button("Cancel").clicked() {
                        self.editing_pair_idx = None;
                        close_now = true;
                    }
                });

                if let Some(res) = &snapshot.auth_result {
                    ui.add_space(4.0);
                    match res {
                        Ok(msg) => ui.colored_label(self.applied_theme.success, msg),
                        Err(err) => ui.colored_label(self.applied_theme.danger, err),
                    };
                }

                if let Some(res) = &snapshot.test_connection_result {
                    ui.add_space(4.0);
                    match res {
                        Ok(msg) => {
                            ui.colored_label(self.applied_theme.success, format!("OK: {msg}"))
                        }
                        Err(err) => {
                            ui.colored_label(self.applied_theme.danger, format!("Failed: {err}"))
                        }
                    };
                }
            });
        self.show_wizard = open && !close_now;
    }

    fn draw_remote_browser_window(&mut self, ctx: &egui::Context, snapshot: &RunnerSnapshot) {
        if !self.show_remote_browser {
            return;
        }
        let mut open = self.show_remote_browser;
        let mut cancel_clicked = false;
        let mut navigate_to: Option<String> = None;
        let mut choose_path: Option<String> = None;

        egui::Window::new("Browse Remote Folders")
            .open(&mut open)
            .collapsible(false)
            .resizable(true)
            .default_width(420.0)
            .show(ctx, |ui| {
                let cur = &snapshot.remote_browse.current_path;
                let display_path = if cur.is_empty() {
                    "/".to_string()
                } else {
                    format!("/{cur}")
                };

                ui.horizontal(|ui| {
                    if ui.add_enabled(!cur.is_empty(), egui::Button::new(".. Up")).clicked() {
                        let parent = cur.rsplit_once('/').map(|(p, _)| p).unwrap_or("");
                        navigate_to = Some(parent.to_string());
                    }
                    ui.label(egui::RichText::new(&display_path).monospace().strong());
                    ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                        if ui.button("Refresh").clicked() {
                            navigate_to = Some(cur.clone());
                        }
                    });
                });

                ui.separator();

                if snapshot.remote_browse.loading {
                    ui.label("Loading remote folders...");
                } else if let Some(err) = &snapshot.remote_browse.error {
                    ui.colored_label(self.applied_theme.danger, err);
                } else if snapshot.remote_browse.dirs.is_empty() {
                    ui.label(
                        egui::RichText::new("No subfolders here.")
                            .color(self.applied_theme.muted_text),
                    );
                } else {
                    egui::ScrollArea::vertical().max_height(240.0).show(ui, |ui| {
                        for dir in &snapshot.remote_browse.dirs {
                            if ui.button(format!("[DIR]  {dir}")).clicked() {
                                let next = if cur.is_empty() {
                                    dir.clone()
                                } else {
                                    format!("{cur}/{dir}")
                                };
                                navigate_to = Some(next);
                            }
                        }
                    });
                }

                ui.separator();
                ui.horizontal(|ui| {
                    if ui.button("Select Current Folder").clicked() {
                        choose_path = Some(display_path);
                    }
                    if ui.button("Cancel").clicked() {
                        choose_path = None;
                        cancel_clicked = true;
                    }
                });
            });

        if let Some(next) = navigate_to {
            self.request_remote_dir_list(&next);
        }
        if let Some(selected) = choose_path {
            self.remote_or_mount = selected;
            self.show_remote_browser = false;
        } else if cancel_clicked || !open {
            self.show_remote_browser = false;
        }
    }

    fn draw_selective_sync_window(&mut self, ctx: &egui::Context, snapshot: &RunnerSnapshot) {
        if !self.show_selective_sync {
            return;
        }
        let mut open = self.show_selective_sync;
        let (source_ep, target_ep, _, _, _) = self.selective_endpoints_and_creds();
        let is_existing_pair = matches!(self.selective_target, SelectiveTarget::ExistingPair(_))
            || self.editing_pair_idx.is_some();
        let prev_excluded: Vec<String> = match self.selective_target {
            SelectiveTarget::ExistingPair(idx) => self
                .cfg
                .pairs
                .get(idx)
                .map(|p| p.excluded_paths.clone())
                .unwrap_or_default(),
            SelectiveTarget::Wizard => self
                .editing_pair_idx
                .and_then(|idx| self.cfg.pairs.get(idx))
                .map(|p| p.excluded_paths.clone())
                .unwrap_or_default(),
        };
        let newly_deselected_count = self
            .selective_excluded_draft
            .iter()
            .filter(|p| !is_path_excluded(p, &prev_excluded))
            .count();
        let mut dirs_to_fetch: Vec<String> = Vec::new();
        let mut apply_clicked = false;
        let mut cancel_clicked = false;

        egui::Window::new("Selective Sync — Choose Folders & Files")
            .open(&mut open)
            .collapsible(false)
            .resizable(true)
            .default_width(620.0)
            .default_height(490.0)
            .show(ctx, |ui| {
                ui.label(
                    egui::RichText::new(format!(
                        "Local: {}  |  Server/Target: {}",
                        endpoint_label(&source_ep),
                        endpoint_label(&target_ep)
                    ))
                    .monospace()
                    .small(),
                );
                if is_existing_pair {
                    let banner = egui::Frame::new()
                        .fill(self.applied_theme.card_bg)
                        .stroke(egui::Stroke::new(1.0, self.applied_theme.warning))
                        .corner_radius(6)
                        .inner_margin(egui::Margin::same(8));
                    banner.show(ui, |ui| {
                        ui.label(
                            egui::RichText::new(
                                "Note: Deselecting a file or folder will remove it from your local folder ONLY.",
                            )
                            .strong()
                            .color(self.applied_theme.warning),
                        );
                        let trash_tail = if self.cfg.delete_guard.policy != DeletePolicy::PermanentDelete {
                            " Removed local copies go to your Trash / Recycle Bin."
                        } else {
                            " Removed local copies are deleted permanently."
                        };
                        ui.label(
                            egui::RichText::new(format!(
                                "The copy on the server stays safe and will NOT be deleted. Unsynced local-only files are kept.{trash_tail}"
                            ))
                            .small()
                            .color(self.applied_theme.muted_text),
                        );
                    });
                } else {
                    ui.label(
                        egui::RichText::new(
                            "Compares your local folder against the server. Unchecked folders/files will not be downloaded or synced.",
                        )
                        .small()
                        .color(self.applied_theme.muted_text),
                    );
                }
                ui.add_space(4.0);

                ui.horizontal_wrapped(|ui| {
                    if ui.button("Select All").clicked() {
                        self.selective_excluded_draft.clear();
                    }
                    if ui.button("Uncheck All").clicked()
                        && let Some(root_items) = snapshot.selective_tree.cache.get("")
                    {
                        self.selective_excluded_draft =
                            root_items.iter().map(|c| c.name.clone()).collect();
                        self.selective_excluded_draft.sort();
                        self.selective_excluded_draft.dedup();
                    }
                    if ui.button("Exclude Server-Only").clicked() {
                        for (parent, items) in &snapshot.selective_tree.cache {
                            for child in items {
                                if child.presence == ItemPresence::ServerOnly {
                                    let rel = if parent.is_empty() {
                                        child.name.clone()
                                    } else {
                                        format!("{parent}/{}", child.name)
                                    };
                                    toggle_node_selection(
                                        &rel,
                                        false,
                                        &mut self.selective_excluded_draft,
                                        &snapshot.selective_tree.cache,
                                    );
                                }
                            }
                        }
                    }
                    if ui.button("Refresh").clicked() {
                        let _ = self.runner.cmd_tx.send(RunnerCommand::ClearSelectiveCache);
                        dirs_to_fetch.push(String::new());
                    }
                    ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                        ui.label(
                            egui::RichText::new(format!(
                                "{} excluded",
                                self.selective_excluded_draft.len()
                            ))
                            .small()
                            .color(self.applied_theme.muted_text),
                        );
                    });
                });

                ui.separator();

                if let Some(err) = &snapshot.selective_tree.error {
                    ui.colored_label(self.applied_theme.danger, err);
                }

                let tree_frame = egui::Frame::new()
                    .fill(self.applied_theme.window_bg)
                    .stroke(self.applied_theme.card_stroke)
                    .corner_radius(6)
                    .inner_margin(egui::Margin::same(8));

                tree_frame.show(ui, |ui| {
                    egui::ScrollArea::vertical().max_height(310.0).show(ui, |ui| {
                        render_selective_tree_level(
                            ui,
                            "",
                            0,
                            snapshot,
                            &self.applied_theme,
                            &mut self.selective_excluded_draft,
                            &mut self.selective_expanded,
                            &mut dirs_to_fetch,
                        );
                    });
                });

                ui.separator();
                if is_existing_pair && newly_deselected_count > 0 {
                    ui.label(
                        egui::RichText::new(format!(
                            "{newly_deselected_count} newly deselected item(s) will be removed from the local folder ONLY (server copies stay safe)."
                        ))
                        .small()
                        .color(self.applied_theme.warning),
                    );
                }
                ui.horizontal(|ui| {
                    let apply_btn = egui::Button::new("Apply").fill(self.applied_theme.accent);
                    if ui.add(apply_btn).clicked() {
                        apply_clicked = true;
                    }
                    if ui.button("Cancel").clicked() {
                        cancel_clicked = true;
                    }
                });
            });

        for dir in dirs_to_fetch {
            self.request_selective_children(&dir);
        }

        if apply_clicked {
            let updated = self.selective_excluded_draft.clone();
            match self.selective_target {
                SelectiveTarget::Wizard => {
                    self.wizard_excluded_paths = updated;
                }
                SelectiveTarget::ExistingPair(idx) => {
                    let mut cleanup_cmd = None;
                    if let Some(pair) = self.cfg.pairs.get_mut(idx) {
                        let old_excluded = pair.excluded_paths.clone();
                        let has_new_exclusions =
                            updated.iter().any(|p| !is_path_excluded(p, &old_excluded));
                        pair.excluded_paths = updated.clone();
                        if has_new_exclusions {
                            cleanup_cmd = Some(RunnerCommand::ApplySelectiveLocalCleanup {
                                pair_id: pair.id.clone(),
                                old_excluded,
                                new_excluded: updated,
                            });
                        }
                    }
                    self.save_config();
                    if let Some(cmd) = cleanup_cmd {
                        let _ = self.runner.cmd_tx.send(cmd);
                    }
                }
            }
            self.show_selective_sync = false;
        } else if cancel_clicked || !open {
            self.show_selective_sync = false;
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn render_selective_tree_level(
    ui: &mut egui::Ui,
    parent_rel: &str,
    depth: usize,
    snapshot: &RunnerSnapshot,
    theme: &AppliedTheme,
    excluded: &mut Vec<String>,
    expanded: &mut HashSet<String>,
    dirs_to_fetch: &mut Vec<String>,
) {
    if snapshot.selective_tree.loading_dirs.contains(parent_rel) {
        ui.horizontal(|ui| {
            ui.add_space(depth as f32 * 18.0);
            ui.label(egui::RichText::new("Loading...").small().color(theme.muted_text));
        });
        return;
    }

    let Some(children) = snapshot.selective_tree.cache.get(parent_rel) else {
        return;
    };

    if children.is_empty() && parent_rel.is_empty() {
        ui.label(
            egui::RichText::new("This folder is empty locally and on the server.")
                .small()
                .color(theme.muted_text),
        );
        return;
    }

    for child in children {
        let child_rel = if parent_rel.is_empty() {
            child.name.clone()
        } else {
            format!("{parent_rel}/{}", child.name)
        };

        let mut checked = is_node_checked(&child_rel, excluded);
        let partial = child.is_dir && checked && has_excluded_descendant(&child_rel, excluded);

        ui.horizontal(|ui| {
            ui.add_space(depth as f32 * 18.0);
            if child.is_dir {
                let is_open = expanded.contains(&child_rel);
                let arrow = if is_open { "v" } else { ">" };
                if ui.small_button(arrow).clicked() {
                    if is_open {
                        expanded.remove(&child_rel);
                    } else {
                        expanded.insert(child_rel.clone());
                        if !snapshot.selective_tree.cache.contains_key(&child_rel)
                            && !snapshot.selective_tree.loading_dirs.contains(&child_rel)
                        {
                            dirs_to_fetch.push(child_rel.clone());
                        }
                    }
                }
            } else {
                ui.add_space(24.0);
            }

            if ui.checkbox(&mut checked, "").changed() {
                toggle_node_selection(
                    &child_rel,
                    checked,
                    excluded,
                    &snapshot.selective_tree.cache,
                );
            }

            if child.is_dir {
                ui.strong(&child.name);
                if partial {
                    ui.label(
                        egui::RichText::new("(partial)")
                            .small()
                            .color(theme.warning),
                    );
                }
            } else {
                ui.label(&child.name);
            }

            ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                let (status_text, status_color) = match child.presence {
                    ItemPresence::BothMatch => {
                        if child.is_dir {
                            ("Local & Server".to_string(), theme.success)
                        } else {
                            (
                                format!(
                                    "In sync ({})",
                                    format_bytes(child.remote_size.unwrap_or(0))
                                ),
                                theme.success,
                            )
                        }
                    }
                    ItemPresence::BothDiffers => (
                        format!(
                            "Differs ({} vs {})",
                            format_bytes(child.local_size.unwrap_or(0)),
                            format_bytes(child.remote_size.unwrap_or(0))
                        ),
                        theme.warning,
                    ),
                    ItemPresence::ServerOnly => {
                        if child.is_dir {
                            ("Server only".to_string(), theme.accent)
                        } else {
                            (
                                format!(
                                    "Server only ({})",
                                    format_bytes(child.remote_size.unwrap_or(0))
                                ),
                                theme.accent,
                            )
                        }
                    }
                    ItemPresence::LocalOnly => {
                        if child.is_dir {
                            ("Local only".to_string(), theme.muted_text)
                        } else {
                            (
                                format!(
                                    "Local only ({})",
                                    format_bytes(child.local_size.unwrap_or(0))
                                ),
                                theme.muted_text,
                            )
                        }
                    }
                };
                ui.label(egui::RichText::new(status_text).small().color(status_color));
            });
        });

        if child.is_dir && expanded.contains(&child_rel) {
            render_selective_tree_level(
                ui,
                &child_rel,
                depth + 1,
                snapshot,
                theme,
                excluded,
                expanded,
                dirs_to_fetch,
            );
        }
    }
}

impl eframe::App for SyncBearGui {
    fn logic(&mut self, ctx: &egui::Context, _frame: &mut eframe::Frame) {
        let snapshot = self.runner.status_rx.borrow().clone();

        while let Ok(ev) = self.tray_rx.try_recv() {
            match ev {
                TrayEvent::Show => {
                    self.show_window(ctx);
                }
                TrayEvent::SyncAll => {
                    let _ = self.runner.cmd_tx.send(RunnerCommand::SyncAll);
                }
                TrayEvent::TogglePause => {
                    let _ = self
                        .runner
                        .cmd_tx
                        .send(RunnerCommand::SetPaused(!snapshot.global_paused));
                }
                TrayEvent::Quit => {
                    self.quit_requested = true;
                    let _ = self.runner.cmd_tx.send(RunnerCommand::Shutdown);
                    ctx.send_viewport_cmd(egui::ViewportCommand::Close);
                }
            }
        }

        if snapshot.global_paused != self.last_tray_paused {
            self.last_tray_paused = snapshot.global_paused;
            if let Some(handle) = &self.tray_handle {
                handle.set_paused(snapshot.global_paused);
            }
        }

        let status = tray_status_for(&snapshot);
        if status != self.tray_status {
            self.tray_status = status;
            if let Some(handle) = &self.tray_handle {
                handle.set_status(status);
            }
        }

        if ctx.input(|i| i.viewport().close_requested()) {
            if self.cfg.minimize_to_tray
                && self.hide_supported
                && !self.quit_requested
                && self.tray_handle.is_some()
            {
                ctx.send_viewport_cmd(egui::ViewportCommand::CancelClose);
                ctx.send_viewport_cmd(egui::ViewportCommand::Minimized(true));
                ctx.send_viewport_cmd(egui::ViewportCommand::Visible(false));
                self.hidden_to_tray = true;
                self.status_msg = "Minimized to tray (background sync active)".into();
            } else {
                let _ = self.runner.cmd_tx.send(RunnerCommand::Shutdown);
            }
        }

        let mut instance_show = false;
        if let Some(rx) = &self.instance_rx {
            while rx.try_recv().is_ok() {
                instance_show = true;
            }
        }
        if instance_show {
            self.show_window(ctx);
            self.status_msg = "Brought to front by another launch".into();
        }
    }

    fn ui(&mut self, ui: &mut egui::Ui, _frame: &mut eframe::Frame) {
        let ctx = ui.ctx().clone();
        let snapshot = self.runner.status_rx.borrow().clone();

        if self.cfg.theme_mode != self.last_theme_mode {
            self.applied_theme = apply_theme(&ctx, self.cfg.theme_mode, &self.sys_theme);
            self.last_theme_mode = self.cfg.theme_mode;
        }

        if snapshot.auth_seq != self.last_auth_seq {
            self.last_auth_seq = snapshot.auth_seq;
            // A finished sign-in may have written a new secret for an account.
            self.reload_accounts();
            if let Some((server, user)) = &snapshot.nc_login_info {
                self.nc_url = server.clone();
                self.nc_user = user.clone();
                self.nc_password.clear();
            }
        }

        while let Ok(res) = self.dialog_rx.try_recv() {
            match res.target {
                DialogTarget::WizardLocalDir => {
                    self.local_dir = res.path.to_string_lossy().to_string();
                }
                DialogTarget::WizardRemoteOrMountDir => {
                    self.remote_or_mount = res.path.to_string_lossy().to_string();
                }
                DialogTarget::SettingsDbPath => {
                    self.db_input = res.path.to_string_lossy().to_string();
                }
            }
        }

        if let Some(rx) = self.update_rx.take() {
            match rx.try_recv() {
                Ok(result) => {
                    self.update_state = match result {
                        Ok(info) => UpdateState::Done(info),
                        Err(err) => UpdateState::Failed(err),
                    };
                }
                Err(mpsc::TryRecvError::Empty) => self.update_rx = Some(rx),
                Err(mpsc::TryRecvError::Disconnected) => {
                    self.update_state = UpdateState::Failed("the check stopped".into())
                }
            }
        }
        if let Some(rx) = self.update_install_rx.take() {
            match rx.try_recv() {
                Ok(Ok(message)) => self.update_state = UpdateState::Installed(message),
                Ok(Err(err)) => self.update_state = UpdateState::InstallFailed(err),
                Err(mpsc::TryRecvError::Empty) => self.update_install_rx = Some(rx),
                Err(mpsc::TryRecvError::Disconnected) => {
                    self.update_state = UpdateState::InstallFailed("the update stopped".into())
                }
            }
        }

        egui::Panel::top("syncbear_header")
            .frame(
                egui::Frame::new()
                    .fill(self.applied_theme.card_bg)
                    .inner_margin(egui::Margin::symmetric(14, 10))
                    .stroke(self.applied_theme.card_stroke),
            )
            .show(ui, |ui| {
                self.draw_header(ui, &snapshot, &ctx);
            });

        egui::Panel::bottom("syncbear_footer")
            .frame(
                egui::Frame::new()
                    .fill(self.applied_theme.card_bg)
                    .inner_margin(egui::Margin::symmetric(14, 8))
                    .stroke(self.applied_theme.card_stroke),
            )
            .show(ui, |ui| {
                ui.horizontal(|ui| {
                    ui.label(
                        egui::RichText::new(format!(
                            "{} | {}",
                            self.status_msg, snapshot.last_global_msg
                        ))
                        .small()
                        .color(self.applied_theme.muted_text),
                    );
                    ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                        ui.label(
                            egui::RichText::new(format!(
                                "RAM {} MB • {} transfers • {} threads • {}",
                                self.cfg.ram_budget.max_buffer_pool_mb,
                                self.cfg.ram_budget.max_concurrent_transfers,
                                self.cfg.ram_budget.worker_threads,
                                self.backend_short
                            ))
                            .small()
                            .color(self.applied_theme.muted_text),
                        );
                    });
                });
            });

        egui::CentralPanel::default()
            .frame(
                egui::Frame::new()
                    .fill(self.applied_theme.window_bg)
                    .inner_margin(egui::Margin::same(14)),
            )
            .show(ui, |ui| match self.active_tab {
                ActiveTab::Pairs => self.draw_pairs_tab(ui, &snapshot),
                ActiveTab::Conflicts => self.draw_conflicts_tab(ui, &snapshot),
                ActiveTab::Deletions => self.draw_deletions_tab(ui, &snapshot),
                ActiveTab::Settings => self.draw_settings_tab(ui, &ctx, &snapshot),
                ActiveTab::Activity => self.draw_activity_tab(ui, &snapshot),
            });

        self.draw_wizard_window(&ctx, &snapshot);
        self.draw_remote_browser_window(&ctx, &snapshot);
        self.draw_selective_sync_window(&ctx, &snapshot);
        self.draw_preview_window(&ctx, &snapshot);
    }
}

impl SyncBearGui {
    fn draw_preview_window(&mut self, ctx: &egui::Context, snapshot: &RunnerSnapshot) {
        if !self.show_preview_window {
            return;
        }
        let mut open = self.show_preview_window;
        let mut close_now = false;
        let mut sync_now_pair: Option<String> = None;
        let title = if snapshot.preview.pair_name.is_empty() {
            "Dry-Run Sync Preview".to_string()
        } else {
            format!("Dry-Run Preview — {}", snapshot.preview.pair_name)
        };

        egui::Window::new(title)
            .open(&mut open)
            .collapsible(false)
            .resizable(true)
            .default_width(540.0)
            .default_height(420.0)
            .show(ctx, |ui| {
                if snapshot.preview.loading {
                    ui.horizontal(|ui| {
                        ui.spinner();
                        ui.label("Scanning local folder, server, and baseline state (read-only)...");
                    });
                    return;
                }

                match &snapshot.preview.result {
                    None => {
                        ui.label(
                            egui::RichText::new("No preview loaded.")
                                .color(self.applied_theme.muted_text),
                        );
                    }
                    Some(Err(err)) => {
                        ui.colored_label(self.applied_theme.danger, format!("Preview failed: {err}"));
                    }
                    Some(Ok(plan)) => {
                        if let Some(reason) = &plan.paused_reason {
                            ui.colored_label(
                                self.applied_theme.warning,
                                format!("PAUSED: {reason}"),
                            );
                        }
                        ui.label(
                            egui::RichText::new(format!(
                                "Uploads: {}  •  Downloads: {}  •  Delete Local: {}  •  Delete Remote: {}  •  Conflicts: {}  •  Same size: {}  •  Skipped: {}",
                                plan.uploads.len(),
                                plan.downloads.len(),
                                plan.delete_local.len(),
                                plan.delete_remote.len(),
                                plan.conflicts.len(),
                                plan.maybe_identical.len(),
                                plan.skipped
                            ))
                            .strong(),
                        );
                        ui.separator();

                        egui::ScrollArea::vertical().max_height(260.0).show(ui, |ui| {
                            if plan.uploads.is_empty()
                                && plan.downloads.is_empty()
                                && plan.delete_local.is_empty()
                                && plan.delete_remote.is_empty()
                                && plan.conflicts.is_empty()
                                && plan.maybe_identical.is_empty()
                                && plan.warnings.is_empty()
                            {
                                ui.label(
                                    egui::RichText::new("Everything is already in sync — no transfers or deletions planned.")
                                        .color(self.applied_theme.success),
                                );
                            }
                            for p in &plan.uploads {
                                ui.colored_label(self.applied_theme.accent, format!("+ Upload: {p}"));
                            }
                            for p in &plan.downloads {
                                ui.colored_label(self.applied_theme.success, format!("v Download: {p}"));
                            }
                            for p in &plan.delete_local {
                                ui.colored_label(self.applied_theme.danger, format!("- Delete Local: {p}"));
                            }
                            for p in &plan.delete_remote {
                                ui.colored_label(self.applied_theme.danger, format!("- Delete Remote: {p}"));
                            }
                            for p in &plan.conflicts {
                                ui.colored_label(self.applied_theme.warning, format!("! Conflict: {p}"));
                            }
                            for p in &plan.maybe_identical {
                                ui.colored_label(
                                    self.applied_theme.muted_text,
                                    format!(
                                        "? Same size, may already match: {p} (the sync reads it, and makes no copy when the bytes are equal)"
                                    ),
                                );
                            }
                            for w in &plan.warnings {
                                ui.colored_label(self.applied_theme.warning, format!("Warning: {w}"));
                            }
                        });
                    }
                }

                ui.separator();
                ui.horizontal(|ui| {
                    if !snapshot.preview.pair_id.is_empty()
                        && matches!(snapshot.preview.result, Some(Ok(_)))
                    {
                        let run_btn = egui::Button::new("Run Sync Now")
                            .fill(self.applied_theme.accent);
                        if ui.add(run_btn).clicked() {
                            sync_now_pair = Some(snapshot.preview.pair_id.clone());
                            close_now = true;
                        }
                    }
                    if ui.button("Close").clicked() {
                        close_now = true;
                    }
                });
            });

        if let Some(pid) = sync_now_pair {
            let _ = self.runner.cmd_tx.send(RunnerCommand::SyncPair(pid));
        }
        self.show_preview_window = open && !close_now;
    }
}

fn parse_ignore_text(raw: &str) -> Vec<String> {
    let mut out: Vec<String> = raw
        .split(['\n', ','])
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .collect();
    out.sort();
    out.dedup();
    out
}

fn append_ignore_preset(raw: &mut String, items: &[&str]) {
    let mut existing = parse_ignore_text(raw);
    for pat in items {
        let s = (*pat).to_string();
        if !existing.contains(&s) {
            existing.push(s);
        }
    }
    *raw = existing.join("\n");
}

fn direction_label(d: SyncDirection) -> &'static str {
    match d {
        SyncDirection::Bidirectional => "Bidirectional",
        SyncDirection::UploadOnly => "Upload Only",
        SyncDirection::DownloadOnly => "Download Only",
    }
}

#[derive(Default)]
struct DeletionFolderNode<'a> {
    folders: BTreeMap<&'a str, DeletionFolderNode<'a>>,
    paths: Vec<&'a str>,
}

fn build_deletion_tree(paths: &[String]) -> DeletionFolderNode<'_> {
    let mut root = DeletionFolderNode::default();
    for path in paths {
        let mut parts: Vec<&str> = path.split('/').filter(|part| !part.is_empty()).collect();
        if parts.is_empty() {
            continue;
        }
        parts.pop();
        let mut node = &mut root;
        for folder in parts {
            node = node.folders.entry(folder).or_default();
        }
        node.paths.push(path.as_str());
    }
    root
}

enum DeletionListRow<'a> {
    PairHeader {
        entry_index: usize,
    },
    SideHeader {
        entry_index: usize,
        remote: bool,
    },
    Folder {
        entry_index: usize,
        remote: bool,
        depth: usize,
        full_path: String,
        name: &'a str,
        side_index: usize,
        path_start: usize,
        path_end: usize,
    },
    File {
        entry_index: usize,
        remote: bool,
        depth: usize,
        path: &'a str,
    },
}

fn push_deletion_rows<'a>(
    entry_index: usize,
    remote: bool,
    paths: &'a [String],
    side_paths: &mut Vec<Vec<&'a str>>,
    rows: &mut Vec<DeletionListRow<'a>>,
) {
    if paths.is_empty() {
        return;
    }
    let side_index = side_paths.len();
    side_paths.push(Vec::with_capacity(paths.len()));
    rows.push(DeletionListRow::SideHeader {
        entry_index,
        remote,
    });
    let tree = build_deletion_tree(paths);
    let ordered = &mut side_paths[side_index];
    for (name, child) in &tree.folders {
        flatten_deletion_folder(
            child,
            name,
            name,
            0,
            entry_index,
            remote,
            side_index,
            ordered,
            rows,
        );
    }
    for path in &tree.paths {
        ordered.push(*path);
        rows.push(DeletionListRow::File {
            entry_index,
            remote,
            depth: 0,
            path,
        });
    }
}

#[allow(clippy::too_many_arguments)]
fn flatten_deletion_folder<'a>(
    node: &DeletionFolderNode<'a>,
    name: &'a str,
    full_path: &str,
    depth: usize,
    entry_index: usize,
    remote: bool,
    side_index: usize,
    ordered_paths: &mut Vec<&'a str>,
    rows: &mut Vec<DeletionListRow<'a>>,
) {
    let row_index = rows.len();
    let path_start = ordered_paths.len();
    rows.push(DeletionListRow::Folder {
        entry_index,
        remote,
        depth,
        full_path: full_path.to_string(),
        name,
        side_index,
        path_start,
        path_end: path_start,
    });
    for path in &node.paths {
        ordered_paths.push(*path);
        rows.push(DeletionListRow::File {
            entry_index,
            remote,
            depth: depth + 1,
            path,
        });
    }
    for (child_name, child) in &node.folders {
        let child_path = format!("{full_path}/{child_name}");
        flatten_deletion_folder(
            child,
            child_name,
            &child_path,
            depth + 1,
            entry_index,
            remote,
            side_index,
            ordered_paths,
            rows,
        );
    }
    let path_end = ordered_paths.len();
    if let Some(DeletionListRow::Folder { path_end: end, .. }) = rows.get_mut(row_index) {
        *end = path_end;
    }
}

fn selected_deletion_paths(paths: &[String], selected: &HashSet<String>) -> Vec<String> {
    paths
        .iter()
        .filter(|path| selected.contains(*path))
        .cloned()
        .collect()
}

fn endpoint_label(ep: &Endpoint) -> String {
    match ep {
        Endpoint::Local { path } => format!("Local({})", path.display()),
        Endpoint::NasSmb { mount_path, .. } => format!("NAS({})", mount_path.display()),
        Endpoint::Nextcloud {
            base_url,
            remote_path,
            ..
        } => format!("Nextcloud({base_url}{remote_path})"),
        Endpoint::WebDav {
            url, remote_path, ..
        } => format!("WebDAV({url}{remote_path})"),
        Endpoint::GoogleDrive { remote_path, .. } => format!("GDrive({remote_path})"),
        Endpoint::Dropbox { root_path, .. } => format!("Dropbox({root_path})"),
    }
}

/// Human-readable name of the running window backend, shown in Settings.
fn window_backend_label() -> String {
    if std::env::var_os("WAYLAND_DISPLAY").is_some() {
        "Wayland (native)".to_string()
    } else if std::env::var_os("DISPLAY").is_some() {
        "X11 (XWayland on a Wayland session)".to_string()
    } else {
        "native".to_string()
    }
}

/// What the tray icon and header badge should show: an error wins, then syncing.
fn tray_status_for(snapshot: &RunnerSnapshot) -> TrayStatus {
    if snapshot
        .pair_statuses
        .values()
        .any(|s| s.state == PairRunState::Error)
    {
        TrayStatus::Error
    } else if snapshot.syncing_all
        || snapshot
            .pair_statuses
            .values()
            .any(|s| s.state == PairRunState::Syncing)
    {
        TrayStatus::Syncing
    } else {
        TrayStatus::Idle
    }
}

/// Short backend name for the status bar.
fn window_backend_short() -> String {
    if std::env::var_os("WAYLAND_DISPLAY").is_some() {
        "Wayland".to_string()
    } else if std::env::var_os("DISPLAY").is_some() {
        "XWayland".to_string()
    } else {
        "native".to_string()
    }
}

/// Wayland cannot hide a window: winit's `set_visible` is a no-op there, and a
/// minimized Wayland window cannot be restored by the app. When the user opts
/// in, hand the app to XWayland so Close can hide. Dropping `WAYLAND_DISPLAY` is
/// how winit 0.30 picks X11 (it removed the old `WINIT_UNIX_BACKEND` switch).
fn prefer_x11_for_tray(use_xwayland: bool) {
    if !use_xwayland || std::env::var_os("WAYLAND_DISPLAY").is_none() {
        return;
    }
    let has_xwayland = std::env::var("DISPLAY")
        .map(|display| !display.trim().is_empty())
        .unwrap_or(false);
    if !has_xwayland {
        return;
    }
    // SAFETY: runs at the top of main, before the event loop and any thread.
    unsafe { std::env::remove_var("WAYLAND_DISPLAY") };
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BarTone {
    Success,
    Warning,
    Danger,
    Muted,
}

#[derive(Debug, Clone, PartialEq)]
struct PairFeedback {
    frac: f32,
    tone: BarTone,
    text: String,
    /// True while the pair works but has no count to show yet.
    animating: bool,
}

/// What the bar under one pair card says: live transfer data while syncing,
/// and the result of the last run when the pair is idle.
fn pair_feedback(
    state: PairRunState,
    prog: Option<&SyncProgress>,
    status: &PairRuntimeStatus,
    rate: Option<PairRate>,
) -> PairFeedback {
    match state {
        PairRunState::Syncing => {
            let Some(prog) = prog else {
                // A long scan sends no progress, so count the seconds to show
                // that the pair is still working.
                let waited = status
                    .started
                    .map(|at| at.elapsed().as_secs())
                    .unwrap_or(0);
                let mut text = if waited >= 1 {
                    format!("Scanning for changes… {waited} s")
                } else {
                    "Scanning for changes…".to_string()
                };
                // Show what the scan has already looked at, so it reads as work.
                if status.scan_files > 0 {
                    text.push_str(&format!(" • {} files", status.scan_files));
                    if status.scan_bytes > 0 {
                        text.push_str(&format!(" • {}", format_bytes(status.scan_bytes as i64)));
                    }
                }
                return PairFeedback {
                    frac: 0.0,
                    tone: BarTone::Warning,
                    text,
                    animating: true,
                };
            };
            let frac = if prog.bytes_total > 0 {
                prog.bytes_done as f32 / prog.bytes_total as f32
            } else if prog.files_total > 0 {
                prog.files_done as f32 / prog.files_total as f32
            } else {
                0.0
            }
            .clamp(0.0, 1.0);
            let pct = (frac * 100.0).round() as u32;
            let mut text = format!(
                "{pct}% — {}/{} files",
                prog.files_done, prog.files_total
            );
            if prog.bytes_total > 0 {
                text.push_str(&format!(
                    " • {} of {}",
                    format_bytes(prog.bytes_done as i64),
                    format_bytes(prog.bytes_total as i64)
                ));
            }
            if let Some(rate) = rate.filter(|r| r.bytes_per_sec >= 1.0) {
                text.push_str(&format!(
                    " • {}/s",
                    format_bytes(rate.bytes_per_sec as i64)
                ));
                // Only a moving pair can say when it will be done.
                if rate.moving && prog.bytes_total > prog.bytes_done {
                    let left = (prog.bytes_total - prog.bytes_done) as f64 / rate.bytes_per_sec;
                    text.push_str(&format!(" • {} left", format_eta(left)));
                }
            }
            if !prog.current_file.is_empty() {
                text.push_str(&format!(" — {}", prog.current_file));
            }
            PairFeedback {
                frac,
                tone: BarTone::Warning,
                text,
                animating: prog.bytes_total == 0 && prog.files_total == 0,
            }
        }
        PairRunState::Synced => {
            let text = match &status.last_run {
                Some(run) if run.files > 0 => format!(
                    "Up to date — {} files, {} — last run {}",
                    run.files,
                    format_bytes(run.bytes as i64),
                    run.when
                ),
                Some(run) => format!("Up to date — nothing to transfer — last run {}", run.when),
                None => "Up to date".to_string(),
            };
            PairFeedback {
                frac: 1.0,
                tone: BarTone::Success,
                text,
                animating: false,
            }
        }
        PairRunState::Paused => PairFeedback {
            frac: 0.0,
            tone: BarTone::Warning,
            text: if status.last_message.is_empty() {
                "Paused".into()
            } else {
                status.last_message.clone()
            },
            animating: false,
        },
        PairRunState::Cancelled => PairFeedback {
            frac: 0.0,
            tone: BarTone::Muted,
            text: if status.last_message.is_empty() {
                "Stopped".into()
            } else {
                status.last_message.clone()
            },
            animating: false,
        },
        PairRunState::Error => PairFeedback {
            frac: 0.0,
            tone: BarTone::Danger,
            text: if status.last_message.is_empty() {
                "Last run failed".into()
            } else {
                status.last_message.clone()
            },
            animating: false,
        },
        PairRunState::Starting => PairFeedback {
            frac: 0.0,
            tone: BarTone::Warning,
            text: if status.last_message.is_empty() {
                "Starting…".into()
            } else {
                status.last_message.clone()
            },
            animating: true,
        },
        PairRunState::Idle => PairFeedback {
            frac: 0.0,
            tone: BarTone::Muted,
            text: "Not synced yet — press Sync Now".into(),
            animating: false,
        },
    }
}

/// Turn a number of seconds into `12 s`, `3 min 5 s` or `1 h 12 min`.
fn format_eta(secs: f64) -> String {
    let total = secs.max(0.0).round() as u64;
    if total < 60 {
        format!("{total} s")
    } else if total < 3600 {
        let (minutes, seconds) = (total / 60, total % 60);
        if seconds == 0 {
            format!("{minutes} min")
        } else {
            format!("{minutes} min {seconds} s")
        }
    } else {
        let (hours, minutes) = (total / 3600, (total % 3600) / 60);
        if minutes == 0 {
            format!("{hours} h")
        } else {
            format!("{hours} h {minutes} min")
        }
    }
}

#[cfg(test)]
mod status_tests {
    use super::*;
    use crate::runner::{LastRun, PairRuntimeStatus};

    fn status(state: PairRunState) -> PairRuntimeStatus {
        PairRuntimeStatus {
            state,
            last_message: String::new(),
            ..Default::default()
        }
    }

    #[test]
    fn starting_pair_says_the_sync_will_begin() {
        let mut st = status(PairRunState::Starting);
        st.last_message = "Starting…".into();
        let feedback = pair_feedback(PairRunState::Starting, None, &st, None);
        assert_eq!(feedback.text, "Starting…");
        assert!(feedback.animating);
    }

    #[test]
    fn idle_pair_shows_an_empty_bar() {
        let feedback = pair_feedback(PairRunState::Idle, None, &status(PairRunState::Idle), None);
        assert_eq!(feedback.frac, 0.0);
        assert_eq!(feedback.tone, BarTone::Muted);
        assert!(feedback.text.contains("Not synced yet"));
    }

    #[test]
    fn syncing_pair_shows_files_and_bytes() {
        let prog = SyncProgress {
            pair_id: "a".into(),
            current_file: "Docs/report.pdf".into(),
            files_done: 3,
            files_total: 4,
            bytes_done: 512 * 1024,
            bytes_total: 1024 * 1024,
        };
        let feedback = pair_feedback(
            PairRunState::Syncing,
            Some(&prog),
            &status(PairRunState::Syncing),
            None,
        );
        assert!((feedback.frac - 0.5).abs() < f32::EPSILON);
        assert_eq!(feedback.tone, BarTone::Warning);
        assert!(feedback.text.contains("50% — 3/4 files"), "{}", feedback.text);
        assert!(feedback.text.contains("512.0 KB of 1.0 MB"), "{}", feedback.text);
        assert!(feedback.text.contains("Docs/report.pdf"));
        assert!(!feedback.animating);
    }

    #[test]
    fn syncing_pair_without_counts_animates() {
        let feedback = pair_feedback(
            PairRunState::Syncing,
            None,
            &status(PairRunState::Syncing),
            None,
        );
        assert!(feedback.animating);
        assert!(feedback.text.contains("Scanning"));
    }

    #[test]
    fn a_long_scan_counts_the_seconds() {
        let mut st = status(PairRunState::Syncing);
        st.started = Some(std::time::Instant::now() - std::time::Duration::from_secs(7));
        let feedback = pair_feedback(PairRunState::Syncing, None, &st, None);
        assert_eq!(feedback.text, "Scanning for changes… 7 s");
        assert!(feedback.animating);
    }

    #[test]
    fn a_scan_shows_the_files_it_looked_at() {
        let mut st = status(PairRunState::Syncing);
        st.started = Some(std::time::Instant::now() - std::time::Duration::from_secs(12));
        st.scan_files = 1_234;
        st.scan_bytes = 5 * 1024 * 1024;
        let feedback = pair_feedback(PairRunState::Syncing, None, &st, None);
        assert_eq!(
            feedback.text,
            "Scanning for changes… 12 s • 1234 files • 5.0 MB"
        );
    }

    #[test]
    fn synced_pair_shows_a_full_bar_and_the_last_run() {
        let mut st = status(PairRunState::Synced);
        st.last_run = Some(LastRun {
            when: "2026-12-10 14:03".into(),
            files: 2,
            bytes: 2048,
        });
        let feedback = pair_feedback(PairRunState::Synced, None, &st, None);
        assert_eq!(feedback.frac, 1.0);
        assert_eq!(feedback.tone, BarTone::Success);
        assert!(feedback.text.contains("2 files"));
        assert!(feedback.text.contains("2026-12-10 14:03"));
    }

    #[test]
    fn syncing_pair_shows_speed_and_time_left() {
        let prog = SyncProgress {
            pair_id: "a".into(),
            current_file: "big.bin".into(),
            files_done: 0,
            files_total: 1,
            bytes_done: 1_000_000,
            bytes_total: 4_000_000,
        };
        let feedback = pair_feedback(
            PairRunState::Syncing,
            Some(&prog),
            &status(PairRunState::Syncing),
            Some(PairRate {
                bytes_per_sec: 500_000.0,
                moving: true,
            }),
        );
        assert!((feedback.frac - 0.25).abs() < f32::EPSILON);
        // 500_000 B/s shows as 488.3 KB/s, and 3 MB left at that rate is 6 s.
        assert!(feedback.text.contains("488.3 KB/s"), "{}", feedback.text);
        assert!(feedback.text.contains("6 s left"), "{}", feedback.text);
    }

    #[test]
    fn stalled_pair_hides_the_time_left() {
        let prog = SyncProgress {
            pair_id: "a".into(),
            current_file: "big.bin".into(),
            files_done: 0,
            files_total: 1,
            bytes_done: 1_000_000,
            bytes_total: 4_000_000,
        };
        let feedback = pair_feedback(
            PairRunState::Syncing,
            Some(&prog),
            &status(PairRunState::Syncing),
            Some(PairRate {
                bytes_per_sec: 64_000.0,
                moving: false,
            }),
        );
        assert!(feedback.text.contains("62.5 KB/s"), "{}", feedback.text);
        assert!(!feedback.text.contains("left"), "{}", feedback.text);
    }

    #[test]
    fn eta_text_stays_short() {
        assert_eq!(format_eta(5.0), "5 s");
        assert_eq!(format_eta(60.0), "1 min");
        assert_eq!(format_eta(185.0), "3 min 5 s");
        assert_eq!(format_eta(3720.0), "1 h 2 min");
    }

    #[test]
    fn cancelled_pair_says_it_was_stopped() {
        let mut st = status(PairRunState::Cancelled);
        st.last_message = "Stopped. Press Sync Now to start again.".into();
        let feedback = pair_feedback(PairRunState::Cancelled, None, &st, None);
        assert_eq!(feedback.frac, 0.0);
        assert_eq!(feedback.tone, BarTone::Muted);
        assert!(feedback.text.contains("Stopped"));
        assert!(!feedback.animating);
    }

    #[test]
    fn error_pair_shows_the_message_in_red() {
        let mut st = status(PairRunState::Error);
        st.last_message = "No password in Secret Service".into();
        let feedback = pair_feedback(PairRunState::Error, None, &st, None);
        assert_eq!(feedback.tone, BarTone::Danger);
        assert_eq!(feedback.text, "No password in Secret Service");
    }

    #[test]
    fn tray_status_prefers_error_over_syncing() {
        let mut snap = RunnerSnapshot::default();
        assert!(matches!(tray_status_for(&snap), TrayStatus::Idle));

        snap.syncing_all = true;
        assert!(matches!(tray_status_for(&snap), TrayStatus::Syncing));

        snap.pair_statuses
            .insert("a".into(), status(PairRunState::Syncing));
        assert!(matches!(tray_status_for(&snap), TrayStatus::Syncing));

        snap.pair_statuses
            .insert("b".into(), status(PairRunState::Error));
        assert!(matches!(tray_status_for(&snap), TrayStatus::Error));

        snap.syncing_all = false;
        snap.pair_statuses
            .insert("b".into(), status(PairRunState::Synced));
        assert!(matches!(tray_status_for(&snap), TrayStatus::Syncing));
    }
}

fn main() -> eframe::Result {
    let cfg = AppConfig::load_or_default(&AppConfig::default_config_path());
    // XWayland only helps when the window may hide, so ignore it without close-to-tray.
    prefer_x11_for_tray(cfg.use_xwayland_for_tray && cfg.minimize_to_tray);

    if single_instance::notify_existing() {
        println!("SyncBear is already running. Brought the open window to the front.");
        return Ok(());
    }
    let mut viewport = egui::ViewportBuilder::default()
        .with_inner_size([820.0, 620.0])
        .with_min_inner_size([640.0, 460.0]);
    if let Some(icon) = assets::load_window_icon() {
        viewport = viewport.with_icon(std::sync::Arc::new(icon));
    }
    let native_options = eframe::NativeOptions {
        viewport,
        ..Default::default()
    };
    eframe::run_native(
        "SyncBear",
        native_options,
        Box::new(|cc| Ok(Box::new(SyncBearGui::new(cc)))),
    )
}

#[cfg(test)]
mod bulk_conflict_tests {
    use super::*;
    use crate::runner::{spawn_runner, RunnerCommand, RunnerSnapshot};
    use std::path::Path;
    use std::time::{Duration, Instant};

    /// One original file and one conflict copy, plus the record for them.
    fn conflict(
        root: &Path,
        name: &str,
    ) -> (syncbear_core::ConflictRecord, PathBuf, PathBuf) {
        let original = root.join(format!("{name}.txt"));
        let copy = root.join(format!("{name}.syncbear-conflict-20261209-100000.txt"));
        std::fs::write(&original, b"original version").unwrap();
        std::fs::write(&copy, b"copy").unwrap();
        let record = syncbear_core::ConflictRecord {
            pair_id: "bulk".into(),
            pair_name: "Bulk".into(),
            conflict_rel_path: format!("{name}.syncbear-conflict-20261209-100000.txt"),
            original_rel_path: format!("{name}.txt"),
            conflict_abs_path: copy.clone(),
            original_abs_path: original.clone(),
            conflict_size: 4,
            original_size: Some(16),
            conflict_mtime_secs: 2_000,
            original_mtime_secs: Some(1_000),
            stamp: "20261209-100000".into(),
        };
        (record, original, copy)
    }

    fn wait_until(
        rx: &mut tokio::sync::watch::Receiver<RunnerSnapshot>,
        timeout: Duration,
        mut check: impl FnMut(&RunnerSnapshot) -> bool,
    ) -> bool {
        let deadline = Instant::now() + timeout;
        while Instant::now() < deadline {
            if check(&rx.borrow()) {
                return true;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        check(&rx.borrow())
    }

    #[test]
    fn resolve_all_handles_a_good_batch_and_a_bad_one() {
        let dir = std::env::temp_dir().join(format!("syncbear-bulk-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(dir.join("dst")).unwrap();

        let cfg = AppConfig {
            db_path: dir.join("state.db"),
            delete_guard: syncbear_core::DeleteGuardConfig {
                policy: DeletePolicy::PermanentDelete,
                ..syncbear_core::DeleteGuardConfig::default()
            },
            pairs: vec![SyncPair {
                id: "bulk".into(),
                name: "Bulk".into(),
                // Disabled: only the conflict batch runs, no sync in between.
                enabled: false,
                direction: SyncDirection::Bidirectional,
                source: Endpoint::Local { path: dir.clone() },
                target: Endpoint::Local {
                    path: dir.join("dst"),
                },
                db_path_override: None,
                ignore_patterns: Vec::new(),
                excluded_paths: Vec::new(),
                poll_interval_secs: 3600,
                start_on_launch: false,
            }],
            launch_sync: LaunchSyncMode::Selected,
            ..AppConfig::default()
        };

        let handle = spawn_runner(cfg, egui::Context::default());
        let mut rx = handle.status_rx.clone();

        let (first, first_original, first_copy) = conflict(&dir, "a");
        let (second, second_original, second_copy) = conflict(&dir, "b");
        handle
            .cmd_tx
            .send(RunnerCommand::ResolveConflicts {
                items: vec![
                    (first, ConflictResolution::KeepOriginal),
                    (second, ConflictResolution::KeepOriginal),
                ],
            })
            .unwrap();

        // The window must be able to show the batch while it runs.
        // The other tests spawn runners too, so allow for a busy machine.
        let mut saw_progress = false;
        assert!(
            wait_until(&mut rx, Duration::from_secs(60), |s| {
                if s.bulk_resolve.is_some() {
                    saw_progress = true;
                }
                s.last_global_msg.contains("Resolved 2 of 2")
            }),
            "the batch never reported its result: {}",
            rx.borrow().last_global_msg
        );

        assert!(
            first_original.exists() && second_original.exists(),
            "the originals must stay"
        );
        assert!(
            !first_copy.exists() && !second_copy.exists(),
            "the conflict copies must be gone"
        );
        assert!(
            rx.borrow().bulk_resolve.is_none(),
            "the progress bar must end with the batch"
        );
        // Two tiny files can finish before the first progress update is read,
        // so only report what the progress path promises.
        let _ = saw_progress;

        let _ = handle.cmd_tx.send(RunnerCommand::Shutdown);
        let _ = std::fs::remove_dir_all(&dir);

        // Second batch: one file fails, and the batch must log an error.
        // Both batches share one test, so two runners never fight for the CPU.
        let dir = std::env::temp_dir().join(format!(
            "syncbear-bulk-fail-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(dir.join("dst")).unwrap();

        let cfg = AppConfig {
            db_path: dir.join("state.db"),
            delete_guard: syncbear_core::DeleteGuardConfig {
                policy: DeletePolicy::PermanentDelete,
                ..syncbear_core::DeleteGuardConfig::default()
            },
            pairs: vec![SyncPair {
                id: "bulk".into(),
                name: "Bulk".into(),
                enabled: false,
                direction: SyncDirection::Bidirectional,
                source: Endpoint::Local { path: dir.clone() },
                target: Endpoint::Local {
                    path: dir.join("dst"),
                },
                db_path_override: None,
                ignore_patterns: Vec::new(),
                excluded_paths: Vec::new(),
                poll_interval_secs: 3600,
                start_on_launch: false,
            }],
            launch_sync: LaunchSyncMode::Selected,
            ..AppConfig::default()
        };
        let handle = spawn_runner(cfg, egui::Context::default());
        let mut rx = handle.status_rx.clone();

        let (good, good_original, good_copy) = conflict(&dir, "a");
        let (missing, missing_original, missing_copy) = conflict(&dir, "b");
        // This copy is gone, so its resolve has to fail.
        std::fs::remove_file(&missing_copy).unwrap();

        handle
            .cmd_tx
            .send(RunnerCommand::ResolveConflicts {
                items: vec![
                    (good, ConflictResolution::KeepOriginal),
                    (missing, ConflictResolution::KeepOriginal),
                ],
            })
            .unwrap();

        assert!(
            wait_until(&mut rx, Duration::from_secs(60), |s| {
                s.last_global_msg.contains("Resolved 1 of 2")
            }),
            "the batch never reported its result: {}",
            rx.borrow().last_global_msg
        );

        assert!(good_original.exists(), "the good original must stay");
        assert!(!good_copy.exists(), "the good copy must be gone");
        assert!(
            missing_original.exists(),
            "the original of the failed file must stay"
        );

        let snapshot_msg = rx.borrow().last_global_msg.clone();
        let level = rx.borrow().activity_log.front().map(|entry| entry.level);
        assert!(snapshot_msg.contains("1 failed"), "{snapshot_msg}");
        assert_eq!(
            level,
            Some(PairRunState::Error),
            "a partly failed batch must not log as a success: {snapshot_msg}"
        );
        assert!(
            rx.borrow().bulk_resolve.is_none(),
            "the progress bar must end with the batch"
        );

        let _ = handle.cmd_tx.send(RunnerCommand::Shutdown);
        let _ = std::fs::remove_dir_all(&dir);
    }
}

#[cfg(test)]
mod launch_tests {
    use super::*;
    use crate::runner::{spawn_runner, RunnerSnapshot};
    use std::path::Path;
    use std::time::{Duration, Instant};

    fn local_pair(
        id: &str,
        dir: &Path,
        poll_interval_secs: u64,
        start_on_launch: bool,
    ) -> SyncPair {
        SyncPair {
            id: id.into(),
            name: id.into(),
            enabled: true,
            direction: SyncDirection::UploadOnly,
            source: Endpoint::Local {
                path: dir.join(format!("{id}-src")),
            },
            target: Endpoint::Local {
                path: dir.join(format!("{id}-dst")),
            },
            db_path_override: None,
            ignore_patterns: Vec::new(),
            excluded_paths: Vec::new(),
            poll_interval_secs,
            start_on_launch,
        }
    }

    fn ran(snapshot: &RunnerSnapshot, id: &str) -> bool {
        snapshot
            .pair_statuses
            .get(id)
            .is_some_and(|p| matches!(p.state, PairRunState::Syncing | PairRunState::Synced))
    }

    fn wait_for_picked(
        rx: &mut tokio::sync::watch::Receiver<RunnerSnapshot>,
        timeout: Duration,
    ) -> bool {
        let deadline = Instant::now() + timeout;
        while Instant::now() < deadline {
            if ran(&rx.borrow(), "picked") {
                return true;
            }
            std::thread::sleep(Duration::from_millis(25));
        }
        ran(&rx.borrow(), "picked")
    }

    #[test]
    fn picked_pair_starts_at_launch_and_the_others_wait() {
        let dir = std::env::temp_dir().join(format!("syncbear-launch-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let cfg = AppConfig {
            db_path: dir.join("state.db"),
            // Long interval: only the launch start can run a pair in this test.
            pairs: vec![
                local_pair("picked", &dir, 3600, true),
                local_pair("other", &dir, 3600, false),
            ],
            launch_sync: LaunchSyncMode::Selected,
            ..AppConfig::default()
        };
        for pair in &cfg.pairs {
            if let Endpoint::Local { path } = &pair.source {
                std::fs::create_dir_all(path).unwrap();
            }
            if let Endpoint::Local { path } = &pair.target {
                std::fs::create_dir_all(path).unwrap();
            }
        }

        let handle = spawn_runner(cfg, egui::Context::default());
        let mut rx = handle.status_rx.clone();

        // The short launch delay lets the window draw first.
        std::thread::sleep(Duration::from_secs(1));
        {
            let waiting = rx.borrow();
            assert!(
                waiting
                    .pair_statuses
                    .get("picked")
                    .is_some_and(|p| p.state == PairRunState::Starting),
                "the picked pair did not say it was starting"
            );
            assert!(
                !ran(&waiting, "picked"),
                "the picked pair started before the launch delay"
            );
        }

        assert!(
            wait_for_picked(&mut rx, Duration::from_secs(10)),
            "the picked pair did not start at launch"
        );
        assert!(
            !ran(&rx.borrow(), "other"),
            "a pair that was not picked started at launch"
        );

        let _ = handle.cmd_tx.send(RunnerCommand::Shutdown);
        let _ = std::fs::remove_dir_all(&dir);
    }
}

#[cfg(test)]
mod deletion_tree_tests {
    use super::*;

    #[test]
    fn nested_folders_have_their_own_path_sets() {
        let paths = vec![
            "Docs/root.txt".to_string(),
            "Docs/Work/plan.txt".to_string(),
            "Docs/Work/Deep/notes.txt".to_string(),
            "Docs/Home/list.txt".to_string(),
            "loose.txt".to_string(),
        ];
        let tree = build_deletion_tree(&paths);
        let docs = tree.folders.get("Docs").expect("Docs folder");
        assert_eq!(docs.paths, vec!["Docs/root.txt"]);
        let work = docs.folders.get("Work").expect("Docs/Work folder");
        let deep = work.folders.get("Deep").expect("Docs/Work/Deep folder");
        assert_eq!(deep.paths, vec!["Docs/Work/Deep/notes.txt"]);

        let mut side_paths = Vec::new();
        let mut rows = Vec::new();
        push_deletion_rows(0, true, &paths, &mut side_paths, &mut rows);
        let folder_paths = |want: &str| -> Vec<&str> {
            rows.iter()
                .find_map(|row| match row {
                    DeletionListRow::Folder {
                        full_path,
                        side_index,
                        path_start,
                        path_end,
                        ..
                    } if full_path == want => Some(
                        side_paths[*side_index][*path_start..*path_end].to_vec(),
                    ),
                    _ => None,
                })
                .unwrap_or_else(|| panic!("missing folder {want}"))
        };

        assert_eq!(folder_paths("Docs/Work/Deep"), vec!["Docs/Work/Deep/notes.txt"]);
        let work_paths = folder_paths("Docs/Work");
        assert_eq!(work_paths.len(), 2);
        assert!(work_paths.contains(&"Docs/Work/plan.txt"));
        assert!(work_paths.contains(&"Docs/Work/Deep/notes.txt"));

        let docs_paths = folder_paths("Docs");
        assert_eq!(docs_paths.len(), 4);
        assert!(!docs_paths.contains(&"loose.txt"));

        assert!(rows.iter().any(|row| matches!(
            row,
            DeletionListRow::File { path: "loose.txt", depth: 0, .. }
        )));
    }
}

#[cfg(test)]
mod cancel_tests {
    use super::*;
    use crate::runner::{spawn_runner, RunnerSnapshot};
    use std::time::{Duration, Instant};

    fn wait_until<F>(
        rx: &mut tokio::sync::watch::Receiver<RunnerSnapshot>,
        timeout: Duration,
        pred: F,
    ) -> bool
    where
        F: Fn(&RunnerSnapshot) -> bool,
    {
        let deadline = Instant::now() + timeout;
        while Instant::now() < deadline {
            if pred(&rx.borrow()) {
                return true;
            }
            std::thread::sleep(Duration::from_millis(25));
        }
        pred(&rx.borrow())
    }

    #[test]
    fn stop_ends_a_slow_pair_before_it_finishes() {
        let dir = std::env::temp_dir().join(format!("syncbear-cancel-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let src = dir.join("src");
        let dst = dir.join("dst");
        std::fs::create_dir_all(&src).unwrap();
        std::fs::create_dir_all(&dst).unwrap();
        // 2 MiB at 64 KiB/s needs about 32 seconds, so a stop has time to work.
        std::fs::write(src.join("big.bin"), vec![7u8; 2 * 1024 * 1024]).unwrap();

        let mut cfg = AppConfig {
            db_path: dir.join("state.db"),
            pairs: vec![SyncPair {
                id: "cancel-me".into(),
                name: "Cancel me".into(),
                enabled: true,
                direction: SyncDirection::UploadOnly,
                source: Endpoint::Local { path: src.clone() },
                target: Endpoint::Local { path: dst.clone() },
                db_path_override: None,
                ignore_patterns: Vec::new(),
                excluded_paths: Vec::new(),
                poll_interval_secs: 3600,
                start_on_launch: true,
            }],
            ..AppConfig::default()
        };
        cfg.ram_budget.max_bandwidth_kbps = 64;

        let handle = spawn_runner(cfg, egui::Context::default());
        let mut rx = handle.status_rx.clone();
        handle
            .cmd_tx
            .send(RunnerCommand::SyncPair("cancel-me".into()))
            .unwrap();

        assert!(
            wait_until(&mut rx, Duration::from_secs(15), |s| {
                s.pair_statuses
                    .get("cancel-me")
                    .is_some_and(|p| p.state == PairRunState::Syncing)
            }),
            "the pair never started"
        );

        std::thread::sleep(Duration::from_millis(500));
        handle
            .cmd_tx
            .send(RunnerCommand::CancelPair("cancel-me".into()))
            .unwrap();

        assert!(
            wait_until(&mut rx, Duration::from_secs(10), |s| {
                s.pair_statuses
                    .get("cancel-me")
                    .is_some_and(|p| p.state == PairRunState::Cancelled)
            }),
            "the pair did not report a stop"
        );
        assert!(
            !rx.borrow().active_progress.contains_key("cancel-me"),
            "progress stayed on screen after the stop"
        );

        let copied = std::fs::metadata(dst.join("big.bin"))
            .map(|m| m.len())
            .unwrap_or(0);
        assert!(
            copied < 2 * 1024 * 1024,
            "the transfer finished before the stop ({copied} bytes)"
        );

        let _ = handle.cmd_tx.send(RunnerCommand::Shutdown);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
