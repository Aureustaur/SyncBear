mod assets;
mod runner;
mod tray;

use eframe::egui;
use ksni::blocking::Handle as TrayHandle;
use runner::{spawn_runner, PairRunState, RunnerCommand, RunnerHandle};
use std::path::PathBuf;
use std::sync::mpsc::{self, Receiver};
use syncbear_core::{
    credentials, expand_tilde, install_autostart_service, is_autostart_installed, open_state_db,
    remove_autostart_service, AppConfig, Endpoint, SyncDirection, SyncPair,
};
use tray::{spawn_tray, SyncBearTray, TrayEvent};

struct SyncBearGui {
    cfg_path: PathBuf,
    cfg: AppConfig,
    status_msg: String,
    hidden_to_tray: bool,
    quit_requested: bool,
    last_tray_paused: bool,
    show_wizard: bool,
    advanced_mode: bool,
    pair_name: String,
    local_dir: String,
    target_kind: usize,
    direction_idx: usize,
    remote_or_mount: String,
    nc_url: String,
    nc_user: String,
    nc_password: String,
    gdrive_folder_id: String,
    gdrive_token: String,
    db_input: String,
    pool_mb_input: String,
    workers_input: String,
    threads_input: String,
    runner: RunnerHandle,
    tray_rx: Receiver<TrayEvent>,
    tray_handle: Option<TrayHandle<SyncBearTray>>,
    logo_texture: Option<egui::TextureHandle>,
}

impl SyncBearGui {
    fn new(cc: &eframe::CreationContext<'_>) -> Self {
        let cfg_path = AppConfig::default_config_path();
        let cfg = AppConfig::load_or_default(&cfg_path);
        let default_local = dirs::home_dir()
            .unwrap_or_else(|| PathBuf::from("."))
            .join("SyncBear")
            .join("Docs")
            .to_string_lossy()
            .to_string();

        let runner = spawn_runner(cfg.clone(), cc.egui_ctx.clone());
        let (tray_tx, tray_rx) = mpsc::channel();
        let tray_handle = spawn_tray(tray_tx, cc.egui_ctx.clone());
        let logo_texture = assets::load_logo_color_image().map(|img| {
            cc.egui_ctx
                .load_texture("syncbear-logo", img, egui::TextureOptions::LINEAR)
        });

        Self {
            db_input: cfg.db_path.to_string_lossy().to_string(),
            pool_mb_input: cfg.ram_budget.max_buffer_pool_mb.to_string(),
            workers_input: cfg.ram_budget.max_concurrent_transfers.to_string(),
            threads_input: cfg.ram_budget.worker_threads.to_string(),
            cfg_path,
            cfg,
            status_msg: "Ready".into(),
            hidden_to_tray: false,
            quit_requested: false,
            last_tray_paused: false,
            show_wizard: false,
            advanced_mode: false,
            pair_name: "Nextcloud Docs".into(),
            local_dir: default_local,
            target_kind: 0,
            direction_idx: 0,
            remote_or_mount: "/SyncBear".into(),
            nc_url: "https://cloud.example.com".into(),
            nc_user: "aureus".into(),
            nc_password: String::new(),
            gdrive_folder_id: String::new(),
            gdrive_token: String::new(),
            runner,
            tray_rx,
            tray_handle,
            logo_texture,
        }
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

    fn add_pair_from_wizard(&mut self) {
        let target = self.build_wizard_target();
        if self.target_kind == 0 && !self.nc_password.is_empty() {
            if let Err(err) =
                credentials::set_nextcloud_password(&self.nc_url, &self.nc_user, &self.nc_password)
            {
                self.status_msg = format!("Keyring warning: {err}");
            }
        }
        if self.target_kind == 2 && !self.gdrive_token.is_empty() {
            if let Err(err) = credentials::set_gdrive_token(None, &self.gdrive_token) {
                self.status_msg = format!("Keyring warning: {err}");
            }
        }

        let idx = self.cfg.pairs.len() + 1;
        let slug: String = self
            .pair_name
            .to_ascii_lowercase()
            .chars()
            .map(|c| if c.is_ascii_alphanumeric() { c } else { '-' })
            .collect();
        self.cfg.pairs.push(SyncPair {
            id: format!("{slug}-{idx}"),
            name: self.pair_name.trim().to_string(),
            enabled: true,
            direction: self.wizard_direction(),
            source: Endpoint::Local {
                path: expand_tilde(&PathBuf::from(self.local_dir.trim())),
            },
            target,
            db_path_override: None,
            ignore_patterns: vec!["*.tmp".into(), "*.part".into(), ".DS_Store".into()],
        });
        self.nc_password.clear();
        self.gdrive_token.clear();
        self.save_config();
    }

    fn save_config(&mut self) {
        if self.advanced_mode {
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
        }
        let _ = open_state_db(&self.cfg.db_path);
        match self.cfg.save(&self.cfg_path) {
            Ok(()) => {
                *self.runner.shared_cfg.write().expect("cfg lock") = self.cfg.clone();
                self.status_msg = format!("Saved config & DB ({})", self.cfg.db_path.display());
            }
            Err(e) => self.status_msg = format!("Error: {e}"),
        }
    }
}

impl eframe::App for SyncBearGui {
    fn ui(&mut self, ui: &mut egui::Ui, _frame: &mut eframe::Frame) {
        let ctx = ui.ctx().clone();
        let snapshot = self.runner.status_rx.borrow().clone();

        while let Ok(ev) = self.tray_rx.try_recv() {
            match ev {
                TrayEvent::Show => {
                    ctx.send_viewport_cmd(egui::ViewportCommand::Visible(true));
                    ctx.send_viewport_cmd(egui::ViewportCommand::Focus);
                    self.hidden_to_tray = false;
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
                let paused = snapshot.global_paused;
                handle.update(|tray| tray.paused = paused);
            }
        }

        if ctx.input(|i| i.viewport().close_requested()) {
            if self.cfg.minimize_to_tray && !self.quit_requested {
                ctx.send_viewport_cmd(egui::ViewportCommand::CancelClose);
                ctx.send_viewport_cmd(egui::ViewportCommand::Visible(false));
                self.hidden_to_tray = true;
                self.status_msg = "Minimized to tray (background sync active)".into();
            } else {
                let _ = self.runner.cmd_tx.send(RunnerCommand::Shutdown);
            }
        }

        ui.horizontal(|ui| {
            if let Some(tex) = &self.logo_texture {
                ui.image((tex.id(), tex.resolution_vec2()));
            } else {
                ui.heading("SyncBear");
            }
        });
        ui.label(format!(
            "RAM Pool: {} MB | Transfers: {} | Worker Threads: {}",
            self.cfg.ram_budget.max_buffer_pool_mb,
            self.cfg.ram_budget.max_concurrent_transfers,
            self.cfg.ram_budget.worker_threads,
        ));
        ui.label(format!("DB: {}", self.cfg.db_path.display()));
        ui.separator();

        ui.horizontal_wrapped(|ui| {
            let sync_btn_label = if snapshot.syncing_all {
                "Syncing..."
            } else {
                "Sync All Now"
            };
            if ui
                .add_enabled(!snapshot.syncing_all, egui::Button::new(sync_btn_label))
                .clicked()
            {
                let _ = self.runner.cmd_tx.send(RunnerCommand::SyncAll);
            }

            let pause_label = if snapshot.global_paused {
                "Resume Background Sync"
            } else {
                "Pause Background Sync"
            };
            if ui.button(pause_label).clicked() {
                let _ = self
                    .runner
                    .cmd_tx
                    .send(RunnerCommand::SetPaused(!snapshot.global_paused));
            }

            if ui.button("+ Add Sync Pair (Wizard)").clicked() {
                self.show_wizard = !self.show_wizard;
            }
            ui.checkbox(&mut self.advanced_mode, "Advanced (RAM / Threads / DB)");
            if ui
                .checkbox(&mut self.cfg.minimize_to_tray, "Minimize to tray")
                .changed()
            {
                self.save_config();
            }
        });

        let mut autostart = self.cfg.autostart_enabled;
        if ui
            .checkbox(&mut autostart, "Start at boot (systemd user)")
            .changed()
        {
            if autostart {
                let exe =
                    std::env::current_exe().unwrap_or_else(|_| PathBuf::from("syncbear-gui"));
                match install_autostart_service(&exe) {
                    Ok(_) => {
                        self.cfg.autostart_enabled = true;
                        self.status_msg = "Autostart enabled".into();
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
                    Err(e) => {
                        self.status_msg = format!("Autostart error: {e}");
                    }
                }
            }
            self.save_config();
        }

        if self.advanced_mode {
            ui.separator();
            ui.label("Advanced RAM, Thread & Database Settings");
            ui.horizontal(|ui| {
                ui.label("SQLite DB path:");
                ui.text_edit_singleline(&mut self.db_input);
            });
            ui.horizontal(|ui| {
                ui.label("Buffer pool (MB):");
                ui.text_edit_singleline(&mut self.pool_mb_input);
            });
            ui.horizontal(|ui| {
                ui.label("Concurrent transfers:");
                ui.text_edit_singleline(&mut self.workers_input);
            });
            ui.horizontal(|ui| {
                ui.label("Worker threads:");
                ui.text_edit_singleline(&mut self.threads_input);
            });
            if ui.button("Apply Advanced Settings").clicked() {
                self.save_config();
            }
        }

        if self.show_wizard {
            ui.separator();
            ui.strong("Sync Pair Setup Wizard");
            ui.horizontal(|ui| {
                ui.label("Pair name:");
                ui.text_edit_singleline(&mut self.pair_name);
            });
            ui.horizontal(|ui| {
                ui.label("Local folder:");
                ui.text_edit_singleline(&mut self.local_dir);
            });
            egui::ComboBox::from_label("Direction")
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
            egui::ComboBox::from_label("Endpoint type")
                .selected_text(match self.target_kind {
                    1 => "Dropbox",
                    2 => "Google Drive",
                    3 => "NAS / SMB",
                    4 => "Local",
                    _ => "Nextcloud",
                })
                .show_ui(ui, |ui| {
                    ui.selectable_value(&mut self.target_kind, 0, "Nextcloud");
                    ui.selectable_value(&mut self.target_kind, 1, "Dropbox");
                    ui.selectable_value(&mut self.target_kind, 2, "Google Drive");
                    ui.selectable_value(&mut self.target_kind, 3, "NAS / SMB");
                    ui.selectable_value(&mut self.target_kind, 4, "Local");
                });

            if self.target_kind == 0 {
                ui.horizontal(|ui| {
                    ui.label("Nextcloud URL:");
                    ui.text_edit_singleline(&mut self.nc_url);
                });
                ui.horizontal(|ui| {
                    ui.label("Username:");
                    ui.text_edit_singleline(&mut self.nc_user);
                });
                ui.horizontal(|ui| {
                    ui.label("App password:");
                    ui.add(egui::TextEdit::singleline(&mut self.nc_password).password(true));
                });
            } else if self.target_kind == 2 {
                ui.horizontal(|ui| {
                    ui.label("Folder ID (optional):");
                    ui.text_edit_singleline(&mut self.gdrive_folder_id);
                });
                ui.horizontal(|ui| {
                    ui.label("OAuth token (optional):");
                    ui.add(egui::TextEdit::singleline(&mut self.gdrive_token).password(true));
                });
            }

            ui.horizontal(|ui| {
                ui.label("Remote / NAS path:");
                ui.text_edit_singleline(&mut self.remote_or_mount);
            });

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
                    let nc_password = if self.target_kind == 0 && !self.nc_password.is_empty() {
                        Some(self.nc_password.clone())
                    } else {
                        None
                    };
                    let gdrive_token = if self.target_kind == 2 && !self.gdrive_token.is_empty() {
                        Some(self.gdrive_token.clone())
                    } else {
                        None
                    };
                    let _ = self.runner.cmd_tx.send(RunnerCommand::TestEndpoint {
                        endpoint,
                        nc_password,
                        gdrive_token,
                    });
                }

                if ui.button("Create & Save Pair").clicked() {
                    self.add_pair_from_wizard();
                    self.show_wizard = false;
                }
            });

            if let Some(res) = &snapshot.test_connection_result {
                match res {
                    Ok(msg) => ui.colored_label(egui::Color32::LIGHT_GREEN, format!("OK: {msg}")),
                    Err(err) => ui.colored_label(egui::Color32::LIGHT_RED, format!("Failed: {err}")),
                };
            }
        }

        ui.separator();
        ui.strong(format!("Configured Pairs ({}):", self.cfg.pairs.len()));

        let mut pair_to_sync: Option<String> = None;
        let mut pair_to_toggle: Option<usize> = None;
        let mut pair_to_delete: Option<usize> = None;

        egui::ScrollArea::vertical()
            .max_height(260.0)
            .show(ui, |ui| {
                if self.cfg.pairs.is_empty() {
                    ui.label("No sync pairs configured yet. Click '+ Add Sync Pair (Wizard)'.");
                }
                for (idx, p) in self.cfg.pairs.iter().enumerate() {
                    let rt_status = snapshot
                        .pair_statuses
                        .get(&p.id)
                        .cloned()
                        .unwrap_or_default();
                    let (badge_text, badge_color) = if !p.enabled {
                        ("Disabled", egui::Color32::GRAY)
                    } else {
                        match rt_status.state {
                            PairRunState::Idle => ("Idle", egui::Color32::LIGHT_BLUE),
                            PairRunState::Syncing => ("Syncing", egui::Color32::YELLOW),
                            PairRunState::Synced => ("Synced", egui::Color32::LIGHT_GREEN),
                            PairRunState::Paused => ("Paused", egui::Color32::GOLD),
                            PairRunState::Error => ("Error", egui::Color32::LIGHT_RED),
                        }
                    };

                    ui.group(|ui| {
                        ui.horizontal(|ui| {
                            ui.strong(&p.name);
                            ui.colored_label(badge_color, format!("[{badge_text}]"));
                            ui.label(format!("({:?})", p.direction));
                        });
                        ui.label(format!("{} -> {}", endpoint_label(&p.source), endpoint_label(&p.target)));
                        ui.small(&rt_status.last_message);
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
                            let toggle_lbl = if p.enabled { "Pause" } else { "Enable" };
                            if ui.button(toggle_lbl).clicked() {
                                pair_to_toggle = Some(idx);
                            }
                            if ui.button("Delete").clicked() {
                                pair_to_delete = Some(idx);
                            }
                        });
                    });
                }
            });

        if let Some(id) = pair_to_sync {
            let _ = self.runner.cmd_tx.send(RunnerCommand::SyncPair(id));
        }
        if let Some(idx) = pair_to_toggle {
            if let Some(p) = self.cfg.pairs.get_mut(idx) {
                p.enabled = !p.enabled;
            }
            self.save_config();
        }
        if let Some(idx) = pair_to_delete {
            self.cfg.pairs.remove(idx);
            self.save_config();
        }

        ui.separator();
        ui.label(format!(
            "Status: {} | Runner: {} | Unit exists: {}",
            self.status_msg,
            snapshot.last_global_msg,
            is_autostart_installed()
        ));
    }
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
        Endpoint::GoogleDrive { remote_path, .. } => format!("GDrive({remote_path})"),
        Endpoint::Dropbox { root_path, .. } => format!("Dropbox({root_path})"),
    }
}

fn main() -> eframe::Result {
    let mut viewport = egui::ViewportBuilder::default().with_inner_size([720.0, 620.0]);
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
