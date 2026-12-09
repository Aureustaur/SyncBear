use eframe::egui;
use std::path::PathBuf;
use syncbear_core::{
    install_autostart_service, is_autostart_installed, open_state_db, remove_autostart_service,
    AppConfig, Endpoint, SyncDirection, SyncPair,
};

struct SyncBearGui {
    cfg_path: PathBuf,
    cfg: AppConfig,
    status_msg: String,
    hidden_to_tray: bool,
    show_wizard: bool,
    advanced_mode: bool,
    pair_name: String,
    local_dir: String,
    target_kind: usize,
    remote_or_mount: String,
    nc_url: String,
    nc_user: String,
    db_input: String,
    pool_mb_input: String,
    workers_input: String,
    threads_input: String,
}

impl SyncBearGui {
    fn new() -> Self {
        let cfg_path = AppConfig::default_config_path();
        let cfg = AppConfig::load_or_default(&cfg_path);
        Self {
            db_input: cfg.db_path.to_string_lossy().to_string(),
            pool_mb_input: cfg.ram_budget.max_buffer_pool_mb.to_string(),
            workers_input: cfg.ram_budget.max_concurrent_transfers.to_string(),
            threads_input: cfg.ram_budget.worker_threads.to_string(),
            cfg_path,
            cfg,
            status_msg: "Ready".into(),
            hidden_to_tray: false,
            show_wizard: false,
            advanced_mode: false,
            pair_name: "Nextcloud Docs".into(),
            local_dir: "/home/aureus/SyncBear/Docs".into(),
            target_kind: 0,
            remote_or_mount: "/SyncBear".into(),
            nc_url: "https://cloud.example.com".into(),
            nc_user: "aureus".into(),
        }
    }

    fn add_pair_from_wizard(&mut self) {
        let target = match self.target_kind {
            1 => Endpoint::Dropbox { root_path: self.remote_or_mount.clone(), account_label: None },
            2 => Endpoint::GoogleDrive { folder_id: None, remote_path: self.remote_or_mount.clone(), account_label: None },
            3 => Endpoint::NasSmb {
                mount_path: PathBuf::from(&self.remote_or_mount),
                share_hint: None,
                require_mount: true,
            },
            4 => Endpoint::Local { path: PathBuf::from(&self.remote_or_mount) },
            _ => Endpoint::Nextcloud {
                base_url: self.nc_url.clone(),
                remote_path: self.remote_or_mount.clone(),
                username: self.nc_user.clone(),
            },
        };
        let idx = self.cfg.pairs.len() + 1;
        self.cfg.pairs.push(SyncPair {
            id: format!("pair-{idx}"),
            name: self.pair_name.clone(),
            enabled: true,
            direction: SyncDirection::Bidirectional,
            source: Endpoint::Local { path: PathBuf::from(&self.local_dir) },
            target,
            db_path_override: None,
            ignore_patterns: vec!["*.tmp".into(), "*.part".into(), ".DS_Store".into()],
        });
        self.save_config();
    }

    fn save_config(&mut self) {
        if self.advanced_mode {
            self.cfg.db_path = PathBuf::from(self.db_input.trim());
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
            Ok(()) => self.status_msg = format!("Saved config & DB ({})", self.cfg.db_path.display()),
            Err(e) => self.status_msg = format!("Error: {e}"),
        }
    }
}

impl eframe::App for SyncBearGui {
    fn ui(&mut self, ui: &mut egui::Ui, _frame: &mut eframe::Frame) {
        let ctx = ui.ctx().clone();
        if self.cfg.minimize_to_tray && ctx.input(|i| i.viewport().close_requested()) {
            ctx.send_viewport_cmd(egui::ViewportCommand::CancelClose);
            ctx.send_viewport_cmd(egui::ViewportCommand::Visible(false));
            self.hidden_to_tray = true;
            self.status_msg = "Minimized to tray (background sync active)".into();
        }
        if self.hidden_to_tray {
            ctx.send_viewport_cmd(egui::ViewportCommand::Visible(true));
            self.hidden_to_tray = false;
        }

        ui.heading("SyncBear");
        ui.label(format!("RAM Pool: {} MB | Transfers: {} | Worker Threads: {}",
            self.cfg.ram_budget.max_buffer_pool_mb,
            self.cfg.ram_budget.max_concurrent_transfers,
            self.cfg.ram_budget.worker_threads,
        ));
        ui.label(format!("DB: {}", self.cfg.db_path.display()));
        ui.separator();

        ui.horizontal(|ui| {
            if ui.button("+ Add Sync Pair (Wizard)").clicked() {
                self.show_wizard = !self.show_wizard;
            }
            ui.checkbox(&mut self.advanced_mode, "Advanced (RAM / Threads / DB)");
            if ui.checkbox(&mut self.cfg.minimize_to_tray, "Minimize to tray").changed() {
                let _ = self.cfg.save(&self.cfg_path);
            }
        });

        let mut autostart = self.cfg.autostart_enabled;
        if ui.checkbox(&mut autostart, "Start at boot (systemd user)").changed() {
            if autostart {
                let exe = std::env::current_exe().unwrap_or_else(|_| PathBuf::from("syncbear-gui"));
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
            let _ = self.cfg.save(&self.cfg_path);
        }

        if self.advanced_mode {
            ui.separator();
            ui.label("Advanced RAM, Thread & Database Settings");
            ui.horizontal(|ui| { ui.label("SQLite DB path:"); ui.text_edit_singleline(&mut self.db_input); });
            ui.horizontal(|ui| { ui.label("Buffer pool (MB):"); ui.text_edit_singleline(&mut self.pool_mb_input); });
            ui.horizontal(|ui| { ui.label("Concurrent transfers:"); ui.text_edit_singleline(&mut self.workers_input); });
            ui.horizontal(|ui| { ui.label("Worker threads:"); ui.text_edit_singleline(&mut self.threads_input); });
            if ui.button("Apply Advanced Settings").clicked() {
                self.save_config();
            }
        }

        if self.show_wizard {
            ui.separator();
            ui.label("Quick Sync Pair Wizard");
            ui.horizontal(|ui| { ui.label("Pair name:"); ui.text_edit_singleline(&mut self.pair_name); });
            ui.horizontal(|ui| { ui.label("Local folder:"); ui.text_edit_singleline(&mut self.local_dir); });
            egui::ComboBox::from_label("Endpoint type")
                .selected_text(match self.target_kind { 1 => "Dropbox", 2 => "Google Drive", 3 => "NAS / SMB", 4 => "Local", _ => "Nextcloud" })
                .show_ui(ui, |ui| {
                    ui.selectable_value(&mut self.target_kind, 0, "Nextcloud");
                    ui.selectable_value(&mut self.target_kind, 1, "Dropbox");
                    ui.selectable_value(&mut self.target_kind, 2, "Google Drive");
                    ui.selectable_value(&mut self.target_kind, 3, "NAS / SMB");
                    ui.selectable_value(&mut self.target_kind, 4, "Local");
                });
            if self.target_kind == 0 {
                ui.horizontal(|ui| { ui.label("Nextcloud URL:"); ui.text_edit_singleline(&mut self.nc_url); });
                ui.horizontal(|ui| { ui.label("Username:"); ui.text_edit_singleline(&mut self.nc_user); });
            }
            ui.horizontal(|ui| { ui.label("Remote / NAS path:"); ui.text_edit_singleline(&mut self.remote_or_mount); });
            if ui.button("Create & Save Pair").clicked() {
                self.add_pair_from_wizard();
                self.show_wizard = false;
            }
        }

        ui.separator();
        ui.label(format!("Configured Pairs ({}):", self.cfg.pairs.len()));
        for p in &self.cfg.pairs {
            ui.label(format!("- {} ({:?})", p.name, p.direction));
        }
        ui.separator();
        ui.label(format!("Status: {} | Unit exists: {}", self.status_msg, is_autostart_installed()));
    }
}

fn main() -> eframe::Result {
    let native_options = eframe::NativeOptions::default();
    eframe::run_native("SyncBear", native_options, Box::new(|_cc| Ok(Box::new(SyncBearGui::new()))))
}
