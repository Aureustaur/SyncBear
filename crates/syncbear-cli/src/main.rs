use clap::{Parser, Subcommand};
use std::collections::HashMap;
use std::io::{self, Write};
use std::path::PathBuf;
use std::time::{Duration, Instant};
use syncbear_core::providers::nextcloud::login_flow_v2_interactive;
use syncbear_core::{
    credentials, default_ignore_patterns_for_endpoint, expand_tilde, install_autostart_service,
    is_autostart_installed, open_state_db, preview_sync_pair_with_guard, remove_autostart_service,
    run_sync_pair_async_with_options, run_sync_pair_with_guard, start_pair_watcher,
    systemd_unit_path, test_endpoint_connection, AppConfig, BufferPool, Endpoint, RamBudget,
    SyncDirection, SyncPair, SyncPlanPreview, SyncReport,
};

#[derive(Parser)]
#[command(name = "syncbear", version, about = "RAM-capped multi-provider & NAS sync CLI")]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Guided interactive setup wizard for pairs, DB path, RAM budget, and autostart
    Wizard {
        /// Open advanced RAM pool, thread count, and SQLite DB path prompts
        #[arg(long)]
        advanced: bool,
    },
    /// Show runner RAM budget, active pairs, and database locations
    Status,
    /// Show the sync state of one file or folder (asks the running app)
    State {
        /// Path to a file or folder inside a sync pair
        path: PathBuf,
    },
    /// Manage configured sync pairs
    Pair {
        #[command(subcommand)]
        action: PairAction,
    },
    /// Enable or disable start-at-boot user service
    Autostart {
        #[command(subcommand)]
        action: AutostartAction,
    },
    /// Run SyncBear headless in the foreground with periodic sync & filesystem watching
    Daemon {
        /// Periodic sync interval in seconds
        #[arg(long, default_value_t = 60)]
        interval_secs: u64,
    },
}

#[derive(Subcommand)]
enum PairAction {
    List,
    Run {
        /// Pair ID or name (omit when passing --all)
        name: Option<String>,
        /// Run all enabled sync pairs
        #[arg(long)]
        all: bool,
        /// Preview planned transfers and deletions without changing files or SQLite state
        #[arg(long)]
        dry_run: bool,
    },
    /// Test endpoint readiness and credentials for one or all pairs
    Test {
        /// Pair ID or name (omit when passing --all)
        name: Option<String>,
        /// Test all configured sync pairs
        #[arg(long)]
        all: bool,
    },
}

#[derive(Subcommand)]
enum AutostartAction {
    Enable,
    Disable,
    Status,
}

fn prompt_line(label: &str, default: &str) -> String {
    print!("{label} [{default}]: ");
    io::stdout().flush().ok();
    let mut buf = String::new();
    if io::stdin().read_line(&mut buf).is_ok() {
        let trimmed = buf.trim();
        if !trimmed.is_empty() {
            return trimmed.to_string();
        }
    }
    default.to_string()
}

fn prompt_bool(label: &str, default: bool) -> bool {
    let hint = if default { "Y/n" } else { "y/N" };
    print!("{label} [{hint}]: ");
    io::stdout().flush().ok();
    let mut buf = String::new();
    if io::stdin().read_line(&mut buf).is_ok() {
        match buf.trim().to_ascii_lowercase().as_str() {
            "" => return default,
            "y" | "yes" => return true,
            "n" | "no" => return false,
            _ => {}
        }
    }
    default
}

fn prompt_usize(label: &str, default: usize) -> usize {
    let raw = prompt_line(label, &default.to_string());
    raw.parse::<usize>().unwrap_or(default)
}

fn run_wizard(force_advanced: bool) {
    let cfg_path = AppConfig::default_config_path();
    let mut cfg = AppConfig::load_or_default(&cfg_path);

    println!("=== SyncBear Setup Wizard ===");
    let pair_name = prompt_line("Sync pair name", "Nextcloud Docs");
    let local_path = expand_tilde(&PathBuf::from(prompt_line("Local folder path", "~/SyncBear/Docs")));

    println!("Target type: 1=nextcloud  2=dropbox  3=google_drive  4=nas_smb  5=local  6=webdav");
    let kind = prompt_line("Choose target (1-6)", "1");
    let target = match kind.as_str() {
        "2" => {
            let root_path = prompt_line("Dropbox folder path", "/SyncBear");
            let tok = prompt_line(
                "Dropbox OAuth access token (saved in Secret Service; leave blank to use SYNCBEAR_DROPBOX_TOKEN)",
                "",
            );
            if !tok.is_empty() {
                match credentials::set_dropbox_token(None, &tok) {
                    Ok(()) => println!("Saved Dropbox token in Secret Service keyring."),
                    Err(e) => eprintln!("Warning: could not store Dropbox token in keyring: {e}"),
                }
            }
            Endpoint::Dropbox {
                root_path,
                account_label: None,
            }
        }
        "3" => Endpoint::GoogleDrive {
            folder_id: None,
            remote_path: prompt_line("Google Drive folder path", "/SyncBear"),
            account_label: None,
        },
        "4" => Endpoint::NasSmb {
            mount_path: PathBuf::from(prompt_line("NAS/SMB mount path", "/mnt/nas/syncbear")),
            share_hint: Some(prompt_line("SMB share hint (optional)", "//nas/share")),
            require_mount: prompt_bool("Pause safely if unmounted?", true),
        },
        "5" => Endpoint::Local {
            path: expand_tilde(&PathBuf::from(prompt_line("Secondary local path", "/tmp/syncbear-target"))),
        },
        "6" => {
            let url = prompt_line("WebDAV base URL (e.g. https://dav.example.com)", "https://dav.example.com");
            let remote_path = prompt_line("Remote folder path", "/SyncBear");
            let username = prompt_line("Username (leave empty if unauthenticated)", "");
            if !username.is_empty() {
                let pw = prompt_line(
                    "WebDAV password (saved in Secret Service; leave blank to use SYNCBEAR_WEBDAV_PASSWORD)",
                    "",
                );
                if !pw.is_empty() {
                    match credentials::set_webdav_password(&url, &username, &pw) {
                        Ok(()) => println!("Saved WebDAV password in Secret Service keyring."),
                        Err(e) => eprintln!("Warning: could not store WebDAV password in keyring: {e}"),
                    }
                }
            }
            Endpoint::WebDav {
                url,
                remote_path,
                username,
            }
        }
        _ => {
            let mut base_url = prompt_line("Nextcloud URL", "https://cloud.example.com");
            let remote_path = prompt_line("Remote folder path", "/SyncBear");
            let mut username = prompt_line("Username", "aureus");
            if prompt_bool("Sign in via browser (Nextcloud Login Flow v2)?", false) {
                let rt = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .expect("tokio runtime");
                match rt.block_on(login_flow_v2_interactive(
                    &base_url,
                    std::time::Duration::from_secs(180),
                )) {
                    Ok(res) => {
                        base_url = res.server;
                        username = res.login_name;
                        println!(
                            "Signed in as '{username}'; app password saved in Secret Service keyring."
                        );
                    }
                    Err(err) => {
                        eprintln!("Browser login failed: {err}");
                    }
                }
            } else {
                let pw = prompt_line(
                    "Nextcloud app password (saved in Secret Service; leave blank to use SYNCBEAR_NC_PASSWORD)",
                    "",
                );
                if !pw.is_empty() {
                    match credentials::set_nextcloud_password(&base_url, &username, &pw) {
                        Ok(()) => println!("Saved Nextcloud password in Secret Service keyring."),
                        Err(e) => eprintln!("Warning: could not store password in keyring: {e}"),
                    }
                }
            }
            Endpoint::Nextcloud {
                base_url,
                remote_path,
                username,
            }
        }
    };

    let dir_raw = prompt_line("Direction (bidirectional / upload / download)", "bidirectional");
    let direction = match dir_raw.to_ascii_lowercase().as_str() {
        "upload" | "upload_only" => SyncDirection::UploadOnly,
        "download" | "download_only" => SyncDirection::DownloadOnly,
        _ => SyncDirection::Bidirectional,
    };

    let open_adv = force_advanced || prompt_bool("Configure advanced RAM pool, threads & DB path?", false);
    let mut budget = cfg.ram_budget.clone();
    if open_adv {
        let current_db = cfg.db_path.to_string_lossy().to_string();
        cfg.db_path = PathBuf::from(prompt_line("SQLite state DB path", &current_db));
        budget.max_buffer_pool_mb = prompt_usize("RAM buffer pool (MB)", budget.max_buffer_pool_mb);
        budget.max_concurrent_transfers = prompt_usize("Max concurrent transfers", budget.max_concurrent_transfers);
        budget.worker_threads = prompt_usize("Worker threads", budget.worker_threads);
        budget.chunk_size_kb = prompt_usize("Chunk size (KB)", budget.chunk_size_kb);
    }

    cfg.autostart_enabled = prompt_bool("Start SyncBear at login/boot?", cfg.autostart_enabled);
    cfg.minimize_to_tray = prompt_bool("Minimize to system tray on close?", cfg.minimize_to_tray);

    if let Err(err) = budget.validate() {
        eprintln!("Invalid RAM budget: {err}");
        return;
    }
    cfg.ram_budget = budget;

    let slug = pair_name
        .to_ascii_lowercase()
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() { c } else { '-' })
        .collect::<String>();

    let ignore_patterns = default_ignore_patterns_for_endpoint(&target);
    cfg.pairs.push(SyncPair {
        id: format!("{}-{}", slug, cfg.pairs.len() + 1),
        name: pair_name,
        enabled: true,
        direction,
        source: Endpoint::Local { path: local_path },
        target,
        db_path_override: None,
        ignore_patterns,
        excluded_paths: Vec::new(),
        poll_interval_secs: 60,
        start_on_launch: true,
    });

    match open_state_db(&cfg.db_path) {
        Ok(_) => println!("Initialized SQLite DB at {}", cfg.db_path.display()),
        Err(e) => eprintln!("Warning: could not initialize DB at {}: {e}", cfg.db_path.display()),
    }

    match cfg.save(&cfg_path) {
        Ok(()) => println!("Saved config to {}", cfg_path.display()),
        Err(e) => eprintln!("Failed to save config: {e}"),
    }
}

fn print_report(report: &SyncReport) {
    if let Some(reason) = &report.paused_reason {
        println!("[{}] PAUSED: {}", report.pair_name, reason);
        return;
    }
    println!(
        "[{}] uploaded={} downloaded={} deleted_local={} deleted_remote={} skipped={} conflicts={} bytes={}",
        report.pair_name,
        report.uploaded,
        report.downloaded,
        report.deleted_local,
        report.deleted_remote,
        report.skipped,
        report.conflicts,
        report.bytes_transferred,
    );
    for w in &report.warnings {
        eprintln!("  warning: {w}");
    }
}

fn print_preview(preview: &SyncPlanPreview) {
    if let Some(reason) = &preview.paused_reason {
        println!("[{}] DRY-RUN PAUSED: {}", preview.pair_name, reason);
        return;
    }
    println!(
        "[{}] DRY-RUN: uploads={} downloads={} delete_local={} delete_remote={} conflicts={} skipped={}",
        preview.pair_name,
        preview.uploads.len(),
        preview.downloads.len(),
        preview.delete_local.len(),
        preview.delete_remote.len(),
        preview.conflicts.len(),
        preview.skipped,
    );
    for p in &preview.uploads {
        println!("  + upload: {p}");
    }
    for p in &preview.downloads {
        println!("  + download: {p}");
    }
    for p in &preview.delete_local {
        println!("  - delete local: {p}");
    }
    for p in &preview.delete_remote {
        println!("  - delete remote: {p}");
    }
    for p in &preview.conflicts {
        println!("  ! conflict: {p}");
    }
    for p in &preview.maybe_identical {
        println!("  ? same size, may match: {p} (a sync reads it, a preview does not)");
    }
}

fn select_pairs(
    cfg: &AppConfig,
    name: Option<String>,
    all: bool,
    only_enabled_on_all: bool,
) -> Vec<&SyncPair> {
    if all {
        cfg.pairs
            .iter()
            .filter(|p| !only_enabled_on_all || p.enabled)
            .collect()
    } else if let Some(ref target_name) = name {
        cfg.pairs
            .iter()
            .filter(|p| p.id == *target_name || p.name.eq_ignore_ascii_case(target_name))
            .collect()
    } else {
        eprintln!("Provide a pair name/id or pass --all");
        std::process::exit(2);
    }
}

fn run_daemon(cfg: &AppConfig, interval_secs: u64) {
    let pool = match BufferPool::from_budget(&cfg.ram_budget) {
        Ok(p) => p,
        Err(e) => {
            eprintln!("Invalid RAM budget: {e}");
            std::process::exit(1);
        }
    };
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(cfg.ram_budget.worker_threads.clamp(1, 64))
        .enable_all()
        .build()
        .expect("failed to build tokio runtime");

    println!(
        "SyncBear daemon starting ({} pair(s), interval={}s, pool={} MB)...",
        cfg.pairs.iter().filter(|p| p.enabled).count(),
        interval_secs,
        cfg.ram_budget.max_buffer_pool_mb
    );

    rt.block_on(async move {
        let (watch_tx, mut watch_rx) = tokio::sync::mpsc::unbounded_channel::<String>();
        let _watcher = start_pair_watcher(
            &cfg.pairs,
            std::time::Duration::from_secs(2),
            watch_tx,
        )
        .ok();

        let mut ticker = tokio::time::interval(std::time::Duration::from_secs(interval_secs.max(5)));
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        const WATCH_ECHO_COOLDOWN: Duration = Duration::from_secs(4);
        let mut last_finish_by_pair: HashMap<String, Instant> = HashMap::new();

        loop {
            tokio::select! {
                _ = tokio::signal::ctrl_c() => {
                    println!("Shutting down SyncBear daemon.");
                    break;
                }
                _ = ticker.tick() => {
                    for pair in cfg.pairs.iter().filter(|p| p.enabled) {
                        let db_path = pair.db_path_override.as_deref().unwrap_or(&cfg.db_path);
                        match run_sync_pair_async_with_options(
                            db_path,
                            pair,
                            &pool,
                            &cfg.delete_guard,
                            None,
                        )
                        .await
                        {
                            Ok(report) => print_report(&report),
                            Err(e) => eprintln!("[{}] daemon sync error: {e}", pair.name),
                        }
                        last_finish_by_pair.insert(pair.id.clone(), Instant::now());
                    }
                }
                maybe_id = watch_rx.recv() => {
                    if let Some(pair_id) = maybe_id {
                        let recently_synced = last_finish_by_pair
                            .get(&pair_id)
                            .is_some_and(|fin| Instant::now().duration_since(*fin) < WATCH_ECHO_COOLDOWN);
                        if !recently_synced
                            && let Some(pair) = cfg.pairs.iter().find(|p| p.id == pair_id && p.enabled)
                        {
                            let db_path = pair.db_path_override.as_deref().unwrap_or(&cfg.db_path);
                            match run_sync_pair_async_with_options(
                                db_path,
                                pair,
                                &pool,
                                &cfg.delete_guard,
                                None,
                            )
                            .await
                            {
                                Ok(report) => print_report(&report),
                                Err(e) => eprintln!("[{}] watcher sync error: {e}", pair.name),
                            }
                            last_finish_by_pair.insert(pair.id.clone(), Instant::now());
                        }
                    }
                }
            }
        }
    });
}

fn main() {
    let cli = Cli::parse();
    let cfg_path = AppConfig::default_config_path();
    let mut cfg = AppConfig::load_or_default(&cfg_path);
    let budget: RamBudget = cfg.ram_budget.clone();

    match cli.command {
        Commands::Wizard { advanced } => run_wizard(advanced),
        Commands::State { path } => match syncbear_core::filestatus::query(&cfg_path, &path) {
            Ok(state) => println!("{}", state.as_str()),
            Err(err) => {
                eprintln!("{err}");
                std::process::exit(1);
            }
        },
        Commands::Status => {
            println!("Config: {}", cfg_path.display());
            println!("SQLite DB: {}", cfg.db_path.display());
            println!("Tray on close: {} | Autostart: {} (unit present: {})",
                cfg.minimize_to_tray,
                cfg.autostart_enabled,
                is_autostart_installed(),
            );
            println!("RAM pool: {} MB ({} chunks x {} KB) | Transfers: {} | Worker threads: {}",
                budget.max_buffer_pool_mb,
                budget.total_chunk_permits(),
                budget.chunk_size_kb,
                budget.max_concurrent_transfers,
                budget.worker_threads,
            );
            if budget.max_bandwidth_kbps > 0 {
                println!("Bandwidth cap: {} KB/s", budget.max_bandwidth_kbps);
            }
            println!("Delete Guard: {:?} | Bulk limit: {} (enabled: {})",
                cfg.delete_guard.policy,
                cfg.delete_guard.max_deletions_per_run,
                cfg.delete_guard.bulk_guard_enabled,
            );
            println!("Configured pairs: {}", cfg.pairs.len());
        }
        Commands::Pair { action } => match action {
            PairAction::List => {
                if cfg.pairs.is_empty() {
                    println!("No sync pairs configured yet. Run: syncbear wizard");
                } else {
                    for p in &cfg.pairs {
                        if p.excluded_paths.is_empty() {
                            println!("[{}] {} ({:?}, enabled={})", p.id, p.name, p.direction, p.enabled);
                        } else {
                            println!(
                                "[{}] {} ({:?}, enabled={}, excluded={})",
                                p.id,
                                p.name,
                                p.direction,
                                p.enabled,
                                p.excluded_paths.len()
                            );
                        }
                    }
                }
            }
            PairAction::Run { name, all, dry_run } => {
                let targets = select_pairs(&cfg, name, all, true);
                if targets.is_empty() {
                    eprintln!("No matching sync pairs found.");
                    std::process::exit(1);
                }

                let mut had_error = false;
                for pair in targets {
                    let db_path = pair.db_path_override.as_deref().unwrap_or(&cfg.db_path);
                    if dry_run {
                        match preview_sync_pair_with_guard(db_path, pair, &budget, &cfg.delete_guard) {
                            Ok(preview) => print_preview(&preview),
                            Err(e) => {
                                eprintln!("[{}] dry-run failed: {e}", pair.name);
                                had_error = true;
                            }
                        }
                    } else {
                        match run_sync_pair_with_guard(db_path, pair, &budget, &cfg.delete_guard) {
                            Ok(report) => print_report(&report),
                            Err(e) => {
                                eprintln!("[{}] sync failed: {e}", pair.name);
                                had_error = true;
                            }
                        }
                    }
                }
                if had_error {
                    std::process::exit(1);
                }
            }
            PairAction::Test { name, all } => {
                let targets = select_pairs(&cfg, name, all, false);
                if targets.is_empty() {
                    eprintln!("No matching sync pairs found.");
                    std::process::exit(1);
                }
                let rt = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .expect("tokio runtime");
                let mut had_error = false;
                for pair in targets {
                    let src_res = rt.block_on(test_endpoint_connection(&pair.source));
                    let dst_res = rt.block_on(test_endpoint_connection(&pair.target));
                    match (src_res, dst_res) {
                        (Ok(s), Ok(d)) => println!("[{}] OK\n  source: {s}\n  target: {d}", pair.name),
                        (sr, dr) => {
                            eprintln!("[{}] FAILED", pair.name);
                            if let Err(e) = sr {
                                eprintln!("  source error: {e}");
                            }
                            if let Err(e) = dr {
                                eprintln!("  target error: {e}");
                            }
                            had_error = true;
                        }
                    }
                }
                if had_error {
                    std::process::exit(1);
                }
            }
        },
        Commands::Autostart { action } => match action {
            AutostartAction::Enable => {
                let exe = std::env::current_exe().unwrap_or_else(|_| PathBuf::from("syncbear"));
                match install_autostart_service(&exe) {
                    Ok(unit) => {
                        cfg.autostart_enabled = true;
                        let _ = cfg.save(&cfg_path);
                        println!("Autostart enabled at {}", unit.display());
                    }
                    Err(e) => eprintln!("Failed to enable autostart: {e}"),
                }
            }
            AutostartAction::Disable => {
                match remove_autostart_service() {
                    Ok(()) => {
                        cfg.autostart_enabled = false;
                        let _ = cfg.save(&cfg_path);
                        println!("Autostart disabled");
                    }
                    Err(e) => eprintln!("Failed to disable autostart: {e}"),
                }
            }
            AutostartAction::Status => {
                println!("Config autostart: {} | Unit file: {} (exists: {})",
                    cfg.autostart_enabled,
                    systemd_unit_path().display(),
                    is_autostart_installed(),
                );
            }
        },
        Commands::Daemon { interval_secs } => run_daemon(&cfg, interval_secs),
    }
}
