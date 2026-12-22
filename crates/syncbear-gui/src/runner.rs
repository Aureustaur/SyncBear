use crate::accounts;
use crate::notify::{AlertTracker, NotificationMessage, PairAlertKind, notify_async};
use crate::selective::{merge_local_and_remote_children, MergedDirChild};
use eframe::egui;
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use syncbear_core::providers::dropbox::DropboxDriver;
use syncbear_core::providers::gdrive::{oauth2_loopback_sign_in, GoogleDriveDriver};
use syncbear_core::providers::nextcloud::{login_flow_v2_interactive, NextcloudClient};
use syncbear_core::providers::StorageDriver;
use syncbear_core::timeparse::format_utc_compact;
use syncbear_core::{
    build_driver, clear_blocked_deletions, cleanup_deselected_local_only, credentials,
    load_blocked_deletions, preview_sync_pair_async_with_guard, resolve_conflict,
    run_sync_pair_async_with_scan_approved, save_approved_deletions, save_blocked_deletions,
    scan_pair_conflicts, start_pair_watcher, AppConfig, ApprovedDeletions,
    BlockedDeletionsRecord, BufferPool, ConflictRecord, ConflictResolution, DeletePolicy,
    DirChild, Endpoint, LaunchSyncMode, PairWatcherHandle, ScanCounter, SyncPair, SyncPlanPreview,
    SyncProgress, SyncReport,
};
use tokio::sync::{mpsc, watch};

/// Wait this long before the launch syncs start, so the window draws first.
const LAUNCH_DELAY: Duration = Duration::from_secs(2);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PairRunState {
    Idle,
    /// Picked for launch: the short startup pause before the sync begins.
    Starting,
    Syncing,
    Synced,
    Paused,
    /// A run that the user stopped before it finished.
    Cancelled,
    Error,
}

/// What the last finished run did, so a pair can show real feedback while idle.
#[derive(Debug, Clone, Default)]
pub struct LastRun {
    /// UTC stamp, for example `2026-12-10 14:03`.
    pub when: String,
    pub files: usize,
    pub bytes: u64,
}

#[derive(Debug, Clone, Default)]
pub struct BlockedDeletions {
    pub reason: String,
    pub local_paths: Vec<String>,
    pub remote_paths: Vec<String>,
}

#[derive(Debug, Clone)]
pub struct PairRuntimeStatus {
    pub state: PairRunState,
    pub last_message: String,
    pub last_run: Option<LastRun>,
    /// When the current run started, so the bar can count while it scans.
    pub started: Option<Instant>,
    /// Files and bytes the scan has looked at so far in this run.
    pub scan_files: u64,
    pub scan_bytes: u64,
    /// Planned deletions that Delete Guard stopped on the last run.
    pub blocked_deletions: Option<BlockedDeletions>,
}

impl Default for PairRuntimeStatus {
    fn default() -> Self {
        Self {
            state: PairRunState::Idle,
            last_message: "Waiting for first sync".into(),
            last_run: None,
            started: None,
            scan_files: 0,
            scan_bytes: 0,
            blocked_deletions: None,
        }
    }
}

#[derive(Debug, Clone)]
pub struct ActivityEntry {
    pub timestamp: String,
    pub pair_name: String,
    pub level: PairRunState,
    pub message: String,
}

#[derive(Debug, Clone, Default)]
pub struct RemoteBrowseState {
    pub loading: bool,
    pub current_path: String,
    pub dirs: Vec<String>,
    pub error: Option<String>,
}

#[derive(Debug, Clone, Default)]
pub struct SelectiveTreeState {
    pub loading_dirs: HashSet<String>,
    pub cache: HashMap<String, Vec<MergedDirChild>>,
    pub error: Option<String>,
}

#[derive(Debug, Clone, Default)]
pub struct PreviewState {
    pub loading: bool,
    pub pair_id: String,
    pub pair_name: String,
    pub result: Option<Result<SyncPlanPreview, String>>,
}

/// A secret the pair wizard wants to keep in the keyring.
#[derive(Debug, Clone)]
pub enum EndpointSecret {
    Nextcloud {
        url: String,
        user: String,
        password: String,
    },
    WebDav {
        url: String,
        user: String,
        password: String,
    },
    Dropbox {
        token: String,
    },
    GoogleDrive {
        token: String,
    },
}

impl EndpointSecret {
    /// Write the secret with the keyring API. It can block, so only call it
    /// from a worker thread.
    fn store(&self) -> Result<(), String> {
        match self {
            Self::Nextcloud {
                url,
                user,
                password,
            } => credentials::set_nextcloud_password(url, user, password),
            Self::WebDav {
                url,
                user,
                password,
            } => credentials::set_webdav_password(url, user, password),
            Self::Dropbox { token } => credentials::set_dropbox_token(None, token),
            Self::GoogleDrive { token } => credentials::set_gdrive_token(None, token),
        }
    }
}

/// Speed shown on a running pair's bar.
#[derive(Debug, Clone, Copy, Default)]
pub struct PairRate {
    /// Smoothed bytes per second.
    pub bytes_per_sec: f64,
    /// True when bytes moved since the previous sample.
    pub moving: bool,
}

/// Turns the pool byte counter into a speed that drops to zero on a stall.
struct RateTracker {
    last_seen: u64,
    last_move_at: Instant,
    smoothed: f64,
    fade_from: f64,
}

impl RateTracker {
    /// Seconds without bytes before the speed starts to drop.
    const STALL_GRACE: f64 = 2.0;
    /// Seconds the speed takes to reach zero after the grace time.
    const STALL_FADE: f64 = 2.0;

    fn new(now: Instant) -> Self {
        Self {
            last_seen: 0,
            last_move_at: now,
            smoothed: 0.0,
            fade_from: 0.0,
        }
    }

    fn update(&mut self, live: u64, now: Instant) -> PairRate {
        let since_move = now.duration_since(self.last_move_at).as_secs_f64();
        if live > self.last_seen {
            let was_stalled = since_move >= Self::STALL_GRACE;
            // Very close samples would read as a spike, so skip them and count
            // their bytes on the next tick.
            if since_move >= 0.2 && !was_stalled {
                let instant = live.saturating_sub(self.last_seen) as f64 / since_move;
                self.smoothed = if self.smoothed <= 0.0 {
                    instant
                } else {
                    self.smoothed * 0.6 + instant * 0.4
                };
            }
            self.last_seen = live;
            self.last_move_at = now;
            self.fade_from = 0.0;
            return PairRate {
                bytes_per_sec: self.smoothed,
                moving: true,
            };
        }
        if since_move >= Self::STALL_GRACE {
            if self.fade_from <= 0.0 {
                self.fade_from = self.smoothed;
            }
            let part = (since_move - Self::STALL_GRACE) / Self::STALL_FADE;
            self.smoothed = self.fade_from * (1.0 - part).max(0.0);
            if part >= 1.0 {
                self.fade_from = 0.0;
            }
        }
        PairRate {
            bytes_per_sec: self.smoothed,
            moving: false,
        }
    }
}

/// How far a "Resolve all" batch has come, so the window can show it working.
#[derive(Debug, Clone, Default)]
pub struct BulkResolveProgress {
    pub total: usize,
    pub done: usize,
    /// The conflict file the batch is busy with now.
    pub current: String,
}

#[derive(Debug, Clone, Default)]
pub struct RunnerSnapshot {
    pub global_paused: bool,
    pub syncing_all: bool,
    pub pair_statuses: HashMap<String, PairRuntimeStatus>,
    pub active_progress: HashMap<String, SyncProgress>,
    /// Live transfer speed and stall flag, per running pair.
    pub pair_rates: HashMap<String, PairRate>,
    pub activity_log: VecDeque<ActivityEntry>,
    pub last_global_msg: String,
    pub test_connection_result: Option<Result<String, String>>,
    pub testing_connection: bool,
    pub remote_browse: RemoteBrowseState,
    pub selective_tree: SelectiveTreeState,
    pub auth_in_progress: bool,
    pub auth_seq: u64,
    pub auth_result: Option<Result<String, String>>,
    pub nc_login_info: Option<(String, String)>,
    pub conflicts: Vec<ConflictRecord>,
    /// `Some` while a "Resolve all" batch runs.
    pub bulk_resolve: Option<BulkResolveProgress>,
    pub preview: PreviewState,
    /// Keyring answers per account key, filled on a worker thread.
    pub account_secrets: HashMap<String, accounts::SecretState>,
    pub accounts_checking: bool,
    /// Result of the last account action, shown under the Accounts card.
    pub account_note: Option<String>,
}

#[derive(Debug)]
pub enum RunnerCommand {
    SyncAll,
    SyncPair(String),
    /// Run a pair after the user approved selected blocked deletions.
    ApproveDeletions {
        pair_id: String,
        local_paths: Vec<String>,
        remote_paths: Vec<String>,
    },
    PreviewPair(String),
    ReloadConfig,
    SetPaused(bool),
    ClearActivity,
    TestEndpoint {
        endpoint: Endpoint,
        nc_password: Option<String>,
        gdrive_token: Option<String>,
        dropbox_token: Option<String>,
    },
    ListRemoteDirs {
        endpoint: Endpoint,
        rel_dir: String,
        nc_password: Option<String>,
        gdrive_token: Option<String>,
        dropbox_token: Option<String>,
    },
    ListSelectiveChildren {
        source_endpoint: Endpoint,
        target_endpoint: Endpoint,
        rel_dir: String,
        nc_password: Option<String>,
        gdrive_token: Option<String>,
        dropbox_token: Option<String>,
    },
    ClearSelectiveCache,
    ApplySelectiveLocalCleanup {
        pair_id: String,
        old_excluded: Vec<String>,
        new_excluded: Vec<String>,
    },
    ScanConflicts,
    ResolveConflict {
        record: ConflictRecord,
        resolution: ConflictResolution,
    },
    /// Resolve many conflicts at once, with the choice already made for each.
    ResolveConflicts {
        items: Vec<(ConflictRecord, ConflictResolution)>,
    },
    NextcloudLoginV2 {
        base_url: String,
    },
    GoogleDriveOAuth {
        client_id: String,
        client_secret: Option<String>,
        account_label: Option<String>,
    },
    /// Ask the keyring about these accounts, on a worker thread.
    CheckAccountSecrets {
        accounts: Vec<accounts::AccountRow>,
    },
    /// Save a wizard secret to the keyring, on a worker thread, so a locked
    /// keyring cannot freeze the window.
    StoreEndpointSecret {
        label: String,
        secret: EndpointSecret,
    },
    /// Delete the stored secret for one account, on a worker thread.
    ForgetAccountSecret {
        account: accounts::AccountRow,
    },
    /// Google sign-in for a saved account: the runner reads the OAuth client
    /// from the keyring, so the UI thread never touches it.
    GoogleDriveSignInStored {
        account_label: Option<String>,
    },
    /// Stop a running pair. The transfer stops at its next wait point.
    CancelPair(String),
    Shutdown,
}

pub struct RunnerHandle {
    pub cmd_tx: mpsc::UnboundedSender<RunnerCommand>,
    pub status_rx: watch::Receiver<RunnerSnapshot>,
    pub shared_cfg: Arc<RwLock<AppConfig>>,
}

pub fn spawn_runner(initial_cfg: AppConfig, ctx: egui::Context) -> RunnerHandle {
    let shared_cfg = Arc::new(RwLock::new(initial_cfg.clone()));
    let (cmd_tx, mut cmd_rx) = mpsc::unbounded_channel::<RunnerCommand>();
    let starting_count = launch_pair_ids(&initial_cfg).len();
    let initial_msg = if starting_count == 0 {
        "Background runner ready".to_string()
    } else {
        format!("Starting {starting_count} pair(s)…")
    };
    let initial_snapshot = RunnerSnapshot {
        last_global_msg: initial_msg,
        pair_statuses: initial_pair_statuses(&initial_cfg),
        ..Default::default()
    };
    let (status_tx, status_rx) = watch::channel(initial_snapshot);
    let cfg_clone = Arc::clone(&shared_cfg);

    let worker_threads = initial_cfg.ram_budget.worker_threads.clamp(1, 64);

    std::thread::Builder::new()
        .name("syncbear-runner".into())
        .spawn(move || {
            let rt = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(worker_threads)
                .enable_all()
                .build()
                .expect("failed to build background tokio runtime");

            rt.block_on(async move {
                let (watch_tx, mut watch_rx) = mpsc::unbounded_channel::<String>();
                // Building the watcher walks every folder under the pair roots,
                // which can take a while on a big tree. Keep the handle alive in
                // a slot and do the walk in the background, so it cannot hold up
                // the launch sync.
                let watcher_slot: Arc<std::sync::Mutex<Option<PairWatcherHandle>>> =
                    Arc::new(std::sync::Mutex::new(None));
                {
                    let slot = Arc::clone(&watcher_slot);
                    let pairs = cfg_clone.read().expect("cfg lock").pairs.clone();
                    let tx = watch_tx.clone();
                    tokio::task::spawn_blocking(move || {
                        if let Ok(handle) = start_pair_watcher(&pairs, Duration::from_secs(2), tx) {
                            *slot.lock().expect("watcher slot") = Some(handle);
                        }
                    });
                }
                // The conflict scan can take a long time on a big folder, so run
                // it in the background. It must not hold up the launch sync.
                {
                    let cfg_c = Arc::clone(&cfg_clone);
                    let status_c = status_tx.clone();
                    let ctx_c = ctx.clone();
                    tokio::spawn(async move {
                        refresh_conflicts(&cfg_c, &status_c, &ctx_c).await;
                    });
                }

                let mut ticker = tokio::time::interval(Duration::from_secs(5));
                ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                ticker.tick().await;
                const WATCH_ECHO_COOLDOWN: Duration = Duration::from_secs(4);
                let mut last_run_by_pair: HashMap<String, Instant> = HashMap::new();
                let mut last_finish_by_pair: HashMap<String, Instant> = HashMap::new();
                let alert_tracker = Arc::new(std::sync::Mutex::new(AlertTracker::default()));
                let (done_tx, mut done_rx) = mpsc::unbounded_channel::<String>();
                let mut running: HashMap<String, tokio::task::JoinHandle<()>> = HashMap::new();
                let mut pending_rerun: HashSet<String> = HashSet::new();
                // Pairs still running from the last "Sync All" press.
                let mut sync_all_left: usize = 0;
                let dispatch = SyncDispatch {
                    status_tx: &status_tx,
                    ctx: &ctx,
                    done_tx: &done_tx,
                    alert_tracker: &alert_tracker,
                };

                // The pairs picked for launch start after a short delay, not on
                // the first 5 s tick, so the window can draw first.
                let mut launch_at = Some(tokio::time::Instant::now() + LAUNCH_DELAY);

                loop {
                    tokio::select! {
                        _ = tokio::time::sleep_until(
                            launch_at.unwrap_or_else(tokio::time::Instant::now)
                        ), if launch_at.is_some() => {
                            launch_at = None;
                            start_launch_pairs(
                                &cfg_clone,
                                &dispatch,
                                &mut running,
                                &mut last_run_by_pair,
                            );
                        }
                        maybe_done = done_rx.recv() => {
                            if let Some(done_id) = maybe_done {
                                running.remove(&done_id);
                                let now = Instant::now();
                                last_run_by_pair.insert(done_id.clone(), now);
                                last_finish_by_pair.insert(done_id.clone(), now);
                                if pending_rerun.remove(&done_id) {
                                    last_run_by_pair.insert(done_id.clone(), Instant::now());
                                    start_pair_by_id(
                                        &cfg_clone,
                                        &done_id,
                                        &dispatch,
                                        &mut running,
                                    );
                                } else if sync_all_left > 0 {
                                    sync_all_left -= 1;
                                    if sync_all_left == 0 {
                                        status_tx.send_modify(|s| {
                                            s.syncing_all = false;
                                            s.last_global_msg = "Sync cycle complete".into();
                                        });
                                        ctx.request_repaint();
                                    }
                                }
                            }
                        }
                        _ = ticker.tick() => {
                            let (paused, statuses) = {
                                let snap = status_tx.borrow();
                                (snap.global_paused, snap.pair_statuses.clone())
                            };
                            if !paused {
                                let cfg_snap = cfg_clone.read().expect("cfg lock").clone();
                                let now = Instant::now();
                                let due_pairs: Vec<SyncPair> = cfg_snap
                                    .pairs
                                    .iter()
                                    .filter(|p| p.enabled)
                                    .filter(|p| should_auto_poll_pair(statuses.get(&p.id)))
                                    .filter(|p| {
                                        let interval = Duration::from_secs(p.poll_interval_secs.max(10));
                                        last_run_by_pair
                                            .get(&p.id)
                                            .is_none_or(|prev| now.duration_since(*prev) >= interval)
                                    })
                                    .cloned()
                                    .collect();
                                for pair in due_pairs {
                                    last_run_by_pair.insert(pair.id.clone(), Instant::now());
                                    start_pair_sync(
                                        cfg_snap.clone(),
                                        pair,
                                        &dispatch,
                                        &mut running,
                                        ApprovedDeletions::default(),
                                    );
                                }
                            }
                        }
                        maybe_dirty = watch_rx.recv() => {
                            if let Some(pair_id) = maybe_dirty {
                                let paused = status_tx.borrow().global_paused;
                                let recently_synced = last_finish_by_pair
                                    .get(&pair_id)
                                    .is_some_and(|fin| Instant::now().duration_since(*fin) < WATCH_ECHO_COOLDOWN);
                                if !paused && !recently_synced {
                                    last_run_by_pair.insert(pair_id.clone(), Instant::now());
                                    start_pair_by_id(
                                        &cfg_clone,
                                        &pair_id,
                                        &dispatch,
                                        &mut running,
                                    );
                                }
                            }
                        }
                        cmd = cmd_rx.recv() => {
                            match cmd {
                                Some(RunnerCommand::SyncAll) => {
                                    let now = Instant::now();
                                    let (cfg_snap, pairs): (AppConfig, Vec<SyncPair>) = {
                                        let snap = cfg_clone.read().expect("cfg lock");
                                        (
                                            snap.clone(),
                                            snap.pairs
                                                .iter()
                                                .filter(|p| p.enabled)
                                                .cloned()
                                                .collect(),
                                        )
                                    };
                                    if pairs.is_empty() {
                                        status_tx.send_modify(|s| {
                                            s.last_global_msg =
                                                "No enabled pairs to sync".into();
                                        });
                                        ctx.request_repaint();
                                    } else {
                                        status_tx.send_modify(|s| {
                                            s.syncing_all = true;
                                            s.last_global_msg =
                                                format!("Syncing {} enabled pair(s)...", pairs.len());
                                        });
                                        ctx.request_repaint();
                                        let mut started = 0;
                                        for pair in pairs {
                                            last_run_by_pair.insert(pair.id.clone(), now);
                                            if start_pair_sync(
                                                cfg_snap.clone(),
                                                pair,
                                                &dispatch,
                                                &mut running,
                                                ApprovedDeletions::default(),
                                            ) {
                                                started += 1;
                                            }
                                        }
                                        sync_all_left = started;
                                        if started == 0 {
                                            status_tx.send_modify(|s| {
                                                s.syncing_all = false;
                                                s.last_global_msg =
                                                    "Every enabled pair is already running".into();
                                            });
                                            ctx.request_repaint();
                                        }
                                    }
                                }
                                Some(RunnerCommand::SyncPair(pair_id)) => {
                                    last_run_by_pair.insert(pair_id.clone(), Instant::now());
                                    start_pair_by_id(
                                        &cfg_clone,
                                        &pair_id,
                                        &dispatch,
                                        &mut running,
                                    );
                                }
                                Some(RunnerCommand::ApproveDeletions {
                                    pair_id,
                                    local_paths,
                                    remote_paths,
                                }) => {
                                    let approvals = ApprovedDeletions {
                                        local: local_paths.into_iter().collect(),
                                        remote: remote_paths.into_iter().collect(),
                                    };
                                    let effective_db = {
                                        let snap = cfg_clone.read().expect("cfg lock");
                                        snap.pairs
                                            .iter()
                                            .find(|p| p.id == pair_id)
                                            .and_then(|p| p.db_path_override.clone())
                                            .unwrap_or_else(|| snap.db_path.clone())
                                    };
                                    if let Err(err) = save_approved_deletions(
                                        &effective_db,
                                        &pair_id,
                                        &approvals,
                                    ) {
                                        eprintln!(
                                            "syncbear: could not save approved deletions: {err}"
                                        );
                                    }
                                    last_run_by_pair.insert(pair_id.clone(), Instant::now());
                                    let started = start_pair_by_id_with_approvals(
                                        &cfg_clone,
                                        &pair_id,
                                        &dispatch,
                                        &mut running,
                                        approvals,
                                    );
                                    if !started {
                                        pending_rerun.insert(pair_id);
                                        status_tx.send_modify(|s| {
                                            s.last_global_msg = "Deletions approved — queued to run when current sync finishes".into();
                                        });
                                        ctx.request_repaint();
                                    }
                                }
                                Some(RunnerCommand::CancelPair(pair_id)) => {
                                    let pair_name = cfg_clone
                                        .read()
                                        .expect("cfg lock")
                                        .pairs
                                        .iter()
                                        .find(|p| p.id == pair_id)
                                        .map(|p| p.name.clone())
                                        .unwrap_or_else(|| pair_id.clone());
                                    let stopped = running.remove(&pair_id);
                                    let was_running = stopped.is_some();
                                    if let Some(handle) = stopped {
                                        handle.abort();
                                    }
                                    // A stopped pair never sends its done message,
                                    // so settle the Sync All counter here too.
                                    sync_all_left = sync_all_left.saturating_sub(1);
                                    status_tx.send_modify(|s| {
                                        s.active_progress.remove(&pair_id);
                                        s.pair_rates.remove(&pair_id);
                                        if sync_all_left == 0 {
                                            s.syncing_all = false;
                                        }
                                        let message = if was_running {
                                            "Stopped. Press Sync Now to start again."
                                        } else {
                                            "Nothing to stop: the pair is not running."
                                        };
                                        push_activity(
                                            &mut s.activity_log,
                                            &pair_name,
                                            PairRunState::Cancelled,
                                            message.into(),
                                        );
                                        if was_running {
                                            let blocked_deletions = s
                                                .pair_statuses
                                                .get(&pair_id)
                                                .and_then(|status| status.blocked_deletions.clone());
                                            s.pair_statuses.insert(
                                                pair_id,
                                                PairRuntimeStatus {
                                                    state: PairRunState::Cancelled,
                                                    last_message: message.into(),
                                                    blocked_deletions,
                                                    ..Default::default()
                                                },
                                            );
                                        }
                                    });
                                    ctx.request_repaint();
                                }
                                Some(RunnerCommand::PreviewPair(pair_id)) => {
                                    let (db_path, guard, pair_opt) = {
                                        let cfg_snap = cfg_clone.read().expect("cfg lock");
                                        let p = cfg_snap
                                            .pairs
                                            .iter()
                                            .find(|p| p.id == pair_id)
                                            .cloned();
                                        (
                                            cfg_snap.db_path.clone(),
                                            cfg_snap.delete_guard.clone(),
                                            p,
                                        )
                                    };
                                    if let Some(pair) = pair_opt {
                                        let effective_db = pair
                                            .db_path_override
                                            .as_deref()
                                            .unwrap_or(&db_path)
                                            .to_path_buf();
                                        status_tx.send_modify(|s| {
                                            s.preview = PreviewState {
                                                loading: true,
                                                pair_id: pair.id.clone(),
                                                pair_name: pair.name.clone(),
                                                result: None,
                                            };
                                        });
                                        ctx.request_repaint();
                                        let res = preview_sync_pair_async_with_guard(
                                            &effective_db,
                                            &pair,
                                            &guard,
                                        )
                                        .await;
                                        status_tx.send_modify(|s| {
                                            s.preview.loading = false;
                                            s.preview.result = Some(res);
                                        });
                                        ctx.request_repaint();
                                    }
                                }
                                Some(RunnerCommand::ReloadConfig) => {
                                    let cfg_snap = cfg_clone.read().expect("cfg lock").clone();
                                    let enabled_ids: HashSet<String> = cfg_snap
                                        .pairs
                                        .iter()
                                        .filter(|p| p.enabled)
                                        .map(|p| p.id.clone())
                                        .collect();
                                    alert_tracker
                                        .lock()
                                        .expect("alert tracker")
                                        .sync_pairs(&enabled_ids, cfg_snap.notifications_enabled);
                                    {
                                        let slot = Arc::clone(&watcher_slot);
                                        let pairs = cfg_snap.pairs.clone();
                                        let tx = watch_tx.clone();
                                        tokio::task::spawn_blocking(move || {
                                            if let Ok(handle) =
                                                start_pair_watcher(&pairs, Duration::from_secs(2), tx)
                                            {
                                                *slot.lock().expect("watcher slot") = Some(handle);
                                            }
                                        });
                                    }
                                    refresh_conflicts(&cfg_clone, &status_tx, &ctx).await;
                                }
                                Some(RunnerCommand::SetPaused(paused)) => {
                                    status_tx.send_modify(|s| {
                                        s.global_paused = paused;
                                        s.last_global_msg = if paused {
                                            "Background sync paused".into()
                                        } else {
                                            "Background sync resumed".into()
                                        };
                                    });
                                    ctx.request_repaint();
                                }
                                Some(RunnerCommand::ClearActivity) => {
                                    status_tx.send_modify(|s| s.activity_log.clear());
                                    ctx.request_repaint();
                                }
                                Some(RunnerCommand::TestEndpoint {
                                    endpoint,
                                    nc_password,
                                    gdrive_token,
                                    dropbox_token,
                                }) => {
                                    status_tx.send_modify(|s| {
                                        s.testing_connection = true;
                                        s.test_connection_result = None;
                                    });
                                    ctx.request_repaint();

                                    let res = test_endpoint_with_override(
                                        &endpoint,
                                        nc_password,
                                        gdrive_token,
                                        dropbox_token,
                                    )
                                    .await;
                                    status_tx.send_modify(|s| {
                                        s.testing_connection = false;
                                        s.test_connection_result = Some(res);
                                    });
                                    ctx.request_repaint();
                                }
                                Some(RunnerCommand::ListRemoteDirs {
                                    endpoint,
                                    rel_dir,
                                    nc_password,
                                    gdrive_token,
                                    dropbox_token,
                                }) => {
                                    let clean_path = rel_dir.trim_matches('/').to_string();
                                    status_tx.send_modify(|s| {
                                        s.remote_browse.loading = true;
                                        s.remote_browse.current_path = clean_path.clone();
                                        s.remote_browse.error = None;
                                    });
                                    ctx.request_repaint();

                                    let res = list_remote_with_override(
                                        &endpoint,
                                        &clean_path,
                                        nc_password,
                                        gdrive_token,
                                        dropbox_token,
                                    )
                                    .await;
                                    status_tx.send_modify(|s| {
                                        s.remote_browse.loading = false;
                                        match res {
                                            Ok(dirs) => {
                                                s.remote_browse.dirs = dirs;
                                                s.remote_browse.error = None;
                                            }
                                            Err(err) => {
                                                s.remote_browse.dirs.clear();
                                                s.remote_browse.error = Some(err);
                                            }
                                        }
                                    });
                                    ctx.request_repaint();
                                }
                                Some(RunnerCommand::ClearSelectiveCache) => {
                                    status_tx.send_modify(|s| {
                                        s.selective_tree.loading_dirs.clear();
                                        s.selective_tree.cache.clear();
                                        s.selective_tree.error = None;
                                    });
                                    ctx.request_repaint();
                                }
                                Some(RunnerCommand::ApplySelectiveLocalCleanup {
                                    pair_id,
                                    old_excluded,
                                    new_excluded,
                                }) => {
                                    let (db_path, move_to_trash, pair_opt) = {
                                        let cfg = cfg_clone.read().expect("cfg lock");
                                        let p = cfg
                                            .pairs
                                            .iter()
                                            .find(|p| p.id == pair_id)
                                            .cloned();
                                        (
                                            cfg.db_path.clone(),
                                            cfg.delete_guard.policy != DeletePolicy::PermanentDelete,
                                            p,
                                        )
                                    };
                                    if let Some(pair) = pair_opt {
                                        let res = cleanup_deselected_local_only(
                                            &db_path,
                                            &pair,
                                            &old_excluded,
                                            &new_excluded,
                                            move_to_trash,
                                        )
                                        .await;
                                        status_tx.send_modify(|s| {
                                            s.selective_tree.loading_dirs.clear();
                                            s.selective_tree.cache.clear();
                                            match res {
                                                Ok(rep) => {
                                                    let mut msg = format!(
                                                        "Selective sync: removed {} local file(s) and {} empty folder(s) (server untouched)",
                                                        rep.removed_local_files,
                                                        rep.removed_local_dirs
                                                    );
                                                    if rep.kept_local_only > 0 {
                                                        msg.push_str(&format!(
                                                            ", kept {} local-only file(s)",
                                                            rep.kept_local_only
                                                        ));
                                                    }
                                                    s.last_global_msg = msg.clone();
                                                    push_activity(
                                                        &mut s.activity_log,
                                                        &pair.name,
                                                        PairRunState::Synced,
                                                        msg,
                                                    );
                                                    for w in rep.warnings {
                                                        push_activity(
                                                            &mut s.activity_log,
                                                            &pair.name,
                                                            PairRunState::Paused,
                                                            w,
                                                        );
                                                    }
                                                }
                                                Err(err) => {
                                                    let msg = format!(
                                                        "Selective local cleanup error: {err}"
                                                    );
                                                    s.last_global_msg = msg.clone();
                                                    push_activity(
                                                        &mut s.activity_log,
                                                        &pair.name,
                                                        PairRunState::Error,
                                                        msg,
                                                    );
                                                }
                                            }
                                        });
                                        ctx.request_repaint();
                                    }
                                }
                                Some(RunnerCommand::ListSelectiveChildren {
                                    source_endpoint,
                                    target_endpoint,
                                    rel_dir,
                                    nc_password,
                                    gdrive_token,
                                    dropbox_token,
                                }) => {
                                    let clean_dir = rel_dir.trim_matches('/').to_string();
                                    status_tx.send_modify(|s| {
                                        s.selective_tree.loading_dirs.insert(clean_dir.clone());
                                        s.selective_tree.error = None;
                                    });
                                    ctx.request_repaint();

                                    let local_res = list_dir_children_with_override(
                                        &source_endpoint,
                                        &clean_dir,
                                        None,
                                        None,
                                        None,
                                    )
                                    .await
                                    .unwrap_or_default();
                                    let remote_res = list_dir_children_with_override(
                                        &target_endpoint,
                                        &clean_dir,
                                        nc_password,
                                        gdrive_token,
                                        dropbox_token,
                                    )
                                    .await;
                                    status_tx.send_modify(|s| {
                                        s.selective_tree.loading_dirs.remove(&clean_dir);
                                        match remote_res {
                                            Ok(remote_children) => {
                                                let merged = merge_local_and_remote_children(
                                                    &local_res,
                                                    &remote_children,
                                                );
                                                s.selective_tree.cache.insert(clean_dir, merged);
                                                s.selective_tree.error = None;
                                            }
                                            Err(err) => {
                                                // Still show local children even if remote fetch returned an error.
                                                if !local_res.is_empty() {
                                                    let merged = merge_local_and_remote_children(
                                                        &local_res,
                                                        &[],
                                                    );
                                                    s.selective_tree
                                                        .cache
                                                        .insert(clean_dir, merged);
                                                }
                                                s.selective_tree.error = Some(err);
                                            }
                                        }
                                    });
                                    ctx.request_repaint();
                                }
                                Some(RunnerCommand::NextcloudLoginV2 { base_url }) => {
                                    status_tx.send_modify(|s| {
                                        s.auth_in_progress = true;
                                        s.auth_result = None;
                                    });
                                    ctx.request_repaint();

                                    let res = login_flow_v2_interactive(
                                        &base_url,
                                        Duration::from_secs(180),
                                    )
                                    .await;
                                    status_tx.send_modify(|s| {
                                        s.auth_in_progress = false;
                                        s.auth_seq += 1;
                                        match res {
                                            Ok(info) => {
                                                s.nc_login_info = Some((
                                                    info.server.clone(),
                                                    info.login_name.clone(),
                                                ));
                                                s.auth_result = Some(Ok(format!(
                                                    "Signed in as '{}' (app password stored in keyring)",
                                                    info.login_name
                                                )));
                                            }
                                            Err(err) => {
                                                s.auth_result = Some(Err(err));
                                            }
                                        }
                                    });
                                    ctx.request_repaint();
                                }
                                Some(RunnerCommand::CheckAccountSecrets { accounts: rows }) => {
                                    status_tx.send_modify(|s| s.accounts_checking = true);
                                    ctx.request_repaint();
                                    let secrets = tokio::task::spawn_blocking(move || {
                                        accounts::check_all(rows)
                                    })
                                    .await
                                    .unwrap_or_default();
                                    status_tx.send_modify(|s| {
                                        s.account_secrets = secrets;
                                        s.accounts_checking = false;
                                    });
                                    ctx.request_repaint();
                                }
                                Some(RunnerCommand::StoreEndpointSecret { label, secret }) => {
                                    let outcome =
                                        tokio::task::spawn_blocking(move || secret.store())
                                            .await
                                            .unwrap_or_else(|e| Err(format!("task error: {e}")));
                                    let msg = match outcome {
                                        Ok(()) => {
                                            format!("Saved the {label} secret in the keyring")
                                        }
                                        Err(err) => {
                                            format!("Keyring warning: could not save the {label} secret: {err}")
                                        }
                                    };
                                    status_tx.send_modify(|s| s.last_global_msg = msg);
                                    ctx.request_repaint();
                                }
                                Some(RunnerCommand::ForgetAccountSecret { account }) => {
                                    let label = account.detail.clone();
                                    let outcome = tokio::task::spawn_blocking(move || {
                                        accounts::forget(&account)
                                    })
                                    .await
                                    .unwrap_or_else(|e| Err(format!("task error: {e}")));
                                    let note = match outcome {
                                        Ok(()) => {
                                            format!("Removed the stored secret for {label}.")
                                        }
                                        Err(err) => format!("Could not remove the secret: {err}"),
                                    };
                                    let rows = accounts::collect(
                                        &cfg_clone.read().expect("cfg lock"),
                                    );
                                    let secrets = tokio::task::spawn_blocking(move || {
                                        accounts::check_all(rows)
                                    })
                                    .await
                                    .unwrap_or_default();
                                    status_tx.send_modify(|s| {
                                        s.account_secrets = secrets;
                                        s.account_note = Some(note);
                                    });
                                    ctx.request_repaint();
                                }
                                Some(RunnerCommand::GoogleDriveOAuth {
                                    client_id,
                                    client_secret,
                                    account_label,
                                }) => {
                                    status_tx.send_modify(|s| {
                                        s.auth_in_progress = true;
                                        s.auth_result = None;
                                    });
                                    ctx.request_repaint();

                                    let res = oauth2_loopback_sign_in(
                                        &client_id,
                                        client_secret.as_deref(),
                                        account_label.as_deref(),
                                        Duration::from_secs(180),
                                    )
                                    .await;
                                    status_tx.send_modify(|s| {
                                        s.auth_in_progress = false;
                                        s.auth_seq += 1;
                                        s.auth_result = Some(res);
                                    });
                                    ctx.request_repaint();
                                }
                                Some(RunnerCommand::GoogleDriveSignInStored { account_label }) => {
                                    let label = account_label.clone();
                                    let client = tokio::task::spawn_blocking(move || {
                                        credentials::get_gdrive_oauth_client(label.as_deref())
                                    })
                                    .await
                                    .unwrap_or(None);
                                    match client {
                                        Some((client_id, client_secret)) => {
                                            status_tx.send_modify(|s| {
                                                s.auth_in_progress = true;
                                                s.auth_result = None;
                                            });
                                            ctx.request_repaint();
                                            let res = oauth2_loopback_sign_in(
                                                &client_id,
                                                client_secret.as_deref(),
                                                account_label.as_deref(),
                                                Duration::from_secs(180),
                                            )
                                            .await;
                                            status_tx.send_modify(|s| {
                                                s.auth_in_progress = false;
                                                s.auth_seq += 1;
                                                s.auth_result = Some(res);
                                            });
                                            ctx.request_repaint();
                                        }
                                        None => {
                                            status_tx.send_modify(|s| {
                                                s.account_note = Some(
                                                    "Google Drive needs an OAuth client ID. Open the pair editor, add one, then sign in again."
                                                        .into(),
                                                );
                                            });
                                            ctx.request_repaint();
                                        }
                                    }
                                }
                                Some(RunnerCommand::ScanConflicts) => {
                                    refresh_conflicts(&cfg_clone, &status_tx, &ctx).await;
                                }
                                Some(RunnerCommand::ResolveConflict { record, resolution }) => {
                                    let move_to_trash = {
                                        let cfg = cfg_clone.read().expect("cfg lock");
                                        cfg.delete_guard.policy != DeletePolicy::PermanentDelete
                                    };
                                    let pair_name = record.pair_name.clone();
                                    let res = tokio::task::spawn_blocking(move || {
                                        resolve_conflict(&record, resolution, move_to_trash)
                                    })
                                    .await
                                    .map_err(|e| format!("conflict resolution task panicked: {e}"))
                                    .and_then(|inner| inner);
                                    status_tx.send_modify(|s| match res {
                                        Ok(msg) => {
                                            s.last_global_msg = msg.clone();
                                            push_activity(
                                                &mut s.activity_log,
                                                &pair_name,
                                                PairRunState::Synced,
                                                msg,
                                            );
                                        }
                                        Err(err) => {
                                            let msg = format!("Conflict resolution error: {err}");
                                            s.last_global_msg = msg.clone();
                                            push_activity(
                                                &mut s.activity_log,
                                                &pair_name,
                                                PairRunState::Error,
                                                msg,
                                            );
                                        }
                                    });
                                    refresh_conflicts(&cfg_clone, &status_tx, &ctx).await;
                                }
                                Some(RunnerCommand::ResolveConflicts { items }) => {
                                    let move_to_trash = {
                                        let cfg = cfg_clone.read().expect("cfg lock");
                                        cfg.delete_guard.policy != DeletePolicy::PermanentDelete
                                    };
                                    let count = items.len();
                                    let pair_name = items
                                        .first()
                                        .map(|(rec, _)| rec.pair_name.clone())
                                        .unwrap_or_default();
                                    // Show the batch at once, so the window does not
                                    // look stuck while the files are moved.
                                    status_tx.send_modify(|s| {
                                        s.bulk_resolve = Some(BulkResolveProgress {
                                            total: count,
                                            done: 0,
                                            current: "starting".into(),
                                        });
                                    });
                                    ctx.request_repaint();
                                    let progress = status_tx.clone();
                                    let progress_ctx = ctx.clone();
                                    // One long disk job, so the window keeps drawing.
                                    let (resolved, errors) =
                                        tokio::task::spawn_blocking(move || {
                                            let mut resolved = 0usize;
                                            let mut errors = Vec::new();
                                            for (idx, (record, resolution)) in
                                                items.into_iter().enumerate()
                                            {
                                                let current = record.conflict_rel_path.clone();
                                                match resolve_conflict(
                                                    &record,
                                                    resolution,
                                                    move_to_trash,
                                                ) {
                                                    Ok(_) => resolved += 1,
                                                    Err(err) => errors.push(format!(
                                                        "{}: {err}",
                                                        record.conflict_rel_path
                                                    )),
                                                }
                                                let done = idx + 1;
                                                // Twenty steps are enough for a long
                                                // batch; the last one is always sent.
                                                if done == count || done % 20 == 0 {
                                                    progress.send_modify(|s| {
                                                        s.bulk_resolve =
                                                            Some(BulkResolveProgress {
                                                                total: count,
                                                                done,
                                                                current,
                                                            });
                                                    });
                                                    progress_ctx.request_repaint();
                                                }
                                            }
                                            (resolved, errors)
                                        })
                                        .await
                                        .unwrap_or_else(|err| {
                                            (
                                                0,
                                                vec![format!(
                                                    "conflict resolution task panicked: {err}"
                                                )],
                                            )
                                        });
                                    let (level, msg) =
                                        bulk_resolve_outcome(resolved, count, &errors);
                                    status_tx.send_modify(|s| {
                                        s.bulk_resolve = None;
                                        s.last_global_msg = msg.clone();
                                        push_activity(
                                            &mut s.activity_log,
                                            &pair_name,
                                            level,
                                            msg,
                                        );
                                    });
                                    refresh_conflicts(&cfg_clone, &status_tx, &ctx).await;
                                }
                                Some(RunnerCommand::Shutdown) | None => {
                                    break;
                                }
                            }
                        }
                    }
                }
            });
        })
        .expect("failed to spawn syncbear-runner thread");

    RunnerHandle {
        cmd_tx,
        status_rx,
        shared_cfg,
    }
}

enum OverrideOp {
    TestConnection,
    ListSubdirs(String),
    ListDirChildren(String),
}

enum OverrideResult {
    Text(String),
    Subdirs(Vec<String>),
    Children(Vec<DirChild>),
}

async fn run_endpoint_override(
    endpoint: &Endpoint,
    op: OverrideOp,
    nc_password: Option<String>,
    gdrive_token: Option<String>,
    dropbox_token: Option<String>,
) -> Result<OverrideResult, String> {
    if let (
        Endpoint::Nextcloud {
            base_url,
            remote_path,
            username,
        },
        Some(pw),
    ) = (endpoint, nc_password.as_deref().filter(|p| !p.is_empty()))
    {
        let client = NextcloudClient::with_password(base_url, remote_path, username, pw.to_string())?;
        return match op {
            OverrideOp::TestConnection => Ok(OverrideResult::Text(client.test_connection().await?)),
            OverrideOp::ListSubdirs(rel) => Ok(OverrideResult::Subdirs(client.list_subdirs(&rel).await?)),
            OverrideOp::ListDirChildren(rel) => {
                Ok(OverrideResult::Children(client.list_dir_children(&rel).await?))
            }
        };
    }

    if let (
        Endpoint::WebDav {
            url,
            remote_path,
            username,
        },
        Some(pw),
    ) = (endpoint, nc_password.as_deref().filter(|p| !p.is_empty()))
    {
        let client =
            NextcloudClient::webdav_with_password(url, remote_path, username, pw.to_string())?;
        return match op {
            OverrideOp::TestConnection => Ok(OverrideResult::Text(client.test_connection().await?)),
            OverrideOp::ListSubdirs(rel) => Ok(OverrideResult::Subdirs(client.list_subdirs(&rel).await?)),
            OverrideOp::ListDirChildren(rel) => {
                Ok(OverrideResult::Children(client.list_dir_children(&rel).await?))
            }
        };
    }

    let drv: Box<dyn StorageDriver> = match (endpoint, gdrive_token, dropbox_token) {
        (
            Endpoint::GoogleDrive {
                folder_id,
                remote_path,
                account_label,
            },
            Some(tok),
            _,
        ) if !tok.is_empty() => Box::new(GoogleDriveDriver::with_token(
            folder_id.clone(),
            remote_path.clone(),
            account_label.clone(),
            Some(tok),
        )?),
        (
            Endpoint::Dropbox {
                root_path,
                account_label,
            },
            _,
            Some(tok),
        ) if !tok.is_empty() => Box::new(DropboxDriver::with_token(
            root_path.clone(),
            account_label.clone(),
            Some(tok),
        )),
        _ => build_driver(endpoint)?,
    };

    match op {
        OverrideOp::TestConnection => Ok(OverrideResult::Text(drv.test_connection().await?)),
        OverrideOp::ListSubdirs(rel) => Ok(OverrideResult::Subdirs(drv.list_subdirs(&rel).await?)),
        OverrideOp::ListDirChildren(rel) => {
            Ok(OverrideResult::Children(drv.list_dir_children(&rel).await?))
        }
    }
}

async fn test_endpoint_with_override(
    endpoint: &Endpoint,
    nc_password: Option<String>,
    gdrive_token: Option<String>,
    dropbox_token: Option<String>,
) -> Result<String, String> {
    match run_endpoint_override(
        endpoint,
        OverrideOp::TestConnection,
        nc_password,
        gdrive_token,
        dropbox_token,
    )
    .await?
    {
        OverrideResult::Text(s) => Ok(s),
        _ => unreachable!(),
    }
}

async fn list_remote_with_override(
    endpoint: &Endpoint,
    rel_dir: &str,
    nc_password: Option<String>,
    gdrive_token: Option<String>,
    dropbox_token: Option<String>,
) -> Result<Vec<String>, String> {
    match run_endpoint_override(
        endpoint,
        OverrideOp::ListSubdirs(rel_dir.to_string()),
        nc_password,
        gdrive_token,
        dropbox_token,
    )
    .await?
    {
        OverrideResult::Subdirs(v) => Ok(v),
        _ => unreachable!(),
    }
}

async fn list_dir_children_with_override(
    endpoint: &Endpoint,
    rel_dir: &str,
    nc_password: Option<String>,
    gdrive_token: Option<String>,
    dropbox_token: Option<String>,
) -> Result<Vec<DirChild>, String> {
    match run_endpoint_override(
        endpoint,
        OverrideOp::ListDirChildren(rel_dir.to_string()),
        nc_password,
        gdrive_token,
        dropbox_token,
    )
    .await?
    {
        OverrideResult::Children(v) => Ok(v),
        _ => unreachable!(),
    }
}

/// Start one pair in its own task, so the runner still answers commands while
/// the transfer runs. That is what lets `CancelPair` stop a long sync.
/// Returns false when that pair already runs.
/// Pair ids to start when the app launches: every enabled pair in `All` mode,
/// or only the enabled pairs the user picked in `Selected` mode.
/// Start the pairs picked for launch. Enabled pairs that are not picked are
/// held for one full poll interval, so they do not start on the first tick.
struct SyncDispatch<'a> {
    status_tx: &'a watch::Sender<RunnerSnapshot>,
    ctx: &'a egui::Context,
    done_tx: &'a mpsc::UnboundedSender<String>,
    alert_tracker: &'a Arc<std::sync::Mutex<AlertTracker>>,
}

fn start_launch_pairs(
    cfg_clone: &Arc<RwLock<AppConfig>>,
    dispatch: &SyncDispatch<'_>,
    running: &mut HashMap<String, tokio::task::JoinHandle<()>>,
    last_run_by_pair: &mut HashMap<String, Instant>,
) {
    let cfg_snap = cfg_clone.read().expect("cfg lock").clone();
    let picked: HashSet<String> = launch_pair_ids(&cfg_snap).into_iter().collect();
    let now = Instant::now();
    let mut started = 0usize;
    for pair in cfg_snap.pairs.iter().filter(|p| p.enabled).cloned() {
        last_run_by_pair.insert(pair.id.clone(), now);
        if !picked.contains(&pair.id) {
            continue;
        }
        if start_pair_sync(
            cfg_snap.clone(),
            pair,
            dispatch,
            running,
            ApprovedDeletions::default(),
        ) {
            started += 1;
        }
    }
    if started > 0 {
        dispatch.status_tx.send_modify(|s| {
            s.last_global_msg = format!("Started {started} pair(s) at launch");
        });
        dispatch.ctx.request_repaint();
    }
}

/// Pairs picked for launch say so during the short startup pause, so the
/// window does not look idle while it waits. Pairs with saved blocked
/// deletions keep them visible until a later sync clears them.
fn initial_pair_statuses(cfg: &AppConfig) -> HashMap<String, PairRuntimeStatus> {
    let mut statuses: HashMap<String, PairRuntimeStatus> = launch_pair_ids(cfg)
        .into_iter()
        .map(|id| {
            let status = PairRuntimeStatus {
                state: PairRunState::Starting,
                last_message: "Starting…".into(),
                ..Default::default()
            };
            (id, status)
        })
        .collect();
    for pair in &cfg.pairs {
        let db_path = pair.db_path_override.as_deref().unwrap_or(&cfg.db_path);
        let Ok(Some(record)) = load_blocked_deletions(db_path, &pair.id) else {
            continue;
        };
        let blocked = BlockedDeletions {
            reason: record.reason,
            local_paths: record.local_paths,
            remote_paths: record.remote_paths,
        };
        if let Some(status) = statuses.get_mut(&pair.id) {
            status.blocked_deletions = Some(blocked);
        } else {
            statuses.insert(
                pair.id.clone(),
                PairRuntimeStatus {
                    state: PairRunState::Paused,
                    last_message: blocked.reason.clone(),
                    blocked_deletions: Some(blocked),
                    ..Default::default()
                },
            );
        }
    }
    statuses
}

fn launch_pair_ids(cfg: &AppConfig) -> Vec<String> {
    cfg.pairs
        .iter()
        .filter(|p| p.enabled)
        .filter(|p| cfg.launch_sync == LaunchSyncMode::All || p.start_on_launch)
        .map(|p| p.id.clone())
        .collect()
}

fn start_pair_sync(
    cfg: AppConfig,
    pair: SyncPair,
    dispatch: &SyncDispatch<'_>,
    running: &mut HashMap<String, tokio::task::JoinHandle<()>>,
    approvals: ApprovedDeletions,
) -> bool {
    if running.contains_key(&pair.id) {
        return false;
    }
    // A pair that starts while the app still says "Starting …" would leave
    // that message on screen for the whole run, so name the pair instead.
    let started_name = pair.name.clone();
    dispatch.status_tx.send_modify(|s| {
        if s.last_global_msg.starts_with("Starting ") {
            s.last_global_msg = format!("Syncing {started_name}…");
        }
    });
    let id_for_map = pair.id.clone();
    let id_for_task = pair.id.clone();
    let status = dispatch.status_tx.clone();
    let ctx_task = dispatch.ctx.clone();
    let done = dispatch.done_tx.clone();
    let tracker = Arc::clone(dispatch.alert_tracker);
    let handle = tokio::spawn(async move {
        execute_pair_with_status(&cfg, &pair, &status, &ctx_task, approvals, &tracker).await;
        let _ = done.send(id_for_task);
    });
    running.insert(id_for_map, handle);
    true
}

fn start_pair_by_id(
    shared_cfg: &Arc<RwLock<AppConfig>>,
    pair_id: &str,
    dispatch: &SyncDispatch<'_>,
    running: &mut HashMap<String, tokio::task::JoinHandle<()>>,
) -> bool {
    start_pair_by_id_with_approvals(
        shared_cfg,
        pair_id,
        dispatch,
        running,
        ApprovedDeletions::default(),
    )
}

fn start_pair_by_id_with_approvals(
    shared_cfg: &Arc<RwLock<AppConfig>>,
    pair_id: &str,
    dispatch: &SyncDispatch<'_>,
    running: &mut HashMap<String, tokio::task::JoinHandle<()>>,
    approvals: ApprovedDeletions,
) -> bool {
    let (cfg, pair) = {
        let snap = shared_cfg.read().expect("cfg lock");
        (
            snap.clone(),
            snap.pairs.iter().find(|p| p.id == pair_id).cloned(),
        )
    };
    let Some(pair) = pair else {
        return false;
    };
    start_pair_sync(cfg, pair, dispatch, running, approvals)
}

async fn execute_pair_with_status(
    cfg: &AppConfig,
    pair: &SyncPair,
    status_tx: &watch::Sender<RunnerSnapshot>,
    ctx: &egui::Context,
    approvals: ApprovedDeletions,
    alert_tracker: &Arc<std::sync::Mutex<AlertTracker>>,
) {
    // Keep the blocked list in view while this run works. A finished run
    // replaces it, or clears it when nothing is blocked any more.
    let previous_blocked = status_tx
        .borrow()
        .pair_statuses
        .get(&pair.id)
        .and_then(|status| status.blocked_deletions.clone());
    status_tx.send_modify(|s| {
        s.pair_statuses.insert(
            pair.id.clone(),
            PairRuntimeStatus {
                state: PairRunState::Syncing,
                last_message: "Syncing...".into(),
                started: Some(Instant::now()),
                blocked_deletions: previous_blocked.clone(),
                ..Default::default()
            },
        );
    });
    ctx.request_repaint();

    let pool = match BufferPool::from_budget(&cfg.ram_budget) {
        Ok(p) => p,
        Err(err) => {
            status_tx.send_modify(|s| {
                s.pair_statuses.insert(
                    pair.id.clone(),
                    PairRuntimeStatus {
                        state: PairRunState::Error,
                        last_message: format!("Invalid RAM budget: {err}"),
                        blocked_deletions: previous_blocked.clone(),
                        ..Default::default()
                    },
                );
            });
            ctx.request_repaint();
            return;
        }
    };

    let db_path = pair.db_path_override.as_deref().unwrap_or(&cfg.db_path);
    let (prog_tx, mut prog_rx) = mpsc::unbounded_channel::<SyncProgress>();
    let status_tx_prog = status_tx.clone();
    let ctx_prog = ctx.clone();
    let prog_task = tokio::spawn(async move {
        let mut last_repaint = Instant::now() - Duration::from_secs(1);
        while let Some(prog) = prog_rx.recv().await {
            status_tx_prog.send_modify(|s| {
                s.active_progress.insert(prog.pair_id.clone(), prog);
            });
            if last_repaint.elapsed() >= Duration::from_millis(200) {
                last_repaint = Instant::now();
                ctx_prog.request_repaint();
            }
        }
        ctx_prog.request_repaint();
    });

    // Progress events only arrive per finished file, so sample the pool for
    // live bytes, speed and the time left while a large file moves.
    let pool_live = pool.clone();
    let status_tx_rate = status_tx.clone();
    let ctx_rate = ctx.clone();
    let pair_id_rate = pair.id.clone();
    // The scan can take a while before the first progress event, so the same
    // tick also copies its file and byte counts into the pair status.
    let scan = ScanCounter::new();
    let scan_tick = Arc::clone(&scan);
    let rate_task = tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_millis(500));
        let mut tracker = RateTracker::new(Instant::now());
        loop {
            tick.tick().await;
            let live = pool_live.live_bytes();
            let rate = tracker.update(live, Instant::now());
            let scan_files = scan_tick.files();
            let scan_bytes = scan_tick.bytes();
            status_tx_rate.send_modify(|s| {
                s.pair_rates.insert(pair_id_rate.clone(), rate);
                if let Some(p) = s.active_progress.get_mut(&pair_id_rate) {
                    p.bytes_done = live;
                }
                if let Some(p) = s.pair_statuses.get_mut(&pair_id_rate) {
                    p.scan_files = scan_files;
                    p.scan_bytes = scan_bytes;
                }
            });
            ctx_rate.request_repaint();
        }
    });

    let outcome = run_sync_pair_async_with_scan_approved(
        db_path,
        pair,
        &pool,
        &cfg.delete_guard,
        Some(prog_tx),
        scan,
        &approvals,
    )
    .await;
    let _ = prog_task.await;
    rate_task.abort();

    let has_conflicts = matches!(&outcome, Ok(r) if r.conflicts > 0);
    let pending_notification = {
        let mut tracker = alert_tracker.lock().expect("alert tracker");
        notification_for_outcome(
            &mut tracker,
            &pair.id,
            &pair.name,
            cfg.notifications_enabled,
            &outcome,
        )
    };
    if let Some(msg) = pending_notification {
        notify_async(msg.summary, msg.body, false);
    }

    let runtime = match outcome {
        Ok(report) => {
            let runtime = status_from_report(&report);
            let db_path = pair.db_path_override.as_deref().unwrap_or(&cfg.db_path);
            let result = match &runtime.blocked_deletions {
                Some(blocked) => save_blocked_deletions(
                    db_path,
                    &BlockedDeletionsRecord {
                        pair_id: pair.id.clone(),
                        reason: blocked.reason.clone(),
                        local_paths: blocked.local_paths.clone(),
                        remote_paths: blocked.remote_paths.clone(),
                    },
                ),
                None => clear_blocked_deletions(db_path, &pair.id),
            };
            if let Err(err) = result {
                eprintln!("syncbear: could not save blocked deletions: {err}");
            }
            runtime
        }
        Err(err) => {
            let blocked_deletions = match load_blocked_deletions(db_path, &pair.id) {
                Ok(Some(rec)) => Some(BlockedDeletions {
                    reason: rec.reason,
                    local_paths: rec.local_paths,
                    remote_paths: rec.remote_paths,
                }),
                Ok(None) => None,
                Err(_) => previous_blocked.clone(),
            };
            PairRuntimeStatus {
                state: PairRunState::Error,
                last_message: err,
                blocked_deletions,
                ..Default::default()
            }
        }
    };
    status_tx.send_modify(|s| {
        s.active_progress.remove(&pair.id);
        s.pair_rates.remove(&pair.id);
        push_activity(
            &mut s.activity_log,
            &pair.name,
            runtime.state,
            runtime.last_message.clone(),
        );
        s.pair_statuses.insert(pair.id.clone(), runtime);
    });
    if has_conflicts {
        let pairs = cfg.pairs.clone();
        if let Ok(found) = tokio::task::spawn_blocking(move || {
            pairs
                .iter()
                .flat_map(scan_pair_conflicts)
                .collect::<Vec<_>>()
        })
        .await
        {
            status_tx.send_modify(|s| {
                s.conflicts = found;
            });
        }
    }
    ctx.request_repaint();
}

async fn refresh_conflicts(
    shared_cfg: &Arc<RwLock<AppConfig>>,
    status_tx: &watch::Sender<RunnerSnapshot>,
    ctx: &egui::Context,
) {
    let pairs = shared_cfg.read().expect("cfg lock").pairs.clone();
    let found = tokio::task::spawn_blocking(move || {
        pairs
            .iter()
            .flat_map(scan_pair_conflicts)
            .collect::<Vec<_>>()
    })
    .await
    .unwrap_or_default();
    status_tx.send_modify(|s| {
        s.conflicts = found;
    });
    ctx.request_repaint();
}

/// The activity line and level for a finished "Resolve all" batch.
///
/// The failure count is taken first, so a batch with one failed file is never
/// logged as a success. Joining the details must not empty the list.
fn bulk_resolve_outcome(
    resolved: usize,
    count: usize,
    errors: &[String],
) -> (PairRunState, String) {
    let failed = errors.len();
    if failed == 0 {
        (
            PairRunState::Synced,
            format!("Resolved {resolved} of {count} conflicts"),
        )
    } else {
        (
            PairRunState::Error,
            format!(
                "Resolved {resolved} of {count} conflicts. {failed} failed: {}",
                errors.join("; ")
            ),
        )
    }
}

fn push_activity(
    activity_log: &mut VecDeque<ActivityEntry>,
    pair_name: &str,
    level: PairRunState,
    message: String,
) {
    let now_secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    let stamp = format_utc_compact(now_secs);
    activity_log.push_front(ActivityEntry {
        timestamp: stamp,
        pair_name: pair_name.to_string(),
        level,
        message,
    });
    while activity_log.len() > 100 {
        activity_log.pop_back();
    }
}

fn now_stamp() -> String {
    let now_secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    human_stamp(&format_utc_compact(now_secs))
}

/// `20261210-004416` -> `2026-12-10 00:44`, so the pair card reads easily.
fn human_stamp(compact: &str) -> String {
    let Some((date, time)) = compact.split_once('-') else {
        return compact.to_string();
    };
    if date.len() != 8 || time.len() < 4 {
        return compact.to_string();
    }
    format!(
        "{}-{}-{} {}:{}",
        &date[0..4],
        &date[4..6],
        &date[6..8],
        &time[0..2],
        &time[2..4]
    )
}

fn notification_for_outcome(
    tracker: &mut AlertTracker,
    pair_id: &str,
    pair_name: &str,
    notifications_enabled: bool,
    outcome: &Result<SyncReport, String>,
) -> Option<NotificationMessage> {
    match outcome {
        Ok(report) => {
            if let Some(reason) = &report.paused_reason {
                if !notifications_enabled {
                    return None;
                }
                tracker.record_alert(
                    pair_id,
                    PairAlertKind::Paused,
                    format!("SyncBear Paused: {pair_name}"),
                    reason.clone(),
                )
            } else if !report.planned_delete_local.is_empty()
                || !report.planned_delete_remote.is_empty()
            {
                if notifications_enabled {
                    tracker.retain_paused_without_notify(pair_id);
                }
                None
            } else if report.conflicts > 0 {
                if !notifications_enabled {
                    return None;
                }
                tracker.record_alert(
                    pair_id,
                    PairAlertKind::Conflict,
                    format!("SyncBear Conflict: {pair_name}"),
                    format!(
                        "{} file conflict(s) detected. Open Conflicts tab to resolve.",
                        report.conflicts
                    ),
                )
            } else {
                tracker.clear_pair(pair_id);
                None
            }
        }
        Err(err) => {
            if !notifications_enabled {
                return None;
            }
            tracker.record_alert(
                pair_id,
                PairAlertKind::Error,
                format!("SyncBear Error: {pair_name}"),
                err.clone(),
            )
        }
    }
}

fn should_auto_poll_pair(status: Option<&PairRuntimeStatus>) -> bool {
    !matches!(
        status,
        Some(s) if s.state == PairRunState::Paused && s.blocked_deletions.is_some()
    )
}

fn status_from_report(r: &SyncReport) -> PairRuntimeStatus {
    let blocked_deletions = if r.planned_delete_local.is_empty()
        && r.planned_delete_remote.is_empty()
    {
        None
    } else {
        Some(BlockedDeletions {
            reason: r.paused_reason.clone().unwrap_or_else(|| {
                format!(
                    "Delete Guard blocked {} planned deletion(s)",
                    r.planned_delete_local.len() + r.planned_delete_remote.len()
                )
            }),
            local_paths: r.planned_delete_local.clone(),
            remote_paths: r.planned_delete_remote.clone(),
        })
    };
    if let Some(reason) = &r.paused_reason {
        return PairRuntimeStatus {
            state: PairRunState::Paused,
            last_message: reason.clone(),
            blocked_deletions,
            ..Default::default()
        };
    }
    if let Some(blocked) = &blocked_deletions {
        return PairRuntimeStatus {
            state: PairRunState::Paused,
            last_message: blocked.reason.clone(),
            blocked_deletions,
            ..Default::default()
        };
    }
    PairRuntimeStatus {
        state: PairRunState::Synced,
        last_run: Some(LastRun {
            when: now_stamp(),
            files: r.total_transferred_files(),
            bytes: r.bytes_transferred,
        }),
        last_message: format!(
            "up={} down={} del={} skip={} conflicts={} ({} B)",
            r.uploaded,
            r.downloaded,
            r.deleted_local + r.deleted_remote,
            r.skipped,
            r.conflicts,
            r.bytes_transferred
        ),
        started: None,
        blocked_deletions,
        ..Default::default()
    }
}

#[cfg(test)]
mod rate_tests {
    use super::*;
    use std::time::Duration;

    fn at(base: Instant, ms: u64) -> Instant {
        base + Duration::from_millis(ms)
    }

    #[test]
    fn speed_holds_a_moment_then_fades_to_zero() {
        let base = Instant::now();
        let mut tracker = RateTracker::new(base);

        // Nothing moved yet, so there is no speed.
        let idle = tracker.update(0, at(base, 500));
        assert_eq!(idle.bytes_per_sec, 0.0);
        assert!(!idle.moving);

        // 64 KiB in one second.
        let moving = tracker.update(64 * 1024, at(base, 1000));
        assert!(moving.moving);
        assert!((moving.bytes_per_sec - 65_536.0).abs() < 1.0, "{moving:?}");

        // Half a second with no bytes: the time left is no longer true.
        let stalled = tracker.update(64 * 1024, at(base, 1500));
        assert!(!stalled.moving);
        assert_eq!(stalled.bytes_per_sec, moving.bytes_per_sec);

        // At the end of the grace time the speed is still there.
        let late = tracker.update(64 * 1024, at(base, 3000));
        assert!(late.bytes_per_sec > 65_000.0, "{late:?}");

        // Then it drops by half and reaches zero.
        let half = tracker.update(64 * 1024, at(base, 4000));
        assert!((half.bytes_per_sec - 32_768.0).abs() < 32.0, "{half:?}");
        let gone = tracker.update(64 * 1024, at(base, 5000));
        assert_eq!(gone.bytes_per_sec, 0.0);
    }

    #[test]
    fn speed_returns_when_bytes_move_again() {
        let base = Instant::now();
        let mut tracker = RateTracker::new(base);
        tracker.update(64 * 1024, at(base, 1000));
        tracker.update(64 * 1024, at(base, 5000));
        assert_eq!(tracker.update(64 * 1024, at(base, 5000)).bytes_per_sec, 0.0);

        let again = tracker.update(128 * 1024, at(base, 6000));
        assert!(again.moving);
        let measured = tracker.update(192 * 1024, at(base, 7000));
        assert!(measured.bytes_per_sec > 60_000.0, "{measured:?}");
    }
}

#[cfg(test)]
mod launch_tests {
    use super::{launch_pair_ids, AppConfig, Endpoint, LaunchSyncMode, SyncPair};
    use std::path::PathBuf;
    use syncbear_core::SyncDirection;

    fn pair(id: &str, enabled: bool, start_on_launch: bool) -> SyncPair {
        SyncPair {
            id: id.into(),
            name: id.into(),
            enabled,
            direction: SyncDirection::Bidirectional,
            source: Endpoint::Local {
                path: PathBuf::from("/tmp/src"),
            },
            target: Endpoint::Local {
                path: PathBuf::from("/tmp/dst"),
            },
            db_path_override: None,
            ignore_patterns: Vec::new(),
            excluded_paths: Vec::new(),
            poll_interval_secs: 60,
            start_on_launch,
        }
    }

    #[test]
    fn all_mode_starts_every_enabled_pair() {
        let cfg = AppConfig {
            pairs: vec![
                pair("a", true, true),
                pair("b", true, false),
                pair("off", false, true),
            ],
            launch_sync: LaunchSyncMode::All,
            ..AppConfig::default()
        };
        assert_eq!(launch_pair_ids(&cfg), vec!["a".to_string(), "b".to_string()]);
    }

    #[test]
    fn selected_mode_starts_only_the_picked_pairs() {
        let cfg = AppConfig {
            pairs: vec![
                pair("a", true, true),
                pair("b", true, false),
                pair("off", false, true),
            ],
            launch_sync: LaunchSyncMode::Selected,
            ..AppConfig::default()
        };
        // Only the picked pair starts: "b" is not picked, "off" is disabled.
        assert_eq!(launch_pair_ids(&cfg), vec!["a".to_string()]);
    }
}

#[cfg(test)]
mod blocked_persistence_tests {
    use super::{
        initial_pair_statuses, AppConfig, Endpoint, LaunchSyncMode, PairRunState, SyncPair,
    };
    use std::path::PathBuf;
    use syncbear_core::{
        clear_blocked_deletions, save_blocked_deletions, BlockedDeletionsRecord, SyncDirection,
    };

    #[test]
    fn saved_blocked_deletions_come_back_at_startup_until_cleared() {
        let root = std::env::temp_dir().join(format!(
            "syncbear-gui-blocked-persist-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();
        let db = root.join("state.db");
        let pair = SyncPair {
            id: "p1".into(),
            name: "P1".into(),
            enabled: true,
            direction: SyncDirection::Bidirectional,
            source: Endpoint::Local {
                path: PathBuf::from("/tmp/src"),
            },
            target: Endpoint::Local {
                path: PathBuf::from("/tmp/dst"),
            },
            db_path_override: None,
            ignore_patterns: Vec::new(),
            excluded_paths: Vec::new(),
            poll_interval_secs: 60,
            start_on_launch: false,
        };
        let cfg = AppConfig {
            db_path: db.clone(),
            pairs: vec![pair],
            launch_sync: LaunchSyncMode::Selected,
            ..AppConfig::default()
        };
        save_blocked_deletions(
            &db,
            &BlockedDeletionsRecord {
                pair_id: "p1".into(),
                reason: "Delete Guard triggered".into(),
                local_paths: vec!["Docs/a.txt".into()],
                remote_paths: vec!["Docs/b.txt".into()],
            },
        )
        .unwrap();

        let statuses = initial_pair_statuses(&cfg);
        let status = statuses.get("p1").expect("blocked deletions should load");
        assert_eq!(status.state, PairRunState::Paused);
        assert_eq!(status.last_message, "Delete Guard triggered");
        let blocked = status.blocked_deletions.as_ref().unwrap();
        assert_eq!(blocked.local_paths, vec!["Docs/a.txt".to_string()]);
        assert_eq!(blocked.remote_paths, vec!["Docs/b.txt".to_string()]);

        clear_blocked_deletions(&db, "p1").unwrap();
        assert!(!initial_pair_statuses(&cfg).contains_key("p1"));
        let _ = std::fs::remove_dir_all(&root);
    }
}

#[cfg(test)]
mod stamp_tests {
    use super::human_stamp;

    #[test]
    fn compact_stamp_becomes_readable() {
        assert_eq!(human_stamp("20261210-004416"), "2026-12-10 00:44");
    }

    #[test]
    fn an_unexpected_stamp_is_kept() {
        assert_eq!(human_stamp("now"), "now");
    }
}

#[cfg(test)]
mod bulk_outcome_tests {
    use super::{bulk_resolve_outcome, PairRunState};

    #[test]
    fn a_partly_failed_batch_is_logged_as_an_error() {
        let errors = vec!["a.txt: Conflict file gone".to_string()];
        let (level, msg) = bulk_resolve_outcome(2, 3, &errors);
        assert_eq!(level, PairRunState::Error);
        assert!(msg.contains("Resolved 2 of 3 conflicts"), "{msg}");
        assert!(msg.contains("1 failed"), "{msg}");
        assert!(msg.contains("a.txt: Conflict file gone"), "{msg}");
    }

    #[test]
    fn a_clean_batch_is_logged_as_a_success() {
        let (level, msg) = bulk_resolve_outcome(3, 3, &[]);
        assert_eq!(level, PairRunState::Synced);
        assert_eq!(msg, "Resolved 3 of 3 conflicts");
    }
}

#[cfg(test)]
mod notification_tests {
    use super::{notification_for_outcome, AlertTracker};
    use syncbear_core::SyncReport;

    fn report() -> SyncReport {
        SyncReport {
            pair_id: "p1".into(),
            pair_name: "Docs".into(),
            uploaded: 0,
            downloaded: 0,
            deleted_local: 0,
            deleted_remote: 0,
            skipped: 0,
            conflicts: 0,
            bytes_transferred: 0,
            paused_reason: None,
            warnings: Vec::new(),
            planned_delete_local: Vec::new(),
            planned_delete_remote: Vec::new(),
        }
    }

    #[test]
    fn repeated_paused_reason_fires_once() {
        let mut tracker = AlertTracker::default();
        let mut r = report();
        r.paused_reason = Some("Delete Guard triggered".into());

        assert!(notification_for_outcome(&mut tracker, "p1", "Docs", true, &Ok(r.clone())).is_some());
        assert!(notification_for_outcome(&mut tracker, "p1", "Docs", true, &Ok(r)).is_none());
    }

    #[test]
    fn partial_deletion_approval_keeps_paused_state_quietly() {
        let mut tracker = AlertTracker::default();
        let mut paused = report();
        paused.paused_reason = Some("Delete Guard triggered".into());
        assert!(notification_for_outcome(&mut tracker, "p1", "Docs", true, &Ok(paused.clone())).is_some());

        let mut partial = report();
        partial.planned_delete_local.push("old.txt".into());
        assert!(notification_for_outcome(&mut tracker, "p1", "Docs", true, &Ok(partial)).is_none());

        assert!(notification_for_outcome(&mut tracker, "p1", "Docs", true, &Ok(paused)).is_none());
    }

    #[test]
    fn clean_sync_clears_state_so_future_alert_fires_once_again() {
        let mut tracker = AlertTracker::default();
        let err = Err("network down".to_string());
        assert!(notification_for_outcome(&mut tracker, "p1", "Docs", true, &err).is_some());
        assert!(notification_for_outcome(&mut tracker, "p1", "Docs", true, &err).is_none());

        assert!(notification_for_outcome(&mut tracker, "p1", "Docs", true, &Ok(report())).is_none());
        assert!(notification_for_outcome(&mut tracker, "p1", "Docs", true, &err).is_some());
        assert!(notification_for_outcome(&mut tracker, "p1", "Docs", true, &err).is_none());
    }

    #[test]
    fn disabled_notifications_suppress_alerts_and_still_clear_on_clean_sync() {
        let mut tracker = AlertTracker::default();
        let err = Err("network down".to_string());
        assert!(notification_for_outcome(&mut tracker, "p1", "Docs", true, &err).is_some());
        assert!(notification_for_outcome(&mut tracker, "p1", "Docs", false, &Ok(report())).is_none());
        assert!(notification_for_outcome(&mut tracker, "p1", "Docs", false, &err).is_none());
        assert!(notification_for_outcome(&mut tracker, "p1", "Docs", true, &err).is_some());
    }
}

#[cfg(test)]
mod auto_poll_tests {
    use super::{should_auto_poll_pair, BlockedDeletions, PairRunState, PairRuntimeStatus};

    #[test]
    fn paused_pair_with_blocked_deletions_is_not_auto_polled() {
        let paused_blocked = PairRuntimeStatus {
            state: PairRunState::Paused,
            blocked_deletions: Some(BlockedDeletions {
                reason: "Delete Guard triggered".into(),
                local_paths: vec!["a.txt".into()],
                remote_paths: vec![],
            }),
            ..Default::default()
        };
        assert!(!should_auto_poll_pair(Some(&paused_blocked)));
    }

    #[test]
    fn other_states_continue_to_auto_poll() {
        assert!(should_auto_poll_pair(None));
        let synced = PairRuntimeStatus {
            state: PairRunState::Synced,
            ..Default::default()
        };
        assert!(should_auto_poll_pair(Some(&synced)));
        let paused_without_blocked = PairRuntimeStatus {
            state: PairRunState::Paused,
            blocked_deletions: None,
            ..Default::default()
        };
        assert!(should_auto_poll_pair(Some(&paused_without_blocked)));
        let errored = PairRuntimeStatus {
            state: PairRunState::Error,
            blocked_deletions: Some(BlockedDeletions::default()),
            ..Default::default()
        };
        assert!(should_auto_poll_pair(Some(&errored)));
    }
}
