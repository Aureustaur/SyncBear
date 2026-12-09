use crate::notify::notify_async;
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
    build_driver, cleanup_deselected_local_only, preview_sync_pair_async_with_guard,
    resolve_conflict, run_sync_pair_async_with_options, scan_pair_conflicts, start_pair_watcher,
    AppConfig, BufferPool, ConflictRecord, ConflictResolution, DeletePolicy, DirChild, Endpoint,
    SyncPair, SyncPlanPreview, SyncProgress, SyncReport,
};
use tokio::sync::{mpsc, watch};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PairRunState {
    Idle,
    Syncing,
    Synced,
    Paused,
    Error,
}

#[derive(Debug, Clone)]
pub struct PairRuntimeStatus {
    pub state: PairRunState,
    pub last_message: String,
}

impl Default for PairRuntimeStatus {
    fn default() -> Self {
        Self {
            state: PairRunState::Idle,
            last_message: "Waiting for first sync".into(),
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

#[derive(Debug, Clone, Default)]
pub struct RunnerSnapshot {
    pub global_paused: bool,
    pub syncing_all: bool,
    pub pair_statuses: HashMap<String, PairRuntimeStatus>,
    pub active_progress: HashMap<String, SyncProgress>,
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
    pub preview: PreviewState,
}

#[derive(Debug)]
pub enum RunnerCommand {
    SyncAll,
    SyncPair(String),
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
    NextcloudLoginV2 {
        base_url: String,
    },
    GoogleDriveOAuth {
        client_id: String,
        client_secret: Option<String>,
        account_label: Option<String>,
    },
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
    let initial_snapshot = RunnerSnapshot {
        last_global_msg: "Background runner ready".into(),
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
                let mut _watcher = {
                    let cfg_snap = cfg_clone.read().expect("cfg lock").clone();
                    start_pair_watcher(&cfg_snap.pairs, Duration::from_secs(2), watch_tx.clone()).ok()
                };
                refresh_conflicts(&cfg_clone, &status_tx, &ctx).await;

                let mut ticker = tokio::time::interval(Duration::from_secs(5));
                ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                ticker.tick().await;
                const WATCH_ECHO_COOLDOWN: Duration = Duration::from_secs(4);
                let mut last_run_by_pair: HashMap<String, Instant> = HashMap::new();
                let mut last_finish_by_pair: HashMap<String, Instant> = HashMap::new();

                loop {
                    tokio::select! {
                        _ = ticker.tick() => {
                            let paused = status_tx.borrow().global_paused;
                            if !paused {
                                let cfg_snap = cfg_clone.read().expect("cfg lock").clone();
                                let now = Instant::now();
                                let due_pairs: Vec<SyncPair> = cfg_snap
                                    .pairs
                                    .iter()
                                    .filter(|p| p.enabled)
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
                                    execute_pair_with_status(&cfg_snap, &pair, &status_tx, &ctx).await;
                                    last_finish_by_pair.insert(pair.id.clone(), Instant::now());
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
                                    run_single_pair_by_id(&cfg_clone, &pair_id, &status_tx, &ctx).await;
                                    last_finish_by_pair.insert(pair_id, Instant::now());
                                }
                            }
                        }
                        cmd = cmd_rx.recv() => {
                            match cmd {
                                Some(RunnerCommand::SyncAll) => {
                                    let now = Instant::now();
                                    let enabled_ids: Vec<String> = {
                                        let cfg_snap = cfg_clone.read().expect("cfg lock");
                                        cfg_snap
                                            .pairs
                                            .iter()
                                            .filter(|p| p.enabled)
                                            .map(|p| p.id.clone())
                                            .collect()
                                    };
                                    for id in &enabled_ids {
                                        last_run_by_pair.insert(id.clone(), now);
                                    }
                                    run_all_pairs(&cfg_clone, &status_tx, &ctx).await;
                                    let fin = Instant::now();
                                    for id in enabled_ids {
                                        last_finish_by_pair.insert(id, fin);
                                    }
                                }
                                Some(RunnerCommand::SyncPair(pair_id)) => {
                                    last_run_by_pair.insert(pair_id.clone(), Instant::now());
                                    run_single_pair_by_id(&cfg_clone, &pair_id, &status_tx, &ctx).await;
                                    last_finish_by_pair.insert(pair_id, Instant::now());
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
                                    _watcher = start_pair_watcher(
                                        &cfg_snap.pairs,
                                        Duration::from_secs(2),
                                        watch_tx.clone(),
                                    ).ok();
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

async fn run_all_pairs(
    shared_cfg: &Arc<RwLock<AppConfig>>,
    status_tx: &watch::Sender<RunnerSnapshot>,
    ctx: &egui::Context,
) {
    let cfg_snapshot = shared_cfg.read().expect("cfg lock").clone();
    let enabled_pairs: Vec<SyncPair> = cfg_snapshot
        .pairs
        .iter()
        .filter(|p| p.enabled)
        .cloned()
        .collect();

    if enabled_pairs.is_empty() {
        return;
    }

    status_tx.send_modify(|s| {
        s.syncing_all = true;
        s.last_global_msg = format!("Syncing {} enabled pair(s)...", enabled_pairs.len());
    });
    ctx.request_repaint();

    for pair in enabled_pairs {
        execute_pair_with_status(&cfg_snapshot, &pair, status_tx, ctx).await;
    }

    status_tx.send_modify(|s| {
        s.syncing_all = false;
        s.last_global_msg = "Sync cycle complete".into();
    });
    ctx.request_repaint();
}

async fn run_single_pair_by_id(
    shared_cfg: &Arc<RwLock<AppConfig>>,
    pair_id: &str,
    status_tx: &watch::Sender<RunnerSnapshot>,
    ctx: &egui::Context,
) {
    let cfg_snapshot = shared_cfg.read().expect("cfg lock").clone();
    let Some(pair) = cfg_snapshot.pairs.iter().find(|p| p.id == pair_id).cloned() else {
        return;
    };
    execute_pair_with_status(&cfg_snapshot, &pair, status_tx, ctx).await;
}

async fn execute_pair_with_status(
    cfg: &AppConfig,
    pair: &SyncPair,
    status_tx: &watch::Sender<RunnerSnapshot>,
    ctx: &egui::Context,
) {
    status_tx.send_modify(|s| {
        s.pair_statuses.insert(
            pair.id.clone(),
            PairRuntimeStatus {
                state: PairRunState::Syncing,
                last_message: "Syncing...".into(),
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
        while let Some(prog) = prog_rx.recv().await {
            status_tx_prog.send_modify(|s| {
                s.active_progress.insert(prog.pair_id.clone(), prog);
            });
            ctx_prog.request_repaint();
        }
    });

    let outcome = run_sync_pair_async_with_options(
        db_path,
        pair,
        &pool,
        &cfg.delete_guard,
        Some(prog_tx),
    )
    .await;
    let _ = prog_task.await;

    let has_conflicts = matches!(&outcome, Ok(r) if r.conflicts > 0);
    if cfg.notifications_enabled {
        match &outcome {
            Ok(report) => {
                if let Some(reason) = &report.paused_reason {
                    notify_async(
                        format!("SyncBear Paused: {}", pair.name),
                        reason.clone(),
                        true,
                    );
                } else if report.conflicts > 0 {
                    notify_async(
                        format!("SyncBear Conflict: {}", pair.name),
                        format!(
                            "{} file conflict(s) detected. Open Conflicts tab to resolve.",
                            report.conflicts
                        ),
                        true,
                    );
                }
            }
            Err(err) => {
                notify_async(
                    format!("SyncBear Error: {}", pair.name),
                    err.clone(),
                    true,
                );
            }
        }
    }

    status_tx.send_modify(|s| {
        s.active_progress.remove(&pair.id);
        let runtime = match outcome {
            Ok(report) => status_from_report(&report),
            Err(err) => PairRuntimeStatus {
                state: PairRunState::Error,
                last_message: err,
            },
        };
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

fn status_from_report(r: &SyncReport) -> PairRuntimeStatus {
    if let Some(reason) = &r.paused_reason {
        return PairRuntimeStatus {
            state: PairRunState::Paused,
            last_message: reason.clone(),
        };
    }
    PairRuntimeStatus {
        state: PairRunState::Synced,
        last_message: format!(
            "up={} down={} del={} skip={} conflicts={} ({} B)",
            r.uploaded,
            r.downloaded,
            r.deleted_local + r.deleted_remote,
            r.skipped,
            r.conflicts,
            r.bytes_transferred
        ),
    }
}
