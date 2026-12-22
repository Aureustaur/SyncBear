use crate::listing_cache::ListingCache;
use crate::providers::{build_driver, build_driver_cached, FileEntry, StorageDriver};
use crate::{
    clear_approved_deletions, conflict_path_for, delete_file_state, is_conflict_copy_path,
    is_path_excluded, load_approved_deletions, load_pair_file_states, normalize_rel_path,
    now_epoch_secs, open_state_db, prune_blocked_deletions, remove_approved_deletion,
    upsert_synced_state, ApprovedDeletions, BaselineState, BufferPool, DeleteGuardConfig,
    DeletePolicy, RamBudget, ScanCounter, SyncDirection, SyncPair, SyncReport,
};
use std::collections::{BTreeSet, HashMap, HashSet};
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use tokio::sync::mpsc;
use tokio::task::JoinSet;
use tracing::{debug, info, warn};

/// Live transfer progress emitted during an active sync run.
#[derive(Debug, Clone, Default)]
pub struct SyncProgress {
    pub pair_id: String,
    pub current_file: String,
    pub files_done: usize,
    pub files_total: usize,
    pub bytes_done: u64,
    pub bytes_total: u64,
}

/// Planned operations produced by a dry-run without modifying files or SQLite state.
#[derive(Debug, Default, Clone)]
pub struct SyncPlanPreview {
    pub pair_id: String,
    pub pair_name: String,
    pub paused_reason: Option<String>,
    pub uploads: Vec<String>,
    pub downloads: Vec<String>,
    pub delete_local: Vec<String>,
    pub delete_remote: Vec<String>,
    pub conflicts: Vec<String>,
    /// Conflict candidates with the same size on both sides. The run reads
    /// them and makes no copy when the bytes match. A preview reads nothing,
    /// so it lists them here instead of calling them conflicts.
    pub maybe_identical: Vec<String>,
    pub skipped: usize,
    pub warnings: Vec<String>,
}

struct PlannedPair {
    src_driver: Arc<Box<dyn StorageDriver>>,
    dst_driver: Arc<Box<dyn StorageDriver>>,
    metadata_ops: Vec<EngineOp>,
    transfer_ops: Vec<EngineOp>,
    report: SyncReport,
}

#[derive(Debug, Clone)]
enum EngineOp {
    Upload {
        rel_path: String,
        src_entry: FileEntry,
        dst_existing: Option<FileEntry>,
    },
    Download {
        rel_path: String,
        dst_entry: FileEntry,
        src_existing: Option<FileEntry>,
    },
    ConflictCopyAndSync {
        rel_path: String,
        winner_is_src: bool,
        src_entry: FileEntry,
        dst_entry: FileEntry,
        conflict_rel: String,
    },
    DeleteLocal {
        rel_path: String,
        existing: FileEntry,
    },
    DeleteRemote {
        rel_path: String,
        existing: FileEntry,
    },
    RefreshBaseline {
        rel_path: String,
        local_size: i64,
        local_mtime: i64,
        remote_size: i64,
        remote_mtime_ms: i64,
        remote_etag: Option<String>,
    },
    PruneBaseline {
        rel_path: String,
    },
}

enum ExecutedEngineOp {
    Uploaded {
        rel_path: String,
        bytes: u64,
        local_size: i64,
        local_mtime: i64,
        remote_size: i64,
        remote_mtime_ms: i64,
        remote_etag: Option<String>,
    },
    Downloaded {
        rel_path: String,
        bytes: u64,
        local_size: i64,
        local_mtime: i64,
        remote_size: i64,
        remote_mtime_ms: i64,
        remote_etag: Option<String>,
    },
    ConflictResolved {
        rel_path: String,
        bytes: u64,
        local_size: i64,
        local_mtime: i64,
        remote_size: i64,
        remote_mtime_ms: i64,
        remote_etag: Option<String>,
    },
    DeletedLocal {
        rel_path: String,
    },
    DeletedRemote {
        rel_path: String,
    },
}

fn baseline_synced(b: &BaselineState) -> Option<&BaselineState> {
    if b.status == "synced" && b.local_size.is_some() && b.remote_size.is_some() {
        Some(b)
    } else {
        None
    }
}

fn matches_src_baseline(src: &FileEntry, base: &BaselineState) -> bool {
    base.local_size == Some(src.size)
        && base
            .local_mtime
            .is_some_and(|mt| (mt - src.mtime_ms / 1000).abs() <= 2)
}

fn matches_dst_baseline(dst: &FileEntry, base: &BaselineState) -> bool {
    if base.remote_size != Some(dst.size) {
        return false;
    }
    if let (Some(b_etag), Some(d_etag)) = (&base.remote_etag, &dst.etag)
        && b_etag == d_etag
    {
        return true;
    }
    base.remote_mtime_ms
        .is_some_and(|ms| (ms / 1000 - dst.mtime_ms / 1000).abs() <= 2)
}

fn entries_identical(src: &FileEntry, dst: &FileEntry) -> bool {
    src.size == dst.size && (src.mtime_ms / 1000 - dst.mtime_ms / 1000).abs() <= 2
}

/// The op for a file that changed on both sides.
///
/// A conflict copy costs the user time, so make one only when the two files
/// really differ. Equal content just records the state and leaves the pair
/// alone. A preview passes no pool, so it reads nothing and keeps the
/// conflict op; it lists those files under `maybe_identical` instead.
#[allow(clippy::too_many_arguments)]
async fn conflict_op(
    src_drv: &dyn StorageDriver,
    dst_drv: &dyn StorageDriver,
    rel: &str,
    src: &FileEntry,
    dst: &FileEntry,
    winner_is_src: bool,
    now: u64,
    pool: Option<&BufferPool>,
) -> EngineOp {
    if let Some(pool) = pool
        && same_content(src_drv, dst_drv, src, dst, pool).await
    {
        return EngineOp::RefreshBaseline {
            rel_path: rel.to_string(),
            local_size: src.size,
            local_mtime: src.mtime_ms / 1000,
            remote_size: dst.size,
            remote_mtime_ms: dst.mtime_ms,
            remote_etag: dst.etag.clone(),
        };
    }
    EngineOp::ConflictCopyAndSync {
        rel_path: rel.to_string(),
        winner_is_src,
        src_entry: src.clone(),
        dst_entry: dst.clone(),
        conflict_rel: conflict_rel_for(rel, now),
    }
}

/// True when both sides read as the same bytes.
///
/// A remote side is fetched to a temporary file first, so the check costs one
/// read per side. It runs only where a conflict copy would be made.
async fn same_content(
    src_drv: &dyn StorageDriver,
    dst_drv: &dyn StorageDriver,
    src: &FileEntry,
    dst: &FileEntry,
    pool: &BufferPool,
) -> bool {
    if src.size != dst.size || src.size < 0 {
        return false;
    }
    let (src_path, src_tmp) = match materialize_from_driver(src_drv, src, pool).await {
        Ok(side) => side,
        Err(err) => {
            warn!(rel = %src.rel_path, error = %err, "Could not read a file to compare it");
            return false;
        }
    };
    let (dst_path, dst_tmp) = match materialize_from_driver(dst_drv, dst, pool).await {
        Ok(side) => side,
        Err(err) => {
            warn!(rel = %dst.rel_path, error = %err, "Could not read a file to compare it");
            if let Some(tmp) = src_tmp {
                let _ = tokio::fs::remove_file(tmp).await;
            }
            return false;
        }
    };
    let same = files_equal(&src_path, &dst_path).await;
    if let Some(tmp) = src_tmp {
        let _ = tokio::fs::remove_file(tmp).await;
    }
    if let Some(tmp) = dst_tmp {
        let _ = tokio::fs::remove_file(tmp).await;
    }
    same
}

/// Compare two local files in 64 KiB steps and stop at the first difference.
async fn files_equal(a: &Path, b: &Path) -> bool {
    use tokio::io::AsyncReadExt;
    const STEP: usize = 64 * 1024;
    let (mut fa, mut fb) = match (tokio::fs::File::open(a).await, tokio::fs::File::open(b).await) {
        (Ok(fa), Ok(fb)) => (fa, fb),
        _ => return false,
    };
    let mut buf_a = vec![0u8; STEP];
    let mut buf_b = vec![0u8; STEP];
    loop {
        let n = match fa.read(&mut buf_a).await {
            Ok(n) => n,
            Err(_) => return false,
        };
        let m = match fb.read(&mut buf_b).await {
            Ok(m) => m,
            Err(_) => return false,
        };
        if n != m || buf_a[..n] != buf_b[..m] {
            return false;
        }
        if n == 0 {
            return true;
        }
    }
}

/// The relative path of a new conflict copy, always with `/` separators.
///
/// A path built on Windows carries `\`, and the sync layer rejects that.
fn conflict_rel_for(rel: &str, now: u64) -> String {
    conflict_path_for(Path::new(rel), now)
        .to_string_lossy()
        .replace('\\', "/")
}

/// Blocking entrypoint executing any `SyncPair` across any `StorageDriver` endpoints.
pub fn run_sync_pair(
    db_path: &Path,
    pair: &SyncPair,
    budget: &RamBudget,
) -> Result<SyncReport, String> {
    run_sync_pair_with_guard(db_path, pair, budget, &DeleteGuardConfig::default())
}

/// Blocking entrypoint executing any `SyncPair` with an explicit `DeleteGuardConfig`.
pub fn run_sync_pair_with_guard(
    db_path: &Path,
    pair: &SyncPair,
    budget: &RamBudget,
    guard: &DeleteGuardConfig,
) -> Result<SyncReport, String> {
    let pool = BufferPool::from_budget(budget)?;
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(budget.worker_threads)
        .enable_all()
        .build()
        .map_err(|e| format!("failed to build tokio runtime: {e}"))?;
    rt.block_on(run_sync_pair_async_with_options(
        db_path, pair, &pool, guard, None,
    ))
}

/// Blocking entrypoint that lets selected blocked deletions run.
pub fn run_sync_pair_with_guard_and_approvals(
    db_path: &Path,
    pair: &SyncPair,
    budget: &RamBudget,
    guard: &DeleteGuardConfig,
    approvals: &ApprovedDeletions,
) -> Result<SyncReport, String> {
    let pool = BufferPool::from_budget(budget)?;
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(budget.worker_threads)
        .enable_all()
        .build()
        .map_err(|e| format!("failed to build tokio runtime: {e}"))?;
    rt.block_on(run_sync_pair_async_with_scan_approved(
        db_path,
        pair,
        &pool,
        guard,
        None,
        ScanCounter::new(),
        approvals,
    ))
}

/// Async entrypoint executing any `SyncPair` bounded by `BufferPool`.
pub async fn run_sync_pair_async(
    db_path: &Path,
    pair: &SyncPair,
    pool: &BufferPool,
) -> Result<SyncReport, String> {
    run_sync_pair_async_with_options(db_path, pair, pool, &DeleteGuardConfig::default(), None).await
}

/// Blocking dry-run preview returning planned sync actions without modifying files or SQLite.
pub fn preview_sync_pair(
    db_path: &Path,
    pair: &SyncPair,
    budget: &RamBudget,
) -> Result<SyncPlanPreview, String> {
    preview_sync_pair_with_guard(db_path, pair, budget, &DeleteGuardConfig::default())
}

/// Blocking dry-run preview honoring `DeleteGuardConfig`.
pub fn preview_sync_pair_with_guard(
    db_path: &Path,
    pair: &SyncPair,
    budget: &RamBudget,
    guard: &DeleteGuardConfig,
) -> Result<SyncPlanPreview, String> {
    budget.validate()?;
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(budget.worker_threads)
        .enable_all()
        .build()
        .map_err(|e| format!("failed to build tokio runtime: {e}"))?;
    rt.block_on(preview_sync_pair_async_with_guard(db_path, pair, guard))
}

/// Async dry-run preview returning planned sync actions without modifying files or SQLite.
pub async fn preview_sync_pair_async(
    db_path: &Path,
    pair: &SyncPair,
) -> Result<SyncPlanPreview, String> {
    preview_sync_pair_async_with_guard(db_path, pair, &DeleteGuardConfig::default()).await
}

/// Async dry-run preview honoring `DeleteGuardConfig`.
pub async fn preview_sync_pair_async_with_guard(
    db_path: &Path,
    pair: &SyncPair,
    guard: &DeleteGuardConfig,
) -> Result<SyncPlanPreview, String> {
    // A preview reads no file content, so it needs no buffer pool.
    let planned = plan_pair_ops(db_path, pair, true, None, None).await?;
    let (filtered_ops, mut report) = apply_delete_guard(
        planned.transfer_ops,
        planned.report,
        guard,
        &ApprovedDeletions::default(),
    );
    let mut preview = SyncPlanPreview {
        pair_id: pair.id.clone(),
        pair_name: pair.name.clone(),
        paused_reason: report.paused_reason.take(),
        delete_local: std::mem::take(&mut report.planned_delete_local),
        delete_remote: std::mem::take(&mut report.planned_delete_remote),
        skipped: report.skipped,
        warnings: report.warnings,
        ..Default::default()
    };
    for op in filtered_ops {
        match op {
            EngineOp::Upload { rel_path, .. } => preview.uploads.push(rel_path),
            EngineOp::Download { rel_path, .. } => preview.downloads.push(rel_path),
            EngineOp::DeleteLocal { rel_path, .. } => preview.delete_local.push(rel_path),
            EngineOp::DeleteRemote { rel_path, .. } => preview.delete_remote.push(rel_path),
            EngineOp::ConflictCopyAndSync {
                rel_path,
                src_entry,
                dst_entry,
                ..
            } => {
                // Only equal sizes can turn out to be the same bytes, so the
                // preview can name them without reading anything.
                if src_entry.size == dst_entry.size && src_entry.size >= 0 {
                    preview.maybe_identical.push(rel_path);
                } else {
                    preview.conflicts.push(rel_path);
                }
            }
            EngineOp::RefreshBaseline { .. } | EngineOp::PruneBaseline { .. } => {}
        }
    }
    Ok(preview)
}

/// Async entrypoint executing any `SyncPair` with optional live progress reporting.
pub async fn run_sync_pair_async_with_progress(
    db_path: &Path,
    pair: &SyncPair,
    pool: &BufferPool,
    progress_tx: Option<mpsc::UnboundedSender<SyncProgress>>,
) -> Result<SyncReport, String> {
    run_sync_pair_async_with_options(
        db_path,
        pair,
        pool,
        &DeleteGuardConfig::default(),
        progress_tx,
    )
    .await
}

/// Async entrypoint executing any `SyncPair` with explicit `DeleteGuardConfig` and progress reporting.
pub async fn run_sync_pair_async_with_options(
    db_path: &Path,
    pair: &SyncPair,
    pool: &BufferPool,
    guard: &DeleteGuardConfig,
    progress_tx: Option<mpsc::UnboundedSender<SyncProgress>>,
) -> Result<SyncReport, String> {
    run_sync_pair_async_with_scan(
        db_path,
        pair,
        pool,
        guard,
        progress_tx,
        ScanCounter::new(),
    )
    .await
}

/// Same as `run_sync_pair_async_with_options`, but counts the files and bytes
/// the scan looks at into `scan`, so the UI can show the scan working.
pub async fn run_sync_pair_async_with_scan(
    db_path: &Path,
    pair: &SyncPair,
    pool: &BufferPool,
    guard: &DeleteGuardConfig,
    progress_tx: Option<mpsc::UnboundedSender<SyncProgress>>,
    scan: Arc<ScanCounter>,
) -> Result<SyncReport, String> {
    run_sync_pair_async_with_scan_approved(
        db_path,
        pair,
        pool,
        guard,
        progress_tx,
        scan,
        &ApprovedDeletions::default(),
    )
    .await
}

/// Run a sync with selected blocked deletions approved by the user.
pub async fn run_sync_pair_async_with_scan_approved(
    db_path: &Path,
    pair: &SyncPair,
    pool: &BufferPool,
    guard: &DeleteGuardConfig,
    progress_tx: Option<mpsc::UnboundedSender<SyncProgress>>,
    scan: Arc<ScanCounter>,
    approvals: &ApprovedDeletions,
) -> Result<SyncReport, String> {
    let planned = plan_pair_ops(db_path, pair, false, Some(scan), Some(pool)).await?;
    if planned.report.paused_reason.is_some() {
        return Ok(planned.report);
    }
    let metadata_ops = planned.metadata_ops;
    let src_driver = planned.src_driver;
    let dst_driver = planned.dst_driver;
    let db_path_appr = db_path.to_path_buf();
    let pair_id_appr = pair.id.clone();
    let persisted_approvals = tokio::task::spawn_blocking(move || {
        load_approved_deletions(&db_path_appr, &pair_id_appr)
    })
    .await
    .map_err(|e| format!("DB task panicked: {e}"))??;
    let mut effective_approvals = persisted_approvals;
    effective_approvals.local.extend(approvals.local.iter().cloned());
    effective_approvals.remote.extend(approvals.remote.iter().cloned());

    let (mut transfer_ops, mut report) = apply_delete_guard(
        planned.transfer_ops,
        planned.report,
        guard,
        &effective_approvals,
    );
    if report.paused_reason.is_some() {
        return Ok(report);
    }

    // Run deletions before uploads/downloads so approved removals make durable
    // progress even if a later transfer fails.
    let mut delete_ops = Vec::new();
    let mut other_ops = Vec::new();
    for op in transfer_ops.drain(..) {
        if matches!(op, EngineOp::DeleteLocal { .. } | EngineOp::DeleteRemote { .. }) {
            delete_ops.push(op);
        } else {
            other_ops.push(op);
        }
    }
    delete_ops.extend(other_ops);
    let transfer_ops = delete_ops;

    // Save the rows for files that are already in sync first: a stop in the
    // middle of the run must not lose them.
    write_metadata_states(db_path, &pair.id, metadata_ops).await?;
    crate::memory_trace("sync: after baseline write");

    // An explicit approval under Block all deletions goes to Trash, not a
    // permanent delete. Only the PermanentDelete policy deletes directly.
    let move_to_trash = guard.policy != DeletePolicy::PermanentDelete;
    crate::memory_trace("sync: before exec");
    let (counts, op_errors) = execute_transfer_ops(
        &pair.id,
        db_path,
        transfer_ops,
        src_driver,
        dst_driver,
        pool.clone(),
        move_to_trash,
        progress_tx,
    )
    .await?;

    if !op_errors.is_empty() {
        if !counts.deleted_local_paths.is_empty() || !counts.deleted_remote_paths.is_empty() {
            let db_path_prune = db_path.to_path_buf();
            let pair_id_prune = pair.id.clone();
            let del_local = counts.deleted_local_paths.clone();
            let del_remote = counts.deleted_remote_paths.clone();
            if let Ok(Err(err)) = tokio::task::spawn_blocking(move || {
                prune_blocked_deletions(&db_path_prune, &pair_id_prune, &del_local, &del_remote)
            })
            .await
            {
                warn!(pair = %pair.name, error = %err, "Could not prune blocked deletions");
            }
        }
        for err in &op_errors {
            warn!(pair = %pair.name, error = %err, "Transfer operation failed");
        }
        return Err(format!(
            "{} transfer(s) succeeded, {} failed: {}",
            counts.finished,
            op_errors.len(),
            op_errors.join("; ")
        ));
    }

    let db_path_clear = db_path.to_path_buf();
    let pair_id_clear = pair.id.clone();
    match tokio::task::spawn_blocking(move || {
        clear_approved_deletions(&db_path_clear, &pair_id_clear)
    })
    .await
    {
        Ok(Ok(())) => {}
        Ok(Err(err)) => {
            warn!(pair = %pair.name, error = %err, "Could not clear approved deletions");
        }
        Err(err) => {
            warn!(pair = %pair.name, error = %err, "Approved deletions clear task panicked");
        }
    }

    report.uploaded = counts.uploaded;
    report.downloaded = counts.downloaded;
    report.deleted_local = counts.deleted_local;
    report.deleted_remote = counts.deleted_remote;
    report.conflicts = counts.conflicts;
    report.bytes_transferred = counts.bytes;

    info!(
        pair = %pair.name,
        uploaded = report.uploaded,
        downloaded = report.downloaded,
        deleted_local = report.deleted_local,
        deleted_remote = report.deleted_remote,
        conflicts = report.conflicts,
        skipped = report.skipped,
        "Unified sync run complete"
    );
    crate::memory_trace("sync: end");

    Ok(report)
}

/// Summary of local-only cleanup performed when selective sync paths are deselected.
#[derive(Debug, Default, Clone)]
pub struct SelectiveCleanupReport {
    pub removed_local_files: usize,
    pub removed_local_dirs: usize,
    pub kept_local_only: usize,
    pub pruned_baselines: usize,
    pub warnings: Vec<String>,
}

/// Remove local copies (files only confirmed on the server) under newly deselected selective sync paths.
///
/// Server copies are never touched, and unsynced local-only files are preserved with a warning.
pub async fn cleanup_deselected_local_only(
    db_path: &Path,
    pair: &SyncPair,
    old_excluded: &[String],
    new_excluded: &[String],
    move_to_trash: bool,
) -> Result<SelectiveCleanupReport, String> {
    let mut newly_excluded: Vec<String> = new_excluded
        .iter()
        .map(|s| normalize_rel_path(s))
        .filter(|s| !s.is_empty() && !is_path_excluded(s, old_excluded))
        .collect();
    newly_excluded.sort();
    newly_excluded.dedup();

    if newly_excluded.is_empty() {
        return Ok(SelectiveCleanupReport::default());
    }

    for norm in &newly_excluded {
        let unsafe_comp = Path::new(norm).components().any(|c| {
            matches!(
                c,
                Component::ParentDir | Component::RootDir | Component::Prefix(_)
            )
        });
        if unsafe_comp || norm.split('/').any(|seg| seg == "..") {
            return Err(format!(
                "Unsafe relative path in selective sync exclusions: {norm}"
            ));
        }
    }

    if !pair.source.is_ready() {
        return Err(format!(
            "Source endpoint not ready for pair [{}]; skipped local selective cleanup",
            pair.name
        ));
    }

    let src_driver = build_driver(&pair.source)?;
    let Some(local_root) = src_driver.local_root().map(Path::to_path_buf) else {
        return Ok(SelectiveCleanupReport::default());
    };

    // Prune excluded baselines from SQLite before removing local files so a subsequent sync
    // cannot misinterpret local removal as a user-initiated server deletion.
    let db_path_c = db_path.to_path_buf();
    let pair_id_c = pair.id.clone();
    let new_excluded_c = new_excluded.to_vec();
    let (baselines, pruned_baselines) =
        tokio::task::spawn_blocking(move || -> Result<(HashMap<String, BaselineState>, usize), String> {
            let conn = open_state_db(&db_path_c).map_err(|e| e.to_string())?;
            let baselines = load_pair_file_states(&conn, &pair_id_c).map_err(|e| e.to_string())?;
            let to_prune: Vec<String> = baselines
                .keys()
                .filter(|rel| is_path_excluded(rel, &new_excluded_c))
                .cloned()
                .collect();
            let mut pruned = 0usize;
            for rel in &to_prune {
                delete_file_state(&conn, &pair_id_c, rel).map_err(|e| e.to_string())?;
                pruned += 1;
            }
            Ok((baselines, pruned))
        })
        .await
        .map_err(|e| format!("DB task panicked during selective cleanup: {e}"))??;

    type CandidateScan = (Vec<(String, PathBuf)>, Vec<(usize, PathBuf)>);
    let local_root_c = local_root.clone();
    let newly_excluded_c = newly_excluded.clone();
    let old_excluded_c = old_excluded.to_vec();
    let (candidate_files, mut candidate_dirs) = tokio::task::spawn_blocking(
        move || -> Result<CandidateScan, String> {
            let mut files: Vec<(String, PathBuf)> = Vec::new();
            let mut dirs: Vec<(usize, PathBuf)> = Vec::new();

            for norm in newly_excluded_c {
                let abs_root = local_root_c.join(&norm);
                let meta = match std::fs::symlink_metadata(&abs_root) {
                    Ok(m) => m,
                    Err(err) if err.kind() == std::io::ErrorKind::NotFound => continue,
                    Err(err) => {
                        return Err(format!("stat {}: {err}", abs_root.display()));
                    }
                };
                if meta.file_type().is_symlink() {
                    continue;
                }
                if !meta.is_dir() {
                    if !is_path_excluded(&norm, &old_excluded_c) {
                        files.push((norm, abs_root));
                    }
                    continue;
                }

                let root_depth = norm.split('/').filter(|s| !s.is_empty()).count().max(1);
                let mut stack: Vec<(String, PathBuf, usize)> = vec![(norm, abs_root, root_depth)];
                while let Some((cur_rel, cur_abs, depth)) = stack.pop() {
                    if cur_abs != local_root_c {
                        dirs.push((depth, cur_abs.clone()));
                    }
                    let entries = match std::fs::read_dir(&cur_abs) {
                        Ok(rd) => rd,
                        Err(err) if err.kind() == std::io::ErrorKind::NotFound => continue,
                        Err(err) => return Err(format!("read_dir {}: {err}", cur_abs.display())),
                    };
                    for entry_res in entries {
                        let entry = entry_res
                            .map_err(|e| format!("read_dir entry {}: {e}", cur_abs.display()))?;
                        let child_abs = entry.path();
                        let c_meta = match std::fs::symlink_metadata(&child_abs) {
                            Ok(m) => m,
                            Err(_) => continue,
                        };
                        if c_meta.file_type().is_symlink() {
                            continue;
                        }
                        let name = entry.file_name().to_string_lossy().to_string();
                        let child_rel = format!("{cur_rel}/{name}");
                        if c_meta.is_dir() {
                            stack.push((child_rel, child_abs, depth + 1));
                        } else if !is_path_excluded(&child_rel, &old_excluded_c) {
                            files.push((child_rel, child_abs));
                        }
                    }
                }
            }

            Ok((files, dirs))
        },
    )
    .await
    .map_err(|e| format!("Selective traversal task panicked: {e}"))??;

    let mut report = SelectiveCleanupReport {
        pruned_baselines,
        ..Default::default()
    };

    let dst_driver = build_driver(&pair.target).ok();
    let mut remote_dir_files: HashMap<String, Option<HashSet<String>>> = HashMap::new();

    for (rel_path, abs_path) in candidate_files {
        let in_baseline = baselines.get(&rel_path).and_then(baseline_synced).is_some();
        let on_remote = if in_baseline {
            true
        } else {
            let (parent_rel, file_name) = match rel_path.rsplit_once('/') {
                Some((p, f)) => (p, f),
                None => ("", rel_path.as_str()),
            };
            if !remote_dir_files.contains_key(parent_rel) {
                let fetched = if let Some(drv) = &dst_driver {
                    drv.list_dir_children(parent_rel).await.ok().map(|children| {
                        children
                            .into_iter()
                            .filter(|c| !c.is_dir)
                            .map(|c| c.name)
                            .collect::<HashSet<String>>()
                    })
                } else {
                    None
                };
                remote_dir_files.insert(parent_rel.to_string(), fetched);
            }
            remote_dir_files
                .get(parent_rel)
                .and_then(|opt| opt.as_ref())
                .is_some_and(|set| set.contains(file_name))
        };

        if on_remote {
            if move_to_trash {
                let abs_c = abs_path.clone();
                tokio::task::spawn_blocking(move || crate::trash::move_to_trash(&abs_c))
                    .await
                    .map_err(|e| format!("trash task panicked: {e}"))??;
            } else {
                tokio::fs::remove_file(&abs_path)
                    .await
                    .map_err(|e| format!("remove {}: {e}", abs_path.display()))?;
            }
            report.removed_local_files += 1;
        } else {
            report.kept_local_only += 1;
            report
                .warnings
                .push(format!("Kept local-only file (not on server): {rel_path}"));
        }
    }

    candidate_dirs.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
    candidate_dirs.dedup_by(|a, b| a.1 == b.1);
    let removed_local_dirs = tokio::task::spawn_blocking(move || -> usize {
        let mut removed = 0usize;
        for (_, dir) in candidate_dirs {
            if std::fs::remove_dir(&dir).is_ok() {
                removed += 1;
            }
        }
        removed
    })
    .await
    .map_err(|e| format!("Selective dir cleanup task panicked: {e}"))?;
    report.removed_local_dirs = removed_local_dirs;

    info!(
        pair = %pair.name,
        removed_local_files = report.removed_local_files,
        removed_local_dirs = report.removed_local_dirs,
        kept_local_only = report.kept_local_only,
        pruned_baselines = report.pruned_baselines,
        "Completed local-only selective sync cleanup"
    );

    Ok(report)
}

async fn plan_pair_ops(
    db_path: &Path,
    pair: &SyncPair,
    read_only_db: bool,
    scan: Option<Arc<ScanCounter>>,
    pool: Option<&BufferPool>,
) -> Result<PlannedPair, String> {
    let mut report = SyncReport {
        pair_id: pair.id.clone(),
        pair_name: pair.name.clone(),
        ..Default::default()
    };

    crate::memory_trace("scan: start");
    // Keep the remote folder listings, so the next scan reads only the folders
    // that changed since this one. A local endpoint ignores the cache, and a
    // read-only preview does not touch the state database.
    let listing_cache = if read_only_db {
        None
    } else {
        ListingCache::open(db_path, now_epoch_secs() as i64).ok()
    };
    let src_driver: Arc<Box<dyn StorageDriver>> =
        Arc::new(build_driver_cached(&pair.source, listing_cache.clone())?);
    let dst_driver: Arc<Box<dyn StorageDriver>> =
        Arc::new(build_driver_cached(&pair.target, listing_cache)?);

    if !pair.source.is_ready() || !pair.target.is_ready() {
        let msg = format!(
            "Endpoint not ready for pair [{}] (check path or NAS mount); paused safely without deleting files",
            pair.name
        );
        warn!("{msg}");
        report.paused_reason = Some(msg.clone());
        report.warnings.push(msg);
        return Ok(PlannedPair {
            src_driver,
            dst_driver,
            metadata_ops: Vec::new(),
            transfer_ops: Vec::new(),
            report,
        });
    }

    src_driver.check_ready().await?;
    dst_driver.check_ready().await?;

    let effective_ignores = pair.effective_ignore_patterns();
    let (src_vec, dst_vec) = futures_util::try_join!(
        src_driver.list_files(&effective_ignores, scan.clone()),
        dst_driver.list_files(&effective_ignores, scan)
    )?;

    crate::memory_trace("scan: after listings");
    let src_map: HashMap<String, FileEntry> = src_vec
        .into_iter()
        .map(|e| (e.rel_path.clone(), e))
        .collect();
    let dst_map: HashMap<String, FileEntry> = dst_vec
        .into_iter()
        .map(|e| (e.rel_path.clone(), e))
        .collect();

    crate::memory_trace("scan: after maps");
    let db_path_c = db_path.to_path_buf();
    let pair_id_c = pair.id.clone();
    let baselines = tokio::task::spawn_blocking(move || {
        if read_only_db && !db_path_c.exists() {
            return Ok(HashMap::new());
        }
        let conn = open_state_db(&db_path_c).map_err(|e| e.to_string())?;
        load_pair_file_states(&conn, &pair_id_c).map_err(|e| e.to_string())
    })
    .await
    .map_err(|e| format!("DB task panicked: {e}"))??;

    crate::memory_trace("scan: after baselines");
    // Borrow the keys of the three maps. A large tree holds hundreds of
    // thousands of paths, and copying them all cost a second full copy.
    let mut all_paths: BTreeSet<&str> = BTreeSet::new();
    all_paths.extend(src_map.keys().map(String::as_str));
    all_paths.extend(dst_map.keys().map(String::as_str));
    all_paths.extend(baselines.keys().map(String::as_str));
    crate::memory_trace("scan: after path set");

    let now = now_epoch_secs();
    let mut ops = Vec::new();

    for rel in all_paths {
        // A conflict copy is bookkeeping for the user. Syncing it makes new
        // conflicts, and one copy was seen to clash with its own upload.
        if is_conflict_copy_path(rel) {
            continue;
        }
        if is_path_excluded(rel, &pair.excluded_paths) {
            if baselines.contains_key(rel) {
                ops.push(EngineOp::PruneBaseline {
                    rel_path: rel.to_string(),
                });
            }
            continue;
        }
        let src = src_map.get(rel);
        let dst = dst_map.get(rel);
        let base = baselines.get(rel).and_then(baseline_synced);

        match (src, dst, base) {
            (Some(s), Some(d), b_opt) => {
                if entries_identical(s, d) {
                    report.skipped += 1;
                    let needs_refresh = b_opt.is_none_or(|b| {
                        !matches_src_baseline(s, b) || !matches_dst_baseline(d, b)
                    });
                    if needs_refresh {
                        ops.push(EngineOp::RefreshBaseline {
                            rel_path: rel.to_string(),
                            local_size: s.size,
                            local_mtime: s.mtime_ms / 1000,
                            remote_size: d.size,
                            remote_mtime_ms: d.mtime_ms,
                            remote_etag: d.etag.clone(),
                        });
                    }
                    continue;
                }

                match (pair.direction, b_opt) {
                    (SyncDirection::UploadOnly, _) => ops.push(EngineOp::Upload {
                        rel_path: rel.to_string(),
                        src_entry: s.clone(),
                        dst_existing: Some(d.clone()),
                    }),
                    (SyncDirection::DownloadOnly, Some(b)) => {
                        let s_mod = !matches_src_baseline(s, b);
                        let d_mod = !matches_dst_baseline(d, b);
                        if d_mod && !s_mod {
                            ops.push(EngineOp::Download {
                                rel_path: rel.to_string(),
                                dst_entry: d.clone(),
                                src_existing: Some(s.clone()),
                            });
                        } else if d_mod && s_mod {
                            let op = conflict_op(
                                &**src_driver,
                                &**dst_driver,
                                rel,
                                s,
                                d,
                                false,
                                now,
                                pool,
                            )
                            .await;
                            if matches!(op, EngineOp::RefreshBaseline { .. }) {
                                report.skipped += 1;
                            }
                            ops.push(op);
                        } else {
                            report.skipped += 1;
                        }
                    }
                    (SyncDirection::DownloadOnly, None) => {
                        let op = conflict_op(
                            &**src_driver,
                            &**dst_driver,
                            rel,
                            s,
                            d,
                            false,
                            now,
                            pool,
                        )
                        .await;
                        if matches!(op, EngineOp::RefreshBaseline { .. }) {
                            report.skipped += 1;
                        }
                        ops.push(op);
                    }
                    (SyncDirection::Bidirectional, Some(b)) => {
                        let s_mod = !matches_src_baseline(s, b);
                        let d_mod = !matches_dst_baseline(d, b);
                        match (s_mod, d_mod) {
                            (true, false) => ops.push(EngineOp::Upload {
                                rel_path: rel.to_string(),
                                src_entry: s.clone(),
                                dst_existing: Some(d.clone()),
                            }),
                            (false, true) => ops.push(EngineOp::Download {
                                rel_path: rel.to_string(),
                                dst_entry: d.clone(),
                                src_existing: Some(s.clone()),
                            }),
                            (true, true) => {
                                let op = conflict_op(
                                    &**src_driver,
                                    &**dst_driver,
                                    rel,
                                    s,
                                    d,
                                    s.mtime_ms >= d.mtime_ms,
                                    now,
                                    pool,
                                )
                                .await;
                                if matches!(op, EngineOp::RefreshBaseline { .. }) {
                                    report.skipped += 1;
                                }
                                ops.push(op);
                            }
                            (false, false) => report.skipped += 1,
                        }
                    }
                    (SyncDirection::Bidirectional, None) => {
                        let op = conflict_op(
                            &**src_driver,
                            &**dst_driver,
                            rel,
                            s,
                            d,
                            s.mtime_ms >= d.mtime_ms,
                            now,
                            pool,
                        )
                        .await;
                        if matches!(op, EngineOp::RefreshBaseline { .. }) {
                            report.skipped += 1;
                        }
                        ops.push(op);
                    }
                }
            }
            (Some(s), None, Some(b)) => {
                let s_mod = !matches_src_baseline(s, b);
                match pair.direction {
                    SyncDirection::UploadOnly => ops.push(EngineOp::Upload {
                        rel_path: rel.to_string(),
                        src_entry: s.clone(),
                        dst_existing: None,
                    }),
                    SyncDirection::Bidirectional => {
                        if s_mod {
                            ops.push(EngineOp::Upload {
                                rel_path: rel.to_string(),
                                src_entry: s.clone(),
                                dst_existing: None,
                            });
                        } else {
                            ops.push(EngineOp::DeleteLocal {
                                rel_path: rel.to_string(),
                                existing: s.clone(),
                            });
                        }
                    }
                    SyncDirection::DownloadOnly => {
                        if !s_mod {
                            ops.push(EngineOp::DeleteLocal {
                                rel_path: rel.to_string(),
                                existing: s.clone(),
                            });
                        } else {
                            report.warnings.push(format!(
                                "Skipped deleting locally modified file in DownloadOnly mode: {rel}"
                            ));
                            report.skipped += 1;
                        }
                    }
                }
            }
            (Some(s), None, None) => match pair.direction {
                SyncDirection::Bidirectional | SyncDirection::UploadOnly => {
                    ops.push(EngineOp::Upload {
                        rel_path: rel.to_string(),
                        src_entry: s.clone(),
                        dst_existing: None,
                    });
                }
                SyncDirection::DownloadOnly => report.skipped += 1,
            },
            (None, Some(d), Some(b)) => {
                let d_mod = !matches_dst_baseline(d, b);
                match pair.direction {
                    SyncDirection::DownloadOnly => ops.push(EngineOp::Download {
                        rel_path: rel.to_string(),
                        dst_entry: d.clone(),
                        src_existing: None,
                    }),
                    SyncDirection::Bidirectional => {
                        if d_mod {
                            ops.push(EngineOp::Download {
                                rel_path: rel.to_string(),
                                dst_entry: d.clone(),
                                src_existing: None,
                            });
                        } else {
                            ops.push(EngineOp::DeleteRemote {
                                rel_path: rel.to_string(),
                                existing: d.clone(),
                            });
                        }
                    }
                    SyncDirection::UploadOnly => {
                        if !d_mod {
                            ops.push(EngineOp::DeleteRemote {
                                rel_path: rel.to_string(),
                                existing: d.clone(),
                            });
                        } else {
                            report.warnings.push(format!(
                                "Skipped deleting target-modified file in UploadOnly mode: {rel}"
                            ));
                            report.skipped += 1;
                        }
                    }
                }
            }
            (None, Some(d), None) => match pair.direction {
                SyncDirection::Bidirectional | SyncDirection::DownloadOnly => {
                    ops.push(EngineOp::Download {
                        rel_path: rel.to_string(),
                        dst_entry: d.clone(),
                        src_existing: None,
                    });
                }
                SyncDirection::UploadOnly => report.skipped += 1,
            },
            (None, None, _) => {
                if baselines.contains_key(rel) {
                    ops.push(EngineOp::PruneBaseline {
                        rel_path: rel.to_string(),
                    });
                }
            }
        }
    }

    let mut metadata_ops = Vec::new();
    let mut transfer_ops = Vec::new();
    for op in ops {
        match op {
            EngineOp::RefreshBaseline { .. } | EngineOp::PruneBaseline { .. } => {
                metadata_ops.push(op)
            }
            other => transfer_ops.push(other),
        }
    }

    crate::memory_trace("scan: after plan");
    Ok(PlannedPair {
        src_driver,
        dst_driver,
        metadata_ops,
        transfer_ops,
        report,
    })
}

fn record_planned_deletions(report: &mut SyncReport, ops: &[EngineOp]) {
    for op in ops {
        match op {
            EngineOp::DeleteLocal { rel_path, .. } => {
                report.planned_delete_local.push(rel_path.clone())
            }
            EngineOp::DeleteRemote { rel_path, .. } => {
                report.planned_delete_remote.push(rel_path.clone())
            }
            _ => {}
        }
    }
}

fn is_approved_deletion(op: &EngineOp, approvals: &ApprovedDeletions) -> bool {
    match op {
        EngineOp::DeleteLocal { rel_path, .. } => approvals.local.contains(rel_path),
        EngineOp::DeleteRemote { rel_path, .. } => approvals.remote.contains(rel_path),
        _ => false,
    }
}

fn apply_delete_guard(
    ops: Vec<EngineOp>,
    mut report: SyncReport,
    guard: &DeleteGuardConfig,
    approvals: &ApprovedDeletions,
) -> (Vec<EngineOp>, SyncReport) {
    let delete_count = ops
        .iter()
        .filter(|op| matches!(op, EngineOp::DeleteLocal { .. } | EngineOp::DeleteRemote { .. }))
        .count();
    if delete_count == 0 {
        return (ops, report);
    }

    if guard.policy == DeletePolicy::ProtectNoDelete {
        let mut kept = Vec::with_capacity(ops.len());
        let mut blocked = 0usize;
        for op in ops {
            match &op {
                EngineOp::DeleteLocal { rel_path, .. }
                    if !approvals.local.contains(rel_path) =>
                {
                    blocked += 1;
                    report.skipped += 1;
                    report.planned_delete_local.push(rel_path.clone());
                    report.warnings.push(format!(
                        "Delete Guard blocked deletion of '{rel_path}'"
                    ));
                }
                EngineOp::DeleteRemote { rel_path, .. }
                    if !approvals.remote.contains(rel_path) =>
                {
                    blocked += 1;
                    report.skipped += 1;
                    report.planned_delete_remote.push(rel_path.clone());
                    report.warnings.push(format!(
                        "Delete Guard blocked deletion of '{rel_path}'"
                    ));
                }
                _ => kept.push(op),
            }
        }
        if blocked > 0 {
            warn!(pair = %report.pair_name, blocked, "Delete Guard blocked deletions");
        }
        return (kept, report);
    }

    let limit = guard.max_deletions_per_run.max(1);
    let unapproved_delete_count = ops
        .iter()
        .filter(|op| {
            matches!(op, EngineOp::DeleteLocal { .. } | EngineOp::DeleteRemote { .. })
                && !is_approved_deletion(op, approvals)
        })
        .count();
    if guard.bulk_guard_enabled && unapproved_delete_count > limit {
        let approved_delete_count = delete_count - unapproved_delete_count;
        if approved_delete_count == 0 {
            record_planned_deletions(&mut report, &ops);
            let msg = format!(
                "Delete Guard triggered for [{}]: {} planned deletions exceed threshold of {} (no files deleted)",
                report.pair_name, delete_count, limit
            );
            warn!("{msg}");
            report.paused_reason = Some(msg.clone());
            report.warnings.push(msg);
            return (Vec::new(), report);
        }

        // Run the user's approved deletions, keep other transfers, and leave
        // every unapproved deletion blocked for a later approval.
        let mut kept = Vec::with_capacity(ops.len());
        let mut blocked = 0usize;
        for op in ops {
            match &op {
                EngineOp::DeleteLocal { rel_path, .. }
                    if !approvals.local.contains(rel_path) =>
                {
                    blocked += 1;
                    report.skipped += 1;
                    report.planned_delete_local.push(rel_path.clone());
                    report.warnings.push(format!(
                        "Delete Guard blocked deletion of '{rel_path}'"
                    ));
                }
                EngineOp::DeleteRemote { rel_path, .. }
                    if !approvals.remote.contains(rel_path) =>
                {
                    blocked += 1;
                    report.skipped += 1;
                    report.planned_delete_remote.push(rel_path.clone());
                    report.warnings.push(format!(
                        "Delete Guard blocked deletion of '{rel_path}'"
                    ));
                }
                _ => kept.push(op),
            }
        }
        if blocked > 0 {
            warn!(
                pair = %report.pair_name,
                blocked,
                approved = approved_delete_count,
                "Delete Guard ran approved deletions and kept the rest blocked"
            );
        }
        return (kept, report);
    }

    (ops, report)
}

/// Files and bytes a run finished, for the report.
#[derive(Default)]
struct TransferCounts {
    uploaded: usize,
    downloaded: usize,
    deleted_local: usize,
    deleted_remote: usize,
    deleted_local_paths: HashSet<String>,
    deleted_remote_paths: HashSet<String>,
    conflicts: usize,
    bytes: u64,
    finished: usize,
}

impl TransferCounts {
    fn add(&mut self, state: &ExecutedEngineOp) {
        self.finished += 1;
        match state {
            ExecutedEngineOp::Uploaded { bytes, .. } => {
                self.uploaded += 1;
                self.bytes += *bytes;
            }
            ExecutedEngineOp::Downloaded { bytes, .. } => {
                self.downloaded += 1;
                self.bytes += *bytes;
            }
            ExecutedEngineOp::ConflictResolved { bytes, .. } => {
                self.conflicts += 1;
                self.bytes += *bytes;
            }
            ExecutedEngineOp::DeletedLocal { rel_path } => {
                self.deleted_local += 1;
                self.deleted_local_paths.insert(rel_path.clone());
            }
            ExecutedEngineOp::DeletedRemote { rel_path } => {
                self.deleted_remote += 1;
                self.deleted_remote_paths.insert(rel_path.clone());
            }
        }
    }
}

/// Write the record of one finished file.
fn save_state(
    conn: &rusqlite::Connection,
    pair_id: &str,
    state: &ExecutedEngineOp,
) -> Result<(), String> {
    match state {
        ExecutedEngineOp::Uploaded {
            rel_path,
            local_size,
            local_mtime,
            remote_size,
            remote_mtime_ms,
            remote_etag,
            ..
        }
        | ExecutedEngineOp::Downloaded {
            rel_path,
            local_size,
            local_mtime,
            remote_size,
            remote_mtime_ms,
            remote_etag,
            ..
        }
        | ExecutedEngineOp::ConflictResolved {
            rel_path,
            local_size,
            local_mtime,
            remote_size,
            remote_mtime_ms,
            remote_etag,
            ..
        } => upsert_synced_state(
            conn,
            pair_id,
            rel_path,
            *local_size,
            *local_mtime,
            *remote_size,
            *remote_mtime_ms,
            remote_etag.as_deref(),
        )
        .map_err(|e| e.to_string()),
        ExecutedEngineOp::DeletedLocal { rel_path } => {
            delete_file_state(conn, pair_id, rel_path).map_err(|e| e.to_string())?;
            remove_approved_deletion(conn, pair_id, false, rel_path).map_err(|e| e.to_string())
        }
        ExecutedEngineOp::DeletedRemote { rel_path } => {
            delete_file_state(conn, pair_id, rel_path).map_err(|e| e.to_string())?;
            remove_approved_deletion(conn, pair_id, true, rel_path).map_err(|e| e.to_string())
        }
    }
}

/// Run `write` as one database transaction, so a long run is not slowed by a
/// commit for every file.
fn in_transaction(
    conn: &rusqlite::Connection,
    write: impl FnOnce() -> Result<(), String>,
) -> Result<(), String> {
    conn.execute_batch("BEGIN")
        .map_err(|e| e.to_string())?;
    match write() {
        Ok(()) => conn.execute_batch("COMMIT").map_err(|e| e.to_string()),
        Err(err) => {
            let _ = conn.execute_batch("ROLLBACK");
            Err(err)
        }
    }
}

/// Save the "already in sync" rows before any file moves, so a stop in the
/// middle of a run does not lose them either.
async fn write_metadata_states(
    db_path: &Path,
    pair_id: &str,
    ops: Vec<EngineOp>,
) -> Result<(), String> {
    let db_path = db_path.to_path_buf();
    let pair_id = pair_id.to_string();
    tokio::task::spawn_blocking(move || -> Result<(), String> {
        let conn = open_state_db(&db_path).map_err(|e| e.to_string())?;
        in_transaction(&conn, || {
            for op in ops {
                match op {
                EngineOp::RefreshBaseline {
                    rel_path,
                    local_size,
                    local_mtime,
                    remote_size,
                    remote_mtime_ms,
                    remote_etag,
                } => upsert_synced_state(
                    &conn,
                    &pair_id,
                    &rel_path,
                    local_size,
                    local_mtime,
                    remote_size,
                    remote_mtime_ms,
                    remote_etag.as_deref(),
                )
                .map_err(|e| e.to_string())?,
                EngineOp::PruneBaseline { rel_path } => {
                    delete_file_state(&conn, &pair_id, &rel_path).map_err(|e| e.to_string())?
                }
                _ => {}
                }
            }
            Ok(())
        })
    })
    .await
    .map_err(|e| format!("DB write task panicked: {e}"))?
}

/// Save a batch of finished files and empty the batch.
async fn flush_states(
    conn: &Arc<std::sync::Mutex<rusqlite::Connection>>,
    pair_id: &str,
    pending: &mut Vec<ExecutedEngineOp>,
) -> Result<(), String> {
    if pending.is_empty() {
        return Ok(());
    }
    let batch = std::mem::take(pending);
    let conn = Arc::clone(conn);
    let pair_id = pair_id.to_string();
    tokio::task::spawn_blocking(move || {
        let guard = conn
            .lock()
            .map_err(|_| "file state lock is poisoned".to_string())?;
        in_transaction(&guard, || {
            for state in &batch {
                save_state(&guard, &pair_id, state)?;
            }
            Ok(())
        })
    })
    .await
    .map_err(|e| format!("state write task panicked: {e}"))?
}

#[allow(clippy::too_many_arguments)]
async fn execute_transfer_ops(
    pair_id: &str,
    db_path: &Path,
    ops: Vec<EngineOp>,
    src_driver: Arc<Box<dyn StorageDriver>>,
    dst_driver: Arc<Box<dyn StorageDriver>>,
    pool: BufferPool,
    move_to_trash: bool,
    progress_tx: Option<mpsc::UnboundedSender<SyncProgress>>,
) -> Result<(TransferCounts, Vec<String>), String> {
    if ops.is_empty() {
        return Ok((TransferCounts::default(), Vec::new()));
    }
    // Save each finished file as it comes, so a stop in the middle of a long
    // run keeps the record. A lost record makes the file look new, and a new
    // file that also changed on the other side becomes a conflict.
    let conn = Arc::new(std::sync::Mutex::new(
        open_state_db(db_path).map_err(|e| e.to_string())?,
    ));
    let files_total = ops.len();
    let bytes_total: u64 = ops
        .iter()
        .map(|op| match op {
            EngineOp::Upload { src_entry, .. } => src_entry.size.max(0) as u64,
            EngineOp::Download { dst_entry, .. } => dst_entry.size.max(0) as u64,
            EngineOp::ConflictCopyAndSync {
                src_entry,
                dst_entry,
                ..
            } => (src_entry.size.max(0) + dst_entry.size.max(0)) as u64,
            _ => 0,
        })
        .sum();
    let files_done = Arc::new(AtomicUsize::new(0));
    let bytes_done = Arc::new(AtomicU64::new(0));
    let max_in_flight = pool.max_operations().max(1);
    let mut ops_iter = ops.into_iter();
    let mut join_set: JoinSet<Result<ExecutedEngineOp, String>> = JoinSet::new();

    let spawn_op = |join_set: &mut JoinSet<Result<ExecutedEngineOp, String>>, op: EngineOp| {
        let s_drv = Arc::clone(&src_driver);
        let d_drv = Arc::clone(&dst_driver);
        let pool_c = pool.clone();
        let tx_c = progress_tx.clone();
        let pair_id_c = pair_id.to_string();
        let files_done_c = Arc::clone(&files_done);
        let bytes_done_c = Arc::clone(&bytes_done);

        join_set.spawn(async move {
            let _op_permit = pool_c
                .acquire_operation()
                .await
                .map_err(|e| format!("operation semaphore closed: {e}"))?;
            let op_rel = match &op {
                EngineOp::Upload { rel_path, .. }
                | EngineOp::Download { rel_path, .. }
                | EngineOp::ConflictCopyAndSync { rel_path, .. }
                | EngineOp::DeleteLocal { rel_path, .. }
                | EngineOp::DeleteRemote { rel_path, .. } => rel_path.clone(),
                EngineOp::RefreshBaseline { .. } | EngineOp::PruneBaseline { .. } => String::new(),
            };
            if let Some(tx) = &tx_c {
                let _ = tx.send(SyncProgress {
                    pair_id: pair_id_c.clone(),
                    current_file: op_rel.clone(),
                    files_done: files_done_c.load(Ordering::Relaxed),
                    files_total,
                    bytes_done: bytes_done_c.load(Ordering::Relaxed),
                    bytes_total,
                });
            }
            let result: ExecutedEngineOp = match op {
                EngineOp::Upload {
                    rel_path,
                    src_entry,
                    dst_existing,
                } => {
                    let (local_path, temp_stage) =
                        materialize_from_driver(&**s_drv, &src_entry, &pool_c).await?;
                    let upload_res = d_drv
                        .upload_from_local(&rel_path, &local_path, dst_existing.as_ref(), &pool_c)
                        .await;
                    if let Some(tmp) = temp_stage {
                        let _ = tokio::fs::remove_file(tmp).await;
                    }
                    let remote_after = upload_res?;
                    debug!(rel = %rel_path, size = src_entry.size, "Uploaded file");
                    Ok::<ExecutedEngineOp, String>(ExecutedEngineOp::Uploaded {
                        rel_path,
                        bytes: src_entry.size.max(0) as u64,
                        local_size: src_entry.size,
                        local_mtime: src_entry.mtime_ms / 1000,
                        remote_size: remote_after.size,
                        remote_mtime_ms: remote_after.mtime_ms,
                        remote_etag: remote_after.etag,
                    })
                }
                EngineOp::Download {
                    rel_path,
                    dst_entry,
                    src_existing,
                } => {
                    let (bytes, local_size, local_mtime) = transfer_to_driver(
                        &**s_drv,
                        &**d_drv,
                        &rel_path,
                        &dst_entry,
                        src_existing.as_ref(),
                        &pool_c,
                    )
                    .await?;
                    debug!(rel = %rel_path, bytes, "Downloaded file");
                    Ok(ExecutedEngineOp::Downloaded {
                        rel_path,
                        bytes,
                        local_size,
                        local_mtime,
                        remote_size: dst_entry.size,
                        remote_mtime_ms: dst_entry.mtime_ms,
                        remote_etag: dst_entry.etag,
                    })
                }
                EngineOp::ConflictCopyAndSync {
                    rel_path,
                    winner_is_src,
                    src_entry,
                    dst_entry,
                    conflict_rel,
                } => {
                    let mut total_bytes = 0u64;
                    let (local_size, local_mtime, remote_size, remote_mtime_ms, remote_etag) =
                        if winner_is_src {
                            let (b1, _, _) = transfer_to_driver(
                                &**s_drv,
                                &**d_drv,
                                &conflict_rel,
                                &dst_entry,
                                None,
                                &pool_c,
                            )
                            .await?;
                            total_bytes += b1;

                            let (local_path, temp_stage) =
                                materialize_from_driver(&**s_drv, &src_entry, &pool_c).await?;
                            let up_res = d_drv
                                .upload_from_local(&rel_path, &local_path, Some(&dst_entry), &pool_c)
                                .await;
                            if let Some(tmp) = temp_stage {
                                let _ = tokio::fs::remove_file(tmp).await;
                            }
                            let remote_after = up_res?;
                            total_bytes += src_entry.size.max(0) as u64;
                            (
                                src_entry.size,
                                src_entry.mtime_ms / 1000,
                                remote_after.size,
                                remote_after.mtime_ms,
                                remote_after.etag,
                            )
                        } else {
                            let (src_local_path, temp_stage) =
                                materialize_from_driver(&**s_drv, &src_entry, &pool_c).await?;
                            let c_res = s_drv
                                .upload_from_local(&conflict_rel, &src_local_path, None, &pool_c)
                                .await;
                            if let Some(tmp) = temp_stage {
                                let _ = tokio::fs::remove_file(tmp).await;
                            }
                            c_res?;
                            total_bytes += src_entry.size.max(0) as u64;

                            let (b2, ls, lm) = transfer_to_driver(
                                &**s_drv,
                                &**d_drv,
                                &rel_path,
                                &dst_entry,
                                Some(&src_entry),
                                &pool_c,
                            )
                            .await?;
                            total_bytes += b2;
                            (ls, lm, dst_entry.size, dst_entry.mtime_ms, dst_entry.etag)
                        };
                    warn!(rel = %rel_path, conflict = %conflict_rel, "Resolved sync conflict");
                    Ok(ExecutedEngineOp::ConflictResolved {
                        rel_path,
                        bytes: total_bytes,
                        local_size,
                        local_mtime,
                        remote_size,
                        remote_mtime_ms,
                        remote_etag,
                    })
                }
                EngineOp::DeleteLocal { rel_path, existing } => {
                    s_drv
                        .delete_file(&rel_path, Some(&existing), move_to_trash)
                        .await?;
                    Ok(ExecutedEngineOp::DeletedLocal { rel_path })
                }
                EngineOp::DeleteRemote { rel_path, existing } => {
                    d_drv
                        .delete_file(&rel_path, Some(&existing), move_to_trash)
                        .await?;
                    Ok(ExecutedEngineOp::DeletedRemote { rel_path })
                }
                EngineOp::RefreshBaseline { .. } | EngineOp::PruneBaseline { .. } => {
                    unreachable!("metadata ops filtered out")
                }
            }?;
            let op_bytes = match &result {
                ExecutedEngineOp::Uploaded { bytes, .. }
                | ExecutedEngineOp::Downloaded { bytes, .. }
                | ExecutedEngineOp::ConflictResolved { bytes, .. } => *bytes,
                _ => 0,
            };
            let done_cnt = files_done_c.fetch_add(1, Ordering::Relaxed) + 1;
            let done_b = bytes_done_c.fetch_add(op_bytes, Ordering::Relaxed) + op_bytes;
            if let Some(tx) = &tx_c {
                let _ = tx.send(SyncProgress {
                    pair_id: pair_id_c,
                    current_file: op_rel,
                    files_done: done_cnt,
                    files_total,
                    bytes_done: done_b,
                    bytes_total,
                });
            }
            Ok(result)
        });
    };

    for _ in 0..max_in_flight {
        let Some(op) = ops_iter.next() else {
            break;
        };
        spawn_op(&mut join_set, op);
    }

    const SAVE_BATCH: usize = 200;
    let mut counts = TransferCounts::default();
    let mut pending: Vec<ExecutedEngineOp> = Vec::new();
    let mut errors = Vec::new();
    while let Some(res) = join_set.join_next().await {
        match res {
            Ok(Ok(state)) => {
                counts.add(&state);
                pending.push(state);
            }
            Ok(Err(err)) => errors.push(err),
            Err(join_err) => errors.push(format!("sync worker panicked: {join_err}")),
        }
        if pending.len() >= SAVE_BATCH
            && let Err(err) = flush_states(&conn, pair_id, &mut pending).await
        {
            warn!(pair = %pair_id, error = %err, "Could not save file states");
        }
        if let Some(next_op) = ops_iter.next() {
            spawn_op(&mut join_set, next_op);
        }
    }
    if let Err(err) = flush_states(&conn, pair_id, &mut pending).await {
        warn!(pair = %pair_id, error = %err, "Could not save file states");
    }
    Ok((counts, errors))
}

static STAGE_SEQ: AtomicU64 = AtomicU64::new(0);

fn next_stage_path() -> PathBuf {
    let seq = STAGE_SEQ.fetch_add(1, Ordering::Relaxed);
    std::env::temp_dir().join(format!(
        "syncbear-stage-{}-{}-{}.bin",
        std::process::id(),
        now_epoch_secs(),
        seq
    ))
}

async fn materialize_from_driver(
    driver: &dyn StorageDriver,
    entry: &FileEntry,
    pool: &BufferPool,
) -> Result<(PathBuf, Option<PathBuf>), String> {
    if let Some(root) = driver.local_root() {
        return Ok((crate::safe_join_rel(root, &entry.rel_path)?, None));
    }
    let stage = next_stage_path();
    driver.download_to_local(entry, &stage, pool).await?;
    Ok((stage.clone(), Some(stage)))
}

async fn transfer_to_driver(
    dst_local_driver: &dyn StorageDriver,
    src_remote_driver: &dyn StorageDriver,
    rel_path: &str,
    src_entry: &FileEntry,
    dst_existing: Option<&FileEntry>,
    pool: &BufferPool,
) -> Result<(u64, i64, i64), String> {
    if let Some(root) = dst_local_driver.local_root() {
        let local_dst = crate::safe_join_rel(root, rel_path)?;
        let bytes = src_remote_driver
            .download_to_local(src_entry, &local_dst, pool)
            .await?;
        let meta = tokio::fs::metadata(&local_dst)
            .await
            .map_err(|e| format!("stat {}: {e}", local_dst.display()))?;
        let mtime_secs = meta
            .modified()
            .ok()
            .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
            .map(|d| d.as_secs() as i64)
            .unwrap_or(0);
        return Ok((bytes, meta.len() as i64, mtime_secs));
    }

    let stage = next_stage_path();
    let bytes = src_remote_driver
        .download_to_local(src_entry, &stage, pool)
        .await?;
    let up_res = dst_local_driver
        .upload_from_local(rel_path, &stage, dst_existing, pool)
        .await;
    let _ = tokio::fs::remove_file(&stage).await;
    let after = up_res?;
    Ok((bytes, after.size, after.mtime_ms / 1000))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Endpoint;

    /// Windows puts a `\` in a path it builds, and the sync layer rejects that.
    #[cfg(target_os = "windows")]
    #[test]
    fn test_conflict_copy_rel_path_uses_forward_slashes() {
        let rel = conflict_rel_for("skip/b.txt", 1_700_000_000);
        assert_eq!(rel, "skip/b.syncbear-conflict-20231114-221320.txt");
        assert!(
            crate::safe_join_rel(Path::new("root"), &rel).is_ok(),
            "the sync layer must accept {rel:?}"
        );
    }

    #[test]
    fn test_unified_engine_local_and_dropbox_stub() {
        let root = std::env::temp_dir().join(format!("syncbear-engine-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let src = root.join("src");
        let dst = root.join("dst");
        let db = root.join("state.db");
        std::fs::create_dir_all(&src).unwrap();
        std::fs::create_dir_all(&dst).unwrap();
        std::fs::write(src.join("doc.txt"), b"unified engine").unwrap();

        let pair = SyncPair {
            id: "uni-1".into(),
            name: "Unified Local".into(),
            enabled: true,
            direction: SyncDirection::Bidirectional,
            source: Endpoint::Local { path: src.clone() },
            target: Endpoint::Local { path: dst.clone() },
            db_path_override: None,
            ignore_patterns: vec![],
            excluded_paths: vec![],
            poll_interval_secs: 60,
            start_on_launch: true,
        };
        let r = run_sync_pair(&db, &pair, &RamBudget::default()).unwrap();
        assert_eq!(r.uploaded, 1);
        assert_eq!(std::fs::read(dst.join("doc.txt")).unwrap(), b"unified engine");

        let dbx_pair = SyncPair {
            id: "dbx-1".into(),
            name: "Dropbox Option".into(),
            enabled: true,
            direction: SyncDirection::Bidirectional,
            source: Endpoint::Local { path: src },
            target: Endpoint::Dropbox {
                root_path: "/SyncBear".into(),
                account_label: None,
            },
            db_path_override: None,
            ignore_patterns: vec![],
            excluded_paths: vec![],
            poll_interval_secs: 60,
            start_on_launch: true,
        };
        let err = run_sync_pair(&db, &dbx_pair, &RamBudget::default()).unwrap_err();
        assert!(err.contains("Dropbox driver not yet configured"));

        let _ = std::fs::remove_dir_all(&root);
    }

    /// Set a file's change time, so two copies can differ there.
    fn set_mtime(path: &Path, secs: u64) {
        let file = std::fs::File::options().write(true).open(path).unwrap();
        file.set_modified(std::time::UNIX_EPOCH + std::time::Duration::from_secs(secs))
            .unwrap();
    }

    fn conflict_copies(dir: &Path) -> usize {
        std::fs::read_dir(dir)
            .unwrap()
            .flatten()
            .filter(|e| e.file_name().to_string_lossy().contains("syncbear-conflict"))
            .count()
    }

    #[test]
    fn same_content_and_different_times_is_not_a_conflict() {
        let root = std::env::temp_dir().join(format!(
            "syncbear-same-content-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&root);
        let src = root.join("src");
        let dst = root.join("dst");
        let db = root.join("state.db");
        std::fs::create_dir_all(&src).unwrap();
        std::fs::create_dir_all(&dst).unwrap();

        // The same bytes on both sides, with change times a month apart.
        // This is the LICENSE case from the real tree.
        std::fs::write(src.join("LICENSE"), b"same license text").unwrap();
        std::fs::write(dst.join("LICENSE"), b"same license text").unwrap();
        set_mtime(&src.join("LICENSE"), 1_766_000_000);
        set_mtime(&dst.join("LICENSE"), 1_763_000_000);

        let pair = SyncPair {
            id: "same-1".into(),
            name: "Same content".into(),
            enabled: true,
            direction: SyncDirection::Bidirectional,
            source: Endpoint::Local { path: src.clone() },
            target: Endpoint::Local { path: dst.clone() },
            db_path_override: None,
            ignore_patterns: vec![],
            excluded_paths: vec![],
            poll_interval_secs: 60,
            start_on_launch: true,
        };

        let r1 = run_sync_pair(&db, &pair, &RamBudget::default()).unwrap();
        assert_eq!(r1.conflicts, 0, "equal content must not make a conflict");
        assert_eq!(conflict_copies(&src), 0, "no conflict copy may be written");
        assert_eq!(conflict_copies(&dst), 0, "no conflict copy may be written");

        // The same size with different bytes still makes one conflict copy.
        std::fs::write(src.join("diff.txt"), b"left").unwrap();
        std::fs::write(dst.join("diff.txt"), b"rght").unwrap();
        set_mtime(&src.join("diff.txt"), 1_766_000_000);
        set_mtime(&dst.join("diff.txt"), 1_763_000_000);

        let r2 = run_sync_pair(&db, &pair, &RamBudget::default()).unwrap();
        assert_eq!(r2.conflicts, 1, "different content must make a conflict");
        assert_eq!(
            conflict_copies(&src) + conflict_copies(&dst),
            1,
            "one conflict copy is expected"
        );

        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn test_preview_sync_pair_is_read_only() {
        let root = std::env::temp_dir().join(format!("syncbear-preview-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let src = root.join("src");
        let dst = root.join("dst");
        let db = root.join("state.db");
        std::fs::create_dir_all(&src).unwrap();
        std::fs::create_dir_all(&dst).unwrap();
        std::fs::write(src.join("to_upload.txt"), b"hello").unwrap();
        std::fs::write(dst.join("to_download.txt"), b"world").unwrap();

        let pair = SyncPair {
            id: "prev-1".into(),
            name: "Preview Pair".into(),
            enabled: true,
            direction: SyncDirection::Bidirectional,
            source: Endpoint::Local { path: src.clone() },
            target: Endpoint::Local { path: dst.clone() },
            db_path_override: None,
            ignore_patterns: vec![],
            excluded_paths: vec![],
            poll_interval_secs: 60,
            start_on_launch: true,
        };

        let preview = preview_sync_pair(&db, &pair, &RamBudget::default()).unwrap();
        assert_eq!(preview.uploads, vec!["to_upload.txt"]);
        assert_eq!(preview.downloads, vec!["to_download.txt"]);
        assert!(!dst.join("to_upload.txt").exists());
        assert!(!src.join("to_download.txt").exists());
        assert!(!db.exists());

        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn preview_lists_same_size_files_without_reading_them() {
        let root = std::env::temp_dir().join(format!(
            "syncbear-preview-size-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&root);
        let src = root.join("src");
        let dst = root.join("dst");
        let db = root.join("state.db");
        std::fs::create_dir_all(&src).unwrap();
        std::fs::create_dir_all(&dst).unwrap();
        // Equal sizes on both sides: one pair differs in content, one does not.
        std::fs::write(src.join("a.txt"), b"left").unwrap();
        std::fs::write(dst.join("a.txt"), b"rght").unwrap();
        std::fs::write(src.join("b.txt"), b"same").unwrap();
        std::fs::write(dst.join("b.txt"), b"same").unwrap();
        for name in ["a.txt", "b.txt"] {
            set_mtime(&src.join(name), 1_766_000_000);
            set_mtime(&dst.join(name), 1_763_000_000);
        }

        let pair = SyncPair {
            id: "prev-size-1".into(),
            name: "Preview size".into(),
            enabled: true,
            direction: SyncDirection::Bidirectional,
            source: Endpoint::Local { path: src.clone() },
            target: Endpoint::Local { path: dst.clone() },
            db_path_override: None,
            ignore_patterns: vec![],
            excluded_paths: vec![],
            poll_interval_secs: 60,
            start_on_launch: true,
        };

        let preview = preview_sync_pair(&db, &pair, &RamBudget::default()).unwrap();
        assert!(
            preview.conflicts.is_empty(),
            "a preview must not call these conflicts: {:?}",
            preview.conflicts
        );
        assert_eq!(preview.maybe_identical.len(), 2);
        assert!(!db.exists(), "the preview must not write state");

        // The run reads them: the equal pair makes no copy, the other does.
        let r = run_sync_pair(&db, &pair, &RamBudget::default()).unwrap();
        assert_eq!(r.conflicts, 1, "only the different pair conflicts");
        assert_eq!(conflict_copies(&src) + conflict_copies(&dst), 1);

        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn test_selective_sync_excludes_without_deleting() {
        let root = std::env::temp_dir().join(format!("syncbear-selective-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let src = root.join("src");
        let dst = root.join("dst");
        let db = root.join("state.db");
        std::fs::create_dir_all(src.join("keep")).unwrap();
        std::fs::create_dir_all(src.join("skip")).unwrap();
        std::fs::create_dir_all(&dst).unwrap();
        std::fs::write(src.join("keep/a.txt"), b"keep v1").unwrap();
        std::fs::write(src.join("skip/b.txt"), b"skip v1").unwrap();

        let mut pair = SyncPair {
            id: "sel-1".into(),
            name: "Selective Pair".into(),
            enabled: true,
            direction: SyncDirection::Bidirectional,
            source: Endpoint::Local { path: src.clone() },
            target: Endpoint::Local { path: dst.clone() },
            db_path_override: None,
            ignore_patterns: vec![],
            excluded_paths: vec![],
            poll_interval_secs: 60,
            start_on_launch: true,
        };

        // Initial full sync copies both folders.
        let r1 = run_sync_pair(&db, &pair, &RamBudget::default()).unwrap();
        assert_eq!(r1.uploaded, 2);
        assert!(dst.join("skip/b.txt").exists());

        // Exclude "skip": modify source file and add new remote file inside "skip".
        pair.excluded_paths = vec!["skip".into()];
        std::fs::write(src.join("keep/a.txt"), b"keep v2 modified").unwrap();
        std::fs::write(src.join("skip/b.txt"), b"skip local edit").unwrap();
        std::fs::write(dst.join("skip/remote_only.txt"), b"must stay untouched").unwrap();

        let r2 = run_sync_pair(&db, &pair, &RamBudget::default()).unwrap();
        assert_eq!(r2.uploaded, 1); // only keep/a.txt
        assert_eq!(r2.downloaded, 0);
        assert_eq!(r2.deleted_local, 0);
        assert_eq!(r2.deleted_remote, 0);
        assert_eq!(std::fs::read(dst.join("keep/a.txt")).unwrap(), b"keep v2 modified");
        assert_eq!(std::fs::read(dst.join("skip/b.txt")).unwrap(), b"skip v1");
        assert!(dst.join("skip/remote_only.txt").exists());
        assert!(!src.join("skip/remote_only.txt").exists());

        // Re-include "skip": remote_only.txt should now download cleanly.
        pair.excluded_paths.clear();
        let r3 = run_sync_pair(&db, &pair, &RamBudget::default()).unwrap();
        assert_eq!(r3.downloaded, 1);
        assert!(src.join("skip/remote_only.txt").exists());

        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn test_cleanup_deselected_local_only_preserves_server_and_local_only() {
        let root =
            std::env::temp_dir().join(format!("syncbear-sel-cleanup-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let src = root.join("src");
        let dst = root.join("dst");
        let db = root.join("state.db");
        std::fs::create_dir_all(src.join("keep")).unwrap();
        std::fs::create_dir_all(src.join("videos")).unwrap();
        std::fs::create_dir_all(src.join("archive")).unwrap();
        std::fs::create_dir_all(&dst).unwrap();
        std::fs::write(src.join("keep/a.txt"), b"keep").unwrap();
        std::fs::write(src.join("videos/clip.mp4"), b"video bytes").unwrap();
        std::fs::write(src.join("archive/old.txt"), b"old bytes").unwrap();

        let mut pair = SyncPair {
            id: "sel-clean-1".into(),
            name: "Selective Cleanup Pair".into(),
            enabled: true,
            direction: SyncDirection::Bidirectional,
            source: Endpoint::Local { path: src.clone() },
            target: Endpoint::Local { path: dst.clone() },
            db_path_override: None,
            ignore_patterns: vec![],
            excluded_paths: vec![],
            poll_interval_secs: 60,
            start_on_launch: true,
        };

        let r1 = run_sync_pair(&db, &pair, &RamBudget::default()).unwrap();
        assert_eq!(r1.uploaded, 3);

        // Add an unsynced local-only file inside "videos".
        std::fs::write(src.join("videos/unsynced_draft.mp4"), b"draft").unwrap();

        let new_excluded = vec!["videos".to_string(), "archive".to_string()];
        let rt = tokio::runtime::Runtime::new().unwrap();
        let report = rt
            .block_on(cleanup_deselected_local_only(
                &db,
                &pair,
                &[],
                &new_excluded,
                false,
            ))
            .unwrap();

        assert_eq!(report.removed_local_files, 2);
        assert_eq!(report.kept_local_only, 1);
        assert!(report.removed_local_dirs >= 1);
        assert!(!src.join("videos/clip.mp4").exists());
        assert!(!src.join("archive").exists());
        assert!(src.join("videos/unsynced_draft.mp4").exists());
        assert!(dst.join("videos/clip.mp4").exists());
        assert!(dst.join("archive/old.txt").exists());

        // Subsequent sync with those exclusions must NOT delete server copies.
        pair.excluded_paths = new_excluded;
        let r2 = run_sync_pair(&db, &pair, &RamBudget::default()).unwrap();
        assert_eq!(r2.deleted_remote, 0);
        assert!(dst.join("videos/clip.mp4").exists());
        assert!(dst.join("archive/old.txt").exists());

        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn test_delete_guard_protect_and_bulk_threshold() {
        let root = std::env::temp_dir().join(format!("syncbear-delguard-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let src = root.join("src");
        let dst = root.join("dst");
        let db = root.join("state.db");
        std::fs::create_dir_all(&src).unwrap();
        std::fs::create_dir_all(&dst).unwrap();
        std::fs::write(src.join("f1.txt"), b"1").unwrap();
        std::fs::write(src.join("f2.txt"), b"2").unwrap();
        std::fs::write(src.join("f3.txt"), b"3").unwrap();

        let pair = SyncPair {
            id: "dg-1".into(),
            name: "Delete Guard Pair".into(),
            enabled: true,
            direction: SyncDirection::Bidirectional,
            source: Endpoint::Local { path: src.clone() },
            target: Endpoint::Local { path: dst.clone() },
            db_path_override: None,
            ignore_patterns: vec![],
            excluded_paths: vec![],
            poll_interval_secs: 60,
            start_on_launch: true,
        };

        let no_del = DeleteGuardConfig {
            policy: DeletePolicy::ProtectNoDelete,
            bulk_guard_enabled: true,
            max_deletions_per_run: 25,
        };
        run_sync_pair_with_guard(&db, &pair, &RamBudget::default(), &no_del).unwrap();

        // Remove all 3 files from target -> ProtectNoDelete keeps all 3 on source.
        std::fs::remove_file(dst.join("f1.txt")).unwrap();
        std::fs::remove_file(dst.join("f2.txt")).unwrap();
        std::fs::remove_file(dst.join("f3.txt")).unwrap();

        let r_blocked =
            run_sync_pair_with_guard(&db, &pair, &RamBudget::default(), &no_del).unwrap();
        assert_eq!(r_blocked.deleted_local, 0);
        assert!(src.join("f1.txt").exists());
        assert!(src.join("f2.txt").exists());
        assert!(src.join("f3.txt").exists());
        assert!(!r_blocked.warnings.is_empty());
        assert_eq!(r_blocked.planned_delete_local.len(), 3);
        assert!(r_blocked.planned_delete_local.contains(&"f1.txt".into()));
        assert!(r_blocked.planned_delete_remote.is_empty());

        // Bulk threshold = 2: 3 planned deletions pause safely without deleting.
        let bulk_guard = DeleteGuardConfig {
            policy: DeletePolicy::PermanentDelete,
            bulk_guard_enabled: true,
            max_deletions_per_run: 2,
        };
        let r_bulk =
            run_sync_pair_with_guard(&db, &pair, &RamBudget::default(), &bulk_guard).unwrap();
        assert!(r_bulk.paused_reason.is_some());
        assert_eq!(r_bulk.deleted_local, 0);
        assert!(src.join("f1.txt").exists());
        assert_eq!(r_bulk.planned_delete_local.len(), 3);
        assert!(r_bulk.planned_delete_local.contains(&"f2.txt".into()));
        assert!(r_bulk.planned_delete_remote.is_empty());

        let p_bulk =
            preview_sync_pair_with_guard(&db, &pair, &RamBudget::default(), &bulk_guard).unwrap();
        assert!(p_bulk.paused_reason.is_some());
        assert_eq!(p_bulk.delete_local.len(), 3);
        assert!(p_bulk.delete_remote.is_empty());

        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn test_delete_guard_runs_only_approved_deletions_when_more_remain() {
        let root = std::env::temp_dir().join(format!("syncbear-delapprove-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let src = root.join("src");
        let dst = root.join("dst");
        let db = root.join("state.db");
        std::fs::create_dir_all(&src).unwrap();
        std::fs::create_dir_all(&dst).unwrap();
        std::fs::write(src.join("f1.txt"), b"1").unwrap();
        std::fs::write(src.join("f2.txt"), b"2").unwrap();
        std::fs::write(src.join("f3.txt"), b"3").unwrap();

        let pair = SyncPair {
            id: "dg-approve".into(),
            name: "Delete Guard Approve Pair".into(),
            enabled: true,
            direction: SyncDirection::Bidirectional,
            source: Endpoint::Local { path: src.clone() },
            target: Endpoint::Local { path: dst.clone() },
            db_path_override: None,
            ignore_patterns: vec![],
            excluded_paths: vec![],
            poll_interval_secs: 60,
            start_on_launch: true,
        };
        run_sync_pair(&db, &pair, &RamBudget::default()).unwrap();
        for name in ["f1.txt", "f2.txt", "f3.txt"] {
            std::fs::remove_file(dst.join(name)).unwrap();
        }

        let guard = DeleteGuardConfig {
            policy: DeletePolicy::PermanentDelete,
            bulk_guard_enabled: true,
            max_deletions_per_run: 1,
        };
        let one_approved = ApprovedDeletions {
            local: ["f1.txt".to_string()].into_iter().collect(),
            remote: HashSet::new(),
        };
        let first = run_sync_pair_with_guard_and_approvals(
            &db,
            &pair,
            &RamBudget::default(),
            &guard,
            &one_approved,
        )
        .unwrap();
        assert!(first.paused_reason.is_none());
        assert_eq!(first.deleted_local, 1);
        assert!(!src.join("f1.txt").exists());
        assert!(src.join("f2.txt").exists());
        assert!(src.join("f3.txt").exists());
        assert_eq!(first.planned_delete_local.len(), 2);
        assert!(!first.planned_delete_local.contains(&"f1.txt".into()));
        assert!(first.planned_delete_local.contains(&"f2.txt".into()));
        assert!(first.planned_delete_local.contains(&"f3.txt".into()));

        let rest_approved = ApprovedDeletions {
            local: ["f2.txt".to_string(), "f3.txt".to_string()]
                .into_iter()
                .collect(),
            remote: HashSet::new(),
        };
        let second = run_sync_pair_with_guard_and_approvals(
            &db,
            &pair,
            &RamBudget::default(),
            &guard,
            &rest_approved,
        )
        .unwrap();
        assert!(second.paused_reason.is_none());
        assert_eq!(second.deleted_local, 2);
        assert!(second.planned_delete_local.is_empty());
        assert!(!src.join("f2.txt").exists());
        assert!(!src.join("f3.txt").exists());

        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn test_partial_transfer_failure_persists_succeeded_baselines() {
        let root = std::env::temp_dir().join(format!("syncbear-partial-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let src = root.join("src");
        let dst = root.join("dst");
        let db = root.join("state.db");
        std::fs::create_dir_all(&src).unwrap();
        // Create an empty directory at dst/fail.txt so uploading file fail.txt fails on rename.
        std::fs::create_dir_all(dst.join("fail.txt")).unwrap();
        std::fs::write(src.join("ok.txt"), b"ok bytes").unwrap();
        std::fs::write(src.join("fail.txt"), b"will collide with dir").unwrap();

        let pair = SyncPair {
            id: "partial-1".into(),
            name: "Partial Pair".into(),
            enabled: true,
            direction: SyncDirection::UploadOnly,
            source: Endpoint::Local { path: src },
            target: Endpoint::Local { path: dst.clone() },
            db_path_override: None,
            ignore_patterns: vec![],
            excluded_paths: vec![],
            poll_interval_secs: 60,
            start_on_launch: true,
        };

        let err = run_sync_pair(&db, &pair, &RamBudget::default()).unwrap_err();
        assert!(err.contains("1 transfer(s) succeeded, 1 failed"), "got: {err}");
        assert_eq!(std::fs::read(dst.join("ok.txt")).unwrap(), b"ok bytes");

        let conn = open_state_db(&db).unwrap();
        let baselines = load_pair_file_states(&conn, &pair.id).unwrap();
        assert!(baselines.contains_key("ok.txt"));
        assert!(!baselines.contains_key("fail.txt"));

        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn persisted_approvals_survive_partial_failure_and_clear_on_success() {
        let root =
            std::env::temp_dir().join(format!("syncbear-persisted-appr-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let src = root.join("src");
        let dst = root.join("dst");
        let db = root.join("state.db");
        std::fs::create_dir_all(&src).unwrap();
        std::fs::create_dir_all(&dst).unwrap();
        std::fs::write(src.join("a.txt"), b"a").unwrap();
        std::fs::write(src.join("b.txt"), b"b").unwrap();

        let pair = SyncPair {
            id: "persisted-appr".into(),
            name: "Persisted Approval Pair".into(),
            enabled: true,
            direction: SyncDirection::Bidirectional,
            source: Endpoint::Local { path: src.clone() },
            target: Endpoint::Local { path: dst.clone() },
            db_path_override: None,
            ignore_patterns: vec![],
            excluded_paths: vec![],
            poll_interval_secs: 60,
            start_on_launch: true,
        };
        run_sync_pair(&db, &pair, &RamBudget::default()).unwrap();

        // Remove both files on target and create a failing upload (file collides with dir).
        std::fs::remove_file(dst.join("a.txt")).unwrap();
        std::fs::remove_file(dst.join("b.txt")).unwrap();
        std::fs::write(src.join("fail.txt"), b"boom").unwrap();
        std::fs::create_dir_all(dst.join("fail.txt")).unwrap();

        let guard = DeleteGuardConfig {
            policy: DeletePolicy::PermanentDelete,
            bulk_guard_enabled: true,
            max_deletions_per_run: 1,
        };

        // Record blocked deletions as the runner does before approval.
        crate::save_blocked_deletions(
            &db,
            &crate::BlockedDeletionsRecord {
                pair_id: pair.id.clone(),
                reason: "Delete Guard triggered".into(),
                local_paths: vec!["a.txt".into(), "b.txt".into()],
                remote_paths: vec![],
            },
        )
        .unwrap();

        // Persist approvals for a.txt and b.txt.
        let approvals = ApprovedDeletions {
            local: ["a.txt", "b.txt"].into_iter().map(String::from).collect(),
            remote: HashSet::new(),
        };
        crate::save_approved_deletions(&db, &pair.id, &approvals).unwrap();

        // First run fails on fail.txt, but deletions ran first and were pruned from blocked list.
        let err = run_sync_pair_with_guard(&db, &pair, &RamBudget::default(), &guard).unwrap_err();
        assert!(err.contains("failed"), "got: {err}");
        assert!(!src.join("a.txt").exists());
        assert!(!src.join("b.txt").exists());
        assert!(
            crate::load_blocked_deletions(&db, &pair.id)
                .unwrap()
                .is_none(),
            "completed deletions should be pruned from blocked_deletions even on error"
        );
        // The completed deletions were removed from approved_deletions.
        let remaining_appr = crate::load_approved_deletions(&db, &pair.id).unwrap();
        assert!(remaining_appr.local.is_empty());

        // Now test a clean completion clears any leftover approval so future deletions are guarded.
        std::fs::remove_dir_all(dst.join("fail.txt")).unwrap();
        crate::save_approved_deletions(
            &db,
            &pair.id,
            &ApprovedDeletions {
                local: ["stale1.txt", "stale2.txt"]
                    .into_iter()
                    .map(String::from)
                    .collect(),
                remote: HashSet::new(),
            },
        )
        .unwrap();
        let clean = run_sync_pair_with_guard(&db, &pair, &RamBudget::default(), &guard).unwrap();
        assert!(clean.paused_reason.is_none());
        let after_clean = crate::load_approved_deletions(&db, &pair.id).unwrap();
        assert!(after_clean.local.is_empty());
        assert!(after_clean.remote.is_empty());

        // Now introduce two new deletions and verify they are still guarded.
        std::fs::write(src.join("c.txt"), b"c").unwrap();
        std::fs::write(src.join("d.txt"), b"d").unwrap();
        run_sync_pair_with_guard(&db, &pair, &RamBudget::default(), &guard).unwrap();
        std::fs::remove_file(dst.join("c.txt")).unwrap();
        std::fs::remove_file(dst.join("d.txt")).unwrap();
        let paused = run_sync_pair_with_guard(&db, &pair, &RamBudget::default(), &guard).unwrap();
        assert!(paused.paused_reason.is_some());
        assert_eq!(paused.planned_delete_local.len(), 2);

        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn prune_blocked_deletions_keeps_unexecuted_paths_on_error() {
        let root =
            std::env::temp_dir().join(format!("syncbear-prune-partial-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let src = root.join("src");
        let dst = root.join("dst");
        let db = root.join("state.db");
        std::fs::create_dir_all(&src).unwrap();
        std::fs::create_dir_all(&dst).unwrap();
        std::fs::write(src.join("a.txt"), b"a").unwrap();
        std::fs::write(src.join("b.txt"), b"b").unwrap();
        std::fs::write(src.join("c.txt"), b"c").unwrap();

        let pair = SyncPair {
            id: "prune-partial".into(),
            name: "Prune Partial Pair".into(),
            enabled: true,
            direction: SyncDirection::Bidirectional,
            source: Endpoint::Local { path: src.clone() },
            target: Endpoint::Local { path: dst.clone() },
            db_path_override: None,
            ignore_patterns: vec![],
            excluded_paths: vec![],
            poll_interval_secs: 60,
            start_on_launch: true,
        };
        run_sync_pair(&db, &pair, &RamBudget::default()).unwrap();

        std::fs::remove_file(dst.join("a.txt")).unwrap();
        std::fs::remove_file(dst.join("b.txt")).unwrap();
        std::fs::remove_file(dst.join("c.txt")).unwrap();
        std::fs::write(src.join("fail.txt"), b"boom").unwrap();
        std::fs::create_dir_all(dst.join("fail.txt")).unwrap();

        crate::save_blocked_deletions(
            &db,
            &crate::BlockedDeletionsRecord {
                pair_id: pair.id.clone(),
                reason: "Delete Guard triggered".into(),
                local_paths: vec!["a.txt".into(), "b.txt".into(), "c.txt".into()],
                remote_paths: vec![],
            },
        )
        .unwrap();
        crate::save_approved_deletions(
            &db,
            &pair.id,
            &ApprovedDeletions {
                local: ["a.txt".to_string()].into_iter().collect(),
                remote: HashSet::new(),
            },
        )
        .unwrap();

        let guard = DeleteGuardConfig {
            policy: DeletePolicy::PermanentDelete,
            bulk_guard_enabled: true,
            max_deletions_per_run: 1,
        };
        // Approve a.txt while b.txt and c.txt stay unapproved (> threshold 1); fail.txt causes Err.
        let err = run_sync_pair_with_guard(&db, &pair, &RamBudget::default(), &guard).unwrap_err();
        assert!(err.contains("failed"), "got: {err}");
        assert!(!src.join("a.txt").exists());
        assert!(src.join("b.txt").exists());
        assert!(src.join("c.txt").exists());

        let remaining = crate::load_blocked_deletions(&db, &pair.id)
            .unwrap()
            .expect("b.txt and c.txt should remain in blocked_deletions");
        assert_eq!(remaining.local_paths, vec!["b.txt".to_string(), "c.txt".to_string()]);

        let _ = std::fs::remove_dir_all(&root);
    }
}
