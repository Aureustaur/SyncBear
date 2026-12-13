use crate::{expand_tilde, Endpoint, SyncPair};
use std::path::{Path, PathBuf};
use std::time::UNIX_EPOCH;

const CONFLICT_MARKER: &str = ".syncbear-conflict-";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConflictResolution {
    KeepOriginal,
    KeepConflictCopy,
    KeepBoth,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConflictRecord {
    pub pair_id: String,
    pub pair_name: String,
    pub conflict_rel_path: String,
    pub original_rel_path: String,
    pub conflict_abs_path: PathBuf,
    pub original_abs_path: PathBuf,
    pub conflict_size: u64,
    pub original_size: Option<u64>,
    pub conflict_mtime_secs: i64,
    pub original_mtime_secs: Option<i64>,
    pub stamp: String,
}

/// A rule that resolves many conflicts at once.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BulkConflictChoice {
    /// Keep the file at the normal path.
    Original,
    /// Keep the `.syncbear-conflict-*` copy.
    ConflictCopy,
    /// Keep the file with the later change time.
    Newest,
    /// Keep the larger file.
    Largest,
    /// Keep the smaller file.
    Smallest,
    /// Keep both files.
    Both,
}

impl BulkConflictChoice {
    /// Every choice, in the order the window shows them.
    pub fn all() -> [Self; 6] {
        [
            Self::Original,
            Self::ConflictCopy,
            Self::Newest,
            Self::Largest,
            Self::Smallest,
            Self::Both,
        ]
    }

    /// The name the window shows on the button.
    pub fn label(self) -> &'static str {
        match self {
            Self::Original => "Keep all originals",
            Self::ConflictCopy => "Keep all conflict copies",
            Self::Newest => "Keep all newest",
            Self::Largest => "Keep all largest",
            Self::Smallest => "Keep all smallest",
            Self::Both => "Keep both on all",
        }
    }

    /// One line that says what this rule does, for the confirm step.
    pub fn summary(self) -> &'static str {
        match self {
            Self::Original => {
                "keeps the file at the normal path and removes the conflict copies"
            }
            Self::ConflictCopy => "replaces the file at the normal path with each conflict copy",
            Self::Newest => "keeps the file with the later change time",
            Self::Largest => "keeps the larger file",
            Self::Smallest => "keeps the smaller file",
            Self::Both => "keeps both files, and the copies get clear names",
        }
    }

    /// The resolution for one conflict.
    ///
    /// When the original file is gone, the copy is the only file left, so it
    /// wins for every rule. A tie keeps the file at the normal path.
    pub fn resolution_for(self, record: &ConflictRecord) -> ConflictResolution {
        let keep_copy = match self {
            Self::Original => false,
            Self::ConflictCopy => true,
            Self::Both => return ConflictResolution::KeepBoth,
            Self::Newest => match record.original_mtime_secs {
                Some(original) => record.conflict_mtime_secs > original,
                None => true,
            },
            Self::Largest => match record.original_size {
                Some(original) => record.conflict_size > original,
                None => true,
            },
            Self::Smallest => match record.original_size {
                Some(original) => record.conflict_size < original,
                None => true,
            },
        };
        if keep_copy {
            ConflictResolution::KeepConflictCopy
        } else {
            ConflictResolution::KeepOriginal
        }
    }
}

/// True for the Nextcloud client's conflict copy name, such as
/// `report (conflicted copy 2026-12-08 180047).pdf`.
///
/// The stamp must look like a date and a time, so a file that only talks about
/// conflicts is not mistaken for a copy.
pub fn has_client_conflict_suffix(rel_path: &str) -> bool {
    const MARK: &str = " (conflicted copy ";
    let name = rel_path
        .rsplit(|c| c == '/' || c == '\\')
        .next()
        .unwrap_or(rel_path);
    let Some(start) = name.rfind(MARK) else {
        return false;
    };
    let after = &name[start + MARK.len()..];
    let Some(end) = after.find(')') else {
        return false;
    };
    let stamp = &after[..end];
    let tail = &after[end + 1..];
    if !(tail.is_empty() || tail.starts_with('.')) {
        return false;
    }
    // "YYYY-MM-DD HHMMSS"
    let bytes = stamp.as_bytes();
    bytes.len() == 17
        && bytes[4] == b'-'
        && bytes[7] == b'-'
        && bytes[10] == b' '
        && bytes
            .iter()
            .enumerate()
            .all(|(i, b)| matches!(i, 4 | 7 | 10) || b.is_ascii_digit())
}

fn is_valid_stamp(stamp: &str) -> bool {
    let bytes = stamp.as_bytes();
    if bytes.len() != 15 || bytes[8] != b'-' {
        return false;
    }
    bytes[..8].iter().all(u8::is_ascii_digit) && bytes[9..].iter().all(u8::is_ascii_digit)
}

/// Parse a relative conflict copy path into `(original_rel_path, stamp)` if valid.
///
/// Supports forms generated by `conflict_path_for`:
/// - `<stem>.syncbear-conflict-<YYYYMMDD-HHMMSS>.<ext>` -> `<stem>.<ext>`
/// - `<name>.syncbear-conflict-<YYYYMMDD-HHMMSS>` -> `<name>`
pub fn parse_conflict_filename(rel_path: &str) -> Option<(String, String)> {
    let norm = rel_path.replace('\\', "/");
    let (dir_prefix, file_name) = match norm.rsplit_once('/') {
        Some((d, f)) => (Some(d), f),
        None => (None, norm.as_str()),
    };

    let marker_idx = file_name.rfind(CONFLICT_MARKER)?;
    let stem = &file_name[..marker_idx];
    if stem.is_empty() {
        return None;
    }
    let after_marker = &file_name[marker_idx + CONFLICT_MARKER.len()..];

    let (stamp, orig_name) = if after_marker.len() == 15 {
        if !is_valid_stamp(after_marker) {
            return None;
        }
        (after_marker.to_string(), stem.to_string())
    } else if after_marker.len() > 16 && after_marker.as_bytes()[15] == b'.' {
        let stamp_part = &after_marker[..15];
        if !is_valid_stamp(stamp_part) {
            return None;
        }
        let ext = &after_marker[16..];
        if ext.is_empty() {
            return None;
        }
        (stamp_part.to_string(), format!("{stem}.{ext}"))
    } else {
        return None;
    };

    let orig_rel = match dir_prefix {
        Some(d) => format!("{d}/{orig_name}"),
        None => orig_name,
    };
    Some((orig_rel, stamp))
}

fn file_meta_stats(path: &Path) -> Option<(u64, i64)> {
    let meta = std::fs::metadata(path).ok()?;
    if !meta.is_file() {
        return None;
    }
    let mtime = meta
        .modified()
        .ok()
        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0);
    Some((meta.len(), mtime))
}

/// Scan a local/NAS pair root for `.syncbear-conflict-<YYYYMMDD-HHMMSS>` files.
pub fn scan_pair_conflicts(pair: &SyncPair) -> Vec<ConflictRecord> {
    let root = match &pair.source {
        Endpoint::Local { path } => expand_tilde(path),
        Endpoint::NasSmb { mount_path, .. } => {
            if !pair.source.is_ready() {
                return Vec::new();
            }
            expand_tilde(mount_path)
        }
        _ => return Vec::new(),
    };

    if !root.is_dir() {
        return Vec::new();
    }

    let mut records = Vec::new();
    let mut stack: Vec<(String, PathBuf)> = vec![(String::new(), root.clone())];

    while let Some((rel_dir, abs_dir)) = stack.pop() {
        let Ok(rd) = std::fs::read_dir(&abs_dir) else {
            continue;
        };
        for entry_res in rd.flatten() {
            let child_abs = entry_res.path();
            let Ok(meta) = std::fs::symlink_metadata(&child_abs) else {
                continue;
            };
            if meta.file_type().is_symlink() {
                continue;
            }
            let Some(name) = entry_res.file_name().to_str().map(str::to_string) else {
                continue;
            };
            if name.ends_with(".syncbear-tmp") {
                continue;
            }
            let child_rel = if rel_dir.is_empty() {
                name
            } else {
                format!("{rel_dir}/{name}")
            };

            if meta.is_dir() {
                stack.push((child_rel, child_abs));
            } else if meta.is_file()
                && let Some((original_rel_path, stamp)) = parse_conflict_filename(&child_rel)
            {
                    let original_abs_path = root.join(&original_rel_path);
                    let conflict_mtime_secs = meta
                        .modified()
                        .ok()
                        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
                        .map(|d| d.as_secs() as i64)
                        .unwrap_or(0);
                    let orig_stats = file_meta_stats(&original_abs_path);
                    records.push(ConflictRecord {
                        pair_id: pair.id.clone(),
                        pair_name: pair.name.clone(),
                        conflict_rel_path: child_rel,
                        original_rel_path,
                        conflict_abs_path: child_abs,
                        original_abs_path,
                        conflict_size: meta.len(),
                        original_size: orig_stats.map(|(sz, _)| sz),
                        conflict_mtime_secs,
                        original_mtime_secs: orig_stats.map(|(_, mt)| mt),
                        stamp,
                    });
            }
        }
    }

    records.sort_by(|a, b| {
        b.stamp
            .cmp(&a.stamp)
            .then_with(|| a.conflict_rel_path.cmp(&b.conflict_rel_path))
    });
    records
}

fn remove_or_trash(path: &Path, move_to_trash: bool) -> Result<(), String> {
    if !path.exists() {
        return Ok(());
    }
    if move_to_trash {
        crate::trash::move_to_trash(path)?;
    } else {
        std::fs::remove_file(path).map_err(|e| format!("remove {}: {e}", path.display()))?;
    }
    Ok(())
}

fn build_kept_both_path(original_abs: &Path, stamp: &str) -> PathBuf {
    let file_name = original_abs
        .file_name()
        .map(|n| n.to_string_lossy().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "file".to_string());
    let (stem, ext) = match file_name.rsplit_once('.') {
        Some((s, e)) if !s.is_empty() && !e.is_empty() => (s.to_string(), Some(e.to_string())),
        _ => (file_name, None),
    };
    let parent = original_abs
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));

    let mut suffix = 1usize;
    loop {
        let copy_name = match (&ext, suffix) {
            (Some(e), 1) => format!("{stem} (kept {stamp}).{e}"),
            (Some(e), n) => format!("{stem} (kept {stamp}-{n}).{e}"),
            (None, 1) => format!("{stem} (kept {stamp})"),
            (None, n) => format!("{stem} (kept {stamp}-{n})"),
        };
        let candidate = parent.join(copy_name);
        if !candidate.exists() {
            return candidate;
        }
        suffix += 1;
    }
}

/// Resolve a conflict record cleanly on disk.
pub fn resolve_conflict(
    record: &ConflictRecord,
    resolution: ConflictResolution,
    move_to_trash: bool,
) -> Result<String, String> {
    if !record.conflict_abs_path.exists() {
        return Err(format!(
            "Conflict file '{}' no longer exists",
            record.conflict_rel_path
        ));
    }

    match resolution {
        ConflictResolution::KeepOriginal => {
            remove_or_trash(&record.conflict_abs_path, move_to_trash)?;
            Ok(format!(
                "Kept original '{}' (removed conflict copy)",
                record.original_rel_path
            ))
        }
        ConflictResolution::KeepConflictCopy => {
            if record.original_abs_path.exists() {
                remove_or_trash(&record.original_abs_path, move_to_trash)?;
            }
            if let Some(parent) = record.original_abs_path.parent()
                && !parent.as_os_str().is_empty()
            {
                std::fs::create_dir_all(parent)
                    .map_err(|e| format!("mkdir {}: {e}", parent.display()))?;
            }
            std::fs::rename(&record.conflict_abs_path, &record.original_abs_path).map_err(|e| {
                format!(
                    "rename {} -> {}: {e}",
                    record.conflict_abs_path.display(),
                    record.original_abs_path.display()
                )
            })?;
            Ok(format!(
                "Replaced '{}' with conflict copy '{}'",
                record.original_rel_path, record.conflict_rel_path
            ))
        }
        ConflictResolution::KeepBoth => {
            let kept_path = build_kept_both_path(&record.original_abs_path, &record.stamp);
            std::fs::rename(&record.conflict_abs_path, &kept_path).map_err(|e| {
                format!(
                    "rename {} -> {}: {e}",
                    record.conflict_abs_path.display(),
                    kept_path.display()
                )
            })?;
            Ok(format!(
                "Kept both: renamed conflict copy to '{}'",
                kept_path
                    .file_name()
                    .map(|n| n.to_string_lossy().to_string())
                    .unwrap_or_default()
            ))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::SyncDirection;

    #[test]
    fn test_parse_conflict_filename_variants() {
        assert_eq!(
            parse_conflict_filename("docs/notes.syncbear-conflict-20261209-153000.md"),
            Some(("docs/notes.md".into(), "20261209-153000".into()))
        );
        assert_eq!(
            parse_conflict_filename("README.syncbear-conflict-20261209-010203"),
            Some(("README".into(), "20261209-010203".into()))
        );
        assert_eq!(
            parse_conflict_filename(".gitignore.syncbear-conflict-20261209-120000"),
            Some((".gitignore".into(), "20261209-120000".into()))
        );
        assert_eq!(
            parse_conflict_filename("sub/archive.tar.syncbear-conflict-20261209-120000.gz"),
            Some(("sub/archive.tar.gz".into(), "20261209-120000".into()))
        );
        assert_eq!(parse_conflict_filename("docs/normal.txt"), None);
        assert_eq!(
            parse_conflict_filename(".syncbear-conflict-20261209-120000.txt"),
            None
        );
        assert_eq!(
            parse_conflict_filename("bad.syncbear-conflict-notastamp.txt"),
            None
        );
    }

    fn record(conflict_size: u64, original_size: Option<u64>, conflict_mtime: i64, original_mtime: Option<i64>) -> ConflictRecord {
        ConflictRecord {
            pair_id: "p".into(),
            pair_name: "P".into(),
            conflict_rel_path: "a.syncbear-conflict-20261209-100000.txt".into(),
            original_rel_path: "a.txt".into(),
            conflict_abs_path: PathBuf::from("/tmp/a-conflict.txt"),
            original_abs_path: PathBuf::from("/tmp/a.txt"),
            conflict_size,
            original_size,
            conflict_mtime_secs: conflict_mtime,
            original_mtime_secs: original_mtime,
            stamp: "20261209-100000".into(),
        }
    }

    #[test]
    fn bulk_choices_pick_the_file_they_promise() {
        // Copy is 300 bytes and newer; original is 100 bytes and older.
        let rec = record(300, Some(100), 2_000, Some(1_000));
        assert_eq!(
            BulkConflictChoice::Original.resolution_for(&rec),
            ConflictResolution::KeepOriginal
        );
        assert_eq!(
            BulkConflictChoice::ConflictCopy.resolution_for(&rec),
            ConflictResolution::KeepConflictCopy
        );
        assert_eq!(
            BulkConflictChoice::Both.resolution_for(&rec),
            ConflictResolution::KeepBoth
        );
        assert_eq!(
            BulkConflictChoice::Newest.resolution_for(&rec),
            ConflictResolution::KeepConflictCopy
        );
        assert_eq!(
            BulkConflictChoice::Largest.resolution_for(&rec),
            ConflictResolution::KeepConflictCopy
        );
        assert_eq!(
            BulkConflictChoice::Smallest.resolution_for(&rec),
            ConflictResolution::KeepOriginal
        );

        // A tie keeps the file at the normal path.
        let tie = record(100, Some(100), 1_000, Some(1_000));
        assert_eq!(
            BulkConflictChoice::Newest.resolution_for(&tie),
            ConflictResolution::KeepOriginal
        );
        assert_eq!(
            BulkConflictChoice::Smallest.resolution_for(&tie),
            ConflictResolution::KeepOriginal
        );

        // With the original gone, the copy is the only file left.
        let alone = record(100, None, 1_000, None);
        for choice in BulkConflictChoice::all() {
            if choice == BulkConflictChoice::Original {
                continue;
            }
            if choice == BulkConflictChoice::Both {
                continue;
            }
            assert_eq!(
                choice.resolution_for(&alone),
                ConflictResolution::KeepConflictCopy,
                "{choice:?} must keep the only file left"
            );
        }
    }

    #[test]
    fn test_scan_and_resolve_conflicts() {
        let root = std::env::temp_dir().join(format!("syncbear-conflicts-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let src = root.join("src");
        let dst = root.join("dst");
        std::fs::create_dir_all(src.join("nested")).unwrap();
        std::fs::create_dir_all(&dst).unwrap();

        std::fs::write(src.join("a.txt"), b"orig a").unwrap();
        std::fs::write(src.join("a.syncbear-conflict-20261209-100000.txt"), b"conf a").unwrap();
        std::fs::write(src.join("nested/b.md"), b"orig b").unwrap();
        std::fs::write(
            src.join("nested/b.syncbear-conflict-20261209-110000.md"),
            b"conf b",
        )
        .unwrap();
        std::fs::write(src.join("c.txt"), b"orig c").unwrap();
        std::fs::write(src.join("c.syncbear-conflict-20261209-120000.txt"), b"conf c").unwrap();

        let pair = SyncPair {
            id: "conf-1".into(),
            name: "Conflicts Pair".into(),
            enabled: true,
            direction: SyncDirection::Bidirectional,
            source: Endpoint::Local { path: src.clone() },
            target: Endpoint::Local { path: dst },
            db_path_override: None,
            ignore_patterns: vec![],
            excluded_paths: vec![],
            poll_interval_secs: 60,
            start_on_launch: true,
        };

        let found = scan_pair_conflicts(&pair);
        assert_eq!(found.len(), 3);
        assert_eq!(found[0].original_rel_path, "c.txt");
        assert_eq!(found[1].original_rel_path, "nested/b.md");
        assert_eq!(found[2].original_rel_path, "a.txt");

        // 1. KeepBoth on c.txt
        resolve_conflict(&found[0], ConflictResolution::KeepBoth, false).unwrap();
        assert!(src.join("c.txt").exists());
        assert!(src.join("c (kept 20261209-120000).txt").exists());

        // 2. KeepConflictCopy on nested/b.md
        resolve_conflict(&found[1], ConflictResolution::KeepConflictCopy, false).unwrap();
        assert_eq!(std::fs::read(src.join("nested/b.md")).unwrap(), b"conf b");
        assert!(!src.join("nested/b.syncbear-conflict-20261209-110000.md").exists());

        // 3. KeepOriginal on a.txt
        resolve_conflict(&found[2], ConflictResolution::KeepOriginal, false).unwrap();
        assert_eq!(std::fs::read(src.join("a.txt")).unwrap(), b"orig a");
        assert!(!src.join("a.syncbear-conflict-20261209-100000.txt").exists());

        assert!(scan_pair_conflicts(&pair).is_empty());
        let _ = std::fs::remove_dir_all(&root);
    }
}
