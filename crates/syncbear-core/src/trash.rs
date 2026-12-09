use crate::timeparse::civil_from_days;
use crate::{now_epoch_secs, stream_copy_blocking};
use percent_encoding::{utf8_percent_encode, AsciiSet, CONTROLS};
use std::path::{Path, PathBuf};

const TRASH_PATH_ENCODE_SET: &AsciiSet = &CONTROLS
    .add(b' ')
    .add(b'%')
    .add(b'#')
    .add(b'?')
    .add(b'=')
    .add(b'&');

fn format_utc_iso(epoch_secs: u64) -> String {
    let days = (epoch_secs / 86_400) as i64;
    let rem = epoch_secs % 86_400;
    let hour = rem / 3600;
    let min = (rem % 3600) / 60;
    let sec = rem % 60;
    let (year, month, day) = civil_from_days(days);
    format!("{year:04}-{month:02}-{day:02}T{hour:02}:{min:02}:{sec:02}")
}

/// Default FreeDesktop.org user Trash root (`$XDG_DATA_HOME/Trash`).
pub fn xdg_trash_root() -> PathBuf {
    dirs::data_local_dir()
        .unwrap_or_else(|| PathBuf::from("."))
        .join("Trash")
}

/// Move a local file or directory into the user's FreeDesktop.org Trash.
pub fn move_to_trash(path: &Path) -> Result<PathBuf, String> {
    move_to_trash_in_dir(path, &xdg_trash_root())
}

/// Move `path` into `trash_root` following the FreeDesktop.org Trash specification.
pub fn move_to_trash_in_dir(path: &Path, trash_root: &Path) -> Result<PathBuf, String> {
    if !path.exists() {
        return Ok(trash_root.to_path_buf());
    }
    let abs_path = std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
    let files_dir = trash_root.join("files");
    let info_dir = trash_root.join("info");
    std::fs::create_dir_all(&files_dir)
        .map_err(|e| format!("create trash files dir {}: {e}", files_dir.display()))?;
    std::fs::create_dir_all(&info_dir)
        .map_err(|e| format!("create trash info dir {}: {e}", info_dir.display()))?;

    let orig_name = path
        .file_name()
        .map(|n| n.to_string_lossy().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "deleted_item".to_string());

    let (stem, ext) = match orig_name.rsplit_once('.') {
        Some((s, e)) if !s.is_empty() => (s.to_string(), Some(e.to_string())),
        _ => (orig_name.clone(), None),
    };

    let mut candidate_name = orig_name.clone();
    let mut counter = 1usize;
    while files_dir.join(&candidate_name).exists()
        || info_dir.join(format!("{candidate_name}.trashinfo")).exists()
    {
        candidate_name = match &ext {
            Some(e) => format!("{stem}.{counter}.{e}"),
            None => format!("{stem}.{counter}"),
        };
        counter += 1;
    }

    let trash_file = files_dir.join(&candidate_name);
    let trash_info = info_dir.join(format!("{candidate_name}.trashinfo"));

    let abs_str = abs_path.to_string_lossy();
    let encoded_orig = utf8_percent_encode(&abs_str, TRASH_PATH_ENCODE_SET);
    let deletion_date = format_utc_iso(now_epoch_secs());
    let info_content =
        format!("[Trash Info]\nPath={encoded_orig}\nDeletionDate={deletion_date}\n");

    std::fs::write(&trash_info, info_content)
        .map_err(|e| format!("write {}: {e}", trash_info.display()))?;

    if let Err(rename_err) = std::fs::rename(path, &trash_file) {
        if path.is_file() {
            if let Err(copy_err) = stream_copy_blocking(path, &trash_file, 1024 * 1024) {
                let _ = std::fs::remove_file(&trash_info);
                return Err(format!(
                    "move to trash failed ({rename_err}; copy fallback: {copy_err})"
                ));
            }
            if let Err(rm_err) = std::fs::remove_file(path) {
                let _ = std::fs::remove_file(&trash_file);
                let _ = std::fs::remove_file(&trash_info);
                return Err(format!("remove original after trash copy: {rm_err}"));
            }
        } else {
            let _ = std::fs::remove_file(&trash_info);
            return Err(format!("move {} to trash: {rename_err}", path.display()));
        }
    }

    Ok(trash_file)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_move_to_trash_in_dir_creates_trashinfo_and_deduplicates() {
        let root = std::env::temp_dir().join(format!("syncbear-trash-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let work = root.join("work");
        let trash = root.join("Trash");
        std::fs::create_dir_all(&work).unwrap();

        let f1 = work.join("notes final.txt");
        std::fs::write(&f1, b"first version").unwrap();
        let trashed1 = move_to_trash_in_dir(&f1, &trash).unwrap();
        assert!(!f1.exists());
        assert!(trashed1.exists());
        let info1 = std::fs::read_to_string(trash.join("info/notes final.txt.trashinfo")).unwrap();
        assert!(info1.contains("[Trash Info]"));
        assert!(info1.contains("Path="));
        assert!(info1.contains("DeletionDate="));

        // Second file with same name gets deduplicated cleanly.
        std::fs::write(&f1, b"second version").unwrap();
        let trashed2 = move_to_trash_in_dir(&f1, &trash).unwrap();
        assert_ne!(trashed1, trashed2);
        assert!(trashed2.exists());
        assert!(trash.join("info/notes final.1.txt.trashinfo").exists());

        let _ = std::fs::remove_dir_all(&root);
    }
}
