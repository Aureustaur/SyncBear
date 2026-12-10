//! Saved folder listings for a remote endpoint.
//!
//! One WebDAV request is needed for each folder in a tree. Nextcloud moves the
//! etag of a folder up when anything below it changes. So a repeat scan can
//! read a folder only when its etag differs from the saved value, and reuse the
//! saved children of every folder that did not change.

use rusqlite::{params, Connection};
use serde::{Deserialize, Serialize};
use std::path::Path;
use std::sync::{Arc, Mutex};

/// A saved folder listing is not trusted after this time, so the tree is read
/// again in full at least once a day.
pub const MAX_AGE_SECS: i64 = 24 * 60 * 60;

/// One child of a saved folder.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CachedChild {
    pub rel_path: String,
    pub is_dir: bool,
    pub size: i64,
    pub mtime_ms: i64,
    pub etag: Option<String>,
}

/// The saved children of one folder, and the folder etag at that time.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CachedFolder {
    pub etag: String,
    pub children: Vec<CachedChild>,
}

/// Reads and writes saved folder listings in the state database.
pub struct ListingCache {
    conn: Mutex<Connection>,
    run_id: i64,
}

impl ListingCache {
    /// Open the cache. `run_id` is the current time in seconds; it marks the
    /// rows this run used, so rows that no folder used can be removed.
    pub fn open(db_path: &Path, run_id: i64) -> Result<Arc<Self>, String> {
        let conn = crate::open_state_db(db_path).map_err(|e| e.to_string())?;
        Ok(Arc::new(Self {
            conn: Mutex::new(conn),
            run_id,
        }))
    }

    /// The saved children of `rel_dir`, if the saved listing is new enough.
    pub fn folder(&self, key: &str, rel_dir: &str) -> Option<CachedFolder> {
        let conn = self.conn.lock().ok()?;
        let (etag, children_json) = conn
            .query_row(
                "SELECT etag, children FROM folder_listings
                 WHERE cache_key = ?1 AND rel_dir = ?2 AND run_id >= ?3",
                params![key, rel_dir, self.run_id - MAX_AGE_SECS],
                |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
            )
            .ok()?;
        let children: Vec<CachedChild> = serde_json::from_str(&children_json).ok()?;
        Some(CachedFolder { etag, children })
    }

    /// Save the children of `rel_dir` and the etag of the folder.
    pub fn store(
        &self,
        key: &str,
        rel_dir: &str,
        etag: &str,
        children: &[CachedChild],
    ) -> Result<(), String> {
        let json = serde_json::to_string(children).map_err(|e| e.to_string())?;
        let conn = self
            .conn
            .lock()
            .map_err(|_| "listing cache lock is poisoned".to_string())?;
        conn.execute(
            "INSERT INTO folder_listings (cache_key, rel_dir, etag, children, run_id)
             VALUES (?1, ?2, ?3, ?4, ?5)
             ON CONFLICT(cache_key, rel_dir) DO UPDATE SET
                 etag = excluded.etag,
                 children = excluded.children,
                 run_id = excluded.run_id",
            params![key, rel_dir, etag, json, self.run_id],
        )
        .map_err(|e| e.to_string())?;
        Ok(())
    }

    /// Remove the saved listings that are too old to use, so the table does
    /// not grow without limit.
    pub fn prune_old(&self) -> Result<usize, String> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| "listing cache lock is poisoned".to_string())?;
        conn.execute(
            "DELETE FROM folder_listings WHERE run_id < ?1",
            params![self.run_id - MAX_AGE_SECS],
        )
        .map_err(|e| e.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_db(name: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "syncbear-listing-cache-{name}-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir.join("state.db")
    }

    fn child(rel_path: &str, etag: &str) -> CachedChild {
        CachedChild {
            rel_path: rel_path.into(),
            is_dir: false,
            size: 7,
            mtime_ms: 1_700_000_000_000,
            etag: Some(etag.into()),
        }
    }

    #[test]
    fn saved_children_survive_a_new_run() {
        let db = temp_db("persist");
        {
            let cache = ListingCache::open(&db, 1_000).unwrap();
            cache
                .store("k", "", "root-etag", &[child("a.txt", "\"e1\"")])
                .unwrap();
        }
        let cache = ListingCache::open(&db, 2_000).unwrap();
        let saved = cache.folder("k", "").expect("listing must be saved");
        assert_eq!(saved.etag, "root-etag");
        assert_eq!(saved.children, vec![child("a.txt", "\"e1\"")]);
        assert_eq!(cache.folder("other-key", ""), None);
    }

    #[test]
    fn old_listings_are_not_used() {
        let db = temp_db("stale");
        let cache = ListingCache::open(&db, 1_000).unwrap();
        cache
            .store("k", "", "root-etag", &[child("a.txt", "\"e1\"")])
            .unwrap();
        let later = ListingCache::open(&db, 1_000 + MAX_AGE_SECS + 1).unwrap();
        assert_eq!(later.folder("k", ""), None);
    }

    #[test]
    fn prune_old_removes_only_old_rows() {
        let db = temp_db("unseen");
        let first = ListingCache::open(&db, 1_000).unwrap();
        first.store("k", "", "root", &[]).unwrap();
        first.store("k", "old", "e-old", &[]).unwrap();
        // A run one day later keeps one row fresh and prunes nothing yet.
        let later = ListingCache::open(&db, 1_000 + MAX_AGE_SECS).unwrap();
        later
            .store("k", "", "root-2", &[])
            .unwrap();
        assert_eq!(later.prune_old().unwrap(), 0);
        assert_eq!(later.folder("k", "").unwrap().etag, "root-2");

        // Two days later the row of "old" is past its age and is removed.
        let last = ListingCache::open(&db, 1_000 + 2 * MAX_AGE_SECS).unwrap();
        assert_eq!(last.prune_old().unwrap(), 1);
        assert!(last.folder("k", "old").is_none());
    }
}
