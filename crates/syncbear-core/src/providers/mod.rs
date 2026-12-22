pub mod dropbox;
pub mod gdrive;
pub mod nextcloud;

use crate::providers::dropbox::DropboxDriver;
use crate::providers::gdrive::GoogleDriveDriver;
use crate::listing_cache::ListingCache;
use crate::providers::nextcloud::NextcloudClient;
use crate::{
    collect_local_files_with_scan, expand_tilde, stream_copy_bounded, BufferPool, Endpoint,
    ScanCounter,
};
use async_trait::async_trait;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::UNIX_EPOCH;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DirChild {
    pub name: String,
    pub is_dir: bool,
    pub size: i64,
}

#[derive(Debug, Clone)]
pub struct FileEntry {
    pub rel_path: String,
    pub size: i64,
    pub mtime_ms: i64,
    pub etag: Option<String>,
    pub remote_id: Option<String>,
}

#[async_trait]
pub trait StorageDriver: Send + Sync {
    fn kind_name(&self) -> &'static str;
    fn local_root(&self) -> Option<&Path> {
        None
    }
    async fn check_ready(&self) -> Result<(), String>;
    async fn test_connection(&self) -> Result<String, String>;
    async fn list_dir_children(&self, rel_dir: &str) -> Result<Vec<DirChild>, String>;
    async fn list_subdirs(&self, rel_dir: &str) -> Result<Vec<String>, String>;
    async fn list_files(
        &self,
        ignores: &[String],
        scan: Option<Arc<ScanCounter>>,
    ) -> Result<Vec<FileEntry>, String>;
    async fn download_to_local(
        &self,
        entry: &FileEntry,
        local_dst: &Path,
        pool: &BufferPool,
    ) -> Result<u64, String>;
    async fn upload_from_local(
        &self,
        rel_path: &str,
        local_src: &Path,
        existing: Option<&FileEntry>,
        pool: &BufferPool,
    ) -> Result<FileEntry, String>;
    async fn delete_file(
        &self,
        rel_path: &str,
        existing: Option<&FileEntry>,
        move_to_trash: bool,
    ) -> Result<(), String>;
}

pub struct LocalFsDriver {
    endpoint: Endpoint,
    root: PathBuf,
}

impl LocalFsDriver {
    pub fn new(endpoint: Endpoint, raw_path: &Path) -> Self {
        Self {
            endpoint,
            root: expand_tilde(raw_path),
        }
    }
}

#[async_trait]
impl StorageDriver for LocalFsDriver {
    fn kind_name(&self) -> &'static str {
        match self.endpoint {
            Endpoint::NasSmb { .. } => "nas_smb",
            _ => "local",
        }
    }

    fn local_root(&self) -> Option<&Path> {
        Some(&self.root)
    }

    async fn check_ready(&self) -> Result<(), String> {
        if !self.endpoint.is_ready() {
            return Err(format!(
                "Endpoint '{}' is not ready or unmounted",
                self.root.display()
            ));
        }
        Ok(())
    }

    async fn test_connection(&self) -> Result<String, String> {
        self.check_ready().await?;
        Ok(format!("Ready: {}", self.root.display()))
    }

    async fn list_dir_children(&self, rel_dir: &str) -> Result<Vec<DirChild>, String> {
        let clean = rel_dir.trim_matches('/');
        let target = if clean.is_empty() {
            self.root.clone()
        } else {
            crate::safe_join_rel(&self.root, clean)?
        };
        tokio::task::spawn_blocking(move || {
            let mut children = Vec::new();
            let entries = std::fs::read_dir(&target)
                .map_err(|e| format!("read_dir {}: {e}", target.display()))?;
            for entry in entries.flatten() {
                let Some(name) = entry.file_name().to_str().map(|s| s.to_string()) else {
                    continue;
                };
                if name.ends_with(".syncbear-tmp") {
                    continue;
                }
                let Ok(meta) = entry.metadata() else {
                    continue;
                };
                if meta.is_dir() {
                    children.push(DirChild {
                        name,
                        is_dir: true,
                        size: 0,
                    });
                } else if meta.is_file() {
                    children.push(DirChild {
                        name,
                        is_dir: false,
                        size: meta.len() as i64,
                    });
                }
            }
            children.sort_by(|a, b| b.is_dir.cmp(&a.is_dir).then_with(|| a.name.cmp(&b.name)));
            Ok(children)
        })
        .await
        .map_err(|e| format!("list_dir_children task failed: {e}"))?
    }

    async fn list_subdirs(&self, rel_dir: &str) -> Result<Vec<String>, String> {
        let children = self.list_dir_children(rel_dir).await?;
        Ok(children
            .into_iter()
            .filter(|c| c.is_dir)
            .map(|c| c.name)
            .collect())
    }

    async fn list_files(
        &self,
        ignores: &[String],
        scan: Option<Arc<ScanCounter>>,
    ) -> Result<Vec<FileEntry>, String> {
        let root = self.root.clone();
        let ignores_c = ignores.to_vec();
        tokio::task::spawn_blocking(move || {
            let scanned = collect_local_files_with_scan(&root, &ignores_c, scan.as_deref())
                .map_err(|e| format!("scan {}: {e}", root.display()))?;
            Ok(scanned
                .into_values()
                .map(|f| FileEntry {
                    rel_path: f.rel_path,
                    size: f.size,
                    mtime_ms: f.mtime_secs * 1000,
                    etag: None,
                    remote_id: None,
                })
                .collect())
        })
        .await
        .map_err(|e| format!("scan task failed: {e}"))?
    }

    async fn download_to_local(
        &self,
        entry: &FileEntry,
        local_dst: &Path,
        pool: &BufferPool,
    ) -> Result<u64, String> {
        let src = crate::safe_join_rel(&self.root, &entry.rel_path)?;
        stream_copy_bounded(&src, local_dst, pool).await
    }

    async fn upload_from_local(
        &self,
        rel_path: &str,
        local_src: &Path,
        _existing: Option<&FileEntry>,
        pool: &BufferPool,
    ) -> Result<FileEntry, String> {
        let dst = crate::safe_join_rel(&self.root, rel_path)?;
        stream_copy_bounded(local_src, &dst, pool).await?;
        let meta = tokio::fs::metadata(&dst)
            .await
            .map_err(|e| format!("stat {}: {e}", dst.display()))?;
        let mtime_ms = meta
            .modified()
            .ok()
            .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
            .map(|d| d.as_secs() as i64 * 1000)
            .unwrap_or(0);
        Ok(FileEntry {
            rel_path: rel_path.to_string(),
            size: meta.len() as i64,
            mtime_ms,
            etag: None,
            remote_id: None,
        })
    }

    async fn delete_file(
        &self,
        rel_path: &str,
        _existing: Option<&FileEntry>,
        move_to_trash: bool,
    ) -> Result<(), String> {
        let path = crate::safe_join_rel(&self.root, rel_path)?;
        if tokio::fs::try_exists(&path).await.unwrap_or(false) {
            if move_to_trash {
                tokio::task::spawn_blocking(move || crate::trash::move_to_trash(&path))
                    .await
                    .map_err(|e| format!("trash task panicked: {e}"))??;
            } else {
                tokio::fs::remove_file(&path)
                    .await
                    .map_err(|e| format!("delete {}: {e}", path.display()))?;
            }
        }
        Ok(())
    }
}

pub struct NextcloudDriver {
    base_url: String,
    remote_path: String,
    username: String,
    cache: Option<Arc<ListingCache>>,
    cached_client: std::sync::Mutex<Option<NextcloudClient>>,
}

impl NextcloudDriver {
    pub fn new(base_url: String, remote_path: String, username: String) -> Self {
        Self {
            base_url,
            remote_path,
            username,
            cache: None,
            cached_client: std::sync::Mutex::new(None),
        }
    }

    /// Save folder listings in this cache, and reuse them on the next run.
    fn with_cache(mut self, cache: Option<Arc<ListingCache>>) -> Self {
        self.cache = cache;
        self
    }

    fn client(&self) -> Result<NextcloudClient, String> {
        let mut slot = self
            .cached_client
            .lock()
            .map_err(|_| "nextcloud client cache lock is poisoned".to_string())?;
        if let Some(client) = slot.as_ref() {
            return Ok(client.clone());
        }
        let client =
            NextcloudClient::from_endpoint(&self.base_url, &self.remote_path, &self.username)?;
        *slot = Some(client.clone());
        Ok(client)
    }
}

pub struct WebDavDriver {
    url: String,
    remote_path: String,
    username: String,
    cache: Option<Arc<ListingCache>>,
    cached_client: std::sync::Mutex<Option<NextcloudClient>>,
}

impl WebDavDriver {
    pub fn new(url: String, remote_path: String, username: String) -> Self {
        Self {
            url,
            remote_path,
            username,
            cache: None,
            cached_client: std::sync::Mutex::new(None),
        }
    }

    /// Save folder listings in this cache, and reuse them on the next run.
    fn with_cache(mut self, cache: Option<Arc<ListingCache>>) -> Self {
        self.cache = cache;
        self
    }

    fn client(&self) -> Result<NextcloudClient, String> {
        let mut slot = self
            .cached_client
            .lock()
            .map_err(|_| "webdav client cache lock is poisoned".to_string())?;
        if let Some(client) = slot.as_ref() {
            return Ok(client.clone());
        }
        let client =
            NextcloudClient::webdav_from_endpoint(&self.url, &self.remote_path, &self.username)?;
        *slot = Some(client.clone());
        Ok(client)
    }
}

async fn dav_list_files(
    client: NextcloudClient,
    ignores: &[String],
    scan: Option<Arc<ScanCounter>>,
    cache: Option<&ListingCache>,
) -> Result<Vec<FileEntry>, String> {
    let entries = match cache {
        Some(cache) => {
            client
                .list_remote_cached(ignores, scan.as_deref(), cache)
                .await?
        }
        None => client.list_remote(ignores, scan.as_deref()).await?,
    };
    Ok(entries
        .into_iter()
        .map(|e| FileEntry {
            rel_path: e.rel_path,
            size: e.size,
            mtime_ms: e.mtime_ms,
            etag: e.etag,
            remote_id: None,
        })
        .collect())
}

async fn dav_upload_from_local(
    client: NextcloudClient,
    rel_path: &str,
    local_src: &Path,
    pool: &BufferPool,
) -> Result<FileEntry, String> {
    let etag = client.upload_file(rel_path, local_src, pool).await?;
    let meta = tokio::fs::metadata(local_src)
        .await
        .map_err(|e| format!("stat {}: {e}", local_src.display()))?;
    let mtime_ms = meta
        .modified()
        .ok()
        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
        .map(|d| d.as_secs() as i64 * 1000)
        .unwrap_or(0);
    Ok(FileEntry {
        rel_path: rel_path.to_string(),
        size: meta.len() as i64,
        mtime_ms,
        etag,
        remote_id: None,
    })
}

#[async_trait]
impl StorageDriver for NextcloudDriver {
    fn kind_name(&self) -> &'static str {
        "nextcloud"
    }

    async fn check_ready(&self) -> Result<(), String> {
        let _ = self.client()?;
        Ok(())
    }

    async fn test_connection(&self) -> Result<String, String> {
        self.client()?.test_connection().await
    }

    async fn list_dir_children(&self, rel_dir: &str) -> Result<Vec<DirChild>, String> {
        self.client()?.list_dir_children(rel_dir).await
    }

    async fn list_subdirs(&self, rel_dir: &str) -> Result<Vec<String>, String> {
        self.client()?.list_subdirs(rel_dir).await
    }

    async fn list_files(
        &self,
        ignores: &[String],
        scan: Option<Arc<ScanCounter>>,
    ) -> Result<Vec<FileEntry>, String> {
        dav_list_files(self.client()?, ignores, scan, self.cache.as_deref()).await
    }

    async fn download_to_local(
        &self,
        entry: &FileEntry,
        local_dst: &Path,
        pool: &BufferPool,
    ) -> Result<u64, String> {
        self.client()?
            .download_file(&entry.rel_path, local_dst, Some(entry.mtime_ms), pool)
            .await
    }

    async fn upload_from_local(
        &self,
        rel_path: &str,
        local_src: &Path,
        _existing: Option<&FileEntry>,
        pool: &BufferPool,
    ) -> Result<FileEntry, String> {
        dav_upload_from_local(self.client()?, rel_path, local_src, pool).await
    }

    async fn delete_file(
        &self,
        rel_path: &str,
        _existing: Option<&FileEntry>,
        _move_to_trash: bool,
    ) -> Result<(), String> {
        self.client()?.delete_remote(rel_path).await
    }
}

#[async_trait]
impl StorageDriver for WebDavDriver {
    fn kind_name(&self) -> &'static str {
        "webdav"
    }

    async fn check_ready(&self) -> Result<(), String> {
        let _ = self.client()?;
        Ok(())
    }

    async fn test_connection(&self) -> Result<String, String> {
        self.client()?.test_connection().await
    }

    async fn list_dir_children(&self, rel_dir: &str) -> Result<Vec<DirChild>, String> {
        self.client()?.list_dir_children(rel_dir).await
    }

    async fn list_subdirs(&self, rel_dir: &str) -> Result<Vec<String>, String> {
        self.client()?.list_subdirs(rel_dir).await
    }

    async fn list_files(
        &self,
        ignores: &[String],
        scan: Option<Arc<ScanCounter>>,
    ) -> Result<Vec<FileEntry>, String> {
        dav_list_files(self.client()?, ignores, scan, self.cache.as_deref()).await
    }

    async fn download_to_local(
        &self,
        entry: &FileEntry,
        local_dst: &Path,
        pool: &BufferPool,
    ) -> Result<u64, String> {
        self.client()?
            .download_file(&entry.rel_path, local_dst, Some(entry.mtime_ms), pool)
            .await
    }

    async fn upload_from_local(
        &self,
        rel_path: &str,
        local_src: &Path,
        _existing: Option<&FileEntry>,
        pool: &BufferPool,
    ) -> Result<FileEntry, String> {
        dav_upload_from_local(self.client()?, rel_path, local_src, pool).await
    }

    async fn delete_file(
        &self,
        rel_path: &str,
        _existing: Option<&FileEntry>,
        _move_to_trash: bool,
    ) -> Result<(), String> {
        self.client()?.delete_remote(rel_path).await
    }
}

pub fn build_driver(endpoint: &Endpoint) -> Result<Box<dyn StorageDriver>, String> {
    build_driver_cached(endpoint, None)
}

/// Build a driver. A WebDAV or Nextcloud endpoint saves its folder listings
/// in `cache`, so the next scan reads only the folders that changed.
pub fn build_driver_cached(
    endpoint: &Endpoint,
    cache: Option<Arc<ListingCache>>,
) -> Result<Box<dyn StorageDriver>, String> {
    match endpoint {
        Endpoint::Local { path } => Ok(Box::new(LocalFsDriver::new(endpoint.clone(), path))),
        Endpoint::NasSmb { mount_path, .. } => {
            Ok(Box::new(LocalFsDriver::new(endpoint.clone(), mount_path)))
        }
        Endpoint::Nextcloud {
            base_url,
            remote_path,
            username,
        } => Ok(Box::new(
            NextcloudDriver::new(base_url.clone(), remote_path.clone(), username.clone())
                .with_cache(cache),
        )),
        Endpoint::WebDav {
            url,
            remote_path,
            username,
        } => Ok(Box::new(
            WebDavDriver::new(url.clone(), remote_path.clone(), username.clone())
                .with_cache(cache),
        )),
        Endpoint::GoogleDrive {
            folder_id,
            remote_path,
            account_label,
        } => Ok(Box::new(GoogleDriveDriver::new(
            folder_id.clone(),
            remote_path.clone(),
            account_label.clone(),
        )?)),
        Endpoint::Dropbox {
            root_path,
            account_label,
        } => Ok(Box::new(DropboxDriver::new(
            root_path.clone(),
            account_label.clone(),
        ))),
    }
}

pub async fn test_endpoint_connection(endpoint: &Endpoint) -> Result<String, String> {
    let driver = build_driver(endpoint)?;
    driver.test_connection().await
}

pub async fn list_endpoint_subdirs(
    endpoint: &Endpoint,
    rel_dir: &str,
) -> Result<Vec<String>, String> {
    let driver = build_driver(endpoint)?;
    driver.list_subdirs(rel_dir).await
}

pub async fn list_endpoint_dir_children(
    endpoint: &Endpoint,
    rel_dir: &str,
) -> Result<Vec<DirChild>, String> {
    let driver = build_driver(endpoint)?;
    driver.list_dir_children(rel_dir).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_local_list_subdirs() {
        let root = std::env::temp_dir().join(format!("syncbear-subdirs-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(root.join("alpha")).unwrap();
        std::fs::create_dir_all(root.join("beta/nested")).unwrap();
        std::fs::write(root.join("file.txt"), b"hi").unwrap();

        let drv = build_driver(&Endpoint::Local { path: root.clone() }).unwrap();
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let top = rt.block_on(drv.list_subdirs("")).unwrap();
        assert_eq!(top, vec!["alpha", "beta"]);
        let sub = rt.block_on(drv.list_subdirs("beta")).unwrap();
        assert_eq!(sub, vec!["nested"]);

        let children = rt.block_on(drv.list_dir_children("")).unwrap();
        assert_eq!(children.len(), 3);
        assert!(children[0].is_dir && children[0].name == "alpha");
        assert!(children[1].is_dir && children[1].name == "beta");
        assert!(!children[2].is_dir && children[2].name == "file.txt" && children[2].size == 2);

        let _ = std::fs::remove_dir_all(&root);
    }
}
