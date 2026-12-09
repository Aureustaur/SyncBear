pub mod dropbox;
pub mod gdrive;
pub mod nextcloud;

use crate::providers::dropbox::DropboxDriver;
use crate::providers::gdrive::GoogleDriveDriver;
use crate::providers::nextcloud::NextcloudClient;
use crate::{collect_local_files, expand_tilde, stream_copy_bounded, BufferPool, Endpoint};
use async_trait::async_trait;
use std::path::{Path, PathBuf};
use std::time::UNIX_EPOCH;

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
    async fn list_files(&self, ignores: &[String]) -> Result<Vec<FileEntry>, String>;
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
    async fn delete_file(&self, rel_path: &str, existing: Option<&FileEntry>) -> Result<(), String>;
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

    async fn list_files(&self, ignores: &[String]) -> Result<Vec<FileEntry>, String> {
        let root = self.root.clone();
        let ignores_c = ignores.to_vec();
        tokio::task::spawn_blocking(move || {
            let scanned = collect_local_files(&root, &ignores_c)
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
        let src = self.root.join(&entry.rel_path);
        stream_copy_bounded(&src, local_dst, pool).await
    }

    async fn upload_from_local(
        &self,
        rel_path: &str,
        local_src: &Path,
        _existing: Option<&FileEntry>,
        pool: &BufferPool,
    ) -> Result<FileEntry, String> {
        let dst = self.root.join(rel_path);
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

    async fn delete_file(&self, rel_path: &str, _existing: Option<&FileEntry>) -> Result<(), String> {
        let path = self.root.join(rel_path);
        if tokio::fs::try_exists(&path).await.unwrap_or(false) {
            tokio::fs::remove_file(&path)
                .await
                .map_err(|e| format!("delete {}: {e}", path.display()))?;
        }
        Ok(())
    }
}

pub struct NextcloudDriver {
    base_url: String,
    remote_path: String,
    username: String,
}

impl NextcloudDriver {
    pub fn new(base_url: String, remote_path: String, username: String) -> Self {
        Self {
            base_url,
            remote_path,
            username,
        }
    }

    fn client(&self) -> Result<NextcloudClient, String> {
        NextcloudClient::from_endpoint(&self.base_url, &self.remote_path, &self.username)
    }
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

    async fn list_files(&self, ignores: &[String]) -> Result<Vec<FileEntry>, String> {
        let client = self.client()?;
        let entries = client.list_remote(ignores).await?;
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

    async fn download_to_local(
        &self,
        entry: &FileEntry,
        local_dst: &Path,
        pool: &BufferPool,
    ) -> Result<u64, String> {
        let client = self.client()?;
        client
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
        let client = self.client()?;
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

    async fn delete_file(&self, rel_path: &str, _existing: Option<&FileEntry>) -> Result<(), String> {
        self.client()?.delete_remote(rel_path).await
    }
}

pub fn build_driver(endpoint: &Endpoint) -> Result<Box<dyn StorageDriver>, String> {
    match endpoint {
        Endpoint::Local { path } => Ok(Box::new(LocalFsDriver::new(endpoint.clone(), path))),
        Endpoint::NasSmb { mount_path, .. } => {
            Ok(Box::new(LocalFsDriver::new(endpoint.clone(), mount_path)))
        }
        Endpoint::Nextcloud {
            base_url,
            remote_path,
            username,
        } => Ok(Box::new(NextcloudDriver::new(
            base_url.clone(),
            remote_path.clone(),
            username.clone(),
        ))),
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
