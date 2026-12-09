use crate::credentials::get_dropbox_token;
use crate::providers::{DirChild, FileEntry, StorageDriver};
use crate::BufferPool;
use async_trait::async_trait;
use std::path::Path;

pub struct DropboxDriver {
    root_path: String,
    account_label: Option<String>,
}

impl DropboxDriver {
    pub fn new(root_path: String, account_label: Option<String>) -> Self {
        Self {
            root_path,
            account_label,
        }
    }

    fn unconfigured_err(&self) -> String {
        if get_dropbox_token(self.account_label.as_deref()).is_some() {
            format!(
                "Dropbox credentials detected for '{}', but full Dropbox transfer API is not enabled in this build",
                self.root_path
            )
        } else {
            format!(
                "Dropbox driver not yet configured for '{}' (no credentials supplied)",
                self.root_path
            )
        }
    }
}

#[async_trait]
impl StorageDriver for DropboxDriver {
    fn kind_name(&self) -> &'static str {
        "dropbox"
    }

    async fn check_ready(&self) -> Result<(), String> {
        Err(self.unconfigured_err())
    }

    async fn test_connection(&self) -> Result<String, String> {
        Err(self.unconfigured_err())
    }

    async fn list_dir_children(&self, _rel_dir: &str) -> Result<Vec<DirChild>, String> {
        Err(self.unconfigured_err())
    }

    async fn list_subdirs(&self, _rel_dir: &str) -> Result<Vec<String>, String> {
        Err(self.unconfigured_err())
    }

    async fn list_files(&self, _ignores: &[String]) -> Result<Vec<FileEntry>, String> {
        Err(self.unconfigured_err())
    }

    async fn download_to_local(
        &self,
        _entry: &FileEntry,
        _local_dst: &Path,
        _pool: &BufferPool,
    ) -> Result<u64, String> {
        Err(self.unconfigured_err())
    }

    async fn upload_from_local(
        &self,
        _rel_path: &str,
        _local_src: &Path,
        _existing: Option<&FileEntry>,
        _pool: &BufferPool,
    ) -> Result<FileEntry, String> {
        Err(self.unconfigured_err())
    }

    async fn delete_file(
        &self,
        _rel_path: &str,
        _existing: Option<&FileEntry>,
        _move_to_trash: bool,
    ) -> Result<(), String> {
        Err(self.unconfigured_err())
    }
}

#[cfg(test)]
mod tests {
    use crate::providers::build_driver;
    use crate::Endpoint;

    #[test]
    fn test_dropbox_stub_reports_unconfigured_without_panicking() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let ep = Endpoint::Dropbox {
            root_path: "/SyncBear".into(),
            account_label: None,
        };
        let drv = build_driver(&ep).unwrap();
        assert_eq!(drv.kind_name(), "dropbox");
        let err = rt.block_on(drv.test_connection()).unwrap_err();
        assert!(err.contains("Dropbox driver not yet configured"));
    }
}
