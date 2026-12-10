use crate::credentials::get_dropbox_token;
use crate::providers::{DirChild, FileEntry, StorageDriver};
use crate::timeparse::parse_rfc3339_to_epoch_ms;
use crate::{matches_ignore, temp_path_for, BufferPool, ScanCounter};
use async_trait::async_trait;
use bytes::Bytes;
use futures_util::StreamExt;
use reqwest::header::{AUTHORIZATION, CONTENT_TYPE};
use reqwest::Client;
use serde::Deserialize;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, UNIX_EPOCH};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const DROPBOX_API_BASE: &str = "https://api.dropboxapi.com/2";
const DROPBOX_CONTENT_BASE: &str = "https://content.dropboxapi.com/2";

pub struct DropboxDriver {
    root_path: String,
    account_label: Option<String>,
    token_override: Option<String>,
    http: Client,
}

#[derive(Debug, Deserialize)]
struct DropboxAccountResp {
    email: Option<String>,
    name: Option<DropboxAccountName>,
}

#[derive(Debug, Deserialize)]
struct DropboxAccountName {
    display_name: Option<String>,
}

#[derive(Debug, Deserialize)]
struct DropboxListFolderResp {
    entries: Vec<DropboxMetadataEntry>,
    cursor: String,
    has_more: bool,
}

#[derive(Debug, Clone, Deserialize)]
struct DropboxMetadataEntry {
    #[serde(rename = ".tag")]
    tag: String,
    name: String,
    #[serde(default)]
    id: Option<String>,
    #[serde(default)]
    path_lower: Option<String>,
    #[serde(default)]
    path_display: Option<String>,
    #[serde(default)]
    size: Option<i64>,
    #[serde(default)]
    server_modified: Option<String>,
    #[serde(default)]
    rev: Option<String>,
}

#[derive(Debug, Deserialize)]
struct DropboxSessionStartResp {
    session_id: String,
}

pub fn normalize_dropbox_subpath(raw: &str) -> String {
    raw.trim()
        .replace('\\', "/")
        .split('/')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .collect::<Vec<_>>()
        .join("/")
}

pub fn dropbox_full_path(root_path: &str, rel_path: &str) -> String {
    let clean_root = normalize_dropbox_subpath(root_path);
    let clean_rel = normalize_dropbox_subpath(rel_path);
    match (clean_root.is_empty(), clean_rel.is_empty()) {
        (true, true) => String::new(),
        (false, true) => format!("/{clean_root}"),
        (true, false) => format!("/{clean_rel}"),
        (false, false) => format!("/{clean_root}/{clean_rel}"),
    }
}

/// Encode JSON as HTTP-safe ASCII for `Dropbox-API-Arg` headers (`\uXXXX` for U+007F+).
pub fn encode_dropbox_api_arg(val: &serde_json::Value) -> String {
    let raw = val.to_string();
    let mut out = String::with_capacity(raw.len());
    for ch in raw.chars() {
        let code = ch as u32;
        if code < 0x7F {
            out.push(ch);
        } else if code <= 0xFFFF {
            out.push_str(&format!("\\u{code:04x}"));
        } else {
            let mut buf = [0u16; 2];
            for unit in ch.encode_utf16(&mut buf) {
                out.push_str(&format!("\\u{unit:04x}"));
            }
        }
    }
    out
}

fn strip_dropbox_prefix(entry: &DropboxMetadataEntry, base_path: &str) -> Option<String> {
    let display = entry
        .path_display
        .as_deref()
        .or(entry.path_lower.as_deref())?;
    let disp_segs: Vec<&str> = display.split('/').filter(|s| !s.is_empty()).collect();
    let base_segs: Vec<&str> = base_path.split('/').filter(|s| !s.is_empty()).collect();

    if base_segs.is_empty() {
        return Some(disp_segs.join("/"));
    }
    if disp_segs.len() < base_segs.len() {
        return None;
    }

    let lower_segs: Option<Vec<&str>> = entry
        .path_lower
        .as_deref()
        .map(|p| p.split('/').filter(|s| !s.is_empty()).collect());

    for (idx, b_seg) in base_segs.iter().enumerate() {
        let b_low = b_seg.to_lowercase();
        let disp_matches = disp_segs[idx].to_lowercase() == b_low;
        let low_matches = lower_segs
            .as_ref()
            .and_then(|ls| ls.get(idx))
            .is_some_and(|l| l.to_lowercase() == b_low);
        if !disp_matches && !low_matches {
            return None;
        }
    }

    Some(disp_segs[base_segs.len()..].join("/"))
}

impl DropboxDriver {
    pub fn new(root_path: String, account_label: Option<String>) -> Self {
        let http = crate::build_http_client().unwrap_or_else(|_| Client::new());
        Self {
            root_path,
            account_label,
            token_override: None,
            http,
        }
    }

    pub fn with_token(
        root_path: String,
        account_label: Option<String>,
        token: Option<String>,
    ) -> Self {
        let http = crate::build_http_client().unwrap_or_else(|_| Client::new());
        Self {
            root_path,
            account_label,
            token_override: token.filter(|t| !t.trim().is_empty()),
            http,
        }
    }

    fn resolve_token(&self) -> Result<String, String> {
        if let Some(tok) = &self.token_override {
            return Ok(tok.clone());
        }
        get_dropbox_token(self.account_label.as_deref()).ok_or_else(|| {
            format!(
                "Dropbox driver not yet configured for '{}' (no credentials supplied)",
                self.root_path
            )
        })
    }

    async fn list_folder_entries(
        &self,
        dropbox_path: &str,
        recursive: bool,
    ) -> Result<Vec<DropboxMetadataEntry>, String> {
        let tok = self.resolve_token()?;
        let body = serde_json::json!({
            "path": dropbox_path,
            "recursive": recursive,
            "include_deleted": false,
        });
        let resp = self
            .http
            .post(format!("{DROPBOX_API_BASE}/files/list_folder"))
            .header(AUTHORIZATION, format!("Bearer {tok}"))
            .json(&body)
            .send()
            .await
            .map_err(|e| format!("Dropbox list_folder failed: {e}"))?;

        let status = resp.status();
        if status == reqwest::StatusCode::CONFLICT {
            let txt = resp.text().await.unwrap_or_default();
            if txt.contains("not_found") {
                return Ok(Vec::new());
            }
            return Err(format!("Dropbox list_folder returned 409: {txt}"));
        }
        if !status.is_success() {
            let txt = resp.text().await.unwrap_or_default();
            return Err(format!("Dropbox list_folder returned HTTP {status}: {txt}"));
        }

        let mut page: DropboxListFolderResp = resp
            .json()
            .await
            .map_err(|e| format!("Dropbox list_folder JSON parse error: {e}"))?;
        let mut out = page.entries;

        while page.has_more {
            let cont = self
                .http
                .post(format!("{DROPBOX_API_BASE}/files/list_folder/continue"))
                .header(AUTHORIZATION, format!("Bearer {tok}"))
                .json(&serde_json::json!({ "cursor": page.cursor }))
                .send()
                .await
                .map_err(|e| format!("Dropbox list_folder/continue failed: {e}"))?;
            if !cont.status().is_success() {
                return Err(format!(
                    "Dropbox list_folder/continue returned HTTP {}",
                    cont.status()
                ));
            }
            page = cont
                .json()
                .await
                .map_err(|e| format!("Dropbox continue JSON parse error: {e}"))?;
            out.extend(page.entries);
        }

        Ok(out)
    }
}

#[async_trait]
impl StorageDriver for DropboxDriver {
    fn kind_name(&self) -> &'static str {
        "dropbox"
    }

    async fn check_ready(&self) -> Result<(), String> {
        let _ = self.resolve_token()?;
        Ok(())
    }

    async fn test_connection(&self) -> Result<String, String> {
        let tok = self.resolve_token()?;
        let resp = self
            .http
            .post(format!("{DROPBOX_API_BASE}/users/get_current_account"))
            .header(AUTHORIZATION, format!("Bearer {tok}"))
            .send()
            .await
            .map_err(|e| format!("Dropbox request failed: {e}"))?;
        if !resp.status().is_success() {
            return Err(format!(
                "Dropbox get_current_account returned HTTP {}",
                resp.status()
            ));
        }
        let acct: DropboxAccountResp = resp
            .json()
            .await
            .map_err(|e| format!("Dropbox account JSON parse error: {e}"))?;
        let label = acct
            .email
            .or_else(|| acct.name.and_then(|n| n.display_name))
            .unwrap_or_else(|| "authenticated user".into());
        Ok(format!("Connected to Dropbox ({label})"))
    }

    async fn list_dir_children(&self, rel_dir: &str) -> Result<Vec<DirChild>, String> {
        let full_dir = dropbox_full_path(&self.root_path, rel_dir);
        let entries = self.list_folder_entries(&full_dir, false).await?;
        let mut children = Vec::new();
        for item in entries {
            let Some(rel) = strip_dropbox_prefix(&item, &full_dir) else {
                continue;
            };
            if rel.is_empty() || rel.contains('/') {
                continue;
            }
            if item.tag == "folder" {
                children.push(DirChild {
                    name: item.name,
                    is_dir: true,
                    size: 0,
                });
            } else if item.tag == "file" {
                children.push(DirChild {
                    name: item.name,
                    is_dir: false,
                    size: item.size.unwrap_or(0),
                });
            }
        }
        children.sort_by(|a, b| b.is_dir.cmp(&a.is_dir).then_with(|| a.name.cmp(&b.name)));
        children.dedup_by(|a, b| a.name == b.name && a.is_dir == b.is_dir);
        Ok(children)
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
        let root_full = dropbox_full_path(&self.root_path, "");
        let entries = self.list_folder_entries(&root_full, true).await?;
        let mut out = Vec::new();
        for item in entries {
            if item.tag != "file" {
                continue;
            }
            let Some(rel) = strip_dropbox_prefix(&item, &root_full) else {
                continue;
            };
            if rel.is_empty() || matches_ignore(&rel, ignores) {
                continue;
            }
            let mtime_ms = item
                .server_modified
                .as_deref()
                .and_then(parse_rfc3339_to_epoch_ms)
                .unwrap_or(0);
            if let Some(counter) = scan.as_deref() {
                counter.add_file(item.size.unwrap_or(0));
            }
            out.push(FileEntry {
                rel_path: rel,
                size: item.size.unwrap_or(0),
                mtime_ms,
                etag: item.rev,
                remote_id: item.id,
            });
        }
        Ok(out)
    }

    async fn download_to_local(
        &self,
        entry: &FileEntry,
        local_dst: &Path,
        pool: &BufferPool,
    ) -> Result<u64, String> {
        let tok = self.resolve_token()?;
        let _transfer_permit = pool
            .acquire_transfer()
            .await
            .map_err(|e| format!("transfer semaphore closed: {e}"))?;

        if let Some(parent) = local_dst.parent() {
            tokio::fs::create_dir_all(parent)
                .await
                .map_err(|e| e.to_string())?;
        }

        let remote_path = dropbox_full_path(&self.root_path, &entry.rel_path);
        let arg = encode_dropbox_api_arg(&serde_json::json!({ "path": remote_path }));
        let resp = self
            .http
            .post(format!("{DROPBOX_CONTENT_BASE}/files/download"))
            .header(AUTHORIZATION, format!("Bearer {tok}"))
            .header("Dropbox-API-Arg", arg)
            .send()
            .await
            .map_err(|e| format!("Dropbox download {} failed: {e}", entry.rel_path))?;

        if !resp.status().is_success() {
            return Err(format!(
                "Dropbox download {} returned HTTP {}",
                entry.rel_path,
                resp.status()
            ));
        }

        let tmp_path = temp_path_for(local_dst);
        let mut writer = tokio::fs::File::create(&tmp_path)
            .await
            .map_err(|e| format!("create {}: {e}", tmp_path.display()))?;
        let mut total = 0u64;
        let mut stream = resp.bytes_stream();

        while let Some(chunk_res) = stream.next().await {
            let _chunk_permit = pool
                .acquire_chunk()
                .await
                .map_err(|e| format!("chunk semaphore closed: {e}"))?;
            let chunk = match chunk_res {
                Ok(b) => b,
                Err(e) => {
                    drop(writer);
                    let _ = tokio::fs::remove_file(&tmp_path).await;
                    return Err(format!("Dropbox stream read {}: {e}", entry.rel_path));
                }
            };
            if let Err(e) = writer.write_all(&chunk).await {
                drop(writer);
                let _ = tokio::fs::remove_file(&tmp_path).await;
                return Err(format!("write {}: {e}", tmp_path.display()));
            }
            pool.throttle_bytes(chunk.len()).await;
            total += chunk.len() as u64;
        }

        if let Err(e) = writer.flush().await {
            drop(writer);
            let _ = tokio::fs::remove_file(&tmp_path).await;
            return Err(format!("flush {}: {e}", tmp_path.display()));
        }

        if entry.mtime_ms > 0 {
            let std_file = writer.into_std().await;
            let _ = std_file.set_modified(UNIX_EPOCH + Duration::from_millis(entry.mtime_ms as u64));
        } else {
            drop(writer);
        }

        if let Err(e) = tokio::fs::rename(&tmp_path, local_dst).await {
            let _ = tokio::fs::remove_file(&tmp_path).await;
            return Err(format!(
                "rename {} -> {}: {e}",
                tmp_path.display(),
                local_dst.display()
            ));
        }
        Ok(total)
    }

    async fn upload_from_local(
        &self,
        rel_path: &str,
        local_src: &Path,
        _existing: Option<&FileEntry>,
        pool: &BufferPool,
    ) -> Result<FileEntry, String> {
        let tok = self.resolve_token()?;
        let _transfer_permit = pool
            .acquire_transfer()
            .await
            .map_err(|e| format!("transfer semaphore closed: {e}"))?;

        let start_arg = encode_dropbox_api_arg(&serde_json::json!({ "close": false }));
        let start_resp = self
            .http
            .post(format!("{DROPBOX_CONTENT_BASE}/files/upload_session/start"))
            .header(AUTHORIZATION, format!("Bearer {tok}"))
            .header(CONTENT_TYPE, "application/octet-stream")
            .header("Dropbox-API-Arg", start_arg)
            .body(Bytes::new())
            .send()
            .await
            .map_err(|e| format!("Dropbox upload_session/start failed: {e}"))?;
        if !start_resp.status().is_success() {
            return Err(format!(
                "Dropbox upload_session/start returned HTTP {}",
                start_resp.status()
            ));
        }
        let session: DropboxSessionStartResp = start_resp
            .json()
            .await
            .map_err(|e| format!("Dropbox session start JSON error: {e}"))?;

        let mut file = tokio::fs::File::open(local_src)
            .await
            .map_err(|e| format!("open {}: {e}", local_src.display()))?;
        let chunk_size = pool.chunk_size().max(64 * 1024);
        let mut offset: u64 = 0;

        loop {
            let _chunk_permit = pool
                .acquire_chunk()
                .await
                .map_err(|e| format!("chunk semaphore closed: {e}"))?;
            let mut buf = vec![0u8; chunk_size];
            let n = file
                .read(&mut buf)
                .await
                .map_err(|e| format!("read {}: {e}", local_src.display()))?;
            if n == 0 {
                break;
            }
            pool.throttle_bytes(n).await;
            buf.truncate(n);
            let append_arg = encode_dropbox_api_arg(&serde_json::json!({
                "cursor": {
                    "session_id": session.session_id,
                    "offset": offset,
                },
                "close": false,
            }));
            let app_resp = self
                .http
                .post(format!("{DROPBOX_CONTENT_BASE}/files/upload_session/append_v2"))
                .header(AUTHORIZATION, format!("Bearer {tok}"))
                .header(CONTENT_TYPE, "application/octet-stream")
                .header("Dropbox-API-Arg", append_arg)
                .body(Bytes::from(buf))
                .send()
                .await
                .map_err(|e| format!("Dropbox upload_session/append_v2 failed: {e}"))?;
            if !app_resp.status().is_success() {
                return Err(format!(
                    "Dropbox upload_session/append_v2 returned HTTP {}",
                    app_resp.status()
                ));
            }
            offset += n as u64;
        }

        let remote_path = dropbox_full_path(&self.root_path, rel_path);
        let finish_arg = encode_dropbox_api_arg(&serde_json::json!({
            "cursor": {
                "session_id": session.session_id,
                "offset": offset,
            },
            "commit": {
                "path": remote_path,
                "mode": "overwrite",
                "autorename": false,
                "mute": false,
            }
        }));
        let fin_resp = self
            .http
            .post(format!("{DROPBOX_CONTENT_BASE}/files/upload_session/finish"))
            .header(AUTHORIZATION, format!("Bearer {tok}"))
            .header(CONTENT_TYPE, "application/octet-stream")
            .header("Dropbox-API-Arg", finish_arg)
            .body(Bytes::new())
            .send()
            .await
            .map_err(|e| format!("Dropbox upload_session/finish failed: {e}"))?;
        if !fin_resp.status().is_success() {
            return Err(format!(
                "Dropbox upload_session/finish returned HTTP {}",
                fin_resp.status()
            ));
        }

        let uploaded_meta: DropboxMetadataEntry = fin_resp
            .json()
            .await
            .map_err(|e| format!("Dropbox upload finish JSON error: {e}"))?;
        let mtime_ms = uploaded_meta
            .server_modified
            .as_deref()
            .and_then(parse_rfc3339_to_epoch_ms)
            .unwrap_or(0);
        Ok(FileEntry {
            rel_path: normalize_dropbox_subpath(rel_path),
            size: uploaded_meta.size.unwrap_or(offset as i64),
            mtime_ms,
            etag: uploaded_meta.rev,
            remote_id: uploaded_meta.id,
        })
    }

    async fn delete_file(
        &self,
        rel_path: &str,
        _existing: Option<&FileEntry>,
        _move_to_trash: bool,
    ) -> Result<(), String> {
        let tok = self.resolve_token()?;
        let remote_path = dropbox_full_path(&self.root_path, rel_path);
        let resp = self
            .http
            .post(format!("{DROPBOX_API_BASE}/files/delete_v2"))
            .header(AUTHORIZATION, format!("Bearer {tok}"))
            .json(&serde_json::json!({ "path": remote_path }))
            .send()
            .await
            .map_err(|e| format!("Dropbox delete_v2 failed: {e}"))?;
        let status = resp.status();
        if status.is_success() {
            return Ok(());
        }
        if status == reqwest::StatusCode::CONFLICT {
            let txt = resp.text().await.unwrap_or_default();
            if txt.contains("not_found") {
                return Ok(());
            }
            return Err(format!("Dropbox delete_v2 returned 409: {txt}"));
        }
        Err(format!("Dropbox delete_v2 returned HTTP {status}"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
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

    #[test]
    fn test_dropbox_path_normalization_and_list_json_parsing() {
        assert_eq!(dropbox_full_path("/", ""), "");
        assert_eq!(dropbox_full_path("/SyncBear/", ""), "/SyncBear");
        assert_eq!(
            dropbox_full_path("/SyncBear/", "docs/notes.md"),
            "/SyncBear/docs/notes.md"
        );

        let raw = r#"{
            "entries": [
                {
                    ".tag": "folder",
                    "name": "SyncBear",
                    "path_lower": "/syncbear",
                    "path_display": "/SyncBear"
                },
                {
                    ".tag": "file",
                    "name": "Notes.md",
                    "id": "id:abc123",
                    "path_lower": "/syncbear/docs/notes.md",
                    "path_display": "/SyncBear/Docs/Notes.md",
                    "size": 256,
                    "server_modified": "2023-11-14T22:13:20Z",
                    "rev": "0123456789abcdef"
                }
            ],
            "cursor": "cur-1",
            "has_more": false
        }"#;
        let parsed: DropboxListFolderResp = serde_json::from_str(raw).unwrap();
        assert_eq!(parsed.entries.len(), 2);
        assert_eq!(
            strip_dropbox_prefix(&parsed.entries[0], "/SyncBear").as_deref(),
            Some("")
        );
        assert_eq!(
            strip_dropbox_prefix(&parsed.entries[1], "/SyncBear").as_deref(),
            Some("Docs/Notes.md")
        );

        let unicode_entry = DropboxMetadataEntry {
            tag: "file".into(),
            name: "file.txt".into(),
            id: None,
            path_lower: Some("/izmir/file.txt".into()),
            path_display: Some("/İzmir/file.txt".into()),
            size: Some(12),
            server_modified: None,
            rev: None,
        };
        assert_eq!(
            strip_dropbox_prefix(&unicode_entry, "/izmir").as_deref(),
            Some("file.txt")
        );
        assert_eq!(
            strip_dropbox_prefix(&unicode_entry, "/Sync").as_deref(),
            None
        );
    }

    #[test]
    fn test_encode_dropbox_api_arg_ascii_safe() {
        let encoded = encode_dropbox_api_arg(&serde_json::json!({
            "path": "/SyncBear/café-日本語-🐻.txt"
        }));
        assert!(encoded.is_ascii());
        let parsed: serde_json::Value = serde_json::from_str(&encoded).unwrap();
        assert_eq!(parsed["path"], "/SyncBear/café-日本語-🐻.txt");
    }
}
