use crate::credentials::{
    get_gdrive_oauth_client, get_gdrive_refresh_token, get_gdrive_token, set_gdrive_oauth_client,
    set_gdrive_refresh_token, set_gdrive_token,
};
use crate::providers::{DirChild, FileEntry, StorageDriver};
use crate::timeparse::parse_rfc3339_to_epoch_ms;
use crate::{build_http_client, matches_ignore, temp_path_for, BufferPool, ScanCounter};
use async_trait::async_trait;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine;
use bytes::Bytes;
use futures_util::StreamExt;
use rand::RngCore;
use reqwest::header::{AUTHORIZATION, CONTENT_LENGTH, CONTENT_RANGE, CONTENT_TYPE, LOCATION};
use reqwest::{Client, Method, StatusCode};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::collections::{HashMap, VecDeque};
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, UNIX_EPOCH};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;
use tokio::sync::Mutex;
use url::Url;

const DRIVE_API_BASE: &str = "https://www.googleapis.com/drive/v3";
const DRIVE_UPLOAD_BASE: &str = "https://www.googleapis.com/upload/drive/v3";
const FOLDER_MIME: &str = "application/vnd.google-apps.folder";
const GOOGLE_APPS_PREFIX: &str = "application/vnd.google-apps.";
const GDRIVE_CHUNK_ALIGN: usize = 256 * 1024;

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct DriveFilesListResponse {
    next_page_token: Option<String>,
    #[serde(default)]
    files: Vec<DriveFileMetadata>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct DriveFileMetadata {
    id: String,
    name: String,
    mime_type: Option<String>,
    size: Option<String>,
    modified_time: Option<String>,
    md5_checksum: Option<String>,
}

#[derive(Debug, Deserialize)]
struct DriveAboutResponse {
    user: Option<DriveUser>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct DriveUser {
    display_name: Option<String>,
    email_address: Option<String>,
}

#[derive(Debug, Deserialize)]
struct OAuthTokenResponse {
    access_token: String,
    refresh_token: Option<String>,
}

#[derive(Clone)]
pub struct GoogleDriveDriver {
    http: Client,
    folder_id: Option<String>,
    remote_path: String,
    account_label: Option<String>,
    cached_token: Arc<Mutex<Option<String>>>,
    folder_cache: Arc<Mutex<HashMap<String, String>>>,
}

impl GoogleDriveDriver {
    pub fn new(
        folder_id: Option<String>,
        remote_path: String,
        account_label: Option<String>,
    ) -> Result<Self, String> {
        Self::with_token(folder_id, remote_path, account_label, None)
    }

    pub fn with_token(
        folder_id: Option<String>,
        remote_path: String,
        account_label: Option<String>,
        token_override: Option<String>,
    ) -> Result<Self, String> {
        let http = build_http_client()?;
        Ok(Self {
            http,
            folder_id: folder_id.filter(|s| !s.trim().is_empty()),
            remote_path: normalize_path(&remote_path),
            account_label,
            cached_token: Arc::new(Mutex::new(token_override.filter(|t| !t.trim().is_empty()))),
            folder_cache: Arc::new(Mutex::new(HashMap::new())),
        })
    }

    async fn bearer_token(&self) -> Result<String, String> {
        {
            let guard = self.cached_token.lock().await;
            if let Some(tok) = guard.as_ref() {
                return Ok(tok.clone());
            }
        }
        if let Ok(tok) = get_gdrive_token(self.account_label.as_deref()) {
            *self.cached_token.lock().await = Some(tok.clone());
            return Ok(tok);
        }
        if let Some(refreshed) = self.try_refresh_oauth_token().await? {
            *self.cached_token.lock().await = Some(refreshed.clone());
            return Ok(refreshed);
        }
        Err(
            "No Google Drive token found (set SYNCBEAR_GDRIVE_TOKEN or store in Secret Service)"
                .into(),
        )
    }

    async fn try_refresh_oauth_token(&self) -> Result<Option<String>, String> {
        let Some(refresh_token) = get_gdrive_refresh_token(self.account_label.as_deref()) else {
            return Ok(None);
        };
        let Some((client_id, client_secret)) = get_gdrive_oauth_client(self.account_label.as_deref()) else {
            return Ok(None);
        };
        let form_body = {
            let mut ser = url::form_urlencoded::Serializer::new(String::new());
            ser.append_pair("client_id", &client_id)
                .append_pair("refresh_token", &refresh_token)
                .append_pair("grant_type", "refresh_token");
            if let Some(sec) = client_secret.as_deref().filter(|s| !s.is_empty()) {
                ser.append_pair("client_secret", sec);
            }
            ser.finish()
        };
        let resp = self
            .http
            .post("https://oauth2.googleapis.com/token")
            .header(CONTENT_TYPE, "application/x-www-form-urlencoded")
            .body(form_body)
            .send()
            .await
            .map_err(|e| format!("Google OAuth token refresh failed: {e}"))?;
        if !resp.status().is_success() {
            return Err(format!(
                "Google OAuth token refresh returned HTTP {}",
                resp.status()
            ));
        }
        let parsed: OAuthTokenResponse = resp
            .json()
            .await
            .map_err(|e| format!("Invalid OAuth token response: {e}"))?;
        let _ = set_gdrive_token(self.account_label.as_deref(), &parsed.access_token);
        if let Some(rt) = parsed.refresh_token.as_deref() {
            let _ = set_gdrive_refresh_token(self.account_label.as_deref(), rt);
        }
        Ok(Some(parsed.access_token))
    }

    async fn send_with_backoff<F>(&self, mut build_req: F) -> Result<reqwest::Response, String>
    where
        F: FnMut(&str) -> reqwest::RequestBuilder,
    {
        let mut token = self.bearer_token().await?;
        let mut delay_secs = 1u64;
        let mut refreshed_401 = false;
        for attempt in 0..5 {
            let resp = build_req(&token)
                .send()
                .await
                .map_err(|e| format!("Google Drive HTTP request failed: {e}"))?;
            let status = resp.status();
            if status == StatusCode::UNAUTHORIZED && !refreshed_401 {
                refreshed_401 = true;
                *self.cached_token.lock().await = None;
                if let Some(new_tok) = self.try_refresh_oauth_token().await? {
                    *self.cached_token.lock().await = Some(new_tok.clone());
                    token = new_tok;
                    continue;
                }
                return Err(
                    "Google Drive returned HTTP 401 Unauthorized and no OAuth refresh token is available"
                        .into(),
                );
            }
            if (status == StatusCode::TOO_MANY_REQUESTS
                || status == StatusCode::FORBIDDEN
                || status.is_server_error())
                && attempt < 4
            {
                let body_preview = resp.text().await.unwrap_or_default();
                let is_rate_limit = status == StatusCode::TOO_MANY_REQUESTS
                    || status.is_server_error()
                    || body_preview.contains("rateLimitExceeded")
                    || body_preview.contains("userRateLimitExceeded")
                    || body_preview.contains("quotaExceeded");
                if is_rate_limit {
                    tokio::time::sleep(Duration::from_secs(delay_secs)).await;
                    delay_secs = (delay_secs * 2).min(16);
                    continue;
                }
                return Err(format!(
                    "Google Drive returned HTTP {status}: {body_preview}"
                ));
            }
            return Ok(resp);
        }
        Err("Google Drive request failed after retries".into())
    }

    async fn resolve_root_folder_id(&self, create_if_missing: bool) -> Result<String, String> {
        if let Some(id) = &self.folder_id {
            return Ok(id.clone());
        }
        if self.remote_path.is_empty() {
            return Ok("root".to_string());
        }
        self.ensure_folder_chain("root", &self.remote_path, create_if_missing)
            .await
            .and_then(|opt| {
                opt.ok_or_else(|| format!("Google Drive folder '/{}' not found", self.remote_path))
            })
    }

    async fn ensure_folder_chain(
        &self,
        start_parent_id: &str,
        rel_dir: &str,
        create_if_missing: bool,
    ) -> Result<Option<String>, String> {
        let mut cur_id = start_parent_id.to_string();
        let mut acc_key = start_parent_id.to_string();
        for seg in rel_dir.split('/').filter(|s| !s.is_empty()) {
            acc_key.push('/');
            acc_key.push_str(seg);
            if let Some(cached) = self.folder_cache.lock().await.get(&acc_key).cloned() {
                cur_id = cached;
                continue;
            }
            let found = self.find_child_folder(&cur_id, seg).await?;
            let next_id = match found {
                Some(id) => id,
                None if create_if_missing => self.create_folder(&cur_id, seg).await?,
                None => return Ok(None),
            };
            self.folder_cache
                .lock()
                .await
                .insert(acc_key.clone(), next_id.clone());
            cur_id = next_id;
        }
        Ok(Some(cur_id))
    }

    async fn find_child_folder(
        &self,
        parent_id: &str,
        name: &str,
    ) -> Result<Option<String>, String> {
        let escaped_name = escape_drive_query(name);
        let q = format!(
            "'{parent_id}' in parents and name = '{escaped_name}' and mimeType = '{FOLDER_MIME}' and trashed = false"
        );
        let url = Url::parse_with_params(
            &format!("{DRIVE_API_BASE}/files"),
            &[
                ("q", q.as_str()),
                ("pageSize", "10"),
                ("fields", "files(id,name)"),
                ("supportsAllDrives", "true"),
                ("includeItemsFromAllDrives", "true"),
            ],
        )
        .map_err(|e| e.to_string())?;
        let resp = self
            .send_with_backoff(|tok| {
                self.http
                    .get(url.as_str())
                    .header(AUTHORIZATION, format!("Bearer {tok}"))
            })
            .await?;
        if !resp.status().is_success() {
            return Err(format!(
                "Google Drive folder lookup returned HTTP {}",
                resp.status()
            ));
        }
        let parsed: DriveFilesListResponse = resp
            .json()
            .await
            .map_err(|e| format!("Google Drive JSON parse error: {e}"))?;
        Ok(parsed.files.into_iter().next().map(|f| f.id))
    }

    async fn create_folder(&self, parent_id: &str, name: &str) -> Result<String, String> {
        let url = format!("{DRIVE_API_BASE}/files?supportsAllDrives=true");
        let payload = serde_json::json!({
            "name": name,
            "mimeType": FOLDER_MIME,
            "parents": [parent_id],
        });
        let resp = self
            .send_with_backoff(|tok| {
                self.http
                    .post(&url)
                    .header(AUTHORIZATION, format!("Bearer {tok}"))
                    .json(&payload)
            })
            .await?;
        if !resp.status().is_success() {
            return Err(format!(
                "Google Drive create folder returned HTTP {}",
                resp.status()
            ));
        }
        let created: DriveFileMetadata = resp
            .json()
            .await
            .map_err(|e| format!("Google Drive create folder JSON error: {e}"))?;
        Ok(created.id)
    }

    async fn list_folder_page(
        &self,
        folder_id: &str,
        page_token: Option<&str>,
    ) -> Result<DriveFilesListResponse, String> {
        let q = format!("'{folder_id}' in parents and trashed = false");
        let mut params = vec![
            ("q", q.as_str()),
            ("pageSize", "500"),
            (
                "fields",
                "nextPageToken,files(id,name,mimeType,size,modifiedTime,md5Checksum,parents)",
            ),
            ("supportsAllDrives", "true"),
            ("includeItemsFromAllDrives", "true"),
        ];
        if let Some(pt) = page_token {
            params.push(("pageToken", pt));
        }
        let url = Url::parse_with_params(&format!("{DRIVE_API_BASE}/files"), &params)
            .map_err(|e| e.to_string())?;
        let resp = self
            .send_with_backoff(|tok| {
                self.http
                    .get(url.as_str())
                    .header(AUTHORIZATION, format!("Bearer {tok}"))
            })
            .await?;
        if !resp.status().is_success() {
            return Err(format!("Google Drive list returned HTTP {}", resp.status()));
        }
        resp.json::<DriveFilesListResponse>()
            .await
            .map_err(|e| format!("Google Drive list parse error: {e}"))
    }
}

#[async_trait]
impl StorageDriver for GoogleDriveDriver {
    fn kind_name(&self) -> &'static str {
        "google_drive"
    }

    async fn check_ready(&self) -> Result<(), String> {
        let _ = self.bearer_token().await?;
        Ok(())
    }

    async fn test_connection(&self) -> Result<String, String> {
        let url = Url::parse_with_params(
            &format!("{DRIVE_API_BASE}/about"),
            &[("fields", "user(displayName,emailAddress)")],
        )
        .map_err(|e| e.to_string())?;
        let resp = self
            .send_with_backoff(|tok| {
                self.http
                    .get(url.as_str())
                    .header(AUTHORIZATION, format!("Bearer {tok}"))
            })
            .await?;
        if !resp.status().is_success() {
            return Err(format!("Google Drive about returned HTTP {}", resp.status()));
        }
        let about: DriveAboutResponse = resp
            .json()
            .await
            .map_err(|e| format!("Google Drive about JSON error: {e}"))?;
        let user_desc = about
            .user
            .and_then(|u| u.email_address.or(u.display_name))
            .unwrap_or_else(|| "authenticated user".into());
        Ok(format!("Connected to Google Drive ({user_desc})"))
    }

    async fn list_dir_children(&self, rel_dir: &str) -> Result<Vec<DirChild>, String> {
        let base_id = if let Some(id) = &self.folder_id {
            id.clone()
        } else if self.remote_path.is_empty() {
            "root".to_string()
        } else {
            match self.ensure_folder_chain("root", &self.remote_path, false).await? {
                Some(id) => id,
                None => return Ok(Vec::new()),
            }
        };
        let clean_dir = normalize_path(rel_dir);
        let target_id = if clean_dir.is_empty() {
            base_id
        } else {
            match self.ensure_folder_chain(&base_id, &clean_dir, false).await? {
                Some(id) => id,
                None => return Ok(Vec::new()),
            }
        };

        let mut children = Vec::new();
        let mut page_token: Option<String> = None;
        loop {
            let page = self
                .list_folder_page(&target_id, page_token.as_deref())
                .await?;
            for item in page.files {
                let mime = item.mime_type.as_deref().unwrap_or("");
                if mime == FOLDER_MIME {
                    children.push(DirChild {
                        name: item.name,
                        is_dir: true,
                        size: 0,
                    });
                } else if !mime.starts_with(GOOGLE_APPS_PREFIX) {
                    let size = item
                        .size
                        .as_deref()
                        .and_then(|s| s.parse::<i64>().ok())
                        .unwrap_or(0);
                    children.push(DirChild {
                        name: item.name,
                        is_dir: false,
                        size,
                    });
                }
            }
            match page.next_page_token {
                Some(tok) if !tok.is_empty() => page_token = Some(tok),
                _ => break,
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
        let root_id = if let Some(id) = &self.folder_id {
            id.clone()
        } else if self.remote_path.is_empty() {
            "root".to_string()
        } else {
            match self.ensure_folder_chain("root", &self.remote_path, false).await? {
                Some(id) => id,
                None => return Ok(Vec::new()),
            }
        };

        let mut files_out = Vec::new();
        let mut queue = VecDeque::new();
        queue.push_back((root_id, String::new()));

        while let Some((folder_id, prefix)) = queue.pop_front() {
            let mut page_token: Option<String> = None;
            loop {
                let page = self
                    .list_folder_page(&folder_id, page_token.as_deref())
                    .await?;
                for item in page.files {
                    let rel = if prefix.is_empty() {
                        item.name.clone()
                    } else {
                        format!("{prefix}/{}", item.name)
                    };
                    if matches_ignore(&rel, ignores) {
                        continue;
                    }
                    let mime = item.mime_type.as_deref().unwrap_or("");
                    if mime == FOLDER_MIME {
                        queue.push_back((item.id, rel));
                    } else if mime.starts_with(GOOGLE_APPS_PREFIX) {
                        // Skip native Google Workspace virtual documents (no raw byte payload).
                        continue;
                    } else {
                        let size = item
                            .size
                            .as_deref()
                            .and_then(|s| s.parse::<i64>().ok())
                            .unwrap_or(0);
                        let mtime_ms = item
                            .modified_time
                            .as_deref()
                            .and_then(parse_rfc3339_to_epoch_ms)
                            .unwrap_or(0);
                        if let Some(counter) = scan.as_deref() {
                            counter.add_file(size);
                        }
                        files_out.push(FileEntry {
                            rel_path: rel,
                            size,
                            mtime_ms,
                            etag: item.md5_checksum,
                            remote_id: Some(item.id),
                        });
                    }
                }
                match page.next_page_token {
                    Some(tok) if !tok.is_empty() => page_token = Some(tok),
                    _ => break,
                }
            }
        }

        Ok(files_out)
    }

    async fn download_to_local(
        &self,
        entry: &FileEntry,
        local_dst: &Path,
        pool: &BufferPool,
    ) -> Result<u64, String> {
        let file_id = entry
            .remote_id
            .as_deref()
            .ok_or_else(|| format!("missing Google Drive file ID for {}", entry.rel_path))?;
        let _transfer_permit = pool
            .acquire_transfer()
            .await
            .map_err(|e| format!("transfer semaphore closed: {e}"))?;

        if let Some(parent) = local_dst.parent() {
            tokio::fs::create_dir_all(parent)
                .await
                .map_err(|e| e.to_string())?;
        }

        let url = format!("{DRIVE_API_BASE}/files/{file_id}?alt=media&supportsAllDrives=true");
        let resp = self
            .send_with_backoff(|tok| {
                self.http
                    .get(&url)
                    .header(AUTHORIZATION, format!("Bearer {tok}"))
            })
            .await?;
        if !resp.status().is_success() {
            return Err(format!(
                "Google Drive download {} returned HTTP {}",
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
                    return Err(format!("stream read {}: {e}", entry.rel_path));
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
        existing: Option<&FileEntry>,
        pool: &BufferPool,
    ) -> Result<FileEntry, String> {
        let _transfer_permit = pool
            .acquire_transfer()
            .await
            .map_err(|e| format!("transfer semaphore closed: {e}"))?;

        let root_id = self.resolve_root_folder_id(true).await?;
        let clean_rel = normalize_path(rel_path);
        let (parent_rel, file_name) = match clean_rel.rsplit_once('/') {
            Some((p, f)) => (p, f),
            None => ("", clean_rel.as_str()),
        };
        let parent_id = if parent_rel.is_empty() {
            root_id
        } else {
            self.ensure_folder_chain(&root_id, parent_rel, true)
                .await?
                .ok_or_else(|| format!("failed creating Google Drive folder {parent_rel}"))?
        };

        let meta = tokio::fs::metadata(local_src)
            .await
            .map_err(|e| format!("stat {}: {e}", local_src.display()))?;
        let total_size = meta.len();

        let (method, init_url, body_json) = if let Some(id) = existing.and_then(|e| e.remote_id.as_deref()) {
            (
                Method::PATCH,
                format!("{DRIVE_UPLOAD_BASE}/files/{id}?uploadType=resumable&supportsAllDrives=true&fields=id,name,size,modifiedTime,md5Checksum"),
                serde_json::json!({ "name": file_name }),
            )
        } else {
            (
                Method::POST,
                format!("{DRIVE_UPLOAD_BASE}/files?uploadType=resumable&supportsAllDrives=true&fields=id,name,size,modifiedTime,md5Checksum"),
                serde_json::json!({ "name": file_name, "parents": [parent_id] }),
            )
        };

        let init_resp = self
            .send_with_backoff(|tok| {
                self.http
                    .request(method.clone(), &init_url)
                    .header(AUTHORIZATION, format!("Bearer {tok}"))
                    .header(CONTENT_TYPE, "application/json; charset=UTF-8")
                    .header("X-Upload-Content-Length", total_size.to_string())
                    .json(&body_json)
            })
            .await?;

        if !init_resp.status().is_success() {
            return Err(format!(
                "Google Drive resumable init returned HTTP {}",
                init_resp.status()
            ));
        }

        let session_uri = init_resp
            .headers()
            .get(LOCATION)
            .and_then(|v| v.to_str().ok())
            .ok_or_else(|| "Google Drive resumable init missing Location header".to_string())?
            .to_string();

        let final_meta: DriveFileMetadata = if total_size == 0 {
            let resp = self
                .send_with_backoff(|tok| {
                    self.http
                        .put(&session_uri)
                        .header(AUTHORIZATION, format!("Bearer {tok}"))
                        .header(CONTENT_LENGTH, "0")
                })
                .await?;
            if !resp.status().is_success() {
                return Err(format!(
                    "Google Drive empty upload returned HTTP {}",
                    resp.status()
                ));
            }
            resp.json()
                .await
                .map_err(|e| format!("Google Drive upload response JSON error: {e}"))?
        } else {
            let chunk_cap = align_gdrive_chunk_size(pool.chunk_size());
            let mut file = tokio::fs::File::open(local_src)
                .await
                .map_err(|e| format!("open {}: {e}", local_src.display()))?;
            let mut offset: u64 = 0;
            let mut finished_meta: Option<DriveFileMetadata> = None;

            while offset < total_size {
                let _chunk_permit = pool
                    .acquire_chunk()
                    .await
                    .map_err(|e| format!("chunk semaphore closed: {e}"))?;
                let mut buf = vec![0u8; chunk_cap];
                let mut filled = 0usize;
                while filled < chunk_cap {
                    let n = file
                        .read(&mut buf[filled..])
                        .await
                        .map_err(|e| format!("read {}: {e}", local_src.display()))?;
                    if n == 0 {
                        break;
                    }
                    filled += n;
                }
                if filled == 0 {
                    break;
                }
                pool.throttle_bytes(filled).await;
                buf.truncate(filled);
                let end = offset + filled as u64 - 1;
                let range_hdr = format!("bytes {offset}-{end}/{total_size}");
                let chunk_bytes = Bytes::from(buf);

                let resp = self
                    .send_with_backoff(|tok| {
                        self.http
                            .put(&session_uri)
                            .header(AUTHORIZATION, format!("Bearer {tok}"))
                            .header(CONTENT_LENGTH, filled)
                            .header(CONTENT_RANGE, &range_hdr)
                            .body(chunk_bytes.clone())
                    })
                    .await?;

                let status = resp.status();
                if status.as_u16() == 308 {
                    offset += filled as u64;
                    continue;
                }
                if status.is_success() {
                    finished_meta = Some(
                        resp.json::<DriveFileMetadata>()
                            .await
                            .map_err(|e| format!("Google Drive upload response JSON error: {e}"))?,
                    );
                    break;
                }
                return Err(format!(
                    "Google Drive chunk upload returned HTTP {status}"
                ));
            }

            finished_meta.ok_or_else(|| {
                format!("Google Drive upload incomplete for {}", clean_rel)
            })?
        };

        Ok(FileEntry {
            rel_path: clean_rel,
            size: final_meta
                .size
                .as_deref()
                .and_then(|s| s.parse::<i64>().ok())
                .unwrap_or(total_size as i64),
            mtime_ms: final_meta
                .modified_time
                .as_deref()
                .and_then(parse_rfc3339_to_epoch_ms)
                .unwrap_or(0),
            etag: final_meta.md5_checksum,
            remote_id: Some(final_meta.id),
        })
    }

    async fn delete_file(
        &self,
        rel_path: &str,
        existing: Option<&FileEntry>,
        move_to_trash: bool,
    ) -> Result<(), String> {
        let Some(file_id) = existing.and_then(|e| e.remote_id.as_deref()) else {
            return Err(format!(
                "cannot delete Google Drive file '{rel_path}' without remote file ID"
            ));
        };
        let url = format!("{DRIVE_API_BASE}/files/{file_id}?supportsAllDrives=true");
        let resp = if move_to_trash {
            let payload = serde_json::json!({ "trashed": true });
            self.send_with_backoff(|tok| {
                self.http
                    .patch(&url)
                    .header(AUTHORIZATION, format!("Bearer {tok}"))
                    .json(&payload)
            })
            .await?
        } else {
            self.send_with_backoff(|tok| {
                self.http
                    .delete(&url)
                    .header(AUTHORIZATION, format!("Bearer {tok}"))
            })
            .await?
        };
        let status = resp.status();
        if status.is_success() || status == StatusCode::NOT_FOUND {
            Ok(())
        } else {
            Err(format!(
                "Google Drive delete {rel_path} returned HTTP {status}"
            ))
        }
    }
}

/// Google Drive resumable upload chunks must be multiples of 256 KiB.
pub fn align_gdrive_chunk_size(pool_chunk_bytes: usize) -> usize {
    let aligned = (pool_chunk_bytes / GDRIVE_CHUNK_ALIGN) * GDRIVE_CHUNK_ALIGN;
    aligned.max(GDRIVE_CHUNK_ALIGN)
}

pub fn escape_drive_query(raw: &str) -> String {
    raw.replace('\\', "\\\\").replace('\'', "\\'")
}

fn normalize_path(raw: &str) -> String {
    raw.split('/')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .collect::<Vec<_>>()
        .join("/")
}

/// Generate a `(code_verifier, S256_code_challenge)` pair for OAuth2 PKCE.
pub fn generate_pkce_pair() -> (String, String) {
    let mut raw = [0u8; 32];
    rand::thread_rng().fill_bytes(&mut raw);
    let verifier = URL_SAFE_NO_PAD.encode(raw);
    let digest = Sha256::digest(verifier.as_bytes());
    let challenge = URL_SAFE_NO_PAD.encode(digest);
    (verifier, challenge)
}

/// Extract authorization `code` from an HTTP request line `GET /?code=...&state=... HTTP/1.1`.
pub fn extract_oauth_callback_code(
    request_line: &str,
    expected_state: &str,
) -> Result<String, String> {
    let target = request_line
        .split_whitespace()
        .nth(1)
        .ok_or_else(|| "Malformed OAuth callback HTTP request".to_string())?;
    let parsed = Url::parse(&format!("http://127.0.0.1{target}"))
        .map_err(|e| format!("Invalid OAuth callback URL: {e}"))?;
    let mut code: Option<String> = None;
    let mut state: Option<String> = None;
    let mut error: Option<String> = None;
    for (k, v) in parsed.query_pairs() {
        match k.as_ref() {
            "code" => code = Some(v.into_owned()),
            "state" => state = Some(v.into_owned()),
            "error" => error = Some(v.into_owned()),
            _ => {}
        }
    }
    if let Some(err) = error {
        return Err(format!("Google OAuth returned error: {err}"));
    }
    if state.as_deref() != Some(expected_state) {
        return Err("Google OAuth state mismatch".into());
    }
    code.filter(|c| !c.is_empty())
        .ok_or_else(|| "Google OAuth callback missing authorization code".to_string())
}

/// Run an interactive Google Drive OAuth2 PKCE loopback sign-in and persist tokens in Secret Service.
pub async fn oauth2_loopback_sign_in(
    client_id: &str,
    client_secret: Option<&str>,
    account_label: Option<&str>,
    timeout: Duration,
) -> Result<String, String> {
    let clean_id = client_id.trim();
    if clean_id.is_empty() {
        return Err("Google OAuth Client ID is required".into());
    }
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .map_err(|e| format!("Failed binding loopback OAuth listener: {e}"))?;
    let port = listener
        .local_addr()
        .map_err(|e| e.to_string())?
        .port();
    let redirect_uri = format!("http://127.0.0.1:{port}");

    let (verifier, challenge) = generate_pkce_pair();
    let mut state_bytes = [0u8; 16];
    rand::thread_rng().fill_bytes(&mut state_bytes);
    let state = URL_SAFE_NO_PAD.encode(state_bytes);

    let auth_url = Url::parse_with_params(
        "https://accounts.google.com/o/oauth2/v2/auth",
        &[
            ("client_id", clean_id),
            ("redirect_uri", redirect_uri.as_str()),
            ("response_type", "code"),
            ("scope", "https://www.googleapis.com/auth/drive"),
            ("access_type", "offline"),
            ("prompt", "consent"),
            ("code_challenge", challenge.as_str()),
            ("code_challenge_method", "S256"),
            ("state", state.as_str()),
        ],
    )
    .map_err(|e| e.to_string())?;

    webbrowser::open(auth_url.as_str())
        .map_err(|e| format!("Could not open browser for Google OAuth: {e}"))?;

    let (mut stream, _) = tokio::time::timeout(timeout, listener.accept())
        .await
        .map_err(|_| "Timed out waiting for Google OAuth browser callback".to_string())?
        .map_err(|e| format!("OAuth callback accept failed: {e}"))?;

    let mut reader = BufReader::new(&mut stream);
    let mut first_line = String::new();
    reader
        .read_line(&mut first_line)
        .await
        .map_err(|e| format!("Failed reading OAuth callback: {e}"))?;

    let code_res = extract_oauth_callback_code(&first_line, &state);
    let html = if code_res.is_ok() {
        "<html><body><h2>SyncBear signed in to Google Drive.</h2><p>You can close this tab.</p></body></html>"
    } else {
        "<html><body><h2>SyncBear sign-in failed.</h2><p>Return to SyncBear for details.</p></body></html>"
    };
    let http_resp = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: text/html; charset=utf-8\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
        html.len(),
        html
    );
    let _ = stream.write_all(http_resp.as_bytes()).await;
    let _ = stream.shutdown().await;

    let code = code_res?;
    let http = build_http_client()?;
    let form_body = {
        let mut ser = url::form_urlencoded::Serializer::new(String::new());
        ser.append_pair("client_id", clean_id)
            .append_pair("code", &code)
            .append_pair("code_verifier", &verifier)
            .append_pair("grant_type", "authorization_code")
            .append_pair("redirect_uri", &redirect_uri);
        if let Some(sec) = client_secret.map(str::trim).filter(|s| !s.is_empty()) {
            ser.append_pair("client_secret", sec);
        }
        ser.finish()
    };

    let resp = http
        .post("https://oauth2.googleapis.com/token")
        .header(CONTENT_TYPE, "application/x-www-form-urlencoded")
        .body(form_body)
        .send()
        .await
        .map_err(|e| format!("Google OAuth token exchange failed: {e}"))?;
    if !resp.status().is_success() {
        return Err(format!(
            "Google OAuth token exchange returned HTTP {}",
            resp.status()
        ));
    }
    let tok: OAuthTokenResponse = resp
        .json()
        .await
        .map_err(|e| format!("Invalid Google OAuth token JSON: {e}"))?;

    set_gdrive_oauth_client(account_label, clean_id, client_secret)?;
    set_gdrive_token(account_label, &tok.access_token)?;
    if let Some(rt) = tok.refresh_token.as_deref() {
        let _ = set_gdrive_refresh_token(account_label, rt);
    }
    Ok("Signed in to Google Drive and stored tokens in Secret Service".into())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_gdrive_chunk_alignment_and_query_escape() {
        assert_eq!(align_gdrive_chunk_size(64 * 1024), 256 * 1024);
        assert_eq!(align_gdrive_chunk_size(300 * 1024), 256 * 1024);
        assert_eq!(align_gdrive_chunk_size(1024 * 1024), 1024 * 1024);
        assert_eq!(escape_drive_query("John's \\Docs"), "John\\'s \\\\Docs");
    }

    #[test]
    fn test_gdrive_list_json_parsing() {
        let json = r#"{
            "nextPageToken": "page2",
            "files": [
                {
                    "id": "abc123",
                    "name": "notes.md",
                    "mimeType": "text/markdown",
                    "size": "512",
                    "modifiedTime": "2023-11-14T22:13:20Z",
                    "md5Checksum": "deadbeef"
                }
            ]
        }"#;
        let parsed: DriveFilesListResponse = serde_json::from_str(json).unwrap();
        assert_eq!(parsed.next_page_token.as_deref(), Some("page2"));
        assert_eq!(parsed.files.len(), 1);
        assert_eq!(parsed.files[0].id, "abc123");
        assert_eq!(parsed.files[0].size.as_deref(), Some("512"));
    }

    #[test]
    fn test_pkce_and_oauth_callback_extraction() {
        let (verifier, challenge) = generate_pkce_pair();
        assert!(verifier.len() >= 43);
        assert!(!challenge.is_empty());
        assert_ne!(verifier, challenge);

        let code = extract_oauth_callback_code(
            "GET /?code=authcode123&state=xyz789 HTTP/1.1\r\n",
            "xyz789",
        )
        .unwrap();
        assert_eq!(code, "authcode123");

        let bad_state = extract_oauth_callback_code(
            "GET /?code=authcode123&state=wrong HTTP/1.1\r\n",
            "xyz789",
        );
        assert!(bad_state.is_err());
    }
}
