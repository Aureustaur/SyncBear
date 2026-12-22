use crate::credentials::{
    get_nextcloud_password, get_webdav_password, set_nextcloud_password,
};
use crate::providers::DirChild;
use crate::timeparse::parse_rfc2822_to_epoch_ms;
use crate::listing_cache::{CachedChild, ListingCache};
use crate::{matches_ignore, temp_path_for, BufferPool, ScanCounter};
use async_trait::async_trait;
use bytes::Bytes;
use futures_util::StreamExt;
use percent_encoding::{percent_decode_str, utf8_percent_encode, AsciiSet, CONTROLS};
use quick_xml::events::Event;
use quick_xml::Reader;
use reqwest::header::{CONTENT_LENGTH, CONTENT_TYPE, ETAG, USER_AGENT};
use reqwest::{Client, Method, StatusCode};
use serde::Deserialize;
use std::collections::{HashSet, VecDeque};
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, UNIX_EPOCH};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::{mpsc, Mutex, OwnedSemaphorePermit};
use url::Url;

/// Encode path segments safely per RFC 3986 (leaving `/` intact when building segment-by-segment).
const SEGMENT_ENCODE_SET: &AsciiSet = &CONTROLS
    .add(b' ')
    .add(b'"')
    .add(b'#')
    .add(b'%')
    .add(b'<')
    .add(b'>')
    .add(b'?')
    .add(b'`')
    .add(b'{')
    .add(b'}')
    .add(b'+')
    .add(b'&')
    .add(b'=');

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NextcloudEntry {
    pub rel_path: String,
    pub is_dir: bool,
    pub size: i64,
    pub mtime_ms: i64,
    pub etag: Option<String>,
}

struct ChunkItem {
    bytes: Bytes,
    _permit: OwnedSemaphorePermit,
}

#[derive(Clone)]
pub struct NextcloudClient {
    http: Client,
    dav_root_url: String,
    username: String,
    password: String,
    remote_root: String,
    provider_label: &'static str,
    created_dirs: Arc<Mutex<HashSet<String>>>,
}

fn validate_http_url(raw: &str, label: &str) -> Result<Url, String> {
    let trimmed = raw.trim().trim_end_matches('/');
    if trimmed.is_empty() {
        return Err(format!("{label} URL cannot be empty"));
    }
    let parsed = Url::parse(trimmed).map_err(|e| format!("invalid {label} URL '{trimmed}': {e}"))?;
    if parsed.scheme() != "http" && parsed.scheme() != "https" {
        return Err(format!("unsupported {label} URL scheme: {}", parsed.scheme()));
    }
    Ok(parsed)
}

fn is_retryable_status(status: StatusCode) -> bool {
    matches!(
        status,
        StatusCode::LOCKED
            | StatusCode::TOO_MANY_REQUESTS
            | StatusCode::INTERNAL_SERVER_ERROR
            | StatusCode::BAD_GATEWAY
            | StatusCode::SERVICE_UNAVAILABLE
            | StatusCode::GATEWAY_TIMEOUT
    )
}

fn retry_delay(attempt: u32, retry_after_header: Option<&str>) -> Duration {
    const MAX_DELAY: Duration = Duration::from_secs(10);
    if let Some(raw) = retry_after_header
        && let Ok(secs) = raw.trim().parse::<u64>()
    {
        return Duration::from_secs(secs).min(MAX_DELAY);
    }
    let exp_ms = 250u64.saturating_mul(1u64.checked_shl(attempt.min(16)).unwrap_or(u64::MAX));
    Duration::from_millis(exp_ms).min(MAX_DELAY)
}

fn retry_after_str(resp: &reqwest::Response) -> Option<&str> {
    resp.headers()
        .get(reqwest::header::RETRY_AFTER)
        .and_then(|v| v.to_str().ok())
}

fn url_origin(parsed: &Url) -> String {
    format!(
        "{}://{}{}",
        parsed.scheme(),
        parsed.host_str().unwrap_or(""),
        parsed
            .port()
            .map(|p| format!(":{p}"))
            .unwrap_or_default()
    )
}

impl NextcloudClient {
    pub fn from_endpoint(
        base_url: &str,
        remote_path: &str,
        username: &str,
    ) -> Result<Self, String> {
        let password = get_nextcloud_password(base_url, username)?;
        Self::with_password(base_url, remote_path, username, password)
    }

    pub fn with_password(
        base_url: &str,
        remote_path: &str,
        username: &str,
        password: String,
    ) -> Result<Self, String> {
        let parsed = validate_http_url(base_url, "Nextcloud")?;
        let user = username.trim().to_string();
        let mut encoded_segments = Vec::new();
        for seg in parsed.path().split('/').filter(|s| !s.is_empty()) {
            encoded_segments.push(encode_segment(seg));
        }
        encoded_segments.push("remote.php".into());
        encoded_segments.push("dav".into());
        encoded_segments.push("files".into());
        encoded_segments.push(encode_segment(&user));
        let dav_root_url = format!("{}/{}", url_origin(&parsed), encoded_segments.join("/"));

        let http = crate::build_http_client()?;
        let clean_root = normalize_rel_path(remote_path);
        Ok(Self {
            http,
            dav_root_url,
            username: user,
            password,
            remote_root: clean_root,
            provider_label: "Nextcloud",
            created_dirs: Arc::new(Mutex::new(HashSet::new())),
        })
    }

    pub fn webdav_from_endpoint(
        url: &str,
        remote_path: &str,
        username: &str,
    ) -> Result<Self, String> {
        let password = get_webdav_password(url, username)?;
        Self::webdav_with_password(url, remote_path, username, password)
    }

    pub fn webdav_with_password(
        url: &str,
        remote_path: &str,
        username: &str,
        password: String,
    ) -> Result<Self, String> {
        let parsed = validate_http_url(url, "WebDAV")?;
        let mut encoded_segments = Vec::new();
        for seg in parsed.path().split('/').filter(|s| !s.is_empty()) {
            encoded_segments.push(encode_segment(seg));
        }
        let dav_root_url = if encoded_segments.is_empty() {
            url_origin(&parsed)
        } else {
            format!("{}/{}", url_origin(&parsed), encoded_segments.join("/"))
        };

        let http = crate::build_http_client()?;
        let clean_root = normalize_rel_path(remote_path);
        Ok(Self {
            http,
            dav_root_url,
            username: username.trim().to_string(),
            password,
            remote_root: clean_root,
            provider_label: "WebDAV",
            created_dirs: Arc::new(Mutex::new(HashSet::new())),
        })
    }

    fn apply_auth(&self, req: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
        if self.username.is_empty() {
            req
        } else {
            req.basic_auth(&self.username, Some(&self.password))
        }
    }

    /// Raw DAV prefix path (decoded), e.g. `/remote.php/dav/files/aureus/SyncBear`.
    pub fn dav_root_path(&self) -> String {
        let parsed = Url::parse(&self.dav_root_url).expect("validated in constructor");
        let base_dec = percent_decode_str(parsed.path()).decode_utf8_lossy();
        let base_trimmed = base_dec.trim_end_matches('/');
        if self.remote_root.is_empty() {
            if base_trimmed.is_empty() {
                "/".to_string()
            } else {
                base_trimmed.to_string()
            }
        } else if base_trimmed.is_empty() {
            format!("/{}", self.remote_root)
        } else {
            format!("{base_trimmed}/{}", self.remote_root)
        }
    }

    /// Full encoded URL for a relative path (or root when `rel_path` is empty).
    pub fn build_url(&self, rel_path: &str, is_dir: bool) -> String {
        let parsed = Url::parse(&self.dav_root_url).expect("validated in constructor");
        let base_prefix = parsed.path().trim_end_matches('/');
        let mut encoded_segments = Vec::new();
        if !base_prefix.is_empty() {
            for seg in base_prefix.split('/').filter(|s| !s.is_empty()) {
                let decoded = percent_decode_str(seg).decode_utf8_lossy();
                encoded_segments.push(encode_segment(&decoded));
            }
        }
        for seg in self.remote_root.split('/').filter(|s| !s.is_empty()) {
            encoded_segments.push(encode_segment(seg));
        }
        for seg in rel_path.split('/').filter(|s| !s.is_empty()) {
            encoded_segments.push(encode_segment(seg));
        }

        let origin = url_origin(&parsed);
        let suffix = if is_dir { "/" } else { "" };
        if encoded_segments.is_empty() {
            format!("{origin}/")
        } else {
            format!("{origin}/{}{suffix}", encoded_segments.join("/"))
        }
    }

    pub async fn test_connection(&self) -> Result<String, String> {
        let method = Method::from_bytes(b"PROPFIND").map_err(|e| e.to_string())?;
        let url = self.build_url("", true);
        let resp = self
            .apply_auth(
                self.http
                    .request(method, &url)
                    .header("Depth", "0")
                    .header(CONTENT_TYPE, "application/xml; charset=utf-8")
                    .body(PROPFIND_BODY),
            )
            .send()
            .await
            .map_err(|e| format!("{} request failed: {e}", self.provider_label))?;

        let status = resp.status();
        if status == StatusCode::MULTI_STATUS || status.is_success() {
            Ok(format!("Connected to {} ({url})", self.provider_label))
        } else if status == StatusCode::NOT_FOUND {
            Err(format!(
                "{} remote folder not found ({url}); create it or adjust remote_path",
                self.provider_label
            ))
        } else {
            Err(format!(
                "{} returned HTTP {status} for {url}",
                self.provider_label
            ))
        }
    }

    pub async fn list_dir_children(&self, rel_dir: &str) -> Result<Vec<DirChild>, String> {
        let dav_prefix = self.dav_root_path();
        let clean_dir = normalize_rel_path(rel_dir);
        let entries = self.propfind_dir(&clean_dir, &dav_prefix).await?;
        let mut children: Vec<DirChild> = entries
            .into_iter()
            .filter(|e| !e.rel_path.is_empty() && e.rel_path != clean_dir)
            .filter_map(|e| {
                let name = e.rel_path.rsplit('/').next()?.to_string();
                if name.is_empty() {
                    return None;
                }
                Some(DirChild {
                    name,
                    is_dir: e.is_dir,
                    size: e.size,
                })
            })
            .collect();
        children.sort_by(|a, b| b.is_dir.cmp(&a.is_dir).then_with(|| a.name.cmp(&b.name)));
        children.dedup_by(|a, b| a.name == b.name && a.is_dir == b.is_dir);
        Ok(children)
    }

    pub async fn list_subdirs(&self, rel_dir: &str) -> Result<Vec<String>, String> {
        let children = self.list_dir_children(rel_dir).await?;
        Ok(children
            .into_iter()
            .filter(|c| c.is_dir)
            .map(|c| c.name)
            .collect())
    }

    pub async fn list_remote(
        &self,
        ignores: &[String],
        scan: Option<&ScanCounter>,
    ) -> Result<Vec<NextcloudEntry>, String> {
        walk_listing(self, ignores, scan, "", None).await
    }

    /// List the tree and reuse the saved children of each folder that did not
    /// change, so a repeat run sends only a few requests.
    pub async fn list_remote_cached(
        &self,
        ignores: &[String],
        scan: Option<&ScanCounter>,
        cache: &ListingCache,
    ) -> Result<Vec<NextcloudEntry>, String> {
        let key = self.listing_cache_key();
        let files = walk_listing(self, ignores, scan, &key, Some(cache)).await?;
        if let Err(e) = cache.prune_old() {
            tracing::debug!("listing cache cleanup failed: {e}");
        }
        Ok(files)
    }

    /// The cache key of this endpoint: provider, DAV root and remote folder.
    fn listing_cache_key(&self) -> String {
        format!(
            "{}|{}|{}",
            self.provider_label, self.dav_root_url, self.remote_root
        )
    }

    async fn propfind_dir(
        &self,
        dir_rel: &str,
        dav_prefix: &str,
    ) -> Result<Vec<NextcloudEntry>, String> {
        let method = Method::from_bytes(b"PROPFIND").map_err(|e| e.to_string())?;
        let url = self.build_url(dir_rel, true);
        const MAX_ATTEMPTS: u32 = 4;
        for attempt in 0..MAX_ATTEMPTS {
            let resp = match self
                .apply_auth(
                    self.http
                        .request(method.clone(), &url)
                        .header("Depth", "1")
                        .header(CONTENT_TYPE, "application/xml; charset=utf-8")
                        .body(PROPFIND_BODY),
                )
                .send()
                .await
            {
                Ok(r) => r,
                Err(e) => {
                    if attempt + 1 < MAX_ATTEMPTS {
                        tokio::time::sleep(retry_delay(attempt, None)).await;
                        continue;
                    }
                    return Err(format!("PROPFIND {url} failed: {e}"));
                }
            };

            let status = resp.status();
            if status == StatusCode::NOT_FOUND && dir_rel.is_empty() {
                return Ok(Vec::new());
            }
            if is_retryable_status(status) && attempt + 1 < MAX_ATTEMPTS {
                let delay = retry_delay(attempt, retry_after_str(&resp));
                tokio::time::sleep(delay).await;
                continue;
            }
            if status != StatusCode::MULTI_STATUS && !status.is_success() {
                return Err(format!("PROPFIND {url} returned HTTP {status}"));
            }

            let xml = match resp.text().await {
                Ok(text) => text,
                Err(e) => {
                    if attempt + 1 < MAX_ATTEMPTS {
                        tokio::time::sleep(retry_delay(attempt, None)).await;
                        continue;
                    }
                    return Err(format!("failed reading PROPFIND body: {e}"));
                }
            };
            return parse_propfind_xml(&xml, dav_prefix);
        }
        Err(format!("PROPFIND {url} exhausted retries"))
    }

    pub async fn ensure_parent_dirs(&self, rel_path: &str) -> Result<(), String> {
        let parts: Vec<&str> = rel_path.split('/').filter(|s| !s.is_empty()).collect();
        if parts.len() <= 1 && self.remote_root.is_empty() {
            return Ok(());
        }

        // Ensure remote_root itself exists first if configured.
        if !self.remote_root.is_empty() {
            let mut root_acc = String::new();
            for seg in self.remote_root.split('/').filter(|s| !s.is_empty()) {
                if !root_acc.is_empty() {
                    root_acc.push('/');
                }
                root_acc.push_str(seg);
                let cache_key = format!("__root__/{root_acc}");
                if !self.created_dirs.lock().await.contains(&cache_key) {
                    let url = self.build_base_dav_dir_url(&root_acc);
                    self.mkcol_url(&url).await?;
                    self.created_dirs.lock().await.insert(cache_key);
                }
            }
        }

        let mut acc = String::new();
        for seg in &parts[..parts.len().saturating_sub(1)] {
            if !acc.is_empty() {
                acc.push('/');
            }
            acc.push_str(seg);
            if self.created_dirs.lock().await.contains(&acc) {
                continue;
            }
            let url = self.build_url(&acc, true);
            self.mkcol_url(&url).await?;
            self.created_dirs.lock().await.insert(acc.clone());
        }
        Ok(())
    }

    fn build_base_dav_dir_url(&self, root_subpath: &str) -> String {
        let parsed = Url::parse(&self.dav_root_url).expect("validated in constructor");
        let base_prefix = parsed.path().trim_end_matches('/');
        let mut encoded_segments = Vec::new();
        if !base_prefix.is_empty() {
            for seg in base_prefix.split('/').filter(|s| !s.is_empty()) {
                let decoded = percent_decode_str(seg).decode_utf8_lossy();
                encoded_segments.push(encode_segment(&decoded));
            }
        }
        for seg in root_subpath.split('/').filter(|s| !s.is_empty()) {
            encoded_segments.push(encode_segment(seg));
        }
        format!("{}/{}/", url_origin(&parsed), encoded_segments.join("/"))
    }

    async fn mkcol_url(&self, url: &str) -> Result<(), String> {
        let method = Method::from_bytes(b"MKCOL").map_err(|e| e.to_string())?;
        const MAX_ATTEMPTS: u32 = 4;
        for attempt in 0..MAX_ATTEMPTS {
            let resp = match self
                .apply_auth(self.http.request(method.clone(), url))
                .send()
                .await
            {
                Ok(r) => r,
                Err(e) => {
                    if attempt + 1 < MAX_ATTEMPTS {
                        tokio::time::sleep(retry_delay(attempt, None)).await;
                        continue;
                    }
                    return Err(format!("MKCOL {url} failed: {e}"));
                }
            };

            let status = resp.status();
            // 201 Created, 405 Method Not Allowed (already exists), 301/302 redirect.
            if status.is_success()
                || status == StatusCode::METHOD_NOT_ALLOWED
                || status.is_redirection()
            {
                return Ok(());
            }
            if is_retryable_status(status) && attempt + 1 < MAX_ATTEMPTS {
                let delay = retry_delay(attempt, retry_after_str(&resp));
                tokio::time::sleep(delay).await;
                continue;
            }
            return Err(format!("MKCOL {url} returned HTTP {status}"));
        }
        Err(format!("MKCOL {url} exhausted retries"))
    }

    pub async fn download_file(
        &self,
        rel_path: &str,
        local_dst: &Path,
        expected_mtime_ms: Option<i64>,
        pool: &BufferPool,
    ) -> Result<u64, String> {
        let _transfer_permit = pool
            .acquire_transfer()
            .await
            .map_err(|e| format!("transfer semaphore closed: {e}"))?;

        if let Some(parent) = local_dst.parent() {
            tokio::fs::create_dir_all(parent)
                .await
                .map_err(|e| e.to_string())?;
        }

        let url = self.build_url(rel_path, false);
        let tmp_path = temp_path_for(local_dst);
        const MAX_ATTEMPTS: u32 = 3;
        for attempt in 0..MAX_ATTEMPTS {
            let resp = match self.apply_auth(self.http.get(&url)).send().await {
                Ok(r) => r,
                Err(e) => {
                    if attempt + 1 < MAX_ATTEMPTS {
                        tokio::time::sleep(retry_delay(attempt, None)).await;
                        continue;
                    }
                    return Err(format!("GET {url} failed: {e}"));
                }
            };

            let status = resp.status();
            if is_retryable_status(status) && attempt + 1 < MAX_ATTEMPTS {
                let delay = retry_delay(attempt, retry_after_str(&resp));
                tokio::time::sleep(delay).await;
                continue;
            }
            if !status.is_success() {
                return Err(format!("GET {url} returned HTTP {status}"));
            }

            let mut writer = tokio::fs::File::create(&tmp_path)
                .await
                .map_err(|e| format!("create {}: {e}", tmp_path.display()))?;

            let mut total: u64 = 0;
            let mut stream = resp.bytes_stream();
            let mut stream_err: Option<String> = None;
            while let Some(chunk_res) = stream.next().await {
                let _chunk_permit = pool
                    .acquire_chunk()
                    .await
                    .map_err(|e| format!("chunk semaphore closed: {e}"))?;
                let chunk = match chunk_res {
                    Ok(b) => b,
                    Err(e) => {
                        stream_err = Some(format!("stream read {url}: {e}"));
                        break;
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
            if let Some(err) = stream_err {
                drop(writer);
                let _ = tokio::fs::remove_file(&tmp_path).await;
                if attempt + 1 < MAX_ATTEMPTS {
                    tokio::time::sleep(retry_delay(attempt, None)).await;
                    continue;
                }
                return Err(err);
            }

            if let Err(e) = writer.flush().await {
                drop(writer);
                let _ = tokio::fs::remove_file(&tmp_path).await;
                return Err(format!("flush {}: {e}", tmp_path.display()));
            }

            if let Some(ms) = expected_mtime_ms.filter(|&m| m > 0) {
                let std_file = writer.into_std().await;
                let _ = std_file.set_modified(UNIX_EPOCH + Duration::from_millis(ms as u64));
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

            return Ok(total);
        }
        Err(format!("GET {url} exhausted retries"))
    }

    pub async fn upload_file(
        &self,
        rel_path: &str,
        local_src: &Path,
        pool: &BufferPool,
    ) -> Result<Option<String>, String> {
        let _transfer_permit = pool
            .acquire_transfer()
            .await
            .map_err(|e| format!("transfer semaphore closed: {e}"))?;

        self.ensure_parent_dirs(rel_path).await?;

        let meta = tokio::fs::metadata(local_src)
            .await
            .map_err(|e| format!("stat {}: {e}", local_src.display()))?;
        let content_len = meta.len();
        let chunk_size = pool.chunk_size().max(4096);
        let url = self.build_url(rel_path, false);

        const MAX_ATTEMPTS: u32 = 3;
        for attempt in 0..MAX_ATTEMPTS {
            let src_path = local_src.to_path_buf();
            let pool_c = pool.clone();

            let (tx, rx) = mpsc::channel::<Result<ChunkItem, std::io::Error>>(2);
            let reader_handle = tokio::spawn(async move {
                let mut file = match tokio::fs::File::open(&src_path).await {
                    Ok(f) => f,
                    Err(e) => {
                        let _ = tx.send(Err(e)).await;
                        return;
                    }
                };
                loop {
                    let Ok(permit) = pool_c.acquire_chunk().await else {
                        break;
                    };
                    let mut buf = vec![0u8; chunk_size];
                    match file.read(&mut buf).await {
                        Ok(0) => break,
                        Ok(n) => {
                            pool_c.throttle_bytes(n).await;
                            buf.truncate(n);
                            if tx
                                .send(Ok(ChunkItem {
                                    bytes: Bytes::from(buf),
                                    _permit: permit,
                                }))
                                .await
                                .is_err()
                            {
                                break;
                            }
                        }
                        Err(e) => {
                            let _ = tx.send(Err(e)).await;
                            break;
                        }
                    }
                }
            });

            let body_stream = futures_util::stream::unfold(rx, |mut rx| async move {
                match rx.recv().await {
                    Some(Ok(item)) => Some((Ok::<Bytes, std::io::Error>(item.bytes), rx)),
                    Some(Err(err)) => Some((Err(err), rx)),
                    None => None,
                }
            });

            let resp_res = self
                .apply_auth(
                    self.http
                        .put(&url)
                        .header(CONTENT_LENGTH, content_len)
                        .body(reqwest::Body::wrap_stream(body_stream)),
                )
                .send()
                .await;

            let _ = reader_handle.await;

            let resp = match resp_res {
                Ok(r) => r,
                Err(e) => {
                    if attempt + 1 < MAX_ATTEMPTS {
                        tokio::time::sleep(retry_delay(attempt, None)).await;
                        continue;
                    }
                    return Err(format!("PUT {url} failed: {e}"));
                }
            };

            let status = resp.status();
            if is_retryable_status(status) && attempt + 1 < MAX_ATTEMPTS {
                let delay = retry_delay(attempt, retry_after_str(&resp));
                tokio::time::sleep(delay).await;
                continue;
            }
            if !status.is_success() {
                return Err(format!("PUT {url} returned HTTP {status}"));
            }
            let etag = resp
                .headers()
                .get(ETAG)
                .and_then(|v| v.to_str().ok())
                .map(|s| s.trim_matches('"').to_string());
            return Ok(etag);
        }
        Err(format!("PUT {url} exhausted retries"))
    }

    pub async fn delete_remote(&self, rel_path: &str) -> Result<(), String> {
        let url = self.build_url(rel_path, false);
        const MAX_ATTEMPTS: u32 = 4;
        for attempt in 0..MAX_ATTEMPTS {
            let resp = match self.apply_auth(self.http.delete(&url)).send().await {
                Ok(r) => r,
                Err(e) => {
                    if attempt + 1 < MAX_ATTEMPTS {
                        tokio::time::sleep(retry_delay(attempt, None)).await;
                        continue;
                    }
                    return Err(format!("DELETE {url} failed: {e}"));
                }
            };
            let status = resp.status();
            if status.is_success() || status == StatusCode::NOT_FOUND {
                return Ok(());
            }
            if is_retryable_status(status) && attempt + 1 < MAX_ATTEMPTS {
                let delay = retry_delay(attempt, retry_after_str(&resp));
                tokio::time::sleep(delay).await;
                continue;
            }
            return Err(format!("DELETE {url} returned HTTP {status}"));
        }
        Err(format!("DELETE {url} exhausted retries"))
    }
}

const PROPFIND_BODY: &str = r#"<?xml version="1.0" encoding="utf-8"?>
<d:propfind xmlns:d="DAV:">
  <d:prop>
    <d:getcontentlength/>
    <d:getlastmodified/>
    <d:getetag/>
    <d:resourcetype/>
  </d:prop>
</d:propfind>"#;

fn encode_segment(seg: &str) -> String {
    utf8_percent_encode(seg, SEGMENT_ENCODE_SET).to_string()
}

fn normalize_rel_path(raw: &str) -> String {
    raw.split('/')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .collect::<Vec<_>>()
        .join("/")
}

#[derive(Default)]
struct RawPropstat {
    ok: bool,
    is_dir: bool,
    size: i64,
    mtime_ms: i64,
    etag: Option<String>,
}

/// Parse a WebDAV `PROPFIND` XML multistatus response into `NextcloudEntry` values.
pub fn parse_propfind_xml(xml: &str, dav_prefix: &str) -> Result<Vec<NextcloudEntry>, String> {
    let mut reader = Reader::from_str(xml);
    reader.config_mut().trim_text(true);

    let mut entries = Vec::new();
    let mut in_response = false;
    let mut in_propstat = false;
    let mut in_resourcetype = false;
    let mut current_tag = String::new();

    let mut href: Option<String> = None;
    let mut propstats: Vec<RawPropstat> = Vec::new();
    let mut cur_ps = RawPropstat::default();

    loop {
        match reader.read_event() {
            Ok(Event::Start(e)) => {
                let name = String::from_utf8_lossy(e.local_name().as_ref()).to_ascii_lowercase();
                match name.as_str() {
                    "response" => {
                        in_response = true;
                        href = None;
                        propstats.clear();
                    }
                    "propstat" if in_response => {
                        in_propstat = true;
                        cur_ps = RawPropstat::default();
                    }
                    "resourcetype" if in_propstat => {
                        in_resourcetype = true;
                    }
                    "collection" if in_resourcetype => {
                        cur_ps.is_dir = true;
                    }
                    _ => {}
                }
                current_tag = name;
            }
            Ok(Event::Empty(e)) => {
                let name = String::from_utf8_lossy(e.local_name().as_ref()).to_ascii_lowercase();
                if name == "collection" && in_resourcetype {
                    cur_ps.is_dir = true;
                }
            }
            Ok(Event::Text(e)) => {
                if !in_response {
                    continue;
                }
                let text = e
                    .decode()
                    .map_err(|err| format!("XML decode error: {err}"))?
                    .into_owned();
                if current_tag == "href" && !in_propstat {
                    href = Some(text);
                } else if in_propstat {
                    match current_tag.as_str() {
                        "status" => {
                            cur_ps.ok = text.contains(" 200 ");
                        }
                        "getcontentlength" => {
                            if let Ok(sz) = text.trim().parse::<i64>() {
                                cur_ps.size = sz;
                            }
                        }
                        "getlastmodified" => {
                            if let Some(ms) = parse_rfc2822_to_epoch_ms(&text) {
                                cur_ps.mtime_ms = ms;
                            }
                        }
                        "getetag" => {
                            let clean = text.trim().trim_matches('"').to_string();
                            if !clean.is_empty() {
                                cur_ps.etag = Some(clean);
                            }
                        }
                        _ => {}
                    }
                }
            }
            Ok(Event::End(e)) => {
                let name = String::from_utf8_lossy(e.local_name().as_ref()).to_ascii_lowercase();
                match name.as_str() {
                    "resourcetype" => in_resourcetype = false,
                    "propstat" if in_propstat => {
                        in_propstat = false;
                        propstats.push(std::mem::take(&mut cur_ps));
                    }
                    "response" if in_response => {
                        in_response = false;
                        if let Some(raw_href) = href.take() {
                            let chosen = propstats
                                .iter()
                                .find(|p| p.ok)
                                .or_else(|| propstats.first());
                            if let Some(ps) = chosen
                                && let Some(rel) = href_to_rel_path(&raw_href, dav_prefix)
                            {
                                entries.push(NextcloudEntry {
                                    rel_path: rel,
                                    is_dir: ps.is_dir,
                                    size: ps.size,
                                    mtime_ms: ps.mtime_ms,
                                    etag: ps.etag.clone(),
                                });
                            }
                        }
                    }
                    _ => {}
                }
                current_tag.clear();
            }
            Ok(Event::Eof) => break,
            Err(e) => return Err(format!("PROPFIND XML parse error: {e}")),
            _ => {}
        }
    }

    Ok(entries)
}

#[derive(Debug, Clone, Deserialize)]
pub struct NextcloudLoginPoll {
    pub token: String,
    pub endpoint: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct NextcloudLoginInit {
    pub login: String,
    pub poll: NextcloudLoginPoll,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NextcloudLoginResult {
    pub server: String,
    pub login_name: String,
    pub app_password: String,
}

pub async fn start_login_flow_v2(base_url: &str) -> Result<NextcloudLoginInit, String> {
    let clean_base = base_url.trim().trim_end_matches('/');
    if clean_base.is_empty() {
        return Err("Nextcloud URL cannot be empty".into());
    }
    let http = crate::build_http_client()?;
    let url = format!("{clean_base}/index.php/login/v2");
    let resp = http
        .post(&url)
        .header(USER_AGENT, "SyncBear/0.1")
        .send()
        .await
        .map_err(|e| format!("Login Flow v2 init failed ({url}): {e}"))?;
    if !resp.status().is_success() {
        return Err(format!(
            "Login Flow v2 init returned HTTP {} from {url}",
            resp.status()
        ));
    }
    resp.json::<NextcloudLoginInit>()
        .await
        .map_err(|e| format!("Invalid Nextcloud Login Flow v2 response: {e}"))
}

pub async fn poll_login_flow_v2(
    base_url: &str,
    init: &NextcloudLoginInit,
    timeout: Duration,
) -> Result<NextcloudLoginResult, String> {
    let http = crate::build_http_client()?;
    let deadline = tokio::time::Instant::now() + timeout;
    let body = url::form_urlencoded::Serializer::new(String::new())
        .append_pair("token", &init.poll.token)
        .finish();

    loop {
        if tokio::time::Instant::now() >= deadline {
            return Err("Timed out waiting for Nextcloud browser sign-in".into());
        }
        let resp = http
            .post(&init.poll.endpoint)
            .header(USER_AGENT, "SyncBear/0.1")
            .header(CONTENT_TYPE, "application/x-www-form-urlencoded")
            .body(body.clone())
            .send()
            .await
            .map_err(|e| format!("Login Flow v2 poll failed: {e}"))?;

        if resp.status().is_success() {
            let res: NextcloudLoginResult = resp
                .json()
                .await
                .map_err(|e| format!("Invalid Nextcloud login result JSON: {e}"))?;
            let _ = set_nextcloud_password(&res.server, &res.login_name, &res.app_password);
            if res.server.trim_end_matches('/') != base_url.trim().trim_end_matches('/') {
                let _ = set_nextcloud_password(base_url, &res.login_name, &res.app_password);
            }
            return Ok(res);
        }
        if resp.status() != StatusCode::NOT_FOUND {
            return Err(format!(
                "Login Flow v2 poll returned HTTP {}",
                resp.status()
            ));
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
}

pub async fn login_flow_v2_interactive(
    base_url: &str,
    timeout: Duration,
) -> Result<NextcloudLoginResult, String> {
    let init = start_login_flow_v2(base_url).await?;
    webbrowser::open(&init.login)
        .map_err(|e| format!("Could not open browser for {}: {e}", init.login))?;
    poll_login_flow_v2(base_url, &init, timeout).await
}

fn href_to_rel_path(raw_href: &str, dav_prefix: &str) -> Option<String> {
    let path_only = if raw_href.starts_with("http://") || raw_href.starts_with("https://") {
        Url::parse(raw_href).ok()?.path().to_string()
    } else {
        raw_href.to_string()
    };
    let decoded_href = percent_decode_str(&path_only).decode_utf8_lossy();
    let trimmed_href = decoded_href.trim_end_matches('/');
    let trimmed_prefix = dav_prefix.trim_end_matches('/');

    if trimmed_href == trimmed_prefix {
        return Some(String::new());
    }
    let rest = if trimmed_prefix.is_empty() {
        trimmed_href.trim_start_matches('/')
    } else {
        let boundary = format!("{trimmed_prefix}/");
        trimmed_href.strip_prefix(&boundary)?
    };
    let rel = rest.trim_start_matches('/').to_string();
    if rel.split('/').any(|seg| seg == "..") || rel.contains('\\') {
        return None;
    }
    Some(rel)
}

/// Where the tree walk reads one folder from.
#[async_trait]
trait FolderSource {
    /// The etag of the folder, and its children without the folder itself.
    async fn fetch_dir(
        &self,
        rel_dir: &str,
    ) -> Result<(Option<String>, Vec<NextcloudEntry>), String>;
}

#[async_trait]
impl FolderSource for NextcloudClient {
    async fn fetch_dir(
        &self,
        rel_dir: &str,
    ) -> Result<(Option<String>, Vec<NextcloudEntry>), String> {
        let dav_prefix = self.dav_root_path();
        let mut entries = self.propfind_dir(rel_dir, &dav_prefix).await?;
        let own_etag = entries
            .iter()
            .find(|e| e.rel_path == rel_dir)
            .and_then(|e| e.etag.clone());
        entries.retain(|e| !e.rel_path.is_empty() && e.rel_path != rel_dir);
        Ok((own_etag, entries))
    }
}

fn cached_child(entry: &NextcloudEntry) -> CachedChild {
    CachedChild {
        rel_path: entry.rel_path.clone(),
        is_dir: entry.is_dir,
        size: entry.size,
        mtime_ms: entry.mtime_ms,
        etag: entry.etag.clone(),
    }
}

/// Walk the tree from the root. A folder is read only when its etag differs
/// from the saved one; the other folders come from the saved listings.
async fn walk_listing<S: FolderSource + Sync>(
    source: &S,
    ignores: &[String],
    scan: Option<&ScanCounter>,
    cache_key: &str,
    cache: Option<&ListingCache>,
) -> Result<Vec<NextcloudEntry>, String> {
    let mut results = Vec::new();
    let mut queue: VecDeque<(String, bool)> = VecDeque::new();
    // The root is always read, so the top level is never taken from the cache.
    queue.push_back((String::new(), false));
    // Read several folders at the same time. One request at a time made a full
    // tree of 155,000 folders take hours, and the scan held every entry of the
    // tree in memory until the last folder was read.
    const MAX_PARALLEL_DIRS: usize = 8;

    while !queue.is_empty() {
        let mut wave: Vec<(String, bool)> = Vec::with_capacity(MAX_PARALLEL_DIRS);
        while wave.len() < MAX_PARALLEL_DIRS {
            let Some(next) = queue.pop_front() else {
                break;
            };
            wave.push(next);
        }

        let fetched = futures_util::future::join_all(wave.into_iter().map(|(dir_rel, reuse)| async move {
            let saved_children = if reuse {
                cache
                    .and_then(|cache| cache.folder(cache_key, &dir_rel))
                    .map(|saved| saved.children)
            } else {
                None
            };
            let children = match saved_children {
                Some(children) => children,
                None => {
                    let (etag, entries) = source.fetch_dir(&dir_rel).await?;
                    let children: Vec<CachedChild> = entries.iter().map(cached_child).collect();
                    if let (Some(cache), Some(etag)) = (cache, &etag)
                        && let Err(e) = cache.store(cache_key, &dir_rel, etag, &children)
                    {
                        tracing::debug!("listing cache save failed: {e}");
                    }
                    children
                }
            };
            Ok::<_, String>((dir_rel, children))
        }))
        .await;

        for item in fetched {
            let (dir_rel, children) = item?;
            for child in children {
                if child.rel_path.is_empty() || child.rel_path == dir_rel {
                    continue;
                }
                if matches_ignore(&child.rel_path, ignores) {
                    continue;
                }
                if child.is_dir {
                    let unchanged = match (cache, &child.etag) {
                        (Some(cache), Some(etag)) => cache
                            .folder(cache_key, &child.rel_path)
                            .is_some_and(|saved| &saved.etag == etag),
                        _ => false,
                    };
                    queue.push_back((child.rel_path, unchanged));
                } else {
                    if let Some(counter) = scan {
                        counter.add_file(child.size);
                    }
                    results.push(NextcloudEntry {
                        rel_path: child.rel_path,
                        is_dir: false,
                        size: child.size,
                        mtime_ms: child.mtime_ms,
                        etag: child.etag,
                    });
                }
            }
        }
    }
    Ok(results)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_build_url_encodes_spaces_and_subpaths() {
        let client = NextcloudClient::with_password(
            "https://cloud.example.com/",
            "/Sync Bear/",
            "aureus",
            "secret".into(),
        )
        .unwrap();
        assert_eq!(
            client.build_url("folder one/notes final.txt", false),
            "https://cloud.example.com/remote.php/dav/files/aureus/Sync%20Bear/folder%20one/notes%20final.txt"
        );
        assert_eq!(
            client.build_url("", true),
            "https://cloud.example.com/remote.php/dav/files/aureus/Sync%20Bear/"
        );
    }

    #[test]
    fn test_parse_propfind_xml_mixed_namespaces() {
        let xml = r#"<?xml version="1.0"?>
        <d:multistatus xmlns:d="DAV:">
          <d:response>
            <d:href>/remote.php/dav/files/aureus/SyncBear/</d:href>
            <d:propstat>
              <d:prop>
                <d:resourcetype><d:collection/></d:resourcetype>
              </d:prop>
              <d:status>HTTP/1.1 200 OK</d:status>
            </d:propstat>
          </d:response>
          <d:response>
            <d:href>/remote.php/dav/files/aureus/SyncBear/My%20Docs/</d:href>
            <d:propstat>
              <d:prop>
                <d:resourcetype><d:collection/></d:resourcetype>
                <d:getlastmodified>Tue, 14 Nov 2023 22:13:20 GMT</d:getlastmodified>
              </d:prop>
              <d:status>HTTP/1.1 200 OK</d:status>
            </d:propstat>
          </d:response>
          <d:response>
            <d:href>/remote.php/dav/files/aureus/SyncBear/hello%20world.txt</d:href>
            <d:propstat>
              <d:prop>
                <d:getcontentlength>42</d:getcontentlength>
                <d:getlastmodified>Tue, 14 Nov 2023 22:13:20 GMT</d:getlastmodified>
                <d:getetag>"abc123"</d:getetag>
                <d:resourcetype/>
              </d:prop>
              <d:status>HTTP/1.1 200 OK</d:status>
            </d:propstat>
          </d:response>
        </d:multistatus>"#;

        let parsed = parse_propfind_xml(xml, "/remote.php/dav/files/aureus/SyncBear").unwrap();
        assert_eq!(parsed.len(), 3);
        assert_eq!(parsed[0].rel_path, "");
        assert!(parsed[0].is_dir);

        assert_eq!(parsed[1].rel_path, "My Docs");
        assert!(parsed[1].is_dir);

        assert_eq!(parsed[2].rel_path, "hello world.txt");
        assert!(!parsed[2].is_dir);
        assert_eq!(parsed[2].size, 42);
        assert_eq!(parsed[2].mtime_ms, 1_700_000_000_000);
        assert_eq!(parsed[2].etag.as_deref(), Some("abc123"));
    }

    #[test]
    fn test_parse_login_flow_v2_json() {
        let init_json = r#"{
            "poll": {
                "token": "tok123",
                "endpoint": "https://cloud.example.com/login/v2/poll"
            },
            "login": "https://cloud.example.com/login/v2/flow/abc"
        }"#;
        let init: NextcloudLoginInit = serde_json::from_str(init_json).unwrap();
        assert_eq!(init.poll.token, "tok123");
        assert_eq!(init.login, "https://cloud.example.com/login/v2/flow/abc");

        let res_json = r#"{
            "server": "https://cloud.example.com",
            "loginName": "aureus",
            "appPassword": "generated-app-password"
        }"#;
        let res: NextcloudLoginResult = serde_json::from_str(res_json).unwrap();
        assert_eq!(res.login_name, "aureus");
        assert_eq!(res.app_password, "generated-app-password");
    }

    #[test]
    fn test_webdav_client_url_and_href_mapping() {
        let client = NextcloudClient::webdav_with_password(
            "https://dav.example.com/shares/",
            "/TeamDocs/",
            "",
            String::new(),
        )
        .unwrap();
        assert_eq!(client.dav_root_path(), "/shares/TeamDocs");
        assert_eq!(
            client.build_url("2026/Budget Final.xlsx", false),
            "https://dav.example.com/shares/TeamDocs/2026/Budget%20Final.xlsx"
        );
        assert_eq!(
            client.build_url("", true),
            "https://dav.example.com/shares/TeamDocs/"
        );

        let xml = r#"<?xml version="1.0"?>
        <d:multistatus xmlns:d="DAV:">
          <d:response>
            <d:href>/shares/TeamDocs/</d:href>
            <d:propstat><d:prop><d:resourcetype><d:collection/></d:resourcetype></d:prop></d:propstat>
          </d:response>
          <d:response>
            <d:href>/shares/TeamDocs/Budget%20Final.xlsx</d:href>
            <d:propstat>
              <d:prop>
                <d:getcontentlength>1024</d:getcontentlength>
                <d:getlastmodified>Tue, 14 Nov 2023 22:13:20 GMT</d:getlastmodified>
                <d:getetag>"wd-etag"</d:getetag>
                <d:resourcetype/>
              </d:prop>
            </d:propstat>
          </d:response>
        </d:multistatus>"#;

        let entries = parse_propfind_xml(xml, &client.dav_root_path()).unwrap();
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[1].rel_path, "Budget Final.xlsx");
        assert_eq!(entries[1].size, 1024);
        assert_eq!(entries[1].etag.as_deref(), Some("wd-etag"));

        // Sibling prefix and traversal paths must be rejected cleanly.
        assert_eq!(href_to_rel_path("/shares/TeamDocs2/foo.txt", "/shares/TeamDocs"), None);
        assert_eq!(href_to_rel_path("/shares/TeamDocs/../secret.txt", "/shares/TeamDocs"), None);
        assert_eq!(
            href_to_rel_path("/shares/TeamDocs/sub/file.txt", "/shares/TeamDocs").as_deref(),
            Some("sub/file.txt")
        );
    }
}

#[cfg(test)]
mod listing_walk_tests {
    use super::*;
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::{Duration, Instant};

    /// A tree that counts requests and adds a delay to each one.
    struct FakeTree {
        folders: HashMap<String, (String, Vec<NextcloudEntry>)>,
        requests: AtomicUsize,
        delay_ms: u64,
        version: AtomicUsize,
    }

    fn join(parent: &str, name: &str) -> String {
        if parent.is_empty() {
            name.to_string()
        } else {
            format!("{parent}/{name}")
        }
    }

    fn split(rel: &str) -> (String, String) {
        match rel.rsplit_once('/') {
            Some((parent, name)) => (parent.to_string(), name.to_string()),
            None => (String::new(), rel.to_string()),
        }
    }

    impl FakeTree {
        fn new(delay_ms: u64) -> Self {
            let mut folders = HashMap::new();
            folders.insert(String::new(), ("etag-root".to_string(), Vec::new()));
            Self {
                folders,
                requests: AtomicUsize::new(0),
                delay_ms,
                version: AtomicUsize::new(0),
            }
        }

        fn children(&mut self, dir: &str) -> &mut Vec<NextcloudEntry> {
            &mut self
                .folders
                .entry(dir.to_string())
                .or_insert_with(|| (format!("etag-{dir}"), Vec::new()))
                .1
        }

        fn add_dir(&mut self, parent: &str, name: &str) {
            let rel = join(parent, name);
            let etag = format!("etag-{rel}");
            self.folders.insert(rel.clone(), (etag.clone(), Vec::new()));
            self.children(parent).push(NextcloudEntry {
                rel_path: rel,
                is_dir: true,
                size: 0,
                mtime_ms: 0,
                etag: Some(etag),
            });
        }

        fn add_file(&mut self, dir: &str, name: &str, size: i64) {
            let rel = join(dir, name);
            self.children(dir).push(NextcloudEntry {
                rel_path: rel.clone(),
                is_dir: false,
                size,
                mtime_ms: 1_700_000_000_000,
                etag: Some(format!("etag-{rel}")),
            });
        }

        /// Mark a folder and each folder above it as changed, as Nextcloud does.
        fn touch(&mut self, dir: &str) {
            let mut cur = dir.to_string();
            loop {
                let version = self.version.fetch_add(1, Ordering::SeqCst);
                let etag = format!("etag-{cur}-v{version}");
                if let Some(row) = self.folders.get_mut(&cur) {
                    row.0 = etag.clone();
                }
                let (parent, _) = split(&cur);
                if let Some(row) = self.folders.get_mut(&parent) {
                    for entry in row.1.iter_mut() {
                        if entry.rel_path == cur {
                            entry.etag = Some(etag.clone());
                        }
                    }
                }
                if parent.is_empty() {
                    break;
                }
                cur = parent;
            }
        }

        fn requests(&self) -> usize {
            self.requests.load(Ordering::SeqCst)
        }
    }

    #[async_trait]
    impl FolderSource for FakeTree {
        async fn fetch_dir(
            &self,
            rel_dir: &str,
        ) -> Result<(Option<String>, Vec<NextcloudEntry>), String> {
            self.requests.fetch_add(1, Ordering::SeqCst);
            if self.delay_ms > 0 {
                tokio::time::sleep(Duration::from_millis(self.delay_ms)).await;
            }
            self.folders
                .get(rel_dir)
                .map(|(etag, children)| (Some(etag.clone()), children.clone()))
                .ok_or_else(|| format!("no folder {rel_dir:?}"))
        }
    }

    fn temp_db(name: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "syncbear-walk-{name}-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir.join("state.db")
    }

    #[tokio::test]
    async fn second_scan_reads_only_changed_folders() {
        const FOLDERS: usize = 300;
        // 2 ms for each request stands for one trip to the server.
        let mut tree = FakeTree::new(2);
        for i in 0..FOLDERS {
            let name = format!("d{i}");
            tree.add_dir("", &name);
            tree.add_file(&name, "a.txt", 10);
            tree.add_file(&name, "b.txt", 20);
        }
        let db = temp_db("second");
        let key = "endpoint";

        let cache = ListingCache::open(&db, 1_000).unwrap();
        let start = Instant::now();
        let first = walk_listing(&tree, &[], None, key, Some(&cache)).await.unwrap();
        let first_time = start.elapsed();
        let first_requests = tree.requests();
        drop(cache);

        // A new run, with a new cache handle on the same database.
        let cache = ListingCache::open(&db, 1_020).unwrap();
        let start = Instant::now();
        let second = walk_listing(&tree, &[], None, key, Some(&cache)).await.unwrap();
        let second_time = start.elapsed();
        let second_requests = tree.requests() - first_requests;

        println!(
            "first scan: {first_requests} requests in {first_time:?}; \
             second scan: {second_requests} requests in {second_time:?}"
        );
        assert_eq!(first.len(), FOLDERS * 2);
        assert_eq!(second, first);
        assert_eq!(first_requests, FOLDERS + 1);
        assert_eq!(second_requests, 1, "only the root must be read");

        // One folder changes: it and the root must be read again.
        tree.touch("d7");
        tree.add_file("d7", "c.txt", 30);
        let start = Instant::now();
        let third = walk_listing(&tree, &[], None, key, Some(&cache)).await.unwrap();
        let third_requests = tree.requests() - first_requests - second_requests;
        println!(
            "scan with one changed folder: {third_requests} requests in {:?}",
            start.elapsed()
        );
        assert_eq!(third_requests, 2);
        assert_eq!(third.len(), FOLDERS * 2 + 1);

        // Without a cache the same tree gives the same result.
        let plain = walk_listing(&tree, &[], None, "", None).await.unwrap();
        assert_eq!(plain, third);
    }

    #[test]
    fn a_folder_without_an_etag_is_read_again() {
        let mut tree = FakeTree::new(0);
        tree.add_dir("", "d0");
        // No etag on the child folder entry: the cache cannot prove it is the same.
        if let Some((_, children)) = tree.folders.get_mut("") {
            children[0].etag = None;
        }
        let db = temp_db("no-etag");
        let cache = ListingCache::open(&db, 1_000).unwrap();
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            walk_listing(&tree, &[], None, "ep", Some(&cache)).await.unwrap();
            let before = tree.requests();
            walk_listing(&tree, &[], None, "ep", Some(&cache)).await.unwrap();
            // Root and the folder without an etag.
            assert_eq!(tree.requests() - before, 2);
        });
    }

    #[test]
    fn retry_helpers_classify_transient_statuses_and_cap_backoff() {
        assert!(is_retryable_status(StatusCode::LOCKED));
        assert!(is_retryable_status(StatusCode::TOO_MANY_REQUESTS));
        assert!(is_retryable_status(StatusCode::INTERNAL_SERVER_ERROR));
        assert!(is_retryable_status(StatusCode::BAD_GATEWAY));
        assert!(is_retryable_status(StatusCode::SERVICE_UNAVAILABLE));
        assert!(is_retryable_status(StatusCode::GATEWAY_TIMEOUT));
        assert!(!is_retryable_status(StatusCode::NOT_FOUND));
        assert!(!is_retryable_status(StatusCode::UNAUTHORIZED));
        assert!(!is_retryable_status(StatusCode::FORBIDDEN));

        assert_eq!(retry_delay(0, None), Duration::from_millis(250));
        assert_eq!(retry_delay(1, None), Duration::from_millis(500));
        assert_eq!(retry_delay(2, None), Duration::from_millis(1000));
        assert_eq!(retry_delay(10, None), Duration::from_secs(10));
        assert_eq!(retry_delay(0, Some("3")), Duration::from_secs(3));
        assert_eq!(retry_delay(0, Some("99")), Duration::from_secs(10));
        assert_eq!(retry_delay(1, Some("invalid")), Duration::from_millis(500));
    }
}
