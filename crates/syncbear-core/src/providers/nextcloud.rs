use crate::credentials::{
    get_nextcloud_password, get_webdav_password, set_nextcloud_password,
};
use crate::providers::DirChild;
use crate::timeparse::parse_rfc2822_to_epoch_ms;
use crate::{matches_ignore, temp_path_for, BufferPool, ScanCounter};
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
        let mut results = Vec::new();
        let mut queue = VecDeque::new();
        queue.push_back(String::new());

        let dav_prefix = self.dav_root_path();

        while let Some(dir_rel) = queue.pop_front() {
            let entries = self.propfind_dir(&dir_rel, &dav_prefix).await?;
            for entry in entries {
                if entry.rel_path.is_empty() || entry.rel_path == dir_rel {
                    continue;
                }
                if matches_ignore(&entry.rel_path, ignores) {
                    continue;
                }
                if entry.is_dir {
                    queue.push_back(entry.rel_path);
                } else {
                    if let Some(counter) = scan {
                        counter.add_file(entry.size);
                    }
                    results.push(entry);
                }
            }
        }
        Ok(results)
    }

    async fn propfind_dir(
        &self,
        dir_rel: &str,
        dav_prefix: &str,
    ) -> Result<Vec<NextcloudEntry>, String> {
        let method = Method::from_bytes(b"PROPFIND").map_err(|e| e.to_string())?;
        let url = self.build_url(dir_rel, true);
        let resp = self
            .apply_auth(
                self.http
                    .request(method, &url)
                    .header("Depth", "1")
                    .header(CONTENT_TYPE, "application/xml; charset=utf-8")
                    .body(PROPFIND_BODY),
            )
            .send()
            .await
            .map_err(|e| format!("PROPFIND {url} failed: {e}"))?;

        let status = resp.status();
        if status == StatusCode::NOT_FOUND && dir_rel.is_empty() {
            return Ok(Vec::new());
        }
        if status != StatusCode::MULTI_STATUS && !status.is_success() {
            return Err(format!("PROPFIND {url} returned HTTP {status}"));
        }

        let xml = resp
            .text()
            .await
            .map_err(|e| format!("failed reading PROPFIND body: {e}"))?;
        parse_propfind_xml(&xml, dav_prefix)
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
        let resp = self
            .apply_auth(self.http.request(method, url))
            .send()
            .await
            .map_err(|e| format!("MKCOL {url} failed: {e}"))?;

        let status = resp.status();
        // 201 Created, 405 Method Not Allowed (already exists), 301/302 redirect.
        if status.is_success()
            || status == StatusCode::METHOD_NOT_ALLOWED
            || status.is_redirection()
        {
            Ok(())
        } else {
            Err(format!("MKCOL {url} returned HTTP {status}"))
        }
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
        let resp = self
            .apply_auth(self.http.get(&url))
            .send()
            .await
            .map_err(|e| format!("GET {url} failed: {e}"))?;

        if !resp.status().is_success() {
            return Err(format!("GET {url} returned HTTP {}", resp.status()));
        }

        let tmp_path = temp_path_for(local_dst);
        let mut writer = tokio::fs::File::create(&tmp_path)
            .await
            .map_err(|e| format!("create {}: {e}", tmp_path.display()))?;

        let mut total: u64 = 0;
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
                    return Err(format!("stream read {url}: {e}"));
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

        Ok(total)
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
        let src_path = local_src.to_path_buf();
        let chunk_size = pool.chunk_size().max(4096);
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

        let url = self.build_url(rel_path, false);
        let resp = self
            .apply_auth(
                self.http
                    .put(&url)
                    .header(CONTENT_LENGTH, content_len)
                    .body(reqwest::Body::wrap_stream(body_stream)),
            )
            .send()
            .await
            .map_err(|e| format!("PUT {url} failed: {e}"))?;

        let _ = reader_handle.await;

        if !resp.status().is_success() {
            return Err(format!("PUT {url} returned HTTP {}", resp.status()));
        }
        let etag = resp
            .headers()
            .get(ETAG)
            .and_then(|v| v.to_str().ok())
            .map(|s| s.trim_matches('"').to_string());
        Ok(etag)
    }

    pub async fn delete_remote(&self, rel_path: &str) -> Result<(), String> {
        let url = self.build_url(rel_path, false);
        let resp = self
            .apply_auth(self.http.delete(&url))
            .send()
            .await
            .map_err(|e| format!("DELETE {url} failed: {e}"))?;
        let status = resp.status();
        if status.is_success() || status == StatusCode::NOT_FOUND {
            Ok(())
        } else {
            Err(format!("DELETE {url} returned HTTP {status}"))
        }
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
