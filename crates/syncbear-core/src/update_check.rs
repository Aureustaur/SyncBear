//! Optional check for a newer SyncBear release.
//!
//! The check asks the public GitHub releases page for the newest tag. It runs
//! only when the user turns it on in Settings. It sends nothing but the
//! request, and it never runs in the background loop.

use std::time::Duration;

/// Owner and name of the project on GitHub.
const REPO: &str = "Aureustaur/SyncBear";

/// Page a user opens to read about a new release.
pub const RELEASES_PAGE: &str = "https://github.com/Aureustaur/SyncBear/releases/latest";

const TIMEOUT: Duration = Duration::from_secs(15);

/// The version the release workflow baked into this build, when it did.
///
/// A build made from a plain `cargo build` has no tag, so this is `None`.
pub fn current_version() -> Option<&'static str> {
    option_env!("SYNCBEAR_VERSION")
        .map(|raw| raw.trim().trim_start_matches('v'))
        .filter(|raw| !raw.is_empty())
}

/// The answer of one check.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReleaseInfo {
    pub latest_version: String,
    pub release_url: String,
    /// `Some(true)` when this build is older than the newest release.
    /// `None` when this build carries no version to compare.
    pub newer_available: Option<bool>,
}

impl ReleaseInfo {
    /// One short line for the Settings card.
    pub fn summary(&self) -> String {
        match self.newer_available {
            Some(true) => format!("Version {} is available.", self.latest_version),
            Some(false) => "You have the newest version.".to_string(),
            None => format!("Newest release: {}.", self.latest_version),
        }
    }
}

/// Ask GitHub for the newest release. This blocks, so call it from a worker
/// thread, not from the window thread.
pub fn check_latest() -> Result<ReleaseInfo, String> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| format!("could not start the check: {e}"))?;
    runtime.block_on(check_latest_async())
}

async fn check_latest_async() -> Result<ReleaseInfo, String> {
    let client = crate::build_http_client()?;
    let url = format!("https://api.github.com/repos/{REPO}/releases/latest");
    let response = client
        .get(url)
        .header("Accept", "application/vnd.github+json")
        .header("User-Agent", "SyncBear-update-check")
        .timeout(TIMEOUT)
        .send()
        .await
        .map_err(|e| format!("could not reach GitHub: {e}"))?;
    if !response.status().is_success() {
        return Err(format!("GitHub answered {}", response.status()));
    }
    let body = response
        .text()
        .await
        .map_err(|e| format!("could not read the answer: {e}"))?;
    parse_release(&body)
}

/// Read the tag and page link from the GitHub answer.
fn parse_release(body: &str) -> Result<ReleaseInfo, String> {
    let value: serde_json::Value =
        serde_json::from_str(body).map_err(|e| format!("GitHub sent text that is not JSON: {e}"))?;
    let tag = value
        .get("tag_name")
        .and_then(|tag| tag.as_str())
        .ok_or_else(|| "the answer holds no tag_name".to_string())?;
    let latest_version = tag.trim().trim_start_matches('v').to_string();
    if latest_version.is_empty() {
        return Err("the answer holds an empty tag_name".to_string());
    }
    let release_url = value
        .get("html_url")
        .and_then(|url| url.as_str())
        .unwrap_or(RELEASES_PAGE)
        .to_string();
    let newer_available = match current_version().and_then(version_parts) {
        Some(current) => version_parts(&latest_version).map(|latest| latest > current),
        None => None,
    };
    Ok(ReleaseInfo {
        latest_version,
        release_url,
        newer_available,
    })
}

/// `1.4.2` or `v1.4.2-rc1` as three numbers, so versions compare in order.
fn version_parts(raw: &str) -> Option<[u64; 3]> {
    let core = raw.trim().trim_start_matches('v');
    let core = core.split(['-', '+']).next().unwrap_or(core);
    let mut parts = core.split('.');
    let mut out = [0u64; 3];
    for slot in out.iter_mut() {
        *slot = parts.next()?.parse().ok()?;
    }
    Some(out)
}

/// Open the release page in the user's browser.
pub fn open_release_page(url: &str) {
    let target = if url.is_empty() { RELEASES_PAGE } else { url };
    let _ = webbrowser::open(target);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn versions_compare_by_number() {
        assert!(version_parts("1.10.0") > version_parts("1.9.9"));
        assert_eq!(version_parts("v1.4.2"), Some([1, 4, 2]));
        assert_eq!(version_parts("1.4.2-rc1"), Some([1, 4, 2]));
        assert_eq!(version_parts("1.4"), None);
        assert_eq!(version_parts("nope"), None);
    }

    #[test]
    fn the_answer_yields_the_tag_and_the_page() {
        let body = r#"{"tag_name":"v9.9.9","html_url":"https://example.test/rel"}"#;
        let info = parse_release(body).expect("the answer should parse");
        assert_eq!(info.latest_version, "9.9.9");
        assert_eq!(info.release_url, "https://example.test/rel");
    }

    #[test]
    fn a_broken_answer_is_rejected() {
        assert!(parse_release("not json").is_err());
        assert!(parse_release(r#"{"html_url":"x"}"#).is_err());
        assert!(parse_release(r#"{"tag_name":""}"#).is_err());
    }

    #[test]
    fn a_build_without_a_tag_says_nothing_about_newer() {
        // Plain local builds carry no version, so no claim is made.
        if current_version().is_none() {
            let info = parse_release(r#"{"tag_name":"1.2.3"}"#).unwrap();
            assert_eq!(info.newer_available, None);
            assert_eq!(info.summary(), "Newest release: 1.2.3.");
        }
    }
}
