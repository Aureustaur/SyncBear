//! Accounts shown on the Settings page.
//!
//! An account is one remote sign-in that one or more sync pairs use. The name
//! of the account comes from the pair endpoints, and the secret stays in the
//! system keyring, so nothing here reads or writes a secret value.

use syncbear_core::{credentials, AppConfig, Endpoint};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum AccountKind {
    Nextcloud,
    WebDav,
    GoogleDrive,
    Dropbox,
}

impl AccountKind {
    pub fn name(self) -> &'static str {
        match self {
            Self::Nextcloud => "Nextcloud",
            Self::WebDav => "WebDAV",
            Self::GoogleDrive => "Google Drive",
            Self::Dropbox => "Dropbox",
        }
    }

    /// What kind of secret the keyring holds for this account.
    pub fn secret_name(self) -> &'static str {
        match self {
            Self::Nextcloud => "app password",
            Self::WebDav => "password",
            Self::GoogleDrive => "OAuth token",
            Self::Dropbox => "access token",
        }
    }

    /// Browser sign-in exists for these providers only.
    pub fn browser_sign_in(self) -> bool {
        matches!(self, Self::Nextcloud | Self::GoogleDrive)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SecretState {
    /// The keyring has a secret for this account.
    Stored,
    /// No secret in the keyring and no environment override.
    Missing,
    /// The account needs no secret, for example WebDAV without a user name.
    NotNeeded,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AccountRow {
    pub kind: AccountKind,
    /// What the user sees, for example `aureus at cloud.example.com`.
    pub detail: String,
    /// How many pair endpoints use this account.
    pub pairs: usize,
    /// Nextcloud or WebDAV base URL, trimmed. Empty for other providers.
    pub base_url: String,
    /// Nextcloud or WebDAV user name. Empty for other providers.
    pub username: String,
    /// Google Drive or Dropbox account label.
    pub label: Option<String>,
    pub secret: SecretState,
}

impl AccountRow {
    fn same_account(&self, other: &Self) -> bool {
        self.kind == other.kind
            && self.base_url == other.base_url
            && self.username == other.username
            && self.label == other.label
    }
}

/// Build one row per remote account that the configured pairs use.
pub fn collect(cfg: &AppConfig) -> Vec<AccountRow> {
    let mut rows: Vec<AccountRow> = Vec::new();
    for pair in &cfg.pairs {
        for endpoint in [&pair.source, &pair.target] {
            let Some(mut row) = row_for(endpoint) else {
                continue;
            };
            if let Some(existing) = rows.iter_mut().find(|r| r.same_account(&row)) {
                existing.pairs += 1;
            } else {
                row.secret = SecretState::Missing;
                rows.push(row);
            }
        }
    }
    rows.sort_by_key(|r| (r.kind, r.detail.clone()));
    rows
}

fn row_for(endpoint: &Endpoint) -> Option<AccountRow> {
    match endpoint {
        Endpoint::Nextcloud {
            base_url, username, ..
        } => Some(AccountRow {
            kind: AccountKind::Nextcloud,
            detail: user_at(username, base_url),
            pairs: 1,
            base_url: trim_url(base_url),
            username: username.clone(),
            label: None,
            secret: SecretState::Missing,
        }),
        Endpoint::WebDav { url, username, .. } => Some(AccountRow {
            kind: AccountKind::WebDav,
            detail: user_at(username, url),
            pairs: 1,
            base_url: trim_url(url),
            username: username.clone(),
            label: None,
            secret: SecretState::Missing,
        }),
        Endpoint::GoogleDrive {
            account_label, ..
        } => Some(AccountRow {
            kind: AccountKind::GoogleDrive,
            detail: label_or_default(account_label.as_deref()),
            pairs: 1,
            base_url: String::new(),
            username: String::new(),
            label: account_label.clone(),
            secret: SecretState::Missing,
        }),
        Endpoint::Dropbox { account_label, .. } => Some(AccountRow {
            kind: AccountKind::Dropbox,
            detail: label_or_default(account_label.as_deref()),
            pairs: 1,
            base_url: String::new(),
            username: String::new(),
            label: account_label.clone(),
            secret: SecretState::Missing,
        }),
        Endpoint::Local { .. } | Endpoint::NasSmb { .. } => None,
    }
}

fn label_or_default(label: Option<&str>) -> String {
    let label = label.unwrap_or("").trim();
    if label.is_empty() {
        "default account".to_string()
    } else {
        label.to_string()
    }
}

fn user_at(username: &str, url: &str) -> String {
    let user = username.trim();
    if user.is_empty() {
        host_label(url)
    } else {
        format!("{user} at {}", host_label(url))
    }
}

fn trim_url(url: &str) -> String {
    url.trim().trim_end_matches('/').to_string()
}

fn host_label(url: &str) -> String {
    let trimmed = trim_url(url);
    let rest = trimmed.split_once("://").map_or(trimmed.as_str(), |(_, r)| r);
    rest.split('/').next().unwrap_or(rest).to_string()
}

/// A WebDAV account with no user name sends no credential, so it needs no secret.
pub fn needs_secret(row: &AccountRow) -> bool {
    !(row.kind == AccountKind::WebDav && row.username.trim().is_empty())
}

/// Ask the keyring, and the environment overrides, whether this account has a secret.
pub fn refresh_secret(row: &mut AccountRow) {
    row.secret = if !needs_secret(row) {
        SecretState::NotNeeded
    } else if secret_present(row) {
        SecretState::Stored
    } else {
        SecretState::Missing
    };
}

fn secret_present(row: &AccountRow) -> bool {
    match row.kind {
        AccountKind::Nextcloud => {
            credentials::get_nextcloud_password(&row.base_url, &row.username).is_ok()
        }
        AccountKind::WebDav => {
            credentials::get_webdav_password(&row.base_url, &row.username).is_ok()
        }
        AccountKind::GoogleDrive => {
            credentials::get_gdrive_token(row.label.as_deref()).is_ok()
        }
        AccountKind::Dropbox => {
            credentials::get_dropbox_token(row.label.as_deref()).is_some()
        }
    }
}

/// Stable key for one account, so a background check can match a row.
pub fn key(row: &AccountRow) -> String {
    format!(
        "{}|{}|{}|{}",
        row.kind.name(),
        row.base_url,
        row.username,
        row.label.clone().unwrap_or_default()
    )
}

/// Ask the keyring about every account.
///
/// This blocks on the Secret Service, so call it from a worker thread, never
/// from the code that draws a frame.
pub fn check_all(rows: Vec<AccountRow>) -> std::collections::HashMap<String, SecretState> {
    let mut out = std::collections::HashMap::new();
    for mut row in rows {
        refresh_secret(&mut row);
        out.insert(key(&row), row.secret);
    }
    out
}

/// Delete the stored secret for one account. The pairs keep their settings.
pub fn forget(row: &AccountRow) -> Result<(), String> {
    match row.kind {
        AccountKind::Nextcloud => {
            credentials::forget_nextcloud_password(&row.base_url, &row.username)
        }
        AccountKind::WebDav => {
            if row.username.trim().is_empty() {
                Ok(())
            } else {
                credentials::forget_webdav_password(&row.base_url, &row.username)
            }
        }
        AccountKind::GoogleDrive => credentials::forget_gdrive_token(row.label.as_deref()),
        AccountKind::Dropbox => credentials::forget_dropbox_token(row.label.as_deref()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use syncbear_core::{SyncDirection, SyncPair};
    use std::path::PathBuf;

    fn pair(id: &str, source: Endpoint, target: Endpoint) -> SyncPair {
        SyncPair {
            id: id.into(),
            name: id.into(),
            enabled: true,
            direction: SyncDirection::Bidirectional,
            source,
            target,
            db_path_override: None,
            ignore_patterns: Vec::new(),
            excluded_paths: Vec::new(),
            poll_interval_secs: 60,
            start_on_launch: true,
        }
    }

    fn nc(url: &str, user: &str) -> Endpoint {
        Endpoint::Nextcloud {
            base_url: url.into(),
            remote_path: "/Docs".into(),
            username: user.into(),
        }
    }

    fn local() -> Endpoint {
        Endpoint::Local {
            path: PathBuf::from("/tmp/syncbear-test"),
        }
    }

    #[test]
    fn one_row_for_an_account_shared_by_two_pairs() {
        let cfg = AppConfig {
            pairs: vec![
                pair("a", local(), nc("https://cloud.example.com/", "aureus")),
                pair("b", local(), nc("https://cloud.example.com", "aureus")),
            ],
            ..AppConfig::default()
        };
        let rows = collect(&cfg);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].pairs, 2);
        assert_eq!(rows[0].detail, "aureus at cloud.example.com");
        assert_eq!(rows[0].base_url, "https://cloud.example.com");
    }

    #[test]
    fn separate_accounts_stay_separate_and_sort() {
        let cfg = AppConfig {
            pairs: vec![
                pair(
                    "a",
                    Endpoint::Dropbox {
                        root_path: "/Docs".into(),
                        account_label: Some("work".into()),
                    },
                    local(),
                ),
                pair("b", local(), nc("https://cloud.example.com", "aureus")),
                pair(
                    "c",
                    local(),
                    Endpoint::GoogleDrive {
                        folder_id: None,
                        remote_path: "/Docs".into(),
                        account_label: None,
                    },
                ),
            ],
            ..AppConfig::default()
        };
        let rows = collect(&cfg);
        let kinds: Vec<_> = rows.iter().map(|r| r.kind).collect();
        assert_eq!(
            kinds,
            vec![
                AccountKind::Nextcloud,
                AccountKind::GoogleDrive,
                AccountKind::Dropbox
            ]
        );
        assert_eq!(rows[1].detail, "default account");
        assert_eq!(rows[2].detail, "work");
    }

    #[test]
    fn webdav_without_a_user_needs_no_secret() {
        let cfg = AppConfig {
            pairs: vec![pair(
                "a",
                Endpoint::WebDav {
                    url: "https://dav.example.com".into(),
                    remote_path: "/Docs".into(),
                    username: String::new(),
                },
                local(),
            )],
            ..AppConfig::default()
        };
        let mut rows = collect(&cfg);
        refresh_secret(&mut rows[0]);
        assert_eq!(rows[0].secret, SecretState::NotNeeded);
        assert_eq!(rows[0].detail, "dav.example.com");
        assert!(forget(&rows[0]).is_ok());
    }

    #[test]
    fn account_keys_match_the_same_account_only() {
        let cfg = AppConfig {
            pairs: vec![
                pair("a", local(), nc("https://cloud.example.com/", "aureus")),
                pair("b", local(), nc("https://cloud.example.com", "aureus")),
                pair("c", local(), nc("https://cloud.example.com", "other")),
            ],
            ..AppConfig::default()
        };
        let rows = collect(&cfg);
        assert_eq!(rows.len(), 2);
        assert_eq!(key(&rows[0]), key(&rows[0]));
        assert_ne!(key(&rows[0]), key(&rows[1]));
    }

    #[test]
    fn browser_sign_in_is_offered_only_for_oauth_providers() {
        assert!(AccountKind::Nextcloud.browser_sign_in());
        assert!(AccountKind::GoogleDrive.browser_sign_in());
        assert!(!AccountKind::WebDav.browser_sign_in());
        assert!(!AccountKind::Dropbox.browser_sign_in());
    }
}
