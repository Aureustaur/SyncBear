use keyring::{Entry, Error as KeyringError};

const SERVICE_NAME: &str = "syncbear";

fn nextcloud_account_key(base_url: &str, username: &str) -> String {
    let normalized = base_url.trim().trim_end_matches('/');
    format!("nextcloud:{username}@{normalized}")
}

fn gdrive_account_key(account_label: Option<&str>) -> String {
    let label = account_label.unwrap_or("default").trim();
    let label = if label.is_empty() { "default" } else { label };
    format!("gdrive:{label}")
}

fn dropbox_account_key(account_label: Option<&str>) -> String {
    let label = account_label.unwrap_or("default").trim();
    let label = if label.is_empty() { "default" } else { label };
    format!("dropbox:{label}")
}

fn webdav_account_key(url: &str, username: &str) -> String {
    let normalized = url.trim().trim_end_matches('/');
    format!("webdav:{username}@{normalized}")
}

pub fn set_nextcloud_password(
    base_url: &str,
    username: &str,
    password: &str,
) -> Result<(), String> {
    let key = nextcloud_account_key(base_url, username);
    let entry = Entry::new(SERVICE_NAME, &key).map_err(|e| format!("keyring init error: {e}"))?;
    entry
        .set_password(password)
        .map_err(|e| format!("keyring store failed for {key}: {e}"))
}

pub fn get_nextcloud_password(base_url: &str, username: &str) -> Result<String, String> {
    if let Ok(env_pw) = std::env::var("SYNCBEAR_NC_PASSWORD")
        && !env_pw.is_empty()
    {
        return Ok(env_pw);
    }
    let key = nextcloud_account_key(base_url, username);
    let entry = Entry::new(SERVICE_NAME, &key).map_err(|e| format!("keyring init error: {e}"))?;
    entry.get_password().map_err(|e| {
        format!(
            "No Nextcloud password found in Secret Service ({key}) or SYNCBEAR_NC_PASSWORD env var: {e}"
        )
    })
}

pub fn set_gdrive_token(account_label: Option<&str>, token: &str) -> Result<(), String> {
    let key = gdrive_account_key(account_label);
    let entry = Entry::new(SERVICE_NAME, &key).map_err(|e| format!("keyring init error: {e}"))?;
    entry
        .set_password(token)
        .map_err(|e| format!("keyring store failed for {key}: {e}"))
}

pub fn get_gdrive_token(account_label: Option<&str>) -> Result<String, String> {
    if let Ok(tok) = std::env::var("SYNCBEAR_GDRIVE_TOKEN")
        && !tok.is_empty()
    {
        return Ok(tok);
    }
    let key = gdrive_account_key(account_label);
    let entry = Entry::new(SERVICE_NAME, &key).map_err(|e| format!("keyring init error: {e}"))?;
    entry.get_password().map_err(|e| {
        format!(
            "No Google Drive token found in Secret Service ({key}) or SYNCBEAR_GDRIVE_TOKEN env var: {e}"
        )
    })
}

pub fn set_gdrive_refresh_token(
    account_label: Option<&str>,
    refresh_token: &str,
) -> Result<(), String> {
    let key = format!("{}:refresh", gdrive_account_key(account_label));
    let entry = Entry::new(SERVICE_NAME, &key).map_err(|e| format!("keyring init error: {e}"))?;
    entry
        .set_password(refresh_token)
        .map_err(|e| format!("keyring store failed for {key}: {e}"))
}

pub fn get_gdrive_refresh_token(account_label: Option<&str>) -> Option<String> {
    if let Ok(tok) = std::env::var("SYNCBEAR_GDRIVE_REFRESH_TOKEN")
        && !tok.is_empty()
    {
        return Some(tok);
    }
    let key = format!("{}:refresh", gdrive_account_key(account_label));
    Entry::new(SERVICE_NAME, &key)
        .ok()
        .and_then(|e| e.get_password().ok())
        .filter(|s| !s.is_empty())
}

pub fn set_gdrive_oauth_client(
    account_label: Option<&str>,
    client_id: &str,
    client_secret: Option<&str>,
) -> Result<(), String> {
    let id_key = format!("{}:client_id", gdrive_account_key(account_label));
    let entry = Entry::new(SERVICE_NAME, &id_key).map_err(|e| format!("keyring init error: {e}"))?;
    entry
        .set_password(client_id)
        .map_err(|e| format!("keyring store failed for {id_key}: {e}"))?;
    if let Some(secret) = client_secret.filter(|s| !s.is_empty()) {
        let sec_key = format!("{}:client_secret", gdrive_account_key(account_label));
        let sec_entry =
            Entry::new(SERVICE_NAME, &sec_key).map_err(|e| format!("keyring init error: {e}"))?;
        sec_entry
            .set_password(secret)
            .map_err(|e| format!("keyring store failed for {sec_key}: {e}"))?;
    }
    Ok(())
}

pub fn get_gdrive_oauth_client(account_label: Option<&str>) -> Option<(String, Option<String>)> {
    let env_id = std::env::var("SYNCBEAR_GDRIVE_CLIENT_ID")
        .ok()
        .filter(|s| !s.is_empty());
    let env_sec = std::env::var("SYNCBEAR_GDRIVE_CLIENT_SECRET")
        .ok()
        .filter(|s| !s.is_empty());
    if let Some(id) = env_id {
        return Some((id, env_sec));
    }
    let id_key = format!("{}:client_id", gdrive_account_key(account_label));
    let id = Entry::new(SERVICE_NAME, &id_key)
        .ok()
        .and_then(|e| e.get_password().ok())
        .filter(|s| !s.is_empty())?;
    let sec_key = format!("{}:client_secret", gdrive_account_key(account_label));
    let sec = Entry::new(SERVICE_NAME, &sec_key)
        .ok()
        .and_then(|e| e.get_password().ok())
        .filter(|s| !s.is_empty());
    Some((id, sec))
}

pub fn get_dropbox_token(account_label: Option<&str>) -> Option<String> {
    if let Ok(tok) = std::env::var("SYNCBEAR_DROPBOX_TOKEN")
        && !tok.is_empty()
    {
        return Some(tok);
    }
    let key = dropbox_account_key(account_label);
    Entry::new(SERVICE_NAME, &key)
        .ok()
        .and_then(|e| e.get_password().ok())
        .filter(|s| !s.is_empty())
}

pub fn set_dropbox_token(account_label: Option<&str>, token: &str) -> Result<(), String> {
    let key = dropbox_account_key(account_label);
    let entry = Entry::new(SERVICE_NAME, &key).map_err(|e| format!("keyring init error: {e}"))?;
    entry
        .set_password(token)
        .map_err(|e| format!("keyring store failed for {key}: {e}"))
}

pub fn set_webdav_password(url: &str, username: &str, password: &str) -> Result<(), String> {
    let key = webdav_account_key(url, username);
    let entry = Entry::new(SERVICE_NAME, &key).map_err(|e| format!("keyring init error: {e}"))?;
    entry
        .set_password(password)
        .map_err(|e| format!("keyring store failed for {key}: {e}"))
}

pub fn get_webdav_password(url: &str, username: &str) -> Result<String, String> {
    if let Ok(env_pw) = std::env::var("SYNCBEAR_WEBDAV_PASSWORD")
        && !env_pw.is_empty()
    {
        return Ok(env_pw);
    }
    if username.trim().is_empty() {
        return Ok(String::new());
    }
    let key = webdav_account_key(url, username);
    let entry = Entry::new(SERVICE_NAME, &key).map_err(|e| format!("keyring init error: {e}"))?;
    entry.get_password().map_err(|e| {
        format!(
            "No WebDAV password found in Secret Service ({key}) or SYNCBEAR_WEBDAV_PASSWORD env var: {e}"
        )
    })
}

/// Remove one stored secret. A secret that is not there is not an error, so a
/// second click on "Forget" still reports success.
fn forget_key(key: &str) -> Result<(), String> {
    let entry = Entry::new(SERVICE_NAME, key).map_err(|e| format!("keyring init error: {e}"))?;
    match entry.delete_credential() {
        Ok(()) | Err(KeyringError::NoEntry) => Ok(()),
        Err(e) => Err(format!("keyring delete failed for {key}: {e}")),
    }
}

pub fn forget_nextcloud_password(base_url: &str, username: &str) -> Result<(), String> {
    forget_key(&nextcloud_account_key(base_url, username))
}

pub fn forget_webdav_password(url: &str, username: &str) -> Result<(), String> {
    forget_key(&webdav_account_key(url, username))
}

/// Remove the Google Drive access token and the refresh token that goes with it.
pub fn forget_gdrive_token(account_label: Option<&str>) -> Result<(), String> {
    let key = gdrive_account_key(account_label);
    forget_key(&key)?;
    forget_key(&format!("{key}:refresh"))
}

pub fn forget_dropbox_token(account_label: Option<&str>) -> Result<(), String> {
    forget_key(&dropbox_account_key(account_label))
}
