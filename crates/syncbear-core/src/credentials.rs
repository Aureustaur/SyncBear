use keyring::Entry;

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
    if let Ok(env_pw) = std::env::var("SYNCBEAR_NC_PASSWORD") {
        if !env_pw.is_empty() {
            return Ok(env_pw);
        }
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
    if let Ok(tok) = std::env::var("SYNCBEAR_GDRIVE_TOKEN") {
        if !tok.is_empty() {
            return Ok(tok);
        }
    }
    let key = gdrive_account_key(account_label);
    let entry = Entry::new(SERVICE_NAME, &key).map_err(|e| format!("keyring init error: {e}"))?;
    entry.get_password().map_err(|e| {
        format!(
            "No Google Drive token found in Secret Service ({key}) or SYNCBEAR_GDRIVE_TOKEN env var: {e}"
        )
    })
}

pub fn get_dropbox_token(account_label: Option<&str>) -> Option<String> {
    if let Ok(tok) = std::env::var("SYNCBEAR_DROPBOX_TOKEN") {
        if !tok.is_empty() {
            return Some(tok);
        }
    }
    let key = dropbox_account_key(account_label);
    Entry::new(SERVICE_NAME, &key)
        .ok()
        .and_then(|e| e.get_password().ok())
        .filter(|s| !s.is_empty())
}
