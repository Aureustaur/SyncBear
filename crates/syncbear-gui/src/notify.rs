#[cfg(target_os = "linux")]
pub fn notify_async(summary: impl Into<String>, body: impl Into<String>, urgent: bool) {
    let summary = summary.into();
    let body = body.into();
    tokio::spawn(async move {
        let _ = send_xdg_notification(&summary, &body, urgent).await;
    });
}

#[cfg(target_os = "linux")]
async fn send_xdg_notification(
    summary: &str,
    body: &str,
    urgent: bool,
) -> Result<(), zbus::Error> {
    use std::collections::HashMap;
    use zbus::zvariant::Value;

    let conn = zbus::Connection::session().await?;
    let mut hints: HashMap<&str, Value<'_>> = HashMap::new();
    hints.insert("urgency", Value::U8(if urgent { 2 } else { 1 }));
    let actions: Vec<&str> = Vec::new();
    let _: u32 = conn
        .call_method(
            Some("org.freedesktop.Notifications"),
            "/org/freedesktop/Notifications",
            Some("org.freedesktop.Notifications"),
            "Notify",
            &(
                "SyncBear",
                0u32,
                "syncbear",
                summary,
                body,
                actions,
                hints,
                6000i32,
            ),
        )
        .await?
        .body()
        .deserialize()?;
    Ok(())
}

#[cfg(target_os = "macos")]
pub fn notify_async(summary: impl Into<String>, body: impl Into<String>, _urgent: bool) {
    let escape = |s: String| s.replace('\\', "\\\\").replace('"', "\\\"");
    let summary = escape(summary.into());
    let body = escape(body.into());
    tokio::spawn(async move {
        let script = format!("display notification \"{body}\" with title \"{summary}\"");
        let _ = std::process::Command::new("osascript")
            .args(["-e", &script])
            .status();
    });
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
pub fn notify_async(_summary: impl Into<String>, _body: impl Into<String>, _urgent: bool) {}
