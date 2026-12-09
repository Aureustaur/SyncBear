use std::collections::HashMap;
use zbus::zvariant::Value;

/// Send a non-blocking XDG / KDE desktop notification via `org.freedesktop.Notifications`.
pub fn notify_async(summary: impl Into<String>, body: impl Into<String>, urgent: bool) {
    let summary = summary.into();
    let body = body.into();
    tokio::spawn(async move {
        let _ = send_xdg_notification(&summary, &body, urgent).await;
    });
}

async fn send_xdg_notification(
    summary: &str,
    body: &str,
    urgent: bool,
) -> Result<(), zbus::Error> {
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
