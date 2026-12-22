use std::collections::{HashMap, HashSet};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PairAlertKind {
    Paused,
    Conflict,
    Error,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NotificationMessage {
    pub summary: String,
    pub body: String,
}

#[derive(Debug, Default)]
pub struct AlertTracker {
    active: HashMap<String, PairAlertKind>,
}

impl AlertTracker {
    pub fn record_alert(
        &mut self,
        pair_id: &str,
        kind: PairAlertKind,
        summary: String,
        mut body: String,
    ) -> Option<NotificationMessage> {
        if self.active.get(pair_id) == Some(&kind) {
            return None;
        }
        self.active.insert(pair_id.to_string(), kind);
        let other_count = self.active.len().saturating_sub(1);
        if other_count > 0 {
            body.push_str(&format!(
                "\n(+{other_count} other {} {} attention)",
                if other_count == 1 { "pair" } else { "pairs" },
                if other_count == 1 { "needs" } else { "need" },
            ));
        }
        Some(NotificationMessage { summary, body })
    }

    pub fn retain_paused_without_notify(&mut self, pair_id: &str) {
        self.active.insert(pair_id.to_string(), PairAlertKind::Paused);
    }

    pub fn clear_pair(&mut self, pair_id: &str) {
        self.active.remove(pair_id);
    }

    pub fn sync_pairs(
        &mut self,
        enabled_pair_ids: &HashSet<String>,
        notifications_enabled: bool,
    ) {
        if !notifications_enabled {
            self.active.clear();
        } else {
            self.active.retain(|id, _| enabled_pair_ids.contains(id));
        }
    }
}

#[cfg(target_os = "linux")]
pub fn notify_async(summary: impl Into<String>, body: impl Into<String>, urgent: bool) {
    let summary = summary.into();
    let body = body.into();
    tokio::spawn(async move {
        let _ = send_xdg_notification(&summary, &body, urgent).await;
    });
}

#[cfg(any(target_os = "linux", test))]
fn escape_xdg_markup(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for ch in text.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            _ => out.push(ch),
        }
    }
    out
}

#[cfg(target_os = "linux")]
async fn send_xdg_notification(
    summary: &str,
    body: &str,
    urgent: bool,
) -> Result<(), zbus::Error> {
    use std::sync::OnceLock;
    use zbus::zvariant::Value;

    static ACTIVE_ID: OnceLock<tokio::sync::Mutex<u32>> = OnceLock::new();
    let mut active_id = ACTIVE_ID.get_or_init(|| tokio::sync::Mutex::new(0)).lock().await;

    let conn = zbus::Connection::session().await?;
    let mut hints: HashMap<&str, Value<'_>> = HashMap::new();
    hints.insert("urgency", Value::U8(if urgent { 2 } else { 1 }));
    hints.insert("desktop-entry", Value::from("syncbear"));
    let escaped_body = escape_xdg_markup(body);
    let actions: Vec<&str> = Vec::new();
    let id: u32 = conn
        .call_method(
            Some("org.freedesktop.Notifications"),
            "/org/freedesktop/Notifications",
            Some("org.freedesktop.Notifications"),
            "Notify",
            &(
                "SyncBear",
                *active_id,
                "syncbear",
                summary,
                &escaped_body,
                actions,
                hints,
                6000i32,
            ),
        )
        .await?
        .body()
        .deserialize()?;
    if id != 0 {
        *active_id = id;
    }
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn repeated_same_kind_for_same_pair_emits_only_once() {
        let mut tracker = AlertTracker::default();
        let first = tracker.record_alert(
            "pair-a",
            PairAlertKind::Error,
            "SyncBear Error: A".into(),
            "timeout 1".into(),
        );
        assert_eq!(
            first,
            Some(NotificationMessage {
                summary: "SyncBear Error: A".into(),
                body: "timeout 1".into(),
            })
        );
        let second = tracker.record_alert(
            "pair-a",
            PairAlertKind::Error,
            "SyncBear Error: A".into(),
            "timeout 2".into(),
        );
        assert_eq!(second, None);
    }

    #[test]
    fn clear_pair_allows_next_alert_to_fire() {
        let mut tracker = AlertTracker::default();
        assert!(tracker
            .record_alert("pair-a", PairAlertKind::Paused, "s".into(), "b".into())
            .is_some());
        assert!(tracker
            .record_alert("pair-a", PairAlertKind::Paused, "s".into(), "b".into())
            .is_none());

        tracker.clear_pair("pair-a");
        assert!(tracker
            .record_alert("pair-a", PairAlertKind::Paused, "s".into(), "b".into())
            .is_some());
    }

    #[test]
    fn transitioning_kind_emits_once_then_suppresses() {
        let mut tracker = AlertTracker::default();
        assert!(tracker
            .record_alert("pair-a", PairAlertKind::Paused, "p".into(), "paused".into())
            .is_some());
        assert!(tracker
            .record_alert("pair-a", PairAlertKind::Error, "e".into(), "err1".into())
            .is_some());
        assert!(tracker
            .record_alert("pair-a", PairAlertKind::Error, "e".into(), "err2".into())
            .is_none());
    }

    #[test]
    fn multiple_alerting_pairs_append_other_count_suffix() {
        let mut tracker = AlertTracker::default();
        let a = tracker
            .record_alert("a", PairAlertKind::Paused, "A".into(), "msg a".into())
            .unwrap();
        assert_eq!(a.body, "msg a");

        let b = tracker
            .record_alert("b", PairAlertKind::Error, "B".into(), "msg b".into())
            .unwrap();
        assert_eq!(b.body, "msg b\n(+1 other pair needs attention)");

        let c = tracker
            .record_alert("c", PairAlertKind::Conflict, "C".into(), "msg c".into())
            .unwrap();
        assert_eq!(c.body, "msg c\n(+2 other pairs need attention)");

        assert!(tracker
            .record_alert("b", PairAlertKind::Error, "B".into(), "msg b2".into())
            .is_none());
    }

    #[test]
    fn sync_pairs_clears_when_disabled_and_prunes_removed_pairs() {
        let mut tracker = AlertTracker::default();
        tracker.record_alert("a", PairAlertKind::Paused, "A".into(), "a".into());
        tracker.record_alert("b", PairAlertKind::Error, "B".into(), "b".into());

        let enabled: HashSet<String> = ["a".to_string()].into_iter().collect();
        tracker.sync_pairs(&enabled, true);
        assert!(tracker
            .record_alert("a", PairAlertKind::Paused, "A".into(), "a".into())
            .is_none());
        assert!(tracker
            .record_alert("b", PairAlertKind::Error, "B".into(), "b".into())
            .is_some());

        tracker.sync_pairs(&enabled, false);
        assert!(tracker
            .record_alert("a", PairAlertKind::Paused, "A".into(), "a".into())
            .is_some());
    }

    #[test]
    fn escape_xdg_markup_escapes_xml_special_chars() {
        assert_eq!(
            escape_xdg_markup("A & B <10> ok\n(+1 other pair needs attention)"),
            "A &amp; B &lt;10&gt; ok\n(+1 other pair needs attention)"
        );
    }
}
