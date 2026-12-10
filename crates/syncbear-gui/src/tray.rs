#[derive(Debug, Clone, Copy)]
#[allow(dead_code)]
pub enum TrayEvent {
    Show,
    SyncAll,
    TogglePause,
    Quit,
}

/// What the app is doing, shown by the tray icon and the in-app badge.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TrayStatus {
    Idle,
    Syncing,
    Error,
}

#[cfg(target_os = "linux")]
mod platform {
    use super::{TrayEvent, TrayStatus};
    use crate::assets::{load_error_tray_icon, load_sync_tray_icon, load_tray_icon};
    use eframe::egui;
    use ksni::blocking::{Handle, TrayMethods};
    use std::sync::mpsc::Sender;

    pub struct SyncBearTray {
        pub paused: bool,
        pub status: TrayStatus,
        pub tx: Sender<TrayEvent>,
        pub ctx: egui::Context,
    }

    impl SyncBearTray {
        fn emit(&self, ev: TrayEvent) {
            let _ = self.tx.send(ev);
            self.ctx.request_repaint();
        }
    }

    impl ksni::Tray for SyncBearTray {
        fn id(&self) -> String {
            "syncbear".into()
        }

        fn title(&self) -> String {
            if self.paused {
                "SyncBear (Paused)".into()
            } else {
                match self.status {
                    TrayStatus::Idle => "SyncBear".into(),
                    TrayStatus::Syncing => "SyncBear (Syncing)".into(),
                    TrayStatus::Error => "SyncBear (Error)".into(),
                }
            }
        }

        fn icon_name(&self) -> String {
            // Plasma prefers IconName over IconPixmap when the name exists
            // (statusnotifieritemsource.cpp), so the name is sent only for idle.
            // An empty name makes the host use the state pixmap instead.
            icon_name_for(self.status)
        }

        fn icon_pixmap(&self) -> Vec<ksni::Icon> {
            match self.status {
                TrayStatus::Idle => load_tray_icon(),
                TrayStatus::Syncing => load_sync_tray_icon(),
                TrayStatus::Error => load_error_tray_icon(),
            }
        }

        fn activate(&mut self, _x: i32, _y: i32) {
            self.emit(TrayEvent::Show);
        }

        fn menu(&self) -> Vec<ksni::MenuItem<Self>> {
            use ksni::menu::*;
            let pause_label = if self.paused {
                "Resume Sync"
            } else {
                "Pause Sync"
            };
            vec![
                StandardItem {
                    label: "Show SyncBear".into(),
                    activate: Box::new(|this: &mut Self| this.emit(TrayEvent::Show)),
                    ..Default::default()
                }
                .into(),
                StandardItem {
                    label: "Sync All Now".into(),
                    activate: Box::new(|this: &mut Self| this.emit(TrayEvent::SyncAll)),
                    ..Default::default()
                }
                .into(),
                StandardItem {
                    label: pause_label.into(),
                    activate: Box::new(|this: &mut Self| this.emit(TrayEvent::TogglePause)),
                    ..Default::default()
                }
                .into(),
                MenuItem::Separator,
                StandardItem {
                    label: "Quit".into(),
                    icon_name: "application-exit".into(),
                    activate: Box::new(|this: &mut Self| this.emit(TrayEvent::Quit)),
                    ..Default::default()
                }
                .into(),
            ]
        }
    }

    pub fn icon_name_for(status: TrayStatus) -> String {
        match status {
            TrayStatus::Idle => "syncbear".to_string(),
            TrayStatus::Syncing | TrayStatus::Error => String::new(),
        }
    }

    pub struct TrayController {
        handle: Handle<SyncBearTray>,
    }

    impl TrayController {
        pub fn set_paused(&self, paused: bool) {
            self.handle.update(|tray| tray.paused = paused);
        }

        /// Swap the tray icon and title to match what the app is doing.
        pub fn set_status(&self, status: TrayStatus) {
            self.handle.update(|tray| tray.status = status);
        }
    }

    pub fn spawn_tray(tx: Sender<TrayEvent>, ctx: egui::Context) -> Option<TrayController> {
        let tray = SyncBearTray {
            paused: false,
            status: TrayStatus::Idle,
            tx,
            ctx,
        };
        match tray.spawn() {
            Ok(handle) => Some(TrayController { handle }),
            Err(err) => {
                eprintln!(
                    "SyncBear tray unavailable (D-Bus StatusNotifierWatcher missing?): {err}"
                );
                None
            }
        }
    }
}

#[cfg(not(target_os = "linux"))]
mod platform {
    use super::{TrayEvent, TrayStatus};
    use eframe::egui;
    use std::sync::mpsc::Sender;

    pub struct TrayController;

    impl TrayController {
        pub fn set_paused(&self, _paused: bool) {}
        pub fn set_status(&self, _status: TrayStatus) {}
    }

    pub fn spawn_tray(_tx: Sender<TrayEvent>, _ctx: egui::Context) -> Option<TrayController> {
        None
    }
}

pub use platform::{spawn_tray, TrayController};

#[cfg(all(test, target_os = "linux"))]
mod tests {
    #[test]
    fn icon_name_is_empty_for_state_icons() {
        use super::TrayStatus;
        assert_eq!(super::platform::icon_name_for(TrayStatus::Idle), "syncbear");
        assert!(super::platform::icon_name_for(TrayStatus::Syncing).is_empty());
        assert!(super::platform::icon_name_for(TrayStatus::Error).is_empty());
    }

    #[test]
    fn state_icons_decode_to_64px_argb() {
        let sets = [
            ("idle", crate::assets::load_tray_icon()),
            ("sync", crate::assets::load_sync_tray_icon()),
            ("error", crate::assets::load_error_tray_icon()),
        ];
        for (name, icons) in sets {
            assert_eq!(icons.len(), 1, "{name} icon missing");
            let icon = &icons[0];
            assert_eq!((icon.width, icon.height), (64, 64), "{name} size");
            assert_eq!(icon.data.len(), 64 * 64 * 4, "{name} buffer");
            // ARGB32 big-endian: alpha is the first byte of each pixel.
            let (pixels, _) = icon.data.as_chunks::<4>();
            assert!(pixels.iter().any(|px| px[0] == 255), "{name} alpha");
        }
    }
}
