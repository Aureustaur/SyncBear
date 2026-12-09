use crate::assets::load_tray_icon;
use eframe::egui;
use ksni::blocking::{Handle, TrayMethods};
use std::sync::mpsc::Sender;

#[derive(Debug, Clone, Copy)]
pub enum TrayEvent {
    Show,
    SyncAll,
    TogglePause,
    Quit,
}

pub struct SyncBearTray {
    pub paused: bool,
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
            "SyncBear".into()
        }
    }

    fn icon_name(&self) -> String {
        "syncbear".into()
    }

    fn icon_pixmap(&self) -> Vec<ksni::Icon> {
        load_tray_icon()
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

pub fn spawn_tray(tx: Sender<TrayEvent>, ctx: egui::Context) -> Option<Handle<SyncBearTray>> {
    let tray = SyncBearTray {
        paused: false,
        tx,
        ctx,
    };
    match tray.spawn() {
        Ok(handle) => Some(handle),
        Err(err) => {
            eprintln!("SyncBear tray unavailable (D-Bus StatusNotifierWatcher missing?): {err}");
            None
        }
    }
}
