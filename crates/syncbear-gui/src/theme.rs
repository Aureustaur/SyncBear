use eframe::egui::{self, Color32, CornerRadius, FontId, Stroke, TextStyle, Visuals};
use syncbear_core::ThemeMode;

#[derive(Debug, Clone)]
pub struct KdePalette {
    pub window_bg: Color32,
    pub window_alt: Color32,
    pub view_bg: Color32,
    pub button_bg: Color32,
    pub text_fg: Color32,
    pub muted_fg: Color32,
    pub accent: Color32,
}

#[derive(Debug, Clone, Default)]
pub struct SystemThemeSnapshot {
    pub portal_is_dark: Option<bool>,
    pub portal_accent: Option<Color32>,
    pub kde: Option<KdePalette>,
}

#[derive(Debug, Clone, Copy)]
pub struct AppliedTheme {
    pub window_bg: Color32,
    pub card_bg: Color32,
    pub card_stroke: Stroke,
    pub muted_text: Color32,
    pub accent: Color32,
    pub success: Color32,
    pub warning: Color32,
    pub danger: Color32,
}

#[cfg(target_os = "linux")]
pub fn probe_system_theme() -> SystemThemeSnapshot {
    let kde = read_kdeglobals();
    let (portal_is_dark, portal_accent) = read_portal_appearance();
    SystemThemeSnapshot {
        portal_is_dark,
        portal_accent,
        kde,
    }
}

#[cfg(not(target_os = "linux"))]
pub fn probe_system_theme() -> SystemThemeSnapshot {
    SystemThemeSnapshot::default()
}

#[cfg(target_os = "linux")]
fn read_kdeglobals() -> Option<KdePalette> {
    let cfg_dir = dirs::config_dir().unwrap_or_else(|| std::path::PathBuf::from("."));
    let path = cfg_dir.join("kdeglobals");
    let raw = std::fs::read_to_string(path).ok()?;
    parse_kdeglobals(&raw)
}

#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
pub fn parse_kdeglobals(raw: &str) -> Option<KdePalette> {
    let mut section = String::new();
    let mut window_bg = None;
    let mut window_alt = None;
    let mut view_bg = None;
    let mut button_bg = None;
    let mut text_fg = None;
    let mut muted_fg = None;
    let mut accent = None;

    for line in raw.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') || trimmed.starts_with(';') {
            continue;
        }
        if trimmed.starts_with('[') && trimmed.ends_with(']') {
            section = trimmed.to_string();
            continue;
        }
        let Some((key, val)) = trimmed.split_once('=') else {
            continue;
        };
        let key = key.trim();
        let val = val.trim();
        match section.as_str() {
            "[Colors:Window]" => match key {
                "BackgroundNormal" => window_bg = parse_rgb_triple(val),
                "BackgroundAlternate" => window_alt = parse_rgb_triple(val),
                "ForegroundNormal" => text_fg = parse_rgb_triple(val),
                "ForegroundInactive" => muted_fg = parse_rgb_triple(val),
                "DecorationFocus" if accent.is_none() => {
                    accent = parse_rgb_triple(val);
                }
                _ => {}
            },
            "[Colors:View]" => {
                if key == "BackgroundNormal" {
                    view_bg = parse_rgb_triple(val);
                }
            }
            "[Colors:Button]" => {
                if key == "BackgroundNormal" {
                    button_bg = parse_rgb_triple(val);
                }
            }
            "[Colors:Selection]" => {
                if key == "BackgroundNormal" {
                    accent = parse_rgb_triple(val);
                }
            }
            "[General]" if key == "AccentColor" => {
                if let Some(c) = parse_rgb_triple(val) {
                    accent = Some(c);
                }
            }
            _ => {}
        }
    }

    let w_bg = window_bg?;
    Some(KdePalette {
        window_bg: w_bg,
        window_alt: window_alt.unwrap_or_else(|| shift_lightness(w_bg, 8)),
        view_bg: view_bg.unwrap_or(w_bg),
        button_bg: button_bg.unwrap_or_else(|| shift_lightness(w_bg, 10)),
        text_fg: text_fg.unwrap_or_else(|| {
            if is_color_dark(w_bg) {
                Color32::from_rgb(239, 240, 241)
            } else {
                Color32::from_rgb(35, 38, 41)
            }
        }),
        muted_fg: muted_fg.unwrap_or_else(|| {
            if is_color_dark(w_bg) {
                Color32::from_rgb(168, 176, 184)
            } else {
                Color32::from_rgb(108, 117, 125)
            }
        }),
        accent: accent.unwrap_or(Color32::from_rgb(61, 174, 233)),
    })
}

#[cfg(target_os = "linux")]
fn read_portal_appearance() -> (Option<bool>, Option<Color32>) {
    let Ok(rt) = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    else {
        return (None, None);
    };

    rt.block_on(async {
        let Ok(Ok(conn)) = tokio::time::timeout(
            std::time::Duration::from_millis(450),
            zbus::Connection::session(),
        )
        .await
        else {
            return (None, None);
        };

        let Ok(proxy) = zbus::Proxy::new(
            &conn,
            "org.freedesktop.portal.Desktop",
            "/org/freedesktop/portal/desktop",
            "org.freedesktop.portal.Settings",
        )
        .await
        else {
            return (None, None);
        };

        let color_scheme: Option<u32> = proxy
            .call::<_, _, zbus::zvariant::OwnedValue>(
                "ReadOne",
                &("org.freedesktop.appearance", "color-scheme"),
            )
            .await
            .ok()
            .and_then(|v| u32::try_from(v).ok());

        let is_dark = match color_scheme {
            Some(1) => Some(true),
            Some(2) => Some(false),
            _ => None,
        };

        let accent: Option<Color32> = proxy
            .call::<_, _, zbus::zvariant::OwnedValue>(
                "ReadOne",
                &("org.freedesktop.appearance", "accent-color"),
            )
            .await
            .ok()
            .and_then(|v| <(f64, f64, f64)>::try_from(v).ok())
            .map(|(r, g, b)| {
                Color32::from_rgb(
                    (r.clamp(0.0, 1.0) * 255.0).round() as u8,
                    (g.clamp(0.0, 1.0) * 255.0).round() as u8,
                    (b.clamp(0.0, 1.0) * 255.0).round() as u8,
                )
            });

        (is_dark, accent)
    })
}

#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
pub fn parse_rgb_triple(val: &str) -> Option<Color32> {
    let mut parts = val.split(',').map(|p| p.trim().parse::<u8>().ok());
    let r = parts.next()??;
    let g = parts.next()??;
    let b = parts.next()??;
    Some(Color32::from_rgb(r, g, b))
}

pub fn is_color_dark(c: Color32) -> bool {
    let luma = 0.2126 * (c.r() as f32) + 0.7152 * (c.g() as f32) + 0.0722 * (c.b() as f32);
    luma < 128.0
}

fn mix(a: Color32, b: Color32, t: f32) -> Color32 {
    let t = t.clamp(0.0, 1.0);
    let lerp = |x: u8, y: u8| -> u8 { ((x as f32) * (1.0 - t) + (y as f32) * t).round() as u8 };
    Color32::from_rgb(lerp(a.r(), b.r()), lerp(a.g(), b.g()), lerp(a.b(), b.b()))
}

fn shift_lightness(c: Color32, delta: i16) -> Color32 {
    let clamp_u8 = |v: i16| v.clamp(0, 255) as u8;
    Color32::from_rgb(
        clamp_u8(c.r() as i16 + delta),
        clamp_u8(c.g() as i16 + delta),
        clamp_u8(c.b() as i16 + delta),
    )
}

pub fn apply_theme(
    ctx: &egui::Context,
    mode: ThemeMode,
    sys: &SystemThemeSnapshot,
) -> AppliedTheme {
    let egui_sys_dark = ctx
        .system_theme()
        .map(|t| t == egui::Theme::Dark)
        .unwrap_or(false);

    let use_dark = match mode {
        ThemeMode::Light => false,
        ThemeMode::Dark => true,
        ThemeMode::System => sys
            .portal_is_dark
            .or_else(|| sys.kde.as_ref().map(|k| is_color_dark(k.window_bg)))
            .unwrap_or(egui_sys_dark),
    };

    let accent = sys
        .portal_accent
        .or_else(|| sys.kde.as_ref().map(|k| k.accent))
        .unwrap_or(Color32::from_rgb(61, 174, 233));

    let applied = if !use_dark {
        // Crisp Breeze Light (honoring KDE light palette when System mode is active)
        let sys_kde = if mode == ThemeMode::System {
            sys.kde.as_ref().filter(|k| !is_color_dark(k.window_bg))
        } else {
            None
        };
        let window_bg = sys_kde
            .map(|k| k.window_bg)
            .unwrap_or(Color32::from_rgb(239, 240, 241));
        let card_bg = sys_kde
            .map(|k| mix(k.view_bg, Color32::WHITE, 0.5))
            .unwrap_or(Color32::from_rgb(252, 253, 254));
        let input_bg = sys_kde.map(|k| k.view_bg).unwrap_or(Color32::WHITE);
        let btn_bg = sys_kde
            .map(|k| mix(k.button_bg, k.window_alt, 0.5))
            .unwrap_or(Color32::from_rgb(227, 230, 234));
        let text = sys_kde
            .map(|k| k.text_fg)
            .unwrap_or(Color32::from_rgb(33, 37, 41));
        let muted = sys_kde
            .map(|k| k.muted_fg)
            .unwrap_or(Color32::from_rgb(98, 108, 118));
        let border = Color32::from_rgb(206, 212, 218);

        let mut visuals = Visuals::light();
        visuals.panel_fill = window_bg;
        visuals.window_fill = card_bg;
        visuals.extreme_bg_color = input_bg;
        visuals.faint_bg_color = Color32::from_rgb(245, 247, 249);
        visuals.override_text_color = Some(text);
        visuals.selection.bg_fill = accent;
        visuals.selection.stroke = Stroke::new(1.0, Color32::WHITE);
        visuals.widgets.noninteractive.bg_fill = window_bg;
        visuals.widgets.noninteractive.bg_stroke = Stroke::new(1.0, border);
        visuals.widgets.noninteractive.fg_stroke = Stroke::new(1.0, text);
        visuals.widgets.inactive.bg_fill = btn_bg;
        visuals.widgets.inactive.bg_stroke = Stroke::new(1.0, border);
        visuals.widgets.inactive.fg_stroke = Stroke::new(1.0, text);
        visuals.widgets.hovered.bg_fill = mix(btn_bg, accent, 0.22);
        visuals.widgets.hovered.bg_stroke = Stroke::new(1.0, accent);
        visuals.widgets.hovered.fg_stroke = Stroke::new(1.0, text);
        visuals.widgets.active.bg_fill = mix(btn_bg, accent, 0.35);
        visuals.widgets.active.bg_stroke = Stroke::new(1.5, accent);
        visuals.widgets.active.fg_stroke = Stroke::new(1.0, text);
        visuals.window_stroke = Stroke::new(1.0, border);
        set_widget_radii(&mut visuals, 6.0);
        ctx.set_theme(egui::Theme::Light);
        ctx.set_visuals_of(egui::Theme::Light, visuals);

        AppliedTheme {
            window_bg,
            card_bg,
            card_stroke: Stroke::new(1.0, border),
            muted_text: muted,
            accent,
            success: Color32::from_rgb(29, 138, 78),
            warning: Color32::from_rgb(179, 107, 0),
            danger: Color32::from_rgb(194, 48, 56),
        }
    } else {
        // Balanced Breeze Dark (lifted slightly so cards & inputs stay crisp, never muddy/pitch-black)
        let sys_kde = if mode == ThemeMode::System {
            sys.kde.as_ref().filter(|k| is_color_dark(k.window_bg))
        } else {
            None
        };
        let base_win = sys_kde
            .map(|k| mix(k.window_bg, Color32::from_rgb(44, 49, 56), 0.35))
            .unwrap_or(Color32::from_rgb(38, 42, 48));
        let card_bg = sys_kde
            .map(|k| mix(k.window_alt, shift_lightness(base_win, 10), 0.5))
            .unwrap_or_else(|| shift_lightness(base_win, 10));
        let input_bg = sys_kde
            .map(|k| mix(k.view_bg, base_win, 0.55))
            .unwrap_or_else(|| shift_lightness(base_win, -4));
        let btn_bg = sys_kde
            .map(|k| mix(k.button_bg, shift_lightness(base_win, 16), 0.5))
            .unwrap_or_else(|| shift_lightness(base_win, 16));
        let text = sys_kde
            .map(|k| k.text_fg)
            .unwrap_or(Color32::from_rgb(240, 243, 247));
        let muted = sys_kde
            .map(|k| k.muted_fg)
            .unwrap_or(Color32::from_rgb(168, 177, 188));
        let border = shift_lightness(base_win, 28);

        let mut visuals = Visuals::dark();
        visuals.panel_fill = base_win;
        visuals.window_fill = card_bg;
        visuals.extreme_bg_color = input_bg;
        visuals.faint_bg_color = shift_lightness(base_win, 5);
        visuals.override_text_color = Some(text);
        visuals.selection.bg_fill = mix(accent, Color32::BLACK, 0.25);
        visuals.selection.stroke = Stroke::new(1.0, Color32::WHITE);
        visuals.widgets.noninteractive.bg_fill = base_win;
        visuals.widgets.noninteractive.bg_stroke = Stroke::new(1.0, border);
        visuals.widgets.noninteractive.fg_stroke = Stroke::new(1.0, text);
        visuals.widgets.inactive.bg_fill = btn_bg;
        visuals.widgets.inactive.bg_stroke = Stroke::new(1.0, border);
        visuals.widgets.inactive.fg_stroke = Stroke::new(1.0, text);
        visuals.widgets.hovered.bg_fill = mix(btn_bg, accent, 0.28);
        visuals.widgets.hovered.bg_stroke = Stroke::new(1.0, accent);
        visuals.widgets.hovered.fg_stroke = Stroke::new(1.0, Color32::WHITE);
        visuals.widgets.active.bg_fill = mix(btn_bg, accent, 0.42);
        visuals.widgets.active.bg_stroke = Stroke::new(1.5, accent);
        visuals.widgets.active.fg_stroke = Stroke::new(1.0, Color32::WHITE);
        visuals.window_stroke = Stroke::new(1.0, border);
        set_widget_radii(&mut visuals, 6.0);
        ctx.set_theme(egui::Theme::Dark);
        ctx.set_visuals_of(egui::Theme::Dark, visuals);

        AppliedTheme {
            window_bg: base_win,
            card_bg,
            card_stroke: Stroke::new(1.0, border),
            muted_text: muted,
            accent,
            success: Color32::from_rgb(104, 211, 145),
            warning: Color32::from_rgb(246, 196, 83),
            danger: Color32::from_rgb(244, 124, 124),
        }
    };

    ctx.all_styles_mut(|style| {
        style.spacing.item_spacing = egui::vec2(10.0, 8.0);
        style.spacing.button_padding = egui::vec2(12.0, 6.0);
        style.spacing.window_margin = egui::Margin::same(14);
        style.text_styles.insert(TextStyle::Heading, FontId::proportional(19.0));
        style.text_styles.insert(TextStyle::Body, FontId::proportional(14.0));
        style.text_styles.insert(TextStyle::Button, FontId::proportional(14.0));
        style.text_styles.insert(TextStyle::Small, FontId::proportional(12.0));
        style.text_styles.insert(TextStyle::Monospace, FontId::monospace(13.0));
    });

    applied
}

fn set_widget_radii(visuals: &mut Visuals, r: f32) {
    let cr = CornerRadius::same(r.round() as u8);
    visuals.window_corner_radius = CornerRadius::same(8);
    visuals.widgets.noninteractive.corner_radius = cr;
    visuals.widgets.inactive.corner_radius = cr;
    visuals.widgets.hovered.corner_radius = cr;
    visuals.widgets.active.corner_radius = cr;
    visuals.widgets.open.corner_radius = cr;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_kdeglobals_light_and_dark() {
        let dark_ini = r#"
[Colors:Window]
BackgroundNormal=32,35,38
ForegroundNormal=252,252,252
ForegroundInactive=161,169,177
[Colors:Selection]
BackgroundNormal=61,174,233
"#;
        let pal = parse_kdeglobals(dark_ini).unwrap();
        assert_eq!(pal.window_bg, Color32::from_rgb(32, 35, 38));
        assert_eq!(pal.accent, Color32::from_rgb(61, 174, 233));
        assert!(is_color_dark(pal.window_bg));

        let light_ini = r#"
[Colors:Window]
BackgroundNormal=239,240,241
ForegroundNormal=35,38,41
[Colors:Selection]
BackgroundNormal=61,174,233
"#;
        let light = parse_kdeglobals(light_ini).unwrap();
        assert!(!is_color_dark(light.window_bg));
    }
}
