use eframe::egui;
use image::imageops::FilterType;
use image::{GenericImageView, ImageFormat};
#[cfg(target_os = "linux")]
use std::sync::LazyLock;

const ICON_PNG: &[u8] = include_bytes!("../../../assets/syncbear-icon.png");
const LOGO_PNG: &[u8] = include_bytes!("../../../assets/syncbear-logo.png");
const SYNC_PNG: &[u8] = include_bytes!("../../../assets/sync.png");
const ERROR_PNG: &[u8] = include_bytes!("../../../assets/Error.png");

pub fn load_window_icon() -> Option<egui::IconData> {
    let img = image::load_from_memory_with_format(ICON_PNG, ImageFormat::Png).ok()?;
    let resized = img.resize_exact(256, 256, FilterType::Lanczos3);
    let (width, height) = resized.dimensions();
    Some(egui::IconData {
        rgba: resized.into_rgba8().into_raw(),
        width,
        height,
    })
}

/// Decode a state PNG (sync / error) into a square image for the header badge.
fn state_color_image(png: &[u8], target_px: u32) -> Option<egui::ColorImage> {
    let img = image::load_from_memory_with_format(png, ImageFormat::Png).ok()?;
    let resized = img.resize_to_fill(target_px, target_px, FilterType::Lanczos3);
    let (width, height) = resized.dimensions();
    Some(egui::ColorImage::from_rgba_unmultiplied(
        [width as usize, height as usize],
        &resized.into_rgba8().into_raw(),
    ))
}

pub fn load_sync_color_image() -> Option<egui::ColorImage> {
    state_color_image(SYNC_PNG, 96)
}

pub fn load_error_color_image() -> Option<egui::ColorImage> {
    state_color_image(ERROR_PNG, 96)
}

#[cfg(target_os = "linux")]
fn tray_icon_from_png(png: &[u8]) -> Option<ksni::Icon> {
    let img = image::load_from_memory_with_format(png, ImageFormat::Png).ok()?;
    let resized = img.resize_to_fill(64, 64, FilterType::Lanczos3);
    let (width, height) = resized.dimensions();
    let mut data = resized.into_rgba8().into_raw();
    for pixel in data.as_chunks_mut::<4>().0 {
        // StatusNotifierItem IconPixmap requires ARGB32 network byte order.
        pixel.rotate_right(1);
    }
    Some(ksni::Icon {
        width: width as i32,
        height: height as i32,
        data,
    })
}

#[cfg(target_os = "linux")]
pub fn load_tray_icon() -> Vec<ksni::Icon> {
    static ICON: LazyLock<Option<ksni::Icon>> = LazyLock::new(|| tray_icon_from_png(ICON_PNG));
    ICON.iter().cloned().collect()
}

#[cfg(target_os = "linux")]
pub fn load_sync_tray_icon() -> Vec<ksni::Icon> {
    static ICON: LazyLock<Option<ksni::Icon>> = LazyLock::new(|| tray_icon_from_png(SYNC_PNG));
    ICON.iter().cloned().collect()
}

#[cfg(target_os = "linux")]
pub fn load_error_tray_icon() -> Vec<ksni::Icon> {
    static ICON: LazyLock<Option<ksni::Icon>> = LazyLock::new(|| tray_icon_from_png(ERROR_PNG));
    ICON.iter().cloned().collect()
}

pub fn load_logo_color_image() -> Option<egui::ColorImage> {
    let img = image::load_from_memory_with_format(LOGO_PNG, ImageFormat::Png).ok()?;
    let (orig_w, orig_h) = img.dimensions();
    let target_w = 220u32.min(orig_w.max(1));
    let target_h = ((orig_h as f64 * target_w as f64) / orig_w.max(1) as f64).round() as u32;
    let resized = img.resize_exact(target_w, target_h.max(1), FilterType::Lanczos3);
    let (width, height) = resized.dimensions();
    let rgba = resized.into_rgba8().into_raw();
    Some(egui::ColorImage::from_rgba_unmultiplied(
        [width as usize, height as usize],
        &rgba,
    ))
}
