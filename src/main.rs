#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

#[macro_export]
macro_rules! log_debug {
    ($($arg:tt)*) => {
        if cfg!(debug_assertions) {
            eprintln!($($arg)*);
        }
    };
}

mod app;
mod audio;
mod config;
mod deps;
mod discord;
mod engine;
mod models;
mod realtime;
mod render;
mod session;
mod settings;
mod supabase;
mod sync;
mod theme;
mod thumbnails;
#[cfg_attr(target_os = "linux", path = "tray_none.rs")]
mod tray;
mod ui_lobby;
mod ui_room;
mod updater;
mod util;
mod window;
mod youtube;

use app::SyncYtmApp;

fn load_app_icon() -> Option<egui::IconData> {
    let bytes = include_bytes!("../assets/icon.png");
    let img = image::load_from_memory(bytes).ok()?;
    let rgba = img.to_rgba8();
    let (width, height) = rgba.dimensions();
    Some(egui::IconData {
        rgba: rgba.into_raw(),
        width,
        height,
    })
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    updater::cleanup_old_exe();
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .max_blocking_threads(8)
        .thread_keep_alive(std::time::Duration::from_secs(5))
        .enable_all()
        .build()
        .expect("Failed to initialize Tokio runtime");
    let _enter = rt.enter();

    let mut viewport = egui::ViewportBuilder::default()
        .with_inner_size([1080.0, 700.0])
        .with_min_inner_size([720.0, 520.0])
        .with_resizable(true)
        .with_maximize_button(true)
        .with_title("SyncYTM");
    if let Some(icon) = load_app_icon() {
        viewport = viewport.with_icon(std::sync::Arc::new(icon));
    }

    window::run(viewport, |ctx| {
        theme::setup(ctx);
        SyncYtmApp::new(ctx)
    })?;
    Ok(())
}
