//! Stands in for `tray.rs` where there is no tray icon.

#[allow(dead_code)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TrayCommand {
    Show,
    Quit,
}

pub struct TrayManager;

impl TrayManager {
    pub fn new(_: &egui::Context) -> Self {
        Self
    }

    pub fn available(&self) -> bool {
        false
    }

    pub fn try_recv(&self) -> Option<TrayCommand> {
        None
    }
}
