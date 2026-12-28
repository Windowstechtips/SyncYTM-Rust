use tray_icon::menu::{Menu, MenuEvent, MenuId, MenuItem};
use tray_icon::{MouseButton, MouseButtonState, TrayIcon, TrayIconBuilder, TrayIconEvent};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TrayCommand {
    Show,
    Quit,
}

pub struct TrayManager {
    _tray_icon: Option<TrayIcon>,
    rx: crossbeam_channel::Receiver<TrayCommand>,
}

fn load_tray_icon() -> Option<tray_icon::Icon> {
    let bytes = include_bytes!("../assets/icon.png");
    let img = image::load_from_memory(bytes).ok()?;
    let rgba = img.to_rgba8();
    let (width, height) = rgba.dimensions();
    tray_icon::Icon::from_rgba(rgba.into_raw(), width, height).ok()
}

impl TrayManager {
    pub fn new(ctx: &egui::Context) -> Self {
        let (tx, rx) = crossbeam_channel::unbounded();

        let show_item = MenuItem::new("Show SyncYTM", true, None);
        let quit_item = MenuItem::new("Quit SyncYTM", true, None);
        let show_id: MenuId = show_item.id().clone();
        let quit_id: MenuId = quit_item.id().clone();

        let menu = Menu::new();
        let _ = menu.append(&show_item);
        let _ = menu.append(&quit_item);

        let mut builder = TrayIconBuilder::new()
            .with_menu(Box::new(menu))
            .with_tooltip("SyncYTM")
            .with_menu_on_left_click(false);

        if let Some(icon) = load_tray_icon() {
            builder = builder.with_icon(icon);
        }

        let tray_icon = builder.build().ok();

        let tx_menu = tx.clone();
        let ctx_menu = ctx.clone();
        MenuEvent::set_event_handler(Some(move |event: MenuEvent| {
            if event.id == show_id {
                let _ = tx_menu.send(TrayCommand::Show);
                ctx_menu.request_repaint();
            } else if event.id == quit_id {
                let _ = tx_menu.send(TrayCommand::Quit);
                ctx_menu.request_repaint();
            }
        }));

        let tx_click = tx;
        let ctx_click = ctx.clone();
        TrayIconEvent::set_event_handler(Some(move |event: TrayIconEvent| {
            if let TrayIconEvent::Click {
                button: MouseButton::Left,
                button_state: MouseButtonState::Up,
                ..
            } = event
            {
                let _ = tx_click.send(TrayCommand::Show);
                ctx_click.request_repaint();
            }
        }));

        Self {
            _tray_icon: tray_icon,
            rx,
        }
    }

    /// Whether there is an icon to open a hidden window with.
    pub fn available(&self) -> bool {
        self._tray_icon.is_some()
    }

    pub fn try_recv(&self) -> Option<TrayCommand> {
        self.rx.try_recv().ok()
    }
}
