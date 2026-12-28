//! The window: which screen is showing, what is being typed, and work in the background.

use crate::audio::AudioController;
use crate::deps::DependencyStatus;
use crate::discord::DiscordManager;
use crate::engine::Tone;
use crate::models::{Room, UserSession, VideoItem};
use crate::realtime::GlobalPresenceClient;
use crate::session::{RoomSession, Services, SharedSession};
use crate::settings::{cache_stats, clear_cache, enforce_cache_limit, load_settings, save_settings, AppSettings, PlaybackMode};
use crate::supabase::{load_saved_session, ApiError, SupabaseService};
use crate::theme::{self, soft, title, Icon};
use crate::thumbnails::ThumbnailCache;
use crate::tray::{TrayCommand, TrayManager};
use crate::ui_lobby::{AuthForm, Dialog, Lobby};
use crate::ui_room::RoomView;
use crate::updater::{self, UpdateStatus};
use crate::youtube::{Link, YoutubeService};
use egui::{self, vec2, Align, Align2, Color32, Layout, Margin, RichText};
use std::future::Future;
use std::sync::Arc;
use std::time::{Duration, Instant};

const TOAST_TIME: Duration = Duration::from_secs(4);
const REFRESH_ROOMS: Duration = Duration::from_secs(20);

/// Results of background work.
pub enum Event {
    SignedIn(Result<UserSession, ApiError>),
    SignedUp(Result<Option<UserSession>, ApiError>),
    Rooms(Result<Vec<Room>, ApiError>),
    /// `ask_password` is false for a room we just made.
    Opened { result: Result<Room, ApiError>, ask_password: bool },
    Found { search: u64, result: Result<Vec<VideoItem>, String> },
    CacheSize(u64, usize),
}

pub struct SyncYtmApp {
    pub session: SharedSession,
    pub supabase: Arc<SupabaseService>,
    pub youtube: Arc<YoutubeService>,
    pub audio: AudioController,
    discord: Arc<DiscordManager>,
    pub thumbnails: ThumbnailCache,
    pub settings: AppSettings,
    pub me: Option<UserSession>,

    tx: crossbeam_channel::Sender<Event>,
    rx: crossbeam_channel::Receiver<Event>,

    pub auth: AuthForm,
    pub lobby: Lobby,
    pub dialog: Option<Dialog>,
    pub view: RoomView,
    pub toasts: Vec<(Tone, String, Instant)>,

    pub presence: Option<GlobalPresenceClient>,
    show_settings: bool,
    cache_size: Option<(u64, usize)>,

    tools: DependencyStatus,
    rx_tools: Option<crossbeam_channel::Receiver<DependencyStatus>>,
    update: UpdateStatus,
    update_dismissed: bool,
    tx_update: crossbeam_channel::Sender<UpdateStatus>,
    rx_update: crossbeam_channel::Receiver<UpdateStatus>,

    tray: TrayManager,
    quitting: bool,
    settings_changed: Option<Instant>,
    /// Saves still being written after leaving a room.
    closing: Vec<tokio::task::JoinHandle<()>>,
}

impl SyncYtmApp {
    pub fn new(ctx: &egui::Context) -> Self {
        let settings = load_settings();
        let me = load_saved_session();
        let audio = AudioController::new();
        audio.set_volume(settings.volume);
        let (tx, rx) = crossbeam_channel::unbounded();
        let (tx_update, rx_update) = crossbeam_channel::unbounded();
        if settings.auto_check_updates {
            tokio::spawn(updater::check_for_updates(tx_update.clone()));
        }
        let session = SharedSession::default();
        session.start_thread(ctx.clone());

        let mut app = Self {
            session,
            supabase: Arc::new(SupabaseService::new(me.clone())),
            youtube: Arc::new(YoutubeService::new()),
            audio,
            discord: Arc::new(DiscordManager::new()),
            thumbnails: ThumbnailCache::new(),
            settings,
            auth: AuthForm { email: me.as_ref().map(|m| m.email.clone()).unwrap_or_default(), ..Default::default() },
            me,
            tx,
            rx,
            lobby: Lobby::default(),
            dialog: None,
            view: RoomView::default(),
            toasts: Vec::new(),
            presence: None,
            show_settings: false,
            cache_size: None,
            tools: DependencyStatus::Ready,
            rx_tools: None,
            update: UpdateStatus::Idle,
            update_dismissed: false,
            tx_update,
            rx_update,
            tray: TrayManager::new(ctx),
            quitting: false,
            settings_changed: None,
            closing: Vec::new(),
        };
        app.install_tools();
        app
    }

    // ---- Helpers used by the screens ----

    pub fn spawn(&self, ctx: &egui::Context, work: impl Future<Output = Event> + Send + 'static) {
        let (tx, ctx) = (self.tx.clone(), ctx.clone());
        tokio::spawn(async move {
            let _ = tx.send(work.await);
            ctx.request_repaint();
        });
    }

    pub fn toast(&mut self, tone: Tone, text: impl Into<String>) {
        let text = text.into();
        self.toasts.retain(|(_, t, _)| *t != text);
        if self.toasts.len() >= 3 {
            self.toasts.remove(0);
        }
        self.toasts.push((tone, text, Instant::now()));
    }

    pub fn refresh_rooms(&mut self, ctx: &egui::Context) {
        if !std::mem::replace(&mut self.lobby.loading, true) {
            self.lobby.refreshed = Some(Instant::now());
            let supabase = self.supabase.clone();
            self.spawn(ctx, async move { Event::Rooms(supabase.list_rooms().await) });
        }
    }

    pub fn open_room(&mut self, ctx: &egui::Context, room_id: String) {
        if !std::mem::replace(&mut self.lobby.opening, true) {
            let supabase = self.supabase.clone();
            self.spawn(ctx, async move { Event::Opened { result: supabase.get_room(&room_id).await, ask_password: true } });
        }
    }

    pub fn enter(&mut self, room: &Room) {
        let Some(me) = self.me.clone() else { return };
        self.leave_room();
        self.dialog = None;
        self.view = RoomView::default();
        self.presence = None;
        let services = Services {
            supabase: self.supabase.clone(),
            youtube: self.youtube.clone(),
            discord: self.discord.clone(),
            audio: self.audio.clone(),
        };
        let session = RoomSession::open(room, &me, self.settings.clone(), services);
        *self.session.lock() = Some(session);
    }

    pub fn leave_room(&mut self) {
        let session = self.session.lock().take();
        if let Some(session) = session {
            self.closing.retain(|task| !task.is_finished());
            self.closing.push(session.close());
        }
        self.lobby.refreshed = None;
    }

    pub fn sign_out(&mut self) {
        self.leave_room();
        self.presence = None;
        self.me = None;
        self.dialog = None;
        self.lobby = Lobby::default();
        self.auth.password.clear();
        let supabase = self.supabase.clone();
        tokio::spawn(async move { supabase.sign_out().await });
    }

    pub fn open_settings(&mut self, ctx: &egui::Context) {
        self.show_settings = true;
        self.measure_cache(ctx);
    }

    fn measure_cache(&self, ctx: &egui::Context) {
        self.spawn(ctx, async {
            let (bytes, songs) = tokio::task::spawn_blocking(cache_stats).await.unwrap_or_default();
            Event::CacheSize(bytes, songs)
        });
    }

    pub fn change_volume(&mut self, volume: f32) {
        self.audio.set_volume(volume);
        self.settings.volume = volume;
        self.settings_changed = Some(Instant::now());
    }

    pub fn search(&mut self, ctx: &egui::Context, query: String) {
        self.view.search += 1;
        self.view.searching = true;
        let (search, youtube) = (self.view.search, self.youtube.clone());
        self.spawn(ctx, async move { Event::Found { search, result: youtube.search(&query).await } });
    }

    pub fn open_link(&mut self, ctx: &egui::Context, link: Link) {
        self.view.search += 1;
        self.view.searching = true;
        let (search, youtube) = (self.view.search, self.youtube.clone());
        self.spawn(ctx, async move { Event::Found { search, result: youtube.fetch_link(&link).await } });
    }

    // ---- Background work ----

    fn api_failed(&mut self, error: ApiError) -> Option<String> {
        match error {
            ApiError::SignedOut => {
                self.sign_out();
                self.auth.message = Some((Tone::Bad, "You’ve been signed out. Sign in again to continue.".into()));
                None
            }
            ApiError::Other(text) => Some(text),
        }
    }

    fn signed_in(&mut self, session: UserSession) {
        self.me = Some(session);
        self.auth = AuthForm::default();
        self.lobby = Lobby::default();
    }

    fn handle_events(&mut self) {
        while let Ok(event) = self.rx.try_recv() {
            match event {
                Event::SignedIn(result) => {
                    self.auth.busy = false;
                    match result {
                        Ok(session) => self.signed_in(session),
                        Err(ApiError::Other(text)) => self.auth.message = Some((Tone::Bad, text)),
                        Err(ApiError::SignedOut) => {}
                    }
                }
                Event::SignedUp(result) => {
                    self.auth.busy = false;
                    match result {
                        Ok(Some(session)) => self.signed_in(session),
                        Ok(None) => {
                            self.auth.signing_up = false;
                            self.auth.message =
                                Some((Tone::Good, "Account created. Open the link we emailed you, then sign in here.".into()));
                        }
                        Err(ApiError::Other(text)) => self.auth.message = Some((Tone::Bad, text)),
                        Err(ApiError::SignedOut) => {}
                    }
                }
                Event::Rooms(result) => {
                    self.lobby.loading = false;
                    match result {
                        Ok(rooms) => {
                            self.lobby.rooms = Some(rooms);
                            self.lobby.failed = false;
                        }
                        Err(error) => self.lobby.failed = self.api_failed(error).is_some(),
                    }
                }
                Event::Opened { result, ask_password } => {
                    self.lobby.opening = false;
                    match result {
                        Ok(room) => {
                            let mine = self.me.as_ref().is_some_and(|m| m.id == room.host_id);
                            if ask_password && room.is_private && !mine {
                                self.dialog = Some(Dialog::Password { room: Box::new(room), typed: String::new(), wrong: false });
                            } else {
                                self.enter(&room);
                            }
                        }
                        Err(error) => {
                            if let Some(text) = self.api_failed(error) {
                                self.toast(Tone::Bad, text);
                            }
                        }
                    }
                }
                Event::Found { search, result } if search == self.view.search => {
                    self.view.searching = false;
                    match result {
                        Ok(videos) => self.view.results = Some(videos),
                        Err(error) => {
                            eprintln!("[Search] {error}");
                            self.toast(Tone::Bad, "That search didn’t work. Check your connection and try again.");
                        }
                    }
                }
                Event::Found { .. } => {}
                Event::CacheSize(bytes, songs) => self.cache_size = Some((bytes, songs)),
            }
        }
        if let Some(rx) = &self.rx_tools {
            if let Some(status) = rx.try_iter().last() {
                self.tools = status;
            }
        }
        while let Ok(status) = self.rx_update.try_recv() {
            if matches!(status, UpdateStatus::Available { .. }) {
                self.update_dismissed = false;
            }
            self.update = status;
        }
        if let Some(counts) = self.presence.as_ref().and_then(GlobalPresenceClient::try_recv) {
            self.lobby.counts = counts;
        }
        // Dragging the volume changes it many times a second. Save it once it settles.
        if self.settings_changed.is_some_and(|t| t.elapsed() > Duration::from_millis(800)) {
            self.store_settings();
        }
    }

    fn store_settings(&mut self) {
        self.settings_changed = None;
        save_settings(&self.settings);
        if let Some(session) = self.session.lock().as_mut() {
            session.settings = self.settings.clone();
        }
    }

    fn install_tools(&mut self) {
        let (yt_dlp, ffmpeg) = crate::deps::check_missing();
        if !yt_dlp && !ffmpeg {
            self.tools = DependencyStatus::Ready;
            return;
        }
        let (tx, rx) = crossbeam_channel::unbounded();
        self.tools = DependencyStatus::Checking;
        self.rx_tools = Some(rx);
        tokio::spawn(crate::deps::install_dependencies(tx, yt_dlp, ffmpeg));
    }

    fn handle_window(&mut self, ctx: &egui::Context) {
        use egui::ViewportCommand as Command;
        while let Some(command) = self.tray.try_recv() {
            match command {
                TrayCommand::Show => {
                    ctx.send_viewport_cmd(Command::Visible(true));
                    ctx.send_viewport_cmd(Command::Minimized(false));
                    ctx.send_viewport_cmd(Command::Focus);
                }
                TrayCommand::Quit => {
                    self.quitting = true;
                    ctx.send_viewport_cmd(Command::Close);
                }
            }
        }
        if !self.quitting && self.settings.minimize_on_close && self.tray.available() && ctx.input(|i| i.viewport().close_requested()) {
            ctx.send_viewport_cmd(Command::CancelClose);
            ctx.send_viewport_cmd(Command::Visible(false));
        }
    }

    // ---- Shared pieces of the window ----

    fn ui_banners(&mut self, ctx: &egui::Context) {
        let frame = egui::Frame::none().fill(theme::RAISED).inner_margin(Margin::symmetric(20.0, 8.0));
        if !self.tools.is_ready() {
            let mut retry = false;
            egui::TopBottomPanel::top("tools").frame(frame).show_separator_line(false).show(ctx, |ui| {
                ui.horizontal(|ui| match &self.tools {
                    DependencyStatus::Downloading { item, progress_pct, details } => {
                        ui.label(format!("Getting {item}. Songs can play once this is done."));
                        ui.add(egui::ProgressBar::new(*progress_pct).desired_width(180.0).text(details.as_str()).fill(theme::RED_DEEP));
                    }
                    DependencyStatus::Error(error) => {
                        ui.label(RichText::new("Couldn’t get the tools needed to play songs.").color(theme::AMBER)).on_hover_text(error);
                        retry = theme::quiet(ui, "Try again").clicked();
                    }
                    _ => {
                        ui.spinner();
                        ui.label("Setting up playback");
                    }
                });
            });
            if retry {
                self.install_tools();
            }
        }

        let visible = matches!(self.update, UpdateStatus::Available { .. } | UpdateStatus::Downloading { .. } | UpdateStatus::Restarting);
        if !visible || self.update_dismissed {
            return;
        }
        egui::TopBottomPanel::top("update").frame(frame).show_separator_line(false).show(ctx, |ui| {
            ui.horizontal(|ui| match self.update.clone() {
                UpdateStatus::Available { version, zip_url, setup_url, .. } => {
                    ui.label(format!("Version {version} is available"));
                    ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                        if theme::icon_button(ui, Icon::Close, 32.0, "Not now", true).clicked() {
                            self.update_dismissed = true;
                        }
                        if theme::primary(ui, "Update and restart", true).clicked() {
                            tokio::spawn(updater::download_and_install_update(self.tx_update.clone(), version, zip_url, setup_url));
                        }
                    });
                }
                UpdateStatus::Downloading { version, progress_pct } => {
                    ui.label(format!("Downloading version {version}"));
                    ui.add(egui::ProgressBar::new(progress_pct).desired_width(180.0).show_percentage().fill(theme::RED_DEEP));
                }
                _ => {
                    ui.spinner();
                    ui.label("Installing the update. SyncYTM will restart.");
                }
            });
        });
    }

    fn ui_toasts(&mut self, ctx: &egui::Context) {
        self.toasts.retain(|(_, _, at)| at.elapsed() < TOAST_TIME);
        if self.toasts.is_empty() {
            return;
        }
        egui::Area::new("toasts".into())
            .anchor(Align2::CENTER_BOTTOM, vec2(0.0, -20.0))
            .order(egui::Order::Tooltip)
            .interactable(false)
            .show(ctx, |ui| {
                ui.vertical_centered(|ui| {
                    for (tone, text, _) in &self.toasts {
                        let color = match tone {
                            Tone::Info => theme::SOFT,
                            Tone::Good => theme::GREEN,
                            Tone::Bad => theme::AMBER,
                        };
                        egui::Frame::none()
                            .fill(theme::RAISED)
                            .stroke(egui::Stroke::new(1.0_f32, theme::mix(theme::RAISED, color, 0.5)))
                            .rounding(10.0)
                            .inner_margin(Margin::symmetric(16.0, 10.0))
                            .show(ui, |ui| ui.add(egui::Label::new(text).extend()));
                    }
                });
            });
        ctx.request_repaint_after(Duration::from_millis(500));
    }

    fn ui_settings(&mut self, ctx: &egui::Context) {
        if !self.show_settings {
            return;
        }
        let before = self.settings.clone();
        let mut open = true;
        open &= modal(ctx, "Settings", 440.0, |ui| {
            egui::ScrollArea::vertical().max_height(ctx.screen_rect().height() - 180.0).show(ui, |ui| {
                ui.label(title("Playback", 15.0));
                ui.radio_value(&mut self.settings.playback_mode, PlaybackMode::CachedDownload, "Download songs before playing them");
                ui.label(soft("Best for staying in sync. Songs you’ve played before start at once.").small());
                ui.radio_value(&mut self.settings.playback_mode, PlaybackMode::Streaming, "Stream songs");
                ui.label(soft("Keeps nothing on this computer, but jumping around in a song takes longer.").small());

                ui.add_space(14.0);
                ui.label(title("Downloaded songs", 15.0));
                ui.horizontal(|ui| {
                    let (bytes, songs) = self.cache_size.unwrap_or_default();
                    ui.label(soft(format!("{songs} songs use {} MB", bytes / 1_048_576)));
                    ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                        if theme::danger(ui, "Delete them", songs > 0).clicked() {
                            clear_cache();
                            self.measure_cache(ctx);
                        }
                    });
                });
                ui.horizontal(|ui| {
                    ui.label("Use at most");
                    for (label, mb) in [("250 MB", 250), ("500 MB", 500), ("1 GB", 1024), ("2 GB", 2048)] {
                        ui.selectable_value(&mut self.settings.max_cache_mb, mb, label);
                    }
                });

                ui.add_space(14.0);
                ui.label(title("Window", 15.0));
                ui.checkbox(&mut self.settings.minimize_on_close, "Keep playing in the background when I close the window");
                ui.label(soft("Find SyncYTM next to the clock in the taskbar to open it again.").small());

                ui.add_space(14.0);
                ui.label(title("Updates", 15.0));
                ui.checkbox(&mut self.settings.auto_check_updates, "Check for updates when SyncYTM starts");
                ui.horizontal(|ui| {
                    let text = match &self.update {
                        UpdateStatus::Checking => "Checking for updates".to_string(),
                        UpdateStatus::UpToDate(v) => format!("Version {v} is the newest"),
                        UpdateStatus::Available { version, .. } => format!("Version {version} is available"),
                        UpdateStatus::Error(_) => "Couldn’t check for updates".to_string(),
                        _ => format!("Version {}", updater::current_version()),
                    };
                    ui.label(soft(text));
                    ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                        if ui.button("Check now").clicked() {
                            self.update_dismissed = false;
                            tokio::spawn(updater::check_for_updates(self.tx_update.clone()));
                        }
                    });
                });

                ui.add_space(14.0);
                if ui.button("Quit SyncYTM").clicked() {
                    self.quitting = true;
                    ctx.send_viewport_cmd(egui::ViewportCommand::Close);
                }
            });
        });
        self.show_settings = open;
        if serde_json::to_value(&before).ok() != serde_json::to_value(&self.settings).ok() {
            if before.max_cache_mb != self.settings.max_cache_mb {
                enforce_cache_limit(self.settings.max_cache_mb);
                self.measure_cache(ctx);
            }
            self.store_settings();
        }
    }
}

/// A dialog over a darkened window. Returns false once it should close.
pub fn modal(ctx: &egui::Context, heading: &str, width: f32, content: impl FnOnce(&mut egui::Ui)) -> bool {
    let mut open = true;
    let screen = ctx.screen_rect();
    egui::Area::new("shade".into()).fixed_pos(screen.min).order(egui::Order::Middle).show(ctx, |ui| {
        let shade = ui.allocate_rect(screen, egui::Sense::click());
        ui.painter().rect_filled(screen, 0.0, Color32::from_black_alpha(170));
        open &= !shade.clicked();
    });
    let window = egui::Window::new(heading)
        .title_bar(false)
        .resizable(false)
        .order(egui::Order::Foreground)
        .anchor(Align2::CENTER_CENTER, vec2(0.0, 0.0))
        .frame(egui::Frame::window(&ctx.style()).inner_margin(24.0));
    window.show(ctx, |ui| {
        ui.set_width(width);
        ui.horizontal(|ui| {
            ui.label(title(heading, 20.0));
            ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                open &= !theme::icon_button(ui, Icon::Close, 32.0, "Close", true).clicked();
            });
        });
        ui.add_space(8.0);
        content(ui);
    });
    open && !ctx.input(|i| i.key_pressed(egui::Key::Escape))
}

impl crate::window::App for SyncYtmApp {
    fn update(&mut self, ctx: &egui::Context) {
        self.handle_window(ctx);
        self.handle_events();
        self.thumbnails.poll(ctx);
        ctx.request_repaint_after(Duration::from_millis(250));

        self.ui_banners(ctx);
        let shared = self.session.clone();
        let mut open = shared.lock();
        if let Some(session) = open.as_mut() {
            session.engine.now = crate::util::now_ms();
            for (tone, text) in std::mem::take(&mut session.engine.notices) {
                self.toast(tone, text);
            }
            let leave = self.ui_room(ctx, session);
            drop(open);
            if leave {
                self.leave_room();
            }
        } else {
            drop(open);
            if self.me.is_some() {
                if self.presence.is_none() {
                    self.presence = Some(GlobalPresenceClient::new());
                }
                if self.lobby.refreshed.is_none_or(|t| t.elapsed() > REFRESH_ROOMS) {
                    self.refresh_rooms(ctx);
                }
                self.ui_lobby(ctx);
            } else {
                self.ui_auth(ctx);
            }
        }
        self.ui_settings(ctx);
        self.ui_toasts(ctx);
    }

    fn on_exit(&mut self) {
        if self.settings_changed.is_some() {
            self.store_settings();
        }
        self.leave_room();
        let saves = std::mem::take(&mut self.closing);
        let runtime = tokio::runtime::Handle::current();
        let _ = runtime.block_on(async {
            tokio::time::timeout(Duration::from_secs(4), async {
                for save in saves {
                    let _ = save.await;
                }
            })
            .await
        });
    }
}
