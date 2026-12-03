use crate::audio::{AudioController, AudioEngine};
use crate::discord::DiscordManager;
use crate::models::{ChatMessage, PeerInfo, Room, RoomStatePayload, SyncData, UserSession, VideoItem};
use crate::realtime::{GlobalPresenceClient, RealtimeClient, RealtimeEvent};
use crate::settings::{load_settings, save_settings, AppSettings, PlaybackMode};
use crate::supabase::SupabaseService;
use crate::thumbnails::{resolve_thumbnail_url, ThumbnailCache};
use crate::tray::{TrayCommand, TrayManager};
use crate::updater::{self, UpdateStatus};
use crate::youtube::YoutubeService;
use eframe::egui::{self, Color32, Margin, RichText, Stroke, Vec2};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

#[derive(PartialEq)]
enum Screen {
    Auth,
    Lobby,
    Room,
}

#[derive(PartialEq)]
enum RoomTab {
    Queue,
    Search,
    Chat,
    Listeners,
}

#[derive(Clone, Debug)]
struct PendingSongRequest {
    id: u64,
    requester: String,
    video: VideoItem,
}

struct TrackResolved {
    gen_id: u64,
    url: String,
    duration: f64,
    video: VideoItem,
    start_time: f64,
    play_flag: bool,
}

#[derive(Clone, PartialEq)]
struct DiscordSnapshot {
    room_id: String,
    video_id: String,
    is_playing: bool,
    expected_start_epoch: i64,
    duration_sec: i64,
}

fn session_file_path() -> std::path::PathBuf {
    if let Ok(appdata) = std::env::var("APPDATA") {
        let dir = std::path::PathBuf::from(appdata).join("SyncYTM");
        let _ = std::fs::create_dir_all(&dir);
        return dir.join("session.json");
    }
    std::path::PathBuf::from(".session.json")
}

fn save_session(session: &UserSession) {
    let path = session_file_path();
    if let Ok(data) = serde_json::to_string_pretty(session) {
        let _ = std::fs::write(&path, data);
        crate::log_debug!("[Auth] Saved user session to {:?}", path);
    }
}

fn load_saved_session() -> Option<UserSession> {
    let path = session_file_path();
    if let Ok(data) = std::fs::read_to_string(&path) {
        if let Ok(session) = serde_json::from_str::<UserSession>(&data) {
            crate::log_debug!("[Auth] Restored saved session for {}", session.email);
            return Some(session);
        }
    }
    None
}

fn clear_saved_session() {
    let path = session_file_path();
    let _ = std::fs::remove_file(&path);
    crate::log_debug!("[Auth] Cleared saved session file");
}

pub struct SyncYtmApp {
    screen: Screen,
    active_tab: RoomTab,

    // Services
    supabase: Arc<SupabaseService>,
    youtube: Arc<YoutubeService>,
    audio: AudioController,
    _audio_stream: cpal::Stream,
    discord: Arc<DiscordManager>,

    // Auth state
    auth_email: String,
    auth_password: String,
    auth_username: String,
    auth_is_signup: bool,
    auth_error: Option<String>,
    auth_loading: bool,
    user_session: Option<UserSession>,

    // Lobby state
    rooms_list: Vec<Room>,
    lobby_loading: bool,
    lobby_error: Option<String>,
    new_room_name: String,
    new_room_private: bool,
    new_room_password: String,
    direct_room_id: String,
    direct_room_password: String,

    // Active Room state
    current_room: Option<Room>,
    realtime: Option<RealtimeClient>,
    is_host: bool,
    is_acting_host: bool,
    active_host_id: Option<String>,
    acting_host_name: Option<String>,
    remote_users: HashSet<String>,
    peers: Vec<PeerInfo>,
    song_requests: Vec<PendingSongRequest>,

    // Playback state
    current_video: Option<VideoItem>,
    queue: Vec<VideoItem>,
    infinite_queue: bool,
    is_fetching_infinite: bool,
    infinite_auto_play_pending: bool,
    infinite_excluded_ids: HashSet<String>,
    is_playing: bool,
    track_duration_sec: f64,
    last_drift_ping: Instant,
    last_discord_update: Instant,
    last_seek_time: Instant,
    pending_resync: bool,
    resync_sent_at: Option<f64>,
    sync_status_toast: Option<(String, Instant)>,
    is_resolving_track: bool,
    resolve_gen: u64,
    seeking_pos: Option<f64>,
    auto_resync_at: Option<Instant>,
    auto_resync_remaining: u8,

    // Search & Add state
    search_query: String,
    search_results: Vec<VideoItem>,
    is_searching: bool,
    is_importing: bool,
    direct_import_url: String,

    // Chat state
    chat_messages: Vec<ChatMessage>,
    new_chat_text: String,

    // Async background task receivers (100% non-blocking)
    rx_auth: Option<crossbeam_channel::Receiver<Result<UserSession, String>>>,
    rx_refresh: Option<crossbeam_channel::Receiver<Result<UserSession, String>>>,
    rx_rooms: Option<crossbeam_channel::Receiver<Result<Vec<Room>, String>>>,
    rx_room_action: Option<crossbeam_channel::Receiver<Result<Room, String>>>,
    rx_search: Option<crossbeam_channel::Receiver<Result<Vec<VideoItem>, String>>>,
    rx_import: Option<crossbeam_channel::Receiver<Result<Vec<VideoItem>, String>>>,
    rx_infinite_rec: Option<crossbeam_channel::Receiver<Result<Option<VideoItem>, String>>>,
    tx_track_resolved: crossbeam_channel::Sender<Result<TrackResolved, (u64, String)>>,
    rx_track_resolved: crossbeam_channel::Receiver<Result<TrackResolved, (u64, String)>>,

    // Prefetch cache: video_id -> (audio_url, duration_sec)
    // Pre-resolves the next song while the current one plays, eliminating startup lag.
    prefetch_cache: HashMap<String, (String, f64)>,
    tx_prefetch: crossbeam_channel::Sender<(String, String, f64)>, // (video_id, url, duration)
    rx_prefetch: crossbeam_channel::Receiver<(String, String, f64)>,
    prefetching_id: Option<String>, // video_id currently being prefetched

    // Dependency auto-installer state
    deps_status: crate::deps::DependencyStatus,
    rx_deps: Option<crossbeam_channel::Receiver<crate::deps::DependencyStatus>>,
    deps_banner_dismiss_at: Option<Instant>,

    // Settings, Thumbnails, Sync latency & Auto-Updater
    settings: AppSettings,
    show_settings: bool,
    thumbnails: ThumbnailCache,
    update_status: UpdateStatus,
    update_banner_dismissed: bool,
    tx_update: crossbeam_channel::Sender<UpdateStatus>,
    rx_update: crossbeam_channel::Receiver<UpdateStatus>,
    resolve_started_at: Option<Instant>,
    last_discord_snapshot: Option<DiscordSnapshot>,
    allow_close: bool,
    tray: TrayManager,
    global_presence: GlobalPresenceClient,
    room_counts: HashMap<String, usize>,
}

impl SyncYtmApp {
    pub fn new(ctx: &egui::Context) -> Self {
        let (need_ytdlp, need_ffmpeg) = crate::deps::check_missing();
        let (deps_status, rx_deps) = if need_ytdlp || need_ffmpeg {
            let (tx, rx) = crossbeam_channel::unbounded();
            tokio::spawn(async move {
                crate::deps::install_dependencies(tx, need_ytdlp, need_ffmpeg).await;
            });
            (crate::deps::DependencyStatus::Checking, Some(rx))
        } else {
            (crate::deps::DependencyStatus::Ready, None)
        };

        let supabase = Arc::new(SupabaseService::new());
        let youtube = Arc::new(YoutubeService::new());
        let audio_engine = AudioEngine::new().expect("Failed to initialize audio engine");
        let audio = audio_engine.controller;
        let _audio_stream = audio_engine.stream;
        let discord = Arc::new(DiscordManager::new());
        let (tx_track_resolved, rx_track_resolved) = crossbeam_channel::unbounded();
        let (tx_prefetch, rx_prefetch) = crossbeam_channel::unbounded();
        let (tx_update, rx_update) = crossbeam_channel::unbounded();
        let settings = load_settings();
        audio.set_volume(settings.volume.clamp(0.0, 1.0));
        let tray = TrayManager::new(ctx);

        if settings.auto_check_updates {
            let tx_u = tx_update.clone();
            tokio::spawn(async move {
                updater::check_for_updates(tx_u).await;
            });
        }

        let saved_session = load_saved_session();
        let initial_screen = if saved_session.is_some() { Screen::Lobby } else { Screen::Auth };
        let initial_email = saved_session.as_ref().map(|s| s.email.clone()).unwrap_or_default();

        let mut app = Self {
            screen: initial_screen,
            active_tab: RoomTab::Queue,

            supabase,
            youtube,
            audio,
            _audio_stream,
            discord,

            auth_email: initial_email,
            auth_password: String::new(),
            auth_username: String::new(),
            auth_is_signup: false,
            auth_error: None,
            auth_loading: false,
            user_session: saved_session,

            rooms_list: Vec::new(),
            lobby_loading: false,
            lobby_error: None,
            new_room_name: String::new(),
            new_room_private: false,
            new_room_password: String::new(),
            direct_room_id: String::new(),
            direct_room_password: String::new(),

            current_room: None,
            realtime: None,
            is_host: false,
            is_acting_host: false,
            active_host_id: None,
            acting_host_name: None,
            remote_users: HashSet::new(),
            peers: Vec::new(),
            song_requests: Vec::new(),

            current_video: None,
            queue: Vec::new(),
            infinite_queue: false,
            is_fetching_infinite: false,
            infinite_auto_play_pending: false,
            infinite_excluded_ids: HashSet::new(),
            is_playing: false,
            track_duration_sec: 240.0,
            last_drift_ping: Instant::now(),
            last_discord_update: Instant::now(),
            last_seek_time: Instant::now(),
            pending_resync: false,
            resync_sent_at: None,
            sync_status_toast: None,
            is_resolving_track: false,
            resolve_gen: 0,
            seeking_pos: None,
            auto_resync_at: None,
            auto_resync_remaining: 0,

            search_query: String::new(),
            search_results: Vec::new(),
            is_searching: false,
            is_importing: false,
            direct_import_url: String::new(),

            chat_messages: Vec::new(),
            new_chat_text: String::new(),

            rx_auth: None,
            rx_refresh: None,
            rx_rooms: None,
            rx_room_action: None,
            rx_search: None,
            rx_import: None,
            rx_infinite_rec: None,
            tx_track_resolved,
            rx_track_resolved,

            prefetch_cache: HashMap::new(),
            tx_prefetch,
            rx_prefetch,
            prefetching_id: None,

            deps_status,
            rx_deps,
            deps_banner_dismiss_at: None,

            settings,
            show_settings: false,
            thumbnails: ThumbnailCache::new(),
            update_status: UpdateStatus::Idle,
            update_banner_dismissed: false,
            tx_update,
            rx_update,
            resolve_started_at: None,
            last_discord_snapshot: None,
            allow_close: false,
            tray,
            global_presence: GlobalPresenceClient::new(),
            room_counts: HashMap::new(),
        };

        if app.user_session.is_some() {
            app.load_public_rooms();
        }

        app
    }

    pub fn retry_dependency_install(&mut self) {
        let (need_ytdlp, need_ffmpeg) = crate::deps::check_missing();
        if need_ytdlp || need_ffmpeg {
            let (tx, rx) = crossbeam_channel::unbounded();
            self.deps_status = crate::deps::DependencyStatus::Checking;
            self.rx_deps = Some(rx);
            tokio::spawn(async move {
                crate::deps::install_dependencies(tx, need_ytdlp, need_ffmpeg).await;
            });
        } else {
            self.deps_status = crate::deps::DependencyStatus::Ready;
            self.rx_deps = None;
        }
    }

    fn has_controls(&self) -> bool {
        if self.is_host || self.is_acting_host {
            return true;
        }
        if let Some(ref u) = self.user_session {
            return self.remote_users.contains(&u.email) || self.remote_users.contains(&u.username);
        }
        false
    }

    fn update_host_status(&mut self) {
        let Some(ref room) = self.current_room else { return; };
        let Some(ref u) = self.user_session else { return; };

        let is_real_host = room.host_id == u.id;
        if is_real_host {
            self.is_host = true;
            self.is_acting_host = false;
            self.active_host_id = Some(u.id.clone());
            self.acting_host_name = None;
            return;
        }

        // Check if real host is currently online in the room
        let is_main_host_online = self.peers.iter().any(|p| p.peer_id == room.host_id);

        if is_main_host_online {
            if self.is_acting_host {
                self.sync_status_toast = Some((
                    "Main Host has returned! Host controls restored to Room Owner".to_string(),
                    Instant::now(),
                ));
            }
            self.is_host = false;
            self.is_acting_host = false;
            self.active_host_id = Some(room.host_id.clone());
            self.acting_host_name = None;
            return;
        }

        // Main host is away! Elect an acting host deterministically among connected peers
        let my_info = PeerInfo {
            peer_id: u.id.clone(),
            user_email: u.email.clone(),
            username: u.username.clone(),
        };
        let mut candidates: Vec<PeerInfo> = self
            .peers
            .iter()
            .filter(|p| p.peer_id != room.host_id)
            .cloned()
            .collect();
        candidates.push(my_info);

        // Priority 1: Peers who were granted Remote Control by the host
        let remote_candidates: Vec<PeerInfo> = candidates
            .iter()
            .filter(|c| self.remote_users.contains(&c.user_email))
            .cloned()
            .collect();
        let mut pool = if !remote_candidates.is_empty() {
            remote_candidates
        } else {
            candidates
        };

        // Deterministic sort by peer_id (matches web client exactly)
        pool.sort_by(|a, b| a.peer_id.cmp(&b.peer_id));
        let elected = &pool[0];

        self.active_host_id = Some(elected.peer_id.clone());
        self.acting_host_name = Some(elected.username.clone());

        if elected.peer_id == u.id {
            if !self.is_acting_host {
                self.sync_status_toast = Some((
                    "Main host is away. Host duties temporarily assigned to YOU.".to_string(),
                    Instant::now(),
                ));
            }
            self.is_host = true;
            self.is_acting_host = true;
        } else {
            if self.is_acting_host {
                self.sync_status_toast = Some((
                    format!("Acting Host duties transferred to {}", elected.username),
                    Instant::now(),
                ));
            }
            self.is_host = false;
            self.is_acting_host = false;
        }
    }

    fn spawn_track_resolve(&mut self, video: VideoItem, start_time: f64, play_flag: bool) {
        self.resolve_gen = self.resolve_gen.wrapping_add(1);
        let gen_id = self.resolve_gen;
        self.is_resolving_track = true;
        self.audio.reset_finished();

        let yt = self.youtube.clone();
        let vid_id = video.id.clone();
        let tx = self.tx_track_resolved.clone();
        let mode = self.settings.playback_mode;
        let max_cache_mb = self.settings.max_cache_mb;
        tokio::spawn(async move {
            match yt.resolve_or_download_audio(&vid_id, mode, max_cache_mb).await {
                Ok((url, duration)) => {
                    let _ = tx.send(Ok(TrackResolved {
                        gen_id,
                        url,
                        duration,
                        video,
                        start_time,
                        play_flag,
                    }));
                }
                Err(e) => {
                    let _ = tx.send(Err((gen_id, e)));
                }
            }
        });
    }

    fn sync_discord_presence(&mut self, force: bool) {
        let Some(ref r) = self.current_room else {
            return;
        };
        let now_epoch = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs() as i64;

        let video_id = self
            .current_video
            .as_ref()
            .map(|v| v.id.clone())
            .unwrap_or_default();
        let progress = self.audio.get_time_sec();
        let expected_start_epoch = if self.is_playing {
            (now_epoch - (progress as i64)).max(0)
        } else {
            0
        };
        let duration_i64 = self.track_duration_sec as i64;

        let snapshot = DiscordSnapshot {
            room_id: r.id.clone(),
            video_id: video_id.clone(),
            is_playing: self.is_playing,
            expected_start_epoch,
            duration_sec: duration_i64,
        };

        let should_send = if force
            || !self.discord.is_connected()
            || self.last_discord_update.elapsed() >= Duration::from_secs(10)
        {
            true
        } else if let Some(ref prev) = self.last_discord_snapshot {
            prev.room_id != snapshot.room_id
                || prev.video_id != snapshot.video_id
                || prev.is_playing != snapshot.is_playing
                || (prev.expected_start_epoch - snapshot.expected_start_epoch).abs() >= 2
                || (prev.duration_sec - snapshot.duration_sec).abs() >= 2
        } else {
            true
        };

        if !should_send {
            return;
        }

        self.last_discord_snapshot = Some(snapshot);
        self.last_discord_update = Instant::now();

        let title = self
            .current_video
            .as_ref()
            .map(|v| v.title.as_str())
            .unwrap_or("");
        let artist = self
            .current_video
            .as_ref()
            .map(|v| v.channel.as_str())
            .unwrap_or("");
        let thumb_owned = self
            .current_video
            .as_ref()
            .and_then(|v| resolve_thumbnail_url(&v.id, v.thumbnail.as_deref()));

        self.discord.update_presence(
            title,
            artist,
            &r.name,
            &r.id,
            thumb_owned.as_deref(),
            self.is_playing,
            progress,
            self.track_duration_sec,
        );
    }

    fn play_video_local_and_broadcast(&mut self, video: VideoItem) {
        if let Some(dur) = video.duration_sec {
            self.track_duration_sec = dur;
        }

        // Stop old audio immediately so it doesn't keep playing during URL resolution
        self.audio.stop();

        self.current_video = Some(video.clone());
        self.is_playing = true;
        self.last_seek_time = Instant::now();
        self.resolve_started_at = None;
        self.audio.reset_finished();

        // Evict the prefetch entry for this song (we're about to use it)
        let cached = self.prefetch_cache.remove(&video.id);

        if let Some((url, duration)) = cached {
            // Cache hit → instant playback, no yt-dlp wait
            crate::log_debug!("[Prefetch] Cache HIT for '{}' — playing instantly", video.title);
            self.resolve_gen = self.resolve_gen.wrapping_add(1);
            self.is_resolving_track = false;
            self.track_duration_sec = duration;
            self.audio.play(&url, 0.0);
            // Start prefetching the song after this one
            if let Some(next) = self.peek_next_video(&video.id).cloned() {
                self.start_prefetch(&next);
            }
        } else {
            // Cache miss → resolve via yt-dlp (normal path)
            crate::log_debug!("[Prefetch] Cache MISS for '{}' — resolving via yt-dlp", video.title);
            self.spawn_track_resolve(video.clone(), 0.0, true);
        }

        self.sync_discord_presence(true);

        if let Some(ref rt) = self.realtime {
            rt.send(SyncData::PlayVideo {
                video: video.clone(),
            });
        }

        if self.is_host {
            if let (Some(ref u), Some(ref r)) = (&self.user_session, &self.current_room) {
                let sb = self.supabase.clone();
                let token = u.access_token.clone();
                let r_id = r.id.clone();
                let vid = video.clone();
                let q = self.queue.clone();
                tokio::spawn(async move {
                    let _ = sb
                        .update_room_state(&token, &r_id, Some(&vid), Some(&q), Some(true), Some(0.0))
                        .await;
                });
            }
        }
    }

    fn spawn_infinite_recommendation(&mut self, auto_play: bool) {
        if self.is_fetching_infinite {
            if auto_play {
                self.infinite_auto_play_pending = true;
            }
            return;
        }
        if self.queue.is_empty() && self.current_video.is_none() {
            return;
        }

        self.is_fetching_infinite = true;
        if auto_play {
            self.infinite_auto_play_pending = true;
        }

        let yt = self.youtube.clone();
        let queue_snapshot = self.queue.clone();
        let current_snapshot = self.current_video.clone();
        let excluded_snapshot = self.infinite_excluded_ids.clone();
        let (tx, rx) = crossbeam_channel::bounded(1);
        self.rx_infinite_rec = Some(rx);

        tokio::spawn(async move {
            let res = yt
                .get_next_infinite_queue_track(
                    &queue_snapshot,
                    current_snapshot.as_ref(),
                    &excluded_snapshot,
                )
                .await;
            let _ = tx.send(res);
        });
    }

    fn toggle_infinite_queue(&mut self) {
        if !self.has_controls() {
            return;
        }
        let next_enabled = !self.infinite_queue;
        self.infinite_queue = next_enabled;

        if let Some(ref rt) = self.realtime {
            rt.send(SyncData::InfiniteQueueToggle { enabled: next_enabled });
        }

        if self.is_host {
            if let (Some(ref u), Some(ref r)) = (&self.user_session, &self.current_room) {
                let sb = self.supabase.clone();
                let token = u.access_token.clone();
                let r_id = r.id.clone();
                tokio::spawn(async move {
                    let _ = sb.update_infinite_queue(&token, &r_id, next_enabled).await;
                });
            }
        }

        self.sync_status_toast = Some((
            if next_enabled {
                "Infinite Queue enabled".to_string()
            } else {
                "Infinite Queue disabled".to_string()
            },
            Instant::now(),
        ));
    }

    fn next_track(&mut self) {
        if self.queue.is_empty() {
            return;
        }
        let next_song = if let Some(ref cur) = self.current_video {
            if let Some(idx) = self.queue.iter().position(|v| v.id == cur.id) {
                if idx + 1 < self.queue.len() {
                    Some(self.queue[idx + 1].clone())
                } else {
                    None
                }
            } else {
                Some(self.queue[0].clone())
            }
        } else {
            Some(self.queue[0].clone())
        };

        if let Some(next) = next_song {
            crate::log_debug!("[Playlist] Next track: {}", next.title);
            self.play_video_local_and_broadcast(next);
        } else if self.infinite_queue && self.is_host {
            crate::log_debug!("[InfiniteQueue] End of queue reached — fetching next recommendation...");
            self.spawn_infinite_recommendation(true);
        } else {
            crate::log_debug!("[Playlist] End of playlist reached.");
            self.is_playing = false;
            self.audio.pause();
            if let Some(ref rt) = self.realtime {
                rt.send(SyncData::Pause);
            }
        }
    }

    fn prev_track(&mut self) {
        if self.queue.is_empty() {
            return;
        }
        let prev_song = if let Some(ref cur) = self.current_video {
            if let Some(idx) = self.queue.iter().position(|v| v.id == cur.id) {
                if idx > 0 {
                    Some(self.queue[idx - 1].clone())
                } else {
                    None
                }
            } else {
                None
            }
        } else {
            None
        };

        if let Some(prev) = prev_song {
            crate::log_debug!("[Playlist] Previous track: {}", prev.title);
            self.play_video_local_and_broadcast(prev);
        } else {
            self.last_seek_time = Instant::now();
            self.audio.seek(0.0);
            if let Some(ref rt) = self.realtime {
                rt.send(SyncData::Seek { time: 0.0 });
            }
        }
    }

    /// Kick off a background yt-dlp resolve for `video` if it isn't already in the cache
    /// or currently being fetched. The result lands in `rx_prefetch`.
    fn start_prefetch(&mut self, video: &VideoItem) {
        let id = video.id.clone();
        // Already cached or already in-flight → skip
        if self.prefetch_cache.contains_key(&id) {
            return;
        }
        if self.prefetching_id.as_deref() == Some(&id) {
            return;
        }
        self.prefetching_id = Some(id.clone());
        let yt = self.youtube.clone();
        let tx = self.tx_prefetch.clone();
        let mode = self.settings.playback_mode;
        let max_cache_mb = self.settings.max_cache_mb;
        crate::log_debug!("[Prefetch] Starting background resolve for: {}", video.title);
        tokio::spawn(async move {
            if let Ok((url, duration)) = yt.resolve_or_download_audio(&id, mode, max_cache_mb).await {
                let _ = tx.send((id, url, duration));
            }
        });
    }

    /// Return the next song in the queue after `current_id`, or None.
    fn peek_next_video(&self, current_id: &str) -> Option<&VideoItem> {
        let idx = self.queue.iter().position(|v| v.id == current_id)?;
        self.queue.get(idx + 1)
    }

    fn poll_async_tasks(&mut self) {        // 0. Token Refresh task
        if let Some(ref rx) = self.rx_refresh {
            if let Ok(res) = rx.try_recv() {
                match res {
                    Ok(session) => {
                        save_session(&session);
                        self.user_session = Some(session);
                        self.lobby_error = None;
                        self.load_public_rooms();
                    }
                    Err(_) => {
                        clear_saved_session();
                        self.user_session = None;
                        self.auth_error = Some("Session expired. Please sign in again.".to_string());
                        self.screen = Screen::Auth;
                    }
                }
                self.rx_refresh = None;
            }
        }

        // 1. Auth task
        if let Some(ref rx) = self.rx_auth {
            if let Ok(res) = rx.try_recv() {
                self.auth_loading = false;
                match res {
                    Ok(session) => {
                        save_session(&session);
                        self.user_session = Some(session);
                        self.screen = Screen::Lobby;
                        self.auth_error = None;
                        self.load_public_rooms();
                    }
                    Err(e) => {
                        self.auth_error = Some(e);
                    }
                }
                self.rx_auth = None;
            }
        }

        // 2. Rooms list task
        if let Some(ref rx) = self.rx_rooms {
            if let Ok(res) = rx.try_recv() {
                self.lobby_loading = false;
                match res {
                    Ok(rooms) => {
                        self.rooms_list = rooms;
                        self.lobby_error = None;
                    }
                    Err(e) => {
                        if e.contains("401") || e.to_lowercase().contains("unauthorized") {
                            if let Some(refresh_tok) = self.user_session.as_ref().and_then(|s| s.refresh_token.clone()) {
                                self.try_refresh_token(&refresh_tok);
                            } else {
                                clear_saved_session();
                                self.user_session = None;
                                self.auth_error = Some("Session expired. Please sign in again.".to_string());
                                self.screen = Screen::Auth;
                            }
                        } else {
                            self.lobby_error = Some(e);
                        }
                    }
                }
                self.rx_rooms = None;
            }
        }

        // 3. Room create/join task
        if let Some(ref rx) = self.rx_room_action {
            if let Ok(res) = rx.try_recv() {
                match res {
                    Ok(room) => self.join_room(room),
                    Err(e) => {
                        if e.contains("401") || e.to_lowercase().contains("unauthorized") {
                            if let Some(refresh_tok) = self.user_session.as_ref().and_then(|s| s.refresh_token.clone()) {
                                self.try_refresh_token(&refresh_tok);
                            } else {
                                clear_saved_session();
                                self.user_session = None;
                                self.auth_error = Some("Session expired. Please sign in again.".to_string());
                                self.screen = Screen::Auth;
                            }
                        } else {
                            self.lobby_error = Some(e);
                        }
                    }
                }
                self.rx_room_action = None;
            }
        }

        // 4. Search task
        if let Some(ref rx) = self.rx_search {
            if let Ok(res) = rx.try_recv() {
                self.is_searching = false;
                match res {
                    Ok(results) => self.search_results = results,
                    Err(e) => {
                        self.sync_status_toast =
                            Some((format!("Search failed: {}", e), Instant::now()));
                    }
                }
                self.rx_search = None;
            }
        }

        // 5. Import playlist task
        if let Some(ref rx) = self.rx_import {
            if let Ok(res) = rx.try_recv() {
                self.is_importing = false;
                match res {
                    Ok(videos) => {
                        let count = videos.len();
                        for v in &videos {
                            self.queue.push(v.clone());
                        }
                        if let Some(ref rt) = self.realtime {
                            rt.send(SyncData::QueueAddBatch { videos });
                        }
                        self.sync_status_toast = Some((
                            format!("✓ Imported {} track(s) to queue", count),
                            Instant::now(),
                        ));
                    }
                    Err(e) => {
                        self.sync_status_toast =
                            Some((format!("Import failed: {}", e), Instant::now()));
                    }
                }
                self.rx_import = None;
            }
        }

        // 6. Track Audio Resolution task
        while let Ok(res) = self.rx_track_resolved.try_recv() {
            match res {
                Ok(resolved) => {
                    if resolved.gen_id != self.resolve_gen || self.screen != Screen::Room {
                        crate::log_debug!(
                            "[Audio] Ignoring stale track resolution for '{}'",
                            resolved.video.title
                        );
                        continue;
                    }
                    self.is_resolving_track = false;
                    self.track_duration_sec = resolved.duration;
                    let mut effective_start = resolved.start_time;
                    if let Some(started) = self.resolve_started_at.take() {
                        if !self.is_host && resolved.play_flag && effective_start == 0.0 {
                            effective_start += started.elapsed().as_secs_f64();
                        }
                    }
                    self.audio.play(&resolved.url, effective_start);
                    if !resolved.play_flag {
                        self.audio.pause();
                        self.auto_resync_remaining = 0;
                        self.auto_resync_at = None;
        self.auto_resync_remaining = 0;
                    } else if !self.is_host {
                        self.auto_resync_remaining = 5;
                        self.auto_resync_at = Some(Instant::now() + Duration::from_secs(5));
                    }
                    self.sync_discord_presence(true);
                    crate::log_debug!(
                        "[Audio] Track started: {} ({:.1}s) at {:.1}s",
                        resolved.video.title,
                        resolved.duration,
                        effective_start
                    );
                    // Kick off prefetch for the next song now that this one is playing
                    if let Some(next) = self.peek_next_video(&resolved.video.id).cloned() {
                        self.start_prefetch(&next);
                    }
                }
                Err((gen_id, err)) => {
                    if gen_id == self.resolve_gen {
                        self.is_resolving_track = false;
                        self.sync_status_toast = Some((
                            format!("Playback failed: {}", err),
                            Instant::now(),
                        ));
                    }
                    crate::log_debug!("[Audio] Track resolution failed: {}", err);
                }
            }
        }

        // 6b. Prefetch results — store resolved URLs in cache for instant playback
        while let Ok((id, url, duration)) = self.rx_prefetch.try_recv() {
            crate::log_debug!("[Prefetch] Cached audio URL for video_id: {}", id);
            self.prefetch_cache.insert(id.clone(), (url, duration));
            if self.prefetching_id.as_deref() == Some(&id) {
                self.prefetching_id = None;
            }
        }

        // 7. Dependency auto-installer task
        if let Some(ref rx) = self.rx_deps {
            while let Ok(status) = rx.try_recv() {
                if status.is_ready() {
                    self.deps_banner_dismiss_at = Some(Instant::now() + Duration::from_secs(4));
                }
                self.deps_status = status;
            }
        }

        // 7b. App auto-updater status
        while let Ok(status) = self.rx_update.try_recv() {
            if matches!(status, UpdateStatus::Available { .. }) {
                self.update_banner_dismissed = false;
            }
            self.update_status = status;
        }

        // 7c. Live global room listener counts
        if let Some(counts) = self.global_presence.try_recv() {
            self.room_counts = counts;
        }

        // 8. Infinite Queue recommendation task
        if let Some(ref rx) = self.rx_infinite_rec {
            if let Ok(res) = rx.try_recv() {
                self.is_fetching_infinite = false;
                let should_auto_play = self.infinite_auto_play_pending;
                self.infinite_auto_play_pending = false;
                self.rx_infinite_rec = None;

                match res {
                    Ok(Some(mut video)) => {
                        if self.infinite_queue || should_auto_play {
                            self.infinite_excluded_ids.insert(video.id.clone());
                            video.added_by_infinite = Some(true);
                            self.queue.push(video.clone());

                            if let Some(ref rt) = self.realtime {
                                rt.send(SyncData::QueueAdd {
                                    video: video.clone(),
                                });
                            }

                            if self.is_host {
                                if let (Some(ref u), Some(ref r)) = (&self.user_session, &self.current_room) {
                                    let sb = self.supabase.clone();
                                    let token = u.access_token.clone();
                                    let r_id = r.id.clone();
                                    let q = self.queue.clone();
                                    tokio::spawn(async move {
                                        let _ = sb.update_room_state(&token, &r_id, None, Some(&q), None, None).await;
                                    });
                                }
                            }

                            if should_auto_play {
                                self.play_video_local_and_broadcast(video);
                            } else if let Some(ref cur) = self.current_video {
                                if self.peek_next_video(&cur.id).is_some_and(|n| n.id == video.id) {
                                    self.start_prefetch(&video);
                                }
                            }
                        }
                    }
                    Ok(None) => {
                        crate::log_debug!("[InfiniteQueue] No recommendation found.");
                        if should_auto_play {
                            self.is_playing = false;
                            self.audio.pause();
                            if let Some(ref rt) = self.realtime {
                                rt.send(SyncData::Pause);
                            }
                        }
                    }
                    Err(err) => {
                        crate::log_debug!("[InfiniteQueue] Recommendation error: {}", err);
                        if should_auto_play {
                            self.is_playing = false;
                            self.audio.pause();
                        }
                    }
                }
            }
        }
    }

    fn handle_realtime_events(&mut self) {
        let events: Vec<RealtimeEvent> = if let Some(ref rt) = self.realtime {
            let mut list = Vec::new();
            while let Some(ev) = rt.try_recv() {
                list.push(ev);
            }
            list
        } else {
            Vec::new()
        };

        for ev in events {
            match ev {
                RealtimeEvent::Connected => {
                    self.sync_status_toast =
                        Some(("Connected to Sync Room".to_string(), Instant::now()));
                    self.update_host_status();
                    if self.is_host && !self.is_acting_host {
                        if let Some(ref rt) = self.realtime {
                            rt.send(SyncData::RequestHostHandoff);
                        }
                    } else if !self.is_host {
                        self.trigger_resync();
                    }
                }
                RealtimeEvent::Disconnected => {
                    self.sync_status_toast =
                        Some(("Reconnecting...".to_string(), Instant::now()));
                }
                RealtimeEvent::PeersUpdated(peers) => {
                    self.peers = peers;
                    self.update_host_status();
                }
                RealtimeEvent::Broadcast {
                    sender_email,
                    sender_name,
                    data,
                    ..
                } => {
                    self.process_sync_data(*data, sender_email, sender_name);
                }
            }
        }
    }

    fn trigger_resync(&mut self) {
        let now_ms = current_epoch_ms();
        self.pending_resync = true;
        self.resync_sent_at = Some(now_ms);
        if let Some(ref rt) = self.realtime {
            rt.send(SyncData::RequestSync {
                client_sent_at: Some(now_ms),
            });
        }
    }

    fn trigger_silent_resync(&mut self) {
        let now_ms = current_epoch_ms();
        self.resync_sent_at = Some(now_ms);
        if let Some(ref rt) = self.realtime {
            rt.send(SyncData::RequestSync {
                client_sent_at: Some(now_ms),
            });
        }
    }

    fn process_sync_data(&mut self, data: SyncData, sender_email: String, sender_name: String) {
        match data {
            SyncData::SyncState {
                state,
                client_sent_at,
                host_sent_at,
            } => {
                if self.is_host {
                    return;
                }

                if let Some(q) = state.queue {
                    self.queue = q;
                }
                if let Some(inf) = state.infinite_queue {
                    self.infinite_queue = inf;
                }

                let now_ms = current_epoch_ms();

                // Compute precise network latency compensation
                let sent = client_sent_at.or(self.resync_sent_at);
                let (rtt_ms, compensated_time) = if let Some(sent_at) = sent {
                    let rtt = (now_ms - sent_at).max(0.0);
                    let one_way = (rtt / 2.0) / 1000.0;
                    let comp = state.time + if state.is_playing { one_way } else { 0.0 };
                    (rtt, comp)
                } else if let Some(host_sent) = host_sent_at {
                    let transit_ms = (now_ms - host_sent).max(0.0);
                    let transit_sec = (transit_ms / 1000.0).min(5.0);
                    let comp = state.time + if state.is_playing { transit_sec } else { 0.0 };
                    (transit_ms, comp)
                } else {
                    (0.0, state.time)
                };

                let was_resync = self.pending_resync || client_sent_at.is_some();

                if let Some(v) = state.current_video {
                    if let Some(dur) = v.duration_sec {
                        self.track_duration_sec = dur;
                    }

                    let is_new = self.current_video.as_ref().map(|c| &c.id) != Some(&v.id);
                    self.current_video = Some(v.clone());

                    let sync_threshold = match self.settings.playback_mode {
                        PlaybackMode::CachedDownload => 0.30,
                        PlaybackMode::Streaming => 0.60,
                    };

                    if is_new {
                        self.last_seek_time = Instant::now();
                        self.resolve_started_at = Some(Instant::now());
                        self.spawn_track_resolve(v.clone(), compensated_time, state.is_playing);
                    } else if was_resync || (self.audio.get_time_sec() - compensated_time).abs() > sync_threshold {
                        self.last_seek_time = Instant::now();
                        self.audio.seek(compensated_time);
                    }
                }

                self.is_playing = state.is_playing;
                if self.is_playing {
                    self.audio.resume();
                } else {
                    self.audio.pause();
                }
                self.sync_discord_presence(true);

                if was_resync {
                    self.pending_resync = false;
                    self.resync_sent_at = None;
                    self.sync_status_toast = Some((
                        format!("Resynced ({:.0}ms latency, seek to {})", rtt_ms, format_duration(compensated_time)),
                        Instant::now(),
                    ));
                }
            }
            SyncData::RequestSync { client_sent_at } => {
                if self.is_host {
                    if let Some(ref rt) = self.realtime {
                        let state = RoomStatePayload {
                            url: self
                                .current_video
                                .as_ref()
                                .map(|v| format!("https://www.youtube.com/watch?v={}", v.id)),
                            is_playing: self.is_playing,
                            queue: Some(self.queue.clone()),
                            current_video: self.current_video.clone(),
                            infinite_queue: Some(self.infinite_queue),
                            time: self.audio.get_time_sec(),
                        };
                        rt.send(SyncData::SyncState {
                            state,
                            client_sent_at,
                            host_sent_at: Some(current_epoch_ms()),
                        });
                    }
                }
            }
            SyncData::RequestSong { video } => {
                if self.is_host {
                    let requester = if sender_name.is_empty() { sender_email.clone() } else { sender_name.clone() };
                    self.sync_status_toast = Some((
                        format!("Song request: {} by {}", video.title, requester),
                        Instant::now(),
                    ));
                    self.song_requests.push(PendingSongRequest {
                        id: SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_millis() as u64,
                        requester,
                        video,
                    });
                }
            }
            SyncData::Play { time } => {
                self.is_playing = true;
                self.audio.resume();
                if let Some(t) = time {
                    let threshold = match self.settings.playback_mode {
                        PlaybackMode::CachedDownload => 0.35,
                        PlaybackMode::Streaming => 0.80,
                    };
                    if (self.audio.get_time_sec() - t).abs() > threshold {
                        self.last_seek_time = Instant::now();
                        self.audio.seek(t);
                    }
                }
                self.sync_discord_presence(true);
            }
            SyncData::Pause => {
                self.is_playing = false;
                self.audio.pause();
                self.sync_discord_presence(true);
            }
            SyncData::Seek { time } => {
                self.last_seek_time = Instant::now();
                self.audio.seek(time);
                self.sync_discord_presence(true);
            }
            SyncData::PlayVideo { video } => {
                if let Some(dur) = video.duration_sec {
                    self.track_duration_sec = dur;
                }
                self.current_video = Some(video.clone());
                self.is_playing = true;
                self.last_seek_time = Instant::now();
                // Stop old audio immediately — prevents the old song from
                // continuing to play while yt-dlp resolves the new URL
                self.audio.stop();
                self.audio.reset_finished();

                // Evict the prefetch entry for this song (we're about to use it)
                let cached = self.prefetch_cache.remove(&video.id);

                if let Some((url, duration)) = cached {
                    // Cache hit → instant playback
                    crate::log_debug!("[Prefetch] Cache HIT (peer) for '{}' — playing instantly", video.title);
                    self.resolve_gen = self.resolve_gen.wrapping_add(1);
                    self.is_resolving_track = false;
                    self.resolve_started_at = None;
                    self.track_duration_sec = duration;
                    self.audio.play(&url, 0.0);
                    self.auto_resync_remaining = 5;
                    self.auto_resync_at = Some(Instant::now() + Duration::from_secs(5));
                    // Prefetch the next track
                    if let Some(next) = self.peek_next_video(&video.id).cloned() {
                        self.start_prefetch(&next);
                    }
                } else {
                    // Cache miss → resolve via yt-dlp
                    crate::log_debug!("[Prefetch] Cache MISS (peer) for '{}' — resolving via yt-dlp", video.title);
                    self.resolve_started_at = Some(Instant::now());
                    self.spawn_track_resolve(video.clone(), 0.0, true);
                }
                self.sync_discord_presence(true);
            }
            SyncData::QueueAdd { video } => {
                if !self.queue.iter().any(|v| v.id == video.id) {
                    self.queue.push(video);
                }
            }
            SyncData::QueueAddBatch { videos } => {
                for v in videos {
                    if !self.queue.iter().any(|item| item.id == v.id) {
                        self.queue.push(v);
                    }
                }
            }
            SyncData::QueueRemove { item_id } => {
                self.queue.retain(|v| v.id != item_id && v.queue_item_id.as_deref() != Some(&item_id));
            }
            SyncData::QueueRemoveBatch { item_ids } => {
                let set: HashSet<String> = item_ids.into_iter().collect();
                self.queue
                    .retain(|v| !set.contains(&v.id) && !v.queue_item_id.as_ref().is_some_and(|qid| set.contains(qid)));
            }
            SyncData::QueueClear => {
                self.queue.clear();
            }
            SyncData::InfiniteQueueToggle { enabled } => {
                self.infinite_queue = enabled;
                if self.is_host {
                    if let (Some(ref u), Some(ref r)) = (&self.user_session, &self.current_room) {
                        let sb = self.supabase.clone();
                        let token = u.access_token.clone();
                        let r_id = r.id.clone();
                        tokio::spawn(async move {
                            let _ = sb.update_infinite_queue(&token, &r_id, enabled).await;
                        });
                    }
                }
            }
            SyncData::Chat { payload } => {
                self.chat_messages.push(ChatMessage {
                    id: SystemTime::now()
                        .duration_since(UNIX_EPOCH)
                        .unwrap_or_default()
                        .as_millis() as u64,
                    user: if sender_name.is_empty() { sender_email } else { sender_name },
                    text: payload,
                    timestamp: chrono_now_time(),
                });
            }
            SyncData::TimePing { time, host_sent_at } => {
                if !self.is_host && self.is_playing && !self.is_resolving_track {
                    let transit = if let Some(sent) = host_sent_at {
                        let now_ms = current_epoch_ms();
                        ((now_ms - sent).max(0.0) / 1000.0).min(5.0)
                    } else {
                        0.0
                    };
                    let target = time + transit;
                    let drift = (self.audio.get_time_sec() - target).abs();
                    let (drift_limit, cooldown_secs) = match self.settings.playback_mode {
                        PlaybackMode::CachedDownload => (0.35, 3),
                        PlaybackMode::Streaming => (0.80, 4),
                    };
                    if drift > drift_limit && self.last_seek_time.elapsed() > Duration::from_secs(cooldown_secs) {
                        self.last_seek_time = Instant::now();
                        self.audio.seek(target);
                        self.sync_discord_presence(true);
                    }
                }
            }
            SyncData::GrantRemote { target_email, value } => {
                if value {
                    self.remote_users.insert(target_email);
                } else {
                    self.remote_users.remove(&target_email);
                }
            }
            SyncData::SyncRemotes { remotes, .. } => {
                self.remote_users = remotes.into_iter().collect();
            }
            SyncData::RequestHostHandoff => {
                if self.is_acting_host {
                    if let Some(ref rt) = self.realtime {
                        let cur_video = self.current_video.clone();
                        let payload = RoomStatePayload {
                            url: cur_video.as_ref().map(|v| format!("https://www.youtube.com/watch?v={}", v.id)),
                            is_playing: self.is_playing,
                            time: self.audio.get_time_sec(),
                            queue: Some(self.queue.clone()),
                            current_video: cur_video,
                            infinite_queue: Some(self.infinite_queue),
                        };
                        if let Some(ref room) = self.current_room {
                            rt.send(SyncData::HostHandoff {
                                target: Some(room.host_id.clone()),
                                state: payload,
                            });
                        }
                    }
                }
            }
            SyncData::HostHandoff { state, .. } => {
                let is_real_host = self.current_room.as_ref().is_some_and(|r| {
                    self.user_session.as_ref().is_some_and(|u| r.host_id == u.id)
                });
                if is_real_host {
                    eprintln!("[Handoff] Reclaiming live room state from acting host");
                    if let Some(q) = state.queue {
                        self.queue = q;
                    }
                    if let Some(inf) = state.infinite_queue {
                        self.infinite_queue = inf;
                    }
                    if let Some(ref v) = state.current_video {
                        if let Some(dur) = v.duration_sec {
                            self.track_duration_sec = dur;
                        }
                    }
                    self.current_video = state.current_video.clone();
                    self.is_playing = state.is_playing;
                    if let Some(v) = state.current_video {
                        self.spawn_track_resolve(v, state.time, state.is_playing);
                    } else {
                        self.audio.seek(state.time);
                    }
                    self.sync_status_toast = Some(("Live room state reclaimed from temporary host".to_string(), Instant::now()));
                }
            }
        }
    }

    fn check_periodic_tasks(&mut self) {
        if let Some(target) = self.auto_resync_at {
            if Instant::now() >= target {
                self.auto_resync_at = None;
                if !self.is_host && self.is_playing && self.auto_resync_remaining > 0 {
                    let step = 6 - self.auto_resync_remaining;
                    eprintln!("[Sync] Automated post-song resync {}/5 firing", step);
                    self.trigger_silent_resync();
                    self.auto_resync_remaining -= 1;
                    if self.auto_resync_remaining > 0 {
                        self.auto_resync_at = Some(Instant::now() + Duration::from_secs(5));
                    }
                } else {
                    self.auto_resync_remaining = 0;
                }
            }
        }

        if self.is_host && self.is_playing && self.last_drift_ping.elapsed() > Duration::from_secs(3) {
            self.last_drift_ping = Instant::now();
            if let Some(ref rt) = self.realtime {
                rt.send(SyncData::TimePing {
                    time: self.audio.get_time_sec(),
                    host_sent_at: Some(current_epoch_ms()),
                });
            }
        }

        if self.last_discord_update.elapsed() > Duration::from_secs(1) {
            self.sync_discord_presence(false);
        }

        // Auto-advance queue when current song ends (HOST ONLY!)
        if self.is_host && self.is_playing && !self.is_resolving_track && self.audio.is_finished() {
            self.audio.reset_finished();
            self.next_track();
        }

        // Proactively keep at least 1 upcoming track queued when Infinite Queue is enabled (HOST ONLY!)
        if self.is_host && self.infinite_queue && !self.is_fetching_infinite {
            let needs_next = if self.queue.is_empty() {
                self.current_video.is_some()
            } else if let Some(ref cur) = self.current_video {
                match self.queue.iter().position(|v| v.id == cur.id) {
                    Some(idx) => idx + 1 >= self.queue.len(),
                    None => self.queue.len() <= 1,
                }
            } else {
                false
            };
            if needs_next {
                self.spawn_infinite_recommendation(false);
            }
        }
    }
}

fn chrono_now_time() -> String {
    let secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    let mins = (secs / 60) % 60;
    let hours = (secs / 3600 + 5) % 24;
    format!("{:02}:{:02}", hours, mins)
}

fn current_epoch_ms() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as f64
}

fn format_duration(sec: f64) -> String {
    let total_s = sec.max(0.0) as u64;
    let m = total_s / 60;
    let s = total_s % 60;
    format!("{:02}:{:02}", m, s)
}

impl eframe::App for SyncYtmApp {
    fn update(&mut self, ctx: &egui::Context, _frame: &mut eframe::Frame) {
        while let Some(cmd) = self.tray.try_recv() {
            match cmd {
                TrayCommand::Show => {
                    ctx.send_viewport_cmd(egui::ViewportCommand::Visible(true));
                    ctx.send_viewport_cmd(egui::ViewportCommand::Minimized(false));
                    ctx.send_viewport_cmd(egui::ViewportCommand::Focus);
                }
                TrayCommand::Quit => {
                    self.allow_close = true;
                    ctx.send_viewport_cmd(egui::ViewportCommand::Visible(true));
                    ctx.send_viewport_cmd(egui::ViewportCommand::Close);
                }
            }
        }

        if !self.allow_close
            && self.settings.minimize_on_close
            && ctx.input(|i| i.viewport().close_requested())
        {
            ctx.send_viewport_cmd(egui::ViewportCommand::CancelClose);
            ctx.send_viewport_cmd(egui::ViewportCommand::Visible(false));
        }

        ctx.request_repaint_after(Duration::from_millis(100));

        self.poll_async_tasks();
        self.handle_realtime_events();
        self.check_periodic_tasks();
        self.thumbnails.poll(ctx);

        self.ui_deps_banner(ctx);
        self.ui_update_banner(ctx);
        self.ui_settings_modal(ctx);

        egui::CentralPanel::default().show(ctx, |ui| match self.screen {
            Screen::Auth => self.ui_auth(ui),
            Screen::Lobby => self.ui_lobby(ui),
            Screen::Room => self.ui_room(ui),
        });
    }
}

// ─── UI Color Palette ───────────────────────────────────────────────────────
const BG_BASE: Color32       = Color32::from_rgb(13, 13, 15);
const BG_PANEL: Color32      = Color32::from_rgb(18, 18, 24);
const BG_CARD: Color32       = Color32::from_rgb(24, 24, 32);
const BG_ACTIVE: Color32     = Color32::from_rgb(30, 15, 17);
const BORDER: Color32        = Color32::from_rgb(40, 40, 52);
const BORDER_ACTIVE: Color32 = Color32::from_rgb(220, 50, 55);
const ACCENT: Color32        = Color32::from_rgb(232, 54, 61);
const TEXT_PRIMARY: Color32  = Color32::from_rgb(240, 240, 245);
const TEXT_MUTED: Color32    = Color32::from_rgb(120, 120, 135);
const TEXT_SUBTLE: Color32   = Color32::from_rgb(80, 80, 92);
const SUCCESS: Color32       = Color32::from_rgb(72, 199, 142);
const WARNING: Color32       = Color32::from_rgb(240, 180, 40);
const INFO: Color32          = Color32::from_rgb(99, 179, 237);

impl SyncYtmApp {
    fn ui_deps_banner(&mut self, ctx: &egui::Context) {
        let show = match &self.deps_status {
            crate::deps::DependencyStatus::Ready => {
                if let Some(dismiss_at) = self.deps_banner_dismiss_at {
                    Instant::now() < dismiss_at
                } else {
                    false
                }
            }
            _ => true,
        };

        if !show {
            return;
        }

        let mut retry_clicked = false;

        egui::TopBottomPanel::top("deps_install_banner")
            .frame(
                egui::Frame::none()
                    .fill(BG_CARD)
                    .stroke(Stroke::new(1.0_f32, BORDER))
                    .inner_margin(Margin::symmetric(16.0, 8.0)),
            )
            .show(ctx, |ui| {
                ui.horizontal(|ui| {
                    match &self.deps_status {
                        crate::deps::DependencyStatus::Checking => {
                            ui.spinner();
                            ui.label(
                                RichText::new("Checking required media components...")
                                    .size(12.0)
                                    .color(TEXT_PRIMARY),
                            );
                        }
                        crate::deps::DependencyStatus::Downloading {
                            item,
                            progress_pct,
                            details,
                        } => {
                            ui.spinner();
                            ui.label(
                                RichText::new(format!("Downloading required media tool ({})", item))
                                    .size(12.0)
                                    .color(TEXT_PRIMARY),
                            );
                            ui.add_space(8.0);
                            ui.add(
                                egui::ProgressBar::new(*progress_pct)
                                    .desired_width(180.0)
                                    .text(details.as_str()),
                            );
                        }
                        crate::deps::DependencyStatus::Extracting { item } => {
                            ui.spinner();
                            ui.label(
                                RichText::new(format!("Installing {}...", item))
                                    .size(12.0)
                                    .color(TEXT_PRIMARY),
                            );
                        }
                        crate::deps::DependencyStatus::Ready => {
                            ui.label(
                                RichText::new("✓ Media tools (yt-dlp & ffmpeg) are ready!")
                                    .size(12.0)
                                    .color(SUCCESS),
                            );
                        }
                        crate::deps::DependencyStatus::Error(err) => {
                            ui.label(
                                RichText::new(format!("⚠️ Media tool setup error: {}", err))
                                    .size(12.0)
                                    .color(BORDER_ACTIVE),
                            );
                            ui.add_space(8.0);
                            if ui.button("Retry Installation").clicked() {
                                retry_clicked = true;
                            }
                        }
                    }
                });
            });

        if retry_clicked {
            self.retry_dependency_install();
        }
    }

    fn ui_auth(&mut self, ui: &mut egui::Ui) {
        // Fill the whole panel background
        let rect = ui.available_rect_before_wrap();
        ui.painter().rect_filled(rect, 0.0, BG_BASE);

        ui.vertical_centered(|ui| {
            ui.add_space(60.0);

            // Logo / branding
            ui.label(RichText::new("SyncYTM").size(28.0).strong().color(ACCENT));
            ui.add_space(4.0);
            ui.label(RichText::new("Synchronized YouTube Music").size(13.0).color(TEXT_MUTED));
            ui.add_space(28.0);

            // Auth card
            egui::Frame::none()
                .fill(BG_CARD)
                .stroke(Stroke::new(1.0_f32, BORDER))
                .inner_margin(Margin::same(24.0))
                .rounding(6.0)
                .show(ui, |ui| {
                    ui.set_max_width(340.0);

                    if self.auth_is_signup {
                        ui.label(RichText::new("Username").size(12.0).color(TEXT_MUTED));
                        ui.add_space(2.0);
                        ui.add(
                            egui::TextEdit::singleline(&mut self.auth_username)
                                .desired_width(f32::INFINITY)
                        );
                        ui.add_space(10.0);
                    }

                    ui.label(RichText::new("Email").size(12.0).color(TEXT_MUTED));
                    ui.add_space(2.0);
                    ui.add(
                        egui::TextEdit::singleline(&mut self.auth_email)
                            .desired_width(f32::INFINITY)
                    );
                    ui.add_space(10.0);

                    ui.label(RichText::new("Password").size(12.0).color(TEXT_MUTED));
                    ui.add_space(2.0);
                    let pwd_resp = ui.add(
                        egui::TextEdit::singleline(&mut self.auth_password)
                            .password(true)
                            .desired_width(f32::INFINITY)
                    );
                    let enter_submit = pwd_resp.lost_focus() && ui.input(|i| i.key_pressed(egui::Key::Enter));
                    ui.add_space(16.0);

                    if let Some(ref err) = self.auth_error.clone() {
                        ui.label(RichText::new(err).color(Color32::from_rgb(255, 100, 100)).size(12.0));
                        ui.add_space(8.0);
                    }

                    let btn_text = if self.auth_loading {
                        "Please wait…"
                    } else if self.auth_is_signup {
                        "Create Account"
                    } else {
                        "Sign In"
                    };

                    let btn = egui::Button::new(
                        RichText::new(btn_text).color(Color32::WHITE).strong().size(13.0),
                    )
                    .fill(if self.auth_loading { TEXT_SUBTLE } else { ACCENT })
                    .min_size(Vec2::new(ui.available_width(), 36.0));

                    if (ui.add_enabled(!self.auth_loading, btn).clicked() || enter_submit) && !self.auth_loading {
                        let email = self.auth_email.trim().to_string();
                        let pwd = self.auth_password.clone();
                        let username = self.auth_username.trim().to_string();
                        let is_signup = self.auth_is_signup;

                        if email.is_empty() || pwd.is_empty() || (is_signup && username.is_empty()) {
                            self.auth_error = Some(if is_signup {
                                "Please enter username, email, and password.".to_string()
                            } else {
                                "Please enter email and password.".to_string()
                            });
                        } else {
                            let sb = self.supabase.clone();
                            let (tx, rx) = crossbeam_channel::bounded::<Result<UserSession, String>>(1);
                            self.auth_loading = true;
                            self.auth_error = None;

                            tokio::spawn(async move {
                                let res = if is_signup {
                                    sb.signup(&email, &pwd, &username).await
                                } else {
                                    sb.login(&email, &pwd).await
                                };
                                let _ = tx.send(res);
                            });

                            self.rx_auth = Some(rx);
                        }
                    }

                    ui.add_space(10.0);

                    let toggle_text = if self.auth_is_signup {
                        "Already have an account? Sign In"
                    } else {
                        "No account yet? Sign Up"
                    };
                    ui.centered_and_justified(|ui| {
                        if ui.selectable_label(false, RichText::new(toggle_text).color(TEXT_MUTED).size(12.0)).clicked() {
                            self.auth_is_signup = !self.auth_is_signup;
                            self.auth_error = None;
                        }
                    });
                });
        });
    }

    fn try_refresh_token(&mut self, refresh_token: &str) {
        let (tx, rx) = crossbeam_channel::bounded(1);
        let sb = self.supabase.clone();
        let tok = refresh_token.to_string();

        tokio::spawn(async move {
            let res = sb.refresh_session(&tok).await;
            let _ = tx.send(res);
        });

        self.rx_refresh = Some(rx);
    }

    fn load_public_rooms(&mut self) {
        let Some(ref u) = self.user_session else { return; };
        let sb = self.supabase.clone();
        let token = u.access_token.clone();
        self.lobby_loading = true;

        let (tx, rx) = crossbeam_channel::bounded(1);
        tokio::spawn(async move {
            let res = sb.list_rooms(&token).await;
            let _ = tx.send(res);
        });

        self.rx_rooms = Some(rx);
    }

    fn ui_lobby(&mut self, ui: &mut egui::Ui) {
        // Top bar
        ui.horizontal(|ui| {
            ui.label(RichText::new("SyncYTM").size(18.0).strong().color(ACCENT));
            ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                if ui.add(egui::Button::new(
                    RichText::new("Sign Out").size(12.0).color(TEXT_MUTED)
                ).fill(Color32::TRANSPARENT)).clicked() {
                    self.leave_room();
                    clear_saved_session();
                    self.user_session = None;
                    self.screen = Screen::Auth;
                }
                if let Some(ref u) = self.user_session {
                    ui.label(RichText::new(&u.username).strong().color(ACCENT).size(13.0));
                }
                if ui.add(egui::Button::new(
                    RichText::new("⚙ Settings").size(12.0).color(TEXT_MUTED)
                ).fill(Color32::TRANSPARENT)).clicked() {
                    self.show_settings = true;
                }
            });
        });

        ui.add(egui::Separator::default().spacing(8.0));

        let user_id = self.user_session.as_ref().map(|u| u.id.clone()).unwrap_or_default();
        let my_rooms: Vec<Room> = self.rooms_list.iter().filter(|r| r.host_id == user_id).cloned().collect();
        let other_rooms: Vec<Room> = self
            .rooms_list
            .iter()
            .filter(|r| {
                r.host_id != user_id
                    && !r.is_private
                    && self.room_counts.get(&r.id).copied().unwrap_or(0) > 0
            })
            .cloned()
            .collect();

        // Two columns (60/40 split with right padding so boxes don't touch window edge)
        let total_w = ui.available_width() - 10.0;
        let left_w = total_w * 0.58 - 6.0;
        let right_w = total_w * 0.42 - 6.0;

        ui.horizontal_top(|ui| {
            // ── LEFT COLUMN ──────────────────────────────────────────────
            ui.vertical(|ui| {
                ui.set_width(left_w);

                ui.horizontal(|ui| {
                    ui.label(RichText::new("Rooms").size(15.0).strong().color(TEXT_PRIMARY));
                    ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                        let refresh_lbl = if self.lobby_loading { "Refreshing…" } else { "⟳ Refresh" };
                        if ui.add(egui::Button::new(
                            RichText::new(refresh_lbl).size(12.0).color(TEXT_MUTED)
                        ).fill(Color32::TRANSPARENT)).clicked() {
                            self.load_public_rooms();
                        }
                    });
                });

                if let Some(ref err) = self.lobby_error.clone() {
                    ui.label(RichText::new(format!("⚠ {}", err)).color(Color32::from_rgb(255, 100, 100)).size(12.0));
                }
                ui.add_space(6.0);

                let mut room_to_join: Option<Room> = None;

                egui::ScrollArea::vertical().max_height(ui.available_height() - 4.0).show(ui, |ui| {
                    // — My Rooms —
                    ui.label(RichText::new("MY ROOMS").size(11.0).color(TEXT_SUBTLE).strong());
                    ui.add_space(4.0);

                    if my_rooms.is_empty() {
                        ui.label(RichText::new("You haven't created any rooms yet.").color(TEXT_MUTED).size(12.0));
                    } else {
                        for r in &my_rooms {
                            let rc = r.clone();
                            egui::Frame::none()
                                .fill(BG_CARD)
                                .stroke(Stroke::new(1.0_f32, BORDER_ACTIVE))
                                .inner_margin(Margin::same(10.0))
                                .rounding(4.0)
                                .show(ui, |ui| {
                                    ui.horizontal(|ui| {
                                        ui.vertical(|ui| {
                                            ui.horizontal(|ui| {
                                                ui.label(RichText::new(&r.name).strong().size(14.0).color(TEXT_PRIMARY));
                                                if r.is_private {
                                                    ui.label(RichText::new("🔒").size(11.0).color(TEXT_MUTED));
                                                }
                                            });
                                            let live_count = self.room_counts.get(&r.id).copied().unwrap_or(0);
                                            if live_count > 0 {
                                                ui.label(
                                                    RichText::new(format!("● {} listening", live_count))
                                                        .size(11.0)
                                                        .color(SUCCESS),
                                                );
                                            } else {
                                                ui.label(RichText::new("0 listeners").size(11.0).color(TEXT_MUTED));
                                            }
                                        });
                                        ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                                            if ui.add(egui::Button::new(
                                                RichText::new("Enter").color(Color32::WHITE).strong().size(12.0)
                                            ).fill(ACCENT)).clicked() {
                                                room_to_join = Some(rc);
                                            }
                                        });
                                    });
                                });
                            ui.add_space(4.0);
                        }
                    }

                    ui.add_space(10.0);
                    ui.add(egui::Separator::default().spacing(6.0));
                    ui.add_space(4.0);

                    // — Public / Explore Rooms —
                    ui.label(RichText::new("EXPLORE ROOMS").size(11.0).color(TEXT_SUBTLE).strong());
                    ui.add_space(4.0);

                    if other_rooms.is_empty() && !self.lobby_loading {
                        ui.label(RichText::new("No active public rooms right now.").color(TEXT_MUTED).size(12.0));
                    } else {
                        for r in &other_rooms {
                            let rc = r.clone();
                            let live_count = self.room_counts.get(&r.id).copied().unwrap_or(0);
                            egui::Frame::none()
                                .fill(Color32::from_rgb(18, 30, 24))
                                .stroke(Stroke::new(1.0_f32, Color32::from_rgb(42, 105, 72)))
                                .inner_margin(Margin::same(10.0))
                                .rounding(4.0)
                                .show(ui, |ui| {
                                    ui.horizontal(|ui| {
                                        ui.vertical(|ui| {
                                            ui.label(RichText::new(&r.name).strong().size(14.0).color(TEXT_PRIMARY));
                                            ui.label(
                                                RichText::new(format!("● {} listening", live_count))
                                                    .size(11.0)
                                                    .color(SUCCESS),
                                            );
                                        });
                                        ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                                            if ui.button(RichText::new("Join").size(12.0).color(TEXT_PRIMARY)).clicked() {
                                                room_to_join = Some(rc);
                                            }
                                        });
                                    });
                                });
                            ui.add_space(4.0);
                        }
                    }
                });

                if let Some(r) = room_to_join {
                    self.join_room(r);
                }
            });

            ui.add_space(12.0);

            // ── RIGHT COLUMN ─────────────────────────────────────────────
            ui.vertical(|ui| {
                ui.set_width(right_w);

                // Create Room
                ui.label(RichText::new("CREATE ROOM").size(11.0).color(TEXT_SUBTLE).strong());
                ui.add_space(4.0);
                egui::Frame::none()
                    .fill(BG_CARD)
                    .stroke(Stroke::new(1.0_f32, BORDER))
                    .inner_margin(Margin::same(14.0))
                    .rounding(4.0)
                    .show(ui, |ui| {
                        ui.label(RichText::new("Room Name").size(12.0).color(TEXT_MUTED));
                        ui.add_space(2.0);
                        ui.add(egui::TextEdit::singleline(&mut self.new_room_name).desired_width(f32::INFINITY));
                        ui.add_space(8.0);
                        ui.checkbox(&mut self.new_room_private, RichText::new("Private (password-protected)").size(12.0).color(TEXT_MUTED));
                        if self.new_room_private {
                            ui.add_space(4.0);
                            ui.label(RichText::new("Password").size(12.0).color(TEXT_MUTED));
                            ui.add(egui::TextEdit::singleline(&mut self.new_room_password).password(true).desired_width(f32::INFINITY));
                        }
                        ui.add_space(10.0);
                        let create_btn = egui::Button::new(
                            RichText::new("Create & Host").color(Color32::WHITE).strong().size(13.0)
                        )
                        .fill(ACCENT)
                        .min_size(Vec2::new(ui.available_width(), 32.0));
                        if ui.add(create_btn).clicked() && !self.new_room_name.trim().is_empty() {
                            self.create_room_action();
                        }
                    });

                ui.add_space(14.0);

                // Join by ID
                ui.label(RichText::new("JOIN BY ID").size(11.0).color(TEXT_SUBTLE).strong());
                ui.add_space(4.0);
                egui::Frame::none()
                    .fill(BG_CARD)
                    .stroke(Stroke::new(1.0_f32, BORDER))
                    .inner_margin(Margin::same(14.0))
                    .rounding(4.0)
                    .show(ui, |ui| {
                        ui.label(RichText::new("Room UUID or invite link").size(12.0).color(TEXT_MUTED));
                        ui.add_space(2.0);
                        ui.add(egui::TextEdit::singleline(&mut self.direct_room_id).desired_width(f32::INFINITY));
                        ui.add_space(6.0);
                        ui.label(RichText::new("Password (if private)").size(12.0).color(TEXT_MUTED));
                        ui.add_space(2.0);
                        ui.add(egui::TextEdit::singleline(&mut self.direct_room_password).password(true).desired_width(f32::INFINITY));
                        ui.add_space(10.0);
                        let join_btn = egui::Button::new(
                            RichText::new("Connect to Room").size(13.0).color(TEXT_PRIMARY)
                        )
                        .min_size(Vec2::new(ui.available_width(), 32.0));
                        if ui.add(join_btn).clicked() && !self.direct_room_id.trim().is_empty() {
                            self.join_by_id_action();
                        }
                    });
            });
        });
    }

    fn create_room_action(&mut self) {
        let Some(ref u) = self.user_session else { return; };
        let sb = self.supabase.clone();
        let token = u.access_token.clone();
        let host_id = u.id.clone();
        let name = self.new_room_name.trim().to_string();
        let is_private = self.new_room_private;
        let pwd = if is_private { Some(self.new_room_password.clone()) } else { None };

        let (tx, rx) = crossbeam_channel::bounded(1);
        tokio::spawn(async move {
            let res = sb.create_room(&token, &host_id, &name, is_private, pwd.as_deref()).await;
            let _ = tx.send(res);
        });

        self.rx_room_action = Some(rx);
    }

    fn join_by_id_action(&mut self) {
        let Some(ref u) = self.user_session else { return; };
        let sb = self.supabase.clone();
        let token = u.access_token.clone();

        // Accept a full syncytm.netlify.app/room/<id> link or a bare UUID
        let raw = self.direct_room_id.trim().to_string();
        let room_id = if let Some(idx) = raw.find("/room/") {
            raw[idx + "/room/".len()..].trim_matches('/').to_string()
        } else {
            raw
        };

        let (tx, rx) = crossbeam_channel::bounded(1);
        tokio::spawn(async move {
            let res = sb.get_room(&token, &room_id).await;
            let _ = tx.send(res);
        });

        self.rx_room_action = Some(rx);
    }

    fn leave_room(&mut self) {
        self.resolve_gen = self.resolve_gen.wrapping_add(1);
        self.is_resolving_track = false;
        self.seeking_pos = None;
        self.audio.stop();
        self.discord.clear();
        self.last_discord_snapshot = None;
        self.resolve_started_at = None;
        if let Some(ref rt) = self.realtime {
            rt.close();
        }
        self.realtime = None;
        self.current_room = None;
        self.auto_resync_at = None;
        self.auto_resync_remaining = 0;
        self.is_acting_host = false;
        self.active_host_id = None;
        self.acting_host_name = None;
        self.peers.clear();
        self.song_requests.clear();
        self.chat_messages.clear();
        self.queue.clear();
        self.current_video = None;
        self.infinite_queue = false;
        self.is_fetching_infinite = false;
        self.infinite_auto_play_pending = false;
        self.infinite_excluded_ids.clear();
        self.rx_infinite_rec = None;
        self.is_playing = false;
        self.prefetch_cache.clear();
        self.prefetching_id = None;
        self.screen = Screen::Lobby;
        self.sync_status_toast = Some(("Left room".to_string(), Instant::now()));
        self.load_public_rooms();
    }

    fn join_room(&mut self, room: Room) {
        let Some(ref u) = self.user_session else { return; };
        self.is_host = room.host_id == u.id;
        self.is_acting_host = false;
        self.active_host_id = Some(room.host_id.clone());
        self.acting_host_name = None;
        self.queue = room.queue.clone();
        self.current_video = room.current_video.clone();
        if self.current_video.is_none() && !self.queue.is_empty() {
            self.current_video = Some(self.queue[0].clone());
        }
        self.is_playing = room.is_playing;
        self.infinite_queue = room.infinite_queue;
        self.is_fetching_infinite = false;
        self.infinite_auto_play_pending = false;
        self.infinite_excluded_ids.clear();
        self.rx_infinite_rec = None;
        self.remote_users = room.remote_users.iter().cloned().collect();
        self.peers.clear();

        if let Some(ref v) = self.current_video {
            if let Some(dur) = v.duration_sec {
                self.track_duration_sec = dur;
            }
        }

        let initial_progress = room.progress.unwrap_or(0.0);
        let rt = RealtimeClient::new(room.id.clone(), u.clone());
        self.realtime = Some(rt);
        let room_name = room.name.clone();
        self.current_room = Some(room);
        self.update_host_status();
        self.screen = Screen::Room;
        self.sync_status_toast = Some((format!("✓ Joined room: {}", room_name), Instant::now()));
        self.chat_messages.clear();
        self.song_requests.clear();
        self.seeking_pos = None;
        self.last_seek_time = Instant::now();
        self.last_discord_update = Instant::now();

        if let Some(v) = self.current_video.clone() {
            let is_play = self.is_playing;
            self.spawn_track_resolve(v, initial_progress, is_play);
        }
        self.sync_discord_presence(true);
    }

    fn ui_room(&mut self, ui: &mut egui::Ui) {
        if self.current_room.is_none() {
            return;
        }
        let room_name = self.current_room.as_ref().map(|r| r.name.clone()).unwrap_or_default();

        // 1. COMPACT TOP HEADER BAR
        ui.horizontal(|ui| {
            ui.label(RichText::new(&room_name).strong().size(18.0).color(TEXT_PRIMARY));
            ui.add_space(4.0);

            // Role badge
            if self.is_host && !self.is_acting_host {
                ui.label(
                    RichText::new(" HOST ")
                        .background_color(ACCENT)
                        .color(Color32::WHITE)
                        .strong()
                        .size(10.0),
                );
            } else if self.is_acting_host {
                ui.label(
                    RichText::new(" ACTING HOST ")
                        .background_color(WARNING)
                        .color(Color32::BLACK)
                        .strong()
                        .size(10.0),
                );
            } else if self.has_controls() {
                ui.label(
                    RichText::new(" REMOTE ")
                        .background_color(INFO)
                        .color(Color32::BLACK)
                        .strong()
                        .size(10.0),
                );
            } else {
                ui.label(
                    RichText::new(" LISTENER ")
                        .background_color(BORDER)
                        .color(TEXT_MUTED)
                        .size(10.0),
                );
            }

            // Connection badge
            let is_conn = self.realtime.as_ref().is_some_and(|r| r.is_connected());
            if is_conn {
                ui.label(RichText::new(" Connected ").background_color(SUCCESS).color(Color32::BLACK).size(10.0));
            } else {
                ui.label(RichText::new(" Connecting… ").background_color(WARNING).color(Color32::BLACK).size(10.0));
            }

            ui.label(RichText::new(format!("· {} online", self.peers.len() + 1)).color(TEXT_MUTED).size(12.0));

            ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                if ui.add(egui::Button::new(
                    RichText::new("Leave Room").size(12.0).color(TEXT_MUTED)
                ).fill(Color32::TRANSPARENT)).clicked() {
                    self.leave_room();
                }

                if ui.add(egui::Button::new(
                    RichText::new("⚙ Settings").size(12.0).color(TEXT_MUTED)
                ).fill(Color32::TRANSPARENT)).clicked() {
                    self.show_settings = true;
                }

                if !self.is_host
                    && ui.add(egui::Button::new(
                        RichText::new("⚡ Resync").strong().size(12.0).color(INFO)
                    ).fill(Color32::TRANSPARENT)).clicked() {
                        self.trigger_resync();
                    }

                // Copy invite link
                if let Some(ref r) = self.current_room.clone() {
                    let link = format!("https://syncytm.netlify.app/room/{}", r.id);
                    if ui.add(egui::Button::new(
                        RichText::new("🔗 Copy Link").size(12.0).color(INFO)
                    ).fill(Color32::TRANSPARENT)).clicked() {
                        ui.output_mut(|o| o.copied_text = link);
                        self.sync_status_toast = Some(("✓ Room link copied to clipboard!".to_string(), Instant::now()));
                    }
                }
            });
        });

        // Toast / acting host notice
        if self.is_acting_host {
            ui.label(
                RichText::new("🛡  Main host is away — host duties temporarily assigned to YOU.")
                    .color(WARNING)
                    .size(11.0),
            );
        } else if let Some(ref name) = self.acting_host_name.clone() {
            ui.label(
                RichText::new(format!("🛡  Main host is away — duties temporarily assigned to {}.", name))
                    .color(WARNING)
                    .size(11.0),
            );
        }

        if let Some((ref msg, time)) = self.sync_status_toast.clone() {
            if time.elapsed() < Duration::from_secs(4) {
                ui.label(RichText::new(msg).color(INFO).size(11.0));
            }
        }

        ui.add(egui::Separator::default().spacing(6.0));

        // 2. NOW PLAYING PANEL
        egui::Frame::none()
            .fill(BG_PANEL)
            .stroke(Stroke::new(1.0_f32, BORDER_ACTIVE))
            .inner_margin(Margin::same(12.0))
            .rounding(4.0)
            .show(ui, |ui| {
                ui.horizontal(|ui| {
                    // Larger 1:1 album cover thumbnail on the left
                    let thumb_url = self
                        .current_video
                        .as_ref()
                        .and_then(|v| resolve_thumbnail_url(&v.id, v.thumbnail.as_deref()));
                    self.draw_thumbnail(ui, thumb_url.as_deref(), Vec2::new(100.0, 100.0));
                    ui.add_space(10.0);

                    // Right column: Title/Controls on top, full-width aligned playback head on bottom
                    ui.vertical(|ui| {
                        ui.horizontal(|ui| {
                            ui.vertical(|ui| {
                                let title   = self.current_video.as_ref().map(|v| v.title.as_str()).unwrap_or("No song playing");
                                let channel = self.current_video.as_ref().map(|v| v.channel.as_str()).unwrap_or("Queue a song to start listening");
                                ui.label(RichText::new(title).strong().size(15.0).color(TEXT_PRIMARY));
                                ui.label(RichText::new(channel).size(12.0).color(TEXT_MUTED));
                            });

                            ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                                let mut vol = self.audio.get_volume() * 100.0;
                                let vol_resp = ui
                                    .scope(|ui| {
                                        ui.spacing_mut().slider_width = 75.0;
                                        ui.add(egui::Slider::new(&mut vol, 0.0_f32..=100.0_f32).text("").show_value(false))
                                    })
                                    .inner;
                                if vol_resp.changed() {
                                    let clamped = (vol / 100.0).clamp(0.0, 1.0);
                                    self.audio.set_volume(clamped);
                                    self.settings.volume = clamped;
                                }
                                if vol_resp.drag_stopped() || (vol_resp.changed() && !vol_resp.dragged()) {
                                    save_settings(&self.settings);
                                }
                                ui.label(RichText::new("Vol").size(11.0).color(TEXT_MUTED));

                                let can_control = self.has_controls();
                                if can_control {
                                    if ui.add(egui::Button::new(RichText::new("⏭").size(16.0)).fill(Color32::TRANSPARENT)).clicked() {
                                        self.next_track();
                                    }

                                    let play_icon = if self.is_playing { "⏸" } else { "▶" };
                                    if ui.add(egui::Button::new(RichText::new(play_icon).strong().size(18.0)).fill(Color32::TRANSPARENT)).clicked() {
                                        self.is_playing = !self.is_playing;
                                        if self.is_playing {
                                            self.audio.resume();
                                            if let Some(ref rt) = self.realtime {
                                                rt.send(SyncData::Play { time: Some(self.audio.get_time_sec()) });
                                            }
                                        } else {
                                            self.audio.pause();
                                            if let Some(ref rt) = self.realtime {
                                                rt.send(SyncData::Pause);
                                            }
                                        }
                                        self.sync_discord_presence(true);
                                    }

                                    if ui.add(egui::Button::new(RichText::new("⏮").size(16.0)).fill(Color32::TRANSPARENT)).clicked() {
                                        self.prev_track();
                                    }
                                }
                            });
                        });

                        ui.add_space(10.0);

                        // Full-width aligned playback head
                        let dur_sec = self.track_duration_sec.max(1.0);
                        let current_sec = self.audio.get_time_sec().clamp(0.0, dur_sec);
                        let mut seek_pos = self.seeking_pos.unwrap_or(current_sec);
                        let can_control = self.has_controls();

                        ui.horizontal(|ui| {
                            ui.label(RichText::new(format_duration(seek_pos)).size(11.0).color(TEXT_MUTED));
                            let slider_w = (ui.available_width() - 48.0).max(120.0);
                            let slider_resp = ui
                                .scope(|ui| {
                                    ui.spacing_mut().slider_width = slider_w;
                                    ui.add_enabled(
                                        can_control,
                                        egui::Slider::new(&mut seek_pos, 0.0_f64..=dur_sec)
                                            .show_value(false)
                                            .trailing_fill(true),
                                    )
                                })
                                .inner;
                            if can_control {
                                if slider_resp.dragged() {
                                    self.seeking_pos = Some(seek_pos);
                                } else if slider_resp.drag_stopped() || slider_resp.changed() {
                                    self.seeking_pos = None;
                                    self.last_seek_time = Instant::now();
                                    self.audio.seek(seek_pos);
                                    if let Some(ref rt) = self.realtime {
                                        rt.send(SyncData::Seek { time: seek_pos });
                                    }
                                    self.sync_discord_presence(true);
                                }
                            } else {
                                self.seeking_pos = None;
                            }
                            ui.label(RichText::new(format_duration(dur_sec)).size(11.0).color(TEXT_MUTED));
                        });
                    });
                });
            });

        ui.add_space(6.0);

        // 3. TAB BAR (styled)
        let req_badge = if !self.song_requests.is_empty() && self.is_host {
            format!("Queue ({}) [{}⚑]", self.queue.len(), self.song_requests.len())
        } else {
            format!("Queue ({})", self.queue.len())
        };

        ui.horizontal(|ui| {
            let tabs: &[(&str, RoomTab)] = &[
                (&req_badge, RoomTab::Queue),
                ("Search & Add", RoomTab::Search),
                (&format!("Chat ({})", self.chat_messages.len()), RoomTab::Chat),
                (&format!("Listeners ({})", self.peers.len() + 1), RoomTab::Listeners),
            ];

            for (label, tab_variant) in tabs.iter() {
                let is_active = std::mem::discriminant(&self.active_tab) == std::mem::discriminant(tab_variant);
                let btn = if is_active {
                    egui::Button::new(
                        RichText::new(*label).size(12.5).strong().color(Color32::WHITE),
                    )
                    .fill(ACCENT)
                    .rounding(4.0)
                } else {
                    egui::Button::new(
                        RichText::new(*label).size(12.5).color(TEXT_MUTED),
                    )
                    .fill(Color32::TRANSPARENT)
                    .rounding(4.0)
                };

                if ui.add(btn).clicked() {
                    match tab_variant {
                        RoomTab::Queue     => self.active_tab = RoomTab::Queue,
                        RoomTab::Search    => self.active_tab = RoomTab::Search,
                        RoomTab::Chat      => self.active_tab = RoomTab::Chat,
                        RoomTab::Listeners => self.active_tab = RoomTab::Listeners,
                    }
                }
            }
        });

        ui.add(egui::Separator::default().spacing(4.0));
        ui.add_space(4.0);

        match self.active_tab {
            RoomTab::Queue     => self.ui_tab_queue(ui),
            RoomTab::Search    => self.ui_tab_search(ui),
            RoomTab::Chat      => self.ui_tab_chat(ui),
            RoomTab::Listeners => self.ui_tab_listeners(ui),
        }
    }

    fn ui_tab_queue(&mut self, ui: &mut egui::Ui) {
        // Pending Song Requests (Host only)
        if self.is_host && !self.song_requests.is_empty() {
            egui::Frame::none()
                .fill(BG_CARD)
                .stroke(Stroke::new(1.0_f32, WARNING))
                .inner_margin(Margin::same(8.0))
                .rounding(4.0)
                .show(ui, |ui| {
                    ui.label(RichText::new("📩 Pending Song Requests").strong().size(13.0).color(WARNING));
                    ui.add_space(4.0);

                    let mut req_to_accept = None;
                    let mut req_to_decline = None;

                    for req in &self.song_requests {
                        ui.horizontal(|ui| {
                            ui.vertical(|ui| {
                                ui.label(RichText::new(&req.video.title).strong().size(12.0).color(TEXT_PRIMARY));
                                ui.label(RichText::new(format!("Requested by {}", req.requester)).size(11.0).color(TEXT_MUTED));
                            });
                            ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                                if ui.add(egui::Button::new(RichText::new("✕ Decline").size(11.0).color(Color32::from_rgb(255, 100, 100))).fill(Color32::TRANSPARENT)).clicked() {
                                    req_to_decline = Some(req.id);
                                }
                                if ui.add(egui::Button::new(RichText::new("✓ Accept").size(11.0).color(SUCCESS).strong()).fill(Color32::TRANSPARENT)).clicked() {
                                    req_to_accept = Some(req.clone());
                                }
                            });
                        });
                    }

                    if let Some(req) = req_to_accept {
                        self.song_requests.retain(|r| r.id != req.id);
                        self.queue.push(req.video.clone());
                        let title = req.video.title.clone();
                        if let Some(ref rt) = self.realtime {
                            rt.send(SyncData::QueueAdd { video: req.video });
                        }
                        self.sync_status_toast = Some((format!("✓ Approved request: {}", title), Instant::now()));
                    }
                    if let Some(id) = req_to_decline {
                        self.song_requests.retain(|r| r.id != id);
                        self.sync_status_toast = Some(("Declined song request".to_string(), Instant::now()));
                    }
                });
            ui.add_space(6.0);
        }

        ui.horizontal(|ui| {
            ui.label(RichText::new("Upcoming Tracks").strong().size(14.0).color(TEXT_PRIMARY));
            if !self.has_controls() && self.infinite_queue {
                ui.label(RichText::new("∞ Infinite").size(11.0).color(ACCENT).strong());
            }
            ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                if self.has_controls()
                    && !self.queue.is_empty()
                    && ui.add(egui::Button::new(RichText::new("Clear Queue").size(12.0).color(TEXT_MUTED)).fill(Color32::TRANSPARENT)).clicked() {
                        self.queue.clear();
                        if let Some(ref rt) = self.realtime {
                            rt.send(SyncData::QueueClear);
                        }
                        self.sync_status_toast = Some(("Queue cleared".to_string(), Instant::now()));
                    }
                if self.has_controls() {
                    let inf_label = if self.is_fetching_infinite {
                        "∞ Adding..."
                    } else if self.infinite_queue {
                        "∞ Infinite: ON"
                    } else {
                        "∞ Infinite"
                    };
                    let btn = egui::Button::new(
                        RichText::new(inf_label)
                            .size(12.0)
                            .color(if self.infinite_queue { ACCENT } else { TEXT_MUTED })
                            .strong()
                    )
                    .fill(if self.infinite_queue { BG_ACTIVE } else { Color32::TRANSPARENT })
                    .stroke(Stroke::new(1.0_f32, if self.infinite_queue { BORDER_ACTIVE } else { BORDER }));
                    if ui.add(btn).on_hover_text("Auto-adds the closest matching songs based on the whole queue").clicked() {
                        self.toggle_infinite_queue();
                    }
                }
            });
        });
        ui.add_space(4.0);

        if self.queue.is_empty() {
            ui.label(RichText::new("Queue is empty — search for a song to get started!").color(TEXT_MUTED).size(12.0));
            return;
        }

        let mut item_to_play   = None;
        let mut item_to_remove = None;

        egui::ScrollArea::vertical().show(ui, |ui| {
            for (idx, song) in self.queue.iter().enumerate() {
                let is_current = self.current_video.as_ref().is_some_and(|c| {
                    (!c.id.is_empty() && c.id == song.id)
                        || (!c.title.is_empty() && c.title == song.title)
                        || (c.queue_item_id.is_some() && c.queue_item_id == song.queue_item_id)
                });

                let frame_res = egui::Frame::none()
                    .fill(if is_current { BG_ACTIVE } else { BG_CARD })
                    .stroke(Stroke::new(if is_current { 1.5_f32 } else { 1.0_f32 }, if is_current { BORDER_ACTIVE } else { BORDER }))
                    .inner_margin(Margin::same(8.0))
                    .rounding(4.0)
                    .show(ui, |ui| {
                        ui.set_width(ui.available_width());
                        ui.horizontal(|ui| {
                            if is_current {
                                ui.label(RichText::new("▶").color(ACCENT).strong());
                            } else {
                                ui.label(RichText::new(format!("#{}", idx + 1)).color(TEXT_SUBTLE).size(11.0));
                            }
                            ui.vertical(|ui| {
                                ui.label(
                                    RichText::new(&song.title)
                                        .strong()
                                        .size(13.0)
                                        .color(if is_current { Color32::WHITE } else { TEXT_PRIMARY }),
                                );
                                ui.horizontal(|ui| {
                                    ui.label(RichText::new(&song.channel).size(11.0).color(TEXT_MUTED));
                                    if song.added_by_infinite == Some(true) {
                                        ui.label(RichText::new("• ∞ Auto").size(10.5).color(ACCENT));
                                    }
                                });
                            });

                            if self.has_controls() {
                                ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                                    if ui.add(egui::Button::new(RichText::new("✕").size(11.0).color(TEXT_MUTED)).fill(Color32::TRANSPARENT)).clicked() {
                                        item_to_remove = Some(song.id.clone());
                                    }
                                });
                            }
                        });
                    });

                // Clicking the song card plays the song if host/controller and not already playing
                if self.has_controls() && !is_current {
                    let card_id = ui.make_persistent_id(format!("q_card_{}_{}", idx, song.id));
                    let card_resp = ui.interact(frame_res.response.rect, card_id, egui::Sense::click());
                    if card_resp.hovered() {
                        ui.ctx().set_cursor_icon(egui::CursorIcon::PointingHand);
                        ui.painter().rect_stroke(
                            frame_res.response.rect,
                            4.0,
                            Stroke::new(1.0_f32, ACCENT),
                        );
                    }
                    if card_resp.clicked() && item_to_remove.is_none() {
                        item_to_play = Some(song.clone());
                    }
                }

                ui.add_space(3.0);
            }
        });

        if let Some(song) = item_to_play {
            self.play_video_local_and_broadcast(song);
        }
        if let Some(id) = item_to_remove {
            let removed_title = self
                .queue
                .iter()
                .find(|s| s.id == id)
                .map(|s| s.title.clone())
                .unwrap_or_else(|| "Track".to_string());
            self.queue.retain(|s| s.id != id);
            if let Some(ref rt) = self.realtime {
                rt.send(SyncData::QueueRemove { item_id: id });
            }
            self.sync_status_toast = Some((format!("Removed from queue: {}", removed_title), Instant::now()));
        }
    }

    fn ui_tab_search(&mut self, ui: &mut egui::Ui) {
        // Search bar row
        ui.horizontal(|ui| {
            let resp = ui.add(
                egui::TextEdit::singleline(&mut self.search_query)
                    .desired_width(ui.available_width() - 90.0)
                    .hint_text("Search YouTube…"),
            );
            let enter_pressed = resp.lost_focus() && ui.input(|i| i.key_pressed(egui::Key::Enter));

            let search_lbl = if self.is_searching { "Searching…" } else { "Search" };
            let do_search = ui.add(
                egui::Button::new(RichText::new(search_lbl).color(Color32::WHITE).strong().size(13.0))
                    .fill(ACCENT)
                    .min_size(Vec2::new(80.0, 28.0)),
            ).clicked() || enter_pressed;

            if do_search && !self.search_query.trim().is_empty() && !self.is_searching {
                let yt = self.youtube.clone();
                let q = self.search_query.trim().to_string();
                self.is_searching = true;
                let (tx, rx) = crossbeam_channel::bounded(1);
                tokio::spawn(async move {
                    let res = yt.search(&q).await;
                    let _ = tx.send(res);
                });
                self.rx_search = Some(rx);
            }
        });

        ui.add_space(6.0);

        // Import URL collapsible
        ui.collapsing(RichText::new("Import by YouTube URL").size(12.0).color(TEXT_MUTED), |ui| {
            ui.horizontal(|ui| {
                ui.add(egui::TextEdit::singleline(&mut self.direct_import_url)
                    .desired_width(ui.available_width() - 90.0)
                    .hint_text("YouTube video or playlist URL"));
                let import_lbl = if self.is_importing { "Importing…" } else { "Import" };
                if ui.button(import_lbl).clicked() && !self.direct_import_url.trim().is_empty() && !self.is_importing {
                    let yt = self.youtube.clone();
                    let url = self.direct_import_url.trim().to_string();
                    let (tx, rx) = crossbeam_channel::bounded(1);
                    self.is_importing = true;
                    tokio::spawn(async move {
                        let res = yt.fetch_playlist(&url).await;
                        let _ = tx.send(res);
                    });
                    self.rx_import = Some(rx);
                    self.direct_import_url.clear();
                }
            });
        });

        ui.add_space(4.0);

        if self.is_searching {
            ui.label(RichText::new("Searching YouTube…").color(INFO).size(12.0));
        }

        let mut video_to_queue   = None;
        let mut video_to_request = None;
        let has_ctrl = self.has_controls();

        let search_items = self.search_results.clone();
        egui::ScrollArea::vertical().show(ui, |ui| {
            for video in &search_items {
                egui::Frame::none()
                    .fill(BG_CARD)
                    .stroke(Stroke::new(1.0_f32, BORDER))
                    .inner_margin(Margin::same(8.0))
                    .rounding(4.0)
                    .show(ui, |ui| {
                        ui.horizontal(|ui| {
                            let thumb_url = resolve_thumbnail_url(&video.id, video.thumbnail.as_deref());
                            self.draw_thumbnail(ui, thumb_url.as_deref(), Vec2::new(64.0, 36.0));
                            ui.add_space(6.0);
                            ui.vertical(|ui| {
                                ui.label(RichText::new(&video.title).strong().size(13.0).color(TEXT_PRIMARY));
                                ui.label(RichText::new(&video.channel).size(11.0).color(TEXT_MUTED));
                            });
                            ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                                if has_ctrl {
                                    if ui.add(egui::Button::new(RichText::new("+ Add to Queue").size(11.0).color(Color32::WHITE).strong()).fill(ACCENT)).clicked() {
                                        video_to_queue = Some(video.clone());
                                    }
                                } else {
                                    if ui.add(egui::Button::new(RichText::new("📨 Request").size(11.0).color(Color32::BLACK).strong()).fill(WARNING)).clicked() {
                                        video_to_request = Some(video.clone());
                                    }
                                }
                            });
                        });
                    });
                ui.add_space(3.0);
            }
        });

        if let Some(v) = video_to_queue {
            self.queue.push(v.clone());
            let title = v.title.clone();
            if let Some(ref rt) = self.realtime {
                rt.send(SyncData::QueueAdd { video: v });
            }
            self.sync_status_toast = Some((format!("✓ Added to queue: {}", title), Instant::now()));
        }
        if let Some(v) = video_to_request {
            if let Some(ref rt) = self.realtime {
                rt.send(SyncData::RequestSong { video: v.clone() });
                self.sync_status_toast = Some((format!("✓ Requested: {}", v.title), Instant::now()));
            }
        }
    }

    fn ui_tab_chat(&mut self, ui: &mut egui::Ui) {
        egui::ScrollArea::vertical()
            .max_height(ui.available_height() - 46.0)
            .stick_to_bottom(true)
            .show(ui, |ui| {
                for msg in &self.chat_messages {
                    ui.horizontal_wrapped(|ui| {
                        ui.label(RichText::new(&msg.timestamp).size(10.0).color(TEXT_SUBTLE));
                        ui.label(RichText::new(format!("{}:", msg.user)).strong().size(12.0).color(ACCENT));
                        ui.label(RichText::new(&msg.text).size(12.0).color(TEXT_PRIMARY));
                    });
                }
            });

        ui.add(egui::Separator::default().spacing(4.0));

        ui.horizontal(|ui| {
            let resp = ui.add(
                egui::TextEdit::singleline(&mut self.new_chat_text)
                    .desired_width(ui.available_width() - 70.0)
                    .hint_text("Type a message…"),
            );
            let send_btn = ui.add(
                egui::Button::new(RichText::new("Send").color(Color32::WHITE).strong().size(12.0))
                    .fill(ACCENT)
                    .min_size(Vec2::new(60.0, 28.0)),
            );

            if (send_btn.clicked() || (resp.lost_focus() && ui.input(|i| i.key_pressed(egui::Key::Enter))))
                && !self.new_chat_text.trim().is_empty()
            {
                let text = self.new_chat_text.trim().to_string();
                let username = self.user_session.as_ref().map(|u| u.username.clone()).unwrap_or_else(|| "Me".to_string());

                self.chat_messages.push(ChatMessage {
                    id: SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_millis() as u64,
                    user: username,
                    text: text.clone(),
                    timestamp: chrono_now_time(),
                });

                if let Some(ref rt) = self.realtime {
                    rt.send(SyncData::Chat { payload: text });
                }

                self.new_chat_text.clear();
            }
        });
    }

    fn ui_tab_listeners(&mut self, ui: &mut egui::Ui) {
        ui.label(RichText::new("CONNECTED LISTENERS").size(11.0).color(TEXT_SUBTLE).strong());
        ui.add_space(6.0);

        // "You" row
        if let Some(ref u) = self.user_session.clone() {
            let is_main_host = self.current_room.as_ref().map(|r| r.host_id == u.id).unwrap_or(false);
            egui::Frame::none()
                .fill(BG_CARD)
                .stroke(Stroke::new(1.0_f32, BORDER))
                .inner_margin(Margin::same(10.0))
                .rounding(4.0)
                .show(ui, |ui| {
                    ui.set_width(ui.available_width());
                    ui.horizontal(|ui| {
                        ui.label(RichText::new(&u.username).strong().size(13.0).color(TEXT_PRIMARY));
                        ui.label(RichText::new(&u.email).size(11.0).color(TEXT_MUTED));

                        if is_main_host {
                            ui.label(RichText::new(" HOST ").background_color(ACCENT).color(Color32::WHITE).size(10.0));
                        } else if self.is_acting_host {
                            ui.label(RichText::new(" ACTING HOST ").background_color(WARNING).color(Color32::BLACK).size(10.0));
                        } else if self.remote_users.contains(&u.email) {
                            ui.label(RichText::new(" REMOTE ").background_color(INFO).color(Color32::BLACK).size(10.0));
                        }

                        ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                            ui.label(RichText::new("(You)").size(11.0).color(TEXT_SUBTLE));
                        });
                    });
                });
            ui.add_space(3.0);
        }

        let mut toggle_remote = None;

        let peers_snapshot: Vec<_> = self.peers.to_vec();
        for peer in &peers_snapshot {
            let is_main_host = self.current_room.as_ref().map(|r| r.host_id == peer.peer_id).unwrap_or(false);
            let is_acting    = self.active_host_id.as_ref().map(|id| id == &peer.peer_id && !is_main_host).unwrap_or(false);
            let has_remote   = self.remote_users.contains(&peer.user_email);

            egui::Frame::none()
                .fill(BG_CARD)
                .stroke(Stroke::new(1.0_f32, BORDER))
                .inner_margin(Margin::same(10.0))
                .rounding(4.0)
                .show(ui, |ui| {
                    ui.set_width(ui.available_width());
                    ui.horizontal(|ui| {
                        ui.label(RichText::new(&peer.username).strong().size(13.0).color(TEXT_PRIMARY));
                        ui.label(RichText::new(&peer.user_email).size(11.0).color(TEXT_MUTED));

                        if is_main_host {
                            ui.label(RichText::new(" HOST ").background_color(ACCENT).color(Color32::WHITE).size(10.0));
                        } else if is_acting {
                            ui.label(RichText::new(" ACTING HOST ").background_color(WARNING).color(Color32::BLACK).size(10.0));
                        } else if has_remote {
                            ui.label(RichText::new(" REMOTE ").background_color(INFO).color(Color32::BLACK).size(10.0));
                        }

                        if self.is_host {
                            ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                                let label = if has_remote { "Revoke Remote" } else { "Grant Remote" };
                                if ui.button(RichText::new(label).size(11.0).color(TEXT_MUTED)).clicked() {
                                    toggle_remote = Some((peer.user_email.clone(), !has_remote));
                                }
                            });
                        }
                    });
                });
            ui.add_space(3.0);
        }

        if let Some((target_email, val)) = toggle_remote {
            if val {
                self.remote_users.insert(target_email.clone());
            } else {
                self.remote_users.remove(&target_email);
            }
            if let Some(ref rt) = self.realtime {
                rt.send(SyncData::GrantRemote { target_email, value: val });
            }
        }
    }

    fn draw_thumbnail(&mut self, ui: &mut egui::Ui, url: Option<&str>, size: Vec2) {
        let (rect, _) = ui.allocate_exact_size(size, egui::Sense::hover());
        let tex_info = url.and_then(|u| self.thumbnails.get_or_fetch(u));
        if let Some((id, [tw, th])) = tex_info {
            let uv = if tw > 0 && th > 0 && size.y > 0.0 {
                let tex_aspect = tw as f32 / th as f32;
                let box_aspect = size.x / size.y;
                if tex_aspect > box_aspect {
                    let w = box_aspect / tex_aspect;
                    let pad = (1.0 - w) * 0.5;
                    egui::Rect::from_min_max(egui::pos2(pad, 0.0), egui::pos2(1.0 - pad, 1.0))
                } else {
                    let h = tex_aspect / box_aspect;
                    let pad = (1.0 - h) * 0.5;
                    egui::Rect::from_min_max(egui::pos2(0.0, pad), egui::pos2(1.0, 1.0 - pad))
                }
            } else {
                egui::Rect::from_min_max(egui::pos2(0.0, 0.0), egui::pos2(1.0, 1.0))
            };
            ui.painter().image(id, rect, uv, Color32::WHITE);
            ui.painter().rect_stroke(rect, 4.0, Stroke::new(1.0_f32, BORDER));
        } else {
            ui.painter().rect_filled(rect, 4.0, BG_BASE);
            ui.painter().rect_stroke(rect, 4.0, Stroke::new(1.0_f32, BORDER));
            ui.painter().text(
                rect.center(),
                egui::Align2::CENTER_CENTER,
                "♪",
                egui::FontId::proportional(16.0),
                TEXT_SUBTLE,
            );
        }
    }

    fn ui_update_banner(&mut self, ctx: &egui::Context) {
        if self.update_banner_dismissed {
            return;
        }
        let show = matches!(
            self.update_status,
            UpdateStatus::Available { .. } | UpdateStatus::Downloading { .. } | UpdateStatus::Restarting
        );
        if !show {
            return;
        }

        let mut start_download: Option<(String, Option<String>, Option<String>)> = None;
        let mut dismiss = false;

        egui::TopBottomPanel::top("app_update_banner")
            .frame(
                egui::Frame::none()
                    .fill(BG_ACTIVE)
                    .stroke(Stroke::new(1.0_f32, ACCENT))
                    .inner_margin(Margin::symmetric(16.0, 8.0)),
            )
            .show(ctx, |ui| {
                ui.horizontal(|ui| {
                    match &self.update_status {
                        UpdateStatus::Available {
                            version,
                            zip_url,
                            setup_url,
                            ..
                        } => {
                            ui.label(
                                RichText::new(format!(
                                    "🚀 Update available: v{} (current v{})",
                                    version,
                                    updater::current_version()
                                ))
                                .strong()
                                .size(12.0)
                                .color(TEXT_PRIMARY),
                            );
                            ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                                if ui
                                    .add(
                                        egui::Button::new(
                                            RichText::new("Later").size(11.0).color(TEXT_MUTED),
                                        )
                                        .fill(Color32::TRANSPARENT),
                                    )
                                    .clicked()
                                {
                                    dismiss = true;
                                }
                                if ui
                                    .add(
                                        egui::Button::new(
                                            RichText::new("Update Now")
                                                .size(11.5)
                                                .strong()
                                                .color(Color32::WHITE),
                                        )
                                        .fill(ACCENT),
                                    )
                                    .clicked()
                                {
                                    start_download = Some((
                                        version.clone(),
                                        zip_url.clone(),
                                        setup_url.clone(),
                                    ));
                                }
                            });
                        }
                        UpdateStatus::Downloading {
                            version,
                            progress_pct,
                        } => {
                            ui.spinner();
                            ui.label(
                                RichText::new(format!("Downloading v{}…", version))
                                    .size(12.0)
                                    .color(TEXT_PRIMARY),
                            );
                            ui.add(
                                egui::ProgressBar::new(*progress_pct)
                                    .desired_width(180.0)
                                    .text(format!("{:.0}%", progress_pct * 100.0)),
                            );
                        }
                        UpdateStatus::Restarting => {
                            ui.spinner();
                            ui.label(
                                RichText::new("Installing update & restarting…")
                                    .size(12.0)
                                    .color(SUCCESS),
                            );
                        }
                        _ => {}
                    }
                });
            });

        if dismiss {
            self.update_banner_dismissed = true;
        }
        if let Some((ver, zip_u, setup_u)) = start_download {
            let tx = self.tx_update.clone();
            tokio::spawn(async move {
                updater::download_and_install_update(tx, ver, zip_u, setup_u).await;
            });
        }
    }

    fn ui_settings_modal(&mut self, ctx: &egui::Context) {
        if !self.show_settings {
            return;
        }

        let mut open = self.show_settings;
        let mut settings_changed = false;
        let mut trigger_update_check = false;
        let mut start_download: Option<(String, Option<String>, Option<String>)> = None;

        egui::Window::new("⚙ Settings")
            .open(&mut open)
            .collapsible(false)
            .resizable(false)
            .anchor(egui::Align2::CENTER_CENTER, Vec2::ZERO)
            .fixed_size(Vec2::new(460.0, 0.0))
            .show(ctx, |ui| {
                ui.add_space(4.0);
                ui.label(RichText::new("Playback Mode").strong().size(13.5).color(TEXT_PRIMARY));
                ui.add_space(4.0);

                let prev_mode = self.settings.playback_mode;
                if ui
                    .radio_value(
                        &mut self.settings.playback_mode,
                        PlaybackMode::CachedDownload,
                        RichText::new("Cached Download (Default · Recommended)")
                            .strong()
                            .size(12.5),
                    )
                    .changed()
                {
                    settings_changed = true;
                }
                ui.indent("cached_desc", |ui| {
                    ui.label(
                        RichText::new("Downloads tracks to local cache before playback. Instant seeking, zero buffering, and tightest room sync.")
                            .size(11.0)
                            .color(TEXT_MUTED),
                    );
                });

                ui.add_space(4.0);
                if ui
                    .radio_value(
                        &mut self.settings.playback_mode,
                        PlaybackMode::Streaming,
                        RichText::new("Direct Streaming (yt-dlp)").strong().size(12.5),
                    )
                    .changed()
                {
                    settings_changed = true;
                }
                ui.indent("stream_desc", |ui| {
                    ui.label(
                        RichText::new("Streams audio directly without saving to disk. Uses less disk space, but seeking takes longer.")
                            .size(11.0)
                            .color(TEXT_MUTED),
                    );
                });

                if self.settings.playback_mode != prev_mode {
                    self.prefetch_cache.clear();
                }

                ui.add_space(8.0);
                ui.add(egui::Separator::default());
                ui.add_space(6.0);

                // Audio Cache section
                ui.label(RichText::new("Audio Cache").strong().size(13.5).color(TEXT_PRIMARY));
                ui.add_space(4.0);
                let (cache_bytes, cache_files) = crate::settings::cache_stats();
                let cache_mb = cache_bytes as f64 / (1024.0 * 1024.0);
                ui.horizontal(|ui| {
                    ui.label(
                        RichText::new(format!("Used: {:.1} MB ({} tracks)", cache_mb, cache_files))
                            .size(12.0)
                            .color(TEXT_MUTED),
                    );
                    ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                        if ui.button(RichText::new("Clear Cache").size(11.5)).clicked() {
                            crate::settings::clear_cache();
                            self.prefetch_cache.clear();
                        }
                    });
                });

                ui.horizontal(|ui| {
                    ui.label(RichText::new("Max Cache Size:").size(12.0).color(TEXT_MUTED));
                    for &(label, mb) in &[("250 MB", 250), ("500 MB", 500), ("1 GB", 1024), ("2 GB", 2048)] {
                        if ui
                            .selectable_label(self.settings.max_cache_mb == mb, label)
                            .clicked()
                        {
                            self.settings.max_cache_mb = mb;
                            settings_changed = true;
                            crate::settings::enforce_cache_limit(mb);
                        }
                    }
                });

                ui.add_space(8.0);
                ui.add(egui::Separator::default());
                ui.add_space(6.0);

                // Window & Close Behavior section
                ui.label(RichText::new("Window Behavior").strong().size(13.5).color(TEXT_PRIMARY));
                ui.add_space(4.0);
                ui.horizontal(|ui| {
                    if ui
                        .checkbox(
                            &mut self.settings.minimize_on_close,
                            "Minimize to system tray when clicking Close (X)",
                        )
                        .changed()
                    {
                        settings_changed = true;
                    }
                    ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                        if ui
                            .add(
                                egui::Button::new(
                                    RichText::new("⏻ Quit App").size(11.5).color(Color32::WHITE),
                                )
                                .fill(ACCENT),
                            )
                            .clicked()
                        {
                            self.allow_close = true;
                            ctx.send_viewport_cmd(egui::ViewportCommand::Close);
                        }
                    });
                });

                ui.add_space(8.0);
                ui.add(egui::Separator::default());
                ui.add_space(6.0);

                // Updates section
                ui.label(RichText::new("Updates (GitHub Releases)").strong().size(13.5).color(TEXT_PRIMARY));
                ui.add_space(4.0);
                if ui
                    .checkbox(
                        &mut self.settings.auto_check_updates,
                        "Automatically check for updates on startup",
                    )
                    .changed()
                {
                    settings_changed = true;
                }

                ui.add_space(4.0);
                ui.horizontal(|ui| {
                    ui.label(
                        RichText::new(format!("Current version: v{}", updater::current_version()))
                            .size(12.0)
                            .color(TEXT_MUTED),
                    );
                    ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                        let checking = matches!(
                            self.update_status,
                            UpdateStatus::Checking | UpdateStatus::Downloading { .. }
                        );
                        if ui
                            .add_enabled(!checking, egui::Button::new("Check for Updates"))
                            .clicked()
                        {
                            trigger_update_check = true;
                        }
                    });
                });

                ui.add_space(4.0);
                match &self.update_status {
                    UpdateStatus::Idle => {}
                    UpdateStatus::Checking => {
                        ui.horizontal(|ui| {
                            ui.spinner();
                            ui.label(RichText::new("Checking GitHub Releases…").size(12.0).color(INFO));
                        });
                    }
                    UpdateStatus::UpToDate(v) => {
                        ui.label(
                            RichText::new(format!("✓ You are on the latest version (v{}).", v))
                                .size(12.0)
                                .color(SUCCESS),
                        );
                    }
                    UpdateStatus::Available {
                        version,
                        zip_url,
                        setup_url,
                        ..
                    } => {
                        ui.horizontal(|ui| {
                            ui.label(
                                RichText::new(format!("🚀 v{} is available!", version))
                                    .strong()
                                    .size(12.0)
                                    .color(WARNING),
                            );
                            if ui
                                .add(
                                    egui::Button::new(
                                        RichText::new("Download & Install")
                                            .size(11.5)
                                            .color(Color32::WHITE)
                                            .strong(),
                                    )
                                    .fill(ACCENT),
                                )
                                .clicked()
                            {
                                start_download = Some((
                                    version.clone(),
                                    zip_url.clone(),
                                    setup_url.clone(),
                                ));
                            }
                        });
                    }
                    UpdateStatus::Downloading {
                        version,
                        progress_pct,
                    } => {
                        ui.add(
                            egui::ProgressBar::new(*progress_pct)
                                .text(format!("Downloading v{} ({:.0}%)", version, progress_pct * 100.0)),
                        );
                    }
                    UpdateStatus::Restarting => {
                        ui.label(RichText::new("Restarting to apply update…").size(12.0).color(SUCCESS));
                    }
                    UpdateStatus::Error(err) => {
                        ui.label(RichText::new(format!("⚠ {}", err)).size(11.5).color(ACCENT));
                    }
                }
            });

        self.show_settings = open;
        if settings_changed {
            save_settings(&self.settings);
        }
        if trigger_update_check {
            let tx = self.tx_update.clone();
            tokio::spawn(async move {
                updater::check_for_updates(tx).await;
            });
        }
        if let Some((ver, zip_u, setup_u)) = start_download {
            let tx = self.tx_update.clone();
            tokio::spawn(async move {
                updater::download_and_install_update(tx, ver, zip_u, setup_u).await;
            });
        }
    }
}
