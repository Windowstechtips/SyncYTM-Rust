//! An open room: connects the engine to the network, the audio, the database and Discord.
//!
//! Runs on its own thread, so a room keeps playing and stays in sync while the window is
//! hidden, minimised or busy drawing.

use crate::audio::AudioController;
use crate::discord::DiscordManager;
use crate::engine::{AudioRequest, Engine, Tone};
use crate::models::{ChatMessage, PeerInfo, Room, UserSession, VideoItem};
use crate::realtime::{RealtimeClient, RealtimeEvent};
use crate::settings::AppSettings;
use crate::supabase::{ApiError, SupabaseService};
use crate::util::{from_iso, local_time, now_ms, now_secs};
use crate::youtube::YoutubeService;
use serde_json::{Map, Value};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};
use tokio::task::JoinHandle;

const MAX_CHAT: usize = 500;
const DISCORD_CHECK: Duration = Duration::from_secs(1);
const DISCORD_REFRESH: Duration = Duration::from_secs(15);

pub struct SongRequest {
    pub from: String,
    pub video: VideoItem,
}

pub struct Services {
    pub supabase: Arc<SupabaseService>,
    pub youtube: Arc<YoutubeService>,
    pub discord: Arc<DiscordManager>,
    pub audio: AudioController,
}

enum Done {
    Audio(u64, Result<(String, f64), String>),
    Recommendation(Option<VideoItem>),
    Saved(Map<String, Value>, Result<(), ApiError>),
}

/// What Discord was last told: song, playing, start time, length.
type DiscordState = (String, bool, i64, i64);

pub struct RoomSession {
    pub room_id: String,
    pub name: String,
    pub is_private: bool,
    pub engine: Engine<AudioController>,
    pub connected: bool,
    ever_connected: bool,
    pub chat: Vec<ChatMessage>,
    pub unread: usize,
    pub requests: Vec<SongRequest>,
    pub settings: AppSettings,

    username: String,
    services: Services,
    realtime: RealtimeClient,
    tx: crossbeam_channel::Sender<Done>,
    rx: crossbeam_channel::Receiver<Done>,
    held_request: Option<AudioRequest>,
    tools_checked: Option<Instant>,
    prefetched: String,
    saving: Option<JoinHandle<()>>,
    discord_state: Option<DiscordState>,
    discord_checked: Instant,
    discord_sent: Instant,
}

impl RoomSession {
    pub fn open(room: &Room, user: &UserSession, settings: AppSettings, services: Services) -> Self {
        let me = PeerInfo { peer_id: user.id.clone(), user_email: user.email.clone(), username: user.username.clone() };
        let age = room.last_updated_at.as_deref().and_then(from_iso).map(|t| now_secs() as f64 - t);
        let (tx, rx) = crossbeam_channel::unbounded();
        let now = Instant::now();
        Self {
            room_id: room.id.clone(),
            name: room.name.clone(),
            is_private: room.is_private,
            engine: Engine::new(services.audio.clone(), me, room, age, now_ms()),
            connected: false,
            ever_connected: false,
            chat: Vec::new(),
            unread: 0,
            requests: Vec::new(),
            settings,
            username: user.username.clone(),
            realtime: RealtimeClient::new(room.id.clone(), user.clone()),
            services,
            tx,
            rx,
            held_request: None,
            tools_checked: None,
            prefetched: String::new(),
            saving: None,
            discord_state: None,
            discord_checked: now,
            discord_sent: now,
        }
    }

    /// "Connecting" the first time, "Reconnecting" after that.
    pub fn is_first_connection(&self) -> bool {
        !self.ever_connected
    }

    /// Do everything that is due. Returns true if something visible may have changed.
    pub fn pump(&mut self) -> bool {
        let mut changed = false;
        while let Some(event) = self.realtime.try_recv() {
            changed = true;
            self.engine.now = now_ms();
            match event {
                RealtimeEvent::Connected => {
                    self.connected = true;
                    self.ever_connected = true;
                    self.engine.on_connected();
                }
                RealtimeEvent::Disconnected => {
                    self.connected = false;
                    self.engine.on_disconnected();
                }
                RealtimeEvent::Peers { peers, other_session_leads } => self.engine.on_peers(peers, other_session_leads),
                RealtimeEvent::Message { sender, data, at } => {
                    self.engine.now = at;
                    self.engine.on_message(&sender, *data);
                }
            }
        }
        while let Ok(done) = self.rx.try_recv() {
            changed = true;
            self.engine.now = now_ms();
            match done {
                Done::Audio(ticket, result) => self.engine.on_audio(ticket, result),
                Done::Recommendation(pick) => self.engine.on_recommendation(pick),
                Done::Saved(patch, result) => {
                    self.saving = None;
                    if let Err(e) = result {
                        eprintln!("[Room] Could not save: {e:?}");
                        self.engine.save_failed(patch);
                    }
                }
            }
        }

        self.engine.now = now_ms();
        self.engine.tick();
        self.flush();
        self.fetch_audio();
        if self.saving.is_none() {
            if let Some(patch) = self.engine.take_save(false) {
                self.saving = Some(self.write(patch));
            }
        }
        if self.discord_checked.elapsed() >= DISCORD_CHECK {
            self.discord_checked = Instant::now();
            self.update_discord();
            if crate::config::uses_test_server() {
                let e = &self.engine;
                eprintln!("[Trace] {:.0} {:.3} {:?} {:?} rtt {:?}", e.now, e.position(), e.health, e.drift_ms.map(f64::round), e.rtt());
            }
        }
        changed
    }

    /// Send what the engine wants sent.
    fn flush(&mut self) {
        for (data, target) in self.engine.out.drain(..) {
            self.realtime.send(data, target);
        }
        for (user, text) in std::mem::take(&mut self.engine.chat) {
            self.push_chat(user, text, false);
            self.unread += 1;
        }
        for (from, video) in self.engine.song_requests.drain(..) {
            if self.requests.len() < 50 {
                self.requests.push(SongRequest { from, video });
            }
        }
        if std::mem::take(&mut self.engine.wants_recommendation) {
            let (youtube, tx) = (self.services.youtube.clone(), self.tx.clone());
            let (queue, current, excluded) =
                (self.engine.queue.clone(), self.engine.current.clone(), self.engine.recommended().clone());
            tokio::spawn(async move {
                let pick = youtube.get_next_infinite_queue_track(&queue, current.as_ref(), &excluded).await;
                if let Err(e) = &pick {
                    eprintln!("[Infinite queue] {e}");
                }
                let _ = tx.send(Done::Recommendation(pick.ok().flatten()));
            });
        }
    }

    fn fetch_audio(&mut self) {
        if let Some(request) = self.engine.audio_request.take() {
            self.held_request = Some(request);
        }
        if self.held_request.is_some() && self.tools_ready() {
            let Some(request) = self.held_request.take() else { return };
            let (youtube, tx) = (self.services.youtube.clone(), self.tx.clone());
            let (mode, limit) = (self.settings.playback_mode, self.settings.max_cache_mb);
            tokio::spawn(async move {
                let result = youtube.audio(&request.video_id, mode, limit, request.fresh).await;
                let _ = tx.send(Done::Audio(request.ticket, result));
            });
        }
        // Fetch the next song early, so that it starts without a gap.
        if let Some(id) = self.engine.upcoming().map(|v| v.id.clone()).filter(|id| *id != self.prefetched) {
            self.prefetched = id.clone();
            let youtube = self.services.youtube.clone();
            let (mode, limit) = (self.settings.playback_mode, self.settings.max_cache_mb);
            tokio::spawn(async move {
                let _ = youtube.audio(&id, mode, limit, false).await;
            });
        }
    }

    /// On first use, yt-dlp and ffmpeg may still be downloading. Songs wait for them.
    fn tools_ready(&mut self) -> bool {
        if self.tools_checked.is_some_and(|t| t.elapsed() < Duration::from_secs(1)) {
            return false;
        }
        let ready = crate::deps::check_missing() == (false, false);
        self.tools_checked = (!ready).then(Instant::now);
        ready
    }

    fn write(&self, patch: Map<String, Value>) -> JoinHandle<()> {
        let (supabase, tx, id) = (self.services.supabase.clone(), self.tx.clone(), self.room_id.clone());
        tokio::spawn(async move {
            let result = supabase.update_room(&id, &patch).await;
            let _ = tx.send(Done::Saved(patch, result));
        })
    }

    pub fn send_chat(&mut self, text: &str) -> bool {
        let text = text.trim();
        if text.is_empty() {
            return false;
        }
        if !self.engine.send_chat(text.to_string()) {
            self.engine.notices.push((Tone::Bad, "You’re offline. Try again in a moment.".into()));
            return false;
        }
        self.push_chat(self.username.clone(), text.to_string(), true);
        true
    }

    fn push_chat(&mut self, user: String, text: String, from_me: bool) {
        if self.chat.len() >= MAX_CHAT {
            self.chat.remove(0);
        }
        self.chat.push(ChatMessage { from_me, user, text, timestamp: local_time() });
    }

    fn update_discord(&mut self) {
        let e = &self.engine;
        let Some(video) = &e.current else { return };
        let playing = e.playing && !e.locally_paused && !e.is_loading();
        let position = e.position();
        let start = if playing { now_secs() as i64 - position as i64 } else { 0 };
        let state = (video.id.clone(), playing, start, e.duration as i64);
        let same = self.discord_state.as_ref().is_some_and(|old| {
            old.0 == state.0 && old.1 == state.1 && (old.2 - state.2).abs() < 2 && (old.3 - state.3).abs() < 2
        });
        // Repeated now and then in case Discord was started later.
        if same && self.discord_sent.elapsed() < DISCORD_REFRESH {
            return;
        }
        self.discord_state = Some(state);
        self.discord_sent = Instant::now();
        let picture = crate::thumbnails::thumbnail_url(&video.id);
        self.services.discord.update_presence(
            &video.title, &video.channel, &self.name, &self.room_id, Some(&picture), playing, position, e.duration,
        );
    }

    /// Leave the room. The returned task finishes once everything is saved.
    pub fn close(mut self) -> JoinHandle<()> {
        self.engine.now = now_ms();
        self.engine.close();
        self.services.discord.clear();
        let last_save = self.engine.take_save(true).map(|patch| (self.services.supabase.clone(), self.room_id.clone(), patch));
        let earlier = self.saving.take();
        tokio::spawn(async move {
            // In order, or an older save could overwrite the last one.
            if let Some(earlier) = earlier {
                let _ = earlier.await;
            }
            if let Some((supabase, id, patch)) = last_save {
                if let Err(e) = supabase.update_room(&id, &patch).await {
                    eprintln!("[Room] Could not save on leaving: {e:?}");
                }
            }
        })
    }
}

/// The open room, if any, shared between the interface and the room thread.
#[derive(Clone, Default)]
pub struct SharedSession(Arc<Mutex<Option<RoomSession>>>);

impl SharedSession {
    pub fn lock(&self) -> MutexGuard<'_, Option<RoomSession>> {
        self.0.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub fn start_thread(&self, ctx: egui::Context) {
        let shared = self.clone();
        let runtime = tokio::runtime::Handle::current();
        std::thread::Builder::new()
            .name("room".into())
            .spawn(move || {
                let _guard = runtime.enter();
                loop {
                    let changed = shared.lock().as_mut().map(RoomSession::pump);
                    if changed == Some(true) {
                        ctx.request_repaint();
                    }
                    std::thread::sleep(Duration::from_millis(if changed.is_some() { 10 } else { 100 }));
                }
            })
            .expect("could not start the room thread");
    }
}
