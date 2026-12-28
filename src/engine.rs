//! The room engine: decides what plays, keeps it in step with everyone else, and turns user
//! actions and room messages into state. It does no I/O. The backend feeds it time, messages
//! and audio sources, and carries out what it leaves in `out`, `notices` and friends.
//!
//! One client is the authority: the owner, or an elected stand-in while they are away.
//! Everyone keeps an anchor ("the room was at `pos` at time `at`") and works out from that
//! where the room should be right now. See `docs/SYNC_PROTOCOL.md` in the web repository.

use crate::audio::{Player, PlayerState};
use crate::models::{PeerInfo, Room, RoomStatePayload, SyncData, VideoItem};
use crate::realtime::Sender;
use crate::sync::clock::ClockSync;
use crate::sync::drift::{Correction, DriftController};
use crate::sync::host::elect_acting_host;
use crate::sync::queue::{append, current_index, ensure_row_id, is_video_id, normalize, row_id, QUEUE_CHUNK};
use crate::sync::{anchor_time, Anchor};
use serde_json::{json, Map, Value};
use std::collections::{HashMap, HashSet};

const DRIFT_TICK_MS: f64 = 250.0;
const PING_MS: f64 = 4000.0;
const PING_STALE_MS: f64 = 13_000.0;
const HOST_AWAY_GRACE_MS: f64 = 3000.0;
const HANDOFF_WINDOW_MS: f64 = 15_000.0;
const HOLD_PINGS_MS: f64 = 1500.0;
const PROVISIONAL_MS: f64 = 8000.0;
const SAVE_DELAY_MS: f64 = 400.0;
const SAVE_PROGRESS_MS: f64 = 20_000.0;
const UNCONFIRMED_MS: f64 = 30_000.0;
const CLOCK_BURST_MS: [f64; 4] = [200.0, 700.0, 1300.0, 2500.0];
const CLOCK_STEADY_MS: f64 = 20_000.0;
const MANUAL_SYNC_TIMEOUT_MS: f64 = 4000.0;
const SKIP_FAILED_AFTER_MS: f64 = 2500.0;
const MAX_FAILURES: u32 = 5;
const RETRY_RECOMMENDATION_MS: f64 = 30_000.0;
/// Audio that stops this long before the end was cut off, not finished.
const CUT_OFF_SEC: f64 = 10.0;

const NEVER: f64 = f64::NEG_INFINITY;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Health {
    Idle,
    Host,
    Synced,
    Adjusting,
    Loading,
    Paused,
    Detached,
    Failed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Tone {
    Info,
    Good,
    Bad,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Source {
    None,
    Loading,
    Ready,
    Failed,
}

/// Audio the engine needs. `fresh` means the last copy didn't work.
#[derive(Debug, Clone, PartialEq)]
pub struct AudioRequest {
    pub ticket: u64,
    pub video_id: String,
    pub fresh: bool,
}

pub struct Engine<P: Player> {
    pub player: P,
    /// Local time in milliseconds. Set by the caller before anything else.
    pub now: f64,

    me: PeerInfo,
    owner_id: String,

    // ---- Room state ----
    pub queue: Vec<VideoItem>,
    pub current: Option<VideoItem>,
    pub playing: bool,
    pub infinite: bool,
    pub remotes: HashSet<String>,
    pub peers: Vec<PeerInfo>,
    pub duration: f64,
    pub locally_paused: bool,
    last_index: usize,

    // ---- What the interface shows ----
    pub health: Health,
    pub drift_ms: Option<f64>,

    // ---- Results for the backend ----
    pub out: Vec<(SyncData, Option<String>)>,
    pub notices: Vec<(Tone, String)>,
    pub chat: Vec<(String, String)>,
    pub song_requests: Vec<(String, VideoItem)>,
    pub audio_request: Option<AudioRequest>,
    pub wants_recommendation: bool,

    // ---- Roles ----
    pub live: bool,
    presence_ready: bool,
    saw_owner: bool,
    owner_gone_since: Option<f64>,
    other_session_leads: bool,
    pub is_authority: bool,
    pub owner_away: bool,
    pub acting_host: Option<PeerInfo>,
    authority_id: Option<String>,

    // ---- Playback ----
    anchor: Anchor,
    source: Source,
    ticket: u64,
    retried: bool,
    has_started: bool,
    flowing: bool,
    failures: u32,
    skip_at: Option<f64>,
    drift: DriftController,
    last_drift_tick: f64,
    last_self_align: f64,

    // ---- Protocol ----
    clock: ClockSync,
    pending_requests: Vec<f64>,
    clock_due: Vec<f64>,
    clock_fallback_at: Option<f64>,
    host_answers_pings: bool,
    last_command_at: f64,
    last_ping_heard: f64,
    last_ping_sent: f64,
    last_request_at: f64,
    queue_mismatches: u32,
    served: HashMap<String, f64>,
    deferred_syncs: Vec<(String, Option<f64>)>,
    handoff_until: f64,
    hold_pings_until: f64,
    was_authority_until: f64,
    manual_sync_until: Option<f64>,
    /// Rows added here that the host has not shown it received.
    unconfirmed: Vec<(VideoItem, f64)>,

    // ---- Infinite queue ----
    pub finding_song: bool,
    play_when_found: bool,
    recommended: HashSet<String>,
    next_recommendation_at: f64,

    // ---- Persistence ----
    pending_save: Map<String, Value>,
    save_due: f64,
    last_progress_save: f64,
}

impl<P: Player> Engine<P> {
    /// `saved_age_sec` is how long ago the room was last saved.
    pub fn new(player: P, me: PeerInfo, room: &Room, saved_age_sec: Option<f64>, now: f64) -> Self {
        let is_owner = me.peer_id == room.host_id;
        let mut engine = Self {
            player,
            now,
            owner_id: room.host_id.clone(),
            queue: normalize(room.queue.clone()),
            current: None,
            playing: false,
            infinite: room.infinite_queue,
            remotes: room.remote_users.iter().cloned().collect(),
            peers: Vec::new(),
            duration: 0.0,
            locally_paused: false,
            last_index: 0,
            health: Health::Idle,
            drift_ms: None,
            out: Vec::new(),
            notices: Vec::new(),
            chat: Vec::new(),
            song_requests: Vec::new(),
            audio_request: None,
            wants_recommendation: false,
            live: false,
            presence_ready: false,
            saw_owner: false,
            owner_gone_since: None,
            other_session_leads: false,
            is_authority: is_owner,
            owner_away: false,
            acting_host: None,
            authority_id: Some(room.host_id.clone()),
            anchor: Anchor { pos: 0.0, at: now, provisional: false },
            source: Source::None,
            ticket: 0,
            retried: false,
            has_started: false,
            flowing: false,
            failures: 0,
            skip_at: None,
            drift: DriftController::default(),
            last_drift_tick: NEVER,
            last_self_align: NEVER,
            clock: ClockSync::default(),
            pending_requests: Vec::new(),
            clock_due: Vec::new(),
            clock_fallback_at: None,
            host_answers_pings: false,
            last_command_at: NEVER,
            last_ping_heard: now,
            last_ping_sent: NEVER,
            last_request_at: NEVER,
            queue_mismatches: 0,
            served: HashMap::new(),
            deferred_syncs: Vec::new(),
            handoff_until: NEVER,
            hold_pings_until: NEVER,
            was_authority_until: NEVER,
            manual_sync_until: None,
            unconfirmed: Vec::new(),
            finding_song: false,
            play_when_found: false,
            recommended: HashSet::new(),
            next_recommendation_at: NEVER,
            pending_save: Map::new(),
            save_due: NEVER,
            last_progress_save: now,
            me,
        };
        if let Some(video) = room.current_video.clone().filter(|v| is_video_id(&v.id)) {
            // If the last save is old, nobody was hosting: continue from there instead of
            // skipping ahead by hours.
            let elapsed = saved_age_sec.filter(|s| room.is_playing && (0.0..30.0).contains(s)).unwrap_or(0.0);
            engine.apply_track(video, room.progress.unwrap_or(0.0) + elapsed, now, room.is_playing, false);
        }
        engine
    }

    // ---- Reading ----

    pub fn is_room_owner(&self) -> bool {
        self.me.peer_id == self.owner_id
    }

    pub fn me(&self) -> &PeerInfo {
        &self.me
    }

    pub fn owner_id(&self) -> &str {
        &self.owner_id
    }

    /// The owner, in the session that leads. Only this one writes to the database.
    fn is_saving(&self) -> bool {
        self.is_room_owner() && !self.other_session_leads
    }

    pub fn can_control(&self) -> bool {
        self.is_authority || self.is_room_owner() || self.remotes.contains(&self.me.user_email)
    }

    pub fn current_index(&self) -> Option<usize> {
        current_index(&self.queue, self.current.as_ref())
    }

    pub fn rtt(&self) -> Option<f64> {
        if self.is_authority { None } else { self.clock.rtt() }
    }

    pub fn is_syncing(&self) -> bool {
        self.manual_sync_until.is_some()
    }

    pub fn is_loading(&self) -> bool {
        self.source == Source::Loading
    }

    /// Where the room is.
    pub fn target(&self) -> f64 {
        self.anchor.position(self.playing, self.now)
    }

    /// Where this listener is, for the position bar.
    pub fn position(&self) -> f64 {
        let pos = if self.source == Source::Ready && (self.has_started || !self.playing) {
            self.player.position()
        } else if self.anchor.provisional {
            self.anchor.pos
        } else {
            self.target()
        };
        if self.duration > 0.0 { pos.min(self.duration) } else { pos }
    }

    /// The song to fetch ahead of time.
    pub fn upcoming(&self) -> Option<&VideoItem> {
        if self.source != Source::Ready {
            return None;
        }
        self.next_row()
    }

    pub fn recommended(&self) -> &HashSet<String> {
        &self.recommended
    }

    fn is_flowing(&self) -> bool {
        self.source == Source::Ready && self.has_started && self.player.state() == PlayerState::Playing
    }

    /// The position to publish. A stalled host reports where the room is, not where it got stuck.
    fn authority_position(&self) -> f64 {
        if self.is_flowing() { self.player.position() } else { self.target() }
    }

    fn next_row(&self) -> Option<&VideoItem> {
        match self.current_index() {
            Some(i) => self.queue.get(i + 1),
            // If the current song was removed, whatever took its place is next.
            None => self.queue.get(self.last_index),
        }
    }

    // ---- Small helpers ----

    fn notify(&mut self, tone: Tone, text: impl Into<String>) {
        self.notices.push((tone, text.into()));
    }

    fn set_anchor(&mut self, pos: f64, at: f64, provisional: bool) {
        let pos = if pos.is_finite() { pos.max(0.0) } else { 0.0 };
        self.anchor = Anchor { pos, at, provisional };
    }

    fn remember_index(&mut self) {
        if let Some(i) = self.current_index() {
            self.last_index = i;
        }
    }

    fn send(&mut self, data: SyncData, to: Option<&str>) -> bool {
        if self.live {
            self.out.push((data, to.map(str::to_string)));
        }
        self.live
    }

    /// Our best estimate of the authority's clock, attached to commands so delays cancel out.
    fn host_now(&self) -> Option<f64> {
        if self.is_authority { Some(self.now) } else { self.clock.to_host(self.now) }
    }

    fn command(&mut self, data: SyncData) {
        self.last_command_at = self.now;
        if !self.send(data, None) {
            self.notify(Tone::Bad, "You’re offline. This change won’t reach the room yet.");
        }
    }

    // ---- Persistence (row level security only lets the owner write) ----

    fn save(&mut self, key: &str, value: Value) {
        if self.is_saving() {
            if self.pending_save.is_empty() {
                self.save_due = self.now + SAVE_DELAY_MS;
            }
            self.pending_save.insert(key.to_string(), value);
        }
    }

    fn save_queue(&mut self) {
        let queue = json!(self.queue);
        self.save("queue", queue);
    }

    fn save_playback(&mut self) {
        if !self.is_saving() {
            return;
        }
        self.last_progress_save = self.now;
        let (video, playing, progress) = (json!(self.current), json!(self.playing), json!(self.authority_position()));
        self.save("current_video", video);
        self.save("is_playing", playing);
        self.save("progress", progress);
        self.save("last_updated_at", json!(crate::util::to_iso(crate::util::now_secs())));
    }

    /// Changes to write to the database, once they have settled (or at once with `force`).
    pub fn take_save(&mut self, force: bool) -> Option<Map<String, Value>> {
        if self.pending_save.is_empty() || (!force && self.now < self.save_due) {
            return None;
        }
        Some(std::mem::take(&mut self.pending_save))
    }

    /// Put back changes that could not be written, without overwriting newer ones.
    pub fn save_failed(&mut self, patch: Map<String, Value>) {
        for (key, value) in patch {
            self.pending_save.entry(key).or_insert(value);
        }
        self.save_due = self.now + 5000.0;
    }

    /// Call before leaving, then write `take_save(true)`.
    pub fn close(&mut self) {
        if self.current.is_some() {
            self.save_playback();
        }
        self.player.stop();
    }

    // ---- Applying changes (shared by local actions and incoming messages) ----

    fn apply_track(&mut self, video: VideoItem, pos: f64, at: f64, playing: bool, provisional: bool) {
        // Videos from older clients may lack a row id: use the matching queue row if there is one.
        let video = if row_id(&video).is_empty() {
            self.queue.iter().find(|v| v.id == video.id).cloned().unwrap_or_else(|| ensure_row_id(video))
        } else {
            video
        };
        let same_audio = self.source == Source::Ready && self.current.as_ref().is_some_and(|c| c.id == video.id);
        self.set_anchor(pos, at, provisional);
        self.playing = playing;
        self.has_started = false;
        self.flowing = false;
        self.skip_at = None;
        self.drift.reset();
        if same_audio {
            self.start_audio();
        } else {
            self.duration = video.duration_sec.filter(|d| d.is_finite() && *d > 0.0).unwrap_or(0.0);
            self.retried = false;
            self.request_audio(&video.id, false);
        }
        self.current = Some(video);
        self.remember_index();
    }

    fn request_audio(&mut self, video_id: &str, fresh: bool) {
        self.player.stop();
        self.ticket += 1;
        self.source = Source::Loading;
        self.audio_request = Some(AudioRequest { ticket: self.ticket, video_id: video_id.to_string(), fresh });
    }

    /// Where to begin once audio is available.
    fn start_position(&mut self) -> f64 {
        if self.anchor.provisional {
            // Nobody has heard this track yet, so start it from the beginning.
            self.anchor.at = self.now;
            return self.anchor.pos;
        }
        let lead = if self.playing && !self.is_authority { self.drift.lead() } else { 0.0 };
        if lead > 0.0 {
            self.drift.note_jump(true, self.now);
        }
        self.target() + lead
    }

    fn start_audio(&mut self) {
        let position = self.start_position();
        self.player.seek(position);
        self.player.set_playing(self.playing && !self.locally_paused);
    }

    pub fn on_audio(&mut self, ticket: u64, result: Result<(String, f64), String>) {
        if ticket != self.ticket || self.source != Source::Loading {
            return;
        }
        match result {
            Ok((source, duration)) => {
                if duration > 0.0 {
                    self.duration = duration;
                }
                self.source = Source::Ready;
                let position = self.start_position();
                self.player.load(&source, position, self.playing && !self.locally_paused);
            }
            Err(e) => {
                eprintln!("[Audio] {e}");
                self.track_failed();
            }
        }
    }

    fn track_failed(&mut self) {
        self.source = Source::Failed;
        self.player.stop();
        let title = self.current.as_ref().map(|v| v.title.clone()).unwrap_or_default();
        if !self.is_authority {
            self.notify(Tone::Bad, format!("Couldn’t load “{title}” on this computer. You’ll rejoin on the next song."));
            return;
        }
        self.failures += 1;
        if self.failures > MAX_FAILURES {
            self.notify(Tone::Bad, "Several songs in a row couldn’t be played. Check your connection, then pick another one.");
            self.pause_room();
        } else {
            self.notify(Tone::Bad, format!("Couldn’t play “{title}”. Skipping it."));
            self.skip_at = Some(self.now + SKIP_FAILED_AFTER_MS);
        }
    }

    /// Move our player to where the room is.
    fn align(&mut self, min_drift: f64) {
        if self.source != Source::Ready {
            return;
        }
        let off = self.target() - self.player.position();
        if off.abs() > min_drift {
            self.jump(off);
        }
    }

    fn jump(&mut self, off: f64) {
        if self.playing && self.player.nudge(off) {
            self.drift.note_jump(false, self.now);
            return;
        }
        let lead = if self.playing { self.drift.lead() } else { 0.0 };
        self.player.seek(self.target() + lead);
        self.flowing = false;
        if self.playing {
            self.drift.note_jump(true, self.now);
        }
    }

    fn apply_play(&mut self, pos: f64, at: f64) {
        self.set_anchor(pos, at, false);
        self.drift.reset();
        self.playing = true;
        self.flowing = false;
        self.align(0.05);
        self.player.set_playing(!self.locally_paused);
    }

    fn apply_pause(&mut self, pos: f64) {
        self.set_anchor(pos, self.now, false);
        self.drift.reset();
        self.playing = false;
        self.flowing = false;
        self.player.set_rate(1.0);
        self.player.set_playing(false);
        self.align(0.05);
    }

    fn apply_seek(&mut self, pos: f64, at: f64) {
        self.set_anchor(pos, at, false);
        self.drift.reset();
        self.flowing = false;
        if self.source == Source::Ready {
            let position = self.start_position();
            self.player.seek(position);
        }
    }

    fn apply_state(&mut self, state: RoomStatePayload, at: f64) {
        if let Some(queue) = state.queue {
            self.queue = normalize(queue);
            self.remember_index();
        }
        if let Some(infinite) = state.infinite_queue {
            self.infinite = infinite;
        }
        let Some(video) = state.current_video.filter(|v| is_video_id(&v.id)) else { return };
        let same_track = self.current.as_ref().is_some_and(|c| {
            c.id == video.id && (row_id(&video).is_empty() || row_id(c).is_empty() || row_id(c) == row_id(&video))
        });
        if !same_track {
            self.apply_track(video, state.time, at, state.is_playing, false);
        } else if state.is_playing != self.playing {
            if state.is_playing {
                self.apply_play(state.time, at);
            } else {
                self.apply_pause(state.time);
            }
        } else {
            self.set_anchor(state.time, at, false);
            self.align(if self.playing { 0.3 } else { 0.05 });
        }
    }

    fn add_rows(&mut self, videos: Vec<VideoItem>) -> usize {
        let added = append(&mut self.queue, videos);
        if added > 0 {
            self.save_queue();
        }
        added
    }

    fn remove_rows(&mut self, ids: &[String]) {
        let ids: HashSet<&str> = ids.iter().map(String::as_str).collect();
        self.unconfirmed.retain(|(v, _)| !ids.contains(row_id(v)));
        self.remember_index();
        // Rows removed above the current one move it up.
        let before = self.queue.iter().take(self.last_index).filter(|v| ids.contains(row_id(v))).count();
        self.queue.retain(|v| !ids.contains(row_id(v)));
        self.last_index -= before;
        self.save_queue();
    }

    fn apply_clear(&mut self) {
        self.unconfirmed.clear();
        self.queue.clear();
        self.last_index = 0;
        self.save_queue();
    }

    // ---- Sending ----

    fn state_payload(&self) -> RoomStatePayload {
        RoomStatePayload {
            url: Some(self.current.as_ref().map(|v| format!("https://www.youtube.com/watch?v={}", v.id)).unwrap_or_default()),
            is_playing: self.playing,
            queue: Some(self.queue.iter().take(QUEUE_CHUNK).cloned().collect()),
            current_video: self.current.clone(),
            infinite_queue: Some(self.infinite),
            time: self.authority_position(),
        }
    }

    fn send_queue_rest(&mut self, to: Option<&str>) {
        let rest: Vec<Vec<VideoItem>> = self.queue.chunks(QUEUE_CHUNK).skip(1).map(<[_]>::to_vec).collect();
        for videos in rest {
            self.send(SyncData::QueueAddBatch { videos }, to);
        }
    }

    fn send_full_state(&mut self, to: Option<&str>, client_sent_at: Option<f64>) {
        let state = self.state_payload();
        self.send(SyncData::SyncState { state, client_sent_at, host_sent_at: Some(self.now) }, to);
        self.send_queue_rest(to);
        let remotes = self.remotes.iter().cloned().collect();
        self.send(SyncData::SyncRemotes { remotes, from_host: true }, to);
    }

    fn send_handoff(&mut self) {
        if self.current.is_none() && self.queue.is_empty() {
            return;
        }
        let owner = self.owner_id.clone();
        let state = self.state_payload();
        self.send(SyncData::HostHandoff { target: Some(owner.clone()), state }, Some(&owner));
        self.send_queue_rest(Some(&owner));
    }

    fn send_ping(&mut self) {
        if !self.is_authority || self.now < self.hold_pings_until || (self.playing && self.anchor.provisional) {
            return;
        }
        let Some(video_id) = self.current.as_ref().map(|v| v.id.clone()) else { return };
        self.last_ping_sent = self.now;
        let ping = SyncData::TimePing {
            time: self.authority_position(),
            host_sent_at: Some(self.now),
            playing: Some(self.playing),
            video_id: Some(video_id),
            queue_length: Some(self.queue.len()),
        };
        self.send(ping, None);
    }

    fn request_sync(&mut self, force: bool) {
        if self.is_authority || (!force && self.now - self.last_request_at < 2600.0) {
            return;
        }
        if self.send(SyncData::RequestSync { client_sent_at: Some(self.now) }, None) {
            self.last_request_at = self.now;
            self.remember_request();
        }
    }

    fn remember_request(&mut self) {
        let now = self.now;
        self.pending_requests.retain(|t| now - t < 10_000.0);
        self.pending_requests.push(now);
    }

    /// True once per request of ours: replies meant for others must not skew our clock.
    fn take_request(&mut self, sent_at: Option<f64>) -> Option<f64> {
        let sent_at = sent_at?;
        let i = self.pending_requests.iter().position(|t| (t - sent_at).abs() < 0.01)?;
        Some(self.pending_requests.swap_remove(i))
    }

    fn sample_clock(&mut self) {
        let Some(host) = self.authority_id.clone() else { return };
        if self.is_authority || !self.live {
            return;
        }
        self.remember_request();
        self.send(SyncData::ClockPing { t0: self.now }, Some(&host));
        // Older desktop apps don't answer, but their sync replies carry the same data.
        if !self.host_answers_pings && self.clock_fallback_at.is_none() {
            self.clock_fallback_at = Some(self.now + 1500.0);
        }
    }

    /// Songs added just as the connection dropped never reached the host. Send them again.
    fn resend_lost_songs(&mut self, known: Option<HashSet<String>>) {
        let Some(known) = known.filter(|k| k.len() < QUEUE_CHUNK) else { return }; // longer queues arrive in parts
        let (now, allowed) = (self.now, self.can_control());
        self.unconfirmed.retain(|(v, until)| allowed && now <= *until && !known.contains(row_id(v)));
        let lost: Vec<VideoItem> = self.unconfirmed.iter().map(|(v, _)| v.clone()).collect();
        if !lost.is_empty() {
            self.add_rows(lost.clone());
            self.send_rows(lost);
        }
    }

    fn send_rows(&mut self, rows: Vec<VideoItem>) {
        for part in rows.chunks(QUEUE_CHUNK) {
            self.command(match part {
                [video] => SyncData::QueueAdd { video: video.clone() },
                _ => SyncData::QueueAddBatch { videos: part.to_vec() },
            });
        }
    }

    // ---- Receiving ----

    /// True if the host sent this before it could have heard about our latest command.
    fn predates_my_command(&self, host_sent_at: Option<f64>) -> bool {
        let sent = host_sent_at.and_then(|t| self.clock.to_local(t)).unwrap_or(self.now);
        sent < self.last_command_at + self.clock.rtt().unwrap_or(800.0).min(1000.0)
    }

    /// The local moment a command refers to.
    fn command_time(&self, at: Option<f64>) -> f64 {
        anchor_time(if self.is_authority { at } else { at.and_then(|t| self.clock.to_local(t)) }, self.now)
    }

    pub fn on_message(&mut self, sender: &Sender, data: SyncData) {
        use SyncData as D;
        let from_authority = sender.id == self.owner_id || Some(&sender.id) == self.authority_id.as_ref();
        let is_control = matches!(
            data,
            D::Play { .. } | D::Pause { .. } | D::Seek { .. } | D::PlayVideo { .. } | D::QueueAdd { .. } | D::QueueAddBatch { .. }
                | D::QueueRemove { .. } | D::QueueRemoveBatch { .. } | D::QueueClear | D::InfiniteQueueToggle { .. }
        );
        if is_control && !from_authority && !self.remotes.contains(&sender.email) {
            crate::log_debug!("[Room] Ignored a command from someone without control");
            return;
        }
        let is_hosting = matches!(data, D::SyncState { .. } | D::TimePing { .. } | D::GrantRemote { .. } | D::SyncRemotes { .. });
        if is_hosting && (self.is_authority || !from_authority) {
            return;
        }

        match data {
            D::Chat { payload } => {
                let text: String = payload.chars().take(2000).collect();
                self.chat.push((sender.name.clone(), text));
            }
            D::RequestSong { video } => {
                if self.is_authority && is_video_id(&video.id) {
                    self.song_requests.push((sender.name.clone(), video));
                }
            }

            // -- Playback commands --
            D::Play { time, at } => {
                let pos = time.unwrap_or_else(|| self.target());
                self.apply_play(pos, self.command_time(at));
                self.command_applied();
            }
            D::Pause { time, .. } => {
                let pos = time.unwrap_or_else(|| self.position());
                self.apply_pause(pos);
                self.command_applied();
            }
            D::Seek { time, at } if time.is_finite() => {
                self.apply_seek(time, self.command_time(at));
                self.command_applied();
            }
            D::PlayVideo { video, at } if is_video_id(&video.id) => {
                self.apply_track(video, 0.0, self.command_time(at), true, true);
                self.command_applied();
            }

            // -- Queue --
            D::QueueAdd { video } => {
                self.add_rows(vec![video]);
            }
            D::QueueAddBatch { videos } => {
                self.add_rows(videos);
            }
            D::QueueRemove { item_id } => self.remove_rows(&[item_id]),
            D::QueueRemoveBatch { item_ids } => self.remove_rows(&item_ids),
            D::QueueClear => self.apply_clear(),
            D::InfiniteQueueToggle { enabled } => {
                self.infinite = enabled;
                self.save("infinite_queue", json!(enabled));
            }

            // -- Clock --
            D::ClockPing { t0 } => {
                if self.is_authority {
                    self.send(D::ClockPong { t0, host_at: self.now }, Some(&sender.id));
                }
            }
            D::ClockPong { t0, host_at } => {
                if Some(&sender.id) == self.authority_id.as_ref() {
                    if let Some(sent) = self.take_request(Some(t0)) {
                        self.host_answers_pings = true;
                        self.clock_fallback_at = None;
                        self.clock.add_sample(sent, host_at, self.now);
                    }
                }
            }

            // -- Host to listeners --
            D::RequestSync { client_sent_at } => {
                if !self.is_authority || self.served.get(&sender.id).is_some_and(|t| self.now - t < 1000.0) {
                    return;
                }
                self.served.insert(sender.id.clone(), self.now);
                if self.now < self.hold_pings_until {
                    // We may be about to receive newer state from a stand-in.
                    self.deferred_syncs.push((sender.id.clone(), None));
                } else {
                    self.send_full_state(Some(&sender.id), client_sent_at);
                }
            }
            D::SyncState { state, client_sent_at, host_sent_at } => {
                // Older desktop apps answer the whole room, so check that this reply is to us.
                let mine = self.take_request(client_sent_at);
                if let (Some(sent), Some(host)) = (mine, host_sent_at) {
                    self.clock.add_sample(sent, host, self.now);
                }
                if self.predates_my_command(host_sent_at) {
                    return;
                }
                let at = host_sent_at.and_then(|t| self.clock.to_local(t));
                let known = state.queue.as_ref().map(|q| q.iter().map(|v| row_id(v).to_string()).collect());
                self.apply_state(state, anchor_time(at, self.now));
                self.resend_lost_songs(known);
                self.last_ping_heard = self.now;
                if self.manual_sync_until.take().is_some() {
                    self.notify(Tone::Good, "Synced with the room");
                }
            }
            D::TimePing { time, host_sent_at, playing, video_id, queue_length } => {
                if !time.is_finite() || self.predates_my_command(host_sent_at) {
                    return;
                }
                self.last_ping_heard = self.now;
                let wrong_track = video_id.is_some() && video_id.as_ref() != self.current.as_ref().map(|v| &v.id);
                let wrong_state = playing.is_some_and(|p| p != self.playing);
                // A queue message may simply still be on its way, so wait for a second mismatch.
                match queue_length {
                    Some(n) if n != self.queue.len() => self.queue_mismatches += 1,
                    Some(_) => {
                        self.queue_mismatches = 0;
                        self.unconfirmed.clear();
                    }
                    None => self.queue_mismatches = 0,
                }
                if wrong_track || wrong_state || self.queue_mismatches >= 2 {
                    self.request_sync(false);
                }
                if wrong_track || wrong_state {
                    return;
                }
                let was_guess = self.anchor.provisional;
                let at = anchor_time(host_sent_at.and_then(|t| self.clock.to_local(t)), self.now);
                self.set_anchor(time, at, false);
                if was_guess && self.has_started {
                    self.align(0.1);
                }
            }
            D::GrantRemote { target_email, value } => {
                if target_email == self.me.user_email {
                    self.notify(
                        Tone::Info,
                        if value { "You can now control playback and the queue" } else { "The host turned off your playback controls" },
                    );
                }
                self.set_remote_flag(target_email, value);
            }
            D::SyncRemotes { remotes, .. } => self.remotes = remotes.into_iter().collect(),

            // -- Handing the room back to its owner --
            D::RequestHostHandoff => {
                if sender.id == self.owner_id && (self.is_authority || self.now < self.was_authority_until) && !self.is_room_owner() {
                    self.send_handoff();
                }
            }
            D::HostHandoff { state, .. } => {
                if !self.is_saving() || self.now > self.handoff_until {
                    return;
                }
                self.handoff_until = NEVER;
                self.hold_pings_until = NEVER;
                self.apply_state(state, self.now - 100.0);
                self.save_queue();
                self.save("infinite_queue", json!(self.infinite));
                self.save_playback();
                self.send_ping();
                self.notify(Tone::Info, "Picked up where the room is now");
            }
            _ => {}
        }
    }

    fn command_applied(&mut self) {
        if self.is_authority {
            self.save_playback();
        }
    }

    fn set_remote_flag(&mut self, identity: String, value: bool) {
        if value {
            self.remotes.insert(identity);
        } else {
            self.remotes.remove(&identity);
        }
    }

    // ---- Connection and roles ----

    pub fn on_connected(&mut self) {
        self.live = true;
        self.update_role(true);
        if self.is_saving() {
            // Someone may have been hosting for us: ask for the live state before publishing ours.
            self.handoff_until = self.now + HANDOFF_WINDOW_MS;
            self.hold_pings_until = self.now + HOLD_PINGS_MS;
            self.send(SyncData::RequestHostHandoff, None);
        } else {
            self.request_sync(true);
        }
    }

    pub fn on_disconnected(&mut self) {
        self.live = false;
        self.presence_ready = false;
        self.owner_gone_since = None;
        self.clock_due.clear();
    }

    pub fn on_peers(&mut self, peers: Vec<PeerInfo>, other_session_leads: bool) {
        let known: HashSet<String> = self.peers.iter().map(|p| p.peer_id.clone()).collect();
        let arrived: Vec<String> =
            peers.iter().map(|p| p.peer_id.clone()).filter(|id| !known.contains(id) && *id != self.owner_id).collect();
        let first = !std::mem::replace(&mut self.presence_ready, true);
        self.peers = peers;
        self.other_session_leads = other_session_leads;
        self.update_role(false);
        if self.is_authority && !first && self.now >= self.hold_pings_until {
            for id in arrived {
                self.send_full_state(Some(&id), None);
            }
        }
    }

    fn update_role(&mut self, reconnected: bool) {
        if self.live && self.presence_ready {
            if self.is_room_owner() || self.peers.iter().any(|p| p.peer_id == self.owner_id) {
                self.saw_owner = true;
                self.owner_gone_since = None;
                self.owner_away = false;
            } else {
                // A host reconnecting is gone for a second or two. Don't reshuffle the room for that.
                let grace = if self.saw_owner { HOST_AWAY_GRACE_MS } else { 0.0 };
                let since = *self.owner_gone_since.get_or_insert(self.now);
                self.owner_away = self.owner_away || self.now - since >= grace;
            }
        }
        self.acting_host = if self.owner_away {
            elect_acting_host(self.peers.iter().chain([&self.me]), &self.owner_id, &self.remotes)
        } else {
            None
        };
        let authority_id =
            if self.owner_away { self.acting_host.as_ref().map(|p| p.peer_id.clone()) } else { Some(self.owner_id.clone()) };
        let is_authority = authority_id.as_ref() == Some(&self.me.peer_id) && !self.other_session_leads;
        if !reconnected && is_authority == self.is_authority && authority_id == self.authority_id {
            return;
        }

        if self.is_authority && !is_authority {
            self.was_authority_until = self.now + HANDOFF_WINDOW_MS;
            if authority_id.as_ref() == Some(&self.owner_id) && !self.is_room_owner() {
                self.send_handoff();
            }
        }
        if is_authority && !self.is_authority {
            self.set_anchor(self.target(), self.now, self.anchor.provisional);
            self.player.set_rate(1.0);
        }
        self.is_authority = is_authority;
        self.authority_id = authority_id;

        // A new authority means a new clock to measure against.
        self.clock.reset();
        self.pending_requests.clear();
        self.host_answers_pings = false;
        self.clock_fallback_at = None;
        self.drift.reset();
        self.last_ping_heard = self.now;
        self.clock_due = if is_authority { Vec::new() } else { CLOCK_BURST_MS.iter().map(|ms| self.now + ms).collect() };
    }

    // ---- The heartbeat ----

    /// Call often (every 20 ms or so).
    pub fn tick(&mut self) {
        self.update_role(false);
        self.run_timers();
        self.watch_player();
        if self.is_authority && self.infinite && self.playing && self.now >= self.next_recommendation_at && self.next_row().is_none() {
            self.find_song();
        }
    }

    fn run_timers(&mut self) {
        let now = self.now;
        if self.live && self.clock_due.iter().any(|t| *t <= now) {
            self.clock_due.retain(|t| *t > now);
            self.sample_clock();
            if self.clock_due.is_empty() {
                self.clock_due.push(now + CLOCK_STEADY_MS);
            }
        }
        if self.clock_fallback_at.is_some_and(|t| t <= now) {
            self.clock_fallback_at = None;
            if !self.host_answers_pings {
                self.request_sync(false);
            }
        }
        if self.is_authority {
            if now - self.last_ping_sent >= PING_MS {
                self.send_ping();
            }
            if now >= self.hold_pings_until {
                for (id, sent_at) in std::mem::take(&mut self.deferred_syncs) {
                    self.send_full_state(Some(&id), sent_at);
                }
            }
        } else if self.live && now - self.last_ping_heard > PING_STALE_MS {
            self.request_sync(false);
            self.last_ping_heard = now - PING_STALE_MS / 2.0; // try again shortly
        }
        if self.manual_sync_until.is_some_and(|t| t <= now) {
            self.manual_sync_until = None;
            self.notify(Tone::Bad, "The host didn’t answer. Still trying in the background.");
        }
        if self.playing && now - self.last_progress_save >= SAVE_PROGRESS_MS {
            self.save_playback();
        }
        if self.skip_at.is_some_and(|t| t <= now) {
            self.skip_at = None;
            if self.is_authority {
                self.advance();
            }
        }
    }

    fn watch_player(&mut self) {
        let now = self.now;
        if self.current.is_none() {
            self.health = Health::Idle;
            self.drift_ms = None;
            return;
        }
        if self.source == Source::Loading && self.anchor.provisional && self.is_authority && self.peers.is_empty() {
            self.anchor.at = now; // alone, there is nobody to keep up with while this downloads
        }
        if self.anchor.provisional && now - self.anchor.at > PROVISIONAL_MS {
            self.anchor.provisional = false;
        }

        let state = if self.source == Source::Ready { self.player.state() } else { PlayerState::Empty };
        if state == PlayerState::Failed {
            self.retry_audio();
            return;
        }
        if self.playing && state == PlayerState::Ended {
            let cut_off = self.duration > 0.0 && self.player.position() < self.duration - CUT_OFF_SEC;
            if cut_off && !self.retried {
                self.retry_audio();
            } else if self.is_authority {
                self.advance();
                return;
            }
        }
        // The authority keeps the room moving even if its own player can't get going.
        if self.is_authority && self.playing && self.duration > 0.0 && state != PlayerState::Playing && self.target() > self.duration + 2.0 {
            self.advance();
            return;
        }

        let flowing = state == PlayerState::Playing && self.playing;
        if flowing && !self.flowing {
            self.on_audible();
        }
        self.flowing = flowing;

        self.drift_ms = None;
        self.health = if self.locally_paused {
            Health::Detached
        } else if self.source == Source::Failed {
            Health::Failed
        } else if !self.playing {
            Health::Paused
        } else if !flowing {
            Health::Loading
        } else if self.is_authority {
            self.set_anchor(self.player.position(), now, false);
            Health::Host
        } else if self.anchor.provisional {
            Health::Loading // until the host has really started, its position is only a guess
        } else {
            self.follow_room()
        };
    }

    fn retry_audio(&mut self) {
        let Some(id) = self.current.as_ref().map(|v| v.id.clone()) else { return };
        if std::mem::replace(&mut self.retried, true) {
            self.track_failed();
        } else {
            self.has_started = false;
            self.flowing = false;
            self.request_audio(&id, true);
        }
    }

    /// Our audio has just started, or come back after a gap.
    fn on_audible(&mut self) {
        let first = !std::mem::replace(&mut self.has_started, true);
        self.failures = 0;
        if self.is_authority {
            let pos = self.player.position();
            let behind = self.target() - pos;
            let others_moved_on = !self.anchor.provisional && !self.peers.is_empty() && behind > 1.0;
            if others_moved_on && self.now - self.last_self_align > 20_000.0 {
                // We stalled but the others kept going: catch up instead of pulling everyone back.
                self.last_self_align = self.now;
                self.align(0.3);
            } else {
                self.set_anchor(pos, self.now, false);
            }
            self.send_ping();
        } else if !first {
            self.drift.clear_history();
        } else if !self.anchor.provisional && (self.target() - self.player.position()).abs() > 2.0 {
            self.align(0.3);
        }
    }

    fn follow_room(&mut self) -> Health {
        let off = self.target() - self.player.position();
        self.drift_ms = Some(off * 1000.0);
        if self.duration > 0.0 && self.target() > self.duration - 1.0 {
            return Health::Synced;
        }
        if self.now - self.last_drift_tick >= DRIFT_TICK_MS {
            self.last_drift_tick = self.now;
            match self.drift.update(off, self.now) {
                Correction::Rate(rate) => self.player.set_rate(rate),
                Correction::Jump(by) => self.jump(by),
            }
        }
        if off.abs() > 0.3 { Health::Adjusting } else { Health::Synced }
    }

    // ---- Actions ----

    /// Play/pause button: controls the room, or just this computer for listeners.
    pub fn toggle_play(&mut self) {
        if self.locally_paused {
            self.rejoin();
        } else if self.can_control() {
            if self.playing { self.pause_room() } else { self.play_room() }
        } else if self.playing {
            self.locally_paused = true;
            self.player.set_playing(false);
        }
    }

    fn play_room(&mut self) {
        if self.current.is_none() || self.source == Source::Failed {
            if let Some(video) = self.current.clone().or_else(|| self.queue.first().cloned()) {
                self.play_video(video);
            }
            return;
        }
        let pos = if self.player.state() == PlayerState::Ended { 0.0 } else { self.position() };
        self.apply_play(pos, self.now);
        let at = self.host_now();
        self.command(SyncData::Play { time: Some(pos), at });
        self.save_playback();
    }

    fn pause_room(&mut self) {
        let pos = self.position();
        self.apply_pause(pos);
        let at = self.host_now();
        self.command(SyncData::Pause { time: Some(pos), at });
        self.save_playback();
    }

    fn rejoin(&mut self) {
        self.locally_paused = false;
        self.drift.reset();
        self.flowing = false;
        if self.playing {
            self.align(0.05);
            self.player.set_playing(true);
        }
        self.request_sync(true);
    }

    pub fn seek(&mut self, time: f64) {
        if !self.can_control() || !time.is_finite() || self.current.is_none() {
            return;
        }
        let time = if self.duration > 1.0 { time.clamp(0.0, self.duration - 0.5) } else { time.max(0.0) };
        self.apply_seek(time, self.now);
        let at = self.host_now();
        self.command(SyncData::Seek { time, at });
        self.save_playback();
    }

    pub fn play_video(&mut self, video: VideoItem) {
        if !self.can_control() || !is_video_id(&video.id) {
            return;
        }
        let video = ensure_row_id(video);
        self.locally_paused = false;
        self.apply_track(video.clone(), 0.0, self.now, true, true);
        let at = self.host_now();
        self.command(SyncData::PlayVideo { video, at });
        self.save_playback();
    }

    pub fn next(&mut self) {
        if self.can_control() {
            self.failures = 0;
            self.advance();
        }
    }

    fn advance(&mut self) {
        if self.current.is_none() {
            return;
        }
        if let Some(video) = self.next_row().cloned() {
            // Moving on by itself must not end someone's own pause.
            let detached = self.locally_paused;
            self.play_video(video);
            if detached {
                self.locally_paused = true;
            }
        } else if self.infinite {
            self.play_when_found = true;
            self.find_song();
        } else if self.playing {
            self.pause_room();
        }
    }

    pub fn previous(&mut self) {
        if !self.can_control() || self.current.is_none() {
            return;
        }
        match self.current_index() {
            Some(i) if i > 0 && self.position() < 5.0 => self.play_video(self.queue[i - 1].clone()),
            _ => self.seek(0.0),
        }
    }

    /// Returns how many were added.
    pub fn add_videos(&mut self, videos: Vec<VideoItem>) -> usize {
        if !self.can_control() {
            return 0;
        }
        let rows: Vec<VideoItem> = videos
            .into_iter()
            .filter(|v| is_video_id(&v.id))
            .map(|v| ensure_row_id(VideoItem { queue_item_id: None, ..v }))
            .collect();
        let Some(first) = rows.first().cloned() else { return 0 };
        let count = self.add_rows(rows.clone());
        if !self.is_authority {
            let until = self.now + UNCONFIRMED_MS;
            self.unconfirmed.extend(rows.iter().map(|v| (v.clone(), until)));
        }
        self.send_rows(rows);
        if self.current.is_none() {
            self.play_video(first);
        }
        count
    }

    pub fn remove(&mut self, ids: Vec<String>) {
        if self.can_control() && !ids.is_empty() {
            self.remove_rows(&ids);
            self.command(SyncData::QueueRemoveBatch { item_ids: ids });
        }
    }

    pub fn clear_queue(&mut self) {
        if self.can_control() {
            self.apply_clear();
            self.command(SyncData::QueueClear);
        }
    }

    pub fn toggle_infinite(&mut self) {
        if self.can_control() {
            let enabled = !self.infinite;
            self.infinite = enabled;
            self.next_recommendation_at = NEVER;
            self.command(SyncData::InfiniteQueueToggle { enabled });
            self.save("infinite_queue", json!(enabled));
        }
    }

    pub fn set_remote(&mut self, identity: String, value: bool) {
        if self.is_authority {
            self.set_remote_flag(identity.clone(), value);
            self.command(SyncData::GrantRemote { target_email: identity, value });
            let remotes: Vec<&String> = self.remotes.iter().collect();
            let remotes = json!(remotes);
            self.save("remote_users", remotes);
        }
    }

    pub fn send_chat(&mut self, text: String) -> bool {
        self.send(SyncData::Chat { payload: text }, None)
    }

    pub fn request_song(&mut self, video: VideoItem) {
        let title = video.title.clone();
        if self.send(SyncData::RequestSong { video }, None) {
            self.notify(Tone::Good, format!("Asked the host for “{title}”"));
        } else {
            self.notify(Tone::Bad, "You’re offline. Try again in a moment.");
        }
    }

    pub fn resync(&mut self) {
        if self.is_authority {
            self.send_full_state(None, None);
            self.notify(Tone::Good, "Everyone is being synced to you");
        } else if self.live && self.manual_sync_until.is_none() {
            self.drift.reset();
            self.manual_sync_until = Some(self.now + MANUAL_SYNC_TIMEOUT_MS);
            self.request_sync(true);
        }
    }

    // ---- Infinite queue ----

    fn find_song(&mut self) {
        if !self.finding_song && (self.current.is_some() || !self.queue.is_empty()) {
            self.finding_song = true;
            self.wants_recommendation = true;
        }
    }

    pub fn on_recommendation(&mut self, pick: Option<VideoItem>) {
        self.finding_song = false;
        let play = std::mem::take(&mut self.play_when_found);
        match pick {
            Some(video) if self.infinite || play => {
                self.recommended.insert(video.id.clone());
                let video = ensure_row_id(VideoItem { queue_item_id: None, added_by_infinite: Some(true), ..video });
                self.add_rows(vec![video.clone()]);
                self.send_rows(vec![video.clone()]);
                if play {
                    self.play_video(video);
                }
            }
            Some(_) => {}
            None => {
                self.next_recommendation_at = self.now + RETRY_RECOMMENDATION_MS;
                if play {
                    self.pause_room();
                    self.notify(Tone::Bad, "Couldn’t find a similar song. Add one to keep going.");
                }
            }
        }
    }
}

#[cfg(test)]
#[path = "engine_tests.rs"]
mod tests;
