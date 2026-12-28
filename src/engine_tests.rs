//! Several engines talking over a simulated network, each with its own clock error.

use super::*;
use std::cell::RefCell;
use std::rc::Rc;

/// A player whose audio runs on the simulated clock.
#[derive(Default)]
struct FakeState {
    loaded: bool,
    playing: bool,
    pos: f64,
    /// Seconds of silence before audio (re)starts after a load or seek.
    silent_for: f64,
    rate: f64,
    seeks: u32,
    fails: bool,
    ends_at: f64,
}

#[derive(Clone)]
struct FakePlayer(Rc<RefCell<FakeState>>, f64);

impl FakePlayer {
    fn new(seek_cost: f64) -> Self {
        Self(Rc::new(RefCell::new(FakeState { rate: 1.0, ends_at: 200.0, ..Default::default() })), seek_cost)
    }
    fn run(&self, dt: f64) {
        let mut s = self.0.borrow_mut();
        if s.loaded && s.playing {
            if s.silent_for > 0.0 {
                s.silent_for -= dt;
            } else {
                s.pos = (s.pos + dt * s.rate).min(s.ends_at);
            }
        }
    }
}

impl Player for FakePlayer {
    fn load(&self, _: &str, start: f64, playing: bool) {
        let mut s = self.0.borrow_mut();
        s.loaded = true;
        s.playing = playing;
        s.pos = start;
        s.silent_for = self.1;
    }
    fn stop(&self) {
        self.0.borrow_mut().loaded = false;
    }
    fn set_playing(&self, playing: bool) {
        self.0.borrow_mut().playing = playing;
    }
    fn seek(&self, position: f64) {
        let mut s = self.0.borrow_mut();
        s.pos = position;
        s.silent_for = self.1;
        s.seeks += 1;
    }
    fn nudge(&self, _: f64) -> bool {
        false
    }
    fn set_rate(&self, rate: f64) {
        self.0.borrow_mut().rate = rate;
    }
    fn position(&self) -> f64 {
        self.0.borrow().pos
    }
    fn state(&self) -> PlayerState {
        let s = self.0.borrow();
        match () {
            () if !s.loaded => PlayerState::Empty,
            () if s.fails => PlayerState::Failed,
            () if s.pos >= s.ends_at => PlayerState::Ended,
            () if !s.playing => PlayerState::Paused,
            () if s.silent_for > 0.0 => PlayerState::Buffering,
            () => PlayerState::Playing,
        }
    }
}

struct Client {
    engine: Engine<FakePlayer>,
    skew: f64,
    /// One-way network delay and time to fetch a track, in ms.
    delay: f64,
    load_ms: f64,
    loading: Option<(f64, AudioRequest)>,
    online: bool,
}

struct Net {
    now: f64,
    clients: Vec<Client>,
    wire: Vec<(f64, usize, Sender, SyncData)>,
}

const OWNER: &str = "m-owner";

fn person(id: &str) -> PeerInfo {
    PeerInfo { peer_id: id.into(), user_email: format!("{id}@x"), username: id.into() }
}

fn song(n: usize) -> VideoItem {
    VideoItem { id: format!("video{n:06}"), title: format!("Song {n}"), queue_item_id: Some(format!("row{n}")), ..Default::default() }
}

fn room(songs: usize) -> Room {
    serde_json::from_value(json!({
        "id": "r", "host_id": OWNER, "name": "Room", "queue": (0..songs).map(song).collect::<Vec<_>>()
    }))
    .unwrap()
}

impl Net {
    fn new() -> Self {
        Self { now: 1_000_000.0, clients: Vec::new(), wire: Vec::new() }
    }

    fn join(&mut self, id: &str, room: &Room, skew: f64, delay: f64, load_ms: f64) -> usize {
        let engine = Engine::new(FakePlayer::new(0.15), person(id), room, None, self.now + skew);
        self.clients.push(Client { engine, skew, delay, load_ms, loading: None, online: false });
        let i = self.clients.len() - 1;
        self.set_online(i, true);
        i
    }

    fn set_online(&mut self, i: usize, online: bool) {
        self.clients[i].online = online;
        let now = self.now + self.clients[i].skew;
        let engine = &mut self.clients[i].engine;
        engine.now = now;
        if online { engine.on_connected() } else { engine.on_disconnected() }
        self.presence();
    }

    fn presence(&mut self) {
        let people: Vec<(usize, PeerInfo)> =
            self.clients.iter().enumerate().filter(|(_, c)| c.online).map(|(i, c)| (i, c.engine.me.clone())).collect();
        for (i, c) in self.clients.iter_mut().enumerate().filter(|(_, c)| c.online) {
            c.engine.now = self.now + c.skew;
            c.engine.on_peers(people.iter().filter(|(j, _)| *j != i).map(|(_, p)| p.clone()).collect(), false);
        }
    }

    fn e(&mut self, i: usize) -> &mut Engine<FakePlayer> {
        self.clients[i].engine.now = self.now + self.clients[i].skew;
        &mut self.clients[i].engine
    }

    fn run(&mut self, seconds: f64) {
        for _ in 0..(seconds * 50.0) as usize {
            self.now += 20.0;
            let due: Vec<_> = {
                let now = self.now;
                let (due, rest) = self.wire.drain(..).partition(|m| m.0 <= now);
                self.wire = rest;
                due
            };
            for (_, to, sender, data) in due {
                if self.clients[to].online {
                    self.e(to).on_message(&sender, data);
                }
            }
            for i in 0..self.clients.len() {
                let now = self.now;
                let c = &mut self.clients[i];
                c.engine.now = now + c.skew;
                c.engine.player.run(0.02);
                if let Some(request) = c.engine.audio_request.take() {
                    c.loading = Some((now + c.load_ms, request));
                }
                if c.loading.as_ref().is_some_and(|(at, _)| *at <= now) {
                    let (_, request) = c.loading.take().unwrap();
                    c.engine.on_audio(request.ticket, Ok(("file".into(), 200.0)));
                }
                c.engine.tick();
                let out = std::mem::take(&mut c.engine.out);
                let (delay, me) = (c.delay, c.engine.me.clone());
                for (data, target) in out {
                    // Over the real wire format, so serialisation is covered too.
                    let data: SyncData = serde_json::from_value(serde_json::to_value(data).unwrap()).unwrap();
                    let sender = Sender { id: me.peer_id.clone(), email: me.user_email.clone(), name: me.username.clone() };
                    for (j, other) in self.clients.iter().enumerate() {
                        if j != i && target.as_ref().is_none_or(|t| *t == other.engine.me.peer_id) {
                            self.wire.push((now + delay + other.delay, j, sender.clone(), data.clone()));
                        }
                    }
                }
            }
        }
    }

    /// How far apart two players really are, in ms.
    fn gap(&self, a: usize, b: usize) -> f64 {
        let pos = |i: usize| self.clients[i].engine.player.position();
        ((pos(a) - pos(b)) * 1000.0).abs()
    }
}

/// Owner plus one listener whose clock is 45 s off.
fn pair() -> (Net, usize, usize) {
    let (mut net, room) = (Net::new(), room(5));
    let host = net.join(OWNER, &room, 0.0, 30.0, 700.0);
    let guest = net.join("a-guest", &room, 45_000.0, 60.0, 2500.0);
    net.run(3.0);
    (net, host, guest)
}

#[test]
fn listeners_match_the_host_despite_wrong_clocks() {
    let (mut net, host, guest) = pair();
    net.e(host).play_video(song(0));
    net.run(12.0);
    assert!(net.gap(host, guest) < 60.0, "{}", net.gap(host, guest));
    assert_eq!(net.e(guest).health, Health::Synced);

    net.e(host).seek(100.0);
    net.run(8.0);
    assert!(net.gap(host, guest) < 60.0, "{}", net.gap(host, guest));
    assert!(net.e(host).position() > 107.0);

    // In step means left alone.
    let before = net.e(guest).player.0.borrow().seeks;
    net.run(30.0);
    assert_eq!(net.e(guest).player.0.borrow().seeks, before);
}

#[test]
fn pause_stops_everyone_at_the_same_spot() {
    let (mut net, host, guest) = pair();
    net.e(host).play_video(song(0));
    net.run(10.0);
    net.e(host).toggle_play();
    net.run(1.0);
    assert!(!net.e(guest).playing);
    assert!(net.gap(host, guest) < 60.0);
    net.e(host).toggle_play();
    net.run(6.0);
    assert!(net.gap(host, guest) < 60.0, "{}", net.gap(host, guest));
}

#[test]
fn pausing_while_a_song_loads_is_respected() {
    let (mut net, host, _) = pair();
    net.e(host).play_video(song(0));
    net.run(0.2);
    net.e(host).toggle_play();
    net.run(5.0);
    assert!(!net.e(host).player.0.borrow().playing);
    assert_eq!(net.e(host).position(), 0.0);
}

#[test]
fn only_people_with_control_are_obeyed() {
    let (mut net, host, guest) = pair();
    let stranger = Sender { id: "a-guest".into(), email: "a-guest@x".into(), name: "a".into() };
    net.e(host).on_message(&stranger, SyncData::QueueClear);
    let mut state = net.e(guest).state_payload();
    state.queue = Some(Vec::new());
    net.e(host).on_message(&stranger, SyncData::SyncState { state, client_sent_at: None, host_sent_at: None });
    assert_eq!(net.e(host).queue.len(), 5);

    net.e(host).set_remote("a-guest@x".into(), true);
    net.run(0.5);
    assert!(net.e(guest).can_control());
    net.e(guest).play_video(song(2));
    net.run(10.0);
    assert_eq!(net.e(host).current.as_ref().unwrap().id, song(2).id);
    assert!(net.gap(host, guest) < 60.0, "{}", net.gap(host, guest));
}

#[test]
fn a_listener_can_pause_for_themselves_and_rejoin() {
    let (mut net, host, guest) = pair();
    net.e(host).play_video(song(0));
    net.run(10.0);
    net.e(guest).toggle_play();
    net.run(10.0);
    assert_eq!(net.e(guest).health, Health::Detached);
    assert!(net.e(host).playing);
    net.e(guest).toggle_play();
    net.run(6.0);
    assert!(net.gap(host, guest) < 60.0, "{}", net.gap(host, guest));
}

#[test]
fn someone_stands_in_and_hands_the_room_back() {
    let (mut net, host, guest) = pair();
    net.e(host).play_video(song(0));
    net.run(10.0);
    net.set_online(host, false);
    net.run(1.0);
    assert!(!net.e(guest).is_authority, "a short absence changes nothing");
    net.run(4.0);
    assert!(net.e(guest).is_authority);
    net.e(guest).next();
    net.run(5.0);
    net.set_online(host, true);
    net.run(8.0);
    assert!(net.e(host).is_authority && !net.e(guest).is_authority);
    assert_eq!(net.e(host).current.as_ref().unwrap().id, song(1).id);
    assert!(net.gap(host, guest) < 60.0, "{}", net.gap(host, guest));
    assert!(net.e(guest).take_save(true).is_none(), "a stand-in never writes to the database");
    assert!(net.e(host).take_save(true).is_some());
}

#[test]
fn moves_on_when_a_song_ends_or_fails() {
    let (mut net, host, guest) = pair();
    net.e(host).play_video(song(0));
    net.run(5.0);
    net.e(host).seek(198.0);
    net.run(10.0);
    assert_eq!(net.e(host).current.as_ref().unwrap().id, song(1).id);
    assert_eq!(net.e(guest).current.as_ref().unwrap().id, song(1).id);

    net.e(host).player.0.borrow_mut().fails = true;
    net.run(3.5); // one retry, then a moment to read why it was skipped
    net.e(host).player.0.borrow_mut().fails = false;
    net.run(4.0);
    assert_eq!(net.e(host).current.as_ref().unwrap().id, song(2).id);
}

#[test]
fn removing_the_current_song_continues_with_the_one_after_it() {
    let (mut net, host, _) = pair();
    net.e(host).play_video(song(2));
    net.e(host).remove(vec!["row0".into(), "row2".into()]);
    net.e(host).next();
    assert_eq!(net.e(host).current.as_ref().unwrap().id, song(3).id);
}

#[test]
fn songs_added_while_the_connection_drops_are_not_lost() {
    let (mut net, host, guest) = pair();
    net.e(host).set_remote("a-guest@x".into(), true);
    net.e(host).play_video(song(0));
    net.run(5.0);
    net.set_online(guest, false);
    net.e(guest).add_videos(vec![song(9)]);
    net.run(3.0);
    net.set_online(guest, true);
    net.run(6.0);
    assert_eq!(net.e(host).queue.len(), 6);
    assert_eq!(net.e(guest).queue.len(), 6);
}

#[test]
fn long_queues_reach_new_listeners_in_full() {
    let (mut net, room) = (Net::new(), room(600));
    let host = net.join(OWNER, &room, 0.0, 30.0, 500.0);
    net.run(3.0);
    let guest = net.join("a-guest", &self::room(0), -9000.0, 60.0, 500.0);
    net.run(3.0);
    let expected = net.e(host).queue.clone();
    assert_eq!(net.e(guest).queue, expected);
}

#[test]
fn a_slow_download_does_not_skip_the_start_when_alone() {
    let (mut net, room) = (Net::new(), room(2));
    let host = net.join(OWNER, &room, 0.0, 30.0, 25_000.0);
    net.run(2.0);
    net.e(host).play_video(song(0));
    net.run(26.0);
    assert!(net.e(host).position() < 1.5, "{}", net.e(host).position());
}

#[test]
fn asks_for_a_similar_song_when_the_queue_runs_out() {
    let (mut net, room) = (Net::new(), room(1));
    let host = net.join(OWNER, &room, 0.0, 30.0, 500.0);
    net.run(2.0);
    net.e(host).toggle_infinite();
    net.e(host).play_video(song(0));
    net.run(1.0);
    assert!(net.e(host).wants_recommendation);
    net.e(host).on_recommendation(Some(song(7)));
    assert_eq!(net.e(host).queue.len(), 2);
    net.e(host).next();
    assert_eq!(net.e(host).current.as_ref().unwrap().id, song(7).id);
}
