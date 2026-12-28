//! Supabase Realtime: room messages, who is here, and staying connected.

use crate::config::{supabase_key, supabase_url};
use crate::models::{PeerInfo, SyncData, UserSession};
use crate::sync::queue::random_token;
use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Map, Value};
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use tokio::sync::mpsc;
use tokio::time::{sleep, timeout, Duration, Instant};
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::protocol::Message;

pub const PROTOCOL_VERSION: u32 = 2;
const GLOBAL_TOPIC: &str = "realtime:public:rooms_global";
const HEARTBEAT: Duration = Duration::from_secs(15);
/// With no traffic at all for this long (heartbeats are answered), the connection is dead.
const SILENCE_LIMIT: Duration = Duration::from_secs(35);

#[derive(Debug, Clone)]
pub struct Sender {
    pub id: String,
    pub email: String,
    pub name: String,
}

#[derive(Debug)]
pub enum RealtimeEvent {
    Connected,
    Disconnected,
    /// `at` is when it arrived.
    Message { sender: Sender, data: Box<SyncData>, at: f64 },
    /// `other_session_leads`: this person also has the room open somewhere newer.
    Peers { peers: Vec<PeerInfo>, other_session_leads: bool },
}

type Socket = tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

fn socket_url() -> String {
    let base = supabase_url().replacen("http", "ws", 1);
    format!("{base}/realtime/v1/websocket?apikey={}&vsn=1.0.0", supabase_key())
}

async fn connect() -> Result<Socket, String> {
    match timeout(Duration::from_secs(10), connect_async(socket_url())).await {
        Ok(Ok((socket, _))) => Ok(socket),
        Ok(Err(e)) => Err(e.to_string()),
        Err(_) => Err("timed out".into()),
    }
}

fn join_message(topic: &str, key: Option<&str>, reference: &str) -> Value {
    let mut presence = json!({ "enabled": true });
    if let Some(key) = key {
        presence["key"] = json!(key);
    }
    json!({
        "topic": topic, "event": "phx_join", "ref": reference, "join_ref": reference,
        "payload": { "config": {
            "broadcast": { "self": false, "ack": false }, "presence": presence,
            "postgres_changes": [], "private": false
        } }
    })
}

fn track_message(topic: &str, join_ref: &str, reference: u64, meta: &Value) -> Value {
    json!({
        "topic": topic, "event": "presence", "ref": reference.to_string(), "join_ref": join_ref,
        "payload": { "type": "presence", "event": "track", "payload": meta }
    })
}

async fn send_json(socket: &mut Socket, value: &Value) -> Result<(), ()> {
    socket.send(Message::Text(value.to_string())).await.map_err(|_| ())
}

/// Presence as Phoenix defines it: each person may have several connections ("metas").
#[derive(Default)]
struct Presence {
    entries: HashMap<String, Vec<Value>>,
}

impl Presence {
    fn metas(value: &Value) -> Vec<Value> {
        value["metas"].as_array().or_else(|| value.as_array()).cloned().unwrap_or_default()
    }

    fn replace(&mut self, state: &Map<String, Value>) {
        self.entries = state.iter().map(|(k, v)| (k.clone(), Self::metas(v))).collect();
    }

    /// Someone updating their details arrives as a join of the new entry and a leave of the
    /// old one, so a leave may only remove the connection it names.
    fn apply(&mut self, payload: &Value) {
        let reference = |m: &Value| m["phx_ref"].as_str().map(str::to_string);
        if let Some(joins) = payload["joins"].as_object() {
            for (key, value) in joins {
                let list = self.entries.entry(key.clone()).or_default();
                for meta in Self::metas(value) {
                    list.retain(|m| reference(m).is_none() || reference(m) != reference(&meta));
                    list.push(meta);
                }
            }
        }
        if let Some(leaves) = payload["leaves"].as_object() {
            for (key, value) in leaves {
                let gone: HashSet<Option<String>> = Self::metas(value).iter().map(reference).collect();
                if let Some(list) = self.entries.get_mut(key) {
                    list.retain(|m| !gone.contains(&reference(m)));
                    if list.is_empty() {
                        self.entries.remove(key);
                    }
                }
            }
        }
    }

    fn joined_at(meta: &Value) -> f64 {
        meta["joined_at"].as_f64().unwrap_or(0.0)
    }

    fn peers(&self, my_id: &str) -> Vec<PeerInfo> {
        let mut peers: Vec<PeerInfo> = self
            .entries
            .iter()
            .filter(|(key, metas)| key.as_str() != my_id && !metas.is_empty())
            .map(|(key, metas)| {
                let newest = metas.iter().max_by(|a, b| Self::joined_at(a).total_cmp(&Self::joined_at(b)));
                let text = |name: &str| {
                    newest.and_then(|m| m[name].as_str()).filter(|s| !s.is_empty() && *s != "Unknown").map(str::to_string)
                };
                let email = text("user_email").unwrap_or_else(|| key.clone());
                let username = text("username").unwrap_or_else(|| email.split('@').next().unwrap_or("Guest").to_string());
                PeerInfo { peer_id: key.clone(), user_email: email, username }
            })
            .collect();
        peers.sort_by(|a, b| a.username.to_lowercase().cmp(&b.username.to_lowercase()).then(a.peer_id.cmp(&b.peer_id)));
        peers
    }

    fn other_session_leads(&self, my_id: &str, session: &str, joined_at: f64) -> bool {
        self.entries.get(my_id).is_some_and(|metas| {
            metas.iter().any(|m| m["session"].as_str().is_some_and(|s| s != session) && Self::joined_at(m) > joined_at)
        })
    }
}

type Outgoing = (SyncData, Option<String>);

/// One room's connection. Leaves the room when dropped.
pub struct RealtimeClient {
    tx: mpsc::UnboundedSender<Outgoing>,
    rx: crossbeam_channel::Receiver<RealtimeEvent>,
    live: Arc<AtomicBool>,
}

impl RealtimeClient {
    pub fn new(room_id: String, user: UserSession) -> Self {
        let (tx, rx_out) = mpsc::unbounded_channel();
        let (tx_in, rx) = crossbeam_channel::unbounded();
        let live = Arc::new(AtomicBool::new(false));
        tokio::spawn(run_room(room_id, user, rx_out, tx_in, live.clone()));
        Self { tx, rx, live }
    }

    /// False when offline: a command that can't be delivered now must not arrive later.
    pub fn send(&self, data: SyncData, target: Option<String>) -> bool {
        self.live.load(Ordering::Acquire) && self.tx.send((data, target)).is_ok()
    }

    pub fn try_recv(&self) -> Option<RealtimeEvent> {
        self.rx.try_recv().ok()
    }
}

async fn run_room(
    room_id: String,
    user: UserSession,
    mut rx_out: mpsc::UnboundedReceiver<Outgoing>,
    tx: crossbeam_channel::Sender<RealtimeEvent>,
    live: Arc<AtomicBool>,
) {
    let topic = format!("realtime:room:{room_id}");
    let session = random_token();
    let joined_at = crate::util::now_ms();
    let meta = json!({
        "user_email": user.email, "username": user.username,
        "session": session, "joined_at": joined_at, "protocol": PROTOCOL_VERSION
    });
    let global_meta = json!({ "room_id": room_id, "user_id": user.id });
    let mut failures = 0u32;

    loop {
        let mut socket = match connect().await {
            Ok(socket) => socket,
            Err(e) => {
                eprintln!("[Realtime] Could not connect: {e}");
                failures += 1;
                // Give up waiting early if the room was left meanwhile.
                if rx_out.is_closed() {
                    return;
                }
                sleep(Duration::from_secs(u64::from(failures.min(4)) * 2)).await;
                continue;
            }
        };

        let mut reference = 10u64;
        let mut next_ref = || {
            reference += 1;
            reference
        };
        let mut presence = Presence::default();
        let mut heartbeat = tokio::time::interval(HEARTBEAT);
        let mut last_heard = Instant::now();
        let _ = send_json(&mut socket, &join_message(&topic, Some(&user.id), "1")).await;
        let _ = send_json(&mut socket, &join_message(GLOBAL_TOPIC, Some(&user.id), "2")).await;

        loop {
            tokio::select! {
                _ = heartbeat.tick() => {
                    if last_heard.elapsed() > SILENCE_LIMIT {
                        break;
                    }
                    let beat = json!({ "topic": "phoenix", "event": "heartbeat", "payload": {}, "ref": next_ref().to_string() });
                    if send_json(&mut socket, &beat).await.is_err() {
                        break;
                    }
                }

                outgoing = rx_out.recv() => {
                    let Some((data, target)) = outgoing else {
                        // The room was left.
                        for (t, join_ref) in [(topic.as_str(), "1"), (GLOBAL_TOPIC, "2")] {
                            let _ = send_json(&mut socket, &json!({
                                "topic": t, "event": "phx_leave", "payload": {}, "ref": next_ref().to_string(), "join_ref": join_ref
                            })).await;
                        }
                        let _ = socket.close(None).await;
                        return;
                    };
                    let mut envelope = json!({
                        "sender": user.id, "senderEmail": user.email, "senderName": user.username,
                        "session": session, "data": data
                    });
                    if let Some(target) = target {
                        envelope["target"] = json!(target);
                    }
                    let message = json!({
                        "topic": topic, "event": "broadcast", "ref": next_ref().to_string(), "join_ref": "1",
                        "payload": { "type": "broadcast", "event": "message", "payload": envelope }
                    });
                    if send_json(&mut socket, &message).await.is_err() {
                        break;
                    }
                }

                message = socket.next() => {
                    let text = match message {
                        Some(Ok(Message::Text(text))) => text,
                        Some(Ok(Message::Close(_)) | Err(_)) | None => break,
                        Some(Ok(_)) => { last_heard = Instant::now(); continue; }
                    };
                    last_heard = Instant::now();
                    let Ok(v) = serde_json::from_str::<Value>(&text) else { continue };
                    let (event, payload) = (v["event"].as_str().unwrap_or(""), &v["payload"]);
                    let is_room = v["topic"].as_str() == Some(topic.as_str());

                    match event {
                        "phx_reply" if v["ref"] == "1" => {
                            if payload["status"] != "ok" {
                                eprintln!("[Realtime] Could not join the room: {}", payload["response"]);
                                break;
                            }
                            let track = track_message(&topic, "1", next_ref(), &meta);
                            if send_json(&mut socket, &track).await.is_err() {
                                break;
                            }
                            failures = 0;
                            // Anything said while we were away is out of date.
                            while rx_out.try_recv().is_ok() {}
                            live.store(true, Ordering::Release);
                            let _ = tx.send(RealtimeEvent::Connected);
                        }
                        "phx_reply" if v["ref"] == "2" => {
                            let _ = send_json(&mut socket, &track_message(GLOBAL_TOPIC, "2", next_ref(), &global_meta)).await;
                        }
                        "phx_error" | "phx_close" if is_room => break,
                        "presence_state" | "presence_diff" if is_room => {
                            match payload.as_object() {
                                Some(state) if event == "presence_state" => presence.replace(state),
                                _ => presence.apply(payload),
                            }
                            let _ = tx.send(RealtimeEvent::Peers {
                                peers: presence.peers(&user.id),
                                other_session_leads: presence.other_session_leads(&user.id, &session, joined_at),
                            });
                        }
                        "broadcast" if is_room => {
                            if let Some(event) = read_broadcast(&payload["payload"], &user.id, &session) {
                                let _ = tx.send(event);
                            }
                        }
                        _ => {}
                    }
                }
            }
        }

        live.store(false, Ordering::Release);
        if tx.send(RealtimeEvent::Disconnected).is_err() || rx_out.is_closed() {
            return;
        }
        failures += 1;
        sleep(Duration::from_secs(u64::from(failures.min(4)))).await;
    }
}

fn read_broadcast(envelope: &Value, my_id: &str, session: &str) -> Option<RealtimeEvent> {
    let id = envelope["sender"].as_str()?;
    if envelope["target"].as_str().is_some_and(|t| t != my_id) {
        return None;
    }
    if id == my_id && envelope["session"].as_str().is_none_or(|s| s == session) {
        return None;
    }
    let text = |name: &str| envelope[name].as_str().filter(|s| !s.is_empty());
    let data = serde_json::from_value::<SyncData>(envelope["data"].clone()).ok()?;
    Some(RealtimeEvent::Message {
        sender: Sender {
            id: id.to_string(),
            email: text("senderEmail").unwrap_or(id).to_string(),
            name: text("senderName").or(text("senderEmail")).unwrap_or("Guest").to_string(),
        },
        data: Box::new(data),
        at: crate::util::now_ms(),
    })
}

/// Live number of people per room, for the lobby.
pub struct GlobalPresenceClient {
    rx: crossbeam_channel::Receiver<HashMap<String, usize>>,
}

impl GlobalPresenceClient {
    pub fn new() -> Self {
        let (tx, rx) = crossbeam_channel::unbounded();
        tokio::spawn(run_global(tx));
        Self { rx }
    }

    pub fn try_recv(&self) -> Option<HashMap<String, usize>> {
        self.rx.try_iter().last()
    }
}

async fn run_global(tx: crossbeam_channel::Sender<HashMap<String, usize>>) {
    loop {
        if let Ok(mut socket) = connect().await {
            let mut presence = Presence::default();
            let mut heartbeat = tokio::time::interval(HEARTBEAT);
            let mut last_heard = Instant::now();
            let mut reference = 1u64;
            let _ = send_json(&mut socket, &join_message(GLOBAL_TOPIC, None, "1")).await;
            loop {
                tokio::select! {
                    _ = heartbeat.tick() => {
                        reference += 1;
                        let beat = json!({ "topic": "phoenix", "event": "heartbeat", "payload": {}, "ref": reference.to_string() });
                        if last_heard.elapsed() > SILENCE_LIMIT || send_json(&mut socket, &beat).await.is_err() {
                            break;
                        }
                    }
                    message = socket.next() => {
                        let text = match message {
                            Some(Ok(Message::Text(text))) => text,
                            Some(Ok(Message::Close(_)) | Err(_)) | None => break,
                            Some(Ok(_)) => { last_heard = Instant::now(); continue; }
                        };
                        last_heard = Instant::now();
                        let Ok(v) = serde_json::from_str::<Value>(&text) else { continue };
                        match (v["event"].as_str(), v["payload"].as_object()) {
                            (Some("presence_state"), Some(state)) => presence.replace(state),
                            (Some("presence_diff"), _) => presence.apply(&v["payload"]),
                            _ => continue,
                        }
                        if tx.send(count_people(&presence)).is_err() {
                            return;
                        }
                    }
                }
            }
        }
        sleep(Duration::from_secs(4)).await;
    }
}

/// People, not connections: one person may have the room open twice.
fn count_people(presence: &Presence) -> HashMap<String, usize> {
    let mut rooms: HashMap<String, HashSet<&str>> = HashMap::new();
    for (key, metas) in &presence.entries {
        for meta in metas {
            if let Some(room) = meta["room_id"].as_str().filter(|r| !r.is_empty()) {
                rooms.entry(room.to_string()).or_default().insert(meta["user_id"].as_str().unwrap_or(key));
            }
        }
    }
    rooms.into_iter().map(|(room, people)| (room, people.len())).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn state(v: Value) -> Presence {
        let mut p = Presence::default();
        p.replace(v.as_object().unwrap());
        p
    }

    #[test]
    fn refreshing_presence_does_not_remove_the_person() {
        let mut p = state(json!({ "a": { "metas": [{ "phx_ref": "1", "username": "Amaya", "user_email": "a@x" }] } }));
        p.apply(&json!({
            "joins": { "a": { "metas": [{ "phx_ref": "2", "username": "Amaya", "user_email": "a@x" }] } },
            "leaves": { "a": { "metas": [{ "phx_ref": "1" }] } }
        }));
        assert_eq!(p.peers("me").len(), 1);
        p.apply(&json!({ "joins": {}, "leaves": { "a": { "metas": [{ "phx_ref": "2" }] } } }));
        assert!(p.peers("me").is_empty());
    }

    #[test]
    fn the_newest_session_of_the_same_person_leads() {
        let p = state(json!({ "me": { "metas": [
            { "phx_ref": "1", "session": "old", "joined_at": 10 }, { "phx_ref": "2", "session": "new", "joined_at": 20 }
        ] } }));
        assert!(p.other_session_leads("me", "old", 10.0));
        assert!(!p.other_session_leads("me", "new", 20.0));
        assert!(p.peers("me").is_empty());
    }

    #[test]
    fn ignores_messages_for_others_and_our_own_echo() {
        let msg = |extra: Value| {
            let mut m = json!({ "sender": "a", "data": { "type": "chat", "payload": "hi" } });
            m.as_object_mut().unwrap().extend(extra.as_object().unwrap().clone());
            read_broadcast(&m, "me", "s1")
        };
        assert!(msg(json!({})).is_some());
        assert!(msg(json!({ "target": "someone" })).is_none());
        assert!(msg(json!({ "sender": "me" })).is_none());
        assert!(msg(json!({ "sender": "me", "session": "s1" })).is_none());
        assert!(msg(json!({ "sender": "me", "session": "s2" })).is_some());
    }
}
