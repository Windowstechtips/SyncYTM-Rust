use serde::{Deserialize, Deserializer, Serialize};

pub fn deserialize_null_default<'de, D, T>(deserializer: D) -> Result<T, D::Error>
where
    D: Deserializer<'de>,
    T: Default + Deserialize<'de>,
{
    let opt = Option::deserialize(deserializer)?;
    Ok(opt.unwrap_or_default())
}

/// One malformed entry must not make the whole queue (or the whole room list) unreadable.
fn lenient_videos<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Vec<VideoItem>, D::Error> {
    let raw = Option::<Vec<serde_json::Value>>::deserialize(deserializer)?.unwrap_or_default();
    Ok(raw.into_iter().filter_map(|v| serde_json::from_value(v).ok()).collect())
}

fn lenient_videos_opt<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<Vec<VideoItem>>, D::Error> {
    lenient_videos(deserializer).map(Some)
}

fn lenient_video<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<VideoItem>, D::Error> {
    let raw = Option::<serde_json::Value>::deserialize(deserializer)?;
    Ok(raw.and_then(|v| serde_json::from_value(v).ok()))
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct VideoItem {
    #[serde(default, alias = "videoId")]
    pub id: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub title: String,
    #[serde(default, alias = "channelTitle", alias = "uploader", deserialize_with = "deserialize_null_default")]
    pub channel: String,
    #[serde(default)]
    pub thumbnail: Option<String>,
    #[serde(rename = "queueItemId", alias = "queue_item_id", default)]
    pub queue_item_id: Option<String>,
    #[serde(rename = "durationSec", alias = "duration_sec", alias = "duration", default)]
    pub duration_sec: Option<f64>,
    #[serde(rename = "addedByInfinite", alias = "added_by_infinite", default)]
    pub added_by_infinite: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Room {
    pub id: String,
    pub host_id: String,
    pub name: String,
    #[serde(default, alias = "isPrivate", deserialize_with = "deserialize_null_default")]
    pub is_private: bool,
    #[serde(default)]
    pub password_hash: Option<String>,
    #[serde(default, deserialize_with = "lenient_videos")]
    pub queue: Vec<VideoItem>,
    #[serde(default, alias = "currentVideo", deserialize_with = "lenient_video")]
    pub current_video: Option<VideoItem>,
    #[serde(default, alias = "isPlaying", deserialize_with = "deserialize_null_default")]
    pub is_playing: bool,
    #[serde(default)]
    pub progress: Option<f64>,
    #[serde(default)]
    pub last_updated_at: Option<String>,
    #[serde(default, alias = "remoteUsers", deserialize_with = "deserialize_null_default")]
    pub remote_users: Vec<String>,
    #[serde(default, alias = "infiniteQueue", deserialize_with = "deserialize_null_default")]
    pub infinite_queue: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UserSession {
    pub id: String,
    pub email: String,
    pub username: String,
    pub access_token: String,
    #[serde(default)]
    pub refresh_token: Option<String>,
    /// Unix seconds. The access token stops working then, so it is renewed before.
    #[serde(default)]
    pub expires_at: Option<u64>,
}

#[derive(Debug, Clone)]
pub struct ChatMessage {
    pub from_me: bool,
    pub user: String,
    pub text: String,
    pub timestamp: String,
}

#[derive(Debug, Clone, PartialEq)]
pub struct PeerInfo {
    pub peer_id: String,
    pub user_email: String,
    pub username: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RoomStatePayload {
    #[serde(default)]
    pub url: Option<String>,
    #[serde(rename = "isPlaying", default)]
    pub is_playing: bool,
    #[serde(default, deserialize_with = "lenient_videos_opt")]
    pub queue: Option<Vec<VideoItem>>,
    #[serde(rename = "currentVideo", default, deserialize_with = "lenient_video")]
    pub current_video: Option<VideoItem>,
    #[serde(rename = "infiniteQueue", default)]
    pub infinite_queue: Option<bool>,
    #[serde(default)]
    pub time: f64,
}

/// Room messages. Shared with the web app: only ever ADD optional fields and new types.
/// See `docs/SYNC_PROTOCOL.md` in the web repository.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum SyncData {
    #[serde(rename = "sync-state")]
    SyncState {
        state: RoomStatePayload,
        #[serde(rename = "clientSentAt", default)]
        client_sent_at: Option<f64>,
        #[serde(rename = "hostSentAt", default)]
        host_sent_at: Option<f64>,
    },
    #[serde(rename = "request-sync")]
    RequestSync {
        #[serde(rename = "clientSentAt", default)]
        client_sent_at: Option<f64>,
    },
    #[serde(rename = "play")]
    Play {
        #[serde(default)]
        time: Option<f64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        at: Option<f64>,
    },
    #[serde(rename = "pause")]
    Pause {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        time: Option<f64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        at: Option<f64>,
    },
    #[serde(rename = "seek")]
    Seek {
        time: f64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        at: Option<f64>,
    },
    #[serde(rename = "play-video")]
    PlayVideo {
        video: VideoItem,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        at: Option<f64>,
    },
    #[serde(rename = "queue-add")]
    QueueAdd {
        video: VideoItem,
    },
    #[serde(rename = "queue-add-batch")]
    QueueAddBatch {
        videos: Vec<VideoItem>,
    },
    #[serde(rename = "queue-remove")]
    QueueRemove {
        #[serde(rename = "itemId")]
        item_id: String,
    },
    #[serde(rename = "queue-remove-batch")]
    QueueRemoveBatch {
        #[serde(rename = "itemIds")]
        item_ids: Vec<String>,
    },
    #[serde(rename = "queue-clear")]
    QueueClear,
    #[serde(rename = "infinite-queue-toggle")]
    InfiniteQueueToggle {
        enabled: bool,
    },
    #[serde(rename = "request-song")]
    RequestSong {
        video: VideoItem,
    },
    #[serde(rename = "chat")]
    Chat {
        payload: String,
    },
    #[serde(rename = "time-ping", alias = "time-update")]
    TimePing {
        time: f64,
        #[serde(rename = "hostSentAt", default)]
        host_sent_at: Option<f64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        playing: Option<bool>,
        #[serde(rename = "videoId", default, skip_serializing_if = "Option::is_none")]
        video_id: Option<String>,
        #[serde(rename = "queueLength", default, skip_serializing_if = "Option::is_none")]
        queue_length: Option<usize>,
    },
    #[serde(rename = "clock-ping")]
    ClockPing { t0: f64 },
    #[serde(rename = "clock-pong")]
    ClockPong {
        t0: f64,
        #[serde(rename = "hostAt")]
        host_at: f64,
    },
    #[serde(rename = "grant-remote")]
    GrantRemote {
        #[serde(rename = "targetEmail")]
        target_email: String,
        value: bool,
    },
    #[serde(rename = "sync-remotes")]
    SyncRemotes {
        remotes: Vec<String>,
        #[serde(rename = "_fromHost", default)]
        from_host: bool,
    },
    #[serde(rename = "host-handoff")]
    HostHandoff {
        #[serde(default)]
        target: Option<String>,
        state: RoomStatePayload,
    },
    #[serde(rename = "request-host-handoff")]
    RequestHostHandoff,
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn parse(v: serde_json::Value) -> SyncData {
        serde_json::from_value(v).unwrap()
    }

    #[test]
    fn reads_version_1_and_2_messages() {
        assert!(matches!(parse(json!({"type": "pause"})), SyncData::Pause { time: None, at: None }));
        assert!(matches!(parse(json!({"type": "pause", "time": 4.5, "at": 9, "new": 1})), SyncData::Pause { time: Some(_), at: Some(_) }));
        assert!(matches!(parse(json!({"type": "time-ping", "time": 3})), SyncData::TimePing { playing: None, .. }));
        assert!(serde_json::from_value::<SyncData>(json!({"type": "from-the-future"})).is_err());
    }

    #[test]
    fn leaves_out_fields_that_are_not_set() {
        assert_eq!(serde_json::to_value(SyncData::Pause { time: None, at: None }).unwrap(), json!({"type": "pause"}));
    }

    #[test]
    fn a_bad_queue_entry_does_not_hide_the_room() {
        let room: Room = serde_json::from_value(json!({
            "id": "r", "host_id": "h", "name": "n", "is_private": null, "current_video": "junk",
            "queue": [{"id": "aaaaaaaaaaa", "title": null}, 5, {"id": "bbbbbbbbbbb", "title": {}}], "remote_users": null
        })).unwrap();
        assert_eq!(room.queue.len(), 1);
        assert!(room.current_video.is_none());
    }
}
