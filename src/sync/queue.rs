//! Queue rules. A row is identified by its `queue_item_id`: the same song may be queued twice.

use crate::models::VideoItem;
use std::collections::hash_map::RandomState;
use std::collections::HashSet;
use std::hash::{BuildHasher, Hasher};

/// Realtime drops messages over 256 KB, so longer queues are sent in parts.
pub const QUEUE_CHUNK: usize = 250;

/// A short random token. The standard hasher is seeded by the operating system.
pub fn random_token() -> String {
    format!("{:016x}", RandomState::new().build_hasher().finish())
}

/// YouTube ids only. They arrive from other people and end up in commands and URLs.
pub fn is_video_id(id: &str) -> bool {
    (6..=20).contains(&id.len()) && id.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

pub fn row_id(video: &VideoItem) -> &str {
    video.queue_item_id.as_deref().unwrap_or("")
}

pub fn ensure_row_id(mut video: VideoItem) -> VideoItem {
    if row_id(&video).is_empty() {
        video.queue_item_id = Some(format!("{}-{}", video.id, random_token()));
    }
    video
}

/// Drop malformed entries and give every row its own id. Rows without one get the same
/// fallback in every client (`<video id>-<index>`), as in the web app.
pub fn normalize(queue: Vec<VideoItem>) -> Vec<VideoItem> {
    let mut seen = HashSet::new();
    queue
        .into_iter()
        .filter(|v| is_video_id(&v.id))
        .enumerate()
        .map(|(i, mut v)| {
            let mut key = if row_id(&v).is_empty() { format!("{}-{i}", v.id) } else { row_id(&v).to_string() };
            if !seen.insert(key.clone()) {
                key = format!("{key}~{i}");
                seen.insert(key.clone());
            }
            v.queue_item_id = Some(key);
            v
        })
        .collect()
}

/// Append rows, skipping ones that are already there (messages can repeat). Returns how many were new.
pub fn append(queue: &mut Vec<VideoItem>, videos: impl IntoIterator<Item = VideoItem>) -> usize {
    let mut seen: HashSet<String> = queue.iter().map(|v| row_id(v).to_string()).collect();
    let before = queue.len();
    for video in videos {
        if is_video_id(&video.id) {
            let video = ensure_row_id(video);
            if seen.insert(row_id(&video).to_string()) {
                queue.push(video);
            }
        }
    }
    queue.len() - before
}

/// Index of the current track, or `None` when it is no longer queued. A removed row must not
/// fall through to a different row with the same song.
pub fn current_index(queue: &[VideoItem], current: Option<&VideoItem>) -> Option<usize> {
    let current = current?;
    let row = row_id(current);
    queue.iter().position(|v| if row.is_empty() { v.id == current.id } else { row_id(v) == row })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn v(id: &str, row: Option<&str>) -> VideoItem {
        VideoItem { id: id.into(), queue_item_id: row.map(Into::into), ..Default::default() }
    }

    #[test]
    fn normalizes_like_the_web_app() {
        let q = normalize(vec![v("aaaaaaaaaaa", None), v("", None), v("aaaaaaaaaaa", Some("r")), v("bbbbbbbbbbb", Some("r"))]);
        let ids: Vec<_> = q.iter().map(row_id).collect();
        assert_eq!(ids, ["aaaaaaaaaaa-0", "r", "r~2"]);
    }

    #[test]
    fn same_song_can_be_queued_twice_but_a_row_only_once() {
        let mut q = vec![v("aaaaaaaaaaa", Some("1"))];
        assert_eq!(append(&mut q, [v("aaaaaaaaaaa", Some("2")), v("aaaaaaaaaaa", Some("2")), v("aaaaaaaaaaa", None)]), 2);
        assert_eq!(current_index(&q, Some(&v("aaaaaaaaaaa", Some("2")))), Some(1));
        assert_eq!(current_index(&q, Some(&v("aaaaaaaaaaa", Some("gone")))), None);
        assert_eq!(current_index(&q, Some(&v("aaaaaaaaaaa", None))), Some(0));
    }

    #[test]
    fn rejects_ids_that_are_not_youtube_ids() {
        assert!(is_video_id("dQw4w9WgXcQ"));
        for bad in ["", "http://evil", "--exec=calc", "../../etc/pas", "a b c d e f"] {
            assert!(!is_video_id(bad), "{bad}");
        }
    }
}
