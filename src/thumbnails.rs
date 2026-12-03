use eframe::egui;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

enum ThumbEntry {
    Loading,
    Loaded(egui::TextureHandle),
    Failed,
}

pub struct ThumbnailCache {
    entries: HashMap<String, ThumbEntry>,
    in_flight: HashSet<String>,
    tx: crossbeam_channel::Sender<(String, Option<egui::ColorImage>)>,
    rx: crossbeam_channel::Receiver<(String, Option<egui::ColorImage>)>,
    client: Arc<reqwest::Client>,
}

impl ThumbnailCache {
    pub fn new() -> Self {
        let (tx, rx) = crossbeam_channel::unbounded();
        let client = Arc::new(
            reqwest::Client::builder()
                .user_agent("SyncYTM-Native/0.2.0")
                .timeout(std::time::Duration::from_secs(10))
                .build()
                .unwrap_or_else(|_| reqwest::Client::new()),
        );
        Self {
            entries: HashMap::new(),
            in_flight: HashSet::new(),
            tx,
            rx,
            client,
        }
    }

    /// Drains any decoded images from background tasks and uploads them as GPU textures.
    pub fn poll(&mut self, ctx: &egui::Context) {
        while let Ok((url, maybe_img)) = self.rx.try_recv() {
            self.in_flight.remove(&url);
            if let Some(color_img) = maybe_img {
                // Cap texture cache size so memory stays bounded during long sessions
                if self.entries.len() > 150 {
                    self.entries.clear();
                }
                let handle = ctx.load_texture(
                    format!("thumb:{}", url),
                    color_img,
                    egui::TextureOptions::LINEAR,
                );
                self.entries.insert(url, ThumbEntry::Loaded(handle));
            } else {
                self.entries.insert(url, ThumbEntry::Failed);
            }
        }
    }

    /// Returns `(TextureId, [width, height])` if loaded, or kicks off an async fetch.
    pub fn get_or_fetch(&mut self, url: &str) -> Option<(egui::TextureId, [usize; 2])> {
        let key = url.trim();
        if key.is_empty() {
            return None;
        }

        match self.entries.get(key) {
            Some(ThumbEntry::Loaded(tex)) => return Some((tex.id(), tex.size())),
            Some(ThumbEntry::Loading) | Some(ThumbEntry::Failed) => return None,
            None => {}
        }

        if self.in_flight.contains(key) {
            return None;
        }

        self.in_flight.insert(key.to_string());
        self.entries.insert(key.to_string(), ThumbEntry::Loading);

        let url_owned = key.to_string();
        let tx = self.tx.clone();
        let client = self.client.clone();

        tokio::spawn(async move {
            let result = fetch_and_decode(&client, &url_owned).await;
            let _ = tx.send((url_owned, result));
        });

        None
    }
}

async fn fetch_and_decode(client: &reqwest::Client, url: &str) -> Option<egui::ColorImage> {
    let resp = client.get(url).send().await.ok()?;
    if !resp.status().is_success() {
        return None;
    }
    let bytes = resp.bytes().await.ok()?;

    // Decode image on a blocking thread to keep the Tokio async runtime responsive
    tokio::task::spawn_blocking(move || {
        let img = image::load_from_memory(&bytes).ok()?;
        let rgba = img.to_rgba8();
        let size = [rgba.width() as usize, rgba.height() as usize];
        Some(egui::ColorImage::from_rgba_unmultiplied(size, rgba.as_raw()))
    })
    .await
    .ok()
    .flatten()
}

/// Returns the best thumbnail URL for a VideoItem, falling back to YouTube's standard mqdefault URL.
pub fn resolve_thumbnail_url(video_id: &str, thumbnail: Option<&str>) -> Option<String> {
    if let Some(t) = thumbnail {
        let trimmed = t.trim();
        if !trimmed.is_empty() {
            return Some(trimmed.to_string());
        }
    }
    let id = video_id.trim();
    if !id.is_empty() {
        Some(format!("https://i.ytimg.com/vi/{}/mqdefault.jpg", id))
    } else {
        None
    }
}
