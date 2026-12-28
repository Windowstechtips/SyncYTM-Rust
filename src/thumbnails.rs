//! Song pictures, fetched when they are first drawn.

use egui::{self, Color32};
use std::collections::HashMap;
use std::time::{Duration, Instant};

/// Enough for a full screen of rows and some scrolling.
const MAX_LOADED: usize = 40;
const RETRY_AFTER: Duration = Duration::from_secs(60);

enum State {
    Loading,
    Loaded(Picture),
    Failed(Instant),
}

#[derive(Clone)]
pub struct Picture {
    pub texture: egui::TextureHandle,
    /// The picture's main colour.
    pub color: Color32,
}

struct Entry {
    state: State,
    last_used: Instant,
}

type Decoded = (egui::ColorImage, Color32);

pub struct ThumbnailCache {
    entries: HashMap<String, Entry>,
    tx: crossbeam_channel::Sender<(String, Option<Decoded>)>,
    rx: crossbeam_channel::Receiver<(String, Option<Decoded>)>,
    client: reqwest::Client,
}

impl ThumbnailCache {
    pub fn new() -> Self {
        let (tx, rx) = crossbeam_channel::unbounded();
        let client = crate::util::http();
        Self { entries: HashMap::new(), tx, rx, client }
    }

    /// Make finished downloads ready to draw.
    pub fn poll(&mut self, ctx: &egui::Context) {
        while let Ok((key, decoded)) = self.rx.try_recv() {
            let state = match decoded {
                Some((image, color)) => {
                    let texture = ctx.load_texture(&key, image, egui::TextureOptions::LINEAR);
                    State::Loaded(Picture { texture, color })
                }
                None => State::Failed(Instant::now()),
            };
            self.entries.insert(key, Entry { state, last_used: Instant::now() });
        }
        if self.entries.len() > MAX_LOADED {
            // Forget the ones that have been off screen the longest.
            let mut ages: Vec<(Instant, String)> = self.entries.iter().map(|(k, e)| (e.last_used, k.clone())).collect();
            ages.sort();
            for (_, key) in ages.into_iter().take(self.entries.len() - MAX_LOADED * 3 / 4) {
                self.entries.remove(&key);
            }
        }
    }

    /// The small picture used in lists.
    pub fn small(&mut self, ctx: &egui::Context, video_id: &str) -> Option<Picture> {
        self.get(ctx, video_id, "mqdefault")
    }

    /// The large picture, or the small one until it has loaded.
    pub fn large(&mut self, ctx: &egui::Context, video_id: &str) -> Option<Picture> {
        self.get(ctx, video_id, "hq720").or_else(|| self.small(ctx, video_id))
    }

    fn get(&mut self, ctx: &egui::Context, video_id: &str, size: &str) -> Option<Picture> {
        if video_id.is_empty() {
            return None;
        }
        let key = format!("{video_id}/{size}");
        if let Some(entry) = self.entries.get_mut(&key) {
            entry.last_used = Instant::now();
            match &entry.state {
                State::Loaded(picture) => return Some(picture.clone()),
                State::Failed(at) if at.elapsed() > RETRY_AFTER => {}
                _ => return None,
            }
        }
        self.entries.insert(key.clone(), Entry { state: State::Loading, last_used: Instant::now() });
        let large = size == "hq720";
        let width = if large { 800 } else { 168 };
        let (tx, client, ctx) = (self.tx.clone(), self.client.clone(), ctx.clone());
        tokio::spawn(async move {
            let mut picture = fetch(&client, &key, width).await;
            if picture.is_none() && large {
                // Older videos have no HD picture.
                picture = fetch(&client, &key.replace("hq720", "hqdefault"), width).await;
            }
            let _ = tx.send((key, picture));
            ctx.request_repaint();
        });
        None
    }
}

/// Always built from the video id: a picture address sent by someone else could be used to
/// learn the IP address of everyone in the room.
pub fn thumbnail_url(video_id: &str) -> String {
    format!("https://i.ytimg.com/vi/{video_id}/mqdefault.jpg")
}

async fn fetch(client: &reqwest::Client, key: &str, width: u32) -> Option<Decoded> {
    let response = client.get(format!("https://i.ytimg.com/vi/{key}.jpg")).send().await.ok()?.error_for_status().ok()?;
    let bytes = response.bytes().await.ok()?;
    tokio::task::spawn_blocking(move || {
        // No larger than it is shown: a decoded picture takes four bytes per pixel.
        let image = image::load_from_memory(&bytes).ok()?.thumbnail(width, width);
        let rgba = image.to_rgba8();
        let color = main_color(&rgba);
        let size = [rgba.width() as usize, rgba.height() as usize];
        Some((egui::ColorImage::from_rgba_unmultiplied(size, rgba.as_raw()), color))
    })
    .await
    .ok()?
}

/// Average colour, weighted towards vivid pixels so that black borders don't turn it grey.
fn main_color(image: &image::RgbaImage) -> Color32 {
    let mut sum = [0.0_f32; 3];
    let mut total = 0.0;
    for pixel in image.pixels().step_by(37) {
        let [r, g, b, _] = pixel.0.map(f32::from);
        let (max, min) = (r.max(g).max(b), r.min(g).min(b));
        let weight = (max - min) * max + 1.0;
        for (s, c) in sum.iter_mut().zip([r, g, b]) {
            *s += c * weight;
        }
        total += weight;
    }
    let [r, g, b] = sum.map(|s| (s / total.max(1.0)) as u8);
    Color32::from_rgb(r, g, b)
}
