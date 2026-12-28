use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};
use std::time::SystemTime;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum PlaybackMode {
    /// Downloads audio to %APPDATA%\SyncYTM\cache before playback.
    /// Instant seeking, zero mid-song buffering, and tighter room sync.
    #[default]
    CachedDownload,
    /// Streams audio directly via yt-dlp URL without caching on disk.
    Streaming,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AppSettings {
    #[serde(default)]
    pub playback_mode: PlaybackMode,
    #[serde(default = "default_true")]
    pub auto_check_updates: bool,
    #[serde(default = "default_max_cache_mb")]
    pub max_cache_mb: u64,
    #[serde(default = "default_true")]
    pub minimize_on_close: bool,
    #[serde(default = "default_volume")]
    pub volume: f32,
}

fn default_true() -> bool {
    true
}

fn default_max_cache_mb() -> u64 {
    500
}

fn default_volume() -> f32 {
    1.0
}

impl Default for AppSettings {
    fn default() -> Self {
        Self {
            playback_mode: PlaybackMode::CachedDownload,
            auto_check_updates: true,
            max_cache_mb: 500,
            minimize_on_close: true,
            volume: 1.0,
        }
    }
}

pub fn app_root_dir() -> PathBuf {
    let dir = std::env::var("APPDATA").map_or_else(|_| PathBuf::from("."), |d| PathBuf::from(d).join("SyncYTM"));
    let _ = std::fs::create_dir_all(&dir);
    dir
}

pub fn app_cache_dir() -> PathBuf {
    let dir = app_root_dir().join("cache");
    let _ = std::fs::create_dir_all(&dir);
    dir
}

/// Replace a file in one step, so that a crash can't leave half of it behind.
pub fn write_file(path: &Path, data: &[u8]) -> std::io::Result<()> {
    let temporary = path.with_extension("tmp");
    std::fs::write(&temporary, data)?;
    std::fs::rename(&temporary, path)
}

fn settings_file_path() -> PathBuf {
    app_root_dir().join("settings.json")
}

pub fn load_settings() -> AppSettings {
    std::fs::read_to_string(settings_file_path())
        .ok()
        .and_then(|data| serde_json::from_str(&data).ok())
        .unwrap_or_default()
}

pub fn save_settings(settings: &AppSettings) {
    if let Ok(json) = serde_json::to_string_pretty(settings) {
        if let Err(e) = write_file(&settings_file_path(), json.as_bytes()) {
            eprintln!("[Settings] Could not save: {e}");
        }
    }
}

struct CachedFile {
    path: PathBuf,
    size: u64,
    used: SystemTime,
}

/// Finished songs in the cache. Leaves out notes about them and downloads in progress.
fn cached_songs() -> Vec<CachedFile> {
    let Ok(entries) = std::fs::read_dir(app_cache_dir()) else { return Vec::new() };
    entries
        .flatten()
        .filter_map(|entry| {
            let (path, meta) = (entry.path(), entry.metadata().ok()?);
            let unfinished = path.extension().and_then(|e| e.to_str()).is_none_or(|e| ["meta", "part", "ytdl", "tmp"].contains(&e));
            (meta.is_file() && !unfinished).then(|| CachedFile {
                path,
                size: meta.len(),
                used: meta.modified().unwrap_or(SystemTime::UNIX_EPOCH),
            })
        })
        .collect()
}

/// Size in bytes and number of songs.
pub fn cache_stats() -> (u64, usize) {
    let songs = cached_songs();
    (songs.iter().map(|s| s.size).sum(), songs.len())
}

fn remove_song(path: &Path) -> bool {
    // Fails while the song is playing, which is what we want.
    let removed = std::fs::remove_file(path).is_ok();
    if removed {
        let _ = std::fs::remove_file(path.with_extension("meta"));
    }
    removed
}

pub fn clear_cache() {
    for song in cached_songs() {
        remove_song(&song.path);
    }
}

/// Remove the songs that were played longest ago until the cache fits.
pub fn enforce_cache_limit(max_cache_mb: u64) {
    let limit = max_cache_mb.saturating_mul(1024 * 1024);
    let mut songs = cached_songs();
    songs.sort_by_key(|s| s.used);
    let mut total: u64 = songs.iter().map(|s| s.size).sum();
    // Always keep the current song and the one fetched for after it.
    for song in songs.iter().take(songs.len().saturating_sub(2)) {
        if total <= limit {
            break;
        }
        if remove_song(&song.path) {
            total -= song.size;
        }
    }
}
