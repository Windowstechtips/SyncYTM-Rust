use serde::{Deserialize, Serialize};
use std::path::PathBuf;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum PlaybackMode {
    /// Downloads audio to %APPDATA%\SyncYTM\cache before playback.
    /// Instant seeking, zero mid-song buffering, and tighter room sync.
    CachedDownload,
    /// Streams audio directly via yt-dlp URL without caching on disk.
    Streaming,
}

impl Default for PlaybackMode {
    fn default() -> Self {
        PlaybackMode::CachedDownload
    }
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
    if let Ok(appdata) = std::env::var("APPDATA") {
        let dir = PathBuf::from(appdata).join("SyncYTM");
        let _ = std::fs::create_dir_all(&dir);
        return dir;
    }
    let fallback = PathBuf::from(".");
    fallback
}

pub fn app_cache_dir() -> PathBuf {
    let dir = app_root_dir().join("cache");
    let _ = std::fs::create_dir_all(&dir);
    dir
}

fn settings_file_path() -> PathBuf {
    app_root_dir().join("settings.json")
}

pub fn load_settings() -> AppSettings {
    let path = settings_file_path();
    if let Ok(data) = std::fs::read_to_string(&path) {
        if let Ok(parsed) = serde_json::from_str::<AppSettings>(&data) {
            return parsed;
        }
    }
    AppSettings::default()
}

pub fn save_settings(settings: &AppSettings) {
    let path = settings_file_path();
    if let Ok(json) = serde_json::to_string_pretty(settings) {
        let _ = std::fs::write(path, json);
    }
}

/// Computes total size of the audio cache directory in bytes and file count.
pub fn cache_stats() -> (u64, usize) {
    let dir = app_cache_dir();
    let Ok(entries) = std::fs::read_dir(&dir) else {
        return (0, 0);
    };
    let mut total_bytes = 0u64;
    let mut count = 0usize;
    for entry in entries.flatten() {
        if let Ok(meta) = entry.metadata() {
            if meta.is_file() {
                total_bytes += meta.len();
                let name = entry.file_name().to_string_lossy().to_string();
                if !name.ends_with(".meta") {
                    count += 1;
                }
            }
        }
    }
    (total_bytes, count)
}

/// Deletes all cached audio files and metadata.
pub fn clear_cache() {
    let dir = app_cache_dir();
    if let Ok(entries) = std::fs::read_dir(&dir) {
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_file() {
                let _ = std::fs::remove_file(path);
            }
        }
    }
}

/// Evicts oldest cached files if total cache size exceeds `max_cache_mb`.
pub fn enforce_cache_limit(max_cache_mb: u64) {
    let limit_bytes = max_cache_mb.saturating_mul(1024 * 1024);
    if limit_bytes == 0 {
        return;
    }

    let dir = app_cache_dir();
    let Ok(entries) = std::fs::read_dir(&dir) else {
        return;
    };

    let mut files: Vec<(PathBuf, u64, std::time::SystemTime)> = Vec::new();
    let mut total_bytes = 0u64;

    for entry in entries.flatten() {
        let path = entry.path();
        if let Ok(meta) = entry.metadata() {
            if meta.is_file() {
                let len = meta.len();
                total_bytes += len;
                let modified = meta.modified().unwrap_or(std::time::UNIX_EPOCH);
                files.push((path, len, modified));
            }
        }
    }

    if total_bytes <= limit_bytes {
        return;
    }

    // Sort oldest first
    files.sort_by_key(|(_, _, modified)| *modified);

    for (path, len, _) in files {
        if total_bytes <= limit_bytes {
            break;
        }
        // Skip .meta files here; delete them alongside their audio file
        if path.extension().and_then(|e| e.to_str()) == Some("meta") {
            continue;
        }
        if std::fs::remove_file(&path).is_ok() {
            total_bytes = total_bytes.saturating_sub(len);
            if let Some(stem) = path.file_stem().and_then(|s| s.to_str()) {
                let meta_path = dir.join(format!("{}.meta", stem));
                let _ = std::fs::remove_file(meta_path);
            }
        }
    }
}
