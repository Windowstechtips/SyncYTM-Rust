use crate::config::YOUTUBE_API_KEY;
use crate::models::VideoItem;
use crate::settings::{app_cache_dir, enforce_cache_limit, PlaybackMode};
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::time::{Duration, Instant};
use tokio::sync::Mutex;

#[derive(Debug, Clone)]
struct VideoDetails {
    tags: Vec<String>,
    category_id: String,
    topic_categories: Vec<String>,
    duration_sec: f64,
}

#[derive(Default)]
struct InfinitePoolState {
    candidates: Vec<VideoItem>,
    seed_ids: HashSet<String>,
    picks_since_fetch: usize,
    last_fetched_at: Option<Instant>,
}

pub struct YoutubeService {
    yt_dlp_path: PathBuf,
    client: reqwest::Client,
    details_cache: Mutex<HashMap<String, VideoDetails>>,
    infinite_pool: Mutex<InfinitePoolState>,
}

impl YoutubeService {
    pub fn new() -> Self {
        let yt_dlp_path = crate::deps::find_yt_dlp().unwrap_or_else(|| PathBuf::from("yt-dlp"));
        Self {
            yt_dlp_path,
            client: reqwest::Client::new(),
            details_cache: Mutex::new(HashMap::new()),
            infinite_pool: Mutex::new(InfinitePoolState::default()),
        }
    }

    fn get_yt_dlp(&self) -> PathBuf {
        crate::deps::find_yt_dlp().unwrap_or_else(|| self.yt_dlp_path.clone())
    }

    /// Resolves audio source (local cached file path or direct stream URL) according to `mode`.
    pub async fn resolve_or_download_audio(
        &self,
        video_id: &str,
        mode: PlaybackMode,
        max_cache_mb: u64,
    ) -> Result<(String, f64), String> {
        match mode {
            PlaybackMode::Streaming => self.resolve_audio_url(video_id).await,
            PlaybackMode::CachedDownload => {
                self.download_or_get_cached(video_id, max_cache_mb).await
            }
        }
    }

    async fn download_or_get_cached(
        &self,
        video_id: &str,
        max_cache_mb: u64,
    ) -> Result<(String, f64), String> {
        let safe_id = safe_cache_key(video_id);
        let cache_dir = app_cache_dir();

        // 1. Check if already cached on disk
        if let Some((path, dur)) = find_cached_audio(&cache_dir, &safe_id) {
            return Ok((path, dur));
        }

        // 2. Download via yt-dlp into cache_dir
        let yt_dlp = self.get_yt_dlp();
        let target_url = if video_id.starts_with("http") {
            video_id.to_string()
        } else {
            format!("https://www.youtube.com/watch?v={}", video_id)
        };
        let out_template = cache_dir
            .join(format!("{}.%(ext)s", safe_id))
            .to_string_lossy()
            .to_string();

        let (filepath, duration_sec) = tokio::task::spawn_blocking(move || {
            let output = crate::deps::create_command(&yt_dlp)
                .args([
                    "-f",
                    "ba/b",
                    "--no-playlist",
                    "--no-warnings",
                    "--no-simulate",
                    "-o",
                    &out_template,
                    "--print",
                    "duration",
                    "--print",
                    "after_move:filepath",
                    &target_url,
                ])
                .output()
                .map_err(|e| format!("Failed to run yt-dlp download: {}", e))?;

            if !output.status.success() {
                let err = String::from_utf8_lossy(&output.stderr);
                return Err(format!("yt-dlp download error: {}", err.trim()));
            }

            let stdout = String::from_utf8_lossy(&output.stdout);
            let lines: Vec<&str> = stdout
                .lines()
                .map(|l| l.trim())
                .filter(|l| !l.is_empty())
                .collect();

            let (dur, path_str) = if lines.len() >= 2 {
                let dur = lines[lines.len() - 2].parse::<f64>().unwrap_or(240.0);
                (dur, lines[lines.len() - 1].to_string())
            } else if lines.len() == 1 {
                (240.0, lines[0].to_string())
            } else {
                return Err("yt-dlp did not return downloaded file path".to_string());
            };

            if !std::path::Path::new(&path_str).is_file() {
                return Err(format!("Downloaded file not found: {}", path_str));
            }

            // Persist duration sidecar for instant future cache hits
            let meta_path = cache_dir.join(format!("{}.meta", safe_id));
            let _ = std::fs::write(meta_path, format!("{:.3}", dur));

            enforce_cache_limit(max_cache_mb);

            Ok((path_str, dur))
        })
        .await
        .map_err(|e| format!("Task join error: {}", e))??;

        Ok((filepath, duration_sec))
    }

    /// Extract direct audio stream URL and duration in seconds from YouTube video ID or URL
    pub async fn resolve_audio_url(&self, video_id: &str) -> Result<(String, f64), String> {
        let yt_dlp = self.get_yt_dlp();
        let target_url = if video_id.starts_with("http") {
            video_id.to_string()
        } else {
            format!("https://www.youtube.com/watch?v={}", video_id)
        };

        tokio::task::spawn_blocking(move || {
            let output = crate::deps::create_command(&yt_dlp)
                .args(["--print", "%(duration)s", "-g", "-f", "ba/b", "--no-warnings", &target_url])
                .output()
                .map_err(|e| format!("Failed to run yt-dlp: {}", e))?;

            if !output.status.success() {
                let err = String::from_utf8_lossy(&output.stderr);
                return Err(format!("yt-dlp resolution error: {}", err.trim()));
            }

            let stdout = String::from_utf8_lossy(&output.stdout);
            let mut lines = stdout.lines().filter(|l| !l.trim().is_empty());
            
            let first = lines.next().unwrap_or("").trim();
            let second = lines.next().unwrap_or("").trim();

            let (duration_sec, url) = if !second.is_empty() {
                let dur = first.parse::<f64>().unwrap_or(240.0);
                (dur, second.to_string())
            } else {
                (240.0, first.to_string())
            };

            if url.is_empty() {
                Err("Empty audio URL from yt-dlp".to_string())
            } else {
                Ok((url, duration_sec))
            }
        })
        .await
        .map_err(|e| format!("Task join error: {}", e))?
    }

    /// Search YouTube videos by keyword (tries YouTube Data API v3 first, falls back to yt-dlp)
    pub async fn search(&self, query: &str) -> Result<Vec<VideoItem>, String> {
        if query.trim().is_empty() {
            return Ok(Vec::new());
        }

        // Try YouTube Data API first if API key configured
        if !YOUTUBE_API_KEY.is_empty() {
            if let Ok(results) = self.search_api(query).await {
                if !results.is_empty() {
                    return Ok(results);
                }
            }
        }

        // Fallback: yt-dlp ytsearch
        self.search_yt_dlp(query).await
    }

    async fn search_api(&self, query: &str) -> Result<Vec<VideoItem>, String> {
        let url = format!(
            "https://www.googleapis.com/youtube/v3/search?part=snippet&maxResults=15&q={}&type=video&key={}",
            urlencoding::encode(query),
            YOUTUBE_API_KEY
        );

        let res = self.client.get(&url).send().await.map_err(|e| e.to_string())?;
        let json: serde_json::Value = res.json().await.map_err(|e| e.to_string())?;

        if let Some(items) = json.get("items").and_then(|i| i.as_array()) {
            let mut results = Vec::new();
            for item in items {
                let id = item["id"]["videoId"].as_str().unwrap_or("").to_string();
                let title = item["snippet"]["title"].as_str().unwrap_or("").to_string();
                let channel = item["snippet"]["channelTitle"].as_str().unwrap_or("").to_string();
                let thumbnail = item["snippet"]["thumbnails"]["medium"]["url"]
                    .as_str()
                    .or_else(|| item["snippet"]["thumbnails"]["high"]["url"].as_str())
                    .or_else(|| item["snippet"]["thumbnails"]["default"]["url"].as_str())
                    .map(|s| s.to_string())
                    .or_else(|| Some(format!("https://i.ytimg.com/vi/{}/mqdefault.jpg", id)));

                if !id.is_empty() {
                    results.push(VideoItem {
                        id,
                        title: html_escape::decode_html_entities(&title).to_string(),
                        channel: html_escape::decode_html_entities(&channel).to_string(),
                        thumbnail,
                        queue_item_id: None,
                        duration_sec: None,
                        added_by_infinite: None,
                    });
                }
            }
            return Ok(results);
        }

        Err("No items found".to_string())
    }

    async fn search_yt_dlp(&self, query: &str) -> Result<Vec<VideoItem>, String> {
        let yt_dlp = self.get_yt_dlp();
        let search_arg = format!("ytsearch10:{}", query);

        tokio::task::spawn_blocking(move || {
            let output = crate::deps::create_command(&yt_dlp)
                .args(["--dump-json", "--flat-playlist", "--no-warnings", &search_arg])
                .output()
                .map_err(|e| format!("Failed to run yt-dlp search: {}", e))?;

            let stdout = String::from_utf8_lossy(&output.stdout);
            let mut results = Vec::new();
            for line in stdout.lines() {
                if let Ok(v) = serde_json::from_str::<serde_json::Value>(line) {
                    let id = v["id"].as_str().unwrap_or("").to_string();
                    let title = v["title"].as_str().unwrap_or("").to_string();
                    let channel = v["uploader"].as_str()
                        .or_else(|| v["channel"].as_str())
                        .unwrap_or("Unknown")
                        .to_string();
                    let thumbnail = v["thumbnail"]
                        .as_str()
                        .or_else(|| {
                            v["thumbnails"]
                                .as_array()
                                .and_then(|arr| arr.last())
                                .and_then(|t| t["url"].as_str())
                        })
                        .map(|s| s.to_string())
                        .or_else(|| {
                            if !id.is_empty() {
                                Some(format!("https://i.ytimg.com/vi/{}/mqdefault.jpg", id))
                            } else {
                                None
                            }
                        });
                    let duration_sec = v["duration"].as_f64();

                    if !id.is_empty() {
                        results.push(VideoItem {
                            id,
                            title,
                            channel,
                            thumbnail,
                            queue_item_id: None,
                            duration_sec,
                            added_by_infinite: None,
                        });
                    }
                }
            }
            Ok(results)
        })
        .await
        .map_err(|e| format!("Task join error: {}", e))?
    }

    /// Fetch all video items from a YouTube or YouTube Music playlist
    pub async fn fetch_playlist(&self, playlist_url: &str) -> Result<Vec<VideoItem>, String> {
        let yt_dlp = self.get_yt_dlp();
        let url = playlist_url.to_string();

        tokio::task::spawn_blocking(move || {
            let output = crate::deps::create_command(&yt_dlp)
                .args(["--dump-json", "--flat-playlist", "--no-warnings", &url])
                .output()
                .map_err(|e| format!("Failed to run yt-dlp playlist extraction: {}", e))?;

            let stdout = String::from_utf8_lossy(&output.stdout);
            let mut results = Vec::new();
            for line in stdout.lines() {
                if let Ok(v) = serde_json::from_str::<serde_json::Value>(line) {
                    let id = v["id"].as_str().unwrap_or("").to_string();
                    let title = v["title"].as_str().unwrap_or("").to_string();
                    let channel = v["uploader"].as_str()
                        .or_else(|| v["channel"].as_str())
                        .unwrap_or("Unknown")
                        .to_string();
                    let thumbnail = v["thumbnail"]
                        .as_str()
                        .or_else(|| {
                            v["thumbnails"]
                                .as_array()
                                .and_then(|arr| arr.last())
                                .and_then(|t| t["url"].as_str())
                        })
                        .map(|s| s.to_string())
                        .or_else(|| {
                            if !id.is_empty() {
                                Some(format!("https://i.ytimg.com/vi/{}/mqdefault.jpg", id))
                            } else {
                                None
                            }
                        });
                    let duration_sec = v["duration"].as_f64();

                    if !id.is_empty() {
                        results.push(VideoItem {
                            id,
                            title,
                            channel,
                            thumbnail,
                            queue_item_id: None,
                            duration_sec,
                            added_by_infinite: None,
                        });
                    }
                }
            }
            Ok(results)
        })
        .await
        .map_err(|e| format!("Task join error: {}", e))?
    }

    async fn fetch_video_details_batch(&self, video_ids: &[String]) -> HashMap<String, VideoDetails> {
        let mut unique_ids: Vec<String> = Vec::new();
        let mut seen = HashSet::new();
        for id in video_ids {
            if !id.is_empty() && seen.insert(id.clone()) {
                unique_ids.push(id.clone());
            }
        }

        if YOUTUBE_API_KEY.is_empty() || unique_ids.is_empty() {
            let cache = self.details_cache.lock().await;
            return unique_ids
                .into_iter()
                .filter_map(|id| cache.get(&id).cloned().map(|d| (id, d)))
                .collect();
        }

        let missing: Vec<String> = {
            let cache = self.details_cache.lock().await;
            unique_ids
                .iter()
                .filter(|id| !cache.contains_key(*id))
                .cloned()
                .collect()
        };

        for chunk in missing.chunks(50) {
            let ids_param = chunk.join(",");
            let url = format!(
                "https://www.googleapis.com/youtube/v3/videos?part=snippet,topicDetails,contentDetails&id={}&key={}",
                ids_param, YOUTUBE_API_KEY
            );
            if let Ok(res) = self.client.get(&url).send().await {
                if let Ok(json) = res.json::<serde_json::Value>().await {
                    if let Some(items) = json.get("items").and_then(|v| v.as_array()) {
                        let mut cache = self.details_cache.lock().await;
                        for item in items {
                            let id = item["id"].as_str().unwrap_or("").to_string();
                            if id.is_empty() {
                                continue;
                            }
                            let tags = item["snippet"]["tags"]
                                .as_array()
                                .map(|arr| {
                                    arr.iter()
                                        .filter_map(|t| t.as_str().map(|s| s.to_lowercase()))
                                        .collect::<Vec<_>>()
                                })
                                .unwrap_or_default();
                            let category_id = item["snippet"]["categoryId"]
                                .as_str()
                                .unwrap_or("")
                                .to_string();
                            let topic_categories = item["topicDetails"]["topicCategories"]
                                .as_array()
                                .map(|arr| {
                                    arr.iter()
                                        .filter_map(|t| t.as_str().map(extract_topic_label))
                                        .filter(|s| !s.is_empty())
                                        .collect::<Vec<_>>()
                                })
                                .unwrap_or_default();
                            let duration_sec = item["contentDetails"]["duration"]
                                .as_str()
                                .map(parse_iso_duration_to_sec)
                                .unwrap_or(0.0);

                            cache.insert(
                                id,
                                VideoDetails {
                                    tags,
                                    category_id,
                                    topic_categories,
                                    duration_sec,
                                },
                            );
                        }
                    }
                }
            }
        }

        let cache = self.details_cache.lock().await;
        unique_ids
            .into_iter()
            .filter_map(|id| cache.get(&id).cloned().map(|d| (id, d)))
            .collect()
    }

    async fn search_api_with_category(&self, query: &str, music_only: bool) -> Result<Vec<VideoItem>, String> {
        if YOUTUBE_API_KEY.is_empty() {
            return self.search_yt_dlp(query).await;
        }

        let cat = if music_only { "&videoCategoryId=10" } else { "" };
        let url = format!(
            "https://www.googleapis.com/youtube/v3/search?part=snippet&maxResults=15&q={}&type=video{}&key={}",
            urlencoding::encode(query),
            cat,
            YOUTUBE_API_KEY
        );

        let res = self.client.get(&url).send().await.map_err(|e| e.to_string())?;
        let json: serde_json::Value = res.json().await.map_err(|e| e.to_string())?;

        if let Some(items) = json.get("items").and_then(|i| i.as_array()) {
            let mut results = Vec::new();
            for item in items {
                let id = item["id"]["videoId"].as_str().unwrap_or("").to_string();
                let title = item["snippet"]["title"].as_str().unwrap_or("").to_string();
                let channel = item["snippet"]["channelTitle"].as_str().unwrap_or("").to_string();
                let thumbnail = item["snippet"]["thumbnails"]["medium"]["url"]
                    .as_str()
                    .or_else(|| item["snippet"]["thumbnails"]["default"]["url"].as_str())
                    .map(|s| s.to_string());

                if !id.is_empty() {
                    results.push(VideoItem {
                        id,
                        title: html_escape::decode_html_entities(&title).to_string(),
                        channel: html_escape::decode_html_entities(&channel).to_string(),
                        thumbnail,
                        queue_item_id: None,
                        duration_sec: None,
                        added_by_infinite: None,
                    });
                }
            }
            return Ok(results);
        }

        Ok(Vec::new())
    }

    /// Pick the best next recommendation for Infinite Queue based on the whole queue.
    pub async fn get_next_infinite_queue_track(
        &self,
        queue: &[VideoItem],
        current_video: Option<&VideoItem>,
        excluded_ids: &HashSet<String>,
    ) -> Result<Option<VideoItem>, String> {
        let base_items: Vec<VideoItem> = if !queue.is_empty() {
            queue.to_vec()
        } else if let Some(cv) = current_video {
            vec![cv.clone()]
        } else {
            return Ok(None);
        };

        let mut excluded_set = excluded_ids.clone();
        let mut existing_fingerprints = HashSet::new();
        for v in &base_items {
            if !v.id.is_empty() {
                excluded_set.insert(v.id.clone());
            }
            let fp = build_track_fingerprint(v);
            if !fp.is_empty() {
                existing_fingerprints.insert(fp);
            }
        }
        if let Some(cv) = current_video {
            if !cv.id.is_empty() {
                excluded_set.insert(cv.id.clone());
            }
            let fp = build_track_fingerprint(cv);
            if !fp.is_empty() {
                existing_fingerprints.insert(fp);
            }
        }

        let queue_ids: Vec<String> = base_items
            .iter()
            .rev()
            .take(30)
            .map(|v| v.id.clone())
            .filter(|id| !id.is_empty())
            .collect();
        let queue_details = self.fetch_video_details_batch(&queue_ids).await;
        let profile = build_queue_profile(&base_items, current_video, &queue_details);

        let current_queue_ids: HashSet<String> = base_items
            .iter()
            .map(|v| v.id.clone())
            .filter(|id| !id.is_empty())
            .collect();

        // 1. Check cached pool first to conserve API quota
        {
            let mut pool = self.infinite_pool.lock().await;
            let overlap = if !pool.seed_ids.is_empty() {
                let matched = pool.seed_ids.iter().filter(|id| current_queue_ids.contains(*id)).count();
                matched as f64 / pool.seed_ids.len() as f64
            } else {
                0.0
            };
            let fresh = pool
                .last_fetched_at
                .is_some_and(|t| t.elapsed() < Duration::from_secs(15 * 60));

            if !pool.candidates.is_empty() && overlap >= 0.5 && pool.picks_since_fetch < 5 && fresh {
                let details_map = self.details_cache.lock().await.clone();
                let mut scored: Vec<(VideoItem, i32)> = pool
                    .candidates
                    .iter()
                    .filter(|c| !c.id.is_empty() && !excluded_set.contains(&c.id))
                    .filter(|c| !existing_fingerprints.contains(&build_track_fingerprint(c)))
                    .filter_map(|c| {
                        let s = score_candidate(c, details_map.get(&c.id), &profile);
                        if s > -500 { Some((c.clone(), s)) } else { None }
                    })
                    .collect();
                scored.sort_by(|a, b| b.1.cmp(&a.1));

                if !scored.is_empty() {
                    let best = scored[0].0.clone();
                    pool.candidates = scored.into_iter().skip(1).map(|(c, _)| c).collect();
                    pool.picks_since_fetch += 1;
                    return Ok(Some(best));
                }
            }
        }

        // 2. Fetch fresh candidates using whole-queue search queries
        let queries = build_search_queries(&profile, current_video);
        let mut candidate_map: HashMap<String, VideoItem> = HashMap::new();
        for q in &queries {
            if let Ok(items) = self.search_api_with_category(q, profile.is_mostly_music).await {
                for item in items {
                    if !excluded_set.contains(&item.id) {
                        candidate_map.entry(item.id.clone()).or_insert(item);
                    }
                }
            }
        }

        let raw_candidates: Vec<VideoItem> = candidate_map.into_values().collect();
        if raw_candidates.is_empty() {
            return Ok(None);
        }

        let cand_ids: Vec<String> = raw_candidates.iter().map(|c| c.id.clone()).collect();
        let cand_details = self.fetch_video_details_batch(&cand_ids).await;

        let mut ranked: Vec<(VideoItem, i32)> = raw_candidates
            .into_iter()
            .filter(|c| !existing_fingerprints.contains(&build_track_fingerprint(c)))
            .filter_map(|mut c| {
                let det = cand_details.get(&c.id);
                if let Some(d) = det {
                    if d.duration_sec > 0.0 && c.duration_sec.is_none() {
                        c.duration_sec = Some(d.duration_sec);
                    }
                }
                let s = score_candidate(&c, det, &profile);
                if s > -500 { Some((c, s)) } else { None }
            })
            .collect();

        ranked.sort_by(|a, b| b.1.cmp(&a.1));
        if ranked.is_empty() {
            return Ok(None);
        }

        let winner = ranked[0].0.clone();
        {
            let mut pool = self.infinite_pool.lock().await;
            pool.candidates = ranked.into_iter().skip(1).map(|(c, _)| c).collect();
            pool.seed_ids = base_items
                .iter()
                .rev()
                .take(10)
                .map(|v| v.id.clone())
                .filter(|id| !id.is_empty())
                .collect();
            pool.picks_since_fetch = 1;
            pool.last_fetched_at = Some(Instant::now());
        }

        Ok(Some(winner))
    }
}

const STYLE_KEYWORDS: &[&str] = &[
    "lofi", "lo-fi", "acoustic", "remix", "live", "instrumental",
    "sped up", "slowed", "reverb", "phonk", "synthwave", "indie",
    "unplugged", "cover", "kpop", "jpop", "anime", "chill",
];

const SPAM_PATTERNS: &[&str] = &[
    "full album", "1 hour", "2 hours", "3 hours", "hour loop",
    "reaction", "tutorial", "karaoke", "compilation", "megamix",
];

fn parse_iso_duration_to_sec(iso: &str) -> f64 {
    if !iso.starts_with("PT") {
        return 0.0;
    }
    let mut num = 0u64;
    let mut total = 0u64;
    for ch in iso[2..].chars() {
        if let Some(d) = ch.to_digit(10) {
            num = num * 10 + d as u64;
        } else {
            match ch {
                'H' => total += num * 3600,
                'M' => total += num * 60,
                'S' => total += num,
                _ => {}
            }
            num = 0;
        }
    }
    total as f64
}

fn strip_bracketed_noise(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut depth_paren = 0usize;
    let mut depth_brack = 0usize;
    let lower = input.to_lowercase();
    let bytes = input.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        let ch = input[i..].chars().next().unwrap();
        let clen = ch.len_utf8();
        if ch == '(' {
            let rest = &lower[i..];
            if rest.starts_with("(official") || rest.starts_with("(lyric") || rest.starts_with("(feat") || rest.starts_with("(ft.") || rest.starts_with("(hd") || rest.starts_with("(hq") || rest.starts_with("(4k") || rest.starts_with("(audio") {
                depth_paren += 1;
                i += clen;
                continue;
            }
        } else if ch == ')' && depth_paren > 0 {
            depth_paren -= 1;
            i += clen;
            continue;
        } else if ch == '[' {
            let rest = &lower[i..];
            if rest.starts_with("[official") || rest.starts_with("[lyric") || rest.starts_with("[feat") || rest.starts_with("[ft.") || rest.starts_with("[hd") || rest.starts_with("[hq") {
                depth_brack += 1;
                i += clen;
                continue;
            }
        } else if ch == ']' && depth_brack > 0 {
            depth_brack -= 1;
            i += clen;
            continue;
        }

        if depth_paren == 0 && depth_brack == 0 {
            out.push(ch);
        }
        i += clen;
    }
    out.split_whitespace().collect::<Vec<_>>().join(" ")
}

fn clean_channel_name(channel: &str) -> String {
    let mut s = channel.trim().to_string();
    for suffix in ["- Topic", "- topic", "VEVO", "vevo", "Official", "official"] {
        if s.ends_with(suffix) {
            s = s[..s.len() - suffix.len()].trim().to_string();
        }
    }
    s
}

fn extract_artist_and_title(video: &VideoItem) -> (String, String) {
    let cleaned_title = strip_bracketed_noise(&video.title);
    let cleaned_channel = clean_channel_name(&video.channel);

    for sep in [" - ", " – ", " — "] {
        if let Some((left, right)) = cleaned_title.split_once(sep) {
            return (left.trim().to_string(), right.trim().to_string());
        }
    }
    (cleaned_channel, cleaned_title)
}

fn normalize_for_dedup(s: &str) -> String {
    s.to_lowercase()
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() || c.is_whitespace() { c } else { ' ' })
        .collect::<String>()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

fn build_track_fingerprint(video: &VideoItem) -> String {
    let (artist, title) = extract_artist_and_title(video);
    let norm_title = normalize_for_dedup(&title);
    let norm_artist = normalize_for_dedup(&artist);
    if norm_artist.is_empty() {
        norm_title
    } else {
        format!("{}::{}", norm_artist, norm_title)
    }
}

fn extract_topic_label(topic_url: &str) -> String {
    topic_url
        .rsplit('/')
        .next()
        .unwrap_or("")
        .replace('_', " ")
        .to_lowercase()
}

struct QueueProfile {
    items: Vec<VideoItem>,
    artist_weights: HashMap<String, f64>,
    topic_weights: HashMap<String, f64>,
    tag_weights: HashMap<String, f64>,
    style_counts: HashMap<String, usize>,
    top_artists: Vec<String>,
    top_topics: Vec<String>,
    top_tags: Vec<String>,
    recent_artists: Vec<String>,
    median_duration: f64,
    is_mostly_music: bool,
}

fn build_queue_profile(
    items: &[VideoItem],
    current_video: Option<&VideoItem>,
    details_map: &HashMap<String, VideoDetails>,
) -> QueueProfile {
    let mut artist_weights: HashMap<String, f64> = HashMap::new();
    let mut topic_weights: HashMap<String, f64> = HashMap::new();
    let mut tag_weights: HashMap<String, f64> = HashMap::new();
    let mut style_counts: HashMap<String, usize> = HashMap::new();
    let mut durations: Vec<f64> = Vec::new();
    let mut music_count = 0usize;

    let current_idx = current_video.and_then(|cv| items.iter().position(|v| v.id == cv.id));

    for (idx, video) in items.iter().enumerate() {
        let mut weight = 1.0;
        if let Some(cidx) = current_idx {
            let dist = idx.abs_diff(cidx);
            if dist <= 2 {
                weight += 0.8;
            } else if idx > cidx {
                weight += 0.3;
            }
        } else if idx + 3 >= items.len() {
            weight += 0.5;
        }

        let (artist, song_title) = extract_artist_and_title(video);
        let norm_artist = normalize_for_dedup(&artist);
        if !norm_artist.is_empty() {
            *artist_weights.entry(norm_artist).or_insert(0.0) += weight;
        }

        let lower_full = format!("{} {}", song_title, video.title).to_lowercase();
        for &kw in STYLE_KEYWORDS {
            if lower_full.contains(kw) {
                *style_counts.entry(kw.to_string()).or_insert(0) += 1;
            }
        }

        if let Some(d) = details_map.get(&video.id) {
            if d.category_id == "10" {
                music_count += 1;
            }
            if d.duration_sec > 0.0 {
                durations.push(d.duration_sec);
            }
            for topic in &d.topic_categories {
                if topic == "music" {
                    continue;
                }
                *topic_weights.entry(topic.clone()).or_insert(0.0) += weight;
            }
            for tag in d.tags.iter().take(12) {
                if tag.len() < 3 {
                    continue;
                }
                *tag_weights.entry(tag.clone()).or_insert(0.0) += weight;
            }
        } else if let Some(dur) = video.duration_sec {
            if dur > 0.0 {
                durations.push(dur);
            }
        }
    }

    durations.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    let median_duration = if durations.is_empty() {
        210.0
    } else {
        durations[durations.len() / 2]
    };

    let mut top_artists_vec: Vec<_> = artist_weights.iter().map(|(k, v)| (k.clone(), *v)).collect();
    top_artists_vec.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap_or(std::cmp::Ordering::Equal));
    let top_artists: Vec<String> = top_artists_vec.into_iter().map(|(k, _)| k).collect();

    let mut top_topics_vec: Vec<_> = topic_weights.iter().map(|(k, v)| (k.clone(), *v)).collect();
    top_topics_vec.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap_or(std::cmp::Ordering::Equal));
    let top_topics: Vec<String> = top_topics_vec.into_iter().map(|(k, _)| k).collect();

    let mut top_tags_vec: Vec<_> = tag_weights.iter().map(|(k, v)| (k.clone(), *v)).collect();
    top_tags_vec.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap_or(std::cmp::Ordering::Equal));
    let top_tags: Vec<String> = top_tags_vec.into_iter().map(|(k, _)| k).collect();

    let recent_artists: Vec<String> = items
        .iter()
        .rev()
        .take(3)
        .map(|v| normalize_for_dedup(&extract_artist_and_title(v).0))
        .filter(|a| !a.is_empty())
        .collect();

    let is_mostly_music = details_map.is_empty() || (music_count as f64 / details_map.len().max(1) as f64) >= 0.5;

    QueueProfile {
        items: items.to_vec(),
        artist_weights,
        topic_weights,
        tag_weights,
        style_counts,
        top_artists,
        top_topics,
        top_tags,
        recent_artists,
        median_duration,
        is_mostly_music,
    }
}

fn build_search_queries(profile: &QueueProfile, current_video: Option<&VideoItem>) -> Vec<String> {
    let mut queries = Vec::new();
    let last_track = profile.items.last().or(current_video);
    let last_info = last_track.map(extract_artist_and_title).unwrap_or_default();

    let top_topic = profile.top_topics.first().cloned().unwrap_or_default();
    let top_tag = profile
        .top_tags
        .iter()
        .find(|t| !profile.top_artists.iter().any(|a| t.contains(a)))
        .cloned()
        .unwrap_or_default();
    let genre_hint = if !top_topic.is_empty() {
        top_topic.clone()
    } else if !top_tag.is_empty() {
        top_tag.clone()
    } else {
        "music".to_string()
    };

    if profile.top_artists.len() >= 2 {
        queries.push(format!("{} {} {}", profile.top_artists[0], profile.top_artists[1], genre_hint));
    } else if profile.top_artists.len() == 1 {
        queries.push(format!("{} {} songs", profile.top_artists[0], genre_hint));
    }

    if !last_info.0.is_empty() {
        let hint = if !top_topic.is_empty() {
            top_topic.as_str()
        } else if !top_tag.is_empty() {
            top_tag.as_str()
        } else {
            last_info.1.as_str()
        };
        let q2 = format!("{} {} mix", last_info.0, hint).trim().to_string();
        if !queries.contains(&q2) {
            queries.push(q2);
        }
    }

    if queries.is_empty() {
        if let Some(lt) = last_track {
            queries.push(format!("{} music", strip_bracketed_noise(&lt.title)));
        }
    }

    queries.truncate(2);
    queries
}

fn score_candidate(candidate: &VideoItem, details: Option<&VideoDetails>, profile: &QueueProfile) -> i32 {
    let title_lower = candidate.title.to_lowercase();
    let (artist, song_title) = extract_artist_and_title(candidate);
    let norm_artist = normalize_for_dedup(&artist);

    for &pat in SPAM_PATTERNS {
        let queue_has = profile.items.iter().any(|v| v.title.to_lowercase().contains(pat));
        if title_lower.contains(pat) && !queue_has {
            return -1000;
        }
    }

    let dur = details
        .map(|d| d.duration_sec)
        .filter(|&d| d > 0.0)
        .or(candidate.duration_sec)
        .unwrap_or(0.0);

    if dur > 0.0 {
        let min_allowed = if profile.median_duration < 90.0 { 20.0 } else { 60.0 };
        let max_allowed = if profile.median_duration > 600.0 { 3600.0 } else { 720.0 };
        if dur < min_allowed || dur > max_allowed {
            return -1000;
        }
    }

    let mut score = 0i32;

    if let Some(d) = details {
        let mut topic_score = 0.0;
        for topic in &d.topic_categories {
            if let Some(&w) = profile.topic_weights.get(topic) {
                topic_score += (w * 5.0).min(15.0);
            }
        }
        score += topic_score.min(35.0) as i32;

        let mut tag_score = 0.0;
        for tag in d.tags.iter().take(15) {
            if let Some(&w) = profile.tag_weights.get(tag) {
                tag_score += (w * 2.5).min(8.0);
            }
        }
        score += tag_score.min(30.0) as i32;

        if d.category_id == "10" {
            score += 8;
        }
    }

    if !norm_artist.is_empty() {
        if let Some(&w) = profile.artist_weights.get(&norm_artist) {
            score += (w * 6.0).min(18.0) as i32;
        }
        if profile.recent_artists.first().is_some_and(|a| a == &norm_artist) {
            score -= 22;
        } else if profile.recent_artists.contains(&norm_artist) {
            score -= 10;
        }
    }

    if dur > 0.0 && profile.median_duration > 0.0 {
        let diff_ratio = (dur - profile.median_duration).abs() / profile.median_duration;
        if diff_ratio <= 0.35 {
            score += 10;
        } else if diff_ratio <= 0.65 {
            score += 5;
        }
    }

    let raw_chan = candidate.channel.to_lowercase();
    if raw_chan.contains("- topic") || raw_chan.contains("vevo") || raw_chan.contains("official") {
        score += 6;
    }

    let full_lower = format!("{} {}", song_title, title_lower);
    for &kw in STYLE_KEYWORDS {
        if full_lower.contains(kw) {
            if profile.style_counts.contains_key(kw) {
                score += 8;
            } else if kw == "sped up" || kw == "slowed" || kw == "remix" {
                score -= 8;
            }
        }
    }

    score
}

fn safe_cache_key(video_id: &str) -> String {
    let trimmed = video_id.trim();
    // If a full YouTube URL was passed, try extracting v=
    let raw = if let Some(idx) = trimmed.find("v=") {
        let rest = &trimmed[idx + 2..];
        rest.split('&').next().unwrap_or(trimmed)
    } else {
        trimmed
    };
    let clean: String = raw
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect();
    if clean.is_empty() {
        "track".to_string()
    } else {
        clean
    }
}

fn find_cached_audio(cache_dir: &std::path::Path, safe_id: &str) -> Option<(String, f64)> {
    let entries = std::fs::read_dir(cache_dir).ok()?;
    let prefix = format!("{}.", safe_id);

    for entry in entries.flatten() {
        let path = entry.path();
        if !path.is_file() {
            continue;
        }
        let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        if !name.starts_with(&prefix) {
            continue;
        }
        if name.ends_with(".meta") || name.ends_with(".part") || name.ends_with(".ytdl") {
            continue;
        }
        if let Ok(meta) = entry.metadata() {
            if meta.len() == 0 {
                continue;
            }
        }

        let meta_path = cache_dir.join(format!("{}.meta", safe_id));
        let duration = std::fs::read_to_string(meta_path)
            .ok()
            .and_then(|s| s.trim().parse::<f64>().ok())
            .unwrap_or(240.0);

        return Some((path.to_string_lossy().to_string(), duration));
    }

    None
}
