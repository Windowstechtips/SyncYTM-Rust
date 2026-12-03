use futures_util::StreamExt;
use serde::Deserialize;
use std::io::Write;
use std::path::PathBuf;

pub const GITHUB_REPO_API: &str =
    "https://api.github.com/repos/Windowstechtips/SyncYTM-Rust/releases/latest";

#[derive(Debug, Clone, PartialEq)]
pub enum UpdateStatus {
    Idle,
    Checking,
    UpToDate(String),
    Available {
        version: String,
        notes: String,
        zip_url: Option<String>,
        setup_url: Option<String>,
    },
    Downloading {
        version: String,
        progress_pct: f32,
    },
    Restarting,
    Error(String),
}

#[derive(Deserialize)]
struct GitHubRelease {
    tag_name: String,
    #[serde(default)]
    body: Option<String>,
    #[serde(default)]
    assets: Vec<GitHubAsset>,
}

#[derive(Deserialize)]
struct GitHubAsset {
    name: String,
    browser_download_url: String,
}

pub fn current_version() -> &'static str {
    env!("CARGO_PKG_VERSION")
}

/// Cleans up leftover `.old` executable from a previous in-place self-update.
pub fn cleanup_old_exe() {
    if let Ok(exe) = std::env::current_exe() {
        let old = PathBuf::from(format!("{}.old", exe.to_string_lossy()));
        if old.is_file() {
            let _ = std::fs::remove_file(old);
        }
    }
}

fn parse_semver(v: &str) -> Option<(u64, u64, u64)> {
    let trimmed = v.trim().trim_start_matches('v').trim_start_matches('V');
    let core = trimmed.split('-').next().unwrap_or(trimmed);
    let mut parts = core.split('.');
    let major = parts.next()?.parse::<u64>().ok()?;
    let minor = parts.next().unwrap_or("0").parse::<u64>().ok()?;
    let patch = parts.next().unwrap_or("0").parse::<u64>().ok()?;
    Some((major, minor, patch))
}

pub fn is_newer_version(remote_tag: &str, local_ver: &str) -> bool {
    match (parse_semver(remote_tag), parse_semver(local_ver)) {
        (Some(r), Some(l)) => r > l,
        _ => false,
    }
}

pub async fn check_for_updates(tx: crossbeam_channel::Sender<UpdateStatus>) {
    let _ = tx.send(UpdateStatus::Checking);

    let client = match reqwest::Client::builder()
        .user_agent(format!("SyncYTM-Native/{}", current_version()))
        .timeout(std::time::Duration::from_secs(15))
        .build()
    {
        Ok(c) => c,
        Err(e) => {
            let _ = tx.send(UpdateStatus::Error(format!("HTTP client error: {}", e)));
            return;
        }
    };

    let resp = match client
        .get(GITHUB_REPO_API)
        .header("Accept", "application/vnd.github+json")
        .send()
        .await
    {
        Ok(r) => r,
        Err(e) => {
            let _ = tx.send(UpdateStatus::Error(format!("Update check failed: {}", e)));
            return;
        }
    };

    if !resp.status().is_success() {
        let status = resp.status();
        let _ = tx.send(UpdateStatus::Error(format!(
            "GitHub API returned HTTP {}",
            status
        )));
        return;
    }

    let release: GitHubRelease = match resp.json().await {
        Ok(r) => r,
        Err(e) => {
            let _ = tx.send(UpdateStatus::Error(format!(
                "Failed to parse release info: {}",
                e
            )));
            return;
        }
    };

    let local = current_version();
    if !is_newer_version(&release.tag_name, local) {
        let _ = tx.send(UpdateStatus::UpToDate(local.to_string()));
        return;
    }

    let mut zip_url = None;
    let mut setup_url = None;
    for asset in &release.assets {
        let lower = asset.name.to_lowercase();
        if lower.ends_with(".zip") && lower.contains("windows") {
            zip_url = Some(asset.browser_download_url.clone());
        } else if lower.ends_with(".exe") && lower.contains("setup") {
            setup_url = Some(asset.browser_download_url.clone());
        }
    }

    let _ = tx.send(UpdateStatus::Available {
        version: release.tag_name.trim_start_matches('v').to_string(),
        notes: release.body.unwrap_or_default(),
        zip_url,
        setup_url,
    });
}

pub async fn download_and_install_update(
    tx: crossbeam_channel::Sender<UpdateStatus>,
    version: String,
    zip_url: Option<String>,
    setup_url: Option<String>,
) {
    let _ = tx.send(UpdateStatus::Downloading {
        version: version.clone(),
        progress_pct: 0.0,
    });

    let exe_path = match std::env::current_exe() {
        Ok(p) => p,
        Err(e) => {
            let _ = tx.send(UpdateStatus::Error(format!(
                "Cannot locate current executable: {}",
                e
            )));
            return;
        }
    };

    let exe_dir = exe_path
        .parent()
        .unwrap_or_else(|| std::path::Path::new("."))
        .to_path_buf();

    // Check if exe directory is writable (allows fast in-place exe swap)
    let dir_writable = {
        let probe = exe_dir.join(".syncytm_write_test");
        if std::fs::write(&probe, b"ok").is_ok() {
            let _ = std::fs::remove_file(&probe);
            true
        } else {
            false
        }
    };

    let client = match reqwest::Client::builder()
        .user_agent(format!("SyncYTM-Native/{}", current_version()))
        .timeout(std::time::Duration::from_secs(180))
        .build()
    {
        Ok(c) => c,
        Err(e) => {
            let _ = tx.send(UpdateStatus::Error(format!("HTTP error: {}", e)));
            return;
        }
    };

    let temp_dir = std::env::temp_dir().join("syncytm_updater");
    let _ = std::fs::create_dir_all(&temp_dir);

    if dir_writable {
        if let Some(url) = zip_url {
            let zip_path = temp_dir.join("syncytm-update.zip");
            if let Err(e) = download_with_progress(&client, &url, &zip_path, &tx, &version).await {
                let _ = tx.send(UpdateStatus::Error(e));
                return;
            }

            let extract_dir = temp_dir.join("extracted");
            let _ = std::fs::remove_dir_all(&extract_dir);
            let _ = std::fs::create_dir_all(&extract_dir);

            let zip_str = zip_path.to_string_lossy().to_string();
            let ext_str = extract_dir.to_string_lossy().to_string();
            let extract_res = tokio::task::spawn_blocking(move || {
                crate::deps::create_command("powershell")
                    .args([
                        "-NoProfile",
                        "-NonInteractive",
                        "-Command",
                        &format!(
                            "Expand-Archive -Path '{}' -DestinationPath '{}' -Force",
                            zip_str.replace('\'', "''"),
                            ext_str.replace('\'', "''")
                        ),
                    ])
                    .output()
            })
            .await;

            match extract_res {
                Ok(Ok(out)) if out.status.success() => {}
                Ok(Ok(out)) => {
                    let err = String::from_utf8_lossy(&out.stderr);
                    let _ = tx.send(UpdateStatus::Error(format!(
                        "Failed to extract update: {}",
                        err.trim()
                    )));
                    return;
                }
                _ => {
                    let _ = tx.send(UpdateStatus::Error(
                        "Failed to run update extraction".to_string(),
                    ));
                    return;
                }
            }

            let new_exe = extract_dir.join("syncytm-native.exe");
            if !new_exe.is_file() {
                let _ = tx.send(UpdateStatus::Error(
                    "Update archive missing syncytm-native.exe".to_string(),
                ));
                return;
            }

            // Rename running exe -> .old, copy new exe in place, launch new exe, exit
            let old_exe = PathBuf::from(format!("{}.old", exe_path.to_string_lossy()));
            let _ = std::fs::remove_file(&old_exe);
            if let Err(e) = std::fs::rename(&exe_path, &old_exe) {
                let _ = tx.send(UpdateStatus::Error(format!(
                    "Failed to replace executable: {}",
                    e
                )));
                return;
            }
            if let Err(e) = std::fs::copy(&new_exe, &exe_path) {
                // Rollback
                let _ = std::fs::rename(&old_exe, &exe_path);
                let _ = tx.send(UpdateStatus::Error(format!(
                    "Failed to install new executable: {}",
                    e
                )));
                return;
            }

            let _ = tx.send(UpdateStatus::Restarting);
            let _ = std::process::Command::new(&exe_path).spawn();
            std::thread::sleep(std::time::Duration::from_millis(300));
            std::process::exit(0);
        }
    }

    // Fallback: run Windows Setup installer silently
    if let Some(url) = setup_url {
        let setup_path = temp_dir.join("SyncYTM-Setup-windows-x64.exe");
        if let Err(e) = download_with_progress(&client, &url, &setup_path, &tx, &version).await {
            let _ = tx.send(UpdateStatus::Error(e));
            return;
        }
        let _ = tx.send(UpdateStatus::Restarting);
        let _ = std::process::Command::new(&setup_path)
            .args(["/SILENT", "/CLOSEAPPLICATIONS", "/RESTARTAPPLICATIONS"])
            .spawn();
        std::thread::sleep(std::time::Duration::from_millis(400));
        std::process::exit(0);
    }

    let _ = tx.send(UpdateStatus::Error(
        "No compatible update package found in release".to_string(),
    ));
}

async fn download_with_progress(
    client: &reqwest::Client,
    url: &str,
    dest: &std::path::Path,
    tx: &crossbeam_channel::Sender<UpdateStatus>,
    version: &str,
) -> Result<(), String> {
    let resp = client
        .get(url)
        .send()
        .await
        .map_err(|e| format!("Download failed: {}", e))?;

    if !resp.status().is_success() {
        return Err(format!("Download failed (HTTP {})", resp.status()));
    }

    let total = resp.content_length().unwrap_or(0);
    let mut file =
        std::fs::File::create(dest).map_err(|e| format!("Failed to create temp file: {}", e))?;
    let mut stream = resp.bytes_stream();
    let mut downloaded: u64 = 0;

    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|e| format!("Download stream error: {}", e))?;
        file.write_all(&chunk)
            .map_err(|e| format!("Failed writing update file: {}", e))?;
        downloaded += chunk.len() as u64;
        if total > 0 {
            let pct = (downloaded as f32 / total as f32).clamp(0.0, 1.0);
            let _ = tx.send(UpdateStatus::Downloading {
                version: version.to_string(),
                progress_pct: pct,
            });
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_semver_comparison() {
        assert!(is_newer_version("v0.2.1", "0.2.0"));
        assert!(is_newer_version("v1.0.0", "0.9.9"));
        assert!(!is_newer_version("v0.2.0", "0.2.0"));
        assert!(!is_newer_version("v0.1.9", "0.2.0"));
    }
}
