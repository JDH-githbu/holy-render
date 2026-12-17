use std::collections::HashMap;
use std::fs::{self, File};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Arc, Mutex as StdMutex, OnceLock};

use anyhow::{bail, Context, Result};
use futures_util::StreamExt;
use regex::Regex;
use sha2::{Digest, Sha256};
use tokio::sync::Mutex as TokioMutex;
use tracing::info;

use crate::config::engines_dir;
use crate::protocol::EngineInstall;

static ENGINE_INSTALL_LOCKS: OnceLock<StdMutex<HashMap<String, Arc<TokioMutex<()>>>>> =
    OnceLock::new();

fn engine_lock_for(key: &str) -> Arc<TokioMutex<()>> {
    let map = ENGINE_INSTALL_LOCKS.get_or_init(|| StdMutex::new(HashMap::new()));
    let mut guard = map.lock().expect("engine install lock poisoned");
    Arc::clone(
        guard
            .entry(key.to_string())
            .or_insert_with(|| Arc::new(TokioMutex::new(()))),
    )
}

/// Discover all installed Blender and FFmpeg binaries on this machine
/// (managed portable installs, PATH, Program Files, Steam, Scoop, Chocolatey, Windows Registry).
pub fn detect_all_engines() -> Vec<EngineInstall> {
    let mut found = Vec::new();
    found.extend(detect_blender_installs());
    found.extend(detect_ffmpeg_installs());
    found
}

pub fn find_best_engine(kind: &str, desired_version: Option<&str>) -> Option<EngineInstall> {
    let kind_l = kind.to_lowercase();
    let candidates: Vec<EngineInstall> = detect_all_engines()
        .into_iter()
        .filter(|e| e.kind.eq_ignore_ascii_case(&kind_l))
        .collect();

    if candidates.is_empty() {
        return None;
    }

    if let Some(desired) = desired_version {
        let prefix = major_minor(desired);
        // 1. Exact version match
        if let Some(exact) = candidates.iter().find(|c| c.version == desired) {
            return Some(exact.clone());
        }
        // 2. Major.Minor match (e.g. 4.3.x matches 4.3)
        if let Some(mm) = candidates
            .iter()
            .find(|c| major_minor(&c.version) == prefix)
        {
            return Some(mm.clone());
        }
    }

    // Highest version first
    let mut sorted = candidates;
    sorted.sort_by(|a, b| version_tuple(&b.version).cmp(&version_tuple(&a.version)));
    sorted.into_iter().next()
}

pub fn major_minor(ver: &str) -> String {
    let parts: Vec<&str> = ver.trim().split('.').collect();
    if parts.len() >= 2 {
        format!("{}.{}", parts[0], parts[1])
    } else {
        ver.trim().to_string()
    }
}

fn version_tuple(ver: &str) -> (u32, u32, u32) {
    let mut nums = ver
        .split(|c: char| !c.is_ascii_digit())
        .filter(|s| !s.is_empty())
        .filter_map(|s| s.parse::<u32>().ok());
    (
        nums.next().unwrap_or(0),
        nums.next().unwrap_or(0),
        nums.next().unwrap_or(0),
    )
}

pub fn detect_blender_installs() -> Vec<EngineInstall> {
    let mut candidates: Vec<(PathBuf, bool)> = Vec::new();

    // 1. Holy Render managed portable engines
    let managed_root = engines_dir();
    if managed_root.is_dir() {
        if let Ok(rd) = fs::read_dir(&managed_root) {
            for entry in rd.flatten() {
                let p = entry.path();
                if p.is_dir() {
                    let direct = p.join(blender_exe_name());
                    if direct.is_file() {
                        candidates.push((direct, true));
                    }
                    // Also check 1 nested directory inside extracted zip
                    if let Ok(sub) = fs::read_dir(&p) {
                        for se in sub.flatten() {
                            let nested = se.path().join(blender_exe_name());
                            if nested.is_file() {
                                candidates.push((nested, true));
                            }
                        }
                    }
                }
            }
        }
    }

    // 2. PATH lookup
    if let Some(p) = find_on_path(blender_exe_name()) {
        candidates.push((p, false));
    }

    // 3. Standard Windows locations
    #[cfg(windows)]
    {
        for root in [
            PathBuf::from(r"C:\Program Files\Blender Foundation"),
            PathBuf::from(r"D:\Program Files\Blender Foundation"),
            PathBuf::from(r"C:\Program Files (x86)\Steam\steamapps\common\Blender"),
        ] {
            if root.is_dir() {
                let direct = root.join("blender.exe");
                if direct.is_file() {
                    candidates.push((direct, false));
                }
                if let Ok(rd) = fs::read_dir(&root) {
                    for entry in rd.flatten() {
                        let exe = entry.path().join("blender.exe");
                        if exe.is_file() {
                            candidates.push((exe, false));
                        }
                    }
                }
            }
        }
        if let Ok(profile) = std::env::var("USERPROFILE") {
            let scoop = PathBuf::from(&profile).join(r"scoop\apps\blender\current\blender.exe");
            if scoop.is_file() {
                candidates.push((scoop, false));
            }
        }
        for reg_exe in detect_registry_exe("Blender", "blender.exe") {
            candidates.push((reg_exe, false));
        }
    }

    dedup_and_probe(candidates, "blender", probe_blender_version)
}

pub fn detect_ffmpeg_installs() -> Vec<EngineInstall> {
    let mut candidates: Vec<(PathBuf, bool)> = Vec::new();

    // 1. Managed portable engines
    let managed_root = engines_dir();
    if managed_root.is_dir() {
        for entry in walkdir::WalkDir::new(&managed_root).max_depth(4).into_iter().flatten() {
            if entry.file_type().is_file()
                && entry
                    .file_name()
                    .to_string_lossy()
                    .eq_ignore_ascii_case(ffmpeg_exe_name())
            {
                candidates.push((entry.into_path(), true));
            }
        }
    }

    // 2. PATH lookup
    if let Some(p) = find_on_path(ffmpeg_exe_name()) {
        candidates.push((p, false));
    }

    // 3. Common Windows static paths
    #[cfg(windows)]
    {
        for path in [
            r"C:\ffmpeg\bin\ffmpeg.exe",
            r"C:\Program Files\ffmpeg\bin\ffmpeg.exe",
            r"C:\ProgramData\chocolatey\bin\ffmpeg.exe",
        ] {
            let p = PathBuf::from(path);
            if p.is_file() {
                candidates.push((p, false));
            }
        }
        if let Ok(profile) = std::env::var("USERPROFILE") {
            let scoop = PathBuf::from(&profile).join(r"scoop\apps\ffmpeg\current\bin\ffmpeg.exe");
            if scoop.is_file() {
                candidates.push((scoop, false));
            }
        }
    }

    dedup_and_probe(candidates, "ffmpeg", probe_ffmpeg_version)
}

pub fn find_ffprobe_for(ffmpeg_exe: &Path) -> Option<PathBuf> {
    let name = if cfg!(windows) { "ffprobe.exe" } else { "ffprobe" };
    if let Some(parent) = ffmpeg_exe.parent() {
        let sibling = parent.join(name);
        if sibling.is_file() {
            return Some(sibling);
        }
    }
    find_on_path(name)
}

fn dedup_and_probe<F>(
    candidates: Vec<(PathBuf, bool)>,
    kind: &str,
    probe: F,
) -> Vec<EngineInstall>
where
    F: Fn(&Path) -> String,
{
    let mut seen = std::collections::HashSet::new();
    let mut out = Vec::new();
    for (path, managed) in candidates {
        let canon = crate::config::clean_canonical_path(&path);
        let key = canon.to_string_lossy().to_lowercase();
        if !seen.insert(key) {
            continue;
        }
        let version = probe(&canon);
        out.push(EngineInstall {
            kind: kind.to_string(),
            version,
            executable: canon.to_string_lossy().to_string(),
            managed,
        });
    }
    out.sort_by(|a, b| version_tuple(&b.version).cmp(&version_tuple(&a.version)));
    out
}

fn probe_blender_version(exe: &Path) -> String {
    let out = Command::new(exe).arg("--version").output();
    if let Ok(o) = out {
        let s = String::from_utf8_lossy(&o.stdout);
        let re = Regex::new(r"Blender\s+(\d+\.\d+(?:\.\d+)?)").ok();
        if let Some(re) = re {
            if let Some(caps) = re.captures(&s) {
                return caps[1].to_string();
            }
        }
    }
    "unknown".to_string()
}

fn probe_ffmpeg_version(exe: &Path) -> String {
    let out = Command::new(exe).arg("-version").output();
    if let Ok(o) = out {
        let s = String::from_utf8_lossy(&o.stdout);
        let re = Regex::new(r"ffmpeg version\s+([^\s]+)").ok();
        if let Some(re) = re {
            if let Some(caps) = re.captures(&s) {
                return caps[1].to_string();
            }
        }
    }
    "unknown".to_string()
}

fn blender_exe_name() -> &'static str {
    if cfg!(windows) { "blender.exe" } else { "blender" }
}

fn ffmpeg_exe_name() -> &'static str {
    if cfg!(windows) { "ffmpeg.exe" } else { "ffmpeg" }
}

pub fn find_on_path(bin: &str) -> Option<PathBuf> {
    let path_var = std::env::var_os("PATH")?;
    for dir in std::env::split_paths(&path_var) {
        let full = dir.join(bin);
        if full.is_file() {
            return Some(full);
        }
    }
    None
}

#[cfg(windows)]
fn detect_registry_exe(display_match: &str, exe_name: &str) -> Vec<PathBuf> {
    use winreg::enums::*;
    use winreg::RegKey;

    let mut out = Vec::new();
    let hives = [
        (HKEY_LOCAL_MACHINE, r"SOFTWARE\Microsoft\Windows\CurrentVersion\Uninstall"),
        (HKEY_LOCAL_MACHINE, r"SOFTWARE\WOW6432Node\Microsoft\Windows\CurrentVersion\Uninstall"),
        (HKEY_CURRENT_USER, r"SOFTWARE\Microsoft\Windows\CurrentVersion\Uninstall"),
    ];
    let needle = display_match.to_lowercase();

    for (hive, subkey) in hives {
        let Ok(root) = RegKey::predef(hive).open_subkey(subkey) else {
            continue;
        };
        for key_name in root.enum_keys().flatten() {
            let Ok(sub) = root.open_subkey(&key_name) else {
                continue;
            };
            let display: String = sub.get_value("DisplayName").unwrap_or_default();
            if !display.to_lowercase().contains(&needle) {
                continue;
            }
            if let Ok(loc) = sub.get_value::<String, _>("InstallLocation") {
                let candidate = PathBuf::from(loc.trim()).join(exe_name);
                if candidate.is_file() {
                    out.push(candidate);
                }
            }
        }
    }
    out
}

/// Ensure an engine is available locally, optionally downloading an official portable Windows build
/// with fail-closed SHA256 verification and singleflight concurrency serialization.
pub async fn ensure_engine(
    kind: &str,
    desired_version: Option<&str>,
    allow_download: bool,
) -> Result<EngineInstall> {
    let kind_l = kind.trim().to_lowercase();
    if kind_l == "custom" {
        return Ok(EngineInstall {
            kind: "custom".to_string(),
            version: "system".to_string(),
            executable: String::new(),
            managed: false,
        });
    }

    // Fast path without taking download lock
    if let Some(existing) = find_matching_existing(&kind_l, desired_version, allow_download) {
        return Ok(existing);
    }

    if !allow_download {
        bail!(
            "Engine '{kind_l}'{} not found locally and auto-download is disabled.",
            desired_version
                .map(|v| format!(" (version {v})"))
                .unwrap_or_default()
        );
    }

    // Singleflight lock per (engine, series) so 8 concurrent tasks never race on the same download/extract!
    let lock_key = format!(
        "{kind_l}:{}",
        desired_version.map(major_minor).unwrap_or_else(|| "latest".into())
    );
    let lock = engine_lock_for(&lock_key);
    let _guard = lock.lock().await;

    // Double-check after acquiring lock in case an earlier waiter just finished installing it
    if let Some(existing) = find_matching_existing(&kind_l, desired_version, allow_download) {
        return Ok(existing);
    }

    match kind_l.as_str() {
        "blender" => install_portable_blender(desired_version).await,
        "ffmpeg" => install_portable_ffmpeg().await,
        other => bail!("Auto-provisioning is only supported for 'blender' and 'ffmpeg', not '{other}'"),
    }
}

fn find_matching_existing(
    kind_l: &str,
    desired_version: Option<&str>,
    allow_download: bool,
) -> Option<EngineInstall> {
    let existing = find_best_engine(kind_l, desired_version)?;
    let matches_desired = match (kind_l, desired_version) {
        ("blender", Some(dv)) => major_minor(&existing.version) == major_minor(dv),
        _ => true,
    };
    if matches_desired || !allow_download {
        Some(existing)
    } else {
        None
    }
}

/// Download and verify official portable Windows Blender `.zip` from download.blender.org.
pub async fn install_portable_blender(desired_version: Option<&str>) -> Result<EngineInstall> {
    if !cfg!(windows) {
        bail!("Automatic portable Blender provisioning currently targets Windows x64; please install Blender via your OS package manager.");
    }

    let client = reqwest::Client::builder()
        .user_agent("holy-render/0.1")
        .build()?;

    let target_series = match desired_version {
        Some(v) if !v.trim().is_empty() => major_minor(v),
        _ => resolve_latest_blender_series(&client)
            .await
            .unwrap_or_else(|_| "4.3".to_string()),
    };

    let release_index_url = format!("https://download.blender.org/release/Blender{target_series}/");
    info!("Querying official Blender release index: {release_index_url}");
    let html = client
        .get(&release_index_url)
        .send()
        .await
        .with_context(|| format!("Failed to reach {release_index_url}"))?
        .error_for_status()?
        .text()
        .await?;

    let re = Regex::new(r#"href="(blender-(\d+\.\d+\.\d+)-windows-x64\.zip)""#)?;
    let mut matches: Vec<(String, String)> = re
        .captures_iter(&html)
        .map(|c| (c[1].to_string(), c[2].to_string()))
        .collect();
    if matches.is_empty() {
        bail!("Could not find a windows-x64.zip release at {release_index_url}");
    }
    matches.sort_by(|a, b| version_tuple(&b.1).cmp(&version_tuple(&a.1)));
    let (zip_name, full_version) = matches.remove(0);

    // Fetch official .sha256 file if published alongside the release
    let sha_url = format!("{release_index_url}blender-{full_version}.sha256");
    let expected_sha256 = fetch_expected_sha256(&client, &sha_url, &zip_name).await;

    let download_url = format!("{release_index_url}{zip_name}");
    let dest_root = engines_dir().join(format!("blender-{full_version}"));
    let zip_tmp = engines_dir().join(format!("{zip_name}.download"));
    fs::create_dir_all(engines_dir())?;

    info!("Downloading Blender {full_version} from {download_url} ...");
    download_and_verify(&client, &download_url, &zip_tmp, expected_sha256.as_deref()).await?;

    info!("Extracting Blender {full_version} into {} ...", dest_root.display());
    extract_zip_archive(&zip_tmp, &dest_root)?;
    let _ = fs::remove_file(&zip_tmp);

    let found = find_best_engine("blender", Some(&full_version))
        .context("Blender extracted, but blender.exe was not located inside archive")?;
    Ok(found)
}

async fn resolve_latest_blender_series(client: &reqwest::Client) -> Result<String> {
    let html = client
        .get("https://download.blender.org/release/")
        .send()
        .await?
        .error_for_status()?
        .text()
        .await?;
    let re = Regex::new(r#"href="Blender(\d+\.\d+)/""#)?;
    let mut series: Vec<String> = re.captures_iter(&html).map(|c| c[1].to_string()).collect();
    series.sort_by(|a, b| version_tuple(b).cmp(&version_tuple(a)));
    series
        .into_iter()
        .next()
        .ok_or_else(|| anyhow::anyhow!("No Blender release folders found"))
}

/// Download official Windows x64 static portable FFmpeg release build with SHA256 check.
pub async fn install_portable_ffmpeg() -> Result<EngineInstall> {
    if !cfg!(windows) {
        bail!("Automatic portable FFmpeg provisioning currently targets Windows x64.");
    }

    let client = reqwest::Client::builder()
        .user_agent("holy-render/0.1")
        .build()?;

    let download_url = "https://www.gyan.dev/ffmpeg/builds/ffmpeg-release-essentials.zip";
    let sha_url = "https://www.gyan.dev/ffmpeg/builds/ffmpeg-release-essentials.zip.sha256";
    let expected_sha256 = client
        .get(sha_url)
        .send()
        .await
        .ok()
        .filter(|r| r.status().is_success())
        .and_then(|r| {
            // Async read below handled separately
            Some(r)
        });
    let sha_hex = match expected_sha256 {
        Some(resp) => resp
            .text()
            .await
            .ok()
            .and_then(|t| t.split_whitespace().next().map(|s| s.to_lowercase()))
            .filter(|s| s.len() == 64 && s.bytes().all(|b| b.is_ascii_hexdigit())),
        None => None,
    };

    let dest_root = engines_dir().join("ffmpeg-portable");
    let zip_tmp = engines_dir().join("ffmpeg-release-essentials.zip.download");
    fs::create_dir_all(engines_dir())?;

    info!("Downloading portable FFmpeg from {download_url} ...");
    download_and_verify(&client, download_url, &zip_tmp, sha_hex.as_deref()).await?;

    if dest_root.exists() {
        let _ = fs::remove_dir_all(&dest_root);
    }
    extract_zip_archive(&zip_tmp, &dest_root)?;
    let _ = fs::remove_file(&zip_tmp);

    find_best_engine("ffmpeg", None)
        .context("FFmpeg extracted, but ffmpeg.exe was not located inside archive")
}

async fn fetch_expected_sha256(
    client: &reqwest::Client,
    sha_url: &str,
    filename: &str,
) -> Option<String> {
    let resp = client.get(sha_url).send().await.ok()?;
    if !resp.status().is_success() {
        return None;
    }
    let body = resp.text().await.ok()?;
    for line in body.lines() {
        let parts: Vec<&str> = line.split_whitespace().collect();
        if parts.len() >= 2 && parts[1].trim_start_matches('*').ends_with(filename) {
            let h = parts[0].to_lowercase();
            if h.len() == 64 && h.bytes().all(|b| b.is_ascii_hexdigit()) {
                return Some(h);
            }
        }
    }
    None
}

async fn download_and_verify(
    client: &reqwest::Client,
    url: &str,
    dest: &Path,
    expected_sha256: Option<&str>,
) -> Result<()> {
    let allow_unverified = std::env::var("HOLY_RENDER_ALLOW_UNVERIFIED_DOWNLOAD")
        .map(|v| v == "1" || v.eq_ignore_ascii_case("true"))
        .unwrap_or(false);

    let expected = match expected_sha256 {
        Some(sha) if sha.len() == 64 && sha.bytes().all(|b| b.is_ascii_hexdigit()) => Some(sha),
        _ if allow_unverified => None,
        _ => bail!(
            "Refusing to install unverified archive from {url}: official SHA-256 checksum was unavailable (fail-closed). \
             Set HOLY_RENDER_ALLOW_UNVERIFIED_DOWNLOAD=1 only if you explicitly wish to bypass checksum verification."
        ),
    };

    let resp = client
        .get(url)
        .send()
        .await
        .with_context(|| format!("Download request failed: {url}"))?
        .error_for_status()
        .with_context(|| format!("HTTP error downloading {url}"))?;

    let mut file = File::create(dest)?;
    let mut hasher = Sha256::new();
    let mut stream = resp.bytes_stream();

    while let Some(chunk_res) = stream.next().await {
        let chunk = chunk_res?;
        file.write_all(&chunk)?;
        hasher.update(&chunk);
    }
    file.flush()?;
    drop(file);

    if let Some(expected_hex) = expected {
        let actual = hex::encode(hasher.finalize());
        if !actual.eq_ignore_ascii_case(expected_hex) {
            let _ = fs::remove_file(dest);
            bail!(
                "SHA256 verification failed for {url}: expected {expected_hex}, got {actual}"
            );
        }
    }
    Ok(())
}

pub fn extract_zip_archive(zip_path: &Path, dest_dir: &Path) -> Result<()> {
    fs::create_dir_all(dest_dir)?;
    let file = File::open(zip_path)?;
    let mut archive = zip::ZipArchive::new(file)?;

    for i in 0..archive.len() {
        let mut entry = archive.by_index(i)?;
        let Some(enclosed) = entry.enclosed_name() else {
            continue;
        };
        let out_path = dest_dir.join(enclosed);
        if entry.is_dir() {
            fs::create_dir_all(&out_path)?;
        } else {
            if let Some(parent) = out_path.parent() {
                fs::create_dir_all(parent)?;
            }
            let mut out_file = File::create(&out_path)?;
            std::io::copy(&mut entry, &mut out_file)?;
        }
    }
    Ok(())
}
