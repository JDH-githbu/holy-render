use std::collections::{HashMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io::{BufReader, BufWriter, Read, Write};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex as StdMutex, OnceLock};
use std::time::{Duration, Instant};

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
    let candidates = match kind_l.as_str() {
        "blender" => detect_blender_installs(),
        "ffmpeg" => detect_ffmpeg_installs(),
        _ => return None,
    };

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

    // dedup_and_probe already returns the newest version first.
    candidates.into_iter().next()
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

fn is_staging_path(path: &Path) -> bool {
    path.file_name()
        .and_then(|v| v.to_str())
        .is_some_and(|name| name.contains(".tmp-") || name.contains(".old-"))
}

pub fn detect_blender_installs() -> Vec<EngineInstall> {
    let mut candidates: Vec<(PathBuf, bool)> = Vec::new();

    // 1. Holy Render managed portable engines
    let managed_root = engines_dir();
    if managed_root.is_dir() {
        if let Ok(rd) = fs::read_dir(&managed_root) {
            for entry in rd.flatten() {
                let p = entry.path();
                if p.is_dir() && !is_staging_path(&p) {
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
        for entry in walkdir::WalkDir::new(&managed_root)
            .max_depth(4)
            .into_iter()
            .filter_entry(|e| !is_staging_path(e.path()))
            .flatten()
        {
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
    let name = if cfg!(windows) {
        "ffprobe.exe"
    } else {
        "ffprobe"
    };
    if let Some(parent) = ffmpeg_exe.parent() {
        let sibling = parent.join(name);
        if sibling.is_file() {
            return Some(sibling);
        }
    }
    find_on_path(name)
}

fn dedup_and_probe<F>(candidates: Vec<(PathBuf, bool)>, kind: &str, probe: F) -> Vec<EngineInstall>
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
    out.sort_by_key(|entry| std::cmp::Reverse(version_tuple(&entry.version)));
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
    if cfg!(windows) {
        "blender.exe"
    } else {
        "blender"
    }
}

fn ffmpeg_exe_name() -> &'static str {
    if cfg!(windows) {
        "ffmpeg.exe"
    } else {
        "ffmpeg"
    }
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
        (
            HKEY_LOCAL_MACHINE,
            r"SOFTWARE\Microsoft\Windows\CurrentVersion\Uninstall",
        ),
        (
            HKEY_LOCAL_MACHINE,
            r"SOFTWARE\WOW6432Node\Microsoft\Windows\CurrentVersion\Uninstall",
        ),
        (
            HKEY_CURRENT_USER,
            r"SOFTWARE\Microsoft\Windows\CurrentVersion\Uninstall",
        ),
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
    if let Some(existing) = find_matching_existing(&kind_l, desired_version).await? {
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

    // "latest" and a specific series can resolve to the same install directory.
    if !matches!(kind_l.as_str(), "blender" | "ffmpeg") {
        bail!("Unsupported engine '{kind_l}'");
    }
    let lock = engine_lock_for(&kind_l);
    let _guard = lock.lock().await;

    // Double-check after acquiring lock in case an earlier waiter just finished installing it
    if let Some(existing) = find_matching_existing(&kind_l, desired_version).await? {
        return Ok(existing);
    }

    match kind_l.as_str() {
        "blender" => install_portable_blender(desired_version).await,
        "ffmpeg" => install_portable_ffmpeg().await,
        other => {
            bail!("Auto-provisioning is only supported for 'blender' and 'ffmpeg', not '{other}'")
        }
    }
}

async fn find_matching_existing(
    kind: &str,
    version: Option<&str>,
) -> Result<Option<EngineInstall>> {
    let kind = kind.to_owned();
    let version = version.map(str::to_owned);
    Ok(tokio::task::spawn_blocking(move || {
        find_best_engine(&kind, version.as_deref()).filter(|engine| {
            kind != "blender"
                || version.as_deref().is_none_or(|v| {
                    version_tuple(&engine.version) >= version_tuple(v)
                        || major_minor(&engine.version) == major_minor(v)
                })
        })
    })
    .await?)
}

/// Download and verify official portable Windows Blender `.zip` from download.blender.org.
pub async fn install_portable_blender(desired_version: Option<&str>) -> Result<EngineInstall> {
    if !cfg!(windows) {
        bail!("Automatic portable Blender provisioning currently targets Windows x64; please install Blender via your OS package manager.");
    }

    let client = reqwest::Client::builder()
        .user_agent(concat!("holy-render/", env!("CARGO_PKG_VERSION")))
        .connect_timeout(Duration::from_secs(15))
        .read_timeout(Duration::from_secs(60))
        .build()?;

    let target_series = match desired_version {
        Some(v) if !v.trim().is_empty() => major_minor(v),
        _ => resolve_latest_blender_series(&client)
            .await
            .unwrap_or_else(|_| "4.3".to_string()),
    };

    if !target_series
        .split_once('.')
        .is_some_and(|(a, b)| a.parse::<u32>().is_ok() && b.parse::<u32>().is_ok())
    {
        bail!("Expected a numeric Blender version, such as 4.3");
    }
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
    matches.sort_by_key(|entry| std::cmp::Reverse(version_tuple(&entry.1)));
    let (zip_name, full_version) = matches.remove(0);

    // Fetch official .sha256 file if published alongside the release
    let sha_url = format!("{release_index_url}blender-{full_version}.sha256");
    let expected_sha256 = fetch_expected_sha256(&client, &sha_url, &zip_name).await;

    let download_url = format!("{release_index_url}{zip_name}");
    let dest_root = engines_dir().join(format!("blender-{full_version}"));
    let zip_tmp = engines_dir().join(format!("{zip_name}.{}.download", uuid::Uuid::new_v4()));
    fs::create_dir_all(engines_dir())?;

    info!("Downloading Blender {full_version} from {download_url} ...");
    download_and_verify(&client, &download_url, &zip_tmp, expected_sha256.as_deref()).await?;

    info!(
        "Extracting Blender {full_version} into {} ...",
        dest_root.display()
    );
    let zip_c = tempfile::TempPath::try_from_path(zip_tmp)?;
    let dest_c = dest_root.clone();
    tokio::task::spawn_blocking(move || {
        extract_validated(&zip_c, &dest_c, None::<fn(&Path) -> bool>, &["blender.exe"])
    })
    .await??;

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
    series.sort_by_key(|v| std::cmp::Reverse(version_tuple(v)));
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
        .user_agent(concat!("holy-render/", env!("CARGO_PKG_VERSION")))
        .connect_timeout(Duration::from_secs(15))
        .read_timeout(Duration::from_secs(60))
        .build()?;

    let download_url = "https://www.gyan.dev/ffmpeg/builds/ffmpeg-release-essentials.zip";
    let sha_url = "https://www.gyan.dev/ffmpeg/builds/ffmpeg-release-essentials.zip.sha256";
    let expected_sha256 = client
        .get(sha_url)
        .send()
        .await
        .ok()
        .filter(|r| r.status().is_success());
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
    let zip_tmp = engines_dir().join(format!("ffmpeg-{}.zip.download", uuid::Uuid::new_v4()));
    fs::create_dir_all(engines_dir())?;

    info!("Downloading portable FFmpeg from {download_url} ...");
    download_and_verify(&client, download_url, &zip_tmp, sha_hex.as_deref()).await?;

    // Only extract FFmpeg executables (ffmpeg.exe / ffprobe.exe / ffplay.exe) — skip hundreds of doc/preset files!
    let zip_c = tempfile::TempPath::try_from_path(zip_tmp)?;
    let dest_c = dest_root.clone();
    tokio::task::spawn_blocking(move || {
        extract_validated(
            &zip_c,
            &dest_c,
            Some(|rel: &Path| {
                rel.extension()
                    .and_then(|e| e.to_str())
                    .map(|e| e.eq_ignore_ascii_case("exe") || e.eq_ignore_ascii_case("dll"))
                    .unwrap_or(false)
            }),
            &["ffmpeg.exe", "ffprobe.exe"],
        )
    })
    .await??;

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

/// High-speed parallel HTTP Range downloader (8 concurrent streams when supported)
/// with live stderr progress and fail-closed SHA-256 verification.
pub async fn download_and_verify(
    client: &reqwest::Client,
    url: &str,
    dest: &Path,
    expected_sha256: Option<&str>,
) -> Result<()> {
    let allow_unverified = std::env::var("HOLY_RENDER_ALLOW_UNVERIFIED_DOWNLOAD")
        .map(|v| v == "1" || v.eq_ignore_ascii_case("true"))
        .unwrap_or(false);

    let expected = match expected_sha256 {
        Some(sha) if sha.len() == 64 && sha.bytes().all(|b| b.is_ascii_hexdigit()) => {
            Some(sha.to_string())
        }
        _ if allow_unverified => None,
        _ => bail!(
            "Refusing to install unverified archive from {url}: official SHA-256 checksum was unavailable (fail-closed). \
             Set HOLY_RENDER_ALLOW_UNVERIFIED_DOWNLOAD=1 only if you explicitly wish to bypass checksum verification."
        ),
    };

    let parent = dest
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    fs::create_dir_all(parent)?;
    let tmp = tempfile::Builder::new()
        .prefix("engine.part-")
        .tempfile_in(parent)?
        .into_temp_path();
    let range_info = probe_range_support(client, url).await;
    let t0 = Instant::now();

    let actual_sha = if let Some(total_len) = range_info.filter(|&len| len >= 4 * 1024 * 1024) {
        download_parallel_ranges(client, url, &tmp, total_len, 8, t0).await?;
        let path = tmp.to_path_buf();
        tokio::task::spawn_blocking(move || sha256_file_buffered(&path)).await??
    } else {
        download_single_stream(client, url, &tmp, t0).await?
    };
    if let Some(expected_hex) = expected {
        if !actual_sha.eq_ignore_ascii_case(&expected_hex) {
            bail!(
                "SHA256 verification failed for {url}: expected {expected_hex}, got {actual_sha}"
            );
        }
    }
    tmp.persist(dest)?;
    Ok(())
}

async fn probe_range_support(client: &reqwest::Client, url: &str) -> Option<u64> {
    let resp = client.head(url).send().await.ok()?;
    if !resp.status().is_success() {
        return None;
    }
    let accepts_bytes = resp
        .headers()
        .get(reqwest::header::ACCEPT_RANGES)
        .and_then(|v| v.to_str().ok())
        .map(|v| v.eq_ignore_ascii_case("bytes"))
        .unwrap_or(false);
    if !accepts_bytes {
        return None;
    }
    resp.headers()
        .get(reqwest::header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<u64>().ok())
}

async fn download_parallel_ranges(
    client: &reqwest::Client,
    url: &str,
    dest: &Path,
    total_len: u64,
    concurrency: u64,
    t0: Instant,
) -> Result<()> {
    // Open ONE pre-allocated file handle shared across all range workers via positional I/O
    // (seek_write on Windows / write_at on Unix) — eliminates ~700 repeated open/close syscalls!
    let shared_file = {
        let f = OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .read(true)
            .open(dest)?;
        f.set_len(total_len)?;
        Arc::new(f)
    };

    let workers = concurrency.clamp(1, 8);
    let chunk_size = total_len.div_ceil(workers);
    let downloaded = Arc::new(AtomicU64::new(0));
    let last_report = Arc::new(StdMutex::new(Instant::now()));

    let mut handles = tokio::task::JoinSet::new();
    for i in 0..workers {
        let start = i * chunk_size;
        if start >= total_len {
            break;
        }
        let end = ((i + 1) * chunk_size - 1).min(total_len - 1);
        let expected_range_len = end - start + 1;
        let client_c = client.clone();
        let url_c = url.to_string();
        let file_c = Arc::clone(&shared_file);
        let dl_c = Arc::clone(&downloaded);
        let rep_c = Arc::clone(&last_report);

        handles.spawn(async move {
            let resp = client_c
                .get(&url_c)
                .header(reqwest::header::RANGE, format!("bytes={start}-{end}"))
                .send()
                .await
                .with_context(|| format!("Range request failed ({start}-{end})"))?
                .error_for_status()?;

            if resp.status() != reqwest::StatusCode::PARTIAL_CONTENT {
                bail!(
                    "Server did not honor HTTP Range request (status {})",
                    resp.status()
                );
            }

            if let Some(range) = resp.headers().get(reqwest::header::CONTENT_RANGE) {
                if range.to_str()? != format!("bytes {start}-{end}/{total_len}") {
                    bail!("Unexpected Content-Range for {start}-{end}");
                }
            }
            let mut stream = resp.bytes_stream();
            let mut offset = start;
            let mut range_received = 0u64;
            let mut write_buf: Vec<u8> = Vec::with_capacity(512 * 1024);

            while let Some(chunk_res) = stream.next().await {
                let chunk = chunk_res?;
                range_received = range_received.saturating_add(chunk.len() as u64);
                if range_received > expected_range_len {
                    bail!(
                        "Server sent more bytes than requested for range {start}-{end} ({range_received} > {expected_range_len})"
                    );
                }
                write_buf.extend_from_slice(&chunk);
                let cur =
                    dl_c.fetch_add(chunk.len() as u64, Ordering::Relaxed) + chunk.len() as u64;
                maybe_print_dl_progress(&rep_c, cur, total_len, t0);

                if write_buf.len() >= 512 * 1024 {
                    let data = std::mem::take(&mut write_buf);
                    let write_off = offset;
                    offset += data.len() as u64;
                    let f = Arc::clone(&file_c);
                    tokio::task::spawn_blocking(move || write_all_at(&f, write_off, &data))
                        .await??;
                }
            }
            if range_received != expected_range_len {
                bail!(
                    "Truncated HTTP Range response for {start}-{end}: got {range_received}, expected {expected_range_len}"
                );
            }
            if !write_buf.is_empty() {
                let data = write_buf;
                let write_off = offset;
                let f = Arc::clone(&file_c);
                tokio::task::spawn_blocking(move || write_all_at(&f, write_off, &data)).await??;
            }
            Ok::<(), anyhow::Error>(())
        });
    }

    while let Some(result) = handles.join_next().await {
        result??;
    }
    drop(shared_file);
    eprintln!(
        "[holy-render] Download complete: {:.1} MB in {:.1}s ({:.1} MB/s)",
        total_len as f64 / (1024.0 * 1024.0),
        t0.elapsed().as_secs_f64().max(0.01),
        (total_len as f64 / (1024.0 * 1024.0)) / t0.elapsed().as_secs_f64().max(0.01)
    );
    Ok(())
}

#[cfg(windows)]
fn write_all_at(file: &File, mut offset: u64, mut data: &[u8]) -> Result<()> {
    use std::os::windows::fs::FileExt;
    while !data.is_empty() {
        let n = file.seek_write(data, offset)?;
        if n == 0 {
            bail!("Zero-byte seek_write at offset {offset}");
        }
        data = &data[n..];
        offset += n as u64;
    }
    Ok(())
}

#[cfg(unix)]
fn write_all_at(file: &File, mut offset: u64, mut data: &[u8]) -> Result<()> {
    use std::os::unix::fs::FileExt;
    while !data.is_empty() {
        let n = file.write_at(data, offset)?;
        if n == 0 {
            bail!("Zero-byte write_at at offset {offset}");
        }
        data = &data[n..];
        offset += n as u64;
    }
    Ok(())
}

async fn download_single_stream(
    client: &reqwest::Client,
    url: &str,
    dest: &Path,
    t0: Instant,
) -> Result<String> {
    let resp = client
        .get(url)
        .send()
        .await
        .with_context(|| format!("Download request failed: {url}"))?
        .error_for_status()
        .with_context(|| format!("HTTP error downloading {url}"))?;

    let total_len = resp.content_length().unwrap_or(0);
    let mut stream = resp.bytes_stream();
    let (tx, mut rx) = tokio::sync::mpsc::channel::<bytes::Bytes>(16);
    let dest_c = dest.to_path_buf();

    let writer_task = tokio::task::spawn_blocking(move || -> Result<String> {
        let file = File::create(&dest_c)?;
        let mut writer = BufWriter::with_capacity(512 * 1024, file);
        let mut hasher = Sha256::new();
        while let Some(chunk) = rx.blocking_recv() {
            writer.write_all(&chunk)?;
            hasher.update(&chunk);
        }
        writer.flush()?;
        Ok(hex::encode(hasher.finalize()))
    });

    let mut cur = 0u64;
    let last_report = Arc::new(StdMutex::new(Instant::now()));
    while let Some(chunk_res) = stream.next().await {
        let chunk = chunk_res?;
        cur += chunk.len() as u64;
        if total_len > 0 {
            maybe_print_dl_progress(&last_report, cur, total_len, t0);
        }
        tx.send(chunk)
            .await
            .map_err(|_| anyhow::anyhow!("Download writer stopped early"))?;
    }
    drop(tx);
    writer_task.await?
}

fn maybe_print_dl_progress(last: &StdMutex<Instant>, cur: u64, total: u64, t0: Instant) {
    if let Ok(mut guard) = last.try_lock() {
        if guard.elapsed() >= Duration::from_secs(2) {
            *guard = Instant::now();
            let pct = (cur as f64 / total.max(1) as f64) * 100.0;
            let mb_cur = cur as f64 / (1024.0 * 1024.0);
            let mb_tot = total as f64 / (1024.0 * 1024.0);
            let speed = mb_cur / t0.elapsed().as_secs_f64().max(0.01);
            eprintln!(
                "[holy-render] Downloading: {pct:.0}% ({mb_cur:.1}/{mb_tot:.1} MB @ {speed:.1} MB/s)"
            );
        }
    }
}

fn sha256_file_buffered(path: &Path) -> Result<String> {
    let f = File::open(path)?;
    let mut reader = BufReader::with_capacity(1024 * 1024, f);
    let mut hasher = Sha256::new();
    let mut buf = vec![0u8; 256 * 1024];
    loop {
        let n = reader.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Ok(hex::encode(hasher.finalize()))
}

/// Atomic high-speed multi-threaded buffered ZIP extractor.
/// Extracts into a sibling `.tmp-<uuid>` directory first, restores Unix `+x` permissions when present,
/// and atomically renames into `dest_dir` ONLY after all worker threads succeed — eliminating half-extracted broken installs!
pub fn extract_zip_archive(zip_path: &Path, dest_dir: &Path) -> Result<()> {
    extract_zip_archive_filtered(zip_path, dest_dir, None::<fn(&Path) -> bool>)
}

pub fn extract_zip_archive_filtered<F>(
    zip_path: &Path,
    dest_dir: &Path,
    filter: Option<F>,
) -> Result<()>
where
    F: Fn(&Path) -> bool + Sync,
{
    extract_validated(zip_path, dest_dir, filter, &[])
}

fn extract_validated<F>(
    zip_path: &Path,
    dest_dir: &Path,
    filter: Option<F>,
    required: &[&str],
) -> Result<()>
where
    F: Fn(&Path) -> bool + Sync,
{
    let parent = dest_dir
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    fs::create_dir_all(parent)?;

    let leaf = dest_dir
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("extracted");
    let stage_dir = parent.join(format!("{leaf}.tmp-{}", uuid::Uuid::new_v4()));
    fs::create_dir_all(&stage_dir)?;

    let extract_res = extract_into_dir_parallel(zip_path, &stage_dir, filter).and_then(|()| {
        if required.is_empty() {
            return Ok(());
        }
        let has_tools = walkdir::WalkDir::new(&stage_dir)
            .max_depth(3)
            .into_iter()
            .flatten()
            .filter(|entry| entry.file_type().is_dir())
            .any(|entry| {
                required.iter().all(|exe| {
                    entry
                        .path()
                        .join(exe)
                        .metadata()
                        .is_ok_and(|meta| meta.is_file() && meta.len() != 0)
                })
            });
        if !has_tools {
            bail!(
                "Engine archive is missing required executables: {}",
                required.join(", ")
            );
        }
        Ok(())
    });
    if let Err(e) = extract_res {
        let _ = fs::remove_dir_all(&stage_dir);
        return Err(e);
    }

    // Stage completely, then swap directories with rollback on rename failure.
    if dest_dir.exists() {
        // Move old target aside before swap so we don't leave partial state
        let old_dir = parent.join(format!("{leaf}.old-{}", uuid::Uuid::new_v4()));
        if let Err(e) = fs::rename(dest_dir, &old_dir) {
            let _ = fs::remove_dir_all(&stage_dir);
            return Err(e.into());
        }
        if let Err(e) = fs::rename(&stage_dir, dest_dir) {
            let _ = fs::rename(&old_dir, dest_dir);
            let _ = fs::remove_dir_all(&stage_dir);
            return Err(e.into());
        }
        let _ = fs::remove_dir_all(&old_dir);
    } else if let Err(e) = fs::rename(&stage_dir, dest_dir) {
        let _ = fs::remove_dir_all(&stage_dir);
        return Err(e.into());
    }
    Ok(())
}

fn extract_into_dir_parallel<F>(zip_path: &Path, target_dir: &Path, filter: Option<F>) -> Result<()>
where
    F: Fn(&Path) -> bool + Sync,
{
    let t0 = Instant::now();

    // Pass 1: Scan index once, pre-create all unique directories, collect file indices to extract
    let mut dirs: HashSet<PathBuf> = HashSet::new();
    let mut file_indices: Vec<usize> = Vec::new();
    {
        let file = File::open(zip_path)?;
        let mut archive = zip::ZipArchive::new(BufReader::with_capacity(256 * 1024, file))?;
        for i in 0..archive.len() {
            let entry = archive.by_index_raw(i)?;
            let enclosed = entry.enclosed_name().context("Unsafe archive entry path")?;
            if entry.is_symlink() {
                bail!("Symbolic links are not supported in portable engine archives");
            }
            if entry.is_dir() {
                if filter.is_none() {
                    dirs.insert(target_dir.join(enclosed));
                }
            } else {
                if let Some(ref pred) = filter {
                    if !pred(&enclosed) {
                        continue;
                    }
                }
                let out_path = target_dir.join(&enclosed);
                if let Some(parent) = out_path.parent() {
                    dirs.insert(parent.to_path_buf());
                }
                file_indices.push(i);
            }
        }
    }

    for dir in dirs {
        fs::create_dir_all(dir)?;
    }

    let total_files = file_indices.len();
    if total_files == 0 {
        bail!("Archive contained no matching files");
    }

    let num_threads = std::thread::available_parallelism()
        .map(|n| n.get().clamp(1, 8))
        .unwrap_or(4)
        .min(total_files);

    let next_pos = AtomicUsize::new(0);
    let done_count = AtomicUsize::new(0);
    let first_err: StdMutex<Option<anyhow::Error>> = StdMutex::new(None);
    let last_report = StdMutex::new(Instant::now());

    std::thread::scope(|scope| {
        for _ in 0..num_threads {
            let indices_ref = &file_indices;
            let next_ref = &next_pos;
            let done_ref = &done_count;
            let err_ref = &first_err;
            let rep_ref = &last_report;
            scope.spawn(move || {
                let res: Result<()> = (|| {
                    let f = File::open(zip_path)?;
                    let mut archive =
                        zip::ZipArchive::new(BufReader::with_capacity(256 * 1024, f))?;
                    let mut copy_buf = vec![0u8; 256 * 1024];

                    loop {
                        if err_ref.lock().unwrap().is_some() {
                            break;
                        }
                        let pos = next_ref.fetch_add(1, Ordering::Relaxed);
                        if pos >= indices_ref.len() {
                            break;
                        }
                        let idx = indices_ref[pos];
                        let mut entry = archive.by_index(idx)?;
                        let enclosed = entry.enclosed_name().context("Unsafe archive entry path")?;
                        #[cfg(unix)]
                        let unix_mode = entry.unix_mode();

                        let out_path = target_dir.join(enclosed);
                        let out_file = File::create_new(&out_path)?;
                        let mut writer = BufWriter::with_capacity(256 * 1024, out_file);
                        loop {
                            let n = entry.read(&mut copy_buf)?;
                            if n == 0 {
                                break;
                            }
                            writer.write_all(&copy_buf[..n])?;
                        }
                        writer.flush()?;
                        drop(writer);

                        #[cfg(unix)]
                        if let Some(mode) = unix_mode {
                            use std::os::unix::fs::PermissionsExt;
                            fs::set_permissions(&out_path, fs::Permissions::from_mode(mode & 0o755))?;
                        }

                        let d = done_ref.fetch_add(1, Ordering::Relaxed) + 1;
                        if total_files >= 500 && d.is_multiple_of(250) {
                            if let Ok(mut g) = rep_ref.try_lock() {
                                if g.elapsed() >= Duration::from_secs(2) {
                                    *g = Instant::now();
                                    eprintln!(
                                        "[holy-render] Extracting: {d}/{total_files} files ({:.0}%)",
                                        (d as f64 / total_files as f64) * 100.0
                                    );
                                }
                            }
                        }
                    }
                    Ok(())
                })();
                if let Err(e) = res {
                    let mut g = err_ref.lock().unwrap();
                    if g.is_none() {
                        *g = Some(e);
                    }
                }
            });
        }
    });

    if let Some(err) = first_err.into_inner().unwrap() {
        return Err(err);
    }
    if total_files >= 50 {
        eprintln!(
            "[holy-render] Extracted {total_files} files in {:.1}s ({num_threads} threads)",
            t0.elapsed().as_secs_f64()
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn missing_engine_component_keeps_the_existing_installation() {
        let temp = tempfile::tempdir().unwrap();
        let archive = temp.path().join("partial.zip");
        let dest = temp.path().join("installed");
        fs::create_dir(&dest).unwrap();
        fs::write(dest.join("ffmpeg.exe"), b"previous").unwrap();
        let mut zip = zip::ZipWriter::new(File::create(&archive).unwrap());
        zip.start_file("bin/ffmpeg.exe", zip::write::SimpleFileOptions::default())
            .unwrap();
        zip.write_all(b"new").unwrap();
        zip.finish().unwrap();
        assert!(extract_validated(
            &archive,
            &dest,
            None::<fn(&Path) -> bool>,
            &["ffmpeg.exe", "ffprobe.exe"]
        )
        .is_err());
        assert_eq!(fs::read(dest.join("ffmpeg.exe")).unwrap(), b"previous");
        assert_eq!(fs::read_dir(temp.path()).unwrap().count(), 2);
    }
}
