use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::OnceLock;

use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::Command;
use tokio::sync::{oneshot, watch};

use crate::cas::{sanitize_filename, sanitize_relative_path};
use crate::engines::provision::find_ffprobe_for;
use crate::engines::LocalTaskResult;
use crate::hardware::NodeHardware;
use crate::protocol::TaskPayload;

static CACHED_HAS_NVIDIA: OnceLock<bool> = OnceLock::new();

fn cached_has_nvidia_gpu() -> bool {
    *CACHED_HAS_NVIDIA.get_or_init(|| NodeHardware::probe().has_nvidia_gpu())
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VideoProbe {
    pub duration_secs: f64,
    pub width: u32,
    pub height: u32,
    pub fps: f64,
    pub has_audio: bool,
    pub video_codec: String,
}

pub async fn probe_video(ffmpeg_exe: &Path, input_path: &Path) -> Result<VideoProbe> {
    let ffprobe = find_ffprobe_for(ffmpeg_exe)
        .context("ffprobe executable not found next to ffmpeg or on PATH")?;

    let output = Command::new(&ffprobe)
        .args([
            "-v",
            "quiet",
            "-print_format",
            "json",
            "-show_format",
            "-show_streams",
        ])
        .arg(input_path)
        .kill_on_drop(true)
        .output()
        .await
        .with_context(|| format!("Failed to invoke ffprobe at {}", ffprobe.display()))?;

    if !output.status.success() {
        bail!(
            "ffprobe failed for {}: {}",
            input_path.display(),
            String::from_utf8_lossy(&output.stderr)
        );
    }

    let val: serde_json::Value = serde_json::from_slice(&output.stdout)?;
    let mut duration_secs = val
        .pointer("/format/duration")
        .and_then(|v| v.as_str())
        .and_then(|s| s.parse::<f64>().ok())
        .unwrap_or(0.0);

    let streams = val
        .get("streams")
        .and_then(|v| v.as_array())
        .cloned()
        .unwrap_or_default();

    let mut width = 0u32;
    let mut height = 0u32;
    let mut fps = 30.0f64;
    let mut has_audio = false;
    let mut video_codec = "unknown".to_string();

    for st in streams {
        let kind = st.get("codec_type").and_then(|v| v.as_str()).unwrap_or("");
        if kind == "video" && width == 0 {
            // Container duration can include a longer audio tail with no video frames.
            if let Some(duration) = st
                .get("duration")
                .and_then(|v| v.as_str())
                .and_then(|s| s.parse::<f64>().ok())
                .filter(|v| v.is_finite() && *v > 0.0)
            {
                duration_secs = duration;
            }
            width = st.get("width").and_then(|v| v.as_u64()).unwrap_or(0) as u32;
            height = st.get("height").and_then(|v| v.as_u64()).unwrap_or(0) as u32;
            video_codec = st
                .get("codec_name")
                .and_then(|v| v.as_str())
                .unwrap_or("unknown")
                .to_string();
            if let Some(rate) = st.get("r_frame_rate").and_then(|v| v.as_str()) {
                if let Some((num, den)) = rate.split_once('/') {
                    if let (Ok(n), Ok(d)) = (num.parse::<f64>(), den.parse::<f64>()) {
                        if d > 0.0 {
                            fps = n / d;
                        }
                    }
                }
            }
        } else if kind == "audio" {
            has_audio = true;
        }
    }

    Ok(VideoProbe {
        duration_secs,
        width,
        height,
        fps,
        has_audio,
        video_codec,
    })
}

pub fn plan_video_segments(duration_secs: f64, desired_segments: u32) -> Vec<(u32, f64, f64)> {
    if !duration_secs.is_finite() || duration_secs <= 0.0 {
        return vec![(0, 0.0, 0.0)];
    }
    let min_seg = 4.0f64;
    let max_by_len = ((duration_secs / min_seg).floor() as u32).max(1);
    let n = desired_segments.clamp(1, max_by_len);
    let seg_len = duration_secs / n as f64;
    (0..n)
        .map(|i| {
            let start = i as f64 * seg_len;
            let dur = if i + 1 == n {
                (duration_secs - start).max(0.1)
            } else {
                seg_len
            };
            (i, start, dur)
        })
        .collect()
}

pub async fn execute_ffmpeg_segment<F>(
    ffmpeg_exe: &Path,
    payload: &TaskPayload,
    workspace_dir: &Path,
    output_dir: &Path,
    cancel_rx: oneshot::Receiver<()>,
    on_progress: F,
) -> Result<LocalTaskResult>
where
    F: Fn(f32, String) + Send + Sync + 'static,
{
    let TaskPayload::FfmpegSegment {
        input_rel_path,
        start_secs,
        duration_secs,
        output_filename,
        video_codec,
        crf,
        extra_args,
        prefer_gpu,
        ..
    } = payload
    else {
        bail!("Non-FFmpeg payload passed to execute_ffmpeg_segment");
    };

    let safe_in = sanitize_relative_path(input_rel_path)?;
    let safe_out = sanitize_filename(output_filename)?;
    let input_full = workspace_dir.join(safe_in);
    let output_full = output_dir.join(safe_out);

    let chosen_codec = if *prefer_gpu && cached_has_nvidia_gpu() && video_codec == "auto" {
        "h264_nvenc".to_string()
    } else if video_codec == "auto" {
        "libx264".to_string()
    } else {
        video_codec.clone()
    };

    // Bridge oneshot cancel_rx into a cloneable watch channel so cancellation STILL works
    // even if NVENC fails and falls back to libx264!
    let (cancel_watch_tx, cancel_watch_rx) = watch::channel(false);
    tokio::spawn(async move {
        let _ = cancel_rx.await;
        let _ = cancel_watch_tx.send(true);
    });

    let (res, actual_codec) = if chosen_codec.ends_with("_nvenc") {
        let first = run_ffmpeg_once(
            ffmpeg_exe,
            &input_full,
            &output_full,
            *start_secs,
            *duration_secs,
            &chosen_codec,
            *crf,
            extra_args,
            cancel_watch_rx.clone(),
        )
        .await;
        match first {
            Ok(()) => (Ok(()), chosen_codec),
            Err(e) if *cancel_watch_rx.borrow() || video_codec != "auto" => (Err(e), chosen_codec),
            Err(_) => (
                run_ffmpeg_once(
                    ffmpeg_exe,
                    &input_full,
                    &output_full,
                    *start_secs,
                    *duration_secs,
                    "libx264",
                    *crf,
                    extra_args,
                    cancel_watch_rx.clone(),
                )
                .await,
                "libx264".to_string(),
            ),
        }
    } else {
        (
            run_ffmpeg_once(
                ffmpeg_exe,
                &input_full,
                &output_full,
                *start_secs,
                *duration_secs,
                &chosen_codec,
                *crf,
                extra_args,
                cancel_watch_rx,
            )
            .await,
            chosen_codec,
        )
    };

    res?;
    if !output_full.is_file() {
        bail!(
            "FFmpeg produced no output file at {}",
            output_full.display()
        );
    }
    on_progress(100.0, format!("Encoded ({actual_codec})"));

    Ok(LocalTaskResult {
        output_files: vec![output_full],
        device_used: actual_codec,
    })
}

#[allow(clippy::too_many_arguments)]
async fn run_ffmpeg_once(
    ffmpeg_exe: &Path,
    input: &Path,
    output: &Path,
    start_secs: f64,
    duration_secs: f64,
    codec: &str,
    crf: u8,
    extra_args: &[String],
    mut cancel_rx: watch::Receiver<bool>,
) -> Result<()> {
    if *cancel_rx.borrow() {
        bail!("FFmpeg cancelled");
    }
    let mut cmd = Command::new(ffmpeg_exe);
    cmd.arg("-y")
        .arg("-hide_banner")
        .arg("-loglevel")
        .arg("error")
        .args(["-fflags", "+genpts"]);

    if start_secs > 0.0 {
        cmd.arg("-ss").arg(format!("{start_secs:.6}"));
    }
    cmd.arg("-i").arg(input);
    if duration_secs > 0.0 {
        cmd.arg("-t").arg(format!("{duration_secs:.6}"));
    }

    // Video only in segment; audio is muxed cleanly during final concat for zero audio click seams.
    // Preserve encoder delay. Shifting every segment by its B-frame delay introduces gaps.
    cmd.args(["-map", "0:v:0", "-an", "-c:v", codec]);
    if codec.ends_with("_nvenc") {
        cmd.args(["-preset", "p5", "-rc", "vbr", "-cq", &crf.to_string()]);
    } else if codec.contains("vp9") || codec.contains("vp8") {
        cmd.args(["-b:v", "0", "-crf", &crf.to_string()]);
    } else {
        cmd.args(["-preset", "medium", "-crf", &crf.to_string()]);
    }
    // Only force 8-bit yuv420p for standard H.264; preserve 10-bit/HDR for HEVC/AV1/ProRes!
    if codec == "libx264" || codec == "h264_nvenc" {
        cmd.args(["-pix_fmt", "yuv420p"]);
    }
    cmd.args(extra_args);
    cmd.arg(output)
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .kill_on_drop(true);

    let mut child = cmd
        .spawn()
        .with_context(|| format!("Failed to spawn ffmpeg at {}", ffmpeg_exe.display()))?;
    let stderr = child.stderr.take();

    let err_task = tokio::spawn(async move {
        let mut buf = String::new();
        if let Some(se) = stderr {
            let mut lines = BufReader::new(se).lines();
            while let Ok(Some(l)) = lines.next_line().await {
                buf.push_str(&l);
                buf.push('\n');
            }
        }
        buf
    });

    tokio::select! {
        _ = async {
            while !*cancel_rx.borrow() {
                if cancel_rx.changed().await.is_err() {
                    std::future::pending::<()>().await;
                }
            }
        } => {
            let _ = child.kill().await;
            bail!("FFmpeg cancelled");
        }
        st = child.wait() => {
            let status = st?;
            let err = err_task.await.unwrap_or_default();
            if !status.success() {
                bail!("FFmpeg failed ({codec}, exit {:?}): {}", status.code(), err.trim());
            }
        }
    }
    Ok(())
}

fn concat_path(path: &Path) -> Result<String> {
    let path = path.to_str().context("FFmpeg path is not UTF-8")?;
    if path.contains(['\n', '\r']) {
        bail!("FFmpeg list paths cannot contain line breaks");
    }
    Ok(path.replace('\'', "'\\''"))
}

/// Losslessly concatenate encoded video segments and mux original audio stream if present.
pub async fn concat_segments(
    ffmpeg_exe: &Path,
    segments: &[PathBuf],
    original_audio_source: Option<&Path>,
    output_path: &Path,
) -> Result<()> {
    if segments.is_empty() {
        bail!("No video segments to concatenate");
    }
    let tmp = tempfile::tempdir()?;
    let list_file = tmp.path().join("concat_list.txt");

    let mut body = String::new();
    for seg in segments {
        let canon = crate::config::clean_canonical_path(seg);
        let escaped = concat_path(&canon)?;
        body.push_str(&format!("file '{}'\n", escaped));
    }
    std::fs::write(&list_file, body)?;

    if let Some(parent) = output_path.parent() {
        std::fs::create_dir_all(parent)?;
    }

    let mut cmd = Command::new(ffmpeg_exe);
    cmd.args([
        "-y",
        "-hide_banner",
        "-loglevel",
        "error",
        "-f",
        "concat",
        "-safe",
        "0",
        "-i",
    ])
    .arg(&list_file);

    if let Some(orig) = original_audio_source {
        let is_webm = output_path
            .extension()
            .and_then(|e| e.to_str())
            .map(|e| e.eq_ignore_ascii_case("webm"))
            .unwrap_or(false);
        let audio_codec = if is_webm { "libopus" } else { "aac" };
        cmd.arg("-i").arg(orig).args([
            "-map",
            "0:v:0",
            "-map",
            "1:a?",
            "-c:v",
            "copy",
            "-c:a",
            audio_codec,
        ]);
    } else {
        cmd.args(["-c", "copy"]);
    }

    cmd.arg(output_path).kill_on_drop(true);
    let out = cmd.output().await?;
    if !out.status.success() {
        bail!(
            "FFmpeg concat failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    }
    Ok(())
}

/// Sort rendered frame paths numerically by embedded frame index so `frame_10000.png`
/// comes AFTER `frame_9999.png` (unlike lexicographical sort).
pub fn sort_frame_paths_numerically(paths: &mut [PathBuf]) {
    paths.sort_by(|a, b| {
        let key = |p: &Path| -> (Option<i64>, String) {
            let name = p
                .file_stem()
                .and_then(|s| s.to_str())
                .unwrap_or("")
                .to_string();
            let num = name
                .strip_prefix("frame_")
                .and_then(|v| v.parse::<i64>().ok())
                .or_else(|| {
                    name.rsplit(|c: char| !c.is_ascii_digit())
                        .find(|s| !s.is_empty())
                        .and_then(|s| s.parse::<i64>().ok())
                });
            (num, p.to_string_lossy().to_string())
        };
        key(a).cmp(&key(b))
    });
}

/// Assemble a numbered image sequence (e.g. frame_0001.png, frame_0002.png, ...) into MP4/WebM/MOV.
/// Set an explicit time base for every still so each file contributes exactly one frame.
pub async fn assemble_image_sequence(
    ffmpeg_exe: &Path,
    frame_files: &[PathBuf],
    fps: u32,
    codec: &str,
    crf: u8,
    output_video: &Path,
) -> Result<()> {
    if frame_files.is_empty() {
        bail!("Cannot assemble video from 0 frames");
    }
    let mut ordered = frame_files.to_vec();
    sort_frame_paths_numerically(&mut ordered);

    let tmp = tempfile::tempdir()?;
    let list_file = tmp.path().join("frames.txt");
    if fps == 0 {
        bail!("FPS must be positive");
    }

    let mut body = String::new();
    for f in &ordered {
        let canon = crate::config::clean_canonical_path(f);
        let escaped = concat_path(&canon)?;
        body.push_str(&format!("file '{escaped}'\noption framerate {fps}\n"));
    }
    std::fs::write(&list_file, body)?;

    if let Some(parent) = output_video.parent() {
        std::fs::create_dir_all(parent)?;
    }

    let is_webm = output_video
        .extension()
        .and_then(|e| e.to_str())
        .map(|e| e.eq_ignore_ascii_case("webm"))
        .unwrap_or(false);

    let preferred_codec = if codec == "auto" {
        if is_webm {
            "libvpx-vp9"
        } else if cached_has_nvidia_gpu() {
            "h264_nvenc"
        } else {
            "libx264"
        }
    } else {
        codec
    };

    let run_encode = |chosen: &str| {
        let mut c = Command::new(ffmpeg_exe);
        c.args([
            "-y",
            "-hide_banner",
            "-loglevel",
            "error",
            "-f",
            "concat",
            "-safe",
            "0",
            "-i",
        ])
        .arg(&list_file)
        .args([
            "-vf",
            &format!("setpts=N/({fps}*TB)"),
            "-r",
            &fps.to_string(),
            "-fps_mode",
            "cfr",
            "-c:v",
            chosen,
        ]);
        if chosen.ends_with("_nvenc") {
            c.args(["-preset", "p5", "-rc", "vbr", "-cq", &crf.to_string()]);
        } else if chosen.contains("vp9") {
            c.args(["-b:v", "0", "-crf", &crf.to_string()]);
        } else {
            c.args(["-crf", &crf.to_string()]);
        }
        if chosen == "libx264" || chosen == "h264_nvenc" {
            c.args(["-pix_fmt", "yuv420p", "-movflags", "+faststart"]);
        }
        c.arg(output_video).kill_on_drop(true);
        c
    };

    let out = run_encode(preferred_codec).output().await?;
    if !out.status.success() && codec == "auto" && preferred_codec.ends_with("_nvenc") {
        let fallback = run_encode("libx264").output().await?;
        if !fallback.status.success() {
            bail!(
                "FFmpeg image-sequence assembly failed: {}",
                String::from_utf8_lossy(&fallback.stderr)
            );
        }
        return Ok(());
    }

    if !out.status.success() {
        bail!(
            "FFmpeg image-sequence assembly failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    }
    Ok(())
}
