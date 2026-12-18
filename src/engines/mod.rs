pub mod blender;
pub mod custom;
pub mod ffmpeg;
pub mod provision;

use std::path::{Path, PathBuf};

use anyhow::{bail, Result};
use serde::{Deserialize, Serialize};
use tokio::sync::oneshot;

use crate::protocol::{EngineInstall, EngineKind, TaskPayload};

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub enum SplitMode {
    Auto,
    Frames,
    Tiles,
    Samples,
}

impl SplitMode {
    pub fn parse(s: &str) -> Result<Self> {
        match s.trim().to_lowercase().as_str() {
            "auto" => Ok(Self::Auto),
            "frames" | "frame" => Ok(Self::Frames),
            "tiles" | "tile" | "border" => Ok(Self::Tiles),
            "samples" | "sample" => Ok(Self::Samples),
            other => {
                bail!("Invalid --split mode '{other}'. Expected: auto, frames, tiles, samples")
            }
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub enum LocalMode {
    Auto,
    On,
    Off,
}

impl LocalMode {
    pub fn parse(s: &str) -> Result<Self> {
        match s.trim().to_lowercase().as_str() {
            "auto" => Ok(Self::Auto),
            "on" | "true" | "yes" | "1" => Ok(Self::On),
            "off" | "false" | "no" | "0" => Ok(Self::Off),
            other => bail!("Invalid --local mode '{other}'. Expected: auto, on, off"),
        }
    }
}

#[derive(Debug, Clone)]
pub struct LocalTaskResult {
    pub output_files: Vec<PathBuf>,
    pub device_used: String,
}

/// Auto-detect appropriate render engine from input path extension.
pub fn detect_engine_kind(input_path: &Path, explicit: Option<&str>) -> Result<EngineKind> {
    if let Some(e) = explicit {
        let lower = e.trim().to_lowercase();
        if lower != "auto" && !lower.is_empty() {
            return match lower.as_str() {
                "blender" | "blend" => Ok(EngineKind::Blender),
                "ffmpeg" | "video" => Ok(EngineKind::Ffmpeg),
                "custom" | "cli" | "after-effects" | "cinema4d" | "maya" | "houdini"
                | "hyperframes" => Ok(EngineKind::Custom),
                other => {
                    bail!("Unknown engine '{other}'. Supported: auto, blender, ffmpeg, custom")
                }
            };
        }
    }

    let ext = input_path
        .extension()
        .and_then(|s| s.to_str())
        .unwrap_or("")
        .to_lowercase();

    match ext.as_str() {
        "blend" => Ok(EngineKind::Blender),
        "mp4" | "mov" | "mkv" | "avi" | "webm" | "m4v" | "ts" | "mxf" => Ok(EngineKind::Ffmpeg),
        _ => Ok(EngineKind::Custom),
    }
}

/// Parse flexible frame specifications:
/// - "42" -> [42]
/// - "1-5" -> [1, 2, 3, 4, 5]
/// - "1-10:2" -> [1, 3, 5, 7, 9]
/// - "1-3,10,20-22" -> [1, 2, 3, 10, 20, 21, 22]
pub fn parse_frame_spec(spec: &str) -> Result<Vec<i32>> {
    let trimmed = spec.trim();
    if trimmed.is_empty() {
        bail!("Frame specification cannot be empty");
    }

    const MAX_FRAMES: usize = 1_000_000;
    let mut frames = Vec::new();
    for part in trimmed.split(',') {
        let part = part.trim();
        if part.is_empty() {
            continue;
        }
        let (range_part, step) = if let Some((r, s)) = part.split_once(':') {
            let st: i32 = s
                .trim()
                .parse()
                .map_err(|_| anyhow::anyhow!("Invalid frame step in '{part}'"))?;
            if st <= 0 {
                bail!("Frame step must be positive in '{part}'");
            }
            (r.trim(), st)
        } else {
            (part, 1)
        };

        // Ignore a leading minus sign without slicing through a UTF-8 character.
        if let Some((dash_pos, _)) = range_part.char_indices().skip(1).find(|(_, ch)| *ch == '-') {
            let start: i32 = range_part[..dash_pos]
                .trim()
                .parse()
                .map_err(|_| anyhow::anyhow!("Invalid range start in '{part}'"))?;
            let end: i32 = range_part[dash_pos + 1..]
                .trim()
                .parse()
                .map_err(|_| anyhow::anyhow!("Invalid range end in '{part}'"))?;
            if end < start {
                bail!("Frame range end ({end}) < start ({start}) in '{part}'");
            }
            let count = (i64::from(end) - i64::from(start)) / i64::from(step) + 1;
            if count > (MAX_FRAMES - frames.len()) as i64 {
                bail!("Frame specification exceeds {MAX_FRAMES} frames");
            }
            frames.extend((start..=end).step_by(step as usize));
        } else {
            let f: i32 = range_part
                .parse()
                .map_err(|_| anyhow::anyhow!("Invalid frame number '{part}'"))?;
            if frames.len() == MAX_FRAMES {
                bail!("Frame specification exceeds {MAX_FRAMES} frames");
            }
            frames.push(f);
        }
    }

    if frames.is_empty() {
        bail!("Frame spec '{spec}' produced no frames");
    }
    let mut seen = std::collections::HashSet::new();
    frames.retain(|frame| seen.insert(*frame));
    Ok(frames)
}

/// Shared execution entrypoint used by both remote Host daemon and local Client worker.
pub async fn execute_task_locally<F>(
    payload: &TaskPayload,
    workspace_dir: &Path,
    output_dir: &Path,
    engine_install: Option<&EngineInstall>,
    cancel_rx: oneshot::Receiver<()>,
    on_progress: F,
) -> Result<LocalTaskResult>
where
    F: Fn(f32, String) + Send + Sync + 'static,
{
    std::fs::create_dir_all(output_dir)?;
    match payload {
        TaskPayload::BlenderFrame { .. }
        | TaskPayload::BlenderTile { .. }
        | TaskPayload::BlenderSampleChunk { .. } => {
            let exe = engine_install
                .map(|e| PathBuf::from(&e.executable))
                .or_else(|| provision::find_best_engine("blender", None).map(|e| PathBuf::from(e.executable)))
                .ok_or_else(|| {
                    anyhow::anyhow!(
                        "Blender executable not found on this node. Run `holy-render engines install blender` or enable --auto-provision."
                    )
                })?;
            blender::execute_blender_task(
                &exe,
                payload,
                workspace_dir,
                output_dir,
                cancel_rx,
                on_progress,
            )
            .await
        }
        TaskPayload::FfmpegSegment { .. } => {
            let exe = engine_install
                .map(|e| PathBuf::from(&e.executable))
                .or_else(|| provision::find_best_engine("ffmpeg", None).map(|e| PathBuf::from(e.executable)))
                .ok_or_else(|| {
                    anyhow::anyhow!(
                        "FFmpeg executable not found on this node. Run `holy-render engines install ffmpeg` or enable --auto-provision."
                    )
                })?;
            ffmpeg::execute_ffmpeg_segment(
                &exe,
                payload,
                workspace_dir,
                output_dir,
                cancel_rx,
                on_progress,
            )
            .await
        }
        TaskPayload::CustomCommand { .. } => {
            custom::execute_custom_task(payload, workspace_dir, output_dir, cancel_rx, on_progress)
                .await
        }
    }
}
