use std::path::{Path, PathBuf};
use std::process::Stdio;

use anyhow::{bail, Context, Result};
use exr::prelude as exr_p;
use image::RgbaImage;
use regex::Regex;
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::Command;
use tokio::sync::oneshot;

use crate::cas::{sanitize_filename, sanitize_relative_path};
use crate::engines::LocalTaskResult;
use crate::protocol::{SampleChunkSpec, TaskPayload, TileSpec};

pub const HOLY_BLENDER_RUNNER_PY: &str =
    include_str!("../../assets/blender/holy_blender_runner.py");

/// Normalize human format aliases (`jpg`, `tif`, `exr`, `png`) to exact Blender `image_settings.file_format` enum values.
pub fn normalize_blender_format(fmt: &str) -> String {
    match fmt.trim().to_uppercase().as_str() {
        "JPG" | "JPEG" => "JPEG".to_string(),
        "TIF" | "TIFF" => "TIFF".to_string(),
        "EXR" | "OPEN_EXR" => "OPEN_EXR".to_string(),
        "OPEN_EXR_MULTILAYER" => "OPEN_EXR_MULTILAYER".to_string(),
        "PNG" => "PNG".to_string(),
        "BMP" => "BMP".to_string(),
        "WEBP" => "WEBP".to_string(),
        other => other.to_string(),
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BlendProbe {
    pub blender_version: String,
    pub file_version: String,
    pub scene_name: String,
    pub engine: String,
    pub frame_start: i32,
    pub frame_end: i32,
    pub frame_step: i32,
    pub frame_current: i32,
    pub resolution_x: u32,
    pub resolution_y: u32,
    pub resolution_percentage: u32,
    pub effective_width: u32,
    pub effective_height: u32,
    pub samples: u32,
    pub use_denoising: bool,
    pub file_format: String,
    pub fps: u32,
    #[serde(default)]
    pub external_files: Vec<String>,
}

pub fn write_runner_script(dir: &Path) -> Result<PathBuf> {
    std::fs::create_dir_all(dir)?;
    let path = dir.join("holy_blender_runner.py");
    std::fs::write(&path, HOLY_BLENDER_RUNNER_PY)?;
    Ok(path)
}

pub async fn probe_blend(blender_exe: &Path, blend_path: &Path) -> Result<BlendProbe> {
    let tmp = tempfile::tempdir()?;
    let script = write_runner_script(tmp.path())?;

    let output = Command::new(blender_exe)
        .args(["--factory-startup", "--disable-autoexec", "-b"])
        .arg(blend_path)
        .arg("--python-exit-code")
        .arg("1")
        .arg("-P")
        .arg(&script)
        .arg("--")
        .arg("--action")
        .arg("probe")
        .kill_on_drop(true)
        .output()
        .await
        .with_context(|| {
            format!(
                "Failed to invoke Blender probe at {}",
                blender_exe.display()
            )
        })?;

    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);

    for line in stdout.lines() {
        if let Some(json) = line.strip_prefix("HOLY_PROBE ") {
            let probe: BlendProbe = serde_json::from_str(json.trim())?;
            return Ok(probe);
        }
    }

    bail!(
        "Blender probe failed (exit {:?}). stderr: {}",
        output.status.code(),
        stderr.chars().take(600).collect::<String>()
    );
}

pub async fn pack_blend_staged(
    blender_exe: &Path,
    blend_path: &Path,
    staged_output: &Path,
) -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let script = write_runner_script(tmp.path())?;

    let output = Command::new(blender_exe)
        .args(["--factory-startup", "--disable-autoexec", "-b"])
        .arg(blend_path)
        .arg("--python-exit-code")
        .arg("1")
        .arg("-P")
        .arg(&script)
        .arg("--")
        .arg("--action")
        .arg("pack")
        .arg("--output")
        .arg(staged_output)
        .kill_on_drop(true)
        .output()
        .await
        .context("Failed to run Blender asset pack")?;

    if !output.status.success() || !staged_output.is_file() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        bail!(
            "Blender pack failed (exit {:?}): {}",
            output.status.code(),
            stderr.chars().take(500).collect::<String>()
        );
    }
    Ok(())
}

/// Compute a clean non-overlapping tile grid with exact pixel rectangles and Blender [0..1] border coords.
/// Note: Blender's Y border axis runs bottom (0.0) to top (1.0), whereas raster images run top (0) to bottom (H).
pub fn compute_tile_grid(full_width: u32, full_height: u32, cols: u32, rows: u32) -> Vec<TileSpec> {
    if full_width == 0 || full_height == 0 {
        return Vec::new();
    }
    let cols = cols.max(1).min(full_width);
    let rows = rows.max(1).min(full_height.max(1));
    let boundary = |index: u32, length: u32, count: u32| {
        (u64::from(index) * u64::from(length) / u64::from(count)) as u32
    };
    let mut tiles = Vec::new();

    let mut idx = 0u32;
    for row in 0..rows {
        // Image top-to-bottom pixel range
        let y0 = boundary(row, full_height, rows);
        let y1 = boundary(row + 1, full_height, rows);
        // Convert to Blender bottom-to-top normalized Y
        let b_max_y = (full_height - y0) as f32 / full_height as f32;
        let b_min_y = (full_height - y1) as f32 / full_height as f32;

        for col in 0..cols {
            let x0 = boundary(col, full_width, cols);
            let x1 = boundary(col + 1, full_width, cols);
            let b_min_x = x0 as f32 / full_width as f32;
            let b_max_x = x1 as f32 / full_width as f32;

            tiles.push(TileSpec {
                tile_index: idx,
                cols,
                rows,
                col,
                row,
                min_x: b_min_x,
                max_x: b_max_x,
                min_y: b_min_y,
                max_y: b_max_y,
                px_x: x0,
                px_y: y0,
                px_w: x1.saturating_sub(x0).max(1),
                px_h: y1.saturating_sub(y0).max(1),
            });
            idx += 1;
        }
    }
    tiles
}

/// Split total Cycles samples into fine-grained chunks with distinct deterministic seeds so
/// fast and slow PCs collaborate dynamically via work-stealing without seams.
pub fn compute_sample_chunks(
    total_samples: u32,
    desired_chunks: u32,
    base_seed: u32,
) -> Vec<SampleChunkSpec> {
    let total = total_samples.max(1);
    let n = desired_chunks.clamp(1, total);
    let base = total / n;
    let rem = total % n;

    (0..n)
        .map(|i| SampleChunkSpec {
            chunk_index: i,
            samples: base + if i < rem { 1 } else { 0 },
            seed: base_seed.wrapping_add(i.wrapping_mul(7919)).wrapping_add(1),
        })
        .collect()
}

/// Stitch rendered tile images back into a full-resolution image at exact pixel coordinates.
/// Handles 1px float-rounding border differences by edge-clamping instead of leaving black/transparent seams,
/// and converts RGBA8 -> RGB8 automatically when saving to JPEG.
pub fn stitch_tiles(
    full_width: u32,
    full_height: u32,
    tiles: &[(TileSpec, PathBuf)],
    output_path: &Path,
) -> Result<()> {
    if tiles.is_empty() {
        bail!("Cannot stitch empty tile set");
    }
    let mut canvas = RgbaImage::new(full_width, full_height);

    for (spec, path) in tiles {
        let tile_img = image::open(path)
            .with_context(|| format!("Failed to open rendered tile {}", path.display()))?
            .to_rgba8();

        let (tw, th) = tile_img.dimensions();
        if tw == 0 || th == 0 || tw.abs_diff(spec.px_w) > 1 || th.abs_diff(spec.px_h) > 1 {
            bail!(
                "Unexpected size {tw}x{th} for tile {} (expected {}x{})",
                spec.tile_index,
                spec.px_w,
                spec.px_h
            );
        }
        let target_w = spec.px_w.min(full_width.saturating_sub(spec.px_x));
        let target_h = spec.px_h.min(full_height.saturating_sub(spec.px_y));

        for dy in 0..target_h {
            let sy = dy.min(th - 1);
            for dx in 0..target_w {
                let sx = dx.min(tw - 1);
                let px = tile_img.get_pixel(sx, sy);
                canvas.put_pixel(spec.px_x + dx, spec.px_y + dy, *px);
            }
        }
    }

    if let Some(parent) = output_path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let is_jpeg = output_path
        .extension()
        .and_then(|e| e.to_str())
        .map(|e| e.eq_ignore_ascii_case("jpg") || e.eq_ignore_ascii_case("jpeg"))
        .unwrap_or(false);
    if is_jpeg {
        image::DynamicImage::ImageRgba8(canvas)
            .to_rgb8()
            .save(output_path)
            .with_context(|| format!("Failed to save stitched JPEG {}", output_path.display()))?;
    } else {
        canvas
            .save(output_path)
            .with_context(|| format!("Failed to save stitched image {}", output_path.display()))?;
    }
    Ok(())
}

/// Linearly average multiple 32-bit float RGBA OpenEXR sample chunks weighted by each chunk's sample count.
/// Because Monte Carlo path tracing is strictly linear, this produces an unbiased, seam-free render.
pub fn merge_sample_exrs(chunks: &[(u32, PathBuf)], out_exr_path: &Path) -> Result<(usize, usize)> {
    if chunks.is_empty() {
        bail!("Cannot merge empty OpenEXR sample chunks");
    }

    let mut width = 0usize;
    let mut height = 0usize;
    let mut accum: Vec<[f64; 4]> = Vec::new();
    let mut total_weight = 0.0f64;

    for (samples, path) in chunks {
        let w = (*samples).max(1) as f64;
        let img = exr_p::read_first_rgba_layer_from_file(
            path,
            |res, _| {
                let sz = res.width() * res.height();
                (res.width(), res.height(), vec![[0.0f32; 4]; sz])
            },
            |buf, pos, (r, g, b, a): (f32, f32, f32, f32)| {
                let idx = pos.y() * buf.0 + pos.x();
                buf.2[idx] = [r, g, b, a];
            },
        )
        .with_context(|| format!("Failed to read OpenEXR chunk {}", path.display()))?;

        let (cw, ch, pixels) = img.layer_data.channel_data.pixels;
        if accum.is_empty() {
            width = cw;
            height = ch;
            accum = vec![[0.0f64; 4]; width * height];
        } else if cw != width || ch != height {
            bail!(
                "OpenEXR sample chunk dimension mismatch: expected {}x{}, got {}x{} in {}",
                width,
                height,
                cw,
                ch,
                path.display()
            );
        }

        for (dst, src) in accum.iter_mut().zip(pixels.iter()) {
            dst[0] += src[0] as f64 * w;
            dst[1] += src[1] as f64 * w;
            dst[2] += src[2] as f64 * w;
            dst[3] += src[3] as f64 * w;
        }
        total_weight += w;
    }

    let inv = 1.0 / total_weight.max(1.0);
    let final_pixels: Vec<[f32; 4]> = accum
        .into_iter()
        .map(|p| {
            [
                (p[0] * inv) as f32,
                (p[1] * inv) as f32,
                (p[2] * inv) as f32,
                (p[3] * inv) as f32,
            ]
        })
        .collect();

    if let Some(parent) = out_exr_path.parent() {
        std::fs::create_dir_all(parent)?;
    }

    exr_p::write_rgba_file(out_exr_path, width, height, |x, y| {
        let p = final_pixels[y * width + x];
        (p[0], p[1], p[2], p[3])
    })
    .with_context(|| format!("Failed to write merged OpenEXR {}", out_exr_path.display()))?;

    Ok((width, height))
}

/// Convert merged 32-bit OpenEXR to final display image using Blender's color management (AgX/Filmic) + optional OIDN,
/// falling back to clean pure-Rust linear->sRGB tone-mapping if Blender is not installed locally.
pub async fn finalize_merged_exr(
    blender_exe: Option<&Path>,
    blend_path: Option<&Path>,
    merged_exr: &Path,
    final_output: &Path,
    format: &str,
    denoise: bool,
) -> Result<()> {
    if format.eq_ignore_ascii_case("OPEN_EXR")
        || final_output
            .extension()
            .and_then(|e| e.to_str())
            .map(|e| e.eq_ignore_ascii_case("exr"))
            .unwrap_or(false)
    {
        if merged_exr != final_output {
            std::fs::copy(merged_exr, final_output)?;
        }
        return Ok(());
    }

    if let (Some(bexe), Some(bpath)) = (blender_exe, blend_path) {
        let tmp = tempfile::tempdir()?;
        let script = write_runner_script(tmp.path())?;
        let status = Command::new(bexe)
            .args(["--factory-startup", "--disable-autoexec", "-b"])
            .arg(bpath)
            .arg("--python-exit-code")
            .arg("1")
            .arg("-P")
            .arg(&script)
            .arg("--")
            .arg("--action")
            .arg("finalize_exr")
            .arg("--input")
            .arg(merged_exr)
            .arg("--output")
            .arg(final_output)
            .arg("--format")
            .arg(format)
            .arg("--denoise")
            .arg(if denoise { "true" } else { "false" })
            .kill_on_drop(true)
            .output()
            .await;

        let output = status.context("Failed to start Blender for EXR finalization")?;
        if output.status.success() && final_output.is_file() {
            return Ok(());
        }
        bail!(
            "Blender EXR finalization failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    // Pure-Rust ACES-like filmic + sRGB fallback when finalizing without local Blender
    tonemap_exr_to_png(merged_exr, final_output)
}

pub fn tonemap_exr_to_png(exr_path: &Path, png_path: &Path) -> Result<()> {
    let img = exr_p::read_first_rgba_layer_from_file(
        exr_path,
        |res, _| {
            (
                res.width(),
                res.height(),
                vec![[0.0f32; 4]; res.width() * res.height()],
            )
        },
        |buf, pos, (r, g, b, a): (f32, f32, f32, f32)| {
            buf.2[pos.y() * buf.0 + pos.x()] = [r, g, b, a];
        },
    )?;
    let (w, h, pixels) = img.layer_data.channel_data.pixels;
    let mut out = RgbaImage::new(w as u32, h as u32);
    for y in 0..h {
        for x in 0..w {
            let p = pixels[y * w + x];
            let r = linear_to_srgb_u8(aces_tonemap(p[0]));
            let g = linear_to_srgb_u8(aces_tonemap(p[1]));
            let b = linear_to_srgb_u8(aces_tonemap(p[2]));
            let a = (p[3].clamp(0.0, 1.0) * 255.0).round() as u8;
            out.put_pixel(x as u32, y as u32, image::Rgba([r, g, b, a]));
        }
    }
    if let Some(parent) = png_path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    // JPEG does not support an alpha channel — convert RGBA8 -> RGB8 for .jpg/.jpeg outputs!
    let is_jpeg = png_path
        .extension()
        .and_then(|e| e.to_str())
        .map(|e| e.eq_ignore_ascii_case("jpg") || e.eq_ignore_ascii_case("jpeg"))
        .unwrap_or(false);
    if is_jpeg {
        image::DynamicImage::ImageRgba8(out)
            .to_rgb8()
            .save(png_path)?;
    } else {
        out.save(png_path)?;
    }
    Ok(())
}

fn aces_tonemap(x: f32) -> f32 {
    let x = x.max(0.0);
    let a = 2.51;
    let b = 0.03;
    let c = 2.43;
    let d = 0.59;
    let e = 0.14;
    ((x * (a * x + b)) / (x * (c * x + d) + e)).clamp(0.0, 1.0)
}

fn linear_to_srgb_u8(v: f32) -> u8 {
    let v = v.clamp(0.0, 1.0);
    let s = if v <= 0.0031308 {
        v * 12.92
    } else {
        1.055 * v.powf(1.0 / 2.4) - 0.055
    };
    (s.clamp(0.0, 1.0) * 255.0).round() as u8
}

pub async fn execute_blender_task<F>(
    blender_exe: &Path,
    payload: &TaskPayload,
    workspace_dir: &Path,
    output_dir: &Path,
    mut cancel_rx: oneshot::Receiver<()>,
    on_progress: F,
) -> Result<LocalTaskResult>
where
    F: Fn(f32, String) + Send + Sync + 'static,
{
    let script_path = write_runner_script(output_dir)?;

    let (blend_rel, out_name, extra_args) = match payload {
        TaskPayload::BlenderFrame {
            blend_rel_path,
            frame,
            output_filename,
            format,
            samples,
            device,
            res_x,
            res_y,
        } => {
            let mut a = vec![
                "--action".to_string(),
                "render".to_string(),
                "--mode".to_string(),
                "frame".to_string(),
                "--frame".to_string(),
                frame.to_string(),
                "--device".to_string(),
                device.clone(),
            ];
            if let Some(fmt) = format {
                a.push("--format".to_string());
                a.push(normalize_blender_format(fmt));
            }
            if let Some(s) = samples {
                a.push("--samples".to_string());
                a.push(s.to_string());
            }
            if let Some(rx) = res_x {
                a.push("--res-x".to_string());
                a.push(rx.to_string());
            }
            if let Some(ry) = res_y {
                a.push("--res-y".to_string());
                a.push(ry.to_string());
            }
            (blend_rel_path.clone(), output_filename.clone(), a)
        }
        TaskPayload::BlenderTile {
            blend_rel_path,
            frame,
            tile,
            output_filename,
            samples,
            device,
            res_x,
            res_y,
        } => {
            let mut a = vec![
                "--action".to_string(),
                "render".to_string(),
                "--mode".to_string(),
                "tile".to_string(),
                "--frame".to_string(),
                frame.to_string(),
                "--device".to_string(),
                device.clone(),
                "--min-x".to_string(),
                format!("{:.6}", tile.min_x),
                "--max-x".to_string(),
                format!("{:.6}", tile.max_x),
                "--min-y".to_string(),
                format!("{:.6}", tile.min_y),
                "--max-y".to_string(),
                format!("{:.6}", tile.max_y),
            ];
            if let Some(s) = samples {
                a.push("--samples".to_string());
                a.push(s.to_string());
            }
            if let Some(rx) = res_x {
                a.push("--res-x".to_string());
                a.push(rx.to_string());
            }
            if let Some(ry) = res_y {
                a.push("--res-y".to_string());
                a.push(ry.to_string());
            }
            (blend_rel_path.clone(), output_filename.clone(), a)
        }
        TaskPayload::BlenderSampleChunk {
            blend_rel_path,
            frame,
            chunk,
            output_filename,
            device,
            res_x,
            res_y,
        } => {
            let mut a = vec![
                "--action".to_string(),
                "render".to_string(),
                "--mode".to_string(),
                "samples".to_string(),
                "--frame".to_string(),
                frame.to_string(),
                "--device".to_string(),
                device.clone(),
                "--samples".to_string(),
                chunk.samples.to_string(),
                "--seed".to_string(),
                chunk.seed.to_string(),
            ];
            if let Some(rx) = res_x {
                a.push("--res-x".to_string());
                a.push(rx.to_string());
            }
            if let Some(ry) = res_y {
                a.push("--res-y".to_string());
                a.push(ry.to_string());
            }
            (blend_rel_path.clone(), output_filename.clone(), a)
        }
        _ => bail!("Non-Blender payload passed to execute_blender_task"),
    };

    let safe_blend_rel = sanitize_relative_path(&blend_rel)?;
    let safe_out_name = sanitize_filename(&out_name)?;
    let blend_full = workspace_dir.join(safe_blend_rel);
    let out_full = output_dir.join(safe_out_name);

    let mut cmd = Command::new(blender_exe);
    cmd.args(["--factory-startup", "--disable-autoexec", "-b"])
        .arg(&blend_full)
        .arg("--python-exit-code")
        .arg("1")
        .arg("-P")
        .arg(&script_path)
        .arg("--")
        .args(&extra_args)
        .arg("--output")
        .arg(&out_full)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);

    let mut child = cmd
        .spawn()
        .with_context(|| format!("Failed to launch Blender at {}", blender_exe.display()))?;

    let stdout = child.stdout.take().context("Missing Blender stdout")?;
    let stderr = child.stderr.take().context("Missing Blender stderr")?;

    let sample_re = Regex::new(r"Sample\s+(\d+)/(\d+)").unwrap();
    let mut stdout_lines = BufReader::new(stdout).lines();
    let stderr_handle = tokio::spawn(async move {
        let mut s = String::new();
        let mut br = BufReader::new(stderr).lines();
        while let Ok(Some(line)) = br.next_line().await {
            if s.len() < 4096 {
                s.push_str(&line);
                s.push('\n');
            }
        }
        s
    });

    let mut device_used = "AUTO".to_string();
    let final_file = out_full;

    loop {
        tokio::select! {
            _ = &mut cancel_rx => {
                let _ = child.kill().await;
                bail!("Blender task cancelled");
            }
            line_res = stdout_lines.next_line() => {
                match line_res {
                    Ok(Some(line)) => {
                        if let Some(caps) = sample_re.captures(&line) {
                            if let (Ok(cur), Ok(tot)) = (caps[1].parse::<f32>(), caps[2].parse::<f32>()) {
                                if tot > 0.0 {
                                    on_progress((cur / tot * 98.0).min(99.0), format!("Sample {cur:.0}/{tot:.0}"));
                                }
                            }
                        } else if let Some(json) = line.strip_prefix("HOLY_RENDER_DONE ") {
                            if let Ok(val) = serde_json::from_str::<serde_json::Value>(json) {
                                if let Some(d) = val.get("device").and_then(|v| v.as_str()) {
                                    device_used = d.to_string();
                                }

                            }
                        }
                    }
                    Ok(None) => break,
                    Err(_) => break,
                }
            }
        }
    }

    let status = child.wait().await?;
    let stderr_text = stderr_handle.await.unwrap_or_default();
    if !status.success() {
        bail!(
            "Blender exited with status {:?}: {}",
            status.code(),
            stderr_text.trim()
        );
    }

    if !final_file.is_file() || final_file.is_symlink() {
        bail!(
            "Blender completed without writing expected output {}",
            final_file.display()
        );
    }
    on_progress(100.0, format!("Done ({device_used})"));

    Ok(LocalTaskResult {
        output_files: vec![final_file],
        device_used,
    })
}
