use std::path::{Path, PathBuf};
use std::process::Stdio;

use anyhow::{bail, Context, Result};
use tokio::sync::oneshot;

use crate::cas::{sanitize_filename, sanitize_relative_path};
use crate::engines::provision::find_best_engine;
use crate::engines::LocalTaskResult;
use crate::protocol::TaskPayload;

/// Built-in command presets for popular external renderers.
pub fn preset_command_template(preset: &str) -> Option<&'static str> {
    match preset.trim().to_lowercase().as_str() {
        "after-effects" | "ae" | "aerender" => {
            Some(r#"aerender -project "{input}" -s {start} -e {end} -output "{output}""#)
        }
        "cinema4d" | "c4d" => {
            Some(r#"Commandline -render "{input}" -frame {start} {end} -oimage "{output}""#)
        }
        "maya" => Some(r#"Render -s {start} -e {end} -rd "{output_dir}" "{input}""#),
        "houdini" | "hrender" => Some(r#"hrender -e -f {start} {end} -o "{output}" "{input}""#),
        "hyperframes" => Some(
            r#"npx --yes hyperframes render "{input}" --gpu --quality looks --output "{output}""#,
        ),
        _ => None,
    }
}

/// Build an augmented PATH that prepends directories of locally detected/portable FFmpeg & Blender
/// so CLI renderers like HyperFrames or Python/Manim scripts automatically find managed tools!
fn build_augmented_path() -> Option<std::ffi::OsString> {
    let mut extra_dirs: Vec<PathBuf> = Vec::new();
    for kind in ["ffmpeg", "blender"] {
        if let Some(inst) = find_best_engine(kind, None) {
            if let Some(parent) = Path::new(&inst.executable).parent() {
                if parent.is_dir() && !extra_dirs.iter().any(|d| d == parent) {
                    extra_dirs.push(parent.to_path_buf());
                }
            }
        }
    }
    if extra_dirs.is_empty() {
        return None;
    }
    let mut all_paths = extra_dirs;
    if let Some(existing) = std::env::var_os("PATH") {
        all_paths.extend(std::env::split_paths(&existing));
    }
    std::env::join_paths(all_paths).ok()
}

/// Reject dangerous shell metacharacters in substituted file paths to prevent quote-escape injection.
fn validate_shell_safe_path(p: &Path) -> Result<String> {
    let s = p.to_string_lossy().to_string();
    const FORBIDDEN: &[char] = &['"', '`', '$', '\n', '\r', '\0', '|', '&', ';', '<', '>'];
    if s.chars().any(|c| FORBIDDEN.contains(&c))
        || s.contains('\'')
        || (cfg!(windows) && s.contains(['%', '^']))
    {
        bail!("Path contains unsafe shell metacharacters: {s}");
    }
    Ok(s)
}

pub fn render_command_template(
    template: &str,
    input: &Path,
    output: &Path,
    output_dir: &Path,
    frame_start: i32,
    frame_end: i32,
) -> String {
    let threads = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(4);
    template
        .replace("{input}", &input.to_string_lossy())
        .replace("{output}", &output.to_string_lossy())
        .replace("{output_dir}", &output_dir.to_string_lossy())
        .replace("{frame}", &frame_start.to_string())
        .replace("{start}", &frame_start.to_string())
        .replace("{end}", &frame_end.to_string())
        .replace("{threads}", &threads.to_string())
}

pub async fn execute_custom_task<F>(
    payload: &TaskPayload,
    workspace_dir: &Path,
    output_dir: &Path,
    mut cancel_rx: oneshot::Receiver<()>,
    on_progress: F,
) -> Result<LocalTaskResult>
where
    F: Fn(f32, String) + Send + Sync + 'static,
{
    let TaskPayload::CustomCommand {
        input_rel_path,
        command_template,
        frame_start,
        frame_end,
        output_filename,
        env_vars,
    } = payload
    else {
        bail!("Non-Custom payload passed to execute_custom_task");
    };

    // Commands run with the workspace as their current directory. Relative staging paths
    // would otherwise resolve against that directory a second time.
    let workspace = crate::config::clean_canonical_path(workspace_dir);
    let output = crate::config::clean_canonical_path(output_dir);
    let (workspace_dir, output_dir) = (workspace.as_path(), output.as_path());
    let input_full = if input_rel_path == "." {
        workspace_dir.to_path_buf()
    } else {
        workspace_dir.join(sanitize_relative_path(input_rel_path)?)
    };
    let safe_out_name = sanitize_filename(output_filename)?;
    let output_full = output_dir.join(safe_out_name);
    if let Some(parent) = output_full.parent() {
        std::fs::create_dir_all(parent)?;
    }

    // Reject shell injection metacharacters in substituted paths
    let _ = validate_shell_safe_path(&input_full)?;
    let _ = validate_shell_safe_path(&output_full)?;
    let _ = validate_shell_safe_path(output_dir)?;

    let rendered_cmd = render_command_template(
        command_template,
        &input_full,
        &output_full,
        output_dir,
        *frame_start,
        *frame_end,
    );

    #[cfg(windows)]
    let mut cmd = {
        let mut c = tokio::process::Command::new("cmd");
        c.args(["/D", "/V:OFF", "/S", "/C"])
            .raw_arg(format!("\"{rendered_cmd}\""));
        c
    };
    #[cfg(not(windows))]
    let mut cmd = {
        let mut c = tokio::process::Command::new("sh");
        c.arg("-c").arg(&rendered_cmd);
        c
    };

    cmd.current_dir(workspace_dir)
        .env("HOLY_INPUT", &input_full)
        .env("HOLY_OUTPUT", &output_full)
        .env("HOLY_OUTPUT_DIR", output_dir)
        .env("HOLY_FRAME", frame_start.to_string())
        .env("HOLY_FRAME_START", frame_start.to_string())
        .env("HOLY_FRAME_END", frame_end.to_string())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);

    if let Some(aug_path) = tokio::task::spawn_blocking(build_augmented_path).await? {
        cmd.env("PATH", aug_path);
    }

    for (k, v) in env_vars {
        cmd.env(k, v);
    }

    let mut child = cmd
        .spawn()
        .with_context(|| format!("Failed to spawn custom command: {rendered_cmd}"))?;
    let stdout = child.stdout.take();
    let stderr = child.stderr.take();

    // Drain both pipes even after reaching the diagnostic limit.
    async fn read_log<R: tokio::io::AsyncRead + Unpin>(stream: Option<R>) -> String {
        use tokio::io::AsyncReadExt;
        let mut buf = Vec::new();
        if let Some(mut pipe) = stream {
            let _ = (&mut pipe).take(16 * 1024).read_to_end(&mut buf).await;
            let _ = tokio::io::copy(&mut pipe, &mut tokio::io::sink()).await;
        }
        String::from_utf8_lossy(&buf).into_owned()
    }
    let out_task = tokio::spawn(read_log(stdout));
    let err_task = tokio::spawn(read_log(stderr));

    tokio::select! {
        _ = &mut cancel_rx => {
            let _ = child.kill().await;
            bail!("Custom task cancelled");
        }
        res = child.wait() => {
            let status = res?;
            let stderr_s = err_task.await.unwrap_or_default();
            let stdout_s = out_task.await.unwrap_or_default();
            if !status.success() {
                bail!(
                    "Custom command failed (exit {:?}): {} {}",
                    status.code(),
                    stderr_s.trim(),
                    stdout_s.trim()
                );
            }
        }
    };

    // Collect either the explicit expected output file or any files created in output_dir
    let mut files: Vec<PathBuf> = Vec::new();
    if output_full.is_file() && !output_full.is_symlink() {
        files.push(output_full);
    } else {
        for entry in walkdir::WalkDir::new(output_dir).into_iter().flatten() {
            if entry.file_type().is_file() {
                files.push(entry.into_path());
            }
        }
    }

    if files.is_empty() {
        bail!(
            "Custom command succeeded but produced no files in {}",
            output_dir.display()
        );
    }

    on_progress(100.0, "Done (custom CLI)".to_string());
    Ok(LocalTaskResult {
        output_files: files,
        device_used: "CLI".to_string(),
    })
}
