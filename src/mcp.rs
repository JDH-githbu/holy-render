use std::path::PathBuf;
use std::sync::Arc;

use anyhow::Result;
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::sync::mpsc;

use crate::client::{run_distributed_render, verify_cluster_connection, RenderOptions};
use crate::engines::provision::{detect_all_engines, ensure_engine};
use crate::engines::{LocalMode, SplitMode};

const SERVER_NAME: &str = "holy-render";
const SERVER_VERSION: &str = env!("CARGO_PKG_VERSION");

/// Run the built-in Model Context Protocol (MCP) JSON-RPC 2.0 server over stdio.
/// Handles incoming requests concurrently via `tokio::spawn` so long-running render calls
/// never block `ping`, `holy_status`, or `tools/list`!
pub async fn run_mcp_stdio_server(config_paths: Vec<PathBuf>) -> Result<()> {
    let stdin = tokio::io::stdin();
    let mut lines = BufReader::new(stdin).lines();
    let cfg_shared = Arc::new(config_paths);

    let (resp_tx, mut resp_rx) = mpsc::unbounded_channel::<Value>();
    let writer_task = tokio::spawn(async move {
        let mut stdout = tokio::io::stdout();
        while let Some(val) = resp_rx.recv().await {
            if write_json_line(&mut stdout, &val).await.is_err() {
                break;
            }
        }
    });

    let mut inflight = tokio::task::JoinSet::new();

    while let Ok(Some(line)) = lines.next_line().await {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let req: Value = match serde_json::from_str(trimmed) {
            Ok(v) => v,
            Err(e) => {
                let err = json!({
                    "jsonrpc": "2.0",
                    "id": Value::Null,
                    "error": { "code": -32700, "message": format!("Parse error: {e}") }
                });
                let _ = resp_tx.send(err);
                continue;
            }
        };

        let tx_c = resp_tx.clone();
        let cfg_c = Arc::clone(&cfg_shared);
        while inflight.try_join_next().is_some() {}
        inflight.spawn(async move {
            if let Some(resp) = handle_mcp_request(req, &cfg_c).await {
                let _ = tx_c.send(resp);
            }
        });
    }

    // Wait for all in-flight requests to finish before closing stdout cleanly on stdin EOF
    while inflight.join_next().await.is_some() {}
    drop(resp_tx);
    let _ = writer_task.await;
    Ok(())
}

async fn write_json_line<W: tokio::io::AsyncWrite + Unpin>(w: &mut W, val: &Value) -> Result<()> {
    let mut s = serde_json::to_string(val)?;
    s.push('\n');
    w.write_all(s.as_bytes()).await?;
    w.flush().await?;
    Ok(())
}

pub async fn handle_mcp_request(req: Value, config_paths: &[PathBuf]) -> Option<Value> {
    let id = req.get("id").cloned();
    if req.get("jsonrpc").and_then(Value::as_str) != Some("2.0")
        || !req.get("method").is_some_and(Value::is_string)
        || id
            .as_ref()
            .is_some_and(|v| !v.is_null() && !v.is_number() && !v.is_string())
    {
        return Some(
            json!({"jsonrpc": "2.0", "id": null, "error": {"code": -32600, "message": "Invalid Request"}}),
        );
    }
    let method = req.get("method").and_then(|v| v.as_str()).unwrap_or("");
    let params = req.get("params").cloned().unwrap_or_else(|| json!({}));

    // JSON-RPC 2.0 specification: ANY message without an "id" member is a Notification
    // and MUST NOT receive a response!
    let id_val = id?;

    match method {
        "initialize" => {
            let proto = params
                .get("protocolVersion")
                .and_then(|v| v.as_str())
                .unwrap_or("2024-11-05");
            Some(json!({
                "jsonrpc": "2.0",
                "id": id_val,
                "result": {
                    "protocolVersion": proto,
                    "capabilities": {
                        "tools": {}
                    },
                    "serverInfo": {
                        "name": SERVER_NAME,
                        "version": SERVER_VERSION
                    },
                    "instructions": "Holy Render distributes Blender, FFmpeg, and universal CLI renders across paired LAN PCs automatically. ALWAYS prefer holy_render_blender / holy_render_ffmpeg / holy_render_custom over slow local single-machine rendering."
                }
            }))
        }
        "ping" => Some(json!({
            "jsonrpc": "2.0",
            "id": id_val,
            "result": {}
        })),
        "tools/list" => Some(json!({
            "jsonrpc": "2.0",
            "id": id_val,
            "result": {
                "tools": mcp_tool_definitions()
            }
        })),
        "tools/call" => {
            let tool_name = params.get("name").and_then(|v| v.as_str()).unwrap_or("");
            let args = params
                .get("arguments")
                .cloned()
                .unwrap_or_else(|| json!({}));
            let result = dispatch_tool_call(tool_name, args, config_paths).await;
            match result {
                Ok(payload) => Some(json!({
                    "jsonrpc": "2.0",
                    "id": id_val,
                    "result": {
                        "content": [{
                            "type": "text",
                            "text": serde_json::to_string_pretty(&payload).unwrap_or_else(|_| payload.to_string())
                        }],
                        "structuredContent": payload,
                        "isError": false
                    }
                })),
                Err(e) => Some(json!({
                    "jsonrpc": "2.0",
                    "id": id_val,
                    "result": {
                        "content": [{
                            "type": "text",
                            "text": format!("Error: {e}")
                        }],
                        "isError": true
                    }
                })),
            }
        }
        other => Some(json!({
            "jsonrpc": "2.0",
            "id": id_val,
            "error": {
                "code": -32601,
                "message": format!("Method not found: {other}")
            }
        })),
    }
}

pub fn mcp_tool_definitions() -> Value {
    json!([
        {
            "name": "holy_status",
            "description": "Inspect the Holy Render LAN cluster: local hardware, paired powerful Host PC(s), latency, GPU compute scores, and installed render engines.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "timeout_secs": { "type": "integer", "description": "Discovery timeout in seconds (default 3)" }
                }
            }
        },
        {
            "name": "holy_connect",
            "description": "Discover and verify instant zero-config encrypted LAN connection to paired Holy Render Host PC(s).",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "hosts": {
                        "type": "array",
                        "items": { "type": "string" },
                        "description": "Optional explicit host IP:port overrides"
                    },
                    "timeout_secs": { "type": "integer", "description": "Discovery timeout in seconds (default 4)" }
                }
            }
        },
        {
            "name": "holy_render_blender",
            "description": "Collaboratively render a Blender (.blend) animation or single heavy still frame across paired LAN PCs and the local machine using dynamic work-stealing, GPU OptiX/CUDA acceleration, and Speculative Straggler Rescue.",
            "inputSchema": {
                "type": "object",
                "required": ["path", "out_dir"],
                "properties": {
                    "path": { "type": "string", "description": "Absolute path to the .blend file" },
                    "out_dir": { "type": "string", "description": "Directory where rendered frame(s) will be saved" },
                    "sync_dir": { "type": "string", "description": "Optional project root directory containing external textures, HDRIs, VDBs or linked libraries to delta-sync via BLAKE3 CAS" },
                    "frames": { "type": "string", "description": "Frame range, e.g. '1-120', '1', '1-50:2' (defaults to scene range)" },
                    "split": { "type": "string", "enum": ["auto", "frames", "tiles", "samples"], "description": "Splitting strategy (default 'auto')" },
                    "local": { "type": "string", "enum": ["auto", "on", "off"], "description": "Local PC participation (default 'auto')" },
                    "samples": { "type": "integer", "description": "Optional override for Cycles samples" },
                    "to_video": { "type": "string", "description": "Optional output MP4 path to assemble rendered frames via FFmpeg" },
                    "fps": { "type": "integer", "description": "FPS for --to-video assembly" },
                    "require_remote": { "type": "boolean", "description": "Fail instead of falling back to local-only if no LAN host is reachable" }
                }
            }
        },
        {
            "name": "holy_render_ffmpeg",
            "description": "Collaboratively encode or transcode video in parallel segments across LAN PCs with automatic GPU NVENC detection and lossless concatenation.",
            "inputSchema": {
                "type": "object",
                "required": ["path", "out_path"],
                "properties": {
                    "path": { "type": "string", "description": "Input video file path" },
                    "out_path": { "type": "string", "description": "Output video path or directory" },
                    "codec": { "type": "string", "description": "Video codec: auto (NVENC/libx264), libx264, libx265, h264_nvenc, hevc_nvenc" },
                    "crf": { "type": "integer", "description": "Quality CRF/CQ value (default 20)" },
                    "require_remote": { "type": "boolean", "description": "Require an available host" },
                    "local": { "type": "string", "enum": ["auto", "on", "off"] }
                }
            }
        },
        {
            "name": "holy_render_custom",
            "description": "Distribute any frame-based or CLI render tool (After Effects, Cinema 4D, Maya, Houdini, HyperFrames, Python/Manim) across paired LAN PCs.",
            "inputSchema": {
                "type": "object",
                "required": ["path", "out_dir"],
                "properties": {
                    "path": { "type": "string", "description": "Input project file or directory" },
                    "out_dir": { "type": "string", "description": "Output directory" },
                    "sync_dir": { "type": "string", "description": "Optional project root directory to delta-sync alongside path" },
                    "frames": { "type": "string", "description": "Frame/task range, e.g. '1-60'" },
                    "cmd": { "type": "string", "description": "Command template using {input}, {output}, {output_dir}, {frame}, {start}, {end}, {threads}" },
                    "preset": { "type": "string", "enum": ["after-effects", "cinema4d", "maya", "houdini", "hyperframes"] },
                    "format": { "type": "string", "description": "Output file extension (e.g. png, jpg, txt)" },
                    "require_remote": { "type": "boolean", "description": "Require an available host" },
                    "local": { "type": "string", "enum": ["auto", "on", "off"] }
                }
            }
        },
        {
            "name": "holy_engines",
            "description": "List locally detected Blender/FFmpeg engines or auto-download an official portable Windows build locally. NOTE: Do NOT call action='install' on a weak client laptop when a remote Host PC is connected — remote Host PCs auto-provision engines and handle remote scene probing automatically without needing local engines on the laptop.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "action": { "type": "string", "enum": ["list", "install"], "description": "Action to perform (default 'list')" },
                    "engine": { "type": "string", "enum": ["blender", "ffmpeg"], "description": "Engine to install when action='install'" },
                    "version": { "type": "string", "description": "Optional Blender major.minor version (e.g. '4.3')" }
                }
            }
        }
    ])
}

fn optional_integer<T: TryFrom<u64>>(args: &Value, key: &str) -> Result<Option<T>> {
    args.get(key)
        .map(|v| {
            v.as_u64()
                .and_then(|n| T::try_from(n).ok())
                .ok_or_else(|| anyhow::anyhow!("Invalid or out-of-range integer for '{key}'"))
        })
        .transpose()
}

async fn dispatch_tool_call(tool: &str, args: Value, config_paths: &[PathBuf]) -> Result<Value> {
    match tool {
        "holy_status" | "holy_connect" => {
            let timeout = args
                .get("timeout_secs")
                .and_then(|v| v.as_u64())
                .unwrap_or(3);
            let hosts: Vec<String> = args
                .get("hosts")
                .and_then(|v| v.as_array())
                .map(|arr| {
                    arr.iter()
                        .filter_map(|x| x.as_str().map(|s| s.to_string()))
                        .collect()
                })
                .unwrap_or_default();

            match verify_cluster_connection(config_paths, &hosts, timeout).await {
                Ok(rep) => Ok(serde_json::to_value(rep)?),
                Err(e) => Ok(json!({
                    "ok": false,
                    "error": e.to_string(),
                    "local_engines": detect_all_engines()
                })),
            }
        }
        "holy_render_blender" => {
            let path = PathBuf::from(
                args.get("path")
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| anyhow::anyhow!("Missing required 'path' argument"))?,
            );
            let out_dir = PathBuf::from(
                args.get("out_dir")
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| anyhow::anyhow!("Missing required 'out_dir' argument"))?,
            );
            let opts = RenderOptions {
                path,
                sync_dir: args
                    .get("sync_dir")
                    .and_then(|v| v.as_str())
                    .map(PathBuf::from),
                out_dir,
                engine: Some("blender".into()),
                frames: args
                    .get("frames")
                    .and_then(|v| v.as_str())
                    .map(|s| s.to_string()),
                split_mode: SplitMode::parse(
                    args.get("split").and_then(|v| v.as_str()).unwrap_or("auto"),
                )?,
                local_mode: LocalMode::parse(
                    args.get("local").and_then(|v| v.as_str()).unwrap_or("auto"),
                )?,
                samples: optional_integer(&args, "samples")?,
                device: "auto".into(),
                format: None,
                res_x: None,
                res_y: None,
                to_video: args
                    .get("to_video")
                    .and_then(|v| v.as_str())
                    .map(PathBuf::from),
                fps: optional_integer(&args, "fps")?,
                ffmpeg_codec: "auto".into(),
                crf: 20,
                custom_cmd: None,
                custom_preset: None,
                auto_provision: true,
                pack_assets: true,
                require_remote: args
                    .get("require_remote")
                    .and_then(|v| v.as_bool())
                    .unwrap_or(false),
                timeout_secs: 4,
                explicit_hosts: Vec::new(),
                ndjson_progress: false,
            };
            let summary = run_distributed_render(config_paths, opts).await?;
            Ok(serde_json::to_value(summary)?)
        }
        "holy_render_ffmpeg" => {
            let path = PathBuf::from(
                args.get("path")
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| anyhow::anyhow!("Missing required 'path' argument"))?,
            );
            let out_dir = PathBuf::from(
                args.get("out_path")
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| anyhow::anyhow!("Missing required 'out_path' argument"))?,
            );
            let opts = RenderOptions {
                path,
                sync_dir: None,
                out_dir,
                engine: Some("ffmpeg".into()),
                frames: None,
                split_mode: SplitMode::Auto,
                local_mode: LocalMode::parse(
                    args.get("local").and_then(|v| v.as_str()).unwrap_or("auto"),
                )?,
                samples: None,
                device: "auto".into(),
                format: None,
                res_x: None,
                res_y: None,
                to_video: None,
                fps: None,
                ffmpeg_codec: args
                    .get("codec")
                    .and_then(|v| v.as_str())
                    .unwrap_or("auto")
                    .to_string(),
                crf: optional_integer(&args, "crf")?.unwrap_or(20),
                custom_cmd: None,
                custom_preset: None,
                auto_provision: true,
                pack_assets: false,
                require_remote: args
                    .get("require_remote")
                    .and_then(Value::as_bool)
                    .unwrap_or(false),
                timeout_secs: 4,
                explicit_hosts: Vec::new(),
                ndjson_progress: false,
            };
            let summary = run_distributed_render(config_paths, opts).await?;
            Ok(serde_json::to_value(summary)?)
        }
        "holy_render_custom" => {
            let path = PathBuf::from(
                args.get("path")
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| anyhow::anyhow!("Missing required 'path' argument"))?,
            );
            let out_dir = PathBuf::from(
                args.get("out_dir")
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| anyhow::anyhow!("Missing required 'out_dir' argument"))?,
            );
            let opts = RenderOptions {
                path,
                sync_dir: args
                    .get("sync_dir")
                    .and_then(|v| v.as_str())
                    .map(PathBuf::from),
                out_dir,
                engine: Some("custom".into()),
                frames: args
                    .get("frames")
                    .and_then(|v| v.as_str())
                    .map(|s| s.to_string()),
                split_mode: SplitMode::Frames,
                local_mode: LocalMode::parse(
                    args.get("local").and_then(|v| v.as_str()).unwrap_or("auto"),
                )?,
                samples: None,
                device: "auto".into(),
                format: args
                    .get("format")
                    .and_then(|v| v.as_str())
                    .map(|s| s.to_string()),
                res_x: None,
                res_y: None,
                to_video: None,
                fps: None,
                ffmpeg_codec: "auto".into(),
                crf: 20,
                custom_cmd: args
                    .get("cmd")
                    .and_then(|v| v.as_str())
                    .map(|s| s.to_string()),
                custom_preset: args
                    .get("preset")
                    .and_then(|v| v.as_str())
                    .map(|s| s.to_string()),
                auto_provision: false,
                pack_assets: false,
                require_remote: args
                    .get("require_remote")
                    .and_then(Value::as_bool)
                    .unwrap_or(false),
                timeout_secs: 4,
                explicit_hosts: Vec::new(),
                ndjson_progress: false,
            };
            let summary = run_distributed_render(config_paths, opts).await?;
            Ok(serde_json::to_value(summary)?)
        }
        "holy_engines" => {
            let action = args
                .get("action")
                .and_then(|v| v.as_str())
                .unwrap_or("list");
            if action == "install" {
                let eng = args.get("engine").and_then(|v| v.as_str()).ok_or_else(|| {
                    anyhow::anyhow!("Missing 'engine' argument (blender or ffmpeg)")
                })?;
                let ver = args.get("version").and_then(|v| v.as_str());
                let inst = ensure_engine(eng, ver, true).await?;
                Ok(json!({ "ok": true, "installed": inst }))
            } else {
                Ok(json!({ "ok": true, "engines": detect_all_engines() }))
            }
        }
        other => anyhow::bail!("Unknown MCP tool '{other}'"),
    }
}
