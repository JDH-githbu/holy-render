use std::path::PathBuf;

use clap::{Args, Parser, Subcommand};

use crate::config::{DEFAULT_DISCOVERY_PORT, DEFAULT_TCP_PORT};

#[derive(Debug, Parser)]
#[command(
    name = "holy-render",
    version,
    about = "Zero-config collaborative LAN distributed renderer for Blender, FFmpeg & universal CLI tools",
    long_about = "Holy Render unites powerful LAN PCs and weaker laptops to render Blender, FFmpeg, and custom CLI projects together with zero manual configuration.\n\nSupports both clean subcommands and natural agent flags like:\n  holy-render.exe --connect --start render --path scene.blend --frames 1-120 --out ./renders"
)]
pub struct Cli {
    /// Path(s) to *.cluster.json (repeatable for connecting to multiple independent Host clusters; auto-discovers all *.cluster.json next to exe or in ./clusters/ if omitted)
    #[arg(long, global = true)]
    pub config: Vec<PathBuf>,

    /// Emit machine-readable JSON output (ideal for AI agents)
    #[arg(long, global = true)]
    pub json: bool,

    /// Stream real-time line-delimited JSON progress events
    #[arg(long, global = true)]
    pub ndjson: bool,

    #[command(subcommand)]
    pub command: Commands,
}

#[derive(Debug, Subcommand)]
pub enum Commands {
    /// Start the Host daemon on a powerful PC (serves LAN workers + Web Dashboard + exports .zip kit)
    Host(HostArgs),

    /// Discover and verify instant zero-config connection to paired LAN Host PC(s)
    Connect(ConnectArgs),

    /// Alias for connect/status showing hardware, engines, and live cluster nodes
    Status(ConnectArgs),

    /// Collaboratively render a project across all connected LAN PCs + local machine
    Render(Box<RenderArgs>),

    /// Inspect or auto-install portable Blender / FFmpeg engines
    Engines(EnginesArgs),

    /// Export a self-contained holy-render-agent-kit.zip for any laptop or AI agent
    ExportKit(ExportKitArgs),

    /// Interactive or automated MCP & Skill setup/uninstaller for IDEs & AI agents
    AgentSetup(AgentSetupArgs),

    /// Diagnose hardware, LAN adapters, Windows Firewall, and installed render engines
    Doctor(DoctorArgs),

    /// Run built-in Model Context Protocol (MCP) JSON-RPC 2.0 server over stdio
    Mcp,
}

#[derive(Debug, Args)]
pub struct HostArgs {
    /// Override TCP port for encrypted LAN worker connections (defaults to host.json or 47920)
    #[arg(long)]
    pub port: Option<u16>,

    /// Override UDP port for multi-interface LAN discovery + multicast (defaults to host.json or 47919)
    #[arg(long)]
    pub discovery_port: Option<u16>,

    /// Override local Web Dashboard HTTP/WebSocket port (defaults to host.json or 47921)
    #[arg(long)]
    pub dashboard_port: Option<u16>,

    /// Allow read-only LAN access to dashboard telemetry and previews. Administration stays local.
    #[arg(long)]
    pub dashboard_lan: bool,

    /// Disable the embedded Web Dashboard
    #[arg(long)]
    pub no_dashboard: bool,

    /// Disable TaskPayload::CustomCommand execution on this host (strict Blender/FFmpeg-only mode)
    #[arg(long)]
    pub no_custom_commands: bool,

    /// Maximum concurrent render tasks allowed on this Host PC (default 1 to protect GPU VRAM from OOM)
    #[arg(long)]
    pub max_concurrency: Option<usize>,

    /// Join an existing cluster instead of creating a new one (pass another host's holy-render.cluster.json)
    #[arg(long)]
    pub join: Option<PathBuf>,

    /// Path to auto-export holy-render-agent-kit.zip on startup (set --no-export-kit to skip)
    #[arg(long, default_value = "holy-render-agent-kit.zip")]
    pub export_kit: PathBuf,

    /// Do not auto-export the .zip agent kit on startup
    #[arg(long)]
    pub no_export_kit: bool,

    /// Override host config path
    #[arg(long)]
    pub host_config: Option<PathBuf>,
}

#[derive(Debug, Args)]
pub struct ConnectArgs {
    /// Verify handshake & exit non-zero if no Host PC responds
    #[arg(long)]
    pub verify: bool,

    /// Explicit host IP:port override(s) (can be repeated)
    #[arg(long = "host")]
    pub hosts: Vec<String>,

    /// Discovery timeout in seconds
    #[arg(long, default_value_t = 4)]
    pub timeout: u64,
}

#[derive(Debug, Args)]
pub struct RenderArgs {
    /// Path to .blend file, video file, or custom project file/directory
    #[arg(long, short = 'p')]
    pub path: PathBuf,

    /// Output directory (or output video file for ffmpeg)
    #[arg(
        long = "out",
        short = 'o',
        alias = "output",
        default_value = "./holy-renders"
    )]
    pub out: PathBuf,

    /// Optional project root directory to delta-sync alongside --path (for external textures/linked libraries)
    #[arg(long)]
    pub sync_dir: Option<PathBuf>,

    /// Render engine: auto, blender, ffmpeg, custom
    #[arg(long, short = 'e', default_value = "auto")]
    pub engine: String,

    /// Frame range (e.g. '1-120', '1', '1-100:2', '1,5,10-15')
    #[arg(long, short = 'f', alias = "frame", allow_hyphen_values = true)]
    pub frames: Option<String>,

    /// Splitting strategy for Blender: auto, frames, tiles, samples
    #[arg(long, default_value = "auto")]
    pub split: String,

    /// Whether the local PC contributes alongside remote host(s): auto, on, off
    #[arg(long, default_value = "auto")]
    pub local: String,

    /// Override Blender Cycles samples
    #[arg(long)]
    pub samples: Option<u32>,

    /// Blender compute device preference: auto, gpu, optix, cuda, hip, cpu
    #[arg(long, default_value = "auto")]
    pub device: String,

    /// Output image format (PNG, JPEG, OPEN_EXR, TIFF) or custom output extension
    #[arg(long)]
    pub format: Option<String>,

    /// Override render width in pixels
    #[arg(long)]
    pub res_x: Option<u32>,

    /// Override render height in pixels
    #[arg(long)]
    pub res_y: Option<u32>,

    /// Assemble rendered animation frames into an MP4 video via FFmpeg
    #[arg(long)]
    pub to_video: Option<PathBuf>,

    /// FPS for --to-video assembly
    #[arg(long)]
    pub fps: Option<u32>,

    /// Video codec for ffmpeg engine (auto, libx264, libx265, h264_nvenc, hevc_nvenc)
    #[arg(long, default_value = "auto")]
    pub codec: String,

    /// Quality CRF/CQ for ffmpeg engine
    #[arg(long, default_value_t = 20)]
    pub crf: u8,

    /// Command template for custom engine (supports {input}, {output}, {output_dir}, {frame}, {start}, {end}, {threads})
    #[arg(long)]
    pub cmd: Option<String>,

    /// Built-in preset for custom engine: after-effects, cinema4d, maya, houdini, hyperframes
    #[arg(long)]
    pub preset: Option<String>,

    /// Disable automatic portable Blender/FFmpeg downloading on hosts
    #[arg(long)]
    pub no_auto_provision: bool,

    /// Do not run Blender pack_all() staging before sync
    #[arg(long)]
    pub no_pack: bool,

    /// Fail instead of falling back to local rendering if no remote host responds
    #[arg(long)]
    pub require_remote: bool,

    /// Explicit host IP:port override(s)
    #[arg(long = "host")]
    pub hosts: Vec<String>,

    /// Discovery timeout in seconds
    #[arg(long, default_value_t = 4)]
    pub timeout: u64,
}

#[derive(Debug, Args)]
pub struct EnginesArgs {
    #[command(subcommand)]
    pub action: Option<EngineAction>,
}

#[derive(Debug, Subcommand)]
pub enum EngineAction {
    /// List locally detected render engines
    List,
    /// Download and install an official portable Windows build (blender or ffmpeg)
    Install {
        /// Engine name: blender or ffmpeg
        engine: String,
        /// Optional version (e.g. '4.3' for Blender)
        #[arg(long)]
        version: Option<String>,
    },
}

#[derive(Debug, Args)]
pub struct ExportKitArgs {
    /// Output zip file path
    #[arg(long, short = 'o', default_value = "holy-render-agent-kit.zip")]
    pub out: PathBuf,
}

#[derive(Debug, Args)]
pub struct AgentSetupArgs {
    /// Launch interactive console menu (used by Setup-AI-Agent.bat)
    #[arg(long, short = 'i')]
    pub interactive: bool,

    /// List all supported IDEs / AI agents and their installation status
    #[arg(long)]
    pub list: bool,

    /// Comma-separated targets: auto, all, antigravity, claude-desktop, claude-code, cursor, windsurf, vscode, cline, roo-code, codex, gemini-cli
    #[arg(long, default_value = "auto")]
    pub target: String,

    /// Custom path to an MCP JSON config file
    #[arg(long)]
    pub custom_json: Option<PathBuf>,

    /// Uninstall holy-render cleanly from selected target(s)
    #[arg(long)]
    pub uninstall: bool,

    /// Add holy-render directory to user PATH (Windows HKCU, safe for >1024 chars)
    #[arg(long)]
    pub add_to_path: bool,

    /// Remove holy-render directory from user PATH
    #[arg(long)]
    pub remove_from_path: bool,
}

#[derive(Debug, Args)]
pub struct DoctorArgs {
    /// Attempt to add LocalSubnet Windows Firewall rules for Holy Render Host
    #[arg(long)]
    pub fix_firewall: bool,

    /// TCP port for firewall rule
    #[arg(long, default_value_t = DEFAULT_TCP_PORT)]
    pub port: u16,

    /// UDP discovery port for firewall rule
    #[arg(long, default_value_t = DEFAULT_DISCOVERY_PORT)]
    pub discovery_port: u16,
}

/// Flags that consume the following token as a value (so values like `--path host` are never mistaken for subcommands).
fn flag_takes_value(flag: &str) -> bool {
    matches!(
        flag,
        "--config"
            | "--path"
            | "-p"
            | "--out"
            | "-o"
            | "--output"
            | "--sync-dir"
            | "--engine"
            | "-e"
            | "--frames"
            | "-f"
            | "--frame"
            | "--split"
            | "--local"
            | "--samples"
            | "--device"
            | "--format"
            | "--res-x"
            | "--res-y"
            | "--to-video"
            | "--fps"
            | "--codec"
            | "--crf"
            | "--cmd"
            | "--preset"
            | "--host"
            | "--timeout"
            | "--port"
            | "--discovery-port"
            | "--dashboard-port"
            | "--join"
            | "--export-kit"
            | "--host-config"
            | "--max-concurrency"
            | "--target"
            | "--custom-json"
            | "--version"
            | "--start"
    )
}

/// Normalize natural / legacy AI-agent invocations like:
///   holy-render.exe --connect --start render --path scene.blend --frames 1-100
///   holy-render.exe --conect --start render --path scene.blend
///   holy-render.exe --connect --path host
///   holy-render.exe --connect
///   holy-render.exe --connect --status
/// into canonical clap arguments while keeping standard subcommands untouched.
pub fn normalize_cli_args(raw: Vec<String>) -> Vec<String> {
    if raw.len() <= 1 {
        return raw;
    }

    let known_subs = [
        "host",
        "connect",
        "status",
        "render",
        "engines",
        "export-kit",
        "agent-setup",
        "doctor",
        "mcp",
        "help",
    ];

    // Only recognize a token as a subcommand when it is NOT the value of a preceding option flag!
    let mut has_explicit_sub = false;
    {
        let mut idx = 1;
        while idx < raw.len() {
            let tok = raw[idx].as_str();
            if tok == "--" {
                break;
            }
            if tok.starts_with('-') {
                if !tok.contains('=') && flag_takes_value(tok) {
                    idx += 2;
                    continue;
                }
                idx += 1;
                continue;
            }
            if known_subs.contains(&tok) {
                has_explicit_sub = true;
            }
            break;
        }
    }

    let mut out = vec![raw[0].clone()];
    let mut saw_connect_flag = false;
    let mut saw_status_flag = false;
    let mut start_target: Option<String> = None;
    let mut rest = Vec::new();

    let mut i = 1;
    while i < raw.len() {
        let tok = &raw[i];
        match tok.as_str() {
            "--connect" | "--conect" => {
                saw_connect_flag = true;
                i += 1;
            }
            "--status" if !has_explicit_sub => {
                saw_status_flag = true;
                i += 1;
            }
            "--start" => {
                if i + 1 < raw.len() && !raw[i + 1].starts_with('-') {
                    start_target = Some(raw[i + 1].clone());
                    i += 2;
                } else {
                    start_target = Some("render".to_string());
                    i += 1;
                }
            }
            other => {
                rest.push(tok.clone());
                if other.starts_with('-')
                    && !other.contains('=')
                    && flag_takes_value(other)
                    && i + 1 < raw.len()
                {
                    rest.push(raw[i + 1].clone());
                    i += 2;
                    continue;
                }
                i += 1;
            }
        }
    }

    if let Some(sub) = start_target {
        out.push(sub);
        out.extend(rest);
        return out;
    }

    if !has_explicit_sub {
        if saw_status_flag {
            out.push("status".to_string());
            out.extend(rest);
            return out;
        }
        if saw_connect_flag {
            // If `--path` was passed with `--connect`, assume render!
            if rest
                .iter()
                .any(|a| a == "--path" || a == "-p" || a.starts_with("--path="))
            {
                out.push("render".to_string());
                out.extend(rest);
            } else {
                out.push("connect".to_string());
                if !rest.iter().any(|a| a == "--verify") {
                    out.push("--verify".to_string());
                }
                out.extend(rest);
            }
            return out;
        }
    }

    out.extend(rest);
    out
}
