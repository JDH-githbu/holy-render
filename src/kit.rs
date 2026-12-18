use std::fs::File;
use std::io::{Cursor, Write};
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use zip::write::SimpleFileOptions;
use zip::{CompressionMethod, ZipWriter};

use crate::config::{ClusterConfig, CLUSTER_CONFIG_FILENAME};

const AGENT_MD: &str = include_str!("../assets/kit/AGENT.md");
const SKILL_MD: &str = include_str!("../assets/kit/SKILL.md");
const README_KIT_MD: &str = include_str!("../assets/kit/README_KIT.md");

const SETUP_AI_AGENT_BAT: &str = "@echo off\r\n\
chcp 65001 >nul\r\n\
title Holy Render - Interactive AI Agent / IDE MCP Setup\r\n\
cd /d \"%~dp0\"\r\n\
\"%~dp0holy-render.exe\" agent-setup --interactive\r\n\
if errorlevel 1 (\r\n\
  echo.\r\n\
  echo Setup exited with an error.\r\n\
  pause\r\n\
)\r\n";

const CHECK_CONNECTION_BAT: &str = "@echo off\r\n\
chcp 65001 >nul\r\n\
title Holy Render - LAN Connection Check\r\n\
cd /d \"%~dp0\"\r\n\
\"%~dp0holy-render.exe\" connect --verify\r\n\
echo.\r\n\
pause\r\n";

const START_HOST_BAT: &str = "@echo off\r\n\
chcp 65001 >nul\r\n\
title Holy Render - LAN Host Daemon\r\n\
cd /d \"%~dp0\"\r\n\
\"%~dp0holy-render.exe\" host\r\n\
pause\r\n";

const SETUP_AI_AGENT_SH: &str = "#!/usr/bin/env sh\n\
DIR=\"$(CDPATH= cd -- \"$(dirname -- \"$0\")\" && pwd)\"\n\
exec \"$DIR/holy-render\" agent-setup --interactive\n";

const CHECK_CONNECTION_SH: &str = "#!/usr/bin/env sh\n\
DIR=\"$(CDPATH= cd -- \"$(dirname -- \"$0\")\" && pwd)\"\n\
exec \"$DIR/holy-render\" connect --verify\n";

const START_HOST_SH: &str = "#!/usr/bin/env sh\n\
DIR=\"$(CDPATH= cd -- \"$(dirname -- \"$0\")\" && pwd)\"\n\
exec \"$DIR/holy-render\" host\n";

/// Build the complete self-contained `holy-render-agent-kit.zip` in memory.
/// Uses the currently running `holy-render` binary plus baked `holy-render.cluster.json`,
/// AI agent instructions (`AGENT.md`, `AGENTS.md`, `CLAUDE.md`, `SKILL.md`),
/// `mcp-config.json`, interactive `Setup-AI-Agent.bat`, `Check-Connection.bat`, and `README.md`.
pub fn build_agent_kit_bytes(cluster: &ClusterConfig) -> Result<Vec<u8>> {
    let exe_path = std::env::current_exe().context("Cannot resolve current executable path")?;
    build_agent_kit_bytes_with_exe(cluster, &exe_path)
}

pub fn build_agent_kit_bytes_with_exe(cluster: &ClusterConfig, exe_path: &Path) -> Result<Vec<u8>> {
    let exe_bytes = std::fs::read(exe_path)
        .with_context(|| format!("Failed to read executable {}", exe_path.display()))?;
    let exe_name = if cfg!(windows) {
        "holy-render.exe"
    } else {
        "holy-render"
    };

    let mut buf = Cursor::new(Vec::new());
    {
        let mut zip = ZipWriter::new(&mut buf);
        let opts = SimpleFileOptions::default().compression_method(CompressionMethod::Deflated);
        let exec_opts = opts.unix_permissions(0o755);

        // 1. Portable zero-dependency binary (with executable +x permission preserved for Unix/Linux!)
        zip.start_file(exe_name, exec_opts)?;
        zip.write_all(&exe_bytes)?;

        // 2. Baked zero-config pairing config (cluster_id, 256-bit auth_token, LAN/VPN host hints)
        let cluster_json = serde_json::to_string_pretty(cluster)? + "\n";
        zip.start_file(CLUSTER_CONFIG_FILENAME, opts)?;
        zip.write_all(cluster_json.as_bytes())?;

        // 3. Universal AI Agent instructions (covers Antigravity, Claude Code, Codex, Cursor, Windsurf, etc.)
        for name in ["AGENT.md", "AGENTS.md", "CLAUDE.md"] {
            zip.start_file(name, opts)?;
            zip.write_all(AGENT_MD.as_bytes())?;
        }
        zip.start_file("SKILL.md", opts)?;
        zip.write_all(SKILL_MD.as_bytes())?;

        // 4. Drop-in MCP config reference
        let mcp_json = serde_json::to_string_pretty(&serde_json::json!({
            "mcpServers": {
                "holy-render": {
                    "command": format!("./{exe_name}"),
                    "args": ["mcp"]
                }
            }
        }))? + "\n";
        zip.start_file("mcp-config.json", opts)?;
        zip.write_all(mcp_json.as_bytes())?;

        // 5. Platform-appropriate interactive launchers
        if cfg!(windows) {
            zip.start_file("Setup-AI-Agent.bat", opts)?;
            zip.write_all(SETUP_AI_AGENT_BAT.as_bytes())?;

            zip.start_file("Check-Connection.bat", opts)?;
            zip.write_all(CHECK_CONNECTION_BAT.as_bytes())?;

            zip.start_file("Start-Host.bat", opts)?;
            zip.write_all(START_HOST_BAT.as_bytes())?;
        } else {
            zip.start_file("setup-ai-agent.sh", exec_opts)?;
            zip.write_all(SETUP_AI_AGENT_SH.as_bytes())?;

            zip.start_file("check-connection.sh", exec_opts)?;
            zip.write_all(CHECK_CONNECTION_SH.as_bytes())?;

            zip.start_file("start-host.sh", exec_opts)?;
            zip.write_all(START_HOST_SH.as_bytes())?;
        }

        // 6. Bilingual Quick Start README
        zip.start_file("README.md", opts)?;
        zip.write_all(README_KIT_MD.as_bytes())?;

        zip.finish()?;
    }

    Ok(buf.into_inner())
}

pub fn export_agent_kit_zip(cluster: &ClusterConfig, output_path: &Path) -> Result<(PathBuf, usize)> {
    let bytes = build_agent_kit_bytes(cluster)?;
    if let Some(parent) = output_path.parent() {
        if !parent.as_os_str().is_empty() {
            std::fs::create_dir_all(parent)?;
        }
    }
    let mut f = File::create(output_path)
        .with_context(|| format!("Failed to create agent kit zip {}", output_path.display()))?;
    f.write_all(&bytes)?;
    f.flush()?;
    let canon = crate::config::clean_canonical_path(output_path);
    Ok((canon, bytes.len()))
}
