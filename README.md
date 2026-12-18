# Holy Render

[![License: MIT](https://img.shields.io/badge/License-MIT-amber.svg)](LICENSE)
[![Rust](https://img.shields.io/badge/Rust-1.89%2B-orange.svg)](Cargo.toml)

**Zero-config collaborative LAN distributed rendering** for **Blender**, **FFmpeg**, and **any CLI renderer** — packaged as a single portable Rust binary (`holy-render.exe`) built for both humans and AI agents.

Run a host on a powerful PC and share its private agent kit with a trusted machine. A client can discover several hosts, contribute local work, or use `--local off` to leave rendering to the hosts.

[Download v0.1.6](https://github.com/JDH-githbu/holy-render/releases/tag/v0.1.6) · [Audit and upgrade notes](docs/audit-v0.1.6.md)

## Before you connect

- **Keep the agent kit private.** It contains the cluster key. Anyone who has it can submit jobs, including shell commands by default. Start the host with `--no-custom-commands` for Blender and FFmpeg only. Use trusted projects and peers in either mode.
- **Open the dashboard on the host** at `http://127.0.0.1:47921` or the address printed at startup. The optional `--dashboard-lan` view exposes job names, logs, previews and hardware details over HTTP. Downloading kits and installing engines require the local dashboard.
- **Upgrading a LAN dashboard from v0.1.5 or earlier?** If untrusted users could reach it, replace the cluster credentials and redistribute fresh kits. [Follow the upgrade steps](docs/audit-v0.1.6.md#upgrading).
- **Check the project directory** before passing `--sync-dir`. The client sends project files to each connected host. Use a dedicated folder without unrelated private files.

## How it works

- The client tries saved addresses, UDP broadcasts and multicast in parallel. Discovery and the initial handshake include plaintext metadata. Once the peers authenticate with keyed BLAKE3, ChaCha20-Poly1305 protects task messages, assets and results.
- Workers take more tasks as they finish. An idle faster machine can retry a slow task. Only the first successful result counts. The host limits simultaneous tasks to protect GPU memory.
- BLAKE3 hashes identify missing assets. The client sends compressed chunks and the host verifies them before caching them. Blender and FFmpeg can use hardlinks. Custom commands receive writable copies.
- Blender supports frames, border tiles and weighted averaging of linear OpenEXR sample chunks for Cycles. Use frame rendering for multilayer EXR. With `--sync-dir`, the project keeps its original directory structure and skips automatic packing.
- FFmpeg can distribute video segments and assemble image sequences. Automatic encoding uses H.264 with NVENC or libx264 for MP4 and VP9 for WebM. The coordinator needs FFmpeg for concatenation, audio muxing and `--to-video`.
- Custom commands support frame placeholders and presets for After Effects, Cinema 4D, Maya, Houdini and HyperFrames. Their tools must be available on the selected workers.
- Windows x64 can download portable Blender and FFmpeg builds with SHA-256 verification. Linux users install their renderers separately. The CLI includes an MCP server over standard input and output.

## Quick Start

### 1. On Your Powerful PC (Host)

```powershell
# Optional Windows firewall setup for LAN and mesh VPN ranges on TCP 47920 and UDP 47919
.\holy-render.exe doctor --fix-firewall

# Start the host and export holy-render-agent-kit.zip in the current directory
.\holy-render.exe host
```

### 2. On Any Weak Laptop / Friend's PC

1. Copy **`holy-render-agent-kit.zip`** securely from the host working directory to the laptop and extract it. The kit contains a binary for the host operating system. For a different operating system, use its release binary alongside the private `holy-render.cluster.json`.
2. **Option A — Give it to your AI Agent**: Tell your AI agent to use the extracted folder for collaborative LAN rendering. It automatically reads `AGENT.md` / `SKILL.md` / `AGENTS.md` / `CLAUDE.md`.
3. **Option B — Interactive MCP Setup**: Double-click **`Setup-AI-Agent.bat`** to pick your IDE/AI agent and install (or cleanly uninstall) Holy Render MCP & skills.
4. **Option C — Run CLI directly**:

```powershell
# Verify the connection
.\holy-render.exe connect --verify --json

# Render Blender animation collaboratively
.\holy-render.exe render --path "C:\proj\scene.blend" --frames 1-120 --out "C:\proj\out" --json

# Natural flag syntax also works out of the box
.\holy-render.exe --connect --start render --path "C:\proj\scene.blend" --frames 1-120 --out "C:\proj\out"

# Render a single heavy 4K still frame collaboratively (splits Cycles samples or border tiles)
.\holy-render.exe render --path "C:\proj\still.blend" --frame 1 --split auto --out "C:\proj\out"

# Parallel FFmpeg transcoding
.\holy-render.exe render --engine ffmpeg --path "raw.mov" --out "final.mp4"

# Universal custom CLI engine
.\holy-render.exe render --engine custom --path "render.py" --frames 1-60 --out ".\out" --format png --cmd "python {input} --frame {frame} --out {output}"
```

### Adding More Powerful PCs to the Same Cluster

Copy `holy-render.cluster.json` to another powerful PC on the same LAN and run:

```powershell
.\holy-render.exe host --join holy-render.cluster.json
```

The client schedules work across the hosts it can reach that have the required renderer.

---

## Building from Source

```powershell
cargo build --locked --release
# Output: target\release\holy-render.exe
```

### Running the Real Test Suite

```powershell
cargo test --locked --all-targets
# Optional with Blender, FFmpeg and ffprobe installed
cargo test --locked --test live_engines -- --ignored
```

The standard suite covers authentication, cache integrity, worker failover, image reconstruction, multi-process rendering, dashboard access, kit extraction and MCP configuration. The optional tests create disposable scenes and video fixtures, then check the rendered dimensions, frame count, frame rate and container.

---

## License

[MIT](LICENSE)
