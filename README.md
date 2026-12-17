# Holy Render

[![License: MIT](https://img.shields.io/badge/License-MIT-amber.svg)](LICENSE)
[![Rust](https://img.shields.io/badge/Rust-1.80%2B-orange.svg)](Cargo.toml)

**Zero-config collaborative LAN distributed rendering** for **Blender**, **FFmpeg**, and **any CLI renderer** — packaged as a single portable Rust binary (`holy-render.exe`) built for both humans and AI agents.

Drop one `.zip` to a friend, a weak laptop, or an AI agent on your local network, and your powerful PC(s) + their laptop render projects **together** automatically — no manual IP setup, no router config, no firewall popups on the client laptop, and no runtime dependencies.

---

## Why Holy Render?

- **Instant Zero-Config LAN Pairing (< 50 ms)**: Running `holy-render.exe host` on any powerful PC generates a private 256-bit cluster secret and exports a self-contained **`holy-render-agent-kit.zip`**. Connecting uses a 3-layer parallel race: baked LAN hints (< 10 ms) + multi-NIC directed UDP subnet broadcast (safely skipping Windows WSL/Hyper-V virtual adapters & APIPA) + IPv4 multicast.
- **True Asymmetric Collaboration (Powerful PC + Weak Laptop)**:
  - **Dynamic Work-Stealing + Speculative Straggler Rescue**: Both PCs render in parallel, while fast GPU hosts automatically rescue any tail-end frame/tile stuck on a slow laptop (cancelling the slow duplicate on finish). The weak laptop contributes real work while being **mathematically unable to slow down completion**.
  - **Multi-Host N-to-N Clusters**: Connect 1 laptop to 1, 2, or 10 powerful host PCs (`holy-render.exe host --join holy-render.cluster.json`).
- **Multi-Engine Support + Auto-Provisioning**:
  - **Blender**: Animation frame queues, single-frame **Cycles Sample Splitting** (unbiased 32-bit float OpenEXR linear averaging + AgX/Filmic/OIDN finalization — **zero seams**), **Border Tile Splitting** (EEVEE/Workbench/Cycles + lossless stitching), automatic **OptiX/CUDA/HIP GPU activation** on hosts even for CPU-saved `.blend` files, non-destructive `pack_all()`, and optional `--to-video` MP4 assembly.
  - **FFmpeg**: Parallel segmented video transcoding with automatic **NVENC** detection (with seamless `libx264` fallback) and lossless concatenation + original audio muxing.
  - **Universal Custom CLI Engine**: Distribute any frame-based CLI tool (`--cmd "python {input} --frame {frame} --out {output}"`) plus built-in presets for After Effects (`aerender`), Cinema 4D, Maya, Houdini, and HyperFrames.
  - **Auto-Download Portable Engines**: If a host lacks Blender or FFmpeg, Holy Render automatically downloads and SHA256-verifies official portable builds into `%LOCALAPPDATA%\holy-render\engines\`.
- **BLAKE3 Content-Addressed Sync (CAS)**: Deduplicates textures/assets via BLAKE3, streams only missing blobs with zstd compression, and materializes workspaces in O(1) using Windows Hardlinks.
- **Encrypted by Default**: Mutual BLAKE3-HMAC challenge-response authentication + **ChaCha20-Poly1305 AEAD** stream encryption on every byte sent over LAN. Outbound-only client connections mean **zero admin rights and zero firewall setup on client laptops**.
- **Built for AI Agents + Interactive IDE MCP Installer**:
  - Clean subcommands **and** natural agent flags (`holy-render.exe --connect --start render --path scene.blend --frames 1-120 --out ./renders --json`).
  - Built-in **MCP Server** (`holy-render.exe mcp`, JSON-RPC 2.0 over stdio).
  - **`Setup-AI-Agent.bat`** inside the `.zip` kit launches an interactive console wizard to cleanly **install or uninstall** Holy Render MCP + skills + PATH across **Antigravity, Claude Desktop, Claude Code, Cursor, Windsurf, VS Code, Cline, Roo Code, OpenAI Codex CLI, Gemini CLI**, or any custom JSON path (with automatic `.bak` backups and zero impact on other MCP servers).
- **Embedded Live Web Dashboard**: Built directly into `holy-render.exe` (`http://127.0.0.1:47921`, localhost-only by default with per-session token protection on `/api/export-kit` & `/api/engines/install`; pass `--dashboard-lan` to expose on LAN, `--no-custom-commands` for strict Blender/FFmpeg-only hosts) with lightweight WebSocket telemetry, `/api/preview` endpoint, node CPU/RAM/GPU gauges, color-coded tile/frame map, and 1-click `.zip` kit download.

---

## Quick Start

### 1. On Your Powerful PC (Host)

```powershell
# Optional one-time firewall setup on Host PC (allows LocalSubnet TCP 47920 & UDP 47919):
.\holy-render.exe doctor --fix-firewall

# Start Host daemon (launches LAN server, Web Dashboard :47921, and exports holy-render-agent-kit.zip):
.\holy-render.exe host
```

### 2. On Any Weak Laptop / Friend's PC

1. Copy **`holy-render-agent-kit.zip`** (generated next to the host or downloaded from `http://<host>:47921`) to the laptop and extract it.
2. **Option A — Give it to your AI Agent**: Tell your AI agent to use the extracted folder for collaborative LAN rendering. It automatically reads `AGENT.md` / `SKILL.md` / `AGENTS.md` / `CLAUDE.md`.
3. **Option B — Interactive MCP Setup**: Double-click **`Setup-AI-Agent.bat`** to pick your IDE/AI agent and install (or cleanly uninstall) Holy Render MCP & skills.
4. **Option C — Run CLI directly**:

```powershell
# Verify instant connection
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

Clients automatically discover and utilize **all** host PCs in the cluster simultaneously!

---

## Building from Source

```powershell
cargo build --release
# Output: target\release\holy-render.exe
```

### Running the Real Test Suite

```powershell
cargo test --all-targets
```

Tests verify real BLAKE3-HMAC handshakes & ChaCha20-Poly1305 tamper rejection, BLAKE3 CAS deduplication & LRU eviction, asymmetric scheduler speculative straggler rescue & live worker failover, pixel-exact tile stitching, 32-bit OpenEXR linear sample averaging, real multi-process host+client rendering over LAN/loopback, `.zip` kit extraction & zero-config connect, MCP JSON-RPC over stdio, Web Dashboard HTTP/WS + kit download, and non-destructive JSON/TOML IDE MCP install/uninstall.

---

## License

[MIT](LICENSE)
