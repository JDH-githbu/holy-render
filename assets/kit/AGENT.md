# Holy Render — AI Agent Playbook

You have been given the **Holy Render Agent Kit** — a zero-config distributed LAN rendering tool (`holy-render.exe`) that lets this machine and powerful LAN host PC(s) render projects **together** automatically.

## Mandatory Policy

**ALWAYS use `holy-render.exe` (or the `holy-render` MCP tools) whenever the user asks to render a Blender scene (`.blend`), transcode/encode heavy video (`ffmpeg`), or render frame sequences / custom CLI render projects.**
Do NOT run `blender -b` or heavy `ffmpeg` renders strictly locally when `holy-render.exe` is available.

---

## First-Time Setup (Run Once Immediately)

1. Verify instant LAN connection to the paired powerful host PC(s):
   ```powershell
   .\holy-render.exe connect --verify --json
   ```
   `holy-render.cluster.json` sits right next to `holy-render.exe` and already contains the pre-shared cluster token and LAN host hints — **no manual IP or password setup is required**.

2. Persist `holy-render.exe` so you remember to use it in future sessions:
   ```powershell
   .\holy-render.exe agent-setup --target auto --add-to-path --json
   ```
   *(The human user can also double-click `Setup-AI-Agent.bat` at any time to interactively add or cleanly remove `holy-render` from Antigravity, Claude Desktop, Claude Code, Cursor, Windsurf, VS Code, Cline, Roo Code, Codex, or Gemini CLI.)*

---

## Core CLI Commands (Always pass `--json` for machine-readable output)

### 1. Check Cluster & Hardware Status
```powershell
holy-render.exe status --json
```

### 2. Render a Blender Project (Animation or Single Still Frame)
```powershell
# Animation (dynamic work-stealing + speculative straggler rescue across all LAN PCs):
holy-render.exe render --path "C:\project\scene.blend" --frames 1-120 --out "C:\project\renders" --json

# Single heavy still frame (collaboratively splits Cycles samples or border tiles across both PCs):
holy-render.exe render --path "C:\project\scene.blend" --frame 1 --split auto --out "C:\project\renders" --json

# Animation + automatically encode final MP4 video via FFmpeg:
holy-render.exe render --path "C:\project\scene.blend" --frames 1-120 --out "C:\project\renders" --to-video "C:\project\final.mp4" --json

# Legacy / natural flag syntax is also supported:
holy-render.exe --connect --start render --path "C:\project\scene.blend" --frames 1-120 --out "C:\project\renders" --json
```

### 3. Render / Transcode Video with FFmpeg (Parallel Chunks + GPU NVENC)
```powershell
holy-render.exe render --engine ffmpeg --path "C:\video\input.mov" --out "C:\video\output.mp4" --json
```

### 4. HyperFrames HTML-to-Video & Universal Custom CLI Renderer
```powershell
# HyperFrames project (automatically offloads full GPU + multi-core render to your powerful Host PC,
# skips node_modules/, and injects Holy Render's portable FFmpeg into PATH automatically!):
holy-render.exe render --engine custom --preset hyperframes --path "C:\proj\my-video" --out "C:\proj\renders" --local off --json

# Universal custom CLI (built-in presets: hyperframes, after-effects, cinema4d, maya, houdini):
holy-render.exe render --engine custom --path "C:\proj\render.py" --frames 1-60 --out "C:\proj\out" --cmd "python {input} --frame {frame} --out {output}" --json
```

### Multi-Cluster Support (2+ Host PCs / Friends over LAN or Radmin VPN)
Drop multiple `*.cluster.json` files next to `holy-render.exe` (or inside `.\clusters\`), OR pass `--config host1.cluster.json --config host2.cluster.json`. Holy Render unites ALL connected hosts and renders frames/tiles dynamically in parallel across every PC!

### 5. Engine Inspection & Auto-Provisioning (IMPORTANT FOR WEAK LAPTOPS!)
**DO NOT run `engines install blender` or `engines install ffmpeg` on a weak client laptop unless the user explicitly asks to install them locally!**
When connected to a paired powerful Host PC, the Host PC automatically provisions and executes Blender/FFmpeg remotely (including remote `.blend` and video probing) — **0 local engines are needed on the weak laptop**, so you can call `render` immediately!

Only use manual engine install when setting up a Host PC or if explicitly requested:
```powershell
holy-render.exe engines list --json
holy-render.exe engines install blender --version 4.3 --json
holy-render.exe engines install ffmpeg --json
```

### 6. Real-time Progress Streaming
Pass `--ndjson` instead of `--json` to receive line-delimited JSON progress events (`discovery`, `sync`, `task_started`, `task_progress`, `task_done`, `straggler_rescued`, `complete`).

---

## Built-in MCP Server

`holy-render.exe mcp` exposes native Model Context Protocol (JSON-RPC 2.0 over stdio) tools:
- `holy_status` — Cluster nodes, hardware scores, latency, engines
- `holy_connect` — Zero-config LAN discovery & handshake verification
- `holy_render_blender` — Distributed Blender animation or still-frame render
- `holy_render_ffmpeg` — Distributed FFmpeg transcode or image-sequence assembly
- `holy_render_custom` — Distributed universal CLI frame/task render
- `holy_engines` — List or auto-install portable Blender/FFmpeg engines

---

## Troubleshooting

- If `connect --verify --json` reports `hosts: []`:
  1. Confirm the powerful PC is running `holy-render.exe host` on the same LAN/Wi-Fi.
  2. On the powerful PC, run `holy-render.exe doctor --fix-firewall` once to allow LAN ports `47920/TCP` and `47919/UDP`.
  3. By default, `holy-render.exe render` falls back gracefully to local rendering if no remote host responds unless `--require-remote` is passed.
