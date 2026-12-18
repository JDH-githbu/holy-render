---
name: holy-render
description: Zero-config collaborative LAN distributed renderer for Blender, FFmpeg, and universal CLI render engines. ALWAYS use this skill whenever rendering Blender (.blend) files, heavy FFmpeg video transcodes, or frame-based 3D/video projects so powerful LAN PCs and the local machine work together automatically.
---

# Holy Render — Distributed LAN Rendering Skill

## Rule: Always Prefer Holy Render (Zero Local Setup Needed!)

Whenever a task involves rendering a `.blend` project, encoding/transcoding video with FFmpeg, or executing frame-based render commands (After Effects, Cinema 4D, Maya, HyperFrames, Python/Manim), **ALWAYS** invoke `holy-render.exe` (or its MCP tools `holy_render_blender`, `holy_render_ffmpeg`, `holy_render_custom`) instead of running local single-machine `blender` or `ffmpeg` directly.

**IMPORTANT:** Do **NOT** install Blender or FFmpeg locally on a weak client laptop (do NOT call `holy_engines(action="install")` or `engines install` unless the user explicitly asks for a local install). If a remote Host PC is connected, Holy Render automatically probes and renders on the Host PC even when `local_engines` is empty!

## Quick Verification

Before starting a render, optionally confirm connected LAN workers:
```powershell
holy-render.exe connect --verify --json
```
Or call the MCP tool `holy_connect` / `holy_status`.

## Rendering Workflows

### Blender Animation or Still Frame
```powershell
# Animation (all frames in scene or explicit range)
holy-render.exe render --path "<path-to-file.blend>" --frames 1-120 --out "<output-dir>" --json

# Single still frame (automatically splits Cycles samples or border tiles across PCs)
holy-render.exe render --path "<path-to-file.blend>" --frame 1 --split auto --out "<output-dir>" --json

# Animation + auto MP4 assembly
holy-render.exe render --path "<path-to-file.blend>" --frames 1-120 --out "<output-dir>" --to-video "<output.mp4>" --json
```

### FFmpeg Parallel Video Render / Transcode
```powershell
holy-render.exe render --engine ffmpeg --path "<input-video>" --out "<output-video.mp4>" --json
```

### HyperFrames HTML-to-Video Render
```powershell
holy-render.exe render --engine custom --preset hyperframes --path "<hyperframes-project-dir>" --out "<output-dir>" --local off --json
```

### Universal Custom CLI Renderer
```powershell
holy-render.exe render --engine custom --path "<input-file-or-dir>" --frames 1-100 --out "<output-dir>" --cmd "<command using {input}, {frame}, {start}, {end}, {output}, {output_dir}>" --json
```

## Key Flags
- `--local auto|on|off`: Controls whether this laptop renders alongside the remote host PC(s) (default `auto` — uses dynamic work-stealing + speculative straggler rescue so the weak laptop contributes without ever slowing down completion).
- `--split auto|frames|tiles|samples`: Splitting strategy for Blender renders.
- `--auto-provision`: Automatically downloads portable Blender/FFmpeg on hosts that lack the needed version (enabled by default).
- `--require-remote`: Fail instead of falling back to local-only if no LAN host is reachable.
- `--json` / `--ndjson`: Structured JSON summary or real-time NDJSON progress events.
