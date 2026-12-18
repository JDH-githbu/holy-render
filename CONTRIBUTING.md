# Contributing to Holy Render

Thank you for your interest in contributing to **Holy Render**!

## Development Prerequisites

- Rust 1.89+ (`rustup` / `cargo`)
- Optional for live engine tests: Blender 3.6+ / 4.x and FFmpeg (Holy Render can also auto-download portable copies via `holy-render engines install`).

## Running Tests

Every PR must pass formatting, Clippy lints, and the full real-world test suite:

```powershell
cargo fmt --all -- --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked --all-targets
```

For the live engine checks, install Blender, FFmpeg with libx264 and libvpx-vp9, and ffprobe. Run `cargo test --locked --test live_engines -- --ignored`. These tests use temporary directories and disable automatic downloads.

The YAML files under `docs/workflows/` are examples. They do not run automatically on push. Check the release binaries with `doctor --json` and compare the reported Git revision with the release tag.

## Testing Philosophy

We never mock away core invariants:
- Crypto and wire protocol tests verify real keyed BLAKE3 handshakes, ChaCha20-Poly1305 AEAD encryption, and tamper/wrong-key rejection.
- Scheduler tests simulate asymmetric fast + slow nodes to verify both collaborative speedup and Speculative Straggler Rescue.
- Image stitching and EXR averaging tests verify pixel-exact / numerical reconstruction.
- Integration tests launch real `holy-render` host and client processes over loopback/LAN sockets, extract real `.zip` agent kits, test live MCP JSON-RPC over stdio, and verify non-destructive JSON/TOML MCP config installation and uninstallation.

## Security Note

Never commit `holy-render.cluster.json`, `host.json`, or exported `holy-render-agent-kit.zip` files—they contain your private LAN cluster authentication token.
