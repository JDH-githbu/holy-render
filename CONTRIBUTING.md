# Contributing to Holy Render

Thank you for your interest in contributing to **Holy Render**!

## Development Prerequisites

- Rust 1.80+ (`rustup` / `cargo`)
- Optional for live engine tests: Blender 3.6+ / 4.x and FFmpeg (Holy Render can also auto-download portable copies via `holy-render engines install`).

## Running Tests

Every PR must pass formatting, Clippy lints, and the full real-world test suite:

```powershell
cargo fmt --all -- --check
cargo clippy --all-targets -- -D warnings
cargo test --all-targets
```

## Testing Philosophy

We never mock away core invariants:
- Crypto and wire protocol tests verify real BLAKE3-HMAC handshakes, ChaCha20-Poly1305 AEAD encryption, and tamper/wrong-key rejection.
- Scheduler tests simulate asymmetric fast + slow nodes to verify both collaborative speedup and Speculative Straggler Rescue.
- Image stitching and EXR averaging tests verify pixel-exact / numerical reconstruction.
- Integration tests launch real `holy-render` host and client processes over loopback/LAN sockets, extract real `.zip` agent kits, test live MCP JSON-RPC over stdio, and verify non-destructive JSON/TOML MCP config installation and uninstallation.

## Security Note

Never commit `holy-render.cluster.json`, `host.json`, or exported `holy-render-agent-kit.zip` files—they contain your private LAN cluster authentication token.
