# Holy Render 0.1.6 audit

Reviewed on 18 December 2026 against [v0.1.5](https://github.com/JDH-githbu/holy-render/tree/v0.1.5) (`ade0e03`). The review covered the Rust library and executable, embedded dashboard, Blender driver, generated kit, IDE setup, dependency lockfile, release templates and automated tests.

## Upgrading

1. Finish active jobs and stop the old host before starting the new binary. Replace the client and host executables. The Linux x64 build requires glibc 2.39 or newer. Building from source with the locked dependencies requires Rust 1.89 or newer.
2. **If untrusted users could access an older LAN dashboard, rotate the cluster key.** Anyone with access to that page could obtain the token for exporting a private kit. A binary upgrade keeps existing credentials. Securely move the old `host.json` out of the application data directory while the host is stopped. Start a fresh cluster with `holy-render host --no-custom-commands`, restore any required resource limits, then join other hosts with the new cluster file. Replace old client configurations and kits, including copies in `clusters/`. Do not reuse the previous token.
3. For an ordinary upgrade on a trusted network, retain the existing configuration. Export a new kit to distribute the updated client. The wire protocol remains version 1. Run `holy-render connect --verify --json` on each client.
4. To check a release asset, compare its SHA-256 with the corresponding line in `SHA256SUMS`. On Windows use `Get-FileHash .\holy-render-windows-x64.exe -Algorithm SHA256`. On Linux run `sha256sum holy-render-linux-x64` and grant execution permission with `chmod +x holy-render-linux-x64`.

## Findings and changes

| Priority | Observed behavior or code defect | Change and verification |
| --- | --- | --- |
| High | The LAN dashboard embedded its administrative token. The browser also put the token in a download URL. | Require a loopback peer and local authority for administration. The UI sends the token in a header. Cross-origin browser requests are rejected and responses use `no-store`. HTTP and WebSocket tests check access and telemetry. |
| High | A second host could remove active work before failing to bind, and a failed join could rewrite pairing settings. | Bind first, lock the work and cache roots and persist the configuration after successful startup. Preserve existing host policy when joining. Test both a busy port and a shared directory. |
| High | Directory sync could send private pairing files and staging data. Manifests could include ambiguous Windows filenames. | Filter generated files, pairing files and backups while traversing the project. Reject alternate streams, control characters, reserved device names and ambiguous path components. Test nested project directories and Unicode names. |
| High | Replacement failures could destroy previous downloads, engine installs, settings or outputs. Concurrent uploads could double-count the same blob. | Use sibling staging files, verify downloads before replacement and check required executables in the extracted directory. Serialize cache commits and eviction. Test bad hashes, incomplete archives and eight simultaneous commits. |
| High | Several RustSec advisories covered the locked ZIP library. | Upgrade `zip` from 2.6.1 to 9.10.0, reject archive links, avoid overwriting duplicate entries and strip special Unix permissions. Replace `chrono` with `jiff`. The project uses its own extractor. A dependency advisory alone does not establish that the affected code ran in this application. |
| Medium | A dropped host left a pending cache check waiting for a 30-second timeout. Probe workspaces could collide and disconnected jobs could stay on the dashboard. | Stop the connection writer, release pending requests, isolate workspaces, coordinate shutdown and clear job state. Test failover with a real authenticated peer disconnecting during sync. |
| Medium | Empty and Unicode frame expressions could panic. Limits at the upper end of the signed integer range could overflow. | Parse character boundaries, count ranges with wider integers and deduplicate frames. Cap expansion at one million frames per request. Test negative frames, malformed expressions and integer boundaries. |
| Medium | Blender applied the scene scale twice to explicit dimensions. Packed staging paths conflicted with explicit project roots. Some EXR outputs could lose information through PNG tiles. | Honor final pixel dimensions and preserve the other axis. Use the original relative path with `--sync-dir`. Preserve linear EXR and avoid splitting multilayer images. Update Blender 5 compositor handling and disable automatic embedded script execution. |
| Medium | A three-frame 30 fps sequence became four frames at 25 fps. A silent WebM output contained MP4 bytes. | Assign an explicit still-image time base and omit the extra final frame. Select VP9 and WebM intermediates for automatic WebM encoding. Probe real outputs and count decoded frames. |
| Medium | JSONC settings could corrupt non-ASCII text. Invalid TOML shapes could panic. MCP retained completed request handles and numeric casts could wrap. | Preserve UTF-8 string content, reject malformed settings before replacing them, reap completed requests and validate integer ranges. Tests cover Cyrillic, emoji, malformed input and JSON-RPC errors. |
| Maintenance | The advertised Rust 1.80 minimum was below the locked dependency requirements. Cached builds could report a stale Git revision. The Linux kit test expected Windows launchers. | Declare Rust 1.89, track the Git ref from the build script, check platform-specific kit contents and correlate concurrent MCP responses by ID. |

## Validation

- The baseline passed 29 tests. The original source failed `cargo fmt --all -- --check` and strict Clippy on Windows.
- The release suite contains 40 standard tests plus two opt-in live engine tests. The standard suite ran on Windows x64 with Rust 1.100.1 and Ubuntu 26.04 x64 under WSL with Rust 1.89.0. Strict Clippy ran on both.
- Windows live tests used Blender 5.3.1 on CPU, FFmpeg 9.1 and ffprobe. A scene at 50% scale produced three 96×72 frames at 30 fps. Tile and sample splitting produced 96×56 images when only the width was overridden. The original scene was byte-identical after rendering.
- A 9.1-second synthetic clip encoded in two segments over an authenticated loopback connection retained all 273 frames in MP4 and WebM. A separate single-worker WebM check verified VP9.
- `cargo audit` reported zero known vulnerabilities for the final lockfile and one maintenance warning. [RustSec reports that bincode is unmaintained](https://rustsec.org/advisories/RUSTSEC-2025-0141.html). Version 1.3.3 remains for protocol compatibility. A fixed wire fixture, handshake tests and tamper rejection tests cover the existing encoding. Replacing it requires a reviewed compatibility plan.

Run the commands in [CONTRIBUTING.md](../CONTRIBUTING.md) to reproduce the checks. The workflow examples in `docs/workflows/` are inactive.

## Remaining limits

- Only share kits with trusted peers. Custom commands run under the host account by default. Disabling them restricts accepted tasks, but media processing still runs outside a sandbox. The read-only LAN dashboard exposes telemetry, previews and logs over HTTP.
- The sync filter covers known generated and pairing files. It cannot recognize every private project asset. Inspect the chosen directory before sharing it.
- JSONC settings are written as formatted JSON. The original backup retains comments. On a coordinator without Blender, sample finalization uses an approximate Rust tone mapper without Blender denoising.
- The runs did not exercise separate physical PCs, mesh VPN relays, vendor GPU backends, elevated firewall changes, third-party commercial renderers or installation into a user's real IDE. Installation tests use temporary settings and local HTTP/ZIP fixtures. No production cluster credentials or private kit belong in a release.
