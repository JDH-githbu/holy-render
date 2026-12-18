use std::fs;
use std::path::PathBuf;
use std::process::Stdio;

use futures_util::StreamExt;
use holy_render::client::{run_distributed_render, RenderOptions};
use holy_render::config::{ClusterConfig, HostConfig, CLUSTER_CONFIG_FILENAME};
use holy_render::engines::provision::extract_zip_archive;
use holy_render::engines::{LocalMode, SplitMode};
use holy_render::host::{start_host_daemon, HostRuntimeOptions};
use holy_render::kit::build_agent_kit_bytes_with_exe;
use tokio::io::AsyncWriteExt;
use tokio::process::Command;
use tokio_tungstenite::connect_async;

fn custom_render_cmd() -> String {
    if cfg!(windows) {
        // Real command that reads the synced project file and writes its content + frame number
        r#"powershell -NoProfile -Command "$c = Get-Content -Raw '{input}'; Set-Content -Path '{output}' -Value ('FRAME={frame}|DATA=' + $c.Trim())""#.to_string()
    } else {
        r#"sh -c 'printf "FRAME={frame}|DATA=%s\n" "$(cat "{input}")" > "{output}"'"#.to_string()
    }
}

#[tokio::test]
async fn e2e_collaborative_render_and_cas_dedup_over_real_encrypted_tcp() {
    let tmp = tempfile::tempdir().unwrap();
    let mut cluster = ClusterConfig::new_random(0, 0);
    cluster.host_hints.clear();

    let host_cfg = HostConfig {
        cluster,
        dashboard_port: 0,
        cas_limit_gb: 1,
        auto_provision_engines: false,
        allow_custom_commands: true,
        dashboard_bind_lan: false,
        max_concurrent_tasks: 1,
    };

    let running = start_host_daemon(HostRuntimeOptions {
        config: host_cfg,
        cas_root: Some(tmp.path().join("host_cas")),
        work_root: Some(tmp.path().join("host_work")),
        enable_discovery: false,
        enable_dashboard: true,
    })
    .await
    .unwrap();

    // Write client cluster config pointing to live host TCP port
    let mut client_cluster = running.config.cluster.clone();
    client_cluster.host_hints = vec![format!("127.0.0.1:{}", running.tcp_addr.port())];
    let client_cfg_path = tmp.path().join(CLUSTER_CONFIG_FILENAME);
    client_cluster.save_to(&client_cfg_path).unwrap();

    // Create real input project asset
    let input_file = tmp.path().join("project_scene.txt");
    let big_body = format!("HOLY-SCENE-{}", "XYZ123".repeat(400));
    fs::write(&input_file, &big_body).unwrap();

    let out_dir_1 = tmp.path().join("out_run1");
    let summary1 = run_distributed_render(
        std::slice::from_ref(&client_cfg_path),
        RenderOptions {
            path: input_file.clone(),
            sync_dir: None,
            out_dir: out_dir_1.clone(),
            engine: Some("custom".into()),
            frames: Some("1-6".into()),
            split_mode: SplitMode::Frames,
            local_mode: LocalMode::On,
            samples: None,
            device: "auto".into(),
            format: Some("txt".into()),
            res_x: None,
            res_y: None,
            to_video: None,
            fps: None,
            ffmpeg_codec: "auto".into(),
            crf: 20,
            custom_cmd: Some(custom_render_cmd()),
            custom_preset: None,
            auto_provision: false,
            pack_assets: false,
            require_remote: true,
            timeout_secs: 4,
            explicit_hosts: Vec::new(),
            ndjson_progress: false,
        },
    )
    .await
    .expect("first distributed render must succeed");

    assert!(summary1.ok);
    assert_eq!(summary1.total_tasks, 6);
    assert_eq!(summary1.output_files.len(), 6);
    assert!(
        summary1.cas_uploaded_bytes > 0,
        "first run must upload missing blob"
    );
    assert_eq!(
        summary1.workers.len(),
        2,
        "must have both host and local workers"
    );
    let host_tasks = summary1
        .workers
        .iter()
        .find(|w| w.role == "host")
        .unwrap()
        .tasks_completed;
    let local_tasks = summary1
        .workers
        .iter()
        .find(|w| w.role == "local")
        .unwrap()
        .tasks_completed;
    assert_eq!(host_tasks + local_tasks, 6);
    assert!(host_tasks >= 1, "remote host must execute real tasks");
    assert!(
        local_tasks >= 1,
        "local worker must execute real tasks alongside host"
    );

    // Verify exact contents of all 6 rendered outputs
    for f in 1..=6 {
        let p = out_dir_1.join(format!("frame_{f:04}.txt"));
        let txt = fs::read_to_string(&p).expect("rendered output file must exist");
        assert!(
            txt.contains(&format!("FRAME={f}|DATA=HOLY-SCENE-")),
            "unexpected output content in {}: {txt}",
            p.display()
        );
    }

    // Second render with unchanged asset MUST achieve 100% BLAKE3 CAS cache hit (0 uploaded bytes!)
    let out_dir_2 = tmp.path().join("out_run2");
    let summary2 = run_distributed_render(
        std::slice::from_ref(&client_cfg_path),
        RenderOptions {
            path: input_file.clone(),
            sync_dir: None,
            out_dir: out_dir_2,
            engine: Some("custom".into()),
            frames: Some("1-2".into()),
            split_mode: SplitMode::Frames,
            local_mode: LocalMode::Off,
            samples: None,
            device: "auto".into(),
            format: Some("txt".into()),
            res_x: None,
            res_y: None,
            to_video: None,
            fps: None,
            ffmpeg_codec: "auto".into(),
            crf: 20,
            custom_cmd: Some(custom_render_cmd()),
            custom_preset: None,
            auto_provision: false,
            pack_assets: false,
            require_remote: true,
            timeout_secs: 4,
            explicit_hosts: Vec::new(),
            ndjson_progress: false,
        },
    )
    .await
    .expect("second cached render must succeed");

    assert_eq!(
        summary2.cas_uploaded_bytes, 0,
        "second run with identical asset must upload 0 bytes thanks to BLAKE3 CAS!"
    );
    assert!(summary2.cas_saved_bytes >= big_body.len() as u64);

    // Verify embedded Web Dashboard HTTP endpoints + live WebSocket telemetry!
    let dash_addr = running.dashboard_addr.expect("dashboard must be running");
    let http = reqwest::Client::new();

    let html = http
        .get(format!("http://127.0.0.1:{}/", dash_addr.port()))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(html.contains("Holy Render"));
    assert!(html.contains(running.hub.token()));
    assert!(!html.contains("?token="));
    let dashboard = format!("http://127.0.0.1:{}", dash_addr.port());
    let lan = http
        .get(&dashboard)
        .header("host", "render-host.local")
        .send()
        .await
        .unwrap();
    assert_eq!(lan.headers()["cache-control"], "no-store");
    assert!(!lan.text().await.unwrap().contains(running.hub.token()));
    let forbidden = http
        .get(format!("{dashboard}/api/export-kit"))
        .header("host", "render-host.local")
        .header("x-holy-token", running.hub.token())
        .send()
        .await
        .unwrap();
    assert_eq!(forbidden.status(), 403);
    let cross_origin = http
        .get(format!("{dashboard}/ws"))
        .header("origin", "https://other.invalid")
        .send()
        .await
        .unwrap();
    assert_eq!(cross_origin.status(), 403);

    let status_json: serde_json::Value = http
        .get(format!("http://127.0.0.1:{}/api/status", dash_addr.port()))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(status_json["cluster_id"], running.config.cluster.cluster_id);
    assert!(status_json["total_tasks_served"].as_u64().unwrap() >= 3);

    // Live WebSocket must stream lightweight JSON snapshot (no multi-MB base64 preview inside WS!)
    let (mut ws, _) = connect_async(format!("ws://127.0.0.1:{}/ws", dash_addr.port()))
        .await
        .expect("WebSocket connect must succeed");
    let first_msg = ws.next().await.expect("initial WS message").unwrap();
    let ws_val: serde_json::Value = serde_json::from_str(&first_msg.into_text().unwrap()).unwrap();
    assert_eq!(ws_val["cluster_id"], running.config.cluster.cluster_id);
    assert!(ws_val.get("latest_preview_b64").is_none());
    assert!(ws_val.get("latest_preview_version").is_some());

    // Security: /api/export-kit and /api/engines/install MUST return 403 Forbidden without token!
    let unauth_kit = http
        .get(format!(
            "http://127.0.0.1:{}/api/export-kit",
            dash_addr.port()
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(
        unauth_kit.status(),
        403,
        "/api/export-kit must reject unauthenticated requests"
    );

    let unauth_install = http
        .post(format!(
            "http://127.0.0.1:{}/api/engines/install",
            dash_addr.port()
        ))
        .json(&serde_json::json!({ "engine": "ffmpeg" }))
        .send()
        .await
        .unwrap();
    assert_eq!(
        unauth_install.status(),
        403,
        "POST /api/engines/install must reject CSRF/unauthenticated requests"
    );

    // With valid per-session dashboard token, /api/export-kit serves a valid ZIP
    let kit_resp = http
        .get(format!(
            "http://127.0.0.1:{}/api/export-kit?token={}",
            dash_addr.port(),
            running.hub.token()
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(kit_resp.status(), 200);
    let zip_bytes = kit_resp.bytes().await.unwrap();
    assert!(
        zip_bytes.starts_with(b"PK"),
        "/api/export-kit must serve a valid ZIP file"
    );

    // Verify /api/preview serves PNG bytes after preview update without bloating WS
    running
        .hub
        .set_preview_png(vec![0x89, b'P', b'N', b'G'], "Frame 1".into())
        .await;
    let prev_resp = http
        .get(format!("http://127.0.0.1:{}/api/preview", dash_addr.port()))
        .send()
        .await
        .unwrap();
    assert_eq!(prev_resp.status(), 200);
    assert_eq!(
        prev_resp.bytes().await.unwrap().as_ref(),
        &[0x89, b'P', b'N', b'G']
    );

    running.shutdown();
}

#[tokio::test]
async fn e2e_udp_lan_discovery_finds_host_with_zero_ip_hints() {
    use holy_render::discovery::discover_and_connect_hosts;
    use holy_render::hardware::NodeHardware;
    use std::time::Duration;

    let tmp = tempfile::tempdir().unwrap();
    // Pick a free UDP port for isolated discovery test
    let probe_sock = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    let discovery_port = probe_sock.local_addr().unwrap().port();
    drop(probe_sock);

    let mut cluster = ClusterConfig::new_random(0, discovery_port);
    cluster.host_hints.clear();

    let host_cfg = HostConfig {
        cluster,
        dashboard_port: 0,
        cas_limit_gb: 1,
        auto_provision_engines: false,
        allow_custom_commands: true,
        dashboard_bind_lan: false,
        max_concurrent_tasks: 1,
    };

    let running = start_host_daemon(HostRuntimeOptions {
        config: host_cfg,
        cas_root: Some(tmp.path().join("cas")),
        work_root: Some(tmp.path().join("work")),
        enable_discovery: true,
        enable_dashboard: false,
    })
    .await
    .unwrap();

    // Give UDP listener a tiny moment to finish binding
    tokio::time::sleep(Duration::from_millis(80)).await;

    // Client has ZERO IP hints — MUST find host purely via signed UDP discovery!
    let mut blind_client_cluster = running.config.cluster.clone();
    blind_client_cluster.host_hints.clear();

    let hw = NodeHardware::probe();
    let conns = discover_and_connect_hosts(
        &blind_client_cluster,
        "blind-laptop",
        &hw,
        Duration::from_secs(3),
        &[],
    )
    .await
    .unwrap();

    assert_eq!(
        conns.len(),
        1,
        "signed UDP discovery must locate host with empty host_hints"
    );
    assert_eq!(conns[0].host.host_id, running.host_id);
    assert!(
        conns[0].host.discovered_via.starts_with("udp"),
        "expected udp discovery, got {}",
        conns[0].host.discovered_via
    );

    running.shutdown();
}

#[tokio::test]
async fn e2e_multi_host_n_to_n_cluster_collaborative_render() {
    // Prove ANY users can unite 2+ Host PCs + 1 Client PC (3 nodes total) in one cluster!
    let tmp = tempfile::tempdir().unwrap();
    let mut base_cluster = ClusterConfig::new_random(0, 0);
    base_cluster.host_hints.clear();

    let host_a = start_host_daemon(HostRuntimeOptions {
        config: HostConfig {
            cluster: base_cluster.clone(),
            dashboard_port: 0,
            cas_limit_gb: 1,
            auto_provision_engines: false,
            allow_custom_commands: true,
            dashboard_bind_lan: false,
            max_concurrent_tasks: 1,
        },
        cas_root: Some(tmp.path().join("cas_a")),
        work_root: Some(tmp.path().join("work_a")),
        enable_discovery: false,
        enable_dashboard: false,
    })
    .await
    .unwrap();

    // Host B joins the SAME cluster_id + auth_token (equivalent to `holy-render host --join`)
    let host_b = start_host_daemon(HostRuntimeOptions {
        config: HostConfig {
            cluster: base_cluster.clone(),
            dashboard_port: 0,
            cas_limit_gb: 1,
            auto_provision_engines: false,
            allow_custom_commands: true,
            dashboard_bind_lan: false,
            max_concurrent_tasks: 1,
        },
        cas_root: Some(tmp.path().join("cas_b")),
        work_root: Some(tmp.path().join("work_b")),
        enable_discovery: false,
        enable_dashboard: false,
    })
    .await
    .unwrap();

    assert_ne!(host_a.host_id, host_b.host_id);

    let mut client_cluster = base_cluster.clone();
    client_cluster.host_hints = vec![
        format!("127.0.0.1:{}", host_a.tcp_addr.port()),
        format!("127.0.0.1:{}", host_b.tcp_addr.port()),
    ];
    let cfg_path = tmp.path().join(CLUSTER_CONFIG_FILENAME);
    client_cluster.save_to(&cfg_path).unwrap();

    let proj = tmp.path().join("multi.txt");
    fs::write(&proj, "MULTI-HOST-CLUSTER").unwrap();
    let out_dir = tmp.path().join("multi_out");

    let summary = run_distributed_render(
        std::slice::from_ref(&cfg_path),
        RenderOptions {
            path: proj,
            sync_dir: None,
            out_dir: out_dir.clone(),
            engine: Some("custom".into()),
            frames: Some("1-9".into()),
            split_mode: SplitMode::Frames,
            local_mode: LocalMode::On,
            samples: None,
            device: "auto".into(),
            format: Some("txt".into()),
            res_x: None,
            res_y: None,
            to_video: None,
            fps: None,
            ffmpeg_codec: "auto".into(),
            crf: 20,
            custom_cmd: Some(custom_render_cmd()),
            custom_preset: None,
            auto_provision: false,
            pack_assets: false,
            require_remote: true,
            timeout_secs: 4,
            explicit_hosts: Vec::new(),
            ndjson_progress: false,
        },
    )
    .await
    .expect("3-node cluster render must succeed");

    assert!(summary.ok);
    assert_eq!(
        summary.workers.len(),
        3,
        "must connect to BOTH hosts + local worker"
    );
    assert_eq!(summary.total_tasks, 9);
    let total_completed: usize = summary.workers.iter().map(|w| w.tasks_completed).sum();
    assert_eq!(total_completed, 9);
    let active_workers = summary
        .workers
        .iter()
        .filter(|w| w.tasks_completed > 0)
        .count();
    assert!(
        active_workers >= 2,
        "multiple nodes in the 3-node cluster must actively render frames"
    );
    for f in 1..=9 {
        let content = fs::read_to_string(out_dir.join(format!("frame_{f:04}.txt"))).unwrap();
        assert!(content.contains(&format!("FRAME={f}|DATA=MULTI-HOST-CLUSTER")));
    }

    host_a.shutdown();
    host_b.shutdown();
}

#[tokio::test]
async fn e2e_real_binary_zip_kit_zero_config_connect_legacy_cli_and_mcp_stdio() {
    let bin_path = PathBuf::from(env!("CARGO_BIN_EXE_holy-render"));
    assert!(bin_path.is_file(), "compiled holy-render binary must exist");

    let tmp = tempfile::tempdir().unwrap();
    let mut cluster = ClusterConfig::new_random(0, 0);
    cluster.host_hints.clear();

    let host_cfg = HostConfig {
        cluster,
        dashboard_port: 0,
        cas_limit_gb: 1,
        auto_provision_engines: false,
        allow_custom_commands: true,
        dashboard_bind_lan: false,
        max_concurrent_tasks: 1,
    };

    let running = start_host_daemon(HostRuntimeOptions {
        config: host_cfg,
        cas_root: Some(tmp.path().join("host_cas")),
        work_root: Some(tmp.path().join("host_work")),
        enable_discovery: false,
        enable_dashboard: true,
    })
    .await
    .unwrap();

    // Update cluster hints with actual loopback port & build real agent kit zip containing the compiled binary!
    let mut export_cluster = running.config.cluster.clone();
    export_cluster.host_hints = vec![format!("127.0.0.1:{}", running.tcp_addr.port())];
    let kit_bytes = build_agent_kit_bytes_with_exe(&export_cluster, &bin_path).unwrap();

    let zip_path = tmp.path().join("holy-render-agent-kit.zip");
    fs::write(&zip_path, &kit_bytes).unwrap();

    // Extract .zip into a completely fresh folder simulating a friend's weak laptop!
    let laptop_dir = tmp.path().join("friend_laptop_extracted");
    extract_zip_archive(&zip_path, &laptop_dir).unwrap();

    for expected_file in [
        if cfg!(windows) {
            "holy-render.exe"
        } else {
            "holy-render"
        },
        "holy-render.cluster.json",
        "AGENT.md",
        "AGENTS.md",
        "CLAUDE.md",
        "SKILL.md",
        "mcp-config.json",
        if cfg!(windows) {
            "Setup-AI-Agent.bat"
        } else {
            "setup-ai-agent.sh"
        },
        if cfg!(windows) {
            "Check-Connection.bat"
        } else {
            "check-connection.sh"
        },
        if cfg!(windows) {
            "Start-Host.bat"
        } else {
            "start-host.sh"
        },
        "README.md",
    ] {
        assert!(
            laptop_dir.join(expected_file).is_file(),
            "missing file in extracted zip kit: {expected_file}"
        );
    }

    let extracted_bin = laptop_dir.join(if cfg!(windows) {
        "holy-render.exe"
    } else {
        "holy-render"
    });

    // 1. Run extracted binary with ZERO config flags — must auto-discover cluster json right next to exe!
    let connect_out = Command::new(&extracted_bin)
        .current_dir(tmp.path()) // intentionally DIFFERENT cwd to prove exe-dir auto-discovery!
        .args(["connect", "--verify", "--json"])
        .output()
        .await
        .expect("run extracted holy-render connect");
    assert!(
        connect_out.status.success(),
        "zero-config connect failed: stdout={} stderr={}",
        String::from_utf8_lossy(&connect_out.stdout),
        String::from_utf8_lossy(&connect_out.stderr)
    );
    let conn_json: serde_json::Value = serde_json::from_slice(&connect_out.stdout).unwrap();
    assert_eq!(conn_json["ok"], true);
    assert_eq!(conn_json["hosts"].as_array().unwrap().len(), 1);

    // 2. Run user's EXACT example CLI syntax (`--conect --start render --path ...`) on the real extracted binary!
    let proj_file = tmp.path().join("mini.txt");
    fs::write(&proj_file, "ZIP-KIT-PAYLOAD").unwrap();
    let out_dir = tmp.path().join("zip_render_out");

    let render_out = Command::new(&extracted_bin)
        .current_dir(tmp.path())
        .args([
            "--conect",
            "--start",
            "render",
            "--engine",
            "custom",
            "--path",
            proj_file.to_str().unwrap(),
            "--frames",
            "1-4",
            "--out",
            out_dir.to_str().unwrap(),
            "--format",
            "txt",
            "--cmd",
            &custom_render_cmd(),
            "--require-remote",
            "--json",
        ])
        .output()
        .await
        .expect("run extracted holy-render legacy CLI render");
    assert!(
        render_out.status.success(),
        "legacy CLI render failed: stdout={} stderr={}",
        String::from_utf8_lossy(&render_out.stdout),
        String::from_utf8_lossy(&render_out.stderr)
    );
    let rjson: serde_json::Value = serde_json::from_slice(&render_out.stdout).unwrap();
    assert_eq!(rjson["ok"], true);
    assert_eq!(rjson["total_tasks"], 4);
    for f in 1..=4 {
        let content = fs::read_to_string(out_dir.join(format!("frame_{f:04}.txt"))).unwrap();
        assert!(content.contains(&format!("FRAME={f}|DATA=ZIP-KIT-PAYLOAD")));
    }

    // 3. Spawn real MCP stdio server from the extracted binary and talk JSON-RPC 2.0 over stdin/stdout!
    let mut mcp_child = Command::new(&extracted_bin)
        .arg("mcp")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn extracted holy-render mcp");

    {
        let stdin = mcp_child.stdin.as_mut().unwrap();
        stdin
            .write_all(
                b"{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"initialize\",\"params\":{\"protocolVersion\":\"2024-11-05\"}}\n\
                  {\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"tools/call\",\"params\":{\"name\":\"holy_connect\",\"arguments\":{\"timeout_secs\":3}}}\n",
            )
            .await
            .unwrap();
        stdin.flush().await.unwrap();
    }
    // Close stdin so MCP exits cleanly after answering both requests
    drop(mcp_child.stdin.take());

    let mcp_out = mcp_child.wait_with_output().await.unwrap();
    assert!(
        mcp_out.status.success(),
        "MCP process exited non-zero: {}",
        String::from_utf8_lossy(&mcp_out.stderr)
    );
    let stdout_str = String::from_utf8_lossy(&mcp_out.stdout);
    let mut resp_lines: Vec<serde_json::Value> = stdout_str
        .lines()
        .filter(|l| !l.trim().is_empty())
        .map(|l| serde_json::from_str(l).expect("valid JSON-RPC line"))
        .collect();
    // MCP requests run concurrently. Correlate responses by ID.
    resp_lines.sort_by_key(|resp| resp["id"].as_u64());
    assert_eq!(resp_lines.len(), 2);
    assert_eq!(resp_lines[0]["id"], 1);
    assert_eq!(resp_lines[0]["result"]["serverInfo"]["name"], "holy-render");
    assert_eq!(resp_lines[1]["id"], 2);
    assert_eq!(resp_lines[1]["result"]["isError"], false);
    assert_eq!(resp_lines[1]["result"]["structuredContent"]["ok"], true);
    assert_eq!(
        resp_lines[1]["result"]["structuredContent"]["hosts"]
            .as_array()
            .unwrap()
            .len(),
        1
    );

    running.shutdown();
}

#[tokio::test]
async fn e2e_large_multichunk_artifact_streaming_and_custom_policy_guard() {
    let tmp = tempfile::tempdir().unwrap();
    let mut cluster = ClusterConfig::new_random(0, 0);
    cluster.host_hints.clear();

    // 1. Host with allow_custom_commands = true streams a 5 MiB incompressible artifact across multiple 2 MiB chunks
    let host_ok = start_host_daemon(HostRuntimeOptions {
        config: HostConfig {
            cluster: cluster.clone(),
            dashboard_port: 0,
            cas_limit_gb: 1,
            auto_provision_engines: false,
            allow_custom_commands: true,
            dashboard_bind_lan: false,
            max_concurrent_tasks: 1,
        },
        cas_root: Some(tmp.path().join("cas_ok")),
        work_root: Some(tmp.path().join("work_ok")),
        enable_discovery: false,
        enable_dashboard: false,
    })
    .await
    .unwrap();

    let mut client_cfg = host_ok.config.cluster.clone();
    client_cfg.host_hints = vec![format!("127.0.0.1:{}", host_ok.tcp_addr.port())];
    let cfg_path = tmp.path().join("ok.cluster.json");
    client_cfg.save_to(&cfg_path).unwrap();

    // Generate 5 MiB incompressible deterministic random bytes as input & copy it out as rendered artifact
    let mut big_payload = vec![0u8; 5 * 1024 * 1024];
    let mut state: u64 = 0x1234_5678_9ABC_DEF0;
    for chunk in big_payload.as_chunks_mut::<8>().0 {
        state = state
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        chunk.copy_from_slice(&state.to_le_bytes());
    }
    let expected_hash = blake3::hash(&big_payload).to_hex().to_string();
    let big_in = tmp.path().join("big_exr.bin");
    fs::write(&big_in, &big_payload).unwrap();

    let copy_cmd = if cfg!(windows) {
        r#"copy /Y "{input}" "{output}""#.to_string()
    } else {
        r#"cp "{input}" "{output}""#.to_string()
    };

    let out_dir = tmp.path().join("big_out");
    let summary = run_distributed_render(
        std::slice::from_ref(&cfg_path),
        RenderOptions {
            path: big_in.clone(),
            sync_dir: None,
            out_dir: out_dir.clone(),
            engine: Some("custom".into()),
            frames: Some("1".into()),
            split_mode: SplitMode::Frames,
            local_mode: LocalMode::Off, // force remote Host to stream 5 MiB artifact back over AEAD TCP!
            samples: None,
            device: "auto".into(),
            format: Some("bin".into()),
            res_x: None,
            res_y: None,
            to_video: None,
            fps: None,
            ffmpeg_codec: "auto".into(),
            crf: 20,
            custom_cmd: Some(copy_cmd.clone()),
            custom_preset: None,
            auto_provision: false,
            pack_assets: false,
            require_remote: true,
            timeout_secs: 4,
            explicit_hosts: Vec::new(),
            ndjson_progress: false,
        },
    )
    .await
    .expect("5 MiB multi-chunk artifact return must succeed");

    assert!(summary.ok);
    let returned_bytes = fs::read(out_dir.join("frame_0001.bin")).unwrap();
    assert_eq!(returned_bytes.len(), big_payload.len());
    assert_eq!(
        blake3::hash(&returned_bytes).to_hex().to_string(),
        expected_hash,
        "multi-chunk streamed artifact must be byte-for-byte identical"
    );
    host_ok.shutdown();

    // 2. Host with allow_custom_commands = false MUST reject TaskPayload::CustomCommand!
    let host_strict = start_host_daemon(HostRuntimeOptions {
        config: HostConfig {
            cluster: ClusterConfig::new_random(0, 0),
            dashboard_port: 0,
            cas_limit_gb: 1,
            auto_provision_engines: false,
            allow_custom_commands: false,
            dashboard_bind_lan: false,
            max_concurrent_tasks: 1,
        },
        cas_root: Some(tmp.path().join("cas_strict")),
        work_root: Some(tmp.path().join("work_strict")),
        enable_discovery: false,
        enable_dashboard: false,
    })
    .await
    .unwrap();

    let mut strict_cfg = host_strict.config.cluster.clone();
    strict_cfg.host_hints = vec![format!("127.0.0.1:{}", host_strict.tcp_addr.port())];
    let strict_cfg_path = tmp.path().join("strict.cluster.json");
    strict_cfg.save_to(&strict_cfg_path).unwrap();

    let err = run_distributed_render(
        std::slice::from_ref(&strict_cfg_path),
        RenderOptions {
            path: big_in,
            sync_dir: None,
            out_dir: tmp.path().join("strict_out"),
            engine: Some("custom".into()),
            frames: Some("1".into()),
            split_mode: SplitMode::Frames,
            local_mode: LocalMode::Off,
            samples: None,
            device: "auto".into(),
            format: Some("bin".into()),
            res_x: None,
            res_y: None,
            to_video: None,
            fps: None,
            ffmpeg_codec: "auto".into(),
            crf: 20,
            custom_cmd: Some(copy_cmd),
            custom_preset: None,
            auto_provision: false,
            pack_assets: false,
            require_remote: true,
            timeout_secs: 4,
            explicit_hosts: Vec::new(),
            ndjson_progress: false,
        },
    )
    .await
    .expect_err("strict host with allow_custom_commands=false must reject custom commands");
    assert!(
        err.to_string().to_lowercase().contains("disabled"),
        "expected policy disabled error, got: {err}"
    );
    host_strict.shutdown();
}

#[tokio::test]
async fn e2e_fast_discovery_ignores_dead_blackhole_hints_and_host_config_keeps_ports() {
    use holy_render::discovery::discover_and_connect_hosts;
    use holy_render::hardware::NodeHardware;
    use std::time::{Duration, Instant};

    let tmp = tempfile::tempdir().unwrap();

    // 1. Verify HostConfig::load_or_init preserves custom ports when CLI overrides are None
    let hc_path = tmp.path().join("host.json");
    let (cfg1, _) =
        HostConfig::load_or_init(Some(&hc_path), Some(48111), Some(48112), Some(48113), None)
            .unwrap();
    assert_eq!(cfg1.cluster.tcp_port, 48111);
    assert_eq!(cfg1.cluster.discovery_port, 48112);
    assert_eq!(cfg1.dashboard_port, 48113);

    let (cfg2, _) = HostConfig::load_or_init(Some(&hc_path), None, None, None, None).unwrap();
    assert_eq!(
        cfg2.cluster.tcp_port, 48111,
        "custom TCP port in host.json must be preserved"
    );
    assert_eq!(
        cfg2.cluster.discovery_port, 48112,
        "custom UDP port in host.json must be preserved"
    );
    assert_eq!(
        cfg2.dashboard_port, 48113,
        "custom dashboard port in host.json must be preserved"
    );

    // 2. Verify discovery connects rapidly even with unreachable blackhole RFC-5737 IPs in host_hints!
    let mut cluster = ClusterConfig::new_random(0, 0);
    cluster.host_hints.clear();
    let running = start_host_daemon(HostRuntimeOptions {
        config: HostConfig {
            cluster,
            dashboard_port: 0,
            cas_limit_gb: 1,
            auto_provision_engines: false,
            allow_custom_commands: true,
            dashboard_bind_lan: false,
            max_concurrent_tasks: 1,
        },
        cas_root: Some(tmp.path().join("cas")),
        work_root: Some(tmp.path().join("work")),
        enable_discovery: false,
        enable_dashboard: false,
    })
    .await
    .unwrap();

    let mut noisy_cluster = running.config.cluster.clone();
    noisy_cluster.host_hints = vec![
        "192.0.2.1:47920".to_string(),    // RFC-5737 blackhole IP (drops SYN)
        "198.51.100.1:47920".to_string(), // RFC-5737 blackhole IP (drops SYN)
        format!("127.0.0.1:{}", running.tcp_addr.port()),
    ];

    let hw = NodeHardware::probe();
    let t0 = Instant::now();
    let conns = discover_and_connect_hosts(
        &noisy_cluster,
        "fast-laptop",
        &hw,
        Duration::from_secs(4),
        &[],
    )
    .await
    .unwrap();
    let elapsed_ms = t0.elapsed().as_millis();

    assert_eq!(conns.len(), 1);
    assert!(
        elapsed_ms < 700,
        "discovery stalled for {elapsed_ms}ms on dead hint IPs (should return fast via grace window!)"
    );

    running.shutdown();
}

#[tokio::test]
async fn e2e_parallel_http_range_download_and_fail_closed_sha256() {
    use axum::extract::State;
    use axum::http::{header, HeaderMap, StatusCode};
    use axum::response::IntoResponse;
    use axum::routing::get;
    use axum::Router;
    use holy_render::engines::provision::download_and_verify;
    use sha2::{Digest, Sha256};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    // 5 MiB deterministic payload (> 4 MiB threshold so 8-way parallel HTTP Range download triggers!)
    let mut payload = vec![0u8; 5 * 1024 * 1024];
    for (i, b) in payload.iter_mut().enumerate() {
        *b = ((i.wrapping_mul(31) ^ (i >> 7)) & 0xFF) as u8;
    }
    let expected_sha = hex::encode(Sha256::digest(&payload));

    #[derive(Clone)]
    struct RangeState {
        data: Arc<Vec<u8>>,
        range_hits: Arc<AtomicUsize>,
    }

    async fn handle_head(State(st): State<RangeState>) -> impl IntoResponse {
        (
            StatusCode::OK,
            [
                (header::ACCEPT_RANGES, "bytes".to_string()),
                (header::CONTENT_LENGTH, st.data.len().to_string()),
            ],
        )
    }

    async fn handle_get(State(st): State<RangeState>, headers: HeaderMap) -> impl IntoResponse {
        if let Some(range_hdr) = headers.get(header::RANGE).and_then(|v| v.to_str().ok()) {
            if let Some(spec) = range_hdr.strip_prefix("bytes=") {
                if let Some((a, b)) = spec.split_once('-') {
                    if let (Ok(start), Ok(end)) = (a.parse::<usize>(), b.parse::<usize>()) {
                        st.range_hits.fetch_add(1, Ordering::SeqCst);
                        let end_clamped = end.min(st.data.len() - 1);
                        let slice = st.data[start..=end_clamped].to_vec();
                        return (
                            StatusCode::PARTIAL_CONTENT,
                            [
                                (
                                    header::CONTENT_RANGE,
                                    format!("bytes {start}-{end_clamped}/{}", st.data.len()),
                                ),
                                (header::CONTENT_LENGTH, slice.len().to_string()),
                            ],
                            slice,
                        )
                            .into_response();
                    }
                }
            }
        }
        (StatusCode::OK, (*st.data).clone()).into_response()
    }

    let range_hits = Arc::new(AtomicUsize::new(0));
    let state = RangeState {
        data: Arc::new(payload.clone()),
        range_hits: Arc::clone(&range_hits),
    };

    let app = Router::new()
        .route("/archive.zip", get(handle_get).head(handle_head))
        .with_state(state);

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let url = format!("http://127.0.0.1:{}/archive.zip", addr.port());
    let client = reqwest::Client::new();
    let tmp = tempfile::tempdir().unwrap();

    // 1. Fail-closed when SHA-256 is missing
    let no_sha_dest = tmp.path().join("no_sha.zip");
    assert!(
        download_and_verify(&client, &url, &no_sha_dest, None)
            .await
            .is_err(),
        "download_and_verify must fail closed when expected SHA-256 is missing"
    );

    // 2. Parallel 8-way Range download succeeds and verifies exact SHA-256
    let ok_dest = tmp.path().join("ok.zip");
    download_and_verify(&client, &url, &ok_dest, Some(&expected_sha))
        .await
        .expect("8-way parallel Range download must succeed");
    assert!(
        range_hits.load(Ordering::SeqCst) >= 8,
        "expected >= 8 parallel HTTP Range requests, got {}",
        range_hits.load(Ordering::SeqCst)
    );
    assert_eq!(fs::read(&ok_dest).unwrap(), payload);

    // A failed refresh must not destroy a previously verified download.
    let bad_sha = "0".repeat(64);
    assert!(download_and_verify(&client, &url, &ok_dest, Some(&bad_sha))
        .await
        .is_err());
    assert_eq!(fs::read(&ok_dest).unwrap(), payload);

    // 3. Wrong SHA-256 MUST fail and delete the corrupted file
    let bad_dest = tmp.path().join("bad.zip");
    assert!(
        download_and_verify(&client, &url, &bad_dest, Some(&bad_sha))
            .await
            .is_err()
    );
    assert!(
        !bad_dest.exists(),
        "corrupted download failing SHA-256 must be removed immediately"
    );

    server.abort();
}

#[tokio::test]
async fn e2e_two_independent_clusters_render_collaboratively_in_parallel() {
    // Prove a client can simultaneously connect to TWO completely independent Host clusters
    // (different cluster_id AND different 256-bit auth_token!) + its own local worker!
    let tmp = tempfile::tempdir().unwrap();

    let mut cluster_a = ClusterConfig::new_random(0, 0);
    cluster_a.host_hints.clear();
    let mut cluster_b = ClusterConfig::new_random(0, 0);
    cluster_b.host_hints.clear();
    assert_ne!(cluster_a.cluster_id, cluster_b.cluster_id);
    assert_ne!(cluster_a.auth_token, cluster_b.auth_token);

    let host_a = start_host_daemon(HostRuntimeOptions {
        config: HostConfig {
            cluster: cluster_a,
            dashboard_port: 0,
            cas_limit_gb: 1,
            auto_provision_engines: false,
            allow_custom_commands: true,
            dashboard_bind_lan: false,
            max_concurrent_tasks: 1,
        },
        cas_root: Some(tmp.path().join("cas_ca")),
        work_root: Some(tmp.path().join("work_ca")),
        enable_discovery: false,
        enable_dashboard: false,
    })
    .await
    .unwrap();

    let host_b = start_host_daemon(HostRuntimeOptions {
        config: HostConfig {
            cluster: cluster_b,
            dashboard_port: 0,
            cas_limit_gb: 1,
            auto_provision_engines: false,
            allow_custom_commands: true,
            dashboard_bind_lan: false,
            max_concurrent_tasks: 1,
        },
        cas_root: Some(tmp.path().join("cas_cb")),
        work_root: Some(tmp.path().join("work_cb")),
        enable_discovery: false,
        enable_dashboard: false,
    })
    .await
    .unwrap();

    let mut cfg_a = host_a.config.cluster.clone();
    cfg_a.host_hints = vec![format!("127.0.0.1:{}", host_a.tcp_addr.port())];
    let path_a = tmp.path().join("friend_a.cluster.json");
    cfg_a.save_to(&path_a).unwrap();

    let mut cfg_b = host_b.config.cluster.clone();
    cfg_b.host_hints = vec![format!("127.0.0.1:{}", host_b.tcp_addr.port())];
    let path_b = tmp.path().join("friend_b.cluster.json");
    cfg_b.save_to(&path_b).unwrap();

    let proj = tmp.path().join("dual_cluster.txt");
    fs::write(&proj, "TWO-INDEPENDENT-CLUSTERS").unwrap();
    let out_dir = tmp.path().join("dual_out");

    let summary = run_distributed_render(
        &[path_a, path_b],
        RenderOptions {
            path: proj,
            sync_dir: None,
            out_dir: out_dir.clone(),
            engine: Some("custom".into()),
            frames: Some("1-10".into()),
            split_mode: SplitMode::Frames,
            local_mode: LocalMode::On,
            samples: None,
            device: "auto".into(),
            format: Some("txt".into()),
            res_x: None,
            res_y: None,
            to_video: None,
            fps: None,
            ffmpeg_codec: "auto".into(),
            crf: 20,
            custom_cmd: Some(custom_render_cmd()),
            custom_preset: None,
            auto_provision: false,
            pack_assets: false,
            require_remote: true,
            timeout_secs: 4,
            explicit_hosts: Vec::new(),
            ndjson_progress: false,
        },
    )
    .await
    .expect("dual independent cluster collaborative render must succeed");

    assert!(summary.ok);
    assert_eq!(
        summary.workers.len(),
        3,
        "must unite Host Cluster A + Host Cluster B + Local PC"
    );
    assert_eq!(summary.total_tasks, 10);
    let sum_done: usize = summary.workers.iter().map(|w| w.tasks_completed).sum();
    assert_eq!(sum_done, 10);
    for f in 1..=10 {
        let content = fs::read_to_string(out_dir.join(format!("frame_{f:04}.txt"))).unwrap();
        assert!(content.contains(&format!("FRAME={f}|DATA=TWO-INDEPENDENT-CLUSTERS")));
    }

    host_a.shutdown();
    host_b.shutdown();
}

#[tokio::test]
async fn e2e_two_concurrent_clients_same_host_semaphore_no_dir_collision_and_orphan_cleanup() {
    let tmp = tempfile::tempdir().unwrap();
    let cas_root = tmp.path().join("cas");
    let work_root = tmp.path().join("work");

    // Pre-seed stale orphan task directory & partial blob file simulating a prior SIGKILL crash
    let orphan_task_dir = work_root.join("task-crashed-old-1");
    fs::create_dir_all(&orphan_task_dir).unwrap();
    fs::write(orphan_task_dir.join("leftover.txt"), "stale").unwrap();
    let orphan_part = cas_root.join("ab").join("dead.part-999");
    fs::create_dir_all(orphan_part.parent().unwrap()).unwrap();
    fs::write(&orphan_part, "partial").unwrap();

    let mut cluster = ClusterConfig::new_random(0, 0);
    cluster.host_hints.clear();

    let running = start_host_daemon(HostRuntimeOptions {
        config: HostConfig {
            cluster,
            dashboard_port: 0,
            cas_limit_gb: 1,
            auto_provision_engines: false,
            allow_custom_commands: true,
            dashboard_bind_lan: false,
            max_concurrent_tasks: 1, // enforce strict 1-at-a-time VRAM guard!
        },
        cas_root: Some(cas_root),
        work_root: Some(work_root),
        enable_discovery: false,
        enable_dashboard: false,
    })
    .await
    .unwrap();

    // Verify startup orphan sweep cleaned up both leftovers!
    assert!(
        !orphan_task_dir.exists(),
        "orphan task-* dir must be cleaned on startup"
    );
    assert!(
        !orphan_part.exists(),
        "orphan .part-* blob must be cleaned on startup"
    );

    let mut cfg = running.config.cluster.clone();
    cfg.host_hints = vec![format!("127.0.0.1:{}", running.tcp_addr.port())];
    let cfg_path = tmp.path().join("shared.cluster.json");
    cfg.save_to(&cfg_path).unwrap();

    let in1 = tmp.path().join("client1.txt");
    let in2 = tmp.path().join("client2.txt");
    fs::write(&in1, "CLIENT-ONE-ALPHA").unwrap();
    fs::write(&in2, "CLIENT-TWO-BETA").unwrap();

    let out1 = tmp.path().join("out_c1");
    let out2 = tmp.path().join("out_c2");

    let make_opts = |path: PathBuf, out_dir: PathBuf| RenderOptions {
        path,
        sync_dir: None,
        out_dir,
        engine: Some("custom".into()),
        frames: Some("1-3".into()),
        split_mode: SplitMode::Frames,
        local_mode: LocalMode::Off, // force BOTH clients strictly onto the SAME Host simultaneously!
        samples: None,
        device: "auto".into(),
        format: Some("txt".into()),
        res_x: None,
        res_y: None,
        to_video: None,
        fps: None,
        ffmpeg_codec: "auto".into(),
        crf: 20,
        custom_cmd: Some(custom_render_cmd()),
        custom_preset: None,
        auto_provision: false,
        pack_assets: false,
        require_remote: true,
        timeout_secs: 4,
        explicit_hosts: Vec::new(),
        ndjson_progress: false,
    };

    let (r1, r2) = tokio::join!(
        run_distributed_render(
            std::slice::from_ref(&cfg_path),
            make_opts(in1, out1.clone())
        ),
        run_distributed_render(
            std::slice::from_ref(&cfg_path),
            make_opts(in2, out2.clone())
        ),
    );

    let s1 = r1.expect("concurrent client 1 must succeed without dir collision");
    let s2 = r2.expect("concurrent client 2 must succeed without dir collision");
    assert_eq!(s1.total_tasks, 3);
    assert_eq!(s2.total_tasks, 3);

    for f in 1..=3 {
        let c1 = fs::read_to_string(out1.join(format!("frame_{f:04}.txt"))).unwrap();
        let c2 = fs::read_to_string(out2.join(format!("frame_{f:04}.txt"))).unwrap();
        assert!(c1.contains(&format!("FRAME={f}|DATA=CLIENT-ONE-ALPHA")));
        assert!(c2.contains(&format!("FRAME={f}|DATA=CLIENT-TWO-BETA")));
    }

    running.shutdown();
}

#[tokio::test]
async fn e2e_parallel_range_download_seek_write_and_rejects_range_overflow() {
    use axum::http::{header, HeaderMap, StatusCode};
    use axum::response::IntoResponse;
    use axum::routing::get;
    use axum::Router;
    use holy_render::engines::provision::download_and_verify;
    use sha2::{Digest, Sha256};
    use std::sync::Arc;

    // 6 MiB payload (> 4 MiB threshold so 8-way parallel Range + shared Arc<File> seek_write activates!)
    let mut payload = vec![0u8; 6 * 1024 * 1024];
    for (i, b) in payload.iter_mut().enumerate() {
        *b = ((i * 31 + (i >> 8) * 17) & 0xFF) as u8;
    }
    let expected_sha = {
        let mut h = Sha256::new();
        h.update(&payload);
        hex::encode(h.finalize())
    };
    let payload_arc = Arc::new(payload);

    let p_good = Arc::clone(&payload_arc);
    let p_rogue = Arc::clone(&payload_arc);

    let app = Router::new()
        .route(
            "/good.bin",
            get(move |headers: HeaderMap| {
                let data = Arc::clone(&p_good);
                async move {
                    if let Some(r) = headers.get(header::RANGE).and_then(|v| v.to_str().ok()) {
                        if let Some(spec) = r.strip_prefix("bytes=") {
                            if let Some((a, b)) = spec.split_once('-') {
                                let start: usize = a.parse().unwrap_or(0);
                                let end: usize =
                                    b.parse().unwrap_or(data.len() - 1).min(data.len() - 1);
                                let slice = data[start..=end].to_vec();
                                return (
                                    StatusCode::PARTIAL_CONTENT,
                                    [
                                        (header::ACCEPT_RANGES, "bytes".to_string()),
                                        (header::CONTENT_LENGTH, slice.len().to_string()),
                                    ],
                                    slice,
                                )
                                    .into_response();
                            }
                        }
                    }
                    (
                        StatusCode::OK,
                        [
                            (header::ACCEPT_RANGES, "bytes".to_string()),
                            (header::CONTENT_LENGTH, data.len().to_string()),
                        ],
                        (*data).clone(),
                    )
                        .into_response()
                }
            }),
        )
        .route(
            "/rogue.bin",
            get(move |headers: HeaderMap| {
                let data = Arc::clone(&p_rogue);
                async move {
                    // Rogue server claims 206 Partial Content for a range request, but overflows by returning the ENTIRE 6 MiB!
                    let status = if headers.contains_key(header::RANGE) {
                        StatusCode::PARTIAL_CONTENT
                    } else {
                        StatusCode::OK
                    };
                    (
                        status,
                        [
                            (header::ACCEPT_RANGES, "bytes".to_string()),
                            (header::CONTENT_LENGTH, data.len().to_string()),
                        ],
                        (*data).clone(),
                    )
                        .into_response()
                }
            }),
        );

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let srv = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let http = reqwest::Client::new();
    let tmp = tempfile::tempdir().unwrap();

    // 1. Valid 8-way parallel Range download using shared Arc<File> seek_write must match SHA-256 identically!
    let good_dest = tmp.path().join("good.bin");
    download_and_verify(
        &http,
        &format!("http://{addr}/good.bin"),
        &good_dest,
        Some(&expected_sha),
    )
    .await
    .expect("8-way parallel seek_write download must succeed with matching SHA-256");
    assert_eq!(fs::metadata(&good_dest).unwrap().len(), 6 * 1024 * 1024);

    // 2. Rogue server returning overflow bytes for Range request MUST fail AND delete partial file!
    let rogue_dest = tmp.path().join("rogue.bin");
    let err = download_and_verify(
        &http,
        &format!("http://{addr}/rogue.bin"),
        &rogue_dest,
        Some(&expected_sha),
    )
    .await
    .expect_err("range overflow must be rejected");
    assert!(
        err.to_string().to_lowercase().contains("more bytes")
            || err.to_string().to_lowercase().contains("overflow")
            || err.to_string().to_lowercase().contains("range"),
        "expected range overflow error, got: {err}"
    );
    assert!(
        !rogue_dest.exists(),
        "failed parallel download MUST remove partial destination file"
    );

    srv.abort();
}

#[tokio::test]
async fn e2e_resilient_sync_manifest_and_sticky_dashboard_active_job() {
    use holy_render::crypto::{
        compute_client_proof, compute_host_proof, constant_time_eq, derive_session_keys,
        random_nonce32, read_plain_frame, write_plain_frame, EncryptedReader,
    };
    use holy_render::dashboard::DashboardHub;
    use holy_render::hardware::NodeHardware;
    use holy_render::protocol::{
        bincode_deserialize_bounded, bincode_serialize, HandshakeMsg, WireMsg, MAX_HANDSHAKE_BYTES,
    };

    let tmp = tempfile::tempdir().unwrap();

    // Part A: Verify DashboardHub sticky deterministic active_job + sorted active_jobs
    let dummy_cluster = ClusterConfig::new_random(0, 0);
    let hub = DashboardHub::new(
        dummy_cluster,
        "host-sticky".into(),
        &NodeHardware::probe(),
        Vec::new(),
        0,
    );
    hub.record_task_state(
        "job-beta",
        "custom",
        "Beta",
        2,
        "t1",
        "F1",
        "running",
        Some("H".into()),
        Some("host".into()),
    )
    .await;
    hub.record_task_state(
        "job-alpha",
        "custom",
        "Alpha",
        2,
        "t1",
        "F1",
        "running",
        Some("H".into()),
        Some("host".into()),
    )
    .await;
    {
        let snap = hub.snapshot.read().await;
        // Must stay sticky on `job-beta` (not flicker to `job-alpha`), while `active_jobs` lists both sorted!
        assert_eq!(snap.active_job.as_ref().unwrap().job_id, "job-beta");
        assert_eq!(snap.active_jobs_count, 2);
        let ids: Vec<&str> = snap.active_jobs.iter().map(|j| j.job_id.as_str()).collect();
        assert_eq!(ids, vec!["job-alpha", "job-beta"]);
    }
    hub.clear_active_job("job-beta").await;
    {
        let snap = hub.snapshot.read().await;
        assert_eq!(snap.active_job.as_ref().unwrap().job_id, "job-alpha");
        assert_eq!(snap.active_jobs_count, 1);
    }

    // Part B: Real E2E resilient sync_manifest:
    // Connect to Host A (healthy) + Host B (authenticates cleanly, then drops TCP right when CheckBlobs arrives during sync_manifest!).
    // The distributed render MUST exclude dead Host B and complete cleanly on Host A!
    let mut cluster_a = ClusterConfig::new_random(0, 0);
    cluster_a.host_hints.clear();
    let host_a = start_host_daemon(HostRuntimeOptions {
        config: HostConfig {
            cluster: cluster_a,
            dashboard_port: 0,
            cas_limit_gb: 1,
            auto_provision_engines: false,
            allow_custom_commands: true,
            dashboard_bind_lan: false,
            max_concurrent_tasks: 1,
        },
        cas_root: Some(tmp.path().join("cas_a")),
        work_root: Some(tmp.path().join("work_a")),
        enable_discovery: false,
        enable_dashboard: false,
    })
    .await
    .unwrap();

    // Mock Host B: passes full BLAKE3-HMAC challenge-response, then drops socket on first WireMsg (CheckBlobs)!
    let cluster_b = ClusterConfig::new_random(0, 0);
    let auth_key_b = cluster_b.auth_key().unwrap();
    let cid_b = cluster_b.cluster_id.clone();
    let listener_b = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr_b = listener_b.local_addr().unwrap();
    let mock_b_task = tokio::spawn(async move {
        if let Ok((stream, _)) = listener_b.accept().await {
            let (mut rd, mut wr) = stream.into_split();
            let hello_raw = read_plain_frame(&mut rd).await.unwrap();
            let HandshakeMsg::ClientHello { client_nonce, .. } =
                bincode_deserialize_bounded(&hello_raw, MAX_HANDSHAKE_BYTES).unwrap()
            else {
                return;
            };
            let host_nonce = random_nonce32();
            let host_proof = compute_host_proof(&auth_key_b, &cid_b, &client_nonce, &host_nonce);
            let ch = HandshakeMsg::HostChallenge {
                host_nonce,
                host_proof,
                host_id: "dying-host-b".into(),
                host_hardware: NodeHardware::probe(),
                dashboard_port: 0,
                engines: Vec::new(),
            };
            write_plain_frame(&mut wr, &bincode_serialize(&ch).unwrap())
                .await
                .unwrap();
            let auth_raw = read_plain_frame(&mut rd).await.unwrap();
            let HandshakeMsg::ClientAuth { client_proof } =
                bincode_deserialize_bounded(&auth_raw, MAX_HANDSHAKE_BYTES).unwrap()
            else {
                return;
            };
            let exp = compute_client_proof(&auth_key_b, &cid_b, &host_nonce, &client_nonce);
            assert!(constant_time_eq(&client_proof, &exp));
            write_plain_frame(
                &mut wr,
                &bincode_serialize(&HandshakeMsg::AuthAccepted).unwrap(),
            )
            .await
            .unwrap();
            let (c2h, _) = derive_session_keys(&auth_key_b, &client_nonce, &host_nonce);
            let mut enc_rd = EncryptedReader::new(rd, &c2h);
            // Wait for CheckBlobs from sync_manifest, then drop connection abruptly!
            let _first_msg: Result<WireMsg, _> = enc_rd.recv_msg().await;
            drop(enc_rd);
            drop(wr);
        }
    });

    let mut cfg_a = host_a.config.cluster.clone();
    cfg_a.host_hints = vec![format!("127.0.0.1:{}", host_a.tcp_addr.port())];
    let path_a = tmp.path().join("healthy_a.cluster.json");
    cfg_a.save_to(&path_a).unwrap();

    let mut cfg_b = cluster_b.clone();
    cfg_b.host_hints = vec![format!("127.0.0.1:{}", addr_b.port())];
    let path_b = tmp.path().join("dying_b.cluster.json");
    cfg_b.save_to(&path_b).unwrap();

    let proj = tmp.path().join("resilient.txt");
    fs::write(&proj, "SURVIVE-ONE-DEAD-HOST").unwrap();
    let out_dir = tmp.path().join("resilient_out");

    let summary = tokio::time::timeout(
        std::time::Duration::from_secs(22),
        run_distributed_render(
            &[path_a, path_b],
            RenderOptions {
                path: proj,
                sync_dir: None,
                out_dir: out_dir.clone(),
                engine: Some("custom".into()),
                frames: Some("1-3".into()),
                split_mode: SplitMode::Frames,
                local_mode: LocalMode::Off, // force remote-only so Host A MUST carry the job!
                samples: None,
                device: "auto".into(),
                format: Some("txt".into()),
                res_x: None,
                res_y: None,
                to_video: None,
                fps: None,
                ffmpeg_codec: "auto".into(),
                crf: 20,
                custom_cmd: Some(custom_render_cmd()),
                custom_preset: None,
                auto_provision: false,
                pack_assets: false,
                require_remote: true,
                timeout_secs: 4,
                explicit_hosts: Vec::new(),
                ndjson_progress: false,
            },
        ),
    )
    .await
    .expect("disconnect must wake the CheckBlobs waiter before the 30s RPC timeout")
    .expect("render MUST succeed on healthy Host A even when Host B dies during sync_manifest");

    assert!(summary.ok);
    assert_eq!(
        summary.workers.len(),
        1,
        "only healthy Host A should remain in workers"
    );
    for f in 1..=3 {
        let c = fs::read_to_string(out_dir.join(format!("frame_{f:04}.txt"))).unwrap();
        assert!(c.contains(&format!("FRAME={f}|DATA=SURVIVE-ONE-DEAD-HOST")));
    }

    host_a.shutdown();
    let _ = mock_b_task.await;
}
