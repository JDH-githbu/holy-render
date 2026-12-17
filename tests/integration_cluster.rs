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
        Some(&client_cfg_path),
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
    assert!(summary1.cas_uploaded_bytes > 0, "first run must upload missing blob");
    assert_eq!(summary1.workers.len(), 2, "must have both host and local workers");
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
    assert!(local_tasks >= 1, "local worker must execute real tasks alongside host");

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
        Some(&client_cfg_path),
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

    // Live WebSocket must stream immediate JSON snapshot
    let (mut ws, _) = connect_async(format!("ws://127.0.0.1:{}/ws", dash_addr.port()))
        .await
        .expect("WebSocket connect must succeed");
    let first_msg = ws.next().await.expect("initial WS message").unwrap();
    let ws_val: serde_json::Value = serde_json::from_str(&first_msg.into_text().unwrap()).unwrap();
    assert_eq!(ws_val["cluster_id"], running.config.cluster.cluster_id);

    // Live /api/export-kit must return a valid downloadable ZIP archive
    let kit_resp = http
        .get(format!("http://127.0.0.1:{}/api/export-kit", dash_addr.port()))
        .send()
        .await
        .unwrap();
    assert_eq!(kit_resp.status(), 200);
    let zip_bytes = kit_resp.bytes().await.unwrap();
    assert!(zip_bytes.starts_with(b"PK"), "/api/export-kit must serve a valid ZIP file");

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
        Some(&cfg_path),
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
    assert_eq!(summary.workers.len(), 3, "must connect to BOTH hosts + local worker");
    assert_eq!(summary.total_tasks, 9);
    let total_completed: usize = summary.workers.iter().map(|w| w.tasks_completed).sum();
    assert_eq!(total_completed, 9);
    let active_workers = summary.workers.iter().filter(|w| w.tasks_completed > 0).count();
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
        if cfg!(windows) { "holy-render.exe" } else { "holy-render" },
        "holy-render.cluster.json",
        "AGENT.md",
        "AGENTS.md",
        "CLAUDE.md",
        "SKILL.md",
        "mcp-config.json",
        "Setup-AI-Agent.bat",
        "Check-Connection.bat",
        "Start-Host.bat",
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
    let resp_lines: Vec<serde_json::Value> = stdout_str
        .lines()
        .filter(|l| !l.trim().is_empty())
        .map(|l| serde_json::from_str(l).expect("valid JSON-RPC line"))
        .collect();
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
