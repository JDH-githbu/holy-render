use std::fs;
use std::path::{Path, PathBuf};

use holy_render::agent_setup::{install_mcp_json, install_mcp_toml, uninstall_mcp_json};
use holy_render::cas::{
    build_manifest_for_input, compress_bytes_zstd, sanitize_filename, sanitize_relative_path,
    CasStore, StreamingArtifactReceiver, StreamingBlobReceiver,
};
use holy_render::config::{ClusterConfig, HostConfig};
use holy_render::engines::{ffmpeg::sort_frame_paths_numerically, parse_frame_spec};
use holy_render::host::{start_host_daemon, HostRuntimeOptions};
use holy_render::mcp::handle_mcp_request;
use holy_render::protocol::{
    bincode_deserialize_bounded, bincode_serialize, WireMsg, MAX_WIRE_MSG_BYTES,
};
use serde_json::json;

#[test]
fn frame_ranges_handle_unicode_signs_overflow_and_duplicates() {
    for spec in [":2", "файл", "✨-9", "-2147483648-2147483647", "1-1000001"] {
        assert!(parse_frame_spec(spec).is_err(), "{spec}");
    }
    assert_eq!(
        parse_frame_spec("2147483646-2147483647").unwrap(),
        [i32::MAX - 1, i32::MAX]
    );
    assert_eq!(
        parse_frame_spec("2147483646-2147483647:10").unwrap(),
        [i32::MAX - 1]
    );
    assert_eq!(
        parse_frame_spec("-3--1,0,1-3,2-4").unwrap(),
        [-3, -2, -1, 0, 1, 2, 3, 4]
    );
    let mut files = [
        "frame_10000.png",
        "frame_-001.png",
        "frame_0000.png",
        "frame_-003.png",
        "frame_9999.png",
    ]
    .map(PathBuf::from);
    sort_frame_paths_numerically(&mut files);
    assert_eq!(
        files,
        [
            "frame_-003.png",
            "frame_-001.png",
            "frame_0000.png",
            "frame_9999.png",
            "frame_10000.png"
        ]
        .map(PathBuf::from)
    );
}

#[test]
fn portable_paths_reject_ambiguous_names_in_every_component() {
    for name in [
        "NUL.txt",
        "a:stream",
        "aux",
        "cOn.",
        "LPT2",
        "trailing ",
        "a\nb",
    ] {
        assert!(sanitize_filename(name).is_err());
        assert!(sanitize_relative_path(&format!("sub/{name}/item")).is_err());
    }
    assert!(sanitize_relative_path("Модели/星/текстура.png").is_ok());
}

#[test]
fn directory_sync_omits_pairing_files_staging_and_nested_caches() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    for name in [
        "kit/remote.cluster.json",
        "Host.json",
        "kit/holy-render-agent-kit-2.zip",
        "kit/config.holy-render.uninstall.bak",
        ".holy-stage-123/ws/input",
        "a/node_modules/x",
        "a/.hyperframes/artifacts/movie.mp4",
        "render.py",
    ] {
        let path = root.join(name);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, name).unwrap();
    }
    let (manifest, map, rel) = build_manifest_for_input(root, Some(root)).unwrap();
    assert_eq!(rel, ".");
    assert_eq!(manifest.len(), 1);
    assert_eq!(map.len(), 1);
    assert_eq!(manifest[0].rel_path, "render.py");
    assert!(build_manifest_for_input(&root.join("Host.json"), Some(root)).is_err());
}

#[test]
fn competing_cas_commits_count_one_blob_and_keep_it_read_only() {
    let tmp = tempfile::tempdir().unwrap();
    let store = CasStore::new(tmp.path().to_owned(), 1024).unwrap();
    let data = b"parallel input";
    let digest = blake3::hash(data).to_hex().to_string();
    let compressed = compress_bytes_zstd(data).unwrap();
    let gate = std::sync::Barrier::new(8);
    std::thread::scope(|scope| {
        for _ in 0..8 {
            scope.spawn(|| {
                let mut rec =
                    StreamingBlobReceiver::start(store.clone(), digest.clone(), data.len() as u64)
                        .unwrap();
                rec.write_zstd_chunk(&compressed).unwrap();
                gate.wait();
                rec.finish().unwrap();
            });
        }
    });
    let path = store.blob_path(&digest.to_uppercase()).unwrap();
    assert_eq!(fs::read(&path).unwrap(), data);
    assert_eq!(store.total_bytes(), data.len() as u64);
    assert!(fs::metadata(path).unwrap().permissions().readonly());
    assert!(StreamingBlobReceiver::start(store, digest, 1025).is_err());
}

#[test]
fn bad_or_interrupted_artifacts_preserve_previous_output() {
    let tmp = tempfile::tempdir().unwrap();
    let dest = tmp.path().join("frame.png");
    fs::write(&dest, "previous").unwrap();
    let compressed = compress_bytes_zstd(b"image").unwrap();
    let mut bad =
        StreamingArtifactReceiver::start(tmp.path(), "frame.png", "f".repeat(64), 5).unwrap();
    bad.write_zstd_chunk(&compressed).unwrap();
    assert!(bad.finish().is_err());
    let digest = blake3::hash(b"image").to_hex().to_string();
    drop(StreamingArtifactReceiver::start(tmp.path(), "frame.png", digest.clone(), 5).unwrap());
    assert_eq!(fs::read(&dest).unwrap(), b"previous");
    assert_eq!(fs::read_dir(tmp.path()).unwrap().count(), 1);
    let mut good = StreamingArtifactReceiver::start(tmp.path(), "frame.png", digest, 5).unwrap();
    good.write_zstd_chunk(&compressed).unwrap();
    good.finish().unwrap();
    assert_eq!(fs::read(dest).unwrap(), b"image");
}

#[test]
fn jsonc_preserves_utf8_and_rejects_malformed_configs_without_changes() {
    let dir = tempfile::tempdir().unwrap();
    let config = dir.path().join("settings.json");
    let exe = Path::new("C:/программы/holy-render.exe");
    fs::write(
        &config,
        "\u{feff}{// сервер\n\"title\":\"сцена 🌟 // α\", \"servers\":{},}",
    )
    .unwrap();
    install_mcp_json(&config, "servers", true, exe).unwrap();
    uninstall_mcp_json(&config, "servers").unwrap();
    let value: serde_json::Value = serde_json::from_slice(&fs::read(&config).unwrap()).unwrap();
    assert_eq!(value["title"], "сцена 🌟 // α");
    for invalid in ["{} /* незакрытый", "{\"n\":1/**/2}"] {
        fs::write(&config, invalid).unwrap();
        assert!(install_mcp_json(&config, "servers", true, exe).is_err());
        assert_eq!(fs::read_to_string(&config).unwrap(), invalid);
    }
    fs::write(&config, "mcp_servers = 42").unwrap();
    assert!(install_mcp_toml(&config, exe).is_err());
    assert_eq!(fs::read_to_string(config).unwrap(), "mcp_servers = 42");
}

#[tokio::test]
async fn mcp_reports_invalid_requests_and_rejects_wrapping_integers() {
    let res = handle_mcp_request(json!({"jsonrpc":"2.0","id":9}), &[])
        .await
        .unwrap();
    assert_eq!(res["error"]["code"], -32600);
    let res = handle_mcp_request(
        json!({"jsonrpc":"2.0","id":10,"method":"tools/call",
            "params":{"name":"holy_render_ffmpeg","arguments":{"path":"x","out_path":"y","crf":256}}
        }),
        &[],
    )
    .await
    .unwrap();
    assert_eq!(res["result"]["isError"], true);
    assert!(res["result"]["content"][0]["text"]
        .as_str()
        .unwrap()
        .contains("crf"));
}

#[test]
fn wire_v1_ping_uses_the_same_fixed_width_encoding() {
    let expected = [0, 0, 0, 0, 8, 7, 6, 5, 4, 3, 2, 1];
    let seq = 0x0102_0304_0506_0708;
    assert_eq!(bincode_serialize(&WireMsg::Ping { seq }).unwrap(), expected);
    let msg: WireMsg = bincode_deserialize_bounded(&expected, MAX_WIRE_MSG_BYTES).unwrap();
    assert!(matches!(msg, WireMsg::Ping{seq: n} if n == seq));
    assert!(bincode_deserialize_bounded::<WireMsg>(&expected, 11).is_err());
}

#[tokio::test]
async fn competing_daemon_cannot_sweep_live_work_or_rewrite_pairing() {
    let dir = tempfile::tempdir().unwrap();
    let host = dir.path().join("host.json");
    let join = dir.path().join("new.cluster.json");
    let (mut cfg, _) =
        HostConfig::load_or_init(Some(&host), Some(0), Some(0), Some(0), None).unwrap();
    cfg.allow_custom_commands = false;
    cfg.auto_provision_engines = false;
    cfg.save_to(&host).unwrap();
    let work_root = dir.path().join("work");
    let options = |config| HostRuntimeOptions {
        config,
        cas_root: Some(dir.path().join("cas")),
        work_root: Some(work_root.clone()),
        enable_discovery: false,
        enable_dashboard: false,
    };
    // Older daemons have no root locks. The occupied port must also prevent cleanup.
    let occupied = tokio::net::TcpListener::bind(("0.0.0.0", 0)).await.unwrap();
    let mut conflicting = cfg.clone();
    conflicting.cluster.tcp_port = occupied.local_addr().unwrap().port();
    let old = work_root.join("task-legacy");
    fs::create_dir_all(&old).unwrap();
    assert!(start_host_daemon(options(conflicting)).await.is_err());
    assert!(old.is_dir());
    drop(occupied);
    let running = start_host_daemon(options(cfg.clone())).await.unwrap();
    assert!(!old.exists());
    assert!(running
        .config
        .cluster
        .host_hints
        .iter()
        .all(|h| !h.ends_with(":0")));
    let active = work_root.join("task-active");
    fs::create_dir(&active).unwrap();
    ClusterConfig::new_random(0, 0).save_to(&join).unwrap();
    let (candidate, _) = HostConfig::prepare(Some(&host), None, None, None, Some(&join)).unwrap();
    assert!(!candidate.allow_custom_commands && !candidate.auto_provision_engines);
    assert!(start_host_daemon(options(candidate)).await.is_err());
    assert!(active.is_dir());
    assert_eq!(
        HostConfig::load_from(&host).unwrap().cluster.cluster_id,
        cfg.cluster.cluster_id
    );
    running.shutdown();
}

#[test]
fn cli_errors_keep_ndjson_parseable_and_inputs_unchanged() {
    let dir = tempfile::tempdir().unwrap();
    let input = dir.path().join("clip.mp4");
    fs::write(&input, b"unchanged").unwrap();
    for args in [
        vec![
            "render", "--path", "clip.mp4", "--out", "clip.mp4", "--ndjson",
        ],
        vec![
            "render",
            "--path",
            "clip.mp4",
            "--frames",
            "фрейм",
            "--ndjson",
        ],
        vec!["export-kit", "--config", "missing.cluster.json", "--ndjson"],
    ] {
        let result = std::process::Command::new(env!("CARGO_BIN_EXE_holy-render"))
            .current_dir(dir.path())
            .env("HOLY_RENDER_DATA_DIR", dir.path().join("data"))
            .args(args)
            .output()
            .unwrap();
        assert!(!result.status.success());
        let message: serde_json::Value = serde_json::from_slice(&result.stdout).unwrap();
        assert_eq!(message["event"], "error");
    }
    assert_eq!(fs::read(input).unwrap(), b"unchanged");
    assert!(!dir.path().join("holy-render-agent-kit.zip").exists());
    assert!(!dir.path().join("data/host.json").exists());
}
