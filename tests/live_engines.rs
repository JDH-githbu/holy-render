//! Opt-in tests using installed engines and disposable local fixtures. No downloads.
use std::path::Path;
use std::process::Command;

use holy_render::config::ClusterConfig;
use holy_render::engines::provision::{find_best_engine, find_ffprobe_for};
use holy_render::host::{start_host_daemon, HostRuntimeOptions};
use serde_json::Value;

fn run(command: &mut Command) -> Vec<u8> {
    let output = command.output().unwrap();
    assert!(
        output.status.success(),
        "{command:?}\n{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    output.stdout
}

fn probe(path: &Path) -> Value {
    let ff = find_best_engine("ffmpeg", None).unwrap();
    let probe = find_ffprobe_for(Path::new(&ff.executable)).unwrap();
    serde_json::from_slice(&run(Command::new(probe)
        .args([
            "-v",
            "error",
            "-count_frames",
            "-show_streams",
            "-show_format",
            "-of",
            "json",
        ])
        .arg(path)))
    .unwrap()
}

fn render(root: &Path) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_holy-render"));
    cmd.current_dir(root)
        .env_remove("HOLY_RENDER_CONFIG")
        .env("HOLY_RENDER_DATA_DIR", root.join("data"))
        .args(["render", "--json", "--no-auto-provision", "--timeout", "1"]);
    // Make portable installs visible without using any existing cluster configuration.
    let mut dirs = Vec::new();
    for kind in ["blender", "ffmpeg"] {
        if let Some(engine) = find_best_engine(kind, None) {
            dirs.push(
                Path::new(&engine.executable)
                    .parent()
                    .unwrap()
                    .to_path_buf(),
            );
        }
    }
    dirs.extend(std::env::split_paths(&std::env::var_os("PATH").unwrap()));
    cmd.env("PATH", std::env::join_paths(dirs).unwrap());
    cmd
}

#[test]
#[ignore = "requires installed Blender, FFmpeg and ffprobe"]
fn blender_fractional_resolution_and_exact_frame_count() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let blender = find_best_engine("blender", None).unwrap();
    run(Command::new(blender.executable).current_dir(root).args([
        "--factory-startup","-b","--python-expr",
        "import bpy, os; s=bpy.context.scene; s.render.engine='CYCLES'; s.cycles.samples=2; s.cycles.use_denoising=False; s.render.resolution_x=144; s.render.resolution_y=112; s.render.resolution_percentage=50; s.frame_end=3; bpy.ops.wm.save_as_mainfile(filepath=os.path.abspath('test.blend'))"
    ]));
    let before = std::fs::read(root.join("test.blend")).unwrap();
    let mut cmd = render(root);
    run(cmd.args([
        "--path",
        "test.blend",
        "--sync-dir",
        ".",
        "--out",
        "frames",
        "--res-x",
        "96",
        "--res-y",
        "72",
        "--device",
        "cpu",
        "--to-video",
        "test.mp4",
        "--fps",
        "30",
        "--codec",
        "libx264",
    ]));
    let info = probe(&root.join("test.mp4"));
    let video = &info["streams"][0];
    assert_eq!(video["width"], 96);
    assert_eq!(video["height"], 72);
    assert_eq!(video["nb_read_frames"], "3");
    assert_eq!(video["avg_frame_rate"], "30/1");
    for split in ["tiles", "samples"] {
        run(render(root).args([
            "--path",
            "test.blend",
            "--frame",
            "1",
            "--split",
            split,
            "--out",
            split,
            "--res-x",
            "96",
            "--device",
            "cpu",
        ]));
        assert_eq!(
            image::image_dimensions(root.join(split).join("frame_0001.png")).unwrap(),
            (96, 56)
        );
    }
    assert_eq!(std::fs::read(root.join("test.blend")).unwrap(), before);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires installed FFmpeg with libx264, libvpx-vp9 and ffprobe"]
async fn ffmpeg_remote_segments_preserve_video_and_webm_container() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let ff = find_best_engine("ffmpeg", None).unwrap();
    run(Command::new(&ff.executable).current_dir(root).args([
        "-v",
        "error",
        "-f",
        "lavfi",
        "-i",
        "testsrc2=size=128x96:rate=30:duration=9.1",
        "-c:v",
        "libx264",
        "input.mp4",
    ]));
    let mut cluster = ClusterConfig::new_random(0, 0);
    cluster.host_hints.clear();
    let host = start_host_daemon(HostRuntimeOptions {
        config: holy_render::config::HostConfig {
            cluster,
            dashboard_port: 0,
            cas_limit_gb: 1,
            auto_provision_engines: false,
            allow_custom_commands: false,
            dashboard_bind_lan: false,
            max_concurrent_tasks: 1,
        },
        cas_root: Some(root.join("cas")),
        work_root: Some(root.join("work")),
        enable_discovery: false,
        enable_dashboard: false,
    })
    .await
    .unwrap();
    let mut client = host.config.cluster.clone();
    client.host_hints = vec![format!("127.0.0.1:{}", host.tcp_addr.port())];
    client.save_to(&root.join("test.cluster.json")).unwrap();
    for (name, codec) in [("out.mp4", "libx264"), ("out.webm", "auto")] {
        let summary: Value = serde_json::from_slice(&run(render(root).args([
            "--path",
            "input.mp4",
            "--out",
            name,
            "--codec",
            codec,
            "--require-remote",
            "--local",
            "on",
            "--config",
            "test.cluster.json",
        ])))
        .unwrap();
        assert_eq!(summary["total_tasks"], 2);
        let info = probe(&root.join(name));
        let stream = &info["streams"][0];
        assert_eq!(stream["nb_read_frames"], "273", "{info}");
        assert_eq!(stream["width"], 128);
        if name.ends_with("webm") {
            assert_eq!(stream["codec_name"], "vp9");
            assert!(info["format"]["format_name"]
                .as_str()
                .unwrap()
                .contains("webm"));
        }
    }
    host.shutdown();
    run(render(root).args([
        "--config",
        "test.cluster.json",
        "--path",
        "input.mp4",
        "--out",
        "silent.webm",
    ]));
    assert_eq!(
        probe(&root.join("silent.webm"))["streams"][0]["codec_name"],
        "vp9"
    );
}
