use std::fs;
use std::path::PathBuf;

use exr::prelude as exr_p;
use holy_render::cas::{
    build_manifest_for_input, compress_bytes_zstd, decompress_bytes_zstd_limited,
    sanitize_filename, sanitize_id, sanitize_relative_path, CasStore, StreamingBlobReceiver,
};
use holy_render::cli::normalize_cli_args;
use holy_render::client::is_video_file_path;
use holy_render::engines::blender::{
    compute_sample_chunks, compute_tile_grid, merge_sample_exrs, stitch_tiles, tonemap_exr_to_png,
};
use holy_render::engines::parse_frame_spec;
use image::{Rgba, RgbaImage};

#[test]
fn cas_dedup_streaming_integrity_hardlinks_and_lru_eviction() {
    let tmp = tempfile::tempdir().unwrap();
    let cas_root = tmp.path().join("cas");
    let store = CasStore::new(cas_root, 2000).unwrap();

    // 1. Streaming zstd upload & BLAKE3 verification
    let payload_a = vec![42u8; 1500];
    let hash_a = blake3::hash(&payload_a).to_hex().to_string();
    let zstd_a = compress_bytes_zstd(&payload_a).unwrap();

    let mut rec = StreamingBlobReceiver::start(store.clone(), hash_a.clone(), 1500).unwrap();
    // Feed in 2 split chunks to test true streaming decompression
    let mid = zstd_a.len() / 2;
    rec.write_zstd_chunk(&zstd_a[..mid]).unwrap();
    rec.write_zstd_chunk(&zstd_a[mid..]).unwrap();
    let raw_len = rec.finish().unwrap();
    assert_eq!(raw_len, 1500);
    assert!(store.has_blob(&hash_a));
    assert!(store
        .missing_hashes(std::slice::from_ref(&hash_a))
        .is_empty());

    // 1b. Zstd decompression bomb protection: 256 KiB of zeroes compresses tiny,
    // MUST abort immediately when limit is 1024 bytes!
    let bomb_raw = vec![0u8; 256 * 1024];
    let bomb_zstd = compress_bytes_zstd(&bomb_raw).unwrap();
    assert!(bomb_zstd.len() < 1024, "zeroes should compress tiny");
    assert!(decompress_bytes_zstd_limited(&bomb_zstd, 1024).is_err());

    let bomb_hash = blake3::hash(&bomb_raw).to_hex().to_string();
    let mut bomb_rec =
        StreamingBlobReceiver::start(store.clone(), bomb_hash.clone(), 1024).unwrap();
    assert!(
        bomb_rec.write_zstd_chunk(&bomb_zstd).is_err() || bomb_rec.finish().is_err(),
        "streaming blob receiver must reject decompression bomb exceeding declared raw_size"
    );
    assert!(!store.has_blob(&bomb_hash));

    // 2. Corrupted stream MUST fail integrity check and NOT enter CAS
    let wrong_hash = "f".repeat(64);
    let mut bad_rec =
        StreamingBlobReceiver::start(store.clone(), wrong_hash.clone(), 1500).unwrap();
    bad_rec.write_zstd_chunk(&zstd_a).unwrap();
    assert!(bad_rec.finish().is_err());
    assert!(!store.has_blob(&wrong_hash));

    // 3. Hardlink materialization into workspace
    let proj_dir = tmp.path().join("proj");
    fs::create_dir_all(proj_dir.join("textures")).unwrap();
    fs::write(proj_dir.join("scene.blend"), &payload_a).unwrap();
    fs::write(
        proj_dir.join("textures").join("albedo.png"),
        b"texture-data",
    )
    .unwrap();

    let (manifest, hash_map, entry_rel) =
        build_manifest_for_input(&proj_dir.join("scene.blend"), Some(&proj_dir)).unwrap();
    assert_eq!(entry_rel, "scene.blend");
    assert_eq!(manifest.len(), 2);

    // Put missing texture blob into store
    for m in &manifest {
        if !store.has_blob(&m.blake3) {
            store.put_file(&hash_map[&m.blake3]).unwrap();
        }
    }

    let ws_dir = tmp.path().join("materialized_ws");
    store
        .materialize_manifest(&manifest, &ws_dir, true)
        .unwrap();
    assert_eq!(fs::read(ws_dir.join("scene.blend")).unwrap(), payload_a);
    assert_eq!(
        fs::read(ws_dir.join("textures").join("albedo.png")).unwrap(),
        b"texture-data"
    );

    // 4. Active .part-* staging files MUST NOT be deleted by LRU eviction!
    let active_part = store.root().join("aa").join("active.part-123");
    fs::create_dir_all(active_part.parent().unwrap()).unwrap();
    fs::write(&active_part, vec![1u8; 500]).unwrap();

    // LRU eviction keeps store <= 2000 bytes after inserting another 1500-byte blob
    std::thread::sleep(std::time::Duration::from_millis(30));
    let payload_b = vec![99u8; 1500];
    let hash_b = store.put_bytes(&payload_b, None).unwrap();
    let freed = store.enforce_lru_limit().unwrap();
    assert!(freed > 0, "LRU should have evicted older blobs");
    assert!(store.total_bytes() <= 2000);
    assert!(store.has_blob(&hash_b));
    assert!(
        active_part.is_file(),
        "LRU eviction must never delete active .part-* upload files"
    );
}

#[test]
fn cas_rejects_path_traversal_attacks() {
    assert!(sanitize_relative_path("textures/wood.png").is_ok());
    assert!(sanitize_relative_path("scene.blend").is_ok());
    assert!(sanitize_relative_path("../evil.txt").is_err());
    assert!(sanitize_relative_path("a/../../escape.txt").is_err());
    assert!(sanitize_relative_path("/etc/passwd").is_err());
    assert!(sanitize_relative_path("").is_err());
    assert!(sanitize_relative_path(r"C:\Windows\System32\cmd.exe").is_err());

    // Strict filename & identifier sanitization
    assert!(sanitize_filename("frame_0001.exr").is_ok());
    assert!(sanitize_filename("../frame_0001.exr").is_err());
    assert!(sanitize_filename("sub/frame.png").is_err());
    assert!(sanitize_filename(r"C:\evil.png").is_err());
    assert!(sanitize_filename("..").is_err());
    assert!(sanitize_filename("").is_err());

    assert!(sanitize_id("job-123_abc").is_ok());
    assert!(sanitize_id("../escape").is_err());
    assert!(sanitize_id("a/b").is_err());
    assert!(sanitize_id("").is_err());
}

#[test]
fn blender_tile_grid_and_stitching_are_pixel_exact() {
    let width = 320u32;
    let height = 180u32;
    let tiles = compute_tile_grid(width, height, 4, 3);
    assert_eq!(tiles.len(), 12);

    // Verify Blender bottom-to-top Y mapping: top row (row=0) has max_y == 1.0, bottom row (row=2) has min_y == 0.0
    assert!((tiles[0].max_y - 1.0).abs() < 1e-6);
    assert!((tiles[0].min_x - 0.0).abs() < 1e-6);
    assert!((tiles[11].min_y - 0.0).abs() < 1e-6);
    assert!((tiles[11].max_x - 1.0).abs() < 1e-6);

    // Build a deterministic high-frequency synthetic reference image
    let mut reference = RgbaImage::new(width, height);
    for y in 0..height {
        for x in 0..width {
            let r = ((x * 7 + y * 3) % 256) as u8;
            let g = ((x * 2 + y * 11) % 256) as u8;
            let b = (((x ^ y) * 5) % 256) as u8;
            let a = 200 + ((x + y) % 56) as u8;
            reference.put_pixel(x, y, Rgba([r, g, b, a]));
        }
    }

    let tmp = tempfile::tempdir().unwrap();
    let mut tile_files: Vec<(_, PathBuf)> = Vec::new();
    for spec in &tiles {
        let mut tile_img = RgbaImage::new(spec.px_w, spec.px_h);
        for dy in 0..spec.px_h {
            for dx in 0..spec.px_w {
                let px = *reference.get_pixel(spec.px_x + dx, spec.px_y + dy);
                tile_img.put_pixel(dx, dy, px);
            }
        }
        let p = tmp.path().join(format!("tile_{:02}.png", spec.tile_index));
        tile_img.save(&p).unwrap();
        tile_files.push((spec.clone(), p));
    }

    // Shuffle order deliberately to verify coordinate-based compositing doesn't rely on order
    tile_files.reverse();

    let stitched_path = tmp.path().join("stitched.png");
    stitch_tiles(width, height, &tile_files, &stitched_path).unwrap();

    let stitched = image::open(&stitched_path).unwrap().to_rgba8();
    assert_eq!(stitched.dimensions(), (width, height));

    let mut diff_pixels = 0usize;
    for y in 0..height {
        for x in 0..width {
            if stitched.get_pixel(x, y) != reference.get_pixel(x, y) {
                diff_pixels += 1;
            }
        }
    }
    assert_eq!(
        diff_pixels, 0,
        "Stitched image must match reference with 0 pixel differences"
    );

    // Also verify stitching directly to JPEG (RGBA8 -> RGB8) and 1px-short border tile edge clamping (no black gap!)
    let stitched_jpg = tmp.path().join("stitched.jpg");
    stitch_tiles(width, height, &tile_files, &stitched_jpg)
        .expect("stitch_tiles to .jpg must convert RGBA8->RGB8 cleanly");
    assert_eq!(
        image::open(&stitched_jpg).unwrap().to_rgb8().dimensions(),
        (width, height)
    );

    let short_tile_path = tmp.path().join("short_tile.png");
    let short_img = RgbaImage::from_pixel(15, 15, Rgba([200, 150, 100, 255]));
    short_img.save(&short_tile_path).unwrap();
    let one_spec = compute_tile_grid(16, 16, 1, 1).remove(0);
    let clamped_out = tmp.path().join("clamped.png");
    stitch_tiles(16, 16, &[(one_spec, short_tile_path)], &clamped_out).unwrap();
    let clamped = image::open(&clamped_out).unwrap().to_rgba8();
    // Bottom-right 16th pixel must be edge-clamped to [200, 150, 100, 255], NOT transparent black [0,0,0,0]!
    assert_eq!(*clamped.get_pixel(15, 15), Rgba([200, 150, 100, 255]));
}

#[test]
fn blender_cycles_32bit_exr_weighted_sample_averaging_is_mathematically_exact() {
    let chunks = compute_sample_chunks(100, 6, 42);
    assert_eq!(chunks.len(), 6);
    let total_s: u32 = chunks.iter().map(|c| c.samples).sum();
    assert_eq!(total_s, 100);
    // Seeds must all be unique
    let unique_seeds: std::collections::HashSet<u32> = chunks.iter().map(|c| c.seed).collect();
    assert_eq!(unique_seeds.len(), 6);

    let tmp = tempfile::tempdir().unwrap();
    let w = 16usize;
    let h = 12usize;

    let exr1 = tmp.path().join("c1.exr");
    let exr2 = tmp.path().join("c2.exr");
    let exr3 = tmp.path().join("c3.exr");

    // Weighted average for samples (16, 32, 48) -> total 96:
    // R: (16*1.0 + 32*4.0 + 48*7.0)/96 = 480/96 = 5.0
    // G: (16*0.2 + 32*0.5 + 48*0.8)/96 = 57.6/96 = 0.6
    // B: (16*0.0 + 32*1.5 + 48*2.5)/96 = 168/96 = 1.75
    exr_p::write_rgba_file(&exr1, w, h, |_, _| (1.0f32, 0.2f32, 0.0f32, 1.0f32)).unwrap();
    exr_p::write_rgba_file(&exr2, w, h, |_, _| (4.0f32, 0.5f32, 1.5f32, 1.0f32)).unwrap();
    exr_p::write_rgba_file(&exr3, w, h, |_, _| (7.0f32, 0.8f32, 2.5f32, 1.0f32)).unwrap();

    let merged = tmp.path().join("merged.exr");
    let (mw, mh) = merge_sample_exrs(&[(16, exr1), (32, exr2), (48, exr3)], &merged).unwrap();
    assert_eq!((mw, mh), (w, h));

    let read_back = exr_p::read_first_rgba_layer_from_file(
        &merged,
        |res, _| vec![[0.0f32; 4]; res.width() * res.height()],
        move |buf, pos, (r, g, b, a): (f32, f32, f32, f32)| {
            buf[pos.y() * w + pos.x()] = [r, g, b, a];
        },
    )
    .unwrap();

    for px in &read_back.layer_data.channel_data.pixels {
        assert!((px[0] - 5.0).abs() < 1e-4, "R mismatch: {}", px[0]);
        assert!((px[1] - 0.6).abs() < 1e-4, "G mismatch: {}", px[1]);
        assert!((px[2] - 1.75).abs() < 1e-4, "B mismatch: {}", px[2]);
        assert!((px[3] - 1.0).abs() < 1e-4, "A mismatch: {}", px[3]);
    }

    // Verify pure-Rust ACES tonemap fallback produces valid non-black PNG AND JPEG (RGB8 without alpha error!)
    let png_out = tmp.path().join("tonemapped.png");
    tonemap_exr_to_png(&merged, &png_out).unwrap();
    let img = image::open(&png_out).unwrap().to_rgba8();
    assert_eq!(img.dimensions(), (w as u32, h as u32));
    let p0 = img.get_pixel(0, 0);
    assert!(p0[0] > 200 && p0[1] > 100 && p0[3] == 255);

    let jpg_out = tmp.path().join("tonemapped.jpg");
    tonemap_exr_to_png(&merged, &jpg_out)
        .expect("tonemap to JPEG must convert RGBA8->RGB8 cleanly");
    let jpg_img = image::open(&jpg_out).unwrap().to_rgb8();
    assert_eq!(jpg_img.dimensions(), (w as u32, h as u32));
}

#[test]
fn frame_spec_and_legacy_cli_arg_normalization() {
    assert_eq!(parse_frame_spec("42").unwrap(), vec![42]);
    assert_eq!(parse_frame_spec("1-5").unwrap(), vec![1, 2, 3, 4, 5]);
    assert_eq!(parse_frame_spec("1-10:2").unwrap(), vec![1, 3, 5, 7, 9]);
    assert_eq!(
        parse_frame_spec("1-3,10,20-22").unwrap(),
        vec![1, 2, 3, 10, 20, 21, 22]
    );
    assert!(parse_frame_spec("10-5").is_err());
    assert!(parse_frame_spec("1-10:0").is_err());

    // Exact user prompt example (including typo `--conect`!)
    let args = vec![
        "holy-render.exe",
        "--conect",
        "--start",
        "render",
        "--path",
        "scene.blend",
        "--frames",
        "1-100",
        "--json",
    ]
    .into_iter()
    .map(String::from)
    .collect();
    let norm = normalize_cli_args(args);
    assert_eq!(
        norm,
        vec![
            "holy-render.exe",
            "render",
            "--path",
            "scene.blend",
            "--frames",
            "1-100",
            "--json"
        ]
    );

    // `--connect` alone -> `connect --verify`
    let args2: Vec<String> = vec!["holy-render.exe", "--connect", "--json"]
        .into_iter()
        .map(String::from)
        .collect();
    assert_eq!(
        normalize_cli_args(args2),
        vec!["holy-render.exe", "connect", "--verify", "--json"]
    );

    // `--connect --path host` MUST NOT mistake `host` (value of `--path`) for subcommand `host`!
    let args3: Vec<String> = vec!["holy-render.exe", "--connect", "--path", "host", "--json"]
        .into_iter()
        .map(String::from)
        .collect();
    assert_eq!(
        normalize_cli_args(args3),
        vec!["holy-render.exe", "render", "--path", "host", "--json"]
    );

    // Video output path detection must NOT treat directory `render.v2` as video file
    assert!(!is_video_file_path(std::path::Path::new(r".\render.v2")));
    assert!(is_video_file_path(std::path::Path::new(r".\out\final.mp4")));
    assert!(is_video_file_path(std::path::Path::new(r"video.mkv")));
}

#[test]
fn ffmpeg_segment_planning_and_custom_presets_work_accurately() {
    use holy_render::engines::custom::{preset_command_template, render_command_template};
    use holy_render::engines::ffmpeg::plan_video_segments;
    use std::path::Path;

    let segs = plan_video_segments(60.0, 6);
    assert_eq!(segs.len(), 6);
    let sum_dur: f64 = segs.iter().map(|(_, _, d)| *d).sum();
    assert!((sum_dur - 60.0).abs() < 1e-6);
    assert!((segs[0].1 - 0.0).abs() < 1e-6);
    assert!((segs[5].1 - 50.0).abs() < 1e-6);

    // Very short video should not be over-split below 4s/segment
    let short_segs = plan_video_segments(5.0, 8);
    assert_eq!(short_segs.len(), 1);

    for preset in ["after-effects", "cinema4d", "maya", "houdini"] {
        let tmpl = preset_command_template(preset).expect("known preset must resolve");
        let rendered = render_command_template(
            tmpl,
            Path::new("proj.aep"),
            Path::new("out_0001.png"),
            Path::new("out"),
            10,
            20,
        );
        assert!(rendered.contains("proj.aep"));
        assert!(rendered.contains("10"));
        assert!(rendered.contains("20"));
    }

    // HyperFrames preset uses REAL `npx --yes hyperframes render ... --gpu --output` (never fake --start/--end/--out!)
    let hf_tmpl = preset_command_template("hyperframes").unwrap();
    assert!(hf_tmpl.contains("hyperframes render"));
    assert!(hf_tmpl.contains("--output"));
    assert!(!hf_tmpl.contains("--start"));
    assert!(!hf_tmpl.contains("--out "));

    // Blender format normalization & IPv6 address normalization & numeric frame sorting
    use holy_render::discovery::normalize_host_addr;
    use holy_render::engines::blender::normalize_blender_format;
    use holy_render::engines::ffmpeg::sort_frame_paths_numerically;

    assert_eq!(normalize_blender_format("jpg"), "JPEG");
    assert_eq!(normalize_blender_format("tif"), "TIFF");
    assert_eq!(normalize_blender_format("exr"), "OPEN_EXR");
    assert_eq!(normalize_blender_format("png"), "PNG");

    assert_eq!(normalize_host_addr("::1", 47920), "[::1]:47920");
    assert_eq!(normalize_host_addr("[::1]:47920", 47920), "[::1]:47920");
    assert_eq!(
        normalize_host_addr("192.168.1.5", 47920),
        "192.168.1.5:47920"
    );
    assert_eq!(normalize_host_addr("my-pc", 47920), "my-pc:47920");

    let mut frame_paths = vec![
        PathBuf::from("frame_10000.png"),
        PathBuf::from("frame_2.png"),
        PathBuf::from("frame_9999.png"),
        PathBuf::from("frame_10.png"),
    ];
    sort_frame_paths_numerically(&mut frame_paths);
    assert_eq!(
        frame_paths,
        vec![
            PathBuf::from("frame_2.png"),
            PathBuf::from("frame_10.png"),
            PathBuf::from("frame_9999.png"),
            PathBuf::from("frame_10000.png"),
        ]
    );

    // Directory manifest for HyperFrames project MUST skip node_modules, .hyperframes/artifacts, renders/
    let hf_tmp = tempfile::tempdir().unwrap();
    fs::write(hf_tmp.path().join("index.html"), "<html>video</html>").unwrap();
    fs::create_dir_all(hf_tmp.path().join("node_modules/pkg")).unwrap();
    fs::write(hf_tmp.path().join("node_modules/pkg/big.js"), "skip me").unwrap();
    fs::create_dir_all(hf_tmp.path().join(".hyperframes/artifacts")).unwrap();
    fs::write(
        hf_tmp.path().join(".hyperframes/artifacts/snap.png"),
        "skip",
    )
    .unwrap();
    fs::create_dir_all(hf_tmp.path().join("renders")).unwrap();
    fs::write(hf_tmp.path().join("renders/old.mp4"), "skip").unwrap();

    let (hf_manifest, _, _) = build_manifest_for_input(hf_tmp.path(), None).unwrap();
    assert_eq!(hf_manifest.len(), 1);
    assert_eq!(hf_manifest[0].rel_path, "index.html");

    use holy_render::config::strip_verbatim_prefix;
    assert_eq!(
        strip_verbatim_prefix(Path::new(r"\\?\E:\holy-render\holy-render.exe")),
        Path::new(r"E:\holy-render\holy-render.exe")
    );
    assert_eq!(
        strip_verbatim_prefix(Path::new(r"\\?\UNC\server\share\file.blend")),
        Path::new(r"\\server\share\file.blend")
    );
}

#[test]
fn parallel_multithreaded_zip_extraction_full_and_filtered() {
    use holy_render::engines::provision::{extract_zip_archive, extract_zip_archive_filtered};
    use std::io::Write;
    use zip::write::SimpleFileOptions;
    use zip::ZipWriter;

    let tmp = tempfile::tempdir().unwrap();
    let zip_path = tmp.path().join("mock_engine.zip");

    {
        let f = fs::File::create(&zip_path).unwrap();
        let mut zw = ZipWriter::new(f);
        let opts = SimpleFileOptions::default();

        zw.start_file("ffmpeg-pkg/bin/ffmpeg.exe", opts).unwrap();
        zw.write_all(b"MZ-FAKE-FFMPEG-BINARY").unwrap();

        zw.start_file("ffmpeg-pkg/bin/ffprobe.exe", opts).unwrap();
        zw.write_all(b"MZ-FAKE-FFPROBE-BINARY").unwrap();

        for i in 0..240 {
            let name = format!("ffmpeg-pkg/doc/sub{}/manual_{i:03}.html", i % 6);
            zw.start_file(name, opts).unwrap();
            zw.write_all(format!("<html>doc {i}</html>").as_bytes())
                .unwrap();
        }
        zw.finish().unwrap();
    }

    // 1. Full multi-threaded extraction must restore all 242 files accurately
    let full_dir = tmp.path().join("full_out");
    extract_zip_archive(&zip_path, &full_dir).unwrap();
    assert_eq!(
        fs::read(full_dir.join("ffmpeg-pkg/bin/ffmpeg.exe")).unwrap(),
        b"MZ-FAKE-FFMPEG-BINARY"
    );
    for i in 0..240 {
        let p = full_dir.join(format!("ffmpeg-pkg/doc/sub{}/manual_{i:03}.html", i % 6));
        assert_eq!(
            fs::read_to_string(p).unwrap(),
            format!("<html>doc {i}</html>")
        );
    }

    // 2. Filtered extraction (.exe only) skips all 240 HTML docs!
    let filt_dir = tmp.path().join("filt_out");
    extract_zip_archive_filtered(
        &zip_path,
        &filt_dir,
        Some(|rel: &std::path::Path| {
            rel.extension()
                .and_then(|e| e.to_str())
                .map(|e| e.eq_ignore_ascii_case("exe"))
                .unwrap_or(false)
        }),
    )
    .unwrap();
    assert!(filt_dir.join("ffmpeg-pkg/bin/ffmpeg.exe").is_file());
    assert!(filt_dir.join("ffmpeg-pkg/bin/ffprobe.exe").is_file());
    assert!(!filt_dir.join("ffmpeg-pkg/doc").exists());
}

#[test]
fn lan_interface_classification_separates_mesh_vpn_from_local_hypervisors() {
    use holy_render::config::classify_ipv4_interface;
    use std::net::Ipv4Addr;

    // Physical LAN -> highest priority (100), not virtual, not vpn
    let (v, vpn, prio) = classify_ipv4_interface("Ethernet", Ipv4Addr::new(192, 168, 178, 48));
    assert!(!v && !vpn && prio == 100);

    // Radmin VPN (26.x.x.x), Tailscale (100.64.x.x), ZeroTier, BridgeVPN -> vpn=true, virtual=false (included in host_hints!)
    for (name, ip) in [
        ("Radmin VPN", Ipv4Addr::new(26, 42, 11, 7)),
        ("Tailscale", Ipv4Addr::new(100, 88, 12, 3)),
        ("ZeroTier One [abc]", Ipv4Addr::new(10, 147, 17, 5)),
        ("BridgeVPN Adapter", Ipv4Addr::new(10, 8, 0, 2)),
    ] {
        let (is_virt, is_vpn, p) = classify_ipv4_interface(name, ip);
        assert!(
            !is_virt && is_vpn && p == 85,
            "mesh VPN {name} ({ip}) must be classified as non-virtual VPN with priority 85"
        );
    }

    // WSL / Hyper-V / Docker -> virtual=true, vpn=false (excluded from host_hints!)
    for (name, ip) in [
        (
            "vEthernet (WSL (Hyper-V firewall))",
            Ipv4Addr::new(172, 20, 240, 1),
        ),
        ("vEthernet (Default Switch)", Ipv4Addr::new(172, 22, 192, 1)),
        ("docker0", Ipv4Addr::new(172, 17, 0, 1)),
    ] {
        let (is_virt, is_vpn, p) = classify_ipv4_interface(name, ip);
        assert!(
            is_virt && !is_vpn && p <= 30,
            "hypervisor adapter {name} ({ip}) must be classified as local virtual (prio <= 30)"
        );
    }
}

#[test]
fn atomic_zip_extraction_cleans_up_on_corrupt_archive_and_leaves_no_partial_dest() {
    use holy_render::engines::provision::extract_zip_archive;
    use std::io::Write;
    use zip::write::SimpleFileOptions;
    use zip::ZipWriter;

    let tmp = tempfile::tempdir().unwrap();
    let zip_path = tmp.path().join("corrupt_blender.zip");

    {
        let f = fs::File::create(&zip_path).unwrap();
        let mut zw = ZipWriter::new(f);
        let opts =
            SimpleFileOptions::default().compression_method(zip::CompressionMethod::Deflated);

        // First entry is valid (simulating blender.exe written first by thread 0)
        zw.start_file("blender-4.3/blender.exe", opts).unwrap();
        zw.write_all(b"MZ-VALID-BLENDER-EXE").unwrap();

        // Second entry is a compressible payload whose deflated bytes we will intentionally corrupt!
        zw.start_file("blender-4.3/python/lib/corrupt_module.py", opts)
            .unwrap();
        zw.write_all(&vec![b'A'; 4096]).unwrap();
        zw.finish().unwrap();
    }

    // Corrupt compressed stream bytes inside the second entry (keeping central directory valid so ZipArchive opens,
    // then fails mid-extraction when inflating entry #2!)
    let mut raw = fs::read(&zip_path).unwrap();
    let needle = b"corrupt_module.py";
    let pos = raw
        .windows(needle.len())
        .position(|w| w == needle)
        .expect("must find second local file header");
    let data_offset = pos + needle.len() + 2;
    for b in &mut raw[data_offset..data_offset + 12] {
        *b ^= 0xFF;
    }
    fs::write(&zip_path, &raw).unwrap();

    let dest_dir = tmp.path().join("blender-4.3-installed");
    let err = extract_zip_archive(&zip_path, &dest_dir)
        .expect_err("corrupted zip archive must fail extraction");
    assert!(
        !err.to_string().is_empty(),
        "expected non-empty extraction error"
    );

    // Atomic staging guarantee: dest_dir MUST NOT exist with a half-extracted blender.exe,
    // and NO orphaned `.tmp-*` directories may remain in parent!
    assert!(
        !dest_dir.exists(),
        "failed extraction must NOT leave a partial destination directory"
    );
    let leftover_tmps: Vec<_> = fs::read_dir(tmp.path())
        .unwrap()
        .flatten()
        .filter(|e| e.file_name().to_string_lossy().contains(".tmp-"))
        .collect();
    assert!(
        leftover_tmps.is_empty(),
        "staging temp dirs must be cleaned up on extraction failure: {:?}",
        leftover_tmps
    );
}

#[test]
fn discover_in_dirs_prefers_newer_mtime_and_merges_hints_for_duplicate_cluster_id() {
    use holy_render::config::ClusterConfig;
    use std::time::Duration;

    let tmp = tempfile::tempdir().unwrap();
    let dir_stale_cwd = tmp.path().join("stale_cwd");
    let dir_fresh_exe = tmp.path().join("fresh_exe");
    fs::create_dir_all(&dir_stale_cwd).unwrap();
    fs::create_dir_all(&dir_fresh_exe).unwrap();

    let mut stale_cfg = ClusterConfig::new_random(47920, 47919);
    stale_cfg.host_name = "OLD-STALE-HOST".into();
    stale_cfg.host_hints = vec!["192.168.1.50:47920".into()];

    let mut fresh_cfg = stale_cfg.clone();
    fresh_cfg.host_name = "FRESH-VPN-HOST".into();
    fresh_cfg.host_hints = vec!["26.42.10.9:47920".into()];

    let stale_path = dir_stale_cwd.join("holy-render.cluster.json");
    let fresh_path = dir_fresh_exe.join("holy-render.cluster.json");

    stale_cfg.save_to(&stale_path).unwrap();
    // Ensure strictly newer filesystem mtime on NTFS/ext4/APFS
    std::thread::sleep(Duration::from_millis(80));
    fresh_cfg.save_to(&fresh_path).unwrap();

    // Even when stale_cwd appears FIRST in search_dirs, newer mtime in fresh_exe MUST win,
    // with fresh hints prioritized first and old hints preserved as fallback!
    let found = ClusterConfig::discover_in_dirs(&[dir_stale_cwd, dir_fresh_exe]);
    assert_eq!(found.len(), 1, "duplicate cluster_id must be deduplicated");
    let (winner, winner_path) = &found[0];
    assert_eq!(winner.host_name, "FRESH-VPN-HOST");
    assert_eq!(winner_path, &fresh_path);
    assert_eq!(
        winner.host_hints,
        vec![
            "26.42.10.9:47920".to_string(),
            "192.168.1.50:47920".to_string()
        ]
    );
}
