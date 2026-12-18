use std::path::Path;
use std::process::ExitCode;

use anyhow::Result;
use clap::Parser;
use tracing_subscriber::EnvFilter;

use holy_render::agent_setup::{
    add_dir_to_user_path, inspect_targets, remove_dir_from_user_path, run_batch_setup,
    run_interactive_wizard, EnvRoots,
};
use holy_render::cli::{normalize_cli_args, Cli, Commands, EngineAction};
use holy_render::client::{run_distributed_render, verify_cluster_connection, RenderOptions};
use holy_render::config::{ClusterConfig, HostConfig};
use holy_render::doctor::{fix_windows_firewall, run_doctor};
use holy_render::engines::provision::{detect_all_engines, ensure_engine};
use holy_render::engines::{LocalMode, SplitMode};
use holy_render::host::{start_host_daemon, HostRuntimeOptions};
use holy_render::kit::export_agent_kit_zip;
use holy_render::mcp::run_mcp_stdio_server;

#[tokio::main]
async fn main() -> ExitCode {
    let normalized = normalize_cli_args(std::env::args().collect());
    let cli = Cli::parse_from(normalized);

    // Keep stdout clean for --json, --ndjson, and MCP stdio JSON-RPC!
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("warn"));
    let _ = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .without_time()
        .try_init();

    let (json, ndjson) = (cli.json, cli.ndjson);
    match dispatch(cli).await {
        Ok(code) => code,
        Err(e) => {
            if ndjson {
                println!(
                    "{}",
                    serde_json::json!({"event": "error", "ok": false, "error": format!("{e:#}")})
                );
            } else if json {
                println!(
                    "{}",
                    serde_json::json!({
                        "ok": false,
                        "error": format!("{e:#}")
                    })
                );
            } else {
                eprintln!("Error: {e:#}");
            }
            ExitCode::FAILURE
        }
    }
}

async fn dispatch(cli: Cli) -> Result<ExitCode> {
    let json_mode = cli.json;
    let ndjson_mode = cli.ndjson;
    let cfg_paths = cli.config;
    let first_cfg = cfg_paths.first().map(|p| p.as_path());

    match cli.command {
        Commands::Host(args) => {
            let (mut host_cfg, cfg_file) = HostConfig::prepare(
                args.host_config.as_deref(),
                args.port,
                args.discovery_port,
                args.dashboard_port,
                args.join.as_deref(),
            )?;
            let mut persistent_cfg = host_cfg.clone();
            if args.no_custom_commands {
                host_cfg.allow_custom_commands = false;
            }
            if args.dashboard_lan {
                host_cfg.dashboard_bind_lan = true;
            }
            if let Some(mc) = args.max_concurrency {
                host_cfg.max_concurrent_tasks = mc.max(1);
            }

            let running = start_host_daemon(HostRuntimeOptions {
                config: host_cfg,
                cas_root: None,
                work_root: None,
                enable_discovery: true,
                enable_dashboard: !args.no_dashboard,
            })
            .await?;

            // Commit pairing changes only after the daemon has acquired its locks and ports.
            persistent_cfg.cluster = running.config.cluster.clone();
            persistent_cfg.save_to(&cfg_file)?;

            // Export fresh zero-config holy-render-agent-kit.zip automatically!
            let kit_info = if !args.no_export_kit {
                match export_agent_kit_zip(&running.config.cluster, &args.export_kit) {
                    Ok((p, sz)) => Some((p, sz)),
                    Err(e) => {
                        eprintln!("Warning: could not auto-export kit: {e}");
                        None
                    }
                }
            } else {
                None
            };

            if json_mode {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&serde_json::json!({
                        "ok": true,
                        "mode": "host",
                        "host_id": running.host_id,
                        "cluster_id": running.config.cluster.cluster_id,
                        "tcp_addr": running.tcp_addr.to_string(),
                        "discovery_port": running.config.cluster.discovery_port,
                        "dashboard_url": running.dashboard_addr.map(|a| format!("http://127.0.0.1:{}", a.port())),
                        "host_hints": running.config.cluster.host_hints,
                        "kit_path": kit_info.as_ref().map(|(p, _)| p.to_string_lossy().to_string())
                    }))?
                );
            } else {
                println!("======================================================================");
                println!("  HOLY RENDER HOST — Ready for Collaborative LAN Rendering");
                println!("======================================================================");
                println!("  Cluster ID  : {}", running.config.cluster.cluster_id);
                println!("  Config      : {}", cfg_file.display());
                println!("  LAN TCP     : 0.0.0.0:{}", running.tcp_addr.port());
                println!(
                    "  Discovery   : UDP :{} + Multicast {}",
                    running.config.cluster.discovery_port,
                    running.config.cluster.discovery_multicast
                );
                println!(
                    "  LAN Hints   : {}",
                    running.config.cluster.host_hints.join(", ")
                );
                if let Some(da) = running.dashboard_addr {
                    println!("  Web UI      : http://127.0.0.1:{}", da.port());
                }
                if let Some((kp, sz)) = kit_info {
                    println!(
                        "  Agent Kit   : {} ({:.2} MB) — drop this .zip to any laptop/AI agent!",
                        kp.display(),
                        sz as f64 / (1024.0 * 1024.0)
                    );
                }
                println!("----------------------------------------------------------------------");
                println!("  Press Ctrl+C to stop host daemon.");
            }

            tokio::signal::ctrl_c().await?;
            running.shutdown();
            Ok(ExitCode::SUCCESS)
        }

        Commands::Connect(args) | Commands::Status(args) => {
            let report = verify_cluster_connection(&cfg_paths, &args.hosts, args.timeout).await?;
            if json_mode {
                println!("{}", serde_json::to_string_pretty(&report)?);
            } else {
                if report.cluster_ids.len() > 1 {
                    println!(
                        "Holy Render Clusters ({}): {}",
                        report.cluster_ids.len(),
                        report.cluster_ids.join(", ")
                    );
                } else {
                    println!("Holy Render Cluster: {}", report.cluster_id);
                }
                println!("Config Source      : {}", report.config_sources.join(", "));
                println!(
                    "Local PC           : {} | {} | {} pts",
                    report.local_node.hostname,
                    report.local_node.gpu_summary(),
                    report.local_node.compute_score
                );
                if report.hosts.is_empty() {
                    println!("Remote Hosts       : NONE FOUND (ensure `holy-render.exe host` is running on LAN)");
                } else {
                    println!("Remote Hosts ({}):", report.hosts.len());
                    for h in &report.hosts {
                        let eng_list: Vec<String> = h
                            .engines
                            .iter()
                            .map(|e| format!("{} {}", e.kind, e.version))
                            .collect();
                        println!(
                            "  - {} @ {} | {} ms | {} pts | GPU: {} | via {} | engines: [{}]",
                            h.hostname,
                            h.address,
                            h.latency_ms,
                            h.hardware.compute_score,
                            h.hardware.gpu_summary(),
                            h.discovered_via,
                            eng_list.join(", ")
                        );
                    }
                }
            }

            if args.verify && report.hosts.is_empty() {
                Ok(ExitCode::from(2))
            } else {
                Ok(ExitCode::SUCCESS)
            }
        }

        Commands::Render(args) => {
            let opts = RenderOptions {
                path: args.path,
                sync_dir: args.sync_dir,
                out_dir: args.out,
                engine: Some(args.engine),
                frames: args.frames,
                split_mode: SplitMode::parse(&args.split)?,
                local_mode: LocalMode::parse(&args.local)?,
                samples: args.samples,
                device: args.device,
                format: args.format,
                res_x: args.res_x,
                res_y: args.res_y,
                to_video: args.to_video,
                fps: args.fps,
                ffmpeg_codec: args.codec,
                crf: args.crf,
                custom_cmd: args.cmd,
                custom_preset: args.preset,
                auto_provision: !args.no_auto_provision,
                pack_assets: !args.no_pack,
                require_remote: args.require_remote,
                timeout_secs: args.timeout,
                explicit_hosts: args.hosts,
                ndjson_progress: ndjson_mode,
            };

            let summary = run_distributed_render(&cfg_paths, opts).await?;
            if json_mode && !ndjson_mode {
                println!("{}", serde_json::to_string_pretty(&summary)?);
            } else if !ndjson_mode {
                println!("Render Complete!");
                println!(
                    "  Engine    : {} ({})",
                    summary.engine, summary.split_strategy
                );
                println!(
                    "  Tasks     : {} finished in {:.2}s (straggler rescues: {}, retries: {})",
                    summary.total_tasks,
                    summary.elapsed_ms as f64 / 1000.0,
                    summary.straggler_rescues,
                    summary.retries
                );
                for w in &summary.workers {
                    println!(
                        "  Worker    : {} [{}] — {} tasks ({} pts)",
                        w.name, w.role, w.tasks_completed, w.compute_score
                    );
                }
                println!("  Outputs   : {} file(s)", summary.output_files.len());
                for f in summary.output_files.iter().take(5) {
                    println!("    -> {f}");
                }
                if summary.output_files.len() > 5 {
                    println!("    ... and {} more", summary.output_files.len() - 5);
                }
                if let Some(ref v) = summary.video_output {
                    println!("  Video     : {v}");
                }
            }
            Ok(ExitCode::SUCCESS)
        }

        Commands::Engines(args) => match args.action.unwrap_or(EngineAction::List) {
            EngineAction::List => {
                let engines = detect_all_engines();
                if json_mode {
                    println!(
                        "{}",
                        serde_json::to_string_pretty(&serde_json::json!({
                            "ok": true,
                            "engines": engines
                        }))?
                    );
                } else if engines.is_empty() {
                    println!("No Blender or FFmpeg installations detected.");
                    println!("Install portable versions with:");
                    println!("  holy-render.exe engines install blender");
                    println!("  holy-render.exe engines install ffmpeg");
                } else {
                    for e in engines {
                        println!(
                            "  {} {:<10} {} {}",
                            e.kind,
                            e.version,
                            e.executable,
                            if e.managed { "(portable)" } else { "(system)" }
                        );
                    }
                }
                Ok(ExitCode::SUCCESS)
            }
            EngineAction::Install { engine, version } => {
                let inst = ensure_engine(&engine, version.as_deref(), true).await?;
                if json_mode {
                    println!(
                        "{}",
                        serde_json::to_string_pretty(&serde_json::json!({
                            "ok": true,
                            "installed": inst
                        }))?
                    );
                } else {
                    println!(
                        "Installed {} {} -> {}",
                        inst.kind, inst.version, inst.executable
                    );
                }
                Ok(ExitCode::SUCCESS)
            }
        },

        Commands::ExportKit(args) => {
            let (mut cluster, src) = match ClusterConfig::discover_and_load(first_cfg) {
                Ok(c) => c,
                Err(err)
                    if first_cfg.is_some()
                        || std::env::var("HOLY_RENDER_CONFIG")
                            .is_ok_and(|v| !v.trim().is_empty()) =>
                {
                    return Err(err)
                }
                Err(_) => {
                    let (hc, p) = HostConfig::load_or_init(None, None, None, None, None)?;
                    (hc.cluster, p)
                }
            };
            // Refresh physical LAN host_hints when exporting from local host.json
            if src == holy_render::config::host_config_path() {
                cluster.host_hints = holy_render::config::build_host_hints(cluster.tcp_port);
            }
            let (out_path, size) = export_agent_kit_zip(&cluster, &args.out)?;
            if json_mode {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&serde_json::json!({
                        "ok": true,
                        "kit_path": out_path.to_string_lossy(),
                        "size_bytes": size,
                        "cluster_id": cluster.cluster_id,
                        "host_hints": cluster.host_hints
                    }))?
                );
            } else {
                println!(
                    "Exported self-contained Agent Kit: {} ({:.2} MB)",
                    out_path.display(),
                    size as f64 / (1024.0 * 1024.0)
                );
                println!(
                    "Drop this .zip to any laptop/friend or AI agent — zero manual config needed."
                );
            }
            Ok(ExitCode::SUCCESS)
        }

        Commands::AgentSetup(args) => {
            let exe_path = holy_render::config::clean_canonical_path(&std::env::current_exe()?);
            let exe_dir = exe_path
                .parent()
                .unwrap_or_else(|| Path::new("."))
                .to_path_buf();

            if args.interactive {
                run_interactive_wizard(&exe_path, &cfg_paths).await?;
                return Ok(ExitCode::SUCCESS);
            }

            let roots = EnvRoots::current()?;
            if args.list {
                let list = inspect_targets(&roots);
                if json_mode {
                    println!(
                        "{}",
                        serde_json::to_string_pretty(&serde_json::json!({
                            "ok": true,
                            "targets": list
                        }))?
                    );
                } else {
                    for t in list {
                        let status = if t.mcp_installed {
                            "INSTALLED"
                        } else if t.detected {
                            "detected"
                        } else {
                            "not found"
                        };
                        println!(
                            "  {:<15} [{:<9}] {} ({})",
                            t.id, status, t.display_name, t.config_path
                        );
                    }
                }
                return Ok(ExitCode::SUCCESS);
            }

            let outcomes = run_batch_setup(
                &roots,
                &exe_path,
                &args.target,
                args.custom_json.as_deref(),
                args.uninstall,
            )?;

            let path_changed = if args.remove_from_path {
                remove_dir_from_user_path(&exe_dir).unwrap_or(false)
            } else if args.add_to_path {
                add_dir_to_user_path(&exe_dir).unwrap_or(false)
            } else {
                false
            };

            if json_mode {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&serde_json::json!({
                        "ok": true,
                        "action": if args.uninstall { "uninstall" } else { "install" },
                        "path_updated": path_changed,
                        "outcomes": outcomes
                    }))?
                );
            } else {
                for o in &outcomes {
                    println!(
                        "  [{}] {} -> {} ({})",
                        o.action.to_uppercase(),
                        o.display_name,
                        o.config_path,
                        o.detail
                    );
                }
                if path_changed {
                    println!("  [PATH] Updated user PATH for {}", exe_dir.display());
                }
            }
            Ok(ExitCode::SUCCESS)
        }

        Commands::Doctor(args) => {
            let mut firewall_fix_msg = None;
            if args.fix_firewall {
                firewall_fix_msg = Some(fix_windows_firewall(args.port, args.discovery_port)?);
            }
            let report = run_doctor();
            if json_mode {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&serde_json::json!({
                        "ok": true,
                        "doctor": report,
                        "firewall_fix": firewall_fix_msg
                    }))?
                );
            } else {
                println!(
                    "Holy Render Doctor v{} ({})",
                    report.version, report.git_hash
                );
                println!(
                    "  Host       : {} ({}/{})",
                    report.hardware.hostname, report.hardware.os, report.hardware.arch
                );
                println!(
                    "  CPU        : {} ({}C/{}T)",
                    report.hardware.cpu_brand,
                    report.hardware.physical_cores,
                    report.hardware.logical_cores
                );
                println!(
                    "  GPU        : {} | Backends: {:?}",
                    report.hardware.gpu_summary(),
                    report.hardware.gpu_backends
                );
                println!("  Score      : {} pts", report.hardware.compute_score);
                println!("  LAN NICs   :");
                for nic in &report.lan_interfaces {
                    let kind = if nic.is_vpn {
                        "vpn"
                    } else if nic.is_virtual {
                        "virtual"
                    } else {
                        "physical"
                    };
                    println!(
                        "    - {} | ip={} bcast={} | {} (prio {})",
                        nic.name, nic.ip, nic.broadcast, kind, nic.priority
                    );
                }
                println!("  Firewall   : {}", report.firewall_note);
                if let Some(m) = firewall_fix_msg {
                    println!("  FW Action  : {m}");
                }
                println!("  Engines    : {} detected", report.engines.len());
                for e in &report.engines {
                    println!("    - {} {} ({})", e.kind, e.version, e.executable);
                }
            }
            Ok(ExitCode::SUCCESS)
        }

        Commands::Mcp => {
            run_mcp_stdio_server(cfg_paths).await?;
            Ok(ExitCode::SUCCESS)
        }
    }
}
