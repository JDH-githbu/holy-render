use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, oneshot, watch, Mutex, RwLock};
use tracing::{debug, info, warn};
use uuid::Uuid;

use crate::cas::{compress_bytes_zstd, hash_file, CasStore, StreamingBlobReceiver};
use crate::config::{cas_dir, work_dir, HostConfig, PROTOCOL_VERSION};
use crate::crypto::{
    compute_client_proof, compute_host_proof, constant_time_eq, derive_session_keys,
    random_nonce32, read_plain_frame, write_plain_frame, EncryptedReader, EncryptedWriter,
};
use crate::dashboard::{start_dashboard_server, DashboardHub, DashboardNode};
use crate::discovery::{run_discovery_responder, HostAnnounceProvider};
use crate::engines::blender::probe_blend;
use crate::engines::execute_task_locally;
use crate::engines::provision::{detect_all_engines, ensure_engine, find_best_engine};
use crate::hardware::NodeHardware;
use crate::protocol::{EngineInstall, HandshakeMsg, TaskArtifact, TaskDispatch, WireMsg};

pub struct RunningHost {
    pub host_id: String,
    pub tcp_addr: SocketAddr,
    pub dashboard_addr: Option<SocketAddr>,
    pub config: HostConfig,
    pub shutdown_tx: watch::Sender<bool>,
    pub hub: Arc<DashboardHub>,
}

impl RunningHost {
    pub fn shutdown(&self) {
        let _ = self.shutdown_tx.send(true);
    }
}

pub struct HostRuntimeOptions {
    pub config: HostConfig,
    pub cas_root: Option<PathBuf>,
    pub work_root: Option<PathBuf>,
    pub enable_discovery: bool,
    pub enable_dashboard: bool,
}

/// Start the full Holy Render Host Daemon (TCP worker server + UDP discovery + optional Web dashboard).
pub async fn start_host_daemon(opts: HostRuntimeOptions) -> Result<RunningHost> {
    let mut config = opts.config;
    let host_id = Uuid::new_v4().to_string();

    let cas_root = opts.cas_root.unwrap_or_else(cas_dir);
    let work_root = opts.work_root.unwrap_or_else(work_dir);
    std::fs::create_dir_all(&work_root)?;
    let cas = Arc::new(CasStore::new(
        cas_root,
        config.cas_limit_gb.saturating_mul(1024 * 1024 * 1024),
    )?);

    let tcp_listener = TcpListener::bind(("0.0.0.0", config.cluster.tcp_port))
        .await
        .with_context(|| format!("Failed to bind Host TCP port {}", config.cluster.tcp_port))?;
    let tcp_addr = tcp_listener.local_addr()?;
    config.cluster.tcp_port = tcp_addr.port();

    let hw = NodeHardware::probe();
    let engines = detect_all_engines();
    let hw_shared = Arc::new(RwLock::new(hw.clone()));
    let engines_shared = Arc::new(RwLock::new(engines.clone()));

    let hub = DashboardHub::new(
        config.cluster.clone(),
        host_id.clone(),
        &hw,
        engines.clone(),
        cas.total_bytes(),
    );

    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    // Optional embedded Web Dashboard
    let dashboard_addr = if opts.enable_dashboard {
        let (addr, _handle) =
            start_dashboard_server(Arc::clone(&hub), config.dashboard_port, shutdown_rx.clone())
                .await?;
        config.dashboard_port = addr.port();
        Some(addr)
    } else {
        None
    };

    // Optional UDP/Multicast LAN Discovery Responder
    if opts.enable_discovery {
        let provider = Arc::new(HostAnnounceProvider {
            host_id: host_id.clone(),
            tcp_port: tcp_addr.port(),
            dashboard_port: dashboard_addr.map(|a| a.port()).unwrap_or(0),
            cluster: config.cluster.clone(),
            hardware: Arc::clone(&hw_shared),
            engines: Arc::clone(&engines_shared),
        });
        let sd = shutdown_rx.clone();
        tokio::spawn(async move {
            if let Err(e) = run_discovery_responder(provider, sd).await {
                warn!("LAN discovery responder stopped: {e}");
            }
        });
    }

    // Periodic telemetry refresh task (updates CPU/RAM/CAS on dashboard every 3s)
    {
        let hub_t = Arc::clone(&hub);
        let hw_t = Arc::clone(&hw_shared);
        let cas_t = Arc::clone(&cas);
        let hid_t = host_id.clone();
        let mut sd = shutdown_rx.clone();
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_secs(3));
            loop {
                tokio::select! {
                    _ = sd.changed() => {
                        if *sd.borrow() { break; }
                    }
                    _ = ticker.tick() => {
                        let fresh = tokio::task::spawn_blocking(NodeHardware::probe).await;
                        if let Ok(new_hw) = fresh {
                            *hw_t.write().await = new_hw.clone();
                            hub_t.update_cas_and_hw(&hid_t, &new_hw, cas_t.total_bytes()).await;
                        }
                    }
                }
            }
        });
    }

    hub.push_log(format!(
        "Host online on TCP :{} (GPU: {}, score: {} pts)",
        tcp_addr.port(),
        hw.gpu_summary(),
        hw.compute_score
    ))
    .await;

    // Accept loop
    let shared_ctx = Arc::new(HostSharedCtx {
        host_id: host_id.clone(),
        config: config.clone(),
        cas,
        work_root,
        hw: hw_shared,
        engines: engines_shared,
        hub: Arc::clone(&hub),
    });

    let mut accept_sd = shutdown_rx.clone();
    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = accept_sd.changed() => {
                    if *accept_sd.borrow() {
                        break;
                    }
                }
                accepted = tcp_listener.accept() => {
                    match accepted {
                        Ok((stream, peer)) => {
                            let ctx = Arc::clone(&shared_ctx);
                            tokio::spawn(async move {
                                if let Err(e) = handle_client_connection(stream, peer, ctx).await {
                                    debug!("Client {peer} closed: {e}");
                                }
                            });
                        }
                        Err(e) => warn!("TCP accept error: {e}"),
                    }
                }
            }
        }
    });

    Ok(RunningHost {
        host_id,
        tcp_addr,
        dashboard_addr,
        config,
        shutdown_tx,
        hub,
    })
}

struct HostSharedCtx {
    host_id: String,
    config: HostConfig,
    cas: Arc<CasStore>,
    work_root: PathBuf,
    hw: Arc<RwLock<NodeHardware>>,
    engines: Arc<RwLock<Vec<EngineInstall>>>,
    hub: Arc<DashboardHub>,
}

async fn handle_client_connection(
    stream: TcpStream,
    peer: SocketAddr,
    ctx: Arc<HostSharedCtx>,
) -> Result<()> {
    let _ = stream.set_nodelay(true);
    let auth_key = ctx.config.cluster.auth_key()?;
    let (mut rd, mut wr) = stream.into_split();

    // 1. Mutual BLAKE3-HMAC handshake
    let hello_raw = tokio::time::timeout(Duration::from_secs(5), read_plain_frame(&mut rd))
        .await
        .context("Handshake ClientHello timeout")??;
    let hello: HandshakeMsg = bincode::deserialize(&hello_raw)?;

    let (client_nonce, client_id, client_hw) = match hello {
        HandshakeMsg::ClientHello {
            protocol_version,
            cluster_id,
            client_nonce,
            client_id,
            client_hardware,
        } => {
            if protocol_version != PROTOCOL_VERSION {
                let rej = HandshakeMsg::AuthRejected {
                    reason: format!("Protocol mismatch: host={PROTOCOL_VERSION}, client={protocol_version}"),
                };
                let _ = write_plain_frame(&mut wr, &bincode::serialize(&rej)?).await;
                bail!("Protocol version mismatch from {peer}");
            }
            if cluster_id != ctx.config.cluster.cluster_id {
                let rej = HandshakeMsg::AuthRejected {
                    reason: "Cluster ID mismatch".to_string(),
                };
                let _ = write_plain_frame(&mut wr, &bincode::serialize(&rej)?).await;
                bail!("Cluster ID mismatch from {peer}");
            }
            (client_nonce, client_id, client_hardware)
        }
        _ => bail!("Expected ClientHello from {peer}"),
    };

    let host_nonce = random_nonce32();
    let host_proof = compute_host_proof(
        &auth_key,
        &ctx.config.cluster.cluster_id,
        &client_nonce,
        &host_nonce,
    );
    let hw_now = ctx.hw.read().await.clone();
    let engines_now = ctx.engines.read().await.clone();

    let challenge = HandshakeMsg::HostChallenge {
        host_nonce,
        host_proof,
        host_id: ctx.host_id.clone(),
        host_hardware: hw_now,
        dashboard_port: ctx.config.dashboard_port,
        engines: engines_now,
    };
    write_plain_frame(&mut wr, &bincode::serialize(&challenge)?).await?;

    let auth_raw = tokio::time::timeout(Duration::from_secs(5), read_plain_frame(&mut rd))
        .await
        .context("Handshake ClientAuth timeout")??;
    match bincode::deserialize::<HandshakeMsg>(&auth_raw)? {
        HandshakeMsg::ClientAuth { client_proof } => {
            let expected = compute_client_proof(
                &auth_key,
                &ctx.config.cluster.cluster_id,
                &host_nonce,
                &client_nonce,
            );
            if !constant_time_eq(&client_proof, &expected) {
                let rej = HandshakeMsg::AuthRejected {
                    reason: "Invalid cluster authentication token".to_string(),
                };
                let _ = write_plain_frame(&mut wr, &bincode::serialize(&rej)?).await;
                bail!("Invalid client auth proof from {peer}");
            }
        }
        _ => bail!("Expected ClientAuth from {peer}"),
    }

    write_plain_frame(&mut wr, &bincode::serialize(&HandshakeMsg::AuthAccepted)?).await?;

    let (c2h_key, h2c_key) = derive_session_keys(&auth_key, &client_nonce, &host_nonce);
    let mut enc_reader = EncryptedReader::new(rd, &c2h_key);
    let enc_writer = EncryptedWriter::new(wr, &h2c_key);

    // Register connected client on Dashboard
    ctx.hub
        .upsert_node(DashboardNode::from_hw(
            client_id.clone(),
            "client",
            peer.ip().to_string(),
            &client_hw,
        ))
        .await;
    ctx.hub
        .push_log(format!(
            "Client '{}' connected from {} ({} pts)",
            client_hw.hostname, peer.ip(), client_hw.compute_score
        ))
        .await;

    // Dedicated writer task so task executions can stream progress & results concurrently
    let (out_tx, mut out_rx) = mpsc::channel::<WireMsg>(128);
    let writer_handle = tokio::spawn(async move {
        let mut w = enc_writer;
        while let Some(msg) = out_rx.recv().await {
            if w.send_msg(&msg).await.is_err() {
                break;
            }
        }
    });

    // Track in-flight streaming blobs & running tasks for cancellation
    let mut blob_receivers: HashMap<String, StreamingBlobReceiver> = HashMap::new();
    let active_cancels: Arc<Mutex<HashMap<(String, u64), oneshot::Sender<()>>>> =
        Arc::new(Mutex::new(HashMap::new()));

    loop {
        let msg: WireMsg = match enc_reader.recv_msg().await {
            Ok(m) => m,
            Err(_) => break,
        };

        match msg {
            WireMsg::Ping { seq } => {
                let hw = ctx.hw.read().await.clone();
                let engines = ctx.engines.read().await.clone();
                let _ = out_tx
                    .send(WireMsg::Pong {
                        seq,
                        hardware: hw,
                        engines,
                        cas_bytes: ctx.cas.total_bytes(),
                    })
                    .await;
            }
            WireMsg::CheckBlobs { hashes } => {
                let missing = ctx.cas.missing_hashes(&hashes);
                let _ = out_tx.send(WireMsg::MissingBlobs { missing }).await;
            }
            WireMsg::BlobStart { blake3, .. } => {
                match StreamingBlobReceiver::start((*ctx.cas).clone(), blake3.clone()) {
                    Ok(rec) => {
                        blob_receivers.insert(blake3, rec);
                    }
                    Err(e) => {
                        let _ = out_tx
                            .send(WireMsg::BlobAck {
                                blake3,
                                ok: false,
                                error: Some(e.to_string()),
                            })
                            .await;
                    }
                }
            }
            WireMsg::BlobChunk {
                blake3,
                zstd_chunk,
                is_last,
            } => {
                let write_res = match blob_receivers.get_mut(&blake3) {
                    Some(rec) => rec.write_zstd_chunk(&zstd_chunk),
                    None => Err(anyhow::anyhow!("No active BlobStart for {blake3}")),
                };

                if let Err(e) = write_res {
                    blob_receivers.remove(&blake3);
                    let _ = out_tx
                        .send(WireMsg::BlobAck {
                            blake3,
                            ok: false,
                            error: Some(e.to_string()),
                        })
                        .await;
                } else if is_last {
                    if let Some(rec) = blob_receivers.remove(&blake3) {
                        match rec.finish() {
                            Ok(_) => {
                                let _ = out_tx
                                    .send(WireMsg::BlobAck {
                                        blake3,
                                        ok: true,
                                        error: None,
                                    })
                                    .await;
                            }
                            Err(e) => {
                                let _ = out_tx
                                    .send(WireMsg::BlobAck {
                                        blake3,
                                        ok: false,
                                        error: Some(e.to_string()),
                                    })
                                    .await;
                            }
                        }
                    }
                }
            }
            WireMsg::EnsureEngine {
                kind,
                desired_version,
                allow_download,
            } => {
                let allowed = allow_download && ctx.config.auto_provision_engines;
                let res = ensure_engine(&kind, desired_version.as_deref(), allowed).await;
                match res {
                    Ok(inst) => {
                        let all = detect_all_engines();
                        *ctx.engines.write().await = all.clone();
                        ctx.hub.set_engines(all).await;
                        let _ = out_tx
                            .send(WireMsg::EnsureEngineResult {
                                ok: true,
                                install: Some(inst),
                                error: None,
                            })
                            .await;
                    }
                    Err(e) => {
                        let _ = out_tx
                            .send(WireMsg::EnsureEngineResult {
                                ok: false,
                                install: None,
                                error: Some(e.to_string()),
                            })
                            .await;
                    }
                }
            }
            WireMsg::ProbeBlend {
                job_id,
                blend_rel_path,
                manifest,
            } => {
                let ctx_p = Arc::clone(&ctx);
                let tx_p = out_tx.clone();
                tokio::spawn(async move {
                    let res: Result<String> = async {
                        let engine = ensure_engine(
                            "blender",
                            None,
                            ctx_p.config.auto_provision_engines,
                        )
                        .await?;
                        let ws = ctx_p.work_root.join(format!("probe-{job_id}"));
                        ctx_p.cas.materialize_manifest(&manifest, &ws)?;
                        let probe =
                            probe_blend(std::path::Path::new(&engine.executable), &ws.join(&blend_rel_path))
                                .await?;
                        let _ = std::fs::remove_dir_all(&ws);
                        Ok(serde_json::to_string(&probe)?)
                    }
                    .await;

                    let msg = match res {
                        Ok(json) => WireMsg::ProbeBlendResult {
                            ok: true,
                            probe_json: Some(json),
                            error: None,
                        },
                        Err(e) => WireMsg::ProbeBlendResult {
                            ok: false,
                            probe_json: None,
                            error: Some(e.to_string()),
                        },
                    };
                    let _ = tx_p.send(msg).await;
                });
            }
            WireMsg::DispatchTask(dispatch) => {
                let (cancel_tx, cancel_rx) = oneshot::channel();
                active_cancels
                    .lock()
                    .await
                    .insert((dispatch.task_id.clone(), dispatch.attempt_id), cancel_tx);

                let ctx_t = Arc::clone(&ctx);
                let tx_t = out_tx.clone();
                let cancels_t = Arc::clone(&active_cancels);
                tokio::spawn(async move {
                    run_dispatched_task(dispatch, ctx_t, tx_t, cancels_t, cancel_rx).await;
                });
            }
            WireMsg::CancelTask {
                task_id,
                attempt_id,
            } => {
                if let Some(tx) = active_cancels.lock().await.remove(&(task_id, attempt_id)) {
                    let _ = tx.send(());
                }
            }
            WireMsg::JobFinished { job_id } => {
                ctx.hub.clear_active_job(&job_id).await;
                ctx.hub
                    .push_log(format!("Job {} finished", &job_id[..job_id.len().min(8)]))
                    .await;
            }
            _ => {}
        }
    }

    // Cancel any tasks still running for disconnected client
    for (_, tx) in active_cancels.lock().await.drain() {
        let _ = tx.send(());
    }
    drop(out_tx);
    let _ = writer_handle.await;
    ctx.hub.remove_node(&client_id).await;
    ctx.hub
        .push_log(format!("Client '{}' disconnected", client_hw.hostname))
        .await;
    info!("Client {peer} ({}) disconnected cleanly", client_hw.hostname);
    Ok(())
}

async fn run_dispatched_task(
    dispatch: TaskDispatch,
    ctx: Arc<HostSharedCtx>,
    out_tx: mpsc::Sender<WireMsg>,
    active_cancels: Arc<Mutex<HashMap<(String, u64), oneshot::Sender<()>>>>,
    cancel_rx: oneshot::Receiver<()>,
) {
    let t0 = Instant::now();
    let host_name = ctx.hw.read().await.hostname.clone();
    ctx.hub
        .record_task_state(
            &dispatch.job_id,
            &dispatch.engine_kind,
            &dispatch.job_label,
            dispatch.total_tasks_in_job,
            &dispatch.task_id,
            &dispatch.label,
            "running",
            Some(host_name.clone()),
            Some("host".to_string()),
        )
        .await;

    let job_dir = ctx
        .work_root
        .join(format!("task-{}-{}", dispatch.task_id, dispatch.attempt_id));
    let ws_dir = job_dir.join("ws");
    let out_dir = job_dir.join("out");

    let run_res: Result<(String, Vec<TaskArtifact>, Option<Vec<u8>>)> = async {
        ctx.cas.materialize_manifest(&dispatch.manifest, &ws_dir)?;
        let engine_install = if dispatch.engine_kind == "custom" {
            None
        } else {
            find_best_engine(
                &dispatch.engine_kind,
                dispatch.required_engine_version.as_deref(),
            )
            .or(Some(
                ensure_engine(
                    &dispatch.engine_kind,
                    dispatch.required_engine_version.as_deref(),
                    ctx.config.auto_provision_engines,
                )
                .await?,
            ))
        };

        let tx_prog = out_tx.clone();
        let jid = dispatch.job_id.clone();
        let tid = dispatch.task_id.clone();
        let aid = dispatch.attempt_id;
        let local_res = execute_task_locally(
            &dispatch.payload,
            &ws_dir,
            &out_dir,
            engine_install.as_ref(),
            cancel_rx,
            move |pct, detail| {
                let _ = tx_prog.try_send(WireMsg::TaskProgress {
                    job_id: jid.clone(),
                    task_id: tid.clone(),
                    attempt_id: aid,
                    percent: pct,
                    detail,
                });
            },
        )
        .await?;

        let mut artifacts = Vec::new();
        let mut preview_png: Option<Vec<u8>> = None;

        for file_path in &local_res.output_files {
            let raw = std::fs::read(file_path)?;
            let (h, raw_size) = hash_file(file_path)?;
            if preview_png.is_none()
                && file_path
                    .extension()
                    .and_then(|e| e.to_str())
                    .map(|e| e.eq_ignore_ascii_case("png"))
                    .unwrap_or(false)
                && raw.len() <= 8 * 1024 * 1024
            {
                preview_png = Some(raw.clone());
            }
            let zstd_bytes = compress_bytes_zstd(&raw)?;
            let filename = file_path
                .file_name()
                .and_then(|n| n.to_str())
                .unwrap_or("output.bin")
                .to_string();
            artifacts.push(TaskArtifact {
                filename,
                zstd_bytes,
                raw_size,
                blake3: h,
            });
        }

        Ok((local_res.device_used, artifacts, preview_png))
    }
    .await;

    active_cancels
        .lock()
        .await
        .remove(&(dispatch.task_id.clone(), dispatch.attempt_id));
    let _ = std::fs::remove_dir_all(&job_dir);

    match run_res {
        Ok((device_used, artifacts, preview_png)) => {
            if let Some(png) = preview_png {
                ctx.hub
                    .set_preview_png(&png, format!("{} ({})", dispatch.label, device_used))
                    .await;
            }
            ctx.hub
                .record_task_state(
                    &dispatch.job_id,
                    &dispatch.engine_kind,
                    &dispatch.job_label,
                    dispatch.total_tasks_in_job,
                    &dispatch.task_id,
                    &dispatch.label,
                    "done",
                    Some(host_name),
                    Some("host".to_string()),
                )
                .await;
            let _ = out_tx
                .send(WireMsg::TaskCompleted {
                    job_id: dispatch.job_id,
                    task_id: dispatch.task_id,
                    attempt_id: dispatch.attempt_id,
                    elapsed_ms: t0.elapsed().as_millis() as u64,
                    device_used,
                    artifacts,
                })
                .await;
        }
        Err(e) => {
            let err_s = e.to_string();
            let status = if err_s.to_lowercase().contains("cancel") {
                "pending"
            } else {
                "failed"
            };
            ctx.hub
                .record_task_state(
                    &dispatch.job_id,
                    &dispatch.engine_kind,
                    &dispatch.job_label,
                    dispatch.total_tasks_in_job,
                    &dispatch.task_id,
                    &dispatch.label,
                    status,
                    Some(host_name),
                    Some("host".to_string()),
                )
                .await;
            let _ = out_tx
                .send(WireMsg::TaskFailed {
                    job_id: dispatch.job_id,
                    task_id: dispatch.task_id,
                    attempt_id: dispatch.attempt_id,
                    error: err_s,
                })
                .await;
        }
    }
}
