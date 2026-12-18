use std::collections::{HashMap, HashSet};
use std::fs::File;
use std::io::{Read, Write};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, oneshot, watch, Mutex, RwLock, Semaphore};
use tracing::{debug, info, warn};
use uuid::Uuid;

use crate::cas::{
    hash_file, sanitize_filename, sanitize_id, sanitize_relative_path, CasStore,
    StreamingBlobReceiver, BLOB_STREAM_CHUNK_SIZE,
};
use crate::config::{cas_dir, work_dir, HostConfig, PROTOCOL_VERSION};
use crate::crypto::{
    compute_client_proof, compute_host_proof, constant_time_eq, derive_session_keys,
    random_nonce32, read_plain_frame, write_plain_frame, EncryptedReader, EncryptedWriter,
};
use crate::dashboard::{start_dashboard_server, DashboardHub, DashboardNode};
use crate::discovery::{run_discovery_responder, HostAnnounceProvider};
use crate::engines::blender::probe_blend;
use crate::engines::execute_task_locally;
use crate::engines::ffmpeg::probe_video;
use crate::engines::provision::{detect_all_engines, ensure_engine};
use crate::hardware::NodeHardware;
use crate::protocol::{
    bincode_deserialize_bounded, bincode_serialize, EngineInstall, HandshakeMsg, TaskDispatch,
    TaskPayload, WireMsg, MAX_HANDSHAKE_BYTES,
};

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
    // Older hosts have no directory lock. Claim the TCP port before touching their files.
    let tcp_listener = TcpListener::bind(("0.0.0.0", config.cluster.tcp_port))
        .await
        .with_context(|| format!("Failed to bind Host TCP port {}", config.cluster.tcp_port))?;
    let tcp_addr = tcp_listener.local_addr()?;
    if config.cluster.tcp_port == 0 {
        config.cluster.tcp_port = tcp_addr.port();
        config.cluster.host_hints = crate::config::build_host_hints(tcp_addr.port());
    }

    // Never sweep another live daemon's workspace, even when a different port is requested.
    let mut root_locks = Vec::new();
    for root in [&work_root, &cas_root] {
        std::fs::create_dir_all(root)?;
        let lock = File::options()
            .write(true)
            .create(true)
            .truncate(false)
            .open(root.join(".host.lock"))?;
        lock.try_lock()
            .with_context(|| format!("Host directory already in use: {}", root.display()))?;
        root_locks.push(lock);
    }

    // Sweep stale orphan task/probe dirs and incomplete .part-*/.tmp-* blobs left over from prior crashes/SIGKILL
    {
        let wr_clean = work_root.clone();
        let cr_clean = cas_root.clone();
        let _ =
            tokio::task::spawn_blocking(move || cleanup_orphans_on_startup(&wr_clean, &cr_clean))
                .await;
    }

    let cas_limit = config.cas_limit_gb.saturating_mul(1024 * 1024 * 1024);
    let cas =
        Arc::new(tokio::task::spawn_blocking(move || CasStore::new(cas_root, cas_limit)).await??);

    let hw = tokio::task::spawn_blocking(NodeHardware::probe).await?;
    let engines = tokio::task::spawn_blocking(detect_all_engines).await?;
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

    // Optional embedded Web Dashboard (localhost-only by default; opt-in LAN via dashboard_bind_lan)
    let dashboard_addr = if opts.enable_dashboard {
        let (addr, _handle) = start_dashboard_server(
            Arc::clone(&hub),
            config.dashboard_port,
            config.dashboard_bind_lan,
            shutdown_rx.clone(),
        )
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

    // Periodic telemetry refresh (uses O(1) cas.total_bytes() — zero WalkDir overhead!)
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
                    result = sd.changed() => {
                        if result.is_err() || *sd.borrow() { break; }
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

    let max_conc = config.max_concurrent_tasks.clamp(1, Semaphore::MAX_PERMITS);
    let shared_ctx = Arc::new(HostSharedCtx {
        host_id: host_id.clone(),
        config: config.clone(),
        cas,
        work_root,
        hw: hw_shared,
        engines: engines_shared,
        hub: Arc::clone(&hub),
        _root_locks: root_locks,
        shutdown: shutdown_rx.clone(),
        active_tasks: Arc::new(AtomicUsize::new(0)),
        task_semaphore: Arc::new(Semaphore::new(max_conc)),
    });

    let mut accept_sd = shutdown_rx.clone();
    tokio::spawn(async move {
        loop {
            tokio::select! {
                result = accept_sd.changed() => {
                    if result.is_err() || *accept_sd.borrow() {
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

type ActiveCancels = Arc<Mutex<HashMap<(String, u64), oneshot::Sender<()>>>>;

struct HostSharedCtx {
    _root_locks: Vec<File>,
    shutdown: watch::Receiver<bool>,
    host_id: String,
    config: HostConfig,
    cas: Arc<CasStore>,
    work_root: PathBuf,
    hw: Arc<RwLock<NodeHardware>>,
    engines: Arc<RwLock<Vec<EngineInstall>>>,
    hub: Arc<DashboardHub>,
    active_tasks: Arc<AtomicUsize>,
    task_semaphore: Arc<Semaphore>,
}

fn cleanup_orphans_on_startup(work_root: &std::path::Path, cas_root: &std::path::Path) {
    if let Ok(rd) = std::fs::read_dir(work_root) {
        for entry in rd.flatten() {
            let name = entry.file_name().to_string_lossy().to_string();
            if name.starts_with("task-") || name.starts_with("probe-") {
                let p = entry.path();
                if p.is_dir() {
                    let _ = std::fs::remove_dir_all(&p);
                } else {
                    let _ = std::fs::remove_file(&p);
                }
            }
        }
    }
    if cas_root.is_dir() {
        for entry in walkdir::WalkDir::new(cas_root).into_iter().flatten() {
            if !entry.file_type().is_file() {
                continue;
            }
            let name = entry.file_name().to_string_lossy();
            if name.contains(".part-") || name.contains(".tmp-") {
                let _ = std::fs::remove_file(entry.path());
            }
        }
    }
}

/// RAII Windows anti-sleep guard: keeps the Host PC awake while >= 1 render task is running
/// (preventing overnight renders from dropping mid-job), and restores normal sleep once idle.
struct RenderAwakeGuard {
    counter: Arc<AtomicUsize>,
}

impl RenderAwakeGuard {
    fn acquire(counter: Arc<AtomicUsize>) -> Self {
        let prev = counter.fetch_add(1, Ordering::SeqCst);
        if prev == 0 {
            set_system_awake(true);
        }
        Self { counter }
    }
}

impl Drop for RenderAwakeGuard {
    fn drop(&mut self) {
        let prev = self.counter.fetch_sub(1, Ordering::SeqCst);
        if prev == 1 {
            set_system_awake(false);
        }
    }
}

#[cfg(windows)]
fn set_system_awake(keep_awake: bool) {
    use std::sync::mpsc as std_mpsc;
    use std::sync::OnceLock;

    const ES_CONTINUOUS: u32 = 0x8000_0000;
    const ES_SYSTEM_REQUIRED: u32 = 0x0000_0001;
    #[link(name = "kernel32")]
    extern "system" {
        fn SetThreadExecutionState(esFlags: u32) -> u32;
    }

    // SetThreadExecutionState is bound to the calling OS thread!
    // Always route acquire/release through ONE dedicated OS thread so Tokio work-stealing
    // can never strand ES_CONTINUOUS on a different worker thread.
    static POWER_TX: OnceLock<std_mpsc::Sender<bool>> = OnceLock::new();
    let tx = POWER_TX.get_or_init(|| {
        let (tx, rx) = std_mpsc::channel::<bool>();
        let _ = std::thread::Builder::new()
            .name("holy-power-guard".into())
            .spawn(move || {
                while let Ok(awake) = rx.recv() {
                    let flags = if awake {
                        ES_CONTINUOUS | ES_SYSTEM_REQUIRED
                    } else {
                        ES_CONTINUOUS
                    };
                    unsafe {
                        let _ = SetThreadExecutionState(flags);
                    }
                }
            });
        tx
    });
    let _ = tx.send(keep_awake);
}

#[cfg(not(windows))]
fn set_system_awake(_keep_awake: bool) {}

async fn handle_client_connection(
    stream: TcpStream,
    peer: SocketAddr,
    ctx: Arc<HostSharedCtx>,
) -> Result<()> {
    let _ = stream.set_nodelay(true);
    let auth_key = ctx.config.cluster.auth_key()?;
    let (mut rd, mut wr) = stream.into_split();

    // 1. Bounded pre-auth mutual BLAKE3-HMAC handshake
    let hello_raw = tokio::time::timeout(Duration::from_secs(5), read_plain_frame(&mut rd))
        .await
        .context("Handshake ClientHello timeout")??;
    let hello: HandshakeMsg = bincode_deserialize_bounded(&hello_raw, MAX_HANDSHAKE_BYTES)?;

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
                    reason: format!(
                        "Protocol mismatch: host={PROTOCOL_VERSION}, client={protocol_version}"
                    ),
                };
                let _ = write_plain_frame(&mut wr, &bincode_serialize(&rej)?).await;
                bail!("Protocol version mismatch from {peer}");
            }
            if cluster_id != ctx.config.cluster.cluster_id {
                let rej = HandshakeMsg::AuthRejected {
                    reason: "Cluster ID mismatch".to_string(),
                };
                let _ = write_plain_frame(&mut wr, &bincode_serialize(&rej)?).await;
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
    write_plain_frame(&mut wr, &bincode_serialize(&challenge)?).await?;

    let auth_raw = tokio::time::timeout(Duration::from_secs(5), read_plain_frame(&mut rd))
        .await
        .context("Handshake ClientAuth timeout")??;
    match bincode_deserialize_bounded::<HandshakeMsg>(&auth_raw, MAX_HANDSHAKE_BYTES)? {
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
                let _ = write_plain_frame(&mut wr, &bincode_serialize(&rej)?).await;
                bail!("Invalid client auth proof from {peer}");
            }
        }
        _ => bail!("Expected ClientAuth from {peer}"),
    }

    write_plain_frame(&mut wr, &bincode_serialize(&HandshakeMsg::AuthAccepted)?).await?;

    let (c2h_key, h2c_key) = derive_session_keys(&auth_key, &client_nonce, &host_nonce);
    let mut enc_reader = EncryptedReader::new(rd, &c2h_key);
    let enc_writer = EncryptedWriter::new(wr, &h2c_key);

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
            client_hw.hostname,
            peer.ip(),
            client_hw.compute_score
        ))
        .await;

    let (out_tx, mut out_rx) = mpsc::channel::<WireMsg>(8);
    let writer_handle = tokio::spawn(async move {
        let mut w = enc_writer;
        while let Some(msg) = out_rx.recv().await {
            if w.send_msg(&msg).await.is_err() {
                break;
            }
        }
    });

    // Track in-flight streaming blobs behind StdMutex so all disk decompression runs on spawn_blocking!
    let mut blob_receivers: HashMap<String, Arc<StdMutex<Option<StreamingBlobReceiver>>>> =
        HashMap::new();
    let active_cancels: ActiveCancels = Arc::new(Mutex::new(HashMap::new()));

    let mut jobs = HashSet::new();
    let mut tasks = tokio::task::JoinSet::new();
    let mut requests = tokio::task::JoinSet::new();
    let mut shutdown = ctx.shutdown.clone();
    loop {
        while tasks.try_join_next().is_some() {}
        while requests.try_join_next().is_some() {}
        let msg: WireMsg = tokio::select! {
            _ = shutdown.wait_for(|stop| *stop) => break,
            _ = out_tx.closed() => break,
            result = enc_reader.recv_msg() => match result {
                Ok(m) => m,
                Err(_) => break,
            },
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
                let cas = Arc::clone(&ctx.cas);
                let tx_c = out_tx.clone();
                requests.spawn(async move {
                    let missing = tokio::task::spawn_blocking(move || cas.missing_hashes(&hashes))
                        .await
                        .unwrap_or_default();
                    let _ = tx_c.send(WireMsg::MissingBlobs { missing }).await;
                });
            }
            WireMsg::BlobStart { blake3, raw_size } => {
                let cas = (*ctx.cas).clone();
                let hash_c = blake3.clone();
                match tokio::task::spawn_blocking(move || {
                    StreamingBlobReceiver::start(cas, hash_c, raw_size)
                })
                .await
                {
                    Ok(Ok(rec)) => {
                        blob_receivers.insert(blake3, Arc::new(StdMutex::new(Some(rec))));
                    }
                    Ok(Err(e)) => {
                        let _ = out_tx
                            .send(WireMsg::BlobAck {
                                blake3,
                                ok: false,
                                error: Some(e.to_string()),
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
            WireMsg::BlobChunk {
                blake3,
                zstd_chunk,
                is_last,
            } => {
                let rec_arc = if is_last {
                    blob_receivers.remove(&blake3)
                } else {
                    blob_receivers.get(&blake3).cloned()
                };

                let Some(rec_arc) = rec_arc else {
                    let _ = out_tx
                        .send(WireMsg::BlobAck {
                            blake3,
                            ok: false,
                            error: Some("No active BlobStart for hash".into()),
                        })
                        .await;
                    continue;
                };

                let res = tokio::task::spawn_blocking(move || -> Result<()> {
                    let mut guard = rec_arc.lock().expect("blob receiver lock poisoned");
                    if let Some(ref mut rec) = *guard {
                        rec.write_zstd_chunk(&zstd_chunk)?;
                    } else {
                        bail!("Blob receiver already finished");
                    }
                    if is_last {
                        if let Some(rec) = guard.take() {
                            rec.finish()?;
                        }
                    }
                    Ok(())
                })
                .await;

                match res {
                    Ok(Ok(())) => {
                        if is_last {
                            let _ = out_tx
                                .send(WireMsg::BlobAck {
                                    blake3,
                                    ok: true,
                                    error: None,
                                })
                                .await;
                        }
                    }
                    Ok(Err(e)) => {
                        blob_receivers.remove(&blake3);
                        let _ = out_tx
                            .send(WireMsg::BlobAck {
                                blake3,
                                ok: false,
                                error: Some(e.to_string()),
                            })
                            .await;
                    }
                    Err(e) => {
                        blob_receivers.remove(&blake3);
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
            WireMsg::EnsureEngine {
                kind,
                desired_version,
                allow_download,
            } => {
                // Spawn off reader loop so downloading Blender never freezes Ping/CancelTask!
                let ctx_e = Arc::clone(&ctx);
                let tx_e = out_tx.clone();
                requests.spawn(async move {
                    let allowed = allow_download && ctx_e.config.auto_provision_engines;
                    let res = ensure_engine(&kind, desired_version.as_deref(), allowed).await;
                    match res {
                        Ok(inst) => {
                            let all = tokio::task::spawn_blocking(detect_all_engines)
                                .await
                                .unwrap_or_default();
                            *ctx_e.engines.write().await = all.clone();
                            ctx_e.hub.set_engines(all).await;
                            let _ = tx_e
                                .send(WireMsg::EnsureEngineResult {
                                    ok: true,
                                    install: Some(inst),
                                    error: None,
                                })
                                .await;
                        }
                        Err(e) => {
                            let _ = tx_e
                                .send(WireMsg::EnsureEngineResult {
                                    ok: false,
                                    install: None,
                                    error: Some(e.to_string()),
                                })
                                .await;
                        }
                    }
                });
            }
            WireMsg::ProbeBlend {
                job_id,
                blend_rel_path,
                manifest,
            } => {
                let ctx_p = Arc::clone(&ctx);
                let tx_p = out_tx.clone();
                requests.spawn(async move {
                    let res: Result<String> = async {
                        sanitize_id(&job_id)?;
                        let safe_rel = sanitize_relative_path(&blend_rel_path)?;
                        let engine =
                            ensure_engine("blender", None, ctx_p.config.auto_provision_engines)
                                .await?;
                        let _permit = ctx_p.task_semaphore.acquire().await?;
                        let dir = tempfile::Builder::new()
                            .prefix("probe-")
                            .tempdir_in(&ctx_p.work_root)?;
                        let ws = dir.path().to_path_buf();
                        let cas = Arc::clone(&ctx_p.cas);
                        let ws_c = ws.clone();
                        tokio::task::spawn_blocking(move || {
                            cas.materialize_manifest(&manifest, &ws_c, true)
                        })
                        .await??;
                        let probe = probe_blend(
                            std::path::Path::new(&engine.executable),
                            &ws.join(&safe_rel),
                        )
                        .await;
                        drop(dir);
                        Ok(serde_json::to_string(&probe?)?)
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
            WireMsg::ProbeVideo {
                job_id,
                input_rel_path,
                manifest,
            } => {
                let ctx_p = Arc::clone(&ctx);
                let tx_p = out_tx.clone();
                requests.spawn(async move {
                    let res: Result<String> = async {
                        sanitize_id(&job_id)?;
                        let safe_rel = sanitize_relative_path(&input_rel_path)?;
                        let engine =
                            ensure_engine("ffmpeg", None, ctx_p.config.auto_provision_engines)
                                .await?;
                        let _permit = ctx_p.task_semaphore.acquire().await?;
                        let dir = tempfile::Builder::new()
                            .prefix("probe-")
                            .tempdir_in(&ctx_p.work_root)?;
                        let ws = dir.path().to_path_buf();
                        let cas = Arc::clone(&ctx_p.cas);
                        let ws_c = ws.clone();
                        tokio::task::spawn_blocking(move || {
                            cas.materialize_manifest(&manifest, &ws_c, true)
                        })
                        .await??;
                        let probe = probe_video(
                            std::path::Path::new(&engine.executable),
                            &ws.join(&safe_rel),
                        )
                        .await;
                        drop(dir);
                        Ok(serde_json::to_string(&probe?)?)
                    }
                    .await;

                    let msg = match res {
                        Ok(json) => WireMsg::ProbeVideoResult {
                            ok: true,
                            probe_json: Some(json),
                            error: None,
                        },
                        Err(e) => WireMsg::ProbeVideoResult {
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
                let key = (dispatch.task_id.clone(), dispatch.attempt_id);
                {
                    let mut cancels = active_cancels.lock().await;
                    if cancels.contains_key(&key) {
                        break;
                    }
                    cancels.insert(key, cancel_tx);
                }
                jobs.insert(dispatch.job_id.clone());

                let ctx_t = Arc::clone(&ctx);
                let tx_t = out_tx.clone();
                let cancels_t = Arc::clone(&active_cancels);
                tasks.spawn(async move {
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
                if !jobs.contains(&job_id) {
                    continue;
                }
                // A cancelled duplicate can still be cleaning up. Clear again on disconnect.
                ctx.hub.clear_active_job(&job_id).await;
                ctx.hub
                    .push_log(format!(
                        "Job {} finished",
                        job_id.chars().take(8).collect::<String>()
                    ))
                    .await;
            }
            _ => {}
        }
    }

    for (_, tx) in active_cancels.lock().await.drain() {
        let _ = tx.send(());
    }
    requests.abort_all();
    writer_handle.abort();
    drop(out_tx);
    while tasks.join_next().await.is_some() {}
    for job_id in jobs {
        ctx.hub.clear_active_job(&job_id).await;
    }
    ctx.hub.remove_node(&client_id).await;
    ctx.hub
        .push_log(format!("Client '{}' disconnected", client_hw.hostname))
        .await;
    info!(
        "Client {peer} ({}) disconnected cleanly",
        client_hw.hostname
    );
    Ok(())
}

async fn run_dispatched_task(
    dispatch: TaskDispatch,
    ctx: Arc<HostSharedCtx>,
    out_tx: mpsc::Sender<WireMsg>,
    active_cancels: ActiveCancels,
    mut cancel_rx: oneshot::Receiver<()>,
) {
    let t0 = Instant::now();
    let host_name = ctx.hw.read().await.hostname.clone();

    // Strict input boundary validation BEFORE creating any directory or invoking any engine!
    let validation_res: Result<(String, String)> = (|| {
        let jid = sanitize_id(&dispatch.job_id)?.to_string();
        let tid = sanitize_id(&dispatch.task_id)?.to_string();
        let kind = match &dispatch.payload {
            TaskPayload::CustomCommand { .. } => "custom",
            TaskPayload::FfmpegSegment { extra_args, .. } => {
                if !extra_args.is_empty() && !ctx.config.allow_custom_commands {
                    bail!("Custom FFmpeg arguments are disabled by host policy");
                }
                "ffmpeg"
            }
            _ => "blender",
        };
        if dispatch.engine_kind != kind {
            bail!("Engine and task type do not match");
        }
        if matches!(dispatch.payload, TaskPayload::CustomCommand { .. })
            && !ctx.config.allow_custom_commands
        {
            bail!("CustomCommand execution is disabled by host policy (allow_custom_commands = false)");
        }
        Ok((jid, tid))
    })();

    let (safe_jid, safe_tid) = match validation_res {
        Ok(v) => v,
        Err(e) => {
            active_cancels
                .lock()
                .await
                .remove(&(dispatch.task_id.clone(), dispatch.attempt_id));
            let _ = out_tx
                .send(WireMsg::TaskFailed {
                    job_id: dispatch.job_id,
                    task_id: dispatch.task_id,
                    attempt_id: dispatch.attempt_id,
                    error: e.to_string(),
                })
                .await;
            return;
        }
    };

    // Acquire Host concurrency permit (prevents two simultaneous clients from crashing GPU VRAM!).
    // Respects immediate cancellation while waiting in queue.
    let _task_permit = tokio::select! {
        _ = &mut cancel_rx => {
            active_cancels
                .lock()
                .await
                .remove(&(dispatch.task_id.clone(), dispatch.attempt_id));
            let _ = out_tx
                .send(WireMsg::TaskFailed {
                    job_id: safe_jid,
                    task_id: safe_tid,
                    attempt_id: dispatch.attempt_id,
                    error: "Task cancelled while queued on host".into(),
                })
                .await;
            return;
        }
        permit = ctx.task_semaphore.acquire() => {
            match permit {
                Ok(p) => p,
                Err(_) => return,
            }
        }
    };
    let _awake_guard = RenderAwakeGuard::acquire(Arc::clone(&ctx.active_tasks));

    ctx.hub
        .record_task_state(
            &safe_jid,
            &dispatch.engine_kind,
            &dispatch.job_label,
            dispatch.total_tasks_in_job,
            &safe_tid,
            &dispatch.label,
            "running",
            Some(host_name.clone()),
            Some("host".to_string()),
        )
        .await;

    let job_dir = ctx.work_root.join(format!("task-{}", Uuid::new_v4()));
    let ws_dir = job_dir.join("ws");
    let out_dir = job_dir.join("out");

    // CustomCommand scripts may mutate files in place; copy them instead of hardlinking CAS blobs!
    let allow_hardlink = !matches!(dispatch.payload, TaskPayload::CustomCommand { .. });

    let run_res: Result<(String, Vec<String>, Option<Vec<u8>>)> = async {
        let cas = Arc::clone(&ctx.cas);
        let manifest = dispatch.manifest.clone();
        let ws_c = ws_dir.clone();
        tokio::task::spawn_blocking(move || {
            cas.materialize_manifest(&manifest, &ws_c, allow_hardlink)
        })
        .await??;

        let engine_install = if dispatch.engine_kind == "custom" {
            None
        } else {
            Some(
                ensure_engine(
                    &dispatch.engine_kind,
                    dispatch.required_engine_version.as_deref(),
                    ctx.config.auto_provision_engines,
                )
                .await?,
            )
        };

        let tx_prog = out_tx.clone();
        let jid_p = safe_jid.clone();
        let tid_p = safe_tid.clone();
        let aid = dispatch.attempt_id;
        let local_res = execute_task_locally(
            &dispatch.payload,
            &ws_dir,
            &out_dir,
            engine_install.as_ref(),
            cancel_rx,
            move |pct, detail| {
                let _ = tx_prog.try_send(WireMsg::TaskProgress {
                    job_id: jid_p.clone(),
                    task_id: tid_p.clone(),
                    attempt_id: aid,
                    percent: pct,
                    detail,
                });
            },
        )
        .await?;

        let mut artifact_names = Vec::new();
        let mut preview_png: Option<Vec<u8>> = None;

        // Stream each rendered artifact back to client in 2 MiB zstd chunks!
        // Supports arbitrary 4K/8K 32-bit EXR files with constant memory and zero 64 MiB frame errors.
        for file_path in &local_res.output_files {
            let raw_name = file_path
                .file_name()
                .and_then(|n| n.to_str())
                .unwrap_or("output.bin");
            let safe_name = sanitize_filename(raw_name)?;

            // Capture small PNG preview if applicable without double-reading large files
            let meta = tokio::fs::metadata(file_path).await?;
            let is_small_png = preview_png.is_none()
                && file_path
                    .extension()
                    .and_then(|e| e.to_str())
                    .map(|e| e.eq_ignore_ascii_case("png"))
                    .unwrap_or(false)
                && meta.len() <= 8 * 1024 * 1024;

            let fp = file_path.clone();
            let (blake3_hex, raw_size, maybe_preview) =
                tokio::task::spawn_blocking(move || -> Result<(String, u64, Option<Vec<u8>>)> {
                    if is_small_png {
                        let bytes = std::fs::read(&fp)?;
                        let h = blake3::hash(&bytes).to_hex().to_string();
                        let sz = bytes.len() as u64;
                        Ok((h, sz, Some(bytes)))
                    } else {
                        let (h, sz) = hash_file(&fp)?;
                        Ok((h, sz, None))
                    }
                })
                .await??;

            if let Some(p) = maybe_preview {
                preview_png = Some(p);
            }

            out_tx
                .send(WireMsg::ArtifactStart {
                    job_id: safe_jid.clone(),
                    task_id: safe_tid.clone(),
                    attempt_id: dispatch.attempt_id,
                    filename: safe_name.clone(),
                    raw_size,
                    blake3: blake3_hex,
                })
                .await
                .context("Failed to send ArtifactStart")?;

            // Stream compressed 2 MiB chunks from blocking thread over bounded channel
            let (chunk_tx, mut chunk_rx) = mpsc::channel::<Result<(Vec<u8>, bool)>>(4);
            let fp_stream = file_path.clone();
            let stream_task = tokio::task::spawn_blocking(move || {
                let res: Result<()> = (|| {
                    let mut f = File::open(&fp_stream)?;
                    let mut buf = vec![0u8; BLOB_STREAM_CHUNK_SIZE];
                    let mut encoder = zstd::stream::write::Encoder::new(Vec::new(), 3)?;
                    loop {
                        let n = f.read(&mut buf)?;
                        if n == 0 {
                            break;
                        }
                        encoder.write_all(&buf[..n])?;
                        let comp = encoder.get_mut();
                        if comp.len() >= BLOB_STREAM_CHUNK_SIZE {
                            let chunk = std::mem::take(comp);
                            if chunk_tx.blocking_send(Ok((chunk, false))).is_err() {
                                return Ok(());
                            }
                        }
                    }
                    let final_chunk = encoder.finish()?;
                    let _ = chunk_tx.blocking_send(Ok((final_chunk, true)));
                    Ok(())
                })();
                if let Err(e) = res {
                    let _ = chunk_tx.blocking_send(Err(e));
                }
            });

            while let Some(item) = chunk_rx.recv().await {
                let (zstd_chunk, is_last) = item?;
                out_tx
                    .send(WireMsg::ArtifactChunk {
                        job_id: safe_jid.clone(),
                        task_id: safe_tid.clone(),
                        attempt_id: dispatch.attempt_id,
                        filename: safe_name.clone(),
                        zstd_chunk,
                        is_last,
                    })
                    .await
                    .context("Failed to send ArtifactChunk")?;
            }
            stream_task.await?;
            artifact_names.push(safe_name);
        }

        Ok((local_res.device_used, artifact_names, preview_png))
    }
    .await;

    active_cancels
        .lock()
        .await
        .remove(&(dispatch.task_id.clone(), dispatch.attempt_id));
    let _ = tokio::fs::remove_dir_all(&job_dir).await;

    match run_res {
        Ok((device_used, artifact_filenames, preview_png)) => {
            if let Some(png) = preview_png {
                ctx.hub
                    .set_preview_png(png, format!("{} ({})", dispatch.label, device_used))
                    .await;
            }
            ctx.hub
                .record_task_state(
                    &safe_jid,
                    &dispatch.engine_kind,
                    &dispatch.job_label,
                    dispatch.total_tasks_in_job,
                    &safe_tid,
                    &dispatch.label,
                    "done",
                    Some(host_name),
                    Some("host".to_string()),
                )
                .await;
            let _ = out_tx
                .send(WireMsg::TaskCompleted {
                    job_id: safe_jid,
                    task_id: safe_tid,
                    attempt_id: dispatch.attempt_id,
                    elapsed_ms: t0.elapsed().as_millis() as u64,
                    device_used,
                    artifact_filenames,
                })
                .await;
        }
        Err(e) => {
            let err_s = e.to_string();
            let is_cancel = err_s.to_lowercase().contains("cancel");
            if !is_cancel {
                ctx.hub
                    .record_task_state(
                        &safe_jid,
                        &dispatch.engine_kind,
                        &dispatch.job_label,
                        dispatch.total_tasks_in_job,
                        &safe_tid,
                        &dispatch.label,
                        "failed",
                        Some(host_name),
                        Some("host".to_string()),
                    )
                    .await;
            }
            let _ = out_tx
                .send(WireMsg::TaskFailed {
                    job_id: safe_jid,
                    task_id: safe_tid,
                    attempt_id: dispatch.attempt_id,
                    error: err_s,
                })
                .await;
        }
    }
}
