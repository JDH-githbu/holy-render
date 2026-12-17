use std::collections::HashMap;
use std::fs::{self, File};
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use tokio::sync::{mpsc, oneshot, Mutex};
use uuid::Uuid;

use crate::cas::{build_manifest_for_input, decompress_bytes_zstd, BLOB_STREAM_CHUNK_SIZE};
use crate::config::ClusterConfig;
use crate::discovery::{discover_and_connect_hosts, AuthenticatedHostConn, DiscoveredHost};
use crate::engines::blender::{
    compute_sample_chunks, compute_tile_grid, finalize_merged_exr, merge_sample_exrs,
    pack_blend_staged, probe_blend, stitch_tiles, BlendProbe,
};
use crate::engines::custom::preset_command_template;
use crate::engines::ffmpeg::{assemble_image_sequence, concat_segments, plan_video_segments, probe_video};
use crate::engines::provision::{detect_all_engines, ensure_engine, find_best_engine};
use crate::engines::{detect_engine_kind, execute_task_locally, parse_frame_spec, LocalMode, SplitMode};
use crate::hardware::NodeHardware;
use crate::protocol::{
    EngineInstall, EngineKind, ManifestEntry, SampleChunkSpec, TaskArtifact, TaskDispatch,
    TaskPayload, TileSpec, WireMsg,
};
use crate::scheduler::{
    run_collaborative_schedule, SchedulerConfig, SchedulerEvent, TaskExecutor, WorkerDescriptor,
};

#[derive(Debug, Clone)]
pub struct RenderOptions {
    pub path: PathBuf,
    pub sync_dir: Option<PathBuf>,
    pub out_dir: PathBuf,
    pub engine: Option<String>,
    pub frames: Option<String>,
    pub split_mode: SplitMode,
    pub local_mode: LocalMode,
    pub samples: Option<u32>,
    pub device: String,
    pub format: Option<String>,
    pub res_x: Option<u32>,
    pub res_y: Option<u32>,
    pub to_video: Option<PathBuf>,
    pub fps: Option<u32>,
    pub ffmpeg_codec: String,
    pub crf: u8,
    pub custom_cmd: Option<String>,
    pub custom_preset: Option<String>,
    pub auto_provision: bool,
    pub pack_assets: bool,
    pub require_remote: bool,
    pub timeout_secs: u64,
    pub explicit_hosts: Vec<String>,
    pub ndjson_progress: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RenderSummary {
    pub ok: bool,
    pub job_id: String,
    pub engine: String,
    pub split_strategy: String,
    pub total_tasks: usize,
    pub elapsed_ms: u64,
    pub straggler_rescues: usize,
    pub retries: usize,
    pub cas_total_bytes: u64,
    pub cas_uploaded_bytes: u64,
    pub cas_saved_bytes: u64,
    pub workers: Vec<WorkerContribution>,
    pub output_files: Vec<String>,
    pub video_output: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkerContribution {
    pub id: String,
    pub name: String,
    pub role: String,
    pub compute_score: u32,
    pub tasks_completed: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConnectReport {
    pub ok: bool,
    pub cluster_id: String,
    pub config_source: String,
    pub local_node: NodeHardware,
    pub local_engines: Vec<EngineInstall>,
    pub hosts: Vec<DiscoveredHost>,
    pub elapsed_ms: u64,
}

/// Discover and verify LAN connection to all paired Host PCs in the cluster.
pub async fn verify_cluster_connection(
    config_path: Option<&Path>,
    explicit_hosts: &[String],
    timeout_secs: u64,
) -> Result<ConnectReport> {
    let t0 = Instant::now();
    let (mut cluster, cfg_src) = ClusterConfig::discover_and_load(config_path)?;
    let local_hw = NodeHardware::probe();
    let local_engines = detect_all_engines();
    let client_id = format!("client-{}", Uuid::new_v4());

    let conns = discover_and_connect_hosts(
        &cluster,
        &client_id,
        &local_hw,
        Duration::from_secs(timeout_secs.max(1)),
        explicit_hosts,
    )
    .await?;

    let mut hosts = Vec::new();
    for conn in conns {
        cluster.record_discovered_hint(&conn.host.address, &cfg_src);
        hosts.push(conn.host);
    }

    Ok(ConnectReport {
        ok: !hosts.is_empty(),
        cluster_id: cluster.cluster_id,
        config_source: cfg_src.to_string_lossy().to_string(),
        local_node: local_hw,
        local_engines,
        hosts,
        elapsed_ms: t0.elapsed().as_millis() as u64,
    })
}

/// Multiplexed actor managing a single authenticated TCP connection to a remote Host PC.
struct RemoteHostSession {
    host: DiscoveredHost,
    tx: mpsc::Sender<WireMsg>,
    pending_check: Arc<Mutex<Option<oneshot::Sender<Vec<String>>>>>,
    pending_blob: Arc<Mutex<HashMap<String, oneshot::Sender<Result<()>>>>>,
    pending_engine: Arc<Mutex<Option<oneshot::Sender<Result<EngineInstall>>>>>,
    pending_probe: Arc<Mutex<Option<oneshot::Sender<Result<String>>>>>,
    pending_tasks: Arc<Mutex<HashMap<(String, u64), oneshot::Sender<Result<(String, Vec<TaskArtifact>)>>>>>,
}

impl RemoteHostSession {
    fn spawn(conn: AuthenticatedHostConn) -> Arc<Self> {
        let (tx, mut rx) = mpsc::channel::<WireMsg>(128);
        let pending_check: Arc<Mutex<Option<oneshot::Sender<Vec<String>>>>> =
            Arc::new(Mutex::new(None));
        let pending_blob: Arc<Mutex<HashMap<String, oneshot::Sender<Result<()>>>>> =
            Arc::new(Mutex::new(HashMap::new()));
        let pending_engine: Arc<Mutex<Option<oneshot::Sender<Result<EngineInstall>>>>> =
            Arc::new(Mutex::new(None));
        let pending_probe: Arc<Mutex<Option<oneshot::Sender<Result<String>>>>> =
            Arc::new(Mutex::new(None));
        let pending_tasks: Arc<
            Mutex<HashMap<(String, u64), oneshot::Sender<Result<(String, Vec<TaskArtifact>)>>>>,
        > = Arc::new(Mutex::new(HashMap::new()));

        let mut writer = conn.writer;
        tokio::spawn(async move {
            while let Some(msg) = rx.recv().await {
                if writer.send_msg(&msg).await.is_err() {
                    break;
                }
            }
        });

        let mut reader = conn.reader;
        let pc = Arc::clone(&pending_check);
        let pb = Arc::clone(&pending_blob);
        let pe = Arc::clone(&pending_engine);
        let pp = Arc::clone(&pending_probe);
        let pt = Arc::clone(&pending_tasks);

        tokio::spawn(async move {
            loop {
                let Ok(msg) = reader.recv_msg::<WireMsg>().await else {
                    // Fail all pending operations cleanly on disconnect so scheduler triggers failover!
                    for (_, sender) in pt.lock().await.drain() {
                        let _ = sender.send(Err(anyhow::anyhow!("Remote host disconnected")));
                    }
                    for (_, sender) in pb.lock().await.drain() {
                        let _ = sender.send(Err(anyhow::anyhow!("Remote host disconnected")));
                    }
                    if let Some(s) = pe.lock().await.take() {
                        let _ = s.send(Err(anyhow::anyhow!("Remote host disconnected")));
                    }
                    if let Some(s) = pp.lock().await.take() {
                        let _ = s.send(Err(anyhow::anyhow!("Remote host disconnected")));
                    }
                    break;
                };

                match msg {
                    WireMsg::MissingBlobs { missing } => {
                        if let Some(s) = pc.lock().await.take() {
                            let _ = s.send(missing);
                        }
                    }
                    WireMsg::BlobAck { blake3, ok, error } => {
                        if let Some(s) = pb.lock().await.remove(&blake3) {
                            let _ = s.send(if ok {
                                Ok(())
                            } else {
                                Err(anyhow::anyhow!(error.unwrap_or_else(|| "Blob upload failed".into())))
                            });
                        }
                    }
                    WireMsg::EnsureEngineResult { ok, install, error } => {
                        if let Some(s) = pe.lock().await.take() {
                            let _ = s.send(if ok {
                                install.ok_or_else(|| anyhow::anyhow!("Missing engine install info"))
                            } else {
                                Err(anyhow::anyhow!(error.unwrap_or_else(|| "EnsureEngine failed".into())))
                            });
                        }
                    }
                    WireMsg::ProbeBlendResult {
                        ok,
                        probe_json,
                        error,
                    } => {
                        if let Some(s) = pp.lock().await.take() {
                            let _ = s.send(if ok {
                                probe_json.ok_or_else(|| anyhow::anyhow!("Empty probe JSON"))
                            } else {
                                Err(anyhow::anyhow!(error.unwrap_or_else(|| "ProbeBlend failed".into())))
                            });
                        }
                    }
                    WireMsg::TaskCompleted {
                        task_id,
                        attempt_id,
                        device_used,
                        artifacts,
                        ..
                    } => {
                        if let Some(s) = pt.lock().await.remove(&(task_id, attempt_id)) {
                            let _ = s.send(Ok((device_used, artifacts)));
                        }
                    }
                    WireMsg::TaskFailed {
                        task_id,
                        attempt_id,
                        error,
                        ..
                    } => {
                        if let Some(s) = pt.lock().await.remove(&(task_id, attempt_id)) {
                            let _ = s.send(Err(anyhow::anyhow!(error)));
                        }
                    }
                    WireMsg::TaskProgress { .. } | WireMsg::Pong { .. } => {}
                    _ => {}
                }
            }
        });

        Arc::new(Self {
            host: conn.host,
            tx,
            pending_check,
            pending_blob,
            pending_engine,
            pending_probe,
            pending_tasks,
        })
    }

    async fn sync_manifest(
        &self,
        manifest: &[ManifestEntry],
        hash_map: &HashMap<String, PathBuf>,
    ) -> Result<(u64, u64)> {
        let hashes: Vec<String> = manifest.iter().map(|m| m.blake3.clone()).collect();
        let total_bytes: u64 = manifest.iter().map(|m| m.size).sum();

        let (tx, rx) = oneshot::channel();
        *self.pending_check.lock().await = Some(tx);
        self.tx.send(WireMsg::CheckBlobs { hashes }).await?;
        let missing = tokio::time::timeout(Duration::from_secs(30), rx)
            .await
            .context("Timeout waiting for CheckBlobs")??;

        let mut uploaded_bytes = 0u64;
        for hash in missing {
            let Some(local_path) = hash_map.get(&hash) else {
                bail!("Manifest hash {hash} missing from local hash map");
            };
            let meta = fs::metadata(local_path)?;
            let raw_size = meta.len();

            let (ack_tx, ack_rx) = oneshot::channel();
            self.pending_blob.lock().await.insert(hash.clone(), ack_tx);

            self.tx
                .send(WireMsg::BlobStart {
                    blake3: hash.clone(),
                    raw_size,
                })
                .await?;

            // Stream file compressed with zstd in clean chunks
            let mut file = File::open(local_path)?;
            let mut buf = vec![0u8; BLOB_STREAM_CHUNK_SIZE];
            let mut encoder = zstd::stream::write::Encoder::new(Vec::new(), 3)?;
            loop {
                let n = file.read(&mut buf)?;
                if n == 0 {
                    break;
                }
                use std::io::Write;
                encoder.write_all(&buf[..n])?;
                let compressed = encoder.get_mut();
                if compressed.len() >= BLOB_STREAM_CHUNK_SIZE {
                    let chunk = std::mem::take(compressed);
                    uploaded_bytes += chunk.len() as u64;
                    self.tx
                        .send(WireMsg::BlobChunk {
                            blake3: hash.clone(),
                            zstd_chunk: chunk,
                            is_last: false,
                        })
                        .await?;
                }
            }
            let final_buf = encoder.finish()?;
            uploaded_bytes += final_buf.len() as u64;
            self.tx
                .send(WireMsg::BlobChunk {
                    blake3: hash.clone(),
                    zstd_chunk: final_buf,
                    is_last: true,
                })
                .await?;

            tokio::time::timeout(Duration::from_secs(120), ack_rx)
                .await
                .context("Timeout waiting for BlobAck")???;
        }

        Ok((total_bytes, uploaded_bytes))
    }

    async fn ensure_engine(
        &self,
        kind: &str,
        desired_version: Option<String>,
        allow_download: bool,
    ) -> Result<EngineInstall> {
        let (tx, rx) = oneshot::channel();
        *self.pending_engine.lock().await = Some(tx);
        self.tx
            .send(WireMsg::EnsureEngine {
                kind: kind.to_string(),
                desired_version,
                allow_download,
            })
            .await?;
        // Downloading portable Blender can take a few minutes
        let wait = if allow_download {
            Duration::from_secs(900)
        } else {
            Duration::from_secs(30)
        };
        tokio::time::timeout(wait, rx)
            .await
            .context("Timeout waiting for EnsureEngine")??
    }

    async fn probe_blend(
        &self,
        job_id: &str,
        blend_rel_path: &str,
        manifest: Vec<ManifestEntry>,
    ) -> Result<BlendProbe> {
        let (tx, rx) = oneshot::channel();
        *self.pending_probe.lock().await = Some(tx);
        self.tx
            .send(WireMsg::ProbeBlend {
                job_id: job_id.to_string(),
                blend_rel_path: blend_rel_path.to_string(),
                manifest,
            })
            .await?;
        let json = tokio::time::timeout(Duration::from_secs(60), rx)
            .await
            .context("Timeout waiting for remote ProbeBlend")???;
        Ok(serde_json::from_str(&json)?)
    }

    async fn run_task(
        &self,
        dispatch: TaskDispatch,
        mut cancel_rx: oneshot::Receiver<()>,
    ) -> Result<(String, Vec<TaskArtifact>)> {
        let key = (dispatch.task_id.clone(), dispatch.attempt_id);
        let (res_tx, mut res_rx) = oneshot::channel();
        self.pending_tasks.lock().await.insert(key.clone(), res_tx);
        self.tx.send(WireMsg::DispatchTask(dispatch)).await?;

        tokio::select! {
            _ = &mut cancel_rx => {
                self.pending_tasks.lock().await.remove(&key);
                let _ = self.tx.send(WireMsg::CancelTask {
                    task_id: key.0,
                    attempt_id: key.1,
                }).await;
                bail!("Remote task cancelled");
            }
            res = &mut res_rx => {
                res.context("Remote task channel closed")?
            }
        }
    }

    async fn notify_job_finished(&self, job_id: &str) {
        let _ = self
            .tx
            .send(WireMsg::JobFinished {
                job_id: job_id.to_string(),
            })
            .await;
    }
}

#[derive(Clone)]
struct PlannedTask {
    task_id: String,
    label: String,
    payload: TaskPayload,
}

struct CollaborativeExecutor {
    job_id: String,
    job_label: String,
    engine_kind: String,
    required_engine_version: Option<String>,
    total_tasks: usize,
    manifest: Vec<ManifestEntry>,
    remotes: HashMap<String, Arc<RemoteHostSession>>,
    local_workspace: PathBuf,
    local_engine: Option<EngineInstall>,
    staging_outputs_dir: PathBuf,
}

#[async_trait]
impl TaskExecutor<PlannedTask, Vec<PathBuf>> for CollaborativeExecutor {
    async fn execute(
        &self,
        worker_id: &str,
        _task_index: usize,
        attempt_id: u64,
        task: PlannedTask,
        cancel_rx: oneshot::Receiver<()>,
    ) -> Result<Vec<PathBuf>> {
        if worker_id == "local" {
            let attempt_out = self
                .staging_outputs_dir
                .join(format!("local-{}-{}", task.task_id, attempt_id));
            let res = execute_task_locally(
                &task.payload,
                &self.local_workspace,
                &attempt_out,
                self.local_engine.as_ref(),
                cancel_rx,
                |_pct, _detail| {},
            )
            .await?;
            return Ok(res.output_files);
        }

        let Some(remote) = self.remotes.get(worker_id) else {
            bail!("Unknown remote worker {worker_id}");
        };

        let dispatch = TaskDispatch {
            job_id: self.job_id.clone(),
            task_id: task.task_id.clone(),
            attempt_id,
            label: task.label.clone(),
            total_tasks_in_job: self.total_tasks,
            job_label: self.job_label.clone(),
            engine_kind: self.engine_kind.clone(),
            required_engine_version: self.required_engine_version.clone(),
            manifest: self.manifest.clone(),
            payload: task.payload,
        };

        let (_dev, artifacts) = remote.run_task(dispatch, cancel_rx).await?;
        let attempt_out = self
            .staging_outputs_dir
            .join(format!("remote-{}-{}", task.task_id, attempt_id));
        fs::create_dir_all(&attempt_out)?;

        let mut written = Vec::new();
        for art in artifacts {
            let raw = decompress_bytes_zstd(&art.zstd_bytes)?;
            let actual_hash = blake3::hash(&raw).to_hex().to_string();
            if !actual_hash.eq_ignore_ascii_case(&art.blake3) {
                bail!(
                    "Artifact integrity mismatch for {}: expected {}, got {}",
                    art.filename,
                    art.blake3,
                    actual_hash
                );
            }
            let dest = attempt_out.join(&art.filename);
            fs::write(&dest, &raw)?;
            written.push(dest);
        }
        Ok(written)
    }
}

fn emit_ndjson(enabled: bool, value: serde_json::Value) {
    if enabled {
        println!("{}", value);
    }
}

/// Orchestrate a full collaborative distributed render across discovered LAN host(s) + local PC.
pub async fn run_distributed_render(
    config_path: Option<&Path>,
    opts: RenderOptions,
) -> Result<RenderSummary> {
    let t_job = Instant::now();
    let job_id = Uuid::new_v4().to_string();
    let engine_kind = detect_engine_kind(&opts.path, opts.engine.as_deref())?;

    if !opts.path.exists() {
        bail!("Input path does not exist: {}", opts.path.display());
    }

    let local_hw = NodeHardware::probe();
    let client_id = format!("client-{}", Uuid::new_v4());

    // 1. Discover and connect to remote LAN host(s) if cluster config exists
    let mut remote_sessions: Vec<Arc<RemoteHostSession>> = Vec::new();
    match ClusterConfig::discover_and_load(config_path) {
        Ok((mut cluster, cfg_src)) => {
            let conns = discover_and_connect_hosts(
                &cluster,
                &client_id,
                &local_hw,
                Duration::from_secs(opts.timeout_secs.max(1)),
                &opts.explicit_hosts,
            )
            .await?;
            for conn in conns {
                cluster.record_discovered_hint(&conn.host.address, &cfg_src);
                remote_sessions.push(RemoteHostSession::spawn(conn));
            }
        }
        Err(e) => {
            if opts.require_remote {
                return Err(e);
            }
        }
    }

    if remote_sessions.is_empty() && opts.require_remote {
        bail!(
            "No remote Holy Render host found on LAN (--require-remote is set). \
             Ensure `holy-render.exe host` is running on your powerful PC."
        );
    }

    emit_ndjson(
        opts.ndjson_progress,
        serde_json::json!({
            "event": "discovery",
            "job_id": job_id,
            "remote_hosts": remote_sessions.iter().map(|r| serde_json::json!({
                "hostname": r.host.hostname,
                "address": r.host.address,
                "score": r.host.hardware.compute_score,
                "latency_ms": r.host.latency_ms,
                "gpu": r.host.hardware.gpu_summary()
            })).collect::<Vec<_>>()
        }),
    );

    // 2. Prepare project staging directory & BLAKE3 manifest
    let stage_tmp = tempfile::tempdir()?;
    let staging_workspace = stage_tmp.path().join("ws");
    let staging_outputs = stage_tmp.path().join("out");
    fs::create_dir_all(&staging_workspace)?;
    fs::create_dir_all(&staging_outputs)?;

    let local_engine = match engine_kind {
        EngineKind::Blender => find_best_engine("blender", None),
        EngineKind::Ffmpeg => find_best_engine("ffmpeg", None),
        EngineKind::Custom => None,
    };

    // For Blender: optionally create a packed copy so textures never turn pink on the remote host
    let effective_input = if engine_kind == EngineKind::Blender && opts.pack_assets {
        if let Some(ref le) = local_engine {
            let packed = stage_tmp.path().join(
                opts.path
                    .file_name()
                    .and_then(|n| n.to_str())
                    .unwrap_or("scene.blend"),
            );
            if pack_blend_staged(Path::new(&le.executable), &opts.path, &packed).await.is_ok() {
                packed
            } else {
                opts.path.clone()
            }
        } else {
            opts.path.clone()
        }
    } else {
        opts.path.clone()
    };

    let (manifest, hash_map, entry_rel_path) =
        build_manifest_for_input(&effective_input, opts.sync_dir.as_deref())?;

    // Copy/hardlink manifest files into local_workspace for local worker consistency
    for entry in &manifest {
        if let Some(src) = hash_map.get(&entry.blake3) {
            let dst = staging_workspace.join(&entry.rel_path);
            if let Some(p) = dst.parent() {
                fs::create_dir_all(p)?;
            }
            if fs::hard_link(src, &dst).is_err() {
                fs::copy(src, &dst)?;
            }
        }
    }

    // 3. Delta-sync assets to all remote hosts in parallel using BLAKE3 CAS
    let mut cas_total_bytes = 0u64;
    let mut cas_uploaded_bytes = 0u64;
    if !remote_sessions.is_empty() {
        let mut sync_tasks = Vec::new();
        for sess in &remote_sessions {
            let s = Arc::clone(sess);
            let m = manifest.clone();
            let hm = hash_map.clone();
            sync_tasks.push(tokio::spawn(async move { s.sync_manifest(&m, &hm).await }));
        }
        for st in sync_tasks {
            let (tot, up) = st.await??;
            cas_total_bytes = cas_total_bytes.max(tot);
            cas_uploaded_bytes += up;
        }
    }

    let cas_saved_bytes = (cas_total_bytes * remote_sessions.len() as u64)
        .saturating_sub(cas_uploaded_bytes);

    emit_ndjson(
        opts.ndjson_progress,
        serde_json::json!({
            "event": "sync",
            "job_id": job_id,
            "files": manifest.len(),
            "total_bytes": cas_total_bytes,
            "uploaded_bytes": cas_uploaded_bytes,
            "saved_bytes": cas_saved_bytes
        }),
    );

    // 4. Probe scene / video metadata & ensure required engines on remote hosts
    let mut blend_probe: Option<BlendProbe> = None;
    let mut required_engine_version: Option<String> = None;

    if engine_kind == EngineKind::Blender {
        if let Some(ref le) = local_engine {
            if let Ok(p) = probe_blend(Path::new(&le.executable), &effective_input).await {
                required_engine_version = Some(p.blender_version.clone());
                blend_probe = Some(p);
            }
        } else if let Some(first_remote) = remote_sessions.first() {
            if let Ok(p) = first_remote
                .probe_blend(&job_id, &entry_rel_path, manifest.clone())
                .await
            {
                required_engine_version = Some(p.blender_version.clone());
                blend_probe = Some(p);
            }
        }
    }

    // Ensure remote hosts have the needed engine (auto-installing portable Blender/FFmpeg if allowed)
    let mut ready_remotes: HashMap<String, Arc<RemoteHostSession>> = HashMap::new();
    let mut workers: Vec<WorkerDescriptor> = Vec::new();

    for sess in &remote_sessions {
        let ok = if engine_kind == EngineKind::Custom {
            true
        } else {
            sess.ensure_engine(
                engine_kind.as_str(),
                required_engine_version.clone(),
                opts.auto_provision,
            )
            .await
            .is_ok()
        };
        if ok {
            let wid = format!("host:{}", sess.host.host_id);
            workers.push(WorkerDescriptor {
                id: wid.clone(),
                name: sess.host.hostname.clone(),
                role: "host".to_string(),
                compute_score: sess.host.hardware.compute_score,
            });
            ready_remotes.insert(wid, Arc::clone(sess));
        }
    }

    // Decide whether local PC participates alongside remote host(s)
    let mut final_local_engine = local_engine;
    let should_use_local = match opts.local_mode {
        LocalMode::Off => false,
        LocalMode::On => true,
        LocalMode::Auto => {
            if workers.is_empty() {
                true
            } else {
                engine_kind == EngineKind::Custom || final_local_engine.is_some()
            }
        }
    };

    if should_use_local {
        if engine_kind != EngineKind::Custom && final_local_engine.is_none() && opts.auto_provision && workers.is_empty() {
            final_local_engine = Some(
                ensure_engine(engine_kind.as_str(), required_engine_version.as_deref(), true)
                    .await?,
            );
        }
        if engine_kind == EngineKind::Custom || final_local_engine.is_some() {
            workers.push(WorkerDescriptor {
                id: "local".to_string(),
                name: format!("{} (local)", local_hw.hostname),
                role: "local".to_string(),
                compute_score: local_hw.compute_score,
            });
        }
    }

    if workers.is_empty() {
        bail!(
            "No eligible workers found with '{}' engine. Install it locally, run a host PC, or pass --auto-provision.",
            engine_kind.as_str()
        );
    }

    // 5. Build task plan according to engine & split strategy
    enum PostMergePlan {
        CopyFrames,
        StitchBlenderTiles {
            full_width: u32,
            full_height: u32,
            tiles: Vec<TileSpec>,
            out_name: String,
        },
        MergeBlenderSamples {
            chunks: Vec<SampleChunkSpec>,
            format: String,
            denoise: bool,
            out_name: String,
        },
        ConcatFfmpegSegments {
            out_video: PathBuf,
            has_audio: bool,
        },
    }

    let job_label = opts
        .path
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("render")
        .to_string();

    let (planned_tasks, split_strategy, post_merge) = match engine_kind {
        EngineKind::Blender => {
            let frames = if let Some(ref fs_spec) = opts.frames {
                parse_frame_spec(fs_spec)?
            } else if let Some(ref p) = blend_probe {
                if p.frame_end > p.frame_start {
                    (p.frame_start..=p.frame_end)
                        .step_by(p.frame_step.max(1) as usize)
                        .collect()
                } else {
                    vec![p.frame_current]
                }
            } else {
                vec![1]
            };

            let is_single = frames.len() == 1;
            let eff_w = opts
                .res_x
                .or_else(|| blend_probe.as_ref().map(|p| p.effective_width))
                .unwrap_or(1920);
            let eff_h = opts
                .res_y
                .or_else(|| blend_probe.as_ref().map(|p| p.effective_height))
                .unwrap_or(1080);
            let scene_samples = opts
                .samples
                .or_else(|| blend_probe.as_ref().map(|p| p.samples))
                .unwrap_or(128);
            let is_cycles = blend_probe
                .as_ref()
                .map(|p| p.engine.eq_ignore_ascii_case("CYCLES"))
                .unwrap_or(true);
            let denoise = blend_probe.as_ref().map(|p| p.use_denoising).unwrap_or(false);
            let fmt = opts
                .format
                .clone()
                .or_else(|| blend_probe.as_ref().map(|p| p.file_format.clone()))
                .filter(|f| !matches!(f.to_uppercase().as_str(), "FFMPEG" | "AVI_JPEG" | "AVI_RAW"))
                .unwrap_or_else(|| "PNG".to_string());
            let ext = match fmt.to_uppercase().as_str() {
                "JPEG" | "JPG" => "jpg",
                "OPEN_EXR" => "exr",
                "TIFF" => "tif",
                _ => "png",
            };

            let effective_split = match (opts.split_mode, is_single, workers.len() > 1) {
                (SplitMode::Frames, _, _) => SplitMode::Frames,
                (SplitMode::Tiles, true, _) => SplitMode::Tiles,
                (SplitMode::Samples, true, _) => SplitMode::Samples,
                (SplitMode::Auto, true, true) => {
                    if is_cycles && scene_samples >= 64 {
                        SplitMode::Samples
                    } else {
                        SplitMode::Tiles
                    }
                }
                _ => SplitMode::Frames,
            };

            match effective_split {
                SplitMode::Tiles => {
                    let frame = frames[0];
                    let cols = if workers.len() >= 3 { 4 } else { 4 };
                    let rows = if eff_w * eff_h >= 1920 * 1080 { 4 } else { 2 };
                    let tiles = compute_tile_grid(eff_w, eff_h, cols, rows);
                    let tasks: Vec<PlannedTask> = tiles
                        .iter()
                        .map(|t| PlannedTask {
                            task_id: format!("tile-{:02}", t.tile_index),
                            label: format!("T{}", t.tile_index),
                            payload: TaskPayload::BlenderTile {
                                blend_rel_path: entry_rel_path.clone(),
                                frame,
                                tile: t.clone(),
                                output_filename: format!("tile_{:03}.png", t.tile_index),
                                samples: opts.samples,
                                device: opts.device.clone(),
                                res_x: opts.res_x,
                                res_y: opts.res_y,
                            },
                        })
                        .collect();
                    (
                        tasks,
                        format!("tiles-{}x{}", cols, rows),
                        PostMergePlan::StitchBlenderTiles {
                            full_width: eff_w,
                            full_height: eff_h,
                            tiles,
                            out_name: format!("frame_{:04}.png", frame),
                        },
                    )
                }
                SplitMode::Samples => {
                    let frame = frames[0];
                    let desired_chunks = (workers.len() as u32 * 4).clamp(4, 16);
                    let chunks = compute_sample_chunks(scene_samples, desired_chunks, 1337);
                    let tasks: Vec<PlannedTask> = chunks
                        .iter()
                        .map(|c| PlannedTask {
                            task_id: format!("smp-{:02}", c.chunk_index),
                            label: format!("S{}", c.chunk_index),
                            payload: TaskPayload::BlenderSampleChunk {
                                blend_rel_path: entry_rel_path.clone(),
                                frame,
                                chunk: c.clone(),
                                output_filename: format!("samples_{:03}.exr", c.chunk_index),
                                device: opts.device.clone(),
                                res_x: opts.res_x,
                                res_y: opts.res_y,
                            },
                        })
                        .collect();
                    (
                        tasks,
                        format!("cycles-samples-{}x", chunks.len()),
                        PostMergePlan::MergeBlenderSamples {
                            chunks,
                            format: fmt,
                            denoise,
                            out_name: format!("frame_{:04}.{ext}", frame),
                        },
                    )
                }
                _ => {
                    let tasks: Vec<PlannedTask> = frames
                        .iter()
                        .map(|&f| PlannedTask {
                            task_id: format!("frame-{:04}", f),
                            label: format!("F{f}"),
                            payload: TaskPayload::BlenderFrame {
                                blend_rel_path: entry_rel_path.clone(),
                                frame: f,
                                output_filename: format!("frame_{:04}.{ext}", f),
                                format: Some(fmt.clone()),
                                samples: opts.samples,
                                device: opts.device.clone(),
                                res_x: opts.res_x,
                                res_y: opts.res_y,
                            },
                        })
                        .collect();
                    (tasks, "frames".to_string(), PostMergePlan::CopyFrames)
                }
            }
        }
        EngineKind::Ffmpeg => {
            let local_ff = final_local_engine
                .as_ref()
                .map(|e| PathBuf::from(&e.executable))
                .or_else(|| find_best_engine("ffmpeg", None).map(|e| PathBuf::from(e.executable)));
            let probe = if let Some(ref ff) = local_ff {
                probe_video(ff, &opts.path).await.ok()
            } else {
                None
            };
            let duration = probe.as_ref().map(|p| p.duration_secs).unwrap_or(0.0);
            let has_audio = probe.as_ref().map(|p| p.has_audio).unwrap_or(true);
            let desired_segs = if duration > 8.0 && workers.len() > 1 {
                (workers.len() as u32 * 4).clamp(2, 16)
            } else {
                1
            };
            let segs = plan_video_segments(duration, desired_segs);
            let tasks: Vec<PlannedTask> = segs
                .iter()
                .map(|&(idx, start, dur)| PlannedTask {
                    task_id: format!("seg-{:03}", idx),
                    label: format!("V{idx}"),
                    payload: TaskPayload::FfmpegSegment {
                        input_rel_path: entry_rel_path.clone(),
                        segment_index: idx,
                        start_secs: start,
                        duration_secs: dur,
                        output_filename: format!("seg_{:03}.mp4", idx),
                        video_codec: opts.ffmpeg_codec.clone(),
                        crf: opts.crf,
                        extra_args: Vec::new(),
                        prefer_gpu: true,
                    },
                })
                .collect();

            let out_video = if opts.out_dir.extension().is_some() {
                opts.out_dir.clone()
            } else {
                let stem = opts
                    .path
                    .file_stem()
                    .and_then(|s| s.to_str())
                    .unwrap_or("output");
                opts.out_dir.join(format!("{stem}_rendered.mp4"))
            };
            (
                tasks,
                format!("ffmpeg-segments-{}", segs.len()),
                PostMergePlan::ConcatFfmpegSegments {
                    out_video,
                    has_audio,
                },
            )
        }
        EngineKind::Custom => {
            let cmd_template = opts
                .custom_cmd
                .clone()
                .or_else(|| {
                    opts.custom_preset
                        .as_deref()
                        .and_then(preset_command_template)
                        .map(|s| s.to_string())
                })
                .ok_or_else(|| {
                    anyhow::anyhow!(
                        "Custom engine requires --cmd \"...\" or --preset <after-effects|cinema4d|maya|houdini|hyperframes>"
                    )
                })?;

            let frames = if let Some(ref fspec) = opts.frames {
                parse_frame_spec(fspec)?
            } else {
                vec![1]
            };

            let ext = opts
                .format
                .as_deref()
                .unwrap_or("out")
                .trim_start_matches('.')
                .to_lowercase();

            let tasks: Vec<PlannedTask> = frames
                .iter()
                .map(|&f| PlannedTask {
                    task_id: format!("task-{:04}", f),
                    label: format!("#{f}"),
                    payload: TaskPayload::CustomCommand {
                        input_rel_path: entry_rel_path.clone(),
                        command_template: cmd_template.clone(),
                        frame_start: f,
                        frame_end: f,
                        output_filename: format!("frame_{:04}.{ext}", f),
                        env_vars: Vec::new(),
                    },
                })
                .collect();

            (tasks, "custom-frames".to_string(), PostMergePlan::CopyFrames)
        }
    };

    let total_tasks = planned_tasks.len();
    let executor = Arc::new(CollaborativeExecutor {
        job_id: job_id.clone(),
        job_label,
        engine_kind: engine_kind.as_str().to_string(),
        required_engine_version,
        total_tasks,
        manifest,
        remotes: ready_remotes,
        local_workspace: staging_workspace,
        local_engine: final_local_engine.clone(),
        staging_outputs_dir: staging_outputs,
    });

    // 6. Execute collaboratively across all nodes with live event streaming
    let (ev_tx, mut ev_rx) = mpsc::unbounded_channel();
    let ndjson_flag = opts.ndjson_progress;
    let jid_ev = job_id.clone();
    let ev_task = tokio::spawn(async move {
        while let Some(ev) = ev_rx.recv().await {
            match ev {
                SchedulerEvent::TaskAssigned {
                    task_index,
                    worker_name,
                    worker_role,
                    is_rescue,
                    ..
                } => emit_ndjson(
                    ndjson_flag,
                    serde_json::json!({
                        "event": "task_started",
                        "job_id": jid_ev,
                        "task_index": task_index,
                        "worker": worker_name,
                        "role": worker_role,
                        "is_rescue": is_rescue
                    }),
                ),
                SchedulerEvent::TaskCompleted {
                    task_index,
                    worker_name,
                    worker_role,
                    elapsed_ms,
                    completed_count,
                    total_tasks,
                    was_rescued,
                    ..
                } => emit_ndjson(
                    ndjson_flag,
                    serde_json::json!({
                        "event": "task_done",
                        "job_id": jid_ev,
                        "task_index": task_index,
                        "worker": worker_name,
                        "role": worker_role,
                        "elapsed_ms": elapsed_ms,
                        "completed": completed_count,
                        "total": total_tasks,
                        "was_rescued": was_rescued
                    }),
                ),
                SchedulerEvent::StragglerRescued {
                    task_index,
                    slow_worker_id,
                    fast_worker_id,
                } => emit_ndjson(
                    ndjson_flag,
                    serde_json::json!({
                        "event": "straggler_rescued",
                        "job_id": jid_ev,
                        "task_index": task_index,
                        "slow_worker": slow_worker_id,
                        "fast_worker": fast_worker_id
                    }),
                ),
                SchedulerEvent::TaskFailed {
                    task_index,
                    worker_id,
                    error,
                    will_retry,
                } => emit_ndjson(
                    ndjson_flag,
                    serde_json::json!({
                        "event": "task_failed",
                        "job_id": jid_ev,
                        "task_index": task_index,
                        "worker": worker_id,
                        "error": error,
                        "will_retry": will_retry
                    }),
                ),
            }
        }
    });

    let report = run_collaborative_schedule(
        planned_tasks,
        workers.clone(),
        executor,
        SchedulerConfig::default(),
        Some(ev_tx),
    )
    .await?;
    let _ = ev_task.await;

    // 7. Merge & finalize outputs into destination directory
    let final_out_dir = if matches!(post_merge, PostMergePlan::ConcatFfmpegSegments { .. })
        && opts.out_dir.extension().is_some()
    {
        opts.out_dir
            .parent()
            .unwrap_or_else(|| Path::new("."))
            .to_path_buf()
    } else {
        opts.out_dir.clone()
    };
    fs::create_dir_all(&final_out_dir)?;

    let mut output_files: Vec<PathBuf> = Vec::new();
    let mut video_output: Option<PathBuf> = None;

    match post_merge {
        PostMergePlan::CopyFrames => {
            for (_idx, files) in &report.outcomes {
                for src in files {
                    let fname = src
                        .file_name()
                        .and_then(|n| n.to_str())
                        .unwrap_or("output.bin");
                    let dst = final_out_dir.join(fname);
                    fs::copy(src, &dst)?;
                    output_files.push(dst);
                }
            }
            output_files.sort();
            if let Some(ref vid_path) = opts.to_video {
                let ff = find_best_engine("ffmpeg", None)
                    .map(|e| PathBuf::from(e.executable))
                    .or(if opts.auto_provision {
                        ensure_engine("ffmpeg", None, true)
                            .await
                            .ok()
                            .map(|e| PathBuf::from(e.executable))
                    } else {
                        None
                    })
                    .context("--to-video requested but FFmpeg was not found")?;
                let fps = opts
                    .fps
                    .or_else(|| blend_probe.as_ref().map(|p| p.fps))
                    .unwrap_or(24);
                assemble_image_sequence(&ff, &output_files, fps, vid_path).await?;
                video_output = Some(vid_path.clone());
            }
        }
        PostMergePlan::StitchBlenderTiles {
            full_width,
            full_height,
            tiles,
            out_name,
            ..
        } => {
            let mut tile_pairs = Vec::new();
            for (idx, files) in &report.outcomes {
                if let Some(path) = files.first() {
                    tile_pairs.push((tiles[*idx].clone(), path.clone()));
                }
            }
            let final_img = final_out_dir.join(&out_name);
            stitch_tiles(full_width, full_height, &tile_pairs, &final_img)?;
            output_files.push(final_img);
        }
        PostMergePlan::MergeBlenderSamples {
            chunks,
            format,
            denoise,
            out_name,
            ..
        } => {
            let mut exr_inputs = Vec::new();
            for (idx, files) in &report.outcomes {
                if let Some(path) = files.first() {
                    exr_inputs.push((chunks[*idx].samples, path.clone()));
                }
            }
            let merged_exr = stage_tmp.path().join("merged_linear.exr");
            merge_sample_exrs(&exr_inputs, &merged_exr)?;
            let final_img = final_out_dir.join(&out_name);
            let local_bexe = final_local_engine
                .as_ref()
                .filter(|e| e.kind == "blender")
                .map(|e| Path::new(e.executable.as_str()));
            finalize_merged_exr(
                local_bexe,
                Some(&effective_input),
                &merged_exr,
                &final_img,
                &format,
                denoise,
            )
            .await?;
            output_files.push(final_img);
        }
        PostMergePlan::ConcatFfmpegSegments {
            out_video,
            has_audio,
        } => {
            let seg_files: Vec<PathBuf> = report
                .outcomes
                .iter()
                .filter_map(|(_, files)| files.first().cloned())
                .collect();
            if seg_files.len() == 1 && !has_audio {
                if let Some(parent) = out_video.parent() {
                    fs::create_dir_all(parent)?;
                }
                fs::copy(&seg_files[0], &out_video)?;
            } else {
                let ff = find_best_engine("ffmpeg", None)
                    .map(|e| PathBuf::from(e.executable))
                    .or(if opts.auto_provision {
                        ensure_engine("ffmpeg", None, true)
                            .await
                            .ok()
                            .map(|e| PathBuf::from(e.executable))
                    } else {
                        None
                    })
                    .context("FFmpeg needed locally to concatenate segments")?;
                concat_segments(
                    &ff,
                    &seg_files,
                    if has_audio { Some(&opts.path) } else { None },
                    &out_video,
                )
                .await?;
            }
            output_files.push(out_video.clone());
            video_output = Some(out_video);
        }
    }

    for sess in &remote_sessions {
        sess.notify_job_finished(&job_id).await;
    }

    let worker_contribs: Vec<WorkerContribution> = workers
        .into_iter()
        .map(|w| WorkerContribution {
            tasks_completed: report.tasks_by_worker.get(&w.id).copied().unwrap_or(0),
            id: w.id,
            name: w.name,
            role: w.role,
            compute_score: w.compute_score,
        })
        .collect();

    let summary = RenderSummary {
        ok: true,
        job_id,
        engine: engine_kind.as_str().to_string(),
        split_strategy,
        total_tasks,
        elapsed_ms: t_job.elapsed().as_millis() as u64,
        straggler_rescues: report.straggler_rescues,
        retries: report.retries,
        cas_total_bytes,
        cas_uploaded_bytes,
        cas_saved_bytes,
        workers: worker_contribs,
        output_files: output_files
            .into_iter()
            .map(|p| p.to_string_lossy().to_string())
            .collect(),
        video_output: video_output.map(|p| p.to_string_lossy().to_string()),
    };

    emit_ndjson(
        opts.ndjson_progress,
        serde_json::json!({ "event": "complete", "summary": summary }),
    );

    Ok(summary)
}
