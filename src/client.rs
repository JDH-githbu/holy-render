use std::collections::HashMap;
use std::fs::{self, File};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use tokio::sync::{mpsc, oneshot, Mutex};
use uuid::Uuid;

use crate::cas::{
    build_project_manifest, hash_file, sanitize_filename, sanitize_relative_path,
    skip_project_entry, StreamingArtifactReceiver, BLOB_STREAM_CHUNK_SIZE,
};
use crate::config::ClusterConfig;
use crate::discovery::{discover_and_connect_clusters, AuthenticatedHostConn, DiscoveredHost};
use crate::engines::blender::{
    compute_sample_chunks, compute_tile_grid, finalize_merged_exr, merge_sample_exrs,
    normalize_blender_format, pack_blend_staged, probe_blend, stitch_tiles, BlendProbe,
};
use crate::engines::custom::preset_command_template;
use crate::engines::ffmpeg::{
    assemble_image_sequence, concat_segments, plan_video_segments, probe_video,
    sort_frame_paths_numerically, VideoProbe,
};
use crate::engines::provision::{detect_all_engines, ensure_engine, find_best_engine};
use crate::engines::{
    detect_engine_kind, execute_task_locally, parse_frame_spec, LocalMode, SplitMode,
};
use crate::hardware::NodeHardware;
use crate::protocol::{
    EngineInstall, EngineKind, ManifestEntry, SampleChunkSpec, TaskDispatch, TaskPayload, TileSpec,
    WireMsg,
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
    pub cas_wire_bytes: u64,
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
    #[serde(default)]
    pub cluster_ids: Vec<String>,
    pub config_source: String,
    #[serde(default)]
    pub config_sources: Vec<String>,
    pub local_node: NodeHardware,
    pub local_engines: Vec<EngineInstall>,
    pub hosts: Vec<DiscoveredHost>,
    pub elapsed_ms: u64,
}

pub fn is_video_file_path(p: &Path) -> bool {
    p.extension()
        .and_then(|e| e.to_str())
        .map(|ext| {
            matches!(
                ext.to_lowercase().as_str(),
                "mp4" | "mov" | "mkv" | "webm" | "avi" | "m4v" | "ts" | "mxf"
            )
        })
        .unwrap_or(false)
}

/// Discover and verify LAN/VPN connection to all paired Host PCs across one or more configured clusters.
pub async fn verify_cluster_connection(
    config_paths: &[PathBuf],
    explicit_hosts: &[String],
    timeout_secs: u64,
) -> Result<ConnectReport> {
    let t0 = Instant::now();
    let mut loaded = ClusterConfig::discover_all(config_paths)?;
    let local_hw = tokio::task::spawn_blocking(NodeHardware::probe).await?;
    let local_engines = tokio::task::spawn_blocking(detect_all_engines).await?;
    let client_id = format!("client-{}", Uuid::new_v4());

    let clusters: Vec<ClusterConfig> = loaded.iter().map(|(c, _)| c.clone()).collect();
    let conns = discover_and_connect_clusters(
        &clusters,
        &client_id,
        &local_hw,
        Duration::from_secs(timeout_secs.max(1)),
        explicit_hosts,
    )
    .await?;

    let mut hosts = Vec::new();
    for (cid, conn) in conns {
        if let Some((cfg, src)) = loaded.iter_mut().find(|(c, _)| c.cluster_id == cid) {
            cfg.record_discovered_hint(&conn.host.address, src);
        }
        hosts.push(conn.host);
    }

    let cluster_ids: Vec<String> = loaded.iter().map(|(c, _)| c.cluster_id.clone()).collect();
    let config_sources: Vec<String> = loaded
        .iter()
        .map(|(_, p)| p.to_string_lossy().to_string())
        .collect();

    Ok(ConnectReport {
        ok: !hosts.is_empty(),
        cluster_id: cluster_ids.first().cloned().unwrap_or_default(),
        cluster_ids,
        config_source: config_sources.first().cloned().unwrap_or_default(),
        config_sources,
        local_node: local_hw,
        local_engines,
        hosts,
        elapsed_ms: t0.elapsed().as_millis() as u64,
    })
}

struct PendingRemoteTask {
    dest_dir: PathBuf,
    tx: oneshot::Sender<Result<(String, Vec<PathBuf>)>>,
    receivers: HashMap<String, Arc<StdMutex<Option<StreamingArtifactReceiver>>>>,
    finished_files: HashMap<String, PathBuf>,
    stream_error: Option<String>,
}

/// Multiplexed actor managing a single authenticated TCP connection to a remote Host PC.
struct RemoteHostSession {
    host: DiscoveredHost,
    tx: mpsc::Sender<WireMsg>,
    pending_check: Arc<Mutex<Option<oneshot::Sender<Vec<String>>>>>,
    pending_blob: Arc<Mutex<HashMap<String, oneshot::Sender<Result<()>>>>>,
    pending_engine: Arc<Mutex<Option<oneshot::Sender<Result<EngineInstall>>>>>,
    pending_probe_blend: Arc<Mutex<Option<oneshot::Sender<Result<String>>>>>,
    pending_probe_video: Arc<Mutex<Option<oneshot::Sender<Result<String>>>>>,
    pending_tasks: Arc<Mutex<HashMap<(String, u64), PendingRemoteTask>>>,
}

impl RemoteHostSession {
    fn spawn(conn: AuthenticatedHostConn) -> Arc<Self> {
        let (tx, mut rx) = mpsc::channel::<WireMsg>(8);
        let pending_check: Arc<Mutex<Option<oneshot::Sender<Vec<String>>>>> =
            Arc::new(Mutex::new(None));
        let pending_blob: Arc<Mutex<HashMap<String, oneshot::Sender<Result<()>>>>> =
            Arc::new(Mutex::new(HashMap::new()));
        let pending_engine: Arc<Mutex<Option<oneshot::Sender<Result<EngineInstall>>>>> =
            Arc::new(Mutex::new(None));
        let pending_probe_blend: Arc<Mutex<Option<oneshot::Sender<Result<String>>>>> =
            Arc::new(Mutex::new(None));
        let pending_probe_video: Arc<Mutex<Option<oneshot::Sender<Result<String>>>>> =
            Arc::new(Mutex::new(None));
        let pending_tasks: Arc<Mutex<HashMap<(String, u64), PendingRemoteTask>>> =
            Arc::new(Mutex::new(HashMap::new()));

        let mut writer = conn.writer;
        let mut writer_task = tokio::spawn(async move {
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
        let ppb = Arc::clone(&pending_probe_blend);
        let ppv = Arc::clone(&pending_probe_video);
        let pt = Arc::clone(&pending_tasks);

        tokio::spawn(async move {
            loop {
                let msg = tokio::select! {
                    _ = &mut writer_task => None,
                    result = reader.recv_msg::<WireMsg>() => match result {
                        Ok(msg) => Some(msg),
                        Err(_) => {
                            // Stop new sends before draining the outstanding requests.
                            writer_task.abort();
                            let _ = (&mut writer_task).await;
                            None
                        }
                    },
                };
                let Some(msg) = msg else {
                    pc.lock().await.take();
                    for (_, task) in pt.lock().await.drain() {
                        let _ = task
                            .tx
                            .send(Err(anyhow::anyhow!("Remote host disconnected")));
                    }
                    for (_, sender) in pb.lock().await.drain() {
                        let _ = sender.send(Err(anyhow::anyhow!("Remote host disconnected")));
                    }
                    if let Some(s) = pe.lock().await.take() {
                        let _ = s.send(Err(anyhow::anyhow!("Remote host disconnected")));
                    }
                    if let Some(s) = ppb.lock().await.take() {
                        let _ = s.send(Err(anyhow::anyhow!("Remote host disconnected")));
                    }
                    if let Some(s) = ppv.lock().await.take() {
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
                                Err(anyhow::anyhow!(
                                    error.unwrap_or_else(|| "Blob upload failed".into())
                                ))
                            });
                        }
                    }
                    WireMsg::EnsureEngineResult { ok, install, error } => {
                        if let Some(s) = pe.lock().await.take() {
                            let _ = s.send(if ok {
                                install
                                    .ok_or_else(|| anyhow::anyhow!("Missing engine install info"))
                            } else {
                                Err(anyhow::anyhow!(
                                    error.unwrap_or_else(|| "EnsureEngine failed".into())
                                ))
                            });
                        }
                    }
                    WireMsg::ProbeBlendResult {
                        ok,
                        probe_json,
                        error,
                    } => {
                        if let Some(s) = ppb.lock().await.take() {
                            let _ = s.send(if ok {
                                probe_json.ok_or_else(|| anyhow::anyhow!("Empty blend probe JSON"))
                            } else {
                                Err(anyhow::anyhow!(
                                    error.unwrap_or_else(|| "ProbeBlend failed".into())
                                ))
                            });
                        }
                    }
                    WireMsg::ProbeVideoResult {
                        ok,
                        probe_json,
                        error,
                    } => {
                        if let Some(s) = ppv.lock().await.take() {
                            let _ = s.send(if ok {
                                probe_json.ok_or_else(|| anyhow::anyhow!("Empty video probe JSON"))
                            } else {
                                Err(anyhow::anyhow!(
                                    error.unwrap_or_else(|| "ProbeVideo failed".into())
                                ))
                            });
                        }
                    }
                    WireMsg::ArtifactStart {
                        task_id,
                        attempt_id,
                        filename,
                        raw_size,
                        blake3,
                        ..
                    } => {
                        let dest_opt = pt
                            .lock()
                            .await
                            .get(&(task_id.clone(), attempt_id))
                            .map(|t| t.dest_dir.clone());
                        let Some(dest_dir) = dest_opt else {
                            continue;
                        };
                        let fname_c = filename.clone();
                        let started = tokio::task::spawn_blocking(move || {
                            let safe = sanitize_filename(&fname_c)?;
                            let rec = StreamingArtifactReceiver::start(
                                &dest_dir, &safe, blake3, raw_size,
                            )?;
                            Ok::<_, anyhow::Error>((safe, rec))
                        })
                        .await;

                        let mut guard = pt.lock().await;
                        if let Some(task) = guard.get_mut(&(task_id, attempt_id)) {
                            match started {
                                Ok(Ok((safe, rec))) => {
                                    task.receivers
                                        .insert(safe, Arc::new(StdMutex::new(Some(rec))));
                                }
                                Ok(Err(e)) => {
                                    task.stream_error = Some(e.to_string());
                                }
                                Err(e) => {
                                    task.stream_error = Some(e.to_string());
                                }
                            }
                        }
                    }
                    WireMsg::ArtifactChunk {
                        task_id,
                        attempt_id,
                        filename,
                        zstd_chunk,
                        is_last,
                        ..
                    } => {
                        let safe_name = match sanitize_filename(&filename) {
                            Ok(s) => s,
                            Err(e) => {
                                if let Some(task) = pt.lock().await.get_mut(&(task_id, attempt_id))
                                {
                                    task.stream_error = Some(e.to_string());
                                }
                                continue;
                            }
                        };
                        let rec_opt = {
                            let mut guard = pt.lock().await;
                            guard.get_mut(&(task_id.clone(), attempt_id)).and_then(|t| {
                                if is_last {
                                    t.receivers.remove(&safe_name)
                                } else {
                                    t.receivers.get(&safe_name).cloned()
                                }
                            })
                        };
                        let Some(rec_arc) = rec_opt else {
                            continue;
                        };

                        let write_res =
                            tokio::task::spawn_blocking(move || -> Result<Option<PathBuf>> {
                                let mut g = rec_arc.lock().expect("artifact receiver poisoned");
                                if let Some(ref mut rec) = *g {
                                    rec.write_zstd_chunk(&zstd_chunk)?;
                                } else {
                                    bail!("Artifact receiver already finalized");
                                }
                                if is_last {
                                    if let Some(rec) = g.take() {
                                        return Ok(Some(rec.finish()?));
                                    }
                                }
                                Ok(None)
                            })
                            .await;

                        let mut guard = pt.lock().await;
                        if let Some(task) = guard.get_mut(&(task_id, attempt_id)) {
                            match write_res {
                                Ok(Ok(Some(path))) => {
                                    task.finished_files.insert(safe_name, path);
                                }
                                Ok(Ok(None)) => {}
                                Ok(Err(e)) => {
                                    task.stream_error = Some(e.to_string());
                                }
                                Err(e) => {
                                    task.stream_error = Some(e.to_string());
                                }
                            }
                        }
                    }
                    WireMsg::TaskCompleted {
                        task_id,
                        attempt_id,
                        device_used,
                        artifact_filenames,
                        ..
                    } => {
                        if let Some(task) = pt.lock().await.remove(&(task_id, attempt_id)) {
                            if artifact_filenames.is_empty() || !task.receivers.is_empty() {
                                let _ = task.tx.send(Err(anyhow::anyhow!(
                                    "Missing or incomplete task output"
                                )));
                            } else if let Some(err) = task.stream_error {
                                let _ = task.tx.send(Err(anyhow::anyhow!(err)));
                            } else {
                                let mut paths = Vec::with_capacity(artifact_filenames.len());
                                let mut missing_err = None;
                                for raw_name in artifact_filenames {
                                    match sanitize_filename(&raw_name) {
                                        Ok(safe) => {
                                            if let Some(p) = task.finished_files.get(&safe) {
                                                paths.push(p.clone());
                                            } else {
                                                missing_err = Some(format!(
                                                    "Artifact '{safe}' declared in TaskCompleted was not received"
                                                ));
                                                break;
                                            }
                                        }
                                        Err(e) => {
                                            missing_err = Some(e.to_string());
                                            break;
                                        }
                                    }
                                }
                                if let Some(err) = missing_err {
                                    let _ = task.tx.send(Err(anyhow::anyhow!(err)));
                                } else {
                                    let _ = task.tx.send(Ok((device_used, paths)));
                                }
                            }
                        }
                    }
                    WireMsg::TaskFailed {
                        task_id,
                        attempt_id,
                        error,
                        ..
                    } => {
                        if let Some(task) = pt.lock().await.remove(&(task_id, attempt_id)) {
                            let _ = task.tx.send(Err(anyhow::anyhow!(error)));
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
            pending_probe_blend,
            pending_probe_video,
            pending_tasks,
        })
    }

    /// Returns `(total_raw_bytes, uploaded_raw_bytes, uploaded_wire_compressed_bytes)`.
    async fn sync_manifest(
        &self,
        manifest: &[ManifestEntry],
        hash_map: &HashMap<String, PathBuf>,
    ) -> Result<(u64, u64, u64)> {
        let hashes: Vec<String> = manifest.iter().map(|m| m.blake3.clone()).collect();
        let total_raw_bytes: u64 = manifest.iter().map(|m| m.size).sum();

        let (tx, rx) = oneshot::channel();
        *self.pending_check.lock().await = Some(tx);
        self.tx.send(WireMsg::CheckBlobs { hashes }).await?;
        let missing = tokio::time::timeout(Duration::from_secs(30), rx)
            .await
            .context("Timeout waiting for CheckBlobs")??;

        let mut uploaded_raw_bytes = 0u64;
        let mut uploaded_wire_bytes = 0u64;

        for hash in missing {
            let Some(local_path) = hash_map.get(&hash) else {
                bail!("Manifest hash {hash} missing from local hash map");
            };
            let meta = tokio::fs::metadata(local_path).await?;
            let raw_size = meta.len();
            uploaded_raw_bytes += raw_size;

            let (ack_tx, ack_rx) = oneshot::channel();
            self.pending_blob.lock().await.insert(hash.clone(), ack_tx);

            self.tx
                .send(WireMsg::BlobStart {
                    blake3: hash.clone(),
                    raw_size,
                })
                .await?;

            // Offload file reading & zstd compression onto a blocking thread pool
            let (chunk_tx, mut chunk_rx) = mpsc::channel::<Result<(Vec<u8>, bool)>>(4);
            let path_c = local_path.clone();
            let stream_task = tokio::task::spawn_blocking(move || {
                let res: Result<()> = (|| {
                    let mut file = File::open(&path_c)?;
                    let mut buf = vec![0u8; BLOB_STREAM_CHUNK_SIZE];
                    let mut encoder = zstd::stream::write::Encoder::new(Vec::new(), 3)?;
                    loop {
                        let n = file.read(&mut buf)?;
                        if n == 0 {
                            break;
                        }
                        encoder.write_all(&buf[..n])?;
                        let compressed = encoder.get_mut();
                        if compressed.len() >= BLOB_STREAM_CHUNK_SIZE {
                            let chunk = std::mem::take(compressed);
                            if chunk_tx.blocking_send(Ok((chunk, false))).is_err() {
                                return Ok(());
                            }
                        }
                    }
                    let final_buf = encoder.finish()?;
                    let _ = chunk_tx.blocking_send(Ok((final_buf, true)));
                    Ok(())
                })();
                if let Err(e) = res {
                    let _ = chunk_tx.blocking_send(Err(e));
                }
            });

            while let Some(item) = chunk_rx.recv().await {
                let (chunk, is_last) = item?;
                uploaded_wire_bytes += chunk.len() as u64;
                self.tx
                    .send(WireMsg::BlobChunk {
                        blake3: hash.clone(),
                        zstd_chunk: chunk,
                        is_last,
                    })
                    .await?;
            }
            stream_task.await?;

            tokio::time::timeout(Duration::from_secs(120), ack_rx)
                .await
                .context("Timeout waiting for BlobAck")???;
        }

        Ok((total_raw_bytes, uploaded_raw_bytes, uploaded_wire_bytes))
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
        *self.pending_probe_blend.lock().await = Some(tx);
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

    async fn probe_video(
        &self,
        job_id: &str,
        input_rel_path: &str,
        manifest: Vec<ManifestEntry>,
    ) -> Result<VideoProbe> {
        let (tx, rx) = oneshot::channel();
        *self.pending_probe_video.lock().await = Some(tx);
        self.tx
            .send(WireMsg::ProbeVideo {
                job_id: job_id.to_string(),
                input_rel_path: input_rel_path.to_string(),
                manifest,
            })
            .await?;
        let json = tokio::time::timeout(Duration::from_secs(60), rx)
            .await
            .context("Timeout waiting for remote ProbeVideo")???;
        Ok(serde_json::from_str(&json)?)
    }

    async fn run_task(
        &self,
        dispatch: TaskDispatch,
        dest_dir: PathBuf,
        mut cancel_rx: oneshot::Receiver<()>,
    ) -> Result<(String, Vec<PathBuf>)> {
        let key = (dispatch.task_id.clone(), dispatch.attempt_id);
        let (res_tx, mut res_rx) = oneshot::channel();
        self.pending_tasks.lock().await.insert(
            key.clone(),
            PendingRemoteTask {
                dest_dir,
                tx: res_tx,
                receivers: HashMap::new(),
                finished_files: HashMap::new(),
                stream_error: None,
            },
        );
        if self.tx.send(WireMsg::DispatchTask(dispatch)).await.is_err() {
            self.pending_tasks.lock().await.remove(&key);
            bail!("Remote host disconnected");
        }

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

        let attempt_out = self
            .staging_outputs_dir
            .join(format!("remote-{}-{}", task.task_id, attempt_id));
        let (_dev, paths) = remote.run_task(dispatch, attempt_out, cancel_rx).await?;
        Ok(paths)
    }
}

async fn local_ffmpeg(auto_provision: bool) -> Result<PathBuf> {
    let engine = ensure_engine("ffmpeg", None, auto_provision)
        .await
        .context("FFmpeg is required locally for video assembly")?;
    Ok(PathBuf::from(engine.executable))
}

fn publish_output(src: &Path, dest: &Path, input: &Path) -> Result<()> {
    if dest.exists() && fs::canonicalize(dest)? == fs::canonicalize(input)? {
        bail!("Output would overwrite the input {}", input.display());
    }
    let parent = dest
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    fs::create_dir_all(parent)?;
    if fs::rename(src, dest).is_err() {
        // Cross-volume destinations still need an atomic commit on their filesystem.
        let mut tmp = tempfile::NamedTempFile::new_in(parent)?;
        std::io::copy(&mut File::open(src)?, &mut tmp)?;
        tmp.persist(dest)?;
    }
    Ok(())
}

fn emit_ndjson(enabled: bool, value: serde_json::Value) {
    if enabled {
        println!("{}", value);
    }
}

/// Orchestrate a full collaborative distributed render across ALL discovered LAN/VPN host(s)
/// (across one or more independent clusters) + local PC.
pub async fn run_distributed_render(
    config_paths: &[PathBuf],
    opts: RenderOptions,
) -> Result<RenderSummary> {
    let t_job = Instant::now();
    let job_id = Uuid::new_v4().to_string();
    let engine_kind = detect_engine_kind(&opts.path, opts.engine.as_deref())?;
    let preset = opts.custom_preset.as_deref().or_else(|| {
        opts.engine
            .as_deref()
            .filter(|kind| preset_command_template(kind).is_some())
    });
    if opts.res_x == Some(0)
        || opts.res_y == Some(0)
        || opts.fps == Some(0)
        || opts.samples == Some(0)
    {
        bail!("Resolution, FPS and sample counts must be positive");
    }
    if engine_kind == EngineKind::Custom
        && opts.custom_cmd.is_none()
        && preset.and_then(preset_command_template).is_none()
    {
        bail!("Custom engine requires --cmd or a supported --preset");
    }
    if engine_kind == EngineKind::Ffmpeg && opts.to_video.is_some() {
        bail!("For FFmpeg specify the destination with --out");
    }
    let requested_frames = opts.frames.as_deref().map(parse_frame_spec).transpose()?;
    if opts.path.is_file() {
        let input = fs::canonicalize(&opts.path)?;
        for dest in std::iter::once(&opts.out_dir).chain(opts.to_video.iter()) {
            if fs::canonicalize(dest).is_ok_and(|p| p == input) {
                bail!("Output would overwrite the input {}", opts.path.display());
            }
        }
    }

    if !opts.path.exists() {
        bail!("Input path does not exist: {}", opts.path.display());
    }

    let local_hw = tokio::task::spawn_blocking(NodeHardware::probe).await?;
    let client_id = format!("client-{}", Uuid::new_v4());

    // 1. Discover and connect to ALL remote LAN/VPN host(s) across all configured cluster(s)
    let mut remote_sessions: Vec<Arc<RemoteHostSession>> = Vec::new();
    match ClusterConfig::discover_all(config_paths) {
        Ok(mut loaded) => {
            let clusters: Vec<ClusterConfig> = loaded.iter().map(|(c, _)| c.clone()).collect();
            let conns = discover_and_connect_clusters(
                &clusters,
                &client_id,
                &local_hw,
                Duration::from_secs(opts.timeout_secs.max(1)),
                &opts.explicit_hosts,
            )
            .await?;
            for (cid, conn) in conns {
                if let Some((cfg, src)) = loaded.iter_mut().find(|(c, _)| c.cluster_id == cid) {
                    cfg.record_discovered_hint(&conn.host.address, src);
                }
                remote_sessions.push(RemoteHostSession::spawn(conn));
            }
        }
        Err(e) => {
            if opts.require_remote
                || !config_paths.is_empty()
                || std::env::var("HOLY_RENDER_CONFIG").is_ok_and(|s| !s.trim().is_empty())
            {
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

    // 2. Prepare project staging directory on the SAME volume as `out_dir` when possible
    // so hardlinks work in O(1) without copying gigabytes across drives to C:\Temp!
    let stage_parent = if engine_kind == EngineKind::Ffmpeg && is_video_file_path(&opts.out_dir) {
        opts.out_dir
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."))
            .to_path_buf()
    } else {
        opts.out_dir.clone()
    };
    let _ = fs::create_dir_all(&stage_parent);
    let stage_tmp = tempfile::Builder::new()
        .prefix(".holy-stage-")
        .tempdir_in(&stage_parent)
        .or_else(|_| tempfile::tempdir())?;
    let staging_workspace = stage_tmp.path().join("ws");
    let staging_outputs = stage_tmp.path().join("out");
    fs::create_dir_all(&staging_workspace)?;
    fs::create_dir_all(&staging_outputs)?;

    let local_engine = {
        let ek = engine_kind.clone();
        tokio::task::spawn_blocking(move || match ek {
            EngineKind::Blender => find_best_engine("blender", None),
            EngineKind::Ffmpeg => find_best_engine("ffmpeg", None),
            EngineKind::Custom => None,
        })
        .await?
    };

    // Probe locally first if Blender exists (so we also discover external textures/VDBs!)
    let mut blend_probe: Option<BlendProbe> = None;
    let mut required_engine_version: Option<String> = None;

    let effective_input = if engine_kind == EngineKind::Blender {
        if let Some(ref le) = local_engine {
            if let Ok(p) = probe_blend(Path::new(&le.executable), &opts.path).await {
                // Request host Blender >= the `.blend` file's saved `file_version` (not the laptop's older binary version!)
                required_engine_version = Some(p.file_version.clone());
                blend_probe = Some(p);
            }
            if opts.pack_assets && opts.sync_dir.is_none() {
                let packed = stage_tmp.path().join(
                    opts.path
                        .file_name()
                        .and_then(|n| n.to_str())
                        .unwrap_or("scene.blend"),
                );
                if pack_blend_staged(Path::new(&le.executable), &opts.path, &packed)
                    .await
                    .is_ok()
                {
                    packed
                } else {
                    opts.path.clone()
                }
            } else {
                opts.path.clone()
            }
        } else {
            opts.path.clone()
        }
    } else {
        opts.path.clone()
    };

    let (mut manifest, mut hash_map, entry_rel_path) = {
        let eff_c = effective_input.clone();
        let sdir_c = opts.sync_dir.clone();
        let output = opts.out_dir.clone();
        tokio::task::spawn_blocking(move || {
            build_project_manifest(&eff_c, sdir_c.as_deref(), Some(&output))
        })
        .await??
    };

    // Automatically include any unpacked external files referenced by `.blend` (e.g. VDBs/caches/textures)
    // Run hashing in spawn_blocking so multi-GB .vdb caches never stall the Tokio async runtime.
    if let Some(ref p) = blend_probe {
        if opts.sync_dir.is_none() && !p.external_files.is_empty() {
            if let Some(blend_dir) = opts.path.parent().map(|d| {
                if d.as_os_str().is_empty() {
                    PathBuf::from(".")
                } else {
                    d.to_path_buf()
                }
            }) {
                let ext_files = p.external_files.clone();
                let existing_rels: std::collections::HashSet<String> =
                    manifest.iter().map(|m| m.rel_path.clone()).collect();
                let (added_entries, skipped_outside) = tokio::task::spawn_blocking(move || {
                    let blend_dir_c =
                        fs::canonicalize(&blend_dir).unwrap_or_else(|_| blend_dir.clone());
                    let mut added: Vec<(ManifestEntry, PathBuf)> = Vec::new();
                    let mut outside: Vec<String> = Vec::new();
                    let mut seen = existing_rels;
                    for ext_str in ext_files {
                        let ext_path = PathBuf::from(&ext_str);
                        if !ext_path.is_file() {
                            continue;
                        }
                        let ext_canon = fs::canonicalize(&ext_path).unwrap_or(ext_path);
                        match ext_canon.strip_prefix(&blend_dir_c) {
                            Ok(rel) => {
                                let rel_str = rel.to_string_lossy().replace('\\', "/");
                                if rel
                                    .iter()
                                    .any(|part| skip_project_entry(&part.to_string_lossy(), None))
                                {
                                    continue;
                                }
                                if seen.insert(rel_str.clone()) {
                                    if let Ok((h, sz)) = hash_file(&ext_canon) {
                                        added.push((
                                            ManifestEntry {
                                                rel_path: rel_str,
                                                blake3: h,
                                                size: sz,
                                            },
                                            ext_canon,
                                        ));
                                    }
                                }
                            }
                            Err(_) => {
                                outside.push(ext_str);
                            }
                        }
                    }
                    (added, outside)
                })
                .await?;

                for (entry, path) in added_entries {
                    hash_map.entry(entry.blake3.clone()).or_insert(path);
                    manifest.push(entry);
                }
                if !skipped_outside.is_empty() {
                    tracing::warn!(
                        "{} external .blend asset(s) live outside the .blend directory (e.g. '{}'); pass `--sync-dir <project_root>` if remote hosts need them unpacked.",
                        skipped_outside.len(),
                        skipped_outside[0]
                    );
                }
            }
        }
    }

    // Remote-only workers do not need a second local copy of the project.
    if opts.local_mode != LocalMode::Off {
        let ws_c = staging_workspace.clone();
        let m_c = manifest.clone();
        let hm_c = hash_map.clone();
        let allow_hl = engine_kind != EngineKind::Custom;
        tokio::task::spawn_blocking(move || -> Result<()> {
            for entry in &m_c {
                if let Some(src) = hm_c.get(&entry.blake3) {
                    let dst = ws_c.join(sanitize_relative_path(&entry.rel_path)?);
                    if let Some(p) = dst.parent() {
                        fs::create_dir_all(p)?;
                    }
                    if !allow_hl || fs::hard_link(src, &dst).is_err() {
                        fs::copy(src, &dst)?;
                    }
                }
            }
            Ok(())
        })
        .await??;
    }

    // 3. Delta-sync assets to all remote hosts in parallel using BLAKE3 CAS.
    // Resilient multi-host behavior: if 1 of N hosts disconnects or fails during sync,
    // exclude only that host and continue rendering on the remaining healthy hosts!
    let mut cas_total_bytes = 0u64;
    let mut cas_uploaded_raw_bytes = 0u64;
    let mut cas_wire_bytes = 0u64;
    let mut synced_sessions: Vec<Arc<RemoteHostSession>> = Vec::new();
    if !remote_sessions.is_empty() {
        let mut sync_tasks = Vec::new();
        for sess in &remote_sessions {
            let s = Arc::clone(sess);
            let m = manifest.clone();
            let hm = hash_map.clone();
            sync_tasks.push(tokio::spawn(async move {
                let res = s.sync_manifest(&m, &hm).await;
                (s, res)
            }));
        }
        for st in sync_tasks {
            match st.await {
                Ok((sess, Ok((tot, up_raw, up_wire)))) => {
                    cas_total_bytes = cas_total_bytes.max(tot);
                    cas_uploaded_raw_bytes += up_raw;
                    cas_wire_bytes += up_wire;
                    synced_sessions.push(sess);
                }
                Ok((sess, Err(e))) => {
                    tracing::warn!(
                        "Host '{}' ({}) failed during CAS asset sync and was excluded from this job: {e:#}",
                        sess.host.hostname,
                        sess.host.address
                    );
                }
                Err(e) => {
                    tracing::warn!(
                        "CAS asset sync task failed and was excluded from this job: {e}"
                    );
                }
            }
        }
    }

    if opts.require_remote && synced_sessions.is_empty() {
        bail!("All remote Holy Render hosts failed during asset sync (--require-remote is set).");
    }

    let cas_saved_bytes =
        (cas_total_bytes * synced_sessions.len() as u64).saturating_sub(cas_uploaded_raw_bytes);

    emit_ndjson(
        opts.ndjson_progress,
        serde_json::json!({
            "event": "sync",
            "job_id": job_id,
            "files": manifest.len(),
            "synced_hosts": synced_sessions.len(),
            "total_bytes": cas_total_bytes,
            "uploaded_raw_bytes": cas_uploaded_raw_bytes,
            "wire_compressed_bytes": cas_wire_bytes,
            "saved_bytes": cas_saved_bytes
        }),
    );

    // 4. Ensure engines on all synced remote hosts IN PARALLEL first (so remote ProbeBlend never hits its 60s timeout during a first-time download!)
    let mut ready_remotes: HashMap<String, Arc<RemoteHostSession>> = HashMap::new();
    let mut workers: Vec<WorkerDescriptor> = Vec::new();

    let is_hyperframes_preset = preset
        .map(|p| p.eq_ignore_ascii_case("hyperframes"))
        .unwrap_or(false);

    if !synced_sessions.is_empty() {
        let mut eng_tasks = Vec::new();
        for sess in &synced_sessions {
            let s = Arc::clone(sess);
            let ek = engine_kind.clone();
            let req_ver = required_engine_version.clone();
            let auto_p = opts.auto_provision;
            eng_tasks.push(tokio::spawn(async move {
                let ok = if ek == EngineKind::Custom {
                    if is_hyperframes_preset && auto_p {
                        // HyperFrames relies on FFmpeg; best-effort auto-provision portable FFmpeg on host!
                        let _ = s.ensure_engine("ffmpeg", None, true).await;
                    }
                    true
                } else {
                    s.ensure_engine(ek.as_str(), req_ver, auto_p).await.is_ok()
                };
                (s, ok)
            }));
        }
        for et in eng_tasks {
            if let Ok((sess, true)) = et.await {
                let wid = format!("host:{}", sess.host.host_id);
                workers.push(WorkerDescriptor {
                    id: wid.clone(),
                    name: sess.host.hostname.clone(),
                    role: "host".to_string(),
                    compute_score: sess.host.hardware.compute_score,
                });
                ready_remotes.insert(wid, sess);
            }
        }
    }

    // Re-check --require-remote AFTER ensure_engine so we never silently fall back to local!
    if opts.require_remote && ready_remotes.is_empty() {
        bail!(
            "No remote Holy Render host could provision the '{}' engine (--require-remote is set).",
            engine_kind.as_str()
        );
    }

    // Remote scene probe once Host Blender is ready (used when weak laptop has no local Blender)
    if engine_kind == EngineKind::Blender && blend_probe.is_none() {
        for first_remote in ready_remotes.values() {
            if let Ok(p) = first_remote
                .probe_blend(&job_id, &entry_rel_path, manifest.clone())
                .await
            {
                required_engine_version = Some(p.file_version.clone());
                blend_probe = Some(p);
                break;
            }
        }
    }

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
        if engine_kind != EngineKind::Custom
            && final_local_engine.is_none()
            && opts.auto_provision
            && workers.is_empty()
        {
            final_local_engine = Some(
                ensure_engine(
                    engine_kind.as_str(),
                    required_engine_version.as_deref(),
                    true,
                )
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
            if blend_probe.is_none() {
                if let Some(engine) = final_local_engine.as_ref() {
                    blend_probe =
                        Some(probe_blend(Path::new(&engine.executable), &opts.path).await?);
                } else {
                    bail!("No Blender worker could inspect the scene");
                }
            }
            let frames = if let Some(frames) = requested_frames {
                frames
            } else if let Some(ref p) = blend_probe {
                if p.frame_end > p.frame_start {
                    parse_frame_spec(&format!(
                        "{}-{}:{}",
                        p.frame_start,
                        p.frame_end,
                        p.frame_step.max(1)
                    ))?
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
            let denoise = blend_probe
                .as_ref()
                .map(|p| p.use_denoising)
                .unwrap_or(false);
            let fmt = normalize_blender_format(
                &opts
                    .format
                    .clone()
                    .or_else(|| blend_probe.as_ref().map(|p| p.file_format.clone()))
                    .filter(|f| {
                        !matches!(f.to_uppercase().as_str(), "FFMPEG" | "AVI_JPEG" | "AVI_RAW")
                    })
                    .unwrap_or_else(|| "PNG".to_string()),
            );
            let ext = match fmt.as_str() {
                "JPEG" => "jpg",
                "OPEN_EXR" | "OPEN_EXR_MULTILAYER" => "exr",
                "TIFF" => "tif",
                "BMP" => "bmp",
                "WEBP" => "webp",
                _ => "png",
            };

            if opts.split_mode == SplitMode::Samples && !is_cycles {
                bail!("Sample splitting requires a Cycles scene");
            }
            if fmt == "OPEN_EXR_MULTILAYER"
                && matches!(opts.split_mode, SplitMode::Tiles | SplitMode::Samples)
            {
                bail!("Multilayer EXR requires frame rendering");
            }
            if fmt == "OPEN_EXR" && opts.split_mode == SplitMode::Tiles {
                bail!("PNG tiles cannot preserve linear EXR data. Use --split frames or --split samples with Cycles");
            }
            let effective_split = match (opts.split_mode, is_single, workers.len() > 1) {
                (SplitMode::Auto, _, _) if fmt == "OPEN_EXR_MULTILAYER" => SplitMode::Frames,
                (SplitMode::Auto, _, _)
                    if fmt == "OPEN_EXR" && (!is_cycles || scene_samples < 64) =>
                {
                    SplitMode::Frames
                }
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
                    let cols = if eff_w >= 1920 || workers.len() >= 3 {
                        4
                    } else {
                        2
                    };
                    let rows = if u64::from(eff_w) * u64::from(eff_h) >= 1920 * 1080 {
                        4
                    } else {
                        2
                    };
                    if eff_w == 0 || eff_h == 0 || u64::from(eff_w) * u64::from(eff_h) > 268_435_456
                    {
                        bail!("Invalid or oversized tile canvas {eff_w} x {eff_h}");
                    }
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
                            out_name: format!("frame_{:04}.{ext}", frame),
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
            let mut probe = if let Some(ref ff) = local_ff {
                probe_video(ff, &opts.path).await.ok()
            } else {
                None
            };
            // Fallback to remote Host ffprobe when client laptop has no local FFmpeg!
            if probe.is_none() {
                for remote in ready_remotes.values() {
                    probe = remote
                        .probe_video(&job_id, &entry_rel_path, manifest.clone())
                        .await
                        .ok();
                    if probe.is_some() {
                        break;
                    }
                }
            }
            let duration = probe.as_ref().map(|p| p.duration_secs).unwrap_or(0.0);
            let has_audio = probe.as_ref().map(|p| p.has_audio).unwrap_or(true);
            let desired_segs = if duration > 8.0 && workers.len() > 1 {
                (workers.len() as u32 * 4).clamp(2, 16)
            } else {
                1
            };
            let webm = opts
                .out_dir
                .extension()
                .is_some_and(|e| e.eq_ignore_ascii_case("webm"));
            let codec = if webm && opts.ffmpeg_codec == "auto" {
                "libvpx-vp9"
            } else {
                &opts.ffmpeg_codec
            };
            let seg_ext = if webm { "webm" } else { "mp4" };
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
                        output_filename: format!("seg_{idx:03}.{seg_ext}"),
                        video_codec: codec.to_owned(),
                        crf: opts.crf,
                        extra_args: Vec::new(),
                        prefer_gpu: true,
                    },
                })
                .collect();

            let out_video = if is_video_file_path(&opts.out_dir) {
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
                    preset.and_then(preset_command_template)
                        .map(|s| s.to_string())
                })
                .ok_or_else(|| {
                    anyhow::anyhow!(
                        "Custom engine requires --cmd \"...\" or --preset <after-effects|cinema4d|maya|houdini|hyperframes>"
                    )
                })?;

            let frames = requested_frames.unwrap_or_else(|| vec![1]);

            let ext = opts
                .format
                .as_deref()
                .unwrap_or(if is_hyperframes_preset { "mp4" } else { "out" })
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

            (
                tasks,
                "custom-frames".to_string(),
                PostMergePlan::CopyFrames,
            )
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

    let schedule = run_collaborative_schedule(
        planned_tasks,
        workers.clone(),
        executor,
        SchedulerConfig::default(),
        Some(ev_tx),
    )
    .await;
    let _ = ev_task.await;
    for sess in &synced_sessions {
        sess.notify_job_finished(&job_id).await;
    }
    let report = schedule?;

    // 7. Merge & finalize outputs into destination directory
    let final_out_dir = if matches!(post_merge, PostMergePlan::ConcatFfmpegSegments { .. })
        && is_video_file_path(&opts.out_dir)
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
            let mut names = std::collections::HashSet::new();
            let mut transfers = Vec::new();
            for (_idx, files) in &report.outcomes {
                for src in files {
                    let fname = src
                        .file_name()
                        .and_then(|n| n.to_str())
                        .unwrap_or("output.bin");
                    let safe = sanitize_filename(fname)?;
                    if !names.insert(safe.to_ascii_lowercase()) {
                        bail!("Multiple tasks produced the same output '{safe}'. Include {{frame}} in the output name");
                    }
                    let dst = final_out_dir.join(safe);
                    transfers.push((src, dst));
                }
            }
            for (src, dst) in transfers {
                publish_output(src, &dst, &opts.path)?;
                output_files.push(dst);
            }
            sort_frame_paths_numerically(&mut output_files);
        }
        PostMergePlan::StitchBlenderTiles {
            full_width,
            full_height,
            tiles,
            out_name,
        } => {
            let mut tile_pairs = Vec::new();
            for (idx, files) in &report.outcomes {
                if let Some(path) = files.first() {
                    tile_pairs.push((tiles[*idx].clone(), path.clone()));
                }
            }
            let final_img = stage_tmp.path().join(&out_name);
            let fi_c = final_img.clone();
            tokio::task::spawn_blocking(move || {
                stitch_tiles(full_width, full_height, &tile_pairs, &fi_c)
            })
            .await??;
            let dest = final_out_dir.join(out_name);
            publish_output(&final_img, &dest, &opts.path)?;
            output_files.push(dest);
        }
        PostMergePlan::MergeBlenderSamples {
            chunks,
            format,
            denoise,
            out_name,
        } => {
            let mut exr_inputs = Vec::new();
            for (idx, files) in &report.outcomes {
                if let Some(path) = files.first() {
                    exr_inputs.push((chunks[*idx].samples, path.clone()));
                }
            }
            let merged_exr = stage_tmp.path().join("merged_linear.exr");
            let me_c = merged_exr.clone();
            tokio::task::spawn_blocking(move || merge_sample_exrs(&exr_inputs, &me_c)).await??;
            let final_img = stage_tmp.path().join(&out_name);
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
            let dest = final_out_dir.join(out_name);
            publish_output(&final_img, &dest, &opts.path)?;
            output_files.push(dest);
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
            let staging_video = stage_tmp
                .path()
                .join("merged")
                .with_extension(out_video.extension().context("Missing video extension")?);
            let same_container = seg_files
                .first()
                .and_then(|p| p.extension())
                .zip(out_video.extension())
                .is_some_and(|(seg, out)| seg.eq_ignore_ascii_case(out));
            if seg_files.len() == 1 && !has_audio && same_container {
                if let Some(parent) = out_video.parent() {
                    fs::create_dir_all(parent)?;
                }
                publish_output(&seg_files[0], &out_video, &opts.path)?;
            } else {
                let ff = local_ffmpeg(opts.auto_provision).await?;
                concat_segments(
                    &ff,
                    &seg_files,
                    if has_audio { Some(&opts.path) } else { None },
                    &staging_video,
                )
                .await?;
                publish_output(&staging_video, &out_video, &opts.path)?;
            }
            output_files.push(out_video.clone());
            video_output = Some(out_video);
        }
    }

    if let Some(vid_path) = opts.to_video.as_ref() {
        let ff = local_ffmpeg(opts.auto_provision).await?;
        let fps = opts
            .fps
            .or_else(|| blend_probe.as_ref().map(|p| p.fps))
            .unwrap_or(24);
        let staged = stage_tmp.path().join("assembled").with_extension(
            vid_path
                .extension()
                .context("Missing --to-video file extension")?,
        );
        assemble_image_sequence(
            &ff,
            &output_files,
            fps,
            &opts.ffmpeg_codec,
            opts.crf,
            &staged,
        )
        .await?;
        publish_output(&staged, vid_path, &opts.path)?;
        video_output = Some(vid_path.clone());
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
        cas_uploaded_bytes: cas_uploaded_raw_bytes,
        cas_wire_bytes,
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
