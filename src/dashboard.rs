use std::collections::VecDeque;
use std::net::SocketAddr;
use std::sync::Arc;

use anyhow::Result;
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::State;
use axum::http::{header, StatusCode};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use chrono::Local;
use serde::{Deserialize, Serialize};
use tokio::net::TcpListener;
use tokio::sync::{broadcast, watch, RwLock};

use crate::config::{enumerate_lan_interfaces, ClusterConfig};
use crate::engines::provision::{detect_all_engines, ensure_engine};
use crate::hardware::{GpuInfo, NodeHardware};
use crate::kit::build_agent_kit_bytes;
use crate::protocol::EngineInstall;

const DASHBOARD_HTML: &str = include_str!("../assets/dashboard/index.html");

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DashboardNode {
    pub id: String,
    pub hostname: String,
    pub role: String,
    pub address: String,
    pub logical_cores: usize,
    pub total_ram_mb: u64,
    pub cpu_usage_pct: f32,
    pub ram_usage_pct: f32,
    pub compute_score: u32,
    pub gpus: Vec<GpuInfo>,
    pub gpu_backends: Vec<String>,
}

impl DashboardNode {
    pub fn from_hw(id: String, role: &str, address: String, hw: &NodeHardware) -> Self {
        Self {
            id,
            hostname: hw.hostname.clone(),
            role: role.to_string(),
            address,
            logical_cores: hw.logical_cores,
            total_ram_mb: hw.total_ram_mb,
            cpu_usage_pct: hw.cpu_usage_pct,
            ram_usage_pct: hw.ram_usage_pct,
            compute_score: hw.compute_score,
            gpus: hw.gpus.clone(),
            gpu_backends: hw.gpu_backends.clone(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DashboardTaskCell {
    pub id: String,
    pub label: String,
    /// "pending", "running", "done", "failed"
    pub status: String,
    pub worker_name: Option<String>,
    pub worker_role: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DashboardActiveJob {
    pub job_id: String,
    pub engine: String,
    pub label: String,
    pub total_tasks: usize,
    pub completed_tasks: usize,
    pub straggler_rescues: usize,
    pub tasks: Vec<DashboardTaskCell>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LogEntry {
    pub ts: String,
    pub message: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DashboardSnapshot {
    pub cluster_id: String,
    pub host_name: String,
    pub tcp_port: u16,
    pub discovery_port: u16,
    pub lan_addresses: Vec<String>,
    pub cas_bytes: u64,
    pub total_tasks_served: u64,
    pub nodes: Vec<DashboardNode>,
    pub engines: Vec<EngineInstall>,
    pub active_job: Option<DashboardActiveJob>,
    pub latest_preview_b64: Option<String>,
    pub latest_preview_label: Option<String>,
    pub logs: Vec<LogEntry>,
}

pub struct DashboardHub {
    pub cluster: RwLock<ClusterConfig>,
    pub snapshot: RwLock<DashboardSnapshot>,
    logs: RwLock<VecDeque<LogEntry>>,
    tx: broadcast::Sender<String>,
}

impl DashboardHub {
    pub fn new(
        cluster: ClusterConfig,
        host_id: String,
        hw: &NodeHardware,
        engines: Vec<EngineInstall>,
        cas_bytes: u64,
    ) -> Arc<Self> {
        let lan_addresses: Vec<String> = enumerate_lan_interfaces()
            .into_iter()
            .map(|i| format!("{}:{}", i.ip, cluster.tcp_port))
            .collect();

        let host_node = DashboardNode::from_hw(
            host_id,
            "host",
            lan_addresses
                .first()
                .cloned()
                .unwrap_or_else(|| format!("127.0.0.1:{}", cluster.tcp_port)),
            hw,
        );

        let (tx, _) = broadcast::channel(64);
        let snap = DashboardSnapshot {
            cluster_id: cluster.cluster_id.clone(),
            host_name: hw.hostname.clone(),
            tcp_port: cluster.tcp_port,
            discovery_port: cluster.discovery_port,
            lan_addresses,
            cas_bytes,
            total_tasks_served: 0,
            nodes: vec![host_node],
            engines,
            active_job: None,
            latest_preview_b64: None,
            latest_preview_label: None,
            logs: Vec::new(),
        };

        Arc::new(Self {
            cluster: RwLock::new(cluster),
            snapshot: RwLock::new(snap),
            logs: RwLock::new(VecDeque::with_capacity(200)),
            tx,
        })
    }

    pub async fn push_log(&self, message: impl Into<String>) {
        let entry = LogEntry {
            ts: Local::now().format("%H:%M:%S").to_string(),
            message: message.into(),
        };
        {
            let mut logs = self.logs.write().await;
            if logs.len() >= 150 {
                logs.pop_front();
            }
            logs.push_back(entry);
            let mut snap = self.snapshot.write().await;
            snap.logs = logs.iter().cloned().collect();
        }
        self.broadcast().await;
    }

    pub async fn upsert_node(&self, node: DashboardNode) {
        {
            let mut snap = self.snapshot.write().await;
            if let Some(existing) = snap.nodes.iter_mut().find(|n| n.id == node.id) {
                *existing = node;
            } else {
                snap.nodes.push(node);
            }
        }
        self.broadcast().await;
    }

    pub async fn remove_node(&self, id: &str) {
        {
            let mut snap = self.snapshot.write().await;
            snap.nodes.retain(|n| n.id != id);
        }
        self.broadcast().await;
    }

    pub async fn update_cas_and_hw(&self, host_id: &str, hw: &NodeHardware, cas_bytes: u64) {
        {
            let mut snap = self.snapshot.write().await;
            snap.cas_bytes = cas_bytes;
            if let Some(n) = snap.nodes.iter_mut().find(|n| n.id == host_id) {
                n.cpu_usage_pct = hw.cpu_usage_pct;
                n.ram_usage_pct = hw.ram_usage_pct;
                n.compute_score = hw.compute_score;
            }
        }
        self.broadcast().await;
    }

    pub async fn record_task_state(
        &self,
        job_id: &str,
        engine: &str,
        job_label: &str,
        total_tasks: usize,
        task_id: &str,
        task_label: &str,
        status: &str,
        worker_name: Option<String>,
        worker_role: Option<String>,
    ) {
        {
            let mut snap = self.snapshot.write().await;
            let job = snap
                .active_job
                .get_or_insert_with(|| DashboardActiveJob {
                    job_id: job_id.to_string(),
                    engine: engine.to_string(),
                    label: job_label.to_string(),
                    total_tasks,
                    completed_tasks: 0,
                    straggler_rescues: 0,
                    tasks: Vec::new(),
                });
            if job.job_id != job_id {
                *job = DashboardActiveJob {
                    job_id: job_id.to_string(),
                    engine: engine.to_string(),
                    label: job_label.to_string(),
                    total_tasks,
                    completed_tasks: 0,
                    straggler_rescues: 0,
                    tasks: Vec::new(),
                };
            }
            if let Some(cell) = job.tasks.iter_mut().find(|t| t.id == task_id) {
                cell.status = status.to_string();
                cell.worker_name = worker_name;
                cell.worker_role = worker_role;
            } else {
                job.tasks.push(DashboardTaskCell {
                    id: task_id.to_string(),
                    label: task_label.to_string(),
                    status: status.to_string(),
                    worker_name,
                    worker_role,
                });
            }
            job.completed_tasks = job.tasks.iter().filter(|t| t.status == "done").count();
            if status == "done" {
                snap.total_tasks_served += 1;
            }
        }
        self.broadcast().await;
    }

    pub async fn set_preview_png(&self, png_bytes: &[u8], label: String) {
        use base64::Engine;
        let b64 = base64::engine::general_purpose::STANDARD.encode(png_bytes);
        {
            let mut snap = self.snapshot.write().await;
            snap.latest_preview_b64 = Some(b64);
            snap.latest_preview_label = Some(label);
        }
        self.broadcast().await;
    }

    pub async fn clear_active_job(&self, job_id: &str) {
        {
            let mut snap = self.snapshot.write().await;
            if snap
                .active_job
                .as_ref()
                .map(|j| j.job_id == job_id)
                .unwrap_or(false)
            {
                snap.active_job = None;
            }
        }
        self.broadcast().await;
    }

    pub async fn set_engines(&self, engines: Vec<EngineInstall>) {
        {
            let mut snap = self.snapshot.write().await;
            snap.engines = engines;
        }
        self.broadcast().await;
    }

    pub async fn broadcast(&self) {
        let snap = self.snapshot.read().await.clone();
        if let Ok(json) = serde_json::to_string(&snap) {
            let _ = self.tx.send(json);
        }
    }
}

pub async fn start_dashboard_server(
    hub: Arc<DashboardHub>,
    port: u16,
    mut shutdown: watch::Receiver<bool>,
) -> Result<(SocketAddr, tokio::task::JoinHandle<()>)> {
    let app = Router::new()
        .route("/", get(index_handler))
        .route("/api/status", get(status_handler))
        .route("/api/engines", get(engines_handler))
        .route("/api/engines/install", post(install_engine_handler))
        .route("/api/export-kit", get(export_kit_handler))
        .route("/ws", get(ws_handler))
        .with_state(hub);

    let listener = match TcpListener::bind(("0.0.0.0", port)).await {
        Ok(l) => l,
        Err(_) if port != 0 => TcpListener::bind(("0.0.0.0", 0)).await?,
        Err(e) => return Err(e.into()),
    };
    let local_addr = listener.local_addr()?;

    let handle = tokio::spawn(async move {
        let _ = axum::serve(listener, app)
            .with_graceful_shutdown(async move {
                while shutdown.changed().await.is_ok() {
                    if *shutdown.borrow() {
                        break;
                    }
                }
            })
            .await;
    });

    Ok((local_addr, handle))
}

async fn index_handler() -> Html<&'static str> {
    Html(DASHBOARD_HTML)
}

async fn status_handler(State(hub): State<Arc<DashboardHub>>) -> Json<DashboardSnapshot> {
    Json(hub.snapshot.read().await.clone())
}

async fn engines_handler(State(hub): State<Arc<DashboardHub>>) -> Json<Vec<EngineInstall>> {
    Json(hub.snapshot.read().await.engines.clone())
}

#[derive(Deserialize)]
struct InstallReq {
    engine: String,
    version: Option<String>,
}

async fn install_engine_handler(
    State(hub): State<Arc<DashboardHub>>,
    Json(req): Json<InstallReq>,
) -> Json<serde_json::Value> {
    hub.push_log(format!("Installing portable engine '{}'...", req.engine))
        .await;
    match ensure_engine(&req.engine, req.version.as_deref(), true).await {
        Ok(inst) => {
            let all = detect_all_engines();
            hub.set_engines(all).await;
            hub.push_log(format!(
                "Installed {} {} at {}",
                inst.kind, inst.version, inst.executable
            ))
            .await;
            Json(serde_json::json!({
                "ok": true,
                "engine": inst.kind,
                "version": inst.version,
                "path": inst.executable
            }))
        }
        Err(e) => {
            hub.push_log(format!("Engine install failed: {e}")).await;
            Json(serde_json::json!({ "ok": false, "error": e.to_string() }))
        }
    }
}

async fn export_kit_handler(State(hub): State<Arc<DashboardHub>>) -> Response {
    let cluster = hub.cluster.read().await.clone();
    match build_agent_kit_bytes(&cluster) {
        Ok(bytes) => (
            StatusCode::OK,
            [
                (header::CONTENT_TYPE, "application/zip"),
                (
                    header::CONTENT_DISPOSITION,
                    "attachment; filename=\"holy-render-agent-kit.zip\"",
                ),
            ],
            bytes,
        )
            .into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Failed to build agent kit: {e}"),
        )
            .into_response(),
    }
}

async fn ws_handler(
    ws: WebSocketUpgrade,
    State(hub): State<Arc<DashboardHub>>,
) -> impl IntoResponse {
    ws.on_upgrade(move |socket| handle_ws(socket, hub))
}

async fn handle_ws(mut socket: WebSocket, hub: Arc<DashboardHub>) {
    // Send immediate snapshot on connect
    let initial = hub.snapshot.read().await.clone();
    if let Ok(json) = serde_json::to_string(&initial) {
        if socket.send(Message::Text(json.into())).await.is_err() {
            return;
        }
    }

    let mut rx = hub.tx.subscribe();
    loop {
        tokio::select! {
            msg = rx.recv() => {
                match msg {
                    Ok(text) => {
                        if socket.send(Message::Text(text.into())).await.is_err() {
                            break;
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(_) => break,
                }
            }
            incoming = socket.recv() => {
                match incoming {
                    Some(Ok(Message::Close(_))) | None => break,
                    _ => {}
                }
            }
        }
    }
}
