use std::collections::{HashMap, VecDeque};
use std::net::SocketAddr;
use std::sync::Arc;

use anyhow::Result;
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{ConnectInfo, Query, Request, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use jiff::Zoned;
use rand::rngs::OsRng;
use rand::RngCore;
use serde::{Deserialize, Serialize};
use tokio::net::TcpListener;
use tokio::sync::{broadcast, watch, RwLock};

use crate::config::{preferred_lan_interfaces, ClusterConfig};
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
    #[serde(default)]
    pub active_jobs: Vec<DashboardActiveJob>,
    pub active_jobs_count: usize,
    /// Monotonic counter bumped whenever a new rendered preview PNG is ready at `/api/preview`.
    /// Avoids flooding WebSocket broadcasts with multi-megabyte base64 payloads!
    pub latest_preview_version: u64,
    pub latest_preview_label: Option<String>,
    pub logs: Vec<LogEntry>,
}

pub struct DashboardHub {
    pub cluster: RwLock<ClusterConfig>,
    pub snapshot: RwLock<DashboardSnapshot>,
    active_jobs: RwLock<HashMap<String, DashboardActiveJob>>,
    latest_preview_png: RwLock<Option<Vec<u8>>>,
    cached_kit: RwLock<Option<(String, bytes::Bytes)>>,
    logs: RwLock<VecDeque<LogEntry>>,
    tx: broadcast::Sender<String>,
    dashboard_token: String,
}

fn generate_dashboard_token() -> String {
    let mut raw = [0u8; 16];
    OsRng.fill_bytes(&mut raw);
    hex::encode(raw)
}

impl DashboardHub {
    pub fn new(
        cluster: ClusterConfig,
        host_id: String,
        hw: &NodeHardware,
        engines: Vec<EngineInstall>,
        cas_bytes: u64,
    ) -> Arc<Self> {
        let lan_addresses: Vec<String> = preferred_lan_interfaces()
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
            active_jobs: Vec::new(),
            active_jobs_count: 0,
            latest_preview_version: 0,
            latest_preview_label: None,
            logs: Vec::new(),
        };

        Arc::new(Self {
            cluster: RwLock::new(cluster),
            snapshot: RwLock::new(snap),
            active_jobs: RwLock::new(HashMap::new()),
            latest_preview_png: RwLock::new(None),
            cached_kit: RwLock::new(None),
            logs: RwLock::new(VecDeque::with_capacity(200)),
            tx,
            dashboard_token: generate_dashboard_token(),
        })
    }

    pub fn token(&self) -> &str {
        &self.dashboard_token
    }

    fn verify_token(&self, provided: Option<&str>) -> bool {
        let Some(p) = provided else {
            return false;
        };
        let a = p.as_bytes();
        let b = self.dashboard_token.as_bytes();
        if a.len() != b.len() {
            return false;
        }
        let mut diff = 0u8;
        for i in 0..a.len() {
            diff |= a[i] ^ b[i];
        }
        diff == 0
    }

    pub async fn push_log(&self, message: impl Into<String>) {
        let entry = LogEntry {
            ts: Zoned::now().strftime("%H:%M:%S").to_string(),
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

    #[allow(clippy::too_many_arguments)]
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
            let mut jobs = self.active_jobs.write().await;
            let job = jobs
                .entry(job_id.to_string())
                .or_insert_with(|| DashboardActiveJob {
                    job_id: job_id.to_string(),
                    engine: engine.to_string(),
                    label: job_label.to_string(),
                    total_tasks,
                    completed_tasks: 0,
                    straggler_rescues: 0,
                    tasks: Vec::new(),
                });

            if let Some(cell) = job.tasks.iter_mut().find(|t| t.id == task_id) {
                if cell.status == "running" && status == "running" {
                    // Duplicate attempt observed on same task -> rescue!
                    job.straggler_rescues += 1;
                }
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

            let mut all_jobs: Vec<DashboardActiveJob> = jobs.values().cloned().collect();
            all_jobs.sort_by(|a, b| a.job_id.cmp(&b.job_id));
            let count = all_jobs.len();
            // Serialize publication with updates to the map, including job removal.
            let mut snap = self.snapshot.write().await;
            // Sticky deterministic selection: keep focusing the currently displayed job while it is
            // still running so concurrent clients never cause the dashboard view to flicker!
            let current_id = snap.active_job.as_ref().map(|j| j.job_id.clone());
            snap.active_job = current_id
                .and_then(|cid| all_jobs.iter().find(|j| j.job_id == cid).cloned())
                .or_else(|| all_jobs.first().cloned());
            snap.active_jobs = all_jobs;
            snap.active_jobs_count = count;
            if status == "done" {
                snap.total_tasks_served += 1;
            }
        }
        self.broadcast().await;
    }

    pub async fn set_preview_png(&self, png_bytes: Vec<u8>, label: String) {
        *self.latest_preview_png.write().await = Some(png_bytes);
        {
            let mut snap = self.snapshot.write().await;
            snap.latest_preview_version = snap.latest_preview_version.saturating_add(1);
            snap.latest_preview_label = Some(label);
        }
        self.broadcast().await;
    }

    pub async fn clear_active_job(&self, job_id: &str) {
        {
            let mut jobs = self.active_jobs.write().await;
            if jobs.remove(job_id).is_none() {
                return;
            }
            let mut all_jobs: Vec<DashboardActiveJob> = jobs.values().cloned().collect();
            all_jobs.sort_by(|a, b| a.job_id.cmp(&b.job_id));
            let count = all_jobs.len();
            // Serialize publication with updates to the map, including job removal.
            let mut snap = self.snapshot.write().await;
            let current_id = snap.active_job.as_ref().map(|j| j.job_id.clone());
            snap.active_job = current_id
                .and_then(|cid| all_jobs.iter().find(|j| j.job_id == cid).cloned())
                .or_else(|| all_jobs.first().cloned());
            snap.active_jobs = all_jobs;
            snap.active_jobs_count = count;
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
    bind_lan: bool,
    mut shutdown: watch::Receiver<bool>,
) -> Result<(SocketAddr, tokio::task::JoinHandle<()>)> {
    let app = Router::new()
        .route("/", get(index_handler))
        .route("/api/status", get(status_handler))
        .route("/api/engines", get(engines_handler))
        .route("/api/engines/install", post(install_engine_handler))
        .route("/api/export-kit", get(export_kit_handler))
        .route("/api/preview", get(preview_handler))
        .route("/ws", get(ws_handler))
        .layer(middleware::from_fn(dashboard_access))
        .with_state(hub);

    let bind_host = if bind_lan { "0.0.0.0" } else { "127.0.0.1" };
    let listener = match TcpListener::bind((bind_host, port)).await {
        Ok(l) => l,
        Err(_) if port != 0 => TcpListener::bind((bind_host, 0)).await?,
        Err(e) => return Err(e.into()),
    };
    let local_addr = listener.local_addr()?;

    let handle = tokio::spawn(async move {
        let _ = axum::serve(
            listener,
            app.into_make_service_with_connect_info::<SocketAddr>(),
        )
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

#[derive(Clone, Copy)]
struct LocalDashboard(bool);

fn is_local_dashboard(peer: SocketAddr, host: &str) -> bool {
    peer.ip().is_loopback()
        && host
            .parse::<axum::http::uri::Authority>()
            .is_ok_and(|authority| {
                let name = authority.host();
                name.eq_ignore_ascii_case("localhost") || matches!(name, "127.0.0.1" | "[::1]")
            })
}

async fn dashboard_access(
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    mut req: Request,
    next: Next,
) -> Response {
    let headers = req.headers();
    let host = headers
        .get(header::HOST)
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default();
    let local = is_local_dashboard(peer, host);
    // Browser WebSocket handshakes do not enforce the same-origin policy.
    if let Some(origin) = headers.get(header::ORIGIN) {
        if !origin
            .as_bytes()
            .eq_ignore_ascii_case(format!("http://{host}").as_bytes())
        {
            return StatusCode::FORBIDDEN.into_response();
        }
    }
    if !local && matches!(req.uri().path(), "/api/export-kit" | "/api/engines/install") {
        return (
            StatusCode::FORBIDDEN,
            "Administration requires the local dashboard",
        )
            .into_response();
    }
    req.extensions_mut().insert(LocalDashboard(local));
    let mut res = next.run(req).await;
    res.headers_mut().insert(
        header::CACHE_CONTROL,
        header::HeaderValue::from_static("no-store"),
    );
    res.headers_mut().insert(
        header::X_FRAME_OPTIONS,
        header::HeaderValue::from_static("DENY"),
    );
    res.headers_mut().insert(
        header::X_CONTENT_TYPE_OPTIONS,
        header::HeaderValue::from_static("nosniff"),
    );
    res
}

async fn index_handler(
    State(hub): State<Arc<DashboardHub>>,
    axum::Extension(LocalDashboard(local)): axum::Extension<LocalDashboard>,
) -> Html<String> {
    Html(DASHBOARD_HTML.replace(
        "__HOLY_DASHBOARD_TOKEN__",
        if local { hub.token() } else { "" },
    ))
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
    headers: HeaderMap,
    Json(req): Json<InstallReq>,
) -> Response {
    let provided = headers.get("x-holy-token").and_then(|v| v.to_str().ok());
    if !hub.verify_token(provided) {
        return (
            StatusCode::FORBIDDEN,
            Json(serde_json::json!({
                "ok": false,
                "error": "Forbidden: missing or invalid X-Holy-Token"
            })),
        )
            .into_response();
    }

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
            (
                StatusCode::OK,
                Json(serde_json::json!({
                    "ok": true,
                    "engine": inst.kind,
                    "version": inst.version,
                    "path": inst.executable
                })),
            )
                .into_response()
        }
        Err(e) => {
            hub.push_log(format!("Engine install failed: {e}")).await;
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(serde_json::json!({ "ok": false, "error": e.to_string() })),
            )
                .into_response()
        }
    }
}

#[derive(Deserialize)]
struct TokenQuery {
    token: Option<String>,
}

async fn export_kit_handler(
    State(hub): State<Arc<DashboardHub>>,
    headers: HeaderMap,
    Query(q): Query<TokenQuery>,
) -> Response {
    let provided = headers
        .get("x-holy-token")
        .and_then(|v| v.to_str().ok())
        .or(q.token.as_deref());
    if !hub.verify_token(provided) {
        return (
            StatusCode::FORBIDDEN,
            "Forbidden: valid dashboard token required to export cluster credentials",
        )
            .into_response();
    }

    let cluster = hub.cluster.read().await.clone();
    let cache_key = serde_json::to_string(&cluster).unwrap_or_default();

    // Serve cached ZIP archive in O(1) to prevent CPU/RAM spikes on repeated/concurrent downloads
    if let Some((ref key, ref cached_bytes)) = *hub.cached_kit.read().await {
        if *key == cache_key {
            return (
                StatusCode::OK,
                [
                    (header::CONTENT_TYPE, "application/zip"),
                    (
                        header::CONTENT_DISPOSITION,
                        "attachment; filename=\"holy-render-agent-kit.zip\"",
                    ),
                ],
                cached_bytes.clone(),
            )
                .into_response();
        }
    }

    match tokio::task::spawn_blocking(move || build_agent_kit_bytes(&cluster)).await {
        Ok(Ok(raw_bytes)) => {
            let shared = bytes::Bytes::from(raw_bytes);
            *hub.cached_kit.write().await = Some((cache_key, shared.clone()));
            (
                StatusCode::OK,
                [
                    (header::CONTENT_TYPE, "application/zip"),
                    (
                        header::CONTENT_DISPOSITION,
                        "attachment; filename=\"holy-render-agent-kit.zip\"",
                    ),
                ],
                shared,
            )
                .into_response()
        }
        Ok(Err(e)) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Failed to build agent kit: {e}"),
        )
            .into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Kit builder task failed: {e}"),
        )
            .into_response(),
    }
}

async fn preview_handler(State(hub): State<Arc<DashboardHub>>) -> Response {
    let ver = hub.snapshot.read().await.latest_preview_version;
    let png = hub.latest_preview_png.read().await.clone();
    match png {
        Some(bytes) => (
            StatusCode::OK,
            [
                (header::CONTENT_TYPE, "image/png".to_string()),
                (header::ETAG, format!("\"v{ver}\"")),
                (header::CACHE_CONTROL, "no-cache".to_string()),
            ],
            bytes,
        )
            .into_response(),
        None => StatusCode::NOT_FOUND.into_response(),
    }
}

async fn ws_handler(
    ws: WebSocketUpgrade,
    State(hub): State<Arc<DashboardHub>>,
) -> impl IntoResponse {
    ws.on_upgrade(move |socket| handle_ws(socket, hub))
}

async fn handle_ws(mut socket: WebSocket, hub: Arc<DashboardHub>) {
    let mut rx = hub.tx.subscribe();
    let initial = hub.snapshot.read().await.clone();
    if let Ok(json) = serde_json::to_string(&initial) {
        if socket.send(Message::Text(json.into())).await.is_err() {
            return;
        }
    }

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
                    Some(Ok(Message::Close(_))) | Some(Err(_)) | None => break,
                    _ => {}
                }
            }
        }
    }
}
