use serde::{Deserialize, Serialize};

use crate::hardware::NodeHardware;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum EngineKind {
    Blender,
    Ffmpeg,
    Custom,
}

impl EngineKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            EngineKind::Blender => "blender",
            EngineKind::Ffmpeg => "ffmpeg",
            EngineKind::Custom => "custom",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EngineInstall {
    pub kind: String,
    pub version: String,
    pub executable: String,
    pub managed: bool,
}

/// Signed UDP discovery envelope (payload is bincode-encoded DiscoveryPayload)
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SignedUdpPacket {
    pub magic: [u8; 4], // b"HRD1"
    pub payload: Vec<u8>,
    pub hmac: [u8; 32],
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum DiscoveryPayload {
    Probe {
        protocol_version: u32,
        cluster_id: String,
        nonce: [u8; 16],
        client_hostname: String,
    },
    Announce {
        protocol_version: u32,
        cluster_id: String,
        nonce: [u8; 16],
        host_id: String,
        hostname: String,
        tcp_port: u16,
        dashboard_port: u16,
        lan_ips: Vec<String>,
        compute_score: u32,
        gpu_summary: String,
        engines: Vec<EngineInstall>,
    },
}

/// Plaintext handshake messages (verified by BLAKE3-HMAC before AEAD upgrade)
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum HandshakeMsg {
    ClientHello {
        protocol_version: u32,
        cluster_id: String,
        client_nonce: [u8; 32],
        client_id: String,
        client_hardware: NodeHardware,
    },
    HostChallenge {
        host_nonce: [u8; 32],
        host_proof: [u8; 32],
        host_id: String,
        host_hardware: NodeHardware,
        dashboard_port: u16,
        engines: Vec<EngineInstall>,
    },
    ClientAuth {
        client_proof: [u8; 32],
    },
    AuthAccepted,
    AuthRejected {
        reason: String,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ManifestEntry {
    pub rel_path: String,
    pub blake3: String,
    pub size: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TileSpec {
    pub tile_index: u32,
    pub cols: u32,
    pub rows: u32,
    pub col: u32,
    pub row: u32,
    pub min_x: f32,
    pub max_x: f32,
    pub min_y: f32,
    pub max_y: f32,
    pub px_x: u32,
    pub px_y: u32,
    pub px_w: u32,
    pub px_h: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SampleChunkSpec {
    pub chunk_index: u32,
    pub samples: u32,
    pub seed: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum TaskPayload {
    BlenderFrame {
        blend_rel_path: String,
        frame: i32,
        output_filename: String,
        format: Option<String>,
        samples: Option<u32>,
        device: String,
        res_x: Option<u32>,
        res_y: Option<u32>,
    },
    BlenderTile {
        blend_rel_path: String,
        frame: i32,
        tile: TileSpec,
        output_filename: String,
        samples: Option<u32>,
        device: String,
        res_x: Option<u32>,
        res_y: Option<u32>,
    },
    BlenderSampleChunk {
        blend_rel_path: String,
        frame: i32,
        chunk: SampleChunkSpec,
        output_filename: String,
        device: String,
        res_x: Option<u32>,
        res_y: Option<u32>,
    },
    FfmpegSegment {
        input_rel_path: String,
        segment_index: u32,
        start_secs: f64,
        duration_secs: f64,
        output_filename: String,
        video_codec: String,
        crf: u8,
        extra_args: Vec<String>,
        prefer_gpu: bool,
    },
    CustomCommand {
        input_rel_path: String,
        command_template: String,
        frame_start: i32,
        frame_end: i32,
        output_filename: String,
        env_vars: Vec<(String, String)>,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TaskDispatch {
    pub job_id: String,
    pub task_id: String,
    pub attempt_id: u64,
    pub label: String,
    pub total_tasks_in_job: usize,
    pub job_label: String,
    pub engine_kind: String,
    pub required_engine_version: Option<String>,
    pub manifest: Vec<ManifestEntry>,
    pub payload: TaskPayload,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TaskArtifact {
    pub filename: String,
    /// Zstd-compressed file bytes
    pub zstd_bytes: Vec<u8>,
    pub raw_size: u64,
    pub blake3: String,
}

/// Encrypted application-layer messages sent over the AEAD stream
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum WireMsg {
    Ping { seq: u64 },
    Pong {
        seq: u64,
        hardware: NodeHardware,
        engines: Vec<EngineInstall>,
        cas_bytes: u64,
    },

    /// CAS deduplication check
    CheckBlobs {
        hashes: Vec<String>,
    },
    MissingBlobs {
        missing: Vec<String>,
    },

    /// Streamed zstd-compressed blob upload (chunked for large assets)
    BlobStart {
        blake3: String,
        raw_size: u64,
    },
    BlobChunk {
        blake3: String,
        zstd_chunk: Vec<u8>,
        is_last: bool,
    },
    BlobAck {
        blake3: String,
        ok: bool,
        error: Option<String>,
    },

    /// Ensure required engine exists (auto-download portable build if allowed)
    EnsureEngine {
        kind: String,
        desired_version: Option<String>,
        allow_download: bool,
    },
    EnsureEngineResult {
        ok: bool,
        install: Option<EngineInstall>,
        error: Option<String>,
    },

    /// Ask host to probe a .blend file (used when client has no local Blender)
    ProbeBlend {
        job_id: String,
        blend_rel_path: String,
        manifest: Vec<ManifestEntry>,
    },
    ProbeBlendResult {
        ok: bool,
        probe_json: Option<String>,
        error: Option<String>,
    },

    /// Task execution lifecycle
    DispatchTask(TaskDispatch),
    TaskProgress {
        job_id: String,
        task_id: String,
        attempt_id: u64,
        percent: f32,
        detail: String,
    },
    TaskCompleted {
        job_id: String,
        task_id: String,
        attempt_id: u64,
        elapsed_ms: u64,
        device_used: String,
        artifacts: Vec<TaskArtifact>,
    },
    TaskFailed {
        job_id: String,
        task_id: String,
        attempt_id: u64,
        error: String,
    },
    CancelTask {
        task_id: String,
        attempt_id: u64,
    },
    JobFinished {
        job_id: String,
    },
}
