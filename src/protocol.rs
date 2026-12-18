use serde::{Deserialize, Serialize};

use crate::hardware::NodeHardware;

/// Hard allocation ceiling for pre-auth UDP discovery payloads.
pub const MAX_UDP_PAYLOAD_BYTES: u64 = 8 * 1024;
/// Hard allocation ceiling for pre-auth TCP handshake messages.
pub const MAX_HANDSHAKE_BYTES: u64 = 256 * 1024;
/// Hard allocation ceiling for authenticated encrypted wire messages.
pub const MAX_WIRE_MSG_BYTES: u64 = 16 * 1024 * 1024;

/// Serialize using canonical bincode options matching `bincode_deserialize_bounded`.
pub fn bincode_serialize<T: Serialize>(val: &T) -> anyhow::Result<Vec<u8>> {
    use bincode::Options;
    Ok(bincode::DefaultOptions::new()
        .with_fixint_encoding()
        .serialize(val)?)
}

/// Deserialize with a strict upper bound on allocations to prevent pre-auth / malicious OOM attacks.
pub fn bincode_deserialize_bounded<'a, T: Deserialize<'a>>(
    bytes: &'a [u8],
    max_bytes: u64,
) -> anyhow::Result<T> {
    use bincode::Options;
    if (bytes.len() as u64) > max_bytes {
        anyhow::bail!(
            "Serialized payload exceeds limit ({} > {} bytes)",
            bytes.len(),
            max_bytes
        );
    }
    Ok(bincode::DefaultOptions::new()
        .with_fixint_encoding()
        .with_limit(max_bytes)
        .deserialize(bytes)?)
}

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

/// Encrypted application-layer messages sent over the AEAD stream.
/// Large blobs (both Client->Host assets and Host->Client rendered EXR/TIFF artifacts)
/// are streamed in <= 2 MiB chunks so frames never hit MAX_FRAME_BYTES.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum WireMsg {
    Ping {
        seq: u64,
    },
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

    /// Streamed zstd-compressed blob upload (Client -> Host)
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

    /// Ask host to probe a video file via ffprobe (used when client has no local FFmpeg)
    ProbeVideo {
        job_id: String,
        input_rel_path: String,
        manifest: Vec<ManifestEntry>,
    },
    ProbeVideoResult {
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

    /// Streamed zstd-compressed rendered artifact return (Host -> Client), supporting arbitrary 4K/8K EXR sizes!
    ArtifactStart {
        job_id: String,
        task_id: String,
        attempt_id: u64,
        filename: String,
        raw_size: u64,
        blake3: String,
    },
    ArtifactChunk {
        job_id: String,
        task_id: String,
        attempt_id: u64,
        filename: String,
        zstd_chunk: Vec<u8>,
        is_last: bool,
    },

    TaskCompleted {
        job_id: String,
        task_id: String,
        attempt_id: u64,
        elapsed_ms: u64,
        device_used: String,
        artifact_filenames: Vec<String>,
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
