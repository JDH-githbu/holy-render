use std::net::Ipv4Addr;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use directories::BaseDirs;
use rand::rngs::OsRng;
use rand::RngCore;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

pub const PROTOCOL_VERSION: u32 = 1;
pub const DEFAULT_TCP_PORT: u16 = 47920;
pub const DEFAULT_DISCOVERY_PORT: u16 = 47919;
pub const DEFAULT_DASHBOARD_PORT: u16 = 47921;
pub const DEFAULT_MULTICAST_ADDR: &str = "239.255.42.99";
pub const DEFAULT_CAS_LIMIT_GB: u64 = 20;
pub const CLUSTER_CONFIG_FILENAME: &str = "holy-render.cluster.json";

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClusterConfig {
    pub protocol_version: u32,
    pub cluster_id: String,
    /// 64-char hex string (256-bit pre-shared LAN cluster secret)
    pub auth_token: String,
    pub host_name: String,
    #[serde(default)]
    pub host_hints: Vec<String>,
    #[serde(default = "default_tcp_port")]
    pub tcp_port: u16,
    #[serde(default = "default_discovery_port")]
    pub discovery_port: u16,
    #[serde(default = "default_multicast_addr")]
    pub discovery_multicast: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HostConfig {
    pub cluster: ClusterConfig,
    #[serde(default = "default_dashboard_port")]
    pub dashboard_port: u16,
    #[serde(default = "default_cas_limit_gb")]
    pub cas_limit_gb: u64,
    #[serde(default = "default_true")]
    pub auto_provision_engines: bool,
    /// Allow paired cluster clients to execute `TaskPayload::CustomCommand`.
    /// Set to `false` on strict Blender/FFmpeg-only hosts.
    #[serde(default = "default_true")]
    pub allow_custom_commands: bool,
    /// Bind Dashboard HTTP server to 0.0.0.0 instead of 127.0.0.1 (localhost-only by default for safety).
    #[serde(default)]
    pub dashboard_bind_lan: bool,
    /// Maximum concurrent render tasks allowed on this Host PC (default 1 to prevent GPU VRAM OOM when multiple clients connect).
    #[serde(default = "default_max_concurrent_tasks")]
    pub max_concurrent_tasks: usize,
}

fn default_max_concurrent_tasks() -> usize {
    1
}

fn default_tcp_port() -> u16 {
    DEFAULT_TCP_PORT
}
fn default_discovery_port() -> u16 {
    DEFAULT_DISCOVERY_PORT
}
fn default_dashboard_port() -> u16 {
    DEFAULT_DASHBOARD_PORT
}
fn default_multicast_addr() -> String {
    DEFAULT_MULTICAST_ADDR.to_string()
}
fn default_cas_limit_gb() -> u64 {
    DEFAULT_CAS_LIMIT_GB
}
fn default_true() -> bool {
    true
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LanInterface {
    pub name: String,
    pub ip: Ipv4Addr,
    pub netmask: Ipv4Addr,
    pub broadcast: Ipv4Addr,
    pub is_virtual: bool,
    #[serde(default)]
    pub is_vpn: bool,
    pub priority: u8,
}

pub fn app_data_dir() -> PathBuf {
    if let Ok(custom) = std::env::var("HOLY_RENDER_DATA_DIR") {
        if !custom.trim().is_empty() {
            return PathBuf::from(custom);
        }
    }
    if let Some(base) = BaseDirs::new() {
        return base.data_local_dir().join("holy-render");
    }
    PathBuf::from(".holy-render")
}

pub fn cas_dir() -> PathBuf {
    app_data_dir().join("cache").join("blobs")
}

pub fn engines_dir() -> PathBuf {
    app_data_dir().join("engines")
}

pub fn work_dir() -> PathBuf {
    app_data_dir().join("work")
}

pub fn host_config_path() -> PathBuf {
    app_data_dir().join("host.json")
}

pub fn client_cluster_cache_path() -> PathBuf {
    app_data_dir().join(CLUSTER_CONFIG_FILENAME)
}

pub fn generate_auth_token_hex() -> String {
    let mut raw = [0u8; 32];
    OsRng.fill_bytes(&mut raw);
    hex::encode(raw)
}

pub fn decode_auth_key(token_hex: &str) -> Result<[u8; 32]> {
    let bytes =
        hex::decode(token_hex.trim()).context("Invalid hex auth_token in cluster config")?;
    if bytes.len() != 32 {
        anyhow::bail!(
            "auth_token must be 32 bytes (64 hex chars), got {} bytes",
            bytes.len()
        );
    }
    let mut key = [0u8; 32];
    key.copy_from_slice(&bytes);
    Ok(key)
}

pub fn machine_hostname() -> String {
    sysinfo::System::host_name()
        .filter(|s| !s.trim().is_empty())
        .or_else(|| std::env::var("COMPUTERNAME").ok())
        .or_else(|| std::env::var("HOSTNAME").ok())
        .unwrap_or_else(|| "holy-node".to_string())
}

/// Canonicalize a path while stripping Windows' `\\?\` extended-length prefix
/// so paths written into MCP JSON/TOML configs, FFmpeg concat files, and JSON output stay portable.
pub fn clean_canonical_path(path: &Path) -> PathBuf {
    let p = std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
    strip_verbatim_prefix(&p)
}

pub fn strip_verbatim_prefix(path: &Path) -> PathBuf {
    let s = path.to_string_lossy();
    if let Some(rest) = s.strip_prefix(r"\\?\UNC\") {
        PathBuf::from(format!(r"\\{rest}"))
    } else if let Some(rest) = s.strip_prefix(r"\\?\") {
        PathBuf::from(rest)
    } else {
        path.to_path_buf()
    }
}

/// Classify a network interface into `(is_local_hypervisor_virtual, is_mesh_vpn, priority)`.
/// Local hypervisors (WSL/Hyper-V/Docker/VMware/VirtualBox) are excluded from `host_hints`,
/// while Mesh/LAN VPN overlays (Radmin VPN 26.x, Tailscale 100.64.x, ZeroTier, BridgeVPN, Hamachi, WireGuard)
/// are INCLUDED right after physical LAN interfaces so rendering works seamlessly over VPNs!
pub fn classify_ipv4_interface(name: &str, ip: Ipv4Addr) -> (bool, bool, u8) {
    let oct = ip.octets();
    let name_lower = name.to_lowercase();

    let is_cgnat_tailscale = oct[0] == 100 && (64..=127).contains(&oct[1]);
    let is_radmin_range = oct[0] == 26;
    let is_hamachi_range = oct[0] == 25;

    let is_vpn = name_lower.contains("radmin")
        || name_lower.contains("tailscale")
        || name_lower.contains("zerotier")
        || name_lower.contains("bridgevpn")
        || name_lower.contains("bridge vpn")
        || name_lower.contains("hamachi")
        || name_lower.contains("wireguard")
        || name_lower.contains("wg0")
        || name_lower.contains("wintun")
        || is_cgnat_tailscale
        || is_radmin_range
        || is_hamachi_range;

    let is_virtual = !is_vpn
        && (name_lower.contains("vethernet")
            || name_lower.contains("wsl")
            || name_lower.contains("hyper-v")
            || name_lower.contains("docker")
            || name_lower.contains("vmware")
            || name_lower.contains("virtualbox")
            || name_lower.contains("vbox")
            || name_lower.contains("bluetooth")
            || name_lower.contains("loopback")
            || name_lower.contains("br-")
            || name_lower.starts_with("veth"));

    let is_rfc1918 = oct[0] == 192 && oct[1] == 168
        || oct[0] == 10
        || (oct[0] == 172 && (16..=31).contains(&oct[1]));

    let priority = match (is_virtual, is_vpn, is_rfc1918) {
        (false, false, true) => 100, // Physical LAN Ethernet / Wi-Fi
        (false, true, _) => 85,      // Mesh VPN (Radmin VPN / BridgeVPN / Tailscale / ZeroTier)
        (false, false, false) => 75, // Other physical non-RFC1918
        (true, _, true) => 30,       // Hyper-V / WSL / Docker local switch
        (true, _, false) => 10,
    };
    (is_virtual, is_vpn, priority)
}

/// Enumerate active non-loopback IPv4 interfaces, filtering APIPA (169.254.x.x)
/// and ranking physical LAN & mesh-VPN interfaces ahead of local hypervisor adapters (WSL/Hyper-V/Docker).
pub fn enumerate_lan_interfaces() -> Vec<LanInterface> {
    let Ok(addrs) = if_addrs::get_if_addrs() else {
        return Vec::new();
    };

    let mut out = Vec::new();
    for iface in addrs {
        if iface.is_loopback() {
            continue;
        }
        let if_addrs::IfAddr::V4(v4) = iface.addr else {
            continue;
        };
        let ip = v4.ip;
        let oct = ip.octets();
        // Skip APIPA / link-local 169.254.x.x and unspecified 0.0.0.0
        if ip.is_unspecified() || ip.is_loopback() || (oct[0] == 169 && oct[1] == 254) {
            continue;
        }

        let netmask = v4.netmask;
        let ip_u32 = u32::from(ip);
        let mask_u32 = u32::from(netmask);
        let broadcast = Ipv4Addr::from((ip_u32 & mask_u32) | !mask_u32);

        let (is_virtual, is_vpn, priority) = classify_ipv4_interface(&iface.name, ip);

        out.push(LanInterface {
            name: iface.name,
            ip,
            netmask,
            broadcast,
            is_virtual,
            is_vpn,
            priority,
        });
    }

    out.sort_by(|a, b| {
        b.priority
            .cmp(&a.priority)
            .then_with(|| a.ip.octets().cmp(&b.ip.octets()))
    });
    out
}

/// Return physical LAN IPv4 addresses (falling back to virtual NICs only when zero physical NICs exist).
pub fn preferred_lan_interfaces() -> Vec<LanInterface> {
    let all = enumerate_lan_interfaces();
    let physical: Vec<LanInterface> = all.iter().filter(|i| !i.is_virtual).cloned().collect();
    if !physical.is_empty() {
        physical
    } else {
        all
    }
}

pub fn build_host_hints(tcp_port: u16) -> Vec<String> {
    let mut hints = Vec::new();
    for iface in preferred_lan_interfaces() {
        let addr = format!("{}:{}", iface.ip, tcp_port);
        if !hints.contains(&addr) {
            hints.push(addr);
        }
    }
    let hn = machine_hostname();
    if !hn.is_empty() {
        let host_entry = format!("{}:{}", hn, tcp_port);
        if !hints.contains(&host_entry) {
            hints.push(host_entry);
        }
    }
    hints
}

impl ClusterConfig {
    pub fn new_random(tcp_port: u16, discovery_port: u16) -> Self {
        Self {
            protocol_version: PROTOCOL_VERSION,
            cluster_id: Uuid::new_v4().to_string(),
            auth_token: generate_auth_token_hex(),
            host_name: machine_hostname(),
            host_hints: build_host_hints(tcp_port),
            tcp_port,
            discovery_port,
            discovery_multicast: DEFAULT_MULTICAST_ADDR.to_string(),
        }
    }

    pub fn auth_key(&self) -> Result<[u8; 32]> {
        decode_auth_key(&self.auth_token)
    }

    pub fn save_to(&self, path: &Path) -> Result<()> {
        let body = serde_json::to_string_pretty(self)?;
        atomic_write_string(path, &body)
            .with_context(|| format!("Failed to write cluster config {}", path.display()))
    }

    pub fn load_from(path: &Path) -> Result<Self> {
        let text = std::fs::read_to_string(path)
            .with_context(|| format!("Failed to read cluster config {}", path.display()))?;
        let cfg: Self = serde_json::from_str(&text)
            .with_context(|| format!("Invalid JSON in cluster config {}", path.display()))?;
        // Validate token right away
        let _ = cfg.auth_key()?;
        Ok(cfg)
    }

    /// Locate cluster config in standard priority order:
    /// 1. explicit CLI path or HOLY_RENDER_CONFIG env
    /// 2. ./holy-render.cluster.json
    /// 3. <exe_dir>/holy-render.cluster.json
    /// 4. %LOCALAPPDATA%/holy-render/holy-render.cluster.json
    /// 5. %LOCALAPPDATA%/holy-render/host.json (extracting `.cluster`)
    pub fn discover_and_load(explicit: Option<&Path>) -> Result<(Self, PathBuf)> {
        if let Some(p) = explicit {
            return Ok((Self::load_from(p)?, p.to_path_buf()));
        }
        if let Ok(env_path) = std::env::var("HOLY_RENDER_CONFIG") {
            if !env_path.trim().is_empty() {
                let p = PathBuf::from(env_path);
                return Ok((Self::load_from(&p)?, p));
            }
        }

        let mut candidates = Vec::new();
        if let Ok(cwd) = std::env::current_dir() {
            candidates.push(cwd.join(CLUSTER_CONFIG_FILENAME));
        }
        if let Ok(exe) = std::env::current_exe() {
            if let Some(dir) = exe.parent() {
                candidates.push(dir.join(CLUSTER_CONFIG_FILENAME));
            }
        }
        candidates.push(client_cluster_cache_path());

        for path in candidates {
            if path.is_file() {
                return Ok((Self::load_from(&path)?, path));
            }
        }

        let host_path = host_config_path();
        if host_path.is_file() {
            let hc = HostConfig::load_from(&host_path)?;
            return Ok((hc.cluster, host_path));
        }

        anyhow::bail!(
            "No holy-render.cluster.json found next to holy-render.exe, in current directory, or in {}. \
             Run `holy-render.exe host` on your powerful PC and extract the generated holy-render-agent-kit.zip.",
            app_data_dir().display()
        )
    }

    /// Discover all `*.cluster.json` files inside a specific list of directories.
    /// When duplicate copies of the same `cluster_id` exist across directories (e.g., an older
    /// stale kit in `cwd` and a freshly exported kit next to `holy-render.exe`), prefers the
    /// file with the newest modification timestamp (`mtime`) and merges unique `host_hints`
    /// (newest hints first) so stale copies never shadow updated clusters.
    pub fn discover_in_dirs(search_dirs: &[PathBuf]) -> Vec<(Self, PathBuf)> {
        use std::collections::{HashMap, HashSet};
        use std::time::SystemTime;

        fn merge_unique_hints(primary: &mut Vec<String>, extra: &[String]) {
            for h in extra {
                if !primary.iter().any(|p| p == h) {
                    primary.push(h.clone());
                }
            }
            primary.truncate(16);
        }

        let mut visited_dirs: HashSet<PathBuf> = HashSet::new();
        let mut ordered_ids: Vec<String> = Vec::new();
        let mut best_by_id: HashMap<String, (ClusterConfig, PathBuf, SystemTime)> = HashMap::new();

        for dir in search_dirs {
            if !dir.is_dir() {
                continue;
            }
            let canon_dir = clean_canonical_path(dir);
            if !visited_dirs.insert(canon_dir) {
                continue;
            }
            let Ok(rd) = std::fs::read_dir(dir) else {
                continue;
            };
            let mut cluster_files: Vec<PathBuf> = rd
                .flatten()
                .map(|e| e.path())
                .filter(|p| {
                    p.is_file()
                        && p.file_name()
                            .and_then(|n| n.to_str())
                            .map(|n| n.ends_with(".cluster.json"))
                            .unwrap_or(false)
                })
                .collect();
            cluster_files.sort();
            for p in cluster_files {
                let Ok(mut cfg) = Self::load_from(&p) else {
                    continue;
                };
                let mtime = std::fs::metadata(&p)
                    .and_then(|m| m.modified())
                    .unwrap_or(SystemTime::UNIX_EPOCH);
                let cid = cfg.cluster_id.clone();

                match best_by_id.get_mut(&cid) {
                    None => {
                        ordered_ids.push(cid.clone());
                        best_by_id.insert(cid, (cfg, p, mtime));
                    }
                    Some((existing_cfg, existing_path, existing_mtime)) => {
                        if mtime > *existing_mtime {
                            // Newer kit wins; retain older hints as lower-priority fallbacks
                            merge_unique_hints(&mut cfg.host_hints, &existing_cfg.host_hints);
                            *existing_cfg = cfg;
                            *existing_path = p;
                            *existing_mtime = mtime;
                        } else {
                            // Existing copy is newer or same mtime; merge any extra hints
                            merge_unique_hints(&mut existing_cfg.host_hints, &cfg.host_hints);
                        }
                    }
                }
            }
        }

        ordered_ids
            .into_iter()
            .filter_map(|id| best_by_id.remove(&id).map(|(c, p, _)| (c, p)))
            .collect()
    }

    /// Load ONE or MORE cluster configs so a single client can unite multiple independent Host clusters
    /// simultaneously (e.g. `--config pc1.cluster.json --config friend2.cluster.json`, or dropping multiple
    /// `*.cluster.json` files next to `holy-render.exe` or inside `./clusters/`).
    pub fn discover_all(explicit: &[PathBuf]) -> Result<Vec<(Self, PathBuf)>> {
        let mut results: Vec<(Self, PathBuf)> = Vec::new();

        fn push_or_merge(
            results: &mut Vec<(ClusterConfig, PathBuf)>,
            cfg: ClusterConfig,
            path: PathBuf,
        ) {
            if let Some((existing, _)) = results
                .iter_mut()
                .find(|(c, _)| c.cluster_id == cfg.cluster_id)
            {
                for h in &cfg.host_hints {
                    if !existing.host_hints.iter().any(|e| e == h) {
                        existing.host_hints.push(h.clone());
                    }
                }
                existing.host_hints.truncate(16);
            } else {
                results.push((cfg, path));
            }
        }

        if !explicit.is_empty() {
            for p in explicit {
                let cfg = Self::load_from(p)?;
                push_or_merge(&mut results, cfg, p.clone());
            }
            return Ok(results);
        }

        if let Ok(env_val) = std::env::var("HOLY_RENDER_CONFIG") {
            let trimmed = env_val.trim();
            if !trimmed.is_empty() {
                for seg in std::env::split_paths(trimmed) {
                    if !seg.as_os_str().is_empty() {
                        let cfg = Self::load_from(&seg)?;
                        push_or_merge(&mut results, cfg, seg);
                    }
                }
                if !results.is_empty() {
                    return Ok(results);
                }
            }
        }

        // Scan standard directories for ALL `*.cluster.json` files (supports 1 or N clusters effortlessly!)
        let mut search_dirs = Vec::new();
        if let Ok(cwd) = std::env::current_dir() {
            search_dirs.push(cwd.clone());
            search_dirs.push(cwd.join("clusters"));
        }
        if let Ok(exe) = std::env::current_exe() {
            if let Some(dir) = exe.parent() {
                search_dirs.push(dir.to_path_buf());
                search_dirs.push(dir.join("clusters"));
            }
        }
        search_dirs.push(app_data_dir());
        search_dirs.push(app_data_dir().join("clusters"));

        results = Self::discover_in_dirs(&search_dirs);

        if results.is_empty() {
            let host_path = host_config_path();
            if host_path.is_file() {
                let hc = HostConfig::load_from(&host_path)?;
                push_or_merge(&mut results, hc.cluster, host_path);
            }
        }

        if results.is_empty() {
            anyhow::bail!(
                "No *.cluster.json found next to holy-render.exe, in current directory, or in {}. \
                 Run `holy-render.exe host` on your powerful PC and extract the generated holy-render-agent-kit.zip.",
                app_data_dir().display()
            );
        }
        Ok(results)
    }

    /// Refresh host hints when a host responds from a new DHCP IP, persisting back if writable.
    pub fn record_discovered_hint(&mut self, addr: &str, source_path: &Path) {
        if !self.host_hints.iter().any(|h| h == addr) {
            self.host_hints.insert(0, addr.to_string());
            self.host_hints.truncate(12);
            // Best-effort persist (ignore if source was host.json or read-only)
            if source_path
                .file_name()
                .and_then(|n| n.to_str())
                .map(|n| n.ends_with(".cluster.json"))
                .unwrap_or(false)
            {
                let _ = self.save_to(source_path);
            }
        }
    }
}

impl HostConfig {
    pub fn load_or_init(
        explicit_path: Option<&Path>,
        tcp_port: Option<u16>,
        discovery_port: Option<u16>,
        dashboard_port: Option<u16>,
        join_cluster: Option<&Path>,
    ) -> Result<(Self, PathBuf)> {
        let (cfg, path) = Self::prepare(
            explicit_path,
            tcp_port,
            discovery_port,
            dashboard_port,
            join_cluster,
        )?;
        cfg.save_to(&path)?;
        Ok((cfg, path))
    }

    /// Build a candidate without modifying the running daemon's configuration.
    pub fn prepare(
        explicit_path: Option<&Path>,
        tcp_port: Option<u16>,
        discovery_port: Option<u16>,
        dashboard_port: Option<u16>,
        join_cluster: Option<&Path>,
    ) -> Result<(Self, PathBuf)> {
        let path = explicit_path
            .map(PathBuf::from)
            .unwrap_or_else(host_config_path);

        let mut cfg = if let Some(join_path) = join_cluster {
            let mut cluster = ClusterConfig::load_from(join_path)?;
            cluster.host_name = machine_hostname();
            if let Some(p) = tcp_port {
                cluster.tcp_port = p;
            }
            if let Some(p) = discovery_port {
                cluster.discovery_port = p;
            }
            cluster.host_hints = build_host_hints(cluster.tcp_port);
            if path.is_file() {
                let mut previous = Self::load_from(&path)?;
                cluster.protocol_version = PROTOCOL_VERSION;
                previous.cluster = cluster;
                if let Some(port) = dashboard_port {
                    previous.dashboard_port = port;
                }
                return Ok((previous, path));
            }
            HostConfig {
                cluster,
                dashboard_port: dashboard_port.unwrap_or(DEFAULT_DASHBOARD_PORT),
                cas_limit_gb: DEFAULT_CAS_LIMIT_GB,
                auto_provision_engines: true,
                allow_custom_commands: true,
                dashboard_bind_lan: false,
                max_concurrent_tasks: default_max_concurrent_tasks(),
            }
        } else if path.is_file() {
            let mut loaded = Self::load_from(&path)?;
            if let Some(p) = tcp_port {
                loaded.cluster.tcp_port = p;
            }
            if let Some(p) = discovery_port {
                loaded.cluster.discovery_port = p;
            }
            if let Some(p) = dashboard_port {
                loaded.dashboard_port = p;
            }
            loaded.cluster.host_name = machine_hostname();
            loaded.cluster.host_hints = build_host_hints(loaded.cluster.tcp_port);
            loaded
        } else {
            let tp = tcp_port.unwrap_or(DEFAULT_TCP_PORT);
            let dp = discovery_port.unwrap_or(DEFAULT_DISCOVERY_PORT);
            HostConfig {
                cluster: ClusterConfig::new_random(tp, dp),
                dashboard_port: dashboard_port.unwrap_or(DEFAULT_DASHBOARD_PORT),
                cas_limit_gb: DEFAULT_CAS_LIMIT_GB,
                auto_provision_engines: true,
                allow_custom_commands: true,
                dashboard_bind_lan: false,
                max_concurrent_tasks: default_max_concurrent_tasks(),
            }
        };

        cfg.cluster.protocol_version = PROTOCOL_VERSION;
        Ok((cfg, path))
    }

    pub fn load_from(path: &Path) -> Result<Self> {
        let text = std::fs::read_to_string(path)
            .with_context(|| format!("Failed to read host config {}", path.display()))?;
        let cfg: Self = serde_json::from_str(&text)
            .with_context(|| format!("Invalid JSON in host config {}", path.display()))?;
        let _ = cfg.cluster.auth_key()?;
        Ok(cfg)
    }

    pub fn save_to(&self, path: &Path) -> Result<()> {
        let body = serde_json::to_string_pretty(self)?;
        atomic_write_string(path, &body)
    }
}

/// Write file atomically via temp sibling + rename so concurrent CLI & MCP reads never see half-written JSON.
pub fn atomic_write_string(path: &Path, content: &str) -> Result<()> {
    atomic_write(path, content.as_bytes())
}

/// Keep the old file intact until a complete sibling is ready for replacement.
/// NamedTempFile also gives new secret-bearing files owner-only permissions on Unix.
pub(crate) fn atomic_write(path: &Path, content: &[u8]) -> Result<()> {
    use std::io::Write;
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    std::fs::create_dir_all(parent)?;
    let mut tmp = tempfile::NamedTempFile::new_in(parent)?;
    tmp.write_all(content)?;
    tmp.as_file().sync_all()?;
    tmp.persist(path)
        .with_context(|| format!("Cannot replace {}", path.display()))?;
    Ok(())
}
