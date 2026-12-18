use std::collections::{HashMap, HashSet};
use std::net::{IpAddr, Ipv4Addr, SocketAddr, SocketAddrV4};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};
use futures_util::stream::FuturesUnordered;
use futures_util::StreamExt;
use rand::RngCore;
use serde::{Deserialize, Serialize};
use socket2::{Domain, Protocol, Socket, Type};
use tokio::net::{TcpStream, UdpSocket};
use tokio::sync::watch;
use tracing::{debug, warn};

use crate::config::{
    enumerate_lan_interfaces, machine_hostname, preferred_lan_interfaces, ClusterConfig,
    PROTOCOL_VERSION,
};
use crate::crypto::{
    compute_client_proof, compute_discovery_tag, compute_host_proof, constant_time_eq,
    derive_session_keys, random_nonce32, read_plain_frame, write_plain_frame, EncryptedReader,
    EncryptedWriter,
};
use crate::hardware::NodeHardware;
use crate::protocol::{
    bincode_deserialize_bounded, bincode_serialize, DiscoveryPayload, EngineInstall, HandshakeMsg,
    MAX_HANDSHAKE_BYTES, MAX_UDP_PAYLOAD_BYTES,
};

const DISCOVERY_MAGIC: [u8; 4] = *b"HRD1";
const UDP_HEADER_LEN: usize = 4 + 32; // magic (4) + BLAKE3-HMAC (32)

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DiscoveredHost {
    pub host_id: String,
    pub hostname: String,
    pub address: String,
    pub dashboard_port: u16,
    pub latency_ms: u64,
    pub hardware: NodeHardware,
    pub engines: Vec<EngineInstall>,
    pub discovered_via: String,
}

pub struct AuthenticatedHostConn {
    pub host: DiscoveredHost,
    pub reader: EncryptedReader<tokio::net::tcp::OwnedReadHalf>,
    pub writer: EncryptedWriter<tokio::net::tcp::OwnedWriteHalf>,
}

/// Fixed wire framing: [4B magic "HRD1"][32B BLAKE3-HMAC][bincode payload].
/// Allows verifying the HMAC BEFORE running any deserialization (immune to pre-auth OOM/DoS!).
pub fn encode_signed_udp(auth_key: &[u8; 32], payload: &DiscoveryPayload) -> Result<Vec<u8>> {
    let payload_bytes = bincode_serialize(payload)?;
    if (payload_bytes.len() as u64) > MAX_UDP_PAYLOAD_BYTES {
        bail!("Discovery payload exceeds UDP limit");
    }
    let hmac = compute_discovery_tag(auth_key, &payload_bytes);
    let mut out = Vec::with_capacity(UDP_HEADER_LEN + payload_bytes.len());
    out.extend_from_slice(&DISCOVERY_MAGIC);
    out.extend_from_slice(&hmac);
    out.extend_from_slice(&payload_bytes);
    Ok(out)
}

/// Strictly verify magic and constant-time BLAKE3-HMAC BEFORE invoking bincode deserialization.
pub fn decode_signed_udp(auth_key: &[u8; 32], raw: &[u8]) -> Result<DiscoveryPayload> {
    if raw.len() < UDP_HEADER_LEN
        || (raw.len() as u64) > UDP_HEADER_LEN as u64 + MAX_UDP_PAYLOAD_BYTES
    {
        bail!("Invalid discovery UDP datagram length: {}", raw.len());
    }
    if raw[..4] != DISCOVERY_MAGIC {
        bail!("Invalid discovery magic");
    }
    let mut received_hmac = [0u8; 32];
    received_hmac.copy_from_slice(&raw[4..36]);
    let payload_slice = &raw[36..];

    let expected = compute_discovery_tag(auth_key, payload_slice);
    if !constant_time_eq(&received_hmac, &expected) {
        bail!("Invalid discovery HMAC signature");
    }
    bincode_deserialize_bounded(payload_slice, MAX_UDP_PAYLOAD_BYTES)
}

/// Perform full mutual BLAKE3-HMAC handshake and upgrade a TCP connection to ChaCha20-Poly1305 AEAD.
pub async fn connect_and_authenticate(
    addr: &str,
    cluster: &ClusterConfig,
    client_id: &str,
    client_hw: &NodeHardware,
    discovered_via: &str,
    timeout: Duration,
) -> Result<AuthenticatedHostConn> {
    let auth_key = cluster.auth_key()?;
    let t0 = Instant::now();

    let stream = tokio::time::timeout(timeout, TcpStream::connect(addr))
        .await
        .with_context(|| format!("TCP connect timeout to {addr}"))?
        .with_context(|| format!("TCP connect failed to {addr}"))?;
    let _ = stream.set_nodelay(true);

    let (mut rd, mut wr) = stream.into_split();
    let client_nonce = random_nonce32();

    let hello = HandshakeMsg::ClientHello {
        protocol_version: PROTOCOL_VERSION,
        cluster_id: cluster.cluster_id.clone(),
        client_nonce,
        client_id: client_id.to_string(),
        client_hardware: client_hw.clone(),
    };
    write_plain_frame(&mut wr, &bincode_serialize(&hello)?).await?;

    let challenge_bytes = tokio::time::timeout(timeout, read_plain_frame(&mut rd))
        .await
        .context("Timeout waiting for HostChallenge")??;
    let challenge: HandshakeMsg =
        bincode_deserialize_bounded(&challenge_bytes, MAX_HANDSHAKE_BYTES)?;

    let (host_nonce, host_proof, host_id, host_hw, dashboard_port, engines) = match challenge {
        HandshakeMsg::HostChallenge {
            host_nonce,
            host_proof,
            host_id,
            host_hardware,
            dashboard_port,
            engines,
        } => (
            host_nonce,
            host_proof,
            host_id,
            host_hardware,
            dashboard_port,
            engines,
        ),
        HandshakeMsg::AuthRejected { reason } => {
            bail!("Host rejected handshake: {reason}");
        }
        other => bail!("Unexpected handshake response: {other:?}"),
    };

    let expected_host_proof =
        compute_host_proof(&auth_key, &cluster.cluster_id, &client_nonce, &host_nonce);
    if !constant_time_eq(&host_proof, &expected_host_proof) {
        bail!("Host authentication proof mismatch (wrong cluster token or spoofed host)");
    }

    let client_proof =
        compute_client_proof(&auth_key, &cluster.cluster_id, &host_nonce, &client_nonce);
    write_plain_frame(
        &mut wr,
        &bincode_serialize(&HandshakeMsg::ClientAuth { client_proof })?,
    )
    .await?;

    let ack_bytes = tokio::time::timeout(timeout, read_plain_frame(&mut rd))
        .await
        .context("Timeout waiting for AuthAccepted")??;
    match bincode_deserialize_bounded::<HandshakeMsg>(&ack_bytes, MAX_HANDSHAKE_BYTES)? {
        HandshakeMsg::AuthAccepted => {}
        HandshakeMsg::AuthRejected { reason } => bail!("Host rejected client auth: {reason}"),
        other => bail!("Unexpected final handshake message: {other:?}"),
    }

    let (c2h_key, h2c_key) = derive_session_keys(&auth_key, &client_nonce, &host_nonce);
    let latency_ms = t0.elapsed().as_millis() as u64;

    let host = DiscoveredHost {
        host_id,
        hostname: host_hw.hostname.clone(),
        address: addr.to_string(),
        dashboard_port,
        latency_ms,
        hardware: host_hw,
        engines,
        discovered_via: discovered_via.to_string(),
    };

    Ok(AuthenticatedHostConn {
        host,
        reader: EncryptedReader::new(rd, &h2c_key),
        writer: EncryptedWriter::new(wr, &c2h_key),
    })
}

pub struct HostAnnounceProvider {
    pub host_id: String,
    pub tcp_port: u16,
    pub dashboard_port: u16,
    pub cluster: ClusterConfig,
    pub hardware: Arc<tokio::sync::RwLock<NodeHardware>>,
    pub engines: Arc<tokio::sync::RwLock<Vec<EngineInstall>>>,
}

/// Bind UDP discovery socket with SO_REUSEADDR + multicast membership on active IPv4 NICs.
pub fn bind_discovery_listener(port: u16, multicast_addr: &str) -> Result<UdpSocket> {
    let sock = Socket::new(Domain::IPV4, Type::DGRAM, Some(Protocol::UDP))?;
    sock.set_reuse_address(true)?;
    sock.set_broadcast(true)?;
    sock.set_nonblocking(true)?;
    let bind_addr = SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, port);
    sock.bind(&bind_addr.into())
        .with_context(|| format!("Failed to bind UDP discovery port {port}"))?;

    if let Ok(mcast) = multicast_addr.parse::<Ipv4Addr>() {
        if mcast.is_multicast() {
            let ifaces = preferred_lan_interfaces();
            if ifaces.is_empty() {
                let _ = sock.join_multicast_v4(&mcast, &Ipv4Addr::UNSPECIFIED);
            } else {
                for iface in ifaces {
                    let _ = sock.join_multicast_v4(&mcast, &iface.ip);
                }
            }
            let _ = sock.join_multicast_v4(&mcast, &Ipv4Addr::LOCALHOST);
        }
    }

    let std_sock: std::net::UdpSocket = sock.into();
    Ok(UdpSocket::from_std(std_sock)?)
}

/// Background task on the Host PC answering signed LAN discovery probes.
pub async fn run_discovery_responder(
    provider: Arc<HostAnnounceProvider>,
    mut shutdown: watch::Receiver<bool>,
) -> Result<()> {
    let auth_key = provider.cluster.auth_key()?;
    let socket = bind_discovery_listener(
        provider.cluster.discovery_port,
        &provider.cluster.discovery_multicast,
    )?;

    let mut buf = vec![0u8; 8192];
    loop {
        tokio::select! {
            result = shutdown.changed() => {
                if result.is_err() || *shutdown.borrow() {
                    break;
                }
            }
            recv = socket.recv_from(&mut buf) => {
                let (len, peer) = match recv {
                    Ok(v) => v,
                    Err(e) => {
                        warn!("Discovery UDP recv error: {e}");
                        continue;
                    }
                };
                let Ok(DiscoveryPayload::Probe {
                    protocol_version,
                    cluster_id,
                    nonce,
                    ..
                }) = decode_signed_udp(&auth_key, &buf[..len]) else {
                    continue;
                };

                if protocol_version != PROTOCOL_VERSION || cluster_id != provider.cluster.cluster_id {
                    continue;
                }

                let hw = provider.hardware.read().await.clone();
                let engs = provider.engines.read().await.clone();
                let lan_ips: Vec<String> = preferred_lan_interfaces()
                    .into_iter()
                    .map(|i| i.ip.to_string())
                    .collect();

                let announce = DiscoveryPayload::Announce {
                    protocol_version: PROTOCOL_VERSION,
                    cluster_id,
                    nonce,
                    host_id: provider.host_id.clone(),
                    hostname: hw.hostname.clone(),
                    tcp_port: provider.tcp_port,
                    dashboard_port: provider.dashboard_port,
                    lan_ips,
                    compute_score: hw.compute_score,
                    gpu_summary: hw.gpu_summary(),
                    engines: engs,
                };

                match encode_signed_udp(&auth_key, &announce) {
                    Ok(resp_bytes) => {
                        if let Err(e) = socket.send_to(&resp_bytes, peer).await {
                            debug!("Failed to send discovery announce to {peer}: {e}");
                        }
                    }
                    Err(e) => warn!("Failed to encode discovery announce: {e}"),
                }
            }
        }
    }
    Ok(())
}

fn looks_like_vpn_hint(addr: &str) -> bool {
    let host_part = addr.split(':').next().unwrap_or("");
    if let Ok(ip) = host_part.parse::<Ipv4Addr>() {
        let o = ip.octets();
        return o[0] == 26 || o[0] == 25 || (o[0] == 100 && (64..=127).contains(&o[1]));
    }
    false
}

/// Discover and authenticate against ALL hosts across ONE or MORE independent ClusterConfigs in parallel.
/// Returns `(cluster_id, AuthenticatedHostConn)` deduplicated by `host_id` (keeping lowest latency).
pub async fn discover_and_connect_clusters(
    clusters: &[ClusterConfig],
    client_id: &str,
    client_hw: &NodeHardware,
    timeout: Duration,
    explicit_hosts: &[String],
) -> Result<Vec<(String, AuthenticatedHostConn)>> {
    if clusters.is_empty() {
        return Ok(Vec::new());
    }

    let connect_timeout = timeout.min(Duration::from_millis(3000));
    let mut dialing: FuturesUnordered<
        tokio::task::JoinHandle<Option<(String, AuthenticatedHostConn)>>,
    > = FuturesUnordered::new();
    let mut seen_cluster_addrs: HashSet<(String, String)> = HashSet::new();
    let mut has_vpn_or_multi = clusters.len() > 1;

    let (udp_tx, mut udp_rx) =
        tokio::sync::mpsc::unbounded_channel::<(ClusterConfig, String, String)>();
    let mut udp_tasks = Vec::new();

    for cluster in clusters {
        let auth_key = cluster.auth_key()?;
        let mut initial_candidates: Vec<(String, String)> = Vec::new();

        for h in explicit_hosts {
            let addr = normalize_host_addr(h, cluster.tcp_port);
            if seen_cluster_addrs.insert((cluster.cluster_id.clone(), addr.clone())) {
                if looks_like_vpn_hint(&addr) {
                    has_vpn_or_multi = true;
                }
                initial_candidates.push((addr, "explicit".to_string()));
            }
        }
        for h in &cluster.host_hints {
            let addr = normalize_host_addr(h, cluster.tcp_port);
            if seen_cluster_addrs.insert((cluster.cluster_id.clone(), addr.clone())) {
                if looks_like_vpn_hint(&addr) {
                    has_vpn_or_multi = true;
                }
                initial_candidates.push((addr, "direct-hint".to_string()));
            }
        }
        if initial_candidates.len() > 2 {
            has_vpn_or_multi = true;
        }

        // Launch Layer 2/3 UDP multi-NIC discovery in background for this cluster
        let cluster_udp = cluster.clone();
        let udp_window = if initial_candidates.is_empty() {
            timeout.min(Duration::from_millis(900))
        } else {
            timeout.min(Duration::from_millis(450))
        };
        let tx_c = udp_tx.clone();
        udp_tasks.push(tokio::spawn(async move {
            let (inner_tx, mut inner_rx) = tokio::sync::mpsc::unbounded_channel();
            let c_for_fwd = cluster_udp.clone();
            let fwd = tokio::spawn(async move {
                while let Some((addr, via)) = inner_rx.recv().await {
                    let _ = tx_c.send((c_for_fwd.clone(), addr, via));
                }
            });
            udp_discover_stream(&cluster_udp, &auth_key, udp_window, inner_tx).await;
            let _ = fwd.await;
        }));

        for (addr, via) in initial_candidates {
            let cluster_c = cluster.clone();
            let cid_c = client_id.to_string();
            let hw_c = client_hw.clone();
            dialing.push(tokio::spawn(async move {
                let cluster_id = cluster_c.cluster_id.clone();
                connect_and_authenticate(&addr, &cluster_c, &cid_c, &hw_c, &via, connect_timeout)
                    .await
                    .ok()
                    .map(|conn| (cluster_id, conn))
            }));
        }
    }
    // Drop our own sender so udp_rx closes once all cluster UDP tasks finish
    drop(udp_tx);

    // Use 400ms grace window when VPN or multiple clusters/hosts are configured (so 150-250ms Radmin Relay peers join cleanly!),
    // and 120ms for single direct local LAN host.
    let grace_ms = if has_vpn_or_multi { 400 } else { 120 };
    let mut best_by_host: HashMap<String, (String, AuthenticatedHostConn)> = HashMap::new();
    let overall_deadline = Instant::now()
        .checked_add(timeout.max(Duration::from_millis(500)))
        .context("Discovery timeout out of range")?;
    let mut grace_deadline: Option<Instant> = None;
    let mut udp_closed = false;

    loop {
        let effective_deadline = match grace_deadline {
            Some(g) => g.min(overall_deadline),
            None => overall_deadline,
        };
        let rem = effective_deadline.saturating_duration_since(Instant::now());
        if rem.is_zero() {
            break;
        }
        if dialing.is_empty() && udp_closed {
            break;
        }

        tokio::select! {
            _ = tokio::time::sleep(rem) => {
                break;
            }
            maybe_udp = udp_rx.recv(), if !udp_closed => {
                match maybe_udp {
                    Some((cluster_c, addr, via)) => {
                        if seen_cluster_addrs.insert((cluster_c.cluster_id.clone(), addr.clone())) {
                            let cid_c = client_id.to_string();
                            let hw_c = client_hw.clone();
                            dialing.push(tokio::spawn(async move {
                                let cluster_id = cluster_c.cluster_id.clone();
                                connect_and_authenticate(&addr, &cluster_c, &cid_c, &hw_c, &via, connect_timeout)
                                    .await
                                    .ok()
                                    .map(|conn| (cluster_id, conn))
                            }));
                        }
                    }
                    None => {
                        udp_closed = true;
                    }
                }
            }
            maybe_conn = dialing.next(), if !dialing.is_empty() => {
                if let Some(Ok(Some((cluster_id, conn)))) = maybe_conn {
                    let key = conn.host.host_id.clone();
                    match best_by_host.get(&key) {
                        Some((_, existing)) if existing.host.latency_ms <= conn.host.latency_ms => {}
                        _ => {
                            best_by_host.insert(key, (cluster_id, conn));
                        }
                    }
                    if grace_deadline.is_none() {
                        grace_deadline = Some(Instant::now() + Duration::from_millis(grace_ms));
                    }
                }
            }
        }
    }

    for t in udp_tasks {
        t.abort();
    }
    for h in dialing {
        h.abort();
    }

    let mut conns: Vec<(String, AuthenticatedHostConn)> = best_by_host.into_values().collect();
    conns.sort_by(|a, b| {
        b.1.host
            .hardware
            .compute_score
            .cmp(&a.1.host.hardware.compute_score)
            .then_with(|| a.1.host.latency_ms.cmp(&b.1.host.latency_ms))
    });
    Ok(conns)
}

/// Single-cluster convenience wrapper around `discover_and_connect_clusters`.
pub async fn discover_and_connect_hosts(
    cluster: &ClusterConfig,
    client_id: &str,
    client_hw: &NodeHardware,
    timeout: Duration,
    explicit_hosts: &[String],
) -> Result<Vec<AuthenticatedHostConn>> {
    let pairs = discover_and_connect_clusters(
        std::slice::from_ref(cluster),
        client_id,
        client_hw,
        timeout,
        explicit_hosts,
    )
    .await?;
    Ok(pairs.into_iter().map(|(_, conn)| conn).collect())
}

async fn udp_discover_stream(
    cluster: &ClusterConfig,
    auth_key: &[u8; 32],
    window: Duration,
    tx: tokio::sync::mpsc::UnboundedSender<(String, String)>,
) {
    let mut nonce = [0u8; 16];
    rand::rngs::OsRng.fill_bytes(&mut nonce);

    let probe = DiscoveryPayload::Probe {
        protocol_version: PROTOCOL_VERSION,
        cluster_id: cluster.cluster_id.clone(),
        nonce,
        client_hostname: machine_hostname(),
    };
    let Ok(packet) = encode_signed_udp(auth_key, &probe) else {
        return;
    };

    let ifaces = enumerate_lan_interfaces();
    let mcast_ip: Option<Ipv4Addr> = cluster.discovery_multicast.parse().ok();
    let dport = cluster.discovery_port;

    let mut sockets: Vec<UdpSocket> = Vec::new();
    for iface in &ifaces {
        if iface.is_virtual {
            continue;
        }
        if let Ok(s) = bind_ephemeral_udp(iface.ip) {
            let bcast = SocketAddr::new(IpAddr::V4(iface.broadcast), dport);
            let _ = s.send_to(&packet, bcast).await;
            let _ = s
                .send_to(
                    &packet,
                    SocketAddr::new(IpAddr::V4(Ipv4Addr::BROADCAST), dport),
                )
                .await;
            if let Some(mc) = mcast_ip {
                let _ = s
                    .send_to(&packet, SocketAddr::new(IpAddr::V4(mc), dport))
                    .await;
            }
            sockets.push(s);
        }
    }
    // Loopback + wildcard fallback for single-machine testing or non-standard NICs
    if let Ok(s) = bind_ephemeral_udp(Ipv4Addr::UNSPECIFIED) {
        let _ = s
            .send_to(
                &packet,
                SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), dport),
            )
            .await;
        let _ = s
            .send_to(
                &packet,
                SocketAddr::new(IpAddr::V4(Ipv4Addr::BROADCAST), dport),
            )
            .await;
        if let Some(mc) = mcast_ip {
            let _ = s
                .send_to(&packet, SocketAddr::new(IpAddr::V4(mc), dport))
                .await;
        }
        sockets.push(s);
    }

    let mut tasks = Vec::new();
    for sock in sockets {
        let key_copy = *auth_key;
        let expected_cluster = cluster.cluster_id.clone();
        let tx_c = tx.clone();
        tasks.push(tokio::spawn(async move {
            let mut buf = vec![0u8; 8192];
            let deadline = Instant::now() + window;
            loop {
                let rem = deadline.saturating_duration_since(Instant::now());
                if rem.is_zero() {
                    break;
                }
                match tokio::time::timeout(rem, sock.recv_from(&mut buf)).await {
                    Ok(Ok((len, peer))) => {
                        if let Ok(DiscoveryPayload::Announce {
                            protocol_version,
                            cluster_id,
                            nonce: resp_nonce,
                            tcp_port,
                            lan_ips,
                            ..
                        }) = decode_signed_udp(&key_copy, &buf[..len])
                        {
                            if protocol_version == PROTOCOL_VERSION
                                && cluster_id == expected_cluster
                                && resp_nonce == nonce
                            {
                                let _ = tx_c.send((
                                    format!("{}:{}", peer.ip(), tcp_port),
                                    "udp-discovery".to_string(),
                                ));
                                for ip in lan_ips {
                                    let _ = tx_c.send((
                                        format!("{ip}:{tcp_port}"),
                                        "udp-announce".to_string(),
                                    ));
                                }
                            }
                        }
                    }
                    // On Windows, ICMP Port Unreachable from a non-listening peer produces WSAECONNRESET (10054)
                    // on recv_from — MUST continue listening so other LAN hosts can still answer!
                    Ok(Err(_)) => continue,
                    Err(_) => break,
                }
            }
        }));
    }

    for t in tasks {
        let _ = t.await;
    }
}

fn bind_ephemeral_udp(bind_ip: Ipv4Addr) -> Result<UdpSocket> {
    let sock = Socket::new(Domain::IPV4, Type::DGRAM, Some(Protocol::UDP))?;
    sock.set_broadcast(true)?;
    sock.set_nonblocking(true)?;
    sock.bind(&SocketAddrV4::new(bind_ip, 0).into())?;
    let std_sock: std::net::UdpSocket = sock.into();
    Ok(UdpSocket::from_std(std_sock)?)
}

/// Normalize IPv4, bracketed/bare IPv6, or hostname into `host:port`.
pub fn normalize_host_addr(raw: &str, default_port: u16) -> String {
    let trimmed = raw.trim();
    // Already valid SocketAddr (handles `127.0.0.1:47920` and `[::1]:47920`)
    if trimmed.parse::<SocketAddr>().is_ok() {
        return trimmed.to_string();
    }
    // Bare IPv6 address (e.g. `::1`, `fe80::1`) -> wrap in brackets `[::1]:47920`
    if trimmed.parse::<std::net::Ipv6Addr>().is_ok() {
        return format!("[{trimmed}]:{default_port}");
    }
    // Bracketed IPv6 without port (e.g. `[::1]`)
    if trimmed.starts_with('[') && trimmed.ends_with(']') {
        return format!("{trimmed}:{default_port}");
    }
    // Hostname:port or IPv4:port (single colon followed by numeric port)
    if let Some((_, port_part)) = trimmed.rsplit_once(':') {
        if !trimmed.starts_with('[')
            && port_part.parse::<u16>().is_ok()
            && !trimmed[..trimmed.len() - port_part.len() - 1].contains(':')
        {
            return trimmed.to_string();
        }
    }
    format!("{trimmed}:{default_port}")
}
