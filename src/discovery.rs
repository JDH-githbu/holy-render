use std::collections::{HashMap, HashSet};
use std::net::{IpAddr, Ipv4Addr, SocketAddr, SocketAddrV4};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};
use rand::RngCore;
use serde::{Deserialize, Serialize};
use socket2::{Domain, Protocol, Socket, Type};
use tokio::net::{TcpStream, UdpSocket};
use tokio::sync::watch;
use tracing::{debug, warn};

use crate::config::{enumerate_lan_interfaces, machine_hostname, ClusterConfig, PROTOCOL_VERSION};
use crate::crypto::{
    compute_client_proof, compute_discovery_tag, compute_host_proof, constant_time_eq,
    derive_session_keys, random_nonce32, read_plain_frame, write_plain_frame, EncryptedReader,
    EncryptedWriter,
};
use crate::hardware::NodeHardware;
use crate::protocol::{DiscoveryPayload, EngineInstall, HandshakeMsg, SignedUdpPacket};

const DISCOVERY_MAGIC: [u8; 4] = *b"HRD1";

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

pub fn encode_signed_udp(auth_key: &[u8; 32], payload: &DiscoveryPayload) -> Result<Vec<u8>> {
    let payload_bytes = bincode::serialize(payload)?;
    let hmac = compute_discovery_tag(auth_key, &payload_bytes);
    let env = SignedUdpPacket {
        magic: DISCOVERY_MAGIC,
        payload: payload_bytes,
        hmac,
    };
    Ok(bincode::serialize(&env)?)
}

pub fn decode_signed_udp(auth_key: &[u8; 32], raw: &[u8]) -> Result<DiscoveryPayload> {
    let env: SignedUdpPacket = bincode::deserialize(raw)?;
    if env.magic != DISCOVERY_MAGIC {
        bail!("Invalid discovery magic");
    }
    let expected = compute_discovery_tag(auth_key, &env.payload);
    if !constant_time_eq(&env.hmac, &expected) {
        bail!("Invalid discovery HMAC signature");
    }
    Ok(bincode::deserialize(&env.payload)?)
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
    write_plain_frame(&mut wr, &bincode::serialize(&hello)?).await?;

    let challenge_bytes = tokio::time::timeout(timeout, read_plain_frame(&mut rd))
        .await
        .context("Timeout waiting for HostChallenge")??;
    let challenge: HandshakeMsg = bincode::deserialize(&challenge_bytes)?;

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
        &bincode::serialize(&HandshakeMsg::ClientAuth { client_proof })?,
    )
    .await?;

    let ack_bytes = tokio::time::timeout(timeout, read_plain_frame(&mut rd))
        .await
        .context("Timeout waiting for AuthAccepted")??;
    match bincode::deserialize::<HandshakeMsg>(&ack_bytes)? {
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

/// Bind UDP discovery socket with SO_REUSEADDR + multicast membership on all active IPv4 NICs.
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
            let ifaces = enumerate_lan_interfaces();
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
            _ = shutdown.changed() => {
                if *shutdown.borrow() {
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
                let lan_ips: Vec<String> = enumerate_lan_interfaces()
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

/// 3-Layer Parallel Discovery Race:
/// 1. Direct TCP hints from cluster config (fastest: <10ms)
/// 2. Multi-interface directed UDP subnet broadcast (skips APIPA, prioritizes physical NICs)
/// 3. IPv4 Multicast (backup if router filters broadcast)
///
/// Deduplicates multi-homed hosts by `host_id` and returns authenticated connections ready to use.
pub async fn discover_and_connect_hosts(
    cluster: &ClusterConfig,
    client_id: &str,
    client_hw: &NodeHardware,
    timeout: Duration,
    explicit_hosts: &[String],
) -> Result<Vec<AuthenticatedHostConn>> {
    let auth_key = cluster.auth_key()?;
    let mut candidate_addrs: Vec<(String, String)> = Vec::new();
    let mut seen_addrs: HashSet<String> = HashSet::new();

    for h in explicit_hosts {
        let addr = normalize_host_addr(h, cluster.tcp_port);
        if seen_addrs.insert(addr.clone()) {
            candidate_addrs.push((addr, "explicit".to_string()));
        }
    }
    for h in &cluster.host_hints {
        let addr = normalize_host_addr(h, cluster.tcp_port);
        if seen_addrs.insert(addr.clone()) {
            candidate_addrs.push((addr, "direct-hint".to_string()));
        }
    }

    let connect_timeout = timeout.min(Duration::from_millis(2500));

    // Layer 1 (direct TCP hints) runs IN PARALLEL with Layer 2/3 (multi-NIC UDP broadcast + multicast)!
    let mut hint_handles = Vec::new();
    for (addr, via) in &candidate_addrs {
        let cluster_c = cluster.clone();
        let client_id_c = client_id.to_string();
        let hw_c = client_hw.clone();
        let addr_c = addr.clone();
        let via_c = via.clone();
        hint_handles.push(tokio::spawn(async move {
            connect_and_authenticate(&addr_c, &cluster_c, &client_id_c, &hw_c, &via_c, connect_timeout)
                .await
                .ok()
        }));
    }

    let udp_window = if candidate_addrs.is_empty() {
        timeout.min(Duration::from_millis(900))
    } else {
        timeout.min(Duration::from_millis(350))
    };
    let udp_candidates = udp_discover_candidates(cluster, &auth_key, udp_window).await;

    let mut udp_handles = Vec::new();
    for (addr, via) in udp_candidates {
        if seen_addrs.insert(addr.clone()) {
            let cluster_c = cluster.clone();
            let client_id_c = client_id.to_string();
            let hw_c = client_hw.clone();
            udp_handles.push(tokio::spawn(async move {
                connect_and_authenticate(&addr, &cluster_c, &client_id_c, &hw_c, &via, connect_timeout)
                    .await
                    .ok()
            }));
        }
    }

    // Deduplicate by host_id, keeping lowest-latency connection
    let mut best_by_host: HashMap<String, AuthenticatedHostConn> = HashMap::new();
    for h in hint_handles.into_iter().chain(udp_handles.into_iter()) {
        if let Ok(Some(conn)) = h.await {
            let key = conn.host.host_id.clone();
            match best_by_host.get(&key) {
                Some(existing) if existing.host.latency_ms <= conn.host.latency_ms => {}
                _ => {
                    best_by_host.insert(key, conn);
                }
            }
        }
    }

    let mut conns: Vec<AuthenticatedHostConn> = best_by_host.into_values().collect();
    // Sort strongest host first
    conns.sort_by(|a, b| {
        b.host
            .hardware
            .compute_score
            .cmp(&a.host.hardware.compute_score)
            .then_with(|| a.host.latency_ms.cmp(&b.host.latency_ms))
    });
    Ok(conns)
}

async fn udp_discover_candidates(
    cluster: &ClusterConfig,
    auth_key: &[u8; 32],
    window: Duration,
) -> Vec<(String, String)> {
    let mut nonce = [0u8; 16];
    rand::rngs::OsRng.fill_bytes(&mut nonce);

    let probe = DiscoveryPayload::Probe {
        protocol_version: PROTOCOL_VERSION,
        cluster_id: cluster.cluster_id.clone(),
        nonce,
        client_hostname: machine_hostname(),
    };
    let Ok(packet) = encode_signed_udp(auth_key, &probe) else {
        return Vec::new();
    };

    let ifaces = enumerate_lan_interfaces();
    let mcast_ip: Option<Ipv4Addr> = cluster.discovery_multicast.parse().ok();
    let dport = cluster.discovery_port;

    let mut sockets: Vec<UdpSocket> = Vec::new();
    // Per-interface sockets ensure Windows actually routes broadcast packets out physical Ethernet/Wi-Fi
    for iface in &ifaces {
        if let Ok(s) = bind_ephemeral_udp(iface.ip) {
            let bcast = SocketAddr::new(IpAddr::V4(iface.broadcast), dport);
            let _ = s.send_to(&packet, bcast).await;
            let _ = s
                .send_to(&packet, SocketAddr::new(IpAddr::V4(Ipv4Addr::BROADCAST), dport))
                .await;
            if let Some(mc) = mcast_ip {
                let _ = s.send_to(&packet, SocketAddr::new(IpAddr::V4(mc), dport)).await;
            }
            sockets.push(s);
        }
    }
    // Also probe loopback & wildcard for single-machine/local testing
    if let Ok(s) = bind_ephemeral_udp(Ipv4Addr::UNSPECIFIED) {
        let _ = s
            .send_to(&packet, SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), dport))
            .await;
        let _ = s
            .send_to(&packet, SocketAddr::new(IpAddr::V4(Ipv4Addr::BROADCAST), dport))
            .await;
        if let Some(mc) = mcast_ip {
            let _ = s.send_to(&packet, SocketAddr::new(IpAddr::V4(mc), dport)).await;
        }
        sockets.push(s);
    }

    let mut tasks = Vec::new();
    for sock in sockets {
        let key_copy = *auth_key;
        let expected_cluster = cluster.cluster_id.clone();
        tasks.push(tokio::spawn(async move {
            let mut found = Vec::new();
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
                                found.push((
                                    format!("{}:{}", peer.ip(), tcp_port),
                                    "udp-discovery".to_string(),
                                ));
                                for ip in lan_ips {
                                    found.push((
                                        format!("{ip}:{tcp_port}"),
                                        "udp-announce".to_string(),
                                    ));
                                }
                            }
                        }
                    }
                    _ => break,
                }
            }
            found
        }));
    }

    let mut results = Vec::new();
    for t in tasks {
        if let Ok(mut list) = t.await {
            results.append(&mut list);
        }
    }
    results
}

fn bind_ephemeral_udp(bind_ip: Ipv4Addr) -> Result<UdpSocket> {
    let sock = Socket::new(Domain::IPV4, Type::DGRAM, Some(Protocol::UDP))?;
    sock.set_broadcast(true)?;
    sock.set_nonblocking(true)?;
    sock.bind(&SocketAddrV4::new(bind_ip, 0).into())?;
    let std_sock: std::net::UdpSocket = sock.into();
    Ok(UdpSocket::from_std(std_sock)?)
}

pub fn normalize_host_addr(raw: &str, default_port: u16) -> String {
    let trimmed = raw.trim();
    if trimmed.contains(':') {
        trimmed.to_string()
    } else {
        format!("{trimmed}:{default_port}")
    }
}
