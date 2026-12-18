use std::time::Duration;

use holy_render::config::{ClusterConfig, HostConfig, PROTOCOL_VERSION};
use holy_render::crypto::{
    compute_client_proof, compute_host_proof, constant_time_eq, derive_session_keys,
    random_nonce32, EncryptedReader, EncryptedWriter,
};
use holy_render::discovery::{connect_and_authenticate, decode_signed_udp, encode_signed_udp};
use holy_render::hardware::NodeHardware;
use holy_render::host::{start_host_daemon, HostRuntimeOptions};
use holy_render::protocol::{
    bincode_deserialize_bounded, DiscoveryPayload, HandshakeMsg, WireMsg, MAX_HANDSHAKE_BYTES,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[tokio::test]
async fn aead_stream_roundtrip_and_tamper_rejection() {
    let auth_key = random_nonce32();
    let c_nonce = random_nonce32();
    let h_nonce = random_nonce32();
    let (c2h, _h2c) = derive_session_keys(&auth_key, &c_nonce, &h_nonce);

    // 1. Valid multi-message roundtrip (small + 1 MiB payload)
    let (mut client_side, mut server_side) = tokio::io::duplex(2 * 1024 * 1024);
    let mut writer = EncryptedWriter::new(&mut client_side, &c2h);
    let mut reader = EncryptedReader::new(&mut server_side, &c2h);

    let msg1 = WireMsg::Ping { seq: 42 };
    let big_chunk = vec![0xABu8; 512 * 1024];
    let msg2 = WireMsg::BlobChunk {
        blake3: "a".repeat(64),
        zstd_chunk: big_chunk.clone(),
        is_last: true,
    };

    let (send_res, recv_res) = tokio::join!(
        async {
            writer.send_msg(&msg1).await?;
            writer.send_msg(&msg2).await?;
            Ok::<_, anyhow::Error>(())
        },
        async {
            let r1: WireMsg = reader.recv_msg().await?;
            let r2: WireMsg = reader.recv_msg().await?;
            Ok::<_, anyhow::Error>((r1, r2))
        }
    );
    send_res.expect("send valid AEAD frames");
    let (r1, r2) = recv_res.expect("recv valid AEAD frames");
    match r1 {
        WireMsg::Ping { seq } => assert_eq!(seq, 42),
        other => panic!("unexpected msg1: {other:?}"),
    }
    match r2 {
        WireMsg::BlobChunk {
            zstd_chunk,
            is_last,
            ..
        } => {
            assert_eq!(zstd_chunk.len(), big_chunk.len());
            assert_eq!(zstd_chunk, big_chunk);
            assert!(is_last);
        }
        other => panic!("unexpected msg2: {other:?}"),
    }

    // 2. Single-bit ciphertext tampering MUST be rejected by ChaCha20-Poly1305
    let (mut w_raw, mut r_raw) = tokio::io::duplex(4096);
    {
        let mut w = EncryptedWriter::new(&mut w_raw, &c2h);
        w.send_frame(b"sensitive blender scene payload")
            .await
            .unwrap();
    }
    drop(w_raw);
    let mut wire_bytes = Vec::new();
    r_raw.read_to_end(&mut wire_bytes).await.unwrap();
    assert!(wire_bytes.len() > 20);
    // Flip 1 bit in the ciphertext body
    wire_bytes[10] ^= 0x01;

    let (mut tampered_in, tampered_out) = tokio::io::duplex(4096);
    tampered_in.write_all(&wire_bytes).await.unwrap();
    drop(tampered_in);

    let mut tamper_reader = EncryptedReader::new(tampered_out, &c2h);
    let err = tamper_reader
        .recv_frame()
        .await
        .expect_err("tampered ciphertext must fail");
    assert!(
        err.to_string().to_lowercase().contains("decryption")
            || err.to_string().to_lowercase().contains("tampered"),
        "unexpected error: {err}"
    );
}

#[test]
fn hmac_proofs_and_signed_udp_reject_wrong_keys_or_tampering() {
    let key_a = random_nonce32();
    let key_b = random_nonce32();
    let c_nonce = random_nonce32();
    let h_nonce = random_nonce32();

    let p_host = compute_host_proof(&key_a, "cluster-1", &c_nonce, &h_nonce);
    let p_client = compute_client_proof(&key_a, "cluster-1", &h_nonce, &c_nonce);
    assert!(!constant_time_eq(&p_host, &p_client));
    assert!(!constant_time_eq(
        &p_host,
        &compute_host_proof(&key_b, "cluster-1", &c_nonce, &h_nonce)
    ));
    assert!(!constant_time_eq(
        &p_host,
        &compute_host_proof(&key_a, "cluster-2", &c_nonce, &h_nonce)
    ));

    let probe = DiscoveryPayload::Probe {
        protocol_version: PROTOCOL_VERSION,
        cluster_id: "cluster-1".into(),
        nonce: [7u8; 16],
        client_hostname: "laptop".into(),
    };
    let mut packet = encode_signed_udp(&key_a, &probe).unwrap();
    let decoded = decode_signed_udp(&key_a, &packet).unwrap();
    match decoded {
        DiscoveryPayload::Probe { cluster_id, .. } => assert_eq!(cluster_id, "cluster-1"),
        _ => panic!("expected Probe"),
    }

    // Wrong key MUST fail
    assert!(decode_signed_udp(&key_b, &packet).is_err());

    // Tampered byte MUST fail
    let last = packet.len() - 1;
    packet[last] ^= 0xFF;
    assert!(decode_signed_udp(&key_a, &packet).is_err());

    // Pre-auth UDP OOM/DoS bomb: magic + fake HMAC + malicious u64::MAX length prefix
    // MUST be rejected on HMAC BEFORE any bincode allocation!
    let mut oom_udp = Vec::new();
    oom_udp.extend_from_slice(b"HRD1");
    oom_udp.extend_from_slice(&[0u8; 32]); // invalid HMAC
    oom_udp.extend_from_slice(&u64::MAX.to_le_bytes());
    oom_udp.extend_from_slice(&u64::MAX.to_le_bytes());
    assert!(decode_signed_udp(&key_a, &oom_udp).is_err());

    // Direct bounded bincode deserialization MUST reject malicious huge length prefix cleanly (no OOM/abort!)
    let mut malicious_bincode = Vec::new();
    malicious_bincode.extend_from_slice(&0u32.to_le_bytes()); // variant 0 (ClientHello)
    malicious_bincode.extend_from_slice(&1u32.to_le_bytes()); // protocol_version
    malicious_bincode.extend_from_slice(&u64::MAX.to_le_bytes()); // String len = u64::MAX!
    assert!(
        bincode_deserialize_bounded::<HandshakeMsg>(&malicious_bincode, MAX_HANDSHAKE_BYTES)
            .is_err()
    );
}

#[tokio::test]
async fn real_tcp_handshake_rejects_wrong_token_and_wrong_cluster_id() {
    let tmp = tempfile::tempdir().unwrap();
    let mut cluster = ClusterConfig::new_random(0, 0);
    cluster.host_hints.clear();

    let host_cfg = HostConfig {
        cluster: cluster.clone(),
        dashboard_port: 0,
        cas_limit_gb: 1,
        auto_provision_engines: false,
        allow_custom_commands: true,
        dashboard_bind_lan: false,
        max_concurrent_tasks: 1,
    };

    let running = start_host_daemon(HostRuntimeOptions {
        config: host_cfg,
        cas_root: Some(tmp.path().join("cas")),
        work_root: Some(tmp.path().join("work")),
        enable_discovery: false,
        enable_dashboard: false,
    })
    .await
    .unwrap();

    let addr = format!("127.0.0.1:{}", running.tcp_addr.port());
    let hw = NodeHardware::probe();

    // 1. Valid credentials succeed
    let ok_conn = connect_and_authenticate(
        &addr,
        &running.config.cluster,
        "client-ok",
        &hw,
        "test",
        Duration::from_secs(3),
    )
    .await;
    assert!(
        ok_conn.is_ok(),
        "valid handshake must succeed: {:?}",
        ok_conn.err()
    );

    // 2. Wrong auth token MUST be rejected
    let mut bad_token = running.config.cluster.clone();
    bad_token.auth_token = "00".repeat(32);
    let err = connect_and_authenticate(
        &addr,
        &bad_token,
        "client-bad-token",
        &hw,
        "test",
        Duration::from_secs(3),
    )
    .await
    .err()
    .expect("wrong token must be rejected");
    assert!(
        err.to_string().to_lowercase().contains("mismatch")
            || err.to_string().to_lowercase().contains("reject"),
        "unexpected error: {err}"
    );

    // 3. Wrong cluster ID MUST be rejected
    let mut bad_cluster = running.config.cluster.clone();
    bad_cluster.cluster_id = "different-cluster-id".into();
    let err2 = connect_and_authenticate(
        &addr,
        &bad_cluster,
        "client-bad-cluster",
        &hw,
        "test",
        Duration::from_secs(3),
    )
    .await
    .err()
    .expect("wrong cluster id must be rejected");
    assert!(err2.to_string().to_lowercase().contains("cluster"));

    running.shutdown();
}
