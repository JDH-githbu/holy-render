use anyhow::{bail, Context, Result};
use chacha20poly1305::aead::{Aead, KeyInit};
use chacha20poly1305::{ChaCha20Poly1305, Nonce};
use rand::rngs::OsRng;
use rand::RngCore;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use crate::protocol::{
    bincode_deserialize_bounded, bincode_serialize, MAX_HANDSHAKE_BYTES, MAX_WIRE_MSG_BYTES,
};

pub const MAX_FRAME_BYTES: usize = MAX_WIRE_MSG_BYTES as usize; // 16 MiB frame ceiling (large assets & artifacts stream in 2 MiB chunks)

pub fn random_nonce32() -> [u8; 32] {
    let mut n = [0u8; 32];
    OsRng.fill_bytes(&mut n);
    n
}

pub fn compute_hmac(auth_key: &[u8; 32], domain: &[u8], parts: &[&[u8]]) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new_keyed(auth_key);
    hasher.update(domain);
    hasher.update(&[0u8]);
    for part in parts {
        hasher.update(&(part.len() as u64).to_be_bytes());
        hasher.update(part);
    }
    *hasher.finalize().as_bytes()
}

pub fn constant_time_eq(a: &[u8; 32], b: &[u8; 32]) -> bool {
    let mut diff = 0u8;
    for i in 0..32 {
        diff |= a[i] ^ b[i];
    }
    diff == 0
}

pub fn compute_host_proof(
    auth_key: &[u8; 32],
    cluster_id: &str,
    client_nonce: &[u8; 32],
    host_nonce: &[u8; 32],
) -> [u8; 32] {
    compute_hmac(
        auth_key,
        b"holy-render-v1-host-auth",
        &[cluster_id.as_bytes(), client_nonce, host_nonce],
    )
}

pub fn compute_client_proof(
    auth_key: &[u8; 32],
    cluster_id: &str,
    host_nonce: &[u8; 32],
    client_nonce: &[u8; 32],
) -> [u8; 32] {
    compute_hmac(
        auth_key,
        b"holy-render-v1-client-auth",
        &[cluster_id.as_bytes(), host_nonce, client_nonce],
    )
}

pub fn derive_session_keys(
    auth_key: &[u8; 32],
    client_nonce: &[u8; 32],
    host_nonce: &[u8; 32],
) -> ([u8; 32], [u8; 32]) {
    let mut material = Vec::with_capacity(96);
    material.extend_from_slice(auth_key);
    material.extend_from_slice(client_nonce);
    material.extend_from_slice(host_nonce);

    let c2h = blake3::derive_key("holy-render-v1-session-client-to-host", &material);
    let h2c = blake3::derive_key("holy-render-v1-session-host-to-client", &material);
    (c2h, h2c)
}

pub fn compute_discovery_tag(auth_key: &[u8; 32], payload: &[u8]) -> [u8; 32] {
    compute_hmac(auth_key, b"holy-render-v1-udp-discovery", &[payload])
}

/// Write a plain length-prefixed frame (used ONLY during initial handshake before AEAD keys exist).
pub async fn write_plain_frame<W: AsyncWrite + Unpin>(
    writer: &mut W,
    payload: &[u8],
) -> Result<()> {
    if payload.len() as u64 > MAX_HANDSHAKE_BYTES {
        bail!("Plain handshake frame too large: {} bytes", payload.len());
    }
    let len = payload.len() as u32;
    writer.write_all(&len.to_be_bytes()).await?;
    writer.write_all(payload).await?;
    writer.flush().await?;
    Ok(())
}

/// Read a plain length-prefixed frame (used ONLY during initial handshake).
pub async fn read_plain_frame<R: AsyncRead + Unpin>(reader: &mut R) -> Result<Vec<u8>> {
    let mut len_buf = [0u8; 4];
    reader.read_exact(&mut len_buf).await?;
    let len = u32::from_be_bytes(len_buf) as usize;
    if len == 0 || (len as u64) > MAX_HANDSHAKE_BYTES {
        bail!("Invalid plain handshake frame length: {len}");
    }
    let mut buf = vec![0u8; len];
    reader.read_exact(&mut buf).await?;
    Ok(buf)
}

fn counter_to_nonce(counter: u64) -> [u8; 12] {
    let mut n = [0u8; 12];
    n[4..12].copy_from_slice(&counter.to_be_bytes());
    n
}

pub struct EncryptedWriter<W> {
    inner: W,
    cipher: ChaCha20Poly1305,
    counter: u64,
}

pub struct EncryptedReader<R> {
    inner: R,
    cipher: ChaCha20Poly1305,
    counter: u64,
}

impl<W: AsyncWrite + Unpin> EncryptedWriter<W> {
    pub fn new(inner: W, key: &[u8; 32]) -> Self {
        Self {
            inner,
            cipher: ChaCha20Poly1305::new(key.into()),
            counter: 0,
        }
    }

    pub async fn send_frame(&mut self, plaintext: &[u8]) -> Result<()> {
        if plaintext.len() > MAX_FRAME_BYTES {
            bail!(
                "Outgoing frame exceeds max limit ({} > {})",
                plaintext.len(),
                MAX_FRAME_BYTES
            );
        }
        let seq = self.counter;
        self.counter = self
            .counter
            .checked_add(1)
            .context("AEAD send nonce counter exhausted")?;

        let nonce_bytes = counter_to_nonce(seq);
        let nonce = Nonce::from_slice(&nonce_bytes);
        let ciphertext = self
            .cipher
            .encrypt(nonce, plaintext)
            .map_err(|_| anyhow::anyhow!("AEAD encryption failed"))?;

        let len = ciphertext.len() as u32;
        self.inner.write_all(&len.to_be_bytes()).await?;
        self.inner.write_all(&ciphertext).await?;
        self.inner.flush().await?;
        Ok(())
    }

    pub async fn send_msg<T: serde::Serialize>(&mut self, msg: &T) -> Result<()> {
        let bytes = bincode_serialize(msg)?;
        self.send_frame(&bytes).await
    }
}

impl<R: AsyncRead + Unpin> EncryptedReader<R> {
    pub fn new(inner: R, key: &[u8; 32]) -> Self {
        Self {
            inner,
            cipher: ChaCha20Poly1305::new(key.into()),
            counter: 0,
        }
    }

    pub async fn recv_frame(&mut self) -> Result<Vec<u8>> {
        let mut len_buf = [0u8; 4];
        self.inner.read_exact(&mut len_buf).await?;
        let len = u32::from_be_bytes(len_buf) as usize;
        if !(16..=MAX_FRAME_BYTES + 16).contains(&len) {
            bail!("Invalid encrypted frame length: {len}");
        }
        let mut ct = vec![0u8; len];
        self.inner.read_exact(&mut ct).await?;

        let seq = self.counter;
        self.counter = self
            .counter
            .checked_add(1)
            .context("AEAD recv nonce counter exhausted")?;

        let nonce_bytes = counter_to_nonce(seq);
        let nonce = Nonce::from_slice(&nonce_bytes);
        let plaintext = self.cipher.decrypt(nonce, ct.as_ref()).map_err(|_| {
            anyhow::anyhow!("AEAD authentication/decryption failed (tampered frame or wrong key)")
        })?;
        Ok(plaintext)
    }

    pub async fn recv_msg<T: serde::de::DeserializeOwned>(&mut self) -> Result<T> {
        let bytes = self.recv_frame().await?;
        bincode_deserialize_bounded(&bytes, MAX_WIRE_MSG_BYTES)
    }
}
