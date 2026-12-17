use std::fs::{self, File};
use std::io::{Read, Write};
use std::path::{Component, Path, PathBuf};
use std::time::SystemTime;

use anyhow::{bail, Context, Result};
use walkdir::WalkDir;

use crate::protocol::ManifestEntry;

pub const BLOB_STREAM_CHUNK_SIZE: usize = 2 * 1024 * 1024; // 2 MiB chunks

#[derive(Debug, Clone)]
pub struct CasStore {
    root: PathBuf,
    max_bytes: u64,
}

impl CasStore {
    pub fn new(root: PathBuf, max_bytes: u64) -> Result<Self> {
        fs::create_dir_all(&root)
            .with_context(|| format!("Failed to create CAS directory {}", root.display()))?;
        Ok(Self { root, max_bytes })
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    pub fn blob_path(&self, hash: &str) -> Result<PathBuf> {
        validate_hash(hash)?;
        Ok(self.root.join(&hash[..2]).join(hash))
    }

    pub fn has_blob(&self, hash: &str) -> bool {
        self.blob_path(hash)
            .map(|p| p.is_file())
            .unwrap_or(false)
    }

    pub fn missing_hashes(&self, hashes: &[String]) -> Vec<String> {
        let mut missing = Vec::new();
        for h in hashes {
            if !self.has_blob(h) && !missing.contains(h) {
                missing.push(h.clone());
            }
        }
        missing
    }

    /// Store raw bytes into CAS, verifying the BLAKE3 digest matches `expected_hash` if given.
    pub fn put_bytes(&self, data: &[u8], expected_hash: Option<&str>) -> Result<String> {
        let actual = blake3::hash(data).to_hex().to_string();
        if let Some(exp) = expected_hash {
            if !actual.eq_ignore_ascii_case(exp) {
                bail!("CAS integrity mismatch: expected {exp}, got {actual}");
            }
        }
        let target = self.blob_path(&actual)?;
        if target.is_file() {
            return Ok(actual);
        }
        if let Some(parent) = target.parent() {
            fs::create_dir_all(parent)?;
        }
        let tmp = target.with_extension(format!("tmp-{}", uuid::Uuid::new_v4()));
        fs::write(&tmp, data)?;
        if let Err(_) = fs::rename(&tmp, &target) {
            if target.is_file() {
                let _ = fs::remove_file(&tmp);
            } else {
                fs::copy(&tmp, &target)?;
                let _ = fs::remove_file(&tmp);
            }
        }
        Ok(actual)
    }

    /// Store a file from disk into CAS by copying/hardlinking after hashing.
    pub fn put_file(&self, src: &Path) -> Result<(String, u64)> {
        let (hash, size) = hash_file(src)?;
        let target = self.blob_path(&hash)?;
        if target.is_file() {
            return Ok((hash, size));
        }
        if let Some(parent) = target.parent() {
            fs::create_dir_all(parent)?;
        }
        let tmp = target.with_extension(format!("tmp-{}", uuid::Uuid::new_v4()));
        fs::copy(src, &tmp)?;
        if let Err(_) = fs::rename(&tmp, &target) {
            if target.is_file() {
                let _ = fs::remove_file(&tmp);
            } else {
                fs::copy(&tmp, &target)?;
                let _ = fs::remove_file(&tmp);
            }
        }
        Ok((hash, size))
    }

    /// Materialize a project manifest into `dest_dir` using instant O(1) hardlinks (copy fallback).
    pub fn materialize_manifest(&self, manifest: &[ManifestEntry], dest_dir: &Path) -> Result<()> {
        fs::create_dir_all(dest_dir)?;
        for entry in manifest {
            let safe_rel = sanitize_relative_path(&entry.rel_path)?;
            let dst = dest_dir.join(&safe_rel);
            if let Some(parent) = dst.parent() {
                fs::create_dir_all(parent)?;
            }
            let src = self.blob_path(&entry.blake3)?;
            if !src.is_file() {
                bail!(
                    "Missing blob {} for manifest file {}",
                    entry.blake3,
                    entry.rel_path
                );
            }
            if dst.exists() {
                let _ = fs::remove_file(&dst);
            }
            if fs::hard_link(&src, &dst).is_err() {
                fs::copy(&src, &dst).with_context(|| {
                    format!(
                        "Failed to materialize {} -> {}",
                        src.display(),
                        dst.display()
                    )
                })?;
            }
        }
        Ok(())
    }

    pub fn total_bytes(&self) -> u64 {
        let mut total = 0u64;
        for entry in WalkDir::new(&self.root).into_iter().flatten() {
            if entry.file_type().is_file() {
                if let Ok(meta) = entry.metadata() {
                    total = total.saturating_add(meta.len());
                }
            }
        }
        total
    }

    /// Evict oldest cached blobs (by mtime) until total CAS size <= `max_bytes`.
    pub fn enforce_lru_limit(&self) -> Result<u64> {
        let mut files: Vec<(PathBuf, u64, SystemTime)> = Vec::new();
        let mut total = 0u64;
        for entry in WalkDir::new(&self.root).into_iter().flatten() {
            if entry.file_type().is_file() {
                if let Ok(meta) = entry.metadata() {
                    let len = meta.len();
                    let mtime = meta.modified().unwrap_or(SystemTime::UNIX_EPOCH);
                    total = total.saturating_add(len);
                    files.push((entry.into_path(), len, mtime));
                }
            }
        }

        if total <= self.max_bytes {
            return Ok(0);
        }

        // Oldest first
        files.sort_by_key(|(_, _, mtime)| *mtime);
        let mut freed = 0u64;
        for (path, len, _) in files {
            if total.saturating_sub(freed) <= self.max_bytes {
                break;
            }
            if fs::remove_file(&path).is_ok() {
                freed = freed.saturating_add(len);
            }
        }
        Ok(freed)
    }
}

/// Streaming zstd blob writer that computes BLAKE3 while decompressing directly to temp file.
pub struct StreamingBlobReceiver {
    store: CasStore,
    expected_hash: String,
    tmp_path: PathBuf,
    decoder: zstd::stream::write::Decoder<'static, File>,
    raw_written: u64,
}

impl StreamingBlobReceiver {
    pub fn start(store: CasStore, expected_hash: String) -> Result<Self> {
        validate_hash(&expected_hash)?;
        let target = store.blob_path(&expected_hash)?;
        if let Some(parent) = target.parent() {
            fs::create_dir_all(parent)?;
        }
        let tmp_path = target.with_extension(format!("part-{}", uuid::Uuid::new_v4()));
        let file = File::create(&tmp_path)?;
        let decoder = zstd::stream::write::Decoder::new(file)?;
        Ok(Self {
            store,
            expected_hash,
            tmp_path,
            decoder,
            raw_written: 0,
        })
    }

    pub fn write_zstd_chunk(&mut self, zstd_chunk: &[u8]) -> Result<()> {
        self.decoder.write_all(zstd_chunk)?;
        Ok(())
    }

    pub fn finish(mut self) -> Result<u64> {
        self.decoder.flush()?;
        let mut file = self.decoder.into_inner();
        file.flush()?;
        drop(file);

        // Verify BLAKE3 digest of decompressed file
        let (actual_hash, size) = hash_file(&self.tmp_path)?;
        self.raw_written = size;
        if !actual_hash.eq_ignore_ascii_case(&self.expected_hash) {
            let _ = fs::remove_file(&self.tmp_path);
            bail!(
                "Streamed blob hash mismatch: expected {}, got {}",
                self.expected_hash,
                actual_hash
            );
        }

        let target = self.store.blob_path(&self.expected_hash)?;
        if target.is_file() {
            let _ = fs::remove_file(&self.tmp_path);
        } else if fs::rename(&self.tmp_path, &target).is_err() {
            fs::copy(&self.tmp_path, &target)?;
            let _ = fs::remove_file(&self.tmp_path);
        }
        let _ = self.store.enforce_lru_limit();
        Ok(self.raw_written)
    }
}

pub fn hash_file(path: &Path) -> Result<(String, u64)> {
    let mut f = File::open(path)
        .with_context(|| format!("Failed to open file for hashing: {}", path.display()))?;
    let mut hasher = blake3::Hasher::new();
    let mut buf = vec![0u8; 256 * 1024];
    let mut total = 0u64;
    loop {
        let n = f.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
        total += n as u64;
    }
    Ok((hasher.finalize().to_hex().to_string(), total))
}

pub fn compress_bytes_zstd(raw: &[u8]) -> Result<Vec<u8>> {
    Ok(zstd::stream::encode_all(raw, 3)?)
}

pub fn decompress_bytes_zstd(compressed: &[u8]) -> Result<Vec<u8>> {
    Ok(zstd::stream::decode_all(compressed)?)
}

/// Build a content-addressed manifest from either a single file or a directory tree.
/// Returns `(manifest, hash_to_local_path_map, entry_rel_path)`.
pub fn build_manifest_for_input(
    input_path: &Path,
    sync_dir: Option<&Path>,
) -> Result<(Vec<ManifestEntry>, std::collections::HashMap<String, PathBuf>, String)> {
    let mut manifest = Vec::new();
    let mut hash_map = std::collections::HashMap::new();

    if let Some(dir) = sync_dir {
        let dir_canon = fs::canonicalize(dir)?;
        let input_canon = fs::canonicalize(input_path)?;
        let rel_entry = input_canon
            .strip_prefix(&dir_canon)
            .with_context(|| {
                format!(
                    "Input file {} must be inside --sync-dir {}",
                    input_path.display(),
                    dir.display()
                )
            })?
            .to_string_lossy()
            .replace('\\', "/");

        for entry in WalkDir::new(&dir_canon).into_iter().flatten() {
            if !entry.file_type().is_file() {
                continue;
            }
            let p = entry.path();
            let rel = p
                .strip_prefix(&dir_canon)?
                .to_string_lossy()
                .replace('\\', "/");
            // Skip common noisy/huge non-render dirs
            if rel.starts_with(".git/") || rel.starts_with("target/") || rel.starts_with("node_modules/") {
                continue;
            }
            let (hash, size) = hash_file(p)?;
            hash_map.entry(hash.clone()).or_insert_with(|| p.to_path_buf());
            manifest.push(ManifestEntry {
                rel_path: rel,
                blake3: hash,
                size,
            });
        }
        return Ok((manifest, hash_map, rel_entry));
    }

    if input_path.is_file() {
        let filename = input_path
            .file_name()
            .and_then(|s| s.to_str())
            .context("Input file has no valid filename")?
            .to_string();
        let (hash, size) = hash_file(input_path)?;
        hash_map.insert(hash.clone(), input_path.to_path_buf());
        manifest.push(ManifestEntry {
            rel_path: filename.clone(),
            blake3: hash,
            size,
        });
        return Ok((manifest, hash_map, filename));
    }

    if input_path.is_dir() {
        let dir_canon = fs::canonicalize(input_path)?;
        for entry in WalkDir::new(&dir_canon).into_iter().flatten() {
            if !entry.file_type().is_file() {
                continue;
            }
            let p = entry.path();
            let rel = p
                .strip_prefix(&dir_canon)?
                .to_string_lossy()
                .replace('\\', "/");
            if rel.starts_with(".git/") || rel.starts_with("target/") {
                continue;
            }
            let (hash, size) = hash_file(p)?;
            hash_map.entry(hash.clone()).or_insert_with(|| p.to_path_buf());
            manifest.push(ManifestEntry {
                rel_path: rel,
                blake3: hash,
                size,
            });
        }
        return Ok((manifest, hash_map, ".".to_string()));
    }

    bail!("Input path does not exist: {}", input_path.display());
}

pub fn validate_hash(hash: &str) -> Result<()> {
    if hash.len() != 64 || !hash.bytes().all(|b| b.is_ascii_hexdigit()) {
        bail!("Invalid BLAKE3 hex hash: {hash}");
    }
    Ok(())
}

/// Prevent path traversal attacks in manifest relative paths.
pub fn sanitize_relative_path(rel: &str) -> Result<PathBuf> {
    let normalized = rel.replace('\\', "/");
    let path = Path::new(&normalized);
    let mut clean = PathBuf::new();
    for comp in path.components() {
        match comp {
            Component::Normal(seg) => clean.push(seg),
            Component::CurDir => {}
            Component::ParentDir | Component::RootDir | Component::Prefix(_) => {
                bail!("Unsafe manifest relative path rejected: {rel}");
            }
        }
    }
    if clean.as_os_str().is_empty() {
        bail!("Empty manifest relative path rejected");
    }
    Ok(clean)
}
