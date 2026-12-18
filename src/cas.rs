use std::collections::{HashMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::SystemTime;

use anyhow::{bail, Context, Result};
use walkdir::WalkDir;

use crate::protocol::ManifestEntry;

pub const BLOB_STREAM_CHUNK_SIZE: usize = 2 * 1024 * 1024; // 2 MiB chunks
pub const MAX_SINGLE_ARTIFACT_BYTES: u64 = 16 * 1024 * 1024 * 1024; // 16 GiB ceiling per rendered artifact

#[derive(Debug, Clone)]
pub struct CasStore {
    root: PathBuf,
    max_bytes: u64,
    cached_bytes: Arc<AtomicU64>,
}

impl CasStore {
    pub fn new(root: PathBuf, max_bytes: u64) -> Result<Self> {
        fs::create_dir_all(&root)
            .with_context(|| format!("Failed to create CAS directory {}", root.display()))?;
        let initial = scan_blob_bytes(&root);
        Ok(Self {
            root,
            max_bytes,
            cached_bytes: Arc::new(AtomicU64::new(initial)),
        })
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    pub fn max_bytes(&self) -> u64 {
        self.max_bytes
    }

    pub fn blob_path(&self, hash: &str) -> Result<PathBuf> {
        validate_hash(hash)?;
        Ok(self.root.join(&hash[..2]).join(hash))
    }

    pub fn has_blob(&self, hash: &str) -> bool {
        self.blob_path(hash).map(|p| p.is_file()).unwrap_or(false)
    }

    /// O(N) missing hash check using HashSet deduplication.
    pub fn missing_hashes(&self, hashes: &[String]) -> Vec<String> {
        let mut seen = HashSet::with_capacity(hashes.len());
        let mut missing = Vec::new();
        for h in hashes {
            if seen.insert(h.as_str()) && !self.has_blob(h) {
                missing.push(h.clone());
            }
        }
        missing
    }

    /// Store raw bytes into CAS, verifying BLAKE3 digest if `expected_hash` is given.
    pub fn put_bytes(&self, data: &[u8], expected_hash: Option<&str>) -> Result<String> {
        let actual = blake3::hash(data).to_hex().to_string();
        if let Some(exp) = expected_hash {
            if !actual.eq_ignore_ascii_case(exp) {
                bail!("CAS integrity mismatch: expected {exp}, got {actual}");
            }
        }
        let target = self.blob_path(&actual)?;
        if target.is_file() {
            touch_mtime(&target);
            return Ok(actual);
        }
        if let Some(parent) = target.parent() {
            fs::create_dir_all(parent)?;
        }
        let tmp = target.with_extension(format!("tmp-{}", uuid::Uuid::new_v4()));
        fs::write(&tmp, data)?;
        finalize_blob_file(&tmp, &target, data.len() as u64, &self.cached_bytes)?;
        Ok(actual)
    }

    /// Store a file from disk into CAS.
    pub fn put_file(&self, src: &Path) -> Result<(String, u64)> {
        let (hash, size) = hash_file(src)?;
        let target = self.blob_path(&hash)?;
        if target.is_file() {
            touch_mtime(&target);
            return Ok((hash, size));
        }
        if let Some(parent) = target.parent() {
            fs::create_dir_all(parent)?;
        }
        let tmp = target.with_extension(format!("tmp-{}", uuid::Uuid::new_v4()));
        fs::copy(src, &tmp)?;
        finalize_blob_file(&tmp, &target, size, &self.cached_bytes)?;
        Ok((hash, size))
    }

    /// Materialize a project manifest into `dest_dir`.
    /// When `allow_hardlink` is true, links read-only CAS blobs in O(1) (copy fallback across volumes).
    /// When `allow_hardlink` is false (e.g. CustomCommand that may edit inputs in place), copies to avoid CAS mutation.
    /// Touches blob mtime on access for true LRU eviction.
    pub fn materialize_manifest(
        &self,
        manifest: &[ManifestEntry],
        dest_dir: &Path,
        allow_hardlink: bool,
    ) -> Result<()> {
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
            touch_mtime(&src);
            if dst.exists() {
                clear_readonly(&dst);
                let _ = fs::remove_file(&dst);
            }
            if allow_hardlink && fs::hard_link(&src, &dst).is_ok() {
                continue;
            }
            fs::copy(&src, &dst).with_context(|| {
                format!(
                    "Failed to materialize {} -> {}",
                    src.display(),
                    dst.display()
                )
            })?;
            // Copied workspace files should be writable for tools that need write access
            clear_readonly(&dst);
        }
        Ok(())
    }

    /// O(1) cached total bytes of committed CAS blobs.
    pub fn total_bytes(&self) -> u64 {
        self.cached_bytes.load(Ordering::Relaxed)
    }

    /// Evict least-recently-used committed blobs (ignoring `.part-*` / `.tmp-*` active uploads!)
    /// until total CAS size <= `max_bytes`.
    pub fn enforce_lru_limit(&self) -> Result<u64> {
        let mut files: Vec<(PathBuf, u64, SystemTime)> = Vec::new();
        let mut total = 0u64;
        for entry in WalkDir::new(&self.root).into_iter().flatten() {
            if !entry.file_type().is_file() {
                continue;
            }
            // Strictly skip active `.part-*` / `.tmp-*` files — only evict committed 64-hex blobs!
            let Some(fname) = entry.file_name().to_str() else {
                continue;
            };
            if !is_valid_hash_str(fname) {
                continue;
            }
            if let Ok(meta) = entry.metadata() {
                let len = meta.len();
                let mtime = meta.modified().unwrap_or(SystemTime::UNIX_EPOCH);
                total = total.saturating_add(len);
                files.push((entry.into_path(), len, mtime));
            }
        }

        self.cached_bytes.store(total, Ordering::Relaxed);
        if total <= self.max_bytes {
            return Ok(0);
        }

        // Least recently used (oldest mtime) first
        files.sort_by_key(|(_, _, mtime)| *mtime);
        let mut freed = 0u64;
        for (path, len, _) in files {
            if total.saturating_sub(freed) <= self.max_bytes {
                break;
            }
            clear_readonly(&path);
            if fs::remove_file(&path).is_ok() {
                freed = freed.saturating_add(len);
            }
        }
        self.cached_bytes
            .store(total.saturating_sub(freed), Ordering::Relaxed);
        Ok(freed)
    }
}

fn scan_blob_bytes(root: &Path) -> u64 {
    let mut total = 0u64;
    for entry in WalkDir::new(root).into_iter().flatten() {
        if !entry.file_type().is_file() {
            continue;
        }
        if entry
            .file_name()
            .to_str()
            .map(is_valid_hash_str)
            .unwrap_or(false)
        {
            if let Ok(meta) = entry.metadata() {
                total = total.saturating_add(meta.len());
            }
        }
    }
    total
}

fn finalize_blob_file(
    tmp: &Path,
    target: &Path,
    size: u64,
    cached_bytes: &AtomicU64,
) -> Result<()> {
    // Mark blob read-only so hardlinked workspaces cannot silently poison cached content
    if let Ok(meta) = fs::metadata(tmp) {
        let mut perms = meta.permissions();
        perms.set_readonly(true);
        let _ = fs::set_permissions(tmp, perms);
    }
    if target.is_file() {
        clear_readonly(tmp);
        let _ = fs::remove_file(tmp);
        touch_mtime(target);
        return Ok(());
    }
    if fs::rename(tmp, target).is_err() {
        if target.is_file() {
            clear_readonly(tmp);
            let _ = fs::remove_file(tmp);
            return Ok(());
        }
        fs::copy(tmp, target)?;
        if let Ok(meta) = fs::metadata(target) {
            let mut perms = meta.permissions();
            perms.set_readonly(true);
            let _ = fs::set_permissions(target, perms);
        }
        clear_readonly(tmp);
        let _ = fs::remove_file(tmp);
    }
    cached_bytes.fetch_add(size, Ordering::Relaxed);
    Ok(())
}

fn clear_readonly(path: &Path) {
    if let Ok(meta) = fs::metadata(path) {
        let mut perms = meta.permissions();
        if perms.readonly() {
            perms.set_readonly(false);
            let _ = fs::set_permissions(path, perms);
        }
    }
}

fn touch_mtime(path: &Path) {
    // On Windows updating modified timestamp requires write handle (temporarily clear readonly if needed)
    let was_ro = fs::metadata(path)
        .map(|m| m.permissions().readonly())
        .unwrap_or(false);
    if was_ro {
        clear_readonly(path);
    }
    if let Ok(f) = OpenOptions::new().write(true).open(path) {
        let _ = f.set_modified(SystemTime::now());
    }
    if was_ro {
        if let Ok(meta) = fs::metadata(path) {
            let mut perms = meta.permissions();
            perms.set_readonly(true);
            let _ = fs::set_permissions(path, perms);
        }
    }
}

/// Sink writer that enforces a strict upper byte limit (stopping zstd decompression bombs)
/// while computing a single-pass BLAKE3 digest on every written byte.
struct LimitedHashWriter {
    file: File,
    hasher: blake3::Hasher,
    written: u64,
    max_bytes: u64,
}

impl Write for LimitedHashWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let next = self.written.saturating_add(buf.len() as u64);
        if next > self.max_bytes {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "Decompressed stream exceeded limit ({next} > {} bytes)",
                    self.max_bytes
                ),
            ));
        }
        let n = self.file.write(buf)?;
        self.hasher.update(&buf[..n]);
        self.written += n as u64;
        Ok(n)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.file.flush()
    }
}

/// Streaming zstd blob writer for CAS uploads with strict raw_size / bomb limit and single-pass BLAKE3 verification.
pub struct StreamingBlobReceiver {
    store: CasStore,
    expected_hash: String,
    expected_raw_size: u64,
    tmp_path: PathBuf,
    decoder: Option<zstd::stream::write::Decoder<'static, LimitedHashWriter>>,
}

impl StreamingBlobReceiver {
    pub fn start(store: CasStore, expected_hash: String, expected_raw_size: u64) -> Result<Self> {
        validate_hash(&expected_hash)?;
        let cap = store.max_bytes().max(64 * 1024 * 1024);
        if expected_raw_size > cap {
            bail!(
                "Blob {} raw_size ({expected_raw_size} B) exceeds CAS quota ({cap} B)",
                expected_hash
            );
        }
        let target = store.blob_path(&expected_hash)?;
        if let Some(parent) = target.parent() {
            fs::create_dir_all(parent)?;
        }
        let tmp_path = target.with_extension(format!("part-{}", uuid::Uuid::new_v4()));
        let file = File::create(&tmp_path)?;
        let sink = LimitedHashWriter {
            file,
            hasher: blake3::Hasher::new(),
            written: 0,
            max_bytes: expected_raw_size,
        };
        let decoder = zstd::stream::write::Decoder::new(sink)?;
        Ok(Self {
            store,
            expected_hash,
            expected_raw_size,
            tmp_path,
            decoder: Some(decoder),
        })
    }

    pub fn write_zstd_chunk(&mut self, zstd_chunk: &[u8]) -> Result<()> {
        let dec = self
            .decoder
            .as_mut()
            .context("StreamingBlobReceiver already finalized")?;
        dec.write_all(zstd_chunk)?;
        Ok(())
    }

    pub fn finish(mut self) -> Result<u64> {
        let mut dec = self
            .decoder
            .take()
            .context("StreamingBlobReceiver already finalized")?;
        dec.flush()?;
        let mut sink = dec.into_inner();
        sink.flush()?;
        let actual_hash = sink.hasher.finalize().to_hex().to_string();
        let written = sink.written;
        drop(sink);

        if written != self.expected_raw_size {
            let _ = fs::remove_file(&self.tmp_path);
            bail!(
                "Streamed blob size mismatch: declared {}, got {written}",
                self.expected_raw_size
            );
        }
        if !actual_hash.eq_ignore_ascii_case(&self.expected_hash) {
            let _ = fs::remove_file(&self.tmp_path);
            bail!(
                "Streamed blob hash mismatch: expected {}, got {actual_hash}",
                self.expected_hash
            );
        }

        let target = self.store.blob_path(&self.expected_hash)?;
        finalize_blob_file(&self.tmp_path, &target, written, &self.store.cached_bytes)?;
        let _ = self.store.enforce_lru_limit();
        Ok(written)
    }
}

impl Drop for StreamingBlobReceiver {
    fn drop(&mut self) {
        if self.decoder.is_some() {
            // Aborted / failed before finish(): clean up partial file immediately
            drop(self.decoder.take());
            let _ = fs::remove_file(&self.tmp_path);
        }
    }
}

/// Streaming zstd artifact receiver (Host -> Client) supporting arbitrarily large 4K/8K EXR outputs
/// with strict path sanitization, size bomb caps, and single-pass BLAKE3 verification.
pub struct StreamingArtifactReceiver {
    dest_path: PathBuf,
    tmp_path: PathBuf,
    expected_hash: String,
    expected_raw_size: u64,
    decoder: Option<zstd::stream::write::Decoder<'static, LimitedHashWriter>>,
}

impl StreamingArtifactReceiver {
    pub fn start(
        dest_dir: &Path,
        filename: &str,
        expected_hash: String,
        expected_raw_size: u64,
    ) -> Result<Self> {
        validate_hash(&expected_hash)?;
        if expected_raw_size > MAX_SINGLE_ARTIFACT_BYTES {
            bail!(
                "Artifact {filename} raw_size ({expected_raw_size} B) exceeds maximum limit"
            );
        }
        let safe_name = sanitize_filename(filename)?;
        fs::create_dir_all(dest_dir)?;
        let dest_path = dest_dir.join(&safe_name);
        let tmp_path = dest_dir.join(format!(".part-{}-{safe_name}", uuid::Uuid::new_v4()));
        let file = File::create(&tmp_path)?;
        let sink = LimitedHashWriter {
            file,
            hasher: blake3::Hasher::new(),
            written: 0,
            max_bytes: expected_raw_size,
        };
        let decoder = zstd::stream::write::Decoder::new(sink)?;
        Ok(Self {
            dest_path,
            tmp_path,
            expected_hash,
            expected_raw_size,
            decoder: Some(decoder),
        })
    }

    pub fn write_zstd_chunk(&mut self, zstd_chunk: &[u8]) -> Result<()> {
        let dec = self
            .decoder
            .as_mut()
            .context("StreamingArtifactReceiver already finalized")?;
        dec.write_all(zstd_chunk)?;
        Ok(())
    }

    pub fn finish(mut self) -> Result<PathBuf> {
        let mut dec = self
            .decoder
            .take()
            .context("StreamingArtifactReceiver already finalized")?;
        dec.flush()?;
        let mut sink = dec.into_inner();
        sink.flush()?;
        let actual_hash = sink.hasher.finalize().to_hex().to_string();
        let written = sink.written;
        drop(sink);

        if written != self.expected_raw_size {
            let _ = fs::remove_file(&self.tmp_path);
            bail!(
                "Artifact size mismatch for {}: expected {}, got {written}",
                self.dest_path.display(),
                self.expected_raw_size
            );
        }
        if !actual_hash.eq_ignore_ascii_case(&self.expected_hash) {
            let _ = fs::remove_file(&self.tmp_path);
            bail!(
                "Artifact BLAKE3 integrity mismatch for {}: expected {}, got {actual_hash}",
                self.dest_path.display(),
                self.expected_hash
            );
        }

        if self.dest_path.exists() {
            let _ = fs::remove_file(&self.dest_path);
        }
        if fs::rename(&self.tmp_path, &self.dest_path).is_err() {
            fs::copy(&self.tmp_path, &self.dest_path)?;
            let _ = fs::remove_file(&self.tmp_path);
        }
        Ok(self.dest_path.clone())
    }
}

impl Drop for StreamingArtifactReceiver {
    fn drop(&mut self) {
        if self.decoder.is_some() {
            drop(self.decoder.take());
            let _ = fs::remove_file(&self.tmp_path);
        }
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

/// Bounded zstd decompression immune to decompression bombs.
pub fn decompress_bytes_zstd_limited(compressed: &[u8], max_raw_bytes: u64) -> Result<Vec<u8>> {
    let decoder = zstd::stream::read::Decoder::new(compressed)?;
    let mut limited = decoder.take(max_raw_bytes.saturating_add(1));
    let mut out = Vec::new();
    limited.read_to_end(&mut out)?;
    if (out.len() as u64) > max_raw_bytes {
        bail!("Decompressed zstd payload exceeded limit of {max_raw_bytes} bytes");
    }
    Ok(out)
}

fn should_skip_manifest_rel(rel: &str) -> bool {
    rel.starts_with(".git/")
        || rel.starts_with("target/")
        || rel.starts_with("node_modules/")
        || rel.starts_with(".hyperframes/artifacts/")
        || rel.starts_with(".hyperframes/cache/")
        || rel.starts_with("renders/")
        || rel.contains("/node_modules/")
        || rel.contains("/.git/")
}
pub fn build_manifest_for_input(
    input_path: &Path,
    sync_dir: Option<&Path>,
) -> Result<(Vec<ManifestEntry>, HashMap<String, PathBuf>, String)> {
    let mut manifest = Vec::new();
    let mut hash_map = HashMap::new();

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
            if should_skip_manifest_rel(&rel) {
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
            if should_skip_manifest_rel(&rel) {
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

pub fn is_valid_hash_str(hash: &str) -> bool {
    hash.len() == 64 && hash.bytes().all(|b| b.is_ascii_hexdigit())
}

pub fn validate_hash(hash: &str) -> Result<()> {
    if !is_valid_hash_str(hash) {
        bail!("Invalid BLAKE3 hex hash: {hash}");
    }
    Ok(())
}

/// Strictly validate job_id / task_id tokens used to construct temporary work directory names.
pub fn sanitize_id(id: &str) -> Result<&str> {
    if id.is_empty()
        || id.len() > 128
        || !id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
    {
        bail!("Invalid identifier rejected (allowed [a-zA-Z0-9_-], 1..=128): {id}");
    }
    Ok(id)
}

/// Strictly validate a single output filename (no path separators, traversal, drive letters, or NUL).
pub fn sanitize_filename(name: &str) -> Result<String> {
    if name.is_empty()
        || name.len() > 255
        || name.contains('/')
        || name.contains('\\')
        || name.contains(':')
        || name.contains('\0')
        || name == "."
        || name == ".."
    {
        bail!("Unsafe filename rejected: {name}");
    }
    let p = Path::new(name);
    let mut comps = p.components();
    match (comps.next(), comps.next()) {
        (Some(Component::Normal(seg)), None) => Ok(seg.to_string_lossy().to_string()),
        _ => bail!("Unsafe filename rejected: {name}"),
    }
}

/// Prevent path traversal attacks in manifest and task relative paths.
pub fn sanitize_relative_path(rel: &str) -> Result<PathBuf> {
    if rel.contains('\0') {
        bail!("NUL byte in relative path rejected");
    }
    // Reject Windows drive letter prefixes even on Linux
    if rel.len() >= 2 && rel.as_bytes()[1] == b':' {
        bail!("Drive-letter path rejected: {rel}");
    }
    let normalized = rel.replace('\\', "/");
    let path = Path::new(&normalized);
    let mut clean = PathBuf::new();
    for comp in path.components() {
        match comp {
            Component::Normal(seg) => clean.push(seg),
            Component::CurDir => {}
            Component::ParentDir | Component::RootDir | Component::Prefix(_) => {
                bail!("Unsafe relative path rejected: {rel}");
            }
        }
    }
    if clean.as_os_str().is_empty() {
        bail!("Empty relative path rejected");
    }
    Ok(clean)
}
