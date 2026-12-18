use std::collections::{HashMap, HashSet};
use std::fs::{self, File};
use std::io::{self, Read, Write};
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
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
    commits: Arc<Mutex<()>>,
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
            commits: Arc::default(),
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
        let hash = hash.to_ascii_lowercase();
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
        let mut tmp =
            tempfile::NamedTempFile::new_in(target.parent().context("Missing CAS directory")?)?;
        tmp.write_all(data)?;
        self.commit_blob(tmp.into_temp_path(), &target, data.len() as u64)?;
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
        let mut tmp =
            tempfile::NamedTempFile::new_in(target.parent().context("Missing CAS directory")?)?;
        io::copy(&mut File::open(src)?, &mut tmp)?;
        if hash_file(tmp.path())? != (hash.clone(), size) {
            bail!("Input changed while caching {}", src.display());
        }
        self.commit_blob(tmp.into_temp_path(), &target, size)?;
        Ok((hash, size))
    }

    fn commit_blob(&self, tmp: tempfile::TempPath, target: &Path, size: u64) -> Result<()> {
        let _guard = self
            .commits
            .lock()
            .map_err(|_| anyhow::anyhow!("CAS lock poisoned"))?;
        if target.is_file() {
            touch_mtime(target);
            return Ok(());
        }
        #[cfg(not(windows))]
        mark_read_only(&tmp)?;
        if let Err(e) = tmp.persist_noclobber(target) {
            clear_readonly(&e.path);
            if target.is_file() {
                return Ok(());
            }
            return Err(e.error.into());
        }
        // tempfile resets Windows attributes to NORMAL during persist_noclobber.
        #[cfg(windows)]
        if let Err(e) = mark_read_only(target) {
            let _ = fs::remove_file(target);
            return Err(e);
        }
        self.cached_bytes.fetch_add(size, Ordering::Relaxed);
        Ok(())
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
            if dst.try_exists()? {
                // Refuse conflicting manifest entries without modifying the source hardlink.
                bail!("Duplicate workspace file {}", dst.display());
            }
            if allow_hardlink {
                let _guard = self
                    .commits
                    .lock()
                    .map_err(|_| anyhow::anyhow!("CAS lock poisoned"))?;
                mark_read_only(&src)?;
                if fs::hard_link(&src, &dst).is_ok() {
                    continue;
                }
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
        let _guard = self
            .commits
            .lock()
            .map_err(|_| anyhow::anyhow!("CAS lock poisoned"))?;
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

fn mark_read_only(path: &Path) -> Result<()> {
    let mut perms = fs::metadata(path)?.permissions();
    if !perms.readonly() {
        perms.set_readonly(true);
        fs::set_permissions(path, perms)?;
    }
    Ok(())
}

fn clear_readonly(path: &Path) {
    if let Ok(meta) = fs::metadata(path) {
        let mut perms = meta.permissions();
        if perms.readonly() {
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                perms.set_mode(perms.mode() | 0o200);
            }
            #[cfg(windows)]
            {
                // Windows uses a file attribute, not Unix mode bits.
                #[allow(clippy::permissions_set_readonly_false)]
                perms.set_readonly(false);
            }
            let _ = fs::set_permissions(path, perms);
        }
    }
}

fn touch_mtime(path: &Path) {
    // Never make the contents of a hardlinked blob writable to refresh the LRU timestamp.
    #[cfg(windows)]
    let file = {
        use std::os::windows::fs::OpenOptionsExt;
        const FILE_WRITE_ATTRIBUTES: u32 = 0x100;
        File::options()
            .access_mode(FILE_WRITE_ATTRIBUTES)
            .open(path)
    };
    #[cfg(not(windows))]
    let file = File::open(path);
    if let Ok(file) = file {
        let _ = file.set_modified(SystemTime::now());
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
    decoder: Option<zstd::stream::write::Decoder<'static, LimitedHashWriter>>,
    tmp_path: tempfile::TempPath,
}

impl StreamingBlobReceiver {
    pub fn start(store: CasStore, expected_hash: String, expected_raw_size: u64) -> Result<Self> {
        validate_hash(&expected_hash)?;
        let cap = store.max_bytes();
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
        let (file, tmp_path) = tempfile::Builder::new()
            .prefix("blob.part-")
            .tempfile_in(target.parent().context("Missing CAS directory")?)?
            .into_parts();
        let sink = LimitedHashWriter {
            file,
            hasher: blake3::Hasher::new(),
            written: 0,
            max_bytes: expected_raw_size,
        };
        let mut decoder = zstd::stream::write::Decoder::new(sink)?;
        decoder.window_log_max(27)?;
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
            bail!(
                "Streamed blob size mismatch: declared {}, got {written}",
                self.expected_raw_size
            );
        }
        if !actual_hash.eq_ignore_ascii_case(&self.expected_hash) {
            bail!(
                "Streamed blob hash mismatch: expected {}, got {actual_hash}",
                self.expected_hash
            );
        }

        let target = self.store.blob_path(&self.expected_hash)?;
        self.store.commit_blob(self.tmp_path, &target, written)?;
        if self.store.total_bytes() > self.store.max_bytes() {
            self.store.enforce_lru_limit()?;
        }
        Ok(written)
    }
}

/// Streaming zstd artifact receiver (Host -> Client) supporting arbitrarily large 4K/8K EXR outputs
/// with strict path sanitization, size bomb caps, and single-pass BLAKE3 verification.
pub struct StreamingArtifactReceiver {
    dest_path: PathBuf,
    expected_hash: String,
    expected_raw_size: u64,
    decoder: Option<zstd::stream::write::Decoder<'static, LimitedHashWriter>>,
    tmp_path: tempfile::TempPath,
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
            bail!("Artifact {filename} raw_size ({expected_raw_size} B) exceeds maximum limit");
        }
        let safe_name = sanitize_filename(filename)?;
        fs::create_dir_all(dest_dir)?;
        let dest_path = dest_dir.join(&safe_name);
        let (file, tmp_path) = tempfile::Builder::new()
            .prefix(".part-")
            .tempfile_in(dest_dir)?
            .into_parts();
        let sink = LimitedHashWriter {
            file,
            hasher: blake3::Hasher::new(),
            written: 0,
            max_bytes: expected_raw_size,
        };
        let mut decoder = zstd::stream::write::Decoder::new(sink)?;
        decoder.window_log_max(27)?;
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
            bail!(
                "Artifact size mismatch for {}: expected {}, got {written}",
                self.dest_path.display(),
                self.expected_raw_size
            );
        }
        if !actual_hash.eq_ignore_ascii_case(&self.expected_hash) {
            bail!(
                "Artifact BLAKE3 integrity mismatch for {}: expected {}, got {actual_hash}",
                self.dest_path.display(),
                self.expected_hash
            );
        }

        self.tmp_path.persist(&self.dest_path)?;
        Ok(self.dest_path)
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
    let mut decoder = zstd::stream::read::Decoder::new(compressed)?;
    decoder.window_log_max(27)?;
    let mut limited = decoder.take(max_raw_bytes.saturating_add(1));
    let mut out = Vec::new();
    limited.read_to_end(&mut out)?;
    if (out.len() as u64) > max_raw_bytes {
        bail!("Decompressed zstd payload exceeded limit of {max_raw_bytes} bytes");
    }
    Ok(out)
}

/// Exclude generated data and local pairing credentials at every depth.
pub(crate) fn skip_project_entry(name: &str, parent: Option<&Path>) -> bool {
    let name = name.to_ascii_lowercase();
    matches!(
        name.as_str(),
        ".git" | "target" | "node_modules" | "renders" | "holy-renders" | "host.json"
    ) || name.starts_with(".holy-stage-")
        || name.ends_with(".cluster.json")
        || name.ends_with(".holy-render.bak")
        || name.ends_with(".holy-render.uninstall.bak")
        || (name.starts_with("holy-render-agent-kit") && name.ends_with(".zip"))
        || (matches!(name.as_str(), "artifacts" | "cache")
            && parent
                .and_then(Path::file_name)
                .is_some_and(|p| p == ".hyperframes"))
}

pub fn build_manifest_for_input(
    input_path: &Path,
    sync_dir: Option<&Path>,
) -> Result<(Vec<ManifestEntry>, HashMap<String, PathBuf>, String)> {
    build_project_manifest(input_path, sync_dir, None)
}

pub(crate) fn build_project_manifest(
    input_path: &Path,
    sync_dir: Option<&Path>,
    output_dir: Option<&Path>,
) -> Result<(Vec<ManifestEntry>, HashMap<String, PathBuf>, String)> {
    let mut manifest = Vec::new();
    let mut hash_map = HashMap::new();
    let input = fs::canonicalize(input_path)
        .with_context(|| format!("Cannot open input {}", input_path.display()))?;

    if sync_dir.is_none() && input.is_file() {
        let filename = sanitize_filename(
            input_path
                .file_name()
                .and_then(|s| s.to_str())
                .context("Input file has no valid filename")?,
        )?;
        let (hash, size) = hash_file(&input)?;
        hash_map.insert(hash.clone(), input);
        manifest.push(ManifestEntry {
            rel_path: filename.clone(),
            blake3: hash,
            size,
        });
        return Ok((manifest, hash_map, filename));
    }

    let root = fs::canonicalize(sync_dir.unwrap_or(input_path))?;
    if !root.is_dir() {
        bail!("Project root must be a directory: {}", root.display());
    }
    let relative = input.strip_prefix(&root).with_context(|| {
        format!(
            "Input {} must be inside --sync-dir {}",
            input.display(),
            root.display()
        )
    })?;
    let entry_rel = if relative.as_os_str().is_empty() {
        ".".to_owned()
    } else {
        relative
            .to_str()
            .context("Input path is not UTF-8")?
            .replace('\\', "/")
    };
    let excluded = output_dir
        .and_then(|p| fs::canonicalize(p).ok())
        .filter(|p| p.starts_with(&root) && !input.starts_with(p));
    let entries = WalkDir::new(&root).into_iter().filter_entry(|e| {
        e.depth() == 0
            || (excluded.as_deref() != Some(e.path())
                && !skip_project_entry(&e.file_name().to_string_lossy(), e.path().parent()))
    });
    let mut found = false;
    for entry in entries {
        let entry = entry?;
        let path = entry.path();
        found |= path == input;
        if !entry.file_type().is_file() {
            continue;
        }
        let rel = path
            .strip_prefix(&root)?
            .to_str()
            .context("Project path is not UTF-8")?
            .replace('\\', "/");
        sanitize_relative_path(&rel)?;
        let (hash, size) = hash_file(path)?;
        hash_map
            .entry(hash.clone())
            .or_insert_with(|| path.to_path_buf());
        manifest.push(ManifestEntry {
            rel_path: rel,
            blake3: hash,
            size,
        });
    }
    if !found {
        bail!("Input {entry_rel} is excluded from project synchronization");
    }
    Ok((manifest, hash_map, entry_rel))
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

fn is_reserved_device_name(name: &str) -> bool {
    let stem = name
        .split('.')
        .next()
        .unwrap_or("")
        .trim_end()
        .to_ascii_uppercase();
    matches!(
        stem.as_str(),
        "AUX" | "NUL" | "CON" | "PRN" | "CONIN$" | "CONOUT$"
    ) || stem
        .strip_prefix("COM")
        .or_else(|| stem.strip_prefix("LPT"))
        .is_some_and(|n| {
            matches!(
                n,
                "1" | "2" | "3" | "4" | "5" | "6" | "7" | "8" | "9" | "¹" | "²" | "³"
            )
        })
}

/// Strictly validate a single output filename (no path separators, traversal, drive letters, or NUL).
pub fn sanitize_filename(name: &str) -> Result<String> {
    if name.is_empty()
        || name.len() > 255
        || name.contains('/')
        || name.contains('\\')
        || name.contains(':')
        || name.chars().any(char::is_control)
        || name.ends_with(['.', ' '])
        || is_reserved_device_name(name)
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
            Component::Normal(seg) => clean.push(sanitize_filename(
                seg.to_str().context("Invalid path component")?,
            )?),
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
