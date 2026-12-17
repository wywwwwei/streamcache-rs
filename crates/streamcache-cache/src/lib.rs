use std::collections::{BTreeMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use bytes::Bytes;
use parking_lot::RwLock;
use streamcache_core::{
    now_ms, ByteRange, CacheItem, Config, HeaderMap, RangeSet, SegmentItem, StreamCacheError,
    UnitMeta, STORED_RESPONSE_HEADERS, UNIT_META_SCHEMA_VERSION,
};
use url::Url;

/// Default chunk size for `FileSource` reads (256 KiB).
pub const FILE_READ_CHUNK_SIZE: usize = 256 * 1024;

#[derive(Debug)]
struct UnitEntry {
    meta: UnitMeta,
    range_set: RangeSet,
    working_count: usize,
    dirty: bool,
}

impl UnitEntry {
    fn from_meta(mut meta: UnitMeta) -> Self {
        let range_set = rebuild_range_set(&mut meta.items);
        Self {
            meta,
            range_set,
            working_count: 0,
            dirty: false,
        }
    }

    fn cached_bytes(&self) -> u64 {
        self.meta.items.iter().map(|i| i.len).sum()
    }

    fn last_item_created_at_ms(&self) -> u64 {
        self.meta
            .items
            .iter()
            .map(|i| i.created_at_ms)
            .max()
            .unwrap_or(self.meta.updated_at_ms)
    }

    fn is_complete(&self) -> bool {
        let Some(total) = self.meta.total_length else {
            return false;
        };
        if total == 0 {
            return true;
        }
        self.range_set.covers(ByteRange {
            start: 0,
            end: total - 1,
        })
    }

    fn to_cache_item(&self, units_dir: &Path) -> CacheItem {
        let complete = self.is_complete();
        let complete_file_path = self.complete_file_path(units_dir);
        CacheItem {
            key: self.meta.key.clone(),
            original_url: self.meta.original_url.clone(),
            total_len: self.meta.total_length,
            cached_len: self.range_set.cached_len(),
            valid_ranges: self
                .range_set
                .as_slice()
                .iter()
                .map(|r| (r.start, r.end))
                .collect(),
            complete,
            complete_file_path,
        }
    }

    fn complete_file_path(&self, units_dir: &Path) -> Option<PathBuf> {
        let unit_dir = units_dir.join(&self.meta.key);
        if let Some(ref cf) = self.meta.complete_file {
            let p = unit_dir.join(cf);
            if p.exists() {
                return Some(p);
            }
        }
        let total = self.meta.total_length?;
        if self.meta.items.len() == 1 {
            let item = &self.meta.items[0];
            if item.offset == 0 && item.len == total {
                let p = unit_dir.join(&item.file);
                if p.exists() {
                    return Some(p);
                }
            }
        }
        None
    }
}

/// Snapshot of a unit's metadata and cached intervals for planning.
#[derive(Debug, Clone)]
pub struct UnitSnapshot {
    pub key: String,
    pub original_url: String,
    pub total_length: Option<u64>,
    pub headers: HeaderMap,
    pub range_set: RangeSet,
    pub complete_file: Option<PathBuf>,
}

/// RAII guard keeping `working_count > 0` for a unit so it cannot be evicted
/// or deleted while actively read or written.
pub struct WorkingGuard {
    store: Arc<CacheStore>,
    key: String,
}

impl Drop for WorkingGuard {
    fn drop(&mut self) {
        let mut units = self.store.units.write();
        if let Some(entry) = units.get_mut(&self.key) {
            entry.working_count = entry.working_count.saturating_sub(1);
        }
    }
}

/// Thread-safe sparse segment disk cache with atomic metadata persistence,
/// crash recovery, LRU eviction, and optional complete-file assembly.
pub struct CacheStore {
    cache_dir: PathBuf,
    units_dir: PathBuf,
    max_cache_bytes: AtomicU64,
    fsync_metadata: bool,
    units: RwLock<BTreeMap<String, UnitEntry>>,
}

impl CacheStore {
    /// Open or initialize a cache store at `config.cache_dir`, running crash
    /// recovery on any existing metadata and segment files.
    pub fn open(config: &Config) -> Result<Arc<Self>, StreamCacheError> {
        let cache_dir = config.cache_dir.clone();
        let units_dir = cache_dir.join("units");
        let tmp_dir = cache_dir.join("tmp");

        fs::create_dir_all(&units_dir)?;
        fs::create_dir_all(&tmp_dir)?;

        // 1. Clean tmp/ directory
        if let Ok(entries) = fs::read_dir(&tmp_dir) {
            for entry in entries.flatten() {
                let _ = remove_path_any(&entry.path());
            }
        }

        let mut loaded: BTreeMap<String, UnitEntry> = BTreeMap::new();

        // 2. Scan units/ for *.json and clean stray *.tmp
        if let Ok(entries) = fs::read_dir(&units_dir) {
            for entry in entries.flatten() {
                let path = entry.path();
                let Some(name) = path.file_name().and_then(|s| s.to_str()) else {
                    continue;
                };
                if name == ".corrupt" {
                    continue;
                }
                if name.ends_with(".tmp") {
                    let _ = fs::remove_file(&path);
                    continue;
                }
                if !name.ends_with(".json") || !path.is_file() {
                    continue;
                }
                let key = name.trim_end_matches(".json").to_string();
                match Self::recover_unit(&units_dir, &key, &path) {
                    Ok(mut entry) => {
                        if entry.dirty {
                            let _ =
                                write_meta_atomic(&units_dir, &entry.meta, config.fsync_metadata);
                            entry.dirty = false;
                        }
                        loaded.insert(key, entry);
                    }
                    Err(e) => {
                        tracing::warn!(key = %key, error = %e, "quarantining corrupt unit");
                        let _ = quarantine_unit(&units_dir, &key);
                    }
                }
            }
        }

        Ok(Arc::new(Self {
            cache_dir,
            units_dir,
            max_cache_bytes: AtomicU64::new(config.max_cache_bytes),
            fsync_metadata: config.fsync_metadata,
            units: RwLock::new(loaded),
        }))
    }

    fn recover_unit(
        units_dir: &Path,
        key: &str,
        meta_path: &Path,
    ) -> Result<UnitEntry, StreamCacheError> {
        let raw = fs::read_to_string(meta_path)
            .map_err(|e| StreamCacheError::CorruptCache(format!("read meta: {e}")))?;
        let mut meta: UnitMeta = serde_json::from_str(&raw)
            .map_err(|e| StreamCacheError::CorruptCache(format!("parse meta json: {e}")))?;

        if meta.schema_version != UNIT_META_SCHEMA_VERSION {
            return Err(StreamCacheError::CorruptCache(format!(
                "unsupported schema_version {}",
                meta.schema_version
            )));
        }
        if meta.key != key {
            return Err(StreamCacheError::CorruptCache("meta key mismatch".into()));
        }

        let unit_dir = units_dir.join(key);
        let mut dirty = false;

        // Clean any leftover complete.tmp inside unit_dir
        let complete_tmp = unit_dir.join("complete.tmp");
        if complete_tmp.exists() {
            let _ = fs::remove_file(&complete_tmp);
        }

        // Validate complete_file if present
        if let Some(ref cf) = meta.complete_file {
            if !unit_dir.join(cf).exists() {
                meta.complete_file = None;
                dirty = true;
            }
        }

        // Validate every item against actual file on disk
        let mut valid_items = Vec::with_capacity(meta.items.len());
        let mut referenced_files: HashSet<String> = HashSet::new();
        if let Some(ref cf) = meta.complete_file {
            referenced_files.insert(cf.clone());
        }

        for mut item in meta.items.drain(..) {
            let seg_path = unit_dir.join(&item.file);
            let Ok(md) = fs::metadata(&seg_path) else {
                dirty = true;
                continue;
            };
            let actual_len = md.len();
            let clamped = actual_len.min(item.len);
            if clamped != item.len {
                item.len = clamped;
                item.complete = false;
                dirty = true;
            }
            if item.len == 0 {
                let _ = fs::remove_file(&seg_path);
                dirty = true;
                continue;
            }
            if item.len < item.expected_len && item.complete {
                item.complete = false;
                dirty = true;
            }
            referenced_files.insert(item.file.clone());
            valid_items.push(item);
        }

        // Resolve overlapping intervals (keep newest created_at_ms)
        let before_count = valid_items.len();
        meta.items = resolve_overlaps(valid_items, &unit_dir);
        if meta.items.len() != before_count {
            dirty = true;
        }

        // Remove orphan .seg files
        if let Ok(seg_entries) = fs::read_dir(&unit_dir) {
            for e in seg_entries.flatten() {
                let p = e.path();
                if let Some(fname) = p.file_name().and_then(|s| s.to_str()) {
                    if fname.ends_with(".seg") && !referenced_files.contains(fname) {
                        let _ = fs::remove_file(&p);
                    }
                }
            }
        }

        let mut entry = UnitEntry::from_meta(meta);
        entry.dirty = dirty;
        Ok(entry)
    }

    pub fn cache_dir(&self) -> &Path {
        &self.cache_dir
    }

    pub fn units_dir(&self) -> &Path {
        &self.units_dir
    }

    pub fn max_cache_bytes(&self) -> u64 {
        self.max_cache_bytes.load(Ordering::Relaxed)
    }

    /// Update cache byte limit and immediately evict non-working units if needed.
    pub fn set_max_cache_bytes(&self, bytes: u64) -> Result<(), StreamCacheError> {
        self.max_cache_bytes.store(bytes, Ordering::Relaxed);
        let _ = self.evict_for(0);
        Ok(())
    }

    /// Total bytes across all cached segment items.
    pub fn total_cache_bytes(&self) -> u64 {
        let units = self.units.read();
        units.values().map(|u| u.cached_bytes()).sum()
    }

    /// Acquire a working guard for `key`, creating an empty `UnitMeta` if none exists.
    pub fn acquire_working(self: &Arc<Self>, key: &str, original_url: &Url) -> WorkingGuard {
        let mut units = self.units.write();
        let entry = units.entry(key.to_string()).or_insert_with(|| {
            let now = now_ms();
            UnitEntry::from_meta(UnitMeta {
                schema_version: UNIT_META_SCHEMA_VERSION,
                key: key.to_string(),
                original_url: original_url.to_string(),
                final_url: None,
                total_length: None,
                headers: Vec::new(),
                items: Vec::new(),
                complete_file: None,
                created_at_ms: now,
                updated_at_ms: now,
            })
        });
        entry.working_count += 1;
        WorkingGuard {
            store: Arc::clone(self),
            key: key.to_string(),
        }
    }

    /// Read a snapshot of a unit for range planning.
    pub fn snapshot(&self, key: &str) -> Option<UnitSnapshot> {
        let units = self.units.read();
        let entry = units.get(key)?;
        Some(UnitSnapshot {
            key: entry.meta.key.clone(),
            original_url: entry.meta.original_url.clone(),
            total_length: entry.meta.total_length,
            headers: HeaderMap::from_pairs(entry.meta.headers.clone()),
            range_set: entry.range_set.clone(),
            complete_file: entry.complete_file_path(&self.units_dir),
        })
    }

    /// Record upstream response metadata (`total_length`, `final_url`, whitelisted headers).
    /// Enforces `total_length` immutability once known.
    pub fn update_response_meta(
        &self,
        key: &str,
        total_length: Option<u64>,
        final_url: Option<&Url>,
        headers: &HeaderMap,
    ) -> Result<(), StreamCacheError> {
        let mut units = self.units.write();
        let entry = units
            .get_mut(key)
            .ok_or_else(|| StreamCacheError::Internal(format!("unit {key} not initialized")))?;

        if let (Some(existing), Some(incoming)) = (entry.meta.total_length, total_length) {
            if existing != incoming {
                return Err(StreamCacheError::LengthMismatch {
                    expected: existing,
                    actual: incoming,
                });
            }
        } else if entry.meta.total_length.is_none() && total_length.is_some() {
            entry.meta.total_length = total_length;
            if let Some(t) = total_length {
                let _ = entry.range_set.normalize_total(t);
            }
            entry.dirty = true;
        }

        if let Some(fu) = final_url {
            entry.meta.final_url = Some(fu.to_string());
        }

        // Persist whitelisted headers (lowercase keys)
        let mut stored = Vec::new();
        for (k, v) in headers.iter() {
            let lower = k.to_ascii_lowercase();
            if STORED_RESPONSE_HEADERS.contains(&lower.as_str()) {
                stored.push((lower, v.to_string()));
            }
        }
        if !stored.is_empty() && entry.meta.headers.is_empty() {
            entry.meta.headers = stored;
            entry.dirty = true;
        }

        entry.meta.updated_at_ms = now_ms();
        Ok(())
    }

    /// Ensure capacity for `incoming_len` bytes by evicting oldest idle units
    /// (`working_count == 0`). Returns `Err(StreamCacheError::CacheFull)` if insufficient.
    pub fn evict_for(&self, incoming_len: u64) -> Result<(), StreamCacheError> {
        let max_bytes = self.max_cache_bytes();
        let mut to_delete_dirs = Vec::new();

        {
            let mut units = self.units.write();
            let mut total: u64 = units.values().map(|u| u.cached_bytes()).sum();

            if total.saturating_add(incoming_len) <= max_bytes {
                return Ok(());
            }

            // Collect idle candidates sorted by (last_item_created_at_ms ASC, key ASC)
            let mut candidates: Vec<(u64, String)> = units
                .iter()
                .filter(|(_, u)| u.working_count == 0)
                .map(|(k, u)| (u.last_item_created_at_ms(), k.clone()))
                .collect();
            candidates.sort();

            for (_, key) in candidates {
                if total.saturating_add(incoming_len) <= max_bytes {
                    break;
                }
                if let Some(removed) = units.remove(&key) {
                    total = total.saturating_sub(removed.cached_bytes());
                    to_delete_dirs.push(key);
                }
            }

            if total.saturating_add(incoming_len) > max_bytes {
                // Still clean up whatever we removed from memory
                drop(units);
                for key in to_delete_dirs {
                    let _ = remove_unit_files(&self.units_dir, &key);
                }
                return Err(StreamCacheError::CacheFull);
            }
        }

        for key in to_delete_dirs {
            let _ = remove_unit_files(&self.units_dir, &key);
        }
        Ok(())
    }

    /// Create a new `SegmentWriter` for writing a contiguous segment starting at `offset`.
    pub fn create_segment_writer(
        self: &Arc<Self>,
        key: &str,
        offset: u64,
        expected_len: Option<u64>,
    ) -> Result<SegmentWriter, StreamCacheError> {
        if let Some(exp) = expected_len {
            self.evict_for(exp)?;
        }

        let unit_dir = self.units_dir.join(key);
        fs::create_dir_all(&unit_dir)?;

        let file_name = format!("{offset}.seg");
        let seg_path = unit_dir.join(&file_name);
        let file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(true)
            .open(&seg_path)?;

        Ok(SegmentWriter {
            store: Arc::clone(self),
            key: key.to_string(),
            offset,
            expected_len,
            file_name,
            file: Arc::new(file),
            written: 0,
            finalized: false,
        })
    }

    /// Commit a finished or interrupted segment into unit metadata and flush.
    fn commit_segment(
        &self,
        key: &str,
        offset: u64,
        file_name: String,
        written: u64,
        expected_len: u64,
        complete: bool,
    ) -> Result<(), StreamCacheError> {
        let unit_dir = self.units_dir.join(key);
        if written == 0 {
            let _ = fs::remove_file(unit_dir.join(&file_name));
            return Ok(());
        }

        let new_item = SegmentItem {
            offset,
            file: file_name,
            len: written,
            expected_len: expected_len.max(written),
            created_at_ms: now_ms(),
            complete,
        };

        let meta_to_write = {
            let mut units = self.units.write();
            let Some(entry) = units.get_mut(key) else {
                return Ok(());
            };
            // Remove any existing item with identical offset or fully covered by new_item
            let new_end = new_item.offset + new_item.len - 1;
            let mut kept = Vec::with_capacity(entry.meta.items.len() + 1);
            for mut old in entry.meta.items.drain(..) {
                if old.len == 0 {
                    continue;
                }
                let old_end = old.offset + old.len - 1;
                if old.offset == new_item.offset {
                    // Same offset file was overwritten
                    continue;
                }
                if new_item.offset <= old.offset && new_end >= old_end {
                    // Completely covered by new segment
                    let _ = fs::remove_file(unit_dir.join(&old.file));
                    continue;
                }
                if old.offset < new_item.offset && old_end >= new_item.offset {
                    // Trim old segment's tail so intervals stay disjoint
                    old.len = new_item.offset - old.offset;
                    old.complete = false;
                }
                kept.push(old);
            }
            kept.push(new_item);
            kept.sort_by_key(|i| i.offset);
            entry.meta.items = kept;
            entry.range_set = rebuild_range_set(&mut entry.meta.items);
            entry.meta.updated_at_ms = now_ms();
            entry.dirty = true;
            entry.meta.clone()
        };

        write_meta_atomic(&self.units_dir, &meta_to_write, self.fsync_metadata)?;
        if let Some(entry) = self.units.write().get_mut(key) {
            entry.dirty = false;
        }
        Ok(())
    }

    /// Read a byte range from cached files on disk (`pread`).
    pub fn read_range_sync(&self, key: &str, range: ByteRange) -> Result<Bytes, StreamCacheError> {
        let (complete_file, segments) = {
            let units = self.units.read();
            let entry = units
                .get(key)
                .ok_or_else(|| StreamCacheError::CorruptCache(format!("missing unit {key}")))?;
            (
                entry.complete_file_path(&self.units_dir),
                entry.meta.items.clone(),
            )
        };

        let total_want = range.len() as usize;
        let mut buf = vec![0u8; total_want];

        // Prefer complete file if available
        if let Some(cf_path) = complete_file {
            let file = File::open(&cf_path)?;
            read_exact_at(&file, range.start, &mut buf)?;
            return Ok(Bytes::from(buf));
        }

        let unit_dir = self.units_dir.join(key);
        let mut cursor = range.start;
        let mut out_offset = 0usize;

        while cursor <= range.end {
            let seg = segments
                .iter()
                .find(|s| s.len > 0 && cursor >= s.offset && cursor < s.offset + s.len)
                .ok_or_else(|| {
                    StreamCacheError::CorruptCache(format!(
                        "missing cached byte at offset {cursor} for unit {key}"
                    ))
                })?;

            let seg_end = seg.offset + seg.len - 1;
            let chunk_end = seg_end.min(range.end);
            let chunk_len = (chunk_end - cursor + 1) as usize;
            let file_offset = cursor - seg.offset;

            let file = File::open(unit_dir.join(&seg.file))?;
            read_exact_at(
                &file,
                file_offset,
                &mut buf[out_offset..out_offset + chunk_len],
            )?;

            out_offset += chunk_len;
            cursor = chunk_end.saturating_add(1);
        }

        Ok(Bytes::from(buf))
    }

    /// Async wrapper over `read_range_sync` using `spawn_blocking`.
    pub async fn read_range(
        self: &Arc<Self>,
        key: String,
        range: ByteRange,
    ) -> Result<Bytes, StreamCacheError> {
        let store = Arc::clone(self);
        tokio::task::spawn_blocking(move || store.read_range_sync(&key, range))
            .await
            .map_err(|e| StreamCacheError::Internal(format!("join error: {e}")))?
    }

    /// Assemble multi-segment complete unit into a single `complete.data` file.
    pub fn assemble_complete_file(&self, key: &str) -> Result<Option<PathBuf>, StreamCacheError> {
        let (total_len, segments) = {
            let units = self.units.read();
            let Some(entry) = units.get(key) else {
                return Ok(None);
            };
            if entry.working_count > 0 || !entry.is_complete() {
                return Ok(None);
            }
            if let Some(cf) = entry.complete_file_path(&self.units_dir) {
                return Ok(Some(cf));
            }
            let Some(total) = entry.meta.total_length else {
                return Ok(None);
            };
            if entry.meta.items.len() <= 1 {
                return Ok(entry.complete_file_path(&self.units_dir));
            }
            (total, entry.meta.items.clone())
        };

        let unit_dir = self.units_dir.join(key);
        let tmp_path = unit_dir.join("complete.tmp");
        let final_path = unit_dir.join("complete.data");

        let mut out = File::create(&tmp_path)?;
        let mut cursor = 0u64;
        let mut copy_buf = vec![0u8; FILE_READ_CHUNK_SIZE];

        while cursor < total_len {
            let seg = segments
                .iter()
                .find(|s| s.len > 0 && cursor >= s.offset && cursor < s.offset + s.len)
                .ok_or_else(|| {
                    StreamCacheError::CorruptCache(format!("gap during assembly at {cursor}"))
                })?;
            let seg_end = (seg.offset + seg.len).min(total_len);
            let mut seg_file = File::open(unit_dir.join(&seg.file))?;
            seg_file.seek(SeekFrom::Start(cursor - seg.offset))?;

            let mut remaining = seg_end - cursor;
            while remaining > 0 {
                let to_read = (remaining as usize).min(copy_buf.len());
                seg_file.read_exact(&mut copy_buf[..to_read])?;
                out.write_all(&copy_buf[..to_read])?;
                remaining -= to_read as u64;
                cursor += to_read as u64;
            }
        }

        if self.fsync_metadata {
            out.sync_all()?;
        }
        drop(out);
        fs::rename(&tmp_path, &final_path)?;

        let meta_to_write = {
            let mut units = self.units.write();
            if let Some(entry) = units.get_mut(key) {
                entry.meta.complete_file = Some("complete.data".to_string());
                entry.meta.updated_at_ms = now_ms();
                entry.dirty = true;
                Some(entry.meta.clone())
            } else {
                None
            }
        };

        if let Some(meta) = meta_to_write {
            write_meta_atomic(&self.units_dir, &meta, self.fsync_metadata)?;
            if let Some(entry) = self.units.write().get_mut(key) {
                entry.dirty = false;
            }
        }

        Ok(Some(final_path))
    }

    pub fn complete_file(&self, key: &str) -> Option<PathBuf> {
        let units = self.units.read();
        units.get(key)?.complete_file_path(&self.units_dir)
    }

    pub fn cache_item(&self, key: &str) -> Option<CacheItem> {
        let units = self.units.read();
        units.get(key).map(|u| u.to_cache_item(&self.units_dir))
    }

    pub fn all_items(&self) -> Vec<CacheItem> {
        let units = self.units.read();
        units
            .values()
            .map(|u| u.to_cache_item(&self.units_dir))
            .collect()
    }

    /// Delete a cached unit by key. Returns `Err(StreamCacheError::Busy)` if active.
    pub fn delete_url(&self, key: &str) -> Result<(), StreamCacheError> {
        {
            let mut units = self.units.write();
            if let Some(entry) = units.get(key) {
                if entry.working_count > 0 {
                    return Err(StreamCacheError::Busy);
                }
            } else {
                return Ok(());
            }
            units.remove(key);
        }
        remove_unit_files(&self.units_dir, key)?;
        Ok(())
    }

    /// Delete all idle cached units. Active units (`working_count > 0`) are skipped.
    pub fn delete_all(&self) -> Result<(), StreamCacheError> {
        let keys_to_remove: Vec<String> = {
            let mut units = self.units.write();
            let idle: Vec<String> = units
                .iter()
                .filter(|(_, u)| u.working_count == 0)
                .map(|(k, _)| k.clone())
                .collect();
            for k in &idle {
                units.remove(k);
            }
            idle
        };

        for k in keys_to_remove {
            let _ = remove_unit_files(&self.units_dir, &k);
        }
        Ok(())
    }

    /// Synchronously flush all dirty unit metadata files to disk.
    pub fn flush_all(&self) -> Result<(), StreamCacheError> {
        let dirty_metas: Vec<UnitMeta> = {
            let units = self.units.read();
            units
                .values()
                .filter(|u| u.dirty)
                .map(|u| u.meta.clone())
                .collect()
        };

        for meta in &dirty_metas {
            write_meta_atomic(&self.units_dir, meta, self.fsync_metadata)?;
        }

        let mut units = self.units.write();
        for meta in dirty_metas {
            if let Some(entry) = units.get_mut(&meta.key) {
                entry.dirty = false;
            }
        }
        Ok(())
    }
}

/// Incremental segment writer using positioned writes (`pwrite`).
pub struct SegmentWriter {
    store: Arc<CacheStore>,
    key: String,
    offset: u64,
    expected_len: Option<u64>,
    file_name: String,
    file: Arc<File>,
    written: u64,
    finalized: bool,
}

impl SegmentWriter {
    pub fn written(&self) -> u64 {
        self.written
    }

    pub fn offset(&self) -> u64 {
        self.offset
    }

    /// Append a chunk at the current write position via `spawn_blocking` + `pwrite`.
    pub async fn write_chunk(&mut self, data: Bytes) -> Result<(), StreamCacheError> {
        if data.is_empty() {
            return Ok(());
        }
        let file = Arc::clone(&self.file);
        let pos = self.written;
        let len = data.len() as u64;

        tokio::task::spawn_blocking(move || write_all_at(&file, pos, &data))
            .await
            .map_err(|e| StreamCacheError::Internal(format!("join error: {e}")))??;

        self.written += len;
        Ok(())
    }

    /// Finalize this segment in unit metadata (`complete = true` on normal EOF,
    /// `false` on interrupted download so written prefix remains reusable).
    pub fn finalize(mut self, complete: bool) -> Result<(), StreamCacheError> {
        self.finalized = true;
        let expected = self.expected_len.unwrap_or(self.written);
        self.store.commit_segment(
            &self.key,
            self.offset,
            self.file_name.clone(),
            self.written,
            expected,
            complete,
        )
    }
}

impl Drop for SegmentWriter {
    fn drop(&mut self) {
        if !self.finalized && self.written > 0 {
            let expected = self.expected_len.unwrap_or(self.written);
            let _ = self.store.commit_segment(
                &self.key,
                self.offset,
                self.file_name.clone(),
                self.written,
                expected,
                false,
            );
        }
    }
}

fn rebuild_range_set(items: &mut [SegmentItem]) -> RangeSet {
    let mut set = RangeSet::new();
    for item in items.iter() {
        if item.len > 0 {
            set.insert(ByteRange {
                start: item.offset,
                end: item.offset + item.len - 1,
            });
        }
    }
    set
}

fn resolve_overlaps(mut items: Vec<SegmentItem>, unit_dir: &Path) -> Vec<SegmentItem> {
    // Keep newest items first, trim/drop older overlapping items.
    items.sort_by(|a, b| {
        b.created_at_ms
            .cmp(&a.created_at_ms)
            .then_with(|| a.offset.cmp(&b.offset))
    });

    let mut accepted: Vec<SegmentItem> = Vec::with_capacity(items.len());
    for mut item in items {
        if item.len == 0 {
            continue;
        }
        let mut keep = true;
        for newer in &accepted {
            let n_start = newer.offset;
            let n_end = newer.offset + newer.len - 1;
            let o_start = item.offset;
            let o_end = item.offset + item.len - 1;

            if n_start <= o_start && n_end >= o_end {
                keep = false;
                break;
            }
            if o_start < n_start && o_end >= n_start {
                item.len = n_start - o_start;
                item.complete = false;
            } else if o_start >= n_start && o_start <= n_end && o_end > n_end {
                // Cannot cleanly shift file start offset without rewriting; drop older overlapped segment
                keep = false;
                break;
            }
        }
        if keep && item.len > 0 {
            accepted.push(item);
        } else {
            let _ = fs::remove_file(unit_dir.join(&item.file));
        }
    }

    accepted.sort_by_key(|i| i.offset);
    accepted
}

fn write_meta_atomic(
    units_dir: &Path,
    meta: &UnitMeta,
    fsync: bool,
) -> Result<(), StreamCacheError> {
    let json = serde_json::to_vec(meta)
        .map_err(|e| StreamCacheError::Internal(format!("serialize meta: {e}")))?;
    let tmp_path = units_dir.join(format!("{}.json.tmp", meta.key));
    let final_path = units_dir.join(format!("{}.json", meta.key));

    let mut f = File::create(&tmp_path)?;
    f.write_all(&json)?;
    if fsync {
        f.sync_all()?;
    }
    drop(f);
    fs::rename(&tmp_path, &final_path)?;
    Ok(())
}

fn remove_unit_files(units_dir: &Path, key: &str) -> Result<(), StreamCacheError> {
    let meta_path = units_dir.join(format!("{key}.json"));
    let unit_dir = units_dir.join(key);
    if meta_path.exists() {
        let _ = fs::remove_file(&meta_path);
    }
    if unit_dir.exists() {
        let _ = fs::remove_dir_all(&unit_dir);
    }
    Ok(())
}

fn quarantine_unit(units_dir: &Path, key: &str) -> Result<(), StreamCacheError> {
    let corrupt_dir = units_dir
        .join(".corrupt")
        .join(format!("{key}-{}", now_ms()));
    fs::create_dir_all(&corrupt_dir)?;

    let meta_path = units_dir.join(format!("{key}.json"));
    if meta_path.exists() {
        let _ = fs::rename(&meta_path, corrupt_dir.join(format!("{key}.json")));
    }
    let unit_dir = units_dir.join(key);
    if unit_dir.exists() {
        let _ = fs::rename(&unit_dir, corrupt_dir.join(key));
    }
    Ok(())
}

fn remove_path_any(path: &Path) -> std::io::Result<()> {
    if path.is_dir() {
        fs::remove_dir_all(path)
    } else {
        fs::remove_file(path)
    }
}

#[cfg(unix)]
fn write_all_at(file: &File, mut offset: u64, mut buf: &[u8]) -> std::io::Result<()> {
    use std::os::unix::fs::FileExt;
    while !buf.is_empty() {
        let n = file.write_at(buf, offset)?;
        if n == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::WriteZero,
                "failed to write whole buffer",
            ));
        }
        buf = &buf[n..];
        offset += n as u64;
    }
    Ok(())
}

#[cfg(not(unix))]
fn write_all_at(file: &File, offset: u64, buf: &[u8]) -> std::io::Result<()> {
    let mut f = file.try_clone()?;
    f.seek(SeekFrom::Start(offset))?;
    f.write_all(buf)
}

#[cfg(unix)]
fn read_exact_at(file: &File, mut offset: u64, mut buf: &mut [u8]) -> std::io::Result<()> {
    use std::os::unix::fs::FileExt;
    while !buf.is_empty() {
        let n = file.read_at(buf, offset)?;
        if n == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "failed to fill whole buffer",
            ));
        }
        buf = &mut buf[n..];
        offset += n as u64;
    }
    Ok(())
}

#[cfg(not(unix))]
fn read_exact_at(file: &File, offset: u64, buf: &mut [u8]) -> std::io::Result<()> {
    let mut f = file.try_clone()?;
    f.seek(SeekFrom::Start(offset))?;
    f.read_exact(buf)
}

#[cfg(test)]
mod tests {
    use super::*;
    use streamcache_core::url_key;
    use tempfile::TempDir;

    fn test_store(max_bytes: u64) -> (TempDir, Arc<CacheStore>) {
        let dir = TempDir::new().unwrap();
        let mut cfg = Config::new(dir.path());
        cfg.max_cache_bytes = max_bytes;
        let store = CacheStore::open(&cfg).unwrap();
        (dir, store)
    }

    #[tokio::test]
    async fn write_read_and_assemble_segments() {
        let (_dir, store) = test_store(1024 * 1024);
        let url = Url::parse("https://example.com/movie.mp4").unwrap();
        let key = url_key(&url);

        {
            let _guard = store.acquire_working(&key, &url);
            store
                .update_response_meta(&key, Some(20), Some(&url), &HeaderMap::new())
                .unwrap();

            let mut w1 = store.create_segment_writer(&key, 0, Some(10)).unwrap();
            w1.write_chunk(Bytes::from_static(b"0123456789"))
                .await
                .unwrap();
            w1.finalize(true).unwrap();

            let mut w2 = store.create_segment_writer(&key, 10, Some(10)).unwrap();
            w2.write_chunk(Bytes::from_static(b"abcdefghij"))
                .await
                .unwrap();
            w2.finalize(true).unwrap();
        }

        let data = store
            .read_range(key.clone(), ByteRange { start: 5, end: 14 })
            .await
            .unwrap();
        assert_eq!(&data[..], b"56789abcde");

        let assembled = store.assemble_complete_file(&key).unwrap();
        assert!(assembled.is_some());

        let full = store
            .read_range(key.clone(), ByteRange { start: 0, end: 19 })
            .await
            .unwrap();
        assert_eq!(&full[..], b"0123456789abcdefghij");
    }

    #[tokio::test]
    async fn lru_eviction_and_working_protection() {
        let (_dir, store) = test_store(20);
        let u1 = Url::parse("https://example.com/1.mp4").unwrap();
        let u2 = Url::parse("https://example.com/2.mp4").unwrap();
        let u3 = Url::parse("https://example.com/3.mp4").unwrap();
        let k1 = url_key(&u1);
        let k2 = url_key(&u2);
        let k3 = url_key(&u3);

        {
            let _g1 = store.acquire_working(&k1, &u1);
            let mut w = store.create_segment_writer(&k1, 0, Some(10)).unwrap();
            w.write_chunk(Bytes::from(vec![1u8; 10])).await.unwrap();
            w.finalize(true).unwrap();
            // Active unit cannot be deleted
            assert_eq!(store.delete_url(&k1), Err(StreamCacheError::Busy));
        }

        tokio::time::sleep(std::time::Duration::from_millis(5)).await;

        let _g2 = store.acquire_working(&k2, &u2);
        {
            let mut w = store.create_segment_writer(&k2, 0, Some(10)).unwrap();
            w.write_chunk(Bytes::from(vec![2u8; 10])).await.unwrap();
            w.finalize(true).unwrap();
        }

        // Now cache is 20/20. Adding 10 bytes for u3 should evict idle u1 (not active u2).
        {
            let _g3 = store.acquire_working(&k3, &u3);
            let mut w = store.create_segment_writer(&k3, 0, Some(10)).unwrap();
            w.write_chunk(Bytes::from(vec![3u8; 10])).await.unwrap();
            w.finalize(true).unwrap();
        }

        assert!(store.cache_item(&k1).is_none());
        assert!(store.cache_item(&k2).is_some());
        assert!(store.cache_item(&k3).is_some());

        // Attempting to fit 15 bytes while u2 (10 bytes) is still active -> evicts u3, still fits 10+15=25 > 20 -> CacheFull
        assert_eq!(store.evict_for(15), Err(StreamCacheError::CacheFull));
    }

    #[tokio::test]
    async fn crash_recovery_quarantines_corrupt_and_clamps_truncated() {
        let dir = TempDir::new().unwrap();
        let mut cfg = Config::new(dir.path());
        cfg.max_cache_bytes = 1024 * 1024;

        let url = Url::parse("https://example.com/recover.mp4").unwrap();
        let key = url_key(&url);

        {
            let store = CacheStore::open(&cfg).unwrap();
            let _g = store.acquire_working(&key, &url);
            store
                .update_response_meta(&key, Some(100), Some(&url), &HeaderMap::new())
                .unwrap();
            let mut w = store.create_segment_writer(&key, 0, Some(50)).unwrap();
            w.write_chunk(Bytes::from(vec![7u8; 50])).await.unwrap();
            w.finalize(true).unwrap();
        }

        // Simulate crash: truncate segment file to 20 bytes, add orphan .seg, add corrupt .json
        let seg_path = dir.path().join("units").join(&key).join("0.seg");
        File::options()
            .write(true)
            .open(&seg_path)
            .unwrap()
            .set_len(20)
            .unwrap();
        fs::write(
            dir.path().join("units").join(&key).join("999.seg"),
            b"orphan",
        )
        .unwrap();
        fs::write(
            dir.path().join("units").join("badkey.json"),
            b"{not valid json",
        )
        .unwrap();

        let reopened = CacheStore::open(&cfg).unwrap();
        let item = reopened.cache_item(&key).unwrap();
        assert_eq!(item.cached_len, 20);
        assert!(!dir.path().join("units").join(&key).join("999.seg").exists());
        assert!(dir.path().join("units").join(".corrupt").exists());
    }
}
