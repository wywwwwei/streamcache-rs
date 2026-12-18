use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use bytes::Bytes;
use parking_lot::{Mutex, RwLock};
use streamcache_core::{
    now_ms, ByteRange, CacheItem, Config, HeaderMap, RangeSet, SegmentItem, StreamCacheError,
    UnitMeta, STORED_RESPONSE_HEADERS, UNIT_META_SCHEMA_VERSION,
};
use url::Url;

/// Default chunk size for `FileSource` reads (256 KiB).
pub const FILE_READ_CHUNK_SIZE: usize = 256 * 1024;

const MAX_FD_CACHE_ENTRIES: usize = 32;

struct HotBlockCache {
    max_bytes: usize,
    current_bytes: usize,
    tick: u64,
    entries: HashMap<(String, u64, u64), (Bytes, u64)>,
}

impl HotBlockCache {
    fn new(max_bytes: usize) -> Self {
        Self {
            max_bytes,
            current_bytes: 0,
            tick: 0,
            entries: HashMap::new(),
        }
    }

    fn get(&mut self, key: &str, range: ByteRange) -> Option<Bytes> {
        if self.max_bytes == 0 || self.entries.is_empty() {
            return None;
        }
        // Lookup using owned key only when cache is non-empty
        let lookup = (key.to_string(), range.start, range.end);
        if let Some((bytes, last_used)) = self.entries.get_mut(&lookup) {
            self.tick = self.tick.wrapping_add(1);
            *last_used = self.tick;
            return Some(bytes.clone());
        }
        None
    }

    fn insert(&mut self, key: String, range: ByteRange, data: Bytes) {
        let len = data.len();
        if self.max_bytes == 0 || len == 0 || len > FILE_READ_CHUNK_SIZE || len > self.max_bytes {
            return;
        }
        let k = (key, range.start, range.end);
        if let Some((old, _)) = self.entries.remove(&k) {
            self.current_bytes = self.current_bytes.saturating_sub(old.len());
        }
        while self.current_bytes.saturating_add(len) > self.max_bytes {
            let Some(oldest_key) = self
                .entries
                .iter()
                .min_by_key(|(_, (_, ts))| *ts)
                .map(|(ek, _)| ek.clone())
            else {
                break;
            };
            if let Some((removed, _)) = self.entries.remove(&oldest_key) {
                self.current_bytes = self.current_bytes.saturating_sub(removed.len());
            }
        }
        self.tick = self.tick.wrapping_add(1);
        self.current_bytes += len;
        self.entries.insert(k, (data, self.tick));
    }

    fn invalidate_unit(&mut self, key: &str) {
        if self.entries.is_empty() {
            return;
        }
        let mut removed_bytes = 0usize;
        self.entries.retain(|(k, _, _), (b, _)| {
            if k == key {
                removed_bytes += b.len();
                false
            } else {
                true
            }
        });
        self.current_bytes = self.current_bytes.saturating_sub(removed_bytes);
    }
}

struct FdCache {
    max_entries: usize,
    tick: u64,
    entries: HashMap<PathBuf, (Arc<File>, u64)>,
}

impl FdCache {
    fn new(max_entries: usize) -> Self {
        Self {
            max_entries,
            tick: 0,
            entries: HashMap::new(),
        }
    }

    fn get_or_open(&mut self, path: &Path) -> std::io::Result<Arc<File>> {
        if let Some((f, ts)) = self.entries.get_mut(path) {
            self.tick = self.tick.wrapping_add(1);
            *ts = self.tick;
            return Ok(Arc::clone(f));
        }
        let file = Arc::new(File::open(path)?);
        if self.entries.len() >= self.max_entries {
            if let Some(oldest) = self
                .entries
                .iter()
                .min_by_key(|(_, (_, ts))| *ts)
                .map(|(p, _)| p.clone())
            {
                self.entries.remove(&oldest);
            }
        }
        self.tick = self.tick.wrapping_add(1);
        self.entries
            .insert(path.to_path_buf(), (Arc::clone(&file), self.tick));
        Ok(file)
    }

    fn invalidate_path(&mut self, path: &Path) {
        self.entries.remove(path);
    }

    fn invalidate_unit_dir(&mut self, unit_dir: &Path) {
        self.entries.retain(|p, _| !p.starts_with(unit_dir));
    }
}

#[derive(Debug)]
struct UnitEntry {
    meta: UnitMeta,
    range_set: RangeSet,
    working_count: usize,
    generation: u64,
    flushed_generation: u64,
    dirty_since_ms: Option<u64>,
}

impl UnitEntry {
    fn from_meta(mut meta: UnitMeta) -> Self {
        let range_set = rebuild_range_set(&mut meta.items);
        Self {
            meta,
            range_set,
            working_count: 0,
            generation: 0,
            flushed_generation: 0,
            dirty_since_ms: None,
        }
    }

    fn mark_dirty(&mut self, now: u64) {
        self.generation = self.generation.saturating_add(1);
        if self.dirty_since_ms.is_none() {
            self.dirty_since_ms = Some(now);
        }
        self.meta.updated_at_ms = now;
    }

    fn is_dirty(&self) -> bool {
        self.generation > self.flushed_generation
    }

    fn cached_bytes(&self) -> u64 {
        self.meta
            .items
            .iter()
            .map(|i| i.len)
            .fold(0u64, u64::saturating_add)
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
        let total = self.meta.total_length?;
        let unit_dir = units_dir.join(&self.meta.key);
        if let Some(ref cf) = self.meta.complete_file {
            let p = unit_dir.join(cf);
            if let Ok(md) = fs::metadata(&p) {
                if md.len() == total {
                    return Some(p);
                }
            }
        }
        if self.meta.items.len() == 1 {
            let item = &self.meta.items[0];
            if item.offset == 0 && item.file_offset == 0 && item.len == total {
                let p = unit_dir.join(&item.file);
                if let Ok(md) = fs::metadata(&p) {
                    if md.len() >= total {
                        return Some(p);
                    }
                }
            }
        }
        None
    }
}

/// Snapshot of a unit's metadata and cached intervals for planning & HLS.
#[derive(Debug, Clone)]
pub struct UnitSnapshot {
    pub key: String,
    pub original_url: String,
    pub final_url: Option<Url>,
    pub total_length: Option<u64>,
    pub headers: HeaderMap,
    pub range_set: RangeSet,
    pub complete_file: Option<PathBuf>,
    pub updated_at_ms: u64,
}

/// RAII guard keeping `working_count > 0` for a unit so it cannot be evicted
/// or deleted while actively read, written, or assembled.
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

/// Thread-safe sparse segment disk cache with unique-temp-file write leases,
/// disjoint interval splitting, generation-based debounced metadata flushing,
/// crash recovery, LRU eviction, and validated complete-file assembly.
pub struct CacheStore {
    cache_dir: PathBuf,
    units_dir: PathBuf,
    max_cache_bytes: AtomicU64,
    metadata_flush_debounce_ms: u64,
    fsync_metadata: bool,
    next_lease_id: AtomicU64,
    flush_count: AtomicU64,
    units: RwLock<BTreeMap<String, UnitEntry>>,
    hot_cache: Mutex<HotBlockCache>,
    fd_cache: Mutex<FdCache>,
}

impl CacheStore {
    /// Open or initialize a cache store at `config.cache_dir`, running crash
    /// recovery on any existing metadata, segment files, and orphan directories.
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
        let mut known_keys: HashSet<String> = HashSet::new();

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
                        if entry.is_dirty() {
                            let _ =
                                write_meta_atomic(&units_dir, &entry.meta, config.fsync_metadata);
                            entry.flushed_generation = entry.generation;
                            entry.dirty_since_ms = None;
                        }
                        known_keys.insert(key.clone());
                        loaded.insert(key, entry);
                    }
                    Err(e) => {
                        tracing::warn!(key = %key, error = %e, "quarantining corrupt unit");
                        let _ = quarantine_unit(&units_dir, &key);
                    }
                }
            }
        }

        // 3. Clean orphan unit directories with no corresponding .json (P2-5)
        if let Ok(entries) = fs::read_dir(&units_dir) {
            for entry in entries.flatten() {
                let path = entry.path();
                if !path.is_dir() {
                    continue;
                }
                let Some(name) = path.file_name().and_then(|s| s.to_str()) else {
                    continue;
                };
                if name == ".corrupt" {
                    continue;
                }
                if !known_keys.contains(name) {
                    tracing::warn!(dir = %name, "removing orphan unit directory without metadata");
                    let _ = fs::remove_dir_all(&path);
                }
            }
        }

        Ok(Arc::new(Self {
            cache_dir,
            units_dir,
            max_cache_bytes: AtomicU64::new(config.max_cache_bytes),
            metadata_flush_debounce_ms: config.metadata_flush_debounce_ms,
            fsync_metadata: config.fsync_metadata,
            next_lease_id: AtomicU64::new(1),
            flush_count: AtomicU64::new(0),
            units: RwLock::new(loaded),
            hot_cache: Mutex::new(HotBlockCache::new(config.memory_cache_bytes)),
            fd_cache: Mutex::new(FdCache::new(MAX_FD_CACHE_ENTRIES)),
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
        let mut modified = false;

        // Clean leftover .tmp files inside unit_dir
        if let Ok(entries) = fs::read_dir(&unit_dir) {
            for e in entries.flatten() {
                let p = e.path();
                if let Some(fname) = p.file_name().and_then(|s| s.to_str()) {
                    if fname.ends_with(".tmp") {
                        let _ = fs::remove_file(&p);
                    }
                }
            }
        }

        // Validate complete_file existence AND size == total_length (P2-4)
        if let Some(ref cf) = meta.complete_file {
            let cf_path = unit_dir.join(cf);
            let valid_complete = match (fs::metadata(&cf_path), meta.total_length) {
                (Ok(md), Some(total)) => md.len() == total,
                _ => false,
            };
            if !valid_complete {
                let _ = fs::remove_file(&cf_path);
                meta.complete_file = None;
                modified = true;
            }
        }

        // Validate every item with checked arithmetic (P2-5)
        let mut valid_items = Vec::with_capacity(meta.items.len());
        let mut referenced_files: HashSet<String> = HashSet::new();
        if let Some(ref cf) = meta.complete_file {
            referenced_files.insert(cf.clone());
        }

        for mut item in meta.items.drain(..) {
            // Reject overflowing offset+len or file_offset+len
            if item.len == 0
                || item.offset.checked_add(item.len).is_none()
                || item.file_offset.checked_add(item.len).is_none()
            {
                modified = true;
                continue;
            }
            if let Some(total) = meta.total_length {
                if item.offset >= total {
                    modified = true;
                    continue;
                }
                let max_len = total - item.offset;
                if item.len > max_len {
                    item.len = max_len;
                    item.complete = false;
                    modified = true;
                }
            }

            let seg_path = unit_dir.join(&item.file);
            let Ok(md) = fs::metadata(&seg_path) else {
                modified = true;
                continue;
            };
            let actual_len = md.len();
            if item.file_offset >= actual_len {
                modified = true;
                continue;
            }
            let avail = actual_len - item.file_offset;
            let clamped = avail.min(item.len);
            if clamped != item.len {
                item.len = clamped;
                item.complete = false;
                modified = true;
            }
            if item.len == 0 {
                modified = true;
                continue;
            }
            if item.len < item.expected_len && item.complete {
                item.complete = false;
                modified = true;
            }
            referenced_files.insert(item.file.clone());
            valid_items.push(item);
        }

        // Resolve overlapping intervals (P0-2, P2-3: track ANY trim/split)
        let (resolved, overlap_modified) = resolve_overlaps(valid_items);
        if overlap_modified {
            modified = true;
        }
        meta.items = resolved;

        // Recompute referenced files after overlap resolution and remove orphans
        let final_refs: HashSet<String> = meta
            .items
            .iter()
            .map(|i| i.file.clone())
            .chain(meta.complete_file.iter().cloned())
            .collect();
        if let Ok(seg_entries) = fs::read_dir(&unit_dir) {
            for e in seg_entries.flatten() {
                let p = e.path();
                if let Some(fname) = p.file_name().and_then(|s| s.to_str()) {
                    if fname.ends_with(".seg") && !final_refs.contains(fname) {
                        let _ = fs::remove_file(&p);
                    }
                }
            }
        }

        let mut entry = UnitEntry::from_meta(meta);
        if modified {
            entry.mark_dirty(now_ms());
        }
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

    /// Number of atomic metadata file writes performed (useful for debounce tests/metrics).
    pub fn metadata_flush_count(&self) -> u64 {
        self.flush_count.load(Ordering::Relaxed)
    }

    /// Update cache byte limit and immediately evict non-working units if needed.
    /// Returns `Err(StreamCacheError::CacheFull)` if active units exceed the new limit (P2-3).
    pub fn set_max_cache_bytes(&self, bytes: u64) -> Result<(), StreamCacheError> {
        self.max_cache_bytes.store(bytes, Ordering::Relaxed);
        self.evict_for(0)
    }

    /// Total bytes across all cached segment items.
    pub fn total_cache_bytes(&self) -> u64 {
        let units = self.units.read();
        units
            .values()
            .map(|u| u.cached_bytes())
            .fold(0u64, u64::saturating_add)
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

    /// Read a snapshot of a unit for range planning and HLS resolution.
    pub fn snapshot(&self, key: &str) -> Option<UnitSnapshot> {
        let units = self.units.read();
        let entry = units.get(key)?;
        Some(UnitSnapshot {
            key: entry.meta.key.clone(),
            original_url: entry.meta.original_url.clone(),
            final_url: entry
                .meta
                .final_url
                .as_deref()
                .and_then(|s| Url::parse(s).ok()),
            total_length: entry.meta.total_length,
            headers: HeaderMap::from_pairs(entry.meta.headers.clone()),
            range_set: entry.range_set.clone(),
            complete_file: entry.complete_file_path(&self.units_dir),
            updated_at_ms: entry.meta.updated_at_ms,
        })
    }

    /// Record upstream response metadata (`total_length`, `final_url`, whitelisted headers).
    /// Enforces `total_length` immutability once known and marks dirty on ANY change (P1-1, P2-8).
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

        let mut changed = false;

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
            changed = true;
        }

        if let Some(fu) = final_url {
            let fu_str = fu.to_string();
            if entry.meta.final_url.as_deref() != Some(fu_str.as_str()) {
                entry.meta.final_url = Some(fu_str);
                changed = true;
            }
        }

        // Merge/fill whitelisted response headers (lowercase keys)
        for (k, v) in headers.iter() {
            let lower = k.to_ascii_lowercase();
            if STORED_RESPONSE_HEADERS.contains(&lower.as_str()) {
                if let Some((_, existing_v)) =
                    entry.meta.headers.iter_mut().find(|(ek, _)| *ek == lower)
                {
                    if existing_v != v {
                        *existing_v = v.to_string();
                        changed = true;
                    }
                } else {
                    entry.meta.headers.push((lower, v.to_string()));
                    changed = true;
                }
            }
        }

        if changed {
            entry.mark_dirty(now_ms());
        }
        Ok(())
    }

    /// Ensure capacity for `incoming_len` bytes by evicting oldest idle units
    /// (`working_count == 0`). Returns `Err(StreamCacheError::CacheFull)` if insufficient.
    pub fn evict_for(&self, incoming_len: u64) -> Result<(), StreamCacheError> {
        let max_bytes = self.max_cache_bytes();
        let mut to_delete_dirs = Vec::new();

        {
            let mut units = self.units.write();
            let mut total: u64 = units
                .values()
                .map(|u| u.cached_bytes())
                .fold(0u64, u64::saturating_add);

            if total.saturating_add(incoming_len) <= max_bytes {
                return Ok(());
            }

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
                drop(units);
                for key in to_delete_dirs {
                    let _ = remove_unit_files(&self.units_dir, &key);
                }
                return Err(StreamCacheError::CacheFull);
            }
        }

        if !to_delete_dirs.is_empty() {
            tracing::debug!(
                evicted_units = to_delete_dirs.len(),
                incoming_len = incoming_len,
                max_bytes = max_bytes,
                "LRU evicted idle cache units"
            );
        }
        for key in to_delete_dirs {
            self.hot_cache.lock().invalidate_unit(&key);
            self.fd_cache
                .lock()
                .invalidate_unit_dir(&self.units_dir.join(&key));
            let _ = remove_unit_files(&self.units_dir, &key);
        }
        Ok(())
    }

    /// Begin a unique temporary-file write lease at `offset` (P0-2: never truncates
    /// an existing committed `.seg` file).
    pub fn begin_write_lease(
        self: &Arc<Self>,
        key: &str,
        offset: u64,
        expected_len: Option<u64>,
    ) -> Result<WriteLease, StreamCacheError> {
        if let Some(exp) = expected_len {
            self.evict_for(exp)?;
        }

        let unit_dir = self.units_dir.join(key);
        fs::create_dir_all(&unit_dir)?;

        let lease_id = self.next_lease_id.fetch_add(1, Ordering::Relaxed);
        let tmp_name = format!("{offset}.{lease_id}.seg.tmp");
        let final_name = format!("{offset}.{lease_id}.seg");
        let tmp_path = unit_dir.join(&tmp_name);
        let file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(true)
            .open(&tmp_path)?;

        Ok(WriteLease {
            store: Arc::clone(self),
            key: key.to_string(),
            offset,
            expected_len,
            tmp_name,
            final_name,
            file: Arc::new(file),
            written: 0,
            finalized: false,
        })
    }

    /// Commit a finished or interrupted write lease atomically, splitting any
    /// overlapping existing segments so intervals remain strictly disjoint (P0-2).
    #[allow(clippy::too_many_arguments)]
    fn commit_lease_internal(
        &self,
        key: &str,
        offset: u64,
        tmp_name: &str,
        final_name: String,
        written: u64,
        expected_len: u64,
        complete: bool,
    ) -> Result<(), StreamCacheError> {
        let unit_dir = self.units_dir.join(key);
        let tmp_path = unit_dir.join(tmp_name);
        if written == 0 {
            let _ = fs::remove_file(&tmp_path);
            return Ok(());
        }

        if offset.checked_add(written).is_none() {
            let _ = fs::remove_file(&tmp_path);
            return Err(StreamCacheError::CorruptCache(
                "segment offset+len overflow".into(),
            ));
        }

        let final_path = unit_dir.join(&final_name);
        fs::rename(&tmp_path, &final_path)?;

        let now = now_ms();
        let new_item = SegmentItem {
            offset,
            file_offset: 0,
            file: final_name,
            len: written,
            expected_len: expected_len.max(written),
            created_at_ms: now,
            complete,
        };

        let files_to_unlink = {
            let mut units = self.units.write();
            let Some(entry) = units.get_mut(key) else {
                let _ = fs::remove_file(&final_path);
                return Ok(());
            };

            let old_files: HashSet<String> =
                entry.meta.items.iter().map(|i| i.file.clone()).collect();
            entry.meta.items =
                insert_and_split_overlaps(std::mem::take(&mut entry.meta.items), new_item);
            entry.range_set = rebuild_range_set(&mut entry.meta.items);
            entry.mark_dirty(now);

            let kept_files: HashSet<String> =
                entry.meta.items.iter().map(|i| i.file.clone()).collect();
            old_files
                .into_iter()
                .filter(|f| !kept_files.contains(f))
                .collect::<Vec<_>>()
        };

        self.hot_cache.lock().invalidate_unit(key);
        for old_file in files_to_unlink {
            let old_path = unit_dir.join(old_file);
            self.fd_cache.lock().invalidate_path(&old_path);
            let _ = fs::remove_file(&old_path);
        }

        tracing::debug!(
            key = %&key[..key.len().min(12)],
            offset = offset,
            written = written,
            complete = complete,
            "committed segment write lease"
        );
        // Flush only if debounce window has elapsed (or debounce == 0) (P1-4)
        self.flush_due(now, false)?;
        Ok(())
    }

    /// Flush dirty metadata units whose debounce window has elapsed (or all when `force == true`).
    /// Uses `generation` tracking so concurrent mutations are never lost (P0-2, P1-4).
    pub fn flush_due(&self, now: u64, force: bool) -> Result<(), StreamCacheError> {
        let candidates: Vec<(String, u64, UnitMeta)> = {
            let units = self.units.read();
            units
                .values()
                .filter(|u| {
                    if !u.is_dirty() {
                        return false;
                    }
                    if force || self.metadata_flush_debounce_ms == 0 {
                        return true;
                    }
                    let since = u.dirty_since_ms.unwrap_or(0);
                    now.saturating_sub(since) >= self.metadata_flush_debounce_ms
                })
                .map(|u| (u.meta.key.clone(), u.generation, u.meta.clone()))
                .collect()
        };

        if candidates.is_empty() {
            return Ok(());
        }

        for (key, written_gen, meta) in candidates {
            write_meta_atomic(&self.units_dir, &meta, self.fsync_metadata)?;
            self.flush_count.fetch_add(1, Ordering::Relaxed);

            let mut units = self.units.write();
            if let Some(entry) = units.get_mut(&key) {
                if written_gen > entry.flushed_generation {
                    entry.flushed_generation = written_gen;
                }
                if entry.flushed_generation >= entry.generation {
                    entry.dirty_since_ms = None;
                }
            }
        }
        Ok(())
    }

    /// Synchronously flush all dirty unit metadata files to disk.
    pub fn flush_all(&self) -> Result<(), StreamCacheError> {
        self.flush_due(now_ms(), true)
    }

    /// Read a byte range from cached files on disk (`pread`), with in-memory hot-block
    /// LRU and open file descriptor reuse.
    pub fn read_range_sync(&self, key: &str, range: ByteRange) -> Result<Bytes, StreamCacheError> {
        if let Some(hit) = self.hot_cache.lock().get(key, range) {
            return Ok(hit);
        }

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

        // Prefer validated complete file if available
        if let Some(cf_path) = complete_file {
            if let Ok(file) = self.fd_cache.lock().get_or_open(&cf_path) {
                if read_exact_at(&file, range.start, &mut buf).is_ok() {
                    let out = Bytes::from(buf);
                    self.hot_cache
                        .lock()
                        .insert(key.to_string(), range, out.clone());
                    return Ok(out);
                }
            }
        }

        let unit_dir = self.units_dir.join(key);
        let mut cursor = range.start;
        let mut out_offset = 0usize;

        while cursor <= range.end {
            let seg = segments
                .iter()
                .find(|s| {
                    s.len > 0
                        && cursor >= s.offset
                        && s.offset.checked_add(s.len).is_some_and(|end| cursor < end)
                })
                .ok_or_else(|| {
                    StreamCacheError::CorruptCache(format!(
                        "missing cached byte at offset {cursor} for unit {key}"
                    ))
                })?;

            let seg_end = seg.offset + seg.len - 1;
            let chunk_end = seg_end.min(range.end);
            let chunk_len = (chunk_end - cursor + 1) as usize;
            let file_offset = seg
                .file_offset
                .checked_add(cursor - seg.offset)
                .ok_or_else(|| StreamCacheError::CorruptCache("file_offset overflow".into()))?;

            let seg_path = unit_dir.join(&seg.file);
            let file = self.fd_cache.lock().get_or_open(&seg_path)?;
            read_exact_at(
                &file,
                file_offset,
                &mut buf[out_offset..out_offset + chunk_len],
            )?;

            out_offset += chunk_len;
            cursor = chunk_end.saturating_add(1);
        }

        let out = Bytes::from(buf);
        self.hot_cache
            .lock()
            .insert(key.to_string(), range, out.clone());
        Ok(out)
    }

    /// Async wrapper over `read_range_sync`: serves hot-cache hits inline without
    /// `spawn_blocking`, falling back to `spawn_blocking` for disk reads.
    pub async fn read_range(
        self: &Arc<Self>,
        key: String,
        range: ByteRange,
    ) -> Result<Bytes, StreamCacheError> {
        if let Some(hit) = self.hot_cache.lock().get(&key, range) {
            return Ok(hit);
        }
        let store = Arc::clone(self);
        tokio::task::spawn_blocking(move || store.read_range_sync(&key, range))
            .await
            .map_err(|e| StreamCacheError::Internal(format!("join error: {e}")))?
    }

    /// Assemble multi-segment complete unit into a single `complete.data` file
    /// under `WorkingGuard` protection (P2-4).
    pub fn assemble_complete_file(
        self: &Arc<Self>,
        key: &str,
    ) -> Result<Option<PathBuf>, StreamCacheError> {
        let (orig_url, total_len, segments) = {
            let units = self.units.read();
            let Some(entry) = units.get(key) else {
                return Ok(None);
            };
            if !entry.is_complete() {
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
            let Ok(u) = Url::parse(&entry.meta.original_url) else {
                return Ok(None);
            };
            (u, total, entry.meta.items.clone())
        };

        // Hold WorkingGuard while assembling to prevent concurrent eviction/deletion
        let _guard = self.acquire_working(key, &orig_url);

        let unit_dir = self.units_dir.join(key);
        let tmp_path = unit_dir.join("complete.tmp");
        let final_path = unit_dir.join("complete.data");

        let mut out = File::create(&tmp_path)?;
        let mut cursor = 0u64;
        let mut copy_buf = vec![0u8; FILE_READ_CHUNK_SIZE];

        while cursor < total_len {
            let seg = segments
                .iter()
                .find(|s| {
                    s.len > 0
                        && cursor >= s.offset
                        && s.offset.checked_add(s.len).is_some_and(|end| cursor < end)
                })
                .ok_or_else(|| {
                    StreamCacheError::CorruptCache(format!("gap during assembly at {cursor}"))
                })?;
            let seg_end = (seg.offset + seg.len).min(total_len);
            let mut seg_file = File::open(unit_dir.join(&seg.file))?;
            seg_file.seek(SeekFrom::Start(seg.file_offset + (cursor - seg.offset)))?;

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

        let now = now_ms();
        {
            let mut units = self.units.write();
            if let Some(entry) = units.get_mut(key) {
                entry.meta.complete_file = Some("complete.data".to_string());
                entry.mark_dirty(now);
            }
        }
        self.flush_due(now, true)?;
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

    /// Number of units currently pinned by at least one `WorkingGuard`.
    pub fn active_working_units(&self) -> usize {
        self.units
            .read()
            .values()
            .filter(|u| u.working_count > 0)
            .count()
    }

    /// Returns `true` if `key` is currently pinned by at least one `WorkingGuard`.
    pub fn is_unit_working(&self, key: &str) -> bool {
        self.units
            .read()
            .get(key)
            .is_some_and(|u| u.working_count > 0)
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
        self.hot_cache.lock().invalidate_unit(key);
        self.fd_cache
            .lock()
            .invalidate_unit_dir(&self.units_dir.join(key));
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

        if !keys_to_remove.is_empty() {
            let mut hot = self.hot_cache.lock();
            let mut fds = self.fd_cache.lock();
            for k in &keys_to_remove {
                hot.invalidate_unit(k);
                fds.invalidate_unit_dir(&self.units_dir.join(k));
            }
        }

        for k in keys_to_remove {
            let _ = remove_unit_files(&self.units_dir, &k);
        }
        Ok(())
    }
}

/// Read-only handle to an in-flight `WriteLease` temp file, allowing coalesced
/// readers to `pread` already-written bytes immediately without waiting for the
/// entire upstream download to complete and commit.
#[derive(Clone)]
pub struct LeaseReader {
    file: Arc<File>,
    base_offset: u64,
}

impl LeaseReader {
    pub fn base_offset(&self) -> u64 {
        self.base_offset
    }

    pub fn read_range_sync(&self, range: ByteRange) -> Result<Bytes, StreamCacheError> {
        if range.start < self.base_offset {
            return Err(StreamCacheError::CorruptCache(format!(
                "lease read start {} < base_offset {}",
                range.start, self.base_offset
            )));
        }
        let file_offset = range.start - self.base_offset;
        let len = range.len() as usize;
        let mut buf = vec![0u8; len];
        read_exact_at(&self.file, file_offset, &mut buf)?;
        Ok(Bytes::from(buf))
    }

    pub async fn read_range(&self, range: ByteRange) -> Result<Bytes, StreamCacheError> {
        let reader = self.clone();
        tokio::task::spawn_blocking(move || reader.read_range_sync(range))
            .await
            .map_err(|e| StreamCacheError::Internal(format!("join error: {e}")))?
    }
}

/// Exclusive temporary-file write lease backed by positioned writes (`pwrite`).
pub struct WriteLease {
    store: Arc<CacheStore>,
    key: String,
    offset: u64,
    expected_len: Option<u64>,
    tmp_name: String,
    final_name: String,
    file: Arc<File>,
    written: u64,
    finalized: bool,
}

impl WriteLease {
    pub fn written(&self) -> u64 {
        self.written
    }

    pub fn offset(&self) -> u64 {
        self.offset
    }

    /// Create a read-only handle to this in-flight temporary file.
    pub fn reader(&self) -> LeaseReader {
        LeaseReader {
            file: Arc::clone(&self.file),
            base_offset: self.offset,
        }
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

        self.written = self
            .written
            .checked_add(len)
            .ok_or_else(|| StreamCacheError::CorruptCache("write length overflow".into()))?;
        Ok(())
    }

    /// Commit this lease into unit metadata (`complete = true` on normal EOF,
    /// `false` on interrupted download so written prefix remains reusable).
    pub fn commit(mut self, complete: bool) -> Result<(), StreamCacheError> {
        self.finalized = true;
        let expected = self.expected_len.unwrap_or(self.written);
        self.store.commit_lease_internal(
            &self.key,
            self.offset,
            &self.tmp_name,
            self.final_name.clone(),
            self.written,
            expected,
            complete,
        )
    }

    /// Discard the temporary file without committing to cache.
    pub fn abort(mut self) {
        self.finalized = true;
        let tmp_path = self.store.units_dir.join(&self.key).join(&self.tmp_name);
        let _ = fs::remove_file(tmp_path);
    }
}

impl Drop for WriteLease {
    fn drop(&mut self) {
        if !self.finalized {
            if self.written > 0 {
                let expected = self.expected_len.unwrap_or(self.written);
                let _ = self.store.commit_lease_internal(
                    &self.key,
                    self.offset,
                    &self.tmp_name,
                    self.final_name.clone(),
                    self.written,
                    expected,
                    false,
                );
            } else {
                let tmp_path = self.store.units_dir.join(&self.key).join(&self.tmp_name);
                let _ = fs::remove_file(tmp_path);
            }
        }
    }
}

/// Insert `new_item` into `existing`, splitting/trimming any overlapping older items
/// so the returned list is strictly disjoint, sorted by `offset`, and covers the exact union.
fn insert_and_split_overlaps(
    existing: Vec<SegmentItem>,
    new_item: SegmentItem,
) -> Vec<SegmentItem> {
    let new_start = new_item.offset;
    let new_end = new_item.offset + new_item.len; // exclusive

    let mut out = Vec::with_capacity(existing.len() + 2);
    for old in existing {
        if old.len == 0 {
            continue;
        }
        let old_start = old.offset;
        let old_end = old.offset.saturating_add(old.len); // exclusive

        // Disjoint
        if old_end <= new_start || old_start >= new_end {
            out.push(old);
            continue;
        }
        // Prefix surviving before new_start
        if old_start < new_start {
            let prefix_len = new_start - old_start;
            out.push(SegmentItem {
                offset: old_start,
                file_offset: old.file_offset,
                file: old.file.clone(),
                len: prefix_len,
                expected_len: prefix_len,
                created_at_ms: old.created_at_ms,
                complete: false,
            });
        }
        // Suffix surviving after new_end (zero-copy via file_offset!)
        if old_end > new_end {
            let shift = new_end - old_start;
            let suffix_len = old_end - new_end;
            out.push(SegmentItem {
                offset: new_end,
                file_offset: old.file_offset + shift,
                file: old.file.clone(),
                len: suffix_len,
                expected_len: suffix_len,
                created_at_ms: old.created_at_ms,
                complete: false,
            });
        }
    }

    out.push(new_item);
    out.sort_by_key(|i| i.offset);
    out
}

/// Resolve any overlapping items on crash recovery by keeping newer items first
/// and splitting older ones. Returns `(resolved_items, was_modified)`.
fn resolve_overlaps(mut items: Vec<SegmentItem>) -> (Vec<SegmentItem>, bool) {
    // Sort oldest -> newest so newer items split older items via `insert_and_split_overlaps`
    items.sort_by(|a, b| {
        a.created_at_ms
            .cmp(&b.created_at_ms)
            .then_with(|| a.offset.cmp(&b.offset))
    });

    let orig = items.clone();
    let mut acc: Vec<SegmentItem> = Vec::with_capacity(items.len());
    for item in items {
        acc = insert_and_split_overlaps(acc, item);
    }

    let mut orig_sorted = orig;
    orig_sorted.sort_by_key(|i| i.offset);
    let modified = acc != orig_sorted;
    (acc, modified)
}

fn rebuild_range_set(items: &mut [SegmentItem]) -> RangeSet {
    let mut set = RangeSet::new();
    for item in items.iter() {
        if item.len > 0 {
            if let Some(end_excl) = item.offset.checked_add(item.len) {
                set.insert(ByteRange {
                    start: item.offset,
                    end: end_excl - 1,
                });
            }
        }
    }
    set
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

    fn test_store(max_bytes: u64, debounce_ms: u64) -> (TempDir, Arc<CacheStore>) {
        let dir = TempDir::new().unwrap();
        let mut cfg = Config::new(dir.path());
        cfg.max_cache_bytes = max_bytes;
        cfg.metadata_flush_debounce_ms = debounce_ms;
        let store = CacheStore::open(&cfg).unwrap();
        (dir, store)
    }

    #[tokio::test]
    async fn write_read_and_assemble_segments() {
        let (_dir, store) = test_store(1024 * 1024, 0);
        let url = Url::parse("https://example.com/movie.mp4").unwrap();
        let key = url_key(&url);

        {
            let _guard = store.acquire_working(&key, &url);
            store
                .update_response_meta(&key, Some(20), Some(&url), &HeaderMap::new())
                .unwrap();

            let mut w1 = store.begin_write_lease(&key, 0, Some(10)).unwrap();
            w1.write_chunk(Bytes::from_static(b"0123456789"))
                .await
                .unwrap();
            w1.commit(true).unwrap();

            let mut w2 = store.begin_write_lease(&key, 10, Some(10)).unwrap();
            w2.write_chunk(Bytes::from_static(b"abcdefghij"))
                .await
                .unwrap();
            w2.commit(true).unwrap();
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
    async fn overlap_matrix_splits_prefix_middle_and_suffix_cleanly() {
        let (dir, store) = test_store(1024 * 1024, 0);
        let url = Url::parse("https://example.com/overlap.mp4").unwrap();
        let key = url_key(&url);

        {
            let _g = store.acquire_working(&key, &url);
            store
                .update_response_meta(&key, Some(300), Some(&url), &HeaderMap::new())
                .unwrap();

            // Write [100, 250) filled with 'A'
            let mut w1 = store.begin_write_lease(&key, 100, Some(150)).unwrap();
            w1.write_chunk(Bytes::from(vec![b'A'; 150])).await.unwrap();
            w1.commit(true).unwrap();

            // Write middle overlap [120, 180) filled with 'B' -> must split old into [100,120) + [180,250)
            let mut w2 = store.begin_write_lease(&key, 120, Some(60)).unwrap();
            w2.write_chunk(Bytes::from(vec![b'B'; 60])).await.unwrap();
            w2.commit(true).unwrap();

            // Write left overlap [0, 110) filled with 'C' -> must trim [100,120) to [110,120)
            let mut w3 = store.begin_write_lease(&key, 0, Some(110)).unwrap();
            w3.write_chunk(Bytes::from(vec![b'C'; 110])).await.unwrap();
            w3.commit(true).unwrap();
        }

        let item = store.cache_item(&key).unwrap();
        assert_eq!(item.cached_len, 250);
        assert_eq!(item.valid_ranges, vec![(0, 249)]);

        let all = store
            .read_range(key.clone(), ByteRange { start: 0, end: 249 })
            .await
            .unwrap();
        assert_eq!(&all[0..110], &[b'C'; 110][..]);
        assert_eq!(&all[110..120], &[b'A'; 10][..]);
        assert_eq!(&all[120..180], &[b'B'; 60][..]);
        assert_eq!(&all[180..250], &[b'A'; 70][..]);

        // Reopen from disk and verify exact persistence
        let mut cfg = Config::new(dir.path());
        cfg.metadata_flush_debounce_ms = 0;
        let reopened = CacheStore::open(&cfg).unwrap();
        let all2 = reopened
            .read_range(key, ByteRange { start: 0, end: 249 })
            .await
            .unwrap();
        assert_eq!(all2, all);
    }

    #[tokio::test]
    async fn concurrent_same_offset_leases_do_not_truncate_each_other() {
        let (_dir, store) = test_store(1024 * 1024, 0);
        let url = Url::parse("https://example.com/conc.mp4").unwrap();
        let key = url_key(&url);
        let _g = store.acquire_working(&key, &url);

        let mut w1 = store.begin_write_lease(&key, 0, Some(10)).unwrap();
        let mut w2 = store.begin_write_lease(&key, 0, Some(10)).unwrap();
        w1.write_chunk(Bytes::from_static(b"1111111111"))
            .await
            .unwrap();
        w2.write_chunk(Bytes::from_static(b"2222222222"))
            .await
            .unwrap();
        w1.commit(true).unwrap();
        w2.commit(true).unwrap();

        let data = store
            .read_range(key, ByteRange { start: 0, end: 9 })
            .await
            .unwrap();
        assert_eq!(&data[..], b"2222222222");
    }

    #[tokio::test]
    async fn metadata_debounce_batches_flushes_until_force_flush() {
        let (dir, store) = test_store(1024 * 1024, 60_000);
        let url = Url::parse("https://example.com/debounce.mp4").unwrap();
        let key = url_key(&url);

        {
            let _g = store.acquire_working(&key, &url);
            for i in 0..10u64 {
                let mut w = store.begin_write_lease(&key, i * 10, Some(10)).unwrap();
                w.write_chunk(Bytes::from(vec![i as u8; 10])).await.unwrap();
                w.commit(true).unwrap();
            }
        }

        // With 60s debounce, zero disk flushes happened yet
        assert_eq!(store.metadata_flush_count(), 0);

        store.flush_all().unwrap();
        assert_eq!(store.metadata_flush_count(), 1);

        let cfg = Config::new(dir.path());
        let reopened = CacheStore::open(&cfg).unwrap();
        assert_eq!(reopened.cache_item(&key).unwrap().cached_len, 100);
    }

    #[tokio::test]
    async fn lru_eviction_and_working_protection() {
        let (_dir, store) = test_store(20, 0);
        let u1 = Url::parse("https://example.com/1.mp4").unwrap();
        let u2 = Url::parse("https://example.com/2.mp4").unwrap();
        let u3 = Url::parse("https://example.com/3.mp4").unwrap();
        let k1 = url_key(&u1);
        let k2 = url_key(&u2);
        let k3 = url_key(&u3);

        {
            let _g1 = store.acquire_working(&k1, &u1);
            let mut w = store.begin_write_lease(&k1, 0, Some(10)).unwrap();
            w.write_chunk(Bytes::from(vec![1u8; 10])).await.unwrap();
            w.commit(true).unwrap();
            assert_eq!(store.delete_url(&k1), Err(StreamCacheError::Busy));
        }

        tokio::time::sleep(std::time::Duration::from_millis(5)).await;

        let _g2 = store.acquire_working(&k2, &u2);
        {
            let mut w = store.begin_write_lease(&k2, 0, Some(10)).unwrap();
            w.write_chunk(Bytes::from(vec![2u8; 10])).await.unwrap();
            w.commit(true).unwrap();
        }

        {
            let _g3 = store.acquire_working(&k3, &u3);
            let mut w = store.begin_write_lease(&k3, 0, Some(10)).unwrap();
            w.write_chunk(Bytes::from(vec![3u8; 10])).await.unwrap();
            w.commit(true).unwrap();
        }

        assert!(store.cache_item(&k1).is_none());
        assert!(store.cache_item(&k2).is_some());
        assert!(store.cache_item(&k3).is_some());

        assert_eq!(store.evict_for(15), Err(StreamCacheError::CacheFull));
        // set_max_cache_bytes below active working size returns CacheFull (P2-3)
        assert_eq!(
            store.set_max_cache_bytes(5),
            Err(StreamCacheError::CacheFull)
        );
    }

    #[tokio::test]
    async fn crash_recovery_quarantines_corrupt_cleans_orphans_and_clamps_truncated() {
        let dir = TempDir::new().unwrap();
        let mut cfg = Config::new(dir.path());
        cfg.max_cache_bytes = 1024 * 1024;
        cfg.metadata_flush_debounce_ms = 0;

        let url = Url::parse("https://example.com/recover.mp4").unwrap();
        let key = url_key(&url);

        {
            let store = CacheStore::open(&cfg).unwrap();
            let _g = store.acquire_working(&key, &url);
            store
                .update_response_meta(&key, Some(100), Some(&url), &HeaderMap::new())
                .unwrap();
            let mut w = store.begin_write_lease(&key, 0, Some(50)).unwrap();
            w.write_chunk(Bytes::from(vec![7u8; 50])).await.unwrap();
            w.commit(true).unwrap();
        }

        // Truncate committed segment file to 20 bytes, add orphan .seg, orphan unit dir, corrupt .json
        let unit_dir = dir.path().join("units").join(&key);
        let seg_file = fs::read_dir(&unit_dir)
            .unwrap()
            .flatten()
            .find(|e| e.path().extension().and_then(|s| s.to_str()) == Some("seg"))
            .unwrap()
            .path();
        File::options()
            .write(true)
            .open(&seg_file)
            .unwrap()
            .set_len(20)
            .unwrap();
        fs::write(unit_dir.join("999.seg"), b"orphan").unwrap();
        fs::create_dir_all(dir.path().join("units").join("orphan_dir_without_json")).unwrap();
        fs::write(
            dir.path().join("units").join("badkey.json"),
            b"{not valid json",
        )
        .unwrap();

        let reopened = CacheStore::open(&cfg).unwrap();
        let item = reopened.cache_item(&key).unwrap();
        assert_eq!(item.cached_len, 20);
        assert!(!unit_dir.join("999.seg").exists());
        assert!(!dir
            .path()
            .join("units")
            .join("orphan_dir_without_json")
            .exists());
        assert!(dir.path().join("units").join(".corrupt").exists());
    }
}
