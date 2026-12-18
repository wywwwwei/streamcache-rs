use std::collections::BTreeMap;
use std::sync::Arc;

use bytes::Bytes;
use streamcache_cache::{CacheStore, WorkingGuard, FILE_READ_CHUNK_SIZE};
use streamcache_core::{
    plan_sources, ByteRange, Config, ContentRange, HeaderMap, NetworkRange, RequestedRange,
    SourcePlan, StreamCacheError, Transport,
};
use streamcache_downloader::{DownloadCoordinator, JobSpec, JobSubscription, PrefetchGuard};
use tokio_util::sync::CancellationToken;
use url::Url;

/// Client request passed into `CacheEngine::open_reader`.
#[derive(Debug, Clone)]
pub struct DataRequest {
    pub url: Url,
    pub range: RequestedRange,
    pub headers: HeaderMap,
}

/// Prepared response metadata ready to be translated into HTTP status & headers.
#[derive(Debug, Clone)]
pub struct PreparedResponse {
    pub status: u16,
    pub total_length: Option<u64>,
    pub content_range: Option<ContentRange>,
    pub content_length: Option<u64>,
    pub headers: HeaderMap,
    pub content_type: Option<String>,
    pub passthrough: bool,
}

/// Sequential streaming reader backed by `CacheStore` and `DownloadCoordinator`.
///
/// All upstream validation, write leases, single-flight deduplication, and
/// background prefetch-to-disk are delegated to `DownloadCoordinator`.
pub struct Reader {
    config: Arc<Config>,
    store: Arc<CacheStore>,
    coordinator: Arc<DownloadCoordinator>,
    transport: Option<Arc<dyn Transport>>,
    key: String,
    canonical_url: Url,
    request: DataRequest,
    _guard: WorkingGuard,
    cancel: CancellationToken,

    // Sequential plan execution state
    plans: Vec<SourcePlan>,
    plan_index: usize,
    prepared: Option<PreparedResponse>,
    pending_subs: BTreeMap<usize, JobSubscription>,
    prefetch_guards: BTreeMap<usize, PrefetchGuard>,
    active_source: Option<ActiveSource>,
    bytes_read: u64,
    cache_hit_bytes: u64,
}

enum ActiveSource {
    File { cursor: u64, end: u64 },
    Network(Box<JobSubscription>),
}

impl Reader {
    pub(crate) fn new(
        config: Arc<Config>,
        store: Arc<CacheStore>,
        coordinator: Arc<DownloadCoordinator>,
        transport: Option<Arc<dyn Transport>>,
        request: DataRequest,
    ) -> Result<Self, StreamCacheError> {
        let (canonical_url, key) = config.cache_key_for_url(&request.url);
        let guard = store.acquire_working(&key, &canonical_url);

        Ok(Self {
            config,
            store,
            coordinator,
            transport,
            key,
            canonical_url,
            request,
            _guard: guard,
            cancel: CancellationToken::new(),
            plans: Vec::new(),
            plan_index: 0,
            prepared: None,
            pending_subs: BTreeMap::new(),
            prefetch_guards: BTreeMap::new(),
            active_source: None,
            bytes_read: 0,
            cache_hit_bytes: 0,
        })
    }

    pub fn cancel_token(&self) -> CancellationToken {
        self.cancel.clone()
    }

    pub fn bytes_read(&self) -> u64 {
        self.bytes_read
    }

    pub fn cache_hit_bytes(&self) -> u64 {
        self.cache_hit_bytes
    }

    pub fn source_count(&self) -> usize {
        self.plans.len()
    }

    async fn activate_network_source(
        &self,
        range: NetworkRange,
    ) -> Result<JobSubscription, StreamCacheError> {
        let transport = self
            .transport
            .as_ref()
            .ok_or_else(|| StreamCacheError::Transport("no transport configured".into()))?;
        let spec = JobSpec {
            cache_key: self.key.clone(),
            canonical_url: self.canonical_url.clone(),
            request_url: self.request.url.clone(),
            range,
            headers: self.request.headers.clone(),
            persist: true,
        };
        self.coordinator
            .submit(Arc::clone(transport), spec, self.cancel.clone())
            .await
    }

    fn trigger_prefetch(&mut self, from_index: usize) {
        let max_prefetch = self.config.max_prefetch_network_sources as usize;
        if max_prefetch == 0 {
            return;
        }
        let Some(transport) = self.transport.as_ref() else {
            return;
        };
        let mut started = 0usize;
        for idx in from_index..self.plans.len() {
            if started >= max_prefetch {
                break;
            }
            if self.pending_subs.contains_key(&idx) {
                continue;
            }
            if self.prefetch_guards.contains_key(&idx) {
                started += 1;
                continue;
            }
            if let SourcePlan::Network { range } = self.plans[idx] {
                let spec = JobSpec {
                    cache_key: self.key.clone(),
                    canonical_url: self.canonical_url.clone(),
                    request_url: self.request.url.clone(),
                    range,
                    headers: self.request.headers.clone(),
                    persist: true,
                };
                if let Some(guard) = self.coordinator.prefetch(Arc::clone(transport), spec) {
                    self.prefetch_guards.insert(idx, guard);
                }
                started += 1;
            }
        }
    }

    /// Resolve response headers and total length before sending HTTP headers
    /// downstream (deferred response headers). Uses a single activation path
    /// shared with `next_chunk()` (fixes P0-3 and P0-4).
    pub async fn prepare(&mut self) -> Result<PreparedResponse, StreamCacheError> {
        if let Some(ref prep) = self.prepared {
            return Ok(prep.clone());
        }

        let snap = self
            .store
            .snapshot(&self.key)
            .ok_or_else(|| StreamCacheError::Internal("working unit missing".into()))?;

        let plans = plan_sources(self.request.range, &snap.range_set, snap.total_length)?;
        tracing::debug!(
            key = %&self.key[..self.key.len().min(12)],
            range = ?self.request.range,
            known_total = ?snap.total_length,
            plans = ?plans,
            "reader planned sources"
        );
        self.plans = plans;

        // Case 1: Empty plan (0-byte resource with Full request)
        if self.plans.is_empty() {
            let prep = PreparedResponse {
                status: 200,
                total_length: Some(0),
                content_range: None,
                content_length: Some(0),
                headers: snap.headers.clone(),
                content_type: snap.headers.get("content-type").map(str::to_string),
                passthrough: false,
            };
            self.prepared = Some(prep.clone());
            return Ok(prep);
        }

        // Case 2: Total length already known from cache metadata
        if let Some(total) = snap.total_length {
            let resolved = self
                .request
                .range
                .resolve(total)?
                .ok_or(StreamCacheError::RangeUnsatisfiable { total })?;
            let prep = build_prepared_from_known(
                self.request.range.is_partial(),
                resolved,
                total,
                &snap.headers,
            );
            // Do NOT prefetch index 0 here: index 0 is started as a foreground job in next_chunk()
            // so client disconnects/seeks immediately cancel upstream downloads.
            self.prepared = Some(prep.clone());
            return Ok(prep);
        }

        // Case 3: Total length unknown — activate the first network source once
        // and stash its already-validated JobSubscription for next_chunk() (fixes P0-4!)
        let first_net_idx = self
            .plans
            .iter()
            .position(|p| matches!(p, SourcePlan::Network { .. }))
            .ok_or_else(|| {
                StreamCacheError::Internal("unknown total length without network plan".into())
            })?;

        let net_range = match self.plans[first_net_idx] {
            SourcePlan::Network { range } => range,
            _ => unreachable!(),
        };

        let sub = self.activate_network_source(net_range).await?;
        let validated = match &sub {
            JobSubscription::Live { validated, .. }
            | JobSubscription::WaitCached { validated, .. } => validated.clone(),
        };

        let prep = if validated.passthrough {
            PreparedResponse {
                status: validated.status,
                total_length: validated.total_length,
                content_range: validated.content_range,
                content_length: validated.stream_len,
                headers: validated.headers.clone(),
                content_type: validated.content_type.clone(),
                passthrough: true,
            }
        } else if let Some(total) = validated.total_length {
            let resolved = self
                .request
                .range
                .resolve(total)?
                .ok_or(StreamCacheError::RangeUnsatisfiable { total })?;
            build_prepared_from_known(
                self.request.range.is_partial(),
                resolved,
                total,
                &validated.headers,
            )
        } else {
            // Total still unknown (e.g. 206 bytes X-Y/* or chunked 200)
            let total_planned_len = if first_net_idx == 0 {
                validated.stream_len
            } else {
                // Sum prefix file bytes + network stream_len if known
                let prefix_bytes: u64 = self.plans[..first_net_idx]
                    .iter()
                    .map(|p| match p {
                        SourcePlan::File { range } => range.len(),
                        SourcePlan::Network { .. } => 0,
                    })
                    .sum();
                validated.stream_len.map(|l| prefix_bytes.saturating_add(l))
            };
            let content_range = if self.request.range.is_partial() {
                if first_net_idx == 0 {
                    validated.content_range
                } else if let (Some(SourcePlan::File { range: first_r }), Some(cr)) =
                    (self.plans.first(), validated.content_range)
                {
                    Some(ContentRange {
                        range: ByteRange {
                            start: first_r.start,
                            end: cr.range.end,
                        },
                        total: cr.total,
                    })
                } else {
                    validated.content_range
                }
            } else {
                None
            };
            PreparedResponse {
                status: if self.request.range.is_partial() {
                    206
                } else {
                    validated.status
                },
                total_length: validated.total_length,
                content_range,
                content_length: total_planned_len,
                headers: validated.headers.clone(),
                content_type: validated.content_type.clone(),
                passthrough: false,
            }
        };

        // Store validated subscription so next_chunk() never waits for headers twice!
        self.pending_subs.insert(first_net_idx, sub);
        self.prepared = Some(prep.clone());
        Ok(prep)
    }

    /// Read the next chunk of bytes in strict sequential order. Returns `Ok(None)` at EOF.
    pub async fn next_chunk(&mut self) -> Result<Option<Bytes>, StreamCacheError> {
        if self.cancel.is_cancelled() {
            return Err(StreamCacheError::UpstreamCancelled);
        }

        loop {
            match self.active_source.take() {
                Some(ActiveSource::File { cursor, end }) => {
                    if cursor <= end {
                        let chunk_end = cursor
                            .saturating_add(FILE_READ_CHUNK_SIZE as u64 - 1)
                            .min(end);
                        let data = self
                            .store
                            .read_range(
                                self.key.clone(),
                                ByteRange {
                                    start: cursor,
                                    end: chunk_end,
                                },
                            )
                            .await?;
                        let next_cursor = chunk_end.saturating_add(1);
                        if next_cursor <= end {
                            self.active_source = Some(ActiveSource::File {
                                cursor: next_cursor,
                                end,
                            });
                        }
                        self.bytes_read += data.len() as u64;
                        self.cache_hit_bytes += data.len() as u64;
                        return Ok(Some(data));
                    }
                }
                Some(ActiveSource::Network(mut sub)) => match sub.as_mut() {
                    JobSubscription::Live { rx, .. } => {
                        let next = tokio::select! {
                            _ = self.cancel.cancelled() => return Err(StreamCacheError::UpstreamCancelled),
                            item = rx.recv() => item,
                        };
                        match next {
                            Some(Ok(chunk)) => {
                                self.bytes_read += chunk.len() as u64;
                                self.active_source = Some(ActiveSource::Network(sub));
                                return Ok(Some(chunk));
                            }
                            Some(Err(e)) => return Err(e),
                            None => {
                                // Current network source finished cleanly
                                self.trigger_prefetch(self.plan_index);
                                continue;
                            }
                        }
                    }
                    JobSubscription::WaitCached { done_rx, range, .. } => {
                        // Wait for single-flight job to commit to disk, then switch to File reading
                        let mut rx = done_rx.clone();
                        loop {
                            if let Some(res) = rx.borrow().clone() {
                                res?;
                                break;
                            }
                            tokio::select! {
                                _ = self.cancel.cancelled() => return Err(StreamCacheError::UpstreamCancelled),
                                changed = rx.changed() => {
                                    if changed.is_err() {
                                        break;
                                    }
                                }
                            }
                        }
                        self.active_source = Some(ActiveSource::File {
                            cursor: range.start,
                            end: range.end,
                        });
                        continue;
                    }
                },
                None => {}
            }

            // Advance to next planned source
            if self.plan_index >= self.plans.len() {
                return Ok(None);
            }

            let idx = self.plan_index;
            let plan = self.plans[idx].clone();
            self.plan_index += 1;

            match plan {
                SourcePlan::File { range } => {
                    self.active_source = Some(ActiveSource::File {
                        cursor: range.start,
                        end: range.end,
                    });
                    self.trigger_prefetch(self.plan_index);
                }
                SourcePlan::Network { range } => {
                    // Check if already activated during prepare() (P0-4)
                    if let Some(sub) = self.pending_subs.remove(&idx) {
                        self.active_source = Some(ActiveSource::Network(Box::new(sub)));
                        self.trigger_prefetch(self.plan_index);
                        continue;
                    }

                    // Check if background prefetch already cached this exact gap on disk! (P1-3)
                    if let NetworkRange::Closed(want) = range {
                        if let Some(snap) = self.store.snapshot(&self.key) {
                            if snap.range_set.covers(want) {
                                self.prefetch_guards.remove(&idx);
                                self.active_source = Some(ActiveSource::File {
                                    cursor: want.start,
                                    end: want.end,
                                });
                                self.trigger_prefetch(self.plan_index);
                                continue;
                            }
                        }
                    }

                    let sub = self.activate_network_source(range).await?;
                    self.prefetch_guards.remove(&idx);
                    self.active_source = Some(ActiveSource::Network(Box::new(sub)));
                    self.trigger_prefetch(self.plan_index);
                }
            }
        }
    }
}

impl Drop for Reader {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}

fn build_prepared_from_known(
    is_partial: bool,
    resolved: ByteRange,
    total: u64,
    headers: &HeaderMap,
) -> PreparedResponse {
    let status = if is_partial { 206 } else { 200 };
    let content_range = if is_partial {
        Some(ContentRange {
            range: resolved,
            total: Some(total),
        })
    } else {
        None
    };
    PreparedResponse {
        status,
        total_length: Some(total),
        content_range,
        content_length: Some(resolved.len()),
        headers: headers.clone(),
        content_type: headers.get("content-type").map(str::to_string),
        passthrough: false,
    }
}
