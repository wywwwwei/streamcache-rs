use std::collections::BTreeMap;
use std::sync::Arc;

use bytes::Bytes;
use streamcache_cache::{CacheStore, LeaseReader, WorkingGuard, FILE_READ_CHUNK_SIZE};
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
    pending_subs: BTreeMap<usize, PendingSub>,
    prefetch_guards: BTreeMap<usize, PrefetchGuard>,
    active_source: Option<ActiveSource>,
    bytes_read: u64,
    cache_hit_bytes: u64,
}

struct PendingSub {
    sub: JobSubscription,
    deliver_limit: Option<u64>,
}

enum ActiveSource {
    File {
        cursor: u64,
        end: u64,
    },
    InProgressLease {
        lease: LeaseReader,
        cursor: u64,
        end: u64,
    },
    Network {
        sub: Box<JobSubscription>,
        remaining: Option<u64>,
    },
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

    fn widen_network_range(&self, range: NetworkRange) -> (NetworkRange, Option<u64>) {
        let min_win = self.config.min_fetch_window_bytes;
        if min_win == 0 {
            return (range, None);
        }
        let NetworkRange::Closed(orig) = range else {
            return (range, None);
        };
        if orig.len() >= min_win {
            return (range, None);
        }
        // If an in-flight bounded job already covers `orig`, don't widen past its end
        // so `DownloadCoordinator::submit` can coalesce with 0 extra upstream requests.
        if self.coordinator.has_covering_flight(&self.key, orig) {
            return (range, None);
        }
        let mut widened_end = orig.start.saturating_add(min_win - 1);
        if let Some(snap) = self.store.snapshot(&self.key) {
            if let Some(total) = snap.total_length {
                if total == 0 {
                    return (range, None);
                }
                widened_end = widened_end.min(total - 1);
            }
            // Clamp before the next cached segment so we don't overlap already-cached data
            for cached in snap.range_set.as_slice() {
                if cached.start > orig.end {
                    widened_end = widened_end.min(cached.start - 1);
                    break;
                }
            }
        }
        if widened_end <= orig.end {
            return (range, None);
        }
        tracing::debug!(
            key = %&self.key[..self.key.len().min(12)],
            orig = ?orig,
            widened_end = widened_end,
            "widening small network range to min_fetch_window_bytes"
        );
        (
            NetworkRange::Closed(ByteRange {
                start: orig.start,
                end: widened_end,
            }),
            Some(orig.len()),
        )
    }

    async fn activate_network_source(
        &self,
        range: NetworkRange,
    ) -> Result<(JobSubscription, Option<u64>), StreamCacheError> {
        let transport = self
            .transport
            .as_ref()
            .ok_or_else(|| StreamCacheError::Transport("no transport configured".into()))?;
        let (fetch_range, deliver_limit) = self.widen_network_range(range);
        let spec = JobSpec {
            cache_key: self.key.clone(),
            canonical_url: self.canonical_url.clone(),
            request_url: self.request.url.clone(),
            range: fetch_range,
            headers: self.request.headers.clone(),
            persist: true,
        };
        let sub = self
            .coordinator
            .submit(Arc::clone(transport), spec, self.cancel.clone())
            .await?;
        Ok((sub, deliver_limit))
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

        let (sub, deliver_limit) = self.activate_network_source(net_range).await?;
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
            let effective_net_len = match (deliver_limit, validated.stream_len) {
                (Some(lim), Some(sl)) => Some(lim.min(sl)),
                (Some(lim), None) => Some(lim),
                (None, sl) => sl,
            };
            let total_planned_len = if first_net_idx == 0 {
                effective_net_len
            } else {
                // Sum prefix file bytes + network stream_len if known
                let prefix_bytes: u64 = self.plans[..first_net_idx]
                    .iter()
                    .map(|p| match p {
                        SourcePlan::File { range } => range.len(),
                        SourcePlan::Network { .. } => 0,
                    })
                    .sum();
                effective_net_len.map(|l| prefix_bytes.saturating_add(l))
            };
            let clamped_cr = validated.content_range.map(|mut cr| {
                if let Some(lim) = deliver_limit {
                    if lim > 0 {
                        cr.range.end = cr.range.end.min(cr.range.start.saturating_add(lim - 1));
                    }
                }
                cr
            });
            let content_range = if self.request.range.is_partial() {
                if first_net_idx == 0 {
                    clamped_cr
                } else if let (Some(SourcePlan::File { range: first_r }), Some(cr)) =
                    (self.plans.first(), clamped_cr)
                {
                    Some(ContentRange {
                        range: ByteRange {
                            start: first_r.start,
                            end: cr.range.end,
                        },
                        total: cr.total,
                    })
                } else {
                    clamped_cr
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
        self.pending_subs
            .insert(first_net_idx, PendingSub { sub, deliver_limit });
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
                Some(ActiveSource::InProgressLease { lease, cursor, end }) => {
                    if cursor <= end {
                        let chunk_end = cursor
                            .saturating_add(FILE_READ_CHUNK_SIZE as u64 - 1)
                            .min(end);
                        let data = lease
                            .read_range(ByteRange {
                                start: cursor,
                                end: chunk_end,
                            })
                            .await?;
                        let next_cursor = chunk_end.saturating_add(1);
                        if next_cursor <= end {
                            self.active_source = Some(ActiveSource::InProgressLease {
                                lease,
                                cursor: next_cursor,
                                end,
                            });
                        }
                        self.bytes_read += data.len() as u64;
                        self.cache_hit_bytes += data.len() as u64;
                        return Ok(Some(data));
                    }
                }
                Some(ActiveSource::Network { mut sub, remaining }) => match sub.as_mut() {
                    JobSubscription::Live { rx, .. } => {
                        let next = tokio::select! {
                            _ = self.cancel.cancelled() => return Err(StreamCacheError::UpstreamCancelled),
                            item = rx.recv() => item,
                        };
                        match next {
                            Some(Ok(chunk)) => {
                                if let Some(rem) = remaining {
                                    if rem == 0 {
                                        sub.detach_to_background();
                                        self.trigger_prefetch(self.plan_index);
                                        continue;
                                    }
                                    if (chunk.len() as u64) >= rem {
                                        let out = chunk.slice(..rem as usize);
                                        self.bytes_read += out.len() as u64;
                                        // Bounded widened tail finishes writing to disk in background
                                        sub.detach_to_background();
                                        self.trigger_prefetch(self.plan_index);
                                        return Ok(Some(out));
                                    }
                                    let new_rem = rem - chunk.len() as u64;
                                    self.bytes_read += chunk.len() as u64;
                                    self.active_source = Some(ActiveSource::Network {
                                        sub,
                                        remaining: Some(new_rem),
                                    });
                                    return Ok(Some(chunk));
                                }
                                self.bytes_read += chunk.len() as u64;
                                self.active_source = Some(ActiveSource::Network {
                                    sub,
                                    remaining: None,
                                });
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
                    JobSubscription::WaitCached {
                        done_rx,
                        progress_rx,
                        lease_reader,
                        range,
                        ..
                    } => {
                        let end = if let Some(rem) = remaining {
                            if rem == 0 {
                                continue;
                            }
                            range.end.min(range.start.saturating_add(rem - 1))
                        } else {
                            range.end
                        };
                        let needed_end = end.saturating_add(1);
                        let mut drx = done_rx.clone();
                        let mut prx = progress_rx.clone();
                        let lr = lease_reader.clone();

                        // Read directly from the in-flight WriteLease as soon as our
                        // exact needed offset is written, without waiting for a wider
                        // upstream window (e.g. 512 KiB) to finish and commit!
                        let use_lease = loop {
                            if let Some(ref lease) = lr {
                                if range.start >= lease.base_offset() && *prx.borrow() >= needed_end
                                {
                                    break true;
                                }
                            }
                            if let Some(res) = drx.borrow().clone() {
                                res?;
                                break false;
                            }
                            tokio::select! {
                                _ = self.cancel.cancelled() => return Err(StreamCacheError::UpstreamCancelled),
                                p = prx.changed(), if lr.is_some() => {
                                    if p.is_err() {
                                        // Sender dropped; fall through to check done_rx
                                        if let Some(res) = drx.borrow().clone() {
                                            res?;
                                        }
                                        break false;
                                    }
                                }
                                d = drx.changed() => {
                                    if d.is_err() {
                                        break false;
                                    }
                                }
                            }
                        };

                        if use_lease {
                            if let Some(lease) = lr {
                                self.active_source = Some(ActiveSource::InProgressLease {
                                    lease,
                                    cursor: range.start,
                                    end,
                                });
                                continue;
                            }
                        }

                        self.active_source = Some(ActiveSource::File {
                            cursor: range.start,
                            end,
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
                    if let Some(pending) = self.pending_subs.remove(&idx) {
                        self.active_source = Some(ActiveSource::Network {
                            sub: Box::new(pending.sub),
                            remaining: pending.deliver_limit,
                        });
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

                    let (sub, deliver_limit) = self.activate_network_source(range).await?;
                    self.prefetch_guards.remove(&idx);
                    self.active_source = Some(ActiveSource::Network {
                        sub: Box::new(sub),
                        remaining: deliver_limit,
                    });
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
