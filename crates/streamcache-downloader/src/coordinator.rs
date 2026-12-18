use std::collections::HashMap;
use std::sync::Arc;

use bytes::Bytes;
use parking_lot::Mutex;
use streamcache_cache::{CacheStore, LeaseReader, WriteLease};
use streamcache_core::{
    validate_response, ByteRange, Config, HeaderMap, NetworkRange, ResponsePolicy,
    StreamCacheError, Transport, UpstreamRequest, ValidatedResponse, FORWARDED_REQUEST_HEADERS,
};
use tokio::sync::{mpsc, watch, Notify};
use tokio_util::sync::CancellationToken;
use url::Url;

use crate::flow_gate::FlowGate;

/// Specification for a single-flight download job.
#[derive(Debug, Clone)]
pub struct JobSpec {
    pub cache_key: String,
    pub canonical_url: Url,
    pub request_url: Url,
    pub range: NetworkRange,
    pub headers: HeaderMap,
    /// When `false`, the job streams without persisting to `CacheStore`.
    pub persist: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct FlightKey {
    cache_key: String,
    range_kind: RangeKey,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum RangeKey {
    Full,
    Closed(u64, u64),
    OpenEnded(u64),
    Suffix(u64),
}

impl From<NetworkRange> for RangeKey {
    fn from(r: NetworkRange) -> Self {
        match r {
            NetworkRange::Full => Self::Full,
            NetworkRange::Closed(b) => Self::Closed(b.start, b.end),
            NetworkRange::OpenEnded { start } => Self::OpenEnded(start),
            NetworkRange::Suffix(n) => Self::Suffix(n),
        }
    }
}

/// Subscription returned to a `Reader` or `HlsService` caller.
pub enum JobSubscription {
    /// Live streaming subscription attached to an active `DownloadJob`.
    Live {
        validated: ValidatedResponse,
        final_url: Url,
        rx: mpsc::Receiver<Result<Bytes, StreamCacheError>>,
        _cancel_guard: SubscriberGuard,
    },
    /// Attached to an already-started single-flight job; can read directly from
    /// `lease_reader` as soon as `progress_rx` reaches `range.end + 1`, or fall back
    /// to `CacheStore` once `done_rx` resolves.
    WaitCached {
        validated: ValidatedResponse,
        final_url: Url,
        done_rx: watch::Receiver<Option<Result<(), StreamCacheError>>>,
        progress_rx: watch::Receiver<u64>,
        lease_reader: Option<LeaseReader>,
        cache_key: String,
        range: ByteRange,
    },
}

impl JobSubscription {
    /// Detach a `Live` subscription so a bounded widened upstream fetch can finish
    /// writing its remaining tail to disk in the background after the client's exact
    /// requested bytes have already been delivered.
    pub fn detach_to_background(&mut self) {
        if let Self::Live { _cancel_guard, .. } = self {
            _cancel_guard.detach_to_background();
        }
    }
}

/// Drops a subscriber reference; if all subscribers drop on a non-background job,
/// cancels the underlying upstream transport.
pub struct SubscriberGuard {
    state: Arc<JobShared>,
    detached: bool,
}

impl SubscriberGuard {
    pub fn detach_to_background(&mut self) {
        if self.detached {
            return;
        }
        self.detached = true;
        let mut inner = self.state.inner.lock();
        inner.subscribers = inner.subscribers.saturating_sub(1);
        if inner.subscribers == 0 {
            inner.background = true;
        }
    }
}

impl Drop for SubscriberGuard {
    fn drop(&mut self) {
        if self.detached {
            return;
        }
        let mut inner = self.state.inner.lock();
        inner.subscribers = inner.subscribers.saturating_sub(1);
        if inner.subscribers == 0 && !inner.background {
            self.state.cancel.cancel();
        }
    }
}

/// Ties a background prefetch job's lifetime to the `Reader` that spawned it.
/// When all prefetch owners drop and no foreground subscriber has taken over,
/// cancels the upstream download so closing/seeking a player does not leak
/// background traffic or hold `WorkingGuard` locks on idle units.
pub struct PrefetchGuard {
    state: Arc<JobShared>,
}

impl Drop for PrefetchGuard {
    fn drop(&mut self) {
        let mut inner = self.state.inner.lock();
        inner.prefetch_refs = inner.prefetch_refs.saturating_sub(1);
        if inner.background && inner.subscribers == 0 && inner.prefetch_refs == 0 {
            self.state.cancel.cancel();
        }
    }
}

struct JobShared {
    cancel: CancellationToken,
    inner: Mutex<JobInner>,
    header_ready: Notify,
}

struct JobInner {
    validated: Option<Result<(ValidatedResponse, Url), StreamCacheError>>,
    lease_reader: Option<LeaseReader>,
    subscribers: usize,
    prefetch_refs: usize,
    background: bool,
    emitted_any: bool,
    live_txs: Vec<mpsc::Sender<Result<Bytes, StreamCacheError>>>,
}

struct ActiveJob {
    shared: Arc<JobShared>,
    done_rx: watch::Receiver<Option<Result<(), StreamCacheError>>>,
    progress_rx: watch::Receiver<u64>,
}

/// Single-flight download orchestrator (`DownloadCoordinator`).
///
/// Sole owner of upstream `Transport::start` calls and `CacheStore::begin_write_lease`
/// writes for progressive playback, HLS playlists/segments, preloading, and prefetching.
pub struct DownloadCoordinator {
    config: Arc<Config>,
    store: Arc<CacheStore>,
    flights: Arc<Mutex<HashMap<FlightKey, Arc<ActiveJob>>>>,
}

impl DownloadCoordinator {
    pub fn new(config: Arc<Config>, store: Arc<CacheStore>) -> Arc<Self> {
        Arc::new(Self {
            config,
            store,
            flights: Arc::new(Mutex::new(HashMap::new())),
        })
    }

    /// Submit a foreground download request (single-flight by `(cache_key, range)`),
    /// wait for unified response validation, and return a `JobSubscription`.
    pub async fn submit(
        self: &Arc<Self>,
        transport: Arc<dyn Transport>,
        spec: JobSpec,
        cancel: CancellationToken,
    ) -> Result<JobSubscription, StreamCacheError> {
        let fkey = FlightKey {
            cache_key: spec.cache_key.clone(),
            range_kind: spec.range.into(),
        };

        const MAX_COVERING_COALESCE_BYTES: u64 = 2 * 1024 * 1024;

        let (job, rx_opt, covering_want) = {
            let mut flights = self.flights.lock();
            if let Some(existing) = flights
                .get(&fkey)
                .filter(|j| !j.shared.cancel.is_cancelled())
            {
                let mut inner = existing.shared.inner.lock();
                // Foreground subscriber takes ownership so cancelling/seeking stops upstream
                inner.background = false;
                tracing::debug!(
                    key = %&spec.cache_key[..spec.cache_key.len().min(12)],
                    range = ?spec.range,
                    emitted_any = inner.emitted_any,
                    "single-flight download coalesced"
                );
                if !inner.emitted_any {
                    let (tx, rx) = mpsc::channel(16);
                    inner.live_txs.push(tx);
                    inner.subscribers += 1;
                    (Arc::clone(existing), Some(rx), None)
                } else {
                    inner.subscribers += 1;
                    (Arc::clone(existing), None, None)
                }
            } else if let (true, NetworkRange::Closed(want)) = (spec.persist, spec.range) {
                // Check if an in-flight bounded fetch already covers `want` (e.g. a widened
                // probe/seek window downloading adjacent 64 KiB ranges in a single RTT).
                let covering = flights.iter().find_map(|(k, j)| {
                    if k.cache_key != spec.cache_key || j.shared.cancel.is_cancelled() {
                        return None;
                    }
                    if let RangeKey::Closed(s, e) = k.range_kind {
                        let span = e.saturating_sub(s).saturating_add(1);
                        if s <= want.start && e >= want.end && span <= MAX_COVERING_COALESCE_BYTES {
                            return Some(Arc::clone(j));
                        }
                    }
                    None
                });
                if let Some(existing) = covering {
                    tracing::debug!(
                        key = %&spec.cache_key[..spec.cache_key.len().min(12)],
                        want = ?want,
                        "coalesced onto covering bounded flight"
                    );
                    (existing, None, Some(want))
                } else {
                    let (tx, rx) = mpsc::channel(16);
                    let job =
                        self.spawn_job(fkey.clone(), transport, spec.clone(), false, Some(tx));
                    flights.insert(fkey, Arc::clone(&job));
                    (job, Some(rx), None)
                }
            } else {
                let (tx, rx) = mpsc::channel(16);
                let job = self.spawn_job(fkey.clone(), transport, spec.clone(), false, Some(tx));
                flights.insert(fkey, Arc::clone(&job));
                (job, Some(rx), None)
            }
        };

        // Wait for upstream headers + validation (cancellable by caller)
        let (validated, final_url) = loop {
            let notified = job.shared.header_ready.notified();
            if let Some(res) = job.shared.inner.lock().validated.clone() {
                break res?;
            }
            tokio::select! {
                _ = cancel.cancelled() => {
                    if covering_want.is_none() {
                        let _guard = SubscriberGuard {
                            state: Arc::clone(&job.shared),
                            detached: false,
                        };
                    }
                    return Err(StreamCacheError::UpstreamCancelled);
                }
                _ = notified => {}
            }
        };

        match rx_opt {
            Some(rx) => Ok(JobSubscription::Live {
                validated,
                final_url,
                rx,
                _cancel_guard: SubscriberGuard {
                    state: Arc::clone(&job.shared),
                    detached: false,
                },
            }),
            None => {
                let lease_reader = job.shared.inner.lock().lease_reader.clone();
                if let Some(want) = covering_want {
                    let range = if let Some(total) = validated.total_length {
                        if total == 0 || want.start >= total {
                            return Err(StreamCacheError::RangeUnsatisfiable { total });
                        }
                        ByteRange {
                            start: want.start,
                            end: want.end.min(total - 1),
                        }
                    } else {
                        want
                    };
                    return Ok(JobSubscription::WaitCached {
                        validated,
                        final_url,
                        done_rx: job.done_rx.clone(),
                        progress_rx: job.progress_rx.clone(),
                        lease_reader,
                        cache_key: spec.cache_key,
                        range,
                    });
                }
                // Attached mid-flight: decrement subscriber ref now and wait for disk commit
                {
                    let mut inner = job.shared.inner.lock();
                    inner.subscribers = inner.subscribers.saturating_sub(1);
                }
                let range = validated.deliver_range.ok_or_else(|| {
                    StreamCacheError::Internal("mid-flight attach without range".into())
                })?;
                Ok(JobSubscription::WaitCached {
                    validated,
                    final_url,
                    done_rx: job.done_rx.clone(),
                    progress_rx: job.progress_rx.clone(),
                    lease_reader,
                    cache_key: spec.cache_key,
                    range,
                })
            }
        }
    }

    /// Trigger a background prefetch job that writes directly to `CacheStore`
    /// without blocking or buffering in a foreground reader (fixes P1-3).
    ///
    /// Returns a `PrefetchGuard` that cancels the background job on drop if no
    /// foreground subscriber has coalesced onto it and no other prefetch owner remains.
    pub fn prefetch(
        self: &Arc<Self>,
        transport: Arc<dyn Transport>,
        spec: JobSpec,
    ) -> Option<PrefetchGuard> {
        let fkey = FlightKey {
            cache_key: spec.cache_key.clone(),
            range_kind: spec.range.into(),
        };
        let mut flights = self.flights.lock();
        if let Some(existing) = flights
            .get(&fkey)
            .filter(|j| !j.shared.cancel.is_cancelled())
        {
            let mut inner = existing.shared.inner.lock();
            if inner.background {
                inner.prefetch_refs += 1;
                return Some(PrefetchGuard {
                    state: Arc::clone(&existing.shared),
                });
            }
            return None;
        }
        let job = self.spawn_job(fkey.clone(), transport, spec.clone(), true, None);
        tracing::debug!(
            key = %&spec.cache_key[..spec.cache_key.len().min(12)],
            range = ?spec.range,
            "background prefetch job started"
        );
        let guard = PrefetchGuard {
            state: Arc::clone(&job.shared),
        };
        flights.insert(fkey, job);
        Some(guard)
    }

    /// Start a detached background prefetch job (e.g. HLS initial segment prefetch).
    /// Remains cancellable via `cancel_background_jobs()` / `cancel_background_jobs_for()`.
    pub fn prefetch_detached(self: &Arc<Self>, transport: Arc<dyn Transport>, spec: JobSpec) {
        let fkey = FlightKey {
            cache_key: spec.cache_key.clone(),
            range_kind: spec.range.into(),
        };
        let mut flights = self.flights.lock();
        if flights
            .get(&fkey)
            .is_some_and(|j| !j.shared.cancel.is_cancelled())
        {
            return;
        }
        let job = self.spawn_job(fkey.clone(), transport, spec.clone(), true, None);
        job.shared.inner.lock().prefetch_refs = 0;
        tracing::debug!(
            key = %&spec.cache_key[..spec.cache_key.len().min(12)],
            range = ?spec.range,
            "detached background prefetch job started"
        );
        flights.insert(fkey, job);
    }

    /// Cancel all purely background prefetch jobs (`background == true && subscribers == 0`).
    /// Returns the number of jobs cancelled.
    pub fn cancel_background_jobs(&self) -> usize {
        let flights = self.flights.lock();
        let mut cancelled = 0usize;
        for job in flights.values() {
            let inner = job.shared.inner.lock();
            if inner.background && inner.subscribers == 0 && !job.shared.cancel.is_cancelled() {
                job.shared.cancel.cancel();
                cancelled += 1;
            }
        }
        if cancelled > 0 {
            tracing::debug!(cancelled = cancelled, "cancelled background prefetch jobs");
        }
        cancelled
    }

    /// Cancel purely background prefetch jobs for a specific `cache_key`.
    /// Returns the number of jobs cancelled.
    pub fn cancel_background_jobs_for(&self, cache_key: &str) -> usize {
        let flights = self.flights.lock();
        let mut cancelled = 0usize;
        for (fkey, job) in flights.iter() {
            if fkey.cache_key != cache_key {
                continue;
            }
            let inner = job.shared.inner.lock();
            if inner.background && inner.subscribers == 0 && !job.shared.cancel.is_cancelled() {
                job.shared.cancel.cancel();
                cancelled += 1;
            }
        }
        if cancelled > 0 {
            tracing::debug!(
                key = %&cache_key[..cache_key.len().min(12)],
                cancelled = cancelled,
                "cancelled background prefetch jobs for key"
            );
        }
        cancelled
    }

    /// Returns `true` if a non-cancelled bounded in-flight job already covers `want`.
    pub fn has_covering_flight(&self, cache_key: &str, want: ByteRange) -> bool {
        const MAX_COVERING_COALESCE_BYTES: u64 = 2 * 1024 * 1024;
        let flights = self.flights.lock();
        flights.iter().any(|(k, j)| {
            if k.cache_key != cache_key || j.shared.cancel.is_cancelled() {
                return false;
            }
            if let RangeKey::Closed(s, e) = k.range_kind {
                let span = e.saturating_sub(s).saturating_add(1);
                s <= want.start && e >= want.end && span <= MAX_COVERING_COALESCE_BYTES
            } else {
                false
            }
        })
    }

    fn spawn_job(
        self: &Arc<Self>,
        fkey: FlightKey,
        transport: Arc<dyn Transport>,
        spec: JobSpec,
        background: bool,
        initial_tx: Option<mpsc::Sender<Result<Bytes, StreamCacheError>>>,
    ) -> Arc<ActiveJob> {
        let (done_tx, done_rx) = watch::channel(None);
        let (progress_tx, progress_rx) = watch::channel(0u64);
        let subscribers = usize::from(initial_tx.is_some());
        let prefetch_refs = usize::from(background);
        let live_txs = initial_tx.into_iter().collect();

        let shared = Arc::new(JobShared {
            cancel: CancellationToken::new(),
            inner: Mutex::new(JobInner {
                validated: None,
                lease_reader: None,
                subscribers,
                prefetch_refs,
                background,
                emitted_any: false,
                live_txs,
            }),
            header_ready: Notify::new(),
        });

        let job = Arc::new(ActiveJob {
            shared: Arc::clone(&shared),
            done_rx,
            progress_rx,
        });

        let coord = Arc::clone(self);
        tokio::spawn(async move {
            let outcome = coord.run_job(transport, spec, &shared, &progress_tx).await;
            let _ = done_tx.send(Some(outcome));
            let mut flights = coord.flights.lock();
            if flights
                .get(&fkey)
                .is_some_and(|cur| Arc::ptr_eq(&cur.shared, &shared))
            {
                flights.remove(&fkey);
            }
        });

        job
    }

    fn build_upstream_headers(&self, client_headers: &HeaderMap) -> HeaderMap {
        let mut out = HeaderMap::new();
        for (k, v) in client_headers.iter() {
            let lower = k.to_ascii_lowercase();
            if FORWARDED_REQUEST_HEADERS.contains(&lower.as_str()) {
                out.insert(k.to_string(), v.to_string());
            }
        }
        for (k, v) in &self.config.extra_request_headers {
            out.insert(k.clone(), v.clone());
        }
        // Explicitly request uncompressed representation for byte-range cache safety (P0-5)
        out.insert("accept-encoding", "identity");
        out
    }

    async fn run_job(
        &self,
        transport: Arc<dyn Transport>,
        spec: JobSpec,
        shared: &Arc<JobShared>,
        progress_tx: &watch::Sender<u64>,
    ) -> Result<(), StreamCacheError> {
        let _working = self
            .store
            .acquire_working(&spec.cache_key, &spec.canonical_url);

        let mut upstream_url = spec.request_url.clone();
        upstream_url.set_fragment(None);

        let req = UpstreamRequest {
            url: upstream_url,
            headers: self.build_upstream_headers(&spec.headers),
            range: spec.range.to_range_spec(),
            timeout_ms: self.config.download_timeout_ms,
            idle_timeout_ms: self.config.idle_timeout_ms,
            follow_redirects: self.config.follow_redirects,
        };

        let mut gate = match FlowGate::start(
            transport.as_ref(),
            req,
            self.config.stream_buffer_high_water,
        ) {
            Ok(g) => g,
            Err(e) => {
                publish_header_result(shared, Err(e.clone()));
                return Err(e);
            }
        };

        let meta = tokio::select! {
            _ = shared.cancel.cancelled() => {
                gate.cancel();
                let err = StreamCacheError::UpstreamCancelled;
                publish_header_result(shared, Err(err.clone()));
                return Err(err);
            }
            res = gate.wait_response(self.config.download_timeout_ms) => match res {
                Ok(m) => m,
                Err(e) => {
                    publish_header_result(shared, Err(e.clone()));
                    return Err(e);
                }
            }
        };

        let policy = ResponsePolicy::from_config(&self.config);
        let validated = match validate_response(&meta, &spec.range, &self.config, &policy) {
            Ok(v) => v,
            Err(e) => {
                tracing::warn!(
                    url = %spec.request_url,
                    status = meta.status,
                    error = %e,
                    "upstream response validation failed"
                );
                gate.cancel();
                publish_header_result(shared, Err(e.clone()));
                return Err(e);
            }
        };
        tracing::debug!(
            key = %&spec.cache_key[..spec.cache_key.len().min(12)],
            status = validated.status,
            stream_offset = validated.stream_offset,
            stream_len = ?validated.stream_len,
            final_url = %meta.final_url,
            "upstream response validated"
        );

        // Persist metadata if cacheable
        let mut lease: Option<WriteLease> = None;
        if spec.persist && validated.cacheable {
            if let Err(e) = self.store.update_response_meta(
                &spec.cache_key,
                validated.total_length,
                Some(&meta.final_url),
                &validated.headers,
            ) {
                gate.cancel();
                publish_header_result(shared, Err(e.clone()));
                return Err(e);
            }

            match self.store.begin_write_lease(
                &spec.cache_key,
                validated.stream_offset,
                validated.stream_len,
            ) {
                Ok(l) => {
                    shared.inner.lock().lease_reader = Some(l.reader());
                    lease = Some(l);
                }
                Err(e) => {
                    gate.cancel();
                    publish_header_result(shared, Err(e.clone()));
                    return Err(e);
                }
            }
        }

        publish_header_result(shared, Ok((validated.clone(), meta.final_url.clone())));

        let expected_len = validated.stream_len;
        let mut received: u64 = 0;

        loop {
            let next = tokio::select! {
                _ = shared.cancel.cancelled() => {
                    gate.cancel();
                    if let Some(l) = lease.take() {
                        let _ = l.commit(false);
                    }
                    broadcast_error(shared, StreamCacheError::UpstreamCancelled);
                    return Err(StreamCacheError::UpstreamCancelled);
                }
                res = gate.next_chunk(self.config.idle_timeout_ms) => res,
            };

            match next {
                Ok(Some(chunk)) => {
                    // Check for excess bytes beyond declared stream_len (P0-3)
                    if let Some(exp) = expected_len {
                        if received.saturating_add(chunk.len() as u64) > exp {
                            gate.cancel();
                            if let Some(l) = lease.take() {
                                let _ = l.commit(false);
                            }
                            let err = StreamCacheError::LengthMismatch {
                                expected: exp,
                                actual: received.saturating_add(chunk.len() as u64),
                            };
                            broadcast_error(shared, err.clone());
                            return Err(err);
                        }
                    }

                    if let Some(ref mut l) = lease {
                        if let Err(e) = l.write_chunk(chunk.clone()).await {
                            gate.cancel();
                            if let Some(l2) = lease.take() {
                                let _ = l2.commit(false);
                            }
                            broadcast_error(shared, e.clone());
                            return Err(e);
                        }
                        let _ = progress_tx.send(l.offset().saturating_add(l.written()));
                    }

                    received += chunk.len() as u64;
                    broadcast_chunk(shared, chunk).await;
                }
                Ok(None) => {
                    // Check for early EOF truncation (P0-3)!
                    if let Some(exp) = expected_len {
                        if received < exp {
                            if let Some(l) = lease.take() {
                                let _ = l.commit(false);
                            }
                            let err = StreamCacheError::LengthMismatch {
                                expected: exp,
                                actual: received,
                            };
                            broadcast_error(shared, err.clone());
                            return Err(err);
                        }
                    }

                    if let Some(l) = lease.take() {
                        if let Err(e) = l.commit(true) {
                            broadcast_error(shared, e.clone());
                            return Err(e);
                        }
                    }
                    // Close live subscriber channels cleanly (EOF)
                    shared.inner.lock().live_txs.clear();
                    return Ok(());
                }
                Err(e) => {
                    if let Some(l) = lease.take() {
                        let _ = l.commit(false);
                    }
                    broadcast_error(shared, e.clone());
                    return Err(e);
                }
            }
        }
    }
}

fn publish_header_result(
    shared: &Arc<JobShared>,
    res: Result<(ValidatedResponse, Url), StreamCacheError>,
) {
    shared.inner.lock().validated = Some(res);
    shared.header_ready.notify_waiters();
}

async fn broadcast_chunk(shared: &Arc<JobShared>, chunk: Bytes) {
    let txs = {
        let mut inner = shared.inner.lock();
        inner.emitted_any = true;
        inner.live_txs.clone()
    };
    if txs.is_empty() {
        return;
    }
    for tx in txs {
        let _ = tx.send(Ok(chunk.clone())).await;
    }
}

fn broadcast_error(shared: &Arc<JobShared>, err: StreamCacheError) {
    let txs = {
        let mut inner = shared.inner.lock();
        std::mem::take(&mut inner.live_txs)
    };
    for tx in txs {
        let _ = tx.try_send(Err(err.clone()));
    }
}
