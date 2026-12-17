use std::collections::BTreeMap;
use std::sync::Arc;

use bytes::Bytes;
use streamcache_cache::{CacheStore, SegmentWriter, WorkingGuard, FILE_READ_CHUNK_SIZE};
use streamcache_core::{
    plan_sources, ByteRange, Config, ContentRange, HeaderMap, NetworkRange, RequestedRange,
    SourcePlan, StreamCacheError, Transport, UpstreamRequest, UpstreamResponseMeta,
    FORWARDED_REQUEST_HEADERS,
};
use tokio_util::sync::CancellationToken;
use url::Url;

use crate::network_stream::NetworkStream;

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

/// Streaming reader that stitches `File` and `Network` sources in strict byte
/// order, writes downloaded gaps to `CacheStore`, and supports prefetch + cancel.
pub struct Reader {
    config: Arc<Config>,
    store: Arc<CacheStore>,
    transport: Option<Arc<dyn Transport>>,
    key: String,
    request: DataRequest,
    _guard: WorkingGuard,
    cancel: CancellationToken,

    // Planning & execution state
    plans: Vec<SourcePlan>,
    plan_index: usize,
    prepared: Option<PreparedResponse>,
    active_file_cursor: Option<(u64, u64)>, // (current_offset, end_inclusive)
    active_net: Option<ActiveNetwork>,
    prefetched: BTreeMap<usize, NetworkStream>,
    passthrough_stream: Option<NetworkStream>,
    bytes_read: u64,
    cache_hit_bytes: u64,
}

struct ActiveNetwork {
    stream: NetworkStream,
    writer: Option<SegmentWriter>,
    remaining_to_deliver: Option<u64>,
}

impl Reader {
    pub(crate) fn new(
        config: Arc<Config>,
        store: Arc<CacheStore>,
        transport: Option<Arc<dyn Transport>>,
        request: DataRequest,
    ) -> Result<Self, StreamCacheError> {
        let (canonical, key) = config.cache_key_for_url(&request.url);
        let guard = store.acquire_working(&key, &canonical);

        Ok(Self {
            config,
            store,
            transport,
            key,
            request,
            _guard: guard,
            cancel: CancellationToken::new(),
            plans: Vec::new(),
            plan_index: 0,
            prepared: None,
            active_file_cursor: None,
            active_net: None,
            prefetched: BTreeMap::new(),
            passthrough_stream: None,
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

    fn channel_slots(&self) -> usize {
        // Approximate 32 KiB per chunk
        (self.config.stream_buffer_high_water / (32 * 1024)).max(2)
    }

    fn build_upstream_headers(&self) -> HeaderMap {
        let mut out = HeaderMap::new();
        for (k, v) in self.request.headers.iter() {
            let lower = k.to_ascii_lowercase();
            if FORWARDED_REQUEST_HEADERS.contains(&lower.as_str()) {
                out.insert(k.to_string(), v.to_string());
            }
        }
        for (k, v) in &self.config.extra_request_headers {
            out.insert(k.clone(), v.clone());
        }
        out
    }

    fn start_network_stream(&self, range: NetworkRange) -> Result<NetworkStream, StreamCacheError> {
        let transport = self
            .transport
            .as_ref()
            .ok_or_else(|| StreamCacheError::Transport("no transport configured".into()))?;
        let req = UpstreamRequest {
            url: self.request.url.clone(),
            headers: self.build_upstream_headers(),
            range: range.to_range_spec(),
            timeout_ms: self.config.download_timeout_ms,
            follow_redirects: true,
        };
        NetworkStream::start(transport.as_ref(), req, self.channel_slots())
    }

    /// Resolve response headers and total length before sending any HTTP headers
    /// to the downstream player (deferred response headers).
    pub async fn prepare(&mut self) -> Result<PreparedResponse, StreamCacheError> {
        if let Some(ref prep) = self.prepared {
            return Ok(prep.clone());
        }

        let snap = self
            .store
            .snapshot(&self.key)
            .ok_or_else(|| StreamCacheError::Internal("working unit missing".into()))?;

        let plans = plan_sources(self.request.range, &snap.range_set, snap.total_length)?;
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
            // Kick off prefetch for first network source(s) if any
            self.trigger_prefetch(0);
            self.prepared = Some(prep.clone());
            return Ok(prep);
        }

        // Case 3: Total length unknown — must wait for the first network source response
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

        let mut stream = self.start_network_stream(net_range)?;
        let meta = tokio::select! {
            _ = self.cancel.cancelled() => {
                stream.cancel();
                return Err(StreamCacheError::UpstreamCancelled);
            }
            res = stream.wait_response(self.config.download_timeout_ms) => res?,
        };

        // Validate HTTP status
        if meta.status != 200 && meta.status != 206 {
            return Err(StreamCacheError::UpstreamStatus(meta.status));
        }

        // Validate Content-Type whitelist
        let ct = meta.content_type().map(str::to_string);
        if !self.config.is_content_type_acceptable(ct.as_deref()) {
            if self.config.passthrough_unaccepted {
                let total = derive_total_length(&meta);
                let prep = PreparedResponse {
                    status: meta.status,
                    total_length: total,
                    content_range: meta.content_range,
                    content_length: meta.content_length,
                    headers: meta.headers.clone(),
                    content_type: ct,
                    passthrough: true,
                };
                self.passthrough_stream = Some(stream);
                self.prepared = Some(prep.clone());
                return Ok(prep);
            } else {
                stream.cancel();
                return Err(StreamCacheError::UnacceptableContentType(
                    ct.unwrap_or_else(|| "unknown".into()),
                ));
            }
        }

        // Check RangeNotSupported: requested non-zero start, upstream replied 200 without Content-Range
        if meta.status == 200 && meta.content_range.is_none() {
            let requested_nonzero = match net_range {
                NetworkRange::Closed(r) => r.start > 0,
                NetworkRange::OpenEnded { start } => start > 0,
                NetworkRange::Suffix(_) => true,
                NetworkRange::Full => false,
            };
            if requested_nonzero {
                stream.cancel();
                return Err(StreamCacheError::RangeNotSupported);
            }
        }

        let total = derive_total_length(&meta);
        self.store
            .update_response_meta(&self.key, total, Some(&meta.final_url), &meta.headers)?;

        // Determine resolved byte range for this response
        let resolved_range = if let Some(cr) = meta.content_range {
            Some(cr.range)
        } else if let Some(t) = total {
            self.request.range.resolve(t)?
        } else {
            None
        };

        // Reconcile the first network plan's concrete offset/length
        let seg_offset = match meta.content_range {
            Some(cr) => cr.range.start,
            None => match net_range {
                NetworkRange::Closed(r) => r.start,
                NetworkRange::OpenEnded { start } => start,
                NetworkRange::Full | NetworkRange::Suffix(_) => 0,
            },
        };
        let seg_expected = meta
            .content_range
            .map(|cr| cr.range.len())
            .or(meta.content_length);

        if let Some(len) = seg_expected {
            if len > 0 {
                self.plans[first_net_idx] = SourcePlan::Network {
                    range: NetworkRange::Closed(ByteRange {
                        start: seg_offset,
                        end: seg_offset + len - 1,
                    }),
                };
            }
        }

        // Stash the already-opened stream so next_chunk() uses it directly
        if first_net_idx == 0 {
            let writer = self
                .store
                .create_segment_writer(&self.key, seg_offset, seg_expected)?;
            self.active_net = Some(ActiveNetwork {
                stream,
                writer: Some(writer),
                remaining_to_deliver: seg_expected,
            });
            self.plan_index = 1;
        } else {
            self.prefetched.insert(first_net_idx, stream);
        }

        let prep = match (resolved_range, total) {
            (Some(r), Some(t)) => {
                build_prepared_from_known(self.request.range.is_partial(), r, t, &meta.headers)
            }
            _ => PreparedResponse {
                status: meta.status,
                total_length: total,
                content_range: meta.content_range,
                content_length: meta.content_length,
                headers: meta.headers.clone(),
                content_type: ct,
                passthrough: false,
            },
        };

        self.prepared = Some(prep.clone());
        Ok(prep)
    }

    fn trigger_prefetch(&mut self, from_index: usize) {
        let max_prefetch = self.config.max_prefetch_network_sources as usize;
        if max_prefetch == 0 {
            return;
        }
        let mut started = self.prefetched.len();
        for idx in from_index..self.plans.len() {
            if started >= max_prefetch {
                break;
            }
            if self.prefetched.contains_key(&idx) {
                continue;
            }
            if let SourcePlan::Network { range } = self.plans[idx] {
                if let Ok(stream) = self.start_network_stream(range) {
                    self.prefetched.insert(idx, stream);
                    started += 1;
                }
            }
        }
    }

    /// Read the next chunk of bytes in strict sequential order. Returns `Ok(None)` at EOF.
    pub async fn next_chunk(&mut self) -> Result<Option<Bytes>, StreamCacheError> {
        if self.cancel.is_cancelled() {
            return Err(StreamCacheError::UpstreamCancelled);
        }

        // Passthrough mode (unaccepted content type when passthrough_unaccepted=true)
        if let Some(ref mut stream) = self.passthrough_stream {
            let next = tokio::select! {
                _ = self.cancel.cancelled() => return Err(StreamCacheError::UpstreamCancelled),
                res = stream.next_chunk() => res?,
            };
            if let Some(ref b) = next {
                self.bytes_read += b.len() as u64;
            }
            return Ok(next);
        }

        loop {
            // 1. Continue active File source
            if let Some((cursor, end)) = self.active_file_cursor {
                if cursor <= end {
                    let chunk_end = (cursor + FILE_READ_CHUNK_SIZE as u64 - 1).min(end);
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
                    if next_cursor > end {
                        self.active_file_cursor = None;
                    } else {
                        self.active_file_cursor = Some((next_cursor, end));
                    }
                    self.bytes_read += data.len() as u64;
                    self.cache_hit_bytes += data.len() as u64;
                    return Ok(Some(data));
                } else {
                    self.active_file_cursor = None;
                }
            }

            // 2. Continue active Network source
            if let Some(mut active) = self.active_net.take() {
                let next = tokio::select! {
                    _ = self.cancel.cancelled() => {
                        active.stream.cancel();
                        if let Some(w) = active.writer.take() {
                            let _ = w.finalize(false);
                        }
                        return Err(StreamCacheError::UpstreamCancelled);
                    }
                    res = active.stream.next_chunk() => res,
                };

                match next {
                    Ok(Some(mut chunk)) => {
                        if let Some(ref mut rem) = active.remaining_to_deliver {
                            if *rem == 0 {
                                // Discard any excess bytes beyond planned segment
                                if let Some(w) = active.writer.take() {
                                    let _ = w.finalize(true);
                                }
                                active.stream.cancel();
                                continue;
                            }
                            if (chunk.len() as u64) > *rem {
                                chunk = chunk.slice(..(*rem as usize));
                            }
                            *rem -= chunk.len() as u64;
                        }

                        if let Some(ref mut writer) = active.writer {
                            writer.write_chunk(chunk.clone()).await?;
                        }
                        self.bytes_read += chunk.len() as u64;
                        self.active_net = Some(active);
                        return Ok(Some(chunk));
                    }
                    Ok(None) => {
                        if let Some(w) = active.writer.take() {
                            let is_complete =
                                active.remaining_to_deliver.map(|r| r == 0).unwrap_or(true);
                            w.finalize(is_complete)?;
                        }
                        // Trigger prefetch for subsequent network sources
                        self.trigger_prefetch(self.plan_index);
                        continue;
                    }
                    Err(e) => {
                        if let Some(w) = active.writer.take() {
                            let _ = w.finalize(false);
                        }
                        return Err(e);
                    }
                }
            }

            // 3. Advance to next planned source
            if self.plan_index >= self.plans.len() {
                return Ok(None);
            }

            let idx = self.plan_index;
            let plan = self.plans[idx].clone();
            self.plan_index += 1;

            match plan {
                SourcePlan::File { range } => {
                    self.active_file_cursor = Some((range.start, range.end));
                    self.trigger_prefetch(self.plan_index);
                }
                SourcePlan::Network { range } => {
                    let mut stream = match self.prefetched.remove(&idx) {
                        Some(s) => s,
                        None => self.start_network_stream(range)?,
                    };

                    let meta = tokio::select! {
                        _ = self.cancel.cancelled() => {
                            stream.cancel();
                            return Err(StreamCacheError::UpstreamCancelled);
                        }
                        res = stream.wait_response(self.config.download_timeout_ms) => res?,
                    };

                    if meta.status != 200 && meta.status != 206 {
                        return Err(StreamCacheError::UpstreamStatus(meta.status));
                    }

                    if let Some(total) = derive_total_length(&meta) {
                        self.store.update_response_meta(
                            &self.key,
                            Some(total),
                            Some(&meta.final_url),
                            &meta.headers,
                        )?;
                    }

                    let (seg_offset, expected) = match range {
                        NetworkRange::Closed(r) => (r.start, Some(r.len())),
                        NetworkRange::OpenEnded { start } => (
                            start,
                            meta.content_range
                                .map(|cr| cr.range.len())
                                .or(meta.content_length),
                        ),
                        NetworkRange::Full => (0, meta.content_length),
                        NetworkRange::Suffix(_) => (
                            meta.content_range.map(|cr| cr.range.start).unwrap_or(0),
                            meta.content_range
                                .map(|cr| cr.range.len())
                                .or(meta.content_length),
                        ),
                    };

                    let writer = self
                        .store
                        .create_segment_writer(&self.key, seg_offset, expected)?;

                    self.active_net = Some(ActiveNetwork {
                        stream,
                        writer: Some(writer),
                        remaining_to_deliver: expected,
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
        if let Some(ref mut active) = self.active_net {
            active.stream.cancel();
            if let Some(w) = active.writer.take() {
                let _ = w.finalize(false);
            }
        }
        for stream in self.prefetched.values() {
            stream.cancel();
        }
        if let Some(ref stream) = self.passthrough_stream {
            stream.cancel();
        }
    }
}

fn derive_total_length(meta: &UpstreamResponseMeta) -> Option<u64> {
    if let Some(cr) = meta.content_range {
        if let Some(t) = cr.total {
            return Some(t);
        }
    }
    if meta.status == 200 {
        return meta.content_length;
    }
    None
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
