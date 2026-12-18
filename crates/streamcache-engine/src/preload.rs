use std::collections::HashSet;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use parking_lot::Mutex;
use streamcache_core::{
    is_hls_url, parse_playlist, HeaderMap, HlsPlaylistKind, RequestedRange, StreamCacheError,
};
use tokio::sync::Semaphore;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;
use url::Url;

use crate::engine::CacheEngine;
use crate::reader::DataRequest;

/// Handle for monitoring or cancelling an in-flight preload task.
#[derive(Clone)]
pub struct LoaderHandle {
    cancel: CancellationToken,
    progress_bits: Arc<AtomicU64>,
    result: Arc<Mutex<Option<Result<(), StreamCacheError>>>>,
    done: Arc<tokio::sync::Notify>,
}

impl LoaderHandle {
    pub(crate) fn new() -> Self {
        Self {
            cancel: CancellationToken::new(),
            progress_bits: Arc::new(AtomicU64::new(0.0f64.to_bits())),
            result: Arc::new(Mutex::new(None)),
            done: Arc::new(tokio::sync::Notify::new()),
        }
    }

    pub(crate) fn set_progress(&self, p: f64) {
        let clamped = p.clamp(0.0, 1.0);
        self.progress_bits
            .store(clamped.to_bits(), Ordering::Relaxed);
    }

    pub(crate) fn finish(&self, res: Result<(), StreamCacheError>) {
        if res.is_ok() {
            self.set_progress(1.0);
        }
        *self.result.lock() = Some(res);
        self.done.notify_waiters();
    }

    /// Monotonic progress in `[0.0, 1.0]`.
    pub fn progress(&self) -> f64 {
        f64::from_bits(self.progress_bits.load(Ordering::Relaxed))
    }

    /// Cancel the preload task and all child segment downloads.
    pub fn cancel(&self) {
        self.cancel.cancel();
    }

    pub fn is_finished(&self) -> bool {
        self.result.lock().is_some()
    }

    /// Wait asynchronously until the preload finishes or is cancelled.
    pub async fn wait(&self) -> Result<(), StreamCacheError> {
        loop {
            let notified = self.done.notified();
            if let Some(res) = self.result.lock().clone() {
                return res;
            }
            notified.await;
        }
    }
}

pub(crate) async fn run_progressive_preload(
    engine: Arc<CacheEngine>,
    request: DataRequest,
    handle: &LoaderHandle,
) -> Result<(), StreamCacheError> {
    let mut reader = engine.open_reader(request)?;
    let cancel = handle.cancel.clone();

    let prep = tokio::select! {
        _ = cancel.cancelled() => return Err(StreamCacheError::UpstreamCancelled),
        res = reader.prepare() => res?,
    };
    let expected = prep.content_length.or(prep.total_length);

    let mut last_reported = 0.0f64;
    loop {
        let next = tokio::select! {
            _ = cancel.cancelled() => return Err(StreamCacheError::UpstreamCancelled),
            res = reader.next_chunk() => res?,
        };
        if next.is_none() {
            break;
        }
        if let Some(total) = expected {
            if total > 0 {
                let p = (reader.bytes_read() as f64 / total as f64).min(1.0);
                if p - last_reported >= 0.01 {
                    handle.set_progress(p);
                    last_reported = p;
                }
            }
        }
    }
    Ok(())
}

/// Structured-concurrency HLS VOD preloader using `JoinSet`:
/// - Collects master renditions AND auxiliary playlists (e.g. `#EXT-X-MEDIA` audio/subtitles)
/// - Deduplicates URLs and guards against playlist cycles
/// - Rejects live child playlists (P1-5)
/// - Aborts and awaits all spawned tasks cleanly on cancellation or error
pub(crate) async fn run_hls_preload(
    engine: Arc<CacheEngine>,
    url: Url,
    headers: HeaderMap,
    handle: &LoaderHandle,
) -> Result<(), StreamCacheError> {
    if handle.cancel.is_cancelled() {
        return Err(StreamCacheError::UpstreamCancelled);
    }

    let playlist = engine
        .fetch_hls_playlist_cancellable(url, headers.clone(), handle.cancel.clone())
        .await?;
    let parsed = parse_playlist(&playlist.content, &playlist.final_url)?;

    if parsed.kind == HlsPlaylistKind::LiveMedia {
        return Err(StreamCacheError::HlsParse(
            "live HLS playlists are not eligible for VOD preload".into(),
        ));
    }

    let mut visited_playlists: HashSet<String> = HashSet::new();
    visited_playlists.insert(playlist.final_url.as_str().to_string());

    let mut segment_urls: Vec<Url> = Vec::new();
    let mut seen_segments: HashSet<String> = HashSet::new();

    if parsed.kind == HlsPlaylistKind::Master {
        let mut child_playlists: Vec<Url> = if engine.config().hls.preload_all_renditions {
            parsed.uris
        } else {
            parsed.uris.into_iter().take(1).collect()
        };

        // Include auxiliary playlist URIs (audio/subtitle renditions from #EXT-X-MEDIA) (P1-5)
        for aux in parsed.auxiliary_uris {
            if is_hls_url(&aux) {
                child_playlists.push(aux);
            } else if seen_segments.insert(aux.as_str().to_string()) {
                segment_urls.push(aux);
            }
        }

        for child_url in child_playlists {
            if handle.cancel.is_cancelled() {
                return Err(StreamCacheError::UpstreamCancelled);
            }
            if !visited_playlists.insert(child_url.as_str().to_string()) {
                continue;
            }
            let child = engine
                .fetch_hls_playlist_cancellable(child_url, headers.clone(), handle.cancel.clone())
                .await?;
            let child_parsed = parse_playlist(&child.content, &child.final_url)?;
            if child_parsed.kind == HlsPlaylistKind::LiveMedia {
                return Err(StreamCacheError::HlsParse(
                    "child HLS playlist is live and cannot be preloaded as VOD".into(),
                ));
            }
            for u in child_parsed
                .auxiliary_uris
                .into_iter()
                .chain(child_parsed.uris)
            {
                if seen_segments.insert(u.as_str().to_string()) {
                    segment_urls.push(u);
                }
            }
        }
    } else {
        for u in parsed.auxiliary_uris.into_iter().chain(parsed.uris) {
            if seen_segments.insert(u.as_str().to_string()) {
                segment_urls.push(u);
            }
        }
    }

    let total_segments = segment_urls.len();
    if total_segments == 0 {
        return Ok(());
    }

    let concurrency = engine.config().hls.preload_concurrency.max(1) as usize;
    let sem = Arc::new(Semaphore::new(concurrency));
    let completed = Arc::new(AtomicU64::new(0));
    let continue_on_error = engine.config().hls.continue_on_error;
    let mut join_set: JoinSet<Result<(), StreamCacheError>> = JoinSet::new();

    for seg_url in segment_urls {
        let permit = tokio::select! {
            _ = handle.cancel.cancelled() => {
                join_set.abort_all();
                while join_set.join_next().await.is_some() {}
                return Err(StreamCacheError::UpstreamCancelled);
            }
            p = Arc::clone(&sem).acquire_owned() => p.map_err(|_| StreamCacheError::UpstreamCancelled)?,
        };

        let eng = Arc::clone(&engine);
        let seg_headers = headers.clone();
        let h = handle.clone();
        let done_counter = Arc::clone(&completed);

        join_set.spawn(async move {
            let _permit = permit;
            let req = DataRequest {
                url: seg_url,
                range: RequestedRange::Full,
                headers: seg_headers,
            };
            let res = run_single_segment(&eng, req, &h.cancel).await;
            let n = done_counter.fetch_add(1, Ordering::Relaxed) + 1;
            h.set_progress(n as f64 / total_segments as f64);
            res
        });
    }

    let mut first_err: Option<StreamCacheError> = None;
    while let Some(res) = join_set.join_next().await {
        match res {
            Ok(Ok(())) => {}
            Ok(Err(e)) => {
                if !continue_on_error {
                    handle.cancel.cancel();
                    join_set.abort_all();
                    if first_err.is_none() {
                        first_err = Some(e);
                    }
                }
            }
            Err(e) if !e.is_cancelled() => {
                if !continue_on_error && first_err.is_none() {
                    first_err = Some(StreamCacheError::Internal(format!("join error: {e}")));
                }
            }
            Err(_) => {}
        }
    }

    if let Some(err) = first_err {
        return Err(err);
    }
    Ok(())
}

async fn run_single_segment(
    engine: &Arc<CacheEngine>,
    request: DataRequest,
    cancel: &CancellationToken,
) -> Result<(), StreamCacheError> {
    let mut reader = engine.open_reader(request)?;
    tokio::select! {
        _ = cancel.cancelled() => return Err(StreamCacheError::UpstreamCancelled),
        res = reader.prepare() => { res?; }
    }
    loop {
        let next = tokio::select! {
            _ = cancel.cancelled() => return Err(StreamCacheError::UpstreamCancelled),
            res = reader.next_chunk() => res?,
        };
        if next.is_none() {
            break;
        }
    }
    Ok(())
}
