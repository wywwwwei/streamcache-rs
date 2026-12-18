package com.streamcache

import android.util.Log
import okhttp3.OkHttpClient
import uniffi.streamcache_uniffi.BindHostFfi
import uniffi.streamcache_uniffi.CacheItemFfi
import uniffi.streamcache_uniffi.LoaderHandleFfi
import uniffi.streamcache_uniffi.LogLevelFfi
import uniffi.streamcache_uniffi.ProxyInfoFfi
import uniffi.streamcache_uniffi.StreamCacheConfig
import uniffi.streamcache_uniffi.StreamCacheEngine
import uniffi.streamcache_uniffi.setStreamcacheLogLevel
import java.io.File

/**
 * High-level Kotlin facade matching the iOS `StreamCache` API.
 */
object StreamCache {
    @Volatile
    private var core: StreamCacheEngine? = null

    fun configure(
        cacheDir: File,
        maxCacheBytes: Long = 500L * 1024L * 1024L,
        bindHost: BindHostFfi = BindHostFfi.LOCALHOST,
        advertiseHost: String? = null,
        port: Int = 0,
        followRedirects: Boolean = true,
        logLevel: LogLevelFfi = LogLevelFfi.WARN,
        okHttpClient: OkHttpClient = OkHttpClient()
    ) {
        close()
        cacheDir.mkdirs()
        val cfg = StreamCacheConfig(
            cacheDir = cacheDir.absolutePath,
            bindHost = bindHost,
            advertiseHost = advertiseHost,
            port = port.toUShort(),
            maxCacheBytes = maxCacheBytes.toULong(),
            downloadTimeoutMs = 30_000u,
            idleTimeoutMs = 30_000u,
            followRedirects = followRedirects,
            allowMissingContentType = false,
            passthroughUnaccepted = false,
            cacheVodPlaylists = true,
            cacheLivePlaylists = false,
            livePlaylistTtlMs = 2_000u,
            hlsPreloadConcurrency = 2u,
            sessionToken = null,
            extraRequestHeaders = emptyMap(),
            logLevel = logLevel
        )
        val instance = StreamCacheEngine(cfg)
        val debugLogger: ((String) -> Unit)? = if (logLevel == LogLevelFfi.DEBUG || logLevel == LogLevelFfi.TRACE) {
            { msg -> Log.d("StreamCache", msg) }
        } else {
            null
        }
        instance.setTransport(OkHttpTransport(instance, okHttpClient, debugLogger))
        core = instance
    }

    fun setLogLevel(level: LogLevelFfi) {
        setStreamcacheLogLevel(level)
    }

    fun close() {
        val old = core
        core = null
        old?.close()
    }

    fun startProxy(): ProxyInfoFfi =
        requireNotNull(core) { "Call StreamCache.configure() first" }.startProxy()

    fun stopProxy() {
        core?.stopProxy()
    }

    fun isRunning(): Boolean = core?.isRunning() ?: false

    fun proxyUrl(originalUrl: String): String =
        requireNotNull(core) { "Proxy not initialized" }.proxyUrl(originalUrl)

    fun preload(url: String, headers: Map<String, String> = emptyMap(), start: ULong? = null, end: ULong? = null): LoaderHandleFfi =
        requireNotNull(core) { "Engine not initialized" }.preload(url, headers, start, end)

    fun preloadHls(url: String, headers: Map<String, String> = emptyMap()): LoaderHandleFfi =
        requireNotNull(core) { "Engine not initialized" }.preloadHls(url, headers)

    fun cacheItem(url: String): CacheItemFfi? = core?.cacheItem(url)
    fun totalCacheBytes(): Long = core?.totalCacheBytes()?.toLong() ?: 0L
    fun setMaxCacheSize(bytes: Long) { core?.setMaxCacheBytes(bytes.toULong()) }
    fun deleteCache(url: String) { core?.deleteCache(url) }
    fun deleteAllCache() { core?.deleteAllCaches() }
    fun onBackground() { core?.onBackground() }
    fun onForeground() { core?.onForeground() }
}
