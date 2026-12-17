package com.ktvhttpcache

import okhttp3.OkHttpClient
import uniffi.ktvc_uniffi.BindHostFfi
import uniffi.ktvc_uniffi.CacheItemFfi
import uniffi.ktvc_uniffi.KtvConfig
import uniffi.ktvc_uniffi.KtvHttpCache
import uniffi.ktvc_uniffi.LoaderHandleFfi
import uniffi.ktvc_uniffi.ProxyInfoFfi
import java.io.File

/**
 * High-level Kotlin facade matching the iOS `KTVHTTPCache` API.
 */
object KTVHTTPCache {
    @Volatile
    private var core: KtvHttpCache? = null

    fun configure(
        cacheDir: File,
        maxCacheBytes: Long = 500L * 1024L * 1024L,
        bindHost: BindHostFfi = BindHostFfi.LOCALHOST,
        port: Int = 0,
        okHttpClient: OkHttpClient = OkHttpClient()
    ) {
        cacheDir.mkdirs()
        val cfg = KtvConfig(
            cacheDir = cacheDir.absolutePath,
            bindHost = bindHost,
            port = port.toUShort(),
            maxCacheBytes = maxCacheBytes.toULong(),
            downloadTimeoutMs = 30_000u,
            passthroughUnaccepted = false,
            cacheVodPlaylists = true,
            cacheLivePlaylists = false,
            hlsPreloadConcurrency = 2u,
            sessionToken = null,
            extraRequestHeaders = emptyMap()
        )
        val instance = KtvHttpCache(cfg)
        instance.setTransport(OkHttpTransport(instance, okHttpClient))
        core = instance
    }

    fun startProxy(): ProxyInfoFfi =
        requireNotNull(core) { "Call KTVHTTPCache.configure() first" }.startProxy()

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
