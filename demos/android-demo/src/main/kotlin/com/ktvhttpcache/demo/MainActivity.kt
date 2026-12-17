package com.ktvhttpcache.demo

import android.net.Uri
import android.os.Bundle
import androidx.appcompat.app.AppCompatActivity
import androidx.media3.common.MediaItem
import androidx.media3.exoplayer.ExoPlayer
import com.ktvhttpcache.KTVHTTPCache
import java.io.File

/**
 * Minimal Media3 / ExoPlayer integration demo using [KTVHTTPCache].
 *
 * Note: For Android-only progressive caching without cross-platform parity needs,
 * Media3's built-in `SimpleCache` is typically lighter. Use `ktvhttpcache-rs` when
 * you want unified iOS + Android caching policy, HLS rewriting, or preload logic.
 */
class MainActivity : AppCompatActivity() {
    private var player: ExoPlayer? = null

    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)

        KTVHTTPCache.configure(
            cacheDir = File(cacheDir, "ktvc"),
            maxCacheBytes = 500L * 1024L * 1024L
        )
        KTVHTTPCache.startProxy()

        val originalUrl = "http://10.0.2.2:9000/sample.mp4"
        val proxyUrl = KTVHTTPCache.proxyUrl(originalUrl)

        player = ExoPlayer.Builder(this).build().apply {
            setMediaItem(MediaItem.fromUri(Uri.parse(proxyUrl)))
            prepare()
            playWhenReady = true
        }
    }

    override fun onStop() {
        super.onStop()
        KTVHTTPCache.onBackground()
    }

    override fun onDestroy() {
        super.onDestroy()
        player?.release()
        KTVHTTPCache.stopProxy()
    }
}
