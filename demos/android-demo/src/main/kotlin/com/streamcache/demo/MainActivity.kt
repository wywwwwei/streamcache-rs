package com.streamcache.demo

import android.net.Uri
import android.os.Bundle
import androidx.appcompat.app.AppCompatActivity
import androidx.media3.common.MediaItem
import androidx.media3.exoplayer.ExoPlayer
import com.streamcache.StreamCache
import java.io.File

/**
 * Minimal Media3 / ExoPlayer integration demo using [StreamCache].
 *
 * Note: For Android-only progressive caching without cross-platform parity needs,
 * Media3's built-in `SimpleCache` is typically lighter. Use `streamcache-rs` when
 * you want unified iOS + Android caching policy, HLS rewriting, or preload logic.
 */
class MainActivity : AppCompatActivity() {
    private var player: ExoPlayer? = null

    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)

        StreamCache.configure(
            cacheDir = File(cacheDir, "streamcache"),
            maxCacheBytes = 500L * 1024L * 1024L
        )
        StreamCache.startProxy()

        val originalUrl = "http://10.0.2.2:9000/sample.mp4"
        val proxyUrl = StreamCache.proxyUrl(originalUrl)

        player = ExoPlayer.Builder(this).build().apply {
            setMediaItem(MediaItem.fromUri(Uri.parse(proxyUrl)))
            prepare()
            playWhenReady = true
        }
    }

    override fun onStop() {
        super.onStop()
        StreamCache.onBackground()
    }

    override fun onDestroy() {
        super.onDestroy()
        player?.release()
        StreamCache.stopProxy()
    }
}
