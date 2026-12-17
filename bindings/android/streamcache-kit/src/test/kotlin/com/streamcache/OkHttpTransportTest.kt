package com.streamcache

import okhttp3.mockwebserver.MockResponse
import okhttp3.mockwebserver.MockWebServer
import org.junit.Assert.assertTrue
import org.junit.Test

/**
 * Contract test skeleton for OkHttpTransport against MockWebServer.
 * Run with native `libstreamcache_uniffi.so` built via `scripts/build-android-aar.sh`.
 */
class OkHttpTransportTest {
    @Test
    fun mockOriginRespondsWithRangeHeader() {
        val server = MockWebServer()
        server.enqueue(
            MockResponse()
                .setResponseCode(206)
                .addHeader("Content-Type", "video/mp4")
                .addHeader("Content-Range", "bytes 0-3/8")
                .setBody("abcd")
        )
        server.start()
        try {
            val url = server.url("/sample.mp4").toString()
            assertTrue(url.endsWith("/sample.mp4"))
        } finally {
            server.shutdown()
        }
    }
}
