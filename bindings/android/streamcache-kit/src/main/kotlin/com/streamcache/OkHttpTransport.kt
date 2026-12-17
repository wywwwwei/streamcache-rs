package com.streamcache

import okhttp3.Call
import okhttp3.Callback
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.Response
import uniffi.streamcache_uniffi.FlowControlFfi
import uniffi.streamcache_uniffi.StreamCacheEngine
import uniffi.streamcache_uniffi.TransportCallback
import uniffi.streamcache_uniffi.UpstreamRequestFfi
import java.io.IOException
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.TimeUnit
import java.util.concurrent.locks.ReentrantLock
import kotlin.concurrent.withLock

/**
 * OkHttp-backed [TransportCallback] implementation for Android.
 *
 * Streams response body chunks (32 KiB) into Rust and honors [FlowControlFfi.PAUSE]
 * by parking the OkHttp reader loop until [resumeRequest] or [cancelRequest] fires.
 */
class OkHttpTransport(
    private val cache: StreamCacheEngine,
    private val client: OkHttpClient = OkHttpClient.Builder()
        .followRedirects(true)
        .followSslRedirects(true)
        .build()
) : TransportCallback {

    private class ActiveRequest(val call: Call) {
        val lock = ReentrantLock()
        val resumed = lock.newCondition()
        @Volatile var paused: Boolean = false
        @Volatile var cancelled: Boolean = false
    }

    private val active = ConcurrentHashMap<ULong, ActiveRequest>()

    override fun startRequest(requestId: ULong, request: UpstreamRequestFfi) {
        val reqBuilder = Request.Builder().url(request.url)
        for ((k, v) in request.headers) {
            reqBuilder.header(k, v)
        }
        when {
            request.rangeSuffix != null -> reqBuilder.header("Range", "bytes=-${request.rangeSuffix}")
            request.rangeStart != null -> {
                val endPart = request.rangeEnd?.toString() ?: ""
                reqBuilder.header("Range", "bytes=${request.rangeStart}-$endPart")
            }
        }

        val perReqClient = client.newBuilder()
            .readTimeout(request.timeoutMs.toLong().coerceAtLeast(1_000L), TimeUnit.MILLISECONDS)
            .build()

        val call = perReqClient.newCall(reqBuilder.build())
        val state = ActiveRequest(call)
        active[requestId] = state

        call.enqueue(object : Callback {
            override fun onFailure(call: Call, e: IOException) {
                active.remove(requestId)
                val msg = if (call.isCanceled() || state.cancelled) "cancelled" else (e.message ?: "io error")
                cache.transportOnComplete(requestId, msg)
            }

            override fun onResponse(call: Call, response: Response) {
                response.use { resp ->
                    val headers = HashMap<String, String>()
                    for (i in 0 until resp.headers.size) {
                        headers[resp.headers.name(i).lowercase()] = resp.headers.value(i)
                    }
                    cache.transportOnResponse(
                        requestId = requestId,
                        status = resp.code.toUShort(),
                        finalUrl = resp.request.url.toString(),
                        headers = headers
                    )

                    val body = resp.body ?: run {
                        active.remove(requestId)
                        cache.transportOnComplete(requestId, null)
                        return
                    }

                    val source = body.source()
                    val buf = ByteArray(32 * 1024)
                    try {
                        while (!state.cancelled) {
                            // Honor backpressure pause
                            if (state.paused) {
                                state.lock.withLock {
                                    while (state.paused && !state.cancelled) {
                                        state.resumed.await()
                                    }
                                }
                                if (state.cancelled) break
                            }

                            val read = source.read(buf)
                            if (read == -1) break
                            val chunk = if (read == buf.size) buf.copyOf() else buf.copyOf(read)
                            val fc = cache.transportOnChunk(requestId, chunk)
                            if (fc == FlowControlFfi.PAUSE) {
                                state.lock.withLock { state.paused = true }
                            }
                        }
                        active.remove(requestId)
                        if (state.cancelled) {
                            cache.transportOnComplete(requestId, "cancelled")
                        } else {
                            cache.transportOnComplete(requestId, null)
                        }
                    } catch (e: Exception) {
                        active.remove(requestId)
                        val msg = if (state.cancelled) "cancelled" else (e.message ?: "stream error")
                        cache.transportOnComplete(requestId, msg)
                    }
                }
            }
        })
    }

    override fun cancelRequest(requestId: ULong) {
        val state = active.remove(requestId) ?: return
        state.lock.withLock {
            state.cancelled = true
            state.paused = false
            state.resumed.signalAll()
        }
        state.call.cancel()
    }

    override fun resumeRequest(requestId: ULong) {
        val state = active[requestId] ?: return
        state.lock.withLock {
            state.paused = false
            state.resumed.signalAll()
        }
    }
}
