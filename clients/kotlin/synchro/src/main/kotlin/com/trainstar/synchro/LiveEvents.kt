package com.trainstar.synchro

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.delay
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import kotlinx.serialization.json.longOrNull
import okhttp3.Call
import okhttp3.OkHttpClient
import okhttp3.Request
import java.io.ByteArrayOutputStream
import java.io.IOException
import java.io.InputStream
import java.io.InputStreamReader
import java.io.Reader
import java.math.BigInteger
import java.nio.charset.StandardCharsets
import java.text.SimpleDateFormat
import java.util.Locale
import java.util.TimeZone
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicReference
import kotlin.math.min
import kotlin.random.Random

internal enum class LiveEventHint {
    READY,
    INVALIDATE,
    REAUTH,
}

/**
 * Bounded Server-Sent Events parser for Synchro wakeup hints.
 *
 * Handles UTF-8 (including supplementary Unicode surrogate pairs), LF and CRLF
 * line endings, fragmented reads, comment heartbeats, and multiple events per
 * read while strictly enforcing MAX_LINE_BYTES.
 */
internal object SseFrameParser {
    const val MAX_LINE_BYTES: Int = 16 * 1024

    fun parseEvents(
        reader: Reader,
        onHint: (LiveEventHint) -> Unit,
        onHeartbeat: () -> Unit = {},
    ) {
        val lineBuf = StringBuilder()
        var currentEvent: String? = null
        var hasData = false
        var lineBytes = 0
        var prevWasCR = false
        var pendingHighSurrogate = false

        fun flushPendingHighSurrogate() {
            if (pendingHighSurrogate) {
                pendingHighSurrogate = false
                lineBytes += 3
                if (lineBytes > MAX_LINE_BYTES) {
                    throw IOException("SSE line exceeds bound")
                }
            }
        }

        fun flushLine() {
            flushPendingHighSurrogate()
            val line = lineBuf.toString()
            lineBuf.setLength(0)
            lineBytes = 0
            if (line.isEmpty()) {
                val eventName = currentEvent
                currentEvent = null
                val hadData = hasData
                hasData = false
                if (hadData) {
                    when (eventName?.trim()) {
                        "ready" -> onHint(LiveEventHint.READY)
                        "invalidate" -> onHint(LiveEventHint.INVALIDATE)
                        "reauth" -> onHint(LiveEventHint.REAUTH)
                    }
                }
                return
            }
            if (line.startsWith(":")) {
                onHeartbeat()
                return
            }
            val colon = line.indexOf(':')
            val field: String
            val value: String
            if (colon == -1) {
                field = line
                value = ""
            } else {
                field = line.substring(0, colon)
                val rawVal = line.substring(colon + 1)
                value = if (rawVal.startsWith(" ")) rawVal.substring(1) else rawVal
            }
            when (field) {
                "event" -> currentEvent = value
                "data" -> hasData = true
            }
        }

        val chunk = CharArray(1024)
        while (true) {
            val read = reader.read(chunk)
            if (read == -1) break
            for (i in 0 until read) {
                val ch = chunk[i]
                if (ch == '\r') {
                    flushLine()
                    prevWasCR = true
                    continue
                }
                if (ch == '\n') {
                    if (prevWasCR) {
                        prevWasCR = false
                        continue
                    }
                    flushLine()
                    continue
                }
                prevWasCR = false
                if (pendingHighSurrogate) {
                    pendingHighSurrogate = false
                    if (Character.isLowSurrogate(ch)) {
                        lineBytes += 4
                        if (lineBytes > MAX_LINE_BYTES) {
                            throw IOException("SSE line exceeds bound")
                        }
                        lineBuf.append(ch)
                        continue
                    } else {
                        // Unpaired high surrogate encodes as 3-byte UTF-8 replacement character.
                        lineBytes += 3
                        if (lineBytes > MAX_LINE_BYTES) {
                            throw IOException("SSE line exceeds bound")
                        }
                    }
                }
                if (Character.isHighSurrogate(ch)) {
                    pendingHighSurrogate = true
                    lineBuf.append(ch)
                    continue
                }
                lineBytes += utf8ByteLength(ch)
                if (lineBytes > MAX_LINE_BYTES) {
                    throw IOException("SSE line exceeds bound")
                }
                lineBuf.append(ch)
            }
        }
        if (lineBuf.isNotEmpty() || pendingHighSurrogate) {
            flushLine()
        }
    }

    fun parseEvents(
        stream: InputStream,
        onHint: (LiveEventHint) -> Unit,
        onHeartbeat: () -> Unit = {},
    ) {
        InputStreamReader(stream, StandardCharsets.UTF_8).use { reader ->
            parseEvents(reader, onHint, onHeartbeat)
        }
    }

    private fun utf8ByteLength(ch: Char): Int = when {
        ch.code <= 0x7F -> 1
        ch.code <= 0x7FF -> 2
        else -> 3
    }
}

/**
 * Foreground SSE wakeup subscriber for GET /sync/events.
 *
 * Emits best-effort hints into SyncEngine without transferring row payloads or
 * mutating SQLite checkpoints directly.
 */
internal class LiveEventsClient(
    private val serverURL: String,
    private val appVersion: String,
    private val clientID: String,
    private val clientGenerationProvider: () -> Long,
    private val authProvider: suspend () -> String,
    baseOkHttpClient: OkHttpClient,
    private val onHint: (LiveEventHint) -> Unit,
    private val onGenerationExpired: (Long) -> Unit,
    private val onConnectionStateChanged: (Boolean) -> Unit,
    private val dispatcher: CoroutineDispatcher = Dispatchers.IO,
    private val nowMs: () -> Long = System::currentTimeMillis,
) {
    // Bounded read timeout detects half-open/stalled connections when server heartbeats stop.
    private val streamingClient: OkHttpClient = baseOkHttpClient.newBuilder()
        .readTimeout(HEARTBEAT_READ_TIMEOUT_SECONDS, TimeUnit.SECONDS)
        .build()

    private val activeCall = AtomicReference<Call?>(null)
    private val connectedFlag = AtomicBoolean(false)
    private val stopped = AtomicBoolean(false)
    private val lock = Any()
    private var job: Job? = null

    val isConnected: Boolean
        get() = connectedFlag.get()

    fun start(parentScope: CoroutineScope) {
        synchronized(lock) {
            if (stopped.get() || job != null) return
            job = parentScope.launch(dispatcher) {
                runLoop()
            }
        }
    }

    fun stopAsync() {
        stopped.set(true)
        activeCall.getAndSet(null)?.cancel()
        val existing = synchronized(lock) { job }
        existing?.cancel()
        setConnected(false)
    }

    suspend fun stopAndJoin() {
        stopped.set(true)
        activeCall.getAndSet(null)?.cancel()
        val existing = synchronized(lock) { job }
        existing?.cancel()
        existing?.join()
        synchronized(lock) {
            if (job === existing) {
                job = null
            }
        }
        setConnected(false)
    }

    private fun setConnected(connected: Boolean) {
        if (connectedFlag.getAndSet(connected) != connected) {
            onConnectionStateChanged(connected)
        }
    }

    private suspend fun runLoop() {
        var backoffMs = INITIAL_BACKOFF_MS
        var rapidReauthCount = 0
        try {
            while (!stopped.get() && kotlinx.coroutines.currentCoroutineContext().isActive) {
                val generation = clientGenerationProvider()
                if (generation <= 0L) {
                    delay(backoffMs)
                    backoffMs = nextBackoff(backoffMs)
                    continue
                }

                val token = try {
                    authProvider()
                } catch (e: CancellationException) {
                    throw e
                } catch (_: Throwable) {
                    setConnected(false)
                    delay(jitteredDelay(backoffMs))
                    backoffMs = nextBackoff(backoffMs)
                    continue
                }

                var immediateReauth = false
                var retryAfterMs = 0L
                val startedAtMs = nowMs()
                var established = false

                try {
                    val request = Request.Builder()
                        .url(serverURL.trimEnd('/') + "/sync/events")
                        .get()
                        .header("Authorization", "Bearer $token")
                        .header("Accept", "text/event-stream")
                        .header("Accept-Encoding", "identity")
                        .header("Cache-Control", "no-cache")
                        .header("X-Client-Version", appVersion)
                        .header("X-Synchro-Client-ID", clientID)
                        .header("X-Synchro-Client-Generation", generation.toString())
                        .build()

                    val call = streamingClient.newCall(request)
                    activeCall.set(call)
                    if (stopped.get()) {
                        call.cancel()
                        return
                    }
                    call.execute().use { response ->
                        val code = response.code
                        if (code == 409) {
                            val boundedBody = readBoundedBody(response.body?.byteStream(), MAX_ERROR_BODY_BYTES)
                            val expiredGen = parseExpiredGeneration(boundedBody)
                            if (expiredGen != null) {
                                setConnected(false)
                                onGenerationExpired(expiredGen)
                                return
                            }
                        }
                        retryAfterMs = parseRetryAfterMs(response.header("Retry-After"))
                        val mediaType = response.header("Content-Type").orEmpty()
                            .substringBefore(';')
                            .trim()
                        if (code != 200 || !mediaType.equals("text/event-stream", ignoreCase = true)) {
                            throw IOException("unexpected SSE response status=$code")
                        }
                        val bodyStream = response.body?.byteStream()
                            ?: throw IOException("missing SSE response body")
                        established = true
                        setConnected(true)
                        SseFrameParser.parseEvents(
                            stream = bodyStream,
                            onHint = { hint ->
                                if (hint == LiveEventHint.REAUTH) {
                                    immediateReauth = true
                                    call.cancel()
                                } else {
                                    onHint(hint)
                                }
                            },
                            onHeartbeat = {},
                        )
                    }
                } catch (e: CancellationException) {
                    throw e
                } catch (_: Throwable) {
                    // Handled below via reauth or jittered backoff.
                } finally {
                    activeCall.set(null)
                    setConnected(false)
                }

                if (stopped.get()) return
                val elapsedMs = nowMs() - startedAtMs
                if (established && elapsedMs >= STABLE_CONNECTION_MS) {
                    backoffMs = INITIAL_BACKOFF_MS
                    rapidReauthCount = 0
                }
                if (immediateReauth) {
                    rapidReauthCount += 1
                    if (rapidReauthCount == 1) {
                        backoffMs = INITIAL_BACKOFF_MS
                        continue
                    }
                }
                val sleepMs = maxOf(jitteredDelay(backoffMs), retryAfterMs)
                delay(sleepMs)
                backoffMs = nextBackoff(backoffMs)
            }
        } finally {
            activeCall.getAndSet(null)?.cancel()
            setConnected(false)
            synchronized(lock) { job = null }
        }
    }

    private fun readBoundedBody(stream: InputStream?, maxBytes: Int): String {
        if (stream == null) return ""
        val out = ByteArrayOutputStream()
        val buffer = ByteArray(1024)
        var remaining = maxBytes
        while (remaining > 0) {
            val read = stream.read(buffer, 0, min(buffer.size, remaining))
            if (read == -1) break
            out.write(buffer, 0, read)
            remaining -= read
        }
        return out.toString(StandardCharsets.UTF_8.name())
    }

    private fun parseExpiredGeneration(body: String): Long? {
        if (body.isBlank()) return null
        return try {
            val root = Json.parseToJsonElement(body).jsonObject
            val errObj = root["error"]?.jsonObject ?: return null
            if (errObj["code"]?.jsonPrimitive?.content != "client_generation_expired") return null
            errObj["current_client_generation"]?.jsonPrimitive?.longOrNull
        } catch (_: Throwable) {
            null
        }
    }

    internal fun parseRetryAfterMs(header: String?): Long {
        val raw = header?.trim() ?: return 0L
        if (raw.isEmpty()) return 0L
        val maxHonoredSeconds = BigInteger.valueOf(MAX_HONORED_RETRY_AFTER_SECONDS)
        if (raw.all { it.isDigit() }) {
            return try {
                val parsed = BigInteger(raw)
                if (parsed <= BigInteger.ZERO) {
                    0L
                } else {
                    val clamped = if (parsed > maxHonoredSeconds) maxHonoredSeconds else parsed
                    clamped.toLong() * 1000L
                }
            } catch (_: NumberFormatException) {
                0L
            }
        }
        for (pattern in HTTP_DATE_PATTERNS) {
            try {
                val formatter = SimpleDateFormat(pattern, Locale.US).apply {
                    timeZone = TimeZone.getTimeZone("GMT")
                    isLenient = false
                }
                val date = formatter.parse(raw) ?: continue
                val deltaMs = date.time - nowMs()
                return if (deltaMs > 0L) min(deltaMs, MAX_HONORED_RETRY_AFTER_SECONDS * 1000L) else 0L
            } catch (_: Throwable) {
                // Try next RFC 9110 date format.
            }
        }
        return 0L
    }

    private fun nextBackoff(current: Long): Long = min(current * 2L, MAX_BACKOFF_MS)

    private fun jitteredDelay(ceilingMs: Long): Long {
        if (ceilingMs <= 1L) return 1L
        return Random.nextLong(1L, ceilingMs + 1L)
    }

    companion object {
        const val INITIAL_BACKOFF_MS: Long = 1_000L
        const val MAX_BACKOFF_MS: Long = 60_000L
        const val STABLE_CONNECTION_MS: Long = 30_000L
        const val HEARTBEAT_READ_TIMEOUT_SECONDS: Long = 65L
        const val MAX_ERROR_BODY_BYTES: Int = 8 * 1024
        const val MAX_HONORED_RETRY_AFTER_SECONDS: Long = 86_400L

        private val HTTP_DATE_PATTERNS = listOf(
            "EEE, dd MMM yyyy HH:mm:ss zzz",
            "EEEE, dd-MMM-yy HH:mm:ss zzz",
            "EEE MMM d HH:mm:ss yyyy",
        )
    }
}
