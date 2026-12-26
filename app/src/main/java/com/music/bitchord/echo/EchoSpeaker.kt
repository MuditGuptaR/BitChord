package com.music.bitchord.echo

import android.content.Context
import android.net.Uri
import android.os.Handler
import android.os.Looper
import android.os.SystemClock
import android.provider.OpenableColumns
import android.util.Log
import android.widget.Toast
import androidx.media3.common.C
import androidx.media3.common.MediaItem
import androidx.media3.common.Player
import androidx.media3.exoplayer.ExoPlayer
import com.music.bitchord.data.Http
import com.music.bitchord.playback.QueueShuffle
import com.music.bitchord.playback.cast.CastSink
import com.music.bitchord.playback.cast.RemoteSpeaker
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.delay
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import okhttp3.MediaType.Companion.toMediaType
import okhttp3.MultipartBody
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.RequestBody.Companion.asRequestBody
import okhttp3.RequestBody.Companion.toRequestBody
import okhttp3.Response
import okhttp3.WebSocket
import okhttp3.WebSocketListener
import org.json.JSONArray
import org.json.JSONObject
import java.io.File
import java.io.IOException
import java.io.InputStream
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.TimeUnit
import kotlin.math.roundToInt

/** A resolved stream URI plus any headers required by the origin (e.g. YouTube). */
class EchoResolvedAudio(
    val url: String,
    val headers: Map<String, String> = emptyMap(),
    val mimeType: String = "audio/mp4",
)

/**
 * Echo Stereo Pair / MRM group as a [RemoteSpeaker] backed by the alexaBitchord
 * HTTPS relay using the Hybrid #4 pipeline:
 * 1. Try `POST /api/tracks/url` so the VPS proxies non-IP-bound M4A/MP3 streams
 *    in 64 KB chunks with zero phone upload (~0.3s startup).
 * 2. If origin is IP-bound (`403`), download on the phone in 1 MB Range chunks
 *    (avoids YouTube single-GET throttling) and stream progressively via
 *    `/api/tracks/stream/{start,chunk,finish}` — Alexa starts playing as soon as
 *    the first 512 KB arrives while the rest uploads behind playback.
 * 3. Only transcode-required formats (FLAC/Opus/WebM/WAV) use full upload.
 */
internal class EchoSpeaker(
    private val context: Context,
    private val scope: CoroutineScope,
    private val localPlayer: () -> ExoPlayer?,
    private val resolve: suspend (MediaItem) -> EchoResolvedAudio?,
    private val configProvider: () -> EchoRelayConfig,
    private val onStatus: (String) -> Unit,
    private val onChanged: () -> Unit,
) : RemoteSpeaker {

    data class EchoRelayConfig(
        val serverUrl: String,
        val apiToken: String,
        val deviceId: String,
        val deviceName: String,
    )

    override var sink: CastSink? = null

    override var active: Boolean = false
        private set

    private val client: OkHttpClient = Http.client.newBuilder()
        .connectTimeout(15, TimeUnit.SECONDS)
        .readTimeout(90, TimeUnit.SECONDS)
        .writeTimeout(90, TimeUnit.SECONDS)
        .pingInterval(20, TimeUnit.SECONDS)
        .build()

    private val uploadDir: File by lazy {
        File(context.cacheDir, "echo_upload").apply { mkdirs() }
    }

    private var webSocket: WebSocket? = null
    private var reconnectJob: Job? = null
    private var loadJob: Job? = null
    private var prefetchJob: Job? = null
    private var volumeJob: Job? = null
    private val streamUploadJobs = ConcurrentHashMap<String, Job>()
    private var wsRetryCount = 0

    // State mirrored from VPS WebSocket snapshots
    private var wantsPlay = false
    private var loading = false
    private var relayPlaying = false
    private var relayOffsetMs = 0L
    private var relayDurationMs = 0L
    private var relayVolume = 50
    private var relayCurrentTrackId: String? = null
    private var statusAtElapsed = 0L
    private var requestedPositionMs = 0L
    private var requestedAtElapsed = 0L

    private val mediaToRelayId = ConcurrentHashMap<String, String>()
    private val relayIdToMedia = ConcurrentHashMap<String, String>()
    private val relayStatuses = ConcurrentHashMap<String, String>()
    private val relayErrors = ConcurrentHashMap<String, String>()
    private val relayQueueIds = ConcurrentHashMap.newKeySet<String>()
    private val directRelayIds = ConcurrentHashMap.newKeySet<String>()
    private val directFailedMediaIds = ConcurrentHashMap.newKeySet<String>()
    @Volatile private var directConsecutiveFailures = 0
    @Volatile private var directDisabledForSession = false
    @Volatile private var cachedTriggerConfig: PhoneTriggerConfig? = null
    @Volatile private var lastPhoneTriggerElapsed = 0L
    @Volatile private var phoneCooldownUntilElapsed = 0L
    @Volatile private var lastToastElapsed = 0L
    private val mainHandler = Handler(Looper.getMainLooper())

    private data class PhoneTriggerConfig(
        val deviceId: String,
        val domain: String,
        val locale: String,
        val skillId: String,
        val customerId: String,
        val deviceType: String,
        val deviceSerial: String,
        val userAgent: String,
        val csrf: String,
        val cookieHeader: String,
    )

    override val playWhenReady: Boolean get() = wantsPlay
    override val isPlaying: Boolean get() = active && !loading && relayPlaying

    override val playbackState: Int
        get() = when {
            loading -> Player.STATE_BUFFERING
            relayDurationMs > 0 && !relayPlaying && relayOffsetMs >= relayDurationMs -> Player.STATE_ENDED
            else -> Player.STATE_READY
        }

    override val positionMs: Long
        get() {
            if (loading || SystemClock.elapsedRealtime() - requestedAtElapsed < SEEK_GRACE_MS) {
                return requestedPositionMs
            }
            if (!relayPlaying) return relayOffsetMs
            val ran = (SystemClock.elapsedRealtime() - statusAtElapsed).coerceAtLeast(0L)
            val pos = relayOffsetMs + ran
            return if (relayDurationMs > 0) pos.coerceAtMost(relayDurationMs) else pos
        }

    override val durationMs: Long
        get() = relayDurationMs.takeIf { it > 0 } ?: C.TIME_UNSET

    override val deviceVolume: Int
        get() = relayVolume.coerceIn(0, 100)

    // ---- Start / Stop ----------------------------------------------------------------

    fun start() {
        val cfg = configProvider()
        if (cfg.serverUrl.isBlank() || cfg.apiToken.isBlank()) {
            onStatus("Set Relay Server URL and API Token in Settings first.")
            return
        }
        val player = localPlayer() ?: return
        val item = player.currentMediaItem ?: run {
            onStatus("Play a track first, then switch output to Echo.")
            return
        }
        if (active) return

        active = true
        val wasPlaying = player.playWhenReady && player.playbackState != Player.STATE_ENDED
        val pos = player.currentPosition.coerceAtLeast(0L)
        player.pause()
        player.stop()

        connectWebSocket(cfg)
        // Ensure relay selects the chosen Echo before /api/control/play runs
        loadItem(item, positionMs = pos, play = wasPlaying, syncDeviceFirst = cfg.deviceId.isNotBlank())
        sink?.onRemoteRouteChanged()
        onChanged()
    }

    /** Hands active Echo playback over to a different Echo / Stereo Pair / MRM group mid-song. */
    fun switchDevice(newDeviceId: String, newDeviceName: String) {
        if (!active) return
        val cfg = configProvider().copy(deviceId = newDeviceId, deviceName = newDeviceName)
        val pos = positionMs
        val wasPlaying = wantsPlay
        val relayId = relayCurrentTrackId
        val currentItem = localPlayer()?.currentMediaItem

        onStatus("Switching to $newDeviceName…")
        sink?.onRemoteRouteChanged()
        onChanged()

        scope.launch(Dispatchers.IO) {
            // Pause the previous Echo BEFORE moving target_device_id on the relay
            val oldTc = cachedTriggerConfig
            runCatching { pauseViaPhoneOrRelay(cfg, overrideConfig = oldTc) }
            runCatching {
                postJson(
                    cfg,
                    "/api/control/device",
                    JSONObject().put("device_id", newDeviceId),
                )
            }
            cachedTriggerConfig = null
            fetchTriggerConfig(cfg, force = true)
            if (wasPlaying && relayId != null && relayQueueIds.contains(relayId)) {
                val res = playViaPhoneOrRelay(
                    cfg,
                    "/api/control/play",
                    JSONObject()
                        .put("track_id", relayId)
                        .put("offset_ms", pos.coerceAtLeast(0L)),
                )
                handleControlResult(res, cfg)
            } else if (wasPlaying && currentItem != null) {
                launch(Dispatchers.Main) {
                    loadItem(currentItem, positionMs = pos, play = true, syncDeviceFirst = false)
                }
            } else {
                onStatus("Selected $newDeviceName")
            }
        }
    }

    fun stop(resumeHere: Boolean) {
        if (!active) return
        val cfg = configProvider()
        val pos = positionMs
        val wasPlaying = wantsPlay
        val currentRelayId = relayCurrentTrackId
        val targetMediaId = currentRelayId?.let { relayIdToMedia[it] }

        loadJob?.cancel()
        prefetchJob?.cancel()
        volumeJob?.cancel()
        streamUploadJobs.values.forEach { it.cancel() }
        streamUploadJobs.clear()
        disconnectWebSocket()

        if (cfg.serverUrl.isNotBlank() && cfg.apiToken.isNotBlank()) {
            val stopCfg = cfg
            val snapshotTc = cachedTriggerConfig
            scope.launch(Dispatchers.IO) {
                runCatching { pauseViaPhoneOrRelay(stopCfg, overrideConfig = snapshotTc) }
            }
        }
        cachedTriggerConfig = null

        active = false
        loading = false
        relayPlaying = false
        wantsPlay = false
        relayCurrentTrackId = null
        requestedAtElapsed = 0L

        localPlayer()?.let { player ->
            val idx = targetMediaId?.let { indexOfMediaId(player, it) }
            if (idx != null) player.seekTo(idx, pos) else player.seekTo(pos)
            if (player.playbackState == Player.STATE_IDLE && player.mediaItemCount > 0) {
                player.prepare()
            }
            if (resumeHere && wasPlaying) player.play()
        }

        sink?.onRemoteRouteChanged()
        onChanged()
    }

    fun release() {
        stop(resumeHere = false)
        uploadDir.listFiles()?.forEach { runCatching { it.delete() } }
    }

    // ---- Transport -------------------------------------------------------------------

    override fun play() {
        if (!active) return
        wantsPlay = true
        val cfg = configProvider()
        val currentItem = localPlayer()?.currentMediaItem
        val knownRelayId = currentItem?.mediaId?.let { mediaToRelayId[it] }
        if (knownRelayId != null && relayQueueIds.contains(knownRelayId) && relayCurrentTrackId == knownRelayId) {
            scope.launch(Dispatchers.IO) {
                val res = playViaPhoneOrRelay(cfg, "/api/control/play", JSONObject())
                handleControlResult(res, cfg)
            }
            onChanged()
            return
        }
        if (currentItem != null) {
            loadItem(currentItem, positionMs = positionMs, play = true)
        }
    }

    override fun pause() {
        if (!active) return
        wantsPlay = false
        relayPlaying = false
        relayOffsetMs = positionMs
        statusAtElapsed = SystemClock.elapsedRealtime()
        val cfg = configProvider()
        scope.launch(Dispatchers.IO) {
            val res = pauseViaPhoneOrRelay(cfg)
            handleControlResult(res, cfg)
        }
        sink?.onRemotePlaybackChanged()
        onChanged()
    }

    override fun seekTo(positionMs: Long) {
        if (!active) return
        val clamped = positionMs.coerceAtLeast(0L)
        requestedPositionMs = clamped
        requestedAtElapsed = SystemClock.elapsedRealtime()
        relayOffsetMs = clamped
        statusAtElapsed = SystemClock.elapsedRealtime()
        val cfg = configProvider()
        scope.launch(Dispatchers.IO) {
            val res = playViaPhoneOrRelay(cfg, "/api/control/seek", JSONObject().put("offset_ms", clamped))
            handleControlResult(res, cfg)
        }
        sink?.onRemotePlaybackChanged()
        onChanged()
    }

    override fun setVolume(fraction: Float) {
        if (!active) return
        val vol = (fraction.coerceIn(0f, 1f) * 100f).roundToInt().coerceIn(0, 100)
        relayVolume = vol
        sink?.onRemoteVolumeChanged()
        volumeJob?.cancel()
        val cfg = configProvider()
        volumeJob = scope.launch(Dispatchers.IO) {
            delay(450L)
            val res = volumeViaPhoneOrRelay(cfg, vol)
            handleControlResult(res, cfg)
        }
    }

    override fun restoreQueueCurrent(item: MediaItem?, positionMs: Long, playWhenReady: Boolean): Boolean {
        if (!active) return false
        if (item == null) {
            pause()
            return true
        }
        loadItem(item, positionMs = positionMs.coerceAtLeast(0L), play = playWhenReady)
        return true
    }

    // ---- Phone queue callbacks -------------------------------------------------------

    override fun onLocalTransition(item: MediaItem?, reason: Int) {
        if (!active || item == null) return
        val relayId = mediaToRelayId[item.mediaId]
        if (relayId != null && relayId == relayCurrentTrackId && !loading) {
            prefetchNext(item.mediaId)
            return
        }
        loadItem(item, positionMs = 0L, play = wantsPlay || reason == Player.MEDIA_ITEM_TRANSITION_REASON_AUTO)
    }

    override fun onLocalQueueChanged() {
        if (!active) return
        val cfg = configProvider()
        val shuffle = QueueShuffle.enabled.value
        scope.launch(Dispatchers.IO) {
            runCatching {
                postJson(cfg, "/api/control/mode", JSONObject().put("shuffle", shuffle))
            }
        }
        localPlayer()?.currentMediaItem?.mediaId?.let(::prefetchNext)
    }

    override fun onLocalRepeatChanged(repeatMode: Int) {
        if (!active) return
        val mode = when (repeatMode) {
            Player.REPEAT_MODE_ONE -> "one"
            Player.REPEAT_MODE_ALL -> "all"
            else -> "off"
        }
        val cfg = configProvider()
        scope.launch(Dispatchers.IO) {
            runCatching {
                postJson(cfg, "/api/control/mode", JSONObject().put("repeat_mode", mode))
            }
        }
    }

    override fun onLocalStartedPlaying(player: Player) {
        if (!active) return
        player.pause()
        play()
    }

    // ---- Hybrid #4 Loading (Proxy -> Progressive -> Transcode) -----------------------

    private fun loadItem(
        item: MediaItem,
        positionMs: Long,
        play: Boolean,
        syncDeviceFirst: Boolean = false,
        skipDirect: Boolean = false,
    ) {
        loadJob?.cancel()
        prefetchJob?.cancel()
        wantsPlay = play
        loading = true
        requestedPositionMs = positionMs.coerceAtLeast(0L)
        requestedAtElapsed = SystemClock.elapsedRealtime()
        val cfg = configProvider()
        val title = item.mediaMetadata.title?.toString().orEmpty().ifBlank { "Track" }
        onStatus("Connecting \"$title\" to Echo…")
        sink?.onRemotePlaybackChanged()
        onChanged()

        loadJob = scope.launch {
            try {
                if (syncDeviceFirst && cfg.deviceId.isNotBlank()) {
                    withContext(Dispatchers.IO) {
                        runCatching {
                            postJson(
                                cfg,
                                "/api/control/device",
                                JSONObject().put("device_id", cfg.deviceId),
                            )
                        }
                    }
                }
                val relayId = ensureReady(cfg, item, skipDirect = skipDirect)
                if (!active) return@launch
                relayCurrentTrackId = relayId
                if (play) {
                    val res = withContext(Dispatchers.IO) {
                        playViaPhoneOrRelay(
                            cfg,
                            "/api/control/play",
                            JSONObject()
                                .put("track_id", relayId)
                                .put("offset_ms", positionMs.coerceAtLeast(0L)),
                        )
                    }
                    handleControlResult(res, cfg)
                } else {
                    onStatus("Ready on Echo: $title")
                }
                loading = false
                sink?.onRemotePlaybackChanged()
                onChanged()
                prefetchNext(item.mediaId)
            } catch (ce: CancellationException) {
                throw ce
            } catch (e: Exception) {
                Log.w(TAG, "loadItem failed", e)
                loading = false
                wantsPlay = false
                onStatus("Echo error: ${e.message ?: "failed"}")
                sink?.onRemotePlaybackChanged()
                onChanged()
            }
        }
    }

    private fun prefetchNext(currentMediaId: String) {
        prefetchJob?.cancel()
        val cfg = configProvider()
        prefetchJob = scope.launch {
            val nextItem = withContext(Dispatchers.Main) {
                val p = localPlayer() ?: return@withContext null
                val idx = indexOfMediaId(p, currentMediaId) ?: return@withContext null
                if (idx + 1 < p.mediaItemCount) p.getMediaItemAt(idx + 1) else null
            } ?: return@launch
            runCatching { ensureReady(cfg, nextItem) }
                .onFailure { if (it !is CancellationException) Log.d(TAG, "prefetch skipped: ${it.message}") }
        }
    }

    private suspend fun ensureReady(
        cfg: EchoRelayConfig,
        item: MediaItem,
        skipDirect: Boolean = false,
    ): String =
        withContext(Dispatchers.IO) {
            val existing = mediaToRelayId[item.mediaId]
            if (
                existing != null &&
                !(skipDirect && directRelayIds.contains(existing)) &&
                relayQueueIds.contains(existing) &&
                relayStatuses[existing] == "ready"
            ) {
                return@withContext existing
            }

            val uri = withContext(Dispatchers.Main) { item.localConfiguration?.uri }
                ?: throw IOException("Track has no audio URI")
            val title = item.mediaMetadata.title?.toString().orEmpty().ifBlank { "Track" }
            val artist = item.mediaMetadata.artist?.toString().orEmpty()

            if (uri.scheme == "content" || uri.scheme == "file") {
                val mime = context.contentResolver.getType(uri) ?: guessMimeFromUri(uri)
                val ext = extensionForMime(mime, queryDisplayName(uri) ?: uri.lastPathSegment.orEmpty())
                return@withContext if (ext in PASS_THROUGH_EXTS) {
                    streamLocalProgressive(cfg, item, uri, title, artist, mime, ext)
                } else {
                    uploadLocalFull(cfg, item, uri, title, artist, mime, ext)
                }
            }

            val resolved = resolve(item) ?: throw IOException("Could not resolve audio stream URL")
            val ext = extensionForMime(resolved.mimeType, resolved.url)

            // 1) Try VPS 64 KB chunk proxy first, or direct-to-Echo HTTPS URL (zero phone upload!)
            if (ext in PASS_THROUGH_EXTS) {
                val allowDirect = !skipDirect &&
                    !directDisabledForSession &&
                    !directFailedMediaIds.contains(item.mediaId) &&
                    resolved.url.startsWith("https://", ignoreCase = true)
                val registered = tryRegisterProxy(cfg, resolved, title, artist, allowDirect = allowDirect)
                if (registered != null) {
                    val (regId, mode) = registered
                    mediaToRelayId[item.mediaId] = regId
                    relayIdToMedia[regId] = item.mediaId
                    if (mode == "direct") {
                        directRelayIds.add(regId)
                        onStatus("Playing directly on Echo: \"$title\"")
                    } else {
                        onStatus("Streaming \"$title\" directly via relay")
                    }
                    return@withContext regId
                }
                // 2) Fallback: phone Range-chunk download + progressive 512 KB stream
                onStatus("Buffering \"$title\" progressively…")
                return@withContext streamRemoteProgressive(cfg, item, resolved, title, artist, ext)
            }

            // 3) Non-MP3/M4A (e.g. WebM/Opus/FLAC): Range-chunk download + full upload for ffmpeg
            uploadRemoteFull(cfg, item, resolved, title, artist, ext)
        }

    private fun tryRegisterProxy(
        cfg: EchoRelayConfig,
        resolved: EchoResolvedAudio,
        title: String,
        artist: String,
        allowDirect: Boolean,
    ): Pair<String, String>? = runCatching {
        val headersObj = JSONObject()
        resolved.headers.forEach { (k, v) -> headersObj.put(k, v) }
        val payload = JSONObject()
            .put("url", resolved.url)
            .put("headers", headersObj)
            .put("title", title)
            .put("artist", artist)
            .put("mime_type", resolved.mimeType)
            .put("source", "bitchord")
            .put("allow_direct", allowDirect)
        val text = postJson(cfg, "/api/tracks/url", payload)
        val obj = JSONObject(text)
        val mode = obj.optString("mode")
        if (mode == "proxy" || mode == "direct") {
            val track = obj.getJSONObject("track")
            val id = track.getString("id")
            relayStatuses[id] = "ready"
            relayQueueIds.add(id)
            id to mode
        } else {
            Log.d(TAG, "proxy declined: ${obj.optString("reason")}")
            null
        }
    }.getOrNull()

    private suspend fun streamRemoteProgressive(
        cfg: EchoRelayConfig,
        item: MediaItem,
        resolved: EchoResolvedAudio,
        title: String,
        artist: String,
        ext: String,
    ): String {
        val (firstBytes, totalBytes) = fetchRangeChunk(resolved, 0L, INITIAL_CHUNK_BYTES - 1L)
        val safeName = sanitizeFilename(title) + ext
        val relayId = startProgressive(cfg, safeName, resolved.mimeType, title, artist, totalBytes)
        mediaToRelayId[item.mediaId] = relayId
        relayIdToMedia[relayId] = item.mediaId

        val statusAfterFirst = putChunk(cfg, relayId, 0L, firstBytes)
        if (statusAfterFirst == "ready" && (totalBytes <= 0L || firstBytes.size < totalBytes)) {
            val job = scope.launch(Dispatchers.IO) {
                try {
                    var offset = firstBytes.size.toLong()
                    while (totalBytes <= 0L || offset < totalBytes) {
                        ensureActive()
                        val end = if (totalBytes > 0L) {
                            minOf(offset + RANGE_CHUNK_BYTES - 1L, totalBytes - 1L)
                        } else {
                            offset + RANGE_CHUNK_BYTES - 1L
                        }
                        val (chunk, _) = fetchRangeChunk(resolved, offset, end)
                        if (chunk.isEmpty()) break
                        putChunk(cfg, relayId, offset, chunk)
                        val wanted = end - offset + 1L
                        offset += chunk.size
                        if (totalBytes <= 0L && chunk.size < wanted) break
                    }
                    postJson(cfg, "/api/tracks/stream/$relayId/finish", null)
                    relayStatuses[relayId] = "ready"
                } catch (ce: CancellationException) {
                    throw ce
                } catch (e: Exception) {
                    Log.w(TAG, "progressive upload ended early for $relayId: ${e.message}")
                    runCatching { postJson(cfg, "/api/tracks/stream/$relayId/finish", null) }
                } finally {
                    streamUploadJobs.remove(relayId)
                }
            }
            streamUploadJobs[relayId] = job
            return relayId
        }

        // Small file already fits inside the first chunk: finalize right away
        postJson(cfg, "/api/tracks/stream/$relayId/finish", null)
        relayStatuses[relayId] = "ready"
        return relayId
    }

    private suspend fun streamLocalProgressive(
        cfg: EchoRelayConfig,
        item: MediaItem,
        uri: Uri,
        title: String,
        artist: String,
        mime: String,
        ext: String,
    ): String {
        val totalBytes = queryFileSize(uri)
        val input = context.contentResolver.openInputStream(uri)
            ?: throw IOException("Could not open local audio file")
        val safeName = sanitizeFilename(title) + ext
        val relayId = startProgressive(cfg, safeName, mime, title, artist, totalBytes)
        mediaToRelayId[item.mediaId] = relayId
        relayIdToMedia[relayId] = item.mediaId

        // Read first 512 KB synchronously so Echo starts immediately
        val firstChunk = readExactUpTo(input, INITIAL_CHUNK_BYTES.toInt())
        if (firstChunk.isNotEmpty()) {
            putChunk(cfg, relayId, 0L, firstChunk)
        }
        if (totalBytes in 1..firstChunk.size.toLong()) {
            input.close()
            postJson(cfg, "/api/tracks/stream/$relayId/finish", null)
            relayStatuses[relayId] = "ready"
            return relayId
        }

        val job = scope.launch(Dispatchers.IO) {
            try {
                input.use { stream ->
                    var offset = firstChunk.size.toLong()
                    while (true) {
                        ensureActive()
                        val chunk = readExactUpTo(stream, RANGE_CHUNK_BYTES.toInt())
                        if (chunk.isEmpty()) break
                        putChunk(cfg, relayId, offset, chunk)
                        offset += chunk.size
                    }
                }
                postJson(cfg, "/api/tracks/stream/$relayId/finish", null)
                relayStatuses[relayId] = "ready"
            } catch (ce: CancellationException) {
                throw ce
            } catch (e: Exception) {
                Log.w(TAG, "local progressive upload failed for $relayId: ${e.message}")
                runCatching { postJson(cfg, "/api/tracks/stream/$relayId/finish", null) }
            } finally {
                streamUploadJobs.remove(relayId)
            }
        }
        streamUploadJobs[relayId] = job
        return relayId
    }

    private suspend fun uploadRemoteFull(
        cfg: EchoRelayConfig,
        item: MediaItem,
        resolved: EchoResolvedAudio,
        title: String,
        artist: String,
        ext: String,
    ): String {
        val tempFile = File(uploadDir, "up-${System.nanoTime()}$ext")
        try {
            var offset = 0L
            var total = -1L
            tempFile.outputStream().use { out ->
                while (total < 0L || offset < total) {
                    val end = if (total > 0L) minOf(offset + RANGE_CHUNK_BYTES - 1L, total - 1L) else offset + RANGE_CHUNK_BYTES - 1L
                    val (chunk, size) = fetchRangeChunk(resolved, offset, end)
                    if (size > 0L) total = size
                    if (chunk.isEmpty()) break
                    out.write(chunk)
                    offset += chunk.size
                    if (total < 0L && chunk.size < RANGE_CHUNK_BYTES) break
                }
            }
            return uploadFileAndWait(cfg, item, tempFile, title, artist, resolved.mimeType, ext)
        } finally {
            runCatching { tempFile.delete() }
        }
    }

    private suspend fun uploadLocalFull(
        cfg: EchoRelayConfig,
        item: MediaItem,
        uri: Uri,
        title: String,
        artist: String,
        mime: String,
        ext: String,
    ): String {
        val tempFile = File(uploadDir, "up-${System.nanoTime()}$ext")
        try {
            context.contentResolver.openInputStream(uri)?.use { input ->
                tempFile.outputStream().use { output -> input.copyTo(output, 64 * 1024) }
            } ?: throw IOException("Could not open local audio file")
            return uploadFileAndWait(cfg, item, tempFile, title, artist, mime, ext)
        } finally {
            runCatching { tempFile.delete() }
        }
    }

    private suspend fun uploadFileAndWait(
        cfg: EchoRelayConfig,
        item: MediaItem,
        tempFile: File,
        title: String,
        artist: String,
        mimeType: String,
        ext: String,
    ): String {
        val safeName = sanitizeFilename(title) + ext
        val multipart = MultipartBody.Builder()
            .setType(MultipartBody.FORM)
            .addFormDataPart("title", title)
            .addFormDataPart("artist", artist)
            .addFormDataPart("source", "bitchord")
            .addFormDataPart("file", safeName, tempFile.asRequestBody(mimeType.toMediaType()))
            .build()

        val uploadReq = Request.Builder()
            .url("${cfg.serverUrl}/api/tracks")
            .header("Authorization", "Bearer ${cfg.apiToken}")
            .post(multipart)
            .build()

        val relayId = client.newCall(uploadReq).execute().use { resp ->
            val text = resp.body.string()
            if (!resp.isSuccessful) {
                throw IOException("Relay upload failed (HTTP ${resp.code}): ${extractDetail(text)}")
            }
            val id = JSONObject(text).getJSONObject("track").getString("id")
            relayStatuses[id] = JSONObject(text).getJSONObject("track").optString("status", "uploading")
            relayQueueIds.add(id)
            id
        }

        mediaToRelayId[item.mediaId] = relayId
        relayIdToMedia[relayId] = item.mediaId

        val deadline = SystemClock.elapsedRealtime() + READY_TIMEOUT_MS
        while (SystemClock.elapsedRealtime() < deadline) {
            val st = relayStatuses[relayId]
            if (st == "ready") return relayId
            if (st == "error") throw IOException(relayErrors[relayId] ?: "Relay transcode failed")
            if (st == "transcoding") onStatus("Transcoding \"$title\" on relay…")
            delay(300L)
        }
        throw IOException("Timed out waiting for relay to prepare \"$title\"")
    }

    private fun startProgressive(
        cfg: EchoRelayConfig,
        filename: String,
        mimeType: String,
        title: String,
        artist: String,
        totalBytes: Long,
    ): String {
        val payload = JSONObject()
            .put("filename", filename)
            .put("mime_type", mimeType)
            .put("title", title)
            .put("artist", artist)
            .put("total_bytes", totalBytes.coerceAtLeast(0L))
            .put("source", "bitchord")
        val text = postJson(cfg, "/api/tracks/stream/start", payload)
        val track = JSONObject(text).getJSONObject("track")
        val id = track.getString("id")
        relayStatuses[id] = track.optString("status", "streaming")
        relayQueueIds.add(id)
        return id
    }

    private fun putChunk(cfg: EchoRelayConfig, trackId: String, offset: Long, bytes: ByteArray): String {
        val req = Request.Builder()
            .url("${cfg.serverUrl}/api/tracks/stream/$trackId/chunk?offset=$offset")
            .header("Authorization", "Bearer ${cfg.apiToken}")
            .put(bytes.toRequestBody(OCTET_MEDIA_TYPE))
            .build()
        return client.newCall(req).execute().use { resp ->
            val text = resp.body.string()
            if (!resp.isSuccessful) {
                throw IOException("Chunk upload failed (HTTP ${resp.code}): ${extractDetail(text)}")
            }
            val st = JSONObject(text).optString("status", "streaming")
            relayStatuses[trackId] = st
            st
        }
    }

    private fun fetchRangeChunk(
        resolved: EchoResolvedAudio,
        start: Long,
        end: Long,
    ): Pair<ByteArray, Long> {
        val reqBuilder = Request.Builder()
            .url(resolved.url)
            .header("Range", "bytes=$start-$end")
        resolved.headers.forEach { (k, v) -> reqBuilder.header(k, v) }
        client.newCall(reqBuilder.build()).execute().use { resp ->
            if (resp.code == 416) return ByteArray(0) to -1L
            if (!resp.isSuccessful) throw IOException("Audio download failed (HTTP ${resp.code})")
            val total = parseContentRangeTotal(resp.header("Content-Range"))
                .takeIf { it > 0L }
                ?: if (resp.code == 200) (resp.header("Content-Length")?.toLongOrNull() ?: -1L) else -1L
            val bytes = resp.body.bytes()
            return bytes to total
        }
    }

    private fun readExactUpTo(input: InputStream, maxBytes: Int): ByteArray {
        val buf = ByteArray(maxBytes)
        var filled = 0
        while (filled < maxBytes) {
            val n = input.read(buf, filled, maxBytes - filled)
            if (n <= 0) break
            filled += n
        }
        return if (filled == maxBytes) buf else buf.copyOf(filled)
    }

    private fun parseContentRangeTotal(header: String?): Long {
        if (header.isNullOrBlank()) return -1L
        val slash = header.lastIndexOf('/')
        if (slash < 0 || slash + 1 >= header.length) return -1L
        return header.substring(slash + 1).trim().toLongOrNull() ?: -1L
    }

    // ---- WebSocket Live Sync ---------------------------------------------------------

    private fun connectWebSocket(cfg: EchoRelayConfig) {
        disconnectWebSocket()
        val wsBase = when {
            cfg.serverUrl.startsWith("https://") -> "wss://" + cfg.serverUrl.removePrefix("https://")
            cfg.serverUrl.startsWith("http://") -> "ws://" + cfg.serverUrl.removePrefix("http://")
            else -> "wss://" + cfg.serverUrl
        }
        val url = "$wsBase/api/ws?token=${Uri.encode(cfg.apiToken)}"
        val req = Request.Builder().url(url).build()
        webSocket = client.newWebSocket(
            req,
            object : WebSocketListener() {
                override fun onOpen(webSocket: WebSocket, response: Response) {
                    wsRetryCount = 0
                }

                override fun onMessage(webSocket: WebSocket, text: String) {
                    scope.launch(Dispatchers.Main) { handleWsMessage(text) }
                }

                override fun onClosing(webSocket: WebSocket, code: Int, reason: String) {
                    webSocket.close(1000, null)
                }

                override fun onClosed(webSocket: WebSocket, code: Int, reason: String) {
                    if (code != 1008) scheduleWsReconnect()
                }

                override fun onFailure(webSocket: WebSocket, t: Throwable, response: Response?) {
                    if (response?.code == 401) {
                        onStatus("Relay API token rejected (401)")
                        return
                    }
                    scheduleWsReconnect()
                }
            },
        )
    }

    private fun disconnectWebSocket() {
        reconnectJob?.cancel()
        reconnectJob = null
        webSocket?.cancel()
        webSocket = null
    }

    private fun scheduleWsReconnect() {
        if (!active || reconnectJob?.isActive == true) return
        wsRetryCount = (wsRetryCount + 1).coerceAtMost(6)
        val waitMs = (1000L shl wsRetryCount).coerceAtMost(15_000L)
        reconnectJob = scope.launch {
            delay(waitMs)
            if (isActive && active) connectWebSocket(configProvider())
        }
    }

    private fun handleWsMessage(raw: String) {
        val obj = runCatching { JSONObject(raw) }.getOrNull() ?: return
        if (obj.optString("type") != "state") return

        val queueArr: JSONArray = obj.optJSONArray("queue") ?: JSONArray()
        val seen = HashSet<String>()
        var currentDur = relayDurationMs
        val curId = obj.optString("current_track_id").takeIf { it.isNotBlank() && it != "null" }

        for (i in 0 until queueArr.length()) {
            val t = queueArr.optJSONObject(i) ?: continue
            val id = t.optString("id")
            if (id.isBlank()) continue
            seen.add(id)
            relayStatuses[id] = t.optString("status", "ready")
            val err = t.optString("error", "")
            if (err.isNotBlank()) relayErrors[id] = err
            if (id == curId) {
                currentDur = t.optLong("duration_ms", 0L)
            }
        }
        relayQueueIds.clear()
        relayQueueIds.addAll(seen)

        if (!active) return

        val prevVol = relayVolume
        relayVolume = obj.optInt("volume", relayVolume).coerceIn(0, 100)
        val volumeChanged = prevVol != relayVolume

        relayDurationMs = currentDur
        val serverErr = obj.optString("last_error", "")
        if (serverErr.isNotBlank()) {
            onStatus("Echo error: $serverErr")
        }

        if (!loading) {
            relayPlaying = obj.optBoolean("is_playing", false)
            wantsPlay = relayPlaying
            relayOffsetMs = obj.optLong("offset_ms", 0L).coerceAtLeast(0L)
            statusAtElapsed = SystemClock.elapsedRealtime()
            requestedAtElapsed = 0L
            relayCurrentTrackId = curId

            val lastEvt = obj.optString("last_event", "")
            if (lastEvt == "PlaybackStarted" && curId != null && directRelayIds.contains(curId)) {
                directConsecutiveFailures = 0
            }
            if (lastEvt == "PlaybackFailed" && curId != null && directRelayIds.remove(curId)) {
                val failedMediaId = relayIdToMedia[curId]
                val player = localPlayer()
                val failedItem = if (player != null && failedMediaId != null) {
                    indexOfMediaId(player, failedMediaId)?.let { player.getMediaItemAt(it) }
                } else {
                    null
                }
                if (failedMediaId != null && directFailedMediaIds.add(failedMediaId)) {
                    mediaToRelayId.remove(failedMediaId)
                    directConsecutiveFailures += 1
                    if (directConsecutiveFailures >= 2) {
                        directDisabledForSession = true
                        onStatus("Echo rejected direct links — falling back to relay stream…")
                    } else {
                        onStatus("Direct link rejected by Echo — falling back to relay stream…")
                    }
                    if (failedItem != null) {
                        loadItem(failedItem, positionMs = relayOffsetMs, play = true, skipDirect = true)
                        return
                    }
                }
            }
            if (lastEvt.isNotBlank() && serverErr.isBlank()) {
                onStatus("Echo: $lastEvt")
            }

            val mediaId = curId?.let { relayIdToMedia[it] }
            val player = localPlayer()
            if (player != null && mediaId != null && player.currentMediaItem?.mediaId != mediaId) {
                indexOfMediaId(player, mediaId)?.let { idx -> player.seekTo(idx, 0L) }
            }
        }

        sink?.onRemotePlaybackChanged()
        if (volumeChanged) sink?.onRemoteVolumeChanged()
        onChanged()
    }

    // ---- HTTP Helpers ----------------------------------------------------------------

    private data class ControlOutcome(val ok: Boolean, val triggered: Boolean, val error: String)

    private fun postJson(cfg: EchoRelayConfig, path: String, body: JSONObject?): String {
        val reqBody = (body?.toString() ?: "{}").toRequestBody(JSON_MEDIA_TYPE)
        val req = Request.Builder()
            .url("${cfg.serverUrl}$path")
            .header("Authorization", "Bearer ${cfg.apiToken}")
            .post(reqBody)
            .build()
        client.newCall(req).execute().use { resp ->
            val text = resp.body.string()
            if (!resp.isSuccessful) {
                throw IOException("HTTP ${resp.code}: ${extractDetail(text)}")
            }
            return text
        }
    }

    private fun postControl(cfg: EchoRelayConfig, path: String, body: JSONObject?): ControlOutcome =
        runCatching {
            val text = postJson(cfg, path, body)
            val obj = JSONObject(text)
            ControlOutcome(
                ok = obj.optBoolean("ok", true),
                triggered = obj.optBoolean("triggered_alexa", true),
                error = obj.optString("alexa_error", ""),
            )
        }.getOrElse { err ->
            ControlOutcome(ok = false, triggered = false, error = err.message ?: "Request failed")
        }

    // ---- Phone-IP Alexa Triggers (avoids Oracle VPS 429) ----------------------------

    private fun fetchTriggerConfig(cfg: EchoRelayConfig, force: Boolean = false): PhoneTriggerConfig? {
        val current = cachedTriggerConfig
        if (!force && current != null && current.deviceId == cfg.deviceId) return current
        if (cfg.serverUrl.isBlank() || cfg.apiToken.isBlank()) return null
        return runCatching {
            val q = if (cfg.deviceId.isNotBlank()) "?device_id=${Uri.encode(cfg.deviceId)}" else ""
            val req = Request.Builder()
                .url("${cfg.serverUrl}/api/alexa/trigger-config$q")
                .header("Authorization", "Bearer ${cfg.apiToken}")
                .get()
                .build()
            client.newCall(req).execute().use { resp ->
                if (!resp.isSuccessful) return@runCatching null
                val obj = JSONObject(resp.body.string())
                val cookiesObj = obj.optJSONObject("cookies") ?: return@runCatching null
                val cookieParts = buildList {
                    val keys = cookiesObj.keys()
                    while (keys.hasNext()) {
                        val k = keys.next()
                        val v = cookiesObj.optString(k)
                        if (k.isNotBlank() && v.isNotBlank()) add("$k=$v")
                    }
                }
                if (cookieParts.isEmpty()) return@runCatching null
                val tc = PhoneTriggerConfig(
                    deviceId = cfg.deviceId,
                    domain = obj.optString("domain", "amazon.in"),
                    locale = obj.optString("locale", "en-IN"),
                    skillId = obj.optString("skill_id", ""),
                    customerId = obj.optString("customer_id", ""),
                    deviceType = obj.optString("device_type", ""),
                    deviceSerial = obj.optString("device_serial", ""),
                    userAgent = obj.optString("user_agent", "Mozilla/5.0"),
                    csrf = obj.optString("csrf", ""),
                    cookieHeader = cookieParts.joinToString("; "),
                )
                if (tc.skillId.isBlank() || tc.deviceSerial.isBlank() || tc.deviceType.isBlank()) {
                    null
                } else {
                    cachedTriggerConfig = tc
                    tc
                }
            }
        }.getOrNull()
    }

    private data class PhoneBehaviorResult(val ok: Boolean, val statusCode: Int, val error: String)

    private fun postPhoneBehavior(
        tc: PhoneTriggerConfig,
        opType: String,
        opPayload: JSONObject,
    ): PhoneBehaviorResult {
        val now = SystemClock.elapsedRealtime()
        if (now < phoneCooldownUntilElapsed) {
            val left = ((phoneCooldownUntilElapsed - now) / 1000L) + 1L
            return PhoneBehaviorResult(false, 429, "Alexa rate limit (${left}s left)")
        }
        val gap = 1_000L - (now - lastPhoneTriggerElapsed)
        if (gap > 0L) {
            runCatching { Thread.sleep(gap) }
        }
        val sequence = JSONObject()
            .put("@type", "com.amazon.alexa.behaviors.model.Sequence")
            .put(
                "startNode",
                JSONObject()
                    .put("@type", "com.amazon.alexa.behaviors.model.SerialNode")
                    .put(
                        "nodesToExecute",
                        JSONArray().put(
                            JSONObject()
                                .put("@type", "com.amazon.alexa.behaviors.model.OpaquePayloadOperationNode")
                                .put("type", opType)
                                .put("operationPayload", opPayload),
                        ),
                    ),
            )
        val body = JSONObject()
            .put("behaviorId", "PREVIEW")
            .put("sequenceJson", sequence.toString())
            .put("status", "ENABLED")
        val reqBuilder = Request.Builder()
            .url("https://alexa.${tc.domain}/api/behaviors/preview")
            .header("User-Agent", tc.userAgent)
            .header("Accept", "application/json, text/plain, */*")
            .header("Accept-Language", "${tc.locale},en;q=0.9")
            .header("Origin", "https://alexa.${tc.domain}")
            .header("Referer", "https://alexa.${tc.domain}/")
            .header("Cookie", tc.cookieHeader)
            .post(body.toString().toRequestBody(JSON_MEDIA_TYPE))
        if (tc.csrf.isNotBlank()) reqBuilder.header("csrf", tc.csrf)
        lastPhoneTriggerElapsed = SystemClock.elapsedRealtime()
        return runCatching {
            client.newCall(reqBuilder.build()).execute().use { resp ->
                if (resp.isSuccessful) {
                    PhoneBehaviorResult(true, resp.code, "")
                } else if (resp.code == 429) {
                    val waitSec = resp.header("Retry-After")?.toLongOrNull()?.coerceIn(10L, 120L) ?: 15L
                    phoneCooldownUntilElapsed = SystemClock.elapsedRealtime() + waitSec * 1000L
                    PhoneBehaviorResult(false, 429, "Alexa rate limit (wait ${waitSec}s)")
                } else {
                    PhoneBehaviorResult(false, resp.code, "Alexa HTTP ${resp.code}")
                }
            }
        }.getOrElse { err ->
            PhoneBehaviorResult(false, 0, err.message ?: "Phone Alexa trigger failed")
        }
    }

    private fun triggerPhoneSkillLaunch(
        cfg: EchoRelayConfig,
        overrideConfig: PhoneTriggerConfig? = null,
    ): PhoneBehaviorResult? {
        val tc = overrideConfig ?: fetchTriggerConfig(cfg) ?: return null
        val payload = JSONObject()
            .put("locale", tc.locale)
            .put("customerId", tc.customerId)
            .put(
                "targetDevice",
                JSONObject()
                    .put("deviceType", tc.deviceType)
                    .put("deviceSerialNumber", tc.deviceSerial),
            )
            .put(
                "connectionRequest",
                JSONObject()
                    .put("uri", "connection://AMAZON.Launch/${tc.skillId}")
                    .put("input", JSONObject()),
            )
        var res = postPhoneBehavior(tc, "Alexa.Operation.SkillConnections.Launch", payload)
        if (!res.ok && (res.statusCode == 401 || res.statusCode == 403) && overrideConfig == null) {
            cachedTriggerConfig = null
            val fresh = fetchTriggerConfig(cfg, force = true) ?: return res
            res = postPhoneBehavior(fresh, "Alexa.Operation.SkillConnections.Launch", payload)
        }
        return res
    }

    private fun triggerPhoneVolume(cfg: EchoRelayConfig, vol: Int): PhoneBehaviorResult? {
        val tc = fetchTriggerConfig(cfg) ?: return null
        val payload = JSONObject()
            .put("deviceType", tc.deviceType)
            .put("deviceSerialNumber", tc.deviceSerial)
            .put("locale", tc.locale)
            .put("customerId", tc.customerId)
            .put("value", vol)
        return postPhoneBehavior(tc, "Alexa.DeviceControls.Volume", payload)
    }

    private fun playViaPhoneOrRelay(cfg: EchoRelayConfig, path: String, body: JSONObject): ControlOutcome {
        val tc = fetchTriggerConfig(cfg)
        if (tc != null) {
            val relayBody = JSONObject(body.toString()).put("skip_alexa", true)
            val relayRes = postControl(cfg, path, relayBody)
            if (!relayRes.ok) return relayRes
            val phoneRes = triggerPhoneSkillLaunch(cfg)
            if (phoneRes != null && phoneRes.ok) return ControlOutcome(ok = true, triggered = true, error = "")
            if (phoneRes != null && phoneRes.statusCode == 429) {
                relayPlaying = false
                wantsPlay = false
                mainHandler.post {
                    sink?.onRemotePlaybackChanged()
                    onChanged()
                }
                return ControlOutcome(ok = true, triggered = false, error = phoneRes.error)
            }
            Log.w(TAG, "phone trigger failed (${phoneRes?.error}); falling back to relay")
        }
        return postControl(cfg, path, body)
    }

    private fun pauseViaPhoneOrRelay(
        cfg: EchoRelayConfig,
        overrideConfig: PhoneTriggerConfig? = null,
    ): ControlOutcome {
        val tc = overrideConfig ?: fetchTriggerConfig(cfg)
        if (tc != null) {
            val relayRes = postControl(cfg, "/api/control/pause", JSONObject().put("skip_alexa", true))
            if (!relayRes.ok) return relayRes
            val phoneRes = triggerPhoneSkillLaunch(cfg, overrideConfig = overrideConfig)
            if (phoneRes != null && phoneRes.ok) return ControlOutcome(ok = true, triggered = true, error = "")
            if (phoneRes != null && phoneRes.statusCode == 429) {
                return ControlOutcome(ok = true, triggered = false, error = phoneRes.error)
            }
            Log.w(TAG, "phone pause failed (${phoneRes?.error}); falling back to relay")
        }
        return postControl(cfg, "/api/control/pause", null)
    }

    private fun volumeViaPhoneOrRelay(cfg: EchoRelayConfig, vol: Int): ControlOutcome {
        val tc = fetchTriggerConfig(cfg)
        if (tc != null) {
            val relayRes = postControl(
                cfg,
                "/api/control/volume",
                JSONObject().put("volume", vol).put("skip_alexa", true),
            )
            if (!relayRes.ok) return relayRes
            val phoneRes = triggerPhoneVolume(cfg, vol)
            if (phoneRes != null && phoneRes.ok) return ControlOutcome(ok = true, triggered = true, error = "")
            if (phoneRes != null && phoneRes.statusCode == 429) {
                return ControlOutcome(ok = true, triggered = false, error = phoneRes.error)
            }
        }
        return postControl(cfg, "/api/control/volume", JSONObject().put("volume", vol))
    }

    private fun showToast(msg: String) {
        val now = SystemClock.elapsedRealtime()
        if (now - lastToastElapsed < 3_000L) return
        lastToastElapsed = now
        mainHandler.post { Toast.makeText(context, msg, Toast.LENGTH_SHORT).show() }
    }

    private fun handleControlResult(res: ControlOutcome, cfg: EchoRelayConfig) {
        if (!res.ok) {
            onStatus("Relay error: ${res.error}")
            showToast("Relay error: ${res.error}")
        } else if (!res.triggered && res.error.isNotBlank()) {
            onStatus(res.error)
            showToast(res.error)
        } else {
            onStatus("Playing on ${cfg.deviceName}")
        }
    }

    private fun extractDetail(raw: String): String =
        runCatching { JSONObject(raw).optString("detail").ifBlank { raw.take(160) } }
            .getOrDefault(raw.take(160))

    private fun indexOfMediaId(player: Player, mediaId: String): Int? {
        val from = player.currentMediaItemIndex.coerceAtLeast(0)
        return (from until player.mediaItemCount).firstOrNull { player.getMediaItemAt(it).mediaId == mediaId }
            ?: (0 until from).firstOrNull { player.getMediaItemAt(it).mediaId == mediaId }
    }

    private fun queryDisplayName(uri: Uri): String? =
        runCatching {
            context.contentResolver.query(uri, arrayOf(OpenableColumns.DISPLAY_NAME), null, null, null)?.use { c ->
                if (c.moveToFirst()) c.getString(0) else null
            }
        }.getOrNull()

    private fun queryFileSize(uri: Uri): Long =
        runCatching {
            context.contentResolver.query(uri, arrayOf(OpenableColumns.SIZE), null, null, null)?.use { c ->
                if (c.moveToFirst() && !c.isNull(0)) c.getLong(0) else 0L
            } ?: 0L
        }.getOrDefault(0L)

    private fun guessMimeFromUri(uri: Uri): String {
        val p = uri.toString().lowercase()
        return when {
            p.endsWith(".mp3") -> "audio/mpeg"
            p.endsWith(".m4a") || p.endsWith(".mp4") -> "audio/mp4"
            p.endsWith(".aac") -> "audio/aac"
            p.endsWith(".flac") -> "audio/flac"
            p.endsWith(".opus") || p.endsWith(".ogg") -> "audio/ogg"
            p.endsWith(".webm") -> "audio/webm"
            p.endsWith(".wav") -> "audio/wav"
            else -> "audio/mp4"
        }
    }

    private fun extensionForMime(mime: String, fallbackName: String): String {
        val m = mime.lowercase().substringBefore(';').trim()
        return when (m) {
            "audio/mpeg", "audio/mp3" -> ".mp3"
            "audio/mp4", "audio/x-m4a", "audio/aac" -> ".m4a"
            "audio/flac", "audio/x-flac" -> ".flac"
            "audio/opus" -> ".opus"
            "audio/ogg" -> ".ogg"
            "audio/webm" -> ".webm"
            "audio/wav", "audio/x-wav" -> ".wav"
            else -> {
                val lower = fallbackName.substringBefore('?').lowercase()
                when {
                    lower.endsWith(".mp3") -> ".mp3"
                    lower.endsWith(".m4a") || lower.endsWith(".mp4") -> ".m4a"
                    lower.endsWith(".flac") -> ".flac"
                    lower.endsWith(".opus") -> ".opus"
                    lower.endsWith(".ogg") -> ".ogg"
                    lower.endsWith(".webm") -> ".webm"
                    lower.endsWith(".wav") -> ".wav"
                    else -> ".m4a"
                }
            }
        }
    }

    private fun sanitizeFilename(raw: String): String =
        raw.replace(Regex("[^a-zA-Z0-9._-]+"), "-").trim('-', '.').take(48).ifBlank { "track" }

    companion object {
        private const val TAG = "BitChordEcho"
        private const val SEEK_GRACE_MS = 2_500L
        private const val READY_TIMEOUT_MS = 45_000L
        private const val INITIAL_CHUNK_BYTES = 512L * 1024L
        private const val RANGE_CHUNK_BYTES = 1024L * 1024L
        private val PASS_THROUGH_EXTS = setOf(".mp3", ".m4a", ".mp4", ".aac")
        private val JSON_MEDIA_TYPE = "application/json; charset=UTF-8".toMediaType()
        private val OCTET_MEDIA_TYPE = "application/octet-stream".toMediaType()
    }
}
