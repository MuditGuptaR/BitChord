package com.music.bitchord.echo

import android.content.Context
import android.os.Handler
import android.os.Looper
import androidx.media3.common.MediaItem
import androidx.media3.exoplayer.ExoPlayer
import com.music.bitchord.data.Http
import com.music.bitchord.playback.cast.CastController
import com.music.bitchord.playback.cast.RemoteSpeaker
import com.music.bitchord.wear.WearBridge
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.launch
import okhttp3.MediaType.Companion.toMediaType
import okhttp3.Request
import okhttp3.RequestBody.Companion.toRequestBody
import org.json.JSONArray
import org.json.JSONObject
import java.util.concurrent.TimeUnit

/**
 * Singleton manager for the alexaBitchord Echo Stereo Relay output target.
 * Mirrors [com.music.bitchord.connect.LanConnect]'s lifecycle inside BitChord.
 */
object EchoRelay {
    const val OUTPUT_PREFIX = "echo:"
    const val OUTPUT_ID = "echo:relay"

    data class EchoDevice(
        val id: String,
        val name: String,
        val isGroup: Boolean,
        val online: Boolean,
    )

    private val _enabled = MutableStateFlow(false)
    val enabled: StateFlow<Boolean> = _enabled.asStateFlow()

    private val _serverUrl = MutableStateFlow(EchoRelayStore.DEFAULT_SERVER_URL)
    val serverUrl: StateFlow<String> = _serverUrl.asStateFlow()

    private val _apiToken = MutableStateFlow("")
    val apiToken: StateFlow<String> = _apiToken.asStateFlow()

    private val _targetDeviceId = MutableStateFlow("")
    val targetDeviceId: StateFlow<String> = _targetDeviceId.asStateFlow()

    private val _targetDeviceName = MutableStateFlow(EchoRelayStore.DEFAULT_DEVICE_NAME)
    val targetDeviceName: StateFlow<String> = _targetDeviceName.asStateFlow()

    private val _configured = MutableStateFlow(false)
    val configured: StateFlow<Boolean> = _configured.asStateFlow()

    private val _active = MutableStateFlow(false)
    val active: StateFlow<Boolean> = _active.asStateFlow()

    private val _volume = MutableStateFlow<Float?>(null)
    val volume: StateFlow<Float?> = _volume.asStateFlow()

    private val _devices = MutableStateFlow<List<EchoDevice>>(emptyList())
    val devices: StateFlow<List<EchoDevice>> = _devices.asStateFlow()

    private val _statusText = MutableStateFlow("")
    val statusText: StateFlow<String> = _statusText.asStateFlow()

    private lateinit var app: Context
    private var store: EchoRelayStore? = null
    private var speaker: EchoSpeaker? = null
    private val main = Handler(Looper.getMainLooper())
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.IO)

    private val httpClient by lazy {
        Http.client.newBuilder()
            .connectTimeout(10, TimeUnit.SECONDS)
            .readTimeout(15, TimeUnit.SECONDS)
            .build()
    }

    fun init(context: Context) {
        if (::app.isInitialized) return
        app = context.applicationContext
        val s = EchoRelayStore(app)
        store = s
        _enabled.value = s.enabled
        _serverUrl.value = s.serverUrl
        _apiToken.value = s.apiToken
        _targetDeviceId.value = s.targetDeviceId
        _targetDeviceName.value = s.targetDeviceName
        _configured.value = s.isConfigured()
        if (s.isConfigured()) {
            refreshDevices()
        }
    }

    fun updateSettings(enabled: Boolean, serverUrl: String, apiToken: String) {
        val s = store ?: return
        s.enabled = enabled
        s.serverUrl = serverUrl
        s.apiToken = apiToken
        _enabled.value = s.enabled
        _serverUrl.value = s.serverUrl
        _apiToken.value = s.apiToken
        _configured.value = s.isConfigured()
        if (s.isConfigured()) {
            refreshDevices()
        } else {
            main.post { leave(resumeHere = false) }
        }
    }

    fun selectDevice(id: String, name: String) {
        val s = store ?: return
        s.targetDeviceId = id
        s.targetDeviceName = name
        _targetDeviceId.value = id
        _targetDeviceName.value = name
        if (s.serverUrl.isNotBlank() && s.apiToken.isNotBlank()) {
            scope.launch {
                runCatching {
                    val req = Request.Builder()
                        .url("${s.serverUrl}/api/control/device")
                        .header("Authorization", "Bearer ${s.apiToken}")
                        .post(JSONObject().put("device_id", id).toString().toRequestBody(JSON_TYPE))
                        .build()
                    httpClient.newCall(req).execute().close()
                }
            }
        }
    }

    fun refreshDevices() {
        val s = store ?: return
        if (s.serverUrl.isBlank() || s.apiToken.isBlank()) {
            _statusText.value = "Enter Relay Server URL and API Token first."
            return
        }
        _statusText.value = "Checking relay…"
        scope.launch {
            runCatching {
                val req = Request.Builder()
                    .url("${s.serverUrl}/api/devices?refresh=true")
                    .header("Authorization", "Bearer ${s.apiToken}")
                    .get()
                    .build()
                httpClient.newCall(req).execute().use { resp ->
                    val text = resp.body.string()
                    if (!resp.isSuccessful) {
                        error("HTTP ${resp.code}: ${extractDetail(text)}")
                    }
                    val root = JSONObject(text)
                    val arr: JSONArray = root.optJSONArray("devices") ?: JSONArray()
                    val parsed = buildList {
                        for (i in 0 until arr.length()) {
                            val d = arr.optJSONObject(i) ?: continue
                            val id = d.optString("id")
                            if (id.isBlank()) continue
                            add(
                                EchoDevice(
                                    id = id,
                                    name = d.optString("name", id),
                                    isGroup = d.optBoolean("is_group", false),
                                    online = d.optBoolean("online", true),
                                ),
                            )
                        }
                    }
                    val alexa = root.optJSONObject("alexa")
                    val connected = alexa?.optBoolean("connected", false) ?: false
                    _devices.value = parsed
                    if (s.targetDeviceId.isBlank() && parsed.isNotEmpty()) {
                        selectDevice(parsed.first().id, parsed.first().name)
                    }
                    _statusText.value = if (connected) {
                        "Connected · ${parsed.size} Echo device${if (parsed.size == 1) "" else "s"}/group${if (parsed.size == 1) "" else "s"}"
                    } else {
                        "Relay OK (voice-only — connect amazon.in cookies in relay web UI)"
                    }
                }
            }.onFailure { err ->
                _statusText.value = "Failed: ${err.message ?: "unreachable"}"
            }
        }
    }

    fun createSpeaker(
        context: Context,
        scope: CoroutineScope,
        localPlayer: () -> ExoPlayer?,
        resolve: suspend (MediaItem) -> EchoResolvedAudio?,
        onChanged: () -> Unit,
    ): RemoteSpeaker = EchoSpeaker(
        context = context,
        scope = scope,
        localPlayer = localPlayer,
        resolve = resolve,
        configProvider = {
            EchoSpeaker.EchoRelayConfig(
                serverUrl = _serverUrl.value,
                apiToken = _apiToken.value,
                deviceId = _targetDeviceId.value,
                deviceName = _targetDeviceName.value,
            )
        },
        onStatus = { msg -> _statusText.value = msg },
        onChanged = {
            val s = speaker?.takeIf { it.active }
            _active.value = s != null
            _volume.value = s?.let { it.deviceVolume / 100f }
            onChanged()
        },
    ).also { speaker = it }

    fun releaseSpeaker() {
        speaker?.release()
        speaker = null
        _active.value = false
        _volume.value = null
    }

    fun select(deviceId: String? = null, deviceName: String? = null) {
        val targetId = deviceId?.takeIf { it.isNotBlank() && it != "relay" }
        val current = speaker
        if (targetId != null) {
            val resolvedName = deviceName?.takeIf { it.isNotBlank() }
                ?: _devices.value.firstOrNull { it.id == targetId }?.name
                ?: _targetDeviceName.value
            if (current != null && current.active) {
                if (_targetDeviceId.value == targetId) return
                store?.let {
                    it.targetDeviceId = targetId
                    it.targetDeviceName = resolvedName
                }
                _targetDeviceId.value = targetId
                _targetDeviceName.value = resolvedName
                current.switchDevice(targetId, resolvedName)
                return
            }
            store?.let {
                it.targetDeviceId = targetId
                it.targetDeviceName = resolvedName
            }
            _targetDeviceId.value = targetId
            _targetDeviceName.value = resolvedName
        } else if (current?.active == true) {
            return
        }
        if (CastController.state.value.casting) CastController.disconnect(resumeHere = false)
        if (WearBridge.watchOutput.value.active) WearBridge.leaveWatchOutput()
        com.music.bitchord.connect.LanConnect.leavePeer(resumeHere = false)
        current?.start()
    }

    fun leave(resumeHere: Boolean = true) {
        speaker?.takeIf { it.active }?.stop(resumeHere)
    }

    fun setVolume(fraction: Float) {
        speaker?.takeIf { it.active }?.setVolume(fraction)
    }

    private fun extractDetail(raw: String): String =
        runCatching { JSONObject(raw).optString("detail").ifBlank { raw.take(160) } }
            .getOrDefault(raw.take(160))

    private val JSON_TYPE = "application/json; charset=UTF-8".toMediaType()
}
