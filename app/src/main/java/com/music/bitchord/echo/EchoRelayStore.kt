package com.music.bitchord.echo

import android.content.Context
import android.content.SharedPreferences

/**
 * Persists Echo Stereo Relay settings in app-private SharedPreferences.
 * Stores the relay HTTPS origin, API_TOKEN, and chosen target Echo/group.
 */
internal class EchoRelayStore(context: Context) {
    private val prefs: SharedPreferences =
        context.applicationContext.getSharedPreferences(PREFS_NAME, Context.MODE_PRIVATE)

    var enabled: Boolean
        get() = prefs.getBoolean(KEY_ENABLED, false)
        set(value) = prefs.edit().putBoolean(KEY_ENABLED, value).apply()

    var serverUrl: String
        get() = prefs.getString(KEY_SERVER_URL, DEFAULT_SERVER_URL).orEmpty().trim().trimEnd('/')
        set(value) = prefs.edit().putString(KEY_SERVER_URL, value.trim().trimEnd('/')).apply()

    var apiToken: String
        get() = prefs.getString(KEY_API_TOKEN, "").orEmpty().trim()
        set(value) = prefs.edit().putString(KEY_API_TOKEN, value.trim()).apply()

    var targetDeviceId: String
        get() = prefs.getString(KEY_DEVICE_ID, "").orEmpty().trim()
        set(value) = prefs.edit().putString(KEY_DEVICE_ID, value.trim()).apply()

    var targetDeviceName: String
        get() = prefs.getString(KEY_DEVICE_NAME, DEFAULT_DEVICE_NAME).orEmpty().trim()
            .ifBlank { DEFAULT_DEVICE_NAME }
        set(value) = prefs.edit().putString(KEY_DEVICE_NAME, value.trim().ifBlank { DEFAULT_DEVICE_NAME }).apply()

    fun isConfigured(): Boolean = enabled && serverUrl.isNotBlank() && apiToken.isNotBlank()

    companion object {
        private const val PREFS_NAME = "echo_relay_prefs"
        private const val KEY_ENABLED = "enabled"
        private const val KEY_SERVER_URL = "server_url"
        private const val KEY_API_TOKEN = "api_token"
        private const val KEY_DEVICE_ID = "target_device_id"
        private const val KEY_DEVICE_NAME = "target_device_name"

        const val DEFAULT_SERVER_URL = "https://alexa.truffleshark.com"
        const val DEFAULT_DEVICE_NAME = "Echo Stereo Pair"
    }
}
