package io.github.mariomoto.salidasddp.data

import android.content.Context
import androidx.core.content.edit

/** Server URL and token, kept in app-private storage (excluded from backups). */
class SettingsStore(context: Context) {
    private val prefs = context.getSharedPreferences("server", Context.MODE_PRIVATE)

    val serverUrl: String get() = prefs.getString(KEY_URL, null).orEmpty()
    val token: String get() = prefs.getString(KEY_TOKEN, null).orEmpty()

    fun save(serverUrl: String, token: String) {
        prefs.edit {
            putString(KEY_URL, serverUrl)
            putString(KEY_TOKEN, token)
        }
    }

    private companion object {
        const val KEY_URL = "server_url"
        const val KEY_TOKEN = "token"
    }
}
