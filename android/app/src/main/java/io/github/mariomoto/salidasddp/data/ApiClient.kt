package io.github.mariomoto.salidasddp.data

import org.json.JSONArray
import org.json.JSONException
import org.json.JSONObject
import java.io.IOException
import java.net.HttpURLConnection
import java.net.URI
import java.net.URISyntaxException
import java.net.URL
import java.net.URLEncoder

const val DEFAULT_PORT = 8765
private const val CONNECT_TIMEOUT_MS = 5_000
private const val READ_TIMEOUT_MS = 20_000

data class ServerInfo(val host: String, val running: Boolean)

data class FolderEntry(val name: String, val path: String)

/** A PC folder's visible subfolders; an empty [path] lists the drives. */
data class FolderListing(
    val path: String,
    val parent: String?,
    val folders: List<FolderEntry>,
    val commandFiles: List<String>,
)

data class ReadmeDocument(val folder: String, val contents: String)

enum class RunStatus { RUNNING, SUCCEEDED, FAILED }

/** A run on the PC; [lines] start at the requested log index and [next] is the index to poll from. */
data class RunInfo(
    val id: String,
    val folder: String,
    val includeSubfolders: Boolean,
    val status: RunStatus,
    val error: String?,
    val logPath: String?,
    val startedAt: String?,
    val finishedAt: String?,
    val lines: List<String>,
    val next: Int,
)

open class ApiException(val statusCode: Int, message: String) : IOException(message)

class RunConflictException(val run: RunInfo) :
    ApiException(HttpURLConnection.HTTP_CONFLICT, "A run is already in progress on the PC.")

/** Adds `http://` and the default port to a bare host, e.g. `192.168.1.10`. */
fun normalizeBaseUrl(input: String): String {
    val trimmed = input.trim().trimEnd('/')
    require(trimmed.isNotEmpty()) { "Enter the server URL printed by server.py." }
    val hasScheme = "://" in trimmed
    val uri = try {
        URI(if (hasScheme) trimmed else "http://$trimmed")
    } catch (e: URISyntaxException) {
        throw IllegalArgumentException("Invalid server URL: $input")
    }
    val scheme = uri.scheme?.lowercase()
    val host = uri.host
    require((scheme == "http" || scheme == "https") && !host.isNullOrEmpty()) {
        "Invalid server URL: $input"
    }
    val port = when {
        uri.port != -1 -> ":${uri.port}"
        hasScheme -> ""
        else -> ":$DEFAULT_PORT"
    }
    return "$scheme://$host$port${uri.rawPath.orEmpty()}"
}

/** Blocking client for the API served by `server.py`; call it off the main thread. */
class ApiClient(serverUrl: String, private val token: String) {
    val baseUrl: String = normalizeBaseUrl(serverUrl)

    fun info(): ServerInfo {
        val json = send("GET", "/api/info").success()
        if (json.optString("app") != "salidaSDDP") {
            throw IOException("This address is not a salidaSDDP server.")
        }
        return ServerInfo(json.optString("host"), json.optBoolean("running"))
    }

    fun history(): List<String> = parse {
        send("GET", "/api/history").success().getJSONArray("folders").strings()
    }

    fun browse(path: String): FolderListing = parse {
        val json = send("GET", "/api/browse?path=${encode(path)}").success()
        val folders = json.getJSONArray("folders")
        FolderListing(
            path = json.getString("path"),
            parent = json.nullableString("parent"),
            folders = List(folders.length()) { index ->
                val folder = folders.getJSONObject(index)
                FolderEntry(folder.getString("name"), folder.getString("path"))
            },
            commandFiles = json.optJSONArray("command_files").strings(),
        )
    }

    fun startRun(folder: String, includeSubfolders: Boolean): RunInfo {
        val body = JSONObject()
            .put("folder", folder)
            .put("include_subfolders", includeSubfolders)
        val response = send("POST", "/api/runs", body)
        if (response.code == HttpURLConnection.HTTP_CONFLICT) {
            throw RunConflictException(parse { parseRun(response.json.getJSONObject("run")) })
        }
        return parse { parseRun(response.success().getJSONObject("run")) }
    }

    /** The PC's latest run, or null if it has not run anything since it started. */
    fun currentRun(since: Int = 0): RunInfo? {
        val response = send("GET", "/api/runs/current?since=$since")
        if (response.code == HttpURLConnection.HTTP_NOT_FOUND) return null
        return parse { parseRun(response.success().getJSONObject("run")) }
    }

    fun run(id: String, since: Int): RunInfo = parse {
        parseRun(send("GET", "/api/runs/${encode(id)}?since=$since").success().getJSONObject("run"))
    }

    fun readmes(id: String): List<ReadmeDocument> = parse {
        val entries = send("GET", "/api/runs/${encode(id)}/readme")
            .success()
            .getJSONArray("readmes")
        List(entries.length()) { index ->
            val entry = entries.getJSONObject(index)
            ReadmeDocument(entry.getString("folder"), entry.getString("contents"))
        }
    }

    private class Response(val code: Int, val json: JSONObject) {
        fun success(): JSONObject {
            if (code !in 200..299) {
                throw ApiException(code, json.optString("error").ifBlank { "Server error (HTTP $code)." })
            }
            return json
        }
    }

    private fun send(method: String, path: String, body: JSONObject? = null): Response {
        val connection = URL(baseUrl + path).openConnection() as HttpURLConnection
        try {
            connection.requestMethod = method
            connection.connectTimeout = CONNECT_TIMEOUT_MS
            connection.readTimeout = READ_TIMEOUT_MS
            connection.useCaches = false
            connection.setRequestProperty("Authorization", "Bearer $token")
            connection.setRequestProperty("Accept", "application/json")
            if (body != null) {
                connection.doOutput = true
                connection.setRequestProperty("Content-Type", "application/json; charset=utf-8")
                connection.outputStream.use { it.write(body.toString().toByteArray(Charsets.UTF_8)) }
            }
            val code = connection.responseCode
            val stream = if (code >= 400) connection.errorStream else connection.inputStream
            val text = stream?.use { it.readBytes().toString(Charsets.UTF_8) }.orEmpty()
            val json = try {
                JSONObject(text)
            } catch (e: JSONException) {
                throw ApiException(code, "Unexpected response from the server (HTTP $code).")
            }
            return Response(code, json)
        } finally {
            connection.disconnect()
        }
    }

    private inline fun <T> parse(block: () -> T): T = try {
        block()
    } catch (e: JSONException) {
        throw IOException("Unexpected response from the server.", e)
    }

    private fun encode(value: String): String = URLEncoder.encode(value, "UTF-8")

    private fun parseRun(json: JSONObject) = RunInfo(
        id = json.getString("id"),
        folder = json.getString("folder"),
        includeSubfolders = json.optBoolean("include_subfolders"),
        status = when (json.getString("status")) {
            "running" -> RunStatus.RUNNING
            "succeeded" -> RunStatus.SUCCEEDED
            else -> RunStatus.FAILED
        },
        error = json.nullableString("error"),
        logPath = json.nullableString("log_path"),
        startedAt = json.nullableString("started_at"),
        finishedAt = json.nullableString("finished_at"),
        lines = json.optJSONArray("lines").strings(),
        next = json.getInt("next"),
    )
}

private fun JSONObject.nullableString(name: String): String? = if (isNull(name)) null else getString(name)

private fun JSONArray?.strings(): List<String> =
    if (this == null) emptyList() else List(length()) { getString(it) }
