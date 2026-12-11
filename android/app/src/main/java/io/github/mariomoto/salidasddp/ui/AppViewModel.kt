package io.github.mariomoto.salidasddp.ui

import android.app.Application
import androidx.lifecycle.AndroidViewModel
import androidx.lifecycle.viewModelScope
import io.github.mariomoto.salidasddp.data.ApiClient
import io.github.mariomoto.salidasddp.data.ApiException
import io.github.mariomoto.salidasddp.data.FolderListing
import io.github.mariomoto.salidasddp.data.ReadmeDocument
import io.github.mariomoto.salidasddp.data.RunConflictException
import io.github.mariomoto.salidasddp.data.RunInfo
import io.github.mariomoto.salidasddp.data.RunStatus
import io.github.mariomoto.salidasddp.data.SettingsStore
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.update
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import java.io.IOException
import java.net.ConnectException
import java.net.HttpURLConnection
import java.net.NoRouteToHostException
import java.net.SocketTimeoutException
import java.net.UnknownHostException

private const val POLL_INTERVAL_MS = 2_000L
private const val RETRY_INTERVAL_MS = 5_000L
private const val MAX_LOG_LINES = 10_000

enum class Screen { CONNECTION, FOLDERS, BROWSE, RUN, README }

data class UiState(
    val screen: Screen,
    val configured: Boolean,
    val serverUrl: String,
    val token: String,
    val connecting: Boolean = false,
    val connectionError: String? = null,
    val loading: Boolean = false,
    val starting: Boolean = false,
    val history: List<String> = emptyList(),
    val selectedFolder: String? = null,
    val includeSubfolders: Boolean = false,
    val latestRun: RunInfo? = null,
    val listing: FolderListing? = null,
    val run: RunInfo? = null,
    val readmes: List<ReadmeDocument> = emptyList(),
    val readmeError: String? = null,
    val pollError: String? = null,
    val dismissedErrorRunId: String? = null,
    val message: String? = null,
)

class AppViewModel(application: Application) : AndroidViewModel(application) {
    private val settings = SettingsStore(application)
    private var client: ApiClient? = createClient(settings.serverUrl, settings.token)
    private val _state = MutableStateFlow(
        UiState(
            screen = if (client != null) Screen.FOLDERS else Screen.CONNECTION,
            configured = client != null,
            serverUrl = settings.serverUrl,
            token = settings.token,
        )
    )
    val state: StateFlow<UiState> = _state.asStateFlow()
    private var loadJob: Job? = null
    private var pollJob: Job? = null

    fun connect(serverUrl: String, token: String) {
        val newClient = try {
            ApiClient(serverUrl, token.trim())
        } catch (e: IllegalArgumentException) {
            _state.update { it.copy(connectionError = e.message) }
            return
        }
        _state.update { it.copy(connecting = true, connectionError = null) }
        viewModelScope.launch {
            try {
                withContext(Dispatchers.IO) { newClient.info() }
                settings.save(newClient.baseUrl, token.trim())
                client = newClient
                stopPolling()
                _state.update {
                    it.copy(
                        screen = Screen.FOLDERS,
                        configured = true,
                        serverUrl = newClient.baseUrl,
                        token = token.trim(),
                        history = emptyList(),
                        selectedFolder = null,
                        latestRun = null,
                        listing = null,
                        run = null,
                        readmes = emptyList(),
                        readmeError = null,
                    )
                }
            } catch (e: IOException) {
                _state.update { it.copy(connectionError = describe(e)) }
            } finally {
                _state.update { it.copy(connecting = false) }
            }
        }
    }

    fun refresh() = launchLoad { client ->
        val (history, latestRun) = withContext(Dispatchers.IO) {
            client.history() to client.currentRun(since = Int.MAX_VALUE)
        }
        _state.update { state ->
            state.copy(
                history = history,
                latestRun = latestRun,
                selectedFolder = state.selectedFolder?.takeIf { it in history },
            )
        }
    }

    fun selectFolder(folder: String) = _state.update { it.copy(selectedFolder = folder) }

    fun setIncludeSubfolders(include: Boolean) = _state.update { it.copy(includeSubfolders = include) }

    fun openSettings() = _state.update { it.copy(screen = Screen.CONNECTION, connectionError = null) }

    /** Opens the PC folder browser at the selected or most recent folder, like a file dialog. */
    fun openBrowser() {
        val start = _state.value.selectedFolder ?: _state.value.history.firstOrNull().orEmpty()
        _state.update { it.copy(screen = Screen.BROWSE, listing = null) }
        launchLoad { client ->
            val listing = withContext(Dispatchers.IO) {
                try {
                    client.browse(start)
                } catch (e: ApiException) {
                    if (start.isEmpty() || e.statusCode == HttpURLConnection.HTTP_UNAUTHORIZED) throw e
                    client.browse("")
                }
            }
            _state.update { it.copy(listing = listing) }
        }
    }

    fun browse(path: String) = launchLoad { client ->
        val listing = withContext(Dispatchers.IO) { client.browse(path) }
        _state.update { it.copy(listing = listing) }
    }

    fun useSelected() {
        _state.value.selectedFolder?.let(::startRun)
    }

    fun selectCurrentFolder() {
        _state.value.listing?.path?.takeIf { it.isNotEmpty() }?.let(::startRun)
    }

    fun startRun(folder: String) {
        val client = client ?: return
        if (_state.value.starting) return
        val includeSubfolders = _state.value.includeSubfolders
        _state.update { it.copy(starting = true) }
        viewModelScope.launch {
            try {
                showRun(withContext(Dispatchers.IO) { client.startRun(folder, includeSubfolders) })
            } catch (e: RunConflictException) {
                showRun(e.run)
                _state.update { it.copy(message = e.message) }
            } catch (e: IOException) {
                handleError(e)
            } finally {
                _state.update { it.copy(starting = false) }
            }
        }
    }

    fun viewLatestReadme() {
        val latest = _state.value.latestRun ?: return
        val client = client ?: return
        loadJob?.cancel()
        _state.update {
            it.copy(
                screen = Screen.README,
                run = latest,
                readmes = emptyList(),
                readmeError = null,
                loading = true,
            )
        }
        loadJob = viewModelScope.launch {
            try {
                val readmes = withContext(Dispatchers.IO) { client.readmes(latest.id) }
                _state.update { it.copy(readmes = readmes) }
            } catch (e: IOException) {
                if (e is ApiException && e.statusCode == HttpURLConnection.HTTP_UNAUTHORIZED) {
                    handleError(e)
                } else {
                    _state.update { it.copy(readmeError = describe(e)) }
                }
            } finally {
                if (isActive) _state.update { it.copy(loading = false) }
            }
        }
    }

    /** Polls the shown run until it finishes; the run screen calls this while it is resumed. */
    fun startPolling() {
        val client = client ?: return
        pollJob?.cancel()
        pollJob = viewModelScope.launch {
            while (true) {
                val run = _state.value.run ?: break
                try {
                    val update = withContext(Dispatchers.IO) { client.run(run.id, run.next) }
                    val lines = (run.lines + update.lines).takeLast(MAX_LOG_LINES)
                    _state.update { it.copy(run = update.copy(lines = lines), pollError = null) }
                    if (update.status != RunStatus.RUNNING) break
                    delay(POLL_INTERVAL_MS)
                } catch (e: ApiException) {
                    when (e.statusCode) {
                        HttpURLConnection.HTTP_UNAUTHORIZED -> handleError(e)
                        HttpURLConnection.HTTP_NOT_FOUND -> _state.update {
                            it.copy(pollError = "This run is no longer available on the PC. Was server.py restarted?")
                        }
                        else -> {
                            _state.update { it.copy(pollError = describe(e)) }
                            delay(RETRY_INTERVAL_MS)
                            continue
                        }
                    }
                    break
                } catch (e: IOException) {
                    _state.update { it.copy(pollError = "${describe(e)} Retrying…") }
                    delay(RETRY_INTERVAL_MS)
                }
            }
        }
    }

    fun stopPolling() {
        pollJob?.cancel()
        pollJob = null
    }

    fun dismissRunError() = _state.update { it.copy(dismissedErrorRunId = it.run?.id) }

    fun messageShown() = _state.update { it.copy(message = null) }

    fun back() {
        val state = _state.value
        when (state.screen) {
            Screen.BROWSE, Screen.RUN, Screen.README -> _state.update {
                it.copy(screen = Screen.FOLDERS)
            }
            Screen.CONNECTION -> if (state.configured) {
                _state.update { it.copy(screen = Screen.FOLDERS, connectionError = null) }
            }
            Screen.FOLDERS -> Unit
        }
    }

    private fun showRun(run: RunInfo) {
        stopPolling()
        _state.update {
            it.copy(
                screen = Screen.RUN,
                run = run,
                readmes = emptyList(),
                readmeError = null,
                pollError = null,
            )
        }
    }

    private fun launchLoad(block: suspend (ApiClient) -> Unit) {
        val client = client ?: return
        loadJob?.cancel()
        _state.update { it.copy(loading = true) }
        loadJob = viewModelScope.launch {
            try {
                block(client)
            } catch (e: IOException) {
                handleError(e)
            } finally {
                // A replaced load must not clear the flag of the load that replaced it.
                if (isActive) _state.update { it.copy(loading = false) }
            }
        }
    }

    private fun handleError(e: IOException) {
        if (e is ApiException && e.statusCode == HttpURLConnection.HTTP_UNAUTHORIZED) {
            stopPolling()
            _state.update {
                it.copy(
                    screen = Screen.CONNECTION,
                    connectionError = "The PC rejected the token. Enter the token printed by server.py.",
                )
            }
        } else {
            _state.update { it.copy(message = describe(e)) }
        }
    }
}

private fun createClient(serverUrl: String, token: String): ApiClient? =
    if (serverUrl.isBlank() || token.isBlank()) {
        null
    } else {
        try {
            ApiClient(serverUrl, token)
        } catch (e: IllegalArgumentException) {
            null
        }
    }

private fun describe(e: IOException): String = when (e) {
    is ApiException -> e.message ?: "Server error (HTTP ${e.statusCode})."
    is SocketTimeoutException -> "The PC did not respond in time."
    is UnknownHostException, is ConnectException, is NoRouteToHostException ->
        "Cannot reach the PC. Check that server.py is running and the phone is on the same network."
    else -> e.message ?: e.javaClass.simpleName
}
