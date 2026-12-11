package io.github.mariomoto.salidasddp.ui

import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Box
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.PaddingValues
import androidx.compose.foundation.layout.fillMaxSize
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.navigationBarsPadding
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.lazy.LazyColumn
import androidx.compose.foundation.lazy.items
import androidx.compose.foundation.lazy.rememberLazyListState
import androidx.compose.foundation.rememberScrollState
import androidx.compose.foundation.text.selection.SelectionContainer
import androidx.compose.foundation.verticalScroll
import androidx.compose.material3.AlertDialog
import androidx.compose.material3.ExperimentalMaterial3Api
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.Scaffold
import androidx.compose.material3.SnackbarHost
import androidx.compose.material3.SnackbarHostState
import androidx.compose.material3.Surface
import androidx.compose.material3.Text
import androidx.compose.material3.TextButton
import androidx.compose.material3.TopAppBar
import androidx.compose.runtime.Composable
import androidx.compose.runtime.LaunchedEffect
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.remember
import androidx.compose.runtime.setValue
import androidx.compose.runtime.snapshotFlow
import androidx.compose.ui.Modifier
import androidx.compose.ui.text.font.FontFamily
import androidx.compose.ui.unit.dp
import androidx.compose.ui.unit.sp
import androidx.lifecycle.compose.LifecycleResumeEffect
import io.github.mariomoto.salidasddp.data.RunInfo
import io.github.mariomoto.salidasddp.data.RunStatus

/** Live view of a run on the PC: status, the execution log, and an error dialog on failure. */
@OptIn(ExperimentalMaterial3Api::class)
@Composable
fun RunScreen(state: UiState, viewModel: AppViewModel, snackbarHostState: SnackbarHostState) {
    val run = state.run ?: return
    LifecycleResumeEffect(run.id) {
        viewModel.startPolling()
        onPauseOrDispose { viewModel.stopPolling() }
    }
    Scaffold(
        topBar = {
            TopAppBar(title = { Text("Run") }, navigationIcon = { BackButton(viewModel::back) })
        },
        snackbarHost = { SnackbarHost(snackbarHostState) },
    ) { padding ->
        Column(
            verticalArrangement = Arrangement.spacedBy(4.dp),
            modifier = Modifier
                .padding(padding)
                .fillMaxSize()
                .navigationBarsPadding()
                .padding(horizontal = 16.dp),
        ) {
            RunStatusLabel(run.status)
            Text(run.folder, style = MaterialTheme.typography.bodyMedium)
            Text(
                if (run.includeSubfolders) "Folders listed in folders.csv" else "Single folder",
                style = MaterialTheme.typography.bodySmall,
            )
            Text(runTimes(run), style = MaterialTheme.typography.bodySmall)
            run.logPath?.let { Text("Log: $it", style = MaterialTheme.typography.bodySmall) }
            state.pollError?.let {
                Text(it, style = MaterialTheme.typography.bodySmall, color = MaterialTheme.colorScheme.error)
            }
            LogView(run, Modifier.weight(1f).fillMaxWidth().padding(vertical = 8.dp))
        }
    }

    if (run.status == RunStatus.FAILED && run.error != null && run.id != state.dismissedErrorRunId) {
        AlertDialog(
            onDismissRequest = viewModel::dismissRunError,
            confirmButton = { TextButton(onClick = viewModel::dismissRunError) { Text("OK") } },
            title = { Text("Error") },
            text = { Text(run.error, modifier = Modifier.verticalScroll(rememberScrollState())) },
        )
    }
}

@Composable
private fun LogView(run: RunInfo, modifier: Modifier) {
    val lines = run.lines
    val listState = rememberLazyListState()
    var follow by remember { mutableStateOf(true) }
    LaunchedEffect(listState) {
        // Follow new output unless the user has scrolled up to read earlier lines.
        snapshotFlow { listState.isScrollInProgress to listState.canScrollForward }
            .collect { (scrolling, canScrollForward) -> if (scrolling) follow = !canScrollForward }
    }
    LaunchedEffect(lines.size) {
        if (follow && lines.isNotEmpty()) listState.scrollToItem(lines.lastIndex)
    }
    Surface(modifier, color = MaterialTheme.colorScheme.surfaceVariant, shape = MaterialTheme.shapes.small) {
        if (lines.isEmpty()) {
            Box(Modifier.padding(8.dp)) {
                Text(
                    if (run.status == RunStatus.RUNNING) "Waiting for output…" else "No output.",
                    style = MaterialTheme.typography.bodySmall,
                )
            }
        } else {
            SelectionContainer {
                LazyColumn(state = listState, contentPadding = PaddingValues(8.dp)) {
                    items(lines) { line ->
                        Text(line, fontFamily = FontFamily.Monospace, fontSize = 11.sp, lineHeight = 14.sp)
                    }
                }
            }
        }
    }
}

private fun runTimes(run: RunInfo): String = buildString {
    run.startedAt?.let { append("Started ${it.replace('T', ' ')}") }
    run.finishedAt?.let { append(" · Finished ${it.replace('T', ' ')}") }
}
