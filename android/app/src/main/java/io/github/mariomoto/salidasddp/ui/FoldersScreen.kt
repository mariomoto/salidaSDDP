package io.github.mariomoto.salidasddp.ui

import androidx.compose.foundation.combinedClickable
import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.fillMaxSize
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.navigationBarsPadding
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.lazy.LazyColumn
import androidx.compose.foundation.lazy.items
import androidx.compose.material.icons.Icons
import androidx.compose.material.icons.filled.Refresh
import androidx.compose.material.icons.filled.Settings
import androidx.compose.material3.Button
import androidx.compose.material3.Card
import androidx.compose.material3.ExperimentalMaterial3Api
import androidx.compose.material3.Icon
import androidx.compose.material3.IconButton
import androidx.compose.material3.LinearProgressIndicator
import androidx.compose.material3.ListItem
import androidx.compose.material3.ListItemDefaults
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.OutlinedButton
import androidx.compose.material3.Scaffold
import androidx.compose.material3.SnackbarHost
import androidx.compose.material3.SnackbarHostState
import androidx.compose.material3.Surface
import androidx.compose.material3.Text
import androidx.compose.material3.TextButton
import androidx.compose.material3.TopAppBar
import androidx.compose.runtime.Composable
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.graphics.Color
import androidx.compose.ui.res.painterResource
import androidx.compose.ui.semantics.selected
import androidx.compose.ui.semantics.semantics
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.text.style.TextOverflow
import androidx.compose.ui.unit.dp
import androidx.lifecycle.compose.LifecycleResumeEffect
import io.github.mariomoto.salidasddp.R
import io.github.mariomoto.salidasddp.data.RunInfo
import io.github.mariomoto.salidasddp.data.RunStatus

/** Mirrors the desktop "Choose Folder" dialog. */
@OptIn(ExperimentalMaterial3Api::class)
@Composable
fun FoldersScreen(state: UiState, viewModel: AppViewModel, snackbarHostState: SnackbarHostState) {
    LifecycleResumeEffect(Unit) {
        viewModel.refresh()
        onPauseOrDispose { }
    }
    Scaffold(
        topBar = {
            TopAppBar(
                title = { Text("Choose Folder") },
                actions = {
                    IconButton(onClick = viewModel::refresh) {
                        Icon(Icons.Default.Refresh, contentDescription = "Refresh")
                    }
                    IconButton(onClick = viewModel::openSettings) {
                        Icon(Icons.Default.Settings, contentDescription = "Connection settings")
                    }
                },
            )
        },
        bottomBar = {
            Surface(tonalElevation = 3.dp) {
                Column(Modifier.navigationBarsPadding().padding(horizontal = 16.dp, vertical = 8.dp)) {
                    IncludeSubfoldersRow(state.includeSubfolders, viewModel::setIncludeSubfolders)
                    Row(horizontalArrangement = Arrangement.spacedBy(8.dp)) {
                        Button(
                            onClick = viewModel::useSelected,
                            enabled = state.selectedFolder != null && !state.starting,
                            modifier = Modifier.weight(1f),
                        ) { Text("Use Selected") }
                        OutlinedButton(
                            onClick = viewModel::openBrowser,
                            enabled = !state.starting,
                            modifier = Modifier.weight(1f),
                        ) { Text("Browse New…") }
                    }
                }
            }
        },
        snackbarHost = { SnackbarHost(snackbarHostState) },
    ) { padding ->
        Column(Modifier.padding(padding).fillMaxSize()) {
            if (state.loading) LinearProgressIndicator(Modifier.fillMaxWidth())
            Text(
                "PC: ${state.serverUrl}",
                style = MaterialTheme.typography.labelMedium,
                modifier = Modifier.padding(horizontal = 16.dp, vertical = 4.dp),
            )
            state.latestRun?.let { LatestRunCard(it, onView = viewModel::viewLatestReadme) }
            Text(
                "Recent folders:",
                style = MaterialTheme.typography.titleMedium,
                fontWeight = FontWeight.Bold,
                modifier = Modifier.padding(start = 16.dp, end = 16.dp, top = 12.dp, bottom = 4.dp),
            )
            if (state.history.isEmpty() && !state.loading) {
                Text(
                    "No recent folders on this PC yet. Use Browse New… to pick one.",
                    style = MaterialTheme.typography.bodyMedium,
                    modifier = Modifier.padding(horizontal = 16.dp),
                )
            }
            LazyColumn(Modifier.weight(1f)) {
                items(state.history) { folder ->
                    val isSelected = folder == state.selectedFolder
                    ListItem(
                        leadingContent = { Icon(painterResource(R.drawable.ic_folder), contentDescription = null) },
                        colors = ListItemDefaults.colors(
                            containerColor = if (isSelected) MaterialTheme.colorScheme.secondaryContainer else Color.Transparent,
                        ),
                        modifier = Modifier
                            .semantics { selected = isSelected }
                            .combinedClickable(
                                onClick = { viewModel.selectFolder(folder) },
                                // Double-tap runs immediately, like double-click on the desktop.
                                onDoubleClick = {
                                    viewModel.selectFolder(folder)
                                    viewModel.startRun(folder)
                                },
                            ),
                    ) { Text(folder) }
                }
            }
        }
    }
}

@Composable
private fun LatestRunCard(run: RunInfo, onView: () -> Unit) {
    Card(Modifier.fillMaxWidth().padding(horizontal = 16.dp, vertical = 8.dp)) {
        Row(
            verticalAlignment = Alignment.CenterVertically,
            modifier = Modifier.padding(start = 16.dp, end = 8.dp, top = 8.dp, bottom = 8.dp),
        ) {
            Column(Modifier.weight(1f)) {
                Text(
                    when (run.status) {
                        RunStatus.RUNNING -> "Run in progress"
                        RunStatus.SUCCEEDED -> "Last run finished successfully"
                        RunStatus.FAILED -> "Last run failed"
                    },
                    style = MaterialTheme.typography.titleSmall,
                )
                Text(
                    run.folder,
                    style = MaterialTheme.typography.bodySmall,
                    maxLines = 2,
                    overflow = TextOverflow.Ellipsis,
                )
            }
            TextButton(onClick = onView) { Text("View README") }
        }
    }
}
