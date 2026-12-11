package io.github.mariomoto.salidasddp.ui

import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.fillMaxSize
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.navigationBarsPadding
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.lazy.LazyColumn
import androidx.compose.foundation.lazy.items
import androidx.compose.foundation.text.input.TextFieldLineLimits
import androidx.compose.foundation.text.input.rememberTextFieldState
import androidx.compose.material.icons.Icons
import androidx.compose.material.icons.filled.KeyboardArrowUp
import androidx.compose.material3.AlertDialog
import androidx.compose.material3.Button
import androidx.compose.material3.ExperimentalMaterial3Api
import androidx.compose.material3.Icon
import androidx.compose.material3.LinearProgressIndicator
import androidx.compose.material3.ListItem
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.OutlinedTextField
import androidx.compose.material3.Scaffold
import androidx.compose.material3.SnackbarHost
import androidx.compose.material3.SnackbarHostState
import androidx.compose.material3.Surface
import androidx.compose.material3.Text
import androidx.compose.material3.TextButton
import androidx.compose.material3.TopAppBar
import androidx.compose.runtime.Composable
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.saveable.rememberSaveable
import androidx.compose.runtime.setValue
import androidx.compose.ui.Modifier
import androidx.compose.ui.res.painterResource
import androidx.compose.ui.unit.dp
import io.github.mariomoto.salidasddp.R

/** Browses folders on the PC, like the desktop's "Browse New…" dialog. */
@OptIn(ExperimentalMaterial3Api::class)
@Composable
fun BrowseScreen(state: UiState, viewModel: AppViewModel, snackbarHostState: SnackbarHostState) {
    val listing = state.listing
    val path = listing?.path.orEmpty()
    val commandFiles = listing?.commandFiles.orEmpty()
    var showPathDialog by rememberSaveable { mutableStateOf(false) }

    Scaffold(
        topBar = {
            TopAppBar(
                title = { Text("Browse") },
                navigationIcon = { BackButton(viewModel::back) },
                actions = { TextButton(onClick = { showPathDialog = true }) { Text("Go to…") } },
            )
        },
        bottomBar = {
            Surface(tonalElevation = 3.dp) {
                Column(Modifier.navigationBarsPadding().padding(horizontal = 16.dp, vertical = 8.dp)) {
                    IncludeSubfoldersRow(state.includeSubfolders, viewModel::setIncludeSubfolders)
                    Button(
                        onClick = viewModel::selectCurrentFolder,
                        enabled = path.isNotEmpty() && !state.starting && !state.loading,
                        modifier = Modifier.fillMaxWidth(),
                    ) { Text("Select This Folder") }
                }
            }
        },
        snackbarHost = { SnackbarHost(snackbarHostState) },
    ) { padding ->
        Column(Modifier.padding(padding).fillMaxSize()) {
            if (state.loading) LinearProgressIndicator(Modifier.fillMaxWidth())
            if (listing != null) {
                Text(
                    path.ifEmpty { "This PC" },
                    style = MaterialTheme.typography.titleSmall,
                    modifier = Modifier.padding(start = 16.dp, end = 16.dp, top = 12.dp),
                )
                if (commandFiles.isNotEmpty()) {
                    Text(
                        "Contains: ${commandFiles.joinToString()}",
                        style = MaterialTheme.typography.bodySmall,
                        color = MaterialTheme.colorScheme.primary,
                        modifier = Modifier.padding(horizontal = 16.dp),
                    )
                }
            }
            LazyColumn(Modifier.weight(1f)) {
                listing?.parent?.let { parent ->
                    item {
                        ListItem(
                            onClick = { viewModel.browse(parent) },
                            leadingContent = { Icon(Icons.Default.KeyboardArrowUp, contentDescription = "Up") },
                        ) { Text("..") }
                    }
                }
                items(listing?.folders.orEmpty()) { folder ->
                    ListItem(
                        onClick = { viewModel.browse(folder.path) },
                        leadingContent = { Icon(painterResource(R.drawable.ic_folder), contentDescription = null) },
                    ) { Text(folder.name) }
                }
            }
        }
    }

    if (showPathDialog) {
        PathDialog(
            initial = path,
            onDismiss = { showPathDialog = false },
            onOpen = {
                showPathDialog = false
                viewModel.browse(it)
            },
        )
    }
}

@Composable
private fun PathDialog(initial: String, onDismiss: () -> Unit, onOpen: (String) -> Unit) {
    val path = rememberTextFieldState(initial)
    AlertDialog(
        onDismissRequest = onDismiss,
        title = { Text("Go to folder") },
        text = {
            OutlinedTextField(
                state = path,
                label = { Text("Folder path on the PC") },
                placeholder = { Text("\\\\server\\share\\study") },
                lineLimits = TextFieldLineLimits.SingleLine,
            )
        },
        confirmButton = {
            TextButton(onClick = { onOpen(path.text.trim().toString()) }, enabled = path.text.isNotBlank()) {
                Text("Open")
            }
        },
        dismissButton = { TextButton(onClick = onDismiss) { Text("Cancel") } },
    )
}
