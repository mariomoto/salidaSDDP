package io.github.mariomoto.salidasddp.ui

import androidx.activity.compose.BackHandler
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.size
import androidx.compose.foundation.selection.toggleable
import androidx.compose.material.icons.Icons
import androidx.compose.material.icons.automirrored.filled.ArrowBack
import androidx.compose.material3.Checkbox
import androidx.compose.material3.CircularProgressIndicator
import androidx.compose.material3.Icon
import androidx.compose.material3.IconButton
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.SnackbarHostState
import androidx.compose.material3.Text
import androidx.compose.runtime.Composable
import androidx.compose.runtime.LaunchedEffect
import androidx.compose.runtime.getValue
import androidx.compose.runtime.remember
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.semantics.Role
import androidx.compose.ui.unit.dp
import androidx.lifecycle.compose.collectAsStateWithLifecycle
import androidx.lifecycle.viewmodel.compose.viewModel
import io.github.mariomoto.salidasddp.data.RunStatus

@Composable
fun SalidaApp(viewModel: AppViewModel = viewModel()) {
    val state by viewModel.state.collectAsStateWithLifecycle()
    val snackbarHostState = remember { SnackbarHostState() }
    LaunchedEffect(state.message) {
        state.message?.let {
            snackbarHostState.showSnackbar(it)
            viewModel.messageShown()
        }
    }
    BackHandler(
        enabled = state.screen == Screen.BROWSE || state.screen == Screen.RUN ||
            state.screen == Screen.README ||
            (state.screen == Screen.CONNECTION && state.configured),
        onBack = viewModel::back,
    )
    when (state.screen) {
        Screen.CONNECTION -> ConnectionScreen(state, viewModel, snackbarHostState)
        Screen.FOLDERS -> FoldersScreen(state, viewModel, snackbarHostState)
        Screen.BROWSE -> BrowseScreen(state, viewModel, snackbarHostState)
        Screen.RUN -> RunScreen(state, viewModel, snackbarHostState)
        Screen.README -> ReadmeScreen(state, viewModel)
    }
}

@Composable
fun BackButton(onClick: () -> Unit) {
    IconButton(onClick = onClick) {
        Icon(Icons.AutoMirrored.Filled.ArrowBack, contentDescription = "Back")
    }
}

@Composable
fun IncludeSubfoldersRow(checked: Boolean, onCheckedChange: (Boolean) -> Unit) {
    Row(
        verticalAlignment = Alignment.CenterVertically,
        modifier = Modifier
            .fillMaxWidth()
            .toggleable(value = checked, onValueChange = onCheckedChange, role = Role.Checkbox),
    ) {
        Checkbox(checked = checked, onCheckedChange = null)
        Text("Run folders listed in folders.csv")
    }
}

@Composable
fun RunStatusLabel(status: RunStatus) {
    Row(verticalAlignment = Alignment.CenterVertically) {
        when (status) {
            RunStatus.RUNNING -> {
                CircularProgressIndicator(Modifier.size(16.dp), strokeWidth = 2.dp)
                Text("  Running…", style = MaterialTheme.typography.titleMedium)
            }
            RunStatus.SUCCEEDED -> Text(
                "Finished successfully",
                style = MaterialTheme.typography.titleMedium,
                color = MaterialTheme.colorScheme.primary,
            )
            RunStatus.FAILED -> Text(
                "Failed",
                style = MaterialTheme.typography.titleMedium,
                color = MaterialTheme.colorScheme.error,
            )
        }
    }
}
