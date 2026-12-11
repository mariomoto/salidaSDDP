package io.github.mariomoto.salidasddp.ui

import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.fillMaxSize
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.navigationBarsPadding
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.lazy.LazyColumn
import androidx.compose.foundation.lazy.items
import androidx.compose.foundation.text.selection.SelectionContainer
import androidx.compose.material3.Button
import androidx.compose.material3.CircularProgressIndicator
import androidx.compose.material3.ExperimentalMaterial3Api
import androidx.compose.material3.LinearProgressIndicator
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.Scaffold
import androidx.compose.material3.Text
import androidx.compose.material3.TopAppBar
import androidx.compose.runtime.Composable
import androidx.compose.ui.Modifier
import androidx.compose.ui.text.font.FontFamily
import androidx.compose.ui.unit.dp

@OptIn(ExperimentalMaterial3Api::class)
@Composable
fun ReadmeScreen(state: UiState, viewModel: AppViewModel) {
    Scaffold(
        topBar = {
            TopAppBar(title = { Text("README.txt") }, navigationIcon = { BackButton(viewModel::back) })
        },
    ) { padding ->
        Column(
            modifier = Modifier
                .padding(padding)
                .fillMaxSize()
                .navigationBarsPadding()
                .padding(horizontal = 16.dp),
        ) {
            state.run?.let { run ->
                Text(
                    "${run.folder}\\README.txt",
                    style = MaterialTheme.typography.bodySmall,
                    modifier = Modifier.padding(vertical = 8.dp),
                )
            }
            if (state.loading) LinearProgressIndicator(Modifier.fillMaxWidth())
            when {
                state.loading && state.readmes.isEmpty() -> {
                    CircularProgressIndicator(Modifier.padding(16.dp))
                }
                state.readmeError != null -> {
                    Text(
                        state.readmeError,
                        color = MaterialTheme.colorScheme.error,
                        modifier = Modifier.padding(vertical = 8.dp),
                    )
                    Button(onClick = viewModel::viewLatestReadme) { Text("Retry") }
                }
                state.readmes.isNotEmpty() -> {
                    LazyColumn(
                        modifier = Modifier.weight(1f).fillMaxWidth(),
                    ) {
                        items(state.readmes) { readme ->
                            Column(Modifier.padding(vertical = 8.dp)) {
                                if (state.readmes.size > 1) {
                                    Text(
                                        "${readme.folder}\\README.txt",
                                        style = MaterialTheme.typography.titleSmall,
                                        modifier = Modifier.padding(bottom = 8.dp),
                                    )
                                }
                                SelectionContainer {
                                    Text(
                                        readme.contents,
                                        fontFamily = FontFamily.Monospace,
                                        style = MaterialTheme.typography.bodySmall,
                                    )
                                }
                            }
                        }
                    }
                }
                else -> Text("README.txt is not available.")
            }
        }
    }
}
