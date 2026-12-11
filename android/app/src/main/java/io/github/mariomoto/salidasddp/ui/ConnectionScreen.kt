package io.github.mariomoto.salidasddp.ui

import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.imePadding
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.layout.size
import androidx.compose.foundation.rememberScrollState
import androidx.compose.foundation.text.KeyboardOptions
import androidx.compose.foundation.text.input.TextFieldLineLimits
import androidx.compose.foundation.text.input.TextObfuscationMode
import androidx.compose.foundation.text.input.rememberTextFieldState
import androidx.compose.foundation.verticalScroll
import androidx.compose.material3.Button
import androidx.compose.material3.CircularProgressIndicator
import androidx.compose.material3.ExperimentalMaterial3Api
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.OutlinedSecureTextField
import androidx.compose.material3.OutlinedTextField
import androidx.compose.material3.Scaffold
import androidx.compose.material3.SnackbarHost
import androidx.compose.material3.SnackbarHostState
import androidx.compose.material3.Text
import androidx.compose.material3.TextButton
import androidx.compose.material3.TopAppBar
import androidx.compose.runtime.Composable
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.saveable.rememberSaveable
import androidx.compose.runtime.setValue
import androidx.compose.ui.Modifier
import androidx.compose.ui.text.input.ImeAction
import androidx.compose.ui.text.input.KeyboardType
import androidx.compose.ui.unit.dp

@OptIn(ExperimentalMaterial3Api::class)
@Composable
fun ConnectionScreen(state: UiState, viewModel: AppViewModel, snackbarHostState: SnackbarHostState) {
    val serverUrl = rememberTextFieldState(state.serverUrl)
    val token = rememberTextFieldState(state.token)
    var showToken by rememberSaveable { mutableStateOf(false) }
    val canConnect = !state.connecting && serverUrl.text.isNotBlank() && token.text.isNotBlank()
    val connect = { viewModel.connect(serverUrl.text.toString(), token.text.toString()) }

    Scaffold(
        topBar = {
            TopAppBar(
                title = { Text("Connect to PC") },
                navigationIcon = { if (state.configured) BackButton(viewModel::back) },
            )
        },
        snackbarHost = { SnackbarHost(snackbarHostState) },
    ) { padding ->
        Column(
            verticalArrangement = Arrangement.spacedBy(12.dp),
            modifier = Modifier
                .padding(padding)
                .imePadding()
                .verticalScroll(rememberScrollState())
                .padding(16.dp),
        ) {
            Text(
                "On the PC with PSR SDDP, run \"python server.py\" from the salidaSDDP folder, " +
                    "then enter the server URL and token it prints. The phone must be on the " +
                    "same network or VPN as the PC.",
                style = MaterialTheme.typography.bodyMedium,
            )
            OutlinedTextField(
                state = serverUrl,
                label = { Text("Server URL") },
                placeholder = { Text("http://192.168.1.10:8765") },
                lineLimits = TextFieldLineLimits.SingleLine,
                keyboardOptions = KeyboardOptions(keyboardType = KeyboardType.Uri, imeAction = ImeAction.Next),
                modifier = Modifier.fillMaxWidth(),
            )
            OutlinedSecureTextField(
                state = token,
                label = { Text("Token") },
                textObfuscationMode = if (showToken) TextObfuscationMode.Visible else TextObfuscationMode.Hidden,
                keyboardOptions = KeyboardOptions(
                    autoCorrectEnabled = false,
                    keyboardType = KeyboardType.Password,
                    imeAction = ImeAction.Done,
                ),
                onKeyboardAction = { if (canConnect) connect() },
                trailingIcon = {
                    TextButton(onClick = { showToken = !showToken }) { Text(if (showToken) "Hide" else "Show") }
                },
                modifier = Modifier.fillMaxWidth(),
            )
            state.connectionError?.let { Text(it, color = MaterialTheme.colorScheme.error) }
            Button(onClick = connect, enabled = canConnect, modifier = Modifier.fillMaxWidth()) {
                if (state.connecting) {
                    CircularProgressIndicator(Modifier.size(18.dp), strokeWidth = 2.dp)
                } else {
                    Text("Connect")
                }
            }
        }
    }
}
