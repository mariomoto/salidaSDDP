package io.github.mariomoto.salidasddp

import android.os.Bundle
import androidx.activity.ComponentActivity
import androidx.activity.compose.setContent
import androidx.activity.enableEdgeToEdge
import io.github.mariomoto.salidasddp.ui.SalidaApp
import io.github.mariomoto.salidasddp.ui.theme.SalidaTheme

class MainActivity : ComponentActivity() {
    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)
        enableEdgeToEdge()
        setContent {
            SalidaTheme {
                SalidaApp()
            }
        }
    }
}
