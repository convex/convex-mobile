package dev.convex.officialquickstart

import android.os.Bundle
import androidx.activity.ComponentActivity
import androidx.activity.compose.setContent
import androidx.activity.enableEdgeToEdge
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.fillMaxSize
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.lazy.LazyColumn
import androidx.compose.foundation.lazy.items
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.Scaffold
import androidx.compose.material3.Text
import androidx.compose.runtime.Composable
import androidx.compose.runtime.collectAsState
import androidx.compose.runtime.getValue
import androidx.compose.runtime.remember
import androidx.compose.ui.Modifier
import androidx.compose.ui.unit.dp
import dev.convex.android.ConvexClient
import dev.convex.android.QueryUpdate
import dev.convex.android.defaultQueryCacheDirectory
import dev.convex.officialquickstart.ui.theme.OfficialQuickstartTheme
import java.text.DateFormat
import java.util.Date
import kotlinx.serialization.Serializable

// A `npx convex dev` backend on the host, reached through `adb reverse tcp:3210 tcp:3210`.
private const val DEPLOYMENT_URL = "http://127.0.0.1:3210"

private lateinit var client: ConvexClient

class MainActivity : ComponentActivity() {
    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)
        if (!::client.isInitialized) {
            client = ConvexClient(
                DEPLOYMENT_URL,
                queryCacheDirectory = defaultQueryCacheDirectory(applicationContext, DEPLOYMENT_URL),
            )
        }
        enableEdgeToEdge()
        setContent {
            OfficialQuickstartTheme {
                Scaffold(modifier = Modifier.fillMaxSize()) { innerPadding ->
                    Tasks(modifier = Modifier.padding(innerPadding).padding(16.dp))
                }
            }
        }
    }
}

@Composable
fun Tasks(modifier: Modifier = Modifier) {
    val connection by client.webSocketStateFlow.collectAsState()
    // `remember` keeps one subscription across recompositions.
    val updates = remember { client.subscribeWithCacheInfo<List<Task>>("tasks:get") }
    // null until the first result arrives.
    val result: Result<QueryUpdate<List<Task>>>? by updates.collectAsState(null)

    Column(modifier = modifier) {
        Text("Connection: $connection")

        val update = result?.getOrNull()
        if (update == null) {
            // Nothing yet, or a QueryLoading or server error: show no tasks.
            Text(result?.exceptionOrNull()?.message ?: "Loading")
        } else {
            val cachedAt = update.cachedAtMillis
            Text(
                if (cachedAt == null) "Up to date"
                else "Saved copy from ${DateFormat.getDateTimeInstance().format(Date(cachedAt))}",
                style = MaterialTheme.typography.titleMedium,
            )
            LazyColumn {
                items(update.value) { task ->
                    Text("${if (task.isCompleted) "☑" else "☐"} ${task.text}")
                }
            }
        }
    }
}

@Serializable
data class Task(val text: String, val isCompleted: Boolean)
