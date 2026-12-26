package com.trainstar.synchro

import android.content.Context
import androidx.test.core.app.ApplicationProvider
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.take
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.junit.Assert.assertEquals
import org.junit.Assert.assertTrue
import org.junit.Test
import org.junit.runner.RunWith
import org.robolectric.RobolectricTestRunner
import org.robolectric.annotation.Config
import java.util.UUID

@RunWith(RobolectricTestRunner::class)
@Config(sdk = [34])
class Phase3BTests {
    private val context: Context
        get() = ApplicationProvider.getApplicationContext()

    private fun makeClient(prefix: String): SynchroClient = SynchroClient(
        SynchroConfig(
            dbPath = context.getDatabasePath("${prefix}_${UUID.randomUUID()}.sqlite").absolutePath,
            serverURL = "https://sync.example.com",
            authProvider = { "tok" },
            clientID = "flow-client-${UUID.randomUUID()}",
            appVersion = "1.0.0",
        ),
        context,
    )

    @Test
    fun watchFlowEmitsInitialAndUpdatedSnapshotsAndCancelsCleanly() = runBlocking {
        val client = makeClient("p3b_watch_flow")
        try {
            client.createTable(
                "notes",
                listOf(
                    ColumnDef("id", "TEXT", nullable = false, primaryKey = true),
                    ColumnDef("title", "TEXT", nullable = false),
                ),
            )
            client.execute("INSERT INTO notes (id, title) VALUES ('1', 'first')")

            val emissions = mutableListOf<List<Row>>()
            withTimeout(5_000L) {
                val collector = launch(Dispatchers.IO) {
                    client.watchFlow(
                        sql = "SELECT id, title FROM notes ORDER BY id",
                        tables = listOf("notes"),
                    ).take(2).toList(emissions)
                }

                // Wait briefly for initial emission, then commit an update.
                val deadline = System.currentTimeMillis() + 2_000L
                while (emissions.isEmpty() && System.currentTimeMillis() < deadline) {
                    Thread.sleep(10)
                }
                client.execute("INSERT INTO notes (id, title) VALUES ('2', 'second')")
                collector.join()
            }

            assertEquals(2, emissions.size)
            assertEquals(1, emissions[0].size)
            assertEquals(2, emissions[1].size)
            assertEquals("second", emissions[1][1]["title"])
        } finally {
            client.close()
        }
    }

    @Test
    fun statusFlowEmitsInitialStatusImmediately() = runBlocking {
        val client = makeClient("p3b_status_flow")
        try {
            val initial = withTimeout(2_000L) {
                client.statusFlow().first()
            }
            assertTrue(initial == client.getSyncStatus())
        } finally {
            client.close()
        }
    }

    @Test
    fun watchFlowRejectsUnauthorizedSynchroMetadataSql() = runBlocking {
        val client = makeClient("p3b_watch_auth")
        try {
            var threw = false
            try {
                client.watchFlow(
                    sql = "SELECT * FROM _synchro_meta",
                    tables = listOf("notes"),
                ).first()
            } catch (_: Throwable) {
                threw = true
            }
            assertTrue(threw)
        } finally {
            client.close()
        }
    }
}
