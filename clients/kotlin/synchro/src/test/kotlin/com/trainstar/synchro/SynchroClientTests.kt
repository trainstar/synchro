package com.trainstar.synchro

import android.content.Context
import android.app.Activity
import android.database.sqlite.SQLiteDatabase
import androidx.test.core.app.ApplicationProvider
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.Job
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.cancel
import kotlinx.coroutines.job
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.test.StandardTestDispatcher
import kotlinx.coroutines.test.runTest
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import kotlinx.serialization.encodeToString
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonNull
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.put
import okhttp3.mockwebserver.MockResponse
import okhttp3.mockwebserver.MockWebServer
import org.junit.Assert.*
import org.junit.Test
import org.junit.runner.RunWith
import org.robolectric.RobolectricTestRunner
import org.robolectric.Robolectric
import org.robolectric.annotation.Config
import java.io.File
import java.util.UUID
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.Future
import java.util.concurrent.TimeUnit
import java.util.concurrent.TimeoutException
import java.util.concurrent.atomic.AtomicBoolean
import kotlin.coroutines.CoroutineContext
import kotlin.time.Duration.Companion.seconds

@RunWith(RobolectricTestRunner::class)
@Config(sdk = [28])
class SynchroClientTests {

    private fun makeConfig(): SynchroConfig {
        val dbName = "synchro_client_test_${UUID.randomUUID()}.sqlite"
        return SynchroConfig(
            dbPath = dbName,
            serverURL = "http://localhost:8080",
            authProvider = { "test-token" },
            clientID = "test-device",
            appVersion = "1.0.0"
        )
    }

    private fun makeClient(): SynchroClient {
        val config = makeConfig()
        val context = ApplicationProvider.getApplicationContext<Context>()
        return SynchroClient(config, context)
    }

    private fun makeSeedConfig(databasePath: String, seedPath: String): SynchroConfig = SynchroConfig(
        dbPath = databasePath,
        serverURL = "http://localhost:8080",
        authProvider = { "test-token" },
        clientID = "test-device",
        appVersion = "1.0.0",
        seedDatabasePath = seedPath,
    )

    private fun <T> withInternalDatabase(dbPath: String, block: (SynchroDatabase) -> T): T {
        val context = ApplicationProvider.getApplicationContext<Context>()
        val database = SynchroDatabase.open(context, dbPath)
        return try {
            block(database)
        } finally {
            database.close()
        }
    }

    @Test
    fun nativeLifecycleSuppressesRotationBackgroundAndDuplicateForeground() {
        val events = mutableListOf<String>()
        var changingConfigurations = false
        val observer = NativeApplicationLifecycleObserver(
            onForeground = { events += "foreground" },
            onBackground = { events += "background" },
            isChangingConfigurations = { changingConfigurations },
        )
        val oldActivity = Robolectric.buildActivity(Activity::class.java).get()
        val replacement = Robolectric.buildActivity(Activity::class.java).get()

        observer.onActivityStarted(oldActivity)
        changingConfigurations = true
        observer.onActivityStopped(oldActivity)
        observer.onActivityStarted(replacement)
        changingConfigurations = false
        observer.onActivityStopped(replacement)

        assertEquals(listOf("foreground", "background"), events)
    }

    @Test
    fun nativeLifecycleTracksMultipleActivitiesAndForegroundBackgroundCycles() {
        val events = mutableListOf<String>()
        val observer = NativeApplicationLifecycleObserver(
            onForeground = { events += "foreground" },
            onBackground = { events += "background" },
        )
        val first = Robolectric.buildActivity(Activity::class.java).get()
        val second = Robolectric.buildActivity(Activity::class.java).get()

        observer.onActivityStarted(first)
        observer.onActivityStarted(second)
        observer.onActivityStopped(first)
        observer.onActivityStopped(second)
        observer.onActivityStarted(first)
        observer.onActivityStopped(first)

        assertEquals(
            listOf("foreground", "background", "foreground", "background"),
            events,
        )
    }

    @Test
    fun testSeedInstallationValidatesAndPublishesDatabase() {
        val context = ApplicationProvider.getApplicationContext<Context>()
        val seedName = "synchro_seed_${UUID.randomUUID()}.sqlite"
        val destinationName = "synchro_destination_${UUID.randomUUID()}.sqlite"
        createProducerLikeSeed(context, seedName)

        val destination = context.getDatabasePath(destinationName)
        val client = SynchroClient(
            makeSeedConfig(destinationName, context.getDatabasePath(seedName).absolutePath),
            context,
        )
        try {
            assertTrue(destination.exists())
            assertEquals("Seeded Address", client.queryOne("SELECT ship_address FROM orders WHERE id = 'seed-1'")?.get("ship_address"))
            withInternalDatabase(destinationName) { database ->
                assertNull(database.queryOne("SELECT value FROM _synchro_meta WHERE key = 'client_id'"))
                assertEquals(
                    SynchroDatabase.DATABASE_VERSION.toLong(),
                    database.queryOne("PRAGMA user_version")?.get("user_version"),
                )
                assertEquals(1, database.query("SELECT scope_id FROM _synchro_seed_receipts").size)
                assertNull(database.queryOne("SELECT cursor FROM _synchro_scopes")?.get("cursor"))
            }
        } finally {
            client.close()
            context.deleteDatabase(seedName)
            context.deleteDatabase(destinationName)
        }
    }

    @Test
    fun testCorruptSeedDoesNotPublishDatabase() {
        val context = ApplicationProvider.getApplicationContext<Context>()
        val seedName = "synchro_corrupt_seed_${UUID.randomUUID()}.sqlite"
        val destinationName = "synchro_destination_${UUID.randomUUID()}.sqlite"
        val seed = context.getDatabasePath(seedName)
        seed.parentFile?.mkdirs()
        seed.writeBytes("not a SQLite database".toByteArray())

        assertThrows(Exception::class.java) {
            SynchroClient(makeSeedConfig(destinationName, seed.absolutePath), context)
        }

        assertNoPublishedOrTemporaryDatabase(context, destinationName)
        seed.delete()
    }

    @Test
    fun testSeedMissingRequiredSynchroStateDoesNotPublishDatabase() {
        val context = ApplicationProvider.getApplicationContext<Context>()
        val seedName = "synchro_incomplete_seed_${UUID.randomUUID()}.sqlite"
        val destinationName = "synchro_destination_${UUID.randomUUID()}.sqlite"
        createProducerLikeSeed(context, seedName)
        val seed = context.getDatabasePath(seedName)
        mutateSeed(seed) { it.execSQL("DROP TABLE _synchro_seed_receipts") }

        assertThrows(Exception::class.java) {
            SynchroClient(makeSeedConfig(destinationName, seed.absolutePath), context)
        }

        assertNoPublishedOrTemporaryDatabase(context, destinationName)
        context.deleteDatabase(seedName)
    }

    @Test
    fun testSemanticSeedCorruptionDoesNotPublishDatabase() {
        val context = ApplicationProvider.getApplicationContext<Context>()
        val zeroChecksum = Json.encodeToString(
            ChecksumObject.serializer(),
            ChecksumObject("sha256", 1, "hex", "0".repeat(64)),
        )
        val mutants = linkedMapOf<String, (SQLiteDatabase) -> Unit>(
            "incomplete snapshot" to { db ->
                db.execSQL("UPDATE _synchro_meta SET value = '0' WHERE key = 'snapshot_complete'")
            },
            "client binding" to { db ->
                db.execSQL("INSERT INTO _synchro_meta (key, value) VALUES ('client_id', 'bound-client')")
            },
            "pending work" to { db ->
                db.execSQL(
                    """
                    INSERT INTO _synchro_pending_changes
                        (record_id, table_name, operation, base_updated_at, client_updated_at, local_revision)
                    VALUES ('seed-1', 'orders', 'update', 'server-version-1', '2026-01-01T01:00:00.000000Z', 1)
                    """.trimIndent(),
                )
            },
            "schema reference" to { db ->
                db.execSQL("UPDATE _synchro_meta SET value = ? WHERE key = 'schema_hash'", arrayOf("0".repeat(64)))
            },
            "local schema" to { db ->
                db.execSQL("UPDATE _synchro_meta SET value = '[]' WHERE key = 'local_schema'")
            },
            "receipt schema" to { db ->
                db.execSQL("UPDATE _synchro_seed_receipts SET schema_version = schema_version + 1")
            },
            "runtime scope cursor" to { db ->
                db.execSQL("UPDATE _synchro_scopes SET cursor = 'unbound-runtime-cursor'")
            },
            "receipt cardinality" to { db ->
                db.execSQL("UPDATE _synchro_seed_receipts SET cardinality = cardinality + 1")
            },
            "missing scope provenance" to { db ->
                db.execSQL("DELETE FROM _synchro_scope_rows")
            },
            "row checksum" to { db ->
                db.execSQL("UPDATE _synchro_row_versions SET row_checksum = ?", arrayOf(zeroChecksum))
            },
            "materialized row" to { db ->
                db.execSQL("DROP TRIGGER _synchro_cdc_insert_orders")
                db.execSQL("DROP TRIGGER _synchro_cdc_update_orders")
                db.execSQL("DROP TRIGGER _synchro_cdc_delete_orders")
                db.execSQL("DROP TRIGGER _synchro_cdc_pk_guard_orders")
                db.execSQL("UPDATE orders SET ship_address = 'corrupt without digest update'")
            },
            "scope digest" to { db ->
                db.execSQL(
                    "UPDATE _synchro_scopes SET checksum = ?, local_checksum = ?",
                    arrayOf(zeroChecksum, zeroChecksum),
                )
                db.execSQL("UPDATE _synchro_seed_receipts SET checksum = ?", arrayOf(zeroChecksum))
            },
            "missing row version" to { db ->
                db.execSQL("DELETE FROM _synchro_row_versions")
            },
        )

        for ((name, mutation) in mutants) {
            val seedName = "synchro_seed_mutant_${UUID.randomUUID()}.sqlite"
            val destinationName = "synchro_destination_mutant_${UUID.randomUUID()}.sqlite"
            createProducerLikeSeed(context, seedName)
            val seed = context.getDatabasePath(seedName)
            mutateSeed(seed, mutation)

            var installed: SynchroClient? = null
            val failure = runCatching {
                installed = SynchroClient(makeSeedConfig(destinationName, seed.absolutePath), context)
            }.exceptionOrNull()
            installed?.close()

            assertNotNull("semantic seed mutant was accepted: $name", failure)
            assertNoPublishedOrTemporaryDatabase(context, destinationName)
            context.deleteDatabase(seedName)
            context.deleteDatabase(destinationName)
        }
    }

    private fun createProducerLikeSeed(context: Context, databaseName: String) {
        val manifest = protocolOrdersSchemaManifest().copy(schemaHash = PROTOCOL_TEST_SCHEMA_HASH)
        val localTable = manifest.localTables().single()
        val scopeID = "orders:portable"
        val row = buildJsonObject {
            put("field-id", "seed-1")
            put("field-ship-address", "Seeded Address")
            put("field-user-id", "portable")
            put("field-updated-at", "2026-01-01T00:00:00.000000Z")
            put("field-deleted-at", JsonNull)
        }
        val primaryKey = buildJsonObject { put("field-id", "seed-1") }
        val serverVersion = "server-version-1"
        val rowDigest = Integrity.rowDigest(
            PROTOCOL_TEST_SCHEMA_HASH,
            localTable,
            primaryKey,
            row,
            serverVersion,
        )
        val scopeChecksum = Integrity.scopeDigest(
            PROTOCOL_TEST_SCHEMA_HASH,
            scopeID,
            listOf(rowDigest.identity to rowDigest.checksum),
        )
        val checksumJSON = Json.encodeToString(ChecksumObject.serializer(), scopeChecksum)

        val seed = SynchroDatabase.open(context, databaseName)
        installTestSchema(
            seed,
            schemaVersion = manifest.schemaVersion,
            schemaHash = manifest.schemaHash,
            tables = listOf(localTable),
        )
        seed.writeSyncLockedTransaction { db ->
            db.execSQL(
                """
                INSERT INTO orders (id, ship_address, user_id, updated_at, deleted_at)
                VALUES (?, ?, ?, ?, ?)
                """.trimIndent(),
                arrayOf("seed-1", "Seeded Address", "portable", "2026-01-01T00:00:00.000000Z", null),
            )
            SynchroMeta.upsertRowVersion(db, "orders", "seed-1", serverVersion, rowDigest.checksum)
            SynchroMeta.upsertScope(db, scopeID, null, checksumJSON, 0L, checksumJSON)
            SynchroMeta.upsertScopeRow(db, scopeID, "orders", "seed-1", rowDigest.checksum.digest, 0L)
            db.execSQL(
                """
                INSERT INTO _synchro_seed_receipts
                    (scope_id, receipt, schema_version, schema_hash, cardinality, checksum)
                VALUES (?, ?, ?, ?, ?, ?)
                """.trimIndent(),
                arrayOf<Any?>(scopeID, "sc1.producer-like-receipt.signature", 1L, PROTOCOL_TEST_SCHEMA_HASH, 1L, checksumJSON),
            )
            SynchroMeta.set(db, MetaKey.SCHEMA_MANIFEST, Json.encodeToString(SchemaManifest.serializer(), manifest))
            SynchroMeta.setInt64(db, MetaKey.SCOPE_SET_VERSION, 7L)
            SynchroMeta.set(db, MetaKey.SNAPSHOT_COMPLETE, "1")
        }

        seed.writeTransaction { db ->
            db.execSQL("DROP TABLE _synchro_pending_changes")
            db.execSQL("DROP TABLE _synchro_mutation_values")
            db.execSQL("DROP TABLE _synchro_push_batch_members")
            db.execSQL("DROP TABLE _synchro_schema_archives")
            db.execSQL("DROP TABLE _synchro_rebuild_page_receipts")
            db.execSQL("DROP TABLE _synchro_backoff")
            db.execSQL("DROP TABLE _synchro_rejected_mutations")
            db.execSQL(
                """
                CREATE TABLE _synchro_pending_changes (
                    record_id TEXT NOT NULL,
                    table_name TEXT NOT NULL,
                    operation TEXT NOT NULL,
                    base_updated_at TEXT,
                    client_updated_at TEXT NOT NULL,
                    local_revision INTEGER NOT NULL DEFAULT 0,
                    PRIMARY KEY (table_name, record_id)
                )
                """.trimIndent(),
            )
            db.execSQL(
                """
                CREATE TABLE _synchro_rejected_mutations (
                    mutation_id TEXT PRIMARY KEY,
                    table_name TEXT NOT NULL,
                    record_id TEXT NOT NULL,
                    status TEXT NOT NULL,
                    code TEXT NOT NULL,
                    message TEXT,
                    server_row_json TEXT,
                    server_version TEXT,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                )
                """.trimIndent(),
            )
            db.execSQL("CREATE TABLE grdb_migrations (identifier TEXT NOT NULL PRIMARY KEY)")
            db.version = 6
        }
        seed.close()
    }

    private fun mutateSeed(file: File, mutation: (SQLiteDatabase) -> Unit) {
        val database = SQLiteDatabase.openDatabase(file.absolutePath, null, SQLiteDatabase.OPEN_READWRITE)
        try {
            mutation(database)
        } finally {
            database.close()
        }
    }

    private fun assertNoPublishedOrTemporaryDatabase(context: Context, databaseName: String) {
        val destination = context.getDatabasePath(databaseName)
        assertFalse(destination.exists())
        listOf("-journal", "-wal", "-shm").forEach { suffix ->
            assertFalse(File(destination.path + suffix).exists())
        }
        val temporaryPrefix = ".${destination.name}.seed-"
        assertTrue(destination.parentFile?.listFiles().orEmpty().none { it.name.startsWith(temporaryPrefix) })
    }

    @Test
    fun testClientInitCreatesDatabase() {
        val client = makeClient()

        withInternalDatabase(client.path) { database ->
            val rows = database.query("SELECT name FROM sqlite_master WHERE type='table'")
            val tableNames = rows.map { it["name"] as String }
            assertTrue(tableNames.contains("_synchro_pending_changes"))
            assertTrue(tableNames.contains("_synchro_meta"))
        }

        client.close()
    }

    @Test
    fun publicClientRestoresBlockingFailureAfterAbruptReopen() {
        val context = ApplicationProvider.getApplicationContext<Context>()
        val server = MockWebServer()
        server.enqueue(MockResponse().setResponseCode(500).setBody("{\"error\":\"fatal bootstrap\"}"))
        server.start()
        val dbName = "synchro_client_failure_${UUID.randomUUID()}.sqlite"
        val config = SynchroConfig(
            dbPath = dbName,
            serverURL = server.url("/").toString().trimEnd('/'),
            authProvider = { "test-token" },
            clientID = "test-device",
            appVersion = "1.0.0",
        )
        val first = SynchroClient(config, context)
        try {
            val failure = runCatching { runBlocking { first.start() } }.exceptionOrNull()
            assertTrue(failure is SynchroError.ServerError)
        } finally {
            first.close()
        }

        val reopened = SynchroClient(config, context)
        try {
            val status = reopened.getSyncStatus()
            assertTrue(status is SyncStatus.Error)
            assertEquals(SyncFailureCode.SERVER_ERROR, (status as SyncStatus.Error).failure.code)
            val failure = runCatching { runBlocking { reopened.start() } }.exceptionOrNull()
            assertTrue(failure is SynchroError.BlockingFailure)
            assertEquals(1, server.requestCount)
        } finally {
            reopened.close()
            server.shutdown()
            context.deleteDatabase(dbName)
        }
    }

    @Test
    @OptIn(ExperimentalCoroutinesApi::class)
    fun testCloseDrainsEngineWorkBeforeClosingDatabaseWithoutWaitingForCaller(): Unit = withCleanup { defer ->
        val server = MockWebServer()
        defer(server::shutdown)
        server.start()
        val context = ApplicationProvider.getApplicationContext<Context>()
        val suspendAuthentication = AtomicBoolean()
        val authenticationEntered = CountDownLatch(1)
        val cleanupEntered = CountDownLatch(1)
        val releaseCleanup = CompletableDeferred<Unit>()
        lateinit var client: SynchroClient
        val config = SynchroConfig(
            dbPath = "synchro_client_close_${UUID.randomUUID()}.sqlite",
            serverURL = server.url("/").toString().trimEnd('/'),
            authProvider = {
                if (suspendAuthentication.get()) {
                    try {
                        authenticationEntered.countDown()
                        awaitCancellation()
                    } finally {
                        withContext(NonCancellable) {
                            cleanupEntered.countDown()
                            releaseCleanup.await()
                            client.execute("INSERT INTO local_close_probe (id) VALUES ('drained')")
                        }
                    }
                }
                "test-token"
            },
            clientID = "test-device",
            appVersion = "1.0.0",
            syncInterval = 999.0,
        )
        val ownedClient = OwnedTestClient(context, config.dbPath)
        defer(ownedClient::release)
        prepareStartExchange(context, server, config.dbPath)

        client = ownedClient.open(config)
        client.createTable("local_close_probe", listOf(
            ColumnDef(name = "id", type = "TEXT", nullable = false, primaryKey = true),
        ))
        // SQLiteOpenHelper can reopen a closed database, so retain the original handle.
        val originalConnection = ownedClient.database.readTransaction { it }

        val callerDispatcher = StandardTestDispatcher()
        val callerScope = CoroutineScope(callerDispatcher)
        defer {
            callerScope.cancel()
            callerDispatcher.scheduler.runCurrent()
        }
        // Registered last, so cleanup releases the held authentication before it waits for close.
        defer { releaseCleanup.complete(Unit) }

        runBlocking { client.start() }
        assertEquals("/sync/connect", server.takeRequest(2, TimeUnit.SECONDS)?.path)
        assertEquals("/sync/pull", server.takeRequest(2, TimeUnit.SECONDS)?.path)

        suspendAuthentication.set(true)
        var syncFailure: Throwable? = null
        val caller = callerScope.launch {
            syncFailure = runCatching { client.syncNow() }.exceptionOrNull()
        }
        callerDispatcher.scheduler.runCurrent()
        assertTrue("syncNow must enter authentication", authenticationEntered.await(5, TimeUnit.SECONDS))

        val closing = ownedClient.startClose()
        assertTrue("close must cancel engine work", cleanupEntered.await(5, TimeUnit.SECONDS))
        assertTrue("SQLite must remain open while engine cleanup waits", originalConnection.isOpen)
        assertThrows(TimeoutException::class.java) { closing.get(200, TimeUnit.MILLISECONDS) }
        releaseCleanup.complete(Unit)
        closing.get(5, TimeUnit.SECONDS)

        assertFalse("close must close the original SQLite handle", originalConnection.isOpen)
        assertEquals(SyncStatus.Stopped, client.getSyncStatus())
        assertFalse("close must not require the external caller dispatcher", caller.isCompleted)
        runTest(callerDispatcher) { caller.join() }
        assertTrue(syncFailure is CancellationException)
        withInternalDatabase(config.dbPath) { reopened ->
            reopened.readTransaction { database ->
                database.rawQuery("SELECT id FROM local_close_probe", null).use { cursor ->
                    assertTrue(cursor.moveToFirst())
                    assertEquals("drained", cursor.getString(0))
                    assertFalse(cursor.moveToNext())
                }
            }
        }
    }

    @Test
    @OptIn(ExperimentalCoroutinesApi::class)
    fun testCloseDrainsCycleCancelledBeforeBodyEntryWithoutWaitingForCaller(): Unit = withCleanup { defer ->
        val server = MockWebServer()
        defer(server::shutdown)
        server.start()
        val context = ApplicationProvider.getApplicationContext<Context>()
        val config = SynchroConfig(
            dbPath = "synchro_client_close_${UUID.randomUUID()}.sqlite",
            serverURL = server.url("/").toString().trimEnd('/'),
            authProvider = { "test-token" },
            clientID = "test-device",
            appVersion = "1.0.0",
            syncInterval = 999.0,
        )
        val ownedClient = OwnedTestClient(context, config.dbPath)
        defer(ownedClient::release)
        prepareStartExchange(context, server, config.dbPath)

        val client = ownedClient.open(config)
        // SQLiteOpenHelper can reopen a closed database, so retain the original handle.
        val originalConnection = ownedClient.database.readTransaction { it }
        val engineField = SynchroClient::class.java.getDeclaredField("syncEngine").apply { isAccessible = true }
        val engine = engineField.get(client) as SyncEngine

        // The cycle start stays queued, so close can cancel the cycle before its body runs.
        val heldStart = CompletableFuture<Pair<Job, Runnable>>()
        val heldStartReleased = AtomicBoolean(false)
        val heldStartDispatcher = object : CoroutineDispatcher() {
            override fun dispatch(context: CoroutineContext, block: Runnable) {
                if (!heldStart.complete(context.job to block)) Dispatchers.Default.dispatch(context, block)
            }
        }
        // The start runs on this thread. The cycle completes before this call returns only
        // when every child of the cycle is already complete.
        fun releaseHeldStart() {
            val start = heldStart.getNow(null) ?: return
            if (heldStartReleased.compareAndSet(false, true)) start.second.run()
        }
        val statuses = CopyOnWriteArrayList<SyncStatus>()
        val callerDispatcher = StandardTestDispatcher()
        val callerScope = CoroutineScope(callerDispatcher)
        defer {
            callerScope.cancel()
            callerDispatcher.scheduler.runCurrent()
        }
        // Registered last, so cleanup runs the held start before it waits for close.
        defer(::releaseHeldStart)

        runBlocking { client.start() }
        assertEquals("/sync/connect", server.takeRequest(2, TimeUnit.SECONDS)?.path)
        assertEquals("/sync/pull", server.takeRequest(2, TimeUnit.SECONDS)?.path)
        val ownedWork = observeEngineOwnedWork(engine, heldStartDispatcher)
        val registration = client.onStatusChange { statuses += it }
        defer(registration::cancel)

        var syncFailure: Throwable? = null
        val caller = callerScope.launch {
            syncFailure = runCatching { client.syncNow() }.exceptionOrNull()
        }
        callerDispatcher.scheduler.runCurrent()
        val cycle = requireNotNull(heldStart.getNow(null)) { "syncNow must dispatch its cycle start" }.first
        val cycleCancelled = CountDownLatch(1)
        // A child of the cycle observes its cancellation without starting the cycle body.
        // Its completion handler runs after the child detaches, so the cycle cannot wait for it.
        CoroutineScope(cycle + Dispatchers.Unconfined)
            .launch(start = CoroutineStart.UNDISPATCHED) { awaitCancellation() }
            .invokeOnCompletion { cycleCancelled.countDown() }

        val closing = ownedClient.startClose()
        assertTrue("close must cancel the cycle before its body starts", cycleCancelled.await(5, TimeUnit.SECONDS))
        assertTrue(cycle.isCancelled)
        assertFalse(cycle.isCompleted)
        assertThrows(TimeoutException::class.java) { closing.get(200, TimeUnit.MILLISECONDS) }
        assertTrue("SQLite must remain open while the cancelled cycle is incomplete", originalConnection.isOpen)
        releaseHeldStart()
        assertTrue("the cancelled start must complete the cycle without its body", cycle.isCompleted)
        closing.get(5, TimeUnit.SECONDS)

        assertFalse("close must close the original SQLite handle", originalConnection.isOpen)
        assertEquals(listOf<SyncStatus>(SyncStatus.Stopped), statuses.toList())
        assertEquals(SyncStatus.Stopped, client.getSyncStatus())
        assertEquals("the cancelled cycle must not reach the server", 2, server.requestCount)
        assertFalse("close must not require the external caller dispatcher", caller.isCompleted)
        runTest(callerDispatcher, timeout = 5.seconds) { caller.join() }
        assertTrue(syncFailure is CancellationException)
        assertEquals(emptyList<Throwable>(), ownedWork.uncaughtFailures.toList())
    }

    /**
     * D-03. A status callback runs inside sync work. An inline close must fail with the local
     * programmer error before it cancels that work or closes SQLite. This includes the stopped
     * status that an independent close delivers.
     */
    @Test
    fun closeInsideStatusCallbackFailsBeforeItClosesTheClient(): Unit = withCleanup { defer ->
        val server = MockWebServer()
        defer(server::shutdown)
        server.start()
        val context = ApplicationProvider.getApplicationContext<Context>()
        val config = SynchroConfig(
            dbPath = "synchro_client_callback_close_${UUID.randomUUID()}.sqlite",
            serverURL = server.url("/").toString().trimEnd('/'),
            authProvider = { "test-token" },
            clientID = "test-device",
            appVersion = "1.0.0",
            syncInterval = 999.0,
        )
        val ownedClient = OwnedTestClient(context, config.dbPath)
        defer(ownedClient::release)
        prepareStartExchange(context, server, config.dbPath)
        val client = ownedClient.open(config)
        // SQLiteOpenHelper can reopen a closed database, so retain the original handle.
        val originalConnection = ownedClient.database.readTransaction { it }
        val inlineCloses = CopyOnWriteArrayList<String>()
        val registration = client.onStatusChange { status ->
            val outcome = runCatching { client.close() }.fold({ "returned" }, { it::class.simpleName })
            inlineCloses += "${status.state.wireName}: $outcome, open=${originalConnection.isOpen}"
        }
        defer(registration::cancel)

        // The bound turns a missing guard into a failed start instead of a hang.
        runBlocking { withTimeout(30.seconds) { client.start() } }

        assertEquals(
            listOf(
                "connecting: IllegalStateException, open=true",
                "ready: IllegalStateException, open=true",
                "pulling: IllegalStateException, open=true",
                "ready: IllegalStateException, open=true",
            ),
            inlineCloses.toList(),
        )
        assertEquals(SyncStatus.Ready, client.getSyncStatus())
        assertTrue(originalConnection.isOpen)
        assertEquals(2, server.requestCount)

        ownedClient.startClose().get(5, TimeUnit.SECONDS)
        assertEquals("stopped: IllegalStateException, open=true", inlineCloses.last())
        assertFalse("the independent close must close the original SQLite handle", originalConnection.isOpen)
        assertEquals(SyncStatus.Stopped, client.getSyncStatus())
    }

    private fun prepareStartExchange(context: Context, server: MockWebServer, dbPath: String) {
        val preparedDatabase = SynchroDatabase.open(context, dbPath)
        try {
            installTestSchema(
                preparedDatabase,
                schemaVersion = 1,
                schemaHash = PROTOCOL_TEST_SCHEMA_HASH,
                tables = emptyList(),
            )
        } finally {
            preparedDatabase.close()
        }
        val scopeID = "caller-owned-scope"
        val emptyChecksum = Json.encodeToString(
            ChecksumObject.serializer(),
            protocolEmptyScopeChecksum(scopeID),
        )
        server.enqueue(
            MockResponse().setBody(
                """
                {
                    "server_time":"2026-01-01T12:00:00.000Z",
                    "protocol_version":3,
                    "client_generation":1,
                    "scope_set_version":1,
                    "schema":{"version":1,"hash":"$PROTOCOL_TEST_SCHEMA_HASH","action":"none"},
                    "scopes":{"add":[{"id":"$scopeID","cursor":"cursor-1"}],"remove":[]},
                    "scope_cursor_updates":{}
                }
                """.trimIndent(),
            ),
        )
        server.enqueue(
            MockResponse()
                .setBody(
                    """
                    {
                        "changes":[],
                        "scope_set_version":1,
                        "scope_cursors":{"$scopeID":"cursor-1"},
                        "scope_updates":{"add":[],"remove":[]},
                        "rebuild":[],
                        "has_more":false,
                        "checksums":{"$scopeID":$emptyChecksum}
                    }
                    """.trimIndent(),
                ),
        )
    }

    /**
     * Owns one client, its database file, and the thread that closes the client. [release] reaps that
     * thread before it closes and deletes the client database. It keeps the database while the thread
     * stays live.
     */
    private class OwnedTestClient(private val context: Context, private val dbPath: String) {
        private val closeExecutor = Executors.newSingleThreadExecutor { runnable ->
            Thread(runnable, "synchro-test-client-close").apply { isDaemon = true }
        }
        private var client: SynchroClient? = null
        private var close: Future<*>? = null
        lateinit var database: SynchroDatabase
            private set

        fun open(config: SynchroConfig): SynchroClient {
            val opened = SynchroClient(config, context)
            client = opened
            val databaseField = SynchroClient::class.java.getDeclaredField("database").apply { isAccessible = true }
            database = databaseField.get(opened) as SynchroDatabase
            return opened
        }

        fun startClose(): Future<*> {
            val opened = requireNotNull(client) { "no client is open" }
            return closeExecutor.submit(Runnable { opened.close() }).also { close = it }
        }

        fun release(): Unit = withCleanup { defer ->
            defer {
                check(closeExecutor.isTerminated) { "kept $dbPath because its close thread is still live" }
                if (::database.isInitialized) database.close()
                context.deleteDatabase(dbPath)
            }
            defer {
                close?.cancel(true)
                closeExecutor.shutdownNow()
                check(closeExecutor.awaitTermination(5, TimeUnit.SECONDS)) { "the client close thread did not terminate" }
            }
            if (client != null) (close ?: startClose()).get(5, TimeUnit.SECONDS)
        }
    }

    @Test
    fun testClosePermanentlyRejectsFutureSyncOperations() {
        val client = makeClient()
        client.close()

        assertThrows(SynchroError.NotStarted::class.java) {
            runBlocking { client.start() }
        }
        assertThrows(SynchroError.NotStarted::class.java) {
            runBlocking { client.syncNow() }
        }
    }

    @Test
    fun testCoreSQL() {
        val client = makeClient()

        client.createTable("local_notes", listOf(
            ColumnDef(name = "id", type = "TEXT", nullable = false, primaryKey = true),
            ColumnDef(name = "body", type = "TEXT"),
        ))

        val result = client.execute(
            "INSERT INTO local_notes (id, body) VALUES (?, ?)",
            arrayOf("n1", "hello")
        )
        assertEquals(1, result.rowsAffected)

        val rows = client.query("SELECT * FROM local_notes WHERE id = ?", arrayOf("n1"))
        assertEquals(1, rows.size)
        assertEquals("hello", rows[0]["body"])

        val one = client.queryOne("SELECT * FROM local_notes WHERE id = ?", arrayOf("n1"))
        assertNotNull(one)

        val nullResult = client.execute(
            "INSERT INTO local_notes (id, body) VALUES (?, ?)",
            arrayOf("n2", null)
        )
        assertEquals(1, nullResult.rowsAffected)

        val nullRows = client.query(
            "SELECT id FROM local_notes WHERE id = ? AND body IS ?",
            arrayOf("n2", null)
        )
        assertEquals(1, nullRows.size)

        client.close()
    }

    @Test
    fun testBatchExecution() {
        val client = makeClient()

        client.createTable("orders", listOf(
            ColumnDef(name = "id", type = "TEXT", nullable = false, primaryKey = true),
            ColumnDef(name = "value", type = "INTEGER"),
        ))

        val total = client.executeBatch(listOf(
            SQLStatement("INSERT INTO orders (id, value) VALUES (?, ?)", arrayOf<Any?>("a", 1)),
            SQLStatement("INSERT INTO orders (id, value) VALUES (?, ?)", arrayOf<Any?>("b", 2)),
            SQLStatement("INSERT INTO orders (id, value) VALUES (?, ?)", arrayOf("c", null)),
        ))
        assertEquals(3, total)

        val rows = client.query("SELECT COUNT(*) as cnt FROM orders")
        assertEquals(3L, rows[0]["cnt"])

        val nullRows = client.query("SELECT id FROM orders WHERE value IS ?", arrayOf(null))
        assertEquals("c", nullRows.first()["id"])

        client.close()
    }

    @Test
    fun testCreateIndex() {
        val client = makeClient()

        client.createTable("orders", listOf(
            ColumnDef(name = "id", type = "TEXT", nullable = false, primaryKey = true),
            ColumnDef(name = "category", type = "TEXT"),
        ))

        client.createIndex("orders", listOf("category"), unique = false)

        withInternalDatabase(client.path) { database ->
            val indexes = database.query("SELECT name FROM sqlite_master WHERE type='index' AND tbl_name='orders'")
            val names = indexes.map { it["name"] as String }
            assertTrue(names.contains("idx_orders_category"))
        }

        client.close()
    }

    @Test
    fun testOnChange() {
        val client = makeClient()

        client.createTable("events", listOf(
            ColumnDef(name = "id", type = "TEXT", nullable = false, primaryKey = true),
            ColumnDef(name = "name", type = "TEXT"),
        ))

        val latch = CountDownLatch(1)
        val cancellable = client.onChange(listOf("events")) {
            latch.countDown()
        }

        client.execute("INSERT INTO events (id, name) VALUES (?, ?)", arrayOf("e1", "test"))

        assertTrue(latch.await(2, TimeUnit.SECONDS))
        cancellable.cancel()
        client.close()
    }

    @Test
    fun testWatch() {
        val client = makeClient()

        client.createTable("counters", listOf(
            ColumnDef(name = "id", type = "TEXT", nullable = false, primaryKey = true),
            ColumnDef(name = "value", type = "INTEGER"),
        ))

        client.execute("INSERT INTO counters (id, value) VALUES (?, ?)", arrayOf<Any?>("c1", 0))

        val latch = CountDownLatch(2) // initial + after update
        val receivedRows = mutableListOf<List<Row>>()

        val cancellable = client.watch(
            "SELECT * FROM counters WHERE id = ?",
            arrayOf("c1"),
            listOf("counters")
        ) { rows ->
            receivedRows.add(rows)
            latch.countDown()
        }

        // Trigger an update
        Thread {
            Thread.sleep(300)
            client.execute("UPDATE counters SET value = ? WHERE id = ?", arrayOf<Any?>(42, "c1"))
        }.start()

        assertTrue(latch.await(3, TimeUnit.SECONDS))
        assertTrue(receivedRows.size >= 2)

        // Last callback should have the updated value
        val lastRows = receivedRows.last()
        if (lastRows.isNotEmpty()) {
            assertEquals(42L, lastRows[0]["value"])
        }

        cancellable.cancel()
        client.close()
    }

    @Test
    fun testWatchPreservesNullBindSlots() {
        val client = makeClient()

        client.createTable("nullable_counters", listOf(
            ColumnDef(name = "id", type = "TEXT", nullable = false, primaryKey = true),
            ColumnDef(name = "note", type = "TEXT"),
        ))

        client.execute(
            "INSERT INTO nullable_counters (id, note) VALUES (?, ?)",
            arrayOf("c1", null)
        )

        val latch = CountDownLatch(1)
        val cancellable = client.watch(
            "SELECT id FROM nullable_counters WHERE id = ? AND note IS ?",
            arrayOf("c1", null),
            listOf("nullable_counters")
        ) { rows ->
            if (rows.firstOrNull()?.get("id") == "c1") {
                latch.countDown()
            }
        }

        assertTrue(latch.await(2, TimeUnit.SECONDS))
        cancellable.cancel()
        client.close()
    }

    // MARK: - Schema

    @Test
    fun testAlterTable() {
        val client = makeClient()

        client.createTable("people", listOf(
            ColumnDef(name = "id", type = "TEXT", nullable = false, primaryKey = true),
            ColumnDef(name = "name", type = "TEXT"),
        ))

        client.alterTable("people", listOf(
            ColumnDef(name = "age", type = "INTEGER"),
        ))

        client.execute("INSERT INTO people (id, name, age) VALUES (?, ?, ?)", arrayOf<Any?>("p1", "Alice", 30))
        val row = client.queryOne("SELECT age FROM people WHERE id = ?", arrayOf("p1"))
        assertEquals(30L, row?.get("age"))

        client.close()
    }

    @Test
    fun testTransactions() {
        val client = makeClient()

        client.createTable("txtest", listOf(
            ColumnDef(name = "id", type = "TEXT", nullable = false, primaryKey = true),
            ColumnDef(name = "val", type = "TEXT"),
        ))

        // Write transaction
        val written = client.transaction { transaction ->
            transaction.execute("INSERT INTO txtest (id, val) VALUES (?, ?)", arrayOf("t1", "hello"))
                .rowsAffected
        }
        assertEquals(1, written)

        // Read transaction
        val value = client.readTransaction { transaction ->
            transaction.queryOne("SELECT val FROM txtest WHERE id = ?", arrayOf("t1"))?.get("val")
        }
        assertEquals("hello", value)

        client.close()
    }

    @Test
    fun testMetaTablesInitialized() {
        val client = makeClient()

        assertThrows(IllegalArgumentException::class.java) {
            client.queryOne("SELECT value FROM _synchro_meta WHERE key = 'sync_lock'")
        }

        client.close()
    }

    @Test
    fun testReopenPreservesCurrentScopeState() {
        val context = ApplicationProvider.getApplicationContext<Context>()
        val dbName = "synchro_scope_preserve_${UUID.randomUUID()}.sqlite"

        val db = SynchroDatabase.open(context, dbName)
        db.writeTransaction { rawDb ->
            rawDb.execSQL(
                """
                INSERT INTO _synchro_scopes (scope_id, cursor, checksum, generation, local_checksum)
                VALUES (?, ?, ?, ?, ?)
                """.trimIndent(),
                arrayOf("global", "opaque_cursor_token", "7", "0", "7")
            )
            rawDb.execSQL(
                """
                INSERT INTO _synchro_scope_rows (scope_id, table_name, record_id, checksum, generation)
                VALUES (?, ?, ?, ?, ?)
                """.trimIndent(),
                arrayOf("global", "categories", "seed-category", "7", "0")
            )
        }
        db.close()

        val reopened = SynchroDatabase.open(context, dbName)
        try {
            val scope = reopened.readTransaction { rawDb ->
                SynchroMeta.getScope(rawDb, "global")
            }
            assertEquals("opaque_cursor_token", scope?.cursor)
            assertEquals("7", scope?.checksum)
            assertEquals(0L, scope?.generation)
            assertEquals(scope?.checksum, scope?.localChecksum)

            val scopeRows = reopened.readTransaction { rawDb ->
                SynchroMeta.getScopeRows(rawDb, "global")
            }
            assertEquals(listOf("categories" to "seed-category"), scopeRows)
        } finally {
            reopened.close()
        }
    }

    @Test
    fun testSyncCommitsNotifyWatchersAndObserversWithoutPendingChangesWakeup() {
        val context = ApplicationProvider.getApplicationContext<Context>()
        val dbName = "sync_notify_${UUID.randomUUID()}.sqlite"
        val db = SynchroDatabase.open(context, dbName)
        try {
            val table = LocalSchemaTable(
                tableID = "table-orders",
                relationID = "relation-orders",
                tableName = "orders",
                primaryKeyFieldID = "field-id",
                primaryKey = listOf("id"),
                updatedAtColumn = "updated_at",
                deletedAtColumn = "deleted_at",
                columns = listOf(
                    LocalSchemaColumn("field-id", "id", "string", nullable = false, writable = false, isPrimaryKey = true),
                    LocalSchemaColumn("field-title", "title", "string", nullable = true, writable = true, isPrimaryKey = false),
                    LocalSchemaColumn("field-updated-at", "updated_at", "datetime", nullable = false, writable = false, isPrimaryKey = false),
                    LocalSchemaColumn("field-deleted-at", "deleted_at", "datetime", nullable = true, writable = false, isPrimaryKey = false),
                ),
            )
            installTestSchema(db, 1L, PROTOCOL_TEST_SCHEMA_HASH, listOf(table))
            db.writeTransaction { conn ->
                SynchroMeta.upsertScope(conn, "orders:u1", cursor = "c0", checksum = null)
            }

            val pendingNotifications = java.util.concurrent.atomic.AtomicInteger(0)
            val pendingSub = db.onChange(listOf("_synchro_pending_changes")) {
                pendingNotifications.incrementAndGet()
            }
            val watchSnapshots = java.util.concurrent.CopyOnWriteArrayList<List<Row>>()
            val watchSub = db.watch("SELECT id, title FROM orders ORDER BY id", null, listOf("ORDERS")) { rows ->
                watchSnapshots += rows
            }

            // Initial snapshot delivered immediately (empty).
            assertEquals(1, watchSnapshots.size)
            assertTrue(watchSnapshots[0].isEmpty())

            // Sync pull upsert must fire watch without any local application write.
            val pullProcessor = PullProcessor(db)
            val row = kotlinx.serialization.json.buildJsonObject {
                put("field-id", kotlinx.serialization.json.JsonPrimitive("o1"))
                put("field-title", kotlinx.serialization.json.JsonPrimitive("from-sync"))
                put("field-updated-at", kotlinx.serialization.json.JsonPrimitive("2026-01-01T00:00:00.000000Z"))
                put("field-deleted-at", kotlinx.serialization.json.JsonNull)
            }
            val pk = kotlinx.serialization.json.buildJsonObject {
                put("field-id", kotlinx.serialization.json.JsonPrimitive("o1"))
            }
            val checksum = Integrity.rowDigest(PROTOCOL_TEST_SCHEMA_HASH, table, pk, row, "v1").checksum
            pullProcessor.applyScopeChanges(
                changes = listOf(
                    ChangeRecord(
                        scope = "orders:u1",
                        table = table.tableID,
                        op = Operation.UPSERT,
                        pk = pk,
                        row = row,
                        rowChecksum = checksum,
                        serverVersion = "v1",
                    ),
                ),
                syncedTables = listOf(table),
                scopeCursors = emptyMap(),
                checksums = null,
                schemaHash = PROTOCOL_TEST_SCHEMA_HASH,
            )

            fun awaitSnapshots(expected: Int) {
                val deadline = System.currentTimeMillis() + 3_000L
                while (synchronized(watchSnapshots) { watchSnapshots.size } < expected &&
                    System.currentTimeMillis() < deadline
                ) {
                    Thread.sleep(10)
                }
            }

            awaitSnapshots(2)
            assertEquals(2, watchSnapshots.size)
            assertEquals("from-sync", watchSnapshots.last().single()["title"])
            assertEquals(0, pendingNotifications.get())

            // Failed sync transaction must NOT fire observers.
            try {
                db.writeSyncLockedTransaction { conn ->
                    SynchroDatabase.recordTableChange(conn, "orders")
                    throw IllegalStateException("rollback")
                }
            } catch (_: IllegalStateException) {
            }
            Thread.sleep(50)
            assertEquals(2, watchSnapshots.size)

            // Scope removal must remove the orphaned row and notify observers.
            pullProcessor.removeScope("orders:u1", listOf(table))
            awaitSnapshots(3)
            assertEquals(3, watchSnapshots.size)
            assertTrue(watchSnapshots.last().isEmpty())
            assertEquals(0, pendingNotifications.get())

            // Cancellation must stop subsequent notifications.
            watchSub.cancel()
            pendingSub.cancel()
            db.writeSyncLockedTransaction { conn ->
                SynchroDatabase.recordTableChange(conn, "orders")
            }
            assertEquals(3, watchSnapshots.size)

            // Reentrant write inside watch() callback must coalesce without deadlocking or recursing.
            val reentrantSnapshots = java.util.concurrent.CopyOnWriteArrayList<Int>()
            var didWriteDuringInitial = false
            var didWriteDuringRefresh = false
            val reentrantSub = db.watch("SELECT id FROM orders", null, listOf("orders")) { rows ->
                reentrantSnapshots += rows.size
                if (!didWriteDuringInitial) {
                    didWriteDuringInitial = true
                    db.writeSyncLockedTransaction { conn ->
                        conn.execSQL(
                            "INSERT INTO orders (id, title, updated_at) VALUES ('r1', 'one', '2026-01-01T00:00:00.000000Z')",
                        )
                        SynchroDatabase.recordTableChange(conn, "orders")
                    }
                } else if (!didWriteDuringRefresh) {
                    didWriteDuringRefresh = true
                    db.writeSyncLockedTransaction { conn ->
                        conn.execSQL(
                            "INSERT INTO orders (id, title, updated_at) VALUES ('r2', 'two', '2026-01-01T00:00:00.000000Z')",
                        )
                        SynchroDatabase.recordTableChange(conn, "orders")
                    }
                }
            }
            val reentrantDeadline = System.currentTimeMillis() + 3_000L
            while (reentrantSnapshots.size < 3 && System.currentTimeMillis() < reentrantDeadline) {
                Thread.sleep(10)
            }
            assertEquals(listOf(0, 1, 2), reentrantSnapshots.toList())
            reentrantSub.cancel()
        } finally {
            db.close()
            context.deleteDatabase(dbName)
        }
    }
}
