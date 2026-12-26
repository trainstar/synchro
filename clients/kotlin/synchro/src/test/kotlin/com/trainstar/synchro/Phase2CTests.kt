package com.trainstar.synchro

import android.content.Context
import android.database.sqlite.SQLiteDatabase
import androidx.test.core.app.ApplicationProvider
import kotlinx.serialization.json.JsonPrimitive
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertThrows
import org.junit.Assert.assertTrue
import org.junit.Test
import org.junit.runner.RunWith
import org.robolectric.RobolectricTestRunner
import org.robolectric.annotation.Config
import java.io.File
import java.io.IOException
import java.io.StringReader
import java.util.UUID
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong

@RunWith(RobolectricTestRunner::class)
@Config(sdk = [34])
class Phase2CTests {
    private val context: Context
        get() = ApplicationProvider.getApplicationContext()

    private fun testDbPath(prefix: String): String =
        context.getDatabasePath("${prefix}_${UUID.randomUUID()}.sqlite").absolutePath

    private fun installMinimalSchema(db: SynchroDatabase): List<LocalSchemaTable> {
        val manifest = protocolOrdersSchemaManifest()
        val tables = manifest.localTables()
        installTestSchema(db, 1L, manifest.schemaHash, tables)
        return tables
    }

    @Test
    fun verifiedCleanDigestReusesCachedDigestOnIdlePullAndInvalidatesOnWriteOrAuditDue() {
        val db = SynchroDatabase.open(context, testDbPath("p2c_digest"))
        try {
            val tables = installMinimalSchema(db)
            val schemaHash = db.readTransaction { SynchroMeta.get(it, MetaKey.SCHEMA_HASH)!! }
            val fakeClock = AtomicLong(1_700_000_000_000L)
            val pullProcessor = PullProcessor(db, clockMs = { fakeClock.get() })

            db.writeTransaction { raw ->
                SynchroMeta.setInt64(raw, MetaKey.CLIENT_GENERATION, 1L)
                SynchroMeta.upsertScope(raw, "orders:u1", cursor = "c0", checksum = null, generation = 1L, localChecksum = "")
            }

            val emptyChecksum = db.readTransaction { raw ->
                pullProcessor.computeScopeChecksum(raw, "orders:u1", schemaHash, tables.associateBy { it.tableName })
            }

            // 1. First terminal pull must perform a full scope digest computation.
            pullProcessor.applyScopeChanges(
                changes = emptyList(),
                syncedTables = tables,
                scopeCursors = mapOf("orders:u1" to "c1"),
                checksums = mapOf("orders:u1" to emptyChecksum),
                schemaHash = schemaHash,
            )
            assertEquals(1L, pullProcessor.fullScopeChecksumComputations.get())

            // 2. Second healthy unchanged terminal pull reuses verified digest with ZERO full recomputation.
            pullProcessor.applyScopeChanges(
                changes = emptyList(),
                syncedTables = tables,
                scopeCursors = mapOf("orders:u1" to "c2"),
                checksums = mapOf("orders:u1" to emptyChecksum),
                schemaHash = schemaHash,
            )
            assertEquals(1L, pullProcessor.fullScopeChecksumComputations.get())
            assertEquals("c2", db.readTransaction { SynchroMeta.getScope(it, "orders:u1")?.cursor })

            // 3. Local application write bumps integrity_epoch and forces full recomputation on next pull.
            db.applicationExecute(
                "INSERT INTO orders (id, user_id, updated_at) VALUES (?, ?, ?)",
                arrayOf("o1", "u1", "2026-01-01T00:00:00.000000Z"),
            )
            pullProcessor.applyScopeChanges(
                changes = emptyList(),
                syncedTables = tables,
                scopeCursors = mapOf("orders:u1" to "c3"),
                checksums = mapOf("orders:u1" to emptyChecksum),
                schemaHash = schemaHash,
            )
            assertEquals(2L, pullProcessor.fullScopeChecksumComputations.get())

            // 4. Clock advance >= 24h forces mandatory periodic full audit.
            fakeClock.addAndGet(PullProcessor.FULL_AUDIT_INTERVAL_MS + 1_000L)
            pullProcessor.applyScopeChanges(
                changes = emptyList(),
                syncedTables = tables,
                scopeCursors = mapOf("orders:u1" to "c4"),
                checksums = mapOf("orders:u1" to emptyChecksum),
                schemaHash = schemaHash,
            )
            assertEquals(3L, pullProcessor.fullScopeChecksumComputations.get())

            // 5. Clock rollback forces mandatory full audit.
            fakeClock.addAndGet(-60_000L)
            pullProcessor.applyScopeChanges(
                changes = emptyList(),
                syncedTables = tables,
                scopeCursors = mapOf("orders:u1" to "c5"),
                checksums = mapOf("orders:u1" to emptyChecksum),
                schemaHash = schemaHash,
            )
            assertEquals(4L, pullProcessor.fullScopeChecksumComputations.get())
        } finally {
            db.close()
        }
    }

    @Test
    fun routineCompactionTakesOneCompleteLargeAtomicGroup() {
        val db = SynchroDatabase.open(context, testDbPath("large_group"))
        try {
            installMinimalSchema(db)
            val old = "2025-01-01T00:00:00.000000Z"
            val now = java.time.Instant.parse("2026-01-01T00:00:00Z").toEpochMilli()
            db.writeTransaction { raw ->
                val hash = SynchroMeta.get(raw, MetaKey.SCHEMA_HASH)!!
                for (i in 0..300) {
                    raw.execSQL(
                        """
                        INSERT INTO _synchro_pending_changes
                            (mutation_id, table_id, table_name, record_id, pk_field_id, pk_logical_type,
                             operation, authored_schema_version, authored_schema_hash, client_version,
                             lifecycle_state, source_kind, atomic_group_id, created_at, updated_at)
                        VALUES (?, 't1', 'orders', ?, 'f_id', 'string', 'insert', 1, ?, ?,
                                'accepted', 'capture', ?, ?, ?)
                        """.trimIndent(),
                        arrayOf("m$i", "r$i", hash, old, if (i == 0) null else "group", old, old),
                    )
                }
            }
            val result = db.writeTransaction { LedgerCompactor.compactEligibleHistory(it, nowMs = now) }
            assertEquals(300, result.compactedMutations)
            assertEquals(listOf("m0"), db.query("SELECT mutation_id FROM _synchro_pending_changes").map { it["mutation_id"] })
        } finally {
            db.close()
        }
    }

    @Test
    fun uppercaseUpdateNotifiesPendingMutationObserver() {
        val db = SynchroDatabase.open(context, testDbPath("uppercase_update"))
        try {
            installMinimalSchema(db)
            db.applicationExecute("INSERT INTO orders (id, user_id, updated_at) VALUES ('o1', 'u1', '2026-01-01T00:00:00.000000Z')")
            val notifications = AtomicInteger()
            val observer = db.onChange(listOf("_synchro_pending_changes")) { notifications.incrementAndGet() }
            try {
                db.applicationExecute("UPDATE ORDERS SET ship_address = 'new address' WHERE id = 'o1'")
                assertEquals(1, notifications.get())
                assertEquals(2, db.query("SELECT mutation_id FROM _synchro_pending_changes").size)
            } finally {
                observer.cancel()
            }
        } finally {
            db.close()
        }
    }

    @Test
    fun ledgerCompactorPrunesOldCompletedHistoryWhilePreservingDependenciesAndAtomicGroups() {
        val db = SynchroDatabase.open(context, testDbPath("p2c_compact"))
        try {
            installMinimalSchema(db)
            val oldTs = "2025-01-01T00:00:00.000000Z"
            val recentTs = "2026-12-20T00:00:00.000000Z"
            val nowMs = java.time.Instant.parse("2026-12-25T00:00:00Z").toEpochMilli()

            db.writeTransaction { raw ->
                val schemaHash = SynchroMeta.get(raw, MetaKey.SCHEMA_HASH)!!
                fun insertMut(
                    id: String,
                    state: String,
                    ts: String,
                    dep: String? = null,
                    group: String? = null,
                    batch: String? = null,
                ) {
                    raw.execSQL(
                        """
                        INSERT INTO _synchro_pending_changes
                            (mutation_id, table_id, table_name, record_id, pk_field_id, pk_logical_type,
                             operation, authored_schema_version, authored_schema_hash, client_version,
                             lifecycle_state, source_kind, depends_on_mutation_id, sealed_batch_id,
                             sealed_ordinal, atomic_group_id, created_at, updated_at)
                        VALUES (?, 't1', 'orders', ?, 'f_id', 'string', 'insert', 1, ?, ?, ?, 'capture', ?, ?, ?, ?, ?, ?)
                        """.trimIndent(),
                        arrayOf<Any?>(id, id, schemaHash, ts, state, dep, batch, if (batch != null) 0 else null, group, ts, ts),
                    )
                }

                raw.execSQL(
                    """
                    INSERT INTO _synchro_push_batches (batch_id, request_json, pending_json, schema_json, state, created_at, completed_at)
                    VALUES ('b-old', '{}', '[]', '{}', 'completed', ?, ?)
                    """.trimIndent(),
                    arrayOf(oldTs, oldTs),
                )
                // Eligible old accepted mutation in old completed batch.
                insertMut("m-old-accepted", "accepted", oldTs, batch = "b-old")
                // Old accepted mutation referenced by an active captured dependent -> MUST SURVIVE.
                insertMut("m-dep-parent", "accepted", oldTs)
                insertMut("m-dep-child", "captured", recentTs, dep = "m-dep-parent")
                // Old accepted member of atomic group with one surviving blocked member -> WHOLE GROUP MUST SURVIVE.
                insertMut("m-grp-1", "accepted", oldTs, group = "grp-keep")
                insertMut("m-grp-2", "blocked_by_predecessor", oldTs, group = "grp-keep")
                // Recent accepted mutation within retention -> MUST SURVIVE.
                insertMut("m-recent", "accepted", recentTs)

                // Unreferenced obsolete schema archive -> COMPACTED.
                raw.execSQL(
                    """
                    INSERT INTO _synchro_schema_archives (schema_version, schema_hash, manifest_json, created_at)
                    VALUES (99, 'ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff', '{}', ?)
                    """.trimIndent(),
                    arrayOf(oldTs),
                )
            }

            val result = db.writeTransaction { raw ->
                LedgerCompactor.compactEligibleHistory(raw, nowMs = nowMs)
            }
            assertEquals(1, result.compactedMutations)
            assertEquals(1, result.compactedBatches)
            assertEquals(1, result.compactedSchemaArchives)

            val remainingIDs = db.readTransaction { raw ->
                val ids = mutableSetOf<String>()
                raw.rawQuery("SELECT mutation_id FROM _synchro_pending_changes", null).use { c ->
                    while (c.moveToNext()) ids += c.getString(0)
                }
                ids
            }
            assertFalse("m-old-accepted" in remainingIDs)
            assertTrue("m-dep-parent" in remainingIDs)
            assertTrue("m-dep-child" in remainingIDs)
            assertTrue("m-grp-1" in remainingIDs)
            assertTrue("m-grp-2" in remainingIDs)
            assertTrue("m-recent" in remainingIDs)

            val summary = ChangeTracker(db).pendingChangeSummary()
            assertEquals(1, summary.sendable)
            assertEquals(1, summary.blocked)
            assertEquals(2, summary.unresolved)
            assertEquals(3, summary.terminal)
        } finally {
            db.close()
        }
    }

    @Test
    fun watchDispatchesOffWriterDeduplicatesIdenticalRowsAndIsolatesErrors() {
        val db = SynchroDatabase.open(context, testDbPath("p2c_watch"))
        try {
            db.createLocalOnlyTable(
                "notes",
                listOf(
                    ColumnDef("id", "TEXT", nullable = false, primaryKey = true),
                    ColumnDef("title", "TEXT", nullable = false),
                ),
            )
            db.applicationExecute("INSERT INTO notes (id, title) VALUES ('1', 'hello')")

            val deliveries = AtomicInteger(0)
            val secondDelivery = CountDownLatch(1)
            val handle = db.watch(
                sql = "SELECT id, title FROM notes ORDER BY id",
                tables = listOf("notes"),
            ) { rows ->
                val count = deliveries.incrementAndGet()
                if (count == 2) {
                    assertEquals(2, rows.size)
                    secondDelivery.countDown()
                }
            }
            try {
                assertEquals(1, deliveries.get())
                // No-op update producing identical query result should be deduplicated.
                db.applicationExecute("UPDATE notes SET title = 'hello' WHERE id = '1'")
                Thread.sleep(50)
                assertEquals(1, deliveries.get())

                // Real change delivers asynchronously on observer thread.
                db.applicationExecute("INSERT INTO notes (id, title) VALUES ('2', 'world')")
                assertTrue(secondDelivery.await(3, TimeUnit.SECONDS))
            } finally {
                handle.cancel()
            }
        } finally {
            db.close()
        }
    }

    @Test
    fun accountBindingRejectsMismatchedAccountBeforeExposingApplicationSql() {
        val path = testDbPath("p2c_account")
        val clientA = SynchroClient(
            SynchroConfig(
                dbPath = path,
                serverURL = "https://sync.example.com",
                authProvider = { "tok" },
                clientID = "device-1",
                appVersion = "1.0.0",
                accountID = "user-A",
            ),
            context,
        )
        clientA.createTable("local_notes", listOf(ColumnDef("id", "TEXT", nullable = false, primaryKey = true)))
        clientA.close()

        // Opening the same database path for user-B must fail immediately in constructor before SQL access.
        assertThrows(SynchroError.InvalidResponse::class.java) {
            SynchroClient(
                SynchroConfig(
                    dbPath = path,
                    serverURL = "https://sync.example.com",
                    authProvider = { "tok" },
                    clientID = "device-1",
                    appVersion = "1.0.0",
                    accountID = "user-B",
                ),
                context,
            )
        }
    }

    @Test
    fun sseFrameParserHandlesCrlfHeartbeatsMultipleEventsAndLineBounds() {
        val hints = mutableListOf<LiveEventHint>()
        val heartbeats = AtomicInteger(0)
        val stream = ": heartbeat\r\n" +
            "event: invalidate\r\n\r\n" +
            "event: ready\r\ndata: {}\r\n\r\n" +
            "event: invalidate\ndata: {}\n\n" +
            "event: unknown\ndata: {}\n\n" +
            "event: reauth\ndata: {}\r\n\r\n"

        SseFrameParser.parseEvents(
            reader = StringReader(stream),
            onHint = { hints += it },
            onHeartbeat = { heartbeats.incrementAndGet() },
        )

        assertEquals(1, heartbeats.get())
        assertEquals(listOf(LiveEventHint.READY, LiveEventHint.INVALIDATE, LiveEventHint.REAUTH), hints)

        // Supplementary Unicode characters (4 UTF-8 bytes per surrogate pair) under MAX_LINE_BYTES must parse.
        val emojiLine = "data: " + "\uD83D\uDE00".repeat(3500) + "\n\n" // 6 + 14,000 = 14,006 bytes < 16,384
        SseFrameParser.parseEvents(StringReader("event: invalidate\n$emojiLine"), onHint = { hints += it })
        assertEquals(4, hints.size)

        val oversized = "data: " + "x".repeat(SseFrameParser.MAX_LINE_BYTES + 16) + "\n\n"
        assertThrows(IOException::class.java) {
            SseFrameParser.parseEvents(StringReader(oversized), onHint = {})
        }
    }

    @Test
    fun ledgerCompactorDoesNotStarveDependencyChainsUnderSmallCap() {
        val db = SynchroDatabase.open(context, testDbPath("p2c_chain"))
        try {
            installMinimalSchema(db)
            val oldTs = "2025-01-01T00:00:00.000000Z"
            val nowMs = java.time.Instant.parse("2026-12-25T00:00:00Z").toEpochMilli()

            db.writeTransaction { raw ->
                val schemaHash = SynchroMeta.get(raw, MetaKey.SCHEMA_HASH)!!
                fun insertAccepted(id: String, dep: String? = null) {
                    raw.execSQL(
                        """
                        INSERT INTO _synchro_pending_changes
                            (mutation_id, table_id, table_name, record_id, pk_field_id, pk_logical_type,
                             operation, authored_schema_version, authored_schema_hash, client_version,
                             lifecycle_state, source_kind, depends_on_mutation_id, created_at, updated_at)
                        VALUES (?, 't1', 'orders', 'r1', 'f_id', 'string', 'update', 1, ?, ?, 'accepted', 'capture', ?, ?, ?)
                        """.trimIndent(),
                        arrayOf<Any?>(id, schemaHash, oldTs, dep, oldTs, oldTs),
                    )
                }
                insertAccepted("m1")
                insertAccepted("m2", dep = "m1")
            }

            // Cap of 1 must compact leaf m2 first, then m1 on the second run.
            val first = db.writeTransaction { LedgerCompactor.compactEligibleHistory(it, maxMutations = 1, nowMs = nowMs) }
            assertEquals(1, first.compactedMutations)
            val second = db.writeTransaction { LedgerCompactor.compactEligibleHistory(it, maxMutations = 1, nowMs = nowMs) }
            assertEquals(1, second.compactedMutations)
        } finally {
            db.close()
        }
    }

    @Test
    fun ledgerCompactorDoesNotStarveOlderEligibleHistoryBehindRetainedPrefix() {
        val db = SynchroDatabase.open(context, testDbPath("p2c_starve"))
        try {
            installMinimalSchema(db)
            val oldTs = "2025-01-01T00:00:00.000000Z"
            val recentTs = "2026-12-20T00:00:00.000000Z"
            val nowMs = java.time.Instant.parse("2026-12-25T00:00:00Z").toEpochMilli()

            db.writeTransaction { raw ->
                val schemaHash = SynchroMeta.get(raw, MetaKey.SCHEMA_HASH)!!
                fun insertMut(id: String, state: String, ts: String, dep: String? = null) {
                    raw.execSQL(
                        """
                        INSERT INTO _synchro_pending_changes
                            (mutation_id, table_id, table_name, record_id, pk_field_id, pk_logical_type,
                             operation, authored_schema_version, authored_schema_hash, client_version,
                             lifecycle_state, source_kind, depends_on_mutation_id, created_at, updated_at)
                        VALUES (?, 't1', 'orders', ?, 'f_id', 'string', 'update', 1, ?, ?, ?, 'capture', ?, ?, ?)
                        """.trimIndent(),
                        arrayOf<Any?>(id, id, schemaHash, ts, state, dep, ts, ts),
                    )
                }
                // Oldest mutation is independently eligible for compaction.
                insertMut("m-old-eligible", "accepted", oldTs)
                // Five newer accepted mutations exceed candidateWindow (maxMutations*4 = 4),
                // and every one is retained by an active unsealed dependent.
                for (i in 1..5) {
                    insertMut("m-retained-$i", "accepted", oldTs)
                    insertMut("m-active-$i", "captured", recentTs, dep = "m-retained-$i")
                }
            }

            val result = db.writeTransaction {
                LedgerCompactor.compactEligibleHistory(it, maxMutations = 1, nowMs = nowMs)
            }
            assertEquals(1, result.compactedMutations)
            val stillPresent = db.readTransaction { raw ->
                raw.rawQuery(
                    "SELECT COUNT(*) FROM _synchro_pending_changes WHERE mutation_id = 'm-old-eligible'",
                    null,
                ).use { c -> if (c.moveToFirst()) c.getInt(0) else 0 }
            }
            assertEquals(0, stillPresent)
        } finally {
            db.close()
        }
    }
}
