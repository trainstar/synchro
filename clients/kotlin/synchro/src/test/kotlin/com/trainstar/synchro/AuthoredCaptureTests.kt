package com.trainstar.synchro

import android.content.Context
import androidx.test.core.app.ApplicationProvider
import java.util.UUID
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertNull
import org.junit.Assert.assertThrows
import org.junit.Assert.assertTrue
import org.junit.Test
import org.junit.runner.RunWith
import org.robolectric.RobolectricTestRunner
import org.robolectric.annotation.Config

@RunWith(RobolectricTestRunner::class)
@Config(sdk = [28])
class AuthoredCaptureTests {
    private val context = ApplicationProvider.getApplicationContext<Context>()

    @Test
    fun omittedDefaultRemainsAbsentFromTheCapturedInsert() {
        val databaseName = databaseName()
        val client = clientWithSchema(databaseName)
        try {
            client.authoredWriteTransaction(
                tableName = authoredTable.tableName,
                operation = Operation.INSERT,
                columnNames = listOf("body"),
            ) { transaction ->
                transaction.execute(
                    "INSERT INTO authored_rows (id, body, updated_at) VALUES (?, ?, ?)",
                    arrayOf("row-1", "authored", "2026-01-01T00:00:00.000000Z"),
                )
            }

            assertEquals("default", query(databaseName, "SELECT default_value FROM authored_rows")
                .single().getValue("default_value"))
            assertLedger(
                databaseName,
                expectedOperations = listOf("insert"),
                expectedFields = listOf(listOf("field-body")),
            )
        } finally {
            client.close()
            context.deleteDatabase(databaseName)
        }
    }

    @Test
    fun ordinaryWritesCaptureOnlyStatementColumns() {
        val databaseName = databaseName()
        val client = clientWithSchema(databaseName)
        try {
            client.execute(
                "INSERT INTO authored_rows (id, body, updated_at) VALUES (?, ?, ?)",
                arrayOf("row-1", "before", "2026-01-01T00:00:00.000000Z"),
            )
            client.execute(
                "UPDATE authored_rows SET support_value = ?, updated_at = ? WHERE id = ?",
                arrayOf("runtime-support", "2026-01-02T00:00:00.000000Z", "row-1"),
            )

            assertLedger(
                databaseName,
                expectedOperations = listOf("insert", "update"),
                expectedFields = listOf(listOf("field-body"), listOf("field-support")),
            )
        } finally {
            client.close()
            context.deleteDatabase(databaseName)
        }
    }

    @Test
    fun explicitDefaultValuedWriteRemainsAuthored() {
        val databaseName = databaseName()
        val client = clientWithSchema(databaseName)
        try {
            client.authoredWriteTransaction(
                tableName = authoredTable.tableName,
                operation = Operation.INSERT,
                columnNames = listOf("default_value"),
            ) { transaction ->
                transaction.execute(
                    "INSERT INTO authored_rows (id, default_value, updated_at) VALUES (?, ?, ?)",
                    arrayOf("row-1", "default", "2026-01-01T00:00:00.000000Z"),
                )
            }

            assertEquals("default", query(databaseName, "SELECT default_value FROM authored_rows")
                .single().getValue("default_value"))
            assertLedger(
                databaseName,
                expectedOperations = listOf("insert"),
                expectedFields = listOf(listOf("field-default")),
            )
        } finally {
            client.close()
            context.deleteDatabase(databaseName)
        }
    }

    @Test
    fun supportColumnInjectionRemainsAbsentFromTheCapturedInsert() {
        val databaseName = databaseName()
        val client = clientWithSchema(databaseName)
        try {
            client.authoredWriteTransaction(
                tableName = authoredTable.tableName,
                operation = Operation.INSERT,
                columnNames = listOf("body"),
            ) { transaction ->
                transaction.execute(
                    "INSERT INTO authored_rows (id, body, support_value, updated_at) VALUES (?, ?, ?, ?)",
                    arrayOf("row-1", "authored", "runtime-support", "2026-01-01T00:00:00.000000Z"),
                )
            }

            assertEquals("runtime-support", query(databaseName, "SELECT support_value FROM authored_rows")
                .single().getValue("support_value"))
            assertLedger(
                databaseName,
                expectedOperations = listOf("insert"),
                expectedFields = listOf(listOf("field-body")),
            )
        } finally {
            client.close()
            context.deleteDatabase(databaseName)
        }
    }

    @Test
    fun updateCapturesOnlyChangedAuthoredColumns() {
        val databaseName = databaseName()
        val client = clientWithSchema(databaseName)
        try {
            client.authoredWriteTransaction(
                tableName = authoredTable.tableName,
                operation = Operation.INSERT,
                columnNames = listOf("body"),
            ) { transaction ->
                transaction.execute(
                    "INSERT INTO authored_rows (id, body, updated_at) VALUES (?, ?, ?)",
                    arrayOf("row-1", "before", "2026-01-01T00:00:00.000000Z"),
                )
            }
            client.authoredWriteTransaction(
                tableName = authoredTable.tableName,
                operation = Operation.UPDATE,
                columnNames = listOf("body"),
            ) { transaction ->
                transaction.execute(
                    "UPDATE authored_rows SET body = ?, support_value = ? WHERE id = ?",
                    arrayOf("after", "runtime-support", "row-1"),
                )
            }

            assertLedger(
                databaseName,
                expectedOperations = listOf("insert", "update"),
                expectedFields = listOf(listOf("field-body"), listOf("field-body")),
            )

            client.authoredWriteTransaction(
                tableName = authoredTable.tableName,
                operation = Operation.UPDATE,
                columnNames = listOf("body"),
            ) { transaction ->
                transaction.execute(
                    "UPDATE authored_rows SET support_value = ? WHERE id = ?",
                    arrayOf("another-support", "row-1"),
                )
            }
            assertLedger(
                databaseName,
                expectedOperations = listOf("insert", "update"),
                expectedFields = listOf(listOf("field-body"), listOf("field-body")),
            )
        } finally {
            client.close()
            context.deleteDatabase(databaseName)
        }
    }

    /** D-01: an insert that authors only its key is a key-only create with no authored field. */
    @Test
    fun keyOnlyInsertCapturesAnInsertWithNoAuthoredField() {
        val databaseName = databaseName()
        val client = clientWithSchema(databaseName)
        try {
            client.authoredWriteTransaction(
                tableName = authoredTable.tableName,
                operation = Operation.INSERT,
                columnNames = listOf("id"),
            ) { transaction ->
                transaction.execute(
                    "INSERT INTO authored_rows (id, updated_at) VALUES (?, ?)",
                    arrayOf("row-1", "2026-01-01T00:00:00.000000Z"),
                )
            }

            assertEquals(
                listOf(mapOf("body" to null, "default_value" to "default", "support_value" to "")),
                query(databaseName, "SELECT body, default_value, support_value FROM authored_rows WHERE id = 'row-1'"),
            )
            assertLedger(
                databaseName,
                expectedOperations = listOf("insert"),
                expectedFields = listOf(emptyList()),
            )
        } finally {
            client.close()
            context.deleteDatabase(databaseName)
        }
    }

    /** An insert without its own capture context did not come through the SDK, so it aborts. */
    @Test
    fun insertWithoutItsOwnCaptureContextAborts() {
        val databaseName = databaseName()
        clientWithSchema(databaseName).close()
        try {
            val database = SynchroDatabase.open(context, databaseName)
            try {
                val failure = assertThrows(RuntimeException::class.java) {
                    database.writeTransaction { db ->
                        db.execSQL(
                            "INSERT INTO authored_rows (id, body, updated_at) VALUES (?, ?, ?)",
                            arrayOf("row-1", "unauthored", "2026-01-01T00:00:00.000000Z"),
                        )
                    }
                }
                assertTrue(
                    failure.toString(),
                    failure.toString().contains("synced insert has no authored capture context"),
                )
            } finally {
                database.close()
            }

            assertTrue(query(databaseName, "SELECT id FROM authored_rows").isEmpty())
            assertLedger(
                databaseName,
                expectedOperations = emptyList(),
                expectedFields = emptyList(),
            )
        } finally {
            context.deleteDatabase(databaseName)
        }
    }

    /**
     * An install from an earlier release keeps its earlier INSERT trigger. The
     * exact trigger check then rejects every application write until version
     * 15 regenerates the trigger. D-01.
     */
    @Test
    fun upgradeRegeneratesTheKeyOnlyInsertCapture() {
        val databaseName = databaseName()
        clientWithSchema(databaseName).close()
        val current = SQLiteSchema.generateCDCTriggers(authoredTable)
        val earlierGuard = "SELECT CASE WHEN NOT (EXISTS (SELECT 1 FROM _synchro_capture_context AS context " +
            "JOIN _synchro_capture_fields AS field ON field.statement_token = context.statement_token " +
            "WHERE context.singleton = 1 AND context.table_name = 'authored_rows' " +
            "AND field.column_name IN ('body', 'default_value', 'support_value'))) " +
            "THEN RAISE(ABORT, 'synced insert has no authored writable fields') END;"
        // The earlier trigger also aborted an insert that authored no writable field.
        val earlier = current.map { statement ->
            if (statement.contains("AFTER INSERT ON")) statement.replaceFirst("BEGIN", "BEGIN $earlierGuard") else statement
        }
        assertTrue(earlier != current)
        val path = context.getDatabasePath(databaseName).absolutePath
        android.database.sqlite.SQLiteDatabase.openDatabase(
            path,
            null,
            android.database.sqlite.SQLiteDatabase.OPEN_READWRITE,
        ).use { legacy ->
            earlier.forEach(legacy::execSQL)
            legacy.execSQL("PRAGMA user_version = 14")
        }
        val client = SynchroClient(
            SynchroConfig(
                dbPath = databaseName,
                serverURL = "http://localhost:8080",
                authProvider = { "test-token" },
                clientID = "authored-capture-test",
                appVersion = "1.0.0",
            ),
            context,
        )
        try {
            client.authoredWriteTransaction(
                tableName = authoredTable.tableName,
                operation = Operation.INSERT,
                columnNames = listOf("id"),
            ) { transaction ->
                transaction.execute(
                    "INSERT INTO authored_rows (id, updated_at) VALUES (?, ?)",
                    arrayOf("after-upgrade", "2026-01-01T00:00:00.000000Z"),
                )
            }

            assertEquals(
                listOf(mapOf("sql" to current.single { it.contains("AFTER INSERT ON") }.trim())),
                query(databaseName, "SELECT sql FROM sqlite_master WHERE type = 'trigger' AND name = '_synchro_cdc_insert_authored_rows'")
                    .map { row -> mapOf("sql" to (row["sql"] as String).trim()) },
            )
            assertLedger(
                databaseName,
                expectedOperations = listOf("insert"),
                expectedFields = listOf(emptyList()),
            )
        } finally {
            client.close()
            context.deleteDatabase(databaseName)
        }
    }

    @Test
    fun storageClassValidationAndUnconditionalPrimaryKeyGuardRejectCorruptWrites() {
        val databaseName = databaseName()
        val typedTable = LocalSchemaTable(
            tableID = "table-typed-guard",
            relationID = "relation-typed-guard",
            tableName = "typed_guard",
            primaryKeyFieldID = "tg-id",
            primaryKey = listOf("id"),
            updatedAtColumn = "updated_at",
            deletedAtColumn = "deleted_at",
            columns = listOf(
                LocalSchemaColumn("tg-id", "id", "int", nullable = false, writable = false, isPrimaryKey = true),
                LocalSchemaColumn("tg-qty", "quantity", "int", nullable = true, writable = true, isPrimaryKey = false),
                LocalSchemaColumn("tg-flag", "flag", "boolean", nullable = true, writable = true, isPrimaryKey = false),
                LocalSchemaColumn("tg-label", "label", "string", nullable = true, writable = true, isPrimaryKey = false),
                LocalSchemaColumn("tg-blob", "payload", "bytes", nullable = true, writable = true, isPrimaryKey = false),
                LocalSchemaColumn("tg-updated", "updated_at", "datetime", nullable = false, writable = false, isPrimaryKey = false),
                LocalSchemaColumn("tg-deleted", "deleted_at", "datetime", nullable = true, writable = false, isPrimaryKey = false),
            ),
        )
        val client = clientWithSchema(databaseName, listOf(typedTable))
        try {
            // Fractional REAL in integer-affinity column must abort before ledger insert.
            assertThrows(Exception::class.java) {
                client.authoredWriteTransaction("typed_guard", Operation.INSERT, listOf("id", "quantity")) { tx ->
                    tx.execute(
                        "INSERT INTO typed_guard (id, quantity, updated_at) VALUES (?, ?, ?)",
                        arrayOf<Any?>(1L, 1.5, "2026-01-01T00:00:00.000000Z"),
                    )
                }
            }
            // Out-of-range int32 must abort.
            assertThrows(Exception::class.java) {
                client.authoredWriteTransaction("typed_guard", Operation.INSERT, listOf("id", "quantity")) { tx ->
                    tx.execute(
                        "INSERT INTO typed_guard (id, quantity, updated_at) VALUES (?, ?, ?)",
                        arrayOf<Any?>(2L, 3_000_000_000L, "2026-01-01T00:00:00.000000Z"),
                    )
                }
            }
            // Invalid boolean (2) must abort.
            assertThrows(Exception::class.java) {
                client.authoredWriteTransaction("typed_guard", Operation.INSERT, listOf("id", "flag")) { tx ->
                    tx.execute(
                        "INSERT INTO typed_guard (id, flag, updated_at) VALUES (?, ?, ?)",
                        arrayOf<Any?>(3L, 2L, "2026-01-01T00:00:00.000000Z"),
                    )
                }
            }
            // BLOB in text column must abort.
            assertThrows(Exception::class.java) {
                client.authoredWriteTransaction("typed_guard", Operation.INSERT, listOf("id", "label")) { tx ->
                    tx.execute(
                        "INSERT INTO typed_guard (id, label, updated_at) VALUES (?, ?, ?)",
                        arrayOf<Any?>(4L, byteArrayOf(1, 2, 3), "2026-01-01T00:00:00.000000Z"),
                    )
                }
            }
            // Text in bytes (blob) column must abort.
            assertThrows(Exception::class.java) {
                client.authoredWriteTransaction("typed_guard", Operation.INSERT, listOf("id", "payload")) { tx ->
                    tx.execute(
                        "INSERT INTO typed_guard (id, payload, updated_at) VALUES (?, ?, ?)",
                        arrayOf<Any?>(5L, "not-a-blob", "2026-01-01T00:00:00.000000Z"),
                    )
                }
            }
            assertTrue(client.inspectRetainedMutations().isEmpty())

            // Valid row succeeds.
            client.authoredWriteTransaction("typed_guard", Operation.INSERT, listOf("id", "quantity", "flag", "label", "payload")) { tx ->
                tx.execute(
                    "INSERT INTO typed_guard (id, quantity, flag, label, payload, updated_at) VALUES (?, ?, ?, ?, ?, ?)",
                    arrayOf<Any?>(10L, 42L, 1L, "ok", byteArrayOf(0x0a, 0x0b), "2026-01-01T00:00:00.000000Z"),
                )
            }

            // Direct PK update and every rowid alias (rowid, _rowid_, oid) must abort unconditionally.
            for (alias in listOf("id", "rowid", "_rowid_", "oid")) {
                assertThrows(Exception::class.java) {
                    client.execute("UPDATE typed_guard SET $alias = 99 WHERE id = 10")
                }
            }
            assertEquals(10L, client.queryOne("SELECT id FROM typed_guard WHERE id = 10")?.get("id"))

            // No-op PK assignment combined with a valid writable column update succeeds.
            client.execute("UPDATE typed_guard SET id = 10, quantity = 43 WHERE id = 10")
            assertEquals(43L, client.queryOne("SELECT quantity FROM typed_guard WHERE id = 10")?.get("quantity"))

            // Corrupt ledger storage (fractional real injected directly into value_integer) must fail closed on read.
            val path = context.getDatabasePath(databaseName).absolutePath
            android.database.sqlite.SQLiteDatabase.openDatabase(
                path,
                null,
                android.database.sqlite.SQLiteDatabase.OPEN_READWRITE,
            ).use { raw ->
                raw.execSQL("UPDATE _synchro_mutation_values SET value_integer = 1.5 WHERE field_id = 'tg-qty'")
            }
            assertThrows(SynchroError.InvalidResponse::class.java) {
                client.inspectRetainedMutations()
            }
        } finally {
            client.close()
            context.deleteDatabase(databaseName)
        }
    }

    @Test
    fun discardBlockedMutationsCancelsConnectedChainReleasesProtectionAndSchedulesRefresh() {
        val databaseName = databaseName()
        val client = clientWithSchema(databaseName)
        try {
            // Seed a synced row with provenance in scope orders:u1, then simulate a terminal rejection
            // followed by two blocked descendants (including an atomic group).
            val db = SynchroDatabase.open(context, databaseName)
            try {
                db.writeSyncLockedTransaction { conn ->
                    conn.execSQL(
                        "INSERT INTO authored_rows (id, body, updated_at) VALUES (?, ?, ?)",
                        arrayOf("row-1", "stale-local", "2026-01-01T00:00:00.000000Z"),
                    )
                    SynchroMeta.upsertScope(conn, "scope:main", cursor = "cursor-live", checksum = null)
                    SynchroMeta.upsertScopeRow(conn, "scope:main", "authored_rows", "row-1", "a".repeat(64), 1L)
                    conn.execSQL(
                        """
                        INSERT INTO _synchro_pending_changes (
                            mutation_id, table_id, table_name, record_id, pk_field_id, pk_logical_type,
                            operation, authored_schema_version, authored_schema_hash, base_version,
                            client_version, lifecycle_state, source_kind, depends_on_mutation_id,
                            atomic_group_id, created_at, updated_at
                        ) VALUES
                            ('m-rej', 'table-authored-rows', 'authored_rows', 'row-1', 'field-id', 'string', 'update', 1, '$PROTOCOL_TEST_SCHEMA_HASH', 'v1', '2026-01-01T00:00:01.000000Z', 'rejected_terminal', 'capture', NULL, NULL, '2026-01-01T00:00:01.000000Z', '2026-01-01T00:00:01.000000Z'),
                            ('m-blk-1', 'table-authored-rows', 'authored_rows', 'row-1', 'field-id', 'string', 'update', 1, '$PROTOCOL_TEST_SCHEMA_HASH', NULL, '2026-01-01T00:00:02.000000Z', 'blocked_by_predecessor', 'capture', 'm-rej', 'grp-1', '2026-01-01T00:00:02.000000Z', '2026-01-01T00:00:02.000000Z'),
                            ('m-blk-2', 'table-authored-rows', 'authored_rows', 'row-2', 'field-id', 'string', 'insert', 1, '$PROTOCOL_TEST_SCHEMA_HASH', NULL, '2026-01-01T00:00:02.000000Z', 'blocked_by_predecessor', 'capture', NULL, 'grp-1', '2026-01-01T00:00:02.000000Z', '2026-01-01T00:00:02.000000Z')
                        """.trimIndent(),
                    )
                }

                // Inspection must expose atomicGroupID so caller can compute the full connected set.
                val retained = client.inspectRetainedMutations()
                assertEquals("grp-1", retained.single { it.mutationID == "m-blk-1" }.atomicGroupID)
                assertEquals("grp-1", retained.single { it.mutationID == "m-blk-2" }.atomicGroupID)

                // Empty, duplicate, incomplete, and terminal selections must fail closed without changing state.
                assertThrows(SynchroError.InvalidResponse::class.java) { client.discardBlockedMutations(emptyList()) }
                assertThrows(SynchroError.InvalidResponse::class.java) { client.discardBlockedMutations(listOf("m-blk-1", "m-blk-1")) }
                assertThrows(SynchroError.InvalidResponse::class.java) { client.discardBlockedMutations(listOf("m-blk-1")) }
                assertThrows(SynchroError.InvalidResponse::class.java) { client.discardBlockedMutations(listOf("m-rej")) }
                assertTrue(db.readTransaction { isApplicationRowProtected(it, "authored_rows", "row-1") })

                // Complete connected set succeeds atomically.
                client.discardBlockedMutations(listOf("m-blk-1", "m-blk-2"))

                val after = client.inspectRetainedMutations().associateBy { it.mutationID }
                assertEquals(LocalMutationStatus.CANCELLED_BEFORE_SEND, after.getValue("m-blk-1").status)
                assertEquals(LocalMutationStatus.CANCELLED_BEFORE_SEND, after.getValue("m-blk-2").status)
                assertEquals(after.getValue("m-blk-1").normalizedMutationID, after.getValue("m-blk-2").normalizedMutationID)
                assertNotNull(after.getValue("m-blk-1").normalizedMutationID)
                // Historical terminal predecessor stays retained but no longer protects stale row.
                assertEquals(LocalMutationStatus.SERVER_REJECTED, after.getValue("m-rej").status)
                assertFalse(db.readTransaction { isApplicationRowProtected(it, "authored_rows", "row-1") })
                // Stale local row removed and contributing scope invalidated for rebuild (preserving provenance).
                assertNull(client.queryOne("SELECT id FROM authored_rows WHERE id = ?", arrayOf("row-1")))
                val scope = db.readTransaction { SynchroMeta.getScope(it, "scope:main") }
                assertNull(scope?.cursor)
                assertEquals(1L, scope?.generation)
                assertTrue(db.readTransaction { SynchroMeta.hasScopeRows(it, "authored_rows", "row-1") })
            } finally {
                db.close()
            }
        } finally {
            client.close()
            context.deleteDatabase(databaseName)
        }
    }

    @Test
    fun discardBlockedMutationsRejectsUnrelatedOrDisconnectedAndSupportsExceedsPushLimitWithBackoffAndInflightGuard() {
        val databaseName = databaseName()
        val client = clientWithSchema(databaseName)
        try {
            val db = SynchroDatabase.open(context, databaseName)
            try {
                db.writeSyncLockedTransaction { conn ->
                    conn.execSQL(
                        "INSERT INTO authored_rows (id, body, updated_at) VALUES ('r-over', 'huge', '2026-01-01T00:00:00.000000Z')",
                    )
                    conn.execSQL(
                        "INSERT INTO authored_rows (id, body, updated_at) VALUES ('r-other', 'keep', '2026-01-01T00:00:00.000000Z')",
                    )
                    conn.execSQL(
                        "INSERT INTO authored_rows (id, body, updated_at) VALUES ('r-dis', 'keep-dis', '2026-01-01T00:00:00.000000Z')",
                    )
                    SynchroMeta.upsertScope(conn, "scope:main", cursor = "c1", checksum = null, generation = 2L, localChecksum = "")
                    SynchroMeta.upsertScopeRow(conn, "scope:main", "authored_rows", "r-over", "b".repeat(64), 2L)
                    conn.execSQL(
                        """
                        INSERT INTO _synchro_pending_changes (
                            mutation_id, table_id, table_name, record_id, pk_field_id, pk_logical_type,
                            operation, authored_schema_version, authored_schema_hash, base_version,
                            client_version, lifecycle_state, source_kind, depends_on_mutation_id,
                            atomic_group_id, created_at, updated_at
                        ) VALUES
                            ('m-over', 'table-authored-rows', 'authored_rows', 'r-over', 'field-id', 'string', 'update', 1, '$PROTOCOL_TEST_SCHEMA_HASH', 'v1', '2026-01-01T00:00:01.000000Z', 'exceeds_push_limit', 'capture', NULL, NULL, '2026-01-01T00:00:01.000000Z', '2026-01-01T00:00:01.000000Z'),
                            ('m-valid', 'table-authored-rows', 'authored_rows', 'r-other', 'field-id', 'string', 'insert', 1, '$PROTOCOL_TEST_SCHEMA_HASH', NULL, '2026-01-01T00:00:02.000000Z', 'captured', 'capture', NULL, NULL, '2026-01-01T00:00:02.000000Z', '2026-01-01T00:00:02.000000Z'),
                            ('m-dis', 'table-authored-rows', 'authored_rows', 'r-dis', 'field-id', 'string', 'update', 1, '$PROTOCOL_TEST_SCHEMA_HASH', NULL, '2026-01-01T00:00:03.000000Z', 'blocked_by_predecessor', 'capture', NULL, NULL, '2026-01-01T00:00:03.000000Z', '2026-01-01T00:00:03.000000Z')
                        """.trimIndent(),
                    )
                    // Seed durable pulling backoff targeting scope:main.
                    val pullReqJSON = """{"client_generation":1,"client_id":"c1","limit":100,"schema":{"hash":"$PROTOCOL_TEST_SCHEMA_HASH","version":1},"scope_set_version":1,"scopes":{"scope:main":{"cursor":"c1"}}}"""
                    conn.execSQL(
                        """
                        INSERT INTO _synchro_backoff (
                            singleton, resume_state, work_identity, retry_classification, attempt_count, next_retry_at_ms
                        ) VALUES (1, ?, ?, 'http_503', 1, 999999)
                        """.trimIndent(),
                        arrayOf<Any>(RetryOperation.PULLING, pullReqJSON),
                    )
                }

                // Mixed [oversized, valid captured] and disconnected [oversized, blocked] must both fail closed.
                assertThrows(SynchroError.InvalidResponse::class.java) {
                    client.discardBlockedMutations(listOf("m-over", "m-valid"))
                }
                assertThrows(SynchroError.InvalidResponse::class.java) {
                    client.discardBlockedMutations(listOf("m-over", "m-dis"))
                }
                assertTrue(db.readTransaction { isApplicationRowProtected(it, "authored_rows", "r-over") })
                assertNotNull(client.queryOne("SELECT id FROM authored_rows WHERE id = 'r-other'"))

                // Snapshot scope generation before discard to simulate an in-flight pull race.
                val preDiscardGenerations = mapOf("scope:main" to 2L)

                // Discarding standalone exceeds_push_limit succeeds, clears pulling backoff, and bumps generation.
                client.discardBlockedMutations(listOf("m-over"))
                assertFalse(db.readTransaction { isApplicationRowProtected(it, "authored_rows", "r-over") })
                assertNull(client.queryOne("SELECT id FROM authored_rows WHERE id = 'r-over'"))
                assertNotNull(client.queryOne("SELECT id FROM authored_rows WHERE id = 'r-other'"))
                assertNull(db.readTransaction { DurableBackoffStore.load(it) })
                assertEquals(3L, db.readTransaction { SynchroMeta.getScope(it, "scope:main")?.generation })

                // A stale in-flight pull response using the pre-discard generation must not clear the rebuild requirement.
                val pullProcessor = PullProcessor(db)
                pullProcessor.applyScopeChangesResolvingBackoff(
                    changes = emptyList(),
                    syncedTables = listOf(authoredTable),
                    scopeCursors = mapOf("scope:main" to "c2"),
                    checksums = null,
                    schemaHash = PROTOCOL_TEST_SCHEMA_HASH,
                    scopeUpdates = ScopeAssignmentDelta(emptyList(), emptyList()),
                    scopeSetVersion = 1L,
                    rebuildScopes = emptySet(),
                    requestJSON = """{"client_generation":1,"client_id":"c1","limit":100,"schema":{"hash":"$PROTOCOL_TEST_SCHEMA_HASH","version":1},"scope_set_version":1,"scopes":{"scope:main":{"cursor":"c1"}}}""",
                    expectedScopeGenerations = preDiscardGenerations,
                )
                assertNull(db.readTransaction { SynchroMeta.getScope(it, "scope:main")?.cursor })

                // Discarding an older exceeds_push_limit mutation after a newer accepted replacement
                // must preserve the newer authoritative row and version metadata.
                db.writeSyncLockedTransaction { conn ->
                    conn.execSQL(
                        "INSERT INTO authored_rows (id, body, updated_at) VALUES ('r-replaced', 'authoritative-v2', '2026-01-01T00:00:05.000000Z')",
                    )
                    SynchroMeta.upsertRowVersion(conn, "authored_rows", "r-replaced", "v2", null)
                    conn.execSQL(
                        """
                        INSERT INTO _synchro_pending_changes (
                            mutation_id, table_id, table_name, record_id, pk_field_id, pk_logical_type,
                            operation, authored_schema_version, authored_schema_hash, base_version,
                            client_version, lifecycle_state, source_kind, depends_on_mutation_id,
                            atomic_group_id, created_at, updated_at
                        ) VALUES
                            ('m-old-over', 'table-authored-rows', 'authored_rows', 'r-replaced', 'field-id', 'string', 'update', 1, '$PROTOCOL_TEST_SCHEMA_HASH', 'v1', '2026-01-01T00:00:04.000000Z', 'exceeds_push_limit', 'capture', NULL, NULL, '2026-01-01T00:00:04.000000Z', '2026-01-01T00:00:04.000000Z'),
                            ('m-new-acc', 'table-authored-rows', 'authored_rows', 'r-replaced', 'field-id', 'string', 'update', 1, '$PROTOCOL_TEST_SCHEMA_HASH', 'v1', '2026-01-01T00:00:05.000000Z', 'accepted', 'capture', NULL, NULL, '2026-01-01T00:00:05.000000Z', '2026-01-01T00:00:05.000000Z')
                        """.trimIndent(),
                    )
                }
                client.discardBlockedMutations(listOf("m-old-over"))
                assertEquals(
                    "authoritative-v2",
                    client.queryOne("SELECT body FROM authored_rows WHERE id = 'r-replaced'")?.get("body"),
                )
                assertEquals(
                    "v2",
                    db.readTransaction { SynchroMeta.getRowVersion(it, "authored_rows", "r-replaced") },
                )
            } finally {
                db.close()
            }
        } finally {
            client.close()
            context.deleteDatabase(databaseName)
        }
    }

    @Test
    fun triggerRejectsAuthoredNullForLogicallyRequiredColumnOnPhysicallyNullableSchema() {
        val databaseName = databaseName()
        val requiredTable = LocalSchemaTable(
            tableID = "table-req",
            relationID = "relation-req",
            tableName = "required_rows",
            primaryKeyFieldID = "field-id",
            updatedAtColumn = "updated_at",
            deletedAtColumn = "deleted_at",
            primaryKey = listOf("id"),
            columns = listOf(
                LocalSchemaColumn("field-id", "id", "string", nullable = false, writable = false, isPrimaryKey = true),
                LocalSchemaColumn("field-label", "label", "string", nullable = false, writable = true, isPrimaryKey = false),
                LocalSchemaColumn("field-updated-at", "updated_at", "datetime", nullable = false, writable = false, isPrimaryKey = false),
                LocalSchemaColumn("field-deleted-at", "deleted_at", "datetime", nullable = true, writable = false, isPrimaryKey = false),
            ),
        )
        val client = clientWithSchema(databaseName, listOf(requiredTable))
        try {
            // Simulate an additive migration where SQLite column lacks NOT NULL constraint even though manifest says nullable=false.
            val db = SynchroDatabase.open(context, databaseName)
            try {
                db.writeSyncLockedTransaction { conn ->
                    conn.execSQL("DROP TABLE required_rows")
                    conn.execSQL("CREATE TABLE required_rows (id TEXT PRIMARY KEY, label TEXT, updated_at TEXT NOT NULL, deleted_at TEXT)")
                    SQLiteSchema.generateCDCTriggers(requiredTable).forEach(conn::execSQL)
                }
            } finally {
                db.close()
            }
            assertThrows(android.database.SQLException::class.java) {
                client.authoredWriteTransaction("required_rows", Operation.INSERT, listOf("label")) { tx ->
                    tx.execute(
                        "INSERT INTO required_rows (id, label, updated_at) VALUES ('r1', NULL, '2026-01-01T00:00:00.000000Z')",
                    )
                }
            }
            assertNull(client.queryOne("SELECT id FROM required_rows WHERE id = 'r1'"))
        } finally {
            client.close()
            context.deleteDatabase(databaseName)
        }
    }

    @Test
    fun authoredContextRejectsAnotherTableBeforeChangingRows() {
        val databaseName = databaseName()
        val otherTable = authoredTable.copy(
            tableID = "table-other",
            relationID = "relation-other",
            tableName = "other_rows",
            primaryKeyFieldID = "other-field-id",
            columns = authoredTable.columns.map { it.copy(fieldID = "other-${it.fieldID}") },
        )
        val client = clientWithSchema(databaseName, listOf(authoredTable, otherTable))
        try {
            for (table in listOf("authored_rows", "other_rows")) {
                client.execute(
                    "INSERT INTO $table (id, body, updated_at) VALUES ('row-1', 'before', '2026-01-01T00:00:00.000000Z')",
                )
            }
            client.authoredWriteTransaction("authored_rows", Operation.UPDATE, listOf("body")) { transaction ->
                assertThrows(IllegalArgumentException::class.java) {
                    transaction.execute("UPDATE other_rows SET body = 'lost' WHERE id = 'row-1'")
                }
                assertEquals("before", transaction.queryOne("SELECT body FROM other_rows")?.get("body"))
                transaction.execute("UPDATE authored_rows SET body = 'captured' WHERE id = 'row-1'")
            }
            client.execute("UPDATE other_rows SET body = 'also captured' WHERE id = 'row-1'")
            assertLedger(
                databaseName,
                listOf("insert", "insert", "update", "update"),
                listOf(listOf("field-body"), listOf("other-field-body"), listOf("field-body"), listOf("other-field-body")),
            )
        } finally {
            client.close()
            context.deleteDatabase(databaseName)
        }
    }

    @Test
    fun authoredContextRejectsEveryDifferentOperationBeforeSql() {
        val databaseName = databaseName()
        val client = clientWithSchema(databaseName)
        try {
            client.execute(
                "INSERT INTO authored_rows (id, body, updated_at) VALUES ('row-1', 'before', '2026-01-01T00:00:00.000000Z')",
            )
            val statements = mapOf(
                Operation.INSERT to
                    "INSERT INTO authored_rows (id, body, updated_at) VALUES ('row-2', 'lost', '2026-01-01T00:00:00.000000Z')",
                Operation.UPDATE to "UPDATE authored_rows SET body = 'lost' WHERE id = 'row-1'",
                Operation.DELETE to "DELETE FROM authored_rows WHERE id = 'row-1'",
            )
            for (authoredOperation in statements.keys) {
                client.authoredWriteTransaction("authored_rows", authoredOperation, listOf("body")) { transaction ->
                    for ((operation, sql) in statements) {
                        if (operation != authoredOperation) {
                            assertThrows(IllegalArgumentException::class.java) { transaction.execute(sql) }
                        }
                    }
                    assertEquals(listOf("before"), transaction.query("SELECT body FROM authored_rows").map { it["body"] })
                    assertEquals(null, transaction.queryOne("SELECT deleted_at FROM authored_rows")?.get("deleted_at"))
                }
            }
            client.authoredWriteTransaction("authored_rows", Operation.DELETE, emptyList()) { transaction ->
                transaction.execute("DELETE FROM authored_rows WHERE id = 'row-1'")
            }
            assertTrue(client.queryOne("SELECT deleted_at FROM authored_rows")?.get("deleted_at") is String)
            assertLedger(databaseName, listOf("insert", "delete"), listOf(listOf("field-body"), emptyList()))
        } finally {
            client.close()
            context.deleteDatabase(databaseName)
        }
    }

    @Test
    fun authoredIdentifiersUseSchemaSpellingWithoutCapturingSupportColumns() {
        val databaseName = databaseName()
        val client = clientWithSchema(databaseName)
        try {
            client.authoredWriteTransaction("AUTHORED_ROWS", "INSERT", listOf("BODY")) { transaction ->
                transaction.execute(
                    "INSERT INTO \"Authored_Rows\" (id, body, support_value, updated_at) " +
                        "VALUES ('row-1', 'authored', 'support', '2026-01-01T00:00:00.000000Z')",
                )
            }
            assertEquals("support", client.queryOne("SELECT support_value FROM authored_rows")?.get("support_value"))
            assertLedger(databaseName, listOf("insert"), listOf(listOf("field-body")))
        } finally {
            client.close()
            context.deleteDatabase(databaseName)
        }
    }

    @Test
    fun authoredContextKeepsNonAsciiTableNamesDistinct() {
        val databaseName = databaseName()
        val lower = authoredTable.copy(tableName = "\u00e9_rows")
        val upper = authoredTable.copy(
            tableID = "table-other",
            relationID = "relation-other",
            tableName = "\u00c9_rows",
            primaryKeyFieldID = "other-field-id",
            columns = authoredTable.columns.map { it.copy(fieldID = "other-${it.fieldID}") },
        )
        val client = clientWithSchema(databaseName, listOf(lower, upper))
        try {
            for (table in listOf(lower, upper)) {
                client.authoredWriteTransaction(table.tableName, Operation.INSERT, listOf("body")) { transaction ->
                    transaction.execute(
                        "INSERT INTO \"${table.tableName}\" (id, body, updated_at) " +
                            "VALUES ('row-1', 'before', '2026-01-01T00:00:00.000000Z')",
                    )
                }
            }
            client.authoredWriteTransaction(lower.tableName, Operation.UPDATE, listOf("body")) { transaction ->
                assertThrows(IllegalArgumentException::class.java) {
                    transaction.execute("UPDATE \"${upper.tableName}\" SET body = 'lost' WHERE id = 'row-1'")
                }
                assertEquals("before", transaction.queryOne("SELECT body FROM \"${upper.tableName}\"")?.get("body"))
                transaction.execute("UPDATE \"${lower.tableName}\" SET body = 'captured' WHERE id = 'row-1'")
            }
            client.execute("UPDATE \"${upper.tableName}\" SET body = 'also captured' WHERE id = 'row-1'")
            assertLedger(
                databaseName,
                listOf("insert", "insert", "update", "update"),
                listOf(listOf("field-body"), listOf("other-field-body"), listOf("field-body"), listOf("other-field-body")),
            )
        } finally {
            client.close()
            context.deleteDatabase(databaseName)
        }
    }

    private fun clientWithSchema(
        databaseName: String,
        tables: List<LocalSchemaTable> = listOf(authoredTable),
    ): SynchroClient {
        val database = SynchroDatabase.open(context, databaseName)
        try {
            installTestSchema(
                database,
                schemaVersion = 1,
                schemaHash = PROTOCOL_TEST_SCHEMA_HASH,
                tables = tables,
            )
        } finally {
            database.close()
        }
        return SynchroClient(
            SynchroConfig(
                dbPath = databaseName,
                serverURL = "http://localhost:8080",
                authProvider = { "test-token" },
                clientID = "authored-capture-test",
                appVersion = "1.0.0",
            ),
            context,
        )
    }

    private fun query(databaseName: String, sql: String): List<Row> {
        val database = SynchroDatabase.open(context, databaseName)
        return try {
            database.query(sql)
        } finally {
            database.close()
        }
    }

    private fun assertLedger(
        databaseName: String,
        expectedOperations: List<String>,
        expectedFields: List<List<String>>,
    ) {
        val database = SynchroDatabase.open(context, databaseName)
        try {
            val ledger = database.query(
                "SELECT mutation_id, operation FROM _synchro_pending_changes ORDER BY local_order",
            )
            assertEquals(expectedOperations, ledger.map { it.getValue("operation") })
            assertEquals(
                expectedFields,
                ledger.map { mutation ->
                    database.query(
                        "SELECT field_id FROM _synchro_mutation_values WHERE mutation_id = ? ORDER BY field_id",
                        arrayOf(mutation.getValue("mutation_id")),
                    ).map { it.getValue("field_id") }
                },
            )
            assertEquals(0L, database.queryOne("SELECT COUNT(*) AS count FROM _synchro_capture_context")?.get("count"))
            assertEquals(0L, database.queryOne("SELECT COUNT(*) AS count FROM _synchro_capture_fields")?.get("count"))
        } finally {
            database.close()
        }
    }

    private fun databaseName(): String = "synchro_authored_capture_${UUID.randomUUID()}.sqlite"

    private companion object {
        val authoredTable = LocalSchemaTable(
            tableID = "table-authored-rows",
            relationID = "relation-authored-rows",
            tableName = "authored_rows",
            primaryKeyFieldID = "field-id",
            updatedAtColumn = "updated_at",
            deletedAtColumn = "deleted_at",
            primaryKey = listOf("id"),
            columns = listOf(
                LocalSchemaColumn(
                    fieldID = "field-id",
                    name = "id",
                    logicalType = "string",
                    nullable = false,
                    writable = false,
                    isPrimaryKey = true,
                ),
                LocalSchemaColumn(
                    fieldID = "field-body",
                    name = "body",
                    logicalType = "string",
                    nullable = true,
                    writable = true,
                    isPrimaryKey = false,
                ),
                LocalSchemaColumn(
                    fieldID = "field-default",
                    name = "default_value",
                    logicalType = "string",
                    nullable = false,
                    writable = true,
                    sqliteDefaultSQL = "'default'",
                    isPrimaryKey = false,
                ),
                LocalSchemaColumn(
                    fieldID = "field-support",
                    name = "support_value",
                    logicalType = "string",
                    nullable = false,
                    writable = true,
                    sqliteDefaultSQL = "''",
                    isPrimaryKey = false,
                ),
                LocalSchemaColumn(
                    fieldID = "field-updated-at",
                    name = "updated_at",
                    logicalType = "datetime",
                    nullable = false,
                    writable = false,
                    isPrimaryKey = false,
                ),
                LocalSchemaColumn(
                    fieldID = "field-deleted-at",
                    name = "deleted_at",
                    logicalType = "datetime",
                    nullable = true,
                    writable = false,
                    isPrimaryKey = false,
                ),
            ),
        )
    }
}
