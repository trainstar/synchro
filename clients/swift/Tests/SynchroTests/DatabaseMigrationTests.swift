import XCTest
import GRDB
@testable @_spi(Inspection) import Synchro

final class DatabaseMigrationTests: XCTestCase {
    func testShippedVersionFiveUpgradePreservesIntentAndAddsProtocolThreeState() async throws {
        let path = (NSTemporaryDirectory() as NSString).appendingPathComponent("synchro_migration_\(UUID().uuidString).sqlite")
        let legacy = try DatabaseQueue(path: path)
        try await legacy.write { db in
            try db.execute(sql: "CREATE TABLE _grdb_migrations (identifier TEXT NOT NULL PRIMARY KEY)")
            for identifier in ["synchro_v1", "synchro_v2_buckets", "synchro_v3_scopes", "synchro_v4_scope_integrity", "synchro_v5_rejected_mutations"] {
                try db.execute(sql: "INSERT INTO _grdb_migrations (identifier) VALUES (?)", arguments: [identifier])
            }
            try db.execute(sql: "CREATE TABLE _synchro_pending_changes (record_id TEXT NOT NULL, table_name TEXT NOT NULL, operation TEXT NOT NULL, base_updated_at TEXT, client_updated_at TEXT NOT NULL, PRIMARY KEY (table_name, record_id))")
            try db.execute(sql: "CREATE TABLE _synchro_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL)")
            try db.execute(sql: "INSERT INTO _synchro_meta (key, value) VALUES ('sync_lock', '0'), ('checkpoint', '0')")
            try db.execute(sql: "CREATE TABLE _synchro_scopes (scope_id TEXT PRIMARY KEY, cursor TEXT, checksum TEXT, generation INTEGER NOT NULL DEFAULT 0, local_checksum INTEGER NOT NULL DEFAULT 0)")
            try db.execute(sql: "CREATE TABLE _synchro_scope_rows (scope_id TEXT NOT NULL, table_name TEXT NOT NULL, record_id TEXT NOT NULL, checksum INTEGER NOT NULL DEFAULT 0, generation INTEGER NOT NULL DEFAULT 0, PRIMARY KEY (scope_id, table_name, record_id))")
            try db.execute(sql: "CREATE TABLE _synchro_rejected_mutations (mutation_id TEXT PRIMARY KEY, table_name TEXT NOT NULL, record_id TEXT NOT NULL, status TEXT NOT NULL, code TEXT NOT NULL, message TEXT, server_row_json TEXT, server_version TEXT, created_at TEXT NOT NULL, updated_at TEXT NOT NULL)")
            try db.execute(sql: "CREATE TABLE _synchro_bucket_members (bucket_id TEXT NOT NULL, table_name TEXT NOT NULL, record_id TEXT NOT NULL, checksum INTEGER NOT NULL DEFAULT 0, PRIMARY KEY (bucket_id, table_name, record_id))")
            try db.execute(sql: "CREATE TABLE _synchro_bucket_checkpoints (bucket_id TEXT PRIMARY KEY, checkpoint INTEGER NOT NULL DEFAULT 0)")
            try db.execute(sql: "INSERT INTO _synchro_pending_changes VALUES (?, ?, ?, NULL, ?)", arguments: ["r1", "orders", "create", "2026-01-01T00:00:00.000000Z"])
            try db.execute(sql: "INSERT INTO _synchro_rejected_mutations VALUES ('m1', 'orders', 'r0', 'rejected_terminal', 'policy_rejected', 'blocked', '{\"id\":\"r0\"}', 'server-v7', '2026-01-01T00:00:00.000000Z', '2026-01-01T00:00:00.000000Z')")
            try db.execute(sql: "INSERT INTO _synchro_scopes VALUES ('orders:user-1', 'old-cursor', 'old-checksum', 4, 7)")
            try db.execute(sql: "INSERT INTO _synchro_scope_rows VALUES ('orders:user-1', 'orders', 'r0', 7, 4)")
        }
        try legacy.close()

        let db = try SynchroDatabase(path: path)
        XCTAssertEqual(try db.query("SELECT record_id FROM _synchro_pending_changes", params: nil).count, 1)
        let pending = try db.queryOne(
            "SELECT local_order, operation, lifecycle_state, source_kind FROM _synchro_pending_changes WHERE table_name = 'orders' AND record_id = 'r1'",
            params: nil
        )
        XCTAssertEqual(pending?["local_order"] as Int64?, 1)
        XCTAssertEqual(pending?["operation"] as String?, "insert")
        XCTAssertEqual(pending?["lifecycle_state"] as String?, "legacy_blocked")
        XCTAssertEqual(pending?["source_kind"] as String?, "legacy_import")
        XCTAssertEqual(
            try db.query("SELECT name FROM sqlite_master WHERE type='table' AND name='_synchro_pending_changes'", params: nil).count,
            1
        )
        let legacyRejection = try db.queryOne(
            "SELECT mutation_id, table_name, record_id, status, code, message, created_at, updated_at, mutation_json, rejected_json FROM _synchro_rejected_mutations WHERE mutation_id = 'm1'",
            params: nil
        )
        XCTAssertEqual(legacyRejection?["mutation_id"] as String?, "m1")
        XCTAssertEqual(legacyRejection?["table_name"] as String?, "orders")
        XCTAssertEqual(legacyRejection?["record_id"] as String?, "r0")
        XCTAssertEqual(legacyRejection?["status"] as String?, "rejected_terminal")
        XCTAssertEqual(legacyRejection?["code"] as String?, "policy_rejected")
        XCTAssertEqual(legacyRejection?["message"] as String?, "blocked")
        XCTAssertEqual(legacyRejection?["created_at"] as String?, "2026-01-01T00:00:00.000000Z")
        XCTAssertEqual(legacyRejection?["updated_at"] as String?, "2026-01-01T00:00:00.000000Z")
        XCTAssertNil(legacyRejection?["mutation_json"] as String?)
        XCTAssertNil(legacyRejection?["rejected_json"] as String?)
        XCTAssertEqual(try db.query("SELECT name FROM sqlite_master WHERE type='table' AND name='_synchro_row_versions'", params: nil).count, 1)
        XCTAssertEqual(try db.query("SELECT name FROM sqlite_master WHERE type='table' AND name='_synchro_seed_receipts'", params: nil).count, 1)
        XCTAssertEqual(try db.query("SELECT name FROM sqlite_master WHERE type='table' AND name='_synchro_rebuild_attempts'", params: nil).count, 1)
        XCTAssertEqual(try db.query("SELECT name FROM sqlite_master WHERE type='table' AND name='_synchro_rebuild_page_receipts'", params: nil).count, 1)
        XCTAssertEqual(try db.query("SELECT name FROM sqlite_master WHERE type='table' AND name='_synchro_backoff'", params: nil).count, 1)
        XCTAssertEqual(try db.query("SELECT name FROM sqlite_master WHERE type='table' AND name='_synchro_blocking_error'", params: nil).count, 1)
        XCTAssertEqual(try db.query("SELECT name FROM sqlite_master WHERE type='table' AND name='_synchro_schema_migration'", params: nil).count, 1)
        XCTAssertEqual(try db.query("SELECT name FROM sqlite_master WHERE type='table' AND name='_synchro_push_batches'", params: nil).count, 1)
        XCTAssertEqual(try db.query("SELECT name FROM sqlite_master WHERE type='table' AND name LIKE '_synchro_bucket_%'", params: nil).count, 0)
        let scope = try db.readTransaction { try SynchroMeta.getScope($0, scopeID: "orders:user-1") }
        XCTAssertNil(scope?.cursor)
        XCTAssertNil(scope?.checksum)
        XCTAssertEqual(scope?.generation, 0)
        XCTAssertEqual(try db.query("SELECT * FROM _synchro_scope_rows", params: nil).count, 0)

        // The old queue stored no binding or field values, so inspection reports none.
        let legacyID: String = try XCTUnwrap(
            db.queryOne("SELECT mutation_id FROM _synchro_pending_changes WHERE record_id = 'r1'", params: nil)?["mutation_id"]
        )
        let legacyIntent = RetainedMutationInspection.legacy(LegacyMutationInspection(
            mutationID: legacyID,
            localOrder: 1,
            tableName: "orders",
            recordID: "r1",
            operation: .insert,
            baseVersion: nil,
            clientVersion: "2026-01-01T00:00:00.000000Z",
            status: .blockedByPredecessor,
            sourceKind: "legacy_import"
        ))
        let client = try SynchroClient(config: SynchroConfig(
            dbPath: path,
            serverURL: URL(string: "http://localhost:8080")!,
            authProvider: { "test-token" },
            clientID: "legacy-device",
            appVersion: "1.0.0"
        ))
        XCTAssertEqual(try client.inspectRetainedMutationRecords(), [legacyIntent])
        // The deprecated methods keep their published result: a legacy import cannot be inspected.
        XCTAssertThrowsError(try client.inspectPendingMutations())
        XCTAssertThrowsError(try client.inspectRetainedMutations())
        // The old rejection table stored no mutation or rejection JSON, so inspection reports none.
        let legacyRejected = RetainedRejectionInspection.legacy(LegacyRejectionInspection(
            mutationID: "m1",
            tableName: "orders",
            recordID: "r0",
            status: .rejectedTerminal,
            code: .policyRejected,
            message: "blocked",
            serverRowJSON: #"{"id":"r0"}"#,
            serverVersion: "server-v7",
            createdAt: "2026-01-01T00:00:00.000000Z",
            updatedAt: "2026-01-01T00:00:00.000000Z"
        ))
        XCTAssertEqual(try client.inspectRejectedMutationRecords(), [legacyRejected])
        XCTAssertThrowsError(try client.inspectRejectedMutations())
        let snapshot = try SynchroInspection(client: client).captureSnapshot(maximumRecords: 8) { _, _ in }
        XCTAssertEqual(snapshot.retainedMutations, [legacyIntent])
        XCTAssertEqual(snapshot.rejectedMutations, [legacyRejected])
        XCTAssertEqual(snapshot.capture.rejectedMutationCount, 1)
        XCTAssertEqual(snapshot.pendingChangeCount, 1)

        try db.writeTransaction { db in
            try db.execute(
                sql: "UPDATE _synchro_pending_changes SET table_id = 'table-orders' WHERE mutation_id = ?",
                arguments: [legacyID]
            )
        }
        XCTAssertThrowsError(try client.inspectRetainedMutationRecords())
        try db.writeTransaction { db in
            try db.execute(sql: "UPDATE _synchro_rejected_mutations SET mutation_json = '{}' WHERE mutation_id = 'm1'")
        }
        XCTAssertThrowsError(try client.inspectRejectedMutationRecords())
        try await client.close()
        try db.close()
    }

    func testVersionTenUpgradeAddsBackoffWithoutChangingQueueOrRebuildState() throws {
        let path = (NSTemporaryDirectory() as NSString).appendingPathComponent("synchro_backoff_migration_\(UUID().uuidString).sqlite")
        let legacy = try DatabaseQueue(path: path)
        try legacy.write { db in
            try db.execute(sql: "CREATE TABLE grdb_migrations (identifier TEXT NOT NULL PRIMARY KEY)")
            for identifier in [
                "synchro_v1",
                "synchro_v2_buckets",
                "synchro_v3_scopes",
                "synchro_v4_scope_integrity",
                "synchro_v5_rejected_mutations",
                "synchro_v6_protocol_3",
                "synchro_v7_pending_local_revision",
                "synchro_v8_sealed_push_batches",
                "synchro_v9_mutation_ledger",
                "synchro_v10_rebuild_page_receipts",
            ] {
                try db.execute(sql: "INSERT INTO grdb_migrations (identifier) VALUES (?)", arguments: [identifier])
            }
            try db.execute(sql: """
                CREATE TABLE _synchro_pending_changes (
                    local_order INTEGER PRIMARY KEY AUTOINCREMENT,
                    mutation_id TEXT NOT NULL UNIQUE,
                    table_id TEXT NOT NULL,
                    record_id TEXT NOT NULL,
                    pk_field_id TEXT NOT NULL,
                    pk_logical_type TEXT NOT NULL,
                    lifecycle_state TEXT NOT NULL
                )
                """)
            try db.execute(sql: """
                INSERT INTO _synchro_pending_changes
                    (mutation_id, table_id, record_id, pk_field_id, pk_logical_type, lifecycle_state)
                VALUES ('mutation-1', 'items', 'record-1', 'id', 'string', 'sealed')
                """)
            try db.execute(sql: "CREATE TABLE _synchro_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL)")
            try db.execute(sql: "INSERT INTO _synchro_meta (key, value) VALUES ('sync_lock', '0'), ('checkpoint', '0')")
            try db.execute(sql: "CREATE TABLE _synchro_scopes (scope_id TEXT PRIMARY KEY, cursor TEXT, checksum TEXT, generation INTEGER NOT NULL DEFAULT 0, local_checksum INTEGER NOT NULL DEFAULT 0)")
            try db.execute(sql: "CREATE TABLE _synchro_scope_rows (scope_id TEXT NOT NULL, table_name TEXT NOT NULL, record_id TEXT NOT NULL, checksum INTEGER NOT NULL DEFAULT 0, generation INTEGER NOT NULL DEFAULT 0, PRIMARY KEY (scope_id, table_name, record_id))")
            try db.execute(sql: "CREATE INDEX idx_synchro_scope_rows_record ON _synchro_scope_rows (table_name, record_id)")
            try db.execute(sql: "CREATE TABLE _synchro_push_batches (batch_id TEXT PRIMARY KEY, request_json TEXT NOT NULL, state TEXT NOT NULL)")
            try db.execute(sql: "INSERT INTO _synchro_push_batches VALUES ('batch-1', '{\"batch_id\":\"batch-1\"}', 'pending')")
            try db.execute(sql: "CREATE TABLE _synchro_rebuild_attempts (scope_id TEXT PRIMARY KEY, rebuild_id TEXT NOT NULL, cursor TEXT)")
            try db.execute(sql: "INSERT INTO _synchro_rebuild_attempts VALUES ('orders:user-1', 'rebuild-1', 'cursor-1')")
            try db.execute(sql: "CREATE TABLE _synchro_rebuild_page_receipts (scope_id TEXT NOT NULL, rebuild_id TEXT NOT NULL, request_json TEXT NOT NULL)")
            try db.execute(sql: "INSERT INTO _synchro_rebuild_page_receipts VALUES ('orders:user-1', 'rebuild-1', '{\"cursor\":\"cursor-1\"}')")
        }
        try legacy.close()

        let db = try SynchroDatabase(path: path)
        XCTAssertEqual(
            try db.query("SELECT mutation_id, lifecycle_state FROM _synchro_pending_changes", params: nil).first?["mutation_id"] as String?,
            "mutation-1"
        )
        XCTAssertEqual(
            try db.query("SELECT batch_id, request_json FROM _synchro_push_batches", params: nil).first?["batch_id"] as String?,
            "batch-1"
        )
        XCTAssertEqual(
            try db.query("SELECT rebuild_id, cursor FROM _synchro_rebuild_attempts WHERE scope_id = 'orders:user-1'", params: nil).first?["cursor"] as String?,
            "cursor-1"
        )
        XCTAssertEqual(
            try db.query("SELECT request_json FROM _synchro_rebuild_page_receipts WHERE rebuild_id = 'rebuild-1'", params: nil).first?["request_json"] as String?,
            "{\"cursor\":\"cursor-1\"}"
        )

        let columns = try db.query("PRAGMA table_info(_synchro_backoff)", params: nil)
            .compactMap { $0["name"] as String? }
        XCTAssertEqual(
            columns,
            ["singleton", "resume_state", "work_identity", "retry_classification", "attempt_count", "next_retry_at_ms"]
        )
        XCTAssertNil(try db.readTransaction { db in
            try SynchroMeta.getBackoffRecord(db)
        })
    }

    func testVersionTwelveUpgradeConvertsScopeAffinityAndPreservesState() throws {
        let path = (NSTemporaryDirectory() as NSString).appendingPathComponent("synchro_scope_affinity_\(UUID().uuidString).sqlite")
        let legacy = try DatabaseQueue(path: path)
        try legacy.write { db in
            try recordMigrationsThroughVersionTwelve(db)
            try db.execute(sql: "CREATE TABLE _synchro_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL)")
            try db.execute(sql: "CREATE TABLE _synchro_scopes (scope_id TEXT PRIMARY KEY, cursor TEXT, checksum TEXT, generation INTEGER NOT NULL DEFAULT 0, local_checksum INTEGER NOT NULL DEFAULT 0)")
            try db.execute(sql: "CREATE TABLE _synchro_scope_rows (scope_id TEXT NOT NULL, table_name TEXT NOT NULL, record_id TEXT NOT NULL, checksum INTEGER NOT NULL DEFAULT 0, generation INTEGER NOT NULL DEFAULT 0, PRIMARY KEY (scope_id, table_name, record_id))")
            try db.execute(sql: "CREATE INDEX idx_synchro_scope_rows_record ON _synchro_scope_rows (table_name, record_id)")
            try db.execute(sql: "INSERT INTO _synchro_scopes VALUES ('scope-1', 'cursor-1', 'checksum-1', 4, 7)")
            try db.execute(sql: "INSERT INTO _synchro_scope_rows VALUES ('scope-1', 'orders', 'record-1', 9, 4)")
        }
        try legacy.close()

        let db = try SynchroDatabase(path: path)
        defer { try? db.close() }
        let scopeColumns = try db.query("PRAGMA table_info(_synchro_scopes)", params: nil)
        let scopeTypes = Dictionary(uniqueKeysWithValues: scopeColumns.compactMap { row -> (String, String)? in
            guard let name = row["name"] as String?, let type = row["type"] as String? else { return nil }
            return (name, type)
        })
        let scopeRowColumns = try db.query("PRAGMA table_info(_synchro_scope_rows)", params: nil)
        let scopeRowTypes = Dictionary(uniqueKeysWithValues: scopeRowColumns.compactMap { row -> (String, String)? in
            guard let name = row["name"] as String?, let type = row["type"] as String? else { return nil }
            return (name, type)
        })
        XCTAssertEqual(scopeTypes["local_checksum"], "TEXT")
        XCTAssertEqual(scopeRowTypes["checksum"], "TEXT")
        let scope = try XCTUnwrap(db.queryOne(
            "SELECT cursor, checksum, generation, local_checksum FROM _synchro_scopes WHERE scope_id = 'scope-1'",
            params: nil
        ))
        XCTAssertEqual(scope["cursor"] as String?, "cursor-1")
        XCTAssertEqual(scope["checksum"] as String?, "checksum-1")
        XCTAssertEqual(scope["generation"] as Int64?, 4)
        XCTAssertEqual(scope["local_checksum"] as String?, "7")
        let scopeRow = try XCTUnwrap(db.queryOne(
            "SELECT scope_id, table_name, checksum, generation FROM _synchro_scope_rows WHERE record_id = 'record-1'",
            params: nil
        ))
        XCTAssertEqual(scopeRow["scope_id"] as String?, "scope-1")
        XCTAssertEqual(scopeRow["table_name"] as String?, "orders")
        XCTAssertEqual(scopeRow["checksum"] as String?, "9")
        XCTAssertEqual(scopeRow["generation"] as Int64?, 4)
        XCTAssertEqual(
            try db.query("SELECT name FROM sqlite_master WHERE type = 'index' AND name = 'idx_synchro_scope_rows_record'", params: nil).count,
            1
        )
    }

    func testVersionThirteenUpgradeRollsBackAfterCopyFailure() throws {
        let path = (NSTemporaryDirectory() as NSString).appendingPathComponent("synchro_scope_affinity_failure_\(UUID().uuidString).sqlite")
        defer {
            for suffix in ["", "-journal", "-wal", "-shm"] {
                try? FileManager.default.removeItem(atPath: path + suffix)
            }
        }
        let legacy = try DatabaseQueue(path: path)
        try legacy.write { db in
            try recordMigrationsThroughVersionTwelve(db)
            try db.execute(sql: "CREATE TABLE _synchro_scopes (scope_id TEXT PRIMARY KEY, cursor TEXT, checksum TEXT, generation INTEGER NOT NULL DEFAULT 0, local_checksum INTEGER NOT NULL DEFAULT 0)")
            try db.execute(sql: "CREATE TABLE _synchro_scope_rows (scope_id TEXT NOT NULL, table_name TEXT NOT NULL, record_id TEXT NOT NULL, checksum INTEGER, generation INTEGER NOT NULL DEFAULT 0, PRIMARY KEY (scope_id, table_name, record_id))")
            try db.execute(sql: "INSERT INTO _synchro_scopes VALUES ('scope-1', 'cursor-1', 'checksum-1', 4, 7)")
            try db.execute(sql: "INSERT INTO _synchro_scope_rows VALUES ('scope-1', 'orders', 'record-1', NULL, 4)")
        }
        try legacy.close()

        XCTAssertThrowsError(try SynchroDatabase(path: path))

        let unchanged = try DatabaseQueue(path: path)
        defer { try? unchanged.close() }
        try unchanged.read { db in
            XCTAssertEqual(
                try Int.fetchOne(db, sql: "SELECT COUNT(*) FROM grdb_migrations WHERE identifier = 'synchro_v13_scope_text_affinity'"),
                0
            )
            XCTAssertEqual(
                try Int.fetchOne(db, sql: "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name LIKE '_synchro_%_v13'"),
                0
            )
            let scope = try XCTUnwrap(Row.fetchOne(
                db,
                sql: "SELECT cursor, checksum, generation, local_checksum FROM _synchro_scopes WHERE scope_id = 'scope-1'"
            ))
            XCTAssertEqual(scope["cursor"] as String?, "cursor-1")
            XCTAssertEqual(scope["checksum"] as String?, "checksum-1")
            XCTAssertEqual(scope["generation"] as Int64?, 4)
            XCTAssertEqual(scope["local_checksum"] as Int64?, 7)
            let scopeRow = try XCTUnwrap(Row.fetchOne(
                db,
                sql: "SELECT scope_id, table_name, checksum, generation FROM _synchro_scope_rows WHERE record_id = 'record-1'"
            ))
            XCTAssertEqual(scopeRow["scope_id"] as String?, "scope-1")
            XCTAssertEqual(scopeRow["table_name"] as String?, "orders")
            XCTAssertNil(scopeRow["checksum"] as String?)
            XCTAssertEqual(scopeRow["generation"] as Int64?, 4)
        }
    }

    func testVersionFourteenUpgradeIndexesPendingProtocolIdentity() throws {
        let path = (NSTemporaryDirectory() as NSString)
            .appendingPathComponent("synchro_pending_identity_\(UUID().uuidString).sqlite")
        let legacy = try DatabaseQueue(path: path)
        try legacy.write { db in
            try recordMigrationsThroughVersionTwelve(db)
            for identifier in ["synchro_v13_scope_text_affinity", "synchro_v14_capture_context"] {
                try db.execute(sql: "INSERT INTO grdb_migrations (identifier) VALUES (?)", arguments: [identifier])
            }
            try db.execute(sql: "CREATE TABLE _synchro_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL)")
            try db.execute(sql: "INSERT INTO _synchro_meta (key, value) VALUES ('sync_lock', '0'), ('checkpoint', '0')")
            try db.execute(sql: """
                CREATE TABLE _synchro_pending_changes (
                    local_order INTEGER PRIMARY KEY AUTOINCREMENT,
                    mutation_id TEXT NOT NULL UNIQUE,
                    table_id TEXT NOT NULL,
                    table_name TEXT NOT NULL,
                    record_id TEXT NOT NULL,
                    pk_field_id TEXT NOT NULL,
                    pk_logical_type TEXT NOT NULL,
                    lifecycle_state TEXT NOT NULL
                )
                """)
            try db.execute(sql: """
                CREATE INDEX idx_synchro_pending_changes_row_order
                ON _synchro_pending_changes (table_id, table_name, record_id, local_order)
                """)
            for values in [
                ["mutation-1", "items", "items", "1", "id", "string", "unsealed"],
                ["mutation-2", "items", "renamed_items", "1", "id", "string", "unsealed"],
                ["accepted", "items", "renamed_items", "1", "id", "string", "accepted"],
                ["rejected", "items", "renamed_items", "1", "id", "string", "rejected"],
                ["superseded", "items", "renamed_items", "1", "id", "string", "superseded_before_send"],
                ["cancelled", "items", "renamed_items", "1", "id", "string", "cancelled_before_send"],
                ["other-field", "items", "renamed_items", "1", "other-id", "string", "unsealed"],
                ["other-type", "items", "renamed_items", "1", "id", "int", "unsealed"],
                ["other-row", "items", "renamed_items", "2", "id", "string", "unsealed"],
                ["other-table", "other-items", "items", "1", "id", "string", "unsealed"],
            ] {
                try db.execute(
                    sql: """
                        INSERT INTO _synchro_pending_changes
                            (mutation_id, table_id, table_name, record_id, pk_field_id, pk_logical_type, lifecycle_state)
                        VALUES (?, ?, ?, ?, ?, ?, ?)
                        """,
                    arguments: StatementArguments(values)
                )
            }
            try db.execute(sql: """
                WITH RECURSIVE records(value) AS (
                    SELECT 1 UNION ALL SELECT value + 1 FROM records WHERE value < 1000
                )
                INSERT INTO _synchro_pending_changes
                    (mutation_id, table_id, table_name, record_id, pk_field_id, pk_logical_type, lifecycle_state)
                SELECT 'unrelated-' || value, 'items', 'renamed_items', CAST(value + 10 AS TEXT),
                       'id', 'string', 'unsealed'
                FROM records
                """)
        }
        try legacy.close()

        let db = try SynchroDatabase(path: path)
        defer { try? db.close() }
        XCTAssertEqual(
            try db.query(
                "PRAGMA index_info('idx_synchro_pending_protocol_row_order')",
                params: nil
            ).map { $0["name"] as String },
            ["table_id", "pk_field_id", "pk_logical_type", "record_id", "local_order"]
        )
        let lookup = """
            SELECT mutation_id FROM _synchro_pending_changes
            WHERE table_id = ? AND pk_field_id = ? AND pk_logical_type = ? AND record_id = ?
              AND lifecycle_state NOT IN ('accepted', 'rejected', 'exceeds_push_limit', 'superseded_before_send', 'cancelled_before_send')
            ORDER BY local_order DESC LIMIT 1
            """
        let params = ["items", "id", "string", "1"]
        let plan = try db.query("EXPLAIN QUERY PLAN " + lookup, params: params)
            .map { $0["detail"] as String }
            .joined(separator: "\n")
        XCTAssertTrue(plan.contains("idx_synchro_pending_protocol_row_order"), plan)
        XCTAssertFalse(plan.contains("USE TEMP B-TREE"), plan)
        XCTAssertEqual(
            try db.queryOne(lookup, params: params)?["mutation_id"] as String?,
            "mutation-2"
        )
        let withoutIndex = try db.writeTransaction { connection in
            try connection.execute(sql: "DROP INDEX idx_synchro_pending_protocol_row_order")
            let plan = try Row.fetchAll(
                connection,
                sql: "EXPLAIN QUERY PLAN " + lookup,
                arguments: StatementArguments(params)
            ).map { $0["detail"] as String }.joined(separator: "\n")
            let newest = try String.fetchOne(
                connection,
                sql: lookup,
                arguments: StatementArguments(params)
            )
            return (plan, newest)
        }
        XCTAssertFalse(withoutIndex.0.contains("idx_synchro_pending_protocol_row_order"), withoutIndex.0)
        XCTAssertEqual(withoutIndex.1, "mutation-2")
    }

    func testVersionSeventeenUpgradeExcludesPushLimitMutationsFromCaptureDependency() throws {
        let path = (NSTemporaryDirectory() as NSString)
            .appendingPathComponent("synchro_push_limit_capture_\(UUID().uuidString).sqlite")
        let table = SchemaTable(
            tableName: "orders",
            updatedAtColumn: "updated_at",
            deletedAtColumn: "deleted_at",
            primaryKey: ["id"],
            columns: [
                SchemaColumn(name: "id", nullable: false, isPrimaryKey: true),
                SchemaColumn(name: "ship_address", nullable: true),
                SchemaColumn(name: "user_id", nullable: false),
                SchemaColumn(name: "updated_at", logicalType: "datetime", nullable: false),
                SchemaColumn(name: "deleted_at", logicalType: "datetime", nullable: true),
            ]
        )
        let legacy = try SynchroDatabase(path: path)
        try SchemaManager(database: legacy).createSyncedTables(
            schema: SchemaResponse(schemaVersion: 1, schemaHash: protocolTestSchemaHash, serverTime: Date(), tables: [table])
        )
        let installed = try legacy.readTransaction { connection in
            try JSONDecoder().decode(
                [LocalSchemaTable].self,
                from: Data(XCTUnwrap(SynchroMeta.get(connection, key: .localSchema)).utf8)
            )
        }
        XCTAssertEqual(installed.count, 1)
        let current = SQLiteSchema.generateCDCTriggers(table: try XCTUnwrap(installed.first))
        let earlier = current.map { $0.replacingOccurrences(of: "'exceeds_push_limit', ", with: "") }
        XCTAssertNotEqual(earlier, current)
        try legacy.writeTransaction { connection in
            for statement in earlier {
                try connection.execute(sql: statement)
            }
            try connection.execute(
                sql: "DELETE FROM grdb_migrations WHERE identifier = 'synchro_v17_push_limit_capture_dependency'"
            )
        }

        XCTAssertNotNil(try dependencyAfterPushLimitMutation(legacy, recordID: "r1", simulateLegacyWriter: true))
        try legacy.writeSyncLockedTransaction { connection in
            try connection.execute(sql: """
                DELETE FROM _synchro_mutation_values
                WHERE mutation_id IN (SELECT mutation_id FROM _synchro_pending_changes WHERE record_id = 'r1')
                """)
            try connection.execute(sql: "DELETE FROM _synchro_pending_changes WHERE record_id = 'r1'")
            try connection.execute(sql: "DELETE FROM orders WHERE id = 'r1'")
        }
        XCTAssertEqual(
            try legacy.queryOne("SELECT COUNT(*) AS count FROM _synchro_pending_changes", params: nil)?["count"] as Int?,
            0
        )
        try legacy.close()

        let db = try SynchroDatabase(path: path)
        defer { try? db.close() }
        XCTAssertNil(try dependencyAfterPushLimitMutation(db, recordID: "r2"))
        XCTAssertEqual(
            try db.queryOne(
                "SELECT COUNT(*) AS count FROM grdb_migrations WHERE identifier = 'synchro_v17_push_limit_capture_dependency'",
                params: nil
            )?["count"] as Int?,
            1
        )
    }

    func testVersionEighteenUpgradeAddsAtomicGroupCaptureAndKeepsQueuedIntent() throws {
        let path = (NSTemporaryDirectory() as NSString)
            .appendingPathComponent("synchro_atomic_group_upgrade_\(UUID().uuidString).sqlite")
        let table = SchemaTable(
            tableName: "orders",
            updatedAtColumn: "updated_at",
            deletedAtColumn: "deleted_at",
            primaryKey: ["id"],
            columns: [
                SchemaColumn(name: "id", nullable: false, isPrimaryKey: true),
                SchemaColumn(name: "ship_address", nullable: true),
                SchemaColumn(name: "user_id", nullable: false),
                SchemaColumn(name: "updated_at", logicalType: "datetime", nullable: false),
                SchemaColumn(name: "deleted_at", logicalType: "datetime", nullable: true),
            ]
        )
        let legacy = try SynchroDatabase(path: path)
        try SchemaManager(database: legacy).createSyncedTables(
            schema: SchemaResponse(schemaVersion: 1, schemaHash: protocolTestSchemaHash, serverTime: Date(), tables: [table])
        )
        let installed = try legacy.readTransaction { connection in
            try JSONDecoder().decode(
                [LocalSchemaTable].self,
                from: Data(XCTUnwrap(SynchroMeta.get(connection, key: .localSchema)).utf8)
            )
        }
        let current = SQLiteSchema.generateCDCTriggers(table: try XCTUnwrap(installed.first))
        let versionSeventeen = current.map {
            $0.replacingOccurrences(of: "atomic_group_id, created_at", with: "created_at")
                .replacingOccurrences(of: "(SELECT value FROM _synchro_meta WHERE key = 'atomic_group_id'), ", with: "")
        }
        XCTAssertFalse(versionSeventeen.joined().contains("atomic_group_id"))
        try legacy.writeTransaction { connection in
            for statement in versionSeventeen {
                try connection.execute(sql: statement)
            }
            try connection.execute(sql: "ALTER TABLE _synchro_pending_changes DROP COLUMN atomic_group_id")
            try connection.execute(sql: "DROP INDEX idx_synchro_pending_changes_normalized")
            try connection.execute(sql: "DELETE FROM grdb_migrations WHERE identifier = 'synchro_v18_atomic_groups'")
        }
        try legacyCapturedInsertOrder(
            legacy,
            recordID: "r1",
            shipAddress: "queued",
            userID: "u1",
            updatedAt: "2026-01-01T10:00:00.000Z"
        )
        let queued = try XCTUnwrap(legacy.queryOne(
            "SELECT mutation_id, lifecycle_state FROM _synchro_pending_changes WHERE record_id = 'r1'",
            params: nil
        ))
        try legacy.close()

        let db = try SynchroDatabase(path: path)
        defer { try? db.close() }
        let tracker = ChangeTracker(database: db)
        let processor = PushProcessor(database: db, changeTracker: tracker)
        let upgraded = try XCTUnwrap(db.queryOne(
            "SELECT mutation_id, lifecycle_state, atomic_group_id FROM _synchro_pending_changes WHERE record_id = 'r1'",
            params: nil
        ))
        XCTAssertEqual(upgraded["mutation_id"] as String?, queued["mutation_id"] as String?)
        XCTAssertEqual(upgraded["lifecycle_state"] as String?, queued["lifecycle_state"] as String?)
        XCTAssertNil(upgraded["atomic_group_id"] as String?)
        XCTAssertNotNil(try db.queryOne(
            "SELECT name FROM sqlite_master WHERE type = 'index' AND name = 'idx_synchro_pending_changes_normalized'",
            params: nil
        ))
        XCTAssertEqual(
            try tracker.pendingChanges().first?.fieldValuesByID["ship_address"]?.textValue,
            "queued"
        )
        XCTAssertEqual(
            try db.queryOne("SELECT ship_address FROM orders WHERE id = 'r1'", params: nil)?["ship_address"] as String?,
            "queued"
        )

        try db.applicationAtomicWriteTransaction(
            validate: { connection, groupID in
                try processor.validateAtomicGroup(connection, groupID: groupID, clientID: "test-device")
            }
        ) { transaction in
            try transaction.execute(
                "INSERT INTO orders (id, ship_address, user_id, updated_at) VALUES ('g1', 'grouped', 'u1', '2026-01-01T10:00:00.000Z')"
            )
        }
        XCTAssertNotNil(
            try db.queryOne("SELECT atomic_group_id FROM _synchro_pending_changes WHERE record_id = 'g1'", params: nil)?["atomic_group_id"] as String?
        )
        XCTAssertEqual(
            try db.queryOne(
                "SELECT COUNT(*) AS count FROM grdb_migrations WHERE identifier = 'synchro_v18_atomic_groups'",
                params: nil
            )?["count"] as Int?,
            1
        )
    }

    /// Executes an authored INSERT against an intentionally downgraded pre-migration
    /// database whose triggers predate the current canonical trigger check.
    private func legacyCapturedInsertOrder(
        _ db: SynchroDatabase,
        recordID: String,
        shipAddress: String,
        userID: String,
        updatedAt: String
    ) throws {
        try db.writeTransaction { connection in
            let token = UUID().uuidString.lowercased()
            try connection.execute(
                sql: "INSERT INTO _synchro_capture_context (statement_token, table_name, operation) VALUES (?, 'orders', 'insert')",
                arguments: [token]
            )
            for col in ["ship_address", "user_id"] {
                try connection.execute(
                    sql: "INSERT INTO _synchro_capture_fields (statement_token, table_name, column_name) VALUES (?, 'orders', ?)",
                    arguments: [token, col]
                )
            }
            defer {
                try? connection.execute(sql: "DELETE FROM _synchro_capture_fields WHERE statement_token = ?", arguments: [token])
                try? connection.execute(sql: "DELETE FROM _synchro_capture_context WHERE statement_token = ?", arguments: [token])
            }
            try connection.execute(
                sql: "INSERT INTO orders (id, ship_address, user_id, updated_at) VALUES (?, ?, ?, ?)",
                arguments: [recordID, shipAddress, userID, updatedAt]
            )
        }
    }

    /// Inserts a row, moves its mutation to `exceeds_push_limit`, updates the row,
    /// and gives the dependency of the update mutation.
    private func dependencyAfterPushLimitMutation(
        _ db: SynchroDatabase,
        recordID: String,
        simulateLegacyWriter: Bool = false
    ) throws -> String? {
        if simulateLegacyWriter {
            try legacyCapturedInsertOrder(
                db,
                recordID: recordID,
                shipAddress: "a",
                userID: "u1",
                updatedAt: "2026-01-01T10:00:00.000Z"
            )
        } else {
            _ = try db.execute(
                "INSERT INTO orders (id, ship_address, user_id, updated_at) VALUES (?, 'a', 'u1', '2026-01-01T10:00:00.000Z')",
                params: [recordID]
            )
        }
        try db.writeTransaction { connection in
            try connection.execute(
                sql: """
                    UPDATE _synchro_pending_changes SET lifecycle_state = 'exceeds_push_limit'
                    WHERE record_id = ? AND operation = 'insert'
                    """,
                arguments: [recordID]
            )
            XCTAssertEqual(connection.changesCount, 1)
        }
        if simulateLegacyWriter {
            try db.writeTransaction { connection in
                try connection.execute(
                    sql: "UPDATE orders SET ship_address = 'b' WHERE id = ?",
                    arguments: [recordID]
                )
            }
        } else {
            _ = try db.execute("UPDATE orders SET ship_address = 'b' WHERE id = ?", params: [recordID])
        }
        let update = try XCTUnwrap(
            db.queryOne(
                "SELECT dependency_mutation_id FROM _synchro_pending_changes WHERE record_id = ? AND operation = 'update'",
                params: [recordID]
            )
        )
        return update["dependency_mutation_id"] as String?
    }

    private func recordMigrationsThroughVersionTwelve(_ db: GRDB.Database) throws {
        try db.execute(sql: "CREATE TABLE grdb_migrations (identifier TEXT NOT NULL PRIMARY KEY)")
        for identifier in [
            "synchro_v1",
            "synchro_v2_buckets",
            "synchro_v3_scopes",
            "synchro_v4_scope_integrity",
            "synchro_v5_rejected_mutations",
            "synchro_v6_protocol_3",
            "synchro_v7_pending_local_revision",
            "synchro_v8_sealed_push_batches",
            "synchro_v9_mutation_ledger",
            "synchro_v10_rebuild_page_receipts",
            "synchro_v11_durable_backoff",
            "synchro_v12_gate2_recovery",
        ] {
            try db.execute(sql: "INSERT INTO grdb_migrations (identifier) VALUES (?)", arguments: [identifier])
        }
    }
}
