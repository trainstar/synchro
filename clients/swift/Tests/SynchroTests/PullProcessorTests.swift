import XCTest
import GRDB
@testable import Synchro

final class PullProcessorTests: XCTestCase {
    private let testTable = SchemaTable(
        tableName: "orders",
        updatedAtColumn: "updated_at",
        deletedAtColumn: "deleted_at",
        primaryKey: ["id"],
        columns: [
            SchemaColumn(name: "id", logicalType: "string", nullable: false, isPrimaryKey: true),
            SchemaColumn(name: "ship_address", logicalType: "string", nullable: true, isPrimaryKey: false),
            SchemaColumn(name: "updated_at", logicalType: "datetime", nullable: false, isPrimaryKey: false),
            SchemaColumn(name: "deleted_at", logicalType: "datetime", nullable: true, isPrimaryKey: false),
        ]
    )

    private let bytesTable = SchemaTable(
        tableName: "binary_rows",
        updatedAtColumn: "updated_at",
        deletedAtColumn: "deleted_at",
        primaryKey: ["id"],
        columns: [
            SchemaColumn(name: "id", logicalType: "string", nullable: false, isPrimaryKey: true),
            SchemaColumn(name: "payload", logicalType: "bytes", nullable: false, isPrimaryKey: false),
            SchemaColumn(name: "updated_at", logicalType: "datetime", nullable: false, isPrimaryKey: false),
            SchemaColumn(name: "deleted_at", logicalType: "datetime", nullable: true, isPrimaryKey: false),
        ]
    )

    private func makeTestEnv(additionalTables: [LocalSchemaTable] = []) throws -> (SynchroDatabase, PullProcessor) {
        let tmpDir = NSTemporaryDirectory()
        let path = (tmpDir as NSString).appendingPathComponent("synchro_test_\(UUID().uuidString).sqlite")
        let db = try SynchroDatabase(path: path)
        let manager = SchemaManager(database: db)
        let schema = SchemaResponse(schemaVersion: 1, schemaHash: protocolTestSchemaHash, serverTime: Date(), tables: [testTable] + additionalTables)
        try manager.createSyncedTables(schema: schema)
        return (db, PullProcessor(database: db))
    }

    private func insertOrder(
        _ db: SynchroDatabase,
        id: String,
        shipAddress: String = "123 Main St",
        updatedAt: String,
        deletedAt: String? = nil
    ) throws {
        try db.writeSyncLockedTransaction { conn in
            try conn.execute(
                sql: "INSERT INTO orders (id, ship_address, updated_at, deleted_at) VALUES (?, ?, ?, ?)",
                arguments: [id, shipAddress, updatedAt, deletedAt]
            )
        }
    }

    private func addScopeRow(
        _ db: SynchroDatabase,
        scopeID: String,
        recordID: String,
        tableName: String = "orders",
        checksum: String = "{\"algorithm\":\"sha256\",\"digest\":\"0000000000000000000000000000000000000000000000000000000000000000\",\"encoding\":\"hex\",\"version\":1}",
        generation: Int64 = 0
    ) throws {
        try db.writeTransaction { conn in
            try SynchroMeta.upsertScope(conn, scopeID: scopeID, cursor: "10", checksum: nil, generation: generation)
            try SynchroMeta.upsertScopeRow(
                conn,
                scopeID: scopeID,
                tableName: tableName,
                recordID: recordID,
                checksum: checksum,
                generation: generation
            )
        }
    }

    private func pendingChangeCount(_ db: SynchroDatabase) throws -> Int {
        try ChangeTracker(database: db).pendingChangeCount()
    }

    private func applyEmptyFinalRebuild(
        _ db: SynchroDatabase,
        processor: PullProcessor,
        attempt: LocalRebuildAttempt
    ) throws {
        try db.writeTransaction { connection in
            try SynchroMeta.upsertScope(
                connection,
                scopeID: attempt.scopeID,
                cursor: nil,
                checksum: nil,
                generation: attempt.generation
            )
            try SynchroMeta.upsertRebuildAttempt(connection, attempt: attempt)
        }
        let request = RebuildRequest(
            clientID: "test-client",
            clientGeneration: attempt.clientGeneration,
            schema: SchemaRef(version: attempt.schemaVersion, hash: attempt.schemaHash),
            scope: attempt.scopeID,
            rebuildID: attempt.rebuildID,
            cursor: attempt.cursor,
            limit: attempt.pageLimit
        )
        let response = RebuildResponse(
            scope: attempt.scopeID,
            records: [],
            cursor: nil,
            hasMore: false,
            finalScopeCursor: "scope_cursor_20",
            checksum: protocolEmptyScopeChecksum(scopeID: attempt.scopeID)
        )
        _ = try processor.applyScopeRebuildPage(
            attempt: attempt,
            request: request,
            requestBody: try rebuildRequestBody(request),
            response: response,
            responseBody: try rebuildResponseBody(response),
            syncedTables: [testTable.localSchema]
        )
    }

    private func makeTestEnv(schema table: LocalSchemaTable) throws -> (SynchroDatabase, PullProcessor) {
        let tmpDir = NSTemporaryDirectory()
        let path = (tmpDir as NSString).appendingPathComponent("synchro_test_\(UUID().uuidString).sqlite")
        let db = try SynchroDatabase(path: path)
        let manager = SchemaManager(database: db)
        let schema = SchemaResponse(schemaVersion: 1, schemaHash: protocolTestSchemaHash, serverTime: Date(), tables: [table])
        try manager.createSyncedTables(schema: schema)
        return (db, PullProcessor(database: db))
    }

    private func addPendingIntent(
        _ db: SynchroDatabase,
        table: LocalSchemaTable,
        recordID: String,
        state: String
    ) throws {
        let mutationID = UUID().uuidString.lowercased()
        let timestamp = "2026-01-01T00:00:00.000000Z"
        try db.writeTransaction { connection in
            try connection.execute(
                sql: """
                    INSERT INTO _synchro_pending_changes
                        (mutation_id, capture_uuid, table_id, table_name, record_id, pk_field_id, pk_logical_type,
                         operation, authored_schema_version, authored_schema_hash, base_version, client_version,
                         lifecycle_state, source_kind, created_at, updated_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, 'update', 1, ?, ?, ?, ?, 'test', ?, ?)
                    """,
                arguments: [
                    mutationID, mutationID, table.tableID, table.tableName, recordID,
                    table.primaryKeyFieldID, "string", protocolTestSchemaHash, "server-version-1",
                    timestamp, state, timestamp, timestamp,
                ]
            )
        }
    }

    private func scopeChecksum(
        scopeID: String,
        schema: LocalSchemaTable,
        row: [String: AnyCodable],
        serverVersion: String
    ) throws -> ChecksumObject {
        let pk = [schema.primaryKeyFieldID: row[schema.primaryKeyFieldID]!]
        let rowChecksum = try Integrity.rowDigest(
            schemaHash: protocolTestSchemaHash,
            table: schema,
            pk: pk,
            row: row,
            serverVersion: serverVersion
        )
        return try Integrity.scopeDigest(
            schemaHash: protocolTestSchemaHash,
            scopeID: scopeID,
            entries: [(identity: rowChecksum.identity, digest: rowChecksum.checksum)]
        )
    }

    private func orderRow(
        recordID: String,
        shipAddress: String,
        updatedAt: String
    ) -> [String: AnyCodable] {
        [
            "id": AnyCodable(recordID),
            "ship_address": AnyCodable(shipAddress),
            "updated_at": AnyCodable(updatedAt),
            "deleted_at": AnyCodable(NSNull()),
        ]
    }

    private func installCanonicalScopeRow(
        _ db: SynchroDatabase,
        scopeID: String,
        recordID: String,
        shipAddress: String,
        serverVersion: String
    ) throws -> ChecksumObject {
        let row = orderRow(recordID: recordID, shipAddress: shipAddress, updatedAt: serverVersion)
        let rowDigest = try Integrity.rowDigest(
            schemaHash: protocolTestSchemaHash,
            table: testTable.localSchema,
            pk: ["id": AnyCodable(recordID)],
            row: row,
            serverVersion: serverVersion
        )
        try insertOrder(db, id: recordID, shipAddress: shipAddress, updatedAt: serverVersion)
        try addScopeRow(db, scopeID: scopeID, recordID: recordID, checksum: rowDigest.checksum.digest)
        try db.writeTransaction { connection in
            try SynchroMeta.upsertRowVersion(
                connection,
                tableName: testTable.tableName,
                recordID: recordID,
                serverVersion: serverVersion,
                rowChecksum: rowDigest.checksum
            )
        }
        return try scopeChecksum(
            scopeID: scopeID,
            schema: testTable.localSchema,
            row: row,
            serverVersion: serverVersion
        )
    }

    private func applyTerminalScopeChecksum(
        _ processor: PullProcessor,
        scopeID: String,
        checksum: ChecksumObject
    ) throws {
        try processor.applyScopeChanges(
            changes: [],
            syncedTables: [testTable.localSchema],
            scopeCursors: [scopeID: "11"],
            checksums: [scopeID: checksum],
            schemaHash: protocolTestSchemaHash
        )
    }

    private func localScopeChecksum(_ db: SynchroDatabase, scopeID: String) throws -> ChecksumObject {
        let scope = try db.readTransaction { connection in
            try SynchroMeta.getScope(connection, scopeID: scopeID)
        }
        guard let scope else {
            throw SynchroError.invalidResponse(message: "test scope is missing")
        }
        return try JSONDecoder.synchroDecoder().decode(ChecksumObject.self, from: Data(scope.localChecksum.utf8))
    }

    private func rebuildRequestBody(_ request: RebuildRequest) throws -> Data {
        try JSONEncoder.synchroEncoder().encode(request)
    }

    private func rebuildResponseBody(_ response: RebuildResponse) throws -> Data {
        try JSONEncoder.synchroEncoder().encode(response)
    }

    func testUpdateCheckpointAdvancesForward() throws {
        let (db, processor) = try makeTestEnv()

        try processor.updateCheckpoint(100)
        let cp1 = try db.readTransaction { conn in
            try SynchroMeta.getInt64(conn, key: .checkpoint)
        }
        XCTAssertEqual(cp1, 100)

        // Should not go backward
        try processor.updateCheckpoint(50)
        let cp2 = try db.readTransaction { conn in
            try SynchroMeta.getInt64(conn, key: .checkpoint)
        }
        XCTAssertEqual(cp2, 100)

        // Should advance forward
        try processor.updateCheckpoint(200)
        let cp3 = try db.readTransaction { conn in
            try SynchroMeta.getInt64(conn, key: .checkpoint)
        }
        XCTAssertEqual(cp3, 200)
    }

    func testPrimaryKeyOnlyUpsertInsertsAndReplaysWithoutDuplicateRows() throws {
        let table = SchemaTable(
            tableName: "keys",
            updatedAtColumn: "",
            deletedAtColumn: "",
            primaryKey: ["id"],
            columns: [SchemaColumn(name: "id", logicalType: "string", nullable: false, isPrimaryKey: true)]
        )
        let (db, processor) = try makeTestEnv(schema: table)
        defer { try? db.close() }
        try addScopeRow(db, scopeID: "keys", recordID: "key-1", tableName: "keys")
        for version in ["version-1", "version-2"] {
            let change = try makeChangeRecord(
                scope: "keys", schema: table, op: .upsert,
                pk: ["id": AnyCodable("key-1")],
                row: ["id": AnyCodable("key-1")],
                serverVersion: version
            )
            try processor.applyScopeChanges(
                changes: [change], syncedTables: [table],
                scopeCursors: ["keys": version], checksums: nil,
                schemaHash: protocolTestSchemaHash
            )
            XCTAssertEqual(try db.query("SELECT id FROM keys", params: nil).map { $0["id"] as String }, ["key-1"])
            XCTAssertEqual(try db.queryOne(
                "SELECT server_version FROM _synchro_row_versions WHERE table_name = 'keys' AND record_id = 'key-1'",
                params: nil
            )?["server_version"] as String?, version)
            XCTAssertEqual(try pendingChangeCount(db), 0)
        }
    }

    func testProtectedUpsertPreservesProjectionAndRefreshesServerMetadata() throws {
        for state in ["unsealed", "sealed", "blocked_by_predecessor", "legacy_blocked"] {
            let (db, processor) = try makeTestEnv()
            let scopeID = "orders:user1"
            let recordID = "protected-\(state)"
            try addScopeRow(db, scopeID: scopeID, recordID: recordID)
            try insertOrder(db, id: recordID, shipAddress: "local", updatedAt: "2026-01-01T00:00:00.000000Z")
            try addPendingIntent(db, table: testTable, recordID: recordID, state: state)

            let serverVersion = "2026-01-02T00:00:00.000000Z"
            let serverRow: [String: AnyCodable] = [
                "id": AnyCodable(recordID),
                "ship_address": AnyCodable("server"),
                "updated_at": AnyCodable(serverVersion),
                "deleted_at": AnyCodable(NSNull()),
            ]
            let change = try makeChangeRecord(
                scope: scopeID,
                schema: testTable,
                op: .upsert,
                pk: ["id": AnyCodable(recordID)],
                row: serverRow,
                serverVersion: serverVersion
            )

            try processor.applyScopeChanges(
                changes: [change],
                syncedTables: [testTable.localSchema],
                scopeCursors: [scopeID: "11"],
                checksums: nil,
                schemaHash: protocolTestSchemaHash
            )

            let row = try db.queryOne("SELECT ship_address FROM orders WHERE id = ?", params: [recordID])
            XCTAssertEqual(row?["ship_address"] as String?, "local")
            let version = try db.queryOne(
                "SELECT server_version FROM _synchro_row_versions WHERE table_name = ? AND record_id = ?",
                params: [testTable.tableName, recordID]
            )
            XCTAssertEqual(version?["server_version"] as String?, serverVersion)
            let scopeRow = try db.queryOne(
                "SELECT checksum FROM _synchro_scope_rows WHERE scope_id = ? AND record_id = ?",
                params: [scopeID, recordID]
            )
            XCTAssertEqual(scopeRow?["checksum"] as String?, change.rowChecksum?.digest)

            try db.writeTransaction { connection in
                try connection.execute(
                    sql: "UPDATE _synchro_pending_changes SET lifecycle_state = 'accepted' WHERE table_name = ? AND record_id = ?",
                    arguments: [testTable.tableName, recordID]
                )
            }
            try processor.removeScope(scopeID: scopeID, syncedTables: [testTable.localSchema])
            XCTAssertNil(try db.queryOne("SELECT id FROM orders WHERE id = ?", params: [recordID]))
        }
    }

    func testProtectedRowlessDeleteRemovesProvenanceAndUnprotectedRow() throws {
        let (db, processor) = try makeTestEnv()
        let scopeID = "orders:user1"
        try addScopeRow(db, scopeID: scopeID, recordID: "protected")
        try addScopeRow(db, scopeID: scopeID, recordID: "unprotected")
        try insertOrder(db, id: "protected", shipAddress: "local", updatedAt: "2026-01-01T00:00:00.000000Z")
        try insertOrder(db, id: "unprotected", shipAddress: "local", updatedAt: "2026-01-01T00:00:00.000000Z")
        try addPendingIntent(db, table: testTable, recordID: "protected", state: "sealed")

        let changes = try ["protected", "unprotected"].map { recordID in
            try makeChangeRecord(
                scope: scopeID,
                schema: testTable,
                op: .delete,
                pk: ["id": AnyCodable(recordID)],
                row: nil,
                serverVersion: "2026-01-02T00:00:00.000000Z"
            )
        }
        try processor.applyScopeChanges(
            changes: changes,
            syncedTables: [testTable.localSchema],
            scopeCursors: [scopeID: "11"],
            checksums: nil,
            schemaHash: protocolTestSchemaHash
        )

        XCTAssertNotNil(try db.queryOne("SELECT id FROM orders WHERE id = 'protected'", params: nil))
        XCTAssertNil(try db.queryOne("SELECT id FROM orders WHERE id = 'unprotected'", params: nil))
        XCTAssertEqual(
            try db.query("SELECT record_id FROM _synchro_scope_rows WHERE scope_id = ?", params: [scopeID]).count,
            0
        )
    }

    func testMalformedRowlessDeletesDoNotMutateLocalState() throws {
        let checksum = ChecksumObject(
            algorithm: "sha256",
            version: 1,
            encoding: "hex",
            digest: String(repeating: "0", count: 64)
        )
        let changes = [
            ChangeRecord(
                scope: "orders:user1",
                table: testTable.localSchema.tableID,
                op: .delete,
                pk: ["id": AnyCodable("w1"), "extra": AnyCodable("invalid")],
                row: nil,
                rowChecksum: nil,
                serverVersion: "server-version"
            ),
            ChangeRecord(
                scope: "orders:user1",
                table: testTable.localSchema.tableID,
                op: .delete,
                pk: ["id": AnyCodable(1)],
                row: nil,
                rowChecksum: nil,
                serverVersion: "server-version"
            ),
            ChangeRecord(
                scope: "orders:user1",
                table: testTable.localSchema.tableID,
                op: .delete,
                pk: ["id": AnyCodable("w1")],
                row: nil,
                rowChecksum: nil,
                serverVersion: ""
            ),
            ChangeRecord(
                scope: "orders:user1",
                table: testTable.localSchema.tableID,
                op: .delete,
                pk: ["id": AnyCodable("w1")],
                row: nil,
                rowChecksum: checksum,
                serverVersion: "server-version"
            ),
        ]

        for change in changes {
            let (db, processor) = try makeTestEnv()
            try addScopeRow(db, scopeID: change.scope, recordID: "w1")
            try insertOrder(db, id: "w1", updatedAt: "2026-01-01T00:00:00.000000Z")

            XCTAssertThrowsError(try processor.applyScopeChanges(
                changes: [change],
                syncedTables: [testTable.localSchema],
                scopeCursors: [:],
                checksums: nil,
                schemaHash: protocolTestSchemaHash
            ))
            XCTAssertNotNil(try db.queryOne("SELECT id FROM orders WHERE id = ?", params: ["w1"]))
            XCTAssertNotNil(try db.queryOne(
                "SELECT record_id FROM _synchro_scope_rows WHERE scope_id = ? AND table_name = ? AND record_id = ?",
                params: [change.scope, "orders", "w1"]
            ))
            XCTAssertNil(try db.queryOne(
                "SELECT record_id FROM _synchro_row_versions WHERE table_name = ? AND record_id = ?",
                params: ["orders", "w1"]
            ))
        }
    }

    func testPullRejectsPushOperationsWithoutChangingRows() throws {
        let (db, processor) = try makeTestEnv()
        let row: [String: AnyCodable] = [
            "id": AnyCodable("w1"),
            "ship_address": AnyCodable("server"),
            "updated_at": AnyCodable("2026-01-01T12:00:00.000000Z"),
            "deleted_at": AnyCodable(NSNull()),
        ]
        let change = try makeChangeRecord(
            scope: "orders:user1",
            schema: testTable.localSchema,
            op: .insert,
            pk: ["id": AnyCodable("w1")],
            row: row,
            serverVersion: "server-version"
        )

        XCTAssertThrowsError(try processor.applyScopeChanges(
            changes: [change],
            syncedTables: [testTable.localSchema],
            scopeCursors: [:],
            checksums: nil,
            schemaHash: protocolTestSchemaHash
        ))
        XCTAssertNil(try db.queryOne("SELECT id FROM orders WHERE id = ?", params: ["w1"]))
    }

    func testPullRejectsRepeatedExactEffectWithoutRowsOrCursorProgress() throws {
        let (db, processor) = try makeTestEnv()
        let scopeID = "orders:duplicate"
        try db.writeTransaction {
            try SynchroMeta.upsertScope($0, scopeID: scopeID, cursor: "cursor-before", checksum: nil)
        }
        let row = orderRow(
            recordID: "duplicate-row",
            shipAddress: "server",
            updatedAt: "2026-01-02T00:00:00.000000Z"
        )
        let change = try makeChangeRecord(
            scope: scopeID,
            schema: testTable.localSchema,
            op: .upsert,
            pk: ["id": AnyCodable("duplicate-row")],
            row: row,
            serverVersion: "2026-01-02T00:00:00.000000Z"
        )

        XCTAssertThrowsError(try processor.applyScopeChanges(
            changes: [change, change],
            syncedTables: [testTable.localSchema],
            scopeCursors: [scopeID: "cursor-after"],
            checksums: nil,
            schemaHash: protocolTestSchemaHash
        )) { error in
            guard case SynchroError.invalidResponse(let message) = error else {
                return XCTFail("expected invalid pull response")
            }
            XCTAssertEqual(message, "duplicate pull effect identity")
        }
        XCTAssertEqual(try db.query("SELECT id FROM orders", params: nil).count, 0)
        XCTAssertEqual(try db.query("SELECT record_id FROM _synchro_scope_rows", params: nil).count, 0)
        XCTAssertEqual(
            try db.readTransaction { try SynchroMeta.getScope($0, scopeID: scopeID)?.cursor },
            "cursor-before"
        )
    }

    func testPullRejectsConflictingEffectsWithoutRowsOrCursorProgress() throws {
        let (db, processor) = try makeTestEnv()
        let scopeID = "orders:conflicting"
        let recordID = "conflicting-row"
        try db.writeTransaction {
            try SynchroMeta.upsertScope($0, scopeID: scopeID, cursor: "cursor-before", checksum: nil)
        }
        let first = try makeChangeRecord(
            scope: scopeID,
            schema: testTable.localSchema,
            op: .upsert,
            pk: ["id": AnyCodable(recordID)],
            row: orderRow(
                recordID: recordID,
                shipAddress: "first",
                updatedAt: "2026-01-02T00:00:00.000000Z"
            ),
            serverVersion: "2026-01-02T00:00:00.000000Z"
        )
        let second = try makeChangeRecord(
            scope: scopeID,
            schema: testTable.localSchema,
            op: .upsert,
            pk: ["id": AnyCodable(recordID)],
            row: orderRow(
                recordID: recordID,
                shipAddress: "second",
                updatedAt: "2026-01-03T00:00:00.000000Z"
            ),
            serverVersion: "2026-01-03T00:00:00.000000Z"
        )

        XCTAssertThrowsError(try processor.applyScopeChanges(
            changes: [first, second],
            syncedTables: [testTable.localSchema],
            scopeCursors: [scopeID: "cursor-after"],
            checksums: nil,
            schemaHash: protocolTestSchemaHash
        )) { error in
            guard case SynchroError.invalidResponse(let message) = error else {
                return XCTFail("expected invalid pull response")
            }
            XCTAssertEqual(message, "conflicting pull effect identity")
        }
        XCTAssertEqual(try db.query("SELECT id FROM orders", params: nil).count, 0)
        XCTAssertEqual(try db.query("SELECT record_id FROM _synchro_scope_rows", params: nil).count, 0)
        XCTAssertEqual(
            try db.readTransaction { try SynchroMeta.getScope($0, scopeID: scopeID)?.cursor },
            "cursor-before"
        )
    }

    func testPullAppliesSameTypedRowInDifferentScopes() throws {
        let (db, processor) = try makeTestEnv()
        let recordID = "shared-row"
        let firstScopeID = "orders:user"
        let secondScopeID = "orders:team"
        try db.writeTransaction {
            try SynchroMeta.upsertScope($0, scopeID: firstScopeID, cursor: "first-before", checksum: nil)
            try SynchroMeta.upsertScope($0, scopeID: secondScopeID, cursor: "second-before", checksum: nil)
        }
        let row = orderRow(
            recordID: recordID,
            shipAddress: "server",
            updatedAt: "2026-01-02T00:00:00.000000Z"
        )
        let changes = try [firstScopeID, secondScopeID].map {
            try makeChangeRecord(
                scope: $0,
                schema: testTable.localSchema,
                op: .upsert,
                pk: ["id": AnyCodable(recordID)],
                row: row,
                serverVersion: "2026-01-02T00:00:00.000000Z"
            )
        }

        try processor.applyScopeChanges(
            changes: changes,
            syncedTables: [testTable.localSchema],
            scopeCursors: [firstScopeID: "first-after", secondScopeID: "second-after"],
            checksums: nil,
            schemaHash: protocolTestSchemaHash
        )

        XCTAssertEqual(try db.query("SELECT id FROM orders", params: nil).count, 1)
        XCTAssertEqual(
            try db.query(
                "SELECT scope_id FROM _synchro_scope_rows WHERE table_name = ? AND record_id = ?",
                params: [testTable.tableName, recordID]
            ).count,
            2
        )
        XCTAssertEqual(
            try db.readTransaction { try SynchroMeta.getScope($0, scopeID: firstScopeID)?.cursor },
            "first-after"
        )
        XCTAssertEqual(
            try db.readTransaction { try SynchroMeta.getScope($0, scopeID: secondScopeID)?.cursor },
            "second-after"
        )
    }

    func testPullRejectsRowPrimaryKeyDifferentFromResponsePrimaryKey() throws {
        let (db, processor) = try makeTestEnv()
        let schema = testTable.localSchema
        let row: [String: AnyCodable] = [
            "id": AnyCodable("row-id"),
            "ship_address": AnyCodable("server"),
            "updated_at": AnyCodable("2026-01-01T12:00:00.000000Z"),
            "deleted_at": AnyCodable(NSNull()),
        ]
        let checksum = try Integrity.rowDigest(
            schemaHash: protocolTestSchemaHash,
            table: schema,
            pk: ["id": AnyCodable("row-id")],
            row: row,
            serverVersion: "server-version"
        ).checksum
        let change = ChangeRecord(
            scope: "orders:user1",
            table: schema.tableID,
            op: .upsert,
            pk: ["id": AnyCodable("response-id")],
            row: row,
            rowChecksum: checksum,
            serverVersion: "server-version"
        )

        XCTAssertThrowsError(try processor.applyScopeChanges(
            changes: [change],
            syncedTables: [schema],
            scopeCursors: [:],
            checksums: nil,
            schemaHash: protocolTestSchemaHash
        ))
        XCTAssertTrue(try db.query("SELECT id FROM orders", params: nil).isEmpty)
    }

    func testPullPageRollsBackAssignmentCleanupWhenChecksumValidationFails() throws {
        let (db, processor) = try makeTestEnv()
        let removedScope = "orders:removed"
        let retainedScope = "orders:retained"
        try addScopeRow(db, scopeID: removedScope, recordID: "w1")
        try insertOrder(db, id: "w1", updatedAt: "2026-01-01T12:00:00.000000Z")
        try db.writeTransaction { conn in
            try SynchroMeta.upsertScope(conn, scopeID: retainedScope, cursor: "10", checksum: nil)
            try SynchroMeta.setInt64(conn, key: .scopeSetVersion, value: 1)
        }
        let invalidChecksum = ChecksumObject(
            algorithm: "md5",
            version: 1,
            encoding: "hex",
            digest: String(repeating: "0", count: 64)
        )

        XCTAssertThrowsError(try processor.applyScopeChanges(
            changes: [],
            syncedTables: [testTable.localSchema],
            scopeCursors: [:],
            checksums: [retainedScope: invalidChecksum],
            schemaHash: protocolTestSchemaHash,
            scopeUpdates: ScopeAssignmentDelta(add: [], remove: [removedScope]),
            scopeSetVersion: 2
        ))

        XCTAssertNotNil(try db.queryOne("SELECT id FROM orders WHERE id = ?", params: ["w1"]))
        try db.readTransaction { conn in
            XCTAssertNotNil(try SynchroMeta.getScope(conn, scopeID: removedScope))
            XCTAssertEqual(try SynchroMeta.getInt64(conn, key: .scopeSetVersion), 1)
        }
    }

    func testTerminalPullKeepsServerRebuildScopeWithoutUsableCursor() throws {
        for hasTerminalChecksum in [true, false] {
            let (db, processor) = try makeTestEnv()
            let scopeID = "orders:rebuild"
            let targetSchemaHash = String(repeating: "f", count: 64)
            _ = try installCanonicalScopeRow(
                db,
                scopeID: scopeID,
                recordID: "retained",
                shipAddress: "retained-address",
                serverVersion: "2026-01-01T12:00:00.000000Z"
            )
            try db.writeTransaction { conn in
                try SynchroMeta.upsertScope(
                    conn,
                    scopeID: scopeID,
                    cursor: "stale-cursor",
                    checksum: "stale-checksum",
                    generation: 7,
                    localChecksum: "stale-local-checksum"
                )
            }
            let before = try db.readTransaction { conn in
                try SynchroMeta.getScope(conn, scopeID: scopeID)
            }
            let provenanceBefore = try db.query("SELECT * FROM _synchro_scope_rows", params: nil)

            // 02-client-contract.mdx:766-783 requires scoped rebuild after local integrity mismatch.
            try processor.applyScopeChanges(
                changes: [],
                syncedTables: [testTable.localSchema],
                scopeCursors: [scopeID: "unverified-cursor"],
                checksums: nil,
                schemaHash: targetSchemaHash
            )
            try db.readTransaction { conn in
                let invalidated = try XCTUnwrap(SynchroMeta.getScope(conn, scopeID: scopeID))
                XCTAssertNil(invalidated.cursor)
                XCTAssertNil(invalidated.checksum)
                XCTAssertEqual(invalidated.localChecksum, "")
                XCTAssertEqual(invalidated.generation, before?.generation)
            }

            try processor.applyScopeChanges(
                changes: [],
                syncedTables: [testTable.localSchema],
                scopeCursors: [:],
                checksums: hasTerminalChecksum ? [scopeID: protocolEmptyScopeChecksum(scopeID: scopeID)] : nil,
                schemaHash: targetSchemaHash,
                rebuildScopes: [scopeID]
            )

            let scope = try db.readTransaction { conn in
                try SynchroMeta.getScope(conn, scopeID: scopeID)
            }
            XCTAssertNil(scope?.cursor)
            XCTAssertNil(scope?.checksum)
            XCTAssertEqual(scope?.localChecksum, "")
            XCTAssertEqual(scope?.generation, before?.generation)
            XCTAssertEqual(try db.query("SELECT * FROM _synchro_scope_rows", params: nil) as NSArray, provenanceBefore as NSArray)
            XCTAssertNotNil(try db.queryOne("SELECT id FROM orders WHERE id = ?", params: ["retained"]))
            XCTAssertEqual(try pendingChangeCount(db), 0)
        }
    }

    func testTerminalPullRejectsStructurallyValidWrongChecksum() throws {
        let (db, processor) = try makeTestEnv()
        let scopeID = "orders:user1"
        try db.writeTransaction { conn in
            try SynchroMeta.upsertScope(
                conn,
                scopeID: scopeID,
                cursor: "old-cursor",
                checksum: "old-checksum"
            )
        }
        let wrongChecksum = ChecksumObject(
            algorithm: "sha256",
            version: 1,
            encoding: "hex",
            digest: String(repeating: "f", count: 64)
        )

        try processor.applyScopeChanges(
            changes: [],
            syncedTables: [testTable.localSchema],
            scopeCursors: [scopeID: "untrusted-terminal-cursor"],
            checksums: [scopeID: wrongChecksum],
            schemaHash: protocolTestSchemaHash
        )

        let scope = try db.readTransaction { conn in
            try SynchroMeta.getScope(conn, scopeID: scopeID)
        }
        XCTAssertNil(scope?.cursor)
        XCTAssertNil(scope?.checksum)
        XCTAssertNotEqual(scope?.localChecksum, "")
    }

    func testConnectAssignmentRollsBackGenerationAndCleanupTogether() throws {
        let (db, processor) = try makeTestEnv()
        let removedScope = "orders:removed"
        let addedScope = "orders:added"
        try addScopeRow(db, scopeID: removedScope, recordID: "w1")
        try insertOrder(db, id: "w1", updatedAt: "2026-01-01T12:00:00.000000Z")
        try db.writeTransaction { conn in
            try SynchroMeta.setInt64(conn, key: .scopeSetVersion, value: 1)
            try SynchroMeta.setInt64(conn, key: .clientGeneration, value: 1)
            try conn.execute(
                sql: """
                    INSERT INTO _synchro_seed_receipts
                        (scope_id, receipt, schema_version, schema_hash, cardinality, checksum)
                    VALUES (?, ?, ?, ?, ?, ?)
                    """,
                arguments: [removedScope, "receipt", 1, protocolTestSchemaHash, 1, "checksum"]
            )
            try conn.execute(sql: """
                CREATE TRIGGER fail_connected_scope
                BEFORE INSERT ON _synchro_scopes
                WHEN NEW.scope_id = 'orders:added'
                BEGIN
                    SELECT RAISE(ABORT, 'forced connected assignment failure');
                END
                """)
        }

        XCTAssertThrowsError(try processor.installConnectedAssignment(
            ScopeAssignmentDelta(
                add: [ScopeAssignment(id: addedScope, cursor: nil)],
                remove: [removedScope]
            ),
            scopeSetVersion: 2,
            clientGeneration: 2,
            syncedTables: [testTable.localSchema]
        ))

        XCTAssertNotNil(try db.queryOne("SELECT id FROM orders WHERE id = ?", params: ["w1"]))
        try db.readTransaction { conn in
            XCTAssertNotNil(try SynchroMeta.getScope(conn, scopeID: removedScope))
            XCTAssertNil(try SynchroMeta.getScope(conn, scopeID: addedScope))
            XCTAssertEqual(try SynchroMeta.getInt64(conn, key: .scopeSetVersion), 1)
            XCTAssertEqual(try SynchroMeta.getInt64(conn, key: .clientGeneration), 1)
            XCTAssertEqual(try SynchroMeta.getSeedReceipts(conn), [removedScope: "receipt"])
        }
    }

    func testSeedReceiptWithoutCursorDispositionLeavesStateUntouched() throws {
        let (db, processor) = try makeTestEnv()
        let scopeID = "orders:seed"
        try db.writeTransaction { conn in
            try SynchroMeta.upsertScope(
                conn,
                scopeID: scopeID,
                cursor: nil,
                checksum: nil
            )
            try SynchroMeta.setInt64(conn, key: .scopeSetVersion, value: 0)
            try SynchroMeta.setInt64(conn, key: .clientGeneration, value: 0)
            try conn.execute(
                sql: """
                    INSERT INTO _synchro_seed_receipts
                        (scope_id, receipt, schema_version, schema_hash, cardinality, checksum)
                    VALUES (?, ?, ?, ?, ?, ?)
                    """,
                arguments: [scopeID, "receipt", 1, protocolTestSchemaHash, 0, "checksum"]
            )
        }

        XCTAssertThrowsError(try processor.installConnectedAssignment(
            ScopeAssignmentDelta(add: [], remove: []),
            scopeSetVersion: 1,
            clientGeneration: 1,
            syncedTables: [testTable.localSchema]
        ))

        try db.readTransaction { conn in
            XCTAssertNotNil(try SynchroMeta.getScope(conn, scopeID: scopeID))
            XCTAssertEqual(try SynchroMeta.getSeedReceipts(conn), [scopeID: "receipt"])
            XCTAssertEqual(try SynchroMeta.getInt64(conn, key: .scopeSetVersion), 0)
            XCTAssertEqual(try SynchroMeta.getInt64(conn, key: .clientGeneration), 0)
        }
    }

    func testExplicitSeedCursorDispositionClearsReceiptAfterConnectedAssignment() throws {
        let (db, processor) = try makeTestEnv()
        let scopeID = "orders:seed"
        try db.writeTransaction { conn in
            try SynchroMeta.upsertScope(
                conn,
                scopeID: scopeID,
                cursor: nil,
                checksum: nil
            )
            try conn.execute(
                sql: """
                    INSERT INTO _synchro_seed_receipts
                        (scope_id, receipt, schema_version, schema_hash, cardinality, checksum)
                    VALUES (?, ?, ?, ?, ?, ?)
                    """,
                arguments: [scopeID, "receipt", 1, protocolTestSchemaHash, 0, "checksum"]
            )
        }

        try processor.installConnectedAssignment(
            ScopeAssignmentDelta(add: [], remove: []),
            scopeSetVersion: 1,
            clientGeneration: 1,
            syncedTables: [testTable.localSchema],
            scopeCursorUpdates: [scopeID: "seed-cursor"]
        )

        try db.readTransaction { conn in
            XCTAssertNotNil(try SynchroMeta.getScope(conn, scopeID: scopeID))
            XCTAssertTrue(try SynchroMeta.getSeedReceipts(conn).isEmpty)
            XCTAssertEqual(try SynchroMeta.getInt64(conn, key: .scopeSetVersion), 1)
            XCTAssertEqual(try SynchroMeta.getInt64(conn, key: .clientGeneration), 1)
        }
    }

    func testSeedReceiptRemovalPreservesProtectedLocalIntent() throws {
        let (db, processor) = try makeTestEnv()
        let scopeID = "orders:seed"
        try addScopeRow(db, scopeID: scopeID, recordID: "protected")
        try insertOrder(db, id: "protected", updatedAt: "2026-01-01T12:00:00.000000Z")
        try addPendingIntent(db, table: testTable, recordID: "protected", state: "unsealed")
        try db.writeTransaction { conn in
            try conn.execute(
                sql: """
                    INSERT INTO _synchro_seed_receipts
                        (scope_id, receipt, schema_version, schema_hash, cardinality, checksum)
                    VALUES (?, ?, ?, ?, ?, ?)
                    """,
                arguments: [scopeID, "receipt", 1, protocolTestSchemaHash, 1, "checksum"]
            )
        }

        try processor.installConnectedAssignment(
            ScopeAssignmentDelta(add: [], remove: [scopeID]),
            scopeSetVersion: 1,
            clientGeneration: 1,
            syncedTables: [testTable.localSchema]
        )

        XCTAssertNotNil(try db.queryOne("SELECT id FROM orders WHERE id = ?", params: ["protected"]))
        XCTAssertEqual(try pendingChangeCount(db), 1)
        try db.readTransaction { conn in
            XCTAssertNil(try SynchroMeta.getScope(conn, scopeID: scopeID))
            XCTAssertTrue(try SynchroMeta.getSeedReceipts(conn).isEmpty)
        }
    }

    func testProtectedTombstonePreservesProjectionAndRemovesProvenance() throws {
        let (db, processor) = try makeTestEnv()
        let scopeID = "orders:user1"
        try addScopeRow(db, scopeID: scopeID, recordID: "protected")
        try addScopeRow(db, scopeID: "orders:cleanup", recordID: "unprotected")
        try insertOrder(db, id: "protected", shipAddress: "local", updatedAt: "2026-01-01T00:00:00.000000Z")
        try insertOrder(db, id: "unprotected", shipAddress: "local", updatedAt: "2026-01-01T00:00:00.000000Z")
        try addPendingIntent(db, table: testTable, recordID: "protected", state: "blocked_by_predecessor")

        let deletedAt = "2026-01-02T00:00:00.000000Z"
        let tombstone = [
            "id": AnyCodable("protected"),
            "ship_address": AnyCodable("server"),
            "updated_at": AnyCodable("2026-01-01T00:00:00.000000Z"),
            "deleted_at": AnyCodable(deletedAt),
        ]
        let change = try makeChangeRecord(
            scope: scopeID,
            schema: testTable,
            op: .delete,
            pk: ["id": AnyCodable("protected")],
            row: tombstone,
            serverVersion: deletedAt
        )
        try processor.applyScopeChanges(
            changes: [change],
            syncedTables: [testTable.localSchema],
            scopeCursors: [scopeID: "11"],
            checksums: nil,
            schemaHash: protocolTestSchemaHash
        )

        let protected = try db.queryOne("SELECT ship_address, deleted_at FROM orders WHERE id = 'protected'", params: nil)
        XCTAssertEqual(protected?["ship_address"] as String?, "local")
        XCTAssertNil(protected?["deleted_at"] as String?)
        XCTAssertNil(try db.queryOne("SELECT record_id FROM _synchro_scope_rows WHERE scope_id = ?", params: [scopeID]))

        try processor.removeScope(scopeID: "orders:cleanup", syncedTables: [testTable.localSchema])
        XCTAssertNil(try db.queryOne("SELECT id FROM orders WHERE id = 'unprotected'", params: nil))
    }

    func testAssignmentRemovalPreservesProtectedProjectionAndCleansUnprotectedRows() throws {
        let (db, processor) = try makeTestEnv()
        let scopeID = "orders:user1"
        try addScopeRow(db, scopeID: scopeID, recordID: "protected")
        try addScopeRow(db, scopeID: scopeID, recordID: "unprotected")
        try insertOrder(db, id: "protected", shipAddress: "local", updatedAt: "2026-01-01T00:00:00.000000Z")
        try insertOrder(db, id: "unprotected", shipAddress: "local", updatedAt: "2026-01-01T00:00:00.000000Z")
        try addPendingIntent(db, table: testTable, recordID: "protected", state: "legacy_blocked")
        try db.writeTransaction { connection in
            try SynchroMeta.upsertRowVersion(connection, tableName: "orders", recordID: "protected", serverVersion: "protected-version", rowChecksum: nil)
            try SynchroMeta.upsertRowVersion(connection, tableName: "orders", recordID: "unprotected", serverVersion: "unprotected-version", rowChecksum: nil)
        }

        try processor.removeScope(scopeID: scopeID, syncedTables: [testTable.localSchema])

        XCTAssertNotNil(try db.queryOne("SELECT id FROM orders WHERE id = 'protected'", params: nil))
        XCTAssertNil(try db.queryOne("SELECT id FROM orders WHERE id = 'unprotected'", params: nil))
        XCTAssertEqual(try db.query("SELECT * FROM _synchro_scope_rows", params: nil).count, 0)
        XCTAssertNotNil(try db.queryOne("SELECT record_id FROM _synchro_row_versions WHERE record_id = 'protected'", params: nil))
        XCTAssertNil(try db.queryOne("SELECT record_id FROM _synchro_row_versions WHERE record_id = 'unprotected'", params: nil))
    }

    func testPullApplyClearsMatchingDurableBackoffWithCommittedState() throws {
        let (db, processor) = try makeTestEnv()
        let scopeID = "orders:user1"
        let request = PullRequest(
            clientID: "test-client",
            clientGeneration: 1,
            schema: SchemaRef(version: 1, hash: protocolTestSchemaHash),
            scopeSetVersion: 1,
            scopes: [scopeID: ScopeCursorRef(cursor: "scope-before")],
            limit: 100
        )
        let requestJSON = try XCTUnwrap(
            String(data: JSONEncoder.synchroEncoder().encode(request), encoding: .utf8)
        )
        try db.writeTransaction { connection in
            try SynchroMeta.upsertScope(
                connection,
                scopeID: scopeID,
                cursor: "scope-before",
                checksum: nil
            )
            try SynchroMeta.upsertBackoffRecord(
                connection,
                record: LocalBackoffRecord(
                    resumeState: .pulling,
                    workIdentity: requestJSON,
                    retryClassification: .network,
                    attemptCount: 1,
                    nextRetryAtMS: 1
                )
            )
        }

        try processor.applyScopeChanges(
            changes: [],
            syncedTables: [testTable.localSchema],
            scopeCursors: [scopeID: "scope-after"],
            checksums: nil,
            schemaHash: protocolTestSchemaHash,
            completedPullRequestJSON: requestJSON
        )

        XCTAssertEqual(
            try db.readTransaction { try SynchroMeta.getScope($0, scopeID: scopeID)?.cursor },
            "scope-after"
        )
        XCTAssertNil(try db.readTransaction { try SynchroMeta.getBackoffRecord($0) })

        let path = db.path
        try db.close()
        let recovered = try SynchroDatabase(path: path)
        defer { try? recovered.close() }
        XCTAssertEqual(
            try recovered.readTransaction { try SynchroMeta.getScope($0, scopeID: scopeID)?.cursor },
            "scope-after"
        )
        XCTAssertNil(try recovered.readTransaction { try SynchroMeta.getBackoffRecord($0) })
    }

    func testRebuildPageApplyClearsMatchingDurableBackoffWithCommittedState() throws {
        let (db, processor) = try makeTestEnv()
        let scopeID = "orders:user1"
        try db.writeTransaction { connection in
            try SynchroMeta.upsertScope(connection, scopeID: scopeID, cursor: nil, checksum: nil)
        }
        let attempt = try processor.beginScopeRebuild(
            scopeID: scopeID,
            clientGeneration: 1,
            schemaVersion: 1,
            schemaHash: protocolTestSchemaHash,
            pageLimit: 100,
            syncedTables: [testTable.localSchema]
        )
        let request = RebuildRequest(
            clientID: "test-client",
            clientGeneration: attempt.clientGeneration,
            schema: SchemaRef(version: attempt.schemaVersion, hash: attempt.schemaHash),
            scope: scopeID,
            rebuildID: attempt.rebuildID,
            cursor: attempt.cursor,
            limit: attempt.pageLimit
        )
        let requestBody = try rebuildRequestBody(request)
        let requestJSON = try XCTUnwrap(String(data: requestBody, encoding: .utf8))
        let response = RebuildResponse(
            scope: scopeID,
            records: [],
            cursor: "page-two",
            hasMore: true,
            finalScopeCursor: nil,
            checksum: nil
        )
        try db.writeTransaction { connection in
            try SynchroMeta.upsertBackoffRecord(
                connection,
                record: LocalBackoffRecord(
                    resumeState: .rebuilding,
                    workIdentity: requestJSON,
                    retryClassification: .network,
                    attemptCount: 1,
                    nextRetryAtMS: 1
                )
            )
        }

        let continuedAttempt = try processor.applyScopeRebuildPage(
            attempt: attempt,
            request: request,
            requestBody: requestBody,
            response: response,
            responseBody: try rebuildResponseBody(response),
            syncedTables: [testTable.localSchema]
        )

        XCTAssertEqual(continuedAttempt.cursor, "page-two")
        XCTAssertNil(try db.readTransaction { try SynchroMeta.getBackoffRecord($0) })

        let path = db.path
        try db.close()
        let recovered = try SynchroDatabase(path: path)
        defer { try? recovered.close() }
        XCTAssertEqual(
            try recovered.readTransaction { try SynchroMeta.getRebuildAttempt($0, scopeID: scopeID)?.cursor },
            "page-two"
        )
        XCTAssertNil(try recovered.readTransaction { try SynchroMeta.getBackoffRecord($0) })
    }

    func testFinalRebuildPageRollsBackRowsAndFinalityWhenChecksumMismatches() throws {
        let (db, processor) = try makeTestEnv()
        let scopeID = "orders:atomic"
        try db.writeTransaction { connection in
            try SynchroMeta.upsertScope(connection, scopeID: scopeID, cursor: nil, checksum: nil)
        }
        let attempt = try processor.beginScopeRebuild(
            scopeID: scopeID,
            clientGeneration: 1,
            schemaVersion: 1,
            schemaHash: protocolTestSchemaHash,
            pageLimit: 100,
            syncedTables: [testTable.localSchema]
        )
        let request = RebuildRequest(
            clientID: "test-client",
            clientGeneration: attempt.clientGeneration,
            schema: SchemaRef(version: attempt.schemaVersion, hash: attempt.schemaHash),
            scope: scopeID,
            rebuildID: attempt.rebuildID,
            cursor: attempt.cursor,
            limit: attempt.pageLimit
        )
        let serverVersion = "server-version-atomic"
        let row = orderRow(
            recordID: "atomic-row",
            shipAddress: "server",
            updatedAt: "2026-01-01T12:00:00.000000Z"
        )
        let rowChecksum = try Integrity.rowDigest(
            schemaHash: protocolTestSchemaHash,
            table: testTable.localSchema,
            pk: ["id": AnyCodable("atomic-row")],
            row: row,
            serverVersion: serverVersion
        ).checksum
        let response = RebuildResponse(
            scope: scopeID,
            records: [RebuildRecord(
                table: testTable.tableID,
                pk: ["id": AnyCodable("atomic-row")],
                row: row,
                rowChecksum: rowChecksum,
                serverVersion: serverVersion
            )],
            cursor: nil,
            hasMore: false,
            finalScopeCursor: "scope-cursor-final",
            checksum: protocolEmptyScopeChecksum(scopeID: scopeID)
        )

        XCTAssertThrowsError(try processor.applyScopeRebuildPage(
            attempt: attempt,
            request: request,
            requestBody: try rebuildRequestBody(request),
            response: response,
            responseBody: try rebuildResponseBody(response),
            syncedTables: [testTable.localSchema]
        )) { error in
            XCTAssertTrue(error is ScopeChecksumMismatchError)
        }

        XCTAssertNil(try db.queryOne("SELECT id FROM orders WHERE id = ?", params: ["atomic-row"]))
        XCTAssertEqual(
            try db.readTransaction { try SynchroMeta.getRebuildAttempt($0, scopeID: scopeID) },
            attempt
        )
        XCTAssertNil(try db.readTransaction { try SynchroMeta.getScope($0, scopeID: scopeID)?.cursor })
        XCTAssertEqual(try db.query("SELECT * FROM _synchro_rebuild_page_receipts", params: nil).count, 0)
    }

    func testScopeRemovalDeletesActiveRebuildArtifactsAndMatchingBackoff() throws {
        let (db, processor) = try makeTestEnv()
        let scopeID = "orders:user1"
        try db.writeTransaction { connection in
            try SynchroMeta.upsertScope(connection, scopeID: scopeID, cursor: nil, checksum: nil)
        }
        let attempt = try processor.beginScopeRebuild(
            scopeID: scopeID,
            clientGeneration: 1,
            schemaVersion: 1,
            schemaHash: protocolTestSchemaHash,
            pageLimit: 100,
            syncedTables: [testTable.localSchema]
        )
        let request = RebuildRequest(
            clientID: "test-client",
            clientGeneration: attempt.clientGeneration,
            schema: SchemaRef(version: attempt.schemaVersion, hash: attempt.schemaHash),
            scope: scopeID,
            rebuildID: attempt.rebuildID,
            cursor: attempt.cursor,
            limit: attempt.pageLimit
        )
        let requestJSON = try XCTUnwrap(
            String(data: try rebuildRequestBody(request), encoding: .utf8)
        )
        let response = RebuildResponse(
            scope: scopeID,
            records: [],
            cursor: "page-two",
            hasMore: true,
            finalScopeCursor: nil,
            checksum: nil
        )
        let responseJSON = try XCTUnwrap(
            String(data: try rebuildResponseBody(response), encoding: .utf8)
        )
        try db.writeTransaction { connection in
            try SynchroMeta.insertRebuildPageReceipt(
                connection,
                scopeID: scopeID,
                rebuildID: attempt.rebuildID,
                requestCursor: request.cursor,
                requestJSON: requestJSON,
                responseJSON: responseJSON,
                finalScopeCursor: nil,
                finalChecksumJSON: nil
            )
            try SynchroMeta.upsertBackoffRecord(
                connection,
                record: LocalBackoffRecord(
                    resumeState: .rebuilding,
                    workIdentity: requestJSON,
                    retryClassification: .network,
                    attemptCount: 1,
                    nextRetryAtMS: 1
                )
            )
        }

        try processor.removeScope(scopeID: scopeID, syncedTables: [testTable.localSchema])

        XCTAssertNil(try db.readTransaction { try SynchroMeta.getScope($0, scopeID: scopeID) })
        XCTAssertNil(try db.readTransaction { try SynchroMeta.getRebuildAttempt($0, scopeID: scopeID) })
        XCTAssertEqual(
            try db.query(
                "SELECT * FROM _synchro_rebuild_page_receipts WHERE scope_id = ?",
                params: [scopeID]
            ).count,
            0
        )
        XCTAssertNil(try db.readTransaction { try SynchroMeta.getBackoffRecord($0) })
    }

    func testRebuildRestartRetiresReplacedAttemptRetry() throws {
        let (db, processor) = try makeTestEnv()
        let scopeID = "orders:user1"
        try db.writeTransaction { connection in
            try SynchroMeta.upsertScope(connection, scopeID: scopeID, cursor: nil, checksum: nil)
        }
        let attempt = try processor.beginScopeRebuild(
            scopeID: scopeID,
            clientGeneration: 1,
            schemaVersion: 1,
            schemaHash: protocolTestSchemaHash,
            pageLimit: 100,
            syncedTables: [testTable.localSchema]
        )
        let requestJSON = try XCTUnwrap(String(data: try rebuildRequestBody(RebuildRequest(
            clientID: "test-client",
            clientGeneration: attempt.clientGeneration,
            schema: SchemaRef(version: attempt.schemaVersion, hash: attempt.schemaHash),
            scope: scopeID,
            rebuildID: attempt.rebuildID,
            cursor: attempt.cursor,
            limit: attempt.pageLimit
        )), encoding: .utf8))
        try db.writeTransaction { connection in
            try SynchroMeta.upsertBackoffRecord(
                connection,
                record: LocalBackoffRecord(
                    resumeState: .rebuilding,
                    workIdentity: requestJSON,
                    retryClassification: .network,
                    attemptCount: 1,
                    nextRetryAtMS: 1
                )
            )
        }

        let restarted = try processor.restartScopeRebuild(
            scopeID: scopeID,
            clientGeneration: 1,
            schemaVersion: 1,
            schemaHash: protocolTestSchemaHash,
            pageLimit: 100,
            syncedTables: [testTable.localSchema]
        )

        XCTAssertNotEqual(restarted.rebuildID, attempt.rebuildID)
        XCTAssertNil(try db.readTransaction { try SynchroMeta.getBackoffRecord($0) })
    }

    func testRebuildStartResetsOnlyTargetScopeProvenance() throws {
        let (db, processor) = try makeTestEnv()
        let scopeID = "orders:target"
        let otherScopeID = "orders:other"
        try addScopeRow(db, scopeID: scopeID, recordID: "target-only")
        try addScopeRow(db, scopeID: scopeID, recordID: "shared")
        try addScopeRow(db, scopeID: scopeID, recordID: "protected")
        try addScopeRow(db, scopeID: otherScopeID, recordID: "shared")
        for recordID in ["target-only", "shared", "protected", "local-only"] {
            try insertOrder(
                db,
                id: recordID,
                updatedAt: "2026-01-01T00:00:00.000000Z"
            )
        }
        try addPendingIntent(db, table: testTable, recordID: "protected", state: "sealed")
        try addPendingIntent(db, table: testTable, recordID: "protected", state: "accepted")
        let tracker = ChangeTracker(database: db)
        let pushProcessor = PushProcessor(database: db, changeTracker: tracker)
        for resolution in ["accepted", "conflict"] {
            let recordID = "replaced-\(resolution)"
            _ = try installCanonicalScopeRow(
                db, scopeID: scopeID, recordID: recordID, shipAddress: "initial",
                serverVersion: "2026-01-01T00:00:00.000000Z"
            )
            _ = try db.execute("UPDATE orders SET ship_address = ? WHERE id = ?", params: ["denied-local", recordID])
            let original = try XCTUnwrap(tracker.pendingChanges().first { $0.recordID == recordID })
            let rejected = try makeRejectedMutation(
                mutationID: original.mutationID, schema: testTable,
                pk: ["id": AnyCodable(recordID)], status: .rejectedTerminal,
                code: .policyRejected, message: "write denied"
            )
            _ = try pushProcessor.applyRejected(
                rejected: [rejected], syncedTables: [testTable], sentPending: [original.mutationID: original]
            )
            _ = try db.execute("UPDATE orders SET ship_address = ? WHERE id = ?", params: ["replacement-local", recordID])
            let replacement = try XCTUnwrap(tracker.pendingChanges().first { $0.recordID == recordID })
            XCTAssertGreaterThan(replacement.localOrder, original.localOrder)
            let version = "2026-01-02T00:00:00.000000Z"
            let row = orderRow(recordID: recordID, shipAddress: "replacement-server", updatedAt: version)
            if resolution == "accepted" {
                let accepted = try makeAcceptedMutation(
                    mutationID: replacement.mutationID, schema: testTable,
                    pk: ["id": AnyCodable(recordID)], status: .applied, serverRow: row, serverVersion: version
                )
                _ = try pushProcessor.applyAccepted(
                    accepted: [accepted], syncedTables: [testTable], sentPending: [replacement.mutationID: replacement]
                )
            } else {
                let conflict = try makeRejectedMutation(
                    mutationID: replacement.mutationID, schema: testTable,
                    pk: ["id": AnyCodable(recordID)], status: .conflict, code: .versionConflict,
                    message: "server version differs", serverRow: row, serverVersion: version
                )
                _ = try pushProcessor.applyRejected(
                    rejected: [conflict], syncedTables: [testTable], sentPending: [replacement.mutationID: replacement]
                )
            }
        }
        let ledgerBefore = try db.query("SELECT * FROM _synchro_pending_changes ORDER BY local_order", params: nil)
        let rejectionsBefore = try db.query("SELECT * FROM _synchro_rejected_mutations ORDER BY mutation_id", params: nil)
        let changes = try ["accepted", "conflict"].map { resolution in
            let recordID = "replaced-\(resolution)"
            let version = "2026-01-03T00:00:00.000000Z"
            return try makeChangeRecord(
                scope: scopeID, schema: testTable, op: .upsert,
                pk: ["id": AnyCodable(recordID)],
                row: orderRow(recordID: recordID, shipAddress: "pulled-\(resolution)", updatedAt: version),
                serverVersion: version
            )
        }
        try processor.applyScopeChanges(
            changes: changes, syncedTables: [testTable], scopeCursors: [:],
            checksums: nil, schemaHash: protocolTestSchemaHash
        )
        for resolution in ["accepted", "conflict"] {
            XCTAssertEqual(try db.queryOne(
                "SELECT ship_address FROM orders WHERE id = ?", params: ["replaced-\(resolution)"]
            )?["ship_address"] as String?, "pulled-\(resolution)")
        }

        let attempt = try processor.beginScopeRebuild(
            scopeID: scopeID,
            clientGeneration: 1,
            schemaVersion: 1,
            schemaHash: protocolTestSchemaHash,
            pageLimit: 100,
            syncedTables: [testTable.localSchema]
        )

        XCTAssertNil(try db.queryOne("SELECT id FROM orders WHERE id = ?", params: ["target-only"]))
        XCTAssertNotNil(try db.queryOne("SELECT id FROM orders WHERE id = ?", params: ["shared"]))
        XCTAssertNotNil(try db.queryOne("SELECT id FROM orders WHERE id = ?", params: ["protected"]))
        XCTAssertNotNil(try db.queryOne("SELECT id FROM orders WHERE id = ?", params: ["local-only"]))
        for resolution in ["accepted", "conflict"] {
            XCTAssertNil(try db.queryOne("SELECT id FROM orders WHERE id = ?", params: ["replaced-\(resolution)"]))
        }
        XCTAssertEqual(try db.query("SELECT * FROM _synchro_pending_changes ORDER BY local_order", params: nil), ledgerBefore)
        XCTAssertEqual(try db.query("SELECT * FROM _synchro_rejected_mutations ORDER BY mutation_id", params: nil), rejectionsBefore)
        XCTAssertEqual(
            try db.query(
                "SELECT record_id FROM _synchro_scope_rows WHERE scope_id = ?",
                params: [scopeID]
            ).count,
            0
        )
        XCTAssertEqual(
            try db.query(
                "SELECT record_id FROM _synchro_scope_rows WHERE scope_id = ?",
                params: [otherScopeID]
            ).map { $0["record_id"] as String? },
            ["shared"]
        )
        XCTAssertEqual(try pendingChangeCount(db), 1)
        XCTAssertEqual(
            try db.readTransaction { try SynchroMeta.getRebuildAttempt($0, scopeID: scopeID) },
            attempt
        )
    }

    func testRebuildStartRollsBackProvenanceResetWhenAttemptCannotPersist() throws {
        let (db, processor) = try makeTestEnv()
        let scopeID = "orders:target"
        try addScopeRow(db, scopeID: scopeID, recordID: "target-only")
        try insertOrder(
            db,
            id: "target-only",
            updatedAt: "2026-01-01T00:00:00.000000Z"
        )
        try db.writeTransaction { connection in
            try connection.execute(sql: """
                CREATE TRIGGER fail_rebuild_attempt_insert
                BEFORE INSERT ON _synchro_rebuild_attempts
                BEGIN
                    SELECT RAISE(ABORT, 'forced rebuild attempt failure');
                END
                """)
        }

        XCTAssertThrowsError(try processor.beginScopeRebuild(
            scopeID: scopeID,
            clientGeneration: 1,
            schemaVersion: 1,
            schemaHash: protocolTestSchemaHash,
            pageLimit: 100,
            syncedTables: [testTable.localSchema]
        ))

        XCTAssertNotNil(try db.queryOne("SELECT id FROM orders WHERE id = ?", params: ["target-only"]))
        XCTAssertEqual(
            try db.query(
                "SELECT record_id FROM _synchro_scope_rows WHERE scope_id = ?",
                params: [scopeID]
            ).map { $0["record_id"] as String? },
            ["target-only"]
        )
        XCTAssertNil(try db.readTransaction { try SynchroMeta.getRebuildAttempt($0, scopeID: scopeID) })
    }

    func testRebuildPageAndPruningPreserveProtectedProjectionAndCleanStaleRows() throws {
        let hardDeleteTable = SchemaTable(
            tableName: "hard_orders", updatedAtColumn: "updated_at", deletedAtColumn: "",
            primaryKey: ["id"], columns: testTable.columns.filter { $0.name != "deleted_at" }
        )
        let tables = [testTable, hardDeleteTable]
        let (db, processor) = try makeTestEnv(additionalTables: [hardDeleteTable])
        let scopeID = "orders:user1"
        try addScopeRow(db, scopeID: scopeID, recordID: "protected", generation: 0)
        try addScopeRow(db, scopeID: scopeID, recordID: "stale", generation: 0)
        try insertOrder(db, id: "protected", shipAddress: "local", updatedAt: "2026-01-01T00:00:00.000000Z")
        try insertOrder(db, id: "stale", shipAddress: "local", updatedAt: "2026-01-01T00:00:00.000000Z")
        try addPendingIntent(db, table: testTable, recordID: "protected", state: "sealed")
        // A reset can leave a protected record without a local row (#267).
        try addPendingIntent(db, table: testTable, recordID: "missing", state: "blocked_by_predecessor")
        let initialVersion = "2026-01-01T00:00:00.000000Z"
        for recordID in ["hard-pending", "hard-rejected", "hard-replaced"] {
            let row: [String: AnyCodable] = [
                "id": AnyCodable(recordID), "ship_address": AnyCodable("before"),
                "updated_at": AnyCodable(initialVersion),
            ]
            let checksum = try Integrity.rowDigest(
                schemaHash: protocolTestSchemaHash, table: hardDeleteTable,
                pk: ["id": AnyCodable(recordID)], row: row, serverVersion: initialVersion
            ).checksum
            try db.writeSyncLockedTransaction { connection in
                try connection.execute(
                    sql: "INSERT INTO hard_orders (id, ship_address, updated_at) VALUES (?, ?, ?)",
                    arguments: [recordID, "before", initialVersion]
                )
                try SynchroMeta.upsertRowVersion(
                    connection, tableName: hardDeleteTable.tableName, recordID: recordID,
                    serverVersion: initialVersion, rowChecksum: checksum
                )
                try SynchroMeta.upsertScopeRow(
                    connection, scopeID: scopeID, tableName: hardDeleteTable.tableName,
                    recordID: recordID, checksum: checksum.digest, generation: 0
                )
            }
            _ = try db.execute("DELETE FROM hard_orders WHERE id = ?", params: [recordID])
            XCTAssertNil(try db.queryOne("SELECT id FROM hard_orders WHERE id = ?", params: [recordID]))
            let tracker = ChangeTracker(database: db)
            let sent = try XCTUnwrap(tracker.pendingChanges().first { $0.recordID == recordID })
            XCTAssertEqual(sent.operation, "delete")
            if recordID != "hard-pending" {
                let rejected = try makeRejectedMutation(
                    mutationID: sent.mutationID, schema: hardDeleteTable,
                    pk: ["id": AnyCodable(recordID)], status: .rejectedTerminal,
                    code: .policyRejected, message: "write denied"
                )
                _ = try PushProcessor(database: db, changeTracker: tracker).applyRejected(
                    rejected: [rejected], syncedTables: tables, sentPending: [sent.mutationID: sent]
                )
            }
        }
        // A later write replaces deletion intent, but a reset can remove its row.
        _ = try db.execute(
            "INSERT INTO hard_orders (id, ship_address, updated_at) VALUES (?, ?, ?)",
            params: ["hard-replaced", "later-local", initialVersion]
        )
        try db.writeSyncLockedTransaction { connection in
            try connection.execute(sql: "DELETE FROM hard_orders WHERE id = ?", arguments: ["hard-replaced"])
        }
        let ledgerBefore = try db.query(
            "SELECT * FROM _synchro_pending_changes ORDER BY local_order",
            params: nil
        )
        let rejectionsBefore = try db.query("SELECT * FROM _synchro_rejected_mutations ORDER BY mutation_id", params: nil)

        let attempt = try processor.beginScopeRebuild(
            scopeID: scopeID,
            clientGeneration: 1,
            schemaVersion: 1,
            schemaHash: protocolTestSchemaHash,
            pageLimit: 100,
            syncedTables: tables
        )
        let serverVersion = "2026-01-02T00:00:00.000000Z"
        var records: [RebuildRecord] = []
        var entries: [(identity: Data, digest: ChecksumObject)] = []
        for (schema, id) in [(testTable, "missing"), (testTable, "protected"),
                             (hardDeleteTable, "hard-pending"), (hardDeleteTable, "hard-rejected"),
                             (hardDeleteTable, "hard-replaced")] {
            var serverRow: [String: AnyCodable] = [
                "id": AnyCodable(id),
                "ship_address": AnyCodable("server"),
                "updated_at": AnyCodable(serverVersion),
            ]
            if let deletedAtFieldID = schema.deletedAtFieldID {
                serverRow[deletedAtFieldID] = AnyCodable(NSNull())
            }
            let rowDigest = try Integrity.rowDigest(
                schemaHash: protocolTestSchemaHash,
                table: schema,
                pk: ["id": AnyCodable(id)],
                row: serverRow,
                serverVersion: serverVersion
            )
            records.append(RebuildRecord(
                table: schema.tableID,
                pk: ["id": AnyCodable(id)],
                row: serverRow,
                rowChecksum: rowDigest.checksum,
                serverVersion: serverVersion
            ))
            entries.append((identity: rowDigest.identity, digest: rowDigest.checksum))
        }
        let firstRequest = RebuildRequest(
            clientID: "test-client",
            clientGeneration: attempt.clientGeneration,
            schema: SchemaRef(version: attempt.schemaVersion, hash: attempt.schemaHash),
            scope: scopeID,
            rebuildID: attempt.rebuildID,
            cursor: attempt.cursor,
            limit: attempt.pageLimit
        )
        let firstResponse = RebuildResponse(
            scope: scopeID,
            records: records,
            cursor: "page-2",
            hasMore: true,
            finalScopeCursor: nil,
            checksum: nil
        )
        let continuedAttempt = try processor.applyScopeRebuildPage(
            attempt: attempt,
            request: firstRequest,
            requestBody: try rebuildRequestBody(firstRequest),
            response: firstResponse,
            responseBody: try rebuildResponseBody(firstResponse),
            syncedTables: tables
        )
        let checksum = try Integrity.scopeDigest(
            schemaHash: protocolTestSchemaHash,
            scopeID: scopeID,
            entries: entries
        )
        let finalRequest = RebuildRequest(
            clientID: "test-client",
            clientGeneration: continuedAttempt.clientGeneration,
            schema: SchemaRef(version: continuedAttempt.schemaVersion, hash: continuedAttempt.schemaHash),
            scope: scopeID,
            rebuildID: continuedAttempt.rebuildID,
            cursor: continuedAttempt.cursor,
            limit: continuedAttempt.pageLimit
        )
        let finalResponse = RebuildResponse(
            scope: scopeID,
            records: [],
            cursor: nil,
            hasMore: false,
            finalScopeCursor: "scope_cursor_20",
            checksum: checksum
        )
        _ = try processor.applyScopeRebuildPage(
            attempt: continuedAttempt,
            request: finalRequest,
            requestBody: try rebuildRequestBody(finalRequest),
            response: finalResponse,
            responseBody: try rebuildResponseBody(finalResponse),
            syncedTables: tables
        )

        let protected = try db.queryOne("SELECT ship_address FROM orders WHERE id = 'protected'", params: nil)
        XCTAssertEqual(protected?["ship_address"] as String?, "local")
        let missing = try db.queryOne("SELECT ship_address FROM orders WHERE id = 'missing'", params: nil)
        XCTAssertEqual(missing?["ship_address"] as String?, "server")
        XCTAssertNil(try db.queryOne("SELECT id FROM hard_orders WHERE id = ?", params: ["hard-pending"]))
        XCTAssertNil(try db.queryOne("SELECT id FROM hard_orders WHERE id = ?", params: ["hard-rejected"]))
        XCTAssertEqual(try db.queryOne(
            "SELECT ship_address FROM hard_orders WHERE id = ?", params: ["hard-replaced"]
        )?["ship_address"] as String?, "server")
        XCTAssertEqual(try db.query("SELECT * FROM _synchro_rejected_mutations ORDER BY mutation_id", params: nil), rejectionsBefore)
        XCTAssertEqual(
            try db.query(
                "SELECT * FROM _synchro_pending_changes ORDER BY local_order",
                params: nil
            ),
            ledgerBefore
        )
        XCTAssertNil(try db.queryOne("SELECT id FROM orders WHERE id = 'stale'", params: nil))
        XCTAssertEqual(
            try db.query("SELECT record_id FROM _synchro_scope_rows WHERE scope_id = ? ORDER BY record_id", params: [scopeID]).map { $0["record_id"] as String? },
            ["hard-pending", "hard-rejected", "hard-replaced", "missing", "protected"]
        )
        try db.readTransaction { connection in
            let scope = try XCTUnwrap(SynchroMeta.getScope(connection, scopeID: scopeID))
            XCTAssertEqual(scope.cursor, "scope_cursor_20")
            XCTAssertEqual(try JSONDecoder.synchroDecoder().decode(
                ChecksumObject.self, from: Data(try XCTUnwrap(scope.checksum).utf8)
            ), checksum)
            for recordID in ["hard-pending", "hard-rejected", "hard-replaced"] {
                XCTAssertEqual(try SynchroMeta.getRowVersion(connection, tableName: hardDeleteTable.tableName, recordID: recordID), serverVersion)
            }
        }
    }

    func testRebuildPageBatchesMixedProtectionAcrossChunkBoundary() throws {
        let (db, processor) = try makeTestEnv()
        let scopeID = "orders:user1"
        try db.writeTransaction { connection in
            try SynchroMeta.upsertScope(connection, scopeID: scopeID, cursor: nil, checksum: nil)
        }
        let attempt = try processor.beginScopeRebuild(
            scopeID: scopeID,
            clientGeneration: 1,
            schemaVersion: 1,
            schemaHash: protocolTestSchemaHash,
            pageLimit: 402,
            syncedTables: [testTable.localSchema]
        )
        let serverVersion = "2026-01-02T00:00:00.000000Z"
        let records = try (0..<402).map { index in
            let recordID = String(format: "row-%03d", index)
            let row: [String: AnyCodable] = [
                "id": AnyCodable(recordID),
                "ship_address": AnyCodable("server-\(index)"),
                "updated_at": AnyCodable(serverVersion),
                "deleted_at": AnyCodable(NSNull()),
            ]
            let rowChecksum = try Integrity.rowDigest(
                schemaHash: protocolTestSchemaHash,
                table: testTable.localSchema,
                pk: ["id": AnyCodable(recordID)],
                row: row,
                serverVersion: serverVersion
            ).checksum
            return RebuildRecord(
                table: testTable.tableID,
                pk: ["id": AnyCodable(recordID)],
                row: row,
                rowChecksum: rowChecksum,
                serverVersion: serverVersion
            )
        }
        for index in 398...401 {
            try insertOrder(
                db,
                id: String(format: "row-%03d", index),
                shipAddress: "local-\(index)",
                updatedAt: "2026-01-01T00:00:00.000000Z"
            )
        }
        try addPendingIntent(db, table: testTable, recordID: "row-399", state: "sealed")
        try addPendingIntent(db, table: testTable, recordID: "row-401", state: "accepted")
        try addPendingIntent(db, table: testTable, recordID: "row-400", state: "accepted")
        try db.writeTransaction { connection in
            try SynchroMeta.upsertRejectedMutation(
                connection,
                mutationID: UUID().uuidString.lowercased(),
                tableName: testTable.tableName,
                recordID: "row-400",
                status: "rejected_terminal",
                code: "policy_rejected",
                message: "not allowed",
                serverRow: nil,
                serverVersion: nil
            )
            try SynchroMeta.upsertRejectedMutation(
                connection,
                mutationID: UUID().uuidString.lowercased(),
                tableName: testTable.tableName,
                recordID: "row-398",
                status: "rejected_terminal",
                code: "policy_rejected",
                message: "canonical row supplied",
                serverRow: nil,
                serverVersion: "server-version"
            )
        }
        let rejectionsBefore = try db.query("SELECT * FROM _synchro_rejected_mutations ORDER BY mutation_id", params: nil)
        let request = RebuildRequest(
            clientID: "test-client",
            clientGeneration: attempt.clientGeneration,
            schema: SchemaRef(version: attempt.schemaVersion, hash: attempt.schemaHash),
            scope: scopeID,
            rebuildID: attempt.rebuildID,
            cursor: attempt.cursor,
            limit: attempt.pageLimit
        )
        let response = RebuildResponse(
            scope: scopeID,
            records: records,
            cursor: "page-2",
            hasMore: true,
            finalScopeCursor: nil,
            checksum: nil
        )

        let continuedAttempt = try processor.applyScopeRebuildPage(
            attempt: attempt,
            request: request,
            requestBody: try rebuildRequestBody(request),
            response: response,
            responseBody: try rebuildResponseBody(response),
            syncedTables: [testTable.localSchema]
        )
        let unknownOrderEcho = try makeChangeRecord(
            scope: scopeID, schema: testTable, op: .upsert,
            pk: ["id": AnyCodable("row-400")],
            row: orderRow(recordID: "row-400", shipAddress: "echo-server", updatedAt: serverVersion),
            serverVersion: serverVersion
        )
        try processor.applyScopeChanges(
            changes: [unknownOrderEcho], syncedTables: [testTable], scopeCursors: [:],
            checksums: nil, schemaHash: protocolTestSchemaHash
        )
        XCTAssertEqual(try db.query("SELECT * FROM _synchro_rejected_mutations ORDER BY mutation_id", params: nil), rejectionsBefore)

        XCTAssertEqual(continuedAttempt.cursor, "page-2")
        XCTAssertEqual(
            try db.queryOne("SELECT ship_address FROM orders WHERE id = 'row-398'", params: nil)?["ship_address"] as String?,
            "server-398"
        )
        XCTAssertEqual(
            try db.queryOne("SELECT ship_address FROM orders WHERE id = 'row-399'", params: nil)?["ship_address"] as String?,
            "local-399"
        )
        XCTAssertEqual(
            try db.queryOne("SELECT ship_address FROM orders WHERE id = 'row-400'", params: nil)?["ship_address"] as String?,
            "local-400"
        )
        XCTAssertEqual(
            try db.queryOne("SELECT ship_address FROM orders WHERE id = 'row-401'", params: nil)?["ship_address"] as String?,
            "server-401"
        )
        XCTAssertEqual(
            try db.query("SELECT record_id FROM _synchro_scope_rows WHERE scope_id = ?", params: [scopeID]).count,
            records.count
        )
        for recordID in ["row-399", "row-400"] {
            XCTAssertEqual(
                try db.queryOne(
                    "SELECT server_version FROM _synchro_row_versions WHERE table_name = ? AND record_id = ?",
                    params: [testTable.tableName, recordID]
                )?["server_version"] as String?,
                serverVersion
            )
        }
    }

    func testIntermediateRebuildReceiptSurvivesRestartAndSkipsExactReplay() throws {
        let (db, processor) = try makeTestEnv()
        let path = db.path
        let scopeID = "orders:user1"
        try db.writeTransaction { connection in
            try SynchroMeta.upsertScope(connection, scopeID: scopeID, cursor: nil, checksum: nil)
            try connection.execute(sql: "CREATE TABLE rebuild_apply_events (count INTEGER NOT NULL)")
            try connection.execute(sql: "INSERT INTO rebuild_apply_events (count) VALUES (0)")
            try connection.execute(sql: """
                CREATE TRIGGER count_rebuild_apply
                AFTER INSERT ON orders
                BEGIN
                    UPDATE rebuild_apply_events SET count = count + 1;
                END
                """)
        }
        let attempt = try processor.beginScopeRebuild(
            scopeID: scopeID,
            clientGeneration: 1,
            schemaVersion: 1,
            schemaHash: protocolTestSchemaHash,
            pageLimit: 100,
            syncedTables: [testTable.localSchema]
        )
        let serverVersion = "server-version-1"
        let row: [String: AnyCodable] = [
            "id": AnyCodable("r1"),
            "ship_address": AnyCodable("server"),
            "updated_at": AnyCodable("2026-01-01T12:00:00.000000Z"),
            "deleted_at": AnyCodable(NSNull()),
        ]
        let rowChecksum = try Integrity.rowDigest(
            schemaHash: protocolTestSchemaHash,
            table: testTable.localSchema,
            pk: ["id": AnyCodable("r1")],
            row: row,
            serverVersion: serverVersion
        ).checksum
        let request = RebuildRequest(
            clientID: "test-client",
            clientGeneration: attempt.clientGeneration,
            schema: SchemaRef(version: attempt.schemaVersion, hash: attempt.schemaHash),
            scope: scopeID,
            rebuildID: attempt.rebuildID,
            cursor: attempt.cursor,
            limit: attempt.pageLimit
        )
        let response = RebuildResponse(
            scope: scopeID,
            records: [RebuildRecord(
                table: testTable.localSchema.tableID,
                pk: ["id": AnyCodable("r1")],
                row: row,
                rowChecksum: rowChecksum,
                serverVersion: serverVersion
            )],
            cursor: "opaque-next-token",
            hasMore: true,
            finalScopeCursor: nil,
            checksum: nil
        )
        let continuedAttempt = try processor.applyScopeRebuildPage(
            attempt: attempt,
            request: request,
            requestBody: try rebuildRequestBody(request),
            response: response,
            responseBody: try rebuildResponseBody(response),
            syncedTables: [testTable.localSchema]
        )
        XCTAssertEqual(continuedAttempt.cursor, "opaque-next-token")
        XCTAssertEqual(try db.queryOne("SELECT count FROM rebuild_apply_events", params: nil)?["count"] as Int64?, 1)

        try db.close()
        let recoveredDatabase = try SynchroDatabase(path: path)
        defer { try? recoveredDatabase.close() }
        let recoveredProcessor = PullProcessor(database: recoveredDatabase)
        let recoveredAttempt = try recoveredProcessor.beginScopeRebuild(
            scopeID: scopeID,
            clientGeneration: 1,
            schemaVersion: 1,
            schemaHash: protocolTestSchemaHash,
            pageLimit: 100,
            syncedTables: [testTable.localSchema]
        )
        XCTAssertEqual(recoveredAttempt, continuedAttempt)

        let replayedAttempt = try recoveredProcessor.applyScopeRebuildPage(
            attempt: attempt,
            request: request,
            requestBody: try rebuildRequestBody(request),
            response: response,
            responseBody: try rebuildResponseBody(response),
            syncedTables: [testTable.localSchema]
        )
        XCTAssertEqual(replayedAttempt, continuedAttempt)
        XCTAssertEqual(
            try recoveredDatabase.queryOne("SELECT count FROM rebuild_apply_events", params: nil)?["count"] as Int64?,
            1
        )
        XCTAssertEqual(
            try recoveredDatabase.query("SELECT * FROM _synchro_rebuild_page_receipts", params: nil).count,
            1
        )

        let canonicalResponseBody = try rebuildResponseBody(response)
        let byteDifferentResponseBody = Data(
            (" " + String(decoding: canonicalResponseBody, as: UTF8.self)).utf8
        )
        try Integrity.validateCanonicalWireJSON(byteDifferentResponseBody)
        XCTAssertThrowsError(try recoveredProcessor.applyScopeRebuildPage(
            attempt: attempt,
            request: request,
            requestBody: try rebuildRequestBody(request),
            response: response,
            responseBody: byteDifferentResponseBody,
            syncedTables: [testTable.localSchema]
        ))

        let restartedAttempt = try recoveredProcessor.restartScopeRebuild(
            scopeID: scopeID,
            clientGeneration: 1,
            schemaVersion: 1,
            schemaHash: protocolTestSchemaHash,
            pageLimit: 100,
            syncedTables: [testTable.localSchema]
        )
        XCTAssertNotEqual(restartedAttempt.rebuildID, attempt.rebuildID)
        XCTAssertNil(restartedAttempt.cursor)
        XCTAssertEqual(
            try recoveredDatabase.query(
                "SELECT * FROM _synchro_rebuild_page_receipts WHERE rebuild_id = ?",
                params: [attempt.rebuildID]
            ).count,
            0
        )
    }

    func testTerminalChecksumUsesStoredScopeChecksumAfterConflictReconciliationBeforeEcho() throws {
        let (db, pullProcessor) = try makeTestEnv()
        let scopeID = "orders:conflict"
        let recordID = "conflict-before-echo"
        let initialVersion = "2026-01-01T00:00:00.000000Z"
        let initialScopeChecksum = try installCanonicalScopeRow(
            db,
            scopeID: scopeID,
            recordID: recordID,
            shipAddress: "before",
            serverVersion: initialVersion
        )
        _ = try db.execute("UPDATE orders SET ship_address = ? WHERE id = ?", params: ["local", recordID])
        let tracker = ChangeTracker(database: db)
        let sent = try XCTUnwrap(try tracker.pendingChanges().first)
        let serverVersion = "2026-01-02T00:00:00.000000Z"
        let canonicalRow = orderRow(recordID: recordID, shipAddress: "canonical", updatedAt: serverVersion)
        let rejected = try makeRejectedMutation(
            mutationID: sent.mutationID,
            schema: testTable.localSchema,
            pk: ["id": AnyCodable(recordID)],
            status: .conflict,
            code: .versionConflict,
            message: "server version is newer",
            serverRow: canonicalRow,
            serverVersion: serverVersion
        )

        _ = try PushProcessor(database: db, changeTracker: tracker).applyRejected(
            rejected: [rejected],
            syncedTables: [testTable.localSchema],
            sentPending: [sent.mutationID: sent]
        )
        try applyTerminalScopeChecksum(pullProcessor, scopeID: scopeID, checksum: initialScopeChecksum)

        XCTAssertEqual(try localScopeChecksum(db, scopeID: scopeID), initialScopeChecksum)
    }

    func testTerminalChecksumUsesStoredScopeChecksumAfterAcceptedReconciliationBeforeEcho() throws {
        let (db, pullProcessor) = try makeTestEnv()
        let scopeID = "orders:accepted"
        let recordID = "accepted-before-echo"
        let initialVersion = "2026-01-01T00:00:00.000000Z"
        let initialScopeChecksum = try installCanonicalScopeRow(
            db,
            scopeID: scopeID,
            recordID: recordID,
            shipAddress: "before",
            serverVersion: initialVersion
        )
        _ = try db.execute("UPDATE orders SET ship_address = ? WHERE id = ?", params: ["local", recordID])
        let tracker = ChangeTracker(database: db)
        let sent = try XCTUnwrap(try tracker.pendingChanges().first)
        let serverVersion = "2026-01-02T00:00:00.000000Z"
        let canonicalRow = orderRow(recordID: recordID, shipAddress: "canonical", updatedAt: serverVersion)
        let accepted = try makeAcceptedMutation(
            mutationID: sent.mutationID,
            schema: testTable.localSchema,
            pk: ["id": AnyCodable(recordID)],
            status: .applied,
            serverRow: canonicalRow,
            serverVersion: serverVersion
        )

        _ = try PushProcessor(database: db, changeTracker: tracker).applyAccepted(
            accepted: [accepted],
            syncedTables: [testTable.localSchema],
            sentPending: [sent.mutationID: sent]
        )
        try applyTerminalScopeChecksum(pullProcessor, scopeID: scopeID, checksum: initialScopeChecksum)

        XCTAssertEqual(try localScopeChecksum(db, scopeID: scopeID), initialScopeChecksum)

        _ = try db.execute("UPDATE orders SET ship_address = ? WHERE id = ?", params: ["later-local", recordID])
        let historicalSent = try XCTUnwrap(tracker.pendingChanges().first)
        let targetHash = String(repeating: "f", count: 64)
        try SchemaManager(database: db).reconcileLocalSchema(
            schemaVersion: 2, schemaHash: targetHash, tables: [testTable],
            scopeCursorUpdates: [scopeID: "target-before-replay"]
        )
        let replayVersion = "2026-01-03T00:00:00.000000Z"
        let replayRow = orderRow(recordID: recordID, shipAddress: "replayed-server", updatedAt: replayVersion)
        let historicalAccepted = try makeAcceptedMutation(
            mutationID: historicalSent.mutationID, schema: testTable,
            pk: ["id": AnyCodable(recordID)], status: .applied,
            serverRow: replayRow, serverVersion: replayVersion
        )
        _ = try PushProcessor(database: db, changeTracker: tracker).applyAccepted(
            accepted: [historicalAccepted], syncedTables: [testTable],
            sentPending: [historicalSent.mutationID: historicalSent]
        )
        XCTAssertTrue(try tracker.pendingChanges().isEmpty)
        let historicalOutcomeBefore = try db.query(
            "SELECT accepted_json FROM _synchro_pending_changes WHERE mutation_id = ?",
            params: [historicalSent.mutationID]
        )
        let partialVersion = "2026-01-04T00:00:00.000000Z"
        let partialRow = orderRow(recordID: "partial-row", shipAddress: "partial-server", updatedAt: partialVersion)
        let partialDigest = try Integrity.rowDigest(
            schemaHash: targetHash, table: testTable,
            pk: ["id": AnyCodable("partial-row")], row: partialRow, serverVersion: partialVersion
        )
        var corruptedRow = partialRow
        corruptedRow["ship_address"] = AnyCodable("corrupted")
        let corruptChange = ChangeRecord(
            scope: scopeID, table: testTable.tableID, op: .upsert,
            pk: ["id": AnyCodable("partial-row")], row: corruptedRow,
            rowChecksum: partialDigest.checksum, serverVersion: partialVersion
        )
        XCTAssertThrowsError(try pullProcessor.applyScopeChanges(
            changes: [corruptChange], syncedTables: [testTable],
            scopeCursors: [scopeID: "corrupt-after"], checksums: nil, schemaHash: targetHash
        )) { error in
            guard case SynchroError.invalidResponse = error else {
                return XCTFail("Incoming row corruption must remain a strict error")
            }
        }
        XCTAssertEqual(try db.readTransaction { try SynchroMeta.getScope($0, scopeID: scopeID)?.cursor }, "target-before-replay")
        XCTAssertNil(try db.queryOne("SELECT id FROM orders WHERE id = ?", params: ["partial-row"]))
        let partialChange = ChangeRecord(
            scope: scopeID, table: testTable.tableID, op: .upsert,
            pk: ["id": AnyCodable("partial-row")], row: partialRow,
            rowChecksum: partialDigest.checksum, serverVersion: partialVersion
        )
        try pullProcessor.applyScopeChanges(
            changes: [partialChange], syncedTables: [testTable],
            scopeCursors: [scopeID: "target-partial"], checksums: nil, schemaHash: targetHash
        )
        try db.readTransaction { connection in
            let scope = try XCTUnwrap(SynchroMeta.getScope(connection, scopeID: scopeID))
            XCTAssertEqual(scope.cursor, "target-partial")
            XCTAssertNil(scope.checksum)
            XCTAssertEqual(scope.localChecksum, "")
            XCTAssertEqual(scope.generation, 0)
        }
        let replayDigest = try Integrity.rowDigest(
            schemaHash: targetHash, table: testTable,
            pk: ["id": AnyCodable(recordID)], row: replayRow, serverVersion: replayVersion
        )
        let targetScopeChecksum = try Integrity.scopeDigest(
            schemaHash: targetHash, scopeID: scopeID,
            entries: [(identity: replayDigest.identity, digest: replayDigest.checksum),
                      (identity: partialDigest.identity, digest: partialDigest.checksum)]
        )
        let rowsBeforeTerminal = try db.query("SELECT * FROM orders ORDER BY id", params: nil)
        let provenanceBeforeTerminal = try db.query("SELECT * FROM _synchro_scope_rows ORDER BY record_id", params: nil)
        try pullProcessor.applyScopeChanges(
            changes: [], syncedTables: [testTable],
            scopeCursors: [scopeID: "unverified-terminal"],
            checksums: [scopeID: targetScopeChecksum], schemaHash: targetHash
        )
        try db.readTransaction { connection in
            let scope = try XCTUnwrap(SynchroMeta.getScope(connection, scopeID: scopeID))
            XCTAssertNil(scope.cursor)
            XCTAssertNil(scope.checksum)
            XCTAssertEqual(scope.localChecksum, "")
            XCTAssertEqual(scope.generation, 0)
        }
        XCTAssertEqual(try db.query("SELECT * FROM orders ORDER BY id", params: nil), rowsBeforeTerminal)
        XCTAssertEqual(try db.query("SELECT * FROM _synchro_scope_rows ORDER BY record_id", params: nil), provenanceBeforeTerminal)

        let attempt = try pullProcessor.beginScopeRebuild(
            scopeID: scopeID, clientGeneration: 1, schemaVersion: 2,
            schemaHash: targetHash, pageLimit: 100, syncedTables: [testTable]
        )
        let request = RebuildRequest(
            clientID: "test-client", clientGeneration: 1,
            schema: SchemaRef(version: 2, hash: targetHash), scope: scopeID,
            rebuildID: attempt.rebuildID, cursor: nil, limit: 100
        )
        let response = RebuildResponse(
            scope: scopeID,
            records: [
                RebuildRecord(table: testTable.tableID, pk: ["id": AnyCodable(recordID)], row: replayRow,
                              rowChecksum: replayDigest.checksum, serverVersion: replayVersion),
                RebuildRecord(table: testTable.tableID, pk: ["id": AnyCodable("partial-row")], row: partialRow,
                              rowChecksum: partialDigest.checksum, serverVersion: partialVersion),
            ],
            cursor: nil, hasMore: false, finalScopeCursor: "rebuilt-target-cursor", checksum: targetScopeChecksum
        )
        _ = try pullProcessor.applyScopeRebuildPage(
            attempt: attempt, request: request, requestBody: try rebuildRequestBody(request),
            response: response, responseBody: try rebuildResponseBody(response), syncedTables: [testTable]
        )
        XCTAssertEqual(try localScopeChecksum(db, scopeID: scopeID), targetScopeChecksum)
        XCTAssertEqual(try db.readTransaction { try SynchroMeta.getScope($0, scopeID: scopeID)?.cursor }, "rebuilt-target-cursor")
        XCTAssertEqual(try db.query(
            "SELECT accepted_json FROM _synchro_pending_changes WHERE mutation_id = ?",
            params: [historicalSent.mutationID]
        ), historicalOutcomeBefore)
        XCTAssertTrue(try tracker.pendingChanges().isEmpty)
    }

    func testTerminalChecksumUsesStoredScopeChecksumAfterRowlessConflictBeforeEcho() throws {
        let (db, pullProcessor) = try makeTestEnv()
        let scopeID = "orders:rowless-conflict"
        let recordID = "rowless-conflict-before-echo"
        let initialScopeChecksum = try installCanonicalScopeRow(
            db,
            scopeID: scopeID,
            recordID: recordID,
            shipAddress: "before",
            serverVersion: "2026-01-01T00:00:00.000000Z"
        )
        _ = try db.execute("DELETE FROM orders WHERE id = ?", params: [recordID])
        let tracker = ChangeTracker(database: db)
        let sent = try XCTUnwrap(try tracker.pendingChanges().first)
        let absenceVersion = "2026-01-02T00:00:00.000000Z"
        let rejected = try makeRejectedMutation(
            mutationID: sent.mutationID,
            schema: testTable.localSchema,
            pk: ["id": AnyCodable(recordID)],
            status: .conflict,
            code: .rowDeleted,
            message: "row was deleted",
            serverVersion: absenceVersion
        )

        _ = try PushProcessor(database: db, changeTracker: tracker).applyRejected(
            rejected: [rejected],
            syncedTables: [testTable.localSchema],
            sentPending: [sent.mutationID: sent]
        )
        XCTAssertNil(try db.queryOne("SELECT id FROM orders WHERE id = ?", params: [recordID]))
        XCTAssertNil(try db.readTransaction {
            try SynchroMeta.getRowMetadata($0, tableName: self.testTable.tableName, recordID: recordID)?.rowChecksum
        })

        try applyTerminalScopeChecksum(pullProcessor, scopeID: scopeID, checksum: initialScopeChecksum)

        XCTAssertEqual(try localScopeChecksum(db, scopeID: scopeID), initialScopeChecksum)
    }

    func testTerminalChecksumUsesNormalRecomputeAfterPullEchoUpdatesScopeRow() throws {
        let (db, pullProcessor) = try makeTestEnv()
        let scopeID = "orders:echo"
        let recordID = "echo-updates-provenance"
        let initialVersion = "2026-01-01T00:00:00.000000Z"
        _ = try installCanonicalScopeRow(
            db,
            scopeID: scopeID,
            recordID: recordID,
            shipAddress: "before",
            serverVersion: initialVersion
        )
        _ = try db.execute("UPDATE orders SET ship_address = ? WHERE id = ?", params: ["local", recordID])
        let tracker = ChangeTracker(database: db)
        let sent = try XCTUnwrap(try tracker.pendingChanges().first)
        let serverVersion = "2026-01-02T00:00:00.000000Z"
        let canonicalRow = orderRow(recordID: recordID, shipAddress: "canonical", updatedAt: serverVersion)
        let accepted = try makeAcceptedMutation(
            mutationID: sent.mutationID,
            schema: testTable.localSchema,
            pk: ["id": AnyCodable(recordID)],
            status: .applied,
            serverRow: canonicalRow,
            serverVersion: serverVersion
        )
        _ = try PushProcessor(database: db, changeTracker: tracker).applyAccepted(
            accepted: [accepted],
            syncedTables: [testTable.localSchema],
            sentPending: [sent.mutationID: sent]
        )
        let canonicalScopeChecksum = try scopeChecksum(
            scopeID: scopeID,
            schema: testTable.localSchema,
            row: canonicalRow,
            serverVersion: serverVersion
        )
        let echo = try makeChangeRecord(
            scope: scopeID,
            schema: testTable.localSchema,
            op: .upsert,
            pk: ["id": AnyCodable(recordID)],
            row: canonicalRow,
            serverVersion: serverVersion
        )

        try pullProcessor.applyScopeChanges(
            changes: [echo],
            syncedTables: [testTable.localSchema],
            scopeCursors: [scopeID: "12"],
            checksums: [scopeID: canonicalScopeChecksum],
            schemaHash: protocolTestSchemaHash
        )

        XCTAssertEqual(try localScopeChecksum(db, scopeID: scopeID), canonicalScopeChecksum)
    }

    func testTerminalChecksumRejectsUntrackedLocalMutation() throws {
        let (db, pullProcessor) = try makeTestEnv()
        let scopeID = "orders:untracked"
        let recordID = "untracked-local-mutation"
        let initialScopeChecksum = try installCanonicalScopeRow(
            db,
            scopeID: scopeID,
            recordID: recordID,
            shipAddress: "before",
            serverVersion: "2026-01-01T00:00:00.000000Z"
        )
        try db.writeSyncLockedTransaction { connection in
            try connection.execute(
                sql: "UPDATE orders SET ship_address = ? WHERE id = ?",
                arguments: ["mutated", recordID]
            )
        }
        let validScopeID = "orders:valid"
        let validChecksum = try installCanonicalScopeRow(
            db, scopeID: validScopeID, recordID: "valid-row", shipAddress: "valid",
            serverVersion: "2026-01-01T00:00:00.000000Z"
        )
        let rowsBefore = try db.query("SELECT * FROM orders ORDER BY id", params: nil)
        let pendingBefore = try ChangeTracker(database: db).inspectPendingMutations()
        // 02-client-contract.mdx:766-783 requires scoped rebuild, not unverified checksum acceptance.
        try pullProcessor.applyScopeChanges(
            changes: [],
            syncedTables: [testTable],
            scopeCursors: [scopeID: "unverified-after", validScopeID: "valid-after"],
            checksums: [scopeID: initialScopeChecksum, validScopeID: validChecksum],
            schemaHash: protocolTestSchemaHash
        )
        try db.readTransaction { connection in
            let invalidated = try XCTUnwrap(SynchroMeta.getScope(connection, scopeID: scopeID))
            XCTAssertNil(invalidated.cursor)
            XCTAssertNil(invalidated.checksum)
            XCTAssertEqual(invalidated.localChecksum, "")
            XCTAssertEqual(invalidated.generation, 0)
            let valid = try XCTUnwrap(SynchroMeta.getScope(connection, scopeID: validScopeID))
            XCTAssertEqual(valid.cursor, "valid-after")
            XCTAssertEqual(try JSONDecoder.synchroDecoder().decode(
                ChecksumObject.self, from: Data(try XCTUnwrap(valid.checksum).utf8)
            ), validChecksum)
        }
        XCTAssertEqual(try db.query("SELECT * FROM orders ORDER BY id", params: nil), rowsBefore)
        XCTAssertEqual(try ChangeTracker(database: db).inspectPendingMutations(), pendingBefore)
        XCTAssertThrowsError(try db.readTransaction { connection in
            try PullProcessor.recomputeScopeChecksum(
                db: connection, scopeID: scopeID, schemaHash: protocolTestSchemaHash,
                tablesByName: [testTable.tableName: testTable]
            )
        }) { XCTAssertEqual($0 as? ScopeChecksumMismatchError, ScopeChecksumMismatchError(scopeID: scopeID)) }
        try db.writeTransaction { connection in
            try connection.execute(
                sql: "UPDATE _synchro_row_versions SET row_checksum = ? WHERE record_id = ?",
                arguments: ["invalid-checksum", recordID]
            )
        }
        XCTAssertThrowsError(try applyTerminalScopeChecksum(pullProcessor, scopeID: scopeID, checksum: initialScopeChecksum)) { error in
            guard case SynchroError.invalidResponse = error else {
                return XCTFail("Malformed stored metadata must remain a strict error")
            }
        }
    }

    func testTerminalChecksumUsesValidatedServerDigestForTerminalRejectedProjection() throws {
        let (db, processor) = try makeTestEnv()
        let scopeID = "orders:user1"
        let serverVersion = "2026-01-02T00:00:00.000000Z"
        let serverRow: [String: AnyCodable] = [
            "id": AnyCodable("w1"),
            "ship_address": AnyCodable("server"),
            "updated_at": AnyCodable(serverVersion),
            "deleted_at": AnyCodable(NSNull()),
        ]
        let rowDigest = try Integrity.rowDigest(
            schemaHash: protocolTestSchemaHash,
            table: testTable,
            pk: ["id": AnyCodable("w1")],
            row: serverRow,
            serverVersion: serverVersion
        )
        let scopeDigest = try scopeChecksum(
            scopeID: scopeID,
            schema: testTable,
            row: serverRow,
            serverVersion: serverVersion
        )
        try addScopeRow(db, scopeID: scopeID, recordID: "w1", checksum: rowDigest.checksum.digest)
        try insertOrder(db, id: "w1", shipAddress: "local", updatedAt: "2026-01-01T00:00:00.000000Z")
        try db.writeTransaction { conn in
            try SynchroMeta.upsertRowVersion(
                conn,
                tableName: testTable.tableName,
                recordID: "w1",
                serverVersion: serverVersion,
                rowChecksum: rowDigest.checksum
            )
            try SynchroMeta.upsertRejectedMutation(
                conn,
                mutationID: UUID().uuidString.lowercased(),
                tableName: testTable.tableName,
                recordID: "w1",
                status: "rejected_terminal",
                code: "policy_rejected",
                message: "not allowed",
                serverRow: nil,
                serverVersion: nil
            )
        }

        try processor.applyScopeChanges(
            changes: [],
            syncedTables: [testTable.localSchema],
            scopeCursors: [scopeID: "11"],
            checksums: [scopeID: scopeDigest],
            schemaHash: protocolTestSchemaHash
        )

        XCTAssertEqual(try db.queryOne("SELECT ship_address FROM orders WHERE id = 'w1'", params: nil)?["ship_address"] as String?, "local")
        XCTAssertEqual(
            try db.queryOne("SELECT checksum FROM _synchro_scopes WHERE scope_id = ?", params: [scopeID])?["checksum"] as String?,
            try String(data: JSONEncoder.synchroEncoder().encode(scopeDigest), encoding: .utf8)
        )
    }

    func testPullRoundTripsBytesAsBlob() throws {
        let (db, processor) = try makeTestEnv(schema: bytesTable)
        let scopeID = "binary:user1"
        try addScopeRow(db, scopeID: scopeID, recordID: "b1", tableName: bytesTable.tableName)
        let serverVersion = "2026-01-02T00:00:00.000000Z"
        let encoded = "AAH_"
        let row: [String: AnyCodable] = [
            "id": AnyCodable("b1"),
            "payload": AnyCodable(encoded),
            "updated_at": AnyCodable(serverVersion),
            "deleted_at": AnyCodable(NSNull()),
        ]
        let change = try makeChangeRecord(
            scope: scopeID,
            schema: bytesTable,
            op: .upsert,
            pk: ["id": AnyCodable("b1")],
            row: row,
            serverVersion: serverVersion
        )
        try processor.applyScopeChanges(
            changes: [change],
            syncedTables: [bytesTable.localSchema],
            scopeCursors: [scopeID: "11"],
            checksums: nil,
            schemaHash: protocolTestSchemaHash
        )

        let stored = try db.queryOne("SELECT payload FROM binary_rows WHERE id = 'b1'", params: nil)?["payload"] as Data?
        XCTAssertEqual(stored, Data([0x00, 0x01, 0xff]))
    }

    func testApplyScopeDeletePreservesCanonicalDeletedAt() throws {
        let (db, processor) = try makeTestEnv()

        try db.writeTransaction { conn in
            try SynchroMeta.setSyncLock(conn, locked: true)
            try SynchroMeta.upsertScope(conn, scopeID: "orders:user1", cursor: "10", checksum: nil)
            try SynchroMeta.upsertScopeRow(
                conn,
                scopeID: "orders:user1",
                tableName: "orders",
                recordID: "w1",
                checksum: "{\"algorithm\":\"sha256\",\"digest\":\"0000000000000000000000000000000000000000000000000000000000000000\",\"encoding\":\"hex\",\"version\":1}",
                generation: 0
            )
        }
        _ = try db.execute(
            "INSERT INTO orders (id, ship_address, updated_at) VALUES (?, ?, ?)",
            params: ["w1", "123 Main St", "2026-01-01T10:00:00.000Z"]
        )
        try db.writeTransaction { conn in
            try SynchroMeta.setSyncLock(conn, locked: false)
        }

        let change = try makeChangeRecord(
            scope: "orders:user1",
            schema: testTable,
            op: .delete,
            pk: ["id": AnyCodable("w1")],
            row: [
                "id": AnyCodable("w1"),
                "ship_address": AnyCodable("123 Main St"),
                "updated_at": AnyCodable("2026-01-04T00:00:00.000000Z"),
                "deleted_at": AnyCodable("2026-01-04T00:00:00.000000Z"),
            ],
            serverVersion: "2026-01-04T00:00:00.000Z"
        )

        try processor.applyScopeChanges(
            changes: [change],
            syncedTables: [testTable.localSchema],
            scopeCursors: ["orders:user1": "11"],
            checksums: nil,
            schemaHash: protocolTestSchemaHash
        )

        let row = try db.queryOne("SELECT deleted_at FROM orders WHERE id = ?", params: ["w1"])
        XCTAssertEqual(row?["deleted_at"] as String?, "2026-01-04T00:00:00.000000Z")
    }

    func testApplyScopeDeleteUsesDeletedAtAsEffectiveVersion() throws {
        let (db, processor) = try makeTestEnv()

        try addScopeRow(db, scopeID: "orders:user1", recordID: "w1")
        try insertOrder(db, id: "w1", updatedAt: "2026-01-03T00:00:00.000Z")

        let change = try makeChangeRecord(
            scope: "orders:user1",
            schema: testTable,
            op: .delete,
            pk: ["id": AnyCodable("w1")],
            row: [
                "id": AnyCodable("w1"),
                "ship_address": AnyCodable("123 Main St"),
                "updated_at": AnyCodable("2026-01-03T00:00:00.000000Z"),
                "deleted_at": AnyCodable("2026-01-04T00:00:00.000000Z"),
            ],
            serverVersion: "2026-01-04T00:00:00.000Z"
        )

        try processor.applyScopeChanges(
            changes: [change],
            syncedTables: [testTable.localSchema],
            scopeCursors: ["orders:user1": "11"],
            checksums: nil,
            schemaHash: protocolTestSchemaHash
        )

        let row = try db.queryOne(
            "SELECT updated_at, deleted_at FROM orders WHERE id = ?",
            params: ["w1"]
        )
        XCTAssertEqual(row?["updated_at"] as String?, "2026-01-03T00:00:00.000000Z")
        XCTAssertEqual(row?["deleted_at"] as String?, "2026-01-04T00:00:00.000000Z")
    }

    func testApplyScopeDeleteWithoutRowRemovesOrphanedRecordAndLeavesQueueEmpty() throws {
        let (db, processor) = try makeTestEnv()

        try addScopeRow(db, scopeID: "orders:user1", recordID: "w1")
        try insertOrder(db, id: "w1", updatedAt: "2026-01-03T00:00:00.000Z")

        let change = try makeChangeRecord(
            scope: "orders:user1",
            schema: testTable,
            op: .delete,
            pk: ["id": AnyCodable("w1")],
            row: nil,
            serverVersion: "2026-01-04T00:00:00.000Z"
        )

        try processor.applyScopeChanges(
            changes: [change],
            syncedTables: [testTable.localSchema],
            scopeCursors: ["orders:user1": "11"],
            checksums: nil,
            schemaHash: protocolTestSchemaHash
        )

        let row = try db.queryOne("SELECT id FROM orders WHERE id = ?", params: ["w1"])
        XCTAssertNil(row)
        XCTAssertEqual(try pendingChangeCount(db), 0)
    }

    func testApplyScopeDeleteRejectsRowWithoutDeletedAt() throws {
        let (db, processor) = try makeTestEnv()

        try addScopeRow(db, scopeID: "orders:user1", recordID: "w1")
        try insertOrder(db, id: "w1", updatedAt: "2026-01-03T00:00:00.000Z")

        let change = try makeChangeRecord(
            scope: "orders:user1",
            schema: testTable,
            op: .delete,
            pk: ["id": AnyCodable("w1")],
            row: [
                "id": AnyCodable("w1"),
                "ship_address": AnyCodable("123 Main St"),
                "updated_at": AnyCodable("2026-01-04T00:00:00.000000Z"),
                "deleted_at": AnyCodable(NSNull())
            ],
            serverVersion: "2026-01-04T00:00:00.000Z"
        )

        XCTAssertThrowsError(
            try processor.applyScopeChanges(
                changes: [change],
                syncedTables: [testTable.localSchema],
                scopeCursors: ["orders:user1": "11"],
                checksums: nil,
                schemaHash: protocolTestSchemaHash
            )
        )
    }

    func testFinalizeScopeRebuildRemovesOrphanedRecordAndLeavesQueueEmpty() throws {
        let (db, processor) = try makeTestEnv()

        try addScopeRow(db, scopeID: "orders:user1", recordID: "w1", generation: 1)
        try insertOrder(db, id: "w1", updatedAt: "2026-01-03T00:00:00.000Z")

        let attempt = LocalRebuildAttempt(
            scopeID: "orders:user1",
            rebuildID: UUID().uuidString.lowercased(),
            clientGeneration: 1,
            schemaVersion: 1,
            schemaHash: protocolTestSchemaHash,
            generation: 2,
            cursor: nil,
            pageLimit: 100
        )
        try applyEmptyFinalRebuild(db, processor: processor, attempt: attempt)

        let row = try db.queryOne("SELECT id FROM orders WHERE id = ?", params: ["w1"])
        XCTAssertNil(row)
        XCTAssertEqual(try pendingChangeCount(db), 0)
    }

    func testFinalizeScopeRebuildKeepsRecordBackedByAnotherScope() throws {
        let (db, processor) = try makeTestEnv()

        try addScopeRow(db, scopeID: "orders:user1", recordID: "w1", generation: 1)
        try addScopeRow(db, scopeID: "orders:shared", recordID: "w1", generation: 4)
        try insertOrder(db, id: "w1", updatedAt: "2026-01-03T00:00:00.000Z")

        let attempt = LocalRebuildAttempt(
            scopeID: "orders:user1",
            rebuildID: UUID().uuidString.lowercased(),
            clientGeneration: 1,
            schemaVersion: 1,
            schemaHash: protocolTestSchemaHash,
            generation: 2,
            cursor: nil,
            pageLimit: 100
        )
        try applyEmptyFinalRebuild(db, processor: processor, attempt: attempt)

        let row = try db.queryOne("SELECT id FROM orders WHERE id = ?", params: ["w1"])
        XCTAssertNotNil(row)
        XCTAssertEqual(try pendingChangeCount(db), 0)
    }

    func testRemoveScopeRemovesOrphanedRecordAndLeavesQueueEmpty() throws {
        let (db, processor) = try makeTestEnv()

        try addScopeRow(db, scopeID: "orders:user1", recordID: "w1")
        try insertOrder(db, id: "w1", updatedAt: "2026-01-03T00:00:00.000Z")

        try processor.removeScope(scopeID: "orders:user1", syncedTables: [testTable.localSchema])

        let row = try db.queryOne("SELECT id FROM orders WHERE id = ?", params: ["w1"])
        XCTAssertNil(row)
        XCTAssertEqual(try pendingChangeCount(db), 0)
    }

    func testRowlessDeletePreservesChecksumOnlyForMatchingServerVersion() throws {
        let (db, processor) = try makeTestEnv()
        let scopeID = "orders:user1"
        let matchingID = "rowless-delete-match"
        let advancedID = "rowless-delete-advance"
        let matchingVersion = "2026-01-10T00:00:00.000000Z"
        let priorVersion = "2026-01-01T00:00:00.000000Z"
        let advancedVersion = "2026-01-02T00:00:00.000000Z"
        let matchingChecksum = ChecksumObject(algorithm: "sha256", version: 1, encoding: "hex", digest: String(repeating: "a", count: 64))
        let priorChecksum = ChecksumObject(algorithm: "sha256", version: 1, encoding: "hex", digest: String(repeating: "b", count: 64))

        _ = try installCanonicalScopeRow(
            db,
            scopeID: scopeID,
            recordID: matchingID,
            shipAddress: "matching",
            serverVersion: matchingVersion
        )
        _ = try installCanonicalScopeRow(
            db,
            scopeID: scopeID,
            recordID: advancedID,
            shipAddress: "advanced",
            serverVersion: priorVersion
        )
        try db.writeSyncLockedTransaction { conn in
            try SynchroMeta.upsertRowVersion(
                conn,
                tableName: self.testTable.tableName,
                recordID: matchingID,
                serverVersion: matchingVersion,
                rowChecksum: matchingChecksum
            )
            try SynchroMeta.upsertRowVersion(
                conn,
                tableName: self.testTable.tableName,
                recordID: advancedID,
                serverVersion: priorVersion,
                rowChecksum: priorChecksum
            )
        }

        let matchingDelete = ChangeRecord(
            scope: scopeID,
            table: testTable.tableID,
            op: .delete,
            pk: ["id": AnyCodable(matchingID)],
            row: nil,
            rowChecksum: nil,
            serverVersion: matchingVersion
        )
        let advancedDelete = ChangeRecord(
            scope: scopeID,
            table: testTable.tableID,
            op: .delete,
            pk: ["id": AnyCodable(advancedID)],
            row: nil,
            rowChecksum: nil,
            serverVersion: advancedVersion
        )

        try processor.applyScopeChanges(
            changes: [matchingDelete, advancedDelete],
            syncedTables: [testTable.localSchema],
            scopeCursors: [:],
            checksums: nil,
            schemaHash: protocolTestSchemaHash
        )

        let matchingMeta = try db.readTransaction {
            try SynchroMeta.getRowMetadata($0, tableName: self.testTable.tableName, recordID: matchingID)
        }
        let advancedMeta = try db.readTransaction {
            try SynchroMeta.getRowMetadata($0, tableName: self.testTable.tableName, recordID: advancedID)
        }
        XCTAssertEqual(matchingMeta?.serverVersion, matchingVersion)
        XCTAssertNotNil(matchingMeta?.rowChecksum)
        XCTAssertTrue(matchingMeta?.rowChecksum?.contains(matchingChecksum.digest) == true)
        XCTAssertEqual(advancedMeta?.serverVersion, advancedVersion)
        XCTAssertNil(advancedMeta?.rowChecksum)
    }

}
