import XCTest
import os
@preconcurrency import GRDB
@testable import Synchro

final class Phase2CTests: XCTestCase {
    private var tempPaths: [String] = []

    override func tearDown() {
        for path in tempPaths {
            try? FileManager.default.removeItem(atPath: path)
            try? FileManager.default.removeItem(atPath: path + "-wal")
            try? FileManager.default.removeItem(atPath: path + "-shm")
        }
        tempPaths.removeAll()
        super.tearDown()
    }

    private func makeTempDBPath(_ prefix: String) -> String {
        let path = (NSTemporaryDirectory() as NSString)
            .appendingPathComponent("\(prefix)_\(UUID().uuidString).sqlite")
        tempPaths.append(path)
        return path
    }

    func testVerifiedCleanDigestReusesCachedDigestOnIdlePullAndInvalidatesOnWrite() throws {
        let db = try SynchroDatabase(path: makeTempDBPath("p2c_digest"))
        defer { try? db.close() }
        let schemaManager = SchemaManager(database: db)
        let table = try protocolOrdersSchemaManifest().localTables()[0]
        try schemaManager.reconcileLocalSchema(
            schemaVersion: 1,
            schemaHash: protocolTestSchemaHash,
            tables: [table]
        )

        let fakeClock = OSAllocatedUnfairLock(initialState: Int64(1_700_000_000_000))
        let pullProcessor = PullProcessor(
            database: db,
            clockMS: { fakeClock.withLock { $0 } }
        )

        try db.writeTransaction { conn in
            try SynchroMeta.setInt64(conn, key: .clientGeneration, value: 1)
            try SynchroMeta.upsertScope(conn, scopeID: "orders:u1", cursor: "c0", checksum: nil, generation: 1, localChecksum: "")
        }

        let emptyChecksum = try db.readTransaction { conn in
            try pullProcessor.computeScopeChecksum(
                db: conn,
                scopeID: "orders:u1",
                schemaHash: protocolTestSchemaHash,
                tablesByName: [table.tableName: table]
            )
        }

        // First terminal pull performs full scope digest computation.
        try pullProcessor.applyScopeChanges(
            changes: [],
            syncedTables: [table],
            scopeCursors: ["orders:u1": "c1"],
            checksums: ["orders:u1": emptyChecksum],
            schemaHash: protocolTestSchemaHash
        )
        XCTAssertEqual(pullProcessor.fullScopeChecksumComputations, 1)

        // Second unchanged terminal pull reuses verified digest with zero full recomputation.
        try pullProcessor.applyScopeChanges(
            changes: [],
            syncedTables: [table],
            scopeCursors: ["orders:u1": "c2"],
            checksums: ["orders:u1": emptyChecksum],
            schemaHash: protocolTestSchemaHash
        )
        XCTAssertEqual(pullProcessor.fullScopeChecksumComputations, 1)

        // Local application write invalidates epoch and forces full recomputation.
        _ = try db.execute(
            "INSERT INTO orders (id, ship_address, user_id, updated_at) VALUES (?, ?, ?, ?)",
            params: ["o1", "addr", "u1", "2026-01-01T00:00:00.000Z"]
        )
        try pullProcessor.applyScopeChanges(
            changes: [],
            syncedTables: [table],
            scopeCursors: ["orders:u1": "c3"],
            checksums: ["orders:u1": emptyChecksum],
            schemaHash: protocolTestSchemaHash
        )
        XCTAssertEqual(pullProcessor.fullScopeChecksumComputations, 2)

        // Periodic 24h audit forces full recomputation.
        fakeClock.withLock { $0 += PullProcessor.fullAuditIntervalMS + 1000 }
        try pullProcessor.applyScopeChanges(
            changes: [],
            syncedTables: [table],
            scopeCursors: ["orders:u1": "c4"],
            checksums: ["orders:u1": emptyChecksum],
            schemaHash: protocolTestSchemaHash
        )
        XCTAssertEqual(pullProcessor.fullScopeChecksumComputations, 3)

        // Clock rollback forces full recomputation.
        fakeClock.withLock { $0 -= 60_000 }
        try pullProcessor.applyScopeChanges(
            changes: [],
            syncedTables: [table],
            scopeCursors: ["orders:u1": "c5"],
            checksums: ["orders:u1": emptyChecksum],
            schemaHash: protocolTestSchemaHash
        )
        XCTAssertEqual(pullProcessor.fullScopeChecksumComputations, 4)
    }

    func testProtectionSurvivesClearRejectedMutationsAndTableScopedObserversIgnoreUnrelatedWrites() throws {
        let db = try SynchroDatabase(path: makeTempDBPath("p2c_protect"))
        defer { try? db.close() }

        try db.createTable("alpha", columns: [ColumnDef(name: "id", type: "TEXT", nullable: false, primaryKey: true)], options: nil)
        try db.createTable("beta", columns: [ColumnDef(name: "id", type: "TEXT", nullable: false, primaryKey: true)], options: nil)

        let alphaHits = OSAllocatedUnfairLock(initialState: 0)
        let obs = db.onChange(tables: ["alpha"]) {
            alphaHits.withLock { $0 += 1 }
        }
        defer { obs.cancel() }

        _ = try db.execute("INSERT INTO beta (id) VALUES ('b1')", params: nil)
        XCTAssertEqual(alphaHits.withLock { $0 }, 0)

        _ = try db.execute("INSERT INTO alpha (id) VALUES ('a1')", params: nil)
        XCTAssertEqual(alphaHits.withLock { $0 }, 1)

        // M05: Clearing rejected mutation inspection history must not drop authoritative row protection.
        try db.writeTransaction { conn in
            try SynchroMeta.upsertRejectedMutation(
                conn,
                mutationID: "m-term-1",
                tableName: "orders",
                recordID: "r1",
                status: "rejected_terminal",
                code: "policy_rejected",
                message: "denied",
                serverRow: nil,
                serverVersion: nil
            )
            XCTAssertTrue(try PullProcessor.isProtectedApplicationRow(db: conn, tableName: "orders", recordID: "r1"))
            try SynchroMeta.clearRejectedMutations(conn)
            XCTAssertTrue(try PullProcessor.isProtectedApplicationRow(db: conn, tableName: "orders", recordID: "r1"))
        }
    }

    func testAccountBindingRejectsMismatchedAccountBeforeApplicationSQL() throws {
        let path = makeTempDBPath("p2c_account")
        let url = URL(string: "https://sync.example.com")!
        let clientA = try SynchroClient(config: SynchroConfig(
            dbPath: path,
            serverURL: url,
            authProvider: { "tok" },
            clientID: "device-1",
            appVersion: "1.0.0",
            accountID: "user-A"
        ))
        try clientA.createTable("local_items", columns: [ColumnDef(name: "id", type: "TEXT", nullable: false, primaryKey: true)])
        let closed = XCTestExpectation(description: "close client A")
        Task {
            try? await clientA.close()
            closed.fulfill()
        }
        wait(for: [closed], timeout: 5)

        XCTAssertThrowsError(try SynchroClient(config: SynchroConfig(
            dbPath: path,
            serverURL: url,
            authProvider: { "tok" },
            clientID: "device-1",
            appVersion: "1.0.0",
            accountID: "user-B"
        )))
    }

    func testSseFrameParserHandlesFragmentedInputCrlfHeartbeatsAndLineBounds() throws {
        var parser = SseFrameParser()
        var hints: [LiveEventHint] = []
        var heartbeats = 0

        let raw = ": heartbeat\r\nevent: invalidate\r\n\r\nevent: ready\r\ndata: {}\r\n\r\nevent: invalidate\ndata: {}\n\nevent: reauth\ndata: {}\r\n\r\n"
        let bytes = Array(raw.utf8)
        // Feed 5 bytes at a time to exercise arbitrary chunk fragmentation.
        var offset = 0
        while offset < bytes.count {
            let end = min(offset + 5, bytes.count)
            try parser.feed(
                Data(bytes[offset..<end]),
                onHint: { hints.append($0) },
                onHeartbeat: { heartbeats += 1 }
            )
            offset = end
        }
        try parser.finish(onHint: { hints.append($0) }, onHeartbeat: { heartbeats += 1 })

        XCTAssertEqual(heartbeats, 1)
        XCTAssertEqual(hints, [.ready, .invalidate, .reauth])

        var boundedParser = SseFrameParser()
        let oversized = Data(repeating: 0x61, count: SseFrameParser.maxLineBytes + 32)
        XCTAssertThrowsError(try boundedParser.feed(oversized, onHint: { _ in })) { error in
            XCTAssertEqual(error as? SseFrameParserError, .lineExceedsBound)
        }
    }

    func testRoutineCompactionTakesOneCompleteLargeAtomicGroup() throws {
        let db = try SynchroDatabase(path: makeTempDBPath("large_group"))
        defer { try? db.close() }
        let old = "2025-01-01T00:00:00.000000Z"
        let now = try XCTUnwrap(ISO8601DateFormatter().date(from: "2026-01-01T00:00:00Z"))
        try db.writeTransaction { conn in
            for i in 0...300 {
                let id = "m\(i)"
                let group: String? = i == 0 ? nil : "group"
                try conn.execute(
                    sql: """
                        INSERT INTO _synchro_pending_changes
                            (mutation_id, capture_uuid, table_id, table_name, record_id, pk_field_id,
                             pk_logical_type, operation, authored_schema_version, authored_schema_hash,
                             client_version, lifecycle_state, source_kind, atomic_group_id, created_at, updated_at)
                        VALUES (?, ?, 'table-orders', 'orders', ?, 'field-id', 'string', 'insert',
                                1, ?, ?, 'accepted', 'application', ?, ?, ?)
                        """,
                    arguments: [id, id, id, protocolTestSchemaHash, old, group, old, old]
                )
            }
        }
        let result = try db.writeTransaction { try LedgerCompactor.compactEligibleHistory($0, now: now) }
        XCTAssertEqual(result.compactedMutations, 300)
        let remaining = try db.readTransaction { try String.fetchAll($0, sql: "SELECT mutation_id FROM _synchro_pending_changes") }
        XCTAssertEqual(remaining, ["m0"])
    }

    func testLedgerCompactorDoesNotStarveOlderEligibleHistoryBehindRetainedPrefix() throws {
        let db = try SynchroDatabase(path: makeTempDBPath("p2c_starve"))
        defer { try? db.close() }
        let schemaManager = SchemaManager(database: db)
        let table = try protocolOrdersSchemaManifest().localTables()[0]
        try schemaManager.reconcileLocalSchema(
            schemaVersion: 1,
            schemaHash: protocolTestSchemaHash,
            tables: [table]
        )

        let oldTs = "2025-01-01T00:00:00.000000Z"
        let recentTs = "2026-12-20T00:00:00.000000Z"
        let now = ISO8601DateFormatter().date(from: "2026-12-25T00:00:00Z")!

        try db.writeTransaction { conn in
            func insertMut(_ id: String, state: String, ts: String, dep: String? = nil) throws {
                try conn.execute(
                    sql: """
                        INSERT INTO _synchro_pending_changes
                            (mutation_id, capture_uuid, table_id, table_name, record_id, pk_field_id,
                             pk_logical_type, operation, authored_schema_version, authored_schema_hash,
                             client_version, lifecycle_state, source_kind, dependency_mutation_id,
                             created_at, updated_at)
                        VALUES (?, ?, 'table-orders', 'orders', ?, 'field-id', 'string', 'update',
                                1, ?, ?, ?, 'application', ?, ?, ?)
                        """,
                    arguments: [id, id, id, protocolTestSchemaHash, ts, state, dep, ts, ts]
                )
            }
            try insertMut("m-old-eligible", state: "accepted", ts: oldTs)
            for i in 1...5 {
                try insertMut("m-retained-\(i)", state: "accepted", ts: oldTs)
                try insertMut("m-active-\(i)", state: "unsealed", ts: recentTs, dep: "m-retained-\(i)")
            }
        }

        let result = try db.writeTransaction { conn in
            try LedgerCompactor.compactEligibleHistory(conn, maxMutations: 1, now: now)
        }
        XCTAssertEqual(result.compactedMutations, 1)
        let remaining = try db.readTransaction { conn in
            try Int.fetchOne(
                conn,
                sql: "SELECT COUNT(*) FROM _synchro_pending_changes WHERE mutation_id = 'm-old-eligible'"
            ) ?? 0
        }
        XCTAssertEqual(remaining, 0)
    }
}
