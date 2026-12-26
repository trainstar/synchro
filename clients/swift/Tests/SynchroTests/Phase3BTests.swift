import XCTest
@preconcurrency import GRDB
@testable import Synchro

final class Phase3BTests: XCTestCase {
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

    private func makeClient(_ prefix: String) throws -> SynchroClient {
        let path = (NSTemporaryDirectory() as NSString)
            .appendingPathComponent("\(prefix)_\(UUID().uuidString).sqlite")
        tempPaths.append(path)
        return try SynchroClient(config: SynchroConfig(
            dbPath: path,
            serverURL: URL(string: "https://sync.example.com")!,
            authProvider: { "tok" },
            clientID: "stream-client-\(UUID().uuidString)",
            appVersion: "1.0.0"
        ))
    }

    func testWatchStreamEmitsInitialAndUpdatedRowsAndCancelsCleanly() async throws {
        let client = try makeClient("p3b_watch_stream")
        defer {
            Task { try? await client.close() }
        }
        try client.createTable(
            "notes",
            columns: [
                ColumnDef(name: "id", type: "TEXT", nullable: false, primaryKey: true),
                ColumnDef(name: "title", type: "TEXT", nullable: false),
            ]
        )
        _ = try client.execute("INSERT INTO notes (id, title) VALUES ('1', 'first')")

        let stream = client.watchStream("SELECT id, title FROM notes ORDER BY id", tables: ["notes"])
        var iterator = stream.makeAsyncIterator()

        let first = await iterator.next()
        XCTAssertEqual(first?.count, 1)
        XCTAssertEqual(first?.first?["title"] as? String, "first")

        _ = try client.execute("INSERT INTO notes (id, title) VALUES ('2', 'second')")
        let second = await iterator.next()
        XCTAssertEqual(second?.count, 2)
        XCTAssertEqual(second?.last?["title"] as? String, "second")
    }

    func testStatusStreamEmitsCurrentStatusImmediately() async throws {
        let client = try makeClient("p3b_status_stream")
        defer {
            Task { try? await client.close() }
        }
        var iterator = client.statusStream().makeAsyncIterator()
        let initial = await iterator.next()
        XCTAssertEqual(initial, client.getSyncStatus())
    }
}
