import XCTest
import GRDB
import os
@testable @_spi(Inspection) import Synchro

private func syncEngineResponse(
    _ request: URLRequest,
    statusCode: Int = 200,
    body: Data,
    headerFields: [String: String]? = ["Content-Type": "application/json"]
) -> (HTTPURLResponse, Data) {
    (
        HTTPURLResponse(
            url: request.url!,
            statusCode: statusCode,
            httpVersion: nil,
            headerFields: headerFields
        )!,
        body
    )
}

private func syncEngineJSONData(_ value: Any) throws -> Data {
    try JSONSerialization.data(withJSONObject: value)
}

private func syncEnginePullData(scopeID: String, cursor: String) throws -> Data {
    let checksum = protocolEmptyScopeChecksum(scopeID: scopeID)
    let checksumJSON = try JSONSerialization.jsonObject(
        with: JSONEncoder.synchroEncoder().encode(checksum)
    )
    return try syncEngineJSONData([
        "changes": [] as [Any],
        "scope_set_version": 1,
        "scope_cursors": [scopeID: cursor],
        "scope_updates": ["add": [] as [Any], "remove": [] as [Any]],
        "rebuild": [] as [Any],
        "has_more": false,
        "checksums": [scopeID: checksumJSON],
    ])
}

private func syncEngineAcceptedPushOutcome(
    mutation: [String: Any],
    schema: LocalSchemaTable,
    updatedAt: String,
    serverVersion: String
) throws -> [String: Any] {
    let pk = mutation["pk"] as! [String: Any]
    let columns = mutation["columns"] as? [String: Any] ?? [:]
    var serverRow = columns
    serverRow["field-id"] = pk["field-id"]
    serverRow["field-updated-at"] = updatedAt
    serverRow["field-deleted-at"] = NSNull()
    let rowChecksum = try Integrity.rowDigest(
        schemaHash: protocolTestSchemaHash,
        table: schema,
        pk: pk.mapValues(AnyCodable.init),
        row: serverRow.mapValues(AnyCodable.init),
        serverVersion: serverVersion
    ).checksum
    let rowChecksumJSON = try JSONSerialization.jsonObject(
        with: JSONEncoder.synchroEncoder().encode(rowChecksum)
    )
    return [
        "mutation_id": mutation["mutation_id"]!,
        "table": mutation["table"]!,
        "pk": pk,
        "outcome_schema": ["version": 1, "hash": protocolTestSchemaHash],
        "status": "applied",
        "server_row": serverRow,
        "row_checksum": rowChecksumJSON,
        "server_version": serverVersion,
    ]
}

private func syncEngineAcceptingPushResponse(
    _ request: URLRequest,
    schema: LocalSchemaTable,
    pushedRecordIDs: OSAllocatedUnfairLock<[String]>
) throws -> (HTTPURLResponse, Data) {
    let body = try JSONSerialization.jsonObject(with: request.bodyData()!) as! [String: Any]
    let mutations = body["mutations"] as! [[String: Any]]
    let recordIDs = mutations.map { ($0["pk"] as! [String: Any])["field-id"] as! String }
    pushedRecordIDs.withLock { $0 += recordIDs }
    let accepted = try mutations.map {
        try syncEngineAcceptedPushOutcome(
            mutation: $0,
            schema: schema,
            updatedAt: "2026-01-01T14:00:00.000000Z",
            serverVersion: "2026-01-01T14:00:00.000000Z"
        )
    }
    return try syncEngineResponse(
        request,
        body: syncEngineJSONData([
            "batch_id": body["batch_id"]!,
            "server_time": "2026-01-01T14:00:00.000Z",
            "accepted": accepted,
            "rejected": [] as [Any],
        ])
    )
}

final class SyncEngineTests: XCTestCase {
    func testConnectPersistsAndReplaysAttemptIDAcrossRestartAfterNetworkLoss() async throws {
        defer { MockURLProtocol.requestHandler = nil }
        let dbPath = tempDBPath()
        let connectResponseData = try syncEngineJSONData(connectJSON)
        let rebuildResponseData = try syncEngineJSONData(rebuildJSON(finalCursor: "scope_cursor_1"))
        let pullResponseData = try syncEnginePullData(scopeID: scopeID, cursor: "scope_cursor_2")

        let state = OSAllocatedUnfairLock(initialState: (connectBodies: [Data](), failFirst: true))
        MockURLProtocol.requestHandler = { request in
            let path = request.url?.path ?? ""
            if path.hasSuffix("/sync/connect") {
                let body = try XCTUnwrap(request.bodyData())
                let shouldFail = state.withLock { current -> Bool in
                    current.connectBodies.append(body)
                    if current.failFirst {
                        current.failFirst = false
                        return true
                    }
                    return false
                }
                if shouldFail {
                    throw URLError(.networkConnectionLost)
                }
                return syncEngineResponse(
                    request,
                    body: connectResponseData,
                    headerFields: [
                        "Content-Type": "application/json",
                        "X-Synchro-Capabilities": "atomic_push,connect_attempt_id,empty_column_insert",
                    ]
                )
            }
            if path.hasSuffix("/sync/rebuild") {
                return syncEngineResponse(request, body: rebuildResponseData)
            }
            if path.hasSuffix("/sync/pull") {
                return syncEngineResponse(request, body: pullResponseData)
            }
            XCTFail("Unexpected path \(path)")
            return syncEngineResponse(request, statusCode: 500, body: Data("{}".utf8))
        }

        let (firstEngine, firstDB) = try makeIntegrationEnv(dbPath: dbPath, maxRetryAttempts: 0)
        try await firstEngine.start()
        let savedAttempt = try firstDB.readTransaction { try SynchroMeta.getOutstandingConnectAttempt($0) }
        let firstBody = try XCTUnwrap(state.withLock { $0.connectBodies.first })
        XCTAssertEqual(savedAttempt, String(data: firstBody, encoding: .utf8))
        let firstJSON = try XCTUnwrap(try JSONSerialization.jsonObject(with: firstBody) as? [String: Any])
        XCTAssertNotNil(firstJSON["attempt_id"] as? String)
        await firstEngine.stop()
        // Simulate process death before durable backoff could be written so recovery relies
        // purely on the pre-send persisted outstanding connect attempt.
        try firstDB.writeTransaction { db in
            try db.execute(sql: "DELETE FROM _synchro_backoff")
        }
        try firstDB.close()

        let (restartedEngine, restartedDB) = try makeIntegrationEnv(dbPath: dbPath)
        defer {
            try? restartedDB.close()
        }
        try await restartedEngine.start()
        XCTAssertEqual(restartedEngine.getSyncStatus(), .ready)
        let bodies = state.withLock { $0.connectBodies }
        XCTAssertEqual(bodies.count, 2)
        XCTAssertEqual(bodies[0], bodies[1])
        let clearedAttempt = try restartedDB.readTransaction { try SynchroMeta.getOutstandingConnectAttempt($0) }
        XCTAssertNil(clearedAttempt)
        let caps = try restartedDB.readTransaction { try SynchroMeta.getServerCapabilities($0) }
        XCTAssertEqual(caps, Set(["atomic_push", "connect_attempt_id", "empty_column_insert"]))
        await restartedEngine.stop()
    }

    func testConnectDowngradesWhenLegacyServerRejectsAttemptID() async throws {
        defer { MockURLProtocol.requestHandler = nil }
        let connectResponseData = try syncEngineJSONData(connectJSON)
        let rebuildResponseData = try syncEngineJSONData(rebuildJSON(finalCursor: "scope_cursor_1"))
        let pullResponseData = try syncEnginePullData(scopeID: scopeID, cursor: "scope_cursor_2")
        let rejectBody = Data(#"{"error":{"code":"invalid_request","message":"unknown field \"attempt_id\"","retryable":false}}"#.utf8)
        let state = OSAllocatedUnfairLock(initialState: (connectBodies: [Data](), rejectFirst: true))
        MockURLProtocol.requestHandler = { request in
            let path = request.url?.path ?? ""
            if path.hasSuffix("/sync/connect") {
                let body = try XCTUnwrap(request.bodyData())
                let shouldReject = state.withLock { current -> Bool in
                    current.connectBodies.append(body)
                    if current.rejectFirst {
                        current.rejectFirst = false
                        return true
                    }
                    return false
                }
                if shouldReject {
                    return syncEngineResponse(request, statusCode: 400, body: rejectBody)
                }
                return syncEngineResponse(request, body: connectResponseData)
            }
            if path.hasSuffix("/sync/rebuild") {
                return syncEngineResponse(request, body: rebuildResponseData)
            }
            if path.hasSuffix("/sync/pull") {
                return syncEngineResponse(request, body: pullResponseData)
            }
            return syncEngineResponse(request, statusCode: 500, body: Data("{}".utf8))
        }

        let (engine, db) = try makeIntegrationEnv()
        defer { try? db.close() }
        try db.writeTransaction { connection in
            try SynchroMeta.setServerCapabilities(connection, capabilities: ["atomic_push", "connect_attempt_id"])
        }
        do {
            try await engine.start()
            XCTFail("Expected legacy 400 rejection on attempt_id")
        } catch is SynchroError {
        }
        let cachedAfterReject = try db.readTransaction { try SynchroMeta.getServerCapabilities($0) }
        XCTAssertEqual(cachedAfterReject, [])
        try await engine.retryAfterError()
        XCTAssertEqual(engine.getSyncStatus(), .ready)
        let bodies = state.withLock { $0.connectBodies }
        XCTAssertEqual(bodies.count, 2)
        let firstJSON = try XCTUnwrap(try JSONSerialization.jsonObject(with: bodies[0]) as? [String: Any])
        let secondJSON = try XCTUnwrap(try JSONSerialization.jsonObject(with: bodies[1]) as? [String: Any])
        XCTAssertNotNil(firstJSON["attempt_id"])
        XCTAssertNil(secondJSON["attempt_id"])
        await engine.stop()
    }

    func testConnectOmitsAttemptIDWhenServerCapabilitiesExcludeIt() async throws {
        defer { MockURLProtocol.requestHandler = nil }
        let connectResponseData = try syncEngineJSONData(connectJSON)
        let rebuildResponseData = try syncEngineJSONData(rebuildJSON(finalCursor: "scope_cursor_1"))
        let pullResponseData = try syncEnginePullData(scopeID: scopeID, cursor: "scope_cursor_2")
        let connectBodies = OSAllocatedUnfairLock(initialState: [Data]())
        MockURLProtocol.requestHandler = { request in
            let path = request.url?.path ?? ""
            if path.hasSuffix("/sync/connect") {
                let body = try XCTUnwrap(request.bodyData())
                connectBodies.withLock { $0.append(body) }
                return syncEngineResponse(request, body: connectResponseData)
            }
            if path.hasSuffix("/sync/rebuild") {
                return syncEngineResponse(request, body: rebuildResponseData)
            }
            if path.hasSuffix("/sync/pull") {
                return syncEngineResponse(request, body: pullResponseData)
            }
            return syncEngineResponse(request, statusCode: 500, body: Data("{}".utf8))
        }

        let (engine, db) = try makeIntegrationEnv(serverCapabilities: [])
        defer { try? db.close() }
        try await engine.start()
        let bodies = connectBodies.withLock { $0 }
        XCTAssertEqual(bodies.count, 1)
        let sentJSON = try XCTUnwrap(try JSONSerialization.jsonObject(with: bodies[0]) as? [String: Any])
        XCTAssertNil(sentJSON["attempt_id"])
        await engine.stop()
    }

    func testRecoveryWithoutBlockingFailureRejectsWithoutChangingState() async throws {
        let (engine, database) = try makeSyncEngine()
        for stopped in [false, true] {
            if stopped {
                await engine.stop()
            }
            let before = engine.getSyncStatus()
            XCTAssertNil(try engine.getBlockingFailure())
            for resetSchema in [false, true] {
                do {
                    if resetSchema {
                        try await engine.resetSchemaAndStart()
                    } else {
                        try await engine.retryAfterError()
                    }
                    XCTFail("Recovery without a blocking failure succeeded")
                } catch SynchroError.notStarted {
                } catch {
                    XCTFail("Recovery returned an unexpected error: \(error)")
                }
                XCTAssertEqual(engine.getSyncStatus(), before)
                XCTAssertNil(try engine.getBlockingFailure())
            }
        }
        try database.close()
    }

    func testCallbackRegistrationAndCancellation() async throws {
        let (engine, _) = try makeSyncEngine()

        let statusUpdates = OSAllocatedUnfairLock(initialState: [String]())
        let cancellable1 = engine.onStatusChange { status in
            statusUpdates.withLock { $0.append(status.rawValue) }
        }

        let conflictEvents = OSAllocatedUnfairLock(initialState: [String]())
        let cancellable2 = engine.onConflict { event in
            conflictEvents.withLock { $0.append(event.recordID) }
        }

        // Stop triggers a status update
        await engine.stop()
        XCTAssertEqual(statusUpdates.withLock { $0 }, ["stopped"])

        // Cancel callbacks
        cancellable1.cancel()
        cancellable2.cancel()

        // After cancel, no more updates
        statusUpdates.withLock { $0.removeAll() }
        await engine.stop()
        XCTAssertTrue(statusUpdates.withLock { $0.isEmpty })
    }

    func testCallbackCancellableConsumesConcurrentAndReentrantCancellationOnce() {
        assertCancellationIsExactlyOnceOutsideStateLock { callback in
            CallbackCancellable(onCancel: callback)
        }
    }

    func testDatabaseCancellableWrapperConsumesConcurrentAndReentrantCancellationOnce() {
        assertCancellationIsExactlyOnceOutsideStateLock { callback in
            DatabaseCancellableWrapper(AnyDatabaseCancellable(cancel: callback))
        }
    }

    func testSynchroDateCodingConcurrentlyPreservesDateVectors() {
        let vectors = [
            DateCodingVector(
                input: "2026-04-05T06:07:08.125Z",
                expectedOutput: "2026-04-05T06:07:08.125Z"
            ),
            DateCodingVector(
                input: "2026-04-05T06:07:08Z",
                expectedOutput: "2026-04-05T06:07:08.000Z"
            ),
            DateCodingVector(input: "not-a-date", expectedOutput: nil),
        ]
        let results = OSAllocatedUnfairLock(initialState: [DateCodingResult]())

        DispatchQueue.concurrentPerform(iterations: 128) { iteration in
            for vector in vectors {
                let parsed = SynchroDateCoding.parse(vector.input)
                results.withLock {
                    $0.append(DateCodingResult(
                        input: vector.input,
                        output: parsed.map(SynchroDateCoding.string(from:))
                    ))
                }
            }
        }

        let concurrentResults = results.withLock { $0 }
        XCTAssertEqual(concurrentResults.count, 128 * vectors.count)
        for vector in vectors {
            let outputs = concurrentResults
                .filter { $0.input == vector.input }
                .map(\.output)
            XCTAssertEqual(outputs, Array(repeating: vector.expectedOutput, count: 128))
        }
    }

    private struct CancellationProbeState {
        var invocationCount = 0
        var secondCancellationReturnedDuringFirstInvocation = false
    }

    private struct DateCodingVector: Sendable {
        let input: String
        let expectedOutput: String?
    }

    private struct DateCodingResult: Sendable {
        let input: String
        let output: String?
    }

    private func assertCancellationIsExactlyOnceOutsideStateLock(
        makeCancellable: (@escaping @Sendable () -> Void) -> any Cancellable
    ) {
        let cancellable = OSAllocatedUnfairLock<(any Cancellable)?>(initialState: nil)
        let state = OSAllocatedUnfairLock(initialState: CancellationProbeState())
        let callbackStarted = DispatchSemaphore(value: 0)
        let firstCancellationReturned = DispatchSemaphore(value: 0)
        let secondCancellationReturned = DispatchSemaphore(value: 0)
        let probe = makeCancellable {
            let invocation = state.withLock { state in
                state.invocationCount += 1
                return state.invocationCount
            }
            guard invocation == 1 else { return }

            callbackStarted.signal()
            cancellable.withLock { $0 }?.cancel()
            DispatchQueue.global().async {
                cancellable.withLock { $0 }?.cancel()
                secondCancellationReturned.signal()
            }
            let secondReturned = secondCancellationReturned.wait(timeout: .now() + 1) == .success
            state.withLock {
                $0.secondCancellationReturnedDuringFirstInvocation = secondReturned
            }
        }
        cancellable.withLock { $0 = probe }

        DispatchQueue.global().async {
            cancellable.withLock { $0 }?.cancel()
            firstCancellationReturned.signal()
        }

        XCTAssertEqual(callbackStarted.wait(timeout: .now() + 1), .success)
        XCTAssertEqual(firstCancellationReturned.wait(timeout: .now() + 1), .success)
        let result = state.withLock { $0 }
        XCTAssertEqual(result.invocationCount, 1)
        XCTAssertTrue(result.secondCancellationReturnedDuringFirstInvocation)
    }

    func testMultipleCallbacksIndependentCancellation() async throws {
        let (engine, _) = try makeSyncEngine()

        let updates1 = OSAllocatedUnfairLock(initialState: [String]())
        let updates2 = OSAllocatedUnfairLock(initialState: [String]())

        let cancellable1 = engine.onStatusChange { _ in
            updates1.withLock { $0.append("hit") }
        }
        let _ = engine.onStatusChange { _ in
            updates2.withLock { $0.append("hit") }
        }

        await engine.stop()
        XCTAssertEqual(updates1.withLock { $0.count }, 1)
        XCTAssertEqual(updates2.withLock { $0.count }, 1)

        // Cancel only first
        cancellable1.cancel()
        updates1.withLock { $0.removeAll() }
        updates2.withLock { $0.removeAll() }

        await engine.stop()
        XCTAssertEqual(updates1.withLock { $0.count }, 0, "Cancelled callback should not fire")
        XCTAssertEqual(updates2.withLock { $0.count }, 0, "An idempotent stop does not publish another transition")
    }

    func testShutdownCancelsCallerOwnedHTTPWorkBeforeDatabaseClose() async throws {
        let pullStarted = XCTestExpectation(description: "caller-owned pull started")
        let shutdownStarted = XCTestExpectation(description: "shutdown started")
        let shutdownFinished = XCTestExpectation(description: "shutdown finished")
        let releasePull = DispatchSemaphore(value: 0)
        let closeFinished = OSAllocatedUnfairLock(initialState: false)
        let pullCount = OSAllocatedUnfairLock(initialState: 0)
        let blockPull = OSAllocatedUnfairLock(initialState: false)
        let connectBody = try syncEngineJSONData(connectJSON)
        let rebuildBody = try syncEngineJSONData(rebuildJSON(finalCursor: "scope_cursor_close"))
        let scopeID = scopeID

        MockURLProtocol.requestHandler = { request in
            let path = request.url!.path
            if path.hasSuffix("/sync/connect") {
                return syncEngineResponse(request, body: connectBody)
            }
            if path.hasSuffix("/sync/rebuild") {
                return syncEngineResponse(request, body: rebuildBody)
            }
            if path.hasSuffix("/sync/pull") {
                let count = pullCount.withLock { count in
                    count += 1
                    return count
                }
                if blockPull.withLock({ $0 }) {
                    pullStarted.fulfill()
                    _ = releasePull.wait(timeout: .now() + 10)
                }
                return try syncEngineResponse(
                    request,
                    body: syncEnginePullData(scopeID: scopeID, cursor: "scope_cursor_close_\(count)")
                )
            }
            return try syncEngineResponse(
                request,
                statusCode: 500,
                body: syncEngineJSONData(["error": "unexpected"])
            )
        }

        let (engine, database) = try makeIntegrationEnv()
        try await engine.start()
        blockPull.withLock { $0 = true }
        let callerCycle = Task { try? await engine.syncNow() }
        await fulfillment(of: [pullStarted], timeout: 1)

        let closeTask = Task {
            shutdownStarted.fulfill()
            await engine.shutdown()
            closeFinished.withLock { $0 = true }
            shutdownFinished.fulfill()
        }
        await fulfillment(of: [shutdownStarted], timeout: 1)
        await fulfillment(of: [shutdownFinished], timeout: 1)
        let finishedBeforeRelease = closeFinished.withLock { $0 }
        releasePull.signal()
        await closeTask.value
        XCTAssertTrue(finishedBeforeRelease)
        XCTAssertNoThrow(try database.close())
        _ = await callerCycle.result
    }

    func testImmediateStopStartKeepsNewLifecycleOwnership() async throws {
        let collector = TransportObservationCollector()
        let oldConnectStarted = XCTestExpectation(description: "old connect started")
        let releaseOldConnect = DispatchSemaphore(value: 0)
        let connectCount = OSAllocatedUnfairLock(initialState: 0)
        let connectBody = try syncEngineJSONData(connectJSON)
        let rebuildBody = try syncEngineJSONData(rebuildJSON(finalCursor: "scope_cursor_new"))
        let pullBody = try syncEngineJSONData(scopePullJSON(cursor: "scope_cursor_new"))

        MockURLProtocol.requestHandler = { request in
            let path = request.url!.path
            if path.hasSuffix("/sync/connect") {
                let count = connectCount.withLock { count in
                    count += 1
                    return count
                }
                if count == 1 {
                    oldConnectStarted.fulfill()
                    _ = releaseOldConnect.wait(timeout: .now() + 2)
                }
                return syncEngineResponse(request, body: connectBody)
            }
            if path.hasSuffix("/sync/rebuild") {
                return syncEngineResponse(request, body: rebuildBody)
            }
            if path.hasSuffix("/sync/pull") {
                return syncEngineResponse(request, body: pullBody)
            }
            return try syncEngineResponse(request, statusCode: 500, body: syncEngineJSONData(["error": "unexpected"]))
        }

        let (engine, _) = try makeIntegrationEnv(transportObservationCollector: collector)
        let oldStart = Task { () -> Bool in
            do {
                try await engine.start()
                return true
            } catch {
                return false
            }
        }
        await fulfillment(of: [oldConnectStarted], timeout: 1)
        await engine.stop()

        let newStart = Task { try await engine.start() }
        try await newStart.value
        releaseOldConnect.signal()
        let oldStartSucceeded = await oldStart.value
        XCTAssertFalse(oldStartSucceeded)
        XCTAssertGreaterThanOrEqual(connectCount.withLock { $0 }, 2)
        XCTAssertTrue(collector.snapshot().observations.contains { $0.operationClass == .connect && $0.statusCode == 200 })
        await engine.stop()
    }

    func testOldBindingInstallationCannotMarkNewGenerationReady() async throws {
        let oldConnectStarted = XCTestExpectation(description: "old connect started")
        let releaseOldConnect = DispatchSemaphore(value: 0)
        let connectCount = OSAllocatedUnfairLock(initialState: 0)
        let pullCount = OSAllocatedUnfairLock(initialState: 0)
        let connectBody = try syncEngineJSONData(connectJSON)
        let rebuildBody = try syncEngineJSONData(rebuildJSON(finalCursor: "scope_cursor_binding"))
        let scopeID = scopeID

        MockURLProtocol.requestHandler = { request in
            let path = request.url!.path
            if path.hasSuffix("/sync/connect") {
                let count = connectCount.withLock { count in
                    count += 1
                    return count
                }
                if count == 1 {
                    oldConnectStarted.fulfill()
                    _ = releaseOldConnect.wait(timeout: .now() + 2)
                }
                return syncEngineResponse(request, body: connectBody)
            }
            if path.hasSuffix("/sync/rebuild") {
                return syncEngineResponse(request, body: rebuildBody)
            }
            if path.hasSuffix("/sync/pull") {
                let count = pullCount.withLock { value in
                    value += 1
                    return value
                }
                return try syncEngineResponse(
                    request,
                    body: syncEnginePullData(scopeID: scopeID, cursor: "scope_cursor_binding_\(count)")
                )
            }
            return try syncEngineResponse(request, statusCode: 500, body: syncEngineJSONData(["error": "unexpected"]))
        }

        let (engine, _) = try makeIntegrationEnv()
        let oldStart = Task { () -> Bool in
            do {
                try await engine.start()
                return true
            } catch {
                return false
            }
        }
        await fulfillment(of: [oldConnectStarted], timeout: 1)
        await engine.stop()
        let newStart = Task { try await engine.start() }
        try await newStart.value
        releaseOldConnect.signal()
        let oldStartSucceeded = await oldStart.value
        XCTAssertFalse(oldStartSucceeded)
        try await engine.syncNow()
        await engine.stop()
    }

    // MARK: - Behavioral Sync Tests

    override func tearDown() {
        MockURLProtocol.requestHandler = nil
        super.tearDown()
    }

    func testStartInitializesAndSyncs() async throws {
        let callLog = OSAllocatedUnfairLock(initialState: [String]())
        let connectBody = try syncEngineJSONData(connectJSON)
        let rebuildBody = try syncEngineJSONData(rebuildJSON(finalCursor: "scope_cursor_1"))
        let pullBody = try syncEngineJSONData(scopePullJSON(cursor: "scope_cursor_2"))

        MockURLProtocol.requestHandler = { request in
            let path = request.url!.path
            if path.hasSuffix("/sync/connect") {
                callLog.withLock { $0.append("connect") }
                return syncEngineResponse(request, body: connectBody)
            } else if path.hasSuffix("/sync/rebuild") {
                callLog.withLock { $0.append("rebuild") }
                return syncEngineResponse(request, body: rebuildBody)
            } else if path.hasSuffix("/sync/pull") {
                callLog.withLock { $0.append("pull") }
                return syncEngineResponse(request, body: pullBody)
            }
            return try syncEngineResponse(
                request,
                statusCode: 500,
                body: syncEngineJSONData(["error": "unexpected: \(path)"])
            )
        }

        let (engine, db) = try makeIntegrationEnv()
        addTeardownBlock { await engine.stop() }

        try await engine.start()

        XCTAssertEqual(callLog.withLock { $0 }, ["connect", "rebuild", "pull"])

        let scopeSetVersion = try db.readTransaction { db in
            try SynchroMeta.getInt64(db, key: .scopeSetVersion)
        }
        XCTAssertEqual(scopeSetVersion, 1)

        let scopes = try db.readTransaction { db in
            try SynchroMeta.getAllScopes(db)
        }
        XCTAssertEqual(scopes.count, 1)
        XCTAssertEqual(scopes[0].scopeID, self.scopeID)
        XCTAssertEqual(scopes[0].cursor, "scope_cursor_2")
        XCTAssertEqual(try decodedChecksum(scopes[0].checksum), emptyScopeChecksum)

        let tables = try db.query("SELECT name FROM sqlite_master WHERE type='table' AND name='orders'", params: nil)
        XCTAssertEqual(tables.count, 1)

        let triggers = try db.query("SELECT name FROM sqlite_master WHERE type='trigger' AND name LIKE '_synchro_cdc_%orders'", params: nil)
        XCTAssertEqual(triggers.count, 3)
    }

    func testConnectRebuildLocalReconcilesSchemaAndRebuildsExistingScope() async throws {
        let callLog = OSAllocatedUnfairLock(initialState: [String]())
        let schemaHash = connectRebuildLocalSchemaHash
        let rebuiltRecord = try authoritativeRecord(
            id: "w1",
            shipAddress: "Rebuilt Address",
            notes: "schema rebuild local",
            includeNotes: true,
            updatedAt: "2026-01-01T12:00:00.000000Z",
            serverVersion: "opaque_server_version_rebuild",
            schemaHash: schemaHash
        )
        let rebuiltScopeChecksum = try authoritativeScopeChecksum([rebuiltRecord], schemaHash: schemaHash)
        let scopeID = scopeID
        let connectBody = try syncEngineJSONData(connectRebuildLocalJSON)
        let rebuildBody = try syncEngineJSONData(rebuildJSON(
            records: [rebuiltRecord.json],
            finalCursor: "scope_cursor_rebuilt",
            checksum: rebuiltScopeChecksum
        ))
        let pullBody = try syncEngineJSONData([
            "changes": [] as [Any],
            "scope_set_version": 2,
            "scope_cursors": [scopeID: "scope_cursor_after_rebuild"],
            "scope_updates": ["add": [] as [Any], "remove": [] as [Any]],
            "rebuild": [] as [Any],
            "has_more": false,
            "checksums": [scopeID: try checksumJSONObject(rebuiltScopeChecksum)],
        ])

        MockURLProtocol.requestHandler = { request in
            let path = request.url!.path
            if path.hasSuffix("/sync/connect") {
                callLog.withLock { $0.append("connect") }
                return syncEngineResponse(request, body: connectBody)
            } else if path.hasSuffix("/sync/rebuild") {
                callLog.withLock { $0.append("rebuild") }
                return syncEngineResponse(request, body: rebuildBody)
            } else if path.hasSuffix("/sync/pull") {
                callLog.withLock { $0.append("pull") }
                return syncEngineResponse(request, body: pullBody)
            }
            return try syncEngineResponse(request, statusCode: 500, body: syncEngineJSONData(["error": "unexpected"]))
        }

        let (engine, db) = try makeIntegrationEnv()
        addTeardownBlock { await engine.stop() }

        let schemaManager = SchemaManager(database: db)
        try schemaManager.reconcileLocalSchema(
            schemaVersion: 1,
            schemaHash: protocolTestSchemaHash,
            tables: [ordersLocalSchemaTable(includeNotes: false)]
        )
        try db.writeSyncLockedTransaction { db in
            try SynchroMeta.upsertScope(
                db,
                scopeID: self.scopeID,
                cursor: "scope_cursor_old",
                checksum: try checksumJSONString(emptyScopeChecksum)
            )
            try db.execute(
                sql: "INSERT INTO orders (id, ship_address, user_id, updated_at, deleted_at) VALUES (?, ?, ?, ?, ?)",
                arguments: ["w1", "Old Address", "u1", "2026-01-01T10:00:00.000Z", nil]
            )
        }

        let tracker = ChangeTracker(database: db)
        XCTAssertFalse(try tracker.hasPendingChanges())

        try await engine.start()

        XCTAssertEqual(callLog.withLock { $0 }, ["connect", "rebuild", "pull"])

        let columns = try db.query("PRAGMA table_info(orders)", params: nil)
        let columnNames = Set(columns.compactMap { $0["name"] as? String })
        XCTAssertTrue(columnNames.contains("notes"))

        let row = try db.queryOne(
            "SELECT ship_address, notes FROM orders WHERE id = ?",
            params: ["w1"]
        )
        XCTAssertEqual(row?["ship_address"] as? String, "Rebuilt Address")
        XCTAssertEqual(row?["notes"] as? String, "schema rebuild local")

        let scope = try db.readTransaction { db in
            try SynchroMeta.getScope(db, scopeID: self.scopeID)
        }
        XCTAssertEqual(scope?.cursor, "scope_cursor_after_rebuild")
        XCTAssertEqual(try decodedChecksum(scope?.checksum), rebuiltScopeChecksum)
        XCTAssertEqual(try decodedChecksum(scope?.localChecksum), rebuiltScopeChecksum)

        let schemaVersion = try db.readTransaction { db in
            try SynchroMeta.getInt64(db, key: .schemaVersion)
        }
        XCTAssertEqual(schemaVersion, 2)
    }

    func testConnectMigrationRetiresSupersededRebuildRetry() async throws {
        try await assertConnectMigrationRetiresSupersededReadRetry(resumeState: .rebuilding) { db in
            let attempt = try PullProcessor(database: db).beginScopeRebuild(
                scopeID: self.scopeID,
                clientGeneration: 1,
                schemaVersion: 1,
                schemaHash: protocolTestSchemaHash,
                pageLimit: 100,
                syncedTables: [ordersLocalSchemaTable(includeNotes: false)]
            )
            return try JSONEncoder.synchroEncoder().encode(RebuildRequest(
                clientID: "test-device",
                clientGeneration: attempt.clientGeneration,
                schema: SchemaRef(version: attempt.schemaVersion, hash: attempt.schemaHash),
                scope: attempt.scopeID,
                rebuildID: attempt.rebuildID,
                cursor: attempt.cursor,
                limit: attempt.pageLimit
            ))
        }
    }

    func testConnectMigrationRetiresSupersededPullRetry() async throws {
        try await assertConnectMigrationRetiresSupersededReadRetry(resumeState: .pulling) { db in
            try db.writeTransaction { db in
                try SynchroMeta.upsertScope(
                    db,
                    scopeID: self.scopeID,
                    cursor: "scope_cursor_old",
                    checksum: try checksumJSONString(emptyScopeChecksum)
                )
            }
            return try JSONEncoder.synchroEncoder().encode(PullRequest(
                clientID: "test-device",
                clientGeneration: 1,
                schema: SchemaRef(version: 1, hash: protocolTestSchemaHash),
                scopeSetVersion: 1,
                scopes: [self.scopeID: ScopeCursorRef(cursor: "scope_cursor_old")],
                limit: 100
            ))
        }
    }

    private func assertConnectMigrationRetiresSupersededReadRetry(
        resumeState: RetryResumeState,
        savedRequest: (SynchroDatabase) throws -> Data
    ) async throws {
        let schemaHash = connectRebuildLocalSchemaHash
        let rebuiltRecord = try authoritativeRecord(
            id: "w1",
            shipAddress: "Rebuilt Address",
            notes: "schema rebuild local",
            includeNotes: true,
            updatedAt: "2026-01-01T12:00:00.000000Z",
            serverVersion: "opaque_server_version_rebuild",
            schemaHash: schemaHash
        )
        let rebuiltScopeChecksum = try authoritativeScopeChecksum([rebuiltRecord], schemaHash: schemaHash)
        let requests = OSAllocatedUnfairLock(initialState: [(path: String, body: String)]())
        let scopeID = scopeID
        let connectBody = try syncEngineJSONData(connectRebuildLocalJSON)
        let rebuildBody = try syncEngineJSONData(rebuildJSON(
            records: [rebuiltRecord.json],
            finalCursor: "scope_cursor_rebuilt",
            checksum: rebuiltScopeChecksum
        ))
        let pullBody = try syncEngineJSONData([
            "changes": [] as [Any],
            "scope_set_version": 2,
            "scope_cursors": [scopeID: "scope_cursor_after_rebuild"],
            "scope_updates": ["add": [] as [Any], "remove": [] as [Any]],
            "rebuild": [] as [Any],
            "has_more": false,
            "checksums": [scopeID: try checksumJSONObject(rebuiltScopeChecksum)],
        ])

        MockURLProtocol.requestHandler = { request in
            let path = request.url!.path
            let body = request.bodyData().flatMap { String(data: $0, encoding: .utf8) } ?? ""
            if path.hasSuffix("/sync/connect") {
                requests.withLock { $0.append(("connect", body)) }
                return syncEngineResponse(request, body: connectBody)
            } else if path.hasSuffix("/sync/rebuild") {
                requests.withLock { $0.append(("rebuild", body)) }
                return syncEngineResponse(request, body: rebuildBody)
            } else if path.hasSuffix("/sync/pull") {
                requests.withLock { $0.append(("pull", body)) }
                return syncEngineResponse(request, body: pullBody)
            }
            return try syncEngineResponse(request, statusCode: 500, body: syncEngineJSONData(["error": "unexpected"]))
        }

        let (engine, db) = try makeIntegrationEnv()
        addTeardownBlock { await engine.stop() }
        try SchemaManager(database: db).reconcileLocalSchema(
            schemaVersion: 1,
            schemaHash: protocolTestSchemaHash,
            tables: [ordersLocalSchemaTable(includeNotes: false)]
        )
        try db.writeTransaction { db in
            try SynchroMeta.upsertScope(db, scopeID: self.scopeID, cursor: nil, checksum: nil)
            try SynchroMeta.setInt64(db, key: .scopeSetVersion, value: 1)
            try SynchroMeta.setInt64(db, key: .clientGeneration, value: 1)
        }
        let saved = String(data: try savedRequest(db), encoding: .utf8)!
        try db.writeTransaction { db in
            try SynchroMeta.upsertBackoffRecord(
                db,
                record: LocalBackoffRecord(
                    resumeState: resumeState,
                    workIdentity: saved,
                    retryClassification: .network,
                    attemptCount: 1,
                    nextRetryAtMS: Int64(Date().timeIntervalSince1970 * 1_000) - 1
                )
            )
        }

        try await engine.start()

        let recordedRequests = requests.withLock { $0 }
        XCTAssertEqual(recordedRequests.map(\.path), ["connect", "rebuild", "pull"])
        XCTAssertFalse(recordedRequests.contains { $0.body == saved })
        let target = SchemaRef(version: 2, hash: schemaHash)
        let decoder = JSONDecoder.synchroDecoder()
        if recordedRequests.count == 3 {
            XCTAssertEqual(try decoder.decode(RebuildRequest.self, from: Data(recordedRequests[1].body.utf8)).schema, target)
            XCTAssertEqual(try decoder.decode(PullRequest.self, from: Data(recordedRequests[2].body.utf8)).schema, target)
        }
        XCTAssertNil(try db.readTransaction { db in try SynchroMeta.getBackoffRecord(db) })
        XCTAssertEqual(engine.getSyncStatus(), .ready)
        let row = try db.queryOne("SELECT ship_address, notes FROM orders WHERE id = ?", params: ["w1"])
        XCTAssertEqual(row?["ship_address"] as? String, "Rebuilt Address")
        XCTAssertEqual(row?["notes"] as? String, "schema rebuild local")
    }

    func testScopeRemovalDeletesLocalRowWithoutQueueingPendingDelete() async throws {
        let pullCallCount = OSAllocatedUnfairLock(initialState: 0)
        let record = try authoritativeRecord(
            id: "w1",
            shipAddress: "Seeded",
            updatedAt: "2026-01-01T12:00:00.000000Z",
            serverVersion: "sv_1"
        )
        let scopeChecksum = try authoritativeScopeChecksum([record])
        let scopeID = scopeID
        let connectBody = try syncEngineJSONData(connectJSON)
        let rebuildBody = try syncEngineJSONData(rebuildJSON(
            records: [record.json],
            finalCursor: "scope_cursor_1",
            checksum: scopeChecksum
        ))
        let initialPullBody = try syncEngineJSONData(scopePullJSON(cursor: "scope_cursor_2", checksum: scopeChecksum))
        let scopeRemovalBody = try syncEngineJSONData([
            "changes": [] as [Any],
            "scope_set_version": 2,
            "scope_cursors": [:] as [String: Any],
            "scope_updates": ["add": [] as [Any], "remove": [scopeID]],
            "rebuild": [] as [Any],
            "has_more": false,
            "checksums": [:] as [String: Any],
        ])

        MockURLProtocol.requestHandler = { request in
            let path = request.url!.path
            if path.hasSuffix("/sync/connect") {
                return syncEngineResponse(request, body: connectBody)
            } else if path.hasSuffix("/sync/rebuild") {
                return syncEngineResponse(request, body: rebuildBody)
            } else if path.hasSuffix("/sync/pull") {
                let count = pullCallCount.withLock { value in
                    value += 1
                    return value
                }
                if count == 1 {
                    return syncEngineResponse(request, body: initialPullBody)
                }
                return syncEngineResponse(request, body: scopeRemovalBody)
            }
            return try syncEngineResponse(request, statusCode: 500, body: syncEngineJSONData(["error": "unexpected"]))
        }

        let (engine, db) = try makeIntegrationEnv()
        addTeardownBlock { await engine.stop() }

        try await engine.start()
        try await engine.syncNow()

        let row = try db.queryOne("SELECT id FROM orders WHERE id = ?", params: ["w1"])
        XCTAssertNil(row)

        let tracker = ChangeTracker(database: db)
        XCTAssertFalse(try tracker.hasPendingChanges())
    }

    func testPullPagesUntilComplete() async throws {
        let pullCallCount = OSAllocatedUnfairLock(initialState: 0)
        let recordOne = try authoritativeRecord(
            id: "w1",
            shipAddress: "Address 1",
            updatedAt: "2026-01-01T12:00:00.000000Z",
            serverVersion: "sv_1"
        )
        let recordTwo = try authoritativeRecord(
            id: "w2",
            shipAddress: "Address 2",
            updatedAt: "2026-01-01T13:00:00.000000Z",
            serverVersion: "sv_2"
        )
        let scopeChecksum = try authoritativeScopeChecksum([recordOne, recordTwo])
        var changeOne = recordOne.json
        changeOne["scope"] = scopeID
        changeOne["op"] = "upsert"
        var changeTwo = recordTwo.json
        changeTwo["scope"] = scopeID
        changeTwo["op"] = "upsert"
        let scopeID = scopeID
        let connectBody = try syncEngineJSONData(connectJSON)
        let rebuildBody = try syncEngineJSONData(rebuildJSON(finalCursor: "scope_cursor_1"))
        let firstPullBody = try syncEngineJSONData([
            "changes": [changeOne],
            "scope_set_version": 1,
            "scope_cursors": [scopeID: "scope_cursor_mid"],
            "scope_updates": ["add": [] as [Any], "remove": [] as [Any]],
            "rebuild": [] as [Any],
            "has_more": true,
        ])
        let secondPullBody = try syncEngineJSONData([
            "changes": [changeTwo],
            "scope_set_version": 1,
            "scope_cursors": [scopeID: "scope_cursor_2"],
            "scope_updates": ["add": [] as [Any], "remove": [] as [Any]],
            "rebuild": [] as [Any],
            "has_more": false,
            "checksums": [scopeID: try checksumJSONObject(scopeChecksum)],
        ])

        MockURLProtocol.requestHandler = { request in
            let path = request.url!.path
            if path.hasSuffix("/sync/connect") {
                return syncEngineResponse(request, body: connectBody)
            } else if path.hasSuffix("/sync/rebuild") {
                return syncEngineResponse(request, body: rebuildBody)
            } else if path.hasSuffix("/sync/pull") {
                let count = pullCallCount.withLock { value in
                    value += 1
                    return value
                }
                return syncEngineResponse(request, body: count == 1 ? firstPullBody : secondPullBody)
            }
            return try syncEngineResponse(request, statusCode: 500, body: syncEngineJSONData(["error": "unexpected"]))
        }

        let (engine, db) = try makeIntegrationEnv()
        addTeardownBlock { await engine.stop() }

        try await engine.start()

        XCTAssertEqual(pullCallCount.withLock { $0 }, 2)
        let count = try db.query("SELECT id FROM orders", params: nil)
        XCTAssertEqual(count.count, 2)

        let scopes = try db.readTransaction { db in
            try SynchroMeta.getAllScopes(db)
        }
        XCTAssertEqual(scopes.first?.cursor, "scope_cursor_2")
    }

    func testTerminalPullChecksumMismatchForcesImmediateRebuild() async throws {
        let pullCallCount = OSAllocatedUnfairLock(initialState: 0)
        let rebuildCallCount = OSAllocatedUnfairLock(initialState: 0)

        let scopeRecord = try authoritativeRecord(
            id: "w1",
            shipAddress: "Recovered Address",
            updatedAt: "2026-01-01T12:00:00.000000Z",
            serverVersion: "sv_1"
        )
        let scopeChecksum = try authoritativeScopeChecksum([scopeRecord])
        let connectBody = try syncEngineJSONData(connectJSON)
        let initialRebuildBody = try syncEngineJSONData(rebuildJSON(
            records: [scopeRecord.json],
            finalCursor: "scope_cursor_1",
            checksum: scopeChecksum
        ))
        let repairedRebuildBody = try syncEngineJSONData(rebuildJSON(
            records: [scopeRecord.json],
            finalCursor: "scope_cursor_rebuilt",
            checksum: scopeChecksum
        ))
        let initialPullBody = try syncEngineJSONData(scopePullJSON(cursor: "scope_cursor_2", checksum: scopeChecksum))
        let terminalPullBody = try syncEngineJSONData(scopePullJSON(cursor: "scope_cursor_3", checksum: scopeChecksum))

        MockURLProtocol.requestHandler = { request in
            let path = request.url!.path
            if path.hasSuffix("/sync/connect") {
                return syncEngineResponse(request, body: connectBody)
            } else if path.hasSuffix("/sync/rebuild") {
                let count = rebuildCallCount.withLock { value in
                    value += 1
                    return value
                }
                return syncEngineResponse(request, body: count == 1 ? initialRebuildBody : repairedRebuildBody)
            } else if path.hasSuffix("/sync/pull") {
                let count = pullCallCount.withLock { value in
                    value += 1
                    return value
                }
                return syncEngineResponse(request, body: count == 1 ? initialPullBody : terminalPullBody)
            }
            return try syncEngineResponse(request, statusCode: 500, body: syncEngineJSONData(["error": "unexpected"]))
        }

        let (engine, db) = try makeIntegrationEnv()
        addTeardownBlock { await engine.stop() }

        try await engine.start()

        try db.writeSyncLockedTransaction { conn in
            try SynchroMeta.deleteScopeRow(conn, scopeID: self.scopeID, tableName: "orders", recordID: "w1")
            try conn.execute(sql: "DELETE FROM orders WHERE id = ?", arguments: ["w1"])
        }

        let tracker = ChangeTracker(database: db)
        XCTAssertFalse(try tracker.hasPendingChanges())

        try await engine.syncNow()

        XCTAssertEqual(pullCallCount.withLock { $0 }, 2)
        XCTAssertEqual(rebuildCallCount.withLock { $0 }, 2)

        let row = try db.queryOne("SELECT ship_address FROM orders WHERE id = ?", params: ["w1"])
        XCTAssertEqual(row?["ship_address"] as String?, "Recovered Address")

        let scope = try db.readTransaction { db in
            try SynchroMeta.getScope(db, scopeID: self.scopeID)
        }
        XCTAssertEqual(scope?.cursor, "scope_cursor_rebuilt")
        XCTAssertEqual(try decodedChecksum(scope?.checksum), scopeChecksum)
        XCTAssertEqual(try decodedChecksum(scope?.localChecksum), scopeChecksum)
    }

    func testPartialRebuildStateSurvivesRestartAndCompletesCleanly() async throws {
        let dbPath = tempDBPath()
        let clientID = "rebuild-restart-device"
        let rebuildRecordOne = try authoritativeRecord(
            id: "w1",
            shipAddress: "Address 1",
            updatedAt: "2026-01-01T12:00:00.000000Z",
            serverVersion: "sv_1"
        )
        let rebuildRecordTwo = try authoritativeRecord(
            id: "w2",
            shipAddress: "Address 2",
            updatedAt: "2026-01-01T13:00:00.000000Z",
            serverVersion: "sv_2"
        )
        let recoveredScopeChecksum = try authoritativeScopeChecksum([rebuildRecordOne, rebuildRecordTwo])
        let handlerState = OSAllocatedUnfairLock(initialState: (
            connectCallCount: 0,
            rebuildCallCount: 0,
            restartedKnownCursor: Optional<String>.none
        ))
        let scopeID = scopeID
        let connectBody = try syncEngineJSONData(connectJSON)
        let connectResumeBody = try syncEngineJSONData(connectResumeJSON)
        let firstRebuildBody = try syncEngineJSONData(rebuildJSON(
            records: [rebuildRecordOne.json],
            cursor: "page_1",
            hasMore: true
        ))
        let interruptedRebuildBody = try syncEngineJSONData(["error": "interrupted"])
        let recoveredRebuildBody = try syncEngineJSONData(rebuildJSON(
            records: [rebuildRecordOne.json, rebuildRecordTwo.json],
            finalCursor: "scope_cursor_recovered",
            checksum: recoveredScopeChecksum
        ))
        let pullBody = try syncEngineJSONData(scopePullJSON(
            cursor: "scope_cursor_recovered",
            checksum: recoveredScopeChecksum
        ))
        let unexpectedBody = try syncEngineJSONData(["error": "unexpected"])

        MockURLProtocol.requestHandler = { request in
            let path = request.url!.path
            switch path {
            case _ where path.hasSuffix("/sync/connect"):
                let connectCallCount = handlerState.withLock { state in
                    state.connectCallCount += 1
                    return state.connectCallCount
                }
                if connectCallCount == 1 {
                    return syncEngineResponse(request, body: connectBody)
                }

                let json = try XCTUnwrap(
                    JSONSerialization.jsonObject(with: try XCTUnwrap(request.bodyData())) as? [String: Any]
                )
                let knownScopes = json["known_scopes"] as? [String: Any]
                let knownCursor = (knownScopes?[scopeID] as? [String: Any])?["cursor"] as? String
                handlerState.withLock { $0.restartedKnownCursor = knownCursor }
                return syncEngineResponse(request, body: connectResumeBody)

            case _ where path.hasSuffix("/sync/rebuild"):
                let rebuildCallCount = handlerState.withLock { state in
                    state.rebuildCallCount += 1
                    return state.rebuildCallCount
                }
                switch rebuildCallCount {
                case 1:
                    return syncEngineResponse(request, body: firstRebuildBody)
                case 2:
                    return syncEngineResponse(request, statusCode: 500, body: interruptedRebuildBody)
                default:
                    return syncEngineResponse(request, body: recoveredRebuildBody)
                }

            case _ where path.hasSuffix("/sync/pull"):
                return syncEngineResponse(request, body: pullBody)

            default:
                return syncEngineResponse(request, statusCode: 500, body: unexpectedBody)
            }
        }

        let (engine1, db1) = try makeIntegrationEnv(dbPath: dbPath, clientID: clientID)
        do {
            try await engine1.start()
            XCTFail("expected partial rebuild interruption to fail startup")
        } catch {
            // expected
        }

        let partiallyApplied = try db1.query("SELECT id FROM orders ORDER BY id", params: nil)
        XCTAssertEqual(partiallyApplied.map { $0["id"] as! String }, ["w1"])

        let interruptedScope = try db1.readTransaction { db in
            try SynchroMeta.getScope(db, scopeID: self.scopeID)
        }
        XCTAssertNil(interruptedScope?.cursor)
        XCTAssertEqual(interruptedScope?.generation, 1)
        XCTAssertEqual(interruptedScope?.localChecksum, "")

        await engine1.stop()
        try db1.close()

        let (engine2, db2) = try makeIntegrationEnv(dbPath: dbPath, clientID: clientID)
        addTeardownBlock {
            await engine2.stop()
            try? db2.close()
        }

        try await engine2.retryAfterError()

        XCTAssertNil(handlerState.withLock { $0.restartedKnownCursor })
        XCTAssertEqual(handlerState.withLock { $0.rebuildCallCount }, 3)

        let rows = try db2.query("SELECT id FROM orders ORDER BY id", params: nil)
        XCTAssertEqual(rows.map { $0["id"] as! String }, ["w1", "w2"])

        let recoveredScope = try db2.readTransaction { db in
            try SynchroMeta.getScope(db, scopeID: self.scopeID)
        }
        XCTAssertEqual(recoveredScope?.cursor, "scope_cursor_recovered")
        XCTAssertEqual(try decodedChecksum(recoveredScope?.checksum), recoveredScopeChecksum)
        XCTAssertEqual(recoveredScope?.generation, 1)
        XCTAssertEqual(try decodedChecksum(recoveredScope?.localChecksum), recoveredScopeChecksum)

        let tracker = ChangeTracker(database: db2)
        XCTAssertFalse(try tracker.hasPendingChanges())
    }

    func testFinalRebuildPageCommitsFinalityBeforeRestartWithoutRequestingPage() async throws {
        let dbPath = tempDBPath()
        let finalCursor = "scope_cursor_final"
        let rebuiltRecord = try authoritativeRecord(
            id: "w1",
            shipAddress: "Applied before finality",
            updatedAt: "2026-01-01T12:00:00.000000Z",
            serverVersion: "server-version-final"
        )
        let rebuiltChecksum = try authoritativeScopeChecksum([rebuiltRecord])
        let rebuildRecord = try JSONDecoder.synchroDecoder().decode(
            RebuildRecord.self,
            from: JSONSerialization.data(withJSONObject: rebuiltRecord.json)
        )

        let (engine1, db1) = try makeIntegrationEnv(dbPath: dbPath)
        try SchemaManager(database: db1).reconcileLocalSchema(
            schemaVersion: 1,
            schemaHash: protocolTestSchemaHash,
            tables: [ordersLocalSchemaTable(includeNotes: false)]
        )
        try db1.writeTransaction { connection in
            try SynchroMeta.upsertScope(connection, scopeID: scopeID, cursor: nil, checksum: nil)
        }
        let processor = PullProcessor(database: db1)
        let attempt = try processor.beginScopeRebuild(
            scopeID: scopeID,
            clientGeneration: 1,
            schemaVersion: 1,
            schemaHash: protocolTestSchemaHash,
            pageLimit: 100,
            syncedTables: [ordersLocalSchemaTable(includeNotes: false)]
        )
        let request = RebuildRequest(
            clientID: "test-device",
            clientGeneration: attempt.clientGeneration,
            schema: SchemaRef(version: attempt.schemaVersion, hash: attempt.schemaHash),
            scope: scopeID,
            rebuildID: attempt.rebuildID,
            cursor: attempt.cursor,
            limit: attempt.pageLimit
        )
        let finalResponse = RebuildResponse(
            scope: scopeID,
            records: [rebuildRecord],
            cursor: nil,
            hasMore: false,
            finalScopeCursor: finalCursor,
            checksum: rebuiltChecksum
        )
        _ = try processor.applyScopeRebuildPage(
            attempt: attempt,
            request: request,
            requestBody: try rebuildRequestBody(request),
            response: finalResponse,
            responseBody: try rebuildResponseBody(finalResponse),
            syncedTables: [ordersLocalSchemaTable(includeNotes: false)]
        )
        XCTAssertEqual(
            try db1.readTransaction { try SynchroMeta.getScope($0, scopeID: scopeID)?.cursor },
            finalCursor
        )
        XCTAssertNil(try db1.readTransaction { try SynchroMeta.getRebuildAttempt($0, scopeID: scopeID) })
        XCTAssertEqual(try db1.query("SELECT * FROM _synchro_rebuild_page_receipts", params: nil).count, 1)
        await engine1.stop()
        try db1.close()

        let rebuildRequestCount = OSAllocatedUnfairLock(initialState: 0)
        let connectResumeBody = try syncEngineJSONData(connectResumeJSON)
        let pullBody = try syncEngineJSONData(scopePullJSON(
            cursor: finalCursor,
            checksum: rebuiltChecksum
        ))
        let rebuildForbiddenBody = try syncEngineJSONData(["error": "rebuild page must not be requested"])
        let unexpectedBody = try syncEngineJSONData(["error": "unexpected"])
        MockURLProtocol.requestHandler = { request in
            let path = request.url!.path
            if path.hasSuffix("/sync/connect") {
                return syncEngineResponse(request, body: connectResumeBody)
            } else if path.hasSuffix("/sync/rebuild") {
                rebuildRequestCount.withLock { $0 += 1 }
                return syncEngineResponse(request, statusCode: 500, body: rebuildForbiddenBody)
            } else if path.hasSuffix("/sync/pull") {
                return syncEngineResponse(request, body: pullBody)
            }
            return syncEngineResponse(request, statusCode: 500, body: unexpectedBody)
        }

        let (engine2, db2) = try makeIntegrationEnv(dbPath: dbPath)
        addTeardownBlock {
            await engine2.stop()
            try? db2.close()
        }
        try await engine2.start()

        XCTAssertEqual(rebuildRequestCount.withLock { $0 }, 0)
        XCTAssertEqual(
            try db2.queryOne("SELECT ship_address FROM orders WHERE id = ?", params: ["w1"])?["ship_address"] as String?,
            "Applied before finality"
        )
        let recoveredScope = try db2.readTransaction { connection in
            try SynchroMeta.getScope(connection, scopeID: scopeID)
        }
        XCTAssertEqual(recoveredScope?.cursor, finalCursor)
        XCTAssertEqual(try decodedChecksum(recoveredScope?.checksum), rebuiltChecksum)
        XCTAssertNil(try db2.readTransaction { try SynchroMeta.getRebuildAttempt($0, scopeID: scopeID) })
    }

    func testRebuildRestartRequiredRestartsOnlyAffectedScope() async throws {
        let otherScopeID = "orders:other"
        let requestState = OSAllocatedUnfairLock(initialState: (
            rebuildRequestCount: 0,
            rebuildIDs: [String](),
            pullRequestCount: 0
        ))
        let databaseForHandler = OSAllocatedUnfairLock<SynchroDatabase?>(initialState: nil)
        let scopeID = scopeID
        let connectBody = try syncEngineJSONData(connectJSON)
        let firstRebuildBody = try syncEngineJSONData(rebuildJSON(finalCursor: "scope_cursor_1"))
        let restartedRebuildBody = try syncEngineJSONData(rebuildJSON(finalCursor: "scope_cursor_restarted"))
        let restartRequiredBody = try syncEngineJSONData([
            "error": [
                "code": "rebuild_restart_required",
                "message": "stale rebuild",
                "retryable": false,
                "scope_id": scopeID,
            ],
        ])
        let firstPullBody = try syncEngineJSONData(scopePullJSON(cursor: "scope_cursor_2"))
        let secondPullBody = try syncEngineJSONData([
            "changes": [] as [Any],
            "scope_set_version": 1,
            "scope_cursors": [otherScopeID: "other_scope_cursor_next"],
            "scope_updates": ["add": [] as [Any], "remove": [] as [Any]],
            "rebuild": [scopeID],
            "has_more": false,
            "checksums": [
                scopeID: try checksumJSONObject(emptyScopeChecksum),
                otherScopeID: try checksumJSONObject(protocolEmptyScopeChecksum(scopeID: otherScopeID)),
            ],
        ])
        let unexpectedBody = try syncEngineJSONData(["error": "unexpected"])

        MockURLProtocol.requestHandler = { request in
            let path = request.url!.path
            if path.hasSuffix("/sync/connect") {
                return syncEngineResponse(request, body: connectBody)
            } else if path.hasSuffix("/sync/rebuild") {
                let body = try XCTUnwrap(
                    JSONSerialization.jsonObject(with: try XCTUnwrap(request.bodyData())) as? [String: Any]
                )
                let rebuildID = try XCTUnwrap(body["rebuild_id"] as? String)
                let requestCount = requestState.withLock { state in
                    state.rebuildRequestCount += 1
                    state.rebuildIDs.append(rebuildID)
                    return state.rebuildRequestCount
                }
                switch requestCount {
                case 1:
                    return syncEngineResponse(request, body: firstRebuildBody)
                case 2:
                    try databaseForHandler.withLock { database in
                        try XCTUnwrap(database).writeSyncLockedTransaction { connection in
                            try connection.execute(
                                sql: "INSERT INTO orders (id, ship_address, user_id, updated_at) VALUES (?, ?, ?, ?)",
                                arguments: ["preserved", "keep this row", "u1", "2026-01-01T10:00:00.000000Z"]
                            )
                            let mutationID = UUID().uuidString.lowercased()
                            try connection.execute(
                                sql: """
                                    INSERT INTO _synchro_pending_changes
                                        (mutation_id, capture_uuid, table_id, table_name, record_id, pk_field_id,
                                         pk_logical_type, operation, authored_schema_version, authored_schema_hash,
                                         base_version, client_version, lifecycle_state, source_kind, created_at, updated_at)
                                    VALUES (?, ?, ?, ?, ?, ?, ?, 'insert', ?, ?, NULL, ?, 'sealed', 'test', ?, ?)
                                    """,
                                arguments: [
                                    mutationID, mutationID, "table-orders", "orders", "preserved", "field-id", "string",
                                    1, protocolTestSchemaHash, "2026-01-01T10:00:00.000000Z",
                                    "2026-01-01T10:00:00.000000Z", "2026-01-01T10:00:00.000000Z",
                                ]
                            )
                        }
                    }
                    return syncEngineResponse(request, statusCode: 409, body: restartRequiredBody)
                default:
                    return syncEngineResponse(request, body: restartedRebuildBody)
                }
            } else if path.hasSuffix("/sync/pull") {
                let pullRequestCount = requestState.withLock { state in
                    state.pullRequestCount += 1
                    return state.pullRequestCount
                }
                if pullRequestCount == 1 {
                    return syncEngineResponse(request, body: firstPullBody)
                }
                return syncEngineResponse(request, body: secondPullBody)
            }
            return syncEngineResponse(request, statusCode: 500, body: unexpectedBody)
        }

        let (engine, db) = try makeIntegrationEnv()
        databaseForHandler.withLock { $0 = db }
        addTeardownBlock { await engine.stop() }
        try await engine.start()
        try db.writeTransaction { connection in
            try SynchroMeta.upsertScope(
                connection,
                scopeID: otherScopeID,
                cursor: "other_scope_cursor_old",
                checksum: try checksumJSONString(protocolEmptyScopeChecksum(scopeID: otherScopeID))
            )
        }

        try await engine.syncNow()

        XCTAssertEqual(requestState.withLock { $0.rebuildRequestCount }, 3)
        XCTAssertNotEqual(requestState.withLock { $0.rebuildIDs[1] }, requestState.withLock { $0.rebuildIDs[2] })
        XCTAssertEqual(
            try db.queryOne("SELECT ship_address FROM orders WHERE id = ?", params: ["preserved"])?["ship_address"] as String?,
            "keep this row"
        )
        XCTAssertTrue(try ChangeTracker(database: db).hasPendingChanges())
        let otherScope = try db.readTransaction { connection in
            try SynchroMeta.getScope(connection, scopeID: otherScopeID)
        }
        XCTAssertEqual(otherScope?.cursor, "other_scope_cursor_next")
        XCTAssertNil(try db.readTransaction { try SynchroMeta.getRebuildAttempt($0, scopeID: scopeID) })
    }

    func testFinalChecksumMismatchStartsNewRebuildAttempt() async throws {
        let rebuiltRecord = try authoritativeRecord(
            id: "w1",
            shipAddress: "checksum recovery",
            updatedAt: "2026-01-01T12:00:00.000000Z",
            serverVersion: "server-version-checksum"
        )
        let rebuiltChecksum = try authoritativeScopeChecksum([rebuiltRecord])
        let requestState = OSAllocatedUnfairLock(initialState: (
            rebuildRequestCount: 0,
            rebuildIDs: [String](),
            stateBeforeReplacement: Optional<LocalScopeState>.none
        ))
        let databaseForHandler = OSAllocatedUnfairLock<SynchroDatabase?>(initialState: nil)
        let scopeID = scopeID
        let connectBody = try syncEngineJSONData(connectJSON)
        let firstRebuildBody = try syncEngineJSONData(rebuildJSON(
            records: [rebuiltRecord.json],
            finalCursor: "scope_cursor_bad_checksum",
            checksum: emptyScopeChecksum
        ))
        let recoveredRebuildBody = try syncEngineJSONData(rebuildJSON(
            records: [rebuiltRecord.json],
            finalCursor: "scope_cursor_recovered",
            checksum: rebuiltChecksum
        ))
        let pullBody = try syncEngineJSONData(scopePullJSON(
            cursor: "scope_cursor_recovered",
            checksum: rebuiltChecksum
        ))
        let unexpectedBody = try syncEngineJSONData(["error": "unexpected"])

        MockURLProtocol.requestHandler = { request in
            let path = request.url!.path
            if path.hasSuffix("/sync/connect") {
                return syncEngineResponse(request, body: connectBody)
            } else if path.hasSuffix("/sync/rebuild") {
                let body = try XCTUnwrap(
                    JSONSerialization.jsonObject(with: try XCTUnwrap(request.bodyData())) as? [String: Any]
                )
                let rebuildID = try XCTUnwrap(body["rebuild_id"] as? String)
                let rebuildRequestCount = requestState.withLock { state in
                    state.rebuildRequestCount += 1
                    state.rebuildIDs.append(rebuildID)
                    return state.rebuildRequestCount
                }
                if rebuildRequestCount == 1 {
                    return syncEngineResponse(request, body: firstRebuildBody)
                }
                let stateBeforeReplacement = try databaseForHandler.withLock { database in
                    try XCTUnwrap(database).readTransaction { connection in
                        try SynchroMeta.getScope(connection, scopeID: scopeID)
                    }
                }
                requestState.withLock { $0.stateBeforeReplacement = stateBeforeReplacement }
                return syncEngineResponse(request, body: recoveredRebuildBody)
            } else if path.hasSuffix("/sync/pull") {
                return syncEngineResponse(request, body: pullBody)
            }
            return syncEngineResponse(request, statusCode: 500, body: unexpectedBody)
        }

        let (engine, db) = try makeIntegrationEnv()
        databaseForHandler.withLock { $0 = db }
        addTeardownBlock { await engine.stop() }
        try await engine.start()

        XCTAssertEqual(requestState.withLock { $0.rebuildRequestCount }, 2)
        XCTAssertNotEqual(requestState.withLock { $0.rebuildIDs[0] }, requestState.withLock { $0.rebuildIDs[1] })
        let replacementStateWasCleared = requestState.withLock { state in
            (state.stateBeforeReplacement?.cursor == nil, state.stateBeforeReplacement?.checksum == nil)
        }
        XCTAssertTrue(replacementStateWasCleared.0)
        XCTAssertTrue(replacementStateWasCleared.1)
        let scope = try db.readTransaction { connection in
            try SynchroMeta.getScope(connection, scopeID: scopeID)
        }
        XCTAssertEqual(scope?.cursor, "scope_cursor_recovered")
        XCTAssertEqual(try decodedChecksum(scope?.checksum), rebuiltChecksum)
    }

    func testFirstStartBindsClientAndRejectsMismatchBeforeHTTP() async throws {
        let dbPath = tempDBPath()
        let requestCount = OSAllocatedUnfairLock(initialState: 0)
        let connectBody = try syncEngineJSONData(connectJSON)
        let rebuildBody = try syncEngineJSONData(rebuildJSON(finalCursor: "scope_cursor_1"))
        let pullBody = try syncEngineJSONData(scopePullJSON(cursor: "scope_cursor_2"))
        let unexpectedBody = try syncEngineJSONData(["error": "unexpected"])
        MockURLProtocol.requestHandler = { request in
            requestCount.withLock { $0 += 1 }
            let path = request.url!.path
            if path.hasSuffix("/sync/connect") {
                return syncEngineResponse(request, body: connectBody)
            }
            if path.hasSuffix("/sync/rebuild") {
                return syncEngineResponse(request, body: rebuildBody)
            }
            if path.hasSuffix("/sync/pull") {
                return syncEngineResponse(request, body: pullBody)
            }
            return syncEngineResponse(request, statusCode: 500, body: unexpectedBody)
        }

        let (firstEngine, firstDatabase) = try makeIntegrationEnv(
            dbPath: dbPath,
            clientID: "client-one"
        )
        try await firstEngine.start()
        XCTAssertEqual(
            try firstDatabase.readTransaction { try SynchroMeta.get($0, key: .clientServerID) },
            "client-one"
        )
        await firstEngine.stop()
        try firstDatabase.close()

        let (secondEngine, secondDatabase) = try makeIntegrationEnv(
            dbPath: dbPath,
            clientID: "client-two"
        )
        addTeardownBlock {
            await secondEngine.stop()
            try? secondDatabase.close()
        }
        do {
            try await secondEngine.start()
            XCTFail("Expected client binding rejection")
        } catch let error as SynchroError {
            guard case .invalidResponse = error else {
                XCTFail("Expected client binding rejection, got \(error)")
                return
            }
        }

        XCTAssertEqual(requestCount.withLock { $0 }, 3)
        XCTAssertEqual(
            try secondDatabase.readTransaction { try SynchroMeta.get($0, key: .clientServerID) },
            "client-one"
        )
        XCTAssertEqual(
            try secondDatabase.query("SELECT * FROM _synchro_pending_changes", params: nil).count,
            0
        )
    }

    func testSeedConnectWithoutDispositionKeepsReceiptsAndBindingUnset() async throws {
        let seedScopeID = "global"
        let seedReceipt = "seed-receipt"
        let scopeSetVersion: Int64 = 7
        let unexpectedBody = try syncEngineJSONData(["error": "unexpected"])
        let connectBody = try syncEngineJSONData([
            "server_time": "2026-01-01T12:00:00.000Z",
            "protocol_version": 3,
            "client_generation": 1,
            "scope_set_version": scopeSetVersion,
            "schema": [
                "version": 1,
                "hash": protocolTestSchemaHash,
                "action": "none",
            ],
            "scopes": ["add": [] as [Any], "remove": [] as [Any]],
            "scope_cursor_updates": [:] as [String: Any],
        ])

        MockURLProtocol.requestHandler = { request in
            guard request.url!.path.hasSuffix("/sync/connect") else {
                return syncEngineResponse(request, statusCode: 500, body: unexpectedBody)
            }
            return syncEngineResponse(request, body: connectBody)
        }

        let (engine, db) = try makeIntegrationEnv(clientID: "seed-client")
        addTeardownBlock {
            await engine.stop()
            try? db.close()
        }
        try installPortableSeedBootstrapState(
            in: db,
            scopeID: seedScopeID,
            receipt: seedReceipt,
            scopeSetVersion: scopeSetVersion
        )

        do {
            try await engine.start()
            XCTFail("seed connect without a disposition must fail")
        } catch {
        }

        try db.readTransaction { connection in
            XCTAssertNil(try SynchroMeta.get(connection, key: .clientServerID))
            XCTAssertEqual(try SynchroMeta.getSeedReceipts(connection), [seedScopeID: seedReceipt])
            XCTAssertNil(try SynchroMeta.getScope(connection, scopeID: seedScopeID)?.cursor)
            XCTAssertEqual(try SynchroMeta.getInt64(connection, key: .clientGeneration), 0)
        }
    }

    func testInvalidSeedReceiptIsRemovedBeforeConnectWithoutAffectingOtherScopes() async throws {
        let validScopeID = "global"
        let invalidScopeID = "orders:corrupt"
        let validReceipt = "valid-seed-receipt"
        let invalidReceipt = "invalid-seed-receipt"
        let requestBody = OSAllocatedUnfairLock(initialState: Data?.none)
        let unexpectedBody = try syncEngineJSONData(["error": "unexpected"])
        let captureStopBody = try syncEngineJSONData(["error": "stop after request capture"])

        MockURLProtocol.requestHandler = { request in
            guard request.url!.path.hasSuffix("/sync/connect") else {
                return syncEngineResponse(request, statusCode: 400, body: unexpectedBody)
            }
            requestBody.withLock { $0 = request.bodyData() }
            return syncEngineResponse(request, statusCode: 400, body: captureStopBody)
        }

        let (engine, db) = try makeIntegrationEnv(clientID: "seed-client", maxRetryAttempts: 0)
        addTeardownBlock {
            await engine.stop()
            try? db.close()
        }
        try installPortableSeedBootstrapState(
            in: db,
            scopeID: validScopeID,
            receipt: validReceipt,
            scopeSetVersion: 0
        )

        let validChecksum = try checksumJSONString(protocolEmptyScopeChecksum(scopeID: validScopeID))
        let invalidChecksum = validChecksum
        try db.writeTransaction { connection in
            try SynchroMeta.upsertScope(
                connection,
                scopeID: invalidScopeID,
                cursor: nil,
                checksum: invalidChecksum,
                generation: 0,
                localChecksum: invalidChecksum
            )
            try connection.execute(
                sql: """
                    INSERT INTO _synchro_seed_receipts
                        (scope_id, receipt, schema_version, schema_hash, cardinality, checksum)
                    VALUES (?, ?, ?, ?, ?, ?)
                    """,
                arguments: [invalidScopeID, invalidReceipt, 1, protocolTestSchemaHash, 0, invalidChecksum]
            )
        }

        do {
            try await engine.start()
            XCTFail("the captured connection must fail")
        } catch {
        }

        let requestData = try XCTUnwrap(requestBody.withLock { $0 })
        let request = try XCTUnwrap(
            JSONSerialization.jsonObject(with: requestData) as? [String: Any]
        )
        XCTAssertEqual(request["seed_receipts"] as? [String: String], [validScopeID: validReceipt])

        let knownScopes = try XCTUnwrap(request["known_scopes"] as? [String: Any])
        let invalidScope = try XCTUnwrap(knownScopes[invalidScopeID] as? [String: Any])
        XCTAssertTrue(invalidScope["cursor"] is NSNull)

        try db.readTransaction { connection in
            XCTAssertEqual(
                try SynchroMeta.getSeedReceipts(connection),
                [validScopeID: validReceipt]
            )
            XCTAssertEqual(
                try SynchroMeta.getScope(connection, scopeID: validScopeID)?.checksum,
                validChecksum
            )
            XCTAssertEqual(
                try SynchroMeta.getScope(connection, scopeID: validScopeID)?.generation,
                0
            )
            let invalidScope = try SynchroMeta.getScope(connection, scopeID: invalidScopeID)
            XCTAssertNil(invalidScope?.cursor)
            XCTAssertNil(invalidScope?.checksum)
            XCTAssertEqual(invalidScope?.localChecksum, "")
            XCTAssertEqual(invalidScope?.generation, 1)
            XCTAssertNil(try SynchroMeta.get(connection, key: .clientServerID))
            XCTAssertEqual(try SynchroMeta.getInt64(connection, key: .clientGeneration), 0)
        }
    }

    func testPortableSeedBootstrapLeavesClientBindingUnset() async throws {
        let unexpectedBody = try syncEngineJSONData(["error": "unexpected"])
        MockURLProtocol.requestHandler = { request in
            syncEngineResponse(request, statusCode: 500, body: unexpectedBody)
        }
        let (engine, db) = try makeIntegrationEnv(clientID: "seed-client")
        addTeardownBlock {
            await engine.stop()
            try? db.close()
        }
        try db.writeTransaction { connection in
            try connection.execute(
                sql: """
                    INSERT INTO _synchro_seed_receipts
                        (scope_id, receipt, schema_version, schema_hash, cardinality, checksum)
                    VALUES (?, ?, ?, ?, ?, ?)
                    """,
                arguments: ["orders:seed", "seed-receipt", 1, protocolTestSchemaHash, 0, "seed-checksum"]
            )
        }

        do {
            try await engine.start()
            XCTFail("Expected connection failure")
        } catch {
        }
        XCTAssertNil(try db.readTransaction { try SynchroMeta.get($0, key: .clientServerID) })
    }

    func testConnectedStateInstallClearsMatchingDurableBackoffWithCommittedState() async throws {
        let (engine, db) = try makeIntegrationEnv()
        addTeardownBlock { await engine.stop() }
        let request = ConnectRequest(
            clientID: "test-device",
            clientGeneration: nil,
            platform: "ios",
            appVersion: "1.0.0",
            protocolVersion: 3,
            schemaReset: nil,
            schema: SchemaRef(version: 0, hash: ""),
            scopeSetVersion: 0,
            knownScopes: [:],
            seedReceipts: nil
        )
        let requestBody = try JSONEncoder.synchroEncoder().encode(request)
        let requestJSON = try XCTUnwrap(String(data: requestBody, encoding: .utf8))
        let response = try JSONDecoder.synchroDecoder().decode(
            ConnectResponse.self,
            from: JSONSerialization.data(withJSONObject: connectJSON)
        )
        try db.writeTransaction { connection in
            try SynchroMeta.upsertBackoffRecord(
                connection,
                record: LocalBackoffRecord(
                    resumeState: .connecting,
                    workIdentity: requestJSON,
                    retryClassification: .network,
                    attemptCount: 1,
                    nextRetryAtMS: 1
                )
            )
        }

        try await engine.installConnectedState(
            response,
            completedConnectRequestBody: requestBody
        )

        XCTAssertEqual(try db.readTransaction { try SynchroMeta.getInt64($0, key: .clientGeneration) }, 1)
        XCTAssertNil(try db.readTransaction { try SynchroMeta.getBackoffRecord($0) })

        let path = db.path
        try db.close()
        let recovered = try SynchroDatabase(path: path)
        defer { try? recovered.close() }
        XCTAssertEqual(try recovered.readTransaction { try SynchroMeta.getInt64($0, key: .clientGeneration) }, 1)
        XCTAssertNil(try recovered.readTransaction { try SynchroMeta.getBackoffRecord($0) })
    }

    func testRetryBackoffPersistsBeforeDelay() async throws {
        let pullRequestBody = OSAllocatedUnfairLock<String?>(initialState: nil)
        let connectBody = try syncEngineJSONData(connectJSON)
        let rebuildBody = try syncEngineJSONData(rebuildJSON(finalCursor: "scope_cursor_1"))
        let temporaryUnavailableBody = try syncEngineJSONData(retryableTemporaryUnavailableError())
        let unexpectedBody = try syncEngineJSONData(["error": "unexpected"])

        MockURLProtocol.requestHandler = { request in
            let path = request.url!.path
            if path.hasSuffix("/sync/connect") {
                return syncEngineResponse(request, body: connectBody)
            } else if path.hasSuffix("/sync/rebuild") {
                return syncEngineResponse(request, body: rebuildBody)
            } else if path.hasSuffix("/sync/pull") {
                pullRequestBody.withLock { $0 = String(data: request.bodyData()!, encoding: .utf8) }
                return syncEngineResponse(
                    request,
                    statusCode: 503,
                    body: temporaryUnavailableBody,
                    headerFields: ["Retry-After": "60"]
                )
            }
            return syncEngineResponse(request, statusCode: 500, body: unexpectedBody)
        }

        let (engine, db) = try makeIntegrationEnv(maxRetryAttempts: 0)
        addTeardownBlock { await engine.stop() }

        try await engine.start()

        let backoff = try db.readTransaction { db in
            try SynchroMeta.getBackoffRecord(db)
        }
        XCTAssertEqual(backoff?.resumeState, .pulling)
        XCTAssertEqual(backoff?.workIdentity, pullRequestBody.withLock { $0 })
        XCTAssertEqual(backoff?.retryClassification, .http503)
        XCTAssertEqual(backoff?.attemptCount, 1)
        XCTAssertGreaterThan(backoff?.nextRetryAtMS ?? 0, Int64(Date().timeIntervalSince1970 * 1_000))
    }

    func testRestartArmsDurableBackoffDeadlineBeforeReconnect() async throws {
        let dbPath = tempDBPath()
        let clientID = "durable-backoff-restart-device"
        let database = try SynchroDatabase(path: dbPath)
        let connectRequest = ConnectRequest(
            clientID: clientID,
            clientGeneration: nil,
            platform: "ios",
            appVersion: "1.0.0",
            protocolVersion: 3,
            schemaReset: nil,
            schema: SchemaRef(version: 0, hash: ""),
            scopeSetVersion: 0,
            knownScopes: [:],
            seedReceipts: nil
        )
        let requestJSON = " \n" + String(data: try JSONEncoder.synchroEncoder().encode(connectRequest), encoding: .utf8)! + "\n "
        let deadline = Int64(Date().timeIntervalSince1970 * 1_000) + 2_000
        try database.writeTransaction { db in
            try SynchroMeta.upsertBackoffRecord(
                db,
                record: LocalBackoffRecord(
                    resumeState: .connecting,
                    workIdentity: requestJSON,
                    retryClassification: .network,
                    attemptCount: 1,
                    nextRetryAtMS: deadline
                )
            )
        }
        try database.close()

        let firstConnectAtMS = OSAllocatedUnfairLock<Int64?>(initialState: nil)
        let reconnectStarted = expectation(description: "reconnect begins after the stored deadline")
        let connectBody = try syncEngineJSONData(connectJSON)
        let rebuildBody = try syncEngineJSONData(rebuildJSON(finalCursor: "scope_cursor_1"))
        let pullBody = try syncEngineJSONData(scopePullJSON(cursor: "scope_cursor_2"))
        let unexpectedBody = try syncEngineJSONData(["error": "unexpected"])
        MockURLProtocol.requestHandler = { request in
            let path = request.url!.path
            if path.hasSuffix("/sync/connect") {
                XCTAssertEqual(request.bodyData(), Data(requestJSON.utf8))
                firstConnectAtMS.withLock { firstConnect in
                    if firstConnect == nil {
                        firstConnect = Int64(Date().timeIntervalSince1970 * 1_000)
                    }
                }
                reconnectStarted.fulfill()
                return syncEngineResponse(request, body: connectBody)
            } else if path.hasSuffix("/sync/rebuild") {
                return syncEngineResponse(request, body: rebuildBody)
            } else if path.hasSuffix("/sync/pull") {
                return syncEngineResponse(request, body: pullBody)
            }
            return syncEngineResponse(request, statusCode: 500, body: unexpectedBody)
        }

        let (engine, recoveredDatabase) = try makeIntegrationEnv(dbPath: dbPath, clientID: clientID)
        addTeardownBlock {
            await engine.stop()
            try? recoveredDatabase.close()
        }

        try await engine.start()

        XCTAssertLessThan(Int64(Date().timeIntervalSince1970 * 1_000), deadline)
        XCTAssertNil(firstConnectAtMS.withLock { $0 })
        await fulfillment(of: [reconnectStarted], timeout: 10)

        // The reconnect must wait for the persisted absolute deadline. The
        // expectation timeout above is only a liveness bound.
        let connectedAtMS = try XCTUnwrap(firstConnectAtMS.withLock { $0 })
        XCTAssertGreaterThanOrEqual(connectedAtMS, deadline)
        try await waitForBackoffClear(in: recoveredDatabase)
        XCTAssertNil(try recoveredDatabase.readTransaction { db in
            try SynchroMeta.getBackoffRecord(db)
        })
    }

    // The large debounce proves that the start itself pushes the captured change.
    func testStartupReplaysPullBackoffThenPushesCapturedChange() async throws {
        let dbPath = tempDBPath()
        let clientID = "recovered-pull-device"
        let requestJSON = try persistRecoveredPullBackoffWithCapturedChange(dbPath: dbPath, clientID: clientID)

        let callLog = OSAllocatedUnfairLock(initialState: [String]())
        let pushedRecordIDs = OSAllocatedUnfairLock(initialState: [String]())
        let replayedRequestJSON = OSAllocatedUnfairLock<String?>(initialState: nil)
        let pushSchema = ordersLocalSchemaTable(includeNotes: false)
        let connectBody = try syncEngineJSONData(connectResumeJSON)
        let unexpectedRebuildBody = try syncEngineJSONData(["error": "unexpected rebuild"])
        let pullBody = try syncEngineJSONData(scopePullJSON(cursor: "scope_cursor_2"))
        let unexpectedBody = try syncEngineJSONData(["error": "unexpected"])
        MockURLProtocol.requestHandler = { request in
            let path = request.url!.path
            if path.hasSuffix("/sync/connect") {
                callLog.withLock { $0.append("connect") }
                return syncEngineResponse(request, body: connectBody)
            } else if path.hasSuffix("/sync/push") {
                callLog.withLock { $0.append("push") }
                return try syncEngineAcceptingPushResponse(request, schema: pushSchema, pushedRecordIDs: pushedRecordIDs)
            } else if path.hasSuffix("/sync/rebuild") {
                callLog.withLock { $0.append("rebuild") }
                return syncEngineResponse(request, statusCode: 500, body: unexpectedRebuildBody)
            } else if path.hasSuffix("/sync/pull") {
                let isReplay = callLog.withLock { log -> Bool in
                    log.append("pull")
                    return log == ["connect", "pull"]
                }
                if isReplay {
                    replayedRequestJSON.withLock { $0 = String(data: request.bodyData()!, encoding: .utf8) }
                }
                return syncEngineResponse(request, body: pullBody)
            }
            return syncEngineResponse(request, statusCode: 500, body: unexpectedBody)
        }

        let (engine, recoveredDatabase) = try makeIntegrationEnv(
            dbPath: dbPath,
            clientID: clientID,
            pushDebounce: 3_600,
            syncInterval: 3_600
        )
        addTeardownBlock {
            await engine.stop()
            try? recoveredDatabase.close()
        }
        try await engine.start()

        XCTAssertEqual(callLog.withLock { $0 }, ["connect", "pull", "push", "pull"])
        XCTAssertEqual(replayedRequestJSON.withLock { $0 }, requestJSON)
        XCTAssertEqual(pushedRecordIDs.withLock { $0 }, ["w1"])
        XCTAssertTrue(try ChangeTracker(database: recoveredDatabase).inspectPendingMutations().isEmpty)
        XCTAssertNil(try recoveredDatabase.readTransaction { db in
            try SynchroMeta.getBackoffRecord(db)
        })
    }

    func testStartupSchedulesChangeCapturedBeforeThePendingObserverStarts() async throws {
        let dbPath = tempDBPath()
        let clientID = "captured-before-observer-device"
        _ = try persistRecoveredPullBackoffWithCapturedChange(dbPath: dbPath, clientID: clientID)
        let (engine, recoveredDatabase) = try makeIntegrationEnv(
            dbPath: dbPath,
            clientID: clientID,
            pushDebounce: 0.05,
            syncInterval: 3_600
        )
        addTeardownBlock {
            await engine.stop()
            try? recoveredDatabase.close()
        }
        let pullCount = OSAllocatedUnfairLock(initialState: 0)
        let pushedRecordIDs = OSAllocatedUnfairLock(initialState: [String]())
        let handlerDatabase = OSAllocatedUnfairLock<SynchroDatabase?>(initialState: recoveredDatabase)
        let pushSchema = ordersLocalSchemaTable(includeNotes: false)
        let connectBody = try syncEngineJSONData(connectResumeJSON)
        let pullBody = try syncEngineJSONData(scopePullJSON(cursor: "scope_cursor_2"))
        let unexpectedBody = try syncEngineJSONData(["error": "unexpected"])
        MockURLProtocol.requestHandler = { request in
            let path = request.url!.path
            if path.hasSuffix("/sync/connect") {
                return syncEngineResponse(request, body: connectBody)
            } else if path.hasSuffix("/sync/push") {
                return try syncEngineAcceptingPushResponse(request, schema: pushSchema, pushedRecordIDs: pushedRecordIDs)
            } else if path.hasSuffix("/sync/pull") {
                // The pull after the startup push is the last startup step before the observer install.
                if pullCount.withLock({ count -> Int in count += 1; return count }) == 2 {
                    try handlerDatabase.withLock { database in
                        _ = try XCTUnwrap(database).execute(
                            "INSERT INTO orders (id, ship_address, user_id, updated_at) VALUES (?, ?, ?, ?)",
                            params: ["w2", "during startup", "u1", "2026-01-01T11:00:00.000Z"]
                        )
                    }
                }
                return syncEngineResponse(request, body: pullBody)
            }
            return syncEngineResponse(request, statusCode: 500, body: unexpectedBody)
        }

        try await engine.start()

        let tracker = ChangeTracker(database: recoveredDatabase)
        // A write transaction notifies the pending observer and restarts the debounce, so the wait only reads.
        let deadline = Date().addingTimeInterval(5)
        while try !tracker.inspectPendingMutations().isEmpty, Date() < deadline {
            try await Task.sleep(nanoseconds: 20_000_000)
        }
        XCTAssertEqual(pushedRecordIDs.withLock { $0 }, ["w1", "w2"])
        XCTAssertTrue(try tracker.inspectPendingMutations().isEmpty)
    }

    func testPendingCountPollingDoesNotDelayTheDebouncedPush() async throws {
        let pushedRecordIDs = OSAllocatedUnfairLock(initialState: [String]())
        let pushSchema = ordersLocalSchemaTable(includeNotes: false)
        let connectBody = try syncEngineJSONData(connectJSON)
        let rebuildBody = try syncEngineJSONData(rebuildJSON(finalCursor: "scope_cursor_1"))
        let pullBody = try syncEngineJSONData(scopePullJSON(cursor: "scope_cursor_2"))
        let unexpectedBody = try syncEngineJSONData(["error": "unexpected"])
        MockURLProtocol.requestHandler = { request in
            let path = request.url!.path
            if path.hasSuffix("/sync/connect") {
                return syncEngineResponse(request, body: connectBody)
            } else if path.hasSuffix("/sync/rebuild") {
                return syncEngineResponse(request, body: rebuildBody)
            } else if path.hasSuffix("/sync/pull") {
                return syncEngineResponse(request, body: pullBody)
            } else if path.hasSuffix("/sync/push") {
                return try syncEngineAcceptingPushResponse(request, schema: pushSchema, pushedRecordIDs: pushedRecordIDs)
            }
            return syncEngineResponse(request, statusCode: 500, body: unexpectedBody)
        }
        let pushDebounce: TimeInterval = 0.3
        let (engine, database) = try makeIntegrationEnv(pushDebounce: pushDebounce, syncInterval: 3_600)
        addTeardownBlock {
            await engine.stop()
            try? database.close()
        }
        try await engine.start()

        _ = try database.execute(
            "INSERT INTO orders (id, ship_address, user_id, updated_at) VALUES (?, ?, ?, ?)",
            params: ["w1", "polled", "u1", "2026-01-01T13:00:00.000Z"]
        )
        let writtenAt = Date()
        let tracker = ChangeTracker(database: database)
        // Each poll is sooner than the debounce. A poll that changes no rows must not start the debounce again.
        while pushedRecordIDs.withLock({ $0.isEmpty }), Date().timeIntervalSince(writtenAt) < pushDebounce + 1 {
            _ = try tracker.pendingChangeCount()
            try await Task.sleep(nanoseconds: 20_000_000)
        }

        XCTAssertEqual(pushedRecordIDs.withLock { $0 }, ["w1"])
    }

    /// Stores a captured change and a due durable pull backoff, as a stopped engine leaves them.
    private func persistRecoveredPullBackoffWithCapturedChange(dbPath: String, clientID: String) throws -> String {
        let database = try SynchroDatabase(path: dbPath)
        let schemaManager = SchemaManager(database: database)
        try schemaManager.reconcileLocalSchema(
            schemaVersion: 1,
            schemaHash: protocolTestSchemaHash,
            tables: [ordersLocalSchemaTable(includeNotes: false)]
        )
        try database.writeTransaction { db in
            try SynchroMeta.upsertScope(
                db,
                scopeID: scopeID,
                cursor: "scope_cursor_1",
                checksum: try checksumJSONString(emptyScopeChecksum)
            )
            try SynchroMeta.setInt64(db, key: .scopeSetVersion, value: 1)
            try SynchroMeta.setInt64(db, key: .clientGeneration, value: 1)
        }
        _ = try database.execute(
            "INSERT INTO orders (id, ship_address, user_id, updated_at) VALUES (?, ?, ?, ?)",
            params: ["w1", "offline", "u1", "2026-01-01T10:00:00.000Z"]
        )
        let request = PullRequest(
            clientID: clientID,
            clientGeneration: 1,
            schema: SchemaRef(version: 1, hash: protocolTestSchemaHash),
            scopeSetVersion: 1,
            scopes: [scopeID: ScopeCursorRef(cursor: "scope_cursor_1")],
            limit: 100
        )
        let requestJSON = String(data: try JSONEncoder.synchroEncoder().encode(request), encoding: .utf8)!
        try database.writeTransaction { db in
            try SynchroMeta.upsertBackoffRecord(
                db,
                record: LocalBackoffRecord(
                    resumeState: .pulling,
                    workIdentity: requestJSON,
                    retryClassification: .network,
                    attemptCount: 1,
                    nextRetryAtMS: Int64(Date().timeIntervalSince1970 * 1_000) - 1
                )
            )
        }
        try database.close()
        return requestJSON
    }

    // The large debounce proves that the start itself pushes the captured change.
    func testStartupReplaysRebuildBackoffThenPushesCapturedChange() async throws {
        try await assertStartupResumesRebuildBackoff(
            capturedRecordIDs: ["w1"],
            expectedCalls: ["connect", "rebuild", "push", "pull"]
        )
    }

    // A rebuild is a middle stage of the cycle, so the pull must follow it.
    func testStartupPullsAfterResumedRebuildBackoffWithoutPendingChanges() async throws {
        try await assertStartupResumesRebuildBackoff(
            capturedRecordIDs: [],
            expectedCalls: ["connect", "rebuild", "pull"]
        )
    }

    private func assertStartupResumesRebuildBackoff(
        capturedRecordIDs: [String],
        expectedCalls: [String],
        file: StaticString = #filePath,
        line: UInt = #line
    ) async throws {
        let dbPath = tempDBPath()
        let clientID = "recovered-rebuild-device"
        let database = try SynchroDatabase(path: dbPath)
        let schemaManager = SchemaManager(database: database)
        try schemaManager.reconcileLocalSchema(
            schemaVersion: 1,
            schemaHash: protocolTestSchemaHash,
            tables: [ordersLocalSchemaTable(includeNotes: false)]
        )
        try database.writeTransaction { db in
            try SynchroMeta.upsertScope(
                db,
                scopeID: scopeID,
                cursor: nil,
                checksum: nil
            )
            try SynchroMeta.setInt64(db, key: .scopeSetVersion, value: 1)
            try SynchroMeta.setInt64(db, key: .clientGeneration, value: 1)
        }
        let pullProcessor = PullProcessor(database: database)
        let attempt = try pullProcessor.beginScopeRebuild(
            scopeID: scopeID,
            clientGeneration: 1,
            schemaVersion: 1,
            schemaHash: protocolTestSchemaHash,
            pageLimit: 100,
            syncedTables: [ordersLocalSchemaTable(includeNotes: false)]
        )
        for recordID in capturedRecordIDs {
            _ = try database.execute(
                "INSERT INTO orders (id, ship_address, user_id, updated_at) VALUES (?, ?, ?, ?)",
                params: [recordID, "offline", "u1", "2026-01-01T10:00:00.000Z"]
            )
        }
        let request = RebuildRequest(
            clientID: clientID,
            clientGeneration: attempt.clientGeneration,
            schema: SchemaRef(version: attempt.schemaVersion, hash: attempt.schemaHash),
            scope: attempt.scopeID,
            rebuildID: attempt.rebuildID,
            cursor: attempt.cursor,
            limit: attempt.pageLimit
        )
        let requestJSON = String(data: try JSONEncoder.synchroEncoder().encode(request), encoding: .utf8)!
        try database.writeTransaction { db in
            try SynchroMeta.upsertBackoffRecord(
                db,
                record: LocalBackoffRecord(
                    resumeState: .rebuilding,
                    workIdentity: requestJSON,
                    retryClassification: .network,
                    attemptCount: 1,
                    nextRetryAtMS: Int64(Date().timeIntervalSince1970 * 1_000) - 1
                )
            )
        }
        try database.close()

        let callLog = OSAllocatedUnfairLock(initialState: [String]())
        let pushedRecordIDs = OSAllocatedUnfairLock(initialState: [String]())
        let replayedRequestJSON = OSAllocatedUnfairLock<String?>(initialState: nil)
        let pushSchema = ordersLocalSchemaTable(includeNotes: false)
        let connectBody = try syncEngineJSONData(connectResumeJSON)
        let rebuildBody = try syncEngineJSONData(rebuildJSON(finalCursor: "scope_cursor_2"))
        let pullBody = try syncEngineJSONData(scopePullJSON(cursor: "scope_cursor_3"))
        let unexpectedBody = try syncEngineJSONData(["error": "unexpected"])
        MockURLProtocol.requestHandler = { request in
            let path = request.url!.path
            if path.hasSuffix("/sync/connect") {
                callLog.withLock { $0.append("connect") }
                return syncEngineResponse(request, body: connectBody)
            } else if path.hasSuffix("/sync/push") {
                callLog.withLock { $0.append("push") }
                return try syncEngineAcceptingPushResponse(request, schema: pushSchema, pushedRecordIDs: pushedRecordIDs)
            } else if path.hasSuffix("/sync/rebuild") {
                callLog.withLock { $0.append("rebuild") }
                replayedRequestJSON.withLock { $0 = String(data: request.bodyData()!, encoding: .utf8) }
                return syncEngineResponse(request, body: rebuildBody)
            } else if path.hasSuffix("/sync/pull") {
                callLog.withLock { $0.append("pull") }
                return syncEngineResponse(request, body: pullBody)
            }
            return syncEngineResponse(request, statusCode: 500, body: unexpectedBody)
        }

        let (engine, recoveredDatabase) = try makeIntegrationEnv(
            dbPath: dbPath,
            clientID: clientID,
            pushDebounce: 3_600,
            syncInterval: 3_600
        )
        addTeardownBlock {
            await engine.stop()
            try? recoveredDatabase.close()
        }
        try await engine.start()

        XCTAssertEqual(callLog.withLock { $0 }, expectedCalls, file: file, line: line)
        XCTAssertEqual(replayedRequestJSON.withLock { $0 }, requestJSON, file: file, line: line)
        XCTAssertEqual(pushedRecordIDs.withLock { $0 }, capturedRecordIDs, file: file, line: line)
        XCTAssertTrue(
            try ChangeTracker(database: recoveredDatabase).inspectPendingMutations().isEmpty,
            file: file,
            line: line
        )
        XCTAssertNil(try recoveredDatabase.readTransaction { db in
            try SynchroMeta.getBackoffRecord(db)
        }, file: file, line: line)
    }

    func testStartupReplaysRebuildBackoffThenPushesBeforeOtherScopeRebuilds() async throws {
        let dbPath = tempDBPath()
        let clientID = "recovered-rebuild-device"
        // A second scope also needs a rebuild. The replayed rebuild is one step,
        // so the pending write must be pushed before this scope is rebuilt.
        let otherScopeID = "orders:other"
        let database = try SynchroDatabase(path: dbPath)
        let schemaManager = SchemaManager(database: database)
        try schemaManager.reconcileLocalSchema(
            schemaVersion: 1,
            schemaHash: protocolTestSchemaHash,
            tables: [ordersLocalSchemaTable(includeNotes: false)]
        )
        try database.writeTransaction { db in
            try SynchroMeta.upsertScope(
                db,
                scopeID: scopeID,
                cursor: nil,
                checksum: nil
            )
            try SynchroMeta.upsertScope(db, scopeID: otherScopeID, cursor: nil, checksum: nil)
            try SynchroMeta.setInt64(db, key: .scopeSetVersion, value: 1)
            try SynchroMeta.setInt64(db, key: .clientGeneration, value: 1)
        }
        let pullProcessor = PullProcessor(database: database)
        let attempt = try pullProcessor.beginScopeRebuild(
            scopeID: scopeID,
            clientGeneration: 1,
            schemaVersion: 1,
            schemaHash: protocolTestSchemaHash,
            pageLimit: 100,
            syncedTables: [ordersLocalSchemaTable(includeNotes: false)]
        )
        _ = try database.execute(
            "INSERT INTO orders (id, ship_address, user_id, updated_at) VALUES (?, ?, ?, ?)",
            params: ["w1", "offline", "u1", "2026-01-01T10:00:00.000Z"]
        )
        let request = RebuildRequest(
            clientID: clientID,
            clientGeneration: attempt.clientGeneration,
            schema: SchemaRef(version: attempt.schemaVersion, hash: attempt.schemaHash),
            scope: attempt.scopeID,
            rebuildID: attempt.rebuildID,
            cursor: attempt.cursor,
            limit: attempt.pageLimit
        )
        let requestJSON = String(data: try JSONEncoder.synchroEncoder().encode(request), encoding: .utf8)!
        try database.writeTransaction { db in
            try SynchroMeta.upsertBackoffRecord(
                db,
                record: LocalBackoffRecord(
                    resumeState: .rebuilding,
                    workIdentity: requestJSON,
                    retryClassification: .network,
                    attemptCount: 1,
                    nextRetryAtMS: Int64(Date().timeIntervalSince1970 * 1_000) - 1
                )
            )
        }
        try database.close()

        let handlerState = OSAllocatedUnfairLock(initialState: (
            callLog: [String](),
            replayedRequestJSON: Optional<String>.none
        ))
        let pushSchema = ordersLocalSchemaTable(includeNotes: false)
        let scopeID = scopeID
        let connectBody = try syncEngineJSONData(connectResumeJSON)
        let rebuiltScopeBody = try syncEngineJSONData(rebuildJSON(finalCursor: "scope_cursor_2"))
        let otherRebuildBody = try syncEngineJSONData([
            "scope": otherScopeID,
            "records": [] as [Any],
            "cursor": NSNull(),
            "has_more": false,
            "final_scope_cursor": "other_scope_cursor_1",
            "checksum": try checksumJSONObject(protocolEmptyScopeChecksum(scopeID: otherScopeID)),
        ])
        let pullBody = try syncEngineJSONData([
            "changes": [] as [Any],
            "scope_set_version": 1,
            "scope_cursors": [scopeID: "scope_cursor_3", otherScopeID: "other_scope_cursor_2"],
            "scope_updates": ["add": [] as [Any], "remove": [] as [Any]],
            "rebuild": [] as [Any],
            "has_more": false,
            "checksums": [
                scopeID: try checksumJSONObject(emptyScopeChecksum),
                otherScopeID: try checksumJSONObject(protocolEmptyScopeChecksum(scopeID: otherScopeID)),
            ],
        ])
        let unexpectedBody = try syncEngineJSONData(["error": "unexpected"])
        MockURLProtocol.requestHandler = { request in
            let path = request.url!.path
            if path.hasSuffix("/sync/connect") {
                handlerState.withLock { $0.callLog.append("connect") }
                return syncEngineResponse(request, body: connectBody)
            } else if path.hasSuffix("/sync/push") {
                handlerState.withLock { $0.callLog.append("push") }
                let body = try JSONSerialization.jsonObject(with: request.bodyData()!) as! [String: Any]
                let accepted = try (body["mutations"] as! [[String: Any]]).map {
                    try syncEngineAcceptedPushOutcome(
                        mutation: $0,
                        schema: pushSchema,
                        updatedAt: "2026-01-01T14:00:00.000000Z",
                        serverVersion: "2026-01-01T14:00:00.000000Z"
                    )
                }
                return try syncEngineResponse(request, body: syncEngineJSONData([
                    "batch_id": body["batch_id"]!,
                    "server_time": "2026-01-01T14:00:00.000Z",
                    "accepted": accepted,
                    "rejected": [] as [Any],
                ]))
            } else if path.hasSuffix("/sync/rebuild") {
                let body = try JSONSerialization.jsonObject(with: request.bodyData()!) as! [String: Any]
                if body["scope"] as? String == otherScopeID {
                    handlerState.withLock { $0.callLog.append("rebuild other") }
                    return syncEngineResponse(request, body: otherRebuildBody)
                }
                handlerState.withLock { state in
                    state.callLog.append("rebuild")
                    state.replayedRequestJSON = String(data: request.bodyData()!, encoding: .utf8)
                }
                return syncEngineResponse(request, body: rebuiltScopeBody)
            } else if path.hasSuffix("/sync/pull") {
                handlerState.withLock { $0.callLog.append("pull") }
                return syncEngineResponse(request, body: pullBody)
            }
            return syncEngineResponse(request, statusCode: 500, body: unexpectedBody)
        }

        let (engine, recoveredDatabase) = try makeIntegrationEnv(dbPath: dbPath, clientID: clientID)
        addTeardownBlock {
            await engine.stop()
            try? recoveredDatabase.close()
        }
        try await engine.start()

        XCTAssertEqual(handlerState.withLock { $0.callLog }, ["connect", "rebuild", "push", "rebuild other", "pull"])
        XCTAssertEqual(handlerState.withLock { $0.replayedRequestJSON }, requestJSON)
        XCTAssertFalse(try ChangeTracker(database: recoveredDatabase).hasPendingChanges())
        XCTAssertNil(try recoveredDatabase.readTransaction { db in
            try SynchroMeta.getBackoffRecord(db)
        })
    }

    func testStopRetainsDurableBackoffRecord() async throws {
        let pullCallCount = OSAllocatedUnfairLock(initialState: 0)
        let connectBody = try syncEngineJSONData(connectJSON)
        let rebuildBody = try syncEngineJSONData(rebuildJSON(finalCursor: "scope_cursor_1"))
        let temporaryUnavailableBody = try syncEngineJSONData(retryableTemporaryUnavailableError())
        let unexpectedBody = try syncEngineJSONData(["error": "unexpected"])

        MockURLProtocol.requestHandler = { request in
            let path = request.url!.path
            if path.hasSuffix("/sync/connect") {
                return syncEngineResponse(request, body: connectBody)
            } else if path.hasSuffix("/sync/rebuild") {
                return syncEngineResponse(request, body: rebuildBody)
            } else if path.hasSuffix("/sync/pull") {
                pullCallCount.withLock { $0 += 1 }
                return syncEngineResponse(
                    request,
                    statusCode: 503,
                    body: temporaryUnavailableBody,
                    headerFields: ["Retry-After": "60"]
                )
            }
            return syncEngineResponse(request, statusCode: 500, body: unexpectedBody)
        }

        let (engine, db) = try makeIntegrationEnv(maxRetryAttempts: 0)
        try await engine.start()
        let beforeStop = try db.readTransaction { db in
            try SynchroMeta.getBackoffRecord(db)
        }

        await engine.stop()

        let afterStop = try db.readTransaction { db in
            try SynchroMeta.getBackoffRecord(db)
        }
        XCTAssertEqual(afterStop, beforeStop)
        XCTAssertEqual(pullCallCount.withLock { $0 }, 1)
    }

    func testPushBackoffStoresSealedBatchIdentity() async throws {
        let pushState = OSAllocatedUnfairLock(initialState: (
            failPush: false,
            failedPushRequest: Optional<String>.none
        ))
        let pushSchema = ordersLocalSchemaTable(includeNotes: false)
        let connectBody = try syncEngineJSONData(connectJSON)
        let rebuildBody = try syncEngineJSONData(rebuildJSON(finalCursor: "scope_cursor_1"))
        let pullBody = try syncEngineJSONData(scopePullJSON(cursor: "scope_cursor_2"))
        let temporaryUnavailableBody = try syncEngineJSONData(retryableTemporaryUnavailableError())
        let unexpectedBody = try syncEngineJSONData(["error": "unexpected"])

        MockURLProtocol.requestHandler = { request in
            let path = request.url!.path
            if path.hasSuffix("/sync/connect") {
                return syncEngineResponse(request, body: connectBody)
            } else if path.hasSuffix("/sync/rebuild") {
                return syncEngineResponse(request, body: rebuildBody)
            } else if path.hasSuffix("/sync/push") {
                let body = try JSONSerialization.jsonObject(with: request.bodyData()!) as! [String: Any]
                if pushState.withLock({ $0.failPush }) {
                    pushState.withLock { $0.failedPushRequest = String(data: request.bodyData()!, encoding: .utf8) }
                    return syncEngineResponse(
                        request,
                        statusCode: 503,
                        body: temporaryUnavailableBody,
                        headerFields: ["Retry-After": "60"]
                    )
                }
                let mutations = body["mutations"] as! [[String: Any]]
                let accepted = try mutations.map {
                    try syncEngineAcceptedPushOutcome(
                        mutation: $0,
                        schema: pushSchema,
                        updatedAt: "2026-01-01T14:00:00.000000Z",
                        serverVersion: "2026-01-01T14:00:00.000000Z"
                    )
                }
                return try syncEngineResponse(request, body: syncEngineJSONData([
                    "batch_id": body["batch_id"]!,
                    "server_time": "2026-01-01T14:00:00.000Z",
                    "accepted": accepted,
                    "rejected": [] as [Any],
                ]))
            } else if path.hasSuffix("/sync/pull") {
                return syncEngineResponse(request, body: pullBody)
            }
            return syncEngineResponse(request, statusCode: 500, body: unexpectedBody)
        }

        let (engine, db) = try makeIntegrationEnv(maxRetryAttempts: 0)
        addTeardownBlock { await engine.stop() }
        try await engine.start()
        _ = try db.execute(
            "INSERT INTO orders (id, ship_address, user_id, updated_at) VALUES (?, ?, ?, ?)",
            params: ["w1", "123 Main St", "u1", "2026-01-01T10:00:00.000Z"]
        )
        pushState.withLock { $0.failPush = true }

        do {
            try await engine.syncNow()
            XCTFail("Expected retryable push failure")
        } catch is RetryableError {
        }

        let backoff = try db.readTransaction { db in
            try SynchroMeta.getBackoffRecord(db)
        }
        let sealedBatch = try db.queryOne(
            "SELECT batch_id, request_json FROM _synchro_push_batches WHERE state = 'pending'",
            params: nil
        )
        XCTAssertEqual(backoff?.resumeState, .pushing)
        XCTAssertEqual(backoff?.workIdentity, sealedBatch?["batch_id"] as String?)
        XCTAssertEqual(sealedBatch?["request_json"] as String?, pushState.withLock { $0.failedPushRequest })
    }

    // A pending intent that no push can send still makes a normal cycle enter its push stage.
    func testResumedPushBackoffRunsTheNormalCycleAfterTheReplay() async throws {
        let dbPath = tempDBPath()
        let failPush = OSAllocatedUnfairLock(initialState: true)
        let resumeConnect = OSAllocatedUnfairLock(initialState: false)
        let callLog = OSAllocatedUnfairLock(initialState: [String]())
        let pushedRecordIDs = OSAllocatedUnfairLock(initialState: [String]())
        let pushSchema = ordersLocalSchemaTable(includeNotes: false)
        let connectBody = try syncEngineJSONData(connectJSON)
        let resumeConnectBody = try syncEngineJSONData(connectResumeJSON)
        let rebuildBody = try syncEngineJSONData(rebuildJSON(finalCursor: "scope_cursor_1"))
        let pullBody = try syncEngineJSONData(scopePullJSON(cursor: "scope_cursor_2"))
        let temporaryUnavailableBody = try syncEngineJSONData(retryableTemporaryUnavailableError())
        let unexpectedBody = try syncEngineJSONData(["error": "unexpected"])
        MockURLProtocol.requestHandler = { request in
            let path = request.url!.path
            if path.hasSuffix("/sync/connect") {
                callLog.withLock { $0.append("connect") }
                return syncEngineResponse(request, body: resumeConnect.withLock { $0 } ? resumeConnectBody : connectBody)
            } else if path.hasSuffix("/sync/rebuild") {
                callLog.withLock { $0.append("rebuild") }
                return syncEngineResponse(request, body: rebuildBody)
            } else if path.hasSuffix("/sync/push") {
                callLog.withLock { $0.append("push") }
                if failPush.withLock({ $0 }) {
                    return syncEngineResponse(
                        request,
                        statusCode: 503,
                        body: temporaryUnavailableBody,
                        headerFields: ["Retry-After": "60"]
                    )
                }
                return try syncEngineAcceptingPushResponse(request, schema: pushSchema, pushedRecordIDs: pushedRecordIDs)
            } else if path.hasSuffix("/sync/pull") {
                callLog.withLock { $0.append("pull") }
                return syncEngineResponse(request, body: pullBody)
            }
            return syncEngineResponse(request, statusCode: 500, body: unexpectedBody)
        }

        let (failingEngine, failingDatabase) = try makeIntegrationEnv(dbPath: dbPath, maxRetryAttempts: 0)
        try await failingEngine.start()
        _ = try failingDatabase.execute(
            "INSERT INTO orders (id, ship_address, user_id, updated_at) VALUES (?, ?, ?, ?)",
            params: ["w1", "123 Main St", "u1", "2026-01-01T10:00:00.000Z"]
        )
        do {
            try await failingEngine.syncNow()
            XCTFail("Expected retryable push failure")
        } catch is RetryableError {
        }
        await failingEngine.stop()
        _ = try failingDatabase.execute(
            "INSERT INTO orders (id, ship_address, user_id, updated_at) VALUES (?, ?, ?, ?)",
            params: ["w2", "456 Oak Ave", "u1", "2026-01-01T10:00:00.000Z"]
        )
        try failingDatabase.writeTransaction { db in
            try db.execute(sql: "UPDATE _synchro_pending_changes SET lifecycle_state = 'legacy_blocked' WHERE record_id = 'w2'")
            let backoff = try XCTUnwrap(try SynchroMeta.getBackoffRecord(db))
            XCTAssertEqual(backoff.resumeState, .pushing)
            try SynchroMeta.upsertBackoffRecord(db, record: LocalBackoffRecord(
                resumeState: backoff.resumeState,
                workIdentity: backoff.workIdentity,
                retryClassification: backoff.retryClassification,
                attemptCount: backoff.attemptCount,
                nextRetryAtMS: Int64(Date().timeIntervalSince1970 * 1_000) - 1
            ))
        }
        try failingDatabase.close()
        failPush.withLock { $0 = false }
        resumeConnect.withLock { $0 = true }
        callLog.withLock { $0 = [] }

        let (engine, database) = try makeIntegrationEnv(dbPath: dbPath, pushDebounce: 3_600, syncInterval: 3_600)
        addTeardownBlock {
            await engine.stop()
            try? database.close()
        }
        let statuses = OSAllocatedUnfairLock(initialState: [SyncStatus]())
        let statusObserver = engine.onStatusChange { status in
            statuses.withLock { $0.append(status) }
        }
        defer { statusObserver.cancel() }
        try await engine.start()
        let resumedCalls = callLog.withLock { $0 }
        let resumedStatuses = statuses.withLock { $0 }

        callLog.withLock { $0 = [] }
        statuses.withLock { $0 = [] }
        try await engine.syncNow()
        let normalCycleCalls = callLog.withLock { $0 }
        let normalCycleStatuses = statuses.withLock { $0 }

        XCTAssertEqual(pushedRecordIDs.withLock { $0 }, ["w1"])
        XCTAssertEqual(normalCycleStatuses, [.pushing, .ready, .pulling, .ready])
        XCTAssertEqual(normalCycleCalls, ["pull"])
        let replayStart = try XCTUnwrap(resumedStatuses.firstIndex(of: .pushing))
        let replayEnd = try XCTUnwrap(resumedStatuses[replayStart...].firstIndex(of: .ready))
        XCTAssertEqual(Array(resumedStatuses[..<replayStart]), [.connecting, .ready])
        XCTAssertEqual(Array(resumedStatuses[(replayEnd + 1)...]), normalCycleStatuses)
        XCTAssertEqual(resumedCalls, ["connect", "push"] + normalCycleCalls)
    }

    func testRebuildBackoffStoresExactRequestJSON() async throws {
        let rebuildRequestBody = OSAllocatedUnfairLock<String?>(initialState: nil)
        let connectBody = try syncEngineJSONData(connectJSON)
        let temporaryUnavailableBody = try syncEngineJSONData(retryableTemporaryUnavailableError())
        let unexpectedBody = try syncEngineJSONData(["error": "unexpected"])

        MockURLProtocol.requestHandler = { request in
            let path = request.url!.path
            if path.hasSuffix("/sync/connect") {
                return syncEngineResponse(request, body: connectBody)
            } else if path.hasSuffix("/sync/rebuild") {
                rebuildRequestBody.withLock { $0 = String(data: request.bodyData()!, encoding: .utf8) }
                return syncEngineResponse(
                    request,
                    statusCode: 503,
                    body: temporaryUnavailableBody,
                    headerFields: ["Retry-After": "60"]
                )
            }
            return syncEngineResponse(request, statusCode: 500, body: unexpectedBody)
        }

        let (engine, db) = try makeIntegrationEnv(maxRetryAttempts: 0)
        addTeardownBlock { await engine.stop() }
        try await engine.start()

        let backoff = try db.readTransaction { db in
            try SynchroMeta.getBackoffRecord(db)
        }
        XCTAssertEqual(backoff?.resumeState, .rebuilding)
        XCTAssertEqual(backoff?.workIdentity, rebuildRequestBody.withLock { $0 })
        XCTAssertEqual(backoff?.retryClassification, .http503)
    }

    func testDurableSchedulerWakesForSyncNowBackoffBeforeRegularInterval() async throws {
        let pushRequestBodies = OSAllocatedUnfairLock(initialState: [Data]())
        let retryStartedAtMS = OSAllocatedUnfairLock(initialState: Int64?.none)
        let resumed = expectation(description: "durable push retry resumed")
        let pushSchema = ordersLocalSchemaTable(includeNotes: false)
        let connectBody = try syncEngineJSONData(connectJSON)
        let rebuildBody = try syncEngineJSONData(rebuildJSON(finalCursor: "scope_cursor_1"))
        let pullBody = try syncEngineJSONData(scopePullJSON(cursor: "scope_cursor_2"))
        let temporaryUnavailableBody = try syncEngineJSONData(retryableTemporaryUnavailableError())
        let unexpectedBody = try syncEngineJSONData(["error": "unexpected"])

        MockURLProtocol.requestHandler = { request in
            let path = request.url!.path
            if path.hasSuffix("/sync/connect") {
                return syncEngineResponse(request, body: connectBody)
            } else if path.hasSuffix("/sync/rebuild") {
                return syncEngineResponse(request, body: rebuildBody)
            } else if path.hasSuffix("/sync/push") {
                let requestBody = try XCTUnwrap(request.bodyData())
                let pushCallCount = pushRequestBodies.withLock { requestBodies in
                    requestBodies.append(requestBody)
                    return requestBodies.count
                }
                if pushCallCount == 1 {
                    return syncEngineResponse(
                        request,
                        statusCode: 503,
                        body: temporaryUnavailableBody,
                        headerFields: ["Retry-After": "1"]
                    )
                } else {
                    retryStartedAtMS.withLock {
                        $0 = Int64((Date().timeIntervalSince1970 * 1_000).rounded(.down))
                    }
                    resumed.fulfill()
                    let body = try JSONSerialization.jsonObject(with: requestBody) as! [String: Any]
                    let mutations = body["mutations"] as! [[String: Any]]
                    let accepted: [[String: Any]] = try mutations.map {
                        try syncEngineAcceptedPushOutcome(
                            mutation: $0,
                            schema: pushSchema,
                            updatedAt: "2026-01-01T14:00:00.000000Z",
                            serverVersion: "2026-01-01T14:00:00.000000Z"
                        )
                    }
                    let json: [String: Any] = [
                        "batch_id": body["batch_id"]!,
                        "server_time": "2026-01-01T14:00:00.000Z",
                        "accepted": accepted,
                        "rejected": [] as [Any],
                    ]
                    return try syncEngineResponse(request, body: syncEngineJSONData(json))
                }
            } else if path.hasSuffix("/sync/pull") {
                return syncEngineResponse(request, body: pullBody)
            }
            return syncEngineResponse(request, statusCode: 500, body: unexpectedBody)
        }

        let (engine, db) = try makeIntegrationEnv(syncInterval: 3_600)
        addTeardownBlock { await engine.stop() }

        try await engine.start()
        try await Task.sleep(nanoseconds: 100_000_000)

        _ = try db.execute(
            "INSERT INTO orders (id, ship_address, user_id, updated_at) VALUES (?, ?, ?, ?)",
            params: ["w1", "123 Main St", "u1", "2026-01-01T10:00:00.000Z"]
        )

        do {
            try await engine.syncNow()
            XCTFail("Expected the durable scheduler to own the retry")
        } catch is RetryableError {
        }
        let persistedBackoff = try XCTUnwrap(try db.readTransaction { db in
            try SynchroMeta.getBackoffRecord(db)
        })
        await fulfillment(of: [resumed], timeout: 4.0)
        try await waitForBackoffClear(in: db)

        let retryTime = try XCTUnwrap(retryStartedAtMS.withLock { $0 })
        XCTAssertGreaterThanOrEqual(retryTime, persistedBackoff.nextRetryAtMS)
        XCTAssertLessThan(retryTime - persistedBackoff.nextRetryAtMS, 2_500)
        let requestBodies = pushRequestBodies.withLock { $0 }
        XCTAssertEqual(requestBodies.count, 2)
        XCTAssertEqual(requestBodies[1], requestBodies[0])
        let tracker = ChangeTracker(database: db)
        XCTAssertFalse(try tracker.hasPendingChanges())
        XCTAssertNil(try db.readTransaction { db in
            try SynchroMeta.getBackoffRecord(db)
        })
    }

    func testStopCancelsWokenSyncNowRetryAndRetainsDurableBackoff() async throws {
        let pushCallCount = OSAllocatedUnfairLock(initialState: 0)
        let connectBody = try syncEngineJSONData(connectJSON)
        let rebuildBody = try syncEngineJSONData(rebuildJSON(finalCursor: "scope_cursor_1"))
        let pullBody = try syncEngineJSONData(scopePullJSON(cursor: "scope_cursor_2"))
        let temporaryUnavailableBody = try syncEngineJSONData(retryableTemporaryUnavailableError())
        let unexpectedBody = try syncEngineJSONData(["error": "unexpected"])

        MockURLProtocol.requestHandler = { request in
            let path = request.url!.path
            if path.hasSuffix("/sync/connect") {
                return syncEngineResponse(request, body: connectBody)
            } else if path.hasSuffix("/sync/rebuild") {
                return syncEngineResponse(request, body: rebuildBody)
            } else if path.hasSuffix("/sync/push") {
                pushCallCount.withLock { $0 += 1 }
                return syncEngineResponse(
                    request,
                    statusCode: 503,
                    body: temporaryUnavailableBody,
                    headerFields: ["Retry-After": "1"]
                )
            } else if path.hasSuffix("/sync/pull") {
                return syncEngineResponse(request, body: pullBody)
            }
            return syncEngineResponse(request, statusCode: 500, body: unexpectedBody)
        }

        let (engine, db) = try makeIntegrationEnv(syncInterval: 3_600)
        try await engine.start()
        try await Task.sleep(nanoseconds: 100_000_000)
        _ = try db.execute(
            "INSERT INTO orders (id, ship_address, user_id, updated_at) VALUES (?, ?, ?, ?)",
            params: ["w1", "123 Main St", "u1", "2026-01-01T10:00:00.000Z"]
        )

        do {
            try await engine.syncNow()
            XCTFail("Expected the durable scheduler to own the retry")
        } catch is RetryableError {
        }
        let beforeStop = try XCTUnwrap(try db.readTransaction { db in
            try SynchroMeta.getBackoffRecord(db)
        })

        await engine.stop()

        XCTAssertEqual(pushCallCount.withLock { $0 }, 1)
        XCTAssertEqual(
            try db.readTransaction { db in try SynchroMeta.getBackoffRecord(db) },
            beforeStop
        )
    }

    func testPeriodicRetryExhaustionResumesDurableWorkWithoutIllegalTransition() async throws {
        let pullCount = OSAllocatedUnfairLock(initialState: 0)
        let resumed = expectation(description: "durable periodic retry resumed")
        let connectBody = try syncEngineJSONData(connectJSON)
        let rebuildBody = try syncEngineJSONData(rebuildJSON(finalCursor: "scope_cursor_1"))
        let temporaryUnavailableBody = try syncEngineJSONData(retryableTemporaryUnavailableError())
        let unexpectedBody = try syncEngineJSONData(["error": "unexpected"])
        let scopeID = scopeID

        MockURLProtocol.requestHandler = { request in
            let path = request.url!.path
            if path.hasSuffix("/sync/connect") {
                return syncEngineResponse(request, body: connectBody)
            } else if path.hasSuffix("/sync/rebuild") {
                return syncEngineResponse(request, body: rebuildBody)
            } else if path.hasSuffix("/sync/pull") {
                let count = pullCount.withLock { value -> Int in
                    value += 1
                    return value
                }
                if count == 2 {
                    return syncEngineResponse(
                        request,
                        statusCode: 503,
                        body: temporaryUnavailableBody,
                        headerFields: ["Retry-After": "0"]
                    )
                }
                if count == 3 {
                    resumed.fulfill()
                }
                return try syncEngineResponse(
                    request,
                    body: syncEnginePullData(scopeID: scopeID, cursor: "scope_cursor_\(count + 1)")
                )
            }
            return syncEngineResponse(request, statusCode: 500, body: unexpectedBody)
        }

        let (engine, database) = try makeIntegrationEnv(
            maxRetryAttempts: 0,
            syncInterval: 0.02
        )
        addTeardownBlock { await engine.stop() }

        try await engine.start()
        await fulfillment(of: [resumed], timeout: 4.0)
        try await waitForBackoffClear(in: database)

        XCTAssertGreaterThanOrEqual(pullCount.withLock { $0 }, 3)
        XCTAssertNil(try engine.getBlockingFailure())
    }

    func testExplicitRetryAfterAuthenticationFailureReplaysSealedPushAndReplacesLiveStream() async throws {
        defer { MockURLProtocol.requestHandler = nil }
        let firstStream = expectation(description: "live authentication started")
        let cancelled = expectation(description: "blocking error cancelled live authentication")
        let replacement = expectation(description: "retry installed a new live stream")
        let token = OSAllocatedUnfairLock(initialState: "expired")
        let nextAuthIsLive = OSAllocatedUnfairLock(initialState: false)
        let connects = OSAllocatedUnfairLock(initialState: 0)
        let pushes = OSAllocatedUnfairLock(initialState: [Data]())
        let acceptedIDs = OSAllocatedUnfairLock(initialState: [String]())
        let schema = ordersLocalSchemaTable(includeNotes: false)
        let initial = try syncEngineJSONData(connectJSON)
        let resumed = try syncEngineJSONData(connectResumeJSON)
        let rebuild = try syncEngineJSONData(rebuildJSON(finalCursor: "initial"))
        let pull = try syncEnginePullData(scopeID: scopeID, cursor: "next")
        let unauthorized = try syncEngineJSONData([
            "error": ["code": "auth_required", "message": "expired", "retryable": false] as [String: Any],
        ])
        MockURLProtocol.requestHandler = { request in
            switch request.url?.lastPathComponent {
            case "connect":
                let count = connects.withLock { value in
                    value += 1
                    return value
                }
                return syncEngineResponse(request, body: count == 1 ? initial : resumed)
            case "rebuild":
                return syncEngineResponse(request, body: rebuild)
            case "pull":
                // The stream asks for its own token after the startup pull.
                nextAuthIsLive.withLock { $0 = true }
                return syncEngineResponse(request, body: pull)
            case "push":
                let data = try XCTUnwrap(request.bodyData())
                pushes.withLock { $0.append(data) }
                guard request.value(forHTTPHeaderField: "Authorization") == "Bearer refreshed" else {
                    return syncEngineResponse(request, statusCode: 401, body: unauthorized)
                }
                var replay = request
                replay.httpBody = data
                return try syncEngineAcceptingPushResponse(replay, schema: schema, pushedRecordIDs: acceptedIDs)
            default:
                throw URLError(.badURL)
            }
        }
        let (engine, db) = try makeIntegrationEnv(
            pushDebounce: 3_600,
            serverCapabilities: ["live_events_v1"],
            authProvider: {
                let current = token.withLock { $0 }
                let live = nextAuthIsLive.withLock { value in
                    defer { value = false }
                    return value
                }
                if live {
                    if current == "expired" {
                        firstStream.fulfill()
                    } else {
                        replacement.fulfill()
                    }
                    do {
                        try await Task.sleep(nanoseconds: 30_000_000_000)
                    } catch {
                        if current == "expired" { cancelled.fulfill() }
                        throw error
                    }
                }
                return current
            }
        )
        addTeardownBlock {
            await engine.stop()
            try db.close()
        }
        try await engine.start()
        await fulfillment(of: [firstStream], timeout: 5)
        _ = try db.execute(
            "INSERT INTO orders (id, ship_address, user_id, updated_at) VALUES (?, ?, ?, ?)",
            params: ["w1", "queued", "u1", "2026-01-01T10:00:00.000000Z"]
        )
        do {
            try await engine.syncNow()
            XCTFail("Expected authentication failure")
        } catch SynchroError.protocolError(401, .authRequired, _) {}
        await fulfillment(of: [cancelled], timeout: 5)
        let failure = try XCTUnwrap(engine.getBlockingFailure())
        XCTAssertEqual(failure.code, .authenticationRequired)
        XCTAssertFalse(failure.retryable)
        XCTAssertEqual(failure.recoveryAction, .none)
        do {
            try await engine.start()
            XCTFail("Ordinary start must respect the durable failure")
        } catch let SynchroError.blocked(blocked) {
            XCTAssertEqual(blocked.code, .authenticationRequired)
        }
        XCTAssertEqual(connects.withLock { $0 }, 1)
        let tracker = ChangeTracker(database: db)
        XCTAssertTrue(try tracker.hasPendingChanges())
        token.withLock { $0 = "refreshed" }
        try await engine.retryAfterError()
        await fulfillment(of: [replacement], timeout: 5)
        let bodies = pushes.withLock { $0 }
        XCTAssertEqual(bodies.count, 2)
        XCTAssertEqual(bodies.first, bodies.last)
        XCTAssertEqual(acceptedIDs.withLock { $0 }, ["w1"])
        XCTAssertFalse(try tracker.hasPendingChanges())
        XCTAssertNil(try engine.getBlockingFailure())
        XCTAssertEqual(engine.getSyncStatus(), .ready)
    }

    func testRetryablePushFailurePreservesQueueAcrossRestart() async throws {
        let dbPath = tempDBPath()
        let clientID = "retryable-push-restart-device"
        var initialConnect = connectJSON
        initialConnect["schema"] = [
            "version": 1,
            "hash": protocolTestSchemaHash,
            "action": "none",
        ] as [String: Any]
        initialConnect.removeValue(forKey: "schema_definition")
        let handlerState = OSAllocatedUnfairLock(initialState: (
            pushCallCount: 0,
            connectCallCount: 0,
            shouldFailNextPush: false
        ))
        let pushSchema = ordersLocalSchemaTable(includeNotes: false)
        let initialConnectBody = try syncEngineJSONData(initialConnect)
        let resumeConnectBody = try syncEngineJSONData(connectResumeJSON)
        let rebuildBody = try syncEngineJSONData(rebuildJSON(finalCursor: "scope_cursor_1"))
        let pullBody = try syncEngineJSONData(scopePullJSON(cursor: "scope_cursor_2"))
        let temporaryUnavailableBody = try syncEngineJSONData(retryableTemporaryUnavailableError())
        let unexpectedBody = try syncEngineJSONData(["error": "unexpected"])

        MockURLProtocol.requestHandler = { request in
            let path = request.url!.path
            if path.hasSuffix("/sync/connect") {
                let connectCallCount = handlerState.withLock { state in
                    state.connectCallCount += 1
                    return state.connectCallCount
                }
                return syncEngineResponse(
                    request,
                    body: connectCallCount == 1 ? initialConnectBody : resumeConnectBody
                )
            } else if path.hasSuffix("/sync/rebuild") {
                return syncEngineResponse(request, body: rebuildBody)
            } else if path.hasSuffix("/sync/push") {
                let shouldFail = handlerState.withLock { state in
                    state.pushCallCount += 1
                    defer { state.shouldFailNextPush = false }
                    return state.shouldFailNextPush
                }
                if shouldFail {
                    return syncEngineResponse(
                        request,
                        statusCode: 503,
                        body: temporaryUnavailableBody,
                        headerFields: ["Retry-After": "0.01"]
                    )
                }

                let body = try JSONSerialization.jsonObject(with: request.bodyData()!) as! [String: Any]
                let mutations = body["mutations"] as! [[String: Any]]
                let accepted: [[String: Any]] = try mutations.map {
                    try syncEngineAcceptedPushOutcome(
                        mutation: $0,
                        schema: pushSchema,
                        updatedAt: "2026-01-01T14:00:00.000000Z",
                        serverVersion: "2026-01-01T14:00:00.000000Z"
                    )
                }
                let json: [String: Any] = [
                    "batch_id": body["batch_id"]!,
                    "server_time": "2026-01-01T14:00:00.000Z",
                    "accepted": accepted,
                    "rejected": [] as [Any],
                ]
                return try syncEngineResponse(request, body: syncEngineJSONData(json))
            } else if path.hasSuffix("/sync/pull") {
                return syncEngineResponse(request, body: pullBody)
            }
            return syncEngineResponse(request, statusCode: 500, body: unexpectedBody)
        }

        let (engine1, db1) = try makeIntegrationEnv(dbPath: dbPath, clientID: clientID, maxRetryAttempts: 0)
        let schemaManager1 = SchemaManager(database: db1)
        try schemaManager1.reconcileLocalSchema(
            schemaVersion: 1,
            schemaHash: protocolTestSchemaHash,
            tables: [ordersLocalSchemaTable(includeNotes: false)]
        )
        do {
            try await engine1.start()
            _ = try db1.execute(
                "INSERT INTO orders (id, ship_address, user_id, updated_at) VALUES (?, ?, ?, ?)",
                params: ["w1", "123 Main St", "u1", "2026-01-01T10:00:00.000Z"]
            )
            handlerState.withLock { $0.shouldFailNextPush = true }
            try await engine1.syncNow()
            XCTFail("expected retryable push failure to abort the first sync")
        } catch {
            XCTAssertTrue(error is RetryableError)
        }

        let tracker1 = ChangeTracker(database: db1)
        XCTAssertTrue(try tracker1.hasPendingChanges())
        let rejectedBeforeRestart = try db1.readTransaction { db in
            try SynchroMeta.listRejectedMutations(db)
        }
        XCTAssertTrue(rejectedBeforeRestart.isEmpty)
        await engine1.stop()
        try db1.close()

        let (engine2, db2) = try makeIntegrationEnv(dbPath: dbPath, clientID: clientID, maxRetryAttempts: 0)
        addTeardownBlock {
            await engine2.stop()
            try? db2.close()
        }
        let schemaManager2 = SchemaManager(database: db2)
        try schemaManager2.reconcileLocalSchema(
            schemaVersion: 1,
            schemaHash: protocolTestSchemaHash,
            tables: [ordersLocalSchemaTable(includeNotes: false)]
        )

        try await engine2.start()
        try await waitForBackoffClear(in: db2)

        let tracker2 = ChangeTracker(database: db2)
        XCTAssertFalse(try tracker2.hasPendingChanges())
        XCTAssertEqual(handlerState.withLock { $0.pushCallCount }, 2)

        let localRow = try db2.queryOne(
            "SELECT ship_address, updated_at FROM orders WHERE id = ?",
            params: ["w1"]
        )
        XCTAssertEqual(localRow?["ship_address"] as? String, "123 Main St")
        XCTAssertEqual(localRow?["updated_at"] as? String, "2026-01-01T14:00:00.000000Z")

        let rejectedAfterRestart = try db2.readTransaction { db in
            try SynchroMeta.listRejectedMutations(db)
        }
        XCTAssertTrue(rejectedAfterRestart.isEmpty)
    }

    func testRenewalRequiredBatchSurvivesRetryableReconnectFailure() async throws {
        let callCounts = OSAllocatedUnfairLock(initialState: (connect: 0, push: 0))
        let resumed = expectation(description: "renewal retry resumed")
        let pushSchema = ordersLocalSchemaTable(includeNotes: false)
        let connectBody = try syncEngineJSONData(connectJSON)
        let renewedConnectBody = try syncEngineJSONData(connectGenerationRenewedJSON)
        let rebuildBody = try syncEngineJSONData(rebuildJSON(finalCursor: "scope_cursor_1"))
        let pullBody = try syncEngineJSONData(scopePullJSON(cursor: "scope_cursor_2"))
        let temporaryUnavailableBody = try syncEngineJSONData(retryableTemporaryUnavailableError())
        let generationExpiredBody = try syncEngineJSONData([
            "error": [
                "code": "client_generation_expired",
                "message": "generation expired",
                "retryable": false,
                "current_client_generation": 2,
            ] as [String: Any],
        ])
        let unexpectedBody = try syncEngineJSONData(["error": "unexpected"])

        MockURLProtocol.requestHandler = { request in
            let path = request.url!.path
            if path.hasSuffix("/sync/connect") {
                let connectCallCount = callCounts.withLock { state in
                    state.connect += 1
                    return state.connect
                }
                if connectCallCount == 1 {
                    return syncEngineResponse(request, body: connectBody)
                }
                if connectCallCount == 2 {
                    return syncEngineResponse(
                        request,
                        statusCode: 503,
                        body: temporaryUnavailableBody,
                        headerFields: ["Retry-After": "0.01"]
                    )
                }
                return syncEngineResponse(request, body: renewedConnectBody)
            } else if path.hasSuffix("/sync/rebuild") {
                return syncEngineResponse(request, body: rebuildBody)
            } else if path.hasSuffix("/sync/push") {
                let pushCallCount = callCounts.withLock { state in
                    state.push += 1
                    return state.push
                }
                let body = try JSONSerialization.jsonObject(with: request.bodyData()!) as! [String: Any]
                if pushCallCount == 1 {
                    return syncEngineResponse(request, statusCode: 409, body: generationExpiredBody)
                }
                resumed.fulfill()
                let mutations = body["mutations"] as! [[String: Any]]
                let accepted = try mutations.map {
                    try syncEngineAcceptedPushOutcome(
                        mutation: $0,
                        schema: pushSchema,
                        updatedAt: "2026-01-01T14:00:00.000000Z",
                        serverVersion: "server-generation-2"
                    )
                }
                return try syncEngineResponse(request, body: syncEngineJSONData([
                    "batch_id": body["batch_id"]!,
                    "server_time": "2026-01-01T14:00:00.000Z",
                    "accepted": accepted,
                    "rejected": [] as [Any],
                ]))
            } else if path.hasSuffix("/sync/pull") {
                return syncEngineResponse(request, body: pullBody)
            }
            return syncEngineResponse(request, statusCode: 500, body: unexpectedBody)
        }

        let (engine, db) = try makeIntegrationEnv(maxRetryAttempts: 1, syncInterval: 0.2)
        addTeardownBlock { await engine.stop() }
        try await engine.start()
        _ = try db.execute(
            "INSERT INTO orders (id, ship_address, user_id, updated_at) VALUES (?, ?, ?, ?)",
            params: ["w1", "generation renewal", "u1", "2026-01-01T10:00:00.000000Z"]
        )

        do {
            try await engine.syncNow()
            XCTFail("Expected the durable scheduler to own the renewal retry")
        } catch is RetryableError {
        }
        await fulfillment(of: [resumed], timeout: 4.0)
        try await waitForBackoffClear(in: db)
        let completionDeadline = Date().addingTimeInterval(3)
        while try ChangeTracker(database: db).hasPendingChanges(), Date() < completionDeadline {
            try await Task.sleep(nanoseconds: 10_000_000)
        }

        XCTAssertEqual(callCounts.withLock { $0.connect }, 3)
        XCTAssertEqual(callCounts.withLock { $0.push }, 2)
        XCTAssertFalse(try ChangeTracker(database: db).hasPendingChanges())
        let states = try db.query("SELECT state FROM _synchro_push_batches ORDER BY created_at, batch_id", params: nil)
            .compactMap { $0["state"] as String? }
        XCTAssertEqual(Set(states), ["completed", "superseded"])
        XCTAssertEqual(try db.readTransaction { try SynchroMeta.getInt64($0, key: .clientGeneration) }, 2)
    }

    func testRetryableStartupFailureDoesNotRequireAppRestart() async throws {
        let pullCallCount = OSAllocatedUnfairLock(initialState: 0)
        let statuses = OSAllocatedUnfairLock(initialState: [String]())
        let connectBody = try syncEngineJSONData(connectJSON)
        let rebuildBody = try syncEngineJSONData(rebuildJSON(finalCursor: "scope_cursor_1"))
        let pullBody = try syncEngineJSONData(scopePullJSON(cursor: "scope_cursor_2"))
        let temporaryUnavailableBody = try syncEngineJSONData(retryableTemporaryUnavailableError())
        let unexpectedBody = try syncEngineJSONData(["error": "unexpected"])

        MockURLProtocol.requestHandler = { request in
            let path = request.url!.path
            if path.hasSuffix("/sync/connect") {
                return syncEngineResponse(request, body: connectBody)
            } else if path.hasSuffix("/sync/rebuild") {
                return syncEngineResponse(request, body: rebuildBody)
            } else if path.hasSuffix("/sync/pull") {
                let pullRequestCount = pullCallCount.withLock { count in
                    count += 1
                    return count
                }
                if pullRequestCount == 1 {
                    return syncEngineResponse(
                        request,
                        statusCode: 503,
                        body: temporaryUnavailableBody,
                        headerFields: ["Retry-After": "0.01"]
                    )
                }
                return syncEngineResponse(request, body: pullBody)
            }
            return syncEngineResponse(request, statusCode: 500, body: unexpectedBody)
        }

        let (engine, db) = try makeIntegrationEnv(maxRetryAttempts: 0)
        addTeardownBlock { await engine.stop() }

        let _ = engine.onStatusChange { status in
            statuses.withLock { $0.append(status.rawValue) }
        }

        let initialSyncCompleted = expectation(description: "initial sync completed after internal retry")
        try await engine.start(options: SyncOptions(initialSyncCompleted: {
            initialSyncCompleted.fulfill()
        }))

        do {
            try await engine.start()
            XCTFail("Expected alreadyStarted while engine owns startup retry")
        } catch SynchroError.alreadyStarted {
        } catch {
            XCTFail("Expected alreadyStarted, got \(error)")
        }

        await fulfillment(of: [initialSyncCompleted], timeout: 3.0)

        XCTAssertEqual(pullCallCount.withLock { $0 }, 2)
        XCTAssertTrue(statuses.withLock { $0.contains("backoff") })
        XCTAssertEqual(statuses.withLock { $0.last }, "ready")

        let scope = try db.readTransaction { db in
            try SynchroMeta.getAllScopes(db).first
        }
        XCTAssertEqual(scope?.cursor, "scope_cursor_2")
    }

    func testNonRetryableStartupFailureStillThrowsAndAllowsRestart() async throws {
        let returnSuccess = OSAllocatedUnfairLock(initialState: false)
        let connectBody = try syncEngineJSONData(connectJSON)
        let fatalBootstrapBody = try syncEngineJSONData(["error": "fatal bootstrap"])
        let rebuildBody = try syncEngineJSONData(rebuildJSON(finalCursor: "scope_cursor_1"))
        let pullBody = try syncEngineJSONData(scopePullJSON(cursor: "scope_cursor_2"))
        let unexpectedBody = try syncEngineJSONData(["error": "unexpected"])

        MockURLProtocol.requestHandler = { request in
            let path = request.url!.path
            if path.hasSuffix("/sync/connect") {
                if returnSuccess.withLock({ $0 }) {
                    return syncEngineResponse(request, body: connectBody)
                }
                return syncEngineResponse(request, statusCode: 500, body: fatalBootstrapBody)
            } else if path.hasSuffix("/sync/rebuild") {
                return syncEngineResponse(request, body: rebuildBody)
            } else if path.hasSuffix("/sync/pull") {
                return syncEngineResponse(request, body: pullBody)
            }
            return syncEngineResponse(request, statusCode: 500, body: unexpectedBody)
        }

        let (engine, _) = try makeIntegrationEnv()
        addTeardownBlock { await engine.stop() }

        do {
            try await engine.start()
            XCTFail("Expected non-retryable startup failure")
        } catch {
            XCTAssertFalse(error is RetryableError)
        }

        returnSuccess.withLock { $0 = true }
        try await engine.retryAfterError()
    }

    func testConnectUnsupportedFailsExplicitly() async throws {
        let unsupportedBody = try syncEngineJSONData([
            "server_time": "2026-01-01T12:00:00.000Z",
            "protocol_version": 3,
            "client_generation": 1,
            "scope_set_version": 1,
            "schema": [
                "version": 2,
                "hash": String(repeating: "f", count: 64),
                "action": "unsupported",
                "reason": "unknown_schema_lineage",
            ],
            "scopes": ["add": [] as [Any], "remove": [] as [Any]],
            "scope_cursor_updates": [:] as [String: Any],
        ])
        let unexpectedBody = try syncEngineJSONData(["error": "unexpected"])
        MockURLProtocol.requestHandler = { request in
            let path = request.url!.path
            if path.hasSuffix("/sync/connect") {
                return syncEngineResponse(request, body: unsupportedBody)
            }
            return syncEngineResponse(request, statusCode: 500, body: unexpectedBody)
        }

        let (engine, _) = try makeIntegrationEnv()
        addTeardownBlock { await engine.stop() }

        do {
            try await engine.start()
            XCTFail("Expected unsupported connect schema action failure")
        } catch SynchroError.unsupportedSchema(let reason) {
            XCTAssertEqual(reason, .unknownSchemaLineage)
        } catch {
            XCTFail("Expected unsupportedSchema, got \(error)")
        }
    }

    func testConnectSchemaAndBindingInstallationRollsBackTogether() async throws {
        let (engine, db) = try makeIntegrationEnv()
        let schemaManager = SchemaManager(database: db)
        try schemaManager.reconcileLocalSchema(
            schemaVersion: 1,
            schemaHash: protocolTestSchemaHash,
            tables: [ordersLocalSchemaTable(includeNotes: false)]
        )
        try db.writeTransaction { conn in
            try SynchroMeta.upsertScope(
                conn,
                scopeID: scopeID,
                cursor: "scope_cursor_old",
                checksum: nil
            )
            try SynchroMeta.setInt64(conn, key: .scopeSetVersion, value: 1)
            try SynchroMeta.setInt64(conn, key: .clientGeneration, value: 1)
            try conn.execute(sql: """
                CREATE TRIGGER fail_connect_binding_install
                BEFORE INSERT ON _synchro_scopes
                WHEN NEW.scope_id = 'orders:added'
                BEGIN
                    SELECT RAISE(ABORT, 'forced connect binding failure');
                END
                """)
        }

        let responseData = try JSONSerialization.data(withJSONObject: connectRebuildLocalJSON)
        var response = try JSONDecoder.synchroDecoder().decode(ConnectResponse.self, from: responseData)
        response.scopes.add = [ScopeAssignment(id: "orders:added", cursor: nil)]

        do {
            try await engine.installConnectedState(response)
            XCTFail("expected connect installation to fail")
        } catch {
        }

        let columnNames = try db.query("PRAGMA table_info(orders)", params: nil).compactMap { row in
            row["name"] as String?
        }
        XCTAssertFalse(columnNames.contains("notes"))
        try db.readTransaction { conn in
            XCTAssertEqual(try SynchroMeta.getInt64(conn, key: .schemaVersion), 1)
            XCTAssertEqual(try SynchroMeta.get(conn, key: .schemaHash), protocolTestSchemaHash)
            XCTAssertEqual(try SynchroMeta.getInt64(conn, key: .scopeSetVersion), 1)
            XCTAssertEqual(try SynchroMeta.getInt64(conn, key: .clientGeneration), 1)
            XCTAssertEqual(try SynchroMeta.getScope(conn, scopeID: scopeID)?.cursor, "scope_cursor_old")
            XCTAssertNil(try SynchroMeta.getScope(conn, scopeID: "orders:added"))
        }
    }

    func testStatusTransitionsDuringSyncCycle() async throws {
        let connectBody = try syncEngineJSONData(connectJSON)
        let rebuildBody = try syncEngineJSONData(rebuildJSON(finalCursor: "scope_cursor_1"))
        let pullBody = try syncEngineJSONData(scopePullJSON(cursor: "scope_cursor_2"))
        let unexpectedBody = try syncEngineJSONData(["error": "unexpected"])
        MockURLProtocol.requestHandler = { request in
            let path = request.url!.path
            if path.hasSuffix("/sync/connect") {
                return syncEngineResponse(request, body: connectBody)
            } else if path.hasSuffix("/sync/rebuild") {
                return syncEngineResponse(request, body: rebuildBody)
            } else if path.hasSuffix("/sync/pull") {
                return syncEngineResponse(request, body: pullBody)
            }
            return syncEngineResponse(request, statusCode: 500, body: unexpectedBody)
        }

        let (engine, _) = try makeIntegrationEnv()
        addTeardownBlock { await engine.stop() }

        let statuses = OSAllocatedUnfairLock(initialState: [String]())
        let _ = engine.onStatusChange { status in
            statuses.withLock { $0.append(status.rawValue) }
        }

        try await engine.start()

        XCTAssertEqual(statuses.withLock { $0.last }, "ready")
        XCTAssertTrue(statuses.withLock { $0.contains("connecting") })
        XCTAssertTrue(statuses.withLock { $0.contains("rebuilding") })
        XCTAssertTrue(statuses.withLock { $0.contains("pulling") })

        statuses.withLock { $0.removeAll() }
        try await engine.syncNow()
        XCTAssertEqual(statuses.withLock { $0 }, ["pulling", "ready"])

        statuses.withLock { $0.removeAll() }
        await engine.stop()
        XCTAssertEqual(statuses.withLock { $0 }, ["stopped"])
    }

    func testConflictCallbackFiresDuringSyncCycle() async throws {
        let receivedConflicts = OSAllocatedUnfairLock(initialState: [ConflictEvent]())
        let conflictRecord = try authoritativeRecord(
            id: "w1",
            shipAddress: "Server Wins",
            updatedAt: "2026-01-01T15:00:00.000000Z",
            serverVersion: "2026-01-01T15:00:00.000000Z"
        )
        let conflictRowData = try JSONSerialization.data(withJSONObject: conflictRecord.json["row"]!)
        let conflictChecksumData = try JSONSerialization.data(withJSONObject: conflictRecord.json["row_checksum"]!)
        let connectBody = try syncEngineJSONData(connectJSON)
        let rebuildBody = try syncEngineJSONData(rebuildJSON(finalCursor: "scope_cursor_1"))
        let pullBody = try syncEngineJSONData(scopePullJSON(cursor: "scope_cursor_2"))
        let unexpectedBody = try syncEngineJSONData(["error": "unexpected"])

        MockURLProtocol.requestHandler = { request in
            let path = request.url!.path
            if path.hasSuffix("/sync/connect") {
                return syncEngineResponse(request, body: connectBody)
            } else if path.hasSuffix("/sync/rebuild") {
                return syncEngineResponse(request, body: rebuildBody)
            } else if path.hasSuffix("/sync/push") {
                let body = try JSONSerialization.jsonObject(with: request.bodyData()!) as! [String: Any]
                let mutations = body["mutations"] as! [[String: Any]]
                let rejected: [[String: Any]] = try mutations.map { mutation in
                    let pk = mutation["pk"] as! [String: Any]
                    return [
                        "mutation_id": mutation["mutation_id"]!,
                        "table": mutation["table"]!,
                        "pk": pk,
                        "outcome_schema": ["version": 1, "hash": protocolTestSchemaHash],
                        "status": "conflict",
                        "code": "version_conflict",
                        "message": "server version is newer",
                        "server_row": try JSONSerialization.jsonObject(with: conflictRowData),
                        "row_checksum": try JSONSerialization.jsonObject(with: conflictChecksumData),
                        "server_version": "2026-01-01T15:00:00.000000Z",
                    ] as [String: Any]
                }
                let json: [String: Any] = [
                    "batch_id": body["batch_id"]!,
                    "server_time": "2026-01-01T15:00:00.000Z",
                    "accepted": [] as [Any],
                    "rejected": rejected,
                ]
                return try syncEngineResponse(request, body: syncEngineJSONData(json))
            } else if path.hasSuffix("/sync/pull") {
                return syncEngineResponse(request, body: pullBody)
            }
            return syncEngineResponse(request, statusCode: 500, body: unexpectedBody)
        }

        let (engine, db) = try makeIntegrationEnv()
        addTeardownBlock { await engine.stop() }

        let _ = engine.onConflict { event in
            receivedConflicts.withLock { $0.append(event) }
        }

        try await engine.start()

        _ = try db.execute(
            "INSERT INTO orders (id, ship_address, user_id, updated_at) VALUES (?, ?, ?, ?)",
            params: ["w1", "Client Address", "u1", "2026-01-01T10:00:00.000Z"]
        )

        try await engine.syncNow()

        let conflicts = receivedConflicts.withLock { $0 }
        XCTAssertEqual(conflicts.count, 1)
        XCTAssertEqual(conflicts[0].table, "orders")
        XCTAssertEqual(conflicts[0].recordID, "w1")
        XCTAssertEqual(conflicts[0].serverData?["ship_address"], AnyCodable("Server Wins"))

        let row = try db.queryOne("SELECT ship_address FROM orders WHERE id = ?", params: ["w1"])
        XCTAssertEqual(row?["ship_address"] as String?, "Server Wins")

        let tracker = ChangeTracker(database: db)
        XCTAssertFalse(try tracker.hasPendingChanges())
    }

    func testRejectedMutationsRemainInspectableAcrossRestart() async throws {
        let dbPath = tempDBPath()
        let clientID = "rejection-persistence-device"
        let connectCallCount = OSAllocatedUnfairLock(initialState: 0)
        let connectBody = try syncEngineJSONData(connectJSON)
        let resumeConnectBody = try syncEngineJSONData(connectResumeJSON)
        let rebuildBody = try syncEngineJSONData(rebuildJSON(finalCursor: "scope_cursor_1"))
        let pullBody = try syncEngineJSONData(scopePullJSON(cursor: "scope_cursor_2"))
        let unexpectedBody = try syncEngineJSONData(["error": "unexpected"])

        MockURLProtocol.requestHandler = { request in
            let path = request.url!.path
            switch path {
            case _ where path.hasSuffix("/sync/connect"):
                let connectCount = connectCallCount.withLock { count in
                    count += 1
                    return count
                }
                return syncEngineResponse(request, body: connectCount == 1 ? connectBody : resumeConnectBody)
            case _ where path.hasSuffix("/sync/rebuild"):
                return syncEngineResponse(request, body: rebuildBody)
            case _ where path.hasSuffix("/sync/push"):
                let body = try JSONSerialization.jsonObject(with: request.bodyData()!) as! [String: Any]
                let mutations = body["mutations"] as! [[String: Any]]
                let rejected: [[String: Any]] = mutations.map { mutation in
                    let pk = mutation["pk"] as! [String: Any]
                    return [
                        "mutation_id": mutation["mutation_id"]!,
                        "table": mutation["table"]!,
                        "pk": pk,
                        "outcome_schema": ["version": 1, "hash": protocolTestSchemaHash],
                        "status": "rejected_terminal",
                        "code": "policy_rejected",
                        "message": "explicit rejection for inspection",
                    ] as [String: Any]
                }
                return try syncEngineResponse(request, body: syncEngineJSONData([
                    "batch_id": body["batch_id"]!,
                    "server_time": "2026-01-01T15:00:00.000Z",
                    "accepted": [] as [Any],
                    "rejected": rejected,
                ]))
            case _ where path.hasSuffix("/sync/pull"):
                return syncEngineResponse(request, body: pullBody)
            default:
                return syncEngineResponse(request, statusCode: 500, body: unexpectedBody)
            }
        }

        let (engine1, db1) = try makeIntegrationEnv(dbPath: dbPath, clientID: clientID)
        try await engine1.start()
        _ = try db1.execute(
            "INSERT INTO orders (id, ship_address, user_id, updated_at) VALUES (?, ?, ?, ?)",
            params: ["w1", "Client Address", "u1", "2026-01-01T10:00:00.000Z"]
        )
        try await engine1.syncNow()

        let rejectedBeforeRestart = try db1.readTransaction { db in
            try SynchroMeta.listRejectedMutations(db)
        }
        XCTAssertEqual(rejectedBeforeRestart.count, 1)
        XCTAssertNotNil(UUID(uuidString: rejectedBeforeRestart[0].mutationID))
        XCTAssertEqual(rejectedBeforeRestart[0].code, "policy_rejected")
        let rejectedMutationID = rejectedBeforeRestart[0].mutationID

        await engine1.stop()
        try db1.close()

        let (engine2, db2) = try makeIntegrationEnv(dbPath: dbPath, clientID: clientID)
        addTeardownBlock {
            await engine2.stop()
            try? db2.close()
        }
        try await engine2.start()

        let rejectedAfterRestart = try db2.readTransaction { db in
            try SynchroMeta.listRejectedMutations(db)
        }
        XCTAssertEqual(rejectedAfterRestart.count, 1)
        XCTAssertEqual(rejectedAfterRestart[0].mutationID, rejectedMutationID)
        XCTAssertEqual(rejectedAfterRestart[0].message, "explicit rejection for inspection")
        XCTAssertNil(rejectedAfterRestart[0].serverVersion)

        try db2.writeTransaction { connection in
            try SynchroMeta.clearRejectedMutations(connection)
        }
        let cleared = try db2.query("SELECT mutation_id FROM _synchro_rejected_mutations", params: nil)
        XCTAssertTrue(cleared.isEmpty)
    }

    func testSyncNowDuringBackoffRejectsWithoutEnteringError() async throws {
        let pullCount = OSAllocatedUnfairLock(initialState: 0)
        let connectBody = try syncEngineJSONData(connectJSON)
        let rebuildBody = try syncEngineJSONData(rebuildJSON(finalCursor: "scope_cursor_backoff"))
        let temporaryUnavailableBody = try syncEngineJSONData(retryableTemporaryUnavailableError())
        let unexpectedBody = try syncEngineJSONData(["error": "unexpected"])
        MockURLProtocol.requestHandler = { request in
            let path = request.url!.path
            if path.hasSuffix("/sync/connect") {
                return syncEngineResponse(request, body: connectBody)
            }
            if path.hasSuffix("/sync/rebuild") {
                return syncEngineResponse(request, body: rebuildBody)
            }
            if path.hasSuffix("/sync/pull") {
                pullCount.withLock { $0 += 1 }
                return syncEngineResponse(
                    request,
                    statusCode: 503,
                    body: temporaryUnavailableBody,
                    headerFields: ["Retry-After": "60"]
                )
            }
            return syncEngineResponse(request, statusCode: 500, body: unexpectedBody)
        }

        let (engine, database) = try makeIntegrationEnv(maxRetryAttempts: 0)
        addTeardownBlock { await engine.stop() }
        try await engine.start()
        let before = try database.readTransaction { try SynchroMeta.getBackoffRecord($0) }

        do {
            try await engine.syncNow()
            XCTFail("Expected syncNow to reject while backoff owns the retry")
        } catch SynchroError.notStarted {
        } catch {
            XCTFail("Expected notStarted, got \(error)")
        }

        XCTAssertEqual(engine.getSyncStatus(), .backoff)
        XCTAssertEqual(try database.readTransaction { try SynchroMeta.getBackoffRecord($0) }, before)
        XCTAssertNil(try engine.getBlockingFailure())
        XCTAssertEqual(pullCount.withLock { $0 }, 1)
    }

    func testHugeFiniteRetryAfterSaturatesDurableBackoff() async throws {
        let connectBody = try syncEngineJSONData(connectJSON)
        let rebuildBody = try syncEngineJSONData(rebuildJSON(finalCursor: "scope_cursor_huge_backoff"))
        let temporaryUnavailableBody = try syncEngineJSONData(retryableTemporaryUnavailableError())
        let unexpectedBody = try syncEngineJSONData(["error": "unexpected"])
        MockURLProtocol.requestHandler = { request in
            let path = request.url!.path
            if path.hasSuffix("/sync/connect") {
                return syncEngineResponse(request, body: connectBody)
            }
            if path.hasSuffix("/sync/rebuild") {
                return syncEngineResponse(request, body: rebuildBody)
            }
            if path.hasSuffix("/sync/pull") {
                return syncEngineResponse(
                    request,
                    statusCode: 503,
                    body: temporaryUnavailableBody,
                    headerFields: ["Retry-After": "1" + String(repeating: "0", count: 308)]
                )
            }
            return syncEngineResponse(request, statusCode: 500, body: unexpectedBody)
        }

        let (engine, database) = try makeIntegrationEnv(maxRetryAttempts: 0)
        addTeardownBlock { await engine.stop() }
        try await engine.start()

        let backoff = try XCTUnwrap(database.readTransaction {
            try SynchroMeta.getBackoffRecord($0)
        })
        XCTAssertEqual(backoff.nextRetryAtMS, Int64.max)
        XCTAssertEqual(engine.getSyncStatus(), .backoff)
        XCTAssertNil(try engine.getBlockingFailure())
    }

    func testCanonicalProtocolErrorsMapToTypedBlockingFailures() async throws {
        let cases: [(Int, ProtocolErrorCode, SyncFailureCode, SyncRecoveryAction)] = [
            (400, .invalidRequest, .invalidRequest, .retry),
            (400, .invalidSchemaReference, .invalidSchemaReference, .retry),
            (401, .authRequired, .authenticationRequired, .none),
            (409, .idempotencyConflict, .idempotencyConflict, .none),
            (409, .clientRetired, .clientRetired, .none),
            (500, .syncIntegrityFailure, .syncIntegrityFailure, .none),
        ]

        for (status, protocolCode, failureCode, recoveryAction) in cases {
            let errorBody = try syncEngineJSONData([
                "error": [
                    "code": protocolCode.rawValue,
                    "message": "canonical protocol failure",
                    "retryable": false,
                ] as [String: Any],
            ])
            MockURLProtocol.requestHandler = { request in
                syncEngineResponse(request, statusCode: status, body: errorBody)
            }
            let (engine, database) = try makeIntegrationEnv()

            do {
                try await engine.start()
                XCTFail("Expected canonical protocol failure")
            } catch let SynchroError.protocolError(receivedStatus, receivedCode, _) {
                XCTAssertEqual(receivedStatus, status)
                XCTAssertEqual(receivedCode, protocolCode)
            } catch {
                XCTFail("Expected protocolError, got \(error)")
            }

            XCTAssertEqual(engine.getSyncStatus(), .error)
            let failure = try XCTUnwrap(engine.getBlockingFailure())
            XCTAssertEqual(failure.operation, .connecting)
            XCTAssertEqual(failure.code, failureCode)
            XCTAssertEqual(failure.retryable, false)
            XCTAssertEqual(failure.recoveryAction, recoveryAction)
            XCTAssertEqual(failure.metadata["http_status"], String(status))
            await engine.stop()
            try database.close()
        }
    }

    func testOversizedPushEnvelopeRecordsLocalInvalidRequestAndKeepsEveryAction() async throws {
        let pushCount = OSAllocatedUnfairLock(initialState: 0)
        let connectBody = try syncEngineJSONData(connectJSON)
        let rebuildBody = try syncEngineJSONData(rebuildJSON(finalCursor: "scope_cursor_1"))
        let pullBody = try syncEngineJSONData(scopePullJSON(cursor: "scope_cursor_2"))
        let unexpectedPushBody = try syncEngineJSONData(["error": "unexpected push"])
        let unexpectedBody = try syncEngineJSONData(["error": "unexpected"])
        MockURLProtocol.requestHandler = { request in
            let path = request.url!.path
            switch path {
            case _ where path.hasSuffix("/sync/connect"):
                return syncEngineResponse(request, body: connectBody)
            case _ where path.hasSuffix("/sync/rebuild"):
                return syncEngineResponse(request, body: rebuildBody)
            case _ where path.hasSuffix("/sync/pull"):
                return syncEngineResponse(request, body: pullBody)
            case _ where path.hasSuffix("/sync/push"):
                pushCount.withLock { $0 += 1 }
                return syncEngineResponse(request, statusCode: 500, body: unexpectedPushBody)
            default:
                return syncEngineResponse(request, statusCode: 500, body: unexpectedBody)
            }
        }
        // Only the client identity varies. The complete empty reserved envelope is one octet above the limit.
        let emptyEnvelope = try JSONEncoder.synchroEncoder().encode(PushRequest(
            clientID: "",
            clientGeneration: 9_007_199_254_740_991,
            batchID: UUID().uuidString.lowercased(),
            schema: SchemaRef(version: 9_007_199_254_740_991, hash: protocolTestSchemaHash),
            mutations: []
        ))
        let clientID = String(repeating: "c", count: 1_048_577 - emptyEnvelope.count)
        let (engine, db) = try makeIntegrationEnv(clientID: clientID, pushDebounce: 60)
        let databasePath = db.path
        addTeardownBlock {
            await engine.stop()
            try db.close()
            for suffix in ["", "-journal", "-wal", "-shm"] where FileManager.default.fileExists(atPath: databasePath + suffix) {
                try FileManager.default.removeItem(atPath: databasePath + suffix)
            }
        }

        try await engine.start()
        // With no pending mutation, the client sends no push request and records no failure.
        try await engine.syncNow()
        XCTAssertNil(try engine.getBlockingFailure())
        XCTAssertEqual(pushCount.withLock { $0 }, 0)

        // Each cycle normalizes the queue in its own committed step before it seals.
        // Independent inserts keep that step a no-op. PushProcessorTests proves that the
        // failed seal transaction keeps a dependency chain.
        _ = try db.execute(
            "INSERT INTO orders (id, ship_address, user_id, updated_at) VALUES (?, ?, ?, ?)",
            params: ["w1", "first", "u1", "2026-01-01T10:00:00.000Z"]
        )
        _ = try db.execute(
            "INSERT INTO orders (id, ship_address, user_id, updated_at) VALUES (?, ?, ?, ?)",
            params: ["w2", "unrelated", "u1", "2026-01-01T10:00:00.000Z"]
        )
        let actionsBefore = try durableActionRows(db)
        XCTAssertEqual(actionsBefore[0].count, 2)

        do {
            try await engine.syncNow()
            XCTFail("expected the local envelope failure")
        } catch let SynchroError.blocked(failure) {
            XCTAssertEqual(failure.operation, .pushing)
            XCTAssertEqual(failure.code, .invalidRequest)
            XCTAssertFalse(failure.retryable)
            XCTAssertEqual(failure.recoveryAction, .none)
        }

        XCTAssertEqual(engine.getSyncStatus(), .error)
        let persisted = try XCTUnwrap(engine.getBlockingFailure())
        XCTAssertEqual(persisted.operation, .pushing)
        XCTAssertEqual(persisted.code, .invalidRequest)
        XCTAssertFalse(persisted.retryable)
        XCTAssertEqual(persisted.recoveryAction, .none)
        XCTAssertTrue(persisted.metadata.isEmpty)
        XCTAssertEqual(pushCount.withLock { $0 }, 0)
        XCTAssertEqual(try durableActionRows(db), actionsBefore)
    }

    func testMalformedDurableFailureBecomesPublicErrorState() async throws {
        let requestCount = OSAllocatedUnfairLock(initialState: 0)
        let unexpectedBody = try syncEngineJSONData(["error": "unexpected"])
        MockURLProtocol.requestHandler = { request in
            requestCount.withLock { $0 += 1 }
            return syncEngineResponse(request, statusCode: 500, body: unexpectedBody)
        }
        let (engine, database) = try makeIntegrationEnv()
        addTeardownBlock { await engine.stop() }
        try database.writeTransaction { connection in
            try connection.execute(sql: """
                INSERT INTO _synchro_blocking_error
                    (singleton, operation, code, retryable, message, recovery_action, metadata_json, created_at)
                VALUES (1, 'opening', 'invalid_response', 0, 'corrupt', 'retry', '{', '2026-01-01T00:00:00Z')
                """)
        }

        do {
            try await engine.start()
            XCTFail("Expected a typed blocking failure")
        } catch let SynchroError.blocked(failure) {
            XCTAssertEqual(failure.operation, .opening)
            XCTAssertEqual(failure.code, .invalidResponse)
            XCTAssertEqual(failure.recoveryAction, .retry)
        } catch {
            XCTFail("Malformed durable state escaped start: \(error)")
        }

        XCTAssertEqual(engine.getSyncStatus(), .error)
        let persisted = try XCTUnwrap(engine.getBlockingFailure())
        XCTAssertEqual(persisted.operation, .opening)
        XCTAssertEqual(persisted.code, .invalidResponse)
        XCTAssertEqual(persisted.recoveryAction, .retry)
        XCTAssertEqual(requestCount.withLock { $0 }, 0)
    }

    func testStopInvalidatesStartDuringMigrationRecoveryPreflight() async throws {
        let (engine, database) = try makeIntegrationEnv()
        let manager = SchemaManager(database: database)
        var sourceManifest = protocolOrdersSchemaManifest(includeNotes: false)
        sourceManifest.schemaHash = try Integrity.schemaManifestHash(sourceManifest)
        var targetManifest = protocolOrdersSchemaManifest(
            includeNotes: true,
            schemaVersion: 2,
            parentSchema: SchemaRef(version: 1, hash: sourceManifest.schemaHash),
            transitionClass: "class_2",
            compatibilityFloor: 1
        )
        targetManifest.schemaHash = try Integrity.schemaManifestHash(targetManifest)
        try manager.createSyncedTables(schema: SchemaResponse(
            schemaVersion: sourceManifest.schemaVersion,
            schemaHash: sourceManifest.schemaHash,
            serverTime: Date(),
            manifest: sourceManifest
        ))
        _ = try manager.prepareMigration(
            targetManifest: targetManifest,
            action: .replace,
            affectedScopes: [],
            scopeCursorUpdates: [:],
            schemaReset: false
        )
        await engine.stop()

        let requestCount = OSAllocatedUnfairLock(initialState: 0)
        let unexpectedBody = try syncEngineJSONData(["error": "unexpected"])
        MockURLProtocol.requestHandler = { request in
            requestCount.withLock { $0 += 1 }
            return syncEngineResponse(request, statusCode: 500, body: unexpectedBody)
        }
        let writerEntered = expectation(description: "writer blocks migration recovery")
        let writerFinished = expectation(description: "writer releases migration recovery")
        let releaseWriter = DispatchSemaphore(value: 0)
        let writerResult = OSAllocatedUnfairLock(initialState: Optional<Result<Void, Error>>.none)
        DispatchQueue.global().async {
            let result: Result<Void, Error> = Result {
                try database.writeTransaction { _ in
                    writerEntered.fulfill()
                    _ = releaseWriter.wait(timeout: .now() + 2)
                }
            }
            writerResult.withLock { $0 = result }
            writerFinished.fulfill()
        }
        await fulfillment(of: [writerEntered], timeout: 1)

        let localReady = expectation(description: "start reserves its lifecycle before recovery")
        let statuses = OSAllocatedUnfairLock(initialState: [SyncStatus]())
        let statusToken = engine.onStatusChange { status in
            statuses.withLock { $0.append(status) }
            if status == .localReady {
                localReady.fulfill()
            }
        }
        let startTask = Task { try await engine.start() }
        await fulfillment(of: [localReady], timeout: 1)

        DispatchQueue.global().asyncAfter(deadline: .now() + 0.05) {
            releaseWriter.signal()
        }
        await engine.stop()
        await fulfillment(of: [writerFinished], timeout: 1)
        statusToken.cancel()

        switch await startTask.result {
        case .success:
            XCTFail("Stale start completed after stop invalidated its generation")
        case .failure(let error):
            XCTAssertTrue(error is CancellationError)
        }
        try XCTUnwrap(writerResult.withLock { $0 }).get()
        XCTAssertEqual(statuses.withLock { $0 }, [.localReady, .stopped])
        XCTAssertEqual(engine.getSyncStatus(), .stopped)
        XCTAssertEqual(requestCount.withLock { $0 }, 0)
        XCTAssertTrue(try database.query("PRAGMA table_info(orders)", params: nil)
            .contains { ($0["name"] as String?) == "notes" })
        XCTAssertNil(try manager.activeMigration())
    }

    func testPreparedMigrationRecoversBeforeFirstNetworkRequestAfterAbruptReopen() async throws {
        let path = tempDBPath()
        let originalDatabase = try SynchroDatabase(path: path)
        let originalManager = SchemaManager(database: originalDatabase)
        var sourceManifest = protocolOrdersSchemaManifest(includeNotes: false)
        sourceManifest.schemaHash = try Integrity.schemaManifestHash(sourceManifest)
        var targetManifest = protocolOrdersSchemaManifest(
            includeNotes: true,
            schemaVersion: 2,
            parentSchema: SchemaRef(version: 1, hash: sourceManifest.schemaHash),
            transitionClass: "class_2",
            compatibilityFloor: 1
        )
        targetManifest.schemaHash = try Integrity.schemaManifestHash(targetManifest)
        try originalManager.createSyncedTables(schema: SchemaResponse(
            schemaVersion: sourceManifest.schemaVersion,
            schemaHash: sourceManifest.schemaHash,
            serverTime: Date(),
            manifest: sourceManifest
        ))
        _ = try originalManager.prepareMigration(
            targetManifest: targetManifest,
            action: .replace,
            affectedScopes: [],
            scopeCursorUpdates: [:],
            schemaReset: false
        )
        let targetVersion = targetManifest.schemaVersion
        let targetHash = targetManifest.schemaHash

        let (engine, recoveredDatabase) = try makeIntegrationEnv(dbPath: path)
        addTeardownBlock {
            await engine.stop()
            try? recoveredDatabase.close()
            try? originalDatabase.close()
        }
        let connectObservedTarget = OSAllocatedUnfairLock(initialState: false)
        let handlerDatabase = OSAllocatedUnfairLock<SynchroDatabase?>(initialState: recoveredDatabase)
        let pullBody = try syncEngineJSONData([
            "changes": [] as [Any],
            "scope_set_version": 0,
            "scope_cursors": [:] as [String: Any],
            "scope_updates": ["add": [] as [Any], "remove": [] as [Any]],
            "rebuild": [] as [Any],
            "has_more": false,
            "checksums": [:] as [String: Any],
        ])
        let connectBody = try syncEngineJSONData([
            "server_time": "2026-01-01T12:00:00.000Z",
            "protocol_version": 3,
            "client_generation": 1,
            "scope_set_version": 0,
            "schema": [
                "version": targetVersion,
                "hash": targetHash,
                "action": "none",
            ] as [String: Any],
            "scopes": ["add": [] as [Any], "remove": [] as [Any]],
            "scope_cursor_updates": [:] as [String: Any],
        ])
        let unexpectedBody = try syncEngineJSONData(["error": "unexpected"])
        MockURLProtocol.requestHandler = { request in
            if request.url!.path.hasSuffix("/sync/pull") {
                // The connect assigns no scope, and a normal cycle still pulls to reconcile assignment.
                return syncEngineResponse(request, body: pullBody)
            }
            guard request.url!.path.hasSuffix("/sync/connect") else {
                return syncEngineResponse(request, statusCode: 500, body: unexpectedBody)
            }
            let schemaState = try handlerDatabase.withLock { database in
                let database = try XCTUnwrap(database)
                return try database.readTransaction { connection in
                    (
                        try SynchroMeta.getInt64(connection, key: .schemaVersion),
                        try SynchroMeta.get(connection, key: .schemaHash),
                        try SynchroMeta.getSchemaMigrationJournal(connection)
                    )
                }
            }
            let hasTargetColumn = try handlerDatabase.withLock { database in
                try XCTUnwrap(database).query("PRAGMA table_info(orders)", params: nil)
                    .contains { ($0["name"] as String?) == "notes" }
            }
            connectObservedTarget.withLock {
                $0 = schemaState.0 == targetVersion
                    && schemaState.1 == targetHash
                    && schemaState.2 == nil
                    && hasTargetColumn
            }
            return syncEngineResponse(request, body: connectBody)
        }

        try await engine.start()

        XCTAssertTrue(connectObservedTarget.withLock { $0 })
        XCTAssertEqual(engine.getSyncStatus(), .ready)
        XCTAssertNil(try SchemaManager(database: recoveredDatabase).activeMigration())
    }

    func testResetJournalStartupRequiresMatchingFailureAndValidatedAuthorization() async throws {
        for mode in ["prepared", "applied", "no-journal", "ordinary-journal", "other-failure", "corrupt-journal"] {
            let path = tempDBPath()
            let original = try SynchroDatabase(path: path)
            let manager = SchemaManager(database: original)
            var source = protocolOrdersSchemaManifest(includeNotes: false)
            source.schemaHash = try Integrity.schemaManifestHash(source)
            var target = protocolOrdersSchemaManifest(
                includeNotes: true, schemaVersion: 2,
                parentSchema: SchemaRef(version: 1, hash: source.schemaHash),
                transitionClass: "class_2", compatibilityFloor: 1
            )
            target.schemaHash = try Integrity.schemaManifestHash(target)
            try manager.createSyncedTables(schema: SchemaResponse(
                schemaVersion: source.schemaVersion, schemaHash: source.schemaHash,
                serverTime: Date(), manifest: source
            ))
            _ = try original.execute(
                "INSERT INTO orders (id, user_id, updated_at) VALUES ('queued', 'u1', '2026-01-01T00:00:00.000000Z')",
                params: nil
            )
            let pending = try ChangeTracker(database: original).inspectPendingMutations()
            let failure = SyncFailure(
                operation: mode == "other-failure" ? .connecting : .schema,
                code: mode == "other-failure" ? .authenticationRequired : .unsupportedSchema,
                retryable: false, message: "Recovery is required.",
                recoveryAction: mode == "other-failure" ? .none : .schemaReset
            )
            try original.writeTransaction { try SynchroMeta.setBlockingFailure($0, failure: failure) }
            if mode != "no-journal" {
                _ = try manager.prepareMigration(
                    targetManifest: target, action: .replace, affectedScopes: [], scopeCursorUpdates: [:],
                    schemaReset: mode != "ordinary-journal"
                )
                if mode == "applied" {
                    _ = try original.writeSchemaMigrationTransaction { try manager.applyPreparedMigrationInTransaction($0) }
                }
                if mode == "corrupt-journal" {
                    try original.writeTransaction {
                        try $0.execute(sql: "UPDATE _synchro_schema_migration SET action = 'rebuild_local'")
                    }
                }
            }
            try original.close()
            let reopened = try SynchroDatabase(path: path)
            let authAttempts = OSAllocatedUnfairLock(initialState: 0)
            let config = SynchroConfig(
                dbPath: path, serverURL: URL(string: "http://test.invalid")!,
                authProvider: {
                    authAttempts.withLock { $0 += 1 }
                    XCTAssertEqual(try reopened.readTransaction { try SynchroMeta.getInt64($0, key: .schemaVersion) }, 2)
                    XCTAssertNil(try reopened.readTransaction { try SynchroMeta.getBlockingFailure($0) })
                    throw CancellationError()
                },
                clientID: "test-device", appVersion: "1.0.0"
            )
            let tracker = ChangeTracker(database: reopened)
            let engine = SyncEngine(
                config: config, database: reopened, httpClient: HttpClient(config: config),
                schemaManager: SchemaManager(database: reopened), changeTracker: tracker,
                pullProcessor: PullProcessor(database: reopened),
                pushProcessor: PushProcessor(database: reopened, changeTracker: tracker)
            )
            await engine.stop()
            let authorized = mode == "prepared" || mode == "applied"
            do {
                try await engine.start()
                XCTFail("Startup did not reach its control: \(mode)")
            } catch is CancellationError {
                XCTAssertTrue(authorized, mode)
            } catch let SynchroError.blocked(blocked) {
                XCTAssertFalse(authorized, mode)
                if mode == "corrupt-journal" {
                    XCTAssertEqual(blocked.code, .schemaApplicationFailed)
                    XCTAssertFalse(blocked.retryable)
                } else {
                    XCTAssertEqual(blocked, failure)
                }
            }
            XCTAssertEqual(authAttempts.withLock { $0 }, authorized ? 1 : 0, mode)
            XCTAssertEqual(try ChangeTracker(database: reopened).inspectPendingMutations(), pending, mode)
            if !authorized {
                XCTAssertEqual(engine.getSyncStatus(), .error)
                XCTAssertEqual(try reopened.readTransaction { try SynchroMeta.getInt64($0, key: .schemaVersion) }, 1)
            }
            await engine.shutdown()
            try reopened.close()
        }
    }

    func testTypedEventsFollowCommittedSchemaAndRebuildOrder() async throws {
        let connectBody = try syncEngineJSONData(connectJSON)
        let rebuildBody = try syncEngineJSONData(rebuildJSON(finalCursor: "scope_cursor_events"))
        let pullBody = try syncEngineJSONData(scopePullJSON(cursor: "scope_cursor_events_final"))
        let unexpectedBody = try syncEngineJSONData(["error": "unexpected"])
        MockURLProtocol.requestHandler = { request in
            let path = request.url!.path
            if path.hasSuffix("/sync/connect") {
                return syncEngineResponse(request, body: connectBody)
            }
            if path.hasSuffix("/sync/rebuild") {
                return syncEngineResponse(request, body: rebuildBody)
            }
            if path.hasSuffix("/sync/pull") {
                return syncEngineResponse(request, body: pullBody)
            }
            return syncEngineResponse(request, statusCode: 500, body: unexpectedBody)
        }
        let (engine, _) = try makeIntegrationEnv()
        addTeardownBlock { await engine.stop() }
        let events = OSAllocatedUnfairLock(initialState: [String]())
        let eventToken = engine.onEvent { event in
            let name: String
            switch event {
            case .stateChanged(let change):
                name = "state:\(change.from.rawValue)->\(change.to.rawValue)"
            case .schemaApplying(let schema):
                name = "schema_applying:\(schema.action.rawValue)"
            case .schemaApplied(let schema):
                name = "schema_applied:\(schema.action.rawValue)"
            case .rebuildRequested(let rebuild):
                name = "rebuild_requested:\(rebuild.scopeID)"
            case .rebuildCompleted(let rebuild):
                name = "rebuild_completed:\(rebuild.scopeID)"
            case .backoff:
                name = "backoff"
            case .mutationAccepted:
                name = "mutation_accepted"
            case .mutationRejected:
                name = "mutation_rejected"
            case .failure:
                name = "failure"
            }
            events.withLock { $0.append(name) }
        }

        try await engine.start()
        eventToken.cancel()

        XCTAssertEqual(events.withLock { $0 }, [
            "state:local_ready->connecting",
            "state:connecting->schema_applying",
            "schema_applying:replace",
            "schema_applied:replace",
            "state:schema_applying->ready",
            "state:ready->rebuilding",
            "state:rebuilding->rebuilding",
            "rebuild_requested:\(scopeID)",
            "rebuild_completed:\(scopeID)",
            "state:rebuilding->ready",
            "state:ready->pulling",
            "state:pulling->ready",
        ])
    }

    func testSchemaResetPreservesLocalOnlyDataQueueSealedBatchAndRejection() async throws {
        let (engine, database) = try makeIntegrationEnv()
        let manager = SchemaManager(database: database)
        let sourceSchema = SchemaRef(version: 1, hash: protocolTestSchemaHash)
        var targetManifest = protocolOrdersSchemaManifest(
            includeNotes: true,
            schemaVersion: 2,
            parentSchema: sourceSchema,
            transitionClass: "class_4",
            compatibilityFloor: 2
        )
        targetManifest.schemaHash = try Integrity.schemaManifestHash(targetManifest)
        let targetSchema = SchemaRef(version: 2, hash: targetManifest.schemaHash)
        let targetManifestJSON = try JSONSerialization.jsonObject(
            with: JSONEncoder.synchroEncoder().encode(targetManifest)
        ) as! [String: Any]
        let targetRecord = try authoritativeRecord(
            id: "reset-order",
            shipAddress: "offline",
            notes: nil,
            includeNotes: true,
            updatedAt: "2026-01-01T14:00:00.000000Z",
            serverVersion: "reset-server-version",
            schemaHash: targetManifest.schemaHash
        )
        let targetScopeChecksum = try authoritativeScopeChecksum(
            [targetRecord],
            schemaHash: targetManifest.schemaHash
        )
        try manager.reconcileLocalSchema(
            schemaVersion: sourceSchema.version,
            schemaHash: sourceSchema.hash,
            tables: [ordersLocalSchemaTable(includeNotes: false)]
        )
        try database.writeTransaction { connection in
            try SynchroMeta.upsertScope(
                connection,
                scopeID: self.scopeID,
                cursor: "scope_cursor_before_reset",
                checksum: try self.checksumJSONString(self.emptyScopeChecksum)
            )
            try SynchroMeta.setInt64(connection, key: .scopeSetVersion, value: 1)
            try SynchroMeta.setInt64(connection, key: .clientGeneration, value: 1)
        }

        let connectCount = OSAllocatedUnfairLock(initialState: 0)
        let pushCount = OSAllocatedUnfairLock(initialState: 0)
        let pullCount = OSAllocatedUnfairLock(initialState: 0)
        let scopeID = scopeID
        let sourceSchemaVersion = sourceSchema.version
        let sourceSchemaHash = sourceSchema.hash
        let targetSchemaVersion = targetSchema.version
        let targetSchemaHash = targetSchema.hash
        let targetRowData = try JSONSerialization.data(withJSONObject: targetRecord.json["row"]!)
        let targetChecksumData = try JSONSerialization.data(withJSONObject: targetRecord.json["row_checksum"]!)
        let resumeConnectBody = try syncEngineJSONData(connectResumeJSON)
        let unsupportedConnectBody = try syncEngineJSONData([
            "server_time": "2026-01-01T12:00:00.000Z",
            "protocol_version": 3,
            "client_generation": 1,
            "scope_set_version": 1,
            "schema": [
                "version": targetSchemaVersion,
                "hash": targetSchemaHash,
                "action": "unsupported",
                "reason": "unknown_schema_lineage",
            ] as [String: Any],
            "scopes": ["add": [] as [Any], "remove": [] as [Any]],
            "scope_cursor_updates": [:] as [String: Any],
        ])
        let resetConnectBody = try syncEngineJSONData([
            "server_time": "2026-01-01T12:00:00.000Z",
            "protocol_version": 3,
            "client_generation": 1,
            "scope_set_version": 1,
            "schema": [
                "version": targetSchemaVersion,
                "hash": targetSchemaHash,
                "action": "rebuild_local",
            ] as [String: Any],
            "scopes": ["add": [] as [Any], "remove": [] as [Any]],
            "scope_cursor_updates": [scopeID: NSNull()],
            "schema_definition": targetManifestJSON,
            "affected_scopes": [scopeID],
        ])
        let schemaMismatchBody = try syncEngineJSONData([
            "error": [
                "code": "schema_mismatch",
                "message": "schema changed",
                "retryable": false,
                "current_schema": ["version": targetSchemaVersion, "hash": targetSchemaHash],
                "received_schema": ["version": sourceSchemaVersion, "hash": sourceSchemaHash],
            ] as [String: Any],
        ])
        let rebuildBody = try syncEngineJSONData(rebuildJSON(
            records: [targetRecord.json],
            finalCursor: "scope_cursor_after_reset_rebuild",
            checksum: targetScopeChecksum
        ))
        let firstPullBody = try syncEngineJSONData(scopePullJSON(
            cursor: "scope_cursor_reset_pull_1",
            checksum: emptyScopeChecksum
        ))
        let nextPullBody = try syncEngineJSONData(scopePullJSON(
            cursor: "scope_cursor_reset_pull_2",
            checksum: targetScopeChecksum
        ))
        let unexpectedBody = try syncEngineJSONData(["error": "unexpected"])
        MockURLProtocol.requestHandler = { request in
            let path = request.url!.path
            if path.hasSuffix("/sync/connect") {
                let count = connectCount.withLock { count in
                    count += 1
                    return count
                }
                if count == 1 {
                    return syncEngineResponse(request, body: resumeConnectBody)
                }
                if count == 2 {
                    return syncEngineResponse(request, body: unsupportedConnectBody)
                }
                let body = try JSONSerialization.jsonObject(with: request.bodyData()!) as! [String: Any]
                XCTAssertEqual(body["schema_reset"] as? Bool, true)
                let installed = body["schema"] as? [String: Any]
                XCTAssertEqual(installed?["version"] as? Int64, sourceSchemaVersion)
                XCTAssertEqual(installed?["hash"] as? String, sourceSchemaHash)
                return syncEngineResponse(request, body: resetConnectBody)
            }
            if path.hasSuffix("/sync/push") {
                let count = pushCount.withLock { count in
                    count += 1
                    return count
                }
                if count == 1 {
                    return syncEngineResponse(request, statusCode: 422, body: schemaMismatchBody)
                }
                let body = try JSONSerialization.jsonObject(with: request.bodyData()!) as! [String: Any]
                let mutation = try XCTUnwrap((body["mutations"] as? [[String: Any]])?.first)
                return try syncEngineResponse(request, body: syncEngineJSONData([
                    "batch_id": body["batch_id"]!,
                    "server_time": "2026-01-01T14:00:00.000Z",
                    "accepted": [[
                        "mutation_id": mutation["mutation_id"]!,
                        "table": mutation["table"]!,
                        "pk": mutation["pk"]!,
                        "outcome_schema": ["version": targetSchemaVersion, "hash": targetSchemaHash],
                        "status": "applied",
                        "server_row": try JSONSerialization.jsonObject(with: targetRowData),
                        "row_checksum": try JSONSerialization.jsonObject(with: targetChecksumData),
                        "server_version": "reset-server-version",
                    ] as [String: Any]],
                    "rejected": [] as [Any],
                ]))
            }
            if path.hasSuffix("/sync/rebuild") {
                return syncEngineResponse(request, body: rebuildBody)
            }
            if path.hasSuffix("/sync/pull") {
                let count = pullCount.withLock { count in
                    count += 1
                    return count
                }
                return syncEngineResponse(request, body: count == 1 ? firstPullBody : nextPullBody)
            }
            return syncEngineResponse(request, statusCode: 500, body: unexpectedBody)
        }
        addTeardownBlock { await engine.stop() }

        try await engine.start()
        _ = try database.execute(
            "CREATE TABLE local_settings (key TEXT PRIMARY KEY, value TEXT NOT NULL)",
            params: nil
        )
        _ = try database.execute(
            "INSERT INTO local_settings (key, value) VALUES ('theme', 'dark')",
            params: nil
        )
        _ = try database.execute(
            "INSERT INTO orders (id, ship_address, user_id, updated_at) VALUES (?, ?, ?, ?)",
            params: ["rejected-order", "retained", "u1", "2026-01-01T09:00:00.000Z"]
        )
        let rejectionTracker = ChangeTracker(database: database)
        let rejectedPending = try XCTUnwrap(
            try rejectionTracker.pendingChanges().first(where: { $0.recordID == "rejected-order" })
        )
        let rejectionID = rejectedPending.mutationID
        let rejected = try makeRejectedMutation(
            mutationID: rejectionID,
            schema: ordersLocalSchemaTable(includeNotes: false),
            pk: ["field-id": AnyCodable("rejected-order")],
            status: .rejectedTerminal,
            code: .policyRejected,
            message: "retained outcome"
        )
        _ = try PushProcessor(database: database, changeTracker: rejectionTracker).applyRejected(
            rejected: [rejected],
            syncedTables: [ordersLocalSchemaTable(includeNotes: false)],
            sentPending: [rejectionID: rejectedPending]
        )
        _ = try database.execute(
            "INSERT INTO orders (id, ship_address, user_id, updated_at) VALUES (?, ?, ?, ?)",
            params: ["reset-order", "offline", "u1", "2026-01-01T10:00:00.000Z"]
        )

        do {
            try await engine.syncNow()
            XCTFail("Expected unsupported schema before explicit reset")
        } catch SynchroError.unsupportedSchema {
        } catch {
            XCTFail("Expected unsupportedSchema, got \(error)")
        }
        XCTAssertEqual(engine.getSyncStatus(), .error)
        XCTAssertTrue(try ChangeTracker(database: database).hasPendingChanges())
        XCTAssertEqual(
            try database.query("SELECT state FROM _synchro_push_batches", params: nil)
                .compactMap { $0["state"] as String? },
            ["renewal_required"]
        )

        try await engine.resetSchemaAndStart()

        XCTAssertEqual(engine.getSyncStatus(), .ready)
        XCTAssertFalse(try ChangeTracker(database: database).hasPendingChanges())
        XCTAssertNil(try engine.getBlockingFailure())
        XCTAssertEqual(
            try database.queryOne(
                "SELECT value FROM local_settings WHERE key = 'theme'",
                params: nil
            )?["value"] as String?,
            "dark"
        )
        XCTAssertEqual(
            try database.readTransaction { try SynchroMeta.listRejectedMutations($0).map(\.mutationID) },
            [rejectionID]
        )
        XCTAssertEqual(
            Set(try database.query("SELECT state FROM _synchro_push_batches", params: nil)
                .compactMap { $0["state"] as String? }),
            ["superseded", "completed"]
        )
        XCTAssertTrue(try database.query("PRAGMA table_info(orders)", params: nil)
            .contains { ($0["name"] as String?) == "notes" })
        // The retained rejection keeps its row visible across the reset (#267).
        XCTAssertEqual(
            try database.queryOne("SELECT ship_address FROM orders WHERE id = 'rejected-order'", params: nil)?["ship_address"] as String?,
            "retained"
        )
        XCTAssertEqual(connectCount.withLock { $0 }, 3)
        XCTAssertEqual(pushCount.withLock { $0 }, 2)
    }

    // MARK: - Helpers

    private func installPortableSeedBootstrapState(
        in database: SynchroDatabase,
        scopeID: String,
        receipt: String,
        scopeSetVersion: Int64
    ) throws {
        let tables = [ordersLocalSchemaTable(includeNotes: false)]
        let schemaManager = SchemaManager(database: database)
        try schemaManager.reconcileLocalSchema(
            schemaVersion: 1,
            schemaHash: protocolTestSchemaHash,
            tables: tables
        )
        let checksum = protocolEmptyScopeChecksum(scopeID: scopeID)
        let checksumJSON = try checksumJSONString(checksum)
        try database.writeTransaction { db in
            try SynchroMeta.upsertScope(
                db,
                scopeID: scopeID,
                cursor: nil,
                checksum: checksumJSON,
                generation: 0,
                localChecksum: checksumJSON
            )
            try db.execute(
                sql: """
                    INSERT INTO _synchro_seed_receipts
                        (scope_id, receipt, schema_version, schema_hash, cardinality, checksum)
                    VALUES (?, ?, ?, ?, ?, ?)
                    """,
                arguments: [scopeID, receipt, 1, protocolTestSchemaHash, 0, checksumJSON]
            )
            try SynchroMeta.setInt64(db, key: .scopeSetVersion, value: scopeSetVersion)
            try SynchroMeta.setInt64(db, key: .clientGeneration, value: 0)
            try SynchroMeta.set(db, key: .snapshotComplete, value: "1")
        }
    }

    private func waitForBackoffClear(in database: SynchroDatabase) async throws {
        let deadline = Date().addingTimeInterval(3)
        while Date() < deadline {
            if try database.readTransaction({ db in
                try SynchroMeta.getBackoffRecord(db) == nil
            }) {
                return
            }
            try await Task.sleep(nanoseconds: 10_000_000)
        }
        XCTFail("timed out waiting for durable backoff recovery")
    }

    private func makeSyncEngine() throws -> (SyncEngine, SynchroDatabase) {
        let path = tempDBPath()
        let config = SynchroConfig(
            dbPath: path,
            serverURL: URL(string: "http://test.local")!,
            authProvider: { "token" },
            clientID: "test",
            appVersion: "1.0.0",
            maxRetryAttempts: 3
        )
        let db = try SynchroDatabase(path: path)
        let httpClient = HttpClient(config: config)
        let schemaManager = SchemaManager(database: db)
        let changeTracker = ChangeTracker(database: db)
        let pullProcessor = PullProcessor(database: db)
        let pushProcessor = PushProcessor(database: db, changeTracker: changeTracker)

        let engine = SyncEngine(
            config: config,
            database: db,
            httpClient: httpClient,
            schemaManager: schemaManager,
            changeTracker: changeTracker,
            pullProcessor: pullProcessor,
            pushProcessor: pushProcessor
        )
        return (engine, db)
    }

    private func makeIntegrationEnv(
        dbPath: String? = nil,
        clientID: String = "test-device",
        maxRetryAttempts: Int = 3,
        pushDebounce: TimeInterval = 0.5,
        syncInterval: TimeInterval = 999,
        serverCapabilities: Set<String>? = nil,
        authProvider: @escaping @Sendable () async throws -> String = { "token" },
        transportObservationCollector: TransportObservationCollector? = nil
    ) throws -> (SyncEngine, SynchroDatabase) {
        let sessionConfig = URLSessionConfiguration.ephemeral
        sessionConfig.protocolClasses = [MockURLProtocol.self]
        let session = URLSession(configuration: sessionConfig)

        let path = dbPath ?? tempDBPath()
        let config = SynchroConfig(
            dbPath: path,
            serverURL: URL(string: "http://test.local")!,
            authProvider: authProvider,
            clientID: clientID,
            appVersion: "1.0.0",
            syncInterval: syncInterval,
            pushDebounce: pushDebounce,
            maxRetryAttempts: maxRetryAttempts,
            serverCapabilities: serverCapabilities,
            transportObservationCollector: transportObservationCollector
        )
        let db = try SynchroDatabase(path: path)
        let httpClient = HttpClient(config: config, session: session)
        let schemaManager = SchemaManager(database: db)
        let changeTracker = ChangeTracker(database: db)
        let pullProcessor = PullProcessor(database: db)
        let pushProcessor = PushProcessor(database: db, changeTracker: changeTracker)

        let engine = SyncEngine(
            config: config,
            database: db,
            httpClient: httpClient,
            schemaManager: schemaManager,
            changeTracker: changeTracker,
            pullProcessor: pullProcessor,
            pushProcessor: pushProcessor
        )
        return (engine, db)
    }

    // MARK: - Mock JSON Helpers

    private let scopeID = "orders_user:u1"

    private func tempDBPath() -> String {
        let tmpDir = NSTemporaryDirectory()
        return (tmpDir as NSString).appendingPathComponent("synchro_test_\(UUID().uuidString).sqlite")
    }

    private var connectJSON: [String: Any] {
        [
            "server_time": "2026-01-01T12:00:00.000Z",
            "protocol_version": 3,
            "client_generation": 1,
            "scope_set_version": 1,
            "schema": [
                "version": 1,
                "hash": protocolTestSchemaHash,
                "action": "replace"
            ],
            "scopes": [
                "add": [
                    [
                        "id": scopeID,
                        "cursor": NSNull()
                    ] as [String: Any]
                ],
                "remove": [] as [Any]
            ],
            "scope_cursor_updates": [:] as [String: Any],
            "schema_definition": [
                "schema_version": 1,
                "schema_hash": protocolTestSchemaHash,
                "parent_schema": NSNull(),
                "transition_class": "initial",
                "compatibility_floor": 1,
                "tables": [
                    [
                        "table_id": "table-orders",
                        "relation_id": "relation-orders",
                        "name": "orders",
                        "primary_key_field_id": "field-id",
                        "lifecycle": [
                            "created_at_field_id": NSNull(),
                            "updated_at_field_id": "field-updated-at",
                            "deleted_at_field_id": "field-deleted-at",
                        ],
                        "composition": "single_scope",
                        "fields": [
                            ["field_id": "field-id", "name": "id", "type": "string", "nullable": false, "writable": false] as [String: Any],
                            ["field_id": "field-ship-address", "name": "ship_address", "type": "string", "nullable": true, "writable": true] as [String: Any],
                            ["field_id": "field-user-id", "name": "user_id", "type": "string", "nullable": false, "writable": true] as [String: Any],
                            ["field_id": "field-updated-at", "name": "updated_at", "type": "datetime", "nullable": false, "writable": false] as [String: Any],
                            ["field_id": "field-deleted-at", "name": "deleted_at", "type": "datetime", "nullable": true, "writable": false] as [String: Any],
                        ],
                        "indexes": []
                    ] as [String: Any]
                ]
            ] as [String: Any]
        ]
    }

    private var connectRebuildLocalJSON: [String: Any] {
        [
            "server_time": "2026-01-01T12:00:00.000Z",
            "protocol_version": 3,
            "client_generation": 1,
            "scope_set_version": 2,
            "schema": [
                "version": 2,
                "hash": connectRebuildLocalSchemaHash,
                "action": "rebuild_local"
            ],
            "scopes": [
                "add": [] as [Any],
                "remove": [] as [Any]
            ],
            "scope_cursor_updates": [scopeID: NSNull()] as [String: Any],
            "schema_definition": [
                "schema_version": 2,
                "schema_hash": connectRebuildLocalSchemaHash,
                "parent_schema": ["version": 1, "hash": protocolTestSchemaHash],
                "transition_class": "class_3",
                "compatibility_floor": 2,
                "tables": [
                    [
                        "table_id": "table-orders",
                        "relation_id": "relation-orders",
                        "name": "orders",
                        "primary_key_field_id": "field-id",
                        "lifecycle": [
                            "created_at_field_id": NSNull(),
                            "updated_at_field_id": "field-updated-at",
                            "deleted_at_field_id": "field-deleted-at",
                        ],
                        "composition": "single_scope",
                        "fields": [
                            ["field_id": "field-id", "name": "id", "type": "string", "nullable": false, "writable": false] as [String: Any],
                            ["field_id": "field-ship-address", "name": "ship_address", "type": "string", "nullable": true, "writable": true] as [String: Any],
                            ["field_id": "field-user-id", "name": "user_id", "type": "string", "nullable": false, "writable": true] as [String: Any],
                            ["field_id": "field-notes", "name": "notes", "type": "string", "nullable": true, "writable": true] as [String: Any],
                            ["field_id": "field-updated-at", "name": "updated_at", "type": "datetime", "nullable": false, "writable": false] as [String: Any],
                            ["field_id": "field-deleted-at", "name": "deleted_at", "type": "datetime", "nullable": true, "writable": false] as [String: Any],
                        ],
                        "indexes": []
                    ] as [String: Any]
                ]
            ] as [String: Any],
            "affected_scopes": [scopeID],
        ]
    }

    private var connectRebuildLocalSchemaHash: String {
        try! Integrity.schemaManifestHash(protocolOrdersSchemaManifest(
            includeNotes: true,
            schemaVersion: 2,
            parentSchema: SchemaRef(version: 1, hash: protocolTestSchemaHash),
            transitionClass: "class_3",
            compatibilityFloor: 2
        ))
    }

    private var connectResumeJSON: [String: Any] {
        [
            "server_time": "2026-01-01T12:00:00.000Z",
            "protocol_version": 3,
            "client_generation": 1,
            "scope_set_version": 1,
            "schema": [
                "version": 1,
                "hash": protocolTestSchemaHash,
                "action": "none",
            ],
            "scopes": [
                "add": [] as [Any],
                "remove": [] as [Any],
            ] as [String: Any],
            "scope_cursor_updates": [:] as [String: Any],
        ]
    }

    private var connectGenerationRenewedJSON: [String: Any] {
        [
            "server_time": "2026-01-01T12:00:00.000Z",
            "protocol_version": 3,
            "client_generation": 2,
            "scope_set_version": 1,
            "schema": [
                "version": 1,
                "hash": protocolTestSchemaHash,
                "action": "none",
            ],
            "scopes": [
                "add": [] as [Any],
                "remove": [] as [Any],
            ] as [String: Any],
            "scope_cursor_updates": [scopeID: NSNull()] as [String: Any],
        ]
    }

    private func rebuildJSON(
        records: [[String: Any]] = [],
        cursor: String? = nil,
        hasMore: Bool = false,
        finalCursor: String? = nil,
        checksum: ChecksumObject? = nil
    ) throws -> [String: Any] {
        [
            "scope": scopeID,
            "records": records,
            "cursor": cursor ?? NSNull(),
            "has_more": hasMore,
            "final_scope_cursor": finalCursor ?? NSNull(),
            "checksum": hasMore ? NSNull() : try checksumJSONObject(checksum ?? emptyScopeChecksum),
        ]
    }

    private func scopePullJSON(
        cursor: String,
        changes: [[String: Any]] = [],
        hasMore: Bool = false,
        rebuild: [String] = [],
        checksum: ChecksumObject? = nil
    ) throws -> [String: Any] {
        var response: [String: Any] = [
            "changes": changes,
            "scope_set_version": 1,
            "scope_cursors": [scopeID: cursor],
            "scope_updates": [
                "add": [] as [Any],
                "remove": [] as [Any],
            ] as [String: Any],
            "rebuild": rebuild,
            "has_more": hasMore,
        ]
        if !hasMore {
            response["checksums"] = [scopeID: try checksumJSONObject(checksum ?? emptyScopeChecksum)]
        }
        return response
    }

    private struct AuthoritativeRecordFixture {
        let json: [String: Any]
        let identity: Data
        let checksum: ChecksumObject
    }

    private var emptyScopeChecksum: ChecksumObject {
        protocolEmptyScopeChecksum(scopeID: scopeID)
    }

    private func authoritativeRecord(
        id: String,
        shipAddress: String,
        userID: String = "u1",
        notes: String? = nil,
        includeNotes: Bool = false,
        updatedAt: String,
        deletedAt: String? = nil,
        serverVersion: String,
        schemaHash: String = protocolTestSchemaHash
    ) throws -> AuthoritativeRecordFixture {
        let schema = ordersLocalSchemaTable(includeNotes: includeNotes)
        let pk = ["field-id": AnyCodable(id)]
        var row: [String: AnyCodable] = [
            "field-id": AnyCodable(id),
            "field-ship-address": AnyCodable(shipAddress),
            "field-user-id": AnyCodable(userID),
            "field-updated-at": AnyCodable(updatedAt),
            "field-deleted-at": deletedAt.map(AnyCodable.init) ?? AnyCodable(NSNull()),
        ]
        if includeNotes {
            row["field-notes"] = notes.map(AnyCodable.init) ?? AnyCodable(NSNull())
        }
        let digest = try Integrity.rowDigest(
            schemaHash: schemaHash,
            table: schema,
            pk: pk,
            row: row,
            serverVersion: serverVersion
        )
        return AuthoritativeRecordFixture(
            json: [
                "table": schema.tableID,
                "pk": anyMap(pk),
                "row": anyMap(row),
                "row_checksum": try checksumJSONObject(digest.checksum),
                "server_version": serverVersion,
            ],
            identity: digest.identity,
            checksum: digest.checksum
        )
    }

    private func authoritativeScopeChecksum(
        _ records: [AuthoritativeRecordFixture],
        schemaHash: String = protocolTestSchemaHash
    ) throws -> ChecksumObject {
        try Integrity.scopeDigest(
            schemaHash: schemaHash,
            scopeID: scopeID,
            entries: records.map { (identity: $0.identity, digest: $0.checksum) }
        )
    }

    private func checksumJSONObject(_ checksum: ChecksumObject) throws -> [String: Any] {
        let data = try JSONEncoder.synchroEncoder().encode(checksum)
        return try JSONSerialization.jsonObject(with: data) as! [String: Any]
    }

    private func checksumJSONString(_ checksum: ChecksumObject) throws -> String {
        let data = try JSONEncoder.synchroEncoder().encode(checksum)
        return String(data: data, encoding: .utf8)!
    }

    private func rebuildRequestBody(_ request: RebuildRequest) throws -> Data {
        try JSONEncoder.synchroEncoder().encode(request)
    }

    private func rebuildResponseBody(_ response: RebuildResponse) throws -> Data {
        try JSONEncoder.synchroEncoder().encode(response)
    }

    private func decodedChecksum(_ json: String?) throws -> ChecksumObject? {
        guard let json else { return nil }
        return try JSONDecoder.synchroDecoder().decode(ChecksumObject.self, from: Data(json.utf8))
    }

    private func anyMap(_ values: [String: AnyCodable]) -> [String: Any] {
        values.mapValues(\.value)
    }

    private func anyCodableMap(_ values: [String: Any]) -> [String: AnyCodable] {
        values.mapValues(AnyCodable.init)
    }

    private func retryableTemporaryUnavailableError() -> [String: Any] {
        [
            "error": [
                "code": "temporary_unavailable",
                "message": "temporary service outage",
                "retryable": true,
            ] as [String: Any],
        ]
    }

    private func ordersLocalSchemaTable(includeNotes: Bool) -> LocalSchemaTable {
        var columns = [
            LocalSchemaColumn(fieldID: "field-id", name: "id", logicalType: "string", nullable: false, writable: false, precision: nil, scale: nil, sqliteDefaultSQL: nil, isPrimaryKey: true),
            LocalSchemaColumn(fieldID: "field-ship-address", name: "ship_address", logicalType: "string", nullable: true, writable: true, precision: nil, scale: nil, sqliteDefaultSQL: nil, isPrimaryKey: false),
            LocalSchemaColumn(fieldID: "field-user-id", name: "user_id", logicalType: "string", nullable: false, writable: true, precision: nil, scale: nil, sqliteDefaultSQL: nil, isPrimaryKey: false),
            LocalSchemaColumn(fieldID: "field-updated-at", name: "updated_at", logicalType: "datetime", nullable: false, writable: false, precision: nil, scale: nil, sqliteDefaultSQL: nil, isPrimaryKey: false),
            LocalSchemaColumn(fieldID: "field-deleted-at", name: "deleted_at", logicalType: "datetime", nullable: true, writable: false, precision: nil, scale: nil, sqliteDefaultSQL: nil, isPrimaryKey: false),
        ]
        if includeNotes {
            columns.insert(
                LocalSchemaColumn(fieldID: "field-notes", name: "notes", logicalType: "string", nullable: true, writable: true, precision: nil, scale: nil, sqliteDefaultSQL: nil, isPrimaryKey: false),
                at: 3
            )
        }
        return LocalSchemaTable(
            tableID: "table-orders",
            relationID: "relation-orders",
            tableName: "orders",
            primaryKeyFieldID: "field-id",
            createdAtFieldID: nil,
            updatedAtFieldID: "field-updated-at",
            deletedAtFieldID: "field-deleted-at",
            updatedAtColumn: "updated_at",
            deletedAtColumn: "deleted_at",
            composition: .singleScope,
            primaryKey: ["id"],
            columns: columns
        )
    }
}
