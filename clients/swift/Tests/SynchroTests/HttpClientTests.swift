import XCTest
import Foundation
import os
@testable import Synchro

// MARK: - Mock URLProtocol

final class MockURLProtocol: URLProtocol {
    private static let handler = OSAllocatedUnfairLock<(@Sendable (URLRequest) throws -> (HTTPURLResponse, Data))?>(initialState: nil)

    static var requestHandler: (@Sendable (URLRequest) throws -> (HTTPURLResponse, Data))? {
        get { handler.withLock { $0 } }
        set { handler.withLock { $0 = newValue } }
    }

    override class func canInit(with request: URLRequest) -> Bool { true }
    override class func canonicalRequest(for request: URLRequest) -> URLRequest { request }

    override func startLoading() {
        guard let handler = MockURLProtocol.requestHandler else {
            client?.urlProtocolDidFinishLoading(self)
            return
        }
        do {
            let (response, data) = try handler(request)
            client?.urlProtocol(self, didReceive: response, cacheStoragePolicy: .notAllowed)
            client?.urlProtocol(self, didLoad: data)
            client?.urlProtocolDidFinishLoading(self)
        } catch {
            client?.urlProtocol(self, didFailWithError: error)
        }
    }

    override func stopLoading() {}
}

extension URLRequest {
    func bodyData() -> Data? {
        if let httpBody {
            return httpBody
        }
        guard let stream = httpBodyStream else { return nil }
        stream.open()
        defer { stream.close() }
        var data = Data()
        let bufferSize = 4096
        let buffer = UnsafeMutablePointer<UInt8>.allocate(capacity: bufferSize)
        defer { buffer.deallocate() }
        while stream.hasBytesAvailable {
            let read = stream.read(buffer, maxLength: bufferSize)
            if read <= 0 { break }
            data.append(buffer, count: read)
        }
        return data
    }
}

final class HttpClientTests: XCTestCase {
    private var session: URLSession!
    private var httpClient: HttpClient!

    override func setUp() {
        super.setUp()
        let config = URLSessionConfiguration.ephemeral
        config.protocolClasses = [MockURLProtocol.self]
        session = URLSession(configuration: config)

        let synchroConfig = SynchroConfig(
            dbPath: "",
            serverURL: URL(string: "http://test.local")!,
            authProvider: { "test-token" },
            clientID: "test-device",
            appVersion: "1.0.0"
        )
        httpClient = HttpClient(config: synchroConfig, session: session)
    }

    override func tearDown() {
        MockURLProtocol.requestHandler = nil
        super.tearDown()
    }

    func testRebuildRequestBodyEncodesRequiredNullCursorAndContinuation() throws {
        let schemaHash = String(repeating: "a", count: 64)
        var request = RebuildRequest(
            clientID: "test-device",
            clientGeneration: 1,
            schema: SchemaRef(version: 1, hash: schemaHash),
            scope: "known",
            rebuildID: "00000000-0000-4000-8000-000000000001",
            cursor: nil,
            limit: 100
        )
        let firstPage = Data("""
        {"client_generation":1,"client_id":"test-device","cursor":null,"limit":100,"rebuild_id":"00000000-0000-4000-8000-000000000001","schema":{"hash":"\(schemaHash)","version":1},"scope":"known"}
        """.utf8)
        XCTAssertEqual(try httpClient.rebuildRequestBody(request), firstPage)

        request.cursor = "opaque-continuation"
        let nextPage = Data("""
        {"client_generation":1,"client_id":"test-device","cursor":"opaque-continuation","limit":100,"rebuild_id":"00000000-0000-4000-8000-000000000001","schema":{"hash":"\(schemaHash)","version":1},"scope":"known"}
        """.utf8)
        XCTAssertEqual(try httpClient.rebuildRequestBody(request), nextPage)
    }

    func testConnectAndPullRequestBodiesEncodeRequiredKnownScopeNullCursor() throws {
        let schemaHash = String(repeating: "a", count: 64)
        let scopes = [
            "known": ScopeCursorRef(cursor: nil),
            "resumable": ScopeCursorRef(cursor: "opaque-cursor"),
        ]
        let connect = ConnectRequest(
            clientID: "test-device",
            clientGeneration: nil,
            platform: "ios",
            appVersion: "1.0.0",
            protocolVersion: 3,
            schemaReset: nil,
            schema: SchemaRef(version: 1, hash: schemaHash),
            scopeSetVersion: 4,
            knownScopes: scopes,
            seedReceipts: nil
        )
        let connectBody = Data("""
        {"app_version":"1.0.0","client_id":"test-device","known_scopes":{"known":{"cursor":null},"resumable":{"cursor":"opaque-cursor"}},"platform":"ios","protocol_version":3,"schema":{"hash":"\(schemaHash)","version":1},"scope_set_version":4}
        """.utf8)
        XCTAssertEqual(try httpClient.connectRequestBody(connect), connectBody)

        let pull = PullRequest(
            clientID: "test-device",
            clientGeneration: 1,
            schema: connect.schema,
            scopeSetVersion: 4,
            scopes: scopes,
            limit: 100
        )
        let pullBody = Data("""
        {"client_generation":1,"client_id":"test-device","limit":100,"schema":{"hash":"\(schemaHash)","version":1},"scope_set_version":4,"scopes":{"known":{"cursor":null},"resumable":{"cursor":"opaque-cursor"}}}
        """.utf8)
        XCTAssertEqual(try httpClient.pullRequestBody(pull), pullBody)
    }

    func testConnectRejectsNoncanonicalSuccessJSON() async throws {
        let responseBody = Data("""
        {"server_time":"2026-03-20T18:22:11Z","protocol_version":3,"client_generation":4.0,"scope_set_version":13,"schema":{"version":8,"hash":"\(String(repeating: "8", count: 64))","action":"none"},"scopes":{"add":[],"remove":[]},"scope_cursor_updates":{}}
        """.utf8)
        MockURLProtocol.requestHandler = { request in
            let response = HTTPURLResponse(url: request.url!, statusCode: 200, httpVersion: nil, headerFields: nil)!
            return (response, responseBody)
        }

        let request = ConnectRequest(
            clientID: "test-device",
            platform: "ios",
            appVersion: "1.0.0",
            protocolVersion: 3,
            schema: .init(version: 8, hash: String(repeating: "8", count: 64)),
            scopeSetVersion: 13,
            knownScopes: [:]
        )
        do {
            _ = try await httpClient.connect(request: request)
            XCTFail("Expected invalid response")
        } catch let error as SynchroError {
            guard case .invalidResponse = error else {
                return XCTFail("Expected invalid response, got \(error)")
            }
        }
    }

    func testConnectValidatesSemanticsForNormalAndExactRetryBodies() async throws {
        let request = ConnectRequest(
            clientID: "test-device", platform: "ios", appVersion: "1.0.0", protocolVersion: 3,
            schema: .init(version: 1, hash: String(repeating: "a", count: 64)),
            scopeSetVersion: 4, knownScopes: ["known": ScopeCursorRef(cursor: "cursor")]
        )
        let encoded = try httpClient.connectRequestBody(request)
        let exactBody = Data(" \n".utf8) + encoded + Data("\n ".utf8)
        let valid = """
        {"server_time":"2026-01-01T00:00:00.000000Z","protocol_version":3,"client_generation":1,"scope_set_version":4,"schema":{"version":1,"hash":"\(String(repeating: "a", count: 64))","action":"none"},"scopes":{"add":[],"remove":[]},"scope_cursor_updates":{}}
        """
        let invalid = [
            valid.replacingOccurrences(of: "\"protocol_version\":3", with: "\"protocol_version\":2"),
            valid.replacingOccurrences(of: "\"scope_set_version\":4", with: "\"scope_set_version\":3"),
            valid.replacingOccurrences(of: "\"remove\":[]", with: "\"remove\":[\"unknown\"]"),
        ]
        for body in [nil, exactBody] as [Data?] {
            for responseBody in invalid {
                MockURLProtocol.requestHandler = { outbound in
                    XCTAssertEqual(outbound.bodyData(), body ?? encoded)
                    return (
                        HTTPURLResponse(url: outbound.url!, statusCode: 200, httpVersion: nil, headerFields: nil)!,
                        Data(responseBody.utf8)
                    )
                }
                do {
                    _ = try await httpClient.connect(request: request, requestBody: body)
                    XCTFail("Invalid connect semantics were accepted")
                } catch is ContractViolation {
                }
            }
        }
    }

    func testSchemaMismatch422() async throws {
        let currentSchema = SchemaRef(version: 2, hash: String(repeating: "b", count: 64))
        let receivedSchema = SchemaRef(version: 1, hash: String(repeating: "a", count: 64))
        let responseBody: [String: Any] = [
            "error": [
                "code": "schema_mismatch",
                "message": "client schema does not match server schema",
                "retryable": false,
                "current_schema": ["version": currentSchema.version, "hash": currentSchema.hash],
                "received_schema": ["version": receivedSchema.version, "hash": receivedSchema.hash],
            ],
        ]
        let responseData = try JSONSerialization.data(withJSONObject: responseBody)

        MockURLProtocol.requestHandler = { request in
            let response = HTTPURLResponse(url: request.url!, statusCode: 422, httpVersion: nil, headerFields: nil)!
            return (response, responseData)
        }

        let req = PullRequest(
            clientID: "test",
            clientGeneration: 1,
            schema: .init(version: 1, hash: "old"),
            scopeSetVersion: 0,
            scopes: [:],
            limit: 100
        )
        do {
            _ = try await httpClient.pull(request: req)
            XCTFail("Expected schemaMismatch error")
        } catch let error as BindingRenewalError {
            XCTAssertEqual(
                error,
                .schemaMismatch(currentSchema: currentSchema, receivedSchema: receivedSchema)
            )
        }
    }

    func testRebuildRestartRequired409IsTyped() async throws {
        MockURLProtocol.requestHandler = { request in
            let data = try JSONSerialization.data(withJSONObject: [
                "error": [
                    "code": "rebuild_restart_required",
                    "message": "rebuild continuation expired",
                    "retryable": false,
                    "scope_id": "orders:user1",
                ],
            ])
            let response = HTTPURLResponse(url: request.url!, statusCode: 409, httpVersion: nil, headerFields: nil)!
            return (response, data)
        }
        let request = RebuildRequest(
            clientID: "test-device",
            clientGeneration: 1,
            schema: SchemaRef(version: 1, hash: String(repeating: "a", count: 64)),
            scope: "orders:user1",
            rebuildID: "00000000-0000-4000-8000-000000000001",
            cursor: "opaque-token",
            limit: 100
        )

        do {
            _ = try await httpClient.rebuild(request: request)
            XCTFail("Expected rebuild restart requirement")
        } catch let error as RebuildRestartRequiredError {
            XCTAssertEqual(error.scopeID, "orders:user1")
        }
    }

    func testRebuildRestartRequired409RejectsInvalidEnvelope() async throws {
        let invalidErrors: [[String: Any]] = [
            [
                "code": "rebuild_restart_required",
                "message": "incorrectly retryable",
                "retryable": true,
                "scope_id": "orders:user1",
            ],
            [
                "code": "rebuild_restart_required",
                "message": "scope absent",
                "retryable": false,
                "scope_id": "",
            ],
            [
                "code": "rebuild_restart_required",
                "message": "retryability absent",
                "scope_id": "orders:user1",
            ],
        ]
        let request = RebuildRequest(
            clientID: "test-device",
            clientGeneration: 1,
            schema: SchemaRef(version: 1, hash: String(repeating: "a", count: 64)),
            scope: "orders:user1",
            rebuildID: "00000000-0000-4000-8000-000000000001",
            cursor: "opaque-token",
            limit: 100
        )

        for errorBody in invalidErrors {
            let responseData = try JSONSerialization.data(withJSONObject: ["error": errorBody])
            MockURLProtocol.requestHandler = { request in
                let response = HTTPURLResponse(url: request.url!, statusCode: 409, httpVersion: nil, headerFields: nil)!
                return (response, responseData)
            }
            do {
                _ = try await httpClient.rebuild(request: request)
                XCTFail("Expected invalid response")
            } catch let error as SynchroError {
                guard case .invalidResponse = error else {
                    return XCTFail("Expected invalid response, got \(error)")
                }
            }
        }
    }

    func testUpgradeRequired426() async throws {
        let responseBody = ["error": "client upgrade required"]

        MockURLProtocol.requestHandler = { request in
            let data = try JSONSerialization.data(withJSONObject: responseBody)
            let response = HTTPURLResponse(url: request.url!, statusCode: 426, httpVersion: nil, headerFields: nil)!
            return (response, data)
        }

        let req = ConnectRequest(
            clientID: "test",
            platform: "ios",
            appVersion: "0.1.0",
            protocolVersion: 3,
            schema: .init(version: 0, hash: ""),
            scopeSetVersion: 0,
            knownScopes: [:]
        )
        do {
            _ = try await httpClient.connect(request: req)
            XCTFail("Expected upgradeRequired error")
        } catch let error as SynchroError {
            switch error {
            case .upgradeRequired(let current, _):
                XCTAssertEqual(current, "1.0.0")
            default:
                XCTFail("Expected upgradeRequired, got \(error)")
            }
        }
    }

    func testRetryAfter429() async throws {
        let responseBody: [String: Any] = [
            "error": [
                "code": "retry_later",
                "message": "rate limited",
                "retryable": true,
            ] as [String: Any],
        ]
        let responseData = try JSONSerialization.data(withJSONObject: responseBody)

        MockURLProtocol.requestHandler = { request in
            let response = HTTPURLResponse(url: request.url!, statusCode: 429, httpVersion: nil, headerFields: ["Retry-After": "10"])!
            return (response, responseData)
        }

        let req = PushRequest(
            clientID: "test",
            clientGeneration: 1,
            batchID: "batch-1",
            schema: .init(version: 1, hash: "abc"),
            mutations: []
        )
        do {
            _ = try await httpClient.push(request: req)
            XCTFail("Expected retryable error")
        } catch let error as RetryableError {
            XCTAssertEqual(error.retryAfter, 10)
            switch error.underlying {
            case .serverError(let status, _):
                XCTAssertEqual(status, 429)
            default:
                XCTFail("Expected serverError")
            }
        }
    }

    func testRetryAfter503() async throws {
        let responseBody: [String: Any] = [
            "error": [
                "code": "temporary_unavailable",
                "message": "service temporarily unavailable",
                "retryable": true,
            ] as [String: Any],
        ]
        let responseData = try JSONSerialization.data(withJSONObject: responseBody)

        MockURLProtocol.requestHandler = { request in
            let response = HTTPURLResponse(url: request.url!, statusCode: 503, httpVersion: nil, headerFields: ["Retry-After": "5"])!
            return (response, responseData)
        }

        let req = PullRequest(
            clientID: "test",
            clientGeneration: 1,
            schema: .init(version: 1, hash: "abc"),
            scopeSetVersion: 0,
            scopes: [:],
            limit: 100
        )
        do {
            _ = try await httpClient.pull(request: req)
            XCTFail("Expected retryable error")
        } catch let error as RetryableError {
            XCTAssertEqual(error.retryAfter, 5)
        }
    }

    func testHugeFiniteRetryAfterIsPreservedWithoutOverflow() async throws {
        MockURLProtocol.requestHandler = { request in
            let data = try JSONSerialization.data(withJSONObject: [
                "error": [
                    "code": "temporary_unavailable",
                    "message": "service temporarily unavailable",
                    "retryable": true,
                ] as [String: Any],
            ])
            let response = HTTPURLResponse(
                url: request.url!,
                statusCode: 503,
                httpVersion: nil,
                headerFields: ["Retry-After": "100000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000"]
            )!
            return (response, data)
        }
        let request = PullRequest(
            clientID: "test",
            clientGeneration: 1,
            schema: .init(version: 1, hash: "abc"),
            scopeSetVersion: 0,
            scopes: [:],
            limit: 100
        )

        do {
            _ = try await httpClient.pull(request: request)
            XCTFail("Expected retryable error")
        } catch let error as RetryableError {
            XCTAssertEqual(error.retryAfter, 1e308)
            XCTAssertEqual(
                RetryTiming.deadline(nowMS: 1_000, delaySeconds: try XCTUnwrap(error.retryAfter)),
                Int64.max
            )
        }
    }

    func testCanonicalProtocolErrorsPreserveStatusAndCode() async throws {
        let cases: [(status: Int, code: ProtocolErrorCode)] = [
            (400, .invalidRequest),
            (400, .invalidSchemaReference),
            (401, .authRequired),
            (409, .idempotencyConflict),
            (409, .clientRetired),
            (500, .syncIntegrityFailure),
        ]
        let request = PullRequest(
            clientID: "test",
            clientGeneration: 1,
            schema: .init(version: 1, hash: "abc"),
            scopeSetVersion: 0,
            scopes: [:],
            limit: 100
        )

        for testCase in cases {
            MockURLProtocol.requestHandler = { request in
                let data = try JSONSerialization.data(withJSONObject: [
                    "error": [
                        "code": testCase.code.rawValue,
                        "message": "canonical protocol rejection",
                        "retryable": false,
                    ] as [String: Any],
                ])
                let response = HTTPURLResponse(
                    url: request.url!,
                    statusCode: testCase.status,
                    httpVersion: nil,
                    headerFields: nil
                )!
                return (response, data)
            }
            do {
                _ = try await httpClient.pull(request: request)
                XCTFail("Expected protocol error")
            } catch let error as SynchroError {
                guard case let .protocolError(status, code, message) = error else {
                    return XCTFail("Expected protocolError, got \(error)")
                }
                XCTAssertEqual(status, testCase.status)
                XCTAssertEqual(code, testCase.code)
                XCTAssertEqual(message, "canonical protocol rejection")
            }
        }
    }

    func testRetryableServiceResponsesRejectMalformedEnvelopesWithoutRetry() async throws {
        let request = PullRequest(
            clientID: "test",
            clientGeneration: 1,
            schema: .init(version: 1, hash: "abc"),
            scopeSetVersion: 0,
            scopes: [:],
            limit: 100
        )
        let cases: [(status: Int, header: String?, body: [String: Any])] = [
            (
                429,
                "1",
                ["error": ["code": "temporary_unavailable", "message": "wrong code", "retryable": true]]
            ),
            (
                429,
                "1",
                ["error": ["code": "retry_later", "message": "wrong retryability", "retryable": false]]
            ),
            (
                429,
                nil,
                ["error": ["code": "retry_later", "message": "missing retry header", "retryable": true]]
            ),
            (
                503,
                "not-a-delay",
                ["error": ["code": "capture_pending", "message": "invalid retry header", "retryable": true]]
            ),
            (
                503,
                "1",
                ["error": ["code": "retry_later", "message": "wrong code", "retryable": true]]
            ),
            (
                503,
                "1",
                ["error": ["code": "temporary_unavailable", "message": "wrong retryability", "retryable": false]]
            ),
            (
                503,
                "1",
                ["error": "malformed envelope"]
            ),
        ]

        for malformed in cases {
            let responseData = try JSONSerialization.data(withJSONObject: malformed.body)
            let status = malformed.status
            let headers = malformed.header.map { ["Retry-After": $0] }
            MockURLProtocol.requestHandler = { request in
                let response = HTTPURLResponse(
                    url: request.url!,
                    statusCode: status,
                    httpVersion: nil,
                    headerFields: headers
                )!
                return (response, responseData)
            }

            do {
                _ = try await httpClient.pull(request: request)
                XCTFail("Expected invalid response")
            } catch is RetryableError {
                XCTFail("Malformed retry response must not enter backoff")
            } catch let error as SynchroError {
                guard case .invalidResponse = error else {
                    XCTFail("Expected invalid response, got \(error)")
                    continue
                }
            }
        }
    }

    func testServerError500() async throws {
        let responseBody: [String: Any] = [
            "error": [
                "code": "sync_integrity_failure",
                "message": "internal server integrity error",
                "retryable": false,
            ] as [String: Any],
        ]
        let responseData = try JSONSerialization.data(withJSONObject: responseBody)

        MockURLProtocol.requestHandler = { request in
            let response = HTTPURLResponse(url: request.url!, statusCode: 500, httpVersion: nil, headerFields: nil)!
            return (response, responseData)
        }

        let req = PullRequest(
            clientID: "test",
            clientGeneration: 1,
            schema: .init(version: 1, hash: "abc"),
            scopeSetVersion: 0,
            scopes: [:],
            limit: 100
        )
        do {
            _ = try await httpClient.pull(request: req)
            XCTFail("Expected protocolError")
        } catch let error as SynchroError {
            switch error {
            case .protocolError(let status, let code, let message):
                XCTAssertEqual(status, 500)
                XCTAssertEqual(code, .syncIntegrityFailure)
                XCTAssertEqual(message, "internal server integrity error")
            default:
                XCTFail("Expected protocolError, got \(error)")
            }
        }
    }

    func testUpgradeRequired426ParsesStructuredVersions() async throws {
        let responseBody: [String: Any] = [
            "error": [
                "code": "upgrade_required",
                "message": "client app version is below minimum supported version",
                "retryable": false,
                "minimum_client_version": "2.5.0",
                "received_client_version": "0.1.0",
            ] as [String: Any],
        ]
        let responseData = try JSONSerialization.data(withJSONObject: responseBody)
        MockURLProtocol.requestHandler = { request in
            let response = HTTPURLResponse(url: request.url!, statusCode: 426, httpVersion: nil, headerFields: nil)!
            return (response, responseData)
        }

        let req = ConnectRequest(
            clientID: "test",
            platform: "ios",
            appVersion: "0.1.0",
            protocolVersion: 3,
            schema: .init(version: 0, hash: ""),
            scopeSetVersion: 0,
            knownScopes: [:]
        )
        do {
            _ = try await httpClient.connect(request: req)
            XCTFail("Expected upgradeRequired error")
        } catch let error as SynchroError {
            switch error {
            case .upgradeRequired(let current, let minimum):
                XCTAssertEqual(current, "0.1.0")
                XCTAssertEqual(minimum, "2.5.0")
            default:
                XCTFail("Expected upgradeRequired, got \(error)")
            }
        }
    }

    func testConnectParsesServerCapabilitiesHeader() async throws {
        let schemaHash = String(repeating: "a", count: 64)
        let responseBody = Data("""
        {"server_time":"2026-03-20T18:22:11Z","protocol_version":3,"client_generation":1,"scope_set_version":0,"schema":{"version":1,"hash":"\(schemaHash)","action":"none"},"scopes":{"add":[],"remove":[]},"scope_cursor_updates":{}}
        """.utf8)
        let recordedBody = OSAllocatedUnfairLock<Data?>(initialState: nil)
        MockURLProtocol.requestHandler = { request in
            recordedBody.withLock { $0 = request.bodyData() }
            let response = HTTPURLResponse(
                url: request.url!,
                statusCode: 200,
                httpVersion: nil,
                headerFields: [
                    "Content-Type": "application/json",
                    "X-Synchro-Capabilities": "atomic_push, connect_attempt_id, empty_column_insert",
                ]
            )!
            return (response, responseBody)
        }

        let request = ConnectRequest(
            clientID: "test-device",
            platform: "ios",
            appVersion: "1.0.0",
            protocolVersion: 3,
            schema: SchemaRef(version: 1, hash: schemaHash),
            scopeSetVersion: 0,
            knownScopes: [:],
            attemptID: "00000000-0000-4000-8000-000000000001"
        )
        let result = try await httpClient.connectWithCapabilities(request: request)
        XCTAssertEqual(
            result.serverCapabilities,
            Set(["atomic_push", "connect_attempt_id", "empty_column_insert"])
        )
        let sentJSON = try XCTUnwrap(
            try JSONSerialization.jsonObject(with: XCTUnwrap(recordedBody.withLock { $0 })) as? [String: Any]
        )
        XCTAssertEqual(sentJSON["attempt_id"] as? String, "00000000-0000-4000-8000-000000000001")
    }

}
