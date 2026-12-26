import Foundation
import os

enum LiveEventHint: Sendable, Equatable {
    case ready
    case invalidate
    case reauth
}

enum SseFrameParserError: Error, Sendable, Equatable {
    case lineExceedsBound
}

/// Bounded Server-Sent Events parser for Synchro wakeup hints.
///
/// Handles UTF-8, LF and CRLF line endings, fragmented input, comment heartbeats,
/// and multiple events per chunk while strictly enforcing maxLineBytes.
struct SseFrameParser: Sendable {
    static let maxLineBytes: Int = 16 * 1024

    private var lineBuffer = Data()
    private var currentEvent: String?
    private var hasData = false
    private var prevWasCR = false

    mutating func feed(
        _ data: Data,
        onHint: (LiveEventHint) -> Void,
        onHeartbeat: () -> Void = {}
    ) throws {
        for byte in data {
            if byte == 0x0D { // '\r'
                try flushLine(onHint: onHint, onHeartbeat: onHeartbeat)
                prevWasCR = true
                continue
            }
            if byte == 0x0A { // '\n'
                if prevWasCR {
                    prevWasCR = false
                    continue
                }
                try flushLine(onHint: onHint, onHeartbeat: onHeartbeat)
                continue
            }
            prevWasCR = false
            guard lineBuffer.count < Self.maxLineBytes else {
                throw SseFrameParserError.lineExceedsBound
            }
            lineBuffer.append(byte)
        }
    }

    mutating func finish(
        onHint: (LiveEventHint) -> Void,
        onHeartbeat: () -> Void = {}
    ) throws {
        if !lineBuffer.isEmpty {
            try flushLine(onHint: onHint, onHeartbeat: onHeartbeat)
        }
    }

    private mutating func flushLine(
        onHint: (LiveEventHint) -> Void,
        onHeartbeat: () -> Void
    ) throws {
        let line = String(decoding: lineBuffer, as: UTF8.self)
        lineBuffer.removeAll(keepingCapacity: true)
        if line.isEmpty {
            let eventName = currentEvent
            currentEvent = nil
            let hadData = hasData
            hasData = false
            if hadData {
                switch eventName?.trimmingCharacters(in: .whitespacesAndNewlines) {
                case "ready":
                    onHint(.ready)
                case "invalidate":
                    onHint(.invalidate)
                case "reauth":
                    onHint(.reauth)
                default:
                    break
                }
            }
            return
        }
        if line.hasPrefix(":") {
            onHeartbeat()
            return
        }
        let field: String
        let value: String
        if let colon = line.firstIndex(of: ":") {
            field = String(line[..<colon])
            let afterColon = line.index(after: colon)
            let rawValue = String(line[afterColon...])
            value = rawValue.hasPrefix(" ") ? String(rawValue.dropFirst()) : rawValue
        } else {
            field = line
            value = ""
        }
        if field == "event" {
            currentEvent = value
        } else if field == "data" {
            hasData = true
        }
    }
}

/// Foreground SSE wakeup subscriber for GET /sync/events.
///
/// Emits best-effort hints into SyncEngine without transferring row payloads or
/// mutating SQLite checkpoints directly.
final class LiveEventsClient: @unchecked Sendable {
    static let initialBackoffSeconds: TimeInterval = 1.0
    static let maxBackoffSeconds: TimeInterval = 60.0
    static let stableConnectionSeconds: TimeInterval = 30.0

    private struct State: Sendable {
        var connected = false
        var stopped = false
        var task: Task<Void, Never>?
    }

    private let serverURL: URL
    private let appVersion: String
    private let clientID: String
    private let clientGenerationProvider: @Sendable () -> Int64
    private let authProvider: @Sendable () async throws -> String
    private let session: URLSession
    private let onHint: @Sendable (LiveEventHint) -> Void
    private let onGenerationExpired: @Sendable (Int64) -> Void
    private let onConnectionStateChanged: @Sendable (Bool) -> Void
    private let state = OSAllocatedUnfairLock(initialState: State())

    init(
        serverURL: URL,
        appVersion: String,
        clientID: String,
        clientGenerationProvider: @escaping @Sendable () -> Int64,
        authProvider: @escaping @Sendable () async throws -> String,
        session: URLSession? = nil,
        onHint: @escaping @Sendable (LiveEventHint) -> Void,
        onGenerationExpired: @escaping @Sendable (Int64) -> Void,
        onConnectionStateChanged: @escaping @Sendable (Bool) -> Void
    ) {
        self.serverURL = serverURL
        self.appVersion = appVersion
        self.clientID = clientID
        self.clientGenerationProvider = clientGenerationProvider
        self.authProvider = authProvider
        if let session {
            self.session = session
        } else {
            let configuration = URLSessionConfiguration.default
            configuration.timeoutIntervalForRequest = 60
            configuration.timeoutIntervalForResource = .infinity
            configuration.requestCachePolicy = .reloadIgnoringLocalCacheData
            self.session = URLSession(configuration: configuration)
        }
        self.onHint = onHint
        self.onGenerationExpired = onGenerationExpired
        self.onConnectionStateChanged = onConnectionStateChanged
    }

    var isConnected: Bool {
        state.withLock { $0.connected }
    }

    func start() {
        let shouldStart = state.withLock { state -> Bool in
            guard !state.stopped, state.task == nil else { return false }
            state.task = Task { [weak self] in
                await self?.runLoop()
            }
            return true
        }
        _ = shouldStart
    }

    func stopAsync() {
        let task = state.withLock { state -> Task<Void, Never>? in
            state.stopped = true
            return state.task
        }
        task?.cancel()
        setConnected(false)
    }

    func stopAndWait() async {
        let task = state.withLock { state -> Task<Void, Never>? in
            state.stopped = true
            return state.task
        }
        task?.cancel()
        if let task {
            await task.value
        }
        state.withLock { state in
            state.task = nil
        }
        setConnected(false)
    }

    private func setConnected(_ connected: Bool) {
        let changed = state.withLock { state -> Bool in
            guard state.connected != connected else { return false }
            state.connected = connected
            return true
        }
        if changed {
            onConnectionStateChanged(connected)
        }
    }

    private func isStopped() -> Bool {
        state.withLock { $0.stopped }
    }

    private func runLoop() async {
        var backoff = Self.initialBackoffSeconds
        var rapidReauthCount = 0
        defer {
            setConnected(false)
            state.withLock { $0.task = nil }
        }

        while !Task.isCancelled && !isStopped() {
            let generation = clientGenerationProvider()
            if generation <= 0 {
                try? await sleepSeconds(backoff)
                backoff = min(backoff * 2.0, Self.maxBackoffSeconds)
                continue
            }

            let token: String
            do {
                token = try await authProvider()
            } catch is CancellationError {
                return
            } catch {
                setConnected(false)
                try? await sleepSeconds(jitteredDelay(backoff))
                backoff = min(backoff * 2.0, Self.maxBackoffSeconds)
                continue
            }

            let eventsURL = serverURL.appendingPathComponent("sync/events")
            var request = URLRequest(url: eventsURL)
            request.httpMethod = "GET"
            request.setValue("Bearer \(token)", forHTTPHeaderField: "Authorization")
            request.setValue("text/event-stream", forHTTPHeaderField: "Accept")
            request.setValue("identity", forHTTPHeaderField: "Accept-Encoding")
            request.setValue("no-cache", forHTTPHeaderField: "Cache-Control")
            request.setValue(appVersion, forHTTPHeaderField: "X-Client-Version")
            request.setValue(clientID, forHTTPHeaderField: "X-Synchro-Client-ID")
            request.setValue(String(generation), forHTTPHeaderField: "X-Synchro-Client-Generation")

            var immediateReauth = false
            var retryAfterSeconds: TimeInterval = 0
            let startedAt = Date()
            var established = false

            do {
                let (bytes, response) = try await session.bytes(for: request)
                guard let httpResponse = response as? HTTPURLResponse else {
                    throw URLError(.badServerResponse)
                }
                if httpResponse.statusCode == 409 {
                    var bodyData = Data()
                    for try await byte in bytes {
                        if bodyData.count >= 8192 { break }
                        bodyData.append(byte)
                    }
                    if let expiredGen = parseExpiredGeneration(bodyData) {
                        setConnected(false)
                        onGenerationExpired(expiredGen)
                        return
                    }
                    throw URLError(.badServerResponse)
                }
                retryAfterSeconds = parseRetryAfterSeconds(httpResponse.value(forHTTPHeaderField: "Retry-After"))
                let contentType = httpResponse.value(forHTTPHeaderField: "Content-Type") ?? ""
                let mediaType = contentType
                    .split(separator: ";", maxSplits: 1)
                    .first?
                    .trimmingCharacters(in: .whitespacesAndNewlines)
                    .lowercased() ?? ""
                guard httpResponse.statusCode == 200,
                      mediaType == "text/event-stream" else {
                    throw URLError(.badServerResponse)
                }

                established = true
                setConnected(true)

                var parser = SseFrameParser()
                var chunk = Data()
                chunk.reserveCapacity(1024)
                for try await byte in bytes {
                    if Task.isCancelled || isStopped() {
                        return
                    }
                    chunk.append(byte)
                    if byte == 0x0A || byte == 0x0D || chunk.count >= 256 {
                        let toFeed = chunk
                        chunk.removeAll(keepingCapacity: true)
                        try parser.feed(toFeed) { hint in
                            if hint == .reauth {
                                immediateReauth = true
                            } else {
                                onHint(hint)
                            }
                        }
                        if immediateReauth {
                            break
                        }
                    }
                }
                if !chunk.isEmpty && !immediateReauth {
                    try parser.feed(chunk) { hint in
                        if hint == .reauth {
                            immediateReauth = true
                        } else {
                            onHint(hint)
                        }
                    }
                }
            } catch is CancellationError {
                return
            } catch {
                // Handled via reauth or jittered backoff below.
            }

            setConnected(false)
            if Task.isCancelled || isStopped() {
                return
            }
            let elapsed = Date().timeIntervalSince(startedAt)
            if established && elapsed >= Self.stableConnectionSeconds {
                backoff = Self.initialBackoffSeconds
                rapidReauthCount = 0
            }
            if immediateReauth {
                rapidReauthCount += 1
                if rapidReauthCount == 1 {
                    backoff = Self.initialBackoffSeconds
                    continue
                }
            } else if established && elapsed >= Self.stableConnectionSeconds {
                rapidReauthCount = 0
            }
            let sleepFor = max(jitteredDelay(backoff), retryAfterSeconds)
            try? await sleepSeconds(sleepFor)
            backoff = min(backoff * 2.0, Self.maxBackoffSeconds)
        }
    }

    private func parseExpiredGeneration(_ data: Data) -> Int64? {
        guard let object = try? JSONSerialization.jsonObject(with: data) as? [String: Any],
              let errorObj = object["error"] as? [String: Any],
              let code = errorObj["code"] as? String,
              code == "client_generation_expired",
              let raw = errorObj["current_client_generation"] as? NSNumber else {
            return nil
        }
        if CFGetTypeID(raw) == CFBooleanGetTypeID() || CFNumberIsFloatType(raw) {
            return nil
        }
        let gen = raw.int64Value
        guard gen > 0, NSNumber(value: gen) == raw else {
            return nil
        }
        return gen
    }

    private func parseRetryAfterSeconds(_ header: String?) -> TimeInterval {
        guard let raw = header?.trimmingCharacters(in: .whitespacesAndNewlines), !raw.isEmpty else {
            return 0
        }
        let maxHonoredRetryAfter: TimeInterval = 86_400
        if let seconds = TimeInterval(raw), seconds.isFinite, seconds > 0 {
            return min(seconds, maxHonoredRetryAfter)
        }
        for format in [
            "EEE, dd MMM yyyy HH:mm:ss zzz",
            "EEEE, dd-MMM-yy HH:mm:ss zzz",
            "EEE MMM d HH:mm:ss yyyy",
        ] {
            let formatter = DateFormatter()
            formatter.locale = Locale(identifier: "en_US_POSIX")
            formatter.timeZone = TimeZone(secondsFromGMT: 0)
            formatter.dateFormat = format
            if let date = formatter.date(from: raw) {
                let delta = date.timeIntervalSinceNow
                return delta > 0 ? min(delta, maxHonoredRetryAfter) : 0
            }
        }
        return 0
    }

    private func jitteredDelay(_ ceiling: TimeInterval) -> TimeInterval {
        guard ceiling > 0.05 else { return 0.05 }
        return Double.random(in: 0.05...ceiling)
    }

    private func sleepSeconds(_ seconds: TimeInterval) async throws {
        let nanos = UInt64(max(seconds, 0.01) * 1_000_000_000)
        try await Task.sleep(nanoseconds: nanos)
    }
}
