import Foundation
import os
import React

/// Values that can cross wrapper execution boundaries without carrying Foundation containers.
enum BridgeValue: Sendable {
    case null
    case bool(Bool)
    case integer(Int64)
    case double(Double)
    case string(String)
    case array([BridgeValue])
    case object([String: BridgeValue])

    func foundationValue() -> Any {
        switch self {
        case .null:
            return NSNull()
        case .bool(let value):
            return NSNumber(value: value)
        case .integer(let value):
            return NSNumber(value: value)
        case .double(let value):
            return NSNumber(value: value)
        case .string(let value):
            return value
        case .array(let values):
            return values.map { $0.foundationValue() }
        case .object(let values):
            return values.mapValues { $0.foundationValue() }
        }
    }
}

enum BridgePromiseValue: Sendable {
    case void
    case value(BridgeValue)
}

/// Owns the imported React promise blocks and settles them exactly once.
///
/// React Native copies these blocks for an escaping module invocation. Its TurboModule
/// implementation protects its shared resolve/reject state with a mutex and schedules
/// JavaScript through `AsyncCallback`. React Native also permits native callbacks from
/// any queue. Swift cannot express those Objective-C runtime guarantees as `Sendable`.
final class ReactPromiseSettlement: @unchecked Sendable {
    private let lock = NSLock()
    private var resolveBlock: RCTPromiseResolveBlock?
    private var rejectBlock: RCTPromiseRejectBlock?

    init(resolve: @escaping RCTPromiseResolveBlock, reject: @escaping RCTPromiseRejectBlock) {
        resolveBlock = resolve
        rejectBlock = reject
    }

    @discardableResult
    func resolve(_ value: BridgePromiseValue) -> Bool {
        lock.lock()
        guard let resolveBlock else {
            lock.unlock()
            return false
        }
        self.resolveBlock = nil
        rejectBlock = nil
        lock.unlock()

        switch value {
        case .void:
            resolveBlock(nil)
        case .value(let value):
            resolveBlock(value.foundationValue())
        }
        return true
    }

    @discardableResult
    func reject(_ code: String?, _ message: String?, _ error: Error?) -> Bool {
        lock.lock()
        guard let rejectBlock else {
            lock.unlock()
            return false
        }
        resolveBlock = nil
        self.rejectBlock = nil
        lock.unlock()

        rejectBlock(code, message, error)
        return true
    }
}

/// Owns the Objective-C event target without creating an implementation cycle.
///
/// The delegate is installed by Objective-C++, can be released outside Swift, and is
/// invoked only on main. The lock protects the weak reference, not callback execution.
final class ReactEventTarget: @unchecked Sendable {
    private let lock = NSLock()
    private weak var delegate: SynchroEventEmitting?

    var currentDelegate: SynchroEventEmitting? {
        lock.lock()
        defer { lock.unlock() }
        return delegate
    }

    func setDelegate(_ delegate: SynchroEventEmitting?) {
        lock.lock()
        self.delegate = delegate
        lock.unlock()
    }

    func emit(_ name: String, body: BridgeValue) {
        DispatchQueue.main.async { [self, name, body] in
            lock.lock()
            let delegate = self.delegate
            lock.unlock()
            guard let payload = body.foundationValue() as? NSDictionary else {
                preconditionFailure("Event payload must be an object")
            }
            delegate?.emitEvent(name, body: payload)
        }
    }
}

final class AuthRequestStore: Sendable {
    private enum Entry: Sendable {
        case reserved(generation: UInt64)
        case active(continuation: CheckedContinuation<String, Error>, generation: UInt64)
    }

    private struct State: Sendable {
        var acceptsRequests = false
        var generation: UInt64 = 0
        var entries: [String: Entry] = [:]
    }

    private let state = OSAllocatedUnfairLock(initialState: State())

    func activate() {
        state.withLock { state in
            state.acceptsRequests = true
            state.generation &+= 1
        }
    }

    /// Direct insertion helper preserved for unit tests.
    func insert(_ continuation: CheckedContinuation<String, Error>, for requestID: String) -> Bool {
        state.withLock { state in
            guard state.acceptsRequests else { return false }
            state.entries[requestID] = .active(continuation: continuation, generation: state.generation)
            return true
        }
    }

    func resolve(_ requestID: String, token: String) {
        let continuation = state.withLock { state -> CheckedContinuation<String, Error>? in
            guard case .active(let continuation, _)? = state.entries.removeValue(forKey: requestID) else {
                return nil
            }
            return continuation
        }
        continuation?.resume(returning: token)
    }

    func reject(_ requestID: String, error: Error) {
        let continuation = state.withLock { state -> CheckedContinuation<String, Error>? in
            guard case .active(let continuation, _)? = state.entries.removeValue(forKey: requestID) else {
                return nil
            }
            return continuation
        }
        continuation?.resume(throwing: error)
    }

    func cancel(_ requestID: String, reason: String) {
        let continuation = state.withLock { state -> CheckedContinuation<String, Error>? in
            guard let entry = state.entries.removeValue(forKey: requestID) else {
                return nil
            }
            if case .active(let continuation, _) = entry {
                return continuation
            }
            return nil
        }
        continuation?.resume(throwing: makeError(reason))
    }

    func suspendRequests(reason: String) {
        let continuations = state.withLock { state -> [CheckedContinuation<String, Error>] in
            state.acceptsRequests = false
            state.generation &+= 1
            let active = state.entries.values.compactMap { entry -> CheckedContinuation<String, Error>? in
                if case .active(let continuation, _) = entry { return continuation }
                return nil
            }
            state.entries.removeAll()
            return active
        }
        let error = makeError(reason)
        continuations.forEach { $0.resume(throwing: error) }
    }

    func cancelAll() {
        suspendRequests(reason: "client closed")
    }

    func awaitToken(
        timeoutNanoseconds: UInt64 = 30_000_000_000,
        emit: @escaping @Sendable (String) -> Void
    ) async throws -> String {
        let requestID = UUID().uuidString
        let capturedGeneration: UInt64? = state.withLock { state in
            guard state.acceptsRequests else { return nil }
            state.entries[requestID] = .reserved(generation: state.generation)
            return state.generation
        }
        guard let capturedGeneration else {
            throw makeError("authentication request cancelled")
        }

        let timeoutTask = Task { [self] in
            try? await Task.sleep(nanoseconds: timeoutNanoseconds)
            guard !Task.isCancelled else { return }
            self.cancel(requestID, reason: "authentication request timed out")
        }
        defer { timeoutTask.cancel() }

        return try await withTaskCancellationHandler {
            try await withCheckedThrowingContinuation { continuation in
                let installed = state.withLock { state -> Bool in
                    guard !Task.isCancelled,
                          state.acceptsRequests,
                          state.generation == capturedGeneration,
                          case .reserved(let gen)? = state.entries[requestID],
                          gen == capturedGeneration else {
                        state.entries.removeValue(forKey: requestID)
                        return false
                    }
                    state.entries[requestID] = .active(
                        continuation: continuation,
                        generation: capturedGeneration
                    )
                    return true
                }
                guard installed else {
                    continuation.resume(throwing: makeError("authentication request cancelled"))
                    return
                }
                emit(requestID)
            }
        } onCancel: {
            self.cancel(requestID, reason: "authentication task cancelled")
        }
    }

    var count: Int {
        state.withLock { state in
            state.entries.values.reduce(0) { acc, entry in
                if case .active = entry { return acc + 1 }
                return acc
            }
        }
    }

    private func makeError(_ reason: String) -> NSError {
        NSError(
            domain: "SynchroModule",
            code: 0,
            userInfo: [NSLocalizedDescriptionKey: reason]
        )
    }
}
