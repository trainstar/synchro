import Foundation
import os
@preconcurrency import GRDB
#if canImport(UIKit)
import UIKit
#elseif canImport(AppKit)
import AppKit
#endif

public struct SyncOptions: Sendable {
    public var initialSyncCompleted: (@Sendable () -> Void)?

    public init(initialSyncCompleted: (@Sendable () -> Void)? = nil) {
        self.initialSyncCompleted = initialSyncCompleted
    }
}

private struct SyncEngineState: Sendable {
    var currentStatus: SyncStatus = .uninitialized
    var statusCallbacks: [UUID: @Sendable (SyncStatus) -> Void] = [:]
    var eventCallbacks: [UUID: @Sendable (SyncEvent) -> Void] = [:]
    var conflictCallbacks: [UUID: @Sendable (ConflictEvent) -> Void] = [:]
    var started = false
    var clientGeneration: Int64 = 0
    var connectionReady = false
    var closed = false
    var stopping = false
    var backgrounded = false
    var resumeOnForeground = false
    var explicitlyStopped = false
    var lifecycleGeneration: Int64 = 0
    var activeOperations = 0
    var operationWaiters: [CheckedContinuation<Void, Never>] = []
    var liveHintDirty = false
    var liveStreamConnected = false
    var lastCompactionAtMS: Int64 = 0
}

private struct ConnectOperationResult {
    let response: ConnectResponse
    let requestBody: Data
    let serverCapabilities: Set<String>?
}

private struct LifecycleResources {
    let syncTask: Task<Void, Never>?
    let debounceTask: Task<Void, Never>?
    let schedulerIdleTask: Task<Bool, Never>?
    let pendingObserver: DatabaseCancellable?
}

private struct SchedulerIdleWait {
    let id: UUID
    let generation: Int64
    let task: Task<Bool, Never>
}

private actor StartupGate {
    private var continuation: CheckedContinuation<Void, Error>?
    private var result: Result<Void, Error>?

    func wait() async throws {
        if let result {
            try result.get()
            return
        }

        try await withCheckedThrowingContinuation { continuation in
            if let result {
                continuation.resume(with: result)
            } else {
                self.continuation = continuation
            }
        }
    }

    func succeed() {
        guard result == nil else { return }
        result = .success(())
        continuation?.resume()
        continuation = nil
    }

    func fail(_ error: Error) {
        guard result == nil else { return }
        result = .failure(error)
        continuation?.resume(throwing: error)
        continuation = nil
    }
}

private final class CycleGate: @unchecked Sendable {
    private struct Entry {
        let task: Task<Void, Error>
    }

    private let lock = NSLock()
    private var tail: Task<Void, Never>?
    private var activeGeneration: Int64?
    private var tasks: [UUID: Entry] = [:]

    func beginGeneration(_ generation: Int64) {
        lock.lock()
        let oldTasks = Array(tasks.values)
        tasks.removeAll()
        tail = nil
        activeGeneration = generation
        lock.unlock()
        oldTasks.forEach { $0.task.cancel() }
    }

    func enqueue(
        generation: Int64,
        _ operation: @escaping @Sendable () async throws -> Void
    ) throws -> Task<Void, Error> {
        lock.lock()
        guard activeGeneration == generation else {
            lock.unlock()
            throw CancellationError()
        }
        let predecessor = tail
        let taskID = UUID()
        let task = Task<Void, Error> {
            defer { self.finish(taskID: taskID, generation: generation) }
            if let predecessor {
                await predecessor.value
            }
            try Task.checkCancellation()
            try await operation()
        }
        tasks[taskID] = Entry(task: task)
        tail = Task {
            _ = await task.result
        }
        lock.unlock()
        return task
    }

    func invalidate(generation: Int64) -> [Task<Void, Error>] {
        lock.lock()
        guard activeGeneration == generation else {
            lock.unlock()
            return []
        }
        activeGeneration = nil
        tail = nil
        let tasks = self.tasks.values.map(\.task)
        self.tasks.removeAll()
        lock.unlock()
        tasks.forEach { $0.cancel() }
        return tasks
    }

    private func finish(taskID: UUID, generation: Int64) {
        lock.lock()
        if activeGeneration == generation {
            tasks.removeValue(forKey: taskID)
        }
        lock.unlock()
    }
}

final class SyncEngine: @unchecked Sendable {
    private let config: SynchroConfig
    private let database: SynchroDatabase
    private let httpClient: HttpClient
    private let schemaManager: SchemaManager
    private let changeTracker: ChangeTracker
    private let pullProcessor: PullProcessor
    private let pushProcessor: PushProcessor
    private let cycleGate = CycleGate()

    private var syncTask: Task<Void, Never>?
    private var debounceTask: Task<Void, Never>?
    private var debounceTaskID: UUID?
    private var pendingObserver: DatabaseCancellable?
    private var pendingObserverGeneration: Int64?
    private var stopTask: Task<Void, Never>?
    private var schedulerIdleWait: SchedulerIdleWait?
    private var liveEventsClient: LiveEventsClient?
    private var activeLiveClientID: UInt64 = 0
    private var nativeLifecycleObservers: [NSObjectProtocol] = []

    private static let maxConsecutiveRebuildRestarts = 3
    private static let compactionMinIntervalMS: Int64 = 60 * 60 * 1000

    private let state = OSAllocatedUnfairLock(initialState: SyncEngineState())

    private var syncedTables: [LocalSchemaTable] = []
    private var schemaVersion: Int64 = 0
    private var schemaHash: String = ""
    private var clientGeneration: Int64 { state.withLock { $0.clientGeneration } }
    private var clientID: String { config.clientID }
    private let decoder = JSONDecoder.synchroDecoder()

    init(
        config: SynchroConfig,
        database: SynchroDatabase,
        httpClient: HttpClient,
        schemaManager: SchemaManager,
        changeTracker: ChangeTracker,
        pullProcessor: PullProcessor,
        pushProcessor: PushProcessor
    ) {
        self.config = config
        self.database = database
        self.httpClient = httpClient
        self.schemaManager = schemaManager
        self.changeTracker = changeTracker
        self.pullProcessor = pullProcessor
        self.pushProcessor = pushProcessor
        let blockingFailure = try? database.readTransaction { db in
            try SynchroMeta.getBlockingFailure(db)
        }
        state.withLock { state in
            state.currentStatus = blockingFailure == nil ? .localReady : .error
        }
        installNativeLifecycleObservers()
    }

    // MARK: - Lifecycle

    func start(options: SyncOptions? = nil) async throws {
        try config.validate()
        await waitForUnfinishedStop()
        let generation = try reserveStart()
        cycleGate.beginGeneration(generation)
        defer { endOperation() }

        do {
            try prepareStateForStart(lifecycleGeneration: generation)

            let existingFailure: SyncFailure?
            do {
                existingFailure = try loadBlockingFailure()
            } catch {
                let failure = blockingFailure(
                    for: error,
                    operation: .opening,
                    fallbackCode: .invalidResponse,
                    recovery: .retry
                )
                try enterReservedError(failure, generation: generation)
                throw SynchroError.blocked(failure)
            }
            if let existingFailure {
                guard existingFailure.operation == .schema,
                      existingFailure.code == .unsupportedSchema,
                      existingFailure.recoveryAction == .schemaReset else {
                    if getSyncStatus() != .error {
                        try transition(to: .error, lifecycleGeneration: generation)
                    }
                    throw SynchroError.blocked(existingFailure)
                }
            } else if getSyncStatus() != .localReady {
                throw SynchroError.notStarted
            }

            let recoveredMigration: Bool
            do {
                recoveredMigration = try schemaManager.recoverMigrationIfNeeded(requiringSchemaResetFor: existingFailure) != nil
                try ensureLifecycleActive(generation)
                if existingFailure != nil && getSyncStatus() != .localReady {
                    try transition(to: .localReady, lifecycleGeneration: generation)
                }
            } catch let SynchroError.blocked(failure) {
                try ensureLifecycleActive(generation)
                if getSyncStatus() != .error {
                    try transition(to: .error, lifecycleGeneration: generation)
                }
                throw SynchroError.blocked(failure)
            } catch is CancellationError {
                throw CancellationError()
            } catch {
                try ensureLifecycleActive(generation)
                let failure = blockingFailure(
                    for: error,
                    operation: .schema,
                    fallbackCode: .schemaApplicationFailed,
                    recovery: .retry
                )
                try enterReservedError(failure, generation: generation)
                throw SynchroError.blocked(failure)
            }
            try bindConfiguredClientID()
            try ensureLifecycleActive(generation)
            try await launchReservedStart(
                options: options,
                generation: generation,
                schemaReset: false,
                recoveredMigration: recoveredMigration
            )
        } catch {
            teardownAfterFailedStart(generation)
            throw error
        }
    }

    private func launchReservedStart(
        options: SyncOptions?,
        generation: Int64,
        schemaReset: Bool,
        recoveredMigration: Bool = false
    ) async throws {
        // Clear sync lock in case of prior crash
        try database.writeTransaction { db in
            try SynchroMeta.setSyncLock(db, locked: false)
        }
        try ensureLifecycleActive(generation)

        let startupGate = StartupGate()
        // A fast failure must not terminate this generation before its task is registered.
        let installed = state.withLock { state -> Bool in
            guard state.started,
                  !state.closed,
                  state.lifecycleGeneration == generation else {
                return false
            }
            syncTask = Task { [weak self] in
                guard let self else {
                    await startupGate.succeed()
                    return
                }
                await self.runManagedLoop(
                    startupGate: startupGate,
                    options: options,
                    generation: generation,
                    schemaReset: schemaReset,
                    recoveredMigration: recoveredMigration
                )
            }
            return true
        }
        guard installed else {
            throw SynchroError.notStarted
        }
        try await startupGate.wait()
    }

    private func bindConfiguredClientID() throws {
        try database.writeTransaction { db in
            try SynchroMeta.bindClientIDForNonSeedDatabase(db, clientID: clientID)
        }
    }

    func stop() async {
        await requestLifecycleStop(explicit: true)
    }

    func syncNow() async throws {
        guard let generation = beginCallerOperation() else {
            throw SynchroError.notStarted
        }
        defer { endOperation() }
        try await runSerializedSyncCyclePersistingBackoff(
            lifecycleGeneration: generation
        )
    }

    func shutdown() async {
        let alreadyClosed = state.withLock { state -> Bool in
            if state.closed { return true }
            state.closed = true
            state.explicitlyStopped = true
            state.resumeOnForeground = false
            return false
        }
        guard !alreadyClosed else { return }
        await stop()
        removeNativeLifecycleObservers()
    }

    // MARK: - Callbacks

    func getSyncStatus() -> SyncStatus {
        state.withLock { $0.currentStatus }
    }

    func onStatusChange(_ callback: @escaping @Sendable (SyncStatus) -> Void) -> any Cancellable {
        let id = UUID()
        state.withLock { $0.statusCallbacks[id] = callback }
        return CallbackCancellable { [weak self] in
            _ = self?.state.withLock { $0.statusCallbacks.removeValue(forKey: id) }
        }
    }

    func onEvent(_ callback: @escaping @Sendable (SyncEvent) -> Void) -> any Cancellable {
        let id = UUID()
        state.withLock { $0.eventCallbacks[id] = callback }
        return CallbackCancellable { [weak self] in
            _ = self?.state.withLock { $0.eventCallbacks.removeValue(forKey: id) }
        }
    }

    func getBlockingFailure() throws -> SyncFailure? {
        try loadBlockingFailure()
    }

    func onConflict(_ callback: @escaping @Sendable (ConflictEvent) -> Void) -> any Cancellable {
        let id = UUID()
        state.withLock { $0.conflictCallbacks[id] = callback }
        return CallbackCancellable { [weak self] in
            _ = self?.state.withLock { $0.conflictCallbacks.removeValue(forKey: id) }
        }
    }

    func enterBackground() async {
        let shouldStop = state.withLock { state -> Bool in
            state.backgrounded = true
            let shouldResume = state.started && !state.stopping && !state.closed
            state.resumeOnForeground = shouldResume
            return shouldResume
        }
        guard shouldStop else { return }
        await requestLifecycleStop(explicit: false)
    }

    func enterForeground() async throws {
        let shouldResume = state.withLock { state -> Bool in
            state.backgrounded = false
            guard state.resumeOnForeground,
                  !state.explicitlyStopped,
                  !state.closed else {
                return false
            }
            state.resumeOnForeground = false
            return true
        }
        if shouldResume {
            try await start()
        }
    }

    func retryAfterError() async throws {
        await waitForUnfinishedStop()
        try requireBlockingFailure(allowing: .retry, .none)
        try database.writeTransaction { db in
            try SynchroMeta.clearBlockingFailure(db)
        }
        try transition(to: .localReady)
        try await start()
    }

    func resetSchemaAndStart() async throws {
        await waitForUnfinishedStop()
        let generation = try reserveStart()
        cycleGate.beginGeneration(generation)
        defer { endOperation() }

        do {
            try requireBlockingFailure(allowing: .schemaReset)
            try database.writeTransaction { db in
                try db.execute(sql: "DELETE FROM _synchro_backoff")
            }
            try transition(to: .localReady, lifecycleGeneration: generation)
            try bindConfiguredClientID()
            try ensureLifecycleActive(generation)
            try await launchReservedStart(
                options: nil,
                generation: generation,
                schemaReset: true
            )
        } catch {
            teardownAfterFailedStart(generation)
            throw error
        }
    }

    // MARK: - Sync Loop

    private func syncLoop(generation: Int64) async {
        while !Task.isCancelled {
            do {
                let backoff = try loadPersistedBackoff()
                if let backoff {
                    try await sleep(until: backoff.nextRetryAtMS)
                    try ensureLifecycleActive(generation)
                    let currentBackoff = try loadPersistedBackoff()
                    if currentBackoff == backoff {
                        let resumeStatus = syncStatus(for: backoff.resumeState)
                        let currentStatus = getSyncStatus()
                        if currentStatus == .backoff {
                            try transition(to: resumeStatus, lifecycleGeneration: generation)
                        } else if currentStatus != resumeStatus {
                            throw SynchroError.invalidStateTransition(from: currentStatus, to: resumeStatus)
                        }
                        try await runSerializedSyncCyclePersistingBackoff(
                            resuming: backoff,
                            lifecycleGeneration: generation
                        )
                    } else if currentBackoff == nil {
                        if getSyncStatus() == .backoff {
                            try transition(to: .pushing, lifecycleGeneration: generation)
                        }
                        try await runSerializedSyncCyclePersistingBackoff(lifecycleGeneration: generation)
                    }
                    continue
                }

                let regularIntervalElapsed = try await waitForRegularCycleOrBackoff(
                    generation: generation
                )
                if try loadPersistedBackoff() != nil {
                    continue
                }
                let consumedLiveHint = state.withLock { state -> Bool in
                    guard state.liveHintDirty else { return false }
                    state.liveHintDirty = false
                    return true
                }
                guard regularIntervalElapsed || consumedLiveHint else { continue }
                try await runSerializedSyncCyclePersistingBackoff(lifecycleGeneration: generation)
            } catch is CancellationError {
                return
            } catch is RetryableError {
                // The next iteration resumes the durable operation after its deadline.
            } catch {
                // The cycle handles non-retryable failures at their boundary.
            }
        }
    }

    private func runManagedLoop(
        startupGate: StartupGate,
        options: SyncOptions?,
        generation: Int64,
        schemaReset: Bool,
        recoveredMigration: Bool
    ) async {
        guard beginManagedOperation(generation: generation) else {
            await startupGate.succeed()
            return
        }
        defer { endOperation() }
        let startupCompleted = await runStartupSequence(
            startupGate: startupGate,
            options: options,
            generation: generation,
            schemaReset: schemaReset,
            recoveredMigration: recoveredMigration
        )
        guard startupCompleted else { return }
        await syncLoop(generation: generation)
    }

    private func runStartupSequence(
        startupGate: StartupGate,
        options: SyncOptions?,
        generation: Int64,
        schemaReset: Bool,
        recoveredMigration: Bool
    ) async -> Bool {
        var gateResolved = false
        var deferredCycles = 0
        var connected = false
        var replayConnectBackoff: LocalBackoffRecord?
        var replayCycleBackoff: LocalBackoffRecord?

        do {
            if recoveredMigration {
                try await config.transportObservationCollector?.pauseIfArmed(for: MigrationCheckpoint.committed)
            }
            if let recoveredBackoff = try loadPersistedBackoff() {
                if isFutureDeadline(recoveredBackoff) {
                    emitBackoffEvent(recoveredBackoff)
                    await startupGate.succeed()
                    gateResolved = true
                }
                try await sleep(until: recoveredBackoff.nextRetryAtMS)
                let currentRecovered = try loadPersistedBackoff()
                if currentRecovered == recoveredBackoff {
                    if recoveredBackoff.resumeState == .connecting {
                        replayConnectBackoff = recoveredBackoff
                    } else {
                        replayCycleBackoff = recoveredBackoff
                    }
                }
            }
            try transition(to: .connecting, lifecycleGeneration: generation)
        } catch is CancellationError {
            if !gateResolved {
                await startupGate.fail(CancellationError())
            }
            return false
        } catch {
            handleSyncError(error)
            await startupGate.fail(error)
            return false
        }

        while !Task.isCancelled {
            do {
                if !connected {
                    let connectResult: ConnectOperationResult
                    if let storedBackoff = replayConnectBackoff {
                        connectResult = try await reconnectUsingBackoff(storedBackoff)
                        replayConnectBackoff = nil
                    } else {
                        connectResult = try await connect(schemaReset: schemaReset)
                    }
                    try ensureLifecycleActive(generation)
                    try await installConnectedState(
                        connectResult.response,
                        completedConnectRequestBody: connectResult.requestBody,
                        serverCapabilities: connectResult.serverCapabilities,
                        lifecycleGeneration: generation
                    )
                    connected = true
                }

                try ensureLifecycleActive(generation)
                // Connect can retire superseded work, so resume only the durable record that remains.
                try await runSerializedSyncCycle(
                    resuming: replayCycleBackoff == nil ? nil : try loadPersistedBackoff(),
                    lifecycleGeneration: generation
                )
                replayCycleBackoff = nil
                startPendingObserver(generation: generation)
                maybeStartLiveEvents(generation: generation)

                if !gateResolved {
                    await startupGate.succeed()
                }
                options?.initialSyncCompleted?()
                return true
            } catch let error as RetryableError {
                do {
                    guard !Task.isCancelled, isLifecycleActive(generation) else {
                        if !gateResolved {
                            await startupGate.fail(CancellationError())
                        }
                        return false
                    }
                    let alreadyPersisted = getSyncStatus() == .backoff
                    let backoff: LocalBackoffRecord
                    if alreadyPersisted, let current = try currentBackoff(for: error) {
                        backoff = current
                    } else {
                        backoff = try persistBackoff(error)
                    }
                    if !alreadyPersisted {
                        try transition(to: .backoff, lifecycleGeneration: generation)
                    }
                    emitBackoffEvent(backoff)
                    // A sealed push that could not be delivered is durable work
                    // the caller must observe, so the arming call completes and
                    // the durable deadline owns that retry. Capture lag after an
                    // accepted push clears on its own, so the arming call waits
                    // for the interrupted cycle within the retry budget.
                    deferredCycles += 1
                    if !gateResolved,
                       backoff.resumeState == .pushing || deferredCycles > config.maxRetryAttempts {
                        await startupGate.succeed()
                        gateResolved = true
                    }
                    try await sleep(until: backoff.nextRetryAtMS)
                    let currentBackoff = try loadPersistedBackoff()
                    if currentBackoff == backoff {
                        try transition(
                            to: syncStatus(for: backoff.resumeState),
                            lifecycleGeneration: generation
                        )
                        if backoff.resumeState == .connecting {
                            connected = false
                            replayConnectBackoff = backoff
                        } else {
                            replayCycleBackoff = backoff
                        }
                    } else {
                        try transition(
                            to: connected ? .pushing : .connecting,
                            lifecycleGeneration: generation
                        )
                    }
                } catch {
                    if !Task.isCancelled {
                        handleSyncError(error)
                    }
                    return false
                }
            } catch is CancellationError {
                if !gateResolved {
                    await startupGate.fail(CancellationError())
                }
                return false
            } catch {
                handleSyncError(error)
                if gateResolved {
                    finishStartupFailure(generation)
                } else {
                    await startupGate.fail(error)
                }
                return false
            }
        }

        if !gateResolved {
            await startupGate.succeed()
        }
        return false
    }

    // MARK: - Retry

    private func runSerializedSyncCyclePersistingBackoff(
        resuming backoff: LocalBackoffRecord? = nil,
        lifecycleGeneration requestedGeneration: Int64? = nil
    ) async throws {
        try await runSerializedCycle(lifecycleGeneration: requestedGeneration) { [weak self] generation in
            guard let self else { return }
            if backoff == nil, self.getSyncStatus() == .backoff {
                return
            }
            do {
                try await self.runSingleSyncCycle(
                    resuming: backoff,
                    lifecycleGeneration: generation
                )
            } catch let error as RetryableError {
                try self.ensureLifecycleActive(generation)
                let alreadyPersisted = self.getSyncStatus() == .backoff
                let persistedBackoff: LocalBackoffRecord
                let persistedNewBackoff: Bool
                if alreadyPersisted, let current = try self.currentBackoff(for: error) {
                    persistedBackoff = current
                    persistedNewBackoff = false
                } else {
                    persistedBackoff = try self.persistBackoff(error)
                    persistedNewBackoff = true
                }
                if !alreadyPersisted {
                    try self.transition(to: .backoff, lifecycleGeneration: generation)
                }
                if persistedNewBackoff {
                    self.wakeManagedScheduler(generation: generation)
                }
                self.emitBackoffEvent(persistedBackoff)
                throw error
            } catch {
                self.handleSyncError(error)
                throw error
            }
        }
    }

    /// Runs one sync cycle attempt through the cycle gate. The managed
    /// lifecycle uses this because its own backoff handler owns retry
    /// scheduling, and a second retry policy would consume the failure
    /// before that handler observes it.
    private func runSerializedSyncCycle(
        resuming backoff: LocalBackoffRecord? = nil,
        lifecycleGeneration requestedGeneration: Int64? = nil
    ) async throws {
        try await runSerializedCycle(lifecycleGeneration: requestedGeneration) { [weak self] generation in
            guard let self else { return }
            try await self.runSingleSyncCycle(
                resuming: backoff,
                lifecycleGeneration: generation
            )
        }
    }

    private func runSerializedCycle(
        lifecycleGeneration requestedGeneration: Int64?,
        _ operation: @escaping @Sendable (Int64) async throws -> Void
    ) async throws {
        let generation = requestedGeneration ?? state.withLock { $0.lifecycleGeneration }
        let cycleTask = try cycleGate.enqueue(generation: generation) {
            try await operation(generation)
        }
        try await withTaskCancellationHandler {
            try await cycleTask.value
        } onCancel: {
            cycleTask.cancel()
        }
    }

    /// Runs one sync cycle attempt. A renewed binding replaces the attempt in
    /// place because the interrupted work has not reached the server yet.
    private func runSingleSyncCycle(
        resuming initialBackoff: LocalBackoffRecord?,
        lifecycleGeneration: Int64
    ) async throws {
        var backoff = initialBackoff
        while true {
            do {
                if let resumeBackoff = backoff {
                    let resumeStatus = syncStatus(for: resumeBackoff.resumeState)
                    let currentStatus = getSyncStatus()
                    if currentStatus == .ready {
                        try transition(
                            to: resumeStatus,
                            lifecycleGeneration: lifecycleGeneration
                        )
                    } else if currentStatus != resumeStatus {
                        throw SynchroError.invalidStateTransition(
                            from: currentStatus,
                            to: resumeStatus
                        )
                    }
                    try await resumeDurableWork(
                        resumeBackoff,
                        lifecycleGeneration: lifecycleGeneration
                    )
                } else {
                    try await runSyncCycle(lifecycleGeneration: lifecycleGeneration)
                }
                return
            } catch is BindingRenewalError {
                try await reconnectAfterBindingRenewal(lifecycleGeneration: lifecycleGeneration)
                backoff = nil
            }
        }
    }

    private func retryDelay(attempt: Int, serverRetryAfter: TimeInterval?) -> TimeInterval {
        // Exponential backoff: 1s, 2s, 4s, 8s, 16s cap
        let base = min(pow(2.0, Double(min(max(attempt - 1, 0), 4))), 16.0)
        // Add jitter: 0-50% of base
        let jitter = Double.random(in: 0...(base * 0.5))
        let exponentialDeadline = base + jitter
        let serverMinimum = serverRetryAfter.flatMap { delay in
            delay.isFinite && delay >= 0 ? delay : nil
        } ?? 0
        return max(exponentialDeadline, serverMinimum)
    }

    private func loadPersistedBackoff() throws -> LocalBackoffRecord? {
        try database.readTransaction { db in
            try SynchroMeta.getBackoffRecord(db)
        }
    }

    private func isFutureDeadline(_ backoff: LocalBackoffRecord) -> Bool {
        backoff.nextRetryAtMS > currentTimeMS()
    }

    private func currentBackoff(for error: RetryableError) throws -> LocalBackoffRecord? {
        try database.readTransaction { db in
            guard let backoff = try SynchroMeta.getBackoffRecord(db),
                  backoff.resumeState == error.resumeState,
                  backoff.workIdentity == error.workIdentity else {
                return nil
            }
            return backoff
        }
    }

    private func persistBackoff(_ error: RetryableError) throws -> LocalBackoffRecord {
        try database.writeTransaction { db in
            let current = try SynchroMeta.getBackoffRecord(db)
            let attemptCount: Int64
            if let current,
               current.resumeState == error.resumeState,
               current.workIdentity == error.workIdentity {
                attemptCount = current.attemptCount == Int64.max
                    ? Int64.max
                    : current.attemptCount + 1
            } else {
                attemptCount = 1
            }
            let delay = retryDelay(
                attempt: Int(min(attemptCount, Int64(Int.max))),
                serverRetryAfter: error.retryAfter
            )
            let record = LocalBackoffRecord(
                resumeState: error.resumeState,
                workIdentity: error.workIdentity,
                retryClassification: error.classification,
                attemptCount: attemptCount,
                nextRetryAtMS: retryDeadline(after: delay)
            )
            try SynchroMeta.upsertBackoffRecord(db, record: record)
            return record
        }
    }

    private func retryDeadline(after delay: TimeInterval) -> Int64 {
        RetryTiming.deadline(nowMS: currentTimeMS(), delaySeconds: delay)
    }

    private func retryDate(for backoff: LocalBackoffRecord) -> Date {
        Date(timeIntervalSince1970: TimeInterval(backoff.nextRetryAtMS) / 1_000)
    }

    private func sleep(until deadlineMS: Int64) async throws {
        while true {
            let remaining = RetryTiming.nanosecondsUntil(
                nowMS: currentTimeMS(),
                deadlineMS: deadlineMS
            )
            guard remaining > 0 else { return }
            try await Task.sleep(
                nanoseconds: min(remaining, RetryTiming.maximumSleepChunkNanoseconds)
            )
        }
    }

    private func waitForRegularCycleOrBackoff(generation: Int64) async throws -> Bool {
        if state.withLock({ $0.liveHintDirty }) {
            return false
        }
        let waitID = UUID()
        let liveConnected = state.withLock { $0.liveStreamConnected }
        let effectiveInterval: TimeInterval
        if liveConnected && config.liveSafetyPollInterval > 0 {
            effectiveInterval = config.liveSafetyPollInterval * Double.random(in: 0.8...1.2)
        } else {
            effectiveInterval = config.syncInterval
        }
        let intervalNanoseconds: UInt64 = effectiveInterval > 0
            ? max(UInt64(effectiveInterval * 1_000_000_000), UInt64(1))
            : 0
        let idleTask = Task<Bool, Never> {
            do {
                while intervalNanoseconds == 0 {
                    try await Task.sleep(nanoseconds: RetryTiming.maximumSleepChunkNanoseconds)
                }
                try await Task.sleep(nanoseconds: intervalNanoseconds)
                return true
            } catch {
                return false
            }
        }
        let installation = state.withLock { state -> (installed: Bool, liveHintPending: Bool, previousTask: Task<Bool, Never>?) in
            guard state.started,
                  !state.stopping,
                  !state.backgrounded,
                  !state.closed,
                  state.lifecycleGeneration == generation else {
                return (false, false, nil)
            }
            if state.liveHintDirty {
                return (false, true, nil)
            }
            let previousTask = schedulerIdleWait?.task
            schedulerIdleWait = SchedulerIdleWait(
                id: waitID,
                generation: generation,
                task: idleTask
            )
            return (true, false, previousTask)
        }
        if installation.liveHintPending {
            idleTask.cancel()
            return false
        }
        guard installation.installed else {
            idleTask.cancel()
            throw CancellationError()
        }
        installation.previousTask?.cancel()
        defer {
            idleTask.cancel()
            state.withLock { _ in
                guard schedulerIdleWait?.id == waitID,
                      schedulerIdleWait?.generation == generation else { return }
                schedulerIdleWait = nil
            }
        }

        if try loadPersistedBackoff() != nil {
            idleTask.cancel()
        }
        let intervalElapsed = await withTaskCancellationHandler {
            await idleTask.value
        } onCancel: {
            idleTask.cancel()
        }
        try ensureLifecycleActive(generation)
        return intervalElapsed
    }

    private func wakeManagedScheduler(generation: Int64) {
        let idleTask = state.withLock { state -> Task<Bool, Never>? in
            guard state.started,
                  !state.stopping,
                  !state.backgrounded,
                  !state.closed,
                  state.lifecycleGeneration == generation,
                  schedulerIdleWait?.generation == generation else {
                return nil
            }
            return schedulerIdleWait?.task
        }
        idleTask?.cancel()
    }

    private func currentTimeMS() -> Int64 {
        Int64((Date().timeIntervalSince1970 * 1_000).rounded(.down))
    }

    private func decodeBackoffRequest<T: Decodable>(_ type: T.Type, body: Data) throws -> T {
        do {
            try Integrity.validateCanonicalWireJSON(body)
            return try decoder.decode(type, from: body)
        } catch {
            throw SynchroError.invalidResponse(message: "durable retry request identity is invalid")
        }
    }

    private func exactRequestJSON(_ body: Data) throws -> String {
        try Integrity.validateCanonicalWireJSON(body)
        guard let requestJSON = String(data: body, encoding: .utf8), !requestJSON.isEmpty else {
            throw SynchroError.invalidResponse(message: "request identity is not UTF-8 JSON")
        }
        return requestJSON
    }

    private func reconnectUsingBackoff(_ backoff: LocalBackoffRecord) async throws -> ConnectOperationResult {
        guard backoff.resumeState == .connecting else {
            throw SynchroError.invalidResponse(message: "durable retry does not identify a connect request")
        }
        try pullProcessor.prepareSeedReceiptsForConnect()
        let requestBody = Data(backoff.workIdentity.utf8)
        let request = try decodeBackoffRequest(ConnectRequest.self, body: requestBody)
        guard request.clientID == clientID else {
            throw SynchroError.invalidResponse(message: "durable connect retry identity targets another client")
        }
        let httpResult: (response: ConnectResponse, serverCapabilities: Set<String>?)
        do {
            httpResult = try await httpClient.connectWithCapabilities(request: request, requestBody: requestBody)
        } catch let error as SynchroError {
            handleConnectRejection(error, request: request, requestJSON: backoff.workIdentity)
            throw error
        }
        return ConnectOperationResult(
            response: httpResult.response,
            requestBody: requestBody,
            serverCapabilities: httpResult.serverCapabilities
        )
    }

    private func resumeDurableWork(
        _ backoff: LocalBackoffRecord,
        lifecycleGeneration: Int64
    ) async throws {
        switch backoff.resumeState {
        case .connecting:
            let connectResult = try await reconnectUsingBackoff(backoff)
            try await installConnectedState(
                connectResult.response,
                completedConnectRequestBody: connectResult.requestBody,
                serverCapabilities: connectResult.serverCapabilities,
                lifecycleGeneration: lifecycleGeneration
            )
            try await runSyncCycle(lifecycleGeneration: lifecycleGeneration)

        case .pushing:
            try await runPush(
                expectedBatchID: backoff.workIdentity,
                lifecycleGeneration: lifecycleGeneration
            )
            try transition(to: .ready, lifecycleGeneration: lifecycleGeneration)
            try await runSyncCycle(lifecycleGeneration: lifecycleGeneration)

        case .pulling:
            try await runPullLoop(
                replayRequestBody: Data(backoff.workIdentity.utf8),
                lifecycleGeneration: lifecycleGeneration
            )
            if getSyncStatus() == .rebuilding {
                try schemaManager.finishAppliedMigrationIfPossible()
            }
            try transition(to: .ready, lifecycleGeneration: lifecycleGeneration)
            // The replayed pull completed the incremental step. The cycle
            // continues only for work that must precede another pull.
            if try changeTracker.hasPendingChanges() || !(try scopeIDsNeedingRebuild()).isEmpty {
                try await runSyncCycle(lifecycleGeneration: lifecycleGeneration)
            }

        case .rebuilding:
            let requestBody = Data(backoff.workIdentity.utf8)
            let request = try decodeBackoffRequest(RebuildRequest.self, body: requestBody)
            try await rebuildScope(scopeID: request.scope, replayRequestBody: requestBody)
            try schemaManager.finishAppliedMigrationIfPossible()
            try transition(to: .ready, lifecycleGeneration: lifecycleGeneration)
            try await runSyncCycle(lifecycleGeneration: lifecycleGeneration)
        }
    }

    private func runSyncCycle(lifecycleGeneration: Int64) async throws {
        try ensureLifecycleActive(lifecycleGeneration)
        guard getSyncStatus() == .ready else {
            throw SynchroError.invalidStateTransition(from: getSyncStatus(), to: .pushing)
        }

        if try changeTracker.hasPendingChanges() {
            try transition(to: .pushing, lifecycleGeneration: lifecycleGeneration)
            try await runPush(lifecycleGeneration: lifecycleGeneration)
            try transition(to: .ready, lifecycleGeneration: lifecycleGeneration)
        }

        if !(try scopeIDsNeedingRebuild()).isEmpty {
            try transition(to: .rebuilding, lifecycleGeneration: lifecycleGeneration)
            try await rebuildAssignedScopesNeedingCursor()
            try schemaManager.finishAppliedMigrationIfPossible()
            try transition(to: .ready, lifecycleGeneration: lifecycleGeneration)
        }

        try transition(to: .pulling, lifecycleGeneration: lifecycleGeneration)
        try await runPullLoop(lifecycleGeneration: lifecycleGeneration)
        if getSyncStatus() == .rebuilding {
            try schemaManager.finishAppliedMigrationIfPossible()
            maybeCompactIdleHistory()
            try transition(to: .ready, lifecycleGeneration: lifecycleGeneration)
        } else {
            maybeCompactIdleHistory()
            try transition(to: .ready, lifecycleGeneration: lifecycleGeneration)
        }
    }

    private func maybeCompactIdleHistory() {
        let nowMS = Int64(Date().timeIntervalSince1970 * 1000)
        let shouldRun = state.withLock { state -> Bool in
            guard nowMS - state.lastCompactionAtMS >= Self.compactionMinIntervalMS else {
                return false
            }
            state.lastCompactionAtMS = nowMS
            return true
        }
        guard shouldRun else { return }
        _ = try? database.writeTransaction { db in
            try LedgerCompactor.compactEligibleHistory(db)
        }
    }

    // MARK: - Push

    private func runPush(
        expectedBatchID: String? = nil,
        lifecycleGeneration: Int64
    ) async throws {
        if try pushProcessor.hasRenewalRequiredBatches() {
            try await reconnectAfterBindingRenewal(lifecycleGeneration: lifecycleGeneration)
        }
        var hasMore = true
        var expectedBatchID = expectedBatchID
        while hasMore {
            let outcome: PushProcessor.PushOutcome?
            do {
                outcome = try await pushProcessor.processPush(
                    httpClient: httpClient,
                    clientID: clientID,
                    clientGeneration: clientGeneration,
                    schemaVersion: schemaVersion,
                    schemaHash: schemaHash,
                    syncedTables: syncedTables,
                    batchSize: config.pushBatchSize,
                    expectedBatchID: expectedBatchID,
                    configuredServerCapabilities: config.serverCapabilities
                )
            } catch is BindingRenewalError {
                try await reconnectAfterBindingRenewal(lifecycleGeneration: lifecycleGeneration)
                try transition(to: .pushing, lifecycleGeneration: lifecycleGeneration)
                expectedBatchID = nil
                continue
            }

            if let outcome {
                for accepted in outcome.response.accepted {
                    emitEvent(.mutationAccepted(SyncMutationEvent(
                        mutationID: accepted.mutationID,
                        tableID: accepted.table,
                        status: accepted.status,
                        rejectionCode: nil
                    )))
                }
                for rejected in outcome.response.rejected {
                    emitEvent(.mutationRejected(SyncMutationEvent(
                        mutationID: rejected.mutationID,
                        tableID: rejected.table,
                        status: rejected.status,
                        rejectionCode: rejected.code
                    )))
                }
                for conflict in outcome.conflicts {
                    fireConflict(conflict)
                }
                hasMore = try changeTracker.hasPendingChanges()
                if hasMore {
                    try transition(to: .pushing, lifecycleGeneration: lifecycleGeneration)
                }
                expectedBatchID = nil
            } else {
                hasMore = false
            }
        }
    }

    // MARK: - Pull

    private func runPullLoop(
        replayRequestBody: Data? = nil,
        lifecycleGeneration: Int64
    ) async throws {
        var hasMore = true
        var scopesToRebuild = Set<String>()
        var scopeSetVersion = try database.readTransaction { db in
            try SynchroMeta.getInt64(db, key: .scopeSetVersion)
        }
        var replayRequestBody = replayRequestBody

        while hasMore {
            let (scopes, scopeGenerations): ([String: ScopeCursorRef], [String: Int64]) = try database.readTransaction { db in
                let all = try SynchroMeta.getAllScopes(db)
                var refs: [String: ScopeCursorRef] = [:]
                var gens: [String: Int64] = [:]
                for scope in all {
                    refs[scope.scopeID] = ScopeCursorRef(cursor: scope.cursor)
                    gens[scope.scopeID] = scope.generation
                }
                return (refs, gens)
            }

            let request: PullRequest
            if let replayRequestBody {
                let replayRequest = try decodeBackoffRequest(PullRequest.self, body: replayRequestBody)
                guard isCurrentPullRequest(
                    replayRequest,
                    clientGeneration: clientGeneration,
                    schema: SchemaRef(version: schemaVersion, hash: schemaHash),
                    scopeSetVersion: scopeSetVersion,
                    scopes: scopes
                ) else {
                    throw SynchroError.invalidResponse(message: "durable pull retry identity does not match local state")
                }
                request = replayRequest
            } else {
                request = PullRequest(
                    clientID: clientID,
                    clientGeneration: clientGeneration,
                    schema: SchemaRef(version: schemaVersion, hash: schemaHash),
                    scopeSetVersion: scopeSetVersion,
                    scopes: scopes,
                    limit: config.pullPageSize
                )
            }

            let requestBody: Data
            if let replayRequestBody {
                requestBody = replayRequestBody
            } else {
                requestBody = try httpClient.pullRequestBody(request)
            }
            let requestJSON = try exactRequestJSON(requestBody)
            let response = try await httpClient.pull(request: request, requestBody: requestBody)
            try response.validate(
                activeScopes: Set(scopes.keys),
                requestScopeSetVersion: request.scopeSetVersion
            )

            try pullProcessor.applyScopeChanges(
                changes: response.changes,
                syncedTables: syncedTables,
                scopeCursors: response.scopeCursors,
                checksums: response.checksums,
                schemaHash: schemaHash,
                scopeUpdates: response.scopeUpdates,
                scopeSetVersion: response.scopeSetVersion,
                rebuildScopes: Set(response.rebuild),
                completedPullRequestJSON: requestJSON,
                expectedScopeGenerations: scopeGenerations
            )
            scopesToRebuild.formUnion(response.rebuild)
            scopeSetVersion = response.scopeSetVersion

            hasMore = response.hasMore
            if hasMore {
                try transition(to: .pulling, lifecycleGeneration: lifecycleGeneration)
            }
            replayRequestBody = nil
        }

        let knownScopeIDs = Set(try database.readTransaction { db in
            try SynchroMeta.getAllScopes(db).map(\.scopeID)
        })
        let missingCursorScopes = try scopeIDsNeedingRebuild()

        let rebuilds = scopesToRebuild.union(missingCursorScopes).filter(knownScopeIDs.contains)
        if !rebuilds.isEmpty {
            try transition(to: .rebuilding, lifecycleGeneration: lifecycleGeneration)
        }
        for scopeID in rebuilds.sorted(by: utf8Less) {
            try await rebuildScope(scopeID: scopeID)
        }
    }

    // MARK: - Scope Rebuild

    private func rebuildScope(scopeID: String, replayRequestBody: Data? = nil) async throws {
        var attempt = try pullProcessor.beginScopeRebuild(
            scopeID: scopeID,
            clientGeneration: clientGeneration,
            schemaVersion: schemaVersion,
            schemaHash: schemaHash,
            pageLimit: config.pullPageSize,
            syncedTables: syncedTables
        )
        emitEvent(.rebuildRequested(SyncRebuildEvent(
            scopeID: scopeID,
            rebuildID: attempt.rebuildID
        )))
        var replayRequestBody = replayRequestBody

        while true {
            let request: RebuildRequest
            if let replayRequestBody {
                let replayRequest = try decodeBackoffRequest(RebuildRequest.self, body: replayRequestBody)
                guard replayRequest.clientID == clientID,
                      replayRequest.clientGeneration == attempt.clientGeneration,
                      replayRequest.schema == SchemaRef(version: attempt.schemaVersion, hash: attempt.schemaHash),
                      replayRequest.scope == scopeID,
                      replayRequest.rebuildID == attempt.rebuildID,
                      replayRequest.cursor == attempt.cursor,
                      replayRequest.limit == attempt.pageLimit else {
                    throw SynchroError.invalidResponse(message: "durable rebuild retry identity does not match local state")
                }
                request = replayRequest
            } else {
                request = RebuildRequest(
                    clientID: clientID,
                    clientGeneration: attempt.clientGeneration,
                    schema: SchemaRef(version: attempt.schemaVersion, hash: attempt.schemaHash),
                    scope: scopeID,
                    rebuildID: attempt.rebuildID,
                    cursor: attempt.cursor,
                    limit: attempt.pageLimit
                )
            }
            let requestBody: Data
            if let replayRequestBody {
                requestBody = replayRequestBody
            } else {
                requestBody = try httpClient.rebuildRequestBody(request)
            }

            do {
                let result = try await httpClient.rebuildWithBody(
                    request: request,
                    requestBody: requestBody
                )
                let response = result.response
                attempt = try pullProcessor.applyScopeRebuildPage(
                    attempt: attempt,
                    request: request,
                    requestBody: result.requestBody,
                    response: response,
                    responseBody: result.responseBody,
                    syncedTables: syncedTables
                )
                replayRequestBody = nil

                if response.hasMore {
                    try transition(to: .rebuilding)
                    continue
                }

                emitEvent(.rebuildCompleted(SyncRebuildEvent(
                    scopeID: scopeID,
                    rebuildID: attempt.rebuildID
                )))
                return
            } catch is ScopeChecksumMismatchError {
                guard let restarted = try await handleBoundedRebuildRestart(
                    scopeID: scopeID,
                    failureKind: "checksum_mismatch",
                    currentProgressCursor: attempt.cursor
                ) else {
                    return
                }
                attempt = restarted
                replayRequestBody = nil
            } catch let error as RebuildRestartRequiredError {
                guard error.scopeID == scopeID else {
                    throw SynchroError.invalidResponse(message: "rebuild restart response targets an unexpected scope")
                }
                guard let restarted = try await handleBoundedRebuildRestart(
                    scopeID: scopeID,
                    failureKind: "rebuild_restart_required",
                    currentProgressCursor: attempt.cursor
                ) else {
                    return
                }
                attempt = restarted
                replayRequestBody = nil
            } catch let error as SynchroError {
                let isInvalidRequest: Bool
                switch error {
                case .protocolError(status: 400, code: .invalidRequest, _),
                     .serverError(status: 400, _):
                    isInvalidRequest = true
                default:
                    isInvalidRequest = false
                }
                if isInvalidRequest, attempt.cursor == nil {
                    let removed = try await reconcileRevokedScopeDuringRebuild(scopeID: scopeID)
                    if removed {
                        return
                    }
                }
                throw error
            }
        }
    }

    private func reconcileRevokedScopeDuringRebuild(scopeID: String) async throws -> Bool {
        let localState: (scopeSetVersion: Int64, scopes: [String: ScopeCursorRef], scopeGenerations: [String: Int64]) = try database.readTransaction { db in
            let all = try SynchroMeta.getAllScopes(db)
            var refs: [String: ScopeCursorRef] = [:]
            var gens: [String: Int64] = [:]
            for scope in all {
                refs[scope.scopeID] = ScopeCursorRef(cursor: scope.cursor)
                gens[scope.scopeID] = scope.generation
            }
            return (
                scopeSetVersion: try SynchroMeta.getInt64(db, key: .scopeSetVersion),
                scopes: refs,
                scopeGenerations: gens
            )
        }
        guard localState.scopes[scopeID] != nil else {
            return true
        }
        let request = PullRequest(
            clientID: clientID,
            clientGeneration: clientGeneration,
            schema: SchemaRef(version: schemaVersion, hash: schemaHash),
            scopeSetVersion: localState.scopeSetVersion,
            scopes: localState.scopes,
            limit: config.pullPageSize
        )
        let requestBody = try httpClient.pullRequestBody(request)
        let requestJSON = try exactRequestJSON(requestBody)
        let response = try await httpClient.pull(request: request, requestBody: requestBody)
        try response.validate(
            activeScopes: Set(localState.scopes.keys),
            requestScopeSetVersion: request.scopeSetVersion
        )
        try pullProcessor.applyScopeChanges(
            changes: response.changes,
            syncedTables: syncedTables,
            scopeCursors: response.scopeCursors,
            checksums: response.checksums,
            schemaHash: schemaHash,
            scopeUpdates: response.scopeUpdates,
            scopeSetVersion: response.scopeSetVersion,
            rebuildScopes: Set(response.rebuild),
            completedPullRequestJSON: requestJSON,
            expectedScopeGenerations: localState.scopeGenerations
        )
        return try database.readTransaction { db in
            try SynchroMeta.getScope(db, scopeID: scopeID) == nil
        }
    }

    private func handleBoundedRebuildRestart(
        scopeID: String,
        failureKind: String,
        currentProgressCursor: String?
    ) async throws -> LocalRebuildAttempt? {
        let nowMS = currentTimeMS()
        let retryState: LocalScopeRetryState = try database.writeTransaction { db in
            let previous = try SynchroMeta.getScopeRetryState(db, scopeID: scopeID)
            let consecutive = (previous?.consecutiveRestarts ?? 0) + 1
            let delayMS = Int64(min(250.0 * pow(2.0, Double(max(consecutive - 1, 0))), 16_000.0))
            let next = LocalScopeRetryState(
                scopeID: scopeID,
                failureKind: failureKind,
                consecutiveRestarts: consecutive,
                nextRetryAtMS: max(nowMS + delayMS, previous?.nextRetryAtMS ?? 0),
                lastProgressCursor: currentProgressCursor ?? previous?.lastProgressCursor
            )
            try SynchroMeta.upsertScopeRetryState(db, next)
            return next
        }
        if retryState.consecutiveRestarts > Self.maxConsecutiveRebuildRestarts {
            throw SynchroError.invalidResponse(
                message: "scope \(scopeID) exceeded bounded rebuild restart limit after \(failureKind)"
            )
        }
        if retryState.consecutiveRestarts >= 2 {
            do {
                if try await reconcileRevokedScopeDuringRebuild(scopeID: scopeID) {
                    return nil
                }
            } catch is CancellationError {
                throw CancellationError()
            } catch {
                // Fall through to bounded rebuild restart when reconciliation itself fails.
            }
        }
        try await sleep(until: retryState.nextRetryAtMS)
        return try restartScopeRebuild(scopeID: scopeID)
    }

    private func restartScopeRebuild(scopeID: String) throws -> LocalRebuildAttempt {
        try pullProcessor.restartScopeRebuild(
            scopeID: scopeID,
            clientGeneration: clientGeneration,
            schemaVersion: schemaVersion,
            schemaHash: schemaHash,
            pageLimit: config.pullPageSize,
            syncedTables: syncedTables
        )
    }

    // MARK: - Bootstrap

    private func isDefinitiveConnectRejection(_ error: SynchroError) -> Bool {
        switch error {
        case .protocolError(let status, _, _), .serverError(let status, _):
            return status == 400 || status == 409 || status == 422
        default:
            return false
        }
    }

    private func isAttemptIDUnsupportedRejection(_ error: SynchroError, request: ConnectRequest) -> Bool {
        guard request.attemptID != nil else { return false }
        switch error {
        case .protocolError(let status, _, let message), .serverError(let status, let message):
            return status == 400 && message.lowercased().contains("attempt_id")
        default:
            return false
        }
    }

    private func handleConnectRejection(_ error: SynchroError, request: ConnectRequest, requestJSON: String) {
        guard isDefinitiveConnectRejection(error) else { return }
        let attemptIDUnsupported = isAttemptIDUnsupportedRejection(error, request: request)
        try? database.writeTransaction { db in
            try SynchroMeta.clearMatchingOutstandingConnectAttempt(db, requestJSON: requestJSON)
            try SynchroMeta.clearMatchingBackoffRecord(
                db,
                resumeState: .connecting,
                workIdentity: requestJSON
            )
            if attemptIDUnsupported {
                try SynchroMeta.setServerCapabilities(db, capabilities: [])
            }
        }
    }

    private func connect(schemaReset: Bool = false) async throws -> ConnectOperationResult {
        try pullProcessor.prepareSeedReceiptsForConnect()
        let prepared: (request: ConnectRequest, requestBody: Data, requestJSON: String) = try database.writeTransaction { db in
            let seedReceipts = try SynchroMeta.getSeedReceipts(db)
            let version = try SynchroMeta.getInt64(db, key: .schemaVersion)
            let hash = try SynchroMeta.get(db, key: .schemaHash) ?? ""
            let generation = try SynchroMeta.getInt64(db, key: .clientGeneration)
            let currentGeneration: Int64? = generation > 0 ? generation : nil
            let currentSchema = SchemaRef(version: version, hash: hash)
            let scopeSetVersion = try SynchroMeta.getInt64(db, key: .scopeSetVersion)
            let knownScopes = Dictionary(
                uniqueKeysWithValues: try SynchroMeta.getAllScopes(db).map { scope in
                    (scope.scopeID, ScopeCursorRef(cursor: scope.cursor))
                }
            )
            if let savedJSON = try SynchroMeta.getOutstandingConnectAttempt(db) {
                let savedData = Data(savedJSON.utf8)
                if let savedRequest = try? decodeBackoffRequest(ConnectRequest.self, body: savedData),
                   savedRequest.clientID == clientID,
                   savedRequest.clientGeneration == currentGeneration,
                   (savedRequest.schemaReset == true) == schemaReset {
                    return (savedRequest, savedData, savedJSON)
                }
                try SynchroMeta.clearOutstandingConnectAttempt(db)
            }

            let effectiveCapabilities = try SynchroMeta.effectiveServerCapabilities(
                db,
                configuredServerCapabilities: config.serverCapabilities
            )
            let supportsAttemptID = effectiveCapabilities.map { $0.contains("connect_attempt_id") } ?? true

            let request = ConnectRequest(
                clientID: clientID,
                clientGeneration: currentGeneration,
                platform: config.platform,
                appVersion: config.appVersion,
                protocolVersion: 3,
                schemaReset: schemaReset ? true : nil,
                schema: currentSchema,
                scopeSetVersion: scopeSetVersion,
                knownScopes: knownScopes,
                seedReceipts: seedReceipts.isEmpty ? nil : seedReceipts,
                attemptID: supportsAttemptID ? UUID().uuidString.lowercased() : nil
            )
            let requestBody = try httpClient.connectRequestBody(request)
            let requestJSON = try exactRequestJSON(requestBody)
            try SynchroMeta.saveOutstandingConnectAttempt(db, requestJSON: requestJSON)
            return (request, requestBody, requestJSON)
        }

        let httpResult: (response: ConnectResponse, serverCapabilities: Set<String>?)
        do {
            httpResult = try await httpClient.connectWithCapabilities(
                request: prepared.request,
                requestBody: prepared.requestBody
            )
        } catch let error as SynchroError {
            handleConnectRejection(error, request: prepared.request, requestJSON: prepared.requestJSON)
            throw error
        }
        return ConnectOperationResult(
            response: httpResult.response,
            requestBody: prepared.requestBody,
            serverCapabilities: httpResult.serverCapabilities
        )
    }

    func installConnectedState(
        _ response: ConnectResponse,
        completedConnectRequestBody: Data? = nil,
        serverCapabilities: Set<String>? = nil,
        requiringChangeFrom oldBinding: (generation: Int64, schema: SchemaRef)? = nil,
        lifecycleGeneration expectedLifecycleGeneration: Int64? = nil
    ) async throws {
        if response.schema.action == .unsupported {
            guard let reason = response.schema.reason else {
                throw SynchroError.invalidResponse(message: "unsupported schema action has no reason")
            }
            let completedConnectRequestJSON = try completedConnectRequestBody.map(exactRequestJSON)
            try database.writeTransaction { db in
                let existingGeneration = try SynchroMeta.getInt64(db, key: .clientGeneration)
                if existingGeneration > response.clientGeneration {
                    throw SynchroError.invalidResponse(message: "unsupported schema response regresses client generation")
                }
                try SynchroMeta.setInt64(db, key: .clientGeneration, value: response.clientGeneration)
                for receiptScopeID in try SynchroMeta.getSeedReceipts(db).keys {
                    try SynchroMeta.deleteSeedReceipt(db, scopeID: receiptScopeID)
                }
                for removedScopeID in response.scopes.remove {
                    try SynchroMeta.deleteScope(db, scopeID: removedScopeID)
                }
                if let serverCapabilities {
                    try SynchroMeta.setServerCapabilities(db, capabilities: serverCapabilities)
                } else if completedConnectRequestJSON != nil {
                    try SynchroMeta.clearServerCapabilities(db)
                }
                if let completedConnectRequestJSON {
                    try SynchroMeta.clearMatchingBackoffRecord(
                        db,
                        resumeState: .connecting,
                        workIdentity: completedConnectRequestJSON
                    )
                    try SynchroMeta.clearMatchingOutstandingConnectAttempt(db, requestJSON: completedConnectRequestJSON)
                }
            }
            state.withLock { $0.clientGeneration = response.clientGeneration }
            let failure = SyncFailure(
                operation: .schema,
                code: .unsupportedSchema,
                retryable: false,
                message: "The installed schema requires an explicit synchronized reset.",
                recoveryAction: .schemaReset,
                metadata: ["reason": reason.rawValue]
            )
            try persistBlockingFailure(failure)
            if expectedLifecycleGeneration != nil {
                try transition(to: .error, lifecycleGeneration: expectedLifecycleGeneration)
            }
            emitEvent(.failure(failure))
            throw SynchroError.unsupportedSchema(reason: reason)
        }

        let connectSchema = try await resolveConnectSchema(response)
        let installedSchema = SchemaRef(version: connectSchema.version, hash: connectSchema.hash)
        if let oldBinding,
           oldBinding.generation == response.clientGeneration,
           oldBinding.schema == installedSchema {
            throw SynchroError.invalidResponse(message: "connect did not change the rejected request binding")
        }

        if let expectedLifecycleGeneration {
            try ensureLifecycleActive(expectedLifecycleGeneration)
        }

        let completedConnectRequestJSON: String?
        if let completedConnectRequestBody {
            completedConnectRequestJSON = try exactRequestJSON(completedConnectRequestBody)
        } else {
            completedConnectRequestJSON = nil
        }

        let sentSeedReceipts: [String: String] = completedConnectRequestBody.flatMap { body in
            (try? decodeBackoffRequest(ConnectRequest.self, body: body))?.seedReceipts
        } ?? [:]
        let isSchemaReset = try loadBlockingFailure()?.recoveryAction == .schemaReset
        let serverRequestedMigration = response.schema.action == .replace || response.schema.action == .rebuildLocal
        var schemaChanged = false
        let schemaEvent: SyncSchemaEvent?
        if serverRequestedMigration {
            guard let manifest = connectSchema.manifest else {
                throw SynchroError.invalidResponse(message: "schema action has no target manifest")
            }
            let source = try database.readTransaction { db in
                SchemaRef(
                    version: try SynchroMeta.getInt64(db, key: .schemaVersion),
                    hash: try SynchroMeta.get(db, key: .schemaHash) ?? ""
                )
            }
            let target = SchemaRef(version: manifest.schemaVersion, hash: manifest.schemaHash)
            if isSchemaReset || source != target {
                schemaChanged = true
                let event = SyncSchemaEvent(
                    source: source,
                    target: target,
                    action: response.schema.action
                )
                schemaEvent = event
                if let expectedLifecycleGeneration {
                    try transition(to: .schemaApplying, lifecycleGeneration: expectedLifecycleGeneration)
                }
                emitEvent(.schemaApplying(event))
                _ = try schemaManager.prepareMigration(
                    targetManifest: manifest,
                    action: response.schema.action,
                    affectedScopes: response.affectedScopes ?? [],
                    scopeCursorUpdates: response.scopeCursorUpdates,
                    schemaReset: isSchemaReset
                )
                try await config.transportObservationCollector?.pauseIfArmed(for: MigrationCheckpoint.prepared)
            } else {
                schemaEvent = nil
            }
        } else {
            schemaEvent = nil
        }

        try database.writeSchemaMigrationTransaction { db in
            let currentSeedReceipts = try SynchroMeta.getSeedReceipts(db)
            let invalidatedSeedScopes = Set(sentSeedReceipts.compactMap { scopeID, receipt in
                currentSeedReceipts[scopeID] == receipt ? nil : scopeID
            })
            let effectiveScopeCursorUpdates: [String: String?]
            let effectiveScopes: ScopeAssignmentDelta
            if invalidatedSeedScopes.isEmpty {
                effectiveScopeCursorUpdates = response.scopeCursorUpdates
                effectiveScopes = response.scopes
            } else {
                var sanitizedUpdates = response.scopeCursorUpdates
                for scopeID in invalidatedSeedScopes {
                    if sanitizedUpdates[scopeID] != nil {
                        sanitizedUpdates.updateValue(nil, forKey: scopeID)
                    }
                }
                effectiveScopeCursorUpdates = sanitizedUpdates
                effectiveScopes = ScopeAssignmentDelta(
                    add: response.scopes.add.map { assignment in
                        invalidatedSeedScopes.contains(assignment.id)
                            ? ScopeAssignment(id: assignment.id, cursor: nil)
                            : assignment
                    },
                    remove: response.scopes.remove
                )
            }
            if schemaChanged {
                _ = try schemaManager.applyPreparedMigrationInTransaction(db)
            } else {
                let localVersion = try SynchroMeta.getInt64(db, key: .schemaVersion)
                let localHash = try SynchroMeta.get(db, key: .schemaHash) ?? ""
                guard localVersion == response.schema.version,
                      localHash == response.schema.hash else {
                    throw SynchroError.invalidResponse(message: "connect action none does not match local schema")
                }
                try SynchroMeta.applyScopeCursorUpdates(
                    db,
                    updates: effectiveScopeCursorUpdates,
                    affectedScopes: response.affectedScopes ?? []
                )
            }
            try pullProcessor.installConnectedAssignmentInTransaction(
                db,
                delta: effectiveScopes,
                scopeSetVersion: response.scopeSetVersion,
                clientGeneration: response.clientGeneration,
                syncedTables: connectSchema.tables,
                scopeCursorUpdates: effectiveScopeCursorUpdates
            )
            try retireSupersededReadRetry(
                db,
                clientGeneration: response.clientGeneration,
                schema: installedSchema
            )
            try SynchroMeta.bindClientIDAfterAuthenticatedConnect(db, clientID: clientID)
            try SynchroMeta.clearBlockingFailure(db)
            if let serverCapabilities {
                try SynchroMeta.setServerCapabilities(db, capabilities: serverCapabilities)
            } else if completedConnectRequestJSON != nil {
                try SynchroMeta.clearServerCapabilities(db)
            }
            if let completedConnectRequestJSON {
                try SynchroMeta.clearMatchingBackoffRecord(
                    db,
                    resumeState: .connecting,
                    workIdentity: completedConnectRequestJSON
                )
                try SynchroMeta.clearMatchingOutstandingConnectAttempt(
                    db,
                    requestJSON: completedConnectRequestJSON
                )
            }
        }
        if schemaChanged {
            try await config.transportObservationCollector?.pauseIfArmed(for: MigrationCheckpoint.committed)
        }
        database.updateApplicationSyncedTables(connectSchema.tables)
        if let schemaEvent {
            emitEvent(.schemaApplied(schemaEvent))
        }

        if let expectedLifecycleGeneration {
            try ensureLifecycleActive(expectedLifecycleGeneration)
        }
        try pushProcessor.renewSealedBatchesAfterBindingChange(
            clientID: clientID,
            clientGeneration: response.clientGeneration,
            schemaVersion: connectSchema.version,
            schemaHash: connectSchema.hash,
            syncedTables: connectSchema.tables,
            configuredServerCapabilities: config.serverCapabilities
        )

        if let expectedLifecycleGeneration {
            try ensureLifecycleActive(expectedLifecycleGeneration)
        }
        let binding = try state.withLock { state -> (renewing: Bool, staleStream: LiveEventsClient?) in
            let renewing = state.connectionReady
            if let expectedLifecycleGeneration {
                guard state.started,
                      !state.closed,
                      state.lifecycleGeneration == expectedLifecycleGeneration else {
                    throw CancellationError()
                }
                state.connectionReady = true
            }
            syncedTables = connectSchema.tables
            schemaVersion = connectSchema.version
            schemaHash = connectSchema.hash
            // The pull can renew the binding before the old stream reports expiry.
            let staleStream = state.clientGeneration != response.clientGeneration ? liveEventsClient : nil
            if staleStream != nil {
                liveEventsClient = nil
                state.liveStreamConnected = false
            }
            state.clientGeneration = response.clientGeneration
            return (renewing, staleStream)
        }
        binding.staleStream?.stopAsync()
        if let expectedLifecycleGeneration {
            try transition(to: .ready, lifecycleGeneration: expectedLifecycleGeneration)
            if binding.renewing {
                maybeStartLiveEvents(generation: expectedLifecycleGeneration)
            }
        }
    }

    private func reconnectAfterBindingRenewal(lifecycleGeneration: Int64) async throws {
        let oldBinding = (
            generation: clientGeneration,
            schema: SchemaRef(version: schemaVersion, hash: schemaHash)
        )
        try transition(to: .connecting, lifecycleGeneration: lifecycleGeneration)
        let connectResult = try await connect()
        try await installConnectedState(
            connectResult.response,
            completedConnectRequestBody: connectResult.requestBody,
            serverCapabilities: connectResult.serverCapabilities,
            requiringChangeFrom: oldBinding,
            lifecycleGeneration: lifecycleGeneration
        )
    }

    private func resolveConnectSchema(
        _ response: ConnectResponse
    ) async throws -> (
        tables: [LocalSchemaTable],
        version: Int64,
        hash: String,
        manifest: SchemaManifest?
    ) {
        switch response.schema.action {
        case .none:
            guard let tables = try schemaManager.loadStoredLocalSchema() else {
                throw SynchroError.invalidResponse(message: "connect returned schema action none without stored local schema")
            }
            return (tables, response.schema.version, response.schema.hash, nil)

        case .replace, .rebuildLocal:
            guard let manifest = response.schemaDefinition else {
                throw SynchroError.invalidResponse(message: "connect schema action \(response.schema.action.rawValue) missing schema_definition")
            }
            let tables = try manifest.localTables()
            return (tables, response.schema.version, response.schema.hash, manifest)

        case .unsupported:
            throw SynchroError.invalidResponse(message: "unsupported connect schema action")
        }
    }

    private func loadKnownScopes() throws -> [String: ScopeCursorRef] {
        try database.readTransaction { db in try knownScopes(db) }
    }

    private func knownScopes(_ db: GRDB.Database) throws -> [String: ScopeCursorRef] {
        Dictionary(
            uniqueKeysWithValues: try SynchroMeta.getAllScopes(db).map { scope in
                (scope.scopeID, ScopeCursorRef(cursor: scope.cursor))
            }
        )
    }

    private func isCurrentPullRequest(
        _ request: PullRequest,
        clientGeneration: Int64,
        schema: SchemaRef,
        scopeSetVersion: Int64,
        scopes: [String: ScopeCursorRef]
    ) -> Bool {
        request.clientID == clientID &&
            request.clientGeneration == clientGeneration &&
            request.schema == schema &&
            request.scopeSetVersion == scopeSetVersion &&
            request.scopes == scopes &&
            request.limit == config.pullPageSize
    }

    // Connect re-establishes current state. A saved pull or rebuild request that the
    // installed state supersedes must not be repeated, so the install retires it.
    private func retireSupersededReadRetry(
        _ db: GRDB.Database,
        clientGeneration: Int64,
        schema: SchemaRef
    ) throws {
        guard let backoff = try SynchroMeta.getBackoffRecord(db) else { return }
        let body = Data(backoff.workIdentity.utf8)
        let current: Bool
        switch backoff.resumeState {
        case .pulling:
            current = isCurrentPullRequest(
                try decodeBackoffRequest(PullRequest.self, body: body),
                clientGeneration: clientGeneration,
                schema: schema,
                scopeSetVersion: try SynchroMeta.getInt64(db, key: .scopeSetVersion),
                scopes: try knownScopes(db)
            )
        case .rebuilding:
            current = try pullProcessor.isCurrentRebuildRequest(
                db,
                request: try decodeBackoffRequest(RebuildRequest.self, body: body),
                clientID: clientID,
                clientGeneration: clientGeneration,
                schema: schema,
                pageLimit: config.pullPageSize
            )
        case .connecting, .pushing:
            return
        }
        if !current {
            try SynchroMeta.clearMatchingBackoffRecord(
                db,
                resumeState: backoff.resumeState,
                workIdentity: backoff.workIdentity
            )
        }
    }

    private func scopeIDsNeedingRebuild() throws -> Set<String> {
        try database.readTransaction { db in
            Set(
                try SynchroMeta.getAllScopes(db)
                    .filter { $0.cursor == nil }
                    .map(\.scopeID)
            )
        }
    }

    private func rebuildAssignedScopesNeedingCursor() async throws {
        for scopeID in try scopeIDsNeedingRebuild().sorted(by: utf8Less) {
            if getSyncStatus() == .rebuilding {
                try transition(to: .rebuilding)
            }
            try await rebuildScope(scopeID: scopeID)
        }
    }

    // MARK: - Debounce

    private func startPendingObserver(generation: Int64) {
        let canStart = state.withLock { state in
            state.started && !state.closed && state.lifecycleGeneration == generation && pendingObserver == nil
        }
        guard canStart else { return }

        let observer = database.onChange(tables: ["_synchro_pending_changes"]) { [weak self] in
            guard let self, (try? self.changeTracker.hasUnsealedChanges()) == true else { return }
            self.scheduleDebouncedPush(generation: generation)
        }
        let installed = state.withLock { state in
            guard state.started,
                  !state.closed,
                  state.lifecycleGeneration == generation,
                  pendingObserver == nil else {
                return false
            }
            pendingObserver = observer
            pendingObserverGeneration = generation
            return true
        }
        if !installed {
            observer.cancel()
            return
        }
        // The observer reports only later changes. Schedule the changes that exist before the install.
        if (try? changeTracker.hasUnsealedChanges()) == true {
            scheduleDebouncedPush(generation: generation)
        }
    }

    private func scheduleDebouncedPush(generation: Int64) {
        let oldTask = state.withLock { state -> Task<Void, Never>? in
            guard state.started, !state.closed, state.lifecycleGeneration == generation else {
                return nil
            }
            let oldTask = debounceTask
            debounceTask = nil
            debounceTaskID = nil
            return oldTask
        }
        oldTask?.cancel()

        let taskID = UUID()
        let task = Task { [weak self] in
            guard let self else { return }
            guard self.beginManagedOperation(generation: generation) else { return }
            defer { self.endOperation() }
            do {
                try await Task.sleep(nanoseconds: UInt64(self.config.pushDebounce * 1_000_000_000))
                guard !Task.isCancelled,
                      self.claimDebounceTask(taskID, generation: generation) else { return }
                try await self.runSerializedSyncCyclePersistingBackoff(
                    lifecycleGeneration: generation
                )
            } catch {
                // Debounced sync failed, so the managed loop retries it later.
            }
        }
        let installed = state.withLock { state in
            guard state.started, !state.closed, state.lifecycleGeneration == generation else {
                return false
            }
            debounceTask = task
            debounceTaskID = taskID
            return true
        }
        if !installed {
            task.cancel()
        }
    }

    private func claimDebounceTask(_ taskID: UUID, generation: Int64) -> Bool {
        state.withLock { state in
            guard state.started,
                  !state.closed,
                  state.lifecycleGeneration == generation,
                  debounceTaskID == taskID else {
                return false
            }
            debounceTask = nil
            debounceTaskID = nil
            return true
        }
    }

    // MARK: - Error Handling

    private func reserveStart() throws -> Int64 {
        try state.withLock { state in
            if state.closed {
                throw SynchroError.notStarted
            }
            if state.started || state.stopping {
                throw SynchroError.alreadyStarted
            }
            guard !state.backgrounded,
                  state.currentStatus == .localReady
                    || state.currentStatus == .error
                    || state.currentStatus == .stopped else {
                throw SynchroError.notStarted
            }
            state.started = true
            state.explicitlyStopped = false
            state.connectionReady = false
            state.lifecycleGeneration &+= 1
            state.activeOperations += 1
            return state.lifecycleGeneration
        }
    }

    private func beginCallerOperation() -> Int64? {
        state.withLock { state in
            guard state.started,
                  !state.stopping,
                  !state.backgrounded,
                  !state.closed,
                  state.currentStatus != .backoff,
                  state.connectionReady else { return nil }
            state.activeOperations += 1
            return state.lifecycleGeneration
        }
    }

    private func beginManagedOperation(generation: Int64) -> Bool {
        state.withLock { state in
            guard state.started,
                  !state.closed,
                  state.lifecycleGeneration == generation else {
                return false
            }
            state.activeOperations += 1
            return true
        }
    }

    private func endOperation() {
        let waiters = state.withLock { state -> [CheckedContinuation<Void, Never>] in
            precondition(state.activeOperations > 0, "sync operation tracking underflow")
            state.activeOperations -= 1
            guard state.activeOperations == 0 else { return [] }
            let waiters = state.operationWaiters
            state.operationWaiters.removeAll()
            return waiters
        }
        for waiter in waiters {
            waiter.resume()
        }
    }

    private func waitForOperationsToDrain() async {
        await withCheckedContinuation { continuation in
            let drained = state.withLock { state in
                if state.activeOperations == 0 {
                    return true
                }
                state.operationWaiters.append(continuation)
                return false
            }
            if drained {
                continuation.resume()
            }
        }
    }

    private func isLifecycleActive(_ generation: Int64) -> Bool {
        state.withLock { state in
            state.started
                && !state.stopping
                && !state.backgrounded
                && !state.closed
                && state.lifecycleGeneration == generation
        }
    }

    private func ensureLifecycleActive(_ generation: Int64) throws {
        guard isLifecycleActive(generation), !Task.isCancelled else {
            throw CancellationError()
        }
    }

    private func handleSyncError(_ error: Error) {
        guard !(error is CancellationError) else { return }
        let shouldHandle = state.withLock {
            !$0.stopping && !$0.closed && ($0.started || $0.currentStatus != .error)
        }
        guard shouldHandle else { return }

        let failure: SyncFailure
        if case let SynchroError.blocked(existing) = error {
            failure = existing
        } else {
            failure = blockingFailure(
                for: error,
                operation: operationForCurrentState(),
                fallbackCode: .invalidResponse,
                recovery: .retry
            )
        }
        do {
            let alreadyPublicError = getSyncStatus() == .error
            if !alreadyPublicError {
                try persistBlockingFailure(failure)
            }
            let terminated = state.withLock { state -> (
                generation: Int64,
                resources: LifecycleResources,
                liveClient: LiveEventsClient?,
                canEnterError: Bool
            ) in
                let generation = state.lifecycleGeneration
                let resources = LifecycleResources(
                    syncTask: syncTask,
                    debounceTask: debounceTask,
                    schedulerIdleTask: schedulerIdleWait?.task,
                    pendingObserver: pendingObserver
                )
                syncTask = nil
                debounceTask = nil
                debounceTaskID = nil
                schedulerIdleWait = nil
                pendingObserver = nil
                pendingObserverGeneration = nil
                state.started = false
                state.connectionReady = false
                let liveClient = liveEventsClient
                liveEventsClient = nil
                state.liveHintDirty = false
                state.liveStreamConnected = false
                state.lifecycleGeneration &+= 1
                return (
                    generation,
                    resources,
                    liveClient,
                    state.currentStatus != .error
                        && state.currentStatus.permitsTransition(to: .error)
                )
            }
            terminated.liveClient?.stopAsync()
            _ = cycleGate.invalidate(generation: terminated.generation)
            terminated.resources.syncTask?.cancel()
            terminated.resources.debounceTask?.cancel()
            terminated.resources.schedulerIdleTask?.cancel()
            terminated.resources.pendingObserver?.cancel()
            if terminated.canEnterError {
                try transition(to: .error)
            }
            if !alreadyPublicError {
                emitEvent(.failure(failure))
            }
        } catch {
            // The original failure remains the caller-visible result.
        }
    }

    private func teardownAfterFailedStart(_ generation: Int64) {
        _ = cycleGate.invalidate(generation: generation)
        let resources = state.withLock { state -> LifecycleResources? in
            guard state.lifecycleGeneration == generation else { return nil }
            let resources = LifecycleResources(
                syncTask: syncTask,
                debounceTask: debounceTask,
                schedulerIdleTask: schedulerIdleWait?.task,
                pendingObserver: pendingObserver
            )
            syncTask = nil
            debounceTask = nil
            debounceTaskID = nil
            schedulerIdleWait = nil
            pendingObserver = nil
            pendingObserverGeneration = nil
            state.started = false
            state.connectionReady = false
            return resources
        }
        resources?.syncTask?.cancel()
        resources?.debounceTask?.cancel()
        resources?.schedulerIdleTask?.cancel()
        resources?.pendingObserver?.cancel()
    }

    private func finishStartupFailure(_ generation: Int64) {
        _ = cycleGate.invalidate(generation: generation)
        let resources = state.withLock { state -> LifecycleResources? in
            guard state.lifecycleGeneration == generation else { return nil }
            let resources = LifecycleResources(
                syncTask: nil,
                debounceTask: debounceTask,
                schedulerIdleTask: schedulerIdleWait?.task,
                pendingObserver: pendingObserver
            )
            syncTask = nil
            debounceTask = nil
            debounceTaskID = nil
            schedulerIdleWait = nil
            pendingObserver = nil
            pendingObserverGeneration = nil
            state.started = false
            state.connectionReady = false
            return resources
        }
        resources?.debounceTask?.cancel()
        resources?.schedulerIdleTask?.cancel()
        resources?.pendingObserver?.cancel()
    }

    // MARK: - Status And Lifecycle Coordination

    private func transition(
        to status: SyncStatus,
        lifecycleGeneration: Int64? = nil
    ) throws {
        let result = try state.withLock { state -> (
            SyncStateChangeEvent,
            [@Sendable (SyncStatus) -> Void],
            [@Sendable (SyncEvent) -> Void]
        ) in
            if let lifecycleGeneration {
                guard state.started,
                      !state.stopping,
                      !state.closed,
                      state.lifecycleGeneration == lifecycleGeneration else {
                    throw CancellationError()
                }
            }
            let previous = state.currentStatus
            guard previous.permitsTransition(to: status) else {
                throw SynchroError.invalidStateTransition(from: previous, to: status)
            }
            state.currentStatus = status
            return (
                SyncStateChangeEvent(from: previous, to: status),
                Array(state.statusCallbacks.values),
                Array(state.eventCallbacks.values)
            )
        }
        for callback in result.1 {
            callback(status)
        }
        let event = SyncEvent.stateChanged(result.0)
        for callback in result.2 {
            callback(event)
        }
    }

    private func emitEvent(_ event: SyncEvent) {
        let callbacks = state.withLock { Array($0.eventCallbacks.values) }
        for callback in callbacks {
            callback(event)
        }
    }

    private func requestLifecycleStop(explicit: Bool) async {
        let task = state.withLock { state -> Task<Void, Never> in
            if explicit {
                state.explicitlyStopped = true
                state.resumeOnForeground = false
            }
            if let stopTask {
                return stopTask
            }
            let task = Task<Void, Never> { [weak self] in
                guard let self else { return }
                await self.performStop()
            }
            stopTask = task
            return task
        }
        await task.value
    }

    private func maybeStartLiveEvents(generation: Int64) {
        guard config.liveSyncEnabled, config.syncInterval > 0 else { return }
        let caps = try? database.readTransaction { db in
            try SynchroMeta.effectiveServerCapabilities(db, configuredServerCapabilities: config.serverCapabilities)
        }
        guard caps?.contains("live_events_v1") == true else { return }

        let newClient: LiveEventsClient? = state.withLock { state in
            guard state.started,
                  !state.stopping,
                  !state.backgrounded,
                  !state.closed,
                  state.lifecycleGeneration == generation,
                  liveEventsClient == nil else {
                return nil
            }
            activeLiveClientID &+= 1
            let liveClientID = activeLiveClientID
            let client = LiveEventsClient(
                serverURL: config.serverURL,
                appVersion: config.appVersion,
                clientID: config.clientID,
                clientGenerationProvider: { [weak self] in
                    self?.clientGeneration ?? 0
                },
                authProvider: config.authProvider,
                onHint: { [weak self] hint in
                    guard let self, hint == .ready || hint == .invalidate else { return }
                    let shouldWake = self.state.withLock { state -> Bool in
                        guard state.lifecycleGeneration == generation,
                              self.activeLiveClientID == liveClientID,
                              self.liveEventsClient != nil else {
                            return false
                        }
                        state.liveHintDirty = true
                        return true
                    }
                    if shouldWake {
                        self.wakeManagedScheduler(generation: generation)
                    }
                },
                onGenerationExpired: { [weak self] _ in
                    guard let self else { return }
                    let shouldWake = self.state.withLock { state -> Bool in
                        guard state.lifecycleGeneration == generation,
                              self.activeLiveClientID == liveClientID,
                              self.liveEventsClient != nil else {
                            return false
                        }
                        self.liveEventsClient = nil
                        state.liveStreamConnected = false
                        state.liveHintDirty = true
                        return true
                    }
                    if shouldWake {
                        self.wakeManagedScheduler(generation: generation)
                    }
                },
                onConnectionStateChanged: { [weak self] connected in
                    guard let self else { return }
                    let shouldWakeOnDisconnect = self.state.withLock { state -> Bool in
                        guard state.lifecycleGeneration == generation,
                              self.activeLiveClientID == liveClientID,
                              self.liveEventsClient != nil else {
                            return false
                        }
                        let wasConnected = state.liveStreamConnected
                        state.liveStreamConnected = connected
                        return wasConnected && !connected
                    }
                    if shouldWakeOnDisconnect {
                        self.wakeManagedScheduler(generation: generation)
                    }
                }
            )
            liveEventsClient = client
            return client
        }
        newClient?.start()
    }

    private func performStop() async {
        let stopState = state.withLock { state in
            let generation = state.lifecycleGeneration
            state.stopping = true
            state.started = false
            state.connectionReady = false
            state.liveHintDirty = false
            state.liveStreamConnected = false
            state.lifecycleGeneration &+= 1
            let resources = LifecycleResources(
                syncTask: syncTask,
                debounceTask: debounceTask,
                schedulerIdleTask: schedulerIdleWait?.task,
                pendingObserver: pendingObserver
            )
            let liveClient = liveEventsClient
            liveEventsClient = nil
            syncTask = nil
            debounceTask = nil
            debounceTaskID = nil
            schedulerIdleWait = nil
            pendingObserver = nil
            pendingObserverGeneration = nil
            return (generation: generation, resources: resources, liveClient: liveClient)
        }

        await stopState.liveClient?.stopAndWait()
        let cycleTasks = cycleGate.invalidate(generation: stopState.generation)
        stopState.resources.syncTask?.cancel()
        stopState.resources.debounceTask?.cancel()
        stopState.resources.schedulerIdleTask?.cancel()
        stopState.resources.pendingObserver?.cancel()
        for task in cycleTasks {
            _ = await task.result
        }
        if let task = stopState.resources.debounceTask {
            _ = await task.result
        }
        if let task = stopState.resources.schedulerIdleTask {
            _ = await task.result
        }
        if let task = stopState.resources.syncTask {
            await task.value
        }
        await waitForOperationsToDrain()

        if getSyncStatus() != .stopped {
            try? transition(to: .stopped)
        }
        state.withLock { state in
            state.stopping = false
            stopTask = nil
        }
    }

    private func waitForUnfinishedStop() async {
        while let task = state.withLock({ _ in stopTask }) {
            await task.value
        }
    }

    private func prepareStateForStart(lifecycleGeneration: Int64) throws {
        let current = getSyncStatus()
        switch current {
        case .stopped:
            try transition(
                to: .localReady,
                lifecycleGeneration: lifecycleGeneration
            )
        case .error:
            break
        case .localReady:
            break
        default:
            if state.withLock({ $0.started }) {
                throw SynchroError.alreadyStarted
            }
            throw SynchroError.invalidStateTransition(from: current, to: .localReady)
        }
    }

    private func enterReservedError(
        _ failure: SyncFailure,
        generation: Int64
    ) throws {
        try? persistBlockingFailure(failure)
        if getSyncStatus() != .error {
            try transition(to: .error, lifecycleGeneration: generation)
        }
        emitEvent(.failure(failure))
    }

    private func loadBlockingFailure() throws -> SyncFailure? {
        try database.readTransaction { db in
            try SynchroMeta.getBlockingFailure(db)
        }
    }

    private func requireBlockingFailure(allowing actions: SyncRecoveryAction...) throws {
        guard getSyncStatus() == .error,
              let failure = try loadBlockingFailure(),
              actions.contains(failure.recoveryAction) else {
            throw SynchroError.notStarted
        }
    }

    private func persistBlockingFailure(_ failure: SyncFailure) throws {
        try database.writeTransaction { db in
            try SynchroMeta.setBlockingFailure(db, failure: failure)
        }
    }

    private func blockingFailure(
        for error: Error,
        operation: SyncOperationKind,
        fallbackCode: SyncFailureCode,
        recovery: SyncRecoveryAction
    ) -> SyncFailure {
        if case let SynchroError.blocked(failure) = error {
            return failure
        }
        if case let SynchroError.unsupportedSchema(reason) = error {
            return SyncFailure(
                operation: .schema,
                code: .unsupportedSchema,
                retryable: false,
                message: "The installed schema requires an explicit synchronized reset.",
                recoveryAction: .schemaReset,
                metadata: ["reason": reason.rawValue]
            )
        }
        if case let SynchroError.upgradeRequired(current, minimum) = error {
            return SyncFailure(
                operation: operation,
                code: .upgradeRequired,
                retryable: false,
                message: "The client runtime does not satisfy the server requirement.",
                recoveryAction: .none,
                metadata: ["current": current, "minimum": minimum]
            )
        }
        if case let SynchroError.protocolError(status, code, _) = error {
            let failureCode: SyncFailureCode
            let recoveryAction: SyncRecoveryAction
            switch code {
            case .invalidRequest:
                failureCode = .invalidRequest
                recoveryAction = recovery
            case .invalidSchemaReference:
                failureCode = .invalidSchemaReference
                recoveryAction = recovery
            case .authRequired:
                failureCode = .authenticationRequired
                recoveryAction = .none
            case .idempotencyConflict:
                failureCode = .idempotencyConflict
                recoveryAction = .none
            case .clientRetired:
                failureCode = .clientRetired
                recoveryAction = .none
            case .syncIntegrityFailure:
                failureCode = .syncIntegrityFailure
                recoveryAction = .none
            case .upgradeRequired:
                failureCode = .upgradeRequired
                recoveryAction = .none
            case .clientGenerationExpired, .rebuildRestartRequired, .schemaMismatch,
                 .retryLater, .capturePending, .temporaryUnavailable:
                failureCode = fallbackCode
                recoveryAction = recovery
            }
            return SyncFailure(
                operation: operation,
                code: failureCode,
                retryable: false,
                message: "The server rejected the sync operation.",
                recoveryAction: recoveryAction,
                metadata: ["http_status": String(status)]
            )
        }
        if case let SynchroError.invalidStateTransition(from, to) = error {
            return SyncFailure(
                operation: .lifecycle,
                code: .invalidStateTransition,
                retryable: false,
                message: "The sync engine rejected an invalid lifecycle transition.",
                recoveryAction: .retry,
                metadata: ["from": from.rawValue, "to": to.rawValue]
            )
        }
        if case SynchroError.databaseError = error {
            return SyncFailure(
                operation: .database,
                code: .localDatabase,
                retryable: false,
                message: "The local sync database operation failed.",
                recoveryAction: recovery
            )
        }
        return SyncFailure(
            operation: operation,
            code: fallbackCode,
            retryable: false,
            message: "The sync operation failed contract validation.",
            recoveryAction: recovery
        )
    }

    private func operationForCurrentState() -> SyncOperationKind {
        switch getSyncStatus() {
        case .connecting: return .connecting
        case .schemaApplying: return .schema
        case .pushing: return .pushing
        case .pulling: return .pulling
        case .rebuilding: return .rebuilding
        case .uninitialized, .localReady, .ready, .backoff, .error, .stopped:
            return .lifecycle
        }
    }

    private func syncStatus(for resumeState: RetryResumeState) -> SyncStatus {
        switch resumeState {
        case .connecting: return .connecting
        case .pushing: return .pushing
        case .pulling: return .pulling
        case .rebuilding: return .rebuilding
        }
    }

    private func emitBackoffEvent(_ backoff: LocalBackoffRecord) {
        emitEvent(.backoff(SyncBackoffEvent(
            operation: operation(for: backoff.resumeState),
            attempt: backoff.attemptCount,
            retryAt: retryDate(for: backoff)
        )))
    }

    private func operation(for resumeState: RetryResumeState) -> SyncOperationKind {
        switch resumeState {
        case .connecting: return .connecting
        case .pushing: return .pushing
        case .pulling: return .pulling
        case .rebuilding: return .rebuilding
        }
    }

    private func utf8Less(_ lhs: String, _ rhs: String) -> Bool {
        Array(lhs.utf8).lexicographicallyPrecedes(Array(rhs.utf8))
    }

    private func installNativeLifecycleObservers() {
#if canImport(UIKit)
        nativeLifecycleObservers = [
            NotificationCenter.default.addObserver(
                forName: UIApplication.didEnterBackgroundNotification,
                object: nil,
                queue: nil
            ) { [weak self] _ in
                Task { await self?.enterBackground() }
            },
            NotificationCenter.default.addObserver(
                forName: UIApplication.willEnterForegroundNotification,
                object: nil,
                queue: nil
            ) { [weak self] _ in
                Task { try? await self?.enterForeground() }
            },
        ]
#elseif canImport(AppKit)
        nativeLifecycleObservers = [
            NotificationCenter.default.addObserver(
                forName: NSApplication.didResignActiveNotification,
                object: nil,
                queue: nil
            ) { [weak self] _ in
                Task { await self?.enterBackground() }
            },
            NotificationCenter.default.addObserver(
                forName: NSApplication.didBecomeActiveNotification,
                object: nil,
                queue: nil
            ) { [weak self] _ in
                Task { try? await self?.enterForeground() }
            },
        ]
#endif
    }

    private func removeNativeLifecycleObservers() {
        for observer in nativeLifecycleObservers {
            NotificationCenter.default.removeObserver(observer)
        }
        nativeLifecycleObservers.removeAll()
    }

    private func fireConflict(_ event: ConflictEvent) {
        let callbacks = state.withLock { $0.conflictCallbacks }
        for (_, cb) in callbacks {
            cb(event)
        }
    }

}

// MARK: - DatabaseCancellableWrapper

final class DatabaseCancellableWrapper: Cancellable {
    private let inner: OSAllocatedUnfairLock<(any DatabaseCancellable)?>

    init(_ inner: any DatabaseCancellable) {
        self.inner = OSAllocatedUnfairLock(initialState: inner)
    }

    func cancel() {
        let cancellable = inner.withLock { inner in
            defer { inner = nil }
            return inner
        }
        cancellable?.cancel()
    }
}

// MARK: - CallbackCancellable

final class CallbackCancellable: Cancellable {
    private let onCancel: OSAllocatedUnfairLock<(@Sendable () -> Void)?>

    init(onCancel: @escaping @Sendable () -> Void) {
        self.onCancel = OSAllocatedUnfairLock(initialState: onCancel)
    }

    func cancel() {
        let callback = onCancel.withLock { callback in
            defer { callback = nil }
            return callback
        }
        callback?()
    }
}
