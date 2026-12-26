package com.trainstar.synchro

import kotlinx.coroutines.*
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.channels.ReceiveChannel
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.serialization.decodeFromString
import kotlinx.serialization.json.Json
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicBoolean
import kotlin.math.min
import kotlin.math.pow

data class SyncOptions(
    /** Runs under the synchronous callback rule of [SynchroClient.onStatusChange]. */
    val initialSyncCompleted: (() -> Unit)? = null
)

internal class SyncEngine(
    private val config: SynchroConfig,
    private val database: SynchroDatabase,
    private val httpClient: HttpClient,
    private val schemaManager: SchemaManager,
    private val changeTracker: ChangeTracker,
    private val pullProcessor: PullProcessor,
    private val pushProcessor: PushProcessor,
    private val managedDispatcher: CoroutineDispatcher = Dispatchers.Default,
    private val liveEventsOkHttpClient: okhttp3.OkHttpClient? = null,
) {
    private data class ConnectExecution(
        val response: ConnectResponse,
        val requestJSON: String,
        val schemaReset: Boolean,
        val serverCapabilities: Set<String>? = null,
    )

    private data class LocalConnectState(
        val schema: SchemaRef,
        val clientGeneration: Long,
        val scopeSetVersion: Long,
        val knownScopes: Map<String, ScopeCursorRef>,
        val seedReceipts: Map<String, String>,
    )

    private data class RetryWakeup(
        val generation: Long,
        val backoff: DurableBackoffRecord,
    )

    private data class ScheduledLoopWork(
        val backoff: DurableBackoffRecord?,
        val shouldRun: Boolean,
    )

    private var scope: CoroutineScope? = null
    private var syncJob: Job? = null
    private var debounceJob: Job? = null
    private var pendingObserver: Cancellable? = null
    private val ownedCycleJobs = linkedSetOf<Job>()
    private var retryWakeups: Channel<RetryWakeup>? = null
    private enum class LiveWakeupReason {
        HINT,
        DISCONNECTED,
    }

    private var liveEventsClient: LiveEventsClient? = null
    private var activeLiveClientId: Long = 0L
    private var liveHintWakeups: Channel<LiveWakeupReason>? = null
    @Volatile
    private var liveHintDirty: Boolean = false
    @Volatile
    private var liveStreamConnected: Boolean = false
    @Volatile
    private var lastCompactionAtMs: Long = 0L

    @Volatile
    private var currentStatus: SyncStatus = SyncStatus.Uninitialized
    private val statusCallbacks = ConcurrentHashMap<String, (SyncStatus) -> Unit>()
    private val conflictCallbacks = ConcurrentHashMap<String, (ConflictEvent) -> Unit>()
    private val eventCallbacks = ConcurrentHashMap<String, (SyncEvent) -> Unit>()

    @Volatile
    private var syncedTables: List<LocalSchemaTable> = emptyList()
    @Volatile
    private var schemaVersion: Long = 0
    @Volatile
    private var schemaHash: String = ""
    @Volatile
    private var clientGeneration: Long = 0
    @Volatile
    private var connectionReady: Boolean = false
    private val clientID: String get() = config.clientID
    private val retryJSON = Json { ignoreUnknownKeys = false }
    private val started = AtomicBoolean(false)
    private val cycleMutex = Mutex()
    internal var retryTiming: RetryTiming = SystemRetryTiming
    private val lifecycleLock = Any()
    private var shutdownRequested = false
    private var shutdownInProgress = false
    private var explicitStopRequested = false
    private var appInForeground = true
    private var activeOperations = 0
    private var operationsDrained = CompletableDeferred<Unit>().apply { complete(Unit) }
    private var stoppedPublished = CompletableDeferred<Unit>().apply { complete(Unit) }
    private var lifecycleGeneration = 0L
    // Callbacks run synchronously inside engine work. A lifecycle call from a callback
    // would wait for that same work, so the engine rejects it before any side effect.
    private val callbackDepth = ThreadLocal.withInitial { 0 }

    init {
        val durable = database.writeTransaction { db ->
            val opened = SynchroMeta.getClientState(db)
            if (opened.failure == null || opened.errorAcknowledged) {
                when (opened.lifecycleState) {
                    SyncLifecycleState.LOCAL_READY,
                    SyncLifecycleState.STOPPED -> Unit
                    else -> SynchroMeta.transitionClientLifecycleState(
                        db,
                        SyncLifecycleState.LOCAL_READY,
                        processRecovery = true,
                    )
                }
            }
            SynchroMeta.getClientState(db)
        }
        currentStatus = when {
            durable.failure != null && !durable.errorAcknowledged -> SyncStatus.Error(durable.failure)
            durable.lifecycleState == SyncLifecycleState.STOPPED -> SyncStatus.Stopped
            else -> SyncStatus.LocalReady
        }
    }

    // MARK: - Lifecycle

    suspend fun start(options: SyncOptions? = null) {
        requireOutsideCallback("start")
        database.requireOutsideApplicationTransaction("start")
        startInternal(options, schemaReset = false, recoveringError = false)
    }

    /** Explicitly acknowledges a remediated non-schema blocking error. */
    suspend fun retry(options: SyncOptions? = null) {
        requireOutsideCallback("retry")
        database.requireOutsideApplicationTransaction("retry")
        database.writeTransaction { db ->
            val state = SynchroMeta.getClientState(db)
            if (state.failure?.recoveryAction == SyncRecoveryAction.SCHEMA_RESET) {
                throw SynchroError.InvalidResponse("schema reset is required before retry")
            }
            SynchroMeta.acknowledgeBlockingError(db)
        }
        startInternal(options, schemaReset = false, recoveringError = true)
    }

    /** Requests the contract-defined incompatible-schema recovery. */
    suspend fun resetSchema(options: SyncOptions? = null) {
        requireOutsideCallback("resetSchema")
        database.requireOutsideApplicationTransaction("resetSchema")
        database.writeTransaction { db ->
            val state = SynchroMeta.getClientState(db)
            if (state.failure?.recoveryAction != SyncRecoveryAction.SCHEMA_RESET) {
                throw SynchroError.InvalidResponse("schema reset requires a schema-reset recovery state")
            }
            SynchroMeta.acknowledgeBlockingError(db)
        }
        startInternal(options, schemaReset = true, recoveringError = true)
    }

    @OptIn(com.trainstar.synchro.inspection.SynchroProofApi::class)
    private suspend fun startInternal(
        options: SyncOptions?,
        schemaReset: Boolean,
        recoveringError: Boolean,
    ) {
        val generation: Long
        synchronized(lifecycleLock) {
            if (shutdownRequested || shutdownInProgress) {
                throw SynchroError.NotStarted()
            }
            if (!started.compareAndSet(false, true)) {
                throw SynchroError.AlreadyStarted()
            }
            connectionReady = false
            explicitStopRequested = false
            generation = ++lifecycleGeneration
            beginOperationLocked()
        }

        try {
            if (!recoveringError) {
                database.readTransaction { db ->
                    val durable = SynchroMeta.getClientState(db)
                    durable.failure?.let { failure ->
                        throw SynchroError.BlockingFailure(failure)
                    }
                    if (durable.lifecycleState == SyncLifecycleState.ERROR) {
                        throw SynchroError.InvalidResponse("durable error state has no typed failure")
                    }
                }
            }
            val localReadyAlreadyPersisted = database.readTransaction { db ->
                SynchroMeta.getClientState(db).lifecycleState == SyncLifecycleState.LOCAL_READY
            }
            if (currentStatus.state != SyncLifecycleState.LOCAL_READY) {
                transitionTo(
                    SyncStatus.LocalReady,
                    processRecovery = currentStatus.state == SyncLifecycleState.UNINITIALIZED,
                    persistedStateAlreadyApplied = localReadyAlreadyPersisted,
                    expectedGeneration = generation,
                )
            } else if (!localReadyAlreadyPersisted) {
                throw SynchroError.InvalidResponse("local-ready initialization was not persisted")
            }
            if (!isCurrentLifecycleGeneration(generation)) throw CancellationException("sync engine lifecycle changed")
            // Recovery needs a legal error transition before the first network request.
            val recoveredMigration = schemaManager.recoverPendingMigration() != null
            if (!isCurrentLifecycleGeneration(generation)) throw CancellationException("sync engine lifecycle changed")
            bindClientIdentityBeforeConnect()

            // Create a fresh scope
            val createdScope = CoroutineScope(SupervisorJob() + managedDispatcher)
            val createdRetryWakeups = Channel<RetryWakeup>(Channel.CONFLATED)
            val createdLiveHintWakeups = Channel<LiveWakeupReason>(Channel.CONFLATED)

            // Clear any stale sync lock from a previous crash.
            // If the process was killed while sync_lock was set, CDC triggers
            // would be permanently disabled, silently dropping all local changes.
            database.writeTransaction { db ->
                SynchroMeta.setSyncLock(db, false)
            }

            val startupGate = CompletableDeferred<Unit>()
            synchronized(lifecycleLock) {
                if (shutdownRequested || shutdownInProgress ||
                    !started.get() || lifecycleGeneration != generation
                ) {
                    createdScope.cancel()
                    throw CancellationException("sync engine lifecycle changed")
                }
                scope = createdScope
                retryWakeups = createdRetryWakeups
                liveHintWakeups = createdLiveHintWakeups
                syncJob = createdScope.launch {
                    runManagedLoop(startupGate, options, generation, schemaReset, createdRetryWakeups, recoveredMigration)
                }.also { job ->
                    job.invokeOnCompletion { cause ->
                        if (cause != null) startupGate.completeExceptionally(cause)
                    }
                }
            }
            startupGate.await()
        } catch (e: Exception) {
            if (e !is CancellationException && e !is SynchroError.BlockingFailure) {
                recordBlockingFailure(e, generation)
            }
            teardownAfterFailedStart(generation)
            throw e
        } finally {
            endOperation()
        }
    }

    /** Cancels lifecycle-owned work and does not return before it drains. */
    suspend fun stop() {
        requireOutsideCallback("stop")
        database.requireOutsideApplicationTransaction("stop")
        stopInternal(permanent = false)
    }

    /** Cancels managed work and waits until every managed job has completed. */
    suspend fun shutdown() {
        requireOutsideCallback("shutdown")
        database.requireOutsideApplicationTransaction("shutdown")
        stopInternal(permanent = true)
    }

    private suspend fun stopInternal(permanent: Boolean) {
        val jobs: List<Job>
        val drained: CompletableDeferred<Unit>?
        val publication: CompletableDeferred<Unit>
        val publishStopped: Boolean
        val liveClientToStop: LiveEventsClient?
        synchronized(lifecycleLock) {
            if (permanent) shutdownRequested = true
            if (shutdownInProgress) {
                jobs = emptyList()
                drained = if (activeOperations == 0) null else operationsDrained
                publication = stoppedPublished
                publishStopped = false
                liveClientToStop = null
            } else if (currentStatus.state == SyncLifecycleState.STOPPED && !started.get()) {
                jobs = emptyList()
                drained = null
                publication = stoppedPublished
                publishStopped = false
                liveClientToStop = null
            } else {
                shutdownInProgress = true
                explicitStopRequested = true
                liveClientToStop = liveEventsClient
                liveEventsClient = null
                liveStreamConnected = false
                liveHintDirty = false
                jobs = (listOfNotNull(syncJob, debounceJob) + ownedCycleJobs).distinct()
                drained = if (activeOperations == 0) null else operationsDrained
                publication = CompletableDeferred()
                stoppedPublished = publication
                cancelLifecycleLocked()
                publishStopped = true
            }
        }
        liveClientToStop?.stopAndJoin()
        jobs.forEach(Job::cancel)
        drained?.await()
        jobs.forEach { job ->
            if (job != currentCoroutineContext()[Job]) job.join()
        }
        if (!publishStopped) {
            publication.await()
            if (currentStatus is SyncStatus.Stopped) publishStatusSnapshot(SyncStatus.Stopped)
            return
        }
        // Keep the stop barrier set until observers have received stopped.
        try {
            transitionTo(SyncStatus.Stopped)
            publication.complete(Unit)
        } catch (error: Throwable) {
            publication.completeExceptionally(error)
            throw error
        } finally {
            synchronized(lifecycleLock) {
                if (!permanent && !shutdownRequested) shutdownInProgress = false
            }
        }
    }

    private fun cancelLifecycleLocked() {
        syncJob?.cancel()
        syncJob = null
        debounceJob?.cancel()
        debounceJob = null
        pendingObserver?.cancel()
        pendingObserver = null
        retryWakeups = null
        liveHintWakeups = null
        liveEventsClient = null
        liveStreamConnected = false
        liveHintDirty = false
        scope?.cancel()
        scope = null
        ownedCycleJobs.clear()
        connectionReady = false
        started.set(false)
    }

    private fun beginOperationLocked(): Boolean {
        if (shutdownRequested || shutdownInProgress || !started.get()) return false
        if (activeOperations == 0) {
            operationsDrained = CompletableDeferred()
        }
        activeOperations++
        return true
    }

    private fun beginOperation(): Boolean = synchronized(lifecycleLock) {
        beginOperationLocked()
    }

    private fun endOperation() {
        synchronized(lifecycleLock) {
            check(activeOperations > 0) { "sync operation tracking underflow" }
            activeOperations--
            if (activeOperations == 0) {
                operationsDrained.complete(Unit)
            }
        }
    }

    /**
     * The engine owns the scheduled cycle. Cancelling this caller only detaches
     * its waiter. It does not cancel the durable sync operation.
     */
    suspend fun syncNow() {
        requireOutsideCallback("syncNow")
        database.requireOutsideApplicationTransaction("syncNow")
        awaitCycle(scheduleEngineOwnedCycle())
    }

    private suspend fun awaitCycle(job: Deferred<Unit>) {
        try {
            job.await()
        } catch (error: Exception) {
            if (error !is CancellationException && error !is RetryableError) {
                terminateAfterFailedSync()
            }
            throw error
        }
    }

    private fun scheduleEngineOwnedCycle(): Deferred<Unit> {
        synchronized(lifecycleLock) {
            if (shutdownRequested || shutdownInProgress) {
                throw SynchroError.NotStarted()
            }
            if (!connectionReady || !started.get()) {
                throw SynchroError.NotConnected()
            }
            val owner = scope ?: throw SynchroError.NotStarted()
            val generation = lifecycleGeneration
            if (!beginOperationLocked()) throw SynchroError.NotStarted()
            val job = owner.async {
                runSyncCycleWithRetry(retryWakeupGeneration = generation)
            }
            ownedCycleJobs += job
            // Cancellation before dispatch skips the body, so only completion can release the operation.
            job.invokeOnCompletion {
                synchronized(lifecycleLock) {
                    ownedCycleJobs.remove(job)
                    endOperation()
                }
            }
            return job
        }
    }

    // MARK: - Callbacks

    fun onStatusChange(callback: (SyncStatus) -> Unit): Cancellable {
        val id = UUID.randomUUID().toString()
        statusCallbacks[id] = callback
        return CallbackCancellable { statusCallbacks.remove(id) }
    }

    fun onConflict(callback: (ConflictEvent) -> Unit): Cancellable {
        val id = UUID.randomUUID().toString()
        conflictCallbacks[id] = callback
        return CallbackCancellable { conflictCallbacks.remove(id) }
    }

    fun onEvent(callback: (SyncEvent) -> Unit): Cancellable {
        val id = UUID.randomUUID().toString()
        eventCallbacks[id] = callback
        return CallbackCancellable { eventCallbacks.remove(id) }
    }

    /** Native activity state controls automatic work without a bridge callback. */
    fun onApplicationForeground() {
        resumeForeground()
    }

    suspend fun enterForeground() {
        requireOutsideCallback("enterForeground")
        val cycle = resumeForeground() ?: return
        awaitCycle(cycle)
    }

    private fun resumeForeground(): Deferred<Unit>? {
        database.requireOutsideApplicationTransaction("onApplicationForeground")
        val immediateCycle: Deferred<Unit>? = synchronized(lifecycleLock) {
            appInForeground = true
            if (explicitStopRequested || shutdownRequested || shutdownInProgress ||
                !started.get() || !connectionReady
            ) {
                null
            } else {
                scheduleEngineOwnedCycle()
            }
        }
        maybeStartLiveEvents()
        return immediateCycle
    }

    /** Backgrounding prevents new automatic cycles. Durable work remains intact. */
    fun onApplicationBackground() {
        database.requireOutsideApplicationTransaction("onApplicationBackground")
        val clientToStop: LiveEventsClient?
        synchronized(lifecycleLock) {
            appInForeground = false
            debounceJob?.cancel()
            debounceJob = null
            clientToStop = liveEventsClient
            liveEventsClient = null
            activeLiveClientId += 1L
            liveStreamConnected = false
        }
        clientToStop?.stopAsync()
    }

    private fun hasLiveEventsCapability(): Boolean {
        val caps = database.readTransaction { db ->
            SynchroMeta.effectiveServerCapabilities(db, config.serverCapabilities)
        }
        return caps?.contains("live_events_v1") == true
    }

    private fun maybeStartLiveEvents() {
        val http = liveEventsOkHttpClient ?: return
        if (!config.liveSyncEnabled || config.syncInterval <= 0.0) return
        if (!hasLiveEventsCapability()) return
        val parentScope: CoroutineScope
        val newClient: LiveEventsClient
        synchronized(lifecycleLock) {
            if (!appInForeground || explicitStopRequested || shutdownRequested || shutdownInProgress ||
                !started.get() || !connectionReady || liveEventsClient != null
            ) {
                return
            }
            parentScope = scope ?: return
            val clientId = ++activeLiveClientId
            newClient = LiveEventsClient(
                serverURL = config.serverURL,
                appVersion = config.appVersion,
                clientID = config.clientID,
                clientGenerationProvider = { clientGeneration },
                authProvider = config.authProvider,
                baseOkHttpClient = http,
                onHint = { hint ->
                    if (hint == LiveEventHint.READY || hint == LiveEventHint.INVALIDATE) {
                        synchronized(lifecycleLock) {
                            if (activeLiveClientId != clientId || liveEventsClient == null) return@synchronized
                            liveHintDirty = true
                            liveHintWakeups?.trySend(LiveWakeupReason.HINT)
                        }
                    }
                },
                onGenerationExpired = {
                    synchronized(lifecycleLock) {
                        if (activeLiveClientId != clientId || liveEventsClient == null) return@synchronized
                        liveEventsClient = null
                        liveStreamConnected = false
                        liveHintDirty = true
                        liveHintWakeups?.trySend(LiveWakeupReason.HINT)
                    }
                },
                onConnectionStateChanged = { connected ->
                    synchronized(lifecycleLock) {
                        if (activeLiveClientId != clientId || liveEventsClient == null) return@synchronized
                        val wasConnected = liveStreamConnected
                        liveStreamConnected = connected
                        if (wasConnected && !connected) {
                            liveHintWakeups?.trySend(LiveWakeupReason.DISCONNECTED)
                        }
                    }
                },
            )
            liveEventsClient = newClient
        }
        newClient.start(parentScope)
    }

    // MARK: - Sync Loop

    private suspend fun syncLoop(retryWakeups: ReceiveChannel<RetryWakeup>) {
        var pendingBackoff: DurableBackoffRecord? = null
        while (currentCoroutineContext().isActive) {
            val scheduledWork = pendingBackoff?.let { backoff ->
                ScheduledLoopWork(backoff, shouldRun = true)
            } ?: awaitLoopWakeup(retryWakeups)
            pendingBackoff = null
            if (!currentCoroutineContext().isActive) return
            if (!scheduledWork.shouldRun) continue
            val backoff = scheduledWork.backoff
            val effectiveBackoff = if (backoff != null) {
                awaitBackoffDeadline(backoff)
                if (!currentCoroutineContext().isActive) return
                revalidateBackoffAfterSleep(backoff)
            } else {
                null
            }
            if (!isApplicationForeground()) continue
            try {
                if (effectiveBackoff == null) {
                    runSyncCycleWithRetry()
                } else {
                    runSyncCycleWithRetry(
                        initialBackoff = effectiveBackoff,
                        recoverStoredBackoff = false,
                        requiredStoredBackoff = effectiveBackoff,
                    )
                }
            } catch (e: CancellationException) {
                throw e
            } catch (e: RetryableError) {
                pendingBackoff = e.persistedBackoff ?: DurableBackoffStore.load(database)
            } catch (_: Exception) {
                // The cycle already published the blocking failure.
            }
        }
    }

    private fun drainLiveHintChannel() {
        val channel = liveHintWakeups ?: return
        while (channel.tryReceive().isSuccess) {
            // Drain coalesced wakeup tokens already consumed by the dirty flag.
        }
    }

    private suspend fun awaitLoopWakeup(retryWakeups: ReceiveChannel<RetryWakeup>): ScheduledLoopWork {
        if (liveHintDirty && DurableBackoffStore.load(database) == null) {
            liveHintDirty = false
            drainLiveHintChannel()
            return ScheduledLoopWork(null, shouldRun = true)
        }
        val effectiveIntervalSeconds = if (liveStreamConnected && config.liveSafetyPollInterval > 0.0) {
            val jitter = 0.8 + (retryTiming.jitterFraction().coerceIn(0.0, 1.0) * 0.4)
            config.liveSafetyPollInterval * jitter
        } else {
            config.syncInterval
        }
        val hintChannel = liveHintWakeups
        val wakeup = if (effectiveIntervalSeconds == 0.0) {
            retryWakeups.receive()
        } else {
            val timeoutMs = (effectiveIntervalSeconds * 1000.0).toLong().coerceAtLeast(1L)
            val result = withTimeoutOrNull(timeoutMs) {
                kotlinx.coroutines.selects.select<Any> {
                    retryWakeups.onReceive { it }
                    if (hintChannel != null) {
                        hintChannel.onReceive { it }
                    }
                }
            }
            when (result) {
                null -> return ScheduledLoopWork(DurableBackoffStore.load(database), shouldRun = true)
                LiveWakeupReason.HINT -> {
                    liveHintDirty = false
                    return ScheduledLoopWork(DurableBackoffStore.load(database), shouldRun = true)
                }
                LiveWakeupReason.DISCONNECTED -> {
                    // Stream disconnected: re-enter awaitLoopWakeup to arm the normal syncInterval.
                    return ScheduledLoopWork(null, shouldRun = false)
                }
                is RetryWakeup -> result
                else -> return ScheduledLoopWork(null, shouldRun = false)
            }
        }
        if (!isCurrentLifecycleGeneration(wakeup.generation)) {
            return ScheduledLoopWork(null, shouldRun = false)
        }
        return DurableBackoffStore.load(database)
            ?.takeIf { it == wakeup.backoff }
            ?.let { backoff -> ScheduledLoopWork(backoff, shouldRun = true) }
            ?: ScheduledLoopWork(null, shouldRun = false)
    }

    private suspend fun runManagedLoop(
        startupGate: CompletableDeferred<Unit>,
        options: SyncOptions?,
        generation: Long,
        schemaReset: Boolean,
        retryWakeups: ReceiveChannel<RetryWakeup>,
        recoveredMigration: Boolean,
    ) {
        if (!beginOperation()) {
            startupGate.complete(Unit)
            return
        }
        try {
            val startupCompleted = runStartupSequence(startupGate, options, generation, schemaReset, recoveredMigration)
            if (!startupCompleted) return
            syncLoop(retryWakeups)
        } finally {
            endOperation()
        }
    }

    @OptIn(com.trainstar.synchro.inspection.SynchroProofApi::class)
    private suspend fun runStartupSequence(
        startupGate: CompletableDeferred<Unit>,
        options: SyncOptions?,
        generation: Long,
        schemaReset: Boolean,
        recoveredMigration: Boolean,
    ): Boolean {
        var gateResolved = false
        var connected = false
        var recoveryChecked = false
        var replayConnectBackoff: DurableBackoffRecord? = null
        var replayCycleBackoff: DurableBackoffRecord? = null

        while (currentCoroutineContext().isActive) {
            try {
                if (!recoveryChecked) {
                    recoveryChecked = true
                    if (recoveredMigration) {
                        config.transportObservationCollector?.pauseIfArmed(com.trainstar.synchro.inspection.MigrationCheckpoint.COMMITTED)
                    }
                    DurableBackoffStore.load(database)?.let { recovered ->
                        if (!gateResolved && recovered.nextRetryAtMs > retryTiming.currentTimeMillis()) {
                            startupGate.complete(Unit)
                            gateResolved = true
                        }
                        awaitBackoffDeadline(recovered)
                        val active = revalidateBackoffAfterSleep(recovered)
                        if (active?.resumeState == RetryOperation.CONNECTING) {
                            replayConnectBackoff = active
                        } else if (active != null) {
                            replayCycleBackoff = active
                        }
                    }
                }
                if (!connected) {
                    val storedConnectBackoff = replayConnectBackoff
                    val connectExecution = if (storedConnectBackoff != null) {
                        reconnectUsingBackoff(storedConnectBackoff)
                    } else {
                        connect(schemaReset)
                    }
                    replayConnectBackoff = null
                    installConnectResponse(
                        connectExecution.response,
                        connectExecution.requestJSON,
                        schemaReset = connectExecution.schemaReset,
                        serverCapabilities = connectExecution.serverCapabilities,
                    )
                    pushProcessor.renewRequiredBatches(
                        clientID,
                        clientGeneration,
                        schemaVersion,
                        schemaHash,
                        syncedTables,
                        configuredServerCapabilities = config.serverCapabilities,
                    )
                    connected = true

                }

                runSyncCycleWithRetry(replayCycleBackoff, recoverStoredBackoff = false)
                replayCycleBackoff = null
                startPendingObserver()
                maybeStartLiveEvents()

                if (!gateResolved) {
                    startupGate.complete(Unit)
                }
                options?.initialSyncCompleted?.let { callback -> insideCallback(callback) }
                return true
            } catch (e: CancellationException) {
                if (!gateResolved) {
                    startupGate.complete(Unit)
                }
                throw e
            } catch (e: RetryableError) {
                val backoff = e.persistedBackoff ?: enterBackoff(e)
                if (!gateResolved) {
                    startupGate.complete(Unit)
                    gateResolved = true
                }
                awaitBackoffDeadline(backoff)
                val active = revalidateBackoffAfterSleep(backoff)
                // A reconnect during the initial cycle must still replace the rejected binding.
                if (!connected && active?.resumeState == RetryOperation.CONNECTING) {
                    replayConnectBackoff = active
                } else if (active != null) {
                    replayCycleBackoff = active
                }
            } catch (e: Exception) {
                handleSyncError(e)
                if (gateResolved) {
                    finishStartupFailure(generation)
                } else {
                    startupGate.completeExceptionally(e)
                }
                return false
            }
        }

        if (!gateResolved) {
            startupGate.complete(Unit)
        }
        return false
    }

    // MARK: - Retry

    private suspend fun runSyncCycleWithRetry(
        initialBackoff: DurableBackoffRecord? = null,
        recoverStoredBackoff: Boolean = true,
        retryWakeupGeneration: Long? = null,
        requiredStoredBackoff: DurableBackoffRecord? = null,
    ) {
        cycleMutex.withLock {
            val storedBackoff = DurableBackoffStore.load(database)
            if (requiredStoredBackoff != null && storedBackoff != requiredStoredBackoff) {
                return@withLock
            }
            var backoff = when {
                initialBackoff != null -> storedBackoff
                recoverStoredBackoff -> storedBackoff
                else -> null
            }
            if (backoff != null && backoff != initialBackoff) {
                awaitBackoffDeadline(backoff)
                ensureLifecycleActive()
                backoff = revalidateBackoffAfterSleep(backoff)
            }
            runSingleSyncCycleWithRetry(backoff, retryWakeupGeneration)
        }
    }

    private suspend fun runSingleSyncCycleWithRetry(
        initialBackoff: DurableBackoffRecord? = null,
        retryWakeupGeneration: Long? = null,
    ) {
        var attempt = 0L
        var lastError: Exception? = null
        var backoff = initialBackoff

        while (attempt <= config.maxRetryAttempts) {
            try {
                try {
                    if (backoff != null) {
                        resumeDurableWork(backoff)
                    } else {
                        runSyncCycle()
                    }
                } catch (_: ClientGenerationExpiredException) {
                    reconnectAfterBindingRenewal(backoff)
                    backoff = null
                    continue
                } catch (_: SynchroError.SchemaMismatch) {
                    reconnectAfterBindingRenewal(backoff)
                    backoff = null
                    continue
                }
                return
            } catch (e: CancellationException) {
                throw e
            } catch (e: RetryableError) {
                attempt++
                lastError = e
                val persistedBackoff = enterBackoff(e)
                if (attempt > config.maxRetryAttempts) {
                    retryWakeupGeneration?.let { generation ->
                        wakeManagedLoop(generation, persistedBackoff)
                    }
                    break
                }
                awaitBackoffDeadline(persistedBackoff)
                ensureLifecycleActive()
                backoff = revalidateBackoffAfterSleep(persistedBackoff)
            } catch (e: Exception) {
                handleSyncError(e)
                throw e
            }
        }

        if (lastError != null) {
            throw lastError
        }
    }

    internal fun retryDelay(attempt: Int): Double {
        // Exponential backoff: 1s, 2s, 4s, 8s, 16s cap
        val base = min(2.0.pow((attempt - 1).coerceAtLeast(0)), 16.0)
        // Add jitter: 0-50% of base
        val jitter = retryTiming.jitterFraction().coerceIn(0.0, 1.0) * base * 0.5
        return base + jitter
    }

    private inline fun <reified T> decodeBackoffRequest(requestJSON: String): T {
        return try {
            retryJSON.decodeFromString(requestJSON)
        } catch (_: Exception) {
            throw SynchroError.InvalidResponse("durable retry request identity is invalid")
        }
    }

    private suspend fun reconnectUsingBackoff(backoff: DurableBackoffRecord): ConnectExecution {
        if (backoff.resumeState != RetryOperation.CONNECTING) {
            throw SynchroError.InvalidResponse("durable retry does not identify a connect request")
        }
        transitionTo(SyncStatus.Connecting)
        pullProcessor.reconcileSeedReceiptsBeforeConnect()
        val request = decodeBackoffRequest<ConnectRequest>(backoff.workIdentity)
        if (request.clientID != clientID) {
            throw SynchroError.InvalidResponse("durable connect retry identity targets another client")
        }
        val httpResponse = try {
            httpClient.connectExactWithCapabilities(request, backoff.workIdentity)
        } catch (e: SynchroError) {
            handleConnectRejection(e, request, backoff.workIdentity)
            throw e
        }
        val response = httpResponse.response
        response.validate(
            request.knownScopes,
            request.scopeSetVersion,
            request.seedReceipts?.keys.orEmpty(),
        )
        return ConnectExecution(
            response,
            backoff.workIdentity,
            schemaReset = request.schemaReset == true,
            serverCapabilities = httpResponse.serverCapabilities,
        )
    }

    private suspend fun resumeDurableWork(backoff: DurableBackoffRecord) {
        when (backoff.resumeState) {
            RetryOperation.CONNECTING -> {
                val execution = reconnectUsingBackoff(backoff)
                installConnectResponse(
                    execution.response,
                    execution.requestJSON,
                    requireBindingChange = true,
                    schemaReset = execution.schemaReset,
                    serverCapabilities = execution.serverCapabilities,
                )
                pushProcessor.renewRequiredBatches(
                    clientID,
                    clientGeneration,
                    schemaVersion,
                    schemaHash,
                    syncedTables,
                    configuredServerCapabilities = config.serverCapabilities,
                )
                runSyncCycle()
            }
            RetryOperation.PUSHING -> {
                transitionTo(SyncStatus.Pushing)
                runPush(expectedBatchID = backoff.workIdentity)
                transitionTo(SyncStatus.Ready)
                runSyncCycle()
            }
            RetryOperation.PULLING -> {
                transitionTo(SyncStatus.Pulling)
                val rebuilds = runPullLoop(replayRequestJSON = backoff.workIdentity)
                completeRequestedRebuilds(rebuilds)
                transitionTo(SyncStatus.Ready)
                // The replayed pull completed the incremental step. The cycle
                // continues only for work that must precede another pull.
                if (changeTracker.hasPendingChanges() || scopeIDsNeedingRebuild().isNotEmpty()) {
                    runSyncCycle()
                }
            }
            RetryOperation.REBUILDING -> {
                val request = decodeBackoffRequest<RebuildRequest>(backoff.workIdentity)
                transitionTo(SyncStatus.Rebuilding)
                rebuildScope(request.scope, replayRequestJSON = backoff.workIdentity)
                schemaManager.completeMigrationIfReady()
                transitionTo(SyncStatus.Ready)
                runSyncCycle()
            }
            else -> throw SynchroError.InvalidResponse("durable backoff resume state is invalid")
        }
    }

    private suspend fun runSyncCycle() {
        // A push without progress cannot send the remaining work, so the cycle continues without it.
        var pushMadeProgress = true
        while (currentCoroutineContext().isActive) {
            if (pushMadeProgress && changeTracker.hasPendingChanges()) {
                transitionTo(SyncStatus.Pushing)
                pushMadeProgress = runPush()
                if (pushMadeProgress && changeTracker.hasPendingChanges()) {
                    transitionTo(SyncStatus.Pushing)
                    continue
                }
                transitionTo(SyncStatus.Ready)
                continue
            }

            val rebuilds = scopeIDsNeedingRebuild()
            if (rebuilds.isNotEmpty()) {
                transitionTo(SyncStatus.Rebuilding)
                rebuilds.forEach { scopeID ->
                    rebuildScope(scopeID)
                }
                schemaManager.completeMigrationIfReady()
                transitionTo(SyncStatus.Ready)
                continue
            }

            transitionTo(SyncStatus.Pulling)
            val requestedRebuilds = runPullLoop()
            if (requestedRebuilds.isNotEmpty()) {
                completeRequestedRebuilds(requestedRebuilds)
                transitionTo(SyncStatus.Ready)
                return
            }
            schemaManager.completeMigrationIfReady()
            maybeCompactIdleHistory()
            transitionTo(SyncStatus.Ready)
            if (liveHintDirty && DurableBackoffStore.load(database) == null) {
                liveHintDirty = false
                drainLiveHintChannel()
                continue
            }
            return
        }
    }

    private fun maybeCompactIdleHistory() {
        val nowMs = retryTiming.currentTimeMillis()
        if (nowMs - lastCompactionAtMs < COMPACTION_MIN_INTERVAL_MS) return
        lastCompactionAtMs = nowMs
        try {
            database.writeTransaction { db ->
                LedgerCompactor.compactEligibleHistory(db, nowMs = nowMs)
            }
        } catch (_: Throwable) {
            // Compaction is bounded maintenance and must never fail a completed sync cycle.
        }
    }

    // MARK: - Push

    private suspend fun runPush(expectedBatchID: String? = null): Boolean {
        var nextExpectedBatchID = expectedBatchID
        if (pushProcessor.hasRenewalRequiredBatches()) {
            reconnectAndRenewPushBatches()
            nextExpectedBatchID = null
        }
        var hasMore = true
        var madeProgress = false
        while (hasMore) {
            val outcome = try {
                pushProcessor.processPush(
                    httpClient = httpClient,
                    clientID = clientID,
                    clientGeneration = clientGeneration,
                    schemaVersion = schemaVersion,
                    schemaHash = schemaHash,
                    syncedTables = syncedTables,
                    batchSize = config.pushBatchSize,
                    expectedBatchID = nextExpectedBatchID,
                    configuredServerCapabilities = config.serverCapabilities,
                )
            } catch (_: PushRenewalRequiredException) {
                reconnectAndRenewPushBatches()
                nextExpectedBatchID = null
                continue
            }

            if (outcome != null) {
                madeProgress = true
                for (conflict in outcome.conflicts) {
                    fireConflict(conflict)
                }
                outcome.response.accepted.forEach { accepted ->
                    fireEvent(
                        SyncEvent.MutationAccepted(
                            SyncMutationEvent(
                                mutationID = accepted.mutationID,
                                tableID = accepted.table,
                                status = accepted.status,
                                rejectionCode = null,
                            ),
                        ),
                    )
                }
                outcome.response.rejected.forEach { rejected ->
                    fireEvent(
                        SyncEvent.MutationRejected(
                            SyncMutationEvent(
                                mutationID = rejected.mutationID,
                                tableID = rejected.table,
                                status = rejected.status,
                                rejectionCode = rejected.code,
                            ),
                        ),
                    )
                }
                hasMore = changeTracker.hasPendingChanges()
                nextExpectedBatchID = null
                if (hasMore) transitionTo(SyncStatus.Pushing)
            } else {
                hasMore = false
            }
        }
        return madeProgress
    }

    private suspend fun reconnectAndRenewPushBatches() {
        val connectExecution = connect()
        installConnectResponse(
            connectExecution.response,
            connectExecution.requestJSON,
            schemaReset = connectExecution.schemaReset,
            serverCapabilities = connectExecution.serverCapabilities,
        )
        if (!pushProcessor.renewRequiredBatches(
                clientID,
                clientGeneration,
                schemaVersion,
                schemaHash,
                syncedTables,
                configuredServerCapabilities = config.serverCapabilities,
            )
        ) {
            throw SynchroError.InvalidResponse("push renewal lost its required batch")
        }
        transitionTo(SyncStatus.Pushing)
    }

    private suspend fun reconnectAfterBindingRenewal(obsoleteBackoff: DurableBackoffRecord?) {
        val connectExecution = connect()
        installConnectResponse(
            connectExecution.response,
            connectExecution.requestJSON,
            requireBindingChange = true,
            obsoleteBackoff = obsoleteBackoff,
            schemaReset = connectExecution.schemaReset,
            serverCapabilities = connectExecution.serverCapabilities,
        )
    }

    // MARK: - Pull

    private suspend fun runPullLoop(replayRequestJSON: String? = null): Set<String> {
        var hasMore = true
        var nextReplayRequestJSON = replayRequestJSON
        var scopeSetVersion = database.readTransaction { db ->
            SynchroMeta.getInt64(db, MetaKey.SCOPE_SET_VERSION)
        }
        val pendingRebuilds = linkedSetOf<String>()

        while (hasMore) {
            val (scopes, scopeGenerations) = database.readTransaction { db ->
                val all = SynchroMeta.getAllScopes(db)
                all.associate { it.scopeID to ScopeCursorRef(cursor = it.cursor) } to
                    all.associate { it.scopeID to it.generation }
            }

            val request = if (nextReplayRequestJSON != null) {
                decodeBackoffRequest<PullRequest>(nextReplayRequestJSON).also { replay ->
                    if (!isCurrentPullRequest(
                            replay,
                            clientGeneration,
                            SchemaRef(version = schemaVersion, hash = schemaHash),
                            scopeSetVersion,
                            scopes,
                        )
                    ) {
                        throw SynchroError.InvalidResponse("durable pull retry identity does not match local state")
                    }
                }
            } else {
                PullRequest(
                    clientID = clientID,
                    clientGeneration = clientGeneration,
                    schema = SchemaRef(version = schemaVersion, hash = schemaHash),
                    scopeSetVersion = scopeSetVersion,
                    scopes = scopes,
                    limit = config.effectivePullPageSize
                )
            }

            val requestJSON = nextReplayRequestJSON ?: httpClient.pullRequestJSON(request)
            val response = httpClient.pullExact(request, requestJSON)
            response.validate(scopes.keys, request.scopeSetVersion)

            pullProcessor.applyScopeChangesResolvingBackoff(
                changes = response.changes,
                syncedTables = syncedTables,
                scopeCursors = response.scopeCursors,
                checksums = response.checksums,
                schemaHash = schemaHash,
                scopeUpdates = response.scopeUpdates,
                scopeSetVersion = response.scopeSetVersion,
                rebuildScopes = response.rebuild.toSet(),
                requestJSON = requestJSON,
                expectedScopeGenerations = scopeGenerations,
            )
            pendingRebuilds.addAll(response.rebuild)
            scopeSetVersion = response.scopeSetVersion
            hasMore = response.hasMore
            nextReplayRequestJSON = null
            if (hasMore) transitionTo(SyncStatus.Pulling)
        }

        pendingRebuilds.addAll(scopeIDsNeedingRebuild())
        val knownScopeIDs = database.readTransaction { db ->
            SynchroMeta.getAllScopes(db).map { it.scopeID }.toSet()
        }

        return pendingRebuilds.filterTo(linkedSetOf()) { it in knownScopeIDs }
    }

    private suspend fun completeRequestedRebuilds(scopeIDs: Set<String>) {
        if (scopeIDs.isEmpty()) return
        transitionTo(SyncStatus.Rebuilding)
        scopeIDs.forEach { scopeID ->
            rebuildScope(scopeID)
        }
        schemaManager.completeMigrationIfReady()
    }

    // MARK: - Scope Rebuild

    private suspend fun rebuildScope(scopeId: String, replayRequestJSON: String? = null) {
        var attempt = pullProcessor.beginScopeRebuild(
            scopeId,
            clientGeneration,
            schemaVersion,
            schemaHash,
            config.effectivePullPageSize,
        )
        fireEvent(
            SyncEvent.RebuildRequested(
                SyncRebuildEvent(scopeID = scopeId, rebuildID = attempt.rebuildID),
            ),
        )
        var nextReplayRequestJSON = replayRequestJSON

        while (true) {
            val request = if (nextReplayRequestJSON != null) {
                decodeBackoffRequest<RebuildRequest>(nextReplayRequestJSON).also { replay ->
                    if (replay.clientID != clientID ||
                        replay.clientGeneration != attempt.clientGeneration ||
                        replay.schema != SchemaRef(attempt.schemaVersion, attempt.schemaHash) ||
                        replay.scope != scopeId ||
                        replay.rebuildID != attempt.rebuildID ||
                        replay.limit != attempt.pageLimit
                    ) {
                        throw SynchroError.InvalidResponse("durable rebuild retry identity does not match local state")
                    }
                }
            } else {
                RebuildRequest(
                    clientID = clientID,
                    clientGeneration = attempt.clientGeneration,
                    schema = SchemaRef(attempt.schemaVersion, attempt.schemaHash),
                    scope = scopeId,
                    rebuildID = attempt.rebuildID,
                    cursor = attempt.cursor,
                    limit = attempt.pageLimit,
                )
            }
            val requestJSON = nextReplayRequestJSON ?: httpClient.rebuildRequestJSON(request)
            if (nextReplayRequestJSON != null && request.cursor != attempt.cursor) {
                if (!pullProcessor.resolveAppliedRebuildBackoff(attempt, request, requestJSON)) {
                    throw SynchroError.InvalidResponse("durable rebuild retry identity does not match local state")
                }
                nextReplayRequestJSON = null
                continue
            }

            try {
                android.util.Log.i("SynchroMemory", "rebuild before HTTP records=${attempt.pageLimit} heap=${android.os.Debug.getNativeHeapAllocatedSize()}")
                val result = httpClient.rebuildWithBody(request, requestJSON)
                val response = result.response
                android.util.Log.i("SynchroMemory", "rebuild after HTTP records=${response.records.size} more=${response.hasMore} heap=${android.os.Debug.getNativeHeapAllocatedSize()}")
                attempt = pullProcessor.applyScopeRebuildPage(
                    attempt = attempt,
                    request = request,
                    requestJSON = result.requestJSON,
                    response = response,
                    responseJSON = result.responseJSON,
                    syncedTables = syncedTables,
                )
                android.util.Log.i("SynchroMemory", "rebuild after apply records=${response.records.size} more=${response.hasMore} heap=${android.os.Debug.getNativeHeapAllocatedSize()}")
                nextReplayRequestJSON = null

                if (response.hasMore) {
                    continue
                }

                fireEvent(
                    SyncEvent.RebuildCompleted(
                        SyncRebuildEvent(scopeID = scopeId, rebuildID = attempt.rebuildID),
                    ),
                )
                return
            } catch (_: ScopeChecksumMismatchException) {
                attempt = handleBoundedRebuildRestart(scopeId, "checksum_mismatch", attempt.cursor) ?: return
                nextReplayRequestJSON = null
            } catch (e: RebuildRestartRequiredException) {
                if (e.scopeID != scopeId) {
                    throw SynchroError.InvalidResponse("rebuild restart response targets an unexpected scope")
                }
                attempt = handleBoundedRebuildRestart(scopeId, "rebuild_restart_required", attempt.cursor) ?: return
                nextReplayRequestJSON = null
            } catch (e: SynchroError.ServerError) {
                if (e.status == 400 && attempt.cursor == null) {
                    if (reconcileRevokedScopeDuringRebuild(scopeId)) {
                        return
                    }
                }
                throw e
            }
        }
    }

    private suspend fun reconcileRevokedScopeDuringRebuild(scopeId: String): Boolean {
        val (currentScopeSetVersion, scopes, scopeGenerations) = database.readTransaction { db ->
            val all = SynchroMeta.getAllScopes(db)
            Triple(
                SynchroMeta.getInt64(db, MetaKey.SCOPE_SET_VERSION),
                all.associate { scope -> scope.scopeID to ScopeCursorRef(cursor = scope.cursor) },
                all.associate { scope -> scope.scopeID to scope.generation },
            )
        }
        if (scopeId !in scopes) {
            return true
        }
        val request = PullRequest(
            clientID = clientID,
            clientGeneration = clientGeneration,
            schema = SchemaRef(version = schemaVersion, hash = schemaHash),
            scopeSetVersion = currentScopeSetVersion,
            scopes = scopes,
            limit = config.effectivePullPageSize,
        )
        val requestJSON = httpClient.pullRequestJSON(request)
        val response = httpClient.pullExact(request, requestJSON)
        response.validate(scopes.keys, request.scopeSetVersion)
        pullProcessor.applyScopeChangesResolvingBackoff(
            changes = response.changes,
            syncedTables = syncedTables,
            scopeCursors = response.scopeCursors,
            checksums = response.checksums,
            schemaHash = schemaHash,
            scopeUpdates = response.scopeUpdates,
            scopeSetVersion = response.scopeSetVersion,
            rebuildScopes = response.rebuild.toSet(),
            requestJSON = requestJSON,
            expectedScopeGenerations = scopeGenerations,
        )
        return database.readTransaction { db ->
            SynchroMeta.getScope(db, scopeId) == null
        }
    }

    private suspend fun handleBoundedRebuildRestart(
        scopeId: String,
        failureKind: String,
        currentProgressCursor: String?,
    ): LocalRebuildAttempt? {
        val nowMs = retryTiming.currentTimeMillis()
        val state = database.writeTransaction { db ->
            val previous = SynchroMeta.getScopeRetryState(db, scopeId)
            val consecutive = (previous?.consecutiveRestarts ?: 0) + 1
            val shift = (consecutive - 1).coerceIn(0, 6)
            val delayMs = (250L * (1L shl shift)).coerceAtMost(16_000L)
            val nextRetryAtMs = maxOf(nowMs + delayMs, previous?.nextRetryAtMs ?: 0L)
            val next = LocalScopeRetryState(
                scopeID = scopeId,
                failureKind = failureKind,
                consecutiveRestarts = consecutive,
                nextRetryAtMs = nextRetryAtMs,
                lastProgressCursor = currentProgressCursor ?: previous?.lastProgressCursor,
            )
            SynchroMeta.upsertScopeRetryState(db, next)
            next
        }
        if (state.consecutiveRestarts > MAX_CONSECUTIVE_REBUILD_RESTARTS) {
            throw SynchroError.InvalidResponse(
                "scope $scopeId exceeded bounded rebuild restart limit after $failureKind"
            )
        }
        if (state.consecutiveRestarts >= 2) {
            val revoked = try {
                reconcileRevokedScopeDuringRebuild(scopeId)
            } catch (e: CancellationException) {
                throw e
            } catch (_: Throwable) {
                false
            }
            if (revoked) return null
        }
        val remainingMs = (state.nextRetryAtMs - retryTiming.currentTimeMillis()).coerceAtLeast(0L)
        if (remainingMs > 0L) {
            delay(remainingMs)
        }
        return restartScopeRebuild(scopeId)
    }

    private fun restartScopeRebuild(scopeId: String): LocalRebuildAttempt =
        pullProcessor.restartScopeRebuild(
            scopeId,
            clientGeneration,
            schemaVersion,
            schemaHash,
            config.effectivePullPageSize,
        )

    private companion object {
        const val MAX_CONSECUTIVE_REBUILD_RESTARTS = 3
        const val COMPACTION_MIN_INTERVAL_MS = 60L * 60L * 1000L
    }

    // MARK: - Bootstrap

    private fun isDefinitiveConnectRejection(error: Throwable): Boolean = when (error) {
        is SynchroError.ServerError -> error.status in setOf(400, 409, 422)
        else -> false
    }

    private fun isAttemptIDUnsupportedRejection(error: Throwable, request: ConnectRequest): Boolean {
        if (request.attemptID == null) return false
        return error is SynchroError.ServerError &&
            error.status == 400 &&
            error.message?.contains("attempt_id", ignoreCase = true) == true
    }

    private fun handleConnectRejection(error: Throwable, request: ConnectRequest, requestJSON: String) {
        if (!isDefinitiveConnectRejection(error)) return
        val attemptIDUnsupported = isAttemptIDUnsupportedRejection(error, request)
        database.writeTransaction { db ->
            SynchroMeta.clearMatchingOutstandingConnectAttempt(db, requestJSON)
            DurableBackoffStore.clearMatching(db, RetryOperation.CONNECTING, requestJSON)
            if (attemptIDUnsupported) {
                SynchroMeta.setServerCapabilities(db, emptySet())
            }
        }
    }

    private suspend fun connect(schemaReset: Boolean = false): ConnectExecution {
        transitionTo(SyncStatus.Connecting)
        pullProcessor.reconcileSeedReceiptsBeforeConnect()
        val (request, requestJSON) = database.writeTransaction { db ->
            val currentSeedReceipts = SynchroMeta.getSeedReceipts(db)
            val knownScopes = SynchroMeta.getAllScopes(db).associate { scope ->
                scope.scopeID to ScopeCursorRef(cursor = scope.cursor)
            }
            if (!knownScopes.keys.containsAll(currentSeedReceipts.keys)) {
                throw SynchroError.InvalidResponse("portable seed receipt has no locally known scope")
            }
            val currentGeneration = SynchroMeta.getInt64(db, MetaKey.CLIENT_GENERATION).takeIf { it > 0 }
            val currentSchema = SchemaRef(
                version = SynchroMeta.getInt64(db, MetaKey.SCHEMA_VERSION),
                hash = SynchroMeta.get(db, MetaKey.SCHEMA_HASH) ?: "",
            )
            val currentScopeSetVersion = SynchroMeta.getInt64(db, MetaKey.SCOPE_SET_VERSION)
            val savedAttemptJSON = SynchroMeta.getOutstandingConnectAttempt(db)
            if (savedAttemptJSON != null) {
                val savedRequest = runCatching { decodeBackoffRequest<ConnectRequest>(savedAttemptJSON) }.getOrNull()
                if (savedRequest != null &&
                    savedRequest.clientID == clientID &&
                    savedRequest.clientGeneration == currentGeneration &&
                    (savedRequest.schemaReset == true) == schemaReset
                ) {
                    return@writeTransaction savedRequest to savedAttemptJSON
                }
                SynchroMeta.clearOutstandingConnectAttempt(db)
            }

            val effectiveCapabilities = SynchroMeta.effectiveServerCapabilities(db, config.serverCapabilities)
            val supportsAttemptID = effectiveCapabilities == null || "connect_attempt_id" in effectiveCapabilities
            val freshRequest = ConnectRequest(
                clientID = clientID,
                clientGeneration = currentGeneration,
                platform = config.platform,
                appVersion = config.appVersion,
                protocolVersion = 3,
                schemaReset = true.takeIf { schemaReset },
                schema = currentSchema,
                scopeSetVersion = currentScopeSetVersion,
                knownScopes = knownScopes,
                seedReceipts = currentSeedReceipts.takeIf { it.isNotEmpty() },
                attemptID = if (supportsAttemptID) java.util.UUID.randomUUID().toString().lowercase(java.util.Locale.US) else null,
            )
            val encoded = httpClient.connectRequestJSON(freshRequest)
            SynchroMeta.saveOutstandingConnectAttempt(db, encoded)
            freshRequest to encoded
        }

        val httpResponse = try {
            httpClient.connectExactWithCapabilities(request, requestJSON)
        } catch (e: SynchroError) {
            handleConnectRejection(e, request, requestJSON)
            throw e
        }
        val response = httpResponse.response
        response.validate(
            request.knownScopes,
            request.scopeSetVersion,
            request.seedReceipts?.keys.orEmpty(),
        )

        return ConnectExecution(response, requestJSON, schemaReset, httpResponse.serverCapabilities)
    }

    private suspend fun resolveConnectSchema(
        response: ConnectResponse,
        resolvedRequestJSON: String? = null,
        serverCapabilities: Set<String>? = null,
    ): Pair<List<LocalSchemaTable>, Pair<Long, String>> {
        return when (response.schema.action) {
            SchemaAction.NONE -> {
                val tables = schemaManager.loadStoredLocalSchema()
                    ?: throw SynchroError.InvalidResponse("connect returned schema action none without stored local schema")
                val stored = database.readTransaction { db ->
                    SchemaRef(
                        version = SynchroMeta.getInt64(db, MetaKey.SCHEMA_VERSION),
                        hash = SynchroMeta.get(db, MetaKey.SCHEMA_HASH).orEmpty(),
                    )
                }
                if (stored != SchemaRef(response.schema.version, response.schema.hash)) {
                    throw SynchroError.InvalidResponse("connect action none does not match the installed schema")
                }
                tables to (response.schema.version to response.schema.hash)
            }
            SchemaAction.REPLACE, SchemaAction.REBUILD_LOCAL -> {
                val manifest = response.schemaDefinition
                    ?: throw SynchroError.InvalidResponse("connect schema action ${response.schema.action} missing schema_definition")
                val tables = manifest.localTables()
                tables to (response.schema.version to response.schema.hash)
            }
            SchemaAction.UNSUPPORTED -> {
                val reason = response.schema.reason
                    ?: throw SynchroError.InvalidResponse("unsupported schema response has no reason")
                database.writeTransaction { db ->
                    val existingGeneration = SynchroMeta.getInt64(db, MetaKey.CLIENT_GENERATION)
                    if (existingGeneration > response.clientGeneration) {
                        throw SynchroError.InvalidResponse("unsupported schema response regresses client generation")
                    }
                    SynchroMeta.setInt64(db, MetaKey.CLIENT_GENERATION, response.clientGeneration)
                    SynchroMeta.clearSeedReceipts(db)
                    for (removedScopeId in response.scopes.remove) {
                        SynchroMeta.deleteScope(db, removedScopeId)
                    }
                    if (serverCapabilities != null) {
                        SynchroMeta.setServerCapabilities(db, serverCapabilities)
                    } else if (resolvedRequestJSON != null) {
                        SynchroMeta.clearServerCapabilities(db)
                    }
                    resolvedRequestJSON?.let { requestJSON ->
                        DurableBackoffStore.clearMatching(db, RetryOperation.CONNECTING, requestJSON)
                        SynchroMeta.clearMatchingOutstandingConnectAttempt(db, requestJSON)
                    }
                }
                clientGeneration = response.clientGeneration
                throw SynchroError.UnsupportedSchema(reason)
            }
        }
    }

    @OptIn(com.trainstar.synchro.inspection.SynchroProofApi::class)
    internal suspend fun installConnectResponse(
        response: ConnectResponse,
        resolvedRequestJSON: String? = null,
        obsoleteBackoff: DurableBackoffRecord? = null,
        schemaReset: Boolean = false,
        serverCapabilities: Set<String>? = null,
        requireBindingChange: Boolean = false,
    ) {
        val renewing = connectionReady
        val connectSchema = resolveConnectSchema(response, resolvedRequestJSON, serverCapabilities)
        if (requireBindingChange && response.clientGeneration == clientGeneration &&
            connectSchema.second.first == schemaVersion && connectSchema.second.second == schemaHash
        ) {
            throw SynchroError.InvalidResponse("connect did not change the rejected request binding")
        }
        if (schemaReset) validateSchemaResetResponse(response)
        val lifecycleManaged = synchronized(lifecycleLock) {
            started.get()
        }
        val migration = schemaManager.prepareConnectMigration(
            response = response,
            targetTables = connectSchema.first,
            resetMaterialization = schemaReset,
        )
        val schemaEvent = migration?.let {
            SyncSchemaEvent(source = it.source, target = it.target, action = it.action)
        }
        if (schemaEvent != null && lifecycleManaged) transitionTo(SyncStatus.SchemaApplying)
        schemaEvent?.let { fireEvent(SyncEvent.SchemaApplying(it)) }
        if (migration != null) {
            config.transportObservationCollector?.pauseIfArmed(com.trainstar.synchro.inspection.MigrationCheckpoint.PREPARED)
        }
        val sentSeedReceipts = resolvedRequestJSON
            ?.let { runCatching { decodeBackoffRequest<ConnectRequest>(it).seedReceipts }.getOrNull() }
            .orEmpty()
        database.writeSyncLockedTransaction { db ->
            val currentSeedReceipts = SynchroMeta.getSeedReceipts(db)
            val invalidatedSeedScopes = sentSeedReceipts.filter { (scopeID, receipt) ->
                currentSeedReceipts[scopeID] != receipt
            }.keys
            val effectiveScopeCursorUpdates = if (invalidatedSeedScopes.isEmpty()) {
                response.scopeCursorUpdates
            } else {
                response.scopeCursorUpdates.mapValues { (scopeID, cursor) ->
                    if (scopeID in invalidatedSeedScopes) null else cursor
                }
            }
            val effectiveScopes = if (invalidatedSeedScopes.isEmpty()) {
                response.scopes
            } else {
                response.scopes.copy(
                    add = response.scopes.add.map { assignment ->
                        if (assignment.id in invalidatedSeedScopes) assignment.copy(cursor = null) else assignment
                    },
                )
            }
            bindClientIdentityInTransaction(db)
            if (migration != null) {
                schemaManager.applyPreparedMigrationInTransaction(db)
            } else {
                schemaManager.reconcileLocalSchemaInTransaction(
                    db,
                    response.schema.version,
                    response.schema.hash,
                    connectSchema.first,
                    effectiveScopeCursorUpdates,
                    response.affectedScopes ?: emptyList(),
                )
            }
            if (schemaReset) {
                pushProcessor.reconcileSchemaResetInTransaction(db)
                DurableBackoffStore.clearSchemaResetWork(db)
            }
            pullProcessor.installConnectedAssignmentInTransaction(
                db,
                effectiveScopes,
                response.scopeSetVersion,
                response.clientGeneration,
                connectSchema.first,
                effectiveScopeCursorUpdates,
            )
            retireSupersededReadRetry(
                db,
                response.clientGeneration,
                SchemaRef(connectSchema.second.first, connectSchema.second.second),
            )
            if (serverCapabilities != null) {
                SynchroMeta.setServerCapabilities(db, serverCapabilities)
            } else if (resolvedRequestJSON != null) {
                SynchroMeta.clearServerCapabilities(db)
            }
            resolvedRequestJSON?.let { requestJSON ->
                DurableBackoffStore.clearMatching(db, RetryOperation.CONNECTING, requestJSON)
                SynchroMeta.clearMatchingOutstandingConnectAttempt(db, requestJSON)
            }
            obsoleteBackoff?.let { backoff ->
                DurableBackoffStore.clearMatching(db, backoff.resumeState, backoff.workIdentity)
            }
        }
        if (migration != null) {
            config.transportObservationCollector?.pauseIfArmed(com.trainstar.synchro.inspection.MigrationCheckpoint.COMMITTED)
        }
        syncedTables = connectSchema.first
        schemaVersion = connectSchema.second.first
        schemaHash = connectSchema.second.second
        val staleStream = synchronized(lifecycleLock) {
            // The pull can renew the binding before the old stream reports expiry.
            val stale = liveEventsClient.takeIf { clientGeneration != response.clientGeneration }
            if (stale != null) {
                liveEventsClient = null
                liveStreamConnected = false
            }
            clientGeneration = response.clientGeneration
            connectionReady = true
            stale
        }
        staleStream?.stopAsync()
        schemaEvent?.let { fireEvent(SyncEvent.SchemaApplied(it)) }
        schemaManager.completeMigrationIfReady(authoritativeAssignmentsInstalled = true)
        if (lifecycleManaged) {
            transitionTo(SyncStatus.Ready)
            if (renewing) maybeStartLiveEvents()
        }
    }

    /** A reset rebuilds every retained assignment and never reuses a cursor. */
    private fun validateSchemaResetResponse(response: ConnectResponse) {
        val existingScopes = database.readTransaction { db ->
            SynchroMeta.getAllScopes(db).map { it.scopeID }.toSet()
        }
        val assignedScopes = (existingScopes - response.scopes.remove.toSet()) + response.scopes.add.map { it.id }
        if (assignedScopes.isEmpty()) {
            if (response.schema.action != SchemaAction.REPLACE) {
                throw SynchroError.InvalidResponse("schema reset without assignments requires replace")
            }
            return
        }
        if (response.schema.action != SchemaAction.REBUILD_LOCAL ||
            response.affectedScopes.orEmpty().toSet() != assignedScopes ||
            response.scopes.add.any { it.cursor != null } ||
            response.scopeCursorUpdates.values.any { it != null }
        ) {
            throw SynchroError.InvalidResponse("schema reset must rebuild every assigned scope")
        }
    }

    private fun bindClientIdentityBeforeConnect() {
        database.writeTransaction { db ->
            val boundClientID = validateBoundClientIdentity(db)
            if (boundClientID == null && !isUnboundSeedBootstrap(db)) {
                SynchroMeta.set(db, MetaKey.CLIENT_ID, clientID)
            }
        }
    }

    private fun bindClientIdentityInTransaction(db: android.database.sqlite.SQLiteDatabase) {
        val boundClientID = validateBoundClientIdentity(db)
        if (boundClientID == null) {
            SynchroMeta.set(db, MetaKey.CLIENT_ID, clientID)
        }
    }

    private fun validateBoundClientIdentity(db: android.database.sqlite.SQLiteDatabase): String? {
        if (clientID.isEmpty()) {
            throw SynchroError.InvalidResponse("configured client ID is empty")
        }
        val bindings = listOfNotNull(
            SynchroMeta.get(db, MetaKey.CLIENT_ID),
            SynchroMeta.get(db, MetaKey.CLIENT_SERVER_ID),
        ).toSet()
        if (bindings.size > 1 || bindings.singleOrNull()?.let { it != clientID } == true) {
            throw SynchroError.InvalidResponse("database is bound to a different client ID")
        }
        return bindings.singleOrNull()
    }

    private fun isUnboundSeedBootstrap(db: android.database.sqlite.SQLiteDatabase): Boolean =
        SynchroMeta.get(db, MetaKey.SNAPSHOT_COMPLETE) == "1" &&
            SynchroMeta.getInt64(db, MetaKey.CLIENT_GENERATION) == 0L

    private fun loadKnownScopes(): Map<String, ScopeCursorRef> =
        database.readTransaction(::knownScopes)

    private fun knownScopes(db: android.database.sqlite.SQLiteDatabase): Map<String, ScopeCursorRef> =
        SynchroMeta.getAllScopes(db).associate { scope ->
            scope.scopeID to ScopeCursorRef(cursor = scope.cursor)
        }

    private fun isCurrentPullRequest(
        request: PullRequest,
        clientGeneration: Long,
        schema: SchemaRef,
        scopeSetVersion: Long,
        scopes: Map<String, ScopeCursorRef>,
    ): Boolean =
        request.clientID == clientID &&
            request.clientGeneration == clientGeneration &&
            request.schema == schema &&
            request.scopeSetVersion == scopeSetVersion &&
            request.scopes == scopes &&
            request.limit == config.effectivePullPageSize

    // Connect re-establishes current state. A saved pull or rebuild request that the
    // installed state supersedes must not be repeated, so the install retires it.
    private fun retireSupersededReadRetry(
        db: android.database.sqlite.SQLiteDatabase,
        clientGeneration: Long,
        schema: SchemaRef,
    ) {
        val backoff = DurableBackoffStore.load(db) ?: return
        val current = when (backoff.resumeState) {
            RetryOperation.PULLING -> isCurrentPullRequest(
                decodeBackoffRequest<PullRequest>(backoff.workIdentity),
                clientGeneration,
                schema,
                SynchroMeta.getInt64(db, MetaKey.SCOPE_SET_VERSION),
                knownScopes(db),
            )
            RetryOperation.REBUILDING -> pullProcessor.isCurrentRebuildRequestInTransaction(
                db,
                decodeBackoffRequest<RebuildRequest>(backoff.workIdentity),
                clientID,
                clientGeneration,
                schema,
                config.effectivePullPageSize,
            )
            else -> return
        }
        if (!current) {
            DurableBackoffStore.clearMatching(db, backoff.resumeState, backoff.workIdentity)
        }
    }

    private fun scopeIDsNeedingRebuild(): Set<String> {
        return database.readTransaction { db ->
            SynchroMeta.getAllScopes(db)
                .filter { it.cursor == null }
                .map { it.scopeID }
                .toSet()
        }
    }

    // MARK: - Debounce

    private fun startPendingObserver() {
        if (pendingObserver != null) return
        pendingObserver = database.onChange(listOf("_synchro_pending_changes")) {
            if (changeTracker.hasCapturedChanges()) {
                scheduleDebouncedPush()
            }
        }
        // The observer reports only later changes. Schedule the changes that exist before the install.
        if (changeTracker.hasCapturedChanges()) {
            scheduleDebouncedPush()
        }
    }

    private fun scheduleDebouncedPush() {
        synchronized(lifecycleLock) {
            if (!appInForeground) return
            debounceJob?.cancel()
            val generation = lifecycleGeneration
            debounceJob = scope?.launch {
                if (!beginOperation()) return@launch
                try {
                    delay((config.pushDebounce * 1000).toLong())
                    if (!isActive || !isApplicationForeground() || !claimDebounceJob(coroutineContext.job)) {
                        return@launch
                    }
                    runSyncCycleWithRetry(retryWakeupGeneration = generation)
                } catch (e: CancellationException) {
                    throw e
                } catch (_: Exception) {
                    // Debounced sync failed, so the managed loop retries it later.
                } finally {
                    endOperation()
                }
            }
        }
    }

    // A claimed job runs its cycle to the end. A later write or background event cannot cancel it.
    private fun claimDebounceJob(job: Job): Boolean = synchronized(lifecycleLock) {
        if (debounceJob !== job) return false
        debounceJob = null
        true
    }

    // MARK: - Error Handling

    private fun enterBackoff(error: RetryableError): DurableBackoffRecord {
        val record = DurableBackoffStore.persist(
            database = database,
            error = error,
            currentTimeMillis = retryTiming.currentTimeMillis(),
            fallbackDelaySeconds = { attempt -> retryDelay(attempt.coerceAtMost(Int.MAX_VALUE.toLong()).toInt()) },
        )
        error.persistedBackoff = record
        transitionTo(
            SyncStatus.Backoff(
                retryAt = java.time.Instant.ofEpochMilli(record.nextRetryAtMs),
                operation = record.resumeState,
            ),
        )
        return record
    }

    private fun wakeManagedLoop(generation: Long, backoff: DurableBackoffRecord) {
        synchronized(lifecycleLock) {
            if (lifecycleGeneration != generation || !started.get() || shutdownRequested || shutdownInProgress) {
                return
            }
            retryWakeups?.trySend(RetryWakeup(generation, backoff))
        }
    }

    private fun revalidateBackoffAfterSleep(record: DurableBackoffRecord): DurableBackoffRecord? {
        val current = DurableBackoffStore.load(database)
        return if (current == record) current else null
    }

    private suspend fun awaitBackoffDeadline(record: DurableBackoffRecord) {
        val currentTime = retryTiming.currentTimeMillis()
        val remaining = if (record.nextRetryAtMs <= currentTime) {
            0L
        } else {
            record.nextRetryAtMs - currentTime
        }
        retryTiming.sleep(remaining)
    }

    private fun ensureLifecycleActive() {
        val active = synchronized(lifecycleLock) {
            started.get() && !shutdownRequested && !shutdownInProgress
        }
        if (!active) throw CancellationException("sync engine lifecycle changed")
    }

    private fun isCurrentLifecycleGeneration(generation: Long): Boolean = synchronized(lifecycleLock) {
        lifecycleGeneration == generation && started.get() && !shutdownRequested && !shutdownInProgress
    }

    private fun handleSyncError(error: Exception) {
        recordBlockingFailure(error)
    }

    private fun recordBlockingFailure(error: Exception, generation: Long? = null) {
        if (error is CancellationException) return
        val current = synchronized(lifecycleLock) { currentStatus.state }
        if (current in setOf(SyncLifecycleState.STOPPED, SyncLifecycleState.ERROR)) return
        transitionTo(SyncStatus.Error(failureFor(error, operationForState(current))), expectedGeneration = generation)
    }

    private fun failureFor(error: Exception, operation: SyncOperationKind): SyncFailure = when (error) {
        // A local check can raise a typed failure that is not yet recorded.
        is SynchroError.BlockingFailure -> error.failure
        is SynchroError.UpgradeRequired -> SyncFailure(
            operation = SyncOperationKind.CONNECTING,
            code = SyncFailureCode.UPGRADE_REQUIRED,
            retryable = false,
            message = "The client runtime does not satisfy the server requirement.",
            recoveryAction = SyncRecoveryAction.NONE,
        )
        is SynchroError.SchemaMismatch -> SyncFailure(
            operation = operation,
            code = SyncFailureCode.SCHEMA_MISMATCH,
            retryable = false,
            message = "The server rejected the installed schema reference.",
            recoveryAction = SyncRecoveryAction.RETRY,
        )
        is SynchroError.IdempotencyConflict -> SyncFailure(
            operation = operation,
            code = SyncFailureCode.IDEMPOTENCY_CONFLICT,
            retryable = false,
            message = "The push batch conflicts with an earlier batch.",
            recoveryAction = SyncRecoveryAction.NONE,
        )
        is SynchroError.ServerError -> SyncFailure(
            operation = operation,
            code = SyncFailureCode.SERVER_ERROR,
            retryable = false,
            message = "The server rejected the sync operation.",
            recoveryAction = SyncRecoveryAction.RETRY,
            metadata = mapOf("http_status" to error.status.toString()),
        )
        is SynchroError.NetworkError -> SyncFailure(
            operation = operation,
            code = SyncFailureCode.NETWORK_ERROR,
            retryable = true,
            message = "The sync operation could not reach the server.",
            recoveryAction = SyncRecoveryAction.RETRY,
        )
        is SynchroError.DatabaseError -> SyncFailure(
            operation = SyncOperationKind.DATABASE,
            code = SyncFailureCode.DATABASE_ERROR,
            retryable = false,
            message = "The local sync database operation failed.",
            recoveryAction = SyncRecoveryAction.RETRY,
        )
        is SynchroError.UnsupportedSchema -> SyncFailure(
            operation = SyncOperationKind.SCHEMA,
            code = SyncFailureCode.UNSUPPORTED_SCHEMA,
            retryable = false,
            message = "The installed schema requires an explicit synchronized reset.",
            recoveryAction = SyncRecoveryAction.SCHEMA_RESET,
            metadata = mapOf("reason" to error.reason.name.lowercase()),
        )
        is SynchroError.InvalidStateTransition -> SyncFailure(
            operation = SyncOperationKind.LIFECYCLE,
            code = SyncFailureCode.INVALID_STATE_TRANSITION,
            retryable = false,
            message = "The sync engine rejected an invalid lifecycle transition.",
            recoveryAction = SyncRecoveryAction.RETRY,
            metadata = mapOf(
                "from" to error.from.wireName,
                "to" to error.to.wireName,
            ),
        )
        is SynchroError.InvalidResponse -> SyncFailure(
            operation = operation,
            code = SyncFailureCode.INVALID_RESPONSE,
            retryable = false,
            message = "The sync operation failed contract validation.",
            recoveryAction = SyncRecoveryAction.RETRY,
        )
        is ContractException -> SyncFailure(
            operation = operation,
            code = SyncFailureCode.INVALID_RESPONSE,
            retryable = false,
            message = "The sync operation failed contract validation.",
            recoveryAction = SyncRecoveryAction.RETRY,
        )
        else -> SyncFailure(
            operation = operation,
            code = SyncFailureCode.LOCAL_FAILURE,
            retryable = false,
            message = "The sync operation failed locally.",
            recoveryAction = SyncRecoveryAction.RETRY,
            // The failure type names the local cause. A generic message alone
            // cannot be acted on. The type carries no operation payload.
            metadata = mapOf("cause" to (error::class.qualifiedName ?: "unknown")),
        )
    }

    private fun operationForState(state: SyncLifecycleState): SyncOperationKind = when (state) {
        SyncLifecycleState.CONNECTING -> SyncOperationKind.CONNECTING
        SyncLifecycleState.SCHEMA_APPLYING -> SyncOperationKind.SCHEMA
        SyncLifecycleState.PUSHING -> SyncOperationKind.PUSHING
        SyncLifecycleState.PULLING -> SyncOperationKind.PULLING
        SyncLifecycleState.REBUILDING -> SyncOperationKind.REBUILDING
        SyncLifecycleState.UNINITIALIZED,
        SyncLifecycleState.LOCAL_READY,
        SyncLifecycleState.READY,
        SyncLifecycleState.BACKOFF,
        SyncLifecycleState.ERROR,
        SyncLifecycleState.STOPPED -> SyncOperationKind.LIFECYCLE
    }

    private fun retryOperationKind(value: String): SyncOperationKind =
        SyncOperationKind.fromWireName(value)
            ?: throw SynchroError.InvalidResponse("retry operation is invalid")

    private fun teardownAfterFailedStart(generation: Long) {
        synchronized(lifecycleLock) {
            if (generation != lifecycleGeneration) return
            cancelLifecycleLocked()
        }
    }

    private fun finishStartupFailure(generation: Long) {
        synchronized(lifecycleLock) {
            if (generation != lifecycleGeneration) return
            cancelLifecycleLocked()
        }
    }

    private fun terminateAfterFailedSync() {
        synchronized(lifecycleLock) {
            if (currentStatus.state != SyncLifecycleState.ERROR) return
            cancelLifecycleLocked()
        }
    }

    // MARK: - Status

    internal fun getSyncStatus(): SyncStatus = currentStatus

    private fun transitionTo(
        status: SyncStatus,
        processRecovery: Boolean = false,
        persistedStateAlreadyApplied: Boolean = false,
        expectedGeneration: Long? = null,
    ) {
        val previous: SyncStatus
        synchronized(lifecycleLock) {
            if (expectedGeneration != null && !isCurrentLifecycleGeneration(expectedGeneration)) return
            previous = currentStatus
            LifecycleTransitions.requireAllowed(previous.state, status.state)
            database.writeTransaction { db ->
                val durableState = SynchroMeta.getClientState(db).lifecycleState
                val statusWasPersistedByRecovery = persistedStateAlreadyApplied ||
                    (status.state == SyncLifecycleState.STOPPED && durableState == SyncLifecycleState.STOPPED)
                when {
                    statusWasPersistedByRecovery -> {
                        if (status.state !in setOf(SyncLifecycleState.LOCAL_READY, SyncLifecycleState.STOPPED) ||
                            durableState != status.state
                        ) {
                            throw SynchroError.InvalidResponse("durable lifecycle state does not match explicit recovery")
                        }
                    }
                    status is SyncStatus.Error -> SynchroMeta.recordBlockingError(db, status.failure)
                    else -> {
                        SynchroMeta.transitionClientLifecycleState(
                            db,
                            status.state,
                            processRecovery = processRecovery,
                        )
                        if (status.state == SyncLifecycleState.READY &&
                            SynchroMeta.getClientState(db).errorAcknowledged
                        ) {
                            SynchroMeta.clearBlockingError(db)
                        }
                    }
                }
            }
            currentStatus = status
        }
        for ((_, cb) in statusCallbacks) {
            try {
                insideCallback { cb(status) }
            } catch (_: Exception) {
                // User callback must not crash the sync engine
            }
        }
        fireEvent(SyncEvent.StateChanged(SyncStateChangeEvent(previous.state, status.state)))
        when (status) {
            is SyncStatus.Backoff -> fireEvent(
                SyncEvent.Backoff(
                    SyncBackoffEvent(
                        operation = retryOperationKind(status.operation),
                        attempt = DurableBackoffStore.load(database)?.attemptCount ?: 0L,
                        retryAt = status.retryAt,
                    ),
                ),
            )
            is SyncStatus.Error -> fireEvent(SyncEvent.Failure(status.failure))
            else -> Unit
        }
    }

    /** A repeated stop notifies current listeners without creating a transition. */
    private fun publishStatusSnapshot(status: SyncStatus) {
        for ((_, callback) in statusCallbacks) {
            try {
                insideCallback { callback(status) }
            } catch (_: Exception) {
                // User callback must not crash the sync engine.
            }
        }
    }

    private fun fireConflict(event: ConflictEvent) {
        for ((_, cb) in conflictCallbacks) {
            try {
                insideCallback { cb(event) }
            } catch (_: Exception) {
                // User callback must not crash the sync engine
            }
        }
    }

    private fun fireEvent(event: SyncEvent) {
        for ((_, callback) in eventCallbacks) {
            try {
                insideCallback { callback(event) }
            } catch (_: Exception) {
                // User callback must not crash the sync engine.
            }
        }
    }

    private fun requireOutsideCallback(operation: String) {
        check(callbackDepth.get() == 0) { "$operation cannot run synchronously inside a sync callback" }
    }

    private inline fun insideCallback(callback: () -> Unit) {
        val depth = checkNotNull(callbackDepth.get())
        callbackDepth.set(depth + 1)
        try {
            callback()
        } finally {
            callbackDepth.set(depth)
        }
    }

    private fun isApplicationForeground(): Boolean = synchronized(lifecycleLock) { appInForeground }
}

class CallbackCancellable(private var onCancel: (() -> Unit)?) : Cancellable {
    @Synchronized
    override fun cancel() {
        onCancel?.invoke()
        onCancel = null
    }
}
