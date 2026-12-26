@file:OptIn(com.trainstar.synchro.inspection.SynchroProofApi::class)

package com.trainstar.synchro

import com.trainstar.synchro.inspection.TransportObservationCollector

data class SynchroConfig(
    val dbPath: String,
    val serverURL: String,
    val authProvider: suspend () -> String,
    val clientID: String,
    val platform: String = "android",
    val appVersion: String,
    /** Zero disables periodic polling. Explicit sync and durable retry wakeups remain available. */
    val syncInterval: Double = 30.0,
    val pushDebounce: Double = 0.5,
    val maxRetryAttempts: Int = 5,
    val pullPageSize: Int = 100,
    val pushBatchSize: Int = 100,
    val seedDatabasePath: String? = null,
    /**
     * Optional explicit server capability allowlist used before connect discovers
     * server capabilities (for example `emptySet()` when rolling out against a 0.3.x server).
     */
    val serverCapabilities: Set<String>? = null,
    /** Optional account namespace bound to the local database before application SQL is exposed. */
    val accountID: String? = null,
    /** Enables foreground SSE wakeup hints when the server advertises live_events_v1 and syncInterval > 0. */
    val liveSyncEnabled: Boolean = true,
    /** Safety polling interval in seconds while the live wakeup stream is connected. */
    val liveSafetyPollInterval: Double = 120.0,
) {
    internal var transportObservationCollector: TransportObservationCollector? = null
        private set

    @Deprecated(level = DeprecationLevel.HIDDEN, message = "Binary compatibility constructor")
    constructor(
        dbPath: String,
        serverURL: String,
        authProvider: suspend () -> String,
        clientID: String,
        platform: String,
        appVersion: String,
        syncInterval: Double,
        pushDebounce: Double,
        maxRetryAttempts: Int,
        pullPageSize: Int,
        pushBatchSize: Int,
        seedDatabasePath: String?,
        serverCapabilities: Set<String>?,
    ) : this(
        dbPath = dbPath,
        serverURL = serverURL,
        authProvider = authProvider,
        clientID = clientID,
        platform = platform,
        appVersion = appVersion,
        syncInterval = syncInterval,
        pushDebounce = pushDebounce,
        maxRetryAttempts = maxRetryAttempts,
        pullPageSize = pullPageSize,
        pushBatchSize = pushBatchSize,
        seedDatabasePath = seedDatabasePath,
        serverCapabilities = serverCapabilities,
        accountID = null,
        liveSyncEnabled = true,
        liveSafetyPollInterval = 120.0,
    )

    init {
        require(syncInterval.isFinite() && syncInterval >= 0.0) { "syncInterval must be finite and nonnegative" }
        require(pushDebounce.isFinite() && pushDebounce >= 0.0) { "pushDebounce must be finite and nonnegative" }
        require(maxRetryAttempts >= 0) { "maxRetryAttempts must be nonnegative" }
        require(pullPageSize in 1..1000) { "pullPageSize must be between 1 and 1000" }
        require(pushBatchSize in 1..1000) { "pushBatchSize must be between 1 and 1000" }
        require(liveSafetyPollInterval.isFinite() && liveSafetyPollInterval >= 0.0) {
            "liveSafetyPollInterval must be finite and nonnegative"
        }
        require(accountID == null || accountID.isNotBlank()) { "accountID must not be blank when provided" }
    }

    val effectivePullPageSize: Int get() = pullPageSize

    internal fun withTransportObservationCollector(collector: TransportObservationCollector): SynchroConfig =
        copy().also { it.transportObservationCollector = collector }
}
