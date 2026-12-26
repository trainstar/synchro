package com.trainstar.synchro

import kotlinx.serialization.*
import kotlinx.serialization.descriptors.PrimitiveKind
import kotlinx.serialization.descriptors.PrimitiveSerialDescriptor
import kotlinx.serialization.descriptors.SerialDescriptor
import kotlinx.serialization.encoding.Decoder
import kotlinx.serialization.encoding.Encoder
import kotlinx.serialization.json.*

// MARK: - Push

@Serializable
data class PushRecord(
    val id: String,
    @SerialName("table_name") val tableName: String,
    val operation: String,
    val data: Map<String, @Serializable(with = AnyCodableSerializer::class) AnyCodable>? = null,
    @SerialName("client_updated_at") val clientUpdatedAt: String,
    @SerialName("base_updated_at") val baseUpdatedAt: String? = null,
    @Transient val localRevision: Long = 0,
)

// MARK: - Schema

@Serializable
data class SchemaResponse(
    @SerialName("schema_version") val schemaVersion: Long,
    @SerialName("schema_hash") val schemaHash: String,
    @SerialName("server_time") val serverTime: String,
    val manifest: SchemaManifest
) {
    fun localTables(): List<LocalSchemaTable> = manifest.localTables()
}

// MARK: - Table Meta

// MARK: - SDK Types

/** Indexed lifecycle counts for pending and retained local mutations. */
data class PendingChangeSummary(
    val unresolved: Int,
    val sendable: Int,
    val sealed: Int,
    val blocked: Int,
    val terminal: Int,
)

/** The exact protocol 3 native-client lifecycle vocabulary. */
enum class SyncLifecycleState(val wireName: String) {
    UNINITIALIZED("uninitialized"),
    LOCAL_READY("local_ready"),
    CONNECTING("connecting"),
    SCHEMA_APPLYING("schema_applying"),
    READY("ready"),
    PUSHING("pushing"),
    PULLING("pulling"),
    REBUILDING("rebuilding"),
    BACKOFF("backoff"),
    ERROR("error"),
    STOPPED("stopped"),
}

internal object LifecycleTransitions {
    fun requireAllowed(
        from: SyncLifecycleState,
        to: SyncLifecycleState,
        processRecovery: Boolean = false,
    ) {
        val recoveryTransition = processRecovery && to == SyncLifecycleState.LOCAL_READY &&
            from in RECOVERABLE_PROCESS_STATES
        if (to !in LEGAL_TRANSITIONS.getValue(from) && !recoveryTransition) {
            throw SynchroError.InvalidStateTransition(from, to)
        }
    }

    private val LEGAL_TRANSITIONS = mapOf(
        SyncLifecycleState.UNINITIALIZED to setOf(
            SyncLifecycleState.LOCAL_READY,
            SyncLifecycleState.ERROR,
            SyncLifecycleState.STOPPED,
        ),
        SyncLifecycleState.LOCAL_READY to setOf(
            SyncLifecycleState.CONNECTING,
            SyncLifecycleState.ERROR,
            SyncLifecycleState.STOPPED,
        ),
        SyncLifecycleState.CONNECTING to setOf(
            SyncLifecycleState.SCHEMA_APPLYING,
            SyncLifecycleState.READY,
            SyncLifecycleState.BACKOFF,
            SyncLifecycleState.ERROR,
            SyncLifecycleState.STOPPED,
        ),
        SyncLifecycleState.SCHEMA_APPLYING to setOf(
            SyncLifecycleState.READY,
            SyncLifecycleState.REBUILDING,
            SyncLifecycleState.ERROR,
            SyncLifecycleState.STOPPED,
        ),
        SyncLifecycleState.READY to setOf(
            SyncLifecycleState.CONNECTING,
            SyncLifecycleState.PUSHING,
            SyncLifecycleState.PULLING,
            SyncLifecycleState.REBUILDING,
            SyncLifecycleState.ERROR,
            SyncLifecycleState.STOPPED,
        ),
        SyncLifecycleState.PUSHING to setOf(
            SyncLifecycleState.PUSHING,
            SyncLifecycleState.READY,
            SyncLifecycleState.PULLING,
            SyncLifecycleState.CONNECTING,
            SyncLifecycleState.BACKOFF,
            SyncLifecycleState.ERROR,
            SyncLifecycleState.STOPPED,
        ),
        SyncLifecycleState.PULLING to setOf(
            SyncLifecycleState.PULLING,
            SyncLifecycleState.READY,
            SyncLifecycleState.REBUILDING,
            SyncLifecycleState.CONNECTING,
            SyncLifecycleState.BACKOFF,
            SyncLifecycleState.ERROR,
            SyncLifecycleState.STOPPED,
        ),
        SyncLifecycleState.REBUILDING to setOf(
            SyncLifecycleState.REBUILDING,
            SyncLifecycleState.READY,
            SyncLifecycleState.CONNECTING,
            SyncLifecycleState.BACKOFF,
            SyncLifecycleState.ERROR,
            SyncLifecycleState.STOPPED,
        ),
        SyncLifecycleState.BACKOFF to setOf(
            SyncLifecycleState.CONNECTING,
            SyncLifecycleState.PUSHING,
            SyncLifecycleState.PULLING,
            SyncLifecycleState.REBUILDING,
            SyncLifecycleState.ERROR,
            SyncLifecycleState.STOPPED,
        ),
        SyncLifecycleState.ERROR to setOf(
            SyncLifecycleState.LOCAL_READY,
            SyncLifecycleState.STOPPED,
        ),
        SyncLifecycleState.STOPPED to setOf(SyncLifecycleState.LOCAL_READY),
    )

    private val RECOVERABLE_PROCESS_STATES = setOf(
        SyncLifecycleState.CONNECTING,
        SyncLifecycleState.SCHEMA_APPLYING,
        SyncLifecycleState.READY,
        SyncLifecycleState.PUSHING,
        SyncLifecycleState.PULLING,
        SyncLifecycleState.REBUILDING,
        SyncLifecycleState.BACKOFF,
    )
}

/** A bounded, stable diagnostic for a durable client failure. */
enum class SyncOperationKind(val wireName: String) {
    OPENING("opening"),
    CONNECTING("connecting"),
    SCHEMA("schema"),
    PUSHING("pushing"),
    PULLING("pulling"),
    REBUILDING("rebuilding"),
    LIFECYCLE("lifecycle"),
    DATABASE("database");

    companion object {
        fun fromWireName(value: String): SyncOperationKind? =
            entries.firstOrNull { it.wireName == value }
    }
}

enum class SyncRecoveryAction(val wireName: String) {
    RETRY("retry"),
    SCHEMA_RESET("schema_reset"),
    NONE("none");

    companion object {
        fun fromWireName(value: String): SyncRecoveryAction? =
            entries.firstOrNull { it.wireName == value }
    }
}

enum class SyncFailureCode(val wireName: String) {
    AUTHENTICATION_REQUIRED("auth_required"),
    CLIENT_RETIRED("client_retired"),
    IDEMPOTENCY_CONFLICT("idempotency_conflict"),
    INVALID_REQUEST("invalid_request"),
    INVALID_RESPONSE("invalid_response"),
    INVALID_SCHEMA_REFERENCE("invalid_schema_reference"),
    INVALID_STATE_TRANSITION("invalid_state_transition"),
    LOCAL_DATABASE("local_database"),
    SCHEMA_APPLICATION_FAILED("schema_application_failed"),
    SYNC_INTEGRITY_FAILURE("sync_integrity_failure"),
    UNSUPPORTED_SCHEMA("unsupported_schema"),
    UPGRADE_REQUIRED("upgrade_required"),
    SCHEMA_MISMATCH("schema_mismatch"),
    SERVER_ERROR("server_error"),
    NETWORK_ERROR("network_error"),
    DATABASE_ERROR("database_error"),
    LOCAL_FAILURE("local_failure");

    companion object {
        fun fromWireName(value: String): SyncFailureCode? =
            entries.firstOrNull { it.wireName == value }
    }
}

data class SyncFailure(
    val operation: SyncOperationKind,
    val code: SyncFailureCode,
    val retryable: Boolean,
    val message: String,
    val recoveryAction: SyncRecoveryAction,
    val metadata: Map<String, String> = emptyMap(),
) {
    init {
        require(message.isNotEmpty() && message.length <= 256) {
            "sync failure message is invalid"
        }
        require(metadata.size <= 8 && metadata.all { (key, value) ->
            key.isNotEmpty() && key.length <= 64 && value.length <= 128
        }) {
            "sync failure metadata is invalid"
        }
    }
}

sealed class SyncStatus(open val state: SyncLifecycleState) {
    data object Uninitialized : SyncStatus(SyncLifecycleState.UNINITIALIZED)
    data object LocalReady : SyncStatus(SyncLifecycleState.LOCAL_READY)
    data object Connecting : SyncStatus(SyncLifecycleState.CONNECTING)
    data object SchemaApplying : SyncStatus(SyncLifecycleState.SCHEMA_APPLYING)
    data object Ready : SyncStatus(SyncLifecycleState.READY)
    data object Pushing : SyncStatus(SyncLifecycleState.PUSHING)
    data object Pulling : SyncStatus(SyncLifecycleState.PULLING)
    data object Rebuilding : SyncStatus(SyncLifecycleState.REBUILDING)
    data class Backoff(
        val retryAt: java.time.Instant,
        val operation: String,
    ) : SyncStatus(SyncLifecycleState.BACKOFF)

    data class Error(val failure: SyncFailure) : SyncStatus(SyncLifecycleState.ERROR)

    data object Stopped : SyncStatus(SyncLifecycleState.STOPPED)
}

data class SyncStateChangeEvent(
    val from: SyncLifecycleState,
    val to: SyncLifecycleState,
)

data class SyncBackoffEvent(
    val operation: SyncOperationKind,
    val attempt: Long,
    val retryAt: java.time.Instant,
)

data class SyncSchemaEvent(
    val source: SchemaRef,
    val target: SchemaRef,
    val action: SchemaAction,
)

data class SyncMutationEvent(
    val mutationID: String,
    val tableID: String,
    val status: MutationStatus,
    val rejectionCode: MutationRejectionCode?,
)

data class SyncRebuildEvent(
    val scopeID: String,
    val rebuildID: String,
)

sealed interface SyncEvent {
    data class StateChanged(val change: SyncStateChangeEvent) : SyncEvent

    data class Backoff(val backoff: SyncBackoffEvent) : SyncEvent

    data class SchemaApplying(val schema: SyncSchemaEvent) : SyncEvent

    data class SchemaApplied(val schema: SyncSchemaEvent) : SyncEvent

    data class MutationAccepted(val mutation: SyncMutationEvent) : SyncEvent

    data class MutationRejected(val mutation: SyncMutationEvent) : SyncEvent

    data class RebuildRequested(val rebuild: SyncRebuildEvent) : SyncEvent

    data class RebuildCompleted(val rebuild: SyncRebuildEvent) : SyncEvent

    data class Failure(val failure: SyncFailure) : SyncEvent
}

enum class LocalMutationStatus {
    PENDING,
    SEALED,
    SUPERSEDED_BEFORE_SEND,
    CANCELLED_BEFORE_SEND,
    BLOCKED_BY_PREDECESSOR,

    /**
     * The server rejected this mutation and the client retains it. The mutation
     * leaves the pending set but stays inspectable, so an application can report
     * the rejection and recover the authored values.
     */
    SERVER_REJECTED,

    /**
     * The mutation is larger than a server push limit, or an empty request with the
     * reserved envelope cannot hold it, so the client does not send it. The client
     * retains the mutation. The mutation leaves the pending set but stays
     * inspectable, so an application can report it and recover the authored values.
     */
    EXCEEDS_PUSH_LIMIT,
}

data class AuthoredMutationField(
    val fieldID: String,
    val logicalType: String,
    val value: AnyCodable,
)

data class PendingMutationInspection(
    val mutationID: String,
    val localOrder: Long,
    val tableID: String,
    val tableName: String,
    val recordID: String,
    val primaryKeyFieldID: String,
    val primaryKeyLogicalType: String,
    val operation: Operation,
    val authoredSchema: SchemaRef,
    val baseVersion: String?,
    val clientVersion: String,
    val status: LocalMutationStatus,
    val sourceKind: String,
    val dependsOnMutationID: String?,
    val normalizedMutationID: String?,
    val sealedBatchID: String?,
    val sealedOrdinal: Int?,
    val authoredFields: List<AuthoredMutationField>,
    val atomicGroupID: String? = null,
)

/**
 * A retained mutation that a pre-ledger queue imported. It has only the stored
 * fields: no table ID, primary-key binding, authored schema, or authored values.
 */
data class LegacyMutationInspection(
    val mutationID: String,
    val localOrder: Long,
    val tableName: String,
    val recordID: String,
    val operation: Operation,
    val baseVersion: String?,
    val clientVersion: String,
    val status: LocalMutationStatus,
    val sourceKind: String,
)

/**
 * One retained local mutation in its stored representation. The Kotlin ledger
 * requires every binding, so Kotlin inspection returns only [Current] records.
 * [Legacy] keeps one shape with the Swift client for shared consumers.
 */
sealed interface RetainedMutationInspection {
    val mutationID: String
    val localOrder: Long
    val tableName: String
    val recordID: String
    val operation: Operation
    val status: LocalMutationStatus

    data class Current(val mutation: PendingMutationInspection) : RetainedMutationInspection {
        override val mutationID: String get() = mutation.mutationID
        override val localOrder: Long get() = mutation.localOrder
        override val tableName: String get() = mutation.tableName
        override val recordID: String get() = mutation.recordID
        override val operation: Operation get() = mutation.operation
        override val status: LocalMutationStatus get() = mutation.status
    }

    data class Legacy(val mutation: LegacyMutationInspection) : RetainedMutationInspection {
        override val mutationID: String get() = mutation.mutationID
        override val localOrder: Long get() = mutation.localOrder
        override val tableName: String get() = mutation.tableName
        override val recordID: String get() = mutation.recordID
        override val operation: Operation get() = mutation.operation
        override val status: LocalMutationStatus get() = mutation.status
    }
}

data class RejectedMutationInspection(
    val mutationID: String,
    val tableName: String,
    val recordID: String,
    val status: MutationStatus,
    val code: MutationRejectionCode,
    val message: String?,
    val serverRowJSON: String?,
    val serverVersion: String?,
    val mutationJSON: String,
    val rejectionJSON: String,
    val createdAt: String,
    val updatedAt: String,
)

/**
 * A retained rejection that a database from before the mutation ledger stored.
 * The old rejection table did not store the exact mutation or rejection JSON,
 * so this record has only the stored fields.
 */
data class LegacyRejectionInspection(
    val mutationID: String,
    val tableName: String,
    val recordID: String,
    val status: MutationStatus,
    val code: MutationRejectionCode,
    val message: String?,
    val serverRowJSON: String?,
    val serverVersion: String?,
    val createdAt: String,
    val updatedAt: String,
)

/** One retained rejection in its stored representation. */
sealed interface RetainedRejectionInspection {
    val mutationID: String
    val tableName: String
    val recordID: String
    val status: MutationStatus
    val code: MutationRejectionCode

    data class Current(val rejection: RejectedMutationInspection) : RetainedRejectionInspection {
        override val mutationID: String get() = rejection.mutationID
        override val tableName: String get() = rejection.tableName
        override val recordID: String get() = rejection.recordID
        override val status: MutationStatus get() = rejection.status
        override val code: MutationRejectionCode get() = rejection.code
    }

    data class Legacy(val rejection: LegacyRejectionInspection) : RetainedRejectionInspection {
        override val mutationID: String get() = rejection.mutationID
        override val tableName: String get() = rejection.tableName
        override val recordID: String get() = rejection.recordID
        override val status: MutationStatus get() = rejection.status
        override val code: MutationRejectionCode get() = rejection.code
    }
}

data class ConflictEvent(
    val table: String,
    val recordID: String,
    val clientData: Map<String, AnyCodable>?,
    val serverData: Map<String, AnyCodable>?
)

data class ExecResult(val rowsAffected: Int)

data class SQLStatement(
    val sql: String,
    val params: Array<out Any?>? = null
) {
    override fun equals(other: Any?): Boolean {
        if (this === other) return true
        if (other !is SQLStatement) return false
        if (sql != other.sql) return false
        if (params == null && other.params == null) return true
        if (params == null || other.params == null) return false
        return params.contentEquals(other.params)
    }

    override fun hashCode(): Int {
        var result = sql.hashCode()
        result = 31 * result + (params?.contentHashCode() ?: 0)
        return result
    }
}

data class ColumnDef(
    val name: String,
    val type: String,
    val nullable: Boolean = true,
    val defaultValue: String? = null,
    val primaryKey: Boolean = false
)

data class TableOptions(
    val ifNotExists: Boolean = true,
    val withoutRowid: Boolean = false
)

enum class CheckpointMode {
    PASSIVE, FULL, RESTART, TRUNCATE
}

fun interface Cancellable {
    fun cancel()
}

// MARK: - AnyCodable

class AnyCodable(val value: Any?) {
    override fun equals(other: Any?): Boolean {
        if (this === other) return true
        if (other !is AnyCodable) return false
        return when {
            value == null && other.value == null -> true
            value is Boolean && other.value is Boolean -> value == other.value
            value is Number && other.value is Number -> {
                if (isJsonNumber(value) && isJsonNumber(other.value)) {
                    // A value with an exact Long equals only the same exact Long. Other JSON numbers
                    // compare as IEEE Doubles. Float values widen to Double exactly.
                    val left = exactLong(value)
                    val right = exactLong(other.value)
                    if (left != null || right != null) left == right else value.toDouble() == other.value.toDouble()
                } else {
                    value == other.value
                }
            }
            value is String && other.value is String -> value == other.value
            value is List<*> && other.value is List<*> -> value == other.value
            value is Map<*, *> && other.value is Map<*, *> -> value == other.value
            else -> false
        }
    }

    override fun hashCode(): Int = when {
        value is Number && isJsonNumber(value) -> exactLong(value)?.hashCode() ?: value.toDouble().hashCode()
        else -> value?.hashCode() ?: 0
    }

    override fun toString(): String = "AnyCodable($value)"
}

// The serializer writes only these Number types as JSON numbers. It writes other Number
// types as text, so they keep their own equality and hash.
private fun isJsonNumber(value: Number): Boolean =
    value is Int || value is Long || value is Float || value is Double

// This Double is exactly 2^63. Long.MAX_VALUE.toDouble() rounds up to it, so the Long range excludes it.
private const val TWO_POW_63 = 9.223372036854775808E18

// Returns the exact Long for an integral JSON number in the Long range, or null for any other value.
// Negative zero becomes 0.
private fun exactLong(value: Number): Long? = when (value) {
    is Int -> value.toLong()
    is Long -> value
    else -> {
        val real = value.toDouble()
        if (real >= -TWO_POW_63 && real < TWO_POW_63 && real % 1.0 == 0.0) real.toLong() else null
    }
}

object AnyCodableSerializer : KSerializer<AnyCodable> {
    override val descriptor: SerialDescriptor =
        PrimitiveSerialDescriptor("AnyCodable", PrimitiveKind.STRING)

    override fun serialize(encoder: Encoder, value: AnyCodable) {
        val jsonEncoder = encoder as? JsonEncoder
            ?: throw SerializationException("AnyCodable can only be serialized with JSON")
        val element = toJsonElement(value.value)
        jsonEncoder.encodeJsonElement(element)
    }

    override fun deserialize(decoder: Decoder): AnyCodable {
        val jsonDecoder = decoder as? JsonDecoder
            ?: throw SerializationException("AnyCodable can only be deserialized with JSON")
        val element = jsonDecoder.decodeJsonElement()
        return AnyCodable(fromJsonElement(element))
    }

    private fun toJsonElement(value: Any?): JsonElement = when (value) {
        null -> JsonNull
        is Boolean -> JsonPrimitive(value)
        is Int -> JsonPrimitive(value)
        is Long -> JsonPrimitive(value)
        is Double -> JsonPrimitive(value)
        is Float -> JsonPrimitive(value.toDouble())
        is String -> JsonPrimitive(value)
        is List<*> -> JsonArray(value.map { toJsonElement(it) })
        is Map<*, *> -> JsonObject(value.entries.associate { (k, v) ->
            k.toString() to toJsonElement(v)
        })
        is AnyCodable -> toJsonElement(value.value)
        else -> JsonPrimitive(value.toString())
    }

    private fun fromJsonElement(element: JsonElement): Any? = when (element) {
        is JsonNull -> null
        is JsonPrimitive -> {
            when {
                element.isString -> element.content
                element.content == "true" || element.content == "false" -> element.boolean
                element.content.contains('.') -> element.double
                else -> element.long
            }
        }
        is JsonArray -> element.map { fromJsonElement(it) }
        is JsonObject -> element.mapValues { fromJsonElement(it.value) }
    }
}
