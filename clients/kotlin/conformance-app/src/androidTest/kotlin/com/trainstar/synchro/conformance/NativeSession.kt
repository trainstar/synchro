@file:OptIn(com.trainstar.synchro.inspection.SynchroProofApi::class)

package com.trainstar.synchro.conformance

import android.content.Context
import android.database.Cursor
import android.database.sqlite.SQLiteDatabase
import android.os.Process
import android.util.Base64
import com.trainstar.synchro.AnyCodable
import com.trainstar.synchro.ColumnDef
import com.trainstar.synchro.Operation
import com.trainstar.synchro.RetainedMutationInspection
import com.trainstar.synchro.RetainedRejectionInspection
import com.trainstar.synchro.SchemaRef
import com.trainstar.synchro.SynchroClient
import com.trainstar.synchro.SynchroConfig
import com.trainstar.synchro.SyncEvent
import com.trainstar.synchro.inspection.TransportPauseBarrierException
import com.trainstar.synchro.SyncFailure
import com.trainstar.synchro.SyncStatus
import com.trainstar.synchro.TableOptions
import com.trainstar.synchro.inspection.ClientStateCaptureInspection
import com.trainstar.synchro.inspection.RebuildAttemptInspection
import com.trainstar.synchro.inspection.RebuildReceiptInspection
import com.trainstar.synchro.inspection.RowMetadataInspection
import com.trainstar.synchro.inspection.ScopeRowInspection
import com.trainstar.synchro.inspection.ScopeStateInspection
import com.trainstar.synchro.inspection.SynchroInspection
import com.trainstar.synchro.inspection.TransportObservationCollector
import com.trainstar.synchro.inspection.TransportOperationClass
import com.trainstar.synchro.inspection.provenanceMaintenanceWorkCursor
import com.trainstar.synchro.inspection.withTransportObservation
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.runBlocking
import kotlinx.serialization.SerializationException
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonNull
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.boolean
import kotlinx.serialization.json.buildJsonArray
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.double
import kotlinx.serialization.json.encodeToJsonElement
import kotlinx.serialization.json.long
import kotlinx.serialization.json.put
import java.io.Closeable
import java.io.File
import java.nio.ByteBuffer
import java.security.MessageDigest
import java.time.Instant
import java.util.Locale
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.atomic.AtomicBoolean

private const val MAXIMUM_ERROR_DETAIL_CHARACTERS = 512

private fun boundedErrorDetail(error: Throwable): String {
    val className = error::class.java.name
    val message = error.message
    val detail = if (message.isNullOrEmpty()) className else "$className: $message"
    return detail.take(MAXIMUM_ERROR_DETAIL_CHARACTERS)
}

internal class NativeSession(private val context: Context) : Closeable {
    private val json = Json {
        ignoreUnknownKeys = false
        isLenient = false
    }
    private val sessions = mutableMapOf<String, ClientSession>()

    fun execute(source: String): String = try {
        require(source.toByteArray(Charsets.UTF_8).size <= MAXIMUM_COMMAND_BYTES) { "command is too large" }
        val command = json.parseToJsonElement(source).requireObject("command")
        val sessionID = command.requiredString("session_id")
        require(SESSION_ID.matches(sessionID)) { "session ID is invalid" }
        val clientCommand = JsonObject(command.filterKeys { it != "session_id" })
        val operation = clientCommand.requiredString("operation")
        val session = synchronized(sessions) {
            sessions[sessionID] ?: run {
                require(operation == "open") { "client session is not open" }
                ClientSession(context).also { sessions[sessionID] = it }
            }
        }
        val response = session.execute(json.encodeToString(JsonObject.serializer(), clientCommand))
        // A closed client releases its session identity, so a later open with the
        // same identity starts a new client rather than reusing a closed one. The
        // client closes after its response is complete.
        if (operation == "close") {
            synchronized(sessions) { sessions.remove(sessionID) }
            session.close()
        }
        response
    } catch (_: SerializationException) {
        errorResponse("invalid_command")
    } catch (_: IllegalArgumentException) {
        errorResponse("invalid_command")
    } catch (_: IllegalStateException) {
        errorResponse("invalid_command")
    } catch (error: Throwable) {
        errorResponse("execution_failed", boundedErrorDetail(error))
    }

    override fun close() {
        val values = synchronized(sessions) {
            sessions.values.toList().also { sessions.clear() }
        }
        values.forEach { it.close() }
    }

    private fun errorResponse(code: String): String = json.encodeToString(
        JsonObject.serializer(),
        buildJsonObject {
            put("schema_version", SCHEMA_VERSION)
            put("outcome", "error")
            put("result", JsonNull)
            put("error_code", code)
            put("error_detail", JsonNull)
        },
    )

    private fun errorResponse(code: String, detail: String): String = json.encodeToString(
        JsonObject.serializer(),
        buildJsonObject {
            put("schema_version", SCHEMA_VERSION)
            put("outcome", "error")
            put("result", JsonNull)
            put("error_code", code)
            put("error_detail", detail)
        },
    )

    internal companion object {
        const val SCHEMA_VERSION = ClientSession.SCHEMA_VERSION
        const val MAXIMUM_COMMAND_BYTES = ClientSession.MAXIMUM_COMMAND_BYTES
        const val MAXIMUM_RESPONSE_BYTES = ClientSession.MAXIMUM_RESPONSE_BYTES
        val CALL_ID = ClientSession.CALL_ID
        val IDENTIFIER = ClientSession.IDENTIFIER
        private val SESSION_ID = Regex("[A-Za-z0-9._-]{1,128}")
    }
}

private class ClientSession(private val context: Context) : Closeable {
    private val json = Json {
        ignoreUnknownKeys = false
        isLenient = false
    }
    private val callScope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
    private var client: SynchroClient? = null
    private var eventSubscription: com.trainstar.synchro.Cancellable? = null
    private val events = CopyOnWriteArrayList<JsonObject>()
    private val eventsOverflowed = AtomicBoolean()
    private var transportObservations: TransportObservationCollector? = null
    private var databaseFile: File? = null
    private val calls = ClientCallLifecycle(
        callScope,
        invokeMethod = { _, method -> dispatchMethod(requireClient(), method) },
        readStatus = { requireClient().getSyncStatus() },
    )

    fun execute(source: String): String {
        val response = try {
            require(source.toByteArray(Charsets.UTF_8).size <= MAXIMUM_COMMAND_BYTES) { "command is too large" }
            val command = json.parseToJsonElement(source).requireObject("command")
            val result = executeCommand(command)
            passedResponse(result)
        } catch (_: CaptureQueryException) {
            errorResponse("capture_query_failed")
        } catch (_: CaptureCardinalityException) {
            errorResponse("capture_row_cardinality")
        } catch (error: TransportPauseBarrierException) {
            errorResponse("transport_pause_${error.error.name.lowercase(Locale.US)}")
        } catch (_: SerializationException) {
            errorResponse("invalid_command")
        } catch (_: IllegalArgumentException) {
            errorResponse("invalid_command")
        } catch (_: IllegalStateException) {
            errorResponse("invalid_command")
        } catch (error: Throwable) {
            errorResponse("execution_failed", boundedErrorDetail(error))
        }
        return encodeBounded(response)
    }

    override fun close() {
        transportObservations?.cancelPauseBarrier()
        transportObservations = null
        callScope.cancel()
        runBlocking { calls.joinAll() }
        eventSubscription?.cancel()
        eventSubscription = null
        client?.close()
        client = null
    }

    private fun executeCommand(command: JsonObject): JsonObject {
        require(command.requiredInt("schema_version") == SCHEMA_VERSION) { "schema version is invalid" }
        return when (command.requiredString("operation")) {
            "open" -> open(command)
            "close" -> closeClient(command)
            "local-action" -> localAction(command)
            "begin-call" -> beginCall(command)
            "await-call" -> awaitCall(command)
            "lifecycle" -> lifecycle(command)
            "arm-transport-pause" -> armTransportPause(command)
            "await-transport-pause" -> awaitTransportPause(command)
            "override-rebuild-cursor" -> overrideRebuildCursor(command)
            "resume-transport-pause" -> resumeTransportPause(command)
            "transport-snapshot" -> transportSnapshot(command)
            "capture" -> capture(command)
            else -> throw IllegalArgumentException("operation is unsupported")
        }.withSessionObservations()
    }

    private fun open(command: JsonObject): JsonObject {
        command.requireAllowed(
            "schema_version", "operation", "database_key", "database_mode", "server_url",
            "auth_token", "client_id", "seed_database_name", "platform", "app_version",
            "pull_page_size", "push_batch_size", "transport_capacity", "local_fixture",
        )
        check(client == null) { "client is already open" }
        val databaseKey = command.requiredString("database_key")
        require(databaseKey.isNotEmpty() && databaseKey.length <= 128 && File(databaseKey).name == databaseKey) {
            "database key is invalid"
        }
        val file = context.getDatabasePath(databaseKey)
        val databaseMode = command.requiredString("database_mode")
        val fixture = command["local_fixture"]?.let { element ->
            require(databaseMode == "create" && element is JsonObject) { "local fixture requires database creation" }
            element.requireAllowed("table_name", "id", "value")
            val table = element.requiredString("table_name")
            val id = element.requiredString("id")
            val value = element.requiredString("value")
            require(table.length in 1..128 && table.matches(Regex("[A-Za-z_][A-Za-z0-9_]*")) && !isReservedTable(table)) {
                "local fixture table is invalid"
            }
            require(id.isNotEmpty() && id.toByteArray(Charsets.UTF_8).size <= 256 &&
                value.isNotEmpty() && value.toByteArray(Charsets.UTF_8).size <= 1024) { "local fixture row is invalid" }
            Triple(table, id, value)
        }
        when (databaseMode) {
            "create" -> context.deleteDatabase(databaseKey)
            "reuse" -> context.deleteDatabase(databaseKey)
            "existing" -> require(file.isFile) { "existing database is unavailable" }
            else -> throw IllegalArgumentException("database mode is invalid")
        }
        val upstream = command.requiredString("server_url")
        require(upstream.length <= 4_096 && (upstream.startsWith("http://") || upstream.startsWith("https://"))) {
            "server URL is invalid"
        }
        val authToken = command.requiredString("auth_token")
        val clientID = command.requiredString("client_id")
        val platform = command.optionalString("platform") ?: "android"
        val appVersion = command.optionalString("app_version") ?: "0.3.0"
        val pullPageSize = command.optionalInt("pull_page_size") ?: 100
        val pushBatchSize = command.optionalInt("push_batch_size") ?: 100
        val seedDatabaseName = command.optionalString("seed_database_name")
        require(authToken.isNotEmpty() && authToken.length <= 16_384) { "auth token is invalid" }
        require(clientID.isNotEmpty() && clientID.length <= 128) { "client ID is invalid" }
        require(platform.isNotEmpty() && platform.length <= 128) { "platform is invalid" }
        require(appVersion.isNotEmpty() && appVersion.length <= 128) { "app version is invalid" }
        require(pullPageSize in 1..1_000) { "pull page size is invalid" }
        require(pushBatchSize in 1..1_000) { "push batch size is invalid" }
        val seedDatabasePath = seedDatabaseName?.let { name ->
            require(name.length in 1..128 && File(name).name == name) { "seed database name is invalid" }
            File(context.filesDir, name).also { seed ->
                require(seed.isFile && !seed.isDirectory) { "seed database is unavailable" }
            }.absolutePath
        }
        require((databaseMode == "reuse") == (seedDatabasePath != null)) { "seed database mode is invalid" }
        val transportCapacity = command.optionalInt("transport_capacity") ?: DEFAULT_TRANSPORT_CAPACITY
        require(transportCapacity in 1..MAXIMUM_TRANSPORT_CAPACITY) { "transport capacity is invalid" }
        val collector = TransportObservationCollector(transportCapacity)
        val newClient = try {
            SynchroClient(
                SynchroConfig(
                    dbPath = file.absolutePath,
                    serverURL = upstream,
                    authProvider = { authToken },
                    clientID = clientID,
                    platform = platform,
                    appVersion = appVersion,
                    // Scenarios own the pull sequence. A positive interval also enables live wakeups.
                    syncInterval = 0.0,
                    pushDebounce = 3_600.0,
                    pullPageSize = pullPageSize,
                    pushBatchSize = pushBatchSize,
                    seedDatabasePath = seedDatabasePath,
                ).withTransportObservation(collector),
                context,
            )
        } catch (error: Throwable) {
            collector.cancelPauseBarrier()
            throw error
        }
        databaseFile = file
        transportObservations = collector
        client = newClient
        fixture?.let { (table, id, value) ->
            newClient.createTable(table, listOf(
                ColumnDef("id", "TEXT", nullable = false, primaryKey = true),
                ColumnDef("value", "TEXT", nullable = false),
            ), TableOptions(ifNotExists = false))
            newClient.execute("INSERT INTO ${quoteIdentifier(table)} (id, value) VALUES (?, ?)", arrayOf(id, value))
        }
        eventSubscription = newClient.onSyncEvent { event ->
            synchronized(events) {
                if (events.size < MAXIMUM_EVENTS) {
                    events += normalizeEvent(event)
                } else {
                    eventsOverflowed.set(true)
                }
            }
        }
        return operationResult()
    }

    private fun localAction(command: JsonObject): JsonObject {
        command.requireOnly("schema_version", "operation", "local_action")
        val action = command.requiredObject("local_action")
        action.requireOnly("operation", "table_name", "primary_key_field", "primary_key", "fields", "authored_columns")
        val operation = action.requiredString("operation")
        require(operation in setOf("insert", "update", "delete")) { "local operation is invalid" }
        val tableName = action.requiredIdentifier("table_name")
        val primaryKeyField = action.requiredIdentifier("primary_key_field")
        require(!isReservedTable(tableName)) { "reserved table is unavailable" }
        val primaryKey = decodeTypedValue(action.requiredObject("primary_key"))
        require(primaryKey != null) { "primary key is null" }
        val fieldsObject = action.requiredObject("fields")
        require(fieldsObject.size <= MAXIMUM_FIELDS) { "too many local fields" }
        val fields = fieldsObject.mapValues { (_, value) -> decodeTypedValue(value.requireObject("field value")) }.toMutableMap()
        fields.remove(primaryKeyField)?.let { supplied ->
            require(valuesEqual(supplied, primaryKey)) { "primary key values differ" }
        }
        val authoredColumns = (action.optionalArray("authored_columns")
            ?: throw IllegalArgumentException("authored_columns is required")).map { element ->
            val name = (element as? JsonPrimitive)?.takeIf { it.isString }?.content
            require(name != null && IDENTIFIER.matches(name)) { "authored column is invalid" }
            require(fields.containsKey(name)) { "authored column is not a supplied field" }
            name
        }
        require(authoredColumns.size == authoredColumns.toSet().size) { "authored columns repeat" }
        val client = requireClient()
        val retainedMutationIDs = if (operation == "delete") {
            client.inspectRetainedMutationRecords().mapTo(mutableSetOf()) { it.mutationID }
        } else {
            emptySet()
        }
        val rowsAffected = when (operation) {
            "insert" -> {
                val names = fields.keys.sorted()
                val columns = (listOf(primaryKeyField) + names).joinToString(", ") { quoteIdentifier(it) }
                val placeholders = List(names.size + 1) { "?" }.joinToString(", ")
                client.authoredWriteTransaction(tableName, operation, authoredColumns) { transaction ->
                    transaction.execute(
                        "INSERT INTO ${quoteIdentifier(tableName)} ($columns) VALUES ($placeholders)",
                        arrayOf(primaryKey, *names.map { fields[it] }.toTypedArray()),
                    )
                }.rowsAffected
            }
            "update" -> {
                require(fields.isNotEmpty()) { "update fields are empty" }
                val names = fields.keys.sorted()
                val assignments = names.joinToString(", ") { "${quoteIdentifier(it)} = ?" }
                client.authoredWriteTransaction(tableName, operation, authoredColumns) { transaction ->
                    transaction.execute(
                        "UPDATE ${quoteIdentifier(tableName)} SET $assignments WHERE ${quoteIdentifier(primaryKeyField)} = ?",
                        arrayOf(*names.map { fields[it] }.toTypedArray(), primaryKey),
                    )
                }.rowsAffected
            }
            else -> {
                require(fields.isEmpty()) { "delete fields are not empty" }
                client.authoredWriteTransaction(tableName, operation, authoredColumns) { transaction ->
                    transaction.execute(
                        "DELETE FROM ${quoteIdentifier(tableName)} WHERE ${quoteIdentifier(primaryKeyField)} = ?",
                        arrayOf(primaryKey),
                    )
                }.rowsAffected
            }
        }
        val recordID = when (primaryKey) {
            is String -> primaryKey
            is Boolean -> if (primaryKey) "1" else "0"
            is ByteArray -> Base64.encodeToString(primaryKey, Base64.URL_SAFE or Base64.NO_WRAP or Base64.NO_PADDING)
            is Byte, is Short, is Int, is Long -> (primaryKey as Number).toLong().toString()
            is Float, is Double -> (primaryKey as Number).toDouble().toString()
            else -> throw IllegalArgumentException("primary key record identity is unsupported")
        }
        val retainedDelete = operation == "delete" && rowsAffected == 0 && client.inspectRetainedMutationRecords().any {
            it.mutationID !in retainedMutationIDs && it.tableName == tableName && it.recordID == recordID && it.operation == Operation.DELETE
        }
        check(rowsAffected == 1 || retainedDelete) { "local action affected an unexpected row count" }
        return operationResult(rowsAffected, retainedDelete)
    }

    private fun beginCall(command: JsonObject): JsonObject {
        command.requireOnly("schema_version", "operation", "call_id", "method")
        val observation = calls.begin("current", command.requiredCallID(), command.requiredString("method"))
        return callResult(observation)
    }

    private fun awaitCall(command: JsonObject): JsonObject {
        command.requireOnly("schema_version", "operation", "call_id")
        val observation = runBlocking { calls.await("current", command.requiredCallID()) }
        return callResult(observation)
    }

    // One instrumentation process serves every client, so releasing one client
    // closes that client alone. Closing the process would end the other clients
    // a scenario still holds.
    private fun closeClient(command: JsonObject): JsonObject {
        command.requireOnly("schema_version", "operation")
        requireClient()
        // The response reports the client state and its observations, so the
        // client closes only after the caller owns that response.
        return stateResult()
    }

    private fun lifecycle(command: JsonObject): JsonObject {
        command.requireOnly("schema_version", "operation", "lifecycle_operation")
        val client = requireClient()
        when (command.requiredString("lifecycle_operation")) {
            "stop" -> runBlocking { client.stop() }
            "enter-background" -> client.onApplicationBackground()
            "enter-foreground" -> runBlocking { client.enterForeground() }
            else -> throw IllegalArgumentException("lifecycle operation is invalid")
        }
        return stateResult()
    }

    private fun armTransportPause(command: JsonObject): JsonObject {
        command.requireOnly("schema_version", "operation", "transport_operation")
        val collector = requireTransportObservations()
        val target = command.requiredString("transport_operation")
        val checkpoint = com.trainstar.synchro.inspection.MigrationCheckpoint.fromWire(target)
        if (checkpoint != null) collector.armPause(checkpoint) else collector.armPause(command.requiredTransportOperation())
        return transportControlResult()
    }

    private fun awaitTransportPause(command: JsonObject): JsonObject {
        command.requireOnly("schema_version", "operation", "transport_operation")
        runBlocking {
            val collector = requireTransportObservations()
            val checkpoint = com.trainstar.synchro.inspection.MigrationCheckpoint.fromWire(command.requiredString("transport_operation"))
            if (checkpoint != null) {
                collector.awaitPause(checkpoint, TRANSPORT_PAUSE_TIMEOUT_MILLIS)
            } else {
                collector.awaitPause(command.requiredTransportOperation(), TRANSPORT_PAUSE_TIMEOUT_MILLIS)
            }
        }
        return transportControlResult()
    }

    private fun resumeTransportPause(command: JsonObject): JsonObject {
        command.requireOnly("schema_version", "operation")
        requireTransportObservations().resumePause()
        return transportControlResult()
    }

    private fun overrideRebuildCursor(command: JsonObject): JsonObject {
        command.requireOnly("schema_version", "operation", "rebuild_cursor_override")
        requireTransportObservations().overridePausedRebuildCursor(command.requiredString("rebuild_cursor_override"))
        return transportControlResult()
    }

    private fun transportSnapshot(command: JsonObject): JsonObject {
        command.requireOnly("schema_version", "operation")
        return transportControlResult()
    }

    private fun transportControlResult(): JsonObject {
        // A transport barrier can suspend a call that owns the database write lock.
        // Control responses must not open an inspection transaction.
        requireClient()
        requireTransportObservations()
        return buildJsonObject {}
    }

    private fun capture(command: JsonObject): JsonObject {
        command.requireOnly("schema_version", "operation", "row_selectors")
        val selectors = command.optionalArray("row_selectors") ?: JsonArray(emptyList())
        require(selectors.size <= MAXIMUM_SELECTORS) { "too many row selectors" }
        val client = requireClient()
        // Keep counts, details, and application rows on one snapshot while a
        // reconnect can renew the client generation.
        return client.transaction {
            captureInTransaction(client, selectors)
        }
    }

    private fun captureInTransaction(client: SynchroClient, selectors: JsonArray): JsonObject {
        val retainedMutationCount = client.retainedMutationCount()
        val capture = SynchroInspection(client).captureState(MAXIMUM_RECORDS)
        if (capture.physicalSchemaTruncated) throw CaptureQueryException()
        val syncedTables = capture.physicalSchema.map { it.tableName }.toSet()
        val validatedSelectors = selectors.map { value ->
            val selector = value.requireObject("row selector")
            selector.requireOnly("table_name", "primary_key_field", "primary_key")
            val table = selector.requiredIdentifier("table_name")
            val field = selector.requiredIdentifier("primary_key_field")
            require(!isReservedTable(table)) { "reserved table is unavailable" }
            val primaryKey = decodeTypedValue(selector.requiredObject("primary_key"))
            require(primaryKey != null) { "primary key is null" }
            Triple(table, field, primaryKey)
        }
        var applicationRowCount = capture.applicationRowCount.toLong()
        if (applicationRowCount < 0) throw CaptureCardinalityException()
        (validatedSelectors.map { it.first }.toSet() - syncedTables).forEach { table ->
            val counts = try {
                client.query("SELECT COUNT(*) AS row_count FROM ${quoteIdentifier(table)}")
            } catch (_: Throwable) {
                throw CaptureQueryException()
            }
            val count = counts.singleOrNull()?.get("row_count") as? Long
                ?: throw CaptureCardinalityException()
            if (count < 0 || count > Int.MAX_VALUE.toLong() - applicationRowCount) {
                throw CaptureCardinalityException()
            }
            applicationRowCount += count
        }
        val durableStateFingerprint = durableStateFingerprint()
        val retainedMutations = if (retainedMutationCount <= MAXIMUM_RECORDS) {
            client.inspectRetainedMutationRecords()
        } else {
            null
        }
        val rejectedMutations = if (capture.rejectedMutationCount <= MAXIMUM_RECORDS) {
            client.inspectRejectedMutationRecords()
        } else {
            null
        }
        val scopedTables = capture.scopeRows
            .takeUnless { capture.scopeRowsTruncated }
            ?.map { it.tableName }
            ?.toSet()
            ?: emptySet()
        val capturedRows = mutableListOf<Map<String, Any?>>()
        if (applicationRowCount <= MAXIMUM_ROWS) {
            validatedSelectors.forEach { (table, field, primaryKey) ->
                if (table in scopedTables) return@forEach
                val selected = try {
                    client.query(
                        "SELECT * FROM ${quoteIdentifier(table)} WHERE ${quoteIdentifier(field)} = ?",
                        arrayOf(primaryKey),
                    )
                } catch (_: Throwable) {
                    throw CaptureQueryException()
                }
                if (selected.size > 1) throw CaptureCardinalityException()
                selected.firstOrNull()?.let { capturedRows.add(it) }
            }
            scopedTables.sorted().forEach { table ->
                require(!isReservedTable(table)) { "reserved table is unavailable" }
                val selected = try {
                    client.query("SELECT * FROM ${quoteIdentifier(table)}")
                } catch (_: Throwable) {
                    throw CaptureQueryException()
                }
                capturedRows.addAll(selected)
            }
        }
        require(capturedRows.size <= MAXIMUM_ROWS) { "too many captured rows" }
        return stateResult(
            applicationRows = buildJsonArray { capturedRows.forEach { add(normalizeRow(it)) } },
            applicationRowStorageClasses = buildJsonArray { capturedRows.forEach { add(storageClasses(it)) } },
            captureState = capture.copy(applicationRowCount = applicationRowCount.toInt()),
            retainedMutations = retainedMutations,
            retainedMutationCount = retainedMutationCount,
            rejectedMutations = rejectedMutations,
            durableStateFingerprint = durableStateFingerprint,
        )
    }

    private fun stateResult(
        rowsAffected: Int? = null,
        applicationRows: JsonArray? = null,
        applicationRowStorageClasses: JsonArray? = null,
        captureState: ClientStateCaptureInspection? = null,
        retainedMutations: List<RetainedMutationInspection>? = null,
        retainedMutationCount: Int? = null,
        rejectedMutations: List<RetainedRejectionInspection>? = null,
        durableStateFingerprint: String? = null,
    ): JsonObject {
        val client = requireClient()
        val capture = captureState ?: SynchroInspection(client).captureState(MAXIMUM_RECORDS)
        val stateFingerprint = durableStateFingerprint ?: this.durableStateFingerprint()
        val retainedCount = retainedMutationCount ?: client.retainedMutationCount()
        val pending = retainedMutations ?: when {
            retainedCount == 0 -> emptyList()
            retainedCount <= MAXIMUM_RECORDS -> client.inspectRetainedMutationRecords()
            else -> null
        }
        val rejected = rejectedMutations ?: when {
            capture.rejectedMutationCount == 0 -> emptyList()
            capture.rejectedMutationCount <= MAXIMUM_RECORDS -> client.inspectRejectedMutationRecords()
            else -> null
        }
        val scopeStates = capture.scopeStates.takeUnless { capture.scopeStatesTruncated }
        val scopeRows = capture.scopeRows.takeUnless { capture.scopeRowsTruncated }
        val metadata = capture.rowMetadata.takeUnless { capture.rowMetadataTruncated }
        val provenance = if (scopeRows != null && metadata != null) {
            provenanceRecords(scopeRows, metadata)
        } else {
            null
        }
        val rebuildAttempts = capture.rebuildAttempts.takeUnless { capture.rebuildAttemptsTruncated }
        val rebuildReceiptProofs = capture.rebuildReceipts.takeUnless { capture.rebuildReceiptsTruncated }
        require(pending?.all { it !is RetainedMutationInspection.Current || it.mutation.authoredFields.size <= MAXIMUM_FIELDS } != false) {
            "inspection fields are too large"
        }
        return buildJsonObject {
            put("status", client.getSyncStatus().state.wireName)
            rowsAffected?.let { put("rows_affected", it) }
            put("pending_change_count", client.pendingChangeCount())
            put("application_row_count", capture.applicationRowCount)
            put("mutation_ledger_count", capture.mutationLedgerCount)
            put("retained_mutation_count", retainedCount)
            put("mutation_outcome_count", capture.mutationOutcomeCount)
            put("sealed_batch_count", capture.sealedBatchCount)
            put("rejected_mutation_count", capture.rejectedMutationCount)
            put("scope_state_count", capture.scopeStateCount)
            put("scope_row_count", capture.scopeRowCount)
            put("provenance_count", capture.provenanceCount)
            put("row_metadata_count", capture.rowMetadataCount)
            put("rebuild_attempt_count", capture.rebuildAttemptCount)
            put("rebuild_receipt_count", capture.rebuildReceiptCount)
            put("capture_overflowed", capture.overflowed)
            put("durable_state_fingerprint", stateFingerprint)
            if (capture.applicationRowCount <= MAXIMUM_ROWS) applicationRows?.let { put("application_rows", it) }
            if (capture.applicationRowCount <= MAXIMUM_ROWS) applicationRowStorageClasses?.let { put("application_row_storage_classes", it) }
            pending?.let { put("retained_mutations", normalizePending(it)) }
            rejected?.let { put("rejected_mutations", normalizeRejected(it)) }
            capture.schema?.let { put("schema", normalizeSchema(it)) }
            put("migration_journal", capture.migrationJournal?.let {
                json.encodeToJsonElement(com.trainstar.synchro.inspection.MigrationJournalInspection.serializer(), it)
            } ?: JsonNull)
            put("migration_journal_truncated", capture.migrationJournalTruncated)
            put("physical_schema", buildJsonArray {
                capture.physicalSchema.forEach {
                    add(json.encodeToJsonElement(com.trainstar.synchro.inspection.PhysicalSchemaColumnInspection.serializer(), it))
                }
            })
            put("physical_schema_truncated", capture.physicalSchemaTruncated)
            put("accepted_mutation_outcomes", buildJsonObject {
                capture.acceptedMutationOutcomes.forEach { (id, outcome) -> put(id, outcome) }
            })
            put("accepted_mutation_outcomes_truncated", capture.acceptedMutationOutcomesTruncated)
            scopeStates?.let { put("scope_states", normalizeScopes(it)) }
            scopeRows?.let { put("scope_rows", normalizeScopeRows(it)) }
            metadata?.let { put("row_metadata", normalizeRowMetadata(it)) }
            scopeStates?.let { put("checkpoints", normalizeCheckpoints(it)) }
            provenance?.let { put("provenance", normalizeProvenance(it)) }
            rebuildAttempts?.let { put("rebuild_attempts", normalizeRebuildAttempts(it)) }
            rebuildReceiptProofs?.let {
                put("rebuild_receipts", normalizeRebuildReceiptFacts(it))
                put("rebuild_receipt_proofs", normalizeRebuildReceiptProofs(it))
            }
            put("provenance_maintenance_work_cursor", capture.provenanceMaintenanceWorkCursor)
            put("events", JsonArray(events.toList()))
            put("events_overflowed", eventsOverflowed.get())
            blockingFailure(client.getSyncStatus())?.let { put("failure", normalizeFailure(it)) }
        }
    }

    private fun operationResult(rowsAffected: Int? = null, retainedDeleteCaptured: Boolean = false): JsonObject {
        val client = requireClient()
        return buildJsonObject {
            put("status", client.getSyncStatus().state.wireName)
            rowsAffected?.let { put("rows_affected", it) }
            if (retainedDeleteCaptured) put("retained_delete_captured", true)
            put(
                "provenance_maintenance_work_cursor",
                client.provenanceMaintenanceWorkCursor(),
            )
        }
    }

    private fun JsonObject.withSessionObservations(): JsonObject = buildJsonObject {
        this@withSessionObservations.forEach { (key, value) -> put(key, value) }
        put("process_id", Process.myPid().toString())
        databaseFile?.let { put("database_identity_fingerprint", databaseIdentityFingerprint()) }
        transportObservations?.let { put("transport_observations", normalizeTransportSnapshot(it)) }
    }

    private fun normalizeTransportSnapshot(collector: TransportObservationCollector): JsonObject {
        val snapshot = collector.snapshot()
        return buildJsonObject {
            put("observations", buildJsonArray {
                snapshot.observations.forEach { value ->
                    add(buildJsonObject {
                        put("sequence", value.sequence)
                        put("operation_class", value.operationClass.name.lowercase(Locale.US))
                        put("status_code", value.statusCode)
                        put("error_code", value.errorCode?.let(::JsonPrimitive) ?: JsonNull)
                        put("retryable", value.retryable?.let(::JsonPrimitive) ?: JsonNull)
                        put("duration_nanoseconds", value.durationNanoseconds)
                        value.cursorFingerprints?.let { fingerprints ->
                            put("cursor_fingerprints", buildJsonArray {
                                fingerprints.forEach { add(JsonPrimitive(it)) }
                            })
                        }
                        value.cursorFingerprintsComplete?.let { put("cursor_fingerprints_complete", it) }
                        value.requestFacts?.let { put("request_facts", json.encodeToJsonElement(it)) }
                        value.rebuildResponseFacts?.let {
                            put("rebuild_response_facts", json.encodeToJsonElement(it))
                        }
                        value.pullResponseFacts?.let { put("pull_response_facts", json.encodeToJsonElement(it)) }
                        value.connectResponseFacts?.let { put("connect_response_facts", json.encodeToJsonElement(it)) }
                    })
                }
            })
            put("overflowed", snapshot.overflowed)
            put("sequence_checkpoint", snapshot.sequenceCheckpoint)
        }
    }

    private suspend fun dispatchMethod(client: SynchroClient, method: String) {
        when (method) {
            "start" -> client.start()
            "sync-now" -> client.syncNow()
            "retry-after-error" -> client.retry()
            "reset-schema-and-start" -> client.resetSchema()
            else -> throw IllegalArgumentException("synchronization method is invalid")
        }
    }

    private fun callResult(value: ClientCallObservation): JsonObject = buildJsonObject {
        put("call_id", value.callID)
        put("state", value.state)
        value.completion?.let { put("completion", it.wireName) }
        value.errorCategory?.let { put("call_error_category", it) }
        client?.let {
            put("status", it.getSyncStatus().state.wireName)
        }
    }

    // The runner wire has only the current record shape. A legacy record fails
    // the capture instead of reaching the harness with invented bindings.
    private fun normalizePending(values: List<RetainedMutationInspection>): JsonArray = buildJsonArray {
        values.map { value ->
            (value as? RetainedMutationInspection.Current)?.mutation
                ?: throw IllegalStateException("legacy retained mutation is outside the runner wire")
        }.sortedBy { it.localOrder }.forEach { value ->
            add(buildJsonObject {
                put("mutation_id", value.mutationID)
                put("local_order", value.localOrder)
                put("table_id", value.tableID)
                put("table_name", value.tableName)
                put("record_id", value.recordID)
                put("primary_key_field_id", value.primaryKeyFieldID)
                put("primary_key_logical_type", value.primaryKeyLogicalType)
                put("operation", value.operation.name.lowercase(Locale.US))
                put("authored_schema", normalizeSchema(value.authoredSchema))
                put("base_version", value.baseVersion?.let(::JsonPrimitive) ?: JsonNull)
                put("client_version", value.clientVersion)
                put("status", value.status.name.lowercase(Locale.US))
                put("source_kind", value.sourceKind)
                put("depends_on_mutation_id", value.dependsOnMutationID?.let(::JsonPrimitive) ?: JsonNull)
                put("normalized_mutation_id", value.normalizedMutationID?.let(::JsonPrimitive) ?: JsonNull)
                put("sealed_batch_id", value.sealedBatchID?.let(::JsonPrimitive) ?: JsonNull)
                put("sealed_ordinal", value.sealedOrdinal?.let(::JsonPrimitive) ?: JsonNull)
                put("authored_fields", buildJsonArray {
                    value.authoredFields.sortedBy { it.fieldID }.forEach { field ->
                        add(buildJsonObject {
                            put("field_id", field.fieldID)
                            put("logical_type", field.logicalType)
                            put("value", normalizeValue(field.value))
                        })
                    }
                })
            })
        }
    }

    // A legacy rejection has no exact mutation or rejection, so it fails the capture.
    private fun normalizeRejected(values: List<RetainedRejectionInspection>): JsonArray = buildJsonArray {
        values.map { value ->
            (value as? RetainedRejectionInspection.Current)?.rejection
                ?: throw IllegalStateException("legacy rejected mutation is outside the runner wire")
        }.sortedBy { it.mutationID }.forEach { value ->
            add(buildJsonObject {
                put("mutation_id", value.mutationID)
                put("table_name", value.tableName)
                put("record_id", value.recordID)
                put("status", value.status.name.lowercase(Locale.US))
                put("code", value.code.name.lowercase(Locale.US))
                put("message", value.message?.let(::JsonPrimitive) ?: JsonNull)
                put("server_row", value.serverRowJSON?.let(::parseJSON) ?: JsonNull)
                put("server_version", value.serverVersion?.let(::JsonPrimitive) ?: JsonNull)
                put("mutation", parseJSON(value.mutationJSON))
                put("rejection", parseJSON(value.rejectionJSON))
                put("created_at", value.createdAt)
                put("updated_at", value.updatedAt)
            })
        }
    }

    private fun normalizeScopes(values: List<ScopeStateInspection>): JsonArray = buildJsonArray {
        values.forEach { value ->
            add(buildJsonObject {
                put("scope_id", value.scopeID)
                put("cursor", value.cursor?.let(::JsonPrimitive) ?: JsonNull)
                put("checksum", value.checksum?.let(::JsonPrimitive) ?: JsonNull)
                put("generation", value.generation)
                put("local_checksum", value.localChecksum)
            })
        }
    }

    private fun normalizeScopeRows(values: List<ScopeRowInspection>): JsonArray = buildJsonArray {
        values.forEach { value ->
            add(buildJsonObject {
                put("scope_id", value.scopeID)
                put("table_name", value.tableName)
                put("record_id", value.recordID)
                put("checksum", value.checksum)
                put("generation", value.generation)
            })
        }
    }

    private fun normalizeRowMetadata(values: List<RowMetadataInspection>): JsonArray = buildJsonArray {
        values.forEach { value ->
            add(buildJsonObject {
                put("table_name", value.tableName)
                put("record_id", value.recordID)
                put("server_version", value.serverVersion)
                put("row_checksum", value.rowChecksum?.let(::JsonPrimitive) ?: JsonNull)
            })
        }
    }

    private fun normalizeCheckpoints(values: List<ScopeStateInspection>): JsonArray = buildJsonArray {
        values.forEach { value ->
            add(buildJsonObject {
                put("scope_id", value.scopeID)
                put("cursor", value.cursor?.let(::JsonPrimitive) ?: JsonNull)
                put("checksum", value.checksum?.let(::JsonPrimitive) ?: JsonNull)
                put("local_checksum", value.localChecksum)
            })
        }
    }

    private fun normalizeProvenance(values: List<ProvenanceRecord>): JsonArray = buildJsonArray {
        values.forEach { value ->
            add(buildJsonObject {
                put("table_name", value.tableName)
                put("record_id", value.recordID)
                put("scope_ids", buildJsonArray { value.scopeIDs.forEach { add(JsonPrimitive(it)) } })
                put("server_version", value.serverVersion?.let(::JsonPrimitive) ?: JsonNull)
            })
        }
    }

    private fun provenanceRecords(
        scopeRows: List<ScopeRowInspection>,
        metadata: List<RowMetadataInspection>,
    ): List<ProvenanceRecord> {
        val versions = metadata.associate { (it.tableName to it.recordID) to it.serverVersion }
        return scopeRows.groupBy { it.tableName to it.recordID }
            .map { (identity, rows) ->
                ProvenanceRecord(
                    tableName = identity.first,
                    recordID = identity.second,
                    scopeIDs = rows.map { it.scopeID }.distinct().sorted(),
                    serverVersion = versions[identity],
                )
            }
            .sortedWith(compareBy<ProvenanceRecord> { it.tableName }.thenBy { it.recordID })
    }

    private fun normalizeRebuildAttempts(values: List<RebuildAttemptInspection>): JsonArray = buildJsonArray {
        values.forEach { value ->
            add(buildJsonObject {
                put("scope_id", value.scopeID)
                put("rebuild_id", value.rebuildID)
                put("client_generation", value.clientGeneration)
                put("schema_version", value.schemaVersion)
                put("schema_hash", value.schemaHash)
                put("generation", value.generation)
                put("cursor", value.cursor?.let(::JsonPrimitive) ?: JsonNull)
                put("page_limit", value.pageLimit)
            })
        }
    }

    private fun normalizeRebuildReceiptFacts(values: List<RebuildReceiptInspection>): JsonArray = buildJsonArray {
        values.forEach { value ->
            add(buildJsonObject {
                put("rebuild_id_fingerprint", value.rebuildIDFingerprint)
                put("page_count", value.pageCount)
                put("returned_record_count", value.returnedRecordCount)
            })
        }
    }

    private fun normalizeRebuildReceiptProofs(values: List<RebuildReceiptInspection>): JsonArray = buildJsonArray {
        values.forEach { value ->
            add(buildJsonObject {
                put("rebuild_id_fingerprint", value.rebuildIDFingerprint)
                put("page_count", value.pageCount)
                put("returned_record_count", value.returnedRecordCount)
                put("request_chain_valid", value.requestChainExpected == value.requestChainObserved)
                put(
                    "records_in_canonical_order",
                    value.recordIdentitiesHex.size == value.recordIdentitiesHex.toSet().size &&
                        value.recordIdentitiesHex == value.recordIdentitiesHex.sorted(),
                )
                put("row_checksums_valid", value.receivedRowChecksums == value.computedRowChecksums)
                put(
                    "scope_checksum_valid",
                    value.computedScopeChecksum != null && value.computedScopeChecksum == value.finalScopeChecksum,
                )
                put(
                    "final_checksum_matches_local",
                    value.finalScopeChecksum != null &&
                        value.finalScopeChecksum == value.storedScopeChecksum &&
                        value.finalScopeChecksum == value.localScopeChecksum,
                )
            })
        }
    }

    private fun normalizeEvent(event: SyncEvent): JsonObject = buildJsonObject {
        when (event) {
            is SyncEvent.StateChanged -> {
                put("type", "state_changed")
                put("status", event.change.to.wireName)
            }
            is SyncEvent.Backoff -> put("type", "backoff")
            is SyncEvent.SchemaApplying -> {
                put("type", "schema_applying")
                put("source_schema", normalizeSchema(event.schema.source))
                put("target_schema", normalizeSchema(event.schema.target))
                put("schema_action", event.schema.action.name.lowercase(Locale.US))
            }
            is SyncEvent.SchemaApplied -> {
                put("type", "schema_applied")
                put("source_schema", normalizeSchema(event.schema.source))
                put("target_schema", normalizeSchema(event.schema.target))
                put("schema_action", event.schema.action.name.lowercase(Locale.US))
            }
            is SyncEvent.MutationAccepted -> {
                put("type", "mutation_accepted")
                put("mutation_id", event.mutation.mutationID)
                put("table_id", event.mutation.tableID)
            }
            is SyncEvent.MutationRejected -> {
                put("type", "mutation_rejected")
                put("mutation_id", event.mutation.mutationID)
                put("table_id", event.mutation.tableID)
                event.mutation.rejectionCode?.let { put("rejection_code", it.name.lowercase(Locale.US)) }
            }
            is SyncEvent.RebuildRequested -> {
                put("type", "rebuild_requested")
                put("scope_id", event.rebuild.scopeID)
                put("rebuild_id", event.rebuild.rebuildID)
            }
            is SyncEvent.RebuildCompleted -> {
                put("type", "rebuild_completed")
                put("scope_id", event.rebuild.scopeID)
                put("rebuild_id", event.rebuild.rebuildID)
            }
            is SyncEvent.Failure -> {
                put("type", "failure")
                put("failure", normalizeFailure(event.failure))
            }
        }
    }

    private fun normalizeFailure(value: SyncFailure): JsonObject = buildJsonObject {
        put("operation", value.operation.wireName)
        put("code", value.code.wireName)
        put("retryable", value.retryable)
        put("message", value.message)
        put("recoveryAction", value.recoveryAction.wireName)
        put("metadata", buildJsonObject {
            value.metadata.toSortedMap().forEach { (key, metadataValue) -> put(key, metadataValue) }
        })
    }

    private fun normalizeSchema(value: SchemaRef): JsonObject = buildJsonObject {
        put("version", value.version)
        put("hash", value.hash)
    }

    // The JSON value of a blob is base64url text, and a real with an integral
    // value can read as an integer, so the SQLite storage class is reported
    // apart. The query maps each cursor storage class to one Kotlin type.
    private fun storageClasses(row: Map<String, Any?>): JsonObject = buildJsonObject {
        row.toSortedMap().forEach { (key, value) ->
            put(key, when (value) {
                null -> "null"
                is Long -> "integer"
                is Double -> "real"
                is String -> "text"
                is ByteArray -> "blob"
                else -> throw IllegalArgumentException("captured value has no SQLite storage class")
            })
        }
    }

    private fun normalizeRow(row: Map<String, Any?>): JsonObject {
        require(row.size <= MAXIMUM_FIELDS) { "captured row is too wide" }
        return buildJsonObject {
            row.toSortedMap().forEach { (key, value) -> put(key, normalizeValue(value)) }
        }
    }

    private fun normalizeValue(value: Any?): JsonElement = when (value) {
        null -> JsonNull
        is AnyCodable -> normalizeValue(value.value)
        is Boolean -> JsonPrimitive(value)
        is ByteArray -> {
            require(value.size <= MAXIMUM_VALUE_BYTES) { "captured blob is too large" }
            JsonPrimitive(Base64.encodeToString(value, Base64.URL_SAFE or Base64.NO_WRAP or Base64.NO_PADDING))
        }
        is Byte, is Short, is Int, is Long -> JsonPrimitive((value as Number).toLong())
        is Float, is Double -> {
            val number = (value as Number).toDouble()
            require(number.isFinite()) { "captured number is not finite" }
            JsonPrimitive(number)
        }
        is Number -> JsonPrimitive(value.toString())
        is String -> {
            require(value.toByteArray(Charsets.UTF_8).size <= MAXIMUM_VALUE_BYTES) { "captured text is too large" }
            JsonPrimitive(value)
        }
        is Instant -> JsonPrimitive(value.toString())
        else -> throw IllegalArgumentException("captured value is unsupported")
    }

    private fun decodeTypedValue(value: JsonObject): Any? {
        value.requireOnly("type", "value")
        return when (value.requiredString("type")) {
            "null" -> {
                require(value["value"] is JsonNull) { "typed null is invalid" }
                null
            }
            "string" -> value.requiredPrimitive("value").also {
                require(it.isString) { "typed string is invalid" }
            }.content
            "boolean" -> value.requiredPrimitive("value").also {
                require(!it.isString) { "typed boolean is invalid" }
            }.boolean
            "integer" -> value.requiredPrimitive("value").also {
                require(!it.isString) { "typed integer is invalid" }
            }.long
            "double" -> value.requiredPrimitive("value").also {
                require(!it.isString) { "typed double is invalid" }
            }.double.also {
                require(it.isFinite()) { "typed double is not finite" }
            }
            "bytes" -> decodeBase64URL(value.requiredPrimitive("value").also {
                require(it.isString) { "typed bytes are invalid" }
            }.content)
            else -> throw IllegalArgumentException("typed value is unsupported")
        }
    }

    private fun decodeBase64URL(value: String): ByteArray {
        require(value.length <= MAXIMUM_ENCODED_VALUE_BYTES && value.none { it == '=' }) { "base64url is invalid" }
        require(value.all { it.isLetterOrDigit() || it == '-' || it == '_' }) { "base64url is invalid" }
        val decoded = Base64.decode(value, Base64.URL_SAFE or Base64.NO_WRAP or Base64.NO_PADDING)
        require(Base64.encodeToString(decoded, Base64.URL_SAFE or Base64.NO_WRAP or Base64.NO_PADDING) == value) {
            "base64url is not canonical"
        }
        return decoded
    }

    private fun databaseIdentityFingerprint(): String {
        val path = databaseFile?.canonicalPath ?: throw IllegalStateException("database is not open")
        val digest = MessageDigest.getInstance("SHA-256")
            .digest("synchro-android-database-v1\u0000$path".toByteArray(Charsets.UTF_8))
        return digest.joinToString("") { "%02x".format(Locale.US, it.toInt() and 0xff) }
    }

    private fun durableStateFingerprint(): String {
        val path = databaseFile?.canonicalPath ?: throw IllegalStateException("database is not open")
        return SQLiteDatabase.openDatabase(path, null, SQLiteDatabase.OPEN_READONLY).use(::durableStateFingerprint)
    }

    private fun durableStateFingerprint(database: SQLiteDatabase): String {
        requireDurableFingerprintDatabaseBound(database)
        val digest = MessageDigest.getInstance("SHA-256")
        digest.update("synchro:android-durable-state:v1\u0000".toByteArray(Charsets.UTF_8))
        val tables = mutableListOf<String>()
        database.rawQuery(
            """
            SELECT type, name, tbl_name, sql
            FROM sqlite_master
            WHERE type IN ('table', 'index', 'trigger', 'view')
              AND name != 'android_metadata'
              AND (name NOT LIKE 'sqlite_%' OR name = 'sqlite_sequence')
            ORDER BY type, name
            """.trimIndent(),
            null,
        ).use { cursor ->
            while (cursor.moveToNext()) {
                val type = cursor.getString(0)
                val name = cursor.getString(1)
                updateFingerprint(digest, type.toByteArray(Charsets.UTF_8))
                updateFingerprint(digest, name.toByteArray(Charsets.UTF_8))
                updateFingerprint(digest, cursor.getString(2).toByteArray(Charsets.UTF_8))
                updateNullableFingerprint(digest, if (cursor.isNull(3)) null else cursor.getString(3))
                if (type == "table") tables += name
            }
        }
        tables.forEach { table ->
            updateFingerprint(digest, table.toByteArray(Charsets.UTF_8))
            val columns = database.rawQuery("PRAGMA table_info(${quoteIdentifier(table)})", null).use { cursor ->
                buildList {
                    while (cursor.moveToNext()) add(cursor.getString(cursor.getColumnIndexOrThrow("name")))
                }
            }
            columns.forEach { updateFingerprint(digest, it.toByteArray(Charsets.UTF_8)) }
            // Process replacement changes lifecycle and update time. Error and recovery fields remain durable.
            val valueColumns = if (table == "_synchro_client_state") {
                columns.filter { it != "lifecycle_state" && it != "updated_at" }
            } else {
                columns
            }
            val projection = valueColumns.joinToString(", ") { quoteIdentifier(it) }
            // The global checkpoint and lock are volatile. Per-scope cursors carry durable synchronization state.
            val filter = if (table == "_synchro_meta") " WHERE key NOT IN ('sync_lock', 'checkpoint')" else ""
            val order = valueColumns.joinToString(", ") { quoteIdentifier(it) }
            database.rawQuery("SELECT $projection FROM ${quoteIdentifier(table)}$filter ORDER BY $order", null).use { cursor ->
                var rowCount = 0L
                while (cursor.moveToNext()) {
                    rowCount++
                    for (index in valueColumns.indices) {
                        val type = cursor.getType(index)
                        digest.update(type.toByte())
                        when (type) {
                            Cursor.FIELD_TYPE_NULL -> Unit
                            Cursor.FIELD_TYPE_INTEGER -> updateFingerprint(digest, longBytes(cursor.getLong(index)))
                            Cursor.FIELD_TYPE_FLOAT -> updateFingerprint(digest, longBytes(java.lang.Double.doubleToRawLongBits(cursor.getDouble(index))))
                            Cursor.FIELD_TYPE_STRING -> updateFingerprint(digest, cursor.getString(index).toByteArray(Charsets.UTF_8))
                            Cursor.FIELD_TYPE_BLOB -> updateFingerprint(digest, cursor.getBlob(index))
                            else -> error("unsupported SQLite value type")
                        }
                    }
                }
                updateFingerprint(digest, longBytes(rowCount))
            }
        }
        return digest.digest().joinToString("") { "%02x".format(Locale.US, it.toInt() and 0xff) }
    }

    private fun requireDurableFingerprintDatabaseBound(database: SQLiteDatabase) {
        val pageCount = pragmaLong(database, "page_count")
        val pageSize = pragmaLong(database, "page_size")
        require(pageCount >= 0 && pageSize > 0) { "SQLite fingerprint page facts are invalid" }
        require(pageCount <= MAXIMUM_DURABLE_FINGERPRINT_DATABASE_BYTES / pageSize) {
            "SQLite database exceeds durable fingerprint bound"
        }
    }

    private fun pragmaLong(database: SQLiteDatabase, name: String): Long = database.rawQuery("PRAGMA $name", null).use { cursor ->
        require(cursor.moveToFirst()) { "SQLite $name is absent" }
        cursor.getLong(0)
    }

    private fun updateFingerprint(digest: MessageDigest, value: ByteArray) {
        digest.update(longBytes(value.size.toLong()))
        digest.update(value)
    }

    private fun updateNullableFingerprint(digest: MessageDigest, value: String?) {
        digest.update(if (value == null) 0 else 1)
        value?.let { updateFingerprint(digest, it.toByteArray(Charsets.UTF_8)) }
    }

    private fun longBytes(value: Long): ByteArray = ByteBuffer.allocate(Long.SIZE_BYTES).putLong(value).array()

    private fun requireClient(): SynchroClient = client ?: throw IllegalStateException("client is not open")
    private fun requireTransportObservations(): TransportObservationCollector =
        transportObservations ?: throw IllegalStateException("transport is not open")

    private fun passedResponse(result: JsonObject): JsonObject = buildJsonObject {
        put("schema_version", SCHEMA_VERSION)
        put("outcome", "passed")
        put("result", result)
        put("error_code", JsonNull)
        put("error_detail", JsonNull)
    }

    private fun errorResponse(code: String): JsonObject = buildJsonObject {
        put("schema_version", SCHEMA_VERSION)
        put("outcome", "error")
        put("result", JsonNull)
        put("error_code", code)
        put("error_detail", JsonNull)
    }

    private fun errorResponse(code: String, detail: String): JsonObject = buildJsonObject {
        put("schema_version", SCHEMA_VERSION)
        put("outcome", "error")
        put("result", JsonNull)
        put("error_code", code)
        put("error_detail", detail)
    }

    private fun encodeBounded(response: JsonObject): String {
        val encoded = json.encodeToString(JsonObject.serializer(), response)
        if (encoded.toByteArray(Charsets.UTF_8).size <= MAXIMUM_RESPONSE_BYTES) return encoded
        return json.encodeToString(
            JsonObject.serializer(),
            errorResponse("execution_failed", boundedErrorDetail(IllegalStateException("response exceeds its byte bound"))),
        )
    }

    private fun parseJSON(value: String): JsonElement = try {
        json.parseToJsonElement(value)
    } catch (_: SerializationException) {
        throw IllegalArgumentException("retained JSON is invalid")
    }

    private fun blockingFailure(status: SyncStatus): SyncFailure? = (status as? SyncStatus.Error)?.failure

    private fun quoteIdentifier(value: String): String = "\"$value\""

    private fun isReservedTable(value: String): Boolean {
        val normalized = value.lowercase(Locale.US)
        return normalized.startsWith("_synchro_") || normalized.startsWith("sqlite_")
    }

    private fun valuesEqual(left: Any?, right: Any?): Boolean = when {
        left is ByteArray && right is ByteArray -> left.contentEquals(right)
        else -> left == right
    }

    private class CaptureQueryException : RuntimeException()
    private class CaptureCardinalityException : RuntimeException()
    private data class ProvenanceRecord(
        val tableName: String,
        val recordID: String,
        val scopeIDs: List<String>,
        val serverVersion: String?,
    )

    internal companion object {
        const val SCHEMA_VERSION = 1
        const val MAXIMUM_COMMAND_BYTES = 1 shl 20
        const val MAXIMUM_RESPONSE_BYTES = 1 shl 20
        const val DEFAULT_TRANSPORT_CAPACITY = 512
        const val MAXIMUM_TRANSPORT_CAPACITY = 512
        const val TRANSPORT_PAUSE_TIMEOUT_MILLIS = 10_000L
        const val MAXIMUM_EVENTS = 512
        const val MAXIMUM_RECORDS = 512
        const val MAXIMUM_FIELDS = 256
        const val MAXIMUM_SELECTORS = 128
        const val MAXIMUM_ROWS = 256
        const val MAXIMUM_VALUE_BYTES = 1 shl 20
        const val MAXIMUM_ENCODED_VALUE_BYTES = 1_398_102
        // This bound accommodates the authored 3,306-mutation workload.
        const val MAXIMUM_DURABLE_FINGERPRINT_DATABASE_BYTES = 64L shl 20
        val CALL_ID = Regex("[a-z][a-z0-9_-]{0,127}")
        val IDENTIFIER = Regex("[A-Za-z_][A-Za-z0-9_]{0,127}")
    }
}

/*
 * The host sends one JSON object per line with schema_version and operation.
 * open requires database_key, database_mode, server_url, auth_token, and client_id.
 * open permits seed_database_name, platform, app_version, pull_page_size, push_batch_size, and transport_capacity.
 * local-action requires local_action with operation, table_name, primary_key_field, primary_key, fields, and authored_columns.
 * begin-call requires call_id and method. await-call requires call_id.
 * lifecycle requires lifecycle_operation. Transport arm and await require transport_operation.
 * Transport cursor override requires rebuild_cursor_override. Transport resume and snapshot have no operation-specific members.
 * capture requires row_selectors. Typed values contain exactly type and value.
 * Android transforms database_key and database_mode into one application-private database path.
 */

private fun JsonElement.requireObject(name: String): JsonObject =
    this as? JsonObject ?: throw IllegalArgumentException("$name must be an object")

private fun JsonObject.requireOnly(vararg names: String) {
    require(keys == names.toSet()) { "object members are invalid" }
}

private fun JsonObject.requireAllowed(vararg names: String) {
    require(keys.all { it in names }) { "object members are invalid" }
}

private fun JsonObject.requiredObject(name: String): JsonObject =
    this[name]?.requireObject(name) ?: throw IllegalArgumentException("$name is required")

private fun JsonObject.requiredPrimitive(name: String): JsonPrimitive =
    this[name] as? JsonPrimitive ?: throw IllegalArgumentException("$name is required")

private fun JsonObject.requiredString(name: String): String =
    requiredPrimitive(name).takeIf { it.isString }?.content
        ?: throw IllegalArgumentException("$name must be a string")

private fun JsonObject.optionalString(name: String): String? {
    val value = this[name] ?: return null
    if (value is JsonNull) return null
    return (value as? JsonPrimitive)?.takeIf { it.isString }?.content
        ?: throw IllegalArgumentException("$name must be a string")
}

private fun JsonObject.requiredInt(name: String): Int =
    requiredPrimitive(name).takeIf { !it.isString }?.content?.toIntOrNull()
        ?: throw IllegalArgumentException("$name must be an integer")

private fun JsonObject.optionalInt(name: String): Int? {
    val value = this[name] ?: return null
    if (value is JsonNull) return null
    return (value as? JsonPrimitive)?.takeIf { !it.isString }?.content?.toIntOrNull()
        ?: throw IllegalArgumentException("$name must be an integer")
}

private fun JsonObject.optionalArray(name: String): JsonArray? {
    val value = this[name] ?: return null
    if (value is JsonNull) return null
    return value as? JsonArray ?: throw IllegalArgumentException("$name must be an array")
}

private fun JsonObject.requiredIdentifier(name: String): String =
    requiredString(name).also { require(NativeSession.IDENTIFIER.matches(it)) { "$name is invalid" } }

private fun JsonObject.requiredCallID(): String =
    requiredString("call_id").also { require(NativeSession.CALL_ID.matches(it)) { "call ID is invalid" } }

private fun JsonObject.requiredTransportOperation(): TransportOperationClass =
    TransportOperationClass.fromWire(requiredString("transport_operation"))
        ?: throw IllegalArgumentException("transport operation is invalid")
