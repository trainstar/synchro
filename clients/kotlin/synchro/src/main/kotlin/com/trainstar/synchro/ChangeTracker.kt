package com.trainstar.synchro

import android.database.sqlite.SQLiteDatabase
import android.util.Base64
import kotlinx.serialization.Serializable

/**
 * A pending change is an immutable mutation-ledger record.
 *
 * The legacy property names remain for source compatibility with older SDK
 * callers. They map to protocol v3 base and client versions.
 */
@Serializable
data class PendingChange(
    val mutationID: String,
    val localOrder: Long,
    val tableID: String,
    val recordID: String,
    val tableName: String,
    val pkFieldID: String,
    val pkLogicalType: String,
    val operation: String,
    val authoredSchemaVersion: Long,
    val authoredSchemaHash: String,
    val baseUpdatedAt: String?,
    val clientUpdatedAt: String,
    val lifecycleState: String,
    val sourceKind: String,
    val dependsOnMutationID: String?,
    val normalizedMutationID: String?,
    val sealedBatchID: String?,
    val sealedOrdinal: Int?,
    val localRevision: Long = localOrder,
    val atomicGroupID: String? = null,
)

internal data class LedgerValue(
    val fieldID: String,
    val logicalType: String,
    val valueKind: String,
    val integerValue: Long?,
    val realValue: Double?,
    val textValue: String?,
    val blobValue: ByteArray?,
) {
    fun asAnyCodable(): AnyCodable = AnyCodable(
        when (valueKind) {
            "null" -> null
            "boolean" -> integerValue != 0L
            "integer" -> when (logicalType) {
                "int64" -> integerValue?.toString()
                    ?: throw SynchroError.InvalidResponse("stored int64 mutation value is invalid")
                else -> integerValue
            }
            "real" -> realValue
            "text" -> textValue
            "blob" -> blobValue?.let {
                Base64.encodeToString(it, Base64.URL_SAFE or Base64.NO_WRAP or Base64.NO_PADDING)
            }
            else -> throw SynchroError.InvalidResponse("stored mutation value has an invalid kind")
        }
    )
}

internal class ChangeTracker(private val database: SynchroDatabase) {

    internal fun inspectPendingMutations(): List<PendingMutationInspection> =
        database.readTransaction { db -> inspectMutations(db, includeTerminal = false) }.map(::currentMutation)

    /**
     * Returns every mutation the client retains, including one the server
     * rejected and one that is larger than a push limit. These mutations leave the
     * pending set, so a caller that needs the complete retained ledger reads
     * this instead.
     */
    internal fun inspectRetainedMutations(): List<PendingMutationInspection> =
        inspectRetainedMutationRecords().map(::currentMutation)

    internal fun inspectRetainedMutationRecords(): List<RetainedMutationInspection> =
        database.readTransaction { db -> inspectMutations(db, includeTerminal = true) }

    private fun currentMutation(record: RetainedMutationInspection): PendingMutationInspection =
        (record as? RetainedMutationInspection.Current)?.mutation
            ?: throw SynchroError.InvalidResponse("stored mutation cannot be inspected")

    internal fun retainedMutationCount(): Int = database.readTransaction { db ->
        db.rawQuery(
            """
            SELECT COUNT(*)
            FROM _synchro_pending_changes
            WHERE lifecycle_state IN (
                'captured', 'sealed', 'legacy_blocked', 'blocked_by_predecessor',
                'superseded_before_send', 'cancelled_before_send', 'rejected_terminal',
                'exceeds_push_limit'
            )
            """.trimIndent(),
            null,
        ).use { cursor ->
            require(cursor.moveToFirst()) { "retained mutation count is absent" }
            cursor.getLong(0).also { require(it in 0..Int.MAX_VALUE.toLong()) { "retained mutation count is invalid" } }.toInt()
        }
    }

    internal fun inspectMutations(db: SQLiteDatabase, includeTerminal: Boolean): List<RetainedMutationInspection> {
        val terminalStates = if (includeTerminal) ", 'rejected_terminal', 'exceeds_push_limit'" else ""
        return queryChanges(
            db,
            """
            SELECT $CHANGE_COLUMNS
            FROM _synchro_pending_changes
            WHERE lifecycle_state IN (
                'captured', 'sealed', 'legacy_blocked', 'blocked_by_predecessor',
                'superseded_before_send', 'cancelled_before_send'$terminalStates
            )
            ORDER BY local_order
            """.trimIndent(),
            emptyArray(),
        ).map { change ->
            RetainedMutationInspection.Current(
                PendingMutationInspection(
                    mutationID = change.mutationID,
                    localOrder = change.localOrder,
                    tableID = change.tableID,
                    tableName = change.tableName,
                    recordID = change.recordID,
                    primaryKeyFieldID = change.pkFieldID,
                    primaryKeyLogicalType = change.pkLogicalType,
                    operation = change.operation.asOperation(),
                    authoredSchema = SchemaRef(change.authoredSchemaVersion, change.authoredSchemaHash),
                    baseVersion = change.baseUpdatedAt,
                    clientVersion = change.clientUpdatedAt,
                    status = change.lifecycleState.asLocalMutationStatus(),
                    sourceKind = change.sourceKind,
                    dependsOnMutationID = change.dependsOnMutationID,
                    normalizedMutationID = change.normalizedMutationID,
                    sealedBatchID = change.sealedBatchID,
                    sealedOrdinal = change.sealedOrdinal,
                    authoredFields = valuesForMutation(db, change.mutationID).map { value ->
                        AuthoredMutationField(value.fieldID, value.logicalType, value.asAnyCodable())
                    },
                    atomicGroupID = change.atomicGroupID,
                ),
            )
        }
    }

    /** Returns only unsealed records that can become a new batch. */
    fun pendingChanges(limit: Int = 100): List<PendingChange> =
        database.readTransaction { db -> pendingChanges(db, limit) }

    internal fun pendingChanges(db: SQLiteDatabase, limit: Int): List<PendingChange> =
        queryChanges(
            db,
            """
            SELECT $CHANGE_COLUMNS
            FROM _synchro_pending_changes
            WHERE lifecycle_state = 'captured'
            ORDER BY local_order
            LIMIT ?
            """.trimIndent(),
            arrayOf(limit.toString()),
        )

    /**
     * A row chain is keyed by immutable protocol identity.
     * Physical table names can change while queued intent remains valid.
     */
    internal fun capturedChain(
        db: SQLiteDatabase,
        tableID: String,
        pkFieldID: String,
        pkLogicalType: String,
        recordID: String,
    ): List<PendingChange> =
        queryChanges(
            db,
            """
            SELECT $CHANGE_COLUMNS
            FROM _synchro_pending_changes
            WHERE table_id = ? AND pk_field_id = ? AND pk_logical_type = ?
              AND record_id = ? AND lifecycle_state = 'captured'
            ORDER BY local_order
            """.trimIndent(),
            arrayOf(tableID, pkFieldID, pkLogicalType, recordID),
        )

    internal fun changeByID(db: SQLiteDatabase, mutationID: String): PendingChange? =
        queryChanges(
            db,
            "SELECT $CHANGE_COLUMNS FROM _synchro_pending_changes WHERE mutation_id = ?",
            arrayOf(mutationID),
        ).singleOrNull()

    internal fun valuesForMutation(db: SQLiteDatabase, mutationID: String): List<LedgerValue> {
        val values = mutableListOf<LedgerValue>()
        db.rawQuery(
            """
            SELECT field_id, logical_type, value_kind, value_integer, value_real, value_text, value_blob
            FROM _synchro_mutation_values
            WHERE mutation_id = ?
            ORDER BY field_id
            """.trimIndent(),
            arrayOf(mutationID),
        ).use { cursor ->
            while (cursor.moveToNext()) {
                val fieldID = cursor.getString(0)
                val logicalType = cursor.getString(1)
                val valueKind = cursor.getString(2)
                val intType = cursor.getType(3)
                val realType = cursor.getType(4)
                val textType = cursor.getType(5)
                val blobType = cursor.getType(6)
                val integerValue: Long?
                val realValue: Double?
                val textValue: String?
                val blobValue: ByteArray?
                when (valueKind) {
                    "null" -> {
                        if (intType != android.database.Cursor.FIELD_TYPE_NULL ||
                            realType != android.database.Cursor.FIELD_TYPE_NULL ||
                            textType != android.database.Cursor.FIELD_TYPE_NULL ||
                            blobType != android.database.Cursor.FIELD_TYPE_NULL
                        ) {
                            throw SynchroError.InvalidResponse("corrupt mutation ledger null value for field $fieldID")
                        }
                        integerValue = null
                        realValue = null
                        textValue = null
                        blobValue = null
                    }
                    "boolean" -> {
                        if (logicalType != "boolean" ||
                            intType != android.database.Cursor.FIELD_TYPE_INTEGER ||
                            realType != android.database.Cursor.FIELD_TYPE_NULL ||
                            textType != android.database.Cursor.FIELD_TYPE_NULL ||
                            blobType != android.database.Cursor.FIELD_TYPE_NULL
                        ) {
                            throw SynchroError.InvalidResponse("corrupt mutation ledger boolean storage for field $fieldID")
                        }
                        val v = cursor.getLong(3)
                        if (v != 0L && v != 1L) {
                            throw SynchroError.InvalidResponse("corrupt mutation ledger boolean range for field $fieldID")
                        }
                        integerValue = v
                        realValue = null
                        textValue = null
                        blobValue = null
                    }
                    "integer" -> {
                        if ((logicalType != "int" && logicalType != "int64") ||
                            intType != android.database.Cursor.FIELD_TYPE_INTEGER ||
                            realType != android.database.Cursor.FIELD_TYPE_NULL ||
                            textType != android.database.Cursor.FIELD_TYPE_NULL ||
                            blobType != android.database.Cursor.FIELD_TYPE_NULL
                        ) {
                            throw SynchroError.InvalidResponse("corrupt mutation ledger integer storage for field $fieldID")
                        }
                        val v = cursor.getLong(3)
                        if (logicalType == "int" && (v < Int.MIN_VALUE.toLong() || v > Int.MAX_VALUE.toLong())) {
                            throw SynchroError.InvalidResponse("corrupt mutation ledger int32 range for field $fieldID")
                        }
                        integerValue = v
                        realValue = null
                        textValue = null
                        blobValue = null
                    }
                    "real" -> {
                        if (logicalType != "float" ||
                            (realType != android.database.Cursor.FIELD_TYPE_FLOAT && realType != android.database.Cursor.FIELD_TYPE_INTEGER) ||
                            intType != android.database.Cursor.FIELD_TYPE_NULL ||
                            textType != android.database.Cursor.FIELD_TYPE_NULL ||
                            blobType != android.database.Cursor.FIELD_TYPE_NULL
                        ) {
                            throw SynchroError.InvalidResponse("corrupt mutation ledger real storage for field $fieldID")
                        }
                        val v = cursor.getDouble(4)
                        if (!v.isFinite()) {
                            throw SynchroError.InvalidResponse("corrupt mutation ledger non-finite float for field $fieldID")
                        }
                        integerValue = null
                        realValue = v
                        textValue = null
                        blobValue = null
                    }
                    "text" -> {
                        if (logicalType in setOf("boolean", "int", "int64", "float", "bytes") ||
                            textType != android.database.Cursor.FIELD_TYPE_STRING ||
                            intType != android.database.Cursor.FIELD_TYPE_NULL ||
                            realType != android.database.Cursor.FIELD_TYPE_NULL ||
                            blobType != android.database.Cursor.FIELD_TYPE_NULL
                        ) {
                            throw SynchroError.InvalidResponse("corrupt mutation ledger text storage for field $fieldID")
                        }
                        integerValue = null
                        realValue = null
                        textValue = cursor.getString(5)
                        blobValue = null
                    }
                    "blob" -> {
                        if (logicalType != "bytes" ||
                            blobType != android.database.Cursor.FIELD_TYPE_BLOB ||
                            intType != android.database.Cursor.FIELD_TYPE_NULL ||
                            realType != android.database.Cursor.FIELD_TYPE_NULL ||
                            textType != android.database.Cursor.FIELD_TYPE_NULL
                        ) {
                            throw SynchroError.InvalidResponse("corrupt mutation ledger blob storage for field $fieldID")
                        }
                        integerValue = null
                        realValue = null
                        textValue = null
                        blobValue = cursor.getBlob(6)
                    }
                    else -> throw SynchroError.InvalidResponse("unknown mutation ledger value kind $valueKind for field $fieldID")
                }
                values += LedgerValue(
                    fieldID = fieldID,
                    logicalType = logicalType,
                    valueKind = valueKind,
                    integerValue = integerValue,
                    realValue = realValue,
                    textValue = textValue,
                    blobValue = blobValue,
                )
            }
        }
        return values
    }

    /**
     * This compatibility method reads only immutable field-value records.
     * It never reads the current application row.
     */
    fun hydratePendingForPush(
        pending: List<PendingChange>,
        syncedTables: List<LocalSchemaTable>,
    ): List<PushRecord> = database.readTransaction { db ->
        hydratePendingForPush(db, pending, syncedTables)
    }

    internal fun hydratePendingForPush(
        db: SQLiteDatabase,
        pending: List<PendingChange>,
        syncedTables: List<LocalSchemaTable>,
    ): List<PushRecord> {
        val tables = syncedTables.associateBy { it.tableID }
        return pending.map { change ->
            val table = tables[change.tableID]
            val names = table?.columns?.associate { it.fieldID to it.name }.orEmpty()
            val data = if (change.operation == "delete") {
                null
            } else {
                valuesForMutation(db, change.mutationID).associate { value ->
                    (names[value.fieldID] ?: value.fieldID) to value.asAnyCodable()
                }
            }
            PushRecord(
                id = change.recordID,
                tableName = change.tableName,
                operation = change.operation,
                data = data,
                clientUpdatedAt = change.clientUpdatedAt,
                baseUpdatedAt = change.baseUpdatedAt,
                localRevision = change.localOrder,
            )
        }
    }

    /**
     * Atomically cancels a complete connected blocked-mutation chain (including
     * all unsent dependents and atomic group members), releases stale local
     * projection protection on its affected terminal predecessors, and schedules
     * authoritative scope refresh.
     */
    internal fun discardBlockedMutations(expectedMutationIDs: List<String>) {
        if (expectedMutationIDs.isEmpty()) {
            throw SynchroError.InvalidResponse("expectedMutationIDs must not be empty")
        }
        val expectedSet = linkedSetOf<String>()
        for (id in expectedMutationIDs) {
            if (id.isBlank() || !expectedSet.add(id)) {
                throw SynchroError.InvalidResponse("expectedMutationIDs contains blank or duplicate mutation IDs")
            }
        }

        database.writeSyncLockedTransaction { db ->
            val allUnresolved = queryChanges(
                db,
                """
                SELECT $CHANGE_COLUMNS
                FROM _synchro_pending_changes
                WHERE lifecycle_state IN ('captured', 'sealed', 'blocked_by_predecessor', 'legacy_blocked')
                ORDER BY local_order
                """.trimIndent(),
                emptyArray(),
            )
            val unresolvedByID = allUnresolved.associateBy { it.mutationID }
            val selected = expectedSet.map { id ->
                unresolvedByID[id]
                    ?: throw SynchroError.InvalidResponse("mutation $id is not an unresolved discardable mutation")
            }
            if (selected.none { it.lifecycleState == "blocked_by_predecessor" }) {
                throw SynchroError.InvalidResponse("discardBlockedMutations requires at least one blocked mutation")
            }
            for (entry in selected) {
                if (entry.lifecycleState == "sealed" || entry.sealedBatchID != null || entry.lifecycleState == "legacy_blocked") {
                    throw SynchroError.InvalidResponse("mutation ${entry.mutationID} cannot be discarded in state ${entry.lifecycleState}")
                }
            }

            // Compute full connected closure across dependency links, atomic groups,
            // and same-row ordering (both blocked ancestors and unsent descendants).
            val closure = selected.associateByTo(linkedMapOf()) { it.mutationID }
            var changed = true
            while (changed) {
                changed = false
                val groupIDs = closure.values.mapNotNull { it.atomicGroupID }.toSet()
                val minOrderByRow = mutableMapOf<List<String>, Long>()
                val rowKeys = mutableSetOf<List<String>>()
                for (entry in closure.values) {
                    val key = listOf(entry.tableID, entry.pkFieldID, entry.pkLogicalType, entry.recordID)
                    rowKeys += key
                    val existingMin = minOrderByRow[key]
                    if (existingMin == null || entry.localOrder < existingMin) {
                        minOrderByRow[key] = entry.localOrder
                    }
                }
                for (candidate in allUnresolved) {
                    if (candidate.mutationID in closure) continue
                    val key = listOf(candidate.tableID, candidate.pkFieldID, candidate.pkLogicalType, candidate.recordID)
                    val dependsOnClosure = candidate.dependsOnMutationID != null && candidate.dependsOnMutationID in closure
                    val ancestorOfClosure = candidate.lifecycleState == "blocked_by_predecessor" &&
                        closure.values.any { it.dependsOnMutationID == candidate.mutationID }
                    val sameGroup = candidate.atomicGroupID != null && candidate.atomicGroupID in groupIDs
                    val laterOnSameRow = key in rowKeys && candidate.localOrder > (minOrderByRow[key] ?: Long.MAX_VALUE)
                    val blockedEarlierOnSameRow = key in rowKeys &&
                        candidate.lifecycleState == "blocked_by_predecessor" &&
                        candidate.localOrder < (minOrderByRow[key] ?: Long.MIN_VALUE)
                    if (dependsOnClosure || ancestorOfClosure || sameGroup || laterOnSameRow || blockedEarlierOnSameRow) {
                        closure[candidate.mutationID] = candidate
                        changed = true
                    }
                }
            }

            for (entry in closure.values) {
                if (entry.lifecycleState == "sealed" || entry.sealedBatchID != null || entry.lifecycleState == "legacy_blocked") {
                    throw SynchroError.InvalidResponse("connected mutation ${entry.mutationID} cannot be discarded in state ${entry.lifecycleState}")
                }
            }
            if (closure.keys != expectedSet) {
                throw SynchroError.InvalidResponse("expectedMutationIDs does not match the complete connected blocked chain")
            }

            val resolutionID = java.util.UUID.randomUUID().toString().lowercase(java.util.Locale.US)
            val now = SQLiteHelpers.timestampNow()

            for (entry in closure.values) {
                db.execSQL(
                    """
                    UPDATE _synchro_pending_changes
                    SET lifecycle_state = 'cancelled_before_send',
                        normalized_mutation_id = ?,
                        updated_at = ?
                    WHERE mutation_id = ?
                    """.trimIndent(),
                    arrayOf<Any>(resolutionID, now, entry.mutationID),
                )
            }

            val affectedRows = linkedMapOf<Pair<String, String>, Long>()
            for (entry in closure.values) {
                val rowKey = entry.tableName to entry.recordID
                val maxOrder = affectedRows[rowKey]
                if (maxOrder == null || entry.localOrder > maxOrder) {
                    affectedRows[rowKey] = entry.localOrder
                }
            }
            for ((rowKey, maxOrder) in affectedRows) {
                val (tableName, recordID) = rowKey
                db.execSQL(
                    """
                    UPDATE _synchro_pending_changes
                    SET discarded_by_resolution_id = ?,
                        updated_at = ?
                    WHERE table_name = ?
                      AND record_id = ?
                      AND local_order < ?
                      AND lifecycle_state IN ('rejected_terminal', 'exceeds_push_limit')
                      AND discarded_by_resolution_id IS NULL
                    """.trimIndent(),
                    arrayOf<Any>(resolutionID, now, tableName, recordID, maxOrder),
                )
            }
            for (depID in closure.values.mapNotNull { it.dependsOnMutationID }.distinct()) {
                db.execSQL(
                    """
                    UPDATE _synchro_pending_changes
                    SET discarded_by_resolution_id = ?,
                        updated_at = ?
                    WHERE mutation_id = ?
                      AND lifecycle_state IN ('rejected_terminal', 'exceeds_push_limit')
                      AND discarded_by_resolution_id IS NULL
                    """.trimIndent(),
                    arrayOf<Any>(resolutionID, now, depID),
                )
            }

            val storedTables = SynchroMeta.get(db, MetaKey.LOCAL_SCHEMA)?.let { encoded ->
                runCatching {
                    kotlinx.serialization.json.Json { ignoreUnknownKeys = true }
                        .decodeFromString<List<LocalSchemaTable>>(encoded)
                }.getOrNull()
            }?.associateBy { it.tableName }.orEmpty()

            val invalidatedScopes = linkedSetOf<String>()
            for ((tableName, recordID) in affectedRows.keys) {
                db.rawQuery(
                    "SELECT DISTINCT scope_id FROM _synchro_scope_rows WHERE table_name = ? AND record_id = ?",
                    arrayOf(tableName, recordID),
                ).use { cursor ->
                    while (cursor.moveToNext()) {
                        invalidatedScopes += cursor.getString(0)
                    }
                }
                if (!isApplicationRowProtected(db, tableName, recordID)) {
                    val schema = storedTables[tableName]
                    val pkCol = schema?.primaryKey?.firstOrNull() ?: "id"
                    val quotedTable = SQLiteHelpers.quoteIdentifier(tableName)
                    val quotedPK = SQLiteHelpers.quoteIdentifier(pkCol)
                    val stmt = db.compileStatement("DELETE FROM $quotedTable WHERE $quotedPK = ?")
                    val deleted = try {
                        stmt.bindString(1, recordID)
                        stmt.executeUpdateDelete()
                    } finally {
                        stmt.close()
                    }
                    if (deleted > 0) {
                        SynchroDatabase.recordTableChange(db, tableName)
                    }
                    if (!SynchroMeta.hasScopeRows(db, tableName, recordID)) {
                        db.delete(
                            "_synchro_row_versions",
                            "table_name = ? AND record_id = ?",
                            arrayOf(tableName, recordID),
                        )
                    }
                }
            }

            for (scopeID in invalidatedScopes) {
                val existing = SynchroMeta.getScope(db, scopeID) ?: continue
                SynchroMeta.deleteAllRebuildPageReceipts(db, scopeID)
                SynchroMeta.deleteRebuildAttempt(db, scopeID)
                SynchroMeta.upsertScope(
                    db,
                    scopeId = scopeID,
                    cursor = null,
                    checksum = null,
                    generation = existing.generation,
                    localChecksum = "",
                )
            }
        }
    }

    /** Explicit cleanup for tests and local database reset tools. */
    internal fun clearAllInTransaction(db: SQLiteDatabase) {
        db.execSQL("DELETE FROM _synchro_mutation_values")
        db.execSQL("DELETE FROM _synchro_push_batch_members")
        db.execSQL("DELETE FROM _synchro_pending_changes")
    }

    /** Explicit cleanup for tests and local database reset tools. */
    internal fun clearAllForTesting() {
        database.writeTransaction { db -> clearAllInTransaction(db) }
    }

    /** Explicit cleanup for tests and local database reset tools. */
    internal fun clearTableForTesting(table: String) {
        database.writeTransaction { db ->
            db.execSQL(
                "DELETE FROM _synchro_push_batch_members WHERE mutation_id IN (SELECT mutation_id FROM _synchro_pending_changes WHERE table_name = ?)",
                arrayOf(table),
            )
            db.execSQL(
                "DELETE FROM _synchro_mutation_values WHERE mutation_id IN (SELECT mutation_id FROM _synchro_pending_changes WHERE table_name = ?)",
                arrayOf(table),
            )
            db.execSQL("DELETE FROM _synchro_pending_changes WHERE table_name = ?", arrayOf(table))
        }
    }

    fun hasPendingChanges(): Boolean = pendingChangeCount() > 0

    fun hasCapturedChanges(): Boolean = database.readTransaction { db ->
        db.rawQuery(
            "SELECT EXISTS(SELECT 1 FROM _synchro_pending_changes WHERE lifecycle_state = 'captured')",
            null,
        ).use { cursor -> cursor.moveToFirst() && cursor.getInt(0) == 1 }
    }

    /** A completed or blocked record remains inspectable but is not pending work. */
    fun pendingChangeCount(): Int = database.readTransaction(::pendingChangeCount)

    internal fun pendingChangeCount(db: SQLiteDatabase): Int =
        db.rawQuery(
            "SELECT COUNT(*) FROM _synchro_pending_changes WHERE lifecycle_state IN ('captured', 'sealed')",
            null,
        ).use { cursor -> if (cursor.moveToFirst()) cursor.getInt(0) else 0 }

    private fun queryChanges(db: SQLiteDatabase, sql: String, args: Array<String>): List<PendingChange> {
        val changes = mutableListOf<PendingChange>()
        db.rawQuery(sql, args).use { cursor ->
            while (cursor.moveToNext()) {
                changes += PendingChange(
                    mutationID = cursor.getString(0),
                    localOrder = cursor.getLong(1),
                    tableID = cursor.getString(2),
                    recordID = cursor.getString(3),
                    tableName = cursor.getString(4),
                    pkFieldID = cursor.getString(5),
                    pkLogicalType = cursor.getString(6),
                    operation = cursor.getString(7),
                    authoredSchemaVersion = cursor.getLong(8),
                    authoredSchemaHash = cursor.getString(9),
                    baseUpdatedAt = if (cursor.isNull(10)) null else cursor.getString(10),
                    clientUpdatedAt = cursor.getString(11),
                    lifecycleState = cursor.getString(12),
                    sourceKind = cursor.getString(13),
                    dependsOnMutationID = if (cursor.isNull(14)) null else cursor.getString(14),
                    normalizedMutationID = if (cursor.isNull(15)) null else cursor.getString(15),
                    sealedBatchID = if (cursor.isNull(16)) null else cursor.getString(16),
                    sealedOrdinal = if (cursor.isNull(17)) null else cursor.getInt(17),
                    atomicGroupID = if (cursor.isNull(18)) null else cursor.getString(18),
                )
            }
        }
        return changes
    }

    private fun String.asOperation(): Operation = when (this) {
        "insert" -> Operation.INSERT
        "update" -> Operation.UPDATE
        "delete" -> Operation.DELETE
        else -> throw SynchroError.InvalidResponse("stored mutation has an invalid operation")
    }

    private fun String.asLocalMutationStatus(): LocalMutationStatus = when (this) {
        "captured" -> LocalMutationStatus.PENDING
        "sealed" -> LocalMutationStatus.SEALED
        "superseded_before_send" -> LocalMutationStatus.SUPERSEDED_BEFORE_SEND
        "cancelled_before_send" -> LocalMutationStatus.CANCELLED_BEFORE_SEND
        "legacy_blocked", "blocked_by_predecessor" -> LocalMutationStatus.BLOCKED_BY_PREDECESSOR
        "rejected_terminal" -> LocalMutationStatus.SERVER_REJECTED
        "exceeds_push_limit" -> LocalMutationStatus.EXCEEDS_PUSH_LIMIT
        else -> throw SynchroError.InvalidResponse("stored mutation has an invalid inspectable status")
    }

    private companion object {
        const val CHANGE_COLUMNS = """
            mutation_id, local_order, table_id, record_id, table_name, pk_field_id, pk_logical_type,
            operation, authored_schema_version, authored_schema_hash, base_version, client_version,
            lifecycle_state, source_kind, depends_on_mutation_id, normalized_mutation_id,
            sealed_batch_id, sealed_ordinal, atomic_group_id
        """
    }
}
