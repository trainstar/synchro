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
        val supportedLogicalTypes = setOf(
            "string", "int", "int64", "float", "decimal", "boolean",
            "datetime", "date", "time", "json", "bytes",
        )
        val textLogicalTypes = setOf("string", "decimal", "datetime", "date", "time", "json")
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
                if (cursor.getType(0) != android.database.Cursor.FIELD_TYPE_STRING ||
                    cursor.getType(1) != android.database.Cursor.FIELD_TYPE_STRING ||
                    cursor.getType(2) != android.database.Cursor.FIELD_TYPE_STRING
                ) {
                    throw SynchroError.InvalidResponse("corrupt mutation ledger metadata storage")
                }
                val fieldID = cursor.getString(0)
                val logicalType = cursor.getString(1)
                val valueKind = cursor.getString(2)
                if (logicalType !in supportedLogicalTypes) {
                    throw SynchroError.InvalidResponse("unsupported mutation ledger logical type $logicalType for field $fieldID")
                }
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
                        validateNullableFieldInRetainedSchema(db, mutationID, fieldID)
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
                        if (logicalType !in textLogicalTypes ||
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

    private fun validateNullableFieldInRetainedSchema(
        db: SQLiteDatabase,
        mutationID: String,
        fieldID: String,
    ) {
        val (tableID, version, hash) = db.rawQuery(
            "SELECT table_id, authored_schema_version, authored_schema_hash FROM _synchro_pending_changes WHERE mutation_id = ?",
            arrayOf(mutationID),
        ).use { cursor ->
            if (!cursor.moveToFirst()) return
            Triple(cursor.getString(0), cursor.getLong(1), cursor.getString(2))
        }
        if (version <= 0L || hash.isEmpty()) return
        val manifestJSON = db.rawQuery(
            "SELECT manifest_json FROM _synchro_schema_archives WHERE schema_version = ? AND schema_hash = ?",
            arrayOf(version.toString(), hash),
        ).use { cursor ->
            if (cursor.moveToFirst()) cursor.getString(0) else null
        } ?: throw SynchroError.InvalidResponse("archived schema manifest is missing for mutation $mutationID")
        val tables = try {
            kotlinx.serialization.json.Json { ignoreUnknownKeys = true }
                .decodeFromString<List<LocalSchemaTable>>(manifestJSON)
        } catch (_: Exception) {
            throw SynchroError.InvalidResponse("archived schema manifest is invalid for mutation $mutationID")
        }
        val table = tables.firstOrNull { it.tableID == tableID } ?: return
        val column = table.columns.firstOrNull { it.fieldID == fieldID } ?: return
        if (column.isPrimaryKey || !column.nullable) {
            throw SynchroError.InvalidResponse("corrupt mutation ledger null value for required field $fieldID")
        }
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
            val eligibleStates = setOf("blocked_by_predecessor", "exceeds_push_limit")
            val allActive = queryChanges(
                db,
                """
                SELECT $CHANGE_COLUMNS
                FROM _synchro_pending_changes
                WHERE lifecycle_state IN (
                    'captured', 'sealed', 'blocked_by_predecessor', 'exceeds_push_limit', 'legacy_blocked'
                )
                ORDER BY local_order
                """.trimIndent(),
                emptyArray(),
            )
            val activeByID = allActive.associateBy { it.mutationID }
            for (id in expectedSet) {
                val entry = activeByID[id]
                    ?: throw SynchroError.InvalidResponse("mutation $id is not a discardable blocked mutation")
                if (entry.lifecycleState !in eligibleStates || entry.sealedBatchID != null) {
                    throw SynchroError.InvalidResponse("mutation ${entry.mutationID} cannot be discarded in state ${entry.lifecycleState}")
                }
            }

            // Compute the single connected component starting from one verified eligible root.
            val seed = activeByID.getValue(expectedMutationIDs.first())
            val closure = linkedMapOf(seed.mutationID to seed)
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
                for (candidate in allActive) {
                    if (candidate.mutationID in closure) continue
                    val key = listOf(candidate.tableID, candidate.pkFieldID, candidate.pkLogicalType, candidate.recordID)
                    val dependsOnClosure = candidate.dependsOnMutationID != null && candidate.dependsOnMutationID in closure
                    val ancestorOfClosure = closure.values.any { it.dependsOnMutationID == candidate.mutationID }
                    val sameGroup = candidate.atomicGroupID != null && candidate.atomicGroupID in groupIDs
                    val blockedSameRow = key in rowKeys && candidate.lifecycleState in eligibleStates
                    val laterOnSameRow = key in rowKeys && candidate.localOrder > (minOrderByRow[key] ?: Long.MAX_VALUE)
                    if (dependsOnClosure || ancestorOfClosure || sameGroup || blockedSameRow || laterOnSameRow) {
                        closure[candidate.mutationID] = candidate
                        changed = true
                    }
                }
            }

            for (entry in closure.values) {
                if (entry.lifecycleState !in eligibleStates || entry.sealedBatchID != null) {
                    throw SynchroError.InvalidResponse("connected mutation ${entry.mutationID} cannot be discarded in state ${entry.lifecycleState}")
                }
            }
            if (closure.keys != expectedSet) {
                throw SynchroError.InvalidResponse("expectedMutationIDs does not match the complete connected blocked chain")
            }

            val schemaVersion = SynchroMeta.getInt64(db, MetaKey.SCHEMA_VERSION)
            val encodedSchema = SynchroMeta.get(db, MetaKey.LOCAL_SCHEMA)
            val decodedTables = when {
                encodedSchema != null -> try {
                    kotlinx.serialization.json.Json { ignoreUnknownKeys = true }
                        .decodeFromString<List<LocalSchemaTable>>(encodedSchema)
                } catch (_: Exception) {
                    throw SynchroError.InvalidResponse("verified local schema metadata is invalid")
                }
                schemaVersion > 0L -> throw SynchroError.InvalidResponse("verified local schema metadata is missing")
                else -> throw SynchroError.InvalidResponse("verified local schema metadata is missing")
            }
            val storedTablesByID = linkedMapOf<String, LocalSchemaTable>()
            val installedPhysicalTables = linkedSetOf<String>()
            for (table in decodedTables) {
                if (storedTablesByID.put(table.tableID, table) != null) {
                    throw SynchroError.InvalidResponse("installed schema contains duplicate logical table ID ${table.tableID}")
                }
                if (!installedPhysicalTables.add(SQLiteHelpers.canonicalIdentifier(table.tableName))) {
                    throw SynchroError.InvalidResponse("installed schema contains duplicate physical table name ${table.tableName}")
                }
            }

            data class AffectedRowInfo(
                val tableID: String,
                val pkFieldID: String,
                val pkLogicalType: String,
                val recordID: String,
                val legacyTableNames: MutableSet<String>,
                var maxOrder: Long,
            )

            val affectedRows = linkedMapOf<List<String>, AffectedRowInfo>()
            for (entry in closure.values) {
                val key = listOf(entry.tableID, entry.pkFieldID, entry.pkLogicalType, entry.recordID)
                val existing = affectedRows[key]
                if (existing == null) {
                    affectedRows[key] = AffectedRowInfo(
                        tableID = entry.tableID,
                        pkFieldID = entry.pkFieldID,
                        pkLogicalType = entry.pkLogicalType,
                        recordID = entry.recordID,
                        legacyTableNames = linkedSetOf(entry.tableName),
                        maxOrder = entry.localOrder,
                    )
                } else {
                    existing.legacyTableNames += entry.tableName
                    if (entry.localOrder > existing.maxOrder) {
                        existing.maxOrder = entry.localOrder
                    }
                }
            }

            val resolvedTables = linkedMapOf<List<String>, LocalSchemaTable?>()
            for ((key, info) in affectedRows) {
                val table = storedTablesByID[info.tableID]
                if (table != null) {
                    val pkColumn = table.columns.singleOrNull { it.fieldID == info.pkFieldID }
                    if (table.primaryKeyFieldID != info.pkFieldID ||
                        pkColumn == null ||
                        !pkColumn.isPrimaryKey ||
                        pkColumn.logicalType != info.pkLogicalType ||
                        table.primaryKey.size != 1 ||
                        pkColumn.name != table.primaryKey.single()
                    ) {
                        throw SynchroError.InvalidResponse("installed schema primary key does not match blocked mutation identity")
                    }
                }
                resolvedTables[key] = table
            }

            val resolutionID = java.util.UUID.randomUUID().toString().lowercase(java.util.Locale.US)
            val now = SQLiteHelpers.timestampNow()

            for (entry in closure.values) {
                db.execSQL(
                    """
                    UPDATE _synchro_pending_changes
                    SET lifecycle_state = 'cancelled_before_send',
                        normalized_mutation_id = ?,
                        discarded_by_resolution_id = ?,
                        updated_at = ?
                    WHERE mutation_id = ?
                    """.trimIndent(),
                    arrayOf<Any>(resolutionID, resolutionID, now, entry.mutationID),
                )
            }

            fun safeTableNamesFor(info: AffectedRowInfo, installedTable: LocalSchemaTable?): Set<String> =
                if (installedTable != null) {
                    linkedSetOf(installedTable.tableName)
                } else {
                    info.legacyTableNames.filterTo(linkedSetOf()) { legacyName ->
                        SQLiteHelpers.canonicalIdentifier(legacyName) !in installedPhysicalTables
                    }
                }

            for ((key, info) in affectedRows) {
                val installedTable = resolvedTables[key]
                for (tableName in safeTableNamesFor(info, installedTable)) {
                    db.execSQL(
                        """
                        UPDATE _synchro_pending_changes
                        SET discarded_by_resolution_id = ?,
                            updated_at = ?
                        WHERE table_id = ?
                          AND table_name = ?
                          AND record_id = ?
                          AND local_order < ?
                          AND lifecycle_state IN ('rejected_terminal', 'exceeds_push_limit')
                          AND discarded_by_resolution_id IS NULL
                          AND NOT EXISTS (
                              SELECT 1
                              FROM _synchro_pending_changes AS child
                              WHERE child.depends_on_mutation_id = _synchro_pending_changes.mutation_id
                                AND child.lifecycle_state IN (
                                    'captured', 'sealed', 'blocked_by_predecessor', 'exceeds_push_limit', 'legacy_blocked'
                                )
                          )
                        """.trimIndent(),
                        arrayOf<Any>(resolutionID, now, info.tableID, tableName, info.recordID, info.maxOrder),
                    )
                }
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
                      AND NOT EXISTS (
                          SELECT 1
                          FROM _synchro_pending_changes AS child
                          WHERE child.depends_on_mutation_id = _synchro_pending_changes.mutation_id
                            AND child.lifecycle_state IN (
                                'captured', 'sealed', 'blocked_by_predecessor', 'exceeds_push_limit', 'legacy_blocked'
                            )
                      )
                    """.trimIndent(),
                    arrayOf<Any>(resolutionID, now, depID),
                )
            }

            fun hasLaterAuthoritativeOutcome(info: AffectedRowInfo): Boolean =
                db.rawQuery(
                    """
                    SELECT 1
                    FROM _synchro_pending_changes
                    WHERE table_id = ?
                      AND pk_field_id = ?
                      AND pk_logical_type = ?
                      AND record_id = ?
                      AND local_order > ?
                      AND lifecycle_state IN ('accepted', 'conflict')
                    LIMIT 1
                    """.trimIndent(),
                    arrayOf(info.tableID, info.pkFieldID, info.pkLogicalType, info.recordID, info.maxOrder.toString()),
                ).use { it.moveToFirst() }

            val invalidatedScopes = linkedSetOf<String>()
            for ((key, info) in affectedRows) {
                if (hasLaterAuthoritativeOutcome(info)) {
                    continue
                }
                val installedTable = resolvedTables[key]
                val safeTables = safeTableNamesFor(info, installedTable)
                if (installedTable != null) {
                    val physicalTable = installedTable.tableName
                    db.rawQuery(
                        "SELECT DISTINCT scope_id FROM _synchro_scope_rows WHERE table_name = ? AND record_id = ?",
                        arrayOf(physicalTable, info.recordID),
                    ).use { cursor ->
                        while (cursor.moveToNext()) {
                            invalidatedScopes += cursor.getString(0)
                        }
                    }
                    val pkCol = installedTable.primaryKey.single()
                    if (!isApplicationRowProtected(db, physicalTable, info.recordID)) {
                        val quotedTable = SQLiteHelpers.quoteIdentifier(physicalTable)
                        val quotedPK = SQLiteHelpers.quoteIdentifier(pkCol)
                        val stmt = db.compileStatement("DELETE FROM $quotedTable WHERE $quotedPK = ?")
                        val deleted = try {
                            stmt.bindString(1, info.recordID)
                            stmt.executeUpdateDelete()
                        } finally {
                            stmt.close()
                        }
                        if (deleted > 0) {
                            SynchroDatabase.recordTableChange(db, physicalTable)
                        }
                        if (!SynchroMeta.hasScopeRows(db, physicalTable, info.recordID)) {
                            db.delete(
                                "_synchro_row_versions",
                                "table_name = ? AND record_id = ?",
                                arrayOf(physicalTable, info.recordID),
                            )
                        }
                    }
                } else {
                    for (tableName in safeTables) {
                        db.rawQuery(
                            "SELECT DISTINCT scope_id FROM _synchro_scope_rows WHERE table_name = ? AND record_id = ?",
                            arrayOf(tableName, info.recordID),
                        ).use { cursor ->
                            while (cursor.moveToNext()) {
                                invalidatedScopes += cursor.getString(0)
                            }
                        }
                        if (!isApplicationRowProtected(db, tableName, info.recordID) &&
                            !SynchroMeta.hasScopeRows(db, tableName, info.recordID)
                        ) {
                            db.delete(
                                "_synchro_row_versions",
                                "table_name = ? AND record_id = ?",
                                arrayOf(tableName, info.recordID),
                            )
                        }
                    }
                }
            }

            for (scopeID in invalidatedScopes) {
                val existing = SynchroMeta.getScope(db, scopeID) ?: continue
                SynchroMeta.deleteAllRebuildPageReceipts(db, scopeID)
                SynchroMeta.deleteRebuildAttempt(db, scopeID)
                PullProcessor.clearRebuildingBackoffForScope(db, scopeID)
                SynchroMeta.upsertScope(
                    db,
                    scopeId = scopeID,
                    cursor = null,
                    checksum = null,
                    generation = existing.generation + 1,
                    localChecksum = "",
                )
            }
            PullProcessor.retirePullBackoffForInvalidatedScopes(db, invalidatedScopes)
            SynchroMeta.bumpIntegrityEpoch(db)
        }
    }

    /** Explicit cleanup for tests and local database reset tools. */
    internal fun clearAllInTransaction(db: SQLiteDatabase) {
        db.execSQL("DELETE FROM _synchro_mutation_values")
        db.execSQL("DELETE FROM _synchro_push_batch_members")
        db.execSQL("DELETE FROM _synchro_pending_changes")
        SynchroMeta.bumpIntegrityEpoch(db)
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

    fun pendingChangeSummary(): PendingChangeSummary = database.readTransaction(::pendingChangeSummary)

    internal fun pendingChangeSummary(db: SQLiteDatabase): PendingChangeSummary {
        var sendable = 0
        var sealed = 0
        var blocked = 0
        var terminal = 0
        db.rawQuery(
            "SELECT lifecycle_state, COUNT(*) FROM _synchro_pending_changes GROUP BY lifecycle_state",
            null,
        ).use { cursor ->
            while (cursor.moveToNext()) {
                val state = cursor.getString(0)
                val count = cursor.getInt(1)
                when (state) {
                    "captured" -> sendable += count
                    "sealed" -> sealed += count
                    "blocked_by_predecessor", "legacy_blocked", "exceeds_push_limit" -> blocked += count
                    "accepted", "superseded_before_send", "cancelled_before_send", "rejected_terminal" ->
                        terminal += count
                }
            }
        }
        return PendingChangeSummary(
            unresolved = sendable + sealed + blocked,
            sendable = sendable,
            sealed = sealed,
            blocked = blocked,
            terminal = terminal,
        )
    }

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
