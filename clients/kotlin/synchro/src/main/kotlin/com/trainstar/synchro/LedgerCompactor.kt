package com.trainstar.synchro

import android.database.sqlite.SQLiteDatabase
import kotlinx.serialization.json.Json
import java.time.Instant
import java.time.ZoneOffset
import java.time.format.DateTimeFormatter

internal data class LedgerCompactionResult(
    val compactedMutations: Int,
    val compactedBatches: Int,
    val compactedSchemaArchives: Int,
)

/**
 * Bounded, dependency-safe compaction of completed push ledger history (M02).
 *
 * Preserves all unresolved intent, sealed/pending/renewal batches, blocked chains,
 * rejected mutations subject to explicit inspection policy, atomic groups with any
 * surviving member, predecessor/normalization references, authoritative replacements
 * suppressing obsolete row protection, and referenced schema archives.
 */
internal object LedgerCompactor {
    const val DEFAULT_RETENTION_DAYS: Long = 30L
    const val DEFAULT_MAX_MUTATIONS_PER_RUN: Int = 250

    private val isoUtcMicros: DateTimeFormatter =
        DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSSSSS'Z'").withZone(ZoneOffset.UTC)

    private data class CandidateRow(
        val localOrder: Long,
        val mutationID: String,
        val atomicGroupID: String?,
        val dependsOnID: String?,
        val normalizedID: String?,
    )

    private val protectedReplacementSubquerySql = """
        SELECT replacement.mutation_id
        FROM _synchro_pending_changes AS replacement
        WHERE replacement.lifecycle_state = 'accepted'
          AND replacement.local_order = (
              SELECT MAX(r2.local_order)
              FROM _synchro_pending_changes AS r2
              WHERE r2.table_name = replacement.table_name
                AND r2.record_id = replacement.record_id
                AND r2.lifecycle_state IN ('accepted', 'conflict')
          )
          AND EXISTS (
              SELECT 1 FROM _synchro_pending_changes AS p
              WHERE p.table_name = replacement.table_name
                AND p.record_id = replacement.record_id
                AND p.lifecycle_state IN ('rejected_terminal', 'exceeds_push_limit')
                AND p.discarded_by_resolution_id IS NULL
                AND replacement.local_order > p.local_order
          )
    """.trimIndent()

    fun compactEligibleHistory(
        db: SQLiteDatabase,
        retentionMs: Long = DEFAULT_RETENTION_DAYS * 24L * 60L * 60L * 1000L,
        maxMutations: Int = DEFAULT_MAX_MUTATIONS_PER_RUN,
        nowMs: Long = System.currentTimeMillis(),
    ): LedgerCompactionResult {
        if (maxMutations <= 0 || retentionMs < 0L) {
            return LedgerCompactionResult(0, 0, 0)
        }
        val cutoffIso = isoUtcMicros.format(Instant.ofEpochMilli((nowMs - retentionMs).coerceAtLeast(0L)))
        val candidateWindow = maxOf(maxMutations * 4, maxMutations)

        // Scan in keyset-paginated chunks (local_order DESC) so dependency-chain leaves
        // compact first while an arbitrarily long retained prefix can never starve
        // older independently eligible mutations.
        var cursorLocalOrder = Long.MAX_VALUE
        var selectedIDs = linkedSetOf<String>()

        while (selectedIDs.isEmpty()) {
            val windowRows = mutableListOf<CandidateRow>()
            db.rawQuery(
                """
                SELECT p.local_order, p.mutation_id, p.atomic_group_id, p.depends_on_mutation_id, p.normalized_mutation_id
                FROM _synchro_pending_changes AS p
                WHERE p.local_order < ?
                  AND p.lifecycle_state IN ('accepted', 'superseded_before_send', 'cancelled_before_send')
                  AND p.updated_at <= ?
                  AND NOT EXISTS (
                      SELECT 1 FROM _synchro_rejected_mutations AS r
                      WHERE r.mutation_id = p.mutation_id
                  )
                  AND (
                      p.sealed_batch_id IS NULL
                      OR NOT EXISTS (
                          SELECT 1 FROM _synchro_push_batches AS b
                          WHERE b.batch_id = p.sealed_batch_id
                            AND b.state <> 'completed'
                      )
                  )
                  AND p.mutation_id NOT IN ($protectedReplacementSubquerySql)
                ORDER BY p.local_order DESC
                LIMIT ?
                """.trimIndent(),
                arrayOf(cursorLocalOrder.toString(), cutoffIso, candidateWindow.toString()),
            ).use { cursor ->
                while (cursor.moveToNext()) {
                    windowRows += CandidateRow(
                        localOrder = cursor.getLong(0),
                        mutationID = cursor.getString(1),
                        atomicGroupID = if (cursor.isNull(2)) null else cursor.getString(2),
                        dependsOnID = if (cursor.isNull(3)) null else cursor.getString(3),
                        normalizedID = if (cursor.isNull(4)) null else cursor.getString(4),
                    )
                }
            }
            if (windowRows.isEmpty()) break
            val nextCursor = windowRows.last().localOrder

            val eligibleGroupMembers = mutableMapOf<String, List<CandidateRow>>()
            val checkedGroups = mutableSetOf<String>()
            val chunkRows = mutableListOf<CandidateRow>()
            var chunkIDs = linkedSetOf<String>()

            for (row in windowRows) {
                if (row.mutationID in chunkIDs) continue
                val groupID = row.atomicGroupID
                if (groupID != null) {
                    if (!checkedGroups.add(groupID)) continue
                    val totalMembers = db.rawQuery(
                        "SELECT COUNT(*) FROM _synchro_pending_changes WHERE atomic_group_id = ?",
                        arrayOf(groupID),
                    ).use { cursor ->
                        if (cursor.moveToFirst()) cursor.getInt(0) else 0
                    }
                    if (totalMembers <= 0 || totalMembers > MAX_ATOMIC_GROUP_MUTATIONS) {
                        continue
                    }
                    val groupEligible = mutableListOf<CandidateRow>()
                    db.rawQuery(
                        """
                        SELECT p.local_order, p.mutation_id, p.atomic_group_id, p.depends_on_mutation_id, p.normalized_mutation_id
                        FROM _synchro_pending_changes AS p
                        WHERE p.atomic_group_id = ?
                          AND p.lifecycle_state IN ('accepted', 'superseded_before_send', 'cancelled_before_send')
                          AND p.updated_at <= ?
                          AND NOT EXISTS (
                              SELECT 1 FROM _synchro_rejected_mutations AS r
                              WHERE r.mutation_id = p.mutation_id
                          )
                          AND (
                              p.sealed_batch_id IS NULL
                              OR NOT EXISTS (
                                  SELECT 1 FROM _synchro_push_batches AS b
                                  WHERE b.batch_id = p.sealed_batch_id
                                    AND b.state <> 'completed'
                              )
                          )
                          AND p.mutation_id NOT IN ($protectedReplacementSubquerySql)
                        """.trimIndent(),
                        arrayOf(groupID, cutoffIso),
                    ).use { cursor ->
                        while (cursor.moveToNext()) {
                            groupEligible += CandidateRow(
                                localOrder = cursor.getLong(0),
                                mutationID = cursor.getString(1),
                                atomicGroupID = if (cursor.isNull(2)) null else cursor.getString(2),
                                dependsOnID = if (cursor.isNull(3)) null else cursor.getString(3),
                                normalizedID = if (cursor.isNull(4)) null else cursor.getString(4),
                            )
                        }
                    }
                    if (groupEligible.size != totalMembers) continue
                    eligibleGroupMembers[groupID] = groupEligible
                    for (member in groupEligible) {
                        chunkRows += member
                        chunkIDs += member.mutationID
                    }
                } else {
                    chunkRows += row
                    chunkIDs += row.mutationID
                }
            }

            // Fixed-point prune over the candidate window: drop any mutation referenced by
            // a surviving (non-selected) mutation, and drop whole atomic groups if any
            // member is pruned. Chunk SQL IN-lists to stay well below SQLite's 999 bind limit.
            if (chunkIDs.isNotEmpty()) {
                val selectedList = chunkIDs.toList()
                val dependentsByTarget = mutableMapOf<String, MutableSet<String>>()
                for (batch in selectedList.chunked(200)) {
                    val placeholders = batch.joinToString(", ") { "?" }
                    val args = (batch + batch).toTypedArray()
                    db.rawQuery(
                        """
                        SELECT mutation_id, depends_on_mutation_id, normalized_mutation_id
                        FROM _synchro_pending_changes
                        WHERE depends_on_mutation_id IN ($placeholders)
                           OR normalized_mutation_id IN ($placeholders)
                        """.trimIndent(),
                        args,
                    ).use { cursor ->
                        while (cursor.moveToNext()) {
                            val refID = cursor.getString(0)
                            val dep = if (cursor.isNull(1)) null else cursor.getString(1)
                            val norm = if (cursor.isNull(2)) null else cursor.getString(2)
                            if (dep != null && dep in chunkIDs) {
                                dependentsByTarget.getOrPut(dep) { mutableSetOf() } += refID
                            }
                            if (norm != null && norm in chunkIDs) {
                                dependentsByTarget.getOrPut(norm) { mutableSetOf() } += refID
                            }
                        }
                    }
                }

                val groupByMutationID = chunkRows.mapNotNull { row ->
                    row.atomicGroupID?.let { row.mutationID to it }
                }.toMap()

                fun pruneToClosedSet(ids: MutableSet<String>) {
                    var changed = true
                    while (changed) {
                        changed = false
                        val toRemove = mutableSetOf<String>()
                        for (id in ids) {
                            val dependents = dependentsByTarget[id]
                            if (dependents != null && dependents.any { it !in ids }) {
                                toRemove += id
                            }
                        }
                        if (toRemove.isNotEmpty()) {
                            val groupsToRemove = toRemove.mapNotNull { groupByMutationID[it] }.toSet()
                            for (groupID in groupsToRemove) {
                                eligibleGroupMembers[groupID].orEmpty().forEach { toRemove += it.mutationID }
                            }
                            for (id in toRemove) {
                                if (ids.remove(id)) {
                                    changed = true
                                }
                            }
                        }
                    }
                }

                pruneToClosedSet(chunkIDs)

                // Trim surviving rows to maxMutations in newest-first order (keeping whole
                // atomic groups together) and re-prune so no trimmed row orphans a predecessor.
                if (chunkIDs.size > maxMutations) {
                    val trimmed = linkedSetOf<String>()
                    val trimmedGroups = mutableSetOf<String>()
                    for (row in chunkRows) {
                        if (row.mutationID !in chunkIDs) continue
                        if (trimmed.size >= maxMutations) break
                        if (row.mutationID in trimmed) continue
                        val groupID = row.atomicGroupID
                        if (groupID != null) {
                            if (!trimmedGroups.add(groupID)) continue
                            val members = eligibleGroupMembers[groupID].orEmpty()
                            // The first complete group may consume the run on its own.
                            if (trimmed.isEmpty() || trimmed.size + members.size <= maxMutations) {
                                members.forEach { trimmed += it.mutationID }
                            }
                        } else {
                            trimmed += row.mutationID
                        }
                    }
                    pruneToClosedSet(trimmed)
                    chunkIDs = trimmed
                }
            }

            if (chunkIDs.isNotEmpty()) {
                selectedIDs = chunkIDs
                break
            }
            if (windowRows.size < candidateWindow || nextCursor >= cursorLocalOrder) {
                break
            }
            cursorLocalOrder = nextCursor
        }

        var compactedMutations = 0
        for (mutationID in selectedIDs) {
            db.delete("_synchro_push_batch_members", "mutation_id = ?", arrayOf(mutationID))
            db.delete("_synchro_mutation_values", "mutation_id = ?", arrayOf(mutationID))
            compactedMutations += db.delete("_synchro_pending_changes", "mutation_id = ?", arrayOf(mutationID))
        }

        val compactedBatches = db.delete(
            "_synchro_push_batches",
            """
            batch_id IN (
                SELECT b.batch_id
                FROM _synchro_push_batches AS b
                WHERE b.state = 'completed'
                  AND COALESCE(b.completed_at, b.created_at) <= ?
                  AND NOT EXISTS (
                      SELECT 1 FROM _synchro_push_batch_members AS m
                      WHERE m.batch_id = b.batch_id
                  )
                  AND NOT EXISTS (
                      SELECT 1 FROM _synchro_pending_changes AS p
                      WHERE p.sealed_batch_id = b.batch_id
                  )
                LIMIT ?
            )
            """.trimIndent(),
            arrayOf(cutoffIso, maxMutations.toString()),
        )

        val currentVersion = SynchroMeta.getInt64(db, MetaKey.SCHEMA_VERSION)
        val currentHash = SynchroMeta.get(db, MetaKey.SCHEMA_HASH).orEmpty()
        val obsoleteArchives = mutableSetOf<SchemaRef>()
        db.rawQuery(
            """
            SELECT a.schema_version, a.schema_hash
            FROM _synchro_schema_archives AS a
            WHERE NOT (a.schema_version = ? AND a.schema_hash = ?)
              AND NOT EXISTS (
                  SELECT 1 FROM _synchro_pending_changes AS p
                  WHERE p.authored_schema_version = a.schema_version
                    AND p.authored_schema_hash = a.schema_hash
              )
              AND NOT EXISTS (
                  SELECT 1 FROM _synchro_rebuild_attempts AS r
                  WHERE r.schema_version = a.schema_version
                    AND r.schema_hash = a.schema_hash
              )
              AND NOT EXISTS (
                  SELECT 1 FROM _synchro_migration_journal AS m
                  WHERE m.source_schema_version = a.schema_version
                    AND m.source_schema_hash = a.schema_hash
              )
              AND NOT EXISTS (
                  SELECT 1 FROM _synchro_seed_receipts AS s
                  WHERE s.schema_version = a.schema_version
                    AND s.schema_hash = a.schema_hash
              )
            LIMIT ?
            """.trimIndent(),
            arrayOf(currentVersion.toString(), currentHash, maxMutations.toString()),
        ).use { cursor ->
            while (cursor.moveToNext()) {
                obsoleteArchives += SchemaRef(cursor.getLong(0), cursor.getString(1))
            }
        }
        // Completed attempts leave receipts that still need their original schema for verification.
        if (obsoleteArchives.isNotEmpty()) {
            db.rawQuery("SELECT request_json FROM _synchro_rebuild_page_receipts", null).use { cursor ->
                while (obsoleteArchives.isNotEmpty() && cursor.moveToNext()) {
                    obsoleteArchives.remove(Json.decodeFromString<RebuildRequest>(cursor.getString(0)).schema)
                }
            }
        }
        var compactedArchives = 0
        for ((version, hash) in obsoleteArchives) {
            compactedArchives += db.delete(
                "_synchro_schema_archives",
                "schema_version = ? AND schema_hash = ?",
                arrayOf(version.toString(), hash),
            )
        }

        return LedgerCompactionResult(
            compactedMutations = compactedMutations,
            compactedBatches = compactedBatches,
            compactedSchemaArchives = compactedArchives,
        )
    }
}
