import Foundation
@preconcurrency import GRDB

struct LedgerCompactionResult: Sendable, Equatable {
    let compactedMutations: Int
    let compactedBatches: Int
    let compactedSchemaArchives: Int
}

/// Bounded, dependency-safe compaction of completed push ledger history (M02).
///
/// Preserves all unresolved intent, sealed/pending/renewal batches, blocked chains,
/// rejected mutations subject to explicit inspection policy, atomic groups with any
/// surviving member, predecessor/normalization references, authoritative replacements
/// suppressing obsolete row protection, and referenced schema archives.
enum LedgerCompactor {
    static let defaultRetentionDays: Int64 = 30
    static let defaultMaxMutationsPerRun: Int = 250

    private struct CandidateRow {
        let mutationID: String
        let atomicGroupID: String?
        let dependencyID: String?
        let normalizedID: String?
    }

    /// Accepted mutations that act as the latest authoritative replacement suppressing
    /// an un-discarded exceeds_push_limit, rejected_terminal, or _synchro_row_protection entry.
    private static let protectedReplacementSubquerySQL = """
        SELECT replacement.mutation_id
        FROM _synchro_pending_changes AS replacement
        WHERE replacement.lifecycle_state = 'accepted'
          AND replacement.local_order = (
              SELECT MAX(r2.local_order)
              FROM _synchro_pending_changes AS r2
              LEFT JOIN _synchro_rejected_mutations AS o2 ON o2.mutation_id = r2.mutation_id
              WHERE r2.table_name = replacement.table_name
                AND r2.record_id = replacement.record_id
                AND (r2.lifecycle_state = 'accepted'
                     OR (r2.lifecycle_state = 'rejected' AND o2.status = 'conflict'))
          )
          AND (
              EXISTS (
                  SELECT 1 FROM _synchro_pending_changes AS p
                  WHERE p.table_name = replacement.table_name
                    AND p.record_id = replacement.record_id
                    AND p.lifecycle_state = 'exceeds_push_limit'
                    AND p.discarded_by_resolution_id IS NULL
                    AND replacement.local_order > p.local_order
              )
              OR EXISTS (
                  SELECT 1 FROM _synchro_rejected_mutations AS rej
                  LEFT JOIN _synchro_pending_changes AS p ON p.mutation_id = rej.mutation_id
                  WHERE rej.table_name = replacement.table_name
                    AND rej.record_id = replacement.record_id
                    AND rej.status = 'rejected_terminal'
                    AND rej.server_row_json IS NULL
                    AND rej.server_version IS NULL
                    AND (p.mutation_id IS NULL OR p.discarded_by_resolution_id IS NULL)
                    AND replacement.local_order > p.local_order
              )
              OR EXISTS (
                  SELECT 1 FROM _synchro_row_protection AS prot
                  LEFT JOIN _synchro_pending_changes AS p ON p.mutation_id = prot.mutation_id
                  WHERE prot.table_name = replacement.table_name
                    AND prot.record_id = replacement.record_id
                    AND (p.mutation_id IS NULL OR p.discarded_by_resolution_id IS NULL)
                    AND replacement.local_order > COALESCE(p.local_order, prot.local_order, 0)
              )
          )
        """

    static func compactEligibleHistory(
        _ db: GRDB.Database,
        retentionSeconds: TimeInterval = TimeInterval(defaultRetentionDays * 24 * 60 * 60),
        maxMutations: Int = defaultMaxMutationsPerRun,
        now: Date = Date()
    ) throws -> LedgerCompactionResult {
        guard maxMutations > 0, retentionSeconds >= 0 else {
            return LedgerCompactionResult(compactedMutations: 0, compactedBatches: 0, compactedSchemaArchives: 0)
        }
        let cutoffDate = now.addingTimeInterval(-retentionSeconds)
        let cutoffISO = SynchroDateCoding.string(from: cutoffDate)
        let candidateWindow = max(maxMutations * 4, maxMutations)

        // Select newest eligible mutations first (local_order DESC) so dependency-chain
        // leaves compact first without starving predecessors under bounded runs.
        let windowRows: [CandidateRow] = try Row.fetchAll(
            db,
            sql: """
                SELECT p.mutation_id, p.atomic_group_id, p.dependency_mutation_id, p.normalized_mutation_id
                FROM _synchro_pending_changes AS p
                WHERE p.lifecycle_state IN ('accepted', 'superseded_before_send', 'cancelled_before_send')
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
                  AND p.mutation_id NOT IN (\(protectedReplacementSubquerySQL))
                ORDER BY p.local_order DESC
                LIMIT ?
                """,
            arguments: [cutoffISO, candidateWindow]
        ).map { row in
            CandidateRow(
                mutationID: row["mutation_id"],
                atomicGroupID: row["atomic_group_id"],
                dependencyID: row["dependency_mutation_id"],
                normalizedID: row["normalized_mutation_id"]
            )
        }

        // Validate atomic groups encountered in the window so partial group compaction
        // is impossible and oversized groups are skipped.
        var eligibleGroupMembers: [String: [CandidateRow]] = [:]
        var checkedGroups = Set<String>()
        var selectedRows: [CandidateRow] = []
        var selectedIDs = Set<String>()

        for row in windowRows {
            if selectedIDs.count >= maxMutations { break }
            if selectedIDs.contains(row.mutationID) { continue }
            if let groupID = row.atomicGroupID {
                if !checkedGroups.insert(groupID).inserted {
                    continue
                }
                let totalMembers = try Int.fetchOne(
                    db,
                    sql: "SELECT COUNT(*) FROM _synchro_pending_changes WHERE atomic_group_id = ?",
                    arguments: [groupID]
                ) ?? 0
                guard totalMembers > 0,
                      totalMembers <= maxMutations,
                      selectedIDs.count + totalMembers <= maxMutations else {
                    continue
                }
                let groupEligible: [CandidateRow] = try Row.fetchAll(
                    db,
                    sql: """
                        SELECT p.mutation_id, p.atomic_group_id, p.dependency_mutation_id, p.normalized_mutation_id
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
                          AND p.mutation_id NOT IN (\(protectedReplacementSubquerySQL))
                        """,
                    arguments: [groupID, cutoffISO]
                ).map { gRow in
                    CandidateRow(
                        mutationID: gRow["mutation_id"],
                        atomicGroupID: gRow["atomic_group_id"],
                        dependencyID: gRow["dependency_mutation_id"],
                        normalizedID: gRow["normalized_mutation_id"]
                    )
                }
                guard groupEligible.count == totalMembers else {
                    continue
                }
                eligibleGroupMembers[groupID] = groupEligible
                for member in groupEligible {
                    selectedRows.append(member)
                    selectedIDs.insert(member.mutationID)
                }
            } else {
                selectedRows.append(row)
                selectedIDs.insert(row.mutationID)
            }
        }

        // Fixed-point prune over the bounded selected set (size <= maxMutations):
        // drop any selected mutation referenced by a surviving (non-selected) mutation,
        // and drop whole atomic groups if any member is pruned.
        if !selectedIDs.isEmpty {
            let placeholders = Array(repeating: "?", count: selectedIDs.count).joined(separator: ", ")
            let selectedList = Array(selectedIDs)
            let externalRefs = try Row.fetchAll(
                db,
                sql: """
                    SELECT mutation_id, dependency_mutation_id, normalized_mutation_id
                    FROM _synchro_pending_changes
                    WHERE dependency_mutation_id IN (\(placeholders))
                       OR normalized_mutation_id IN (\(placeholders))
                    """,
                arguments: StatementArguments(selectedList + selectedList)
            )

            var dependentsByTarget: [String: Set<String>] = [:]
            for ref in externalRefs {
                let refID: String = ref["mutation_id"]
                if let dep: String = ref["dependency_mutation_id"], selectedIDs.contains(dep) {
                    dependentsByTarget[dep, default: []].insert(refID)
                }
                if let norm: String = ref["normalized_mutation_id"], selectedIDs.contains(norm) {
                    dependentsByTarget[norm, default: []].insert(refID)
                }
            }

            let groupByMutationID = Dictionary(
                uniqueKeysWithValues: selectedRows.compactMap { row in
                    row.atomicGroupID.map { (row.mutationID, $0) }
                }
            )
            var changed = true
            while changed {
                changed = false
                var toRemove = Set<String>()
                for id in selectedIDs {
                    if let dependents = dependentsByTarget[id],
                       dependents.contains(where: { !selectedIDs.contains($0) }) {
                        toRemove.insert(id)
                    }
                }
                if !toRemove.isEmpty {
                    var groupsToRemove = Set<String>()
                    for id in toRemove {
                        if let groupID = groupByMutationID[id] {
                            groupsToRemove.insert(groupID)
                        }
                    }
                    for groupID in groupsToRemove {
                        for member in eligibleGroupMembers[groupID] ?? [] {
                            toRemove.insert(member.mutationID)
                        }
                    }
                    for id in toRemove {
                        if selectedIDs.remove(id) != nil {
                            changed = true
                        }
                    }
                }
            }
        }

        var compactedMutations = 0
        for mutationID in selectedIDs {
            try db.execute(sql: "DELETE FROM _synchro_push_batch_members WHERE mutation_id = ?", arguments: [mutationID])
            try db.execute(sql: "DELETE FROM _synchro_mutation_values WHERE mutation_id = ?", arguments: [mutationID])
            try db.execute(sql: "DELETE FROM _synchro_pending_changes WHERE mutation_id = ?", arguments: [mutationID])
            compactedMutations += db.changesCount
        }

        try db.execute(
            sql: """
                DELETE FROM _synchro_push_batches
                WHERE batch_id IN (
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
                """,
            arguments: [cutoffISO, maxMutations]
        )
        let compactedBatches = db.changesCount

        let currentVersion = try SynchroMeta.getInt64(db, key: .schemaVersion)
        let currentHash = try SynchroMeta.get(db, key: .schemaHash) ?? ""
        try db.execute(
            sql: """
                DELETE FROM _synchro_schema_archive
                WHERE rowid IN (
                    SELECT a.rowid
                    FROM _synchro_schema_archive AS a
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
                          SELECT 1 FROM _synchro_seed_receipts AS s
                          WHERE s.schema_version = a.schema_version
                            AND s.schema_hash = a.schema_hash
                      )
                    LIMIT ?
                )
                """,
            arguments: [currentVersion, currentHash, maxMutations]
        )
        let compactedArchives = db.changesCount

        return LedgerCompactionResult(
            compactedMutations: compactedMutations,
            compactedBatches: compactedBatches,
            compactedSchemaArchives: compactedArchives
        )
    }
}
