import Foundation
@preconcurrency import GRDB

struct StoredFieldValue: Codable, Sendable, Equatable {
    let fieldID: String
    let logicalType: String
    let kind: String
    let integerValue: Int64?
    let realValue: Double?
    let textValue: String?
    let blobValue: Data?

    var wireValue: AnyCodable {
        switch kind {
        case "null":
            return AnyCodable(NSNull())
        case "boolean":
            return AnyCodable(integerValue != 0)
        case "integer":
            if logicalType == "int64" {
                return AnyCodable(String(integerValue ?? 0))
            }
            return AnyCodable(integerValue ?? 0)
        case "real":
            return AnyCodable(realValue ?? 0)
        case "blob":
            let encoded = (blobValue ?? Data()).base64EncodedString()
                .replacingOccurrences(of: "+", with: "-")
                .replacingOccurrences(of: "/", with: "_")
                .replacingOccurrences(of: "=", with: "")
            return AnyCodable(encoded)
        default:
            return AnyCodable(textValue ?? "")
        }
    }

    func immutableValue() throws -> AnyCodable {
        switch kind {
        case "null":
            return AnyCodable(NSNull())
        case "boolean":
            guard let integerValue, integerValue == 0 || integerValue == 1 else {
                throw SynchroError.invalidResponse(message: "stored mutation boolean value is invalid")
            }
            return AnyCodable(integerValue == 1)
        case "integer":
            guard let integerValue else {
                throw SynchroError.invalidResponse(message: "stored mutation integer value is invalid")
            }
            return logicalType == "int64" ? AnyCodable(String(integerValue)) : AnyCodable(integerValue)
        case "real":
            guard let realValue, realValue.isFinite else {
                throw SynchroError.invalidResponse(message: "stored mutation real value is invalid")
            }
            return AnyCodable(realValue)
        case "text":
            guard let textValue else {
                throw SynchroError.invalidResponse(message: "stored mutation text value is invalid")
            }
            return AnyCodable(textValue)
        case "blob":
            guard let blobValue else {
                throw SynchroError.invalidResponse(message: "stored mutation blob value is invalid")
            }
            let encoded = blobValue.base64EncodedString()
                .replacingOccurrences(of: "+", with: "-")
                .replacingOccurrences(of: "/", with: "_")
                .replacingOccurrences(of: "=", with: "")
            return AnyCodable(encoded)
        default:
            throw SynchroError.invalidResponse(message: "stored mutation value has an invalid kind")
        }
    }
}

struct PendingChange: Codable, Sendable, Equatable {
    let mutationID: String
    let localOrder: Int64
    let tableID: String?
    let recordID: String
    let tableName: String
    let pkFieldID: String?
    let pkLogicalType: String?
    let operation: String
    var baseUpdatedAt: String?
    let clientUpdatedAt: String
    let authoredSchemaVersion: Int64?
    let authoredSchemaHash: String?
    var lifecycleState: String
    let sourceKind: String
    var dependencyMutationID: String?
    var normalizedMutationID: String?
    let sealedBatchID: String?
    let sealedOrdinal: Int64?
    let atomicGroupID: String?
    var fieldValuesByID: [String: StoredFieldValue] = [:]

    // Kept for source compatibility with pre-ledger inspection code.
    var localRevision: Int64 { localOrder }

    init(
        mutationID: String,
        localOrder: Int64,
        tableID: String?,
        recordID: String,
        tableName: String,
        pkFieldID: String?,
        pkLogicalType: String?,
        operation: String,
        baseUpdatedAt: String?,
        clientUpdatedAt: String,
        authoredSchemaVersion: Int64?,
        authoredSchemaHash: String?,
        lifecycleState: String,
        sourceKind: String,
        dependencyMutationID: String?,
        normalizedMutationID: String?,
        sealedBatchID: String?,
        sealedOrdinal: Int64?,
        atomicGroupID: String? = nil,
        fieldValuesByID: [String: StoredFieldValue] = [:]
    ) {
        self.mutationID = mutationID
        self.localOrder = localOrder
        self.tableID = tableID
        self.recordID = recordID
        self.tableName = tableName
        self.pkFieldID = pkFieldID
        self.pkLogicalType = pkLogicalType
        self.operation = operation == "create" ? "insert" : operation
        self.baseUpdatedAt = baseUpdatedAt
        self.clientUpdatedAt = clientUpdatedAt
        self.authoredSchemaVersion = authoredSchemaVersion
        self.authoredSchemaHash = authoredSchemaHash
        self.lifecycleState = lifecycleState
        self.sourceKind = sourceKind
        self.dependencyMutationID = dependencyMutationID
        self.normalizedMutationID = normalizedMutationID
        self.sealedBatchID = sealedBatchID
        self.sealedOrdinal = sealedOrdinal
        self.atomicGroupID = atomicGroupID
        self.fieldValuesByID = fieldValuesByID
    }

    enum CodingKeys: String, CodingKey {
        case mutationID = "mutation_id"
        case localOrder = "local_order"
        case localRevision = "local_revision"
        case tableID = "table_id"
        case recordID = "record_id"
        case tableName = "table_name"
        case pkFieldID = "pk_field_id"
        case pkLogicalType = "pk_logical_type"
        case operation
        case baseUpdatedAt = "base_updated_at"
        case clientUpdatedAt = "client_updated_at"
        case authoredSchemaVersion = "authored_schema_version"
        case authoredSchemaHash = "authored_schema_hash"
        case lifecycleState = "lifecycle_state"
        case sourceKind = "source_kind"
        case dependencyMutationID = "dependency_mutation_id"
        case normalizedMutationID = "normalized_mutation_id"
        case sealedBatchID = "sealed_batch_id"
        case sealedOrdinal = "sealed_ordinal"
        case atomicGroupID = "atomic_group_id"
        case fieldValuesByID = "field_values"
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        let tableName = try c.decode(String.self, forKey: .tableName)
        let recordID = try c.decode(String.self, forKey: .recordID)
        let operationText = try c.decode(String.self, forKey: .operation)
        let clientVersion = try c.decode(String.self, forKey: .clientUpdatedAt)
        let oldRevision = try c.decodeIfPresent(Int64.self, forKey: .localRevision) ?? 0
        let mutationID = try c.decodeIfPresent(String.self, forKey: .mutationID)
            ?? Integrity.stableUUID(
                domain: "synchro:v3:local-mutation-id:v1",
                values: [tableName, recordID, operationText, clientVersion, String(oldRevision)]
            )
        self.init(
            mutationID: mutationID,
            localOrder: try c.decodeIfPresent(Int64.self, forKey: .localOrder) ?? oldRevision,
            tableID: try c.decodeIfPresent(String.self, forKey: .tableID),
            recordID: recordID,
            tableName: tableName,
            pkFieldID: try c.decodeIfPresent(String.self, forKey: .pkFieldID),
            pkLogicalType: try c.decodeIfPresent(String.self, forKey: .pkLogicalType),
            operation: operationText,
            baseUpdatedAt: try c.decodeIfPresent(String.self, forKey: .baseUpdatedAt),
            clientUpdatedAt: clientVersion,
            authoredSchemaVersion: try c.decodeIfPresent(Int64.self, forKey: .authoredSchemaVersion),
            authoredSchemaHash: try c.decodeIfPresent(String.self, forKey: .authoredSchemaHash),
            lifecycleState: try c.decodeIfPresent(String.self, forKey: .lifecycleState) ?? "sealed",
            sourceKind: try c.decodeIfPresent(String.self, forKey: .sourceKind) ?? "legacy_import",
            dependencyMutationID: try c.decodeIfPresent(String.self, forKey: .dependencyMutationID),
            normalizedMutationID: try c.decodeIfPresent(String.self, forKey: .normalizedMutationID),
            sealedBatchID: try c.decodeIfPresent(String.self, forKey: .sealedBatchID),
            sealedOrdinal: try c.decodeIfPresent(Int64.self, forKey: .sealedOrdinal),
            atomicGroupID: try c.decodeIfPresent(String.self, forKey: .atomicGroupID),
            fieldValuesByID: try c.decodeIfPresent([String: StoredFieldValue].self, forKey: .fieldValuesByID) ?? [:]
        )
    }

    func encode(to encoder: Encoder) throws {
        var c = encoder.container(keyedBy: CodingKeys.self)
        try c.encode(mutationID, forKey: .mutationID)
        try c.encode(localOrder, forKey: .localOrder)
        try c.encodeIfPresent(tableID, forKey: .tableID)
        try c.encode(recordID, forKey: .recordID)
        try c.encode(tableName, forKey: .tableName)
        try c.encodeIfPresent(pkFieldID, forKey: .pkFieldID)
        try c.encodeIfPresent(pkLogicalType, forKey: .pkLogicalType)
        try c.encode(operation, forKey: .operation)
        try c.encodeIfPresent(baseUpdatedAt, forKey: .baseUpdatedAt)
        try c.encode(clientUpdatedAt, forKey: .clientUpdatedAt)
        try c.encodeIfPresent(authoredSchemaVersion, forKey: .authoredSchemaVersion)
        try c.encodeIfPresent(authoredSchemaHash, forKey: .authoredSchemaHash)
        try c.encode(lifecycleState, forKey: .lifecycleState)
        try c.encode(sourceKind, forKey: .sourceKind)
        try c.encodeIfPresent(dependencyMutationID, forKey: .dependencyMutationID)
        try c.encodeIfPresent(normalizedMutationID, forKey: .normalizedMutationID)
        try c.encodeIfPresent(sealedBatchID, forKey: .sealedBatchID)
        try c.encodeIfPresent(sealedOrdinal, forKey: .sealedOrdinal)
        try c.encodeIfPresent(atomicGroupID, forKey: .atomicGroupID)
        try c.encode(fieldValuesByID, forKey: .fieldValuesByID)
    }

    init(row: Row, fieldValuesByID: [String: StoredFieldValue] = [:]) {
        self.init(
            mutationID: row["mutation_id"],
            localOrder: row["local_order"],
            tableID: row["table_id"],
            recordID: row["record_id"],
            tableName: row["table_name"],
            pkFieldID: row["pk_field_id"],
            pkLogicalType: row["pk_logical_type"],
            operation: row["operation"],
            baseUpdatedAt: row["base_version"],
            clientUpdatedAt: row["client_version"],
            authoredSchemaVersion: row["authored_schema_version"],
            authoredSchemaHash: row["authored_schema_hash"],
            lifecycleState: row["lifecycle_state"],
            sourceKind: row["source_kind"],
            dependencyMutationID: row["dependency_mutation_id"],
            normalizedMutationID: row["normalized_mutation_id"],
            sealedBatchID: row["sealed_batch_id"],
            sealedOrdinal: row["sealed_ordinal"],
            atomicGroupID: row["atomic_group_id"],
            fieldValuesByID: fieldValuesByID
        )
    }
}

struct ByteExactStringKey: Hashable, Sendable {
    let utf8: Data

    init(_ value: String) {
        self.utf8 = Data(value.utf8)
    }
}

func utf8BytesEqual(_ lhs: String, _ rhs: String) -> Bool {
    lhs.utf8.elementsEqual(rhs.utf8)
}

func utf8BytesEqual(_ lhs: String?, _ rhs: String?) -> Bool {
    switch (lhs, rhs) {
    case (nil, nil):
        return true
    case let (l?, r?):
        return l.utf8.elementsEqual(r.utf8)
    default:
        return false
    }
}

func typedPrimaryKeysByteEqual(_ lhs: [String: AnyCodable], _ rhs: [String: AnyCodable]) -> Bool {
    guard lhs.count == rhs.count else { return false }
    for (key, leftValue) in lhs {
        guard let rightEntry = rhs.first(where: { utf8BytesEqual($0.key, key) }) else {
            return false
        }
        if let leftString = leftValue.value as? String,
           let rightString = rightEntry.value.value as? String {
            guard utf8BytesEqual(leftString, rightString) else { return false }
        } else {
            guard leftValue == rightEntry.value else { return false }
        }
    }
    return true
}

struct LogicalRowIdentity: Hashable, Sendable {
    let tableID: Data
    let pkFieldID: Data
    let pkLogicalType: Data
    let recordID: Data

    init(
        tableID: String,
        pkFieldID: String,
        pkLogicalType: String,
        recordID: String
    ) {
        self.tableID = Data(tableID.utf8)
        self.pkFieldID = Data(pkFieldID.utf8)
        self.pkLogicalType = Data(pkLogicalType.utf8)
        self.recordID = Data(recordID.utf8)
    }
}

final class ChangeTracker: @unchecked Sendable {
    private let database: SynchroDatabase

    init(database: SynchroDatabase) {
        self.database = database
    }

    /// Returns current records only. A legacy import throws, as in the published releases.
    func inspectPendingMutations() throws -> [PendingMutationInspection] {
        try database.readTransaction { try inspectMutations($0, includeTerminal: false) }.map(Self.currentMutation)
    }

    /// Returns current records only. A legacy import throws, as in the published releases.
    func inspectRetainedMutations() throws -> [PendingMutationInspection] {
        try inspectRetainedMutationRecords().map(Self.currentMutation)
    }

    func inspectRetainedMutationRecords() throws -> [RetainedMutationInspection] {
        try database.readTransaction { try inspectMutations($0, includeTerminal: true) }
    }

    private static func currentMutation(_ record: RetainedMutationInspection) throws -> PendingMutationInspection {
        guard let mutation = record.current else {
            throw SynchroError.invalidResponse(message: "stored mutation cannot be inspected")
        }
        return mutation
    }

    func inspectMutations(_ db: GRDB.Database, includeTerminal: Bool) throws -> [RetainedMutationInspection] {
        let terminalStates = includeTerminal ? ", 'rejected', 'exceeds_push_limit'" : ""
        let rows = try Row.fetchAll(
            db,
            sql: """
                SELECT mutation_id, local_order, table_id, record_id, table_name, pk_field_id,
                       pk_logical_type, operation, base_version, client_version,
                       authored_schema_version, authored_schema_hash, lifecycle_state, source_kind,
                       dependency_mutation_id, normalized_mutation_id, sealed_batch_id, sealed_ordinal,
                       atomic_group_id
                FROM _synchro_pending_changes
                WHERE lifecycle_state IN (
                    'unsealed', 'sealed', 'legacy_blocked', 'blocked_by_predecessor',
                    'superseded_before_send', 'cancelled_before_send'\(terminalStates)
                )
                ORDER BY local_order
                """
        )
        return try rows.map { row in
            let change = PendingChange(row: row)
            guard let operation = inspectableOperation(for: change.operation),
                  let status = localMutationStatus(for: change.lifecycleState) else {
                throw SynchroError.invalidResponse(message: "stored mutation cannot be inspected")
            }
            let storedFields = try loadFieldValues(db, mutationID: change.mutationID)
            if let legacy = legacyInspection(change, operation: operation, status: status, hasFields: !storedFields.isEmpty) {
                return .legacy(legacy)
            }
            guard let tableID = change.tableID,
                  let primaryKeyFieldID = change.pkFieldID,
                  let primaryKeyLogicalType = change.pkLogicalType,
                  let schemaVersion = change.authoredSchemaVersion,
                  let schemaHash = change.authoredSchemaHash else {
                throw SynchroError.invalidResponse(message: "stored mutation cannot be inspected")
            }
            let authoredFields = try storedFields
                .values
                .sorted { $0.fieldID < $1.fieldID }
                .map { value in
                    AuthoredMutationField(
                        fieldID: value.fieldID,
                        logicalType: value.logicalType,
                        value: try value.immutableValue()
                    )
                }
            return .current(PendingMutationInspection(
                mutationID: change.mutationID,
                localOrder: change.localOrder,
                tableID: tableID,
                tableName: change.tableName,
                recordID: change.recordID,
                primaryKeyFieldID: primaryKeyFieldID,
                primaryKeyLogicalType: primaryKeyLogicalType,
                operation: operation,
                authoredSchema: SchemaRef(version: schemaVersion, hash: schemaHash),
                baseVersion: change.baseUpdatedAt,
                clientVersion: change.clientUpdatedAt,
                status: status,
                sourceKind: change.sourceKind,
                dependsOnMutationID: change.dependencyMutationID,
                normalizedMutationID: change.normalizedMutationID,
                sealedBatchID: change.sealedBatchID,
                sealedOrdinal: change.sealedOrdinal.flatMap(Int.init),
                authoredFields: authoredFields,
                atomicGroupID: change.atomicGroupID
            ))
        }
    }

    /// Returns a legacy record only when the row has the complete legacy-import
    /// shape. A row with only some modern bindings is not inspectable.
    private func legacyInspection(
        _ change: PendingChange,
        operation: Operation,
        status: LocalMutationStatus,
        hasFields: Bool
    ) -> LegacyMutationInspection? {
        guard change.sourceKind == "legacy_import",
              change.tableID == nil,
              change.pkFieldID == nil,
              change.pkLogicalType == nil,
              change.authoredSchemaVersion == nil,
              change.authoredSchemaHash == nil,
              change.dependencyMutationID == nil,
              change.normalizedMutationID == nil,
              change.sealedBatchID == nil,
              change.sealedOrdinal == nil,
              !hasFields else {
            return nil
        }
        return LegacyMutationInspection(
            mutationID: change.mutationID,
            localOrder: change.localOrder,
            tableName: change.tableName,
            recordID: change.recordID,
            operation: operation,
            baseVersion: change.baseUpdatedAt,
            clientVersion: change.clientUpdatedAt,
            status: status,
            sourceKind: change.sourceKind
        )
    }

    func pendingChanges(limit: Int = 100) throws -> [PendingChange] {
        try database.writeTransaction { db in
            try normalizeUnsealedChains(db)
            return try pendingChanges(db, limit: limit)
        }
    }

    /// Selects the next batch candidates in capture order.
    ///
    /// Ungrouped candidates form a run of at most `limit` entries that stops at the
    /// first grouped entry. A group is selected only as a whole, and only when every
    /// member is sendable. Otherwise the group waits and no candidate is selected.
    func pendingChanges(_ db: GRDB.Database, limit: Int) throws -> [PendingChange] {
        try normalizeUnsealedChains(db)
        let rows = try fetchInCaptureOrder(
            db,
            where: """
                candidate.lifecycle_state = 'unsealed'
                  AND candidate.dependency_mutation_id IS NULL
                  AND (candidate.operation = 'insert' OR candidate.base_version IS NOT NULL)
                """,
            arguments: [],
            limit: limit
        )
        let candidates: [Row]
        if let groupID: String = rows.first?["atomic_group_id"] {
            candidates = try fetchInCaptureOrder(
                db,
                where: """
                    candidate.atomic_group_id = ?
                      AND candidate.lifecycle_state NOT IN ('superseded_before_send', 'cancelled_before_send')
                    """,
                arguments: [groupID]
            )
            let sendable = candidates.allSatisfy { row in
                (row["lifecycle_state"] as String?) == "unsealed"
                    && (row["dependency_mutation_id"] as String?) == nil
                    && ((row["operation"] as String?) == "insert" || (row["base_version"] as String?) != nil)
            }
            guard sendable else { return [] }
        } else {
            candidates = Array(rows.prefix { ($0["atomic_group_id"] as String?) == nil })
        }
        return try candidates.map { row in
            try PendingChange(row: row, fieldValuesByID: loadFieldValues(db, mutationID: row["mutation_id"]))
        }
    }

    func hydratePendingForPush(pending: [PendingChange], syncedTables: [LocalSchemaTable]) throws -> [PushRecord] {
        try database.readTransaction { db in
            try hydratePendingForPush(db, pending: pending, syncedTables: syncedTables)
        }
    }

    func hydratePendingForPush(
        _ db: GRDB.Database,
        pending: [PendingChange],
        syncedTables: [LocalSchemaTable]
    ) throws -> [PushRecord] {
        let tableMap = Dictionary(uniqueKeysWithValues: syncedTables.map { ($0.tableID, $0) })
        return try pending.map { change in
            guard let tableID = change.tableID,
                  let schema = tableMap[tableID] else {
                throw SynchroError.invalidResponse(message: "cannot hydrate pending change for unknown table \(change.tableName)")
            }
            guard change.operation == "insert" || change.operation == "update" || change.operation == "delete" else {
                throw SynchroError.invalidResponse(message: "cannot hydrate unknown local operation \(change.operation)")
            }
            if change.operation != "insert" && (change.baseUpdatedAt ?? "").isEmpty {
                throw SynchroError.invalidResponse(message: "cannot hydrate mutation without a server version for \(change.tableName)/\(change.recordID)")
            }
            let values = change.fieldValuesByID
            if change.operation != "delete" && values.isEmpty {
                throw SynchroError.invalidResponse(message: "cannot hydrate mutation without immutable authored fields for \(change.tableName)/\(change.recordID)")
            }
            let data = Dictionary(uniqueKeysWithValues: schema.columns.compactMap { column in
                values[column.fieldID].map { (column.name, $0.wireValue) }
            })
            return PushRecord(
                id: change.recordID,
                tableName: change.tableName,
                operation: change.operation,
                data: change.operation == "delete" ? nil : data,
                clientUpdatedAt: change.clientUpdatedAt,
                baseUpdatedAt: change.operation == "insert" ? nil : change.baseUpdatedAt,
                localRevision: change.localOrder,
                fieldValuesByID: values
            )
        }
    }

    func fieldValues(_ db: GRDB.Database, mutationID: String) throws -> [String: StoredFieldValue] {
        try loadFieldValues(db, mutationID: mutationID)
    }

    func markPendingAsSealed(_ db: GRDB.Database, batchID: String, pending: [PendingChange]) throws {
        for (ordinal, change) in pending.enumerated() {
            try db.execute(
                sql: "INSERT INTO _synchro_push_batch_members (batch_id, mutation_id, ordinal) VALUES (?, ?, ?)",
                arguments: [batchID, change.mutationID, ordinal]
            )
            try db.execute(
                sql: """
                    UPDATE _synchro_pending_changes
                    SET lifecycle_state = 'sealed', sealed_batch_id = ?, sealed_ordinal = ?, updated_at = ?
                    WHERE mutation_id = ? AND lifecycle_state = 'unsealed'
                    """,
                arguments: [batchID, ordinal, SynchroDateCoding.now(), change.mutationID]
            )
            guard db.changesCount == 1 else {
                throw SynchroError.invalidResponse(message: "mutation was not sealed exactly once")
            }
        }
    }

    func entriesForBatch(_ db: GRDB.Database, batchID: String) throws -> [PendingChange] {
        let rows = try Row.fetchAll(
            db,
            sql: """
                SELECT l.mutation_id, l.local_order, l.table_id, l.record_id, l.table_name, l.pk_field_id,
                       l.pk_logical_type, l.operation, l.base_version, l.client_version,
                       l.authored_schema_version, l.authored_schema_hash, l.lifecycle_state, l.source_kind,
                       l.dependency_mutation_id, l.normalized_mutation_id, l.sealed_batch_id, l.sealed_ordinal, l.atomic_group_id
                FROM _synchro_push_batch_members m
                JOIN _synchro_pending_changes l ON l.mutation_id = m.mutation_id
                WHERE m.batch_id = ?
                ORDER BY m.ordinal
                """,
            arguments: [batchID]
        )
        return try rows.map { row in
            try PendingChange(row: row, fieldValuesByID: loadFieldValues(db, mutationID: row["mutation_id"]))
        }
    }

    func markAccepted(
        _ db: GRDB.Database,
        mutationID: String,
        acceptedJSON: String
    ) throws {
        try db.execute(
            sql: """
                UPDATE _synchro_pending_changes
                SET lifecycle_state = 'accepted', accepted_json = ?, updated_at = ?
                WHERE mutation_id = ? AND lifecycle_state IN ('sealed', 'unsealed', 'legacy_blocked')
                """,
            arguments: [acceptedJSON, SynchroDateCoding.now(), mutationID]
        )
        guard db.changesCount == 1 else {
            throw SynchroError.invalidResponse(message: "accepted mutation identity is not mutable")
        }
    }

    func markRejected(
        _ db: GRDB.Database,
        mutationID: String,
        rejectedJSON: String
    ) throws {
        try db.execute(
            sql: """
                UPDATE _synchro_pending_changes
                SET lifecycle_state = 'rejected', rejected_json = ?, updated_at = ?
                WHERE mutation_id = ? AND lifecycle_state IN ('sealed', 'unsealed', 'legacy_blocked')
                """,
            arguments: [rejectedJSON, SynchroDateCoding.now(), mutationID]
        )
        guard db.changesCount == 1 else {
            throw SynchroError.invalidResponse(message: "rejected mutation identity is not mutable")
        }
    }

    /// Moves an unsealed mutation that the server cannot accept to the local terminal state.
    ///
    /// The server rejects a mutation with more than the per-mutation limits.
    /// The client does not send this mutation and does not keep a rejected outcome for it.
    func markExceedsPushLimit(_ db: GRDB.Database, mutationID: String) throws {
        try db.execute(
            sql: """
                UPDATE _synchro_pending_changes
                SET lifecycle_state = 'exceeds_push_limit', updated_at = ?
                WHERE mutation_id = ? AND lifecycle_state = 'unsealed'
                """,
            arguments: [SynchroDateCoding.now(), mutationID]
        )
        guard db.changesCount == 1 else {
            throw SynchroError.invalidResponse(message: "oversize mutation identity is not mutable")
        }
    }

    func successors(_ db: GRDB.Database, predecessorID: String) throws -> [PendingChange] {
        let rows = try Row.fetchAll(
            db,
            sql: """
                SELECT mutation_id, local_order, table_id, record_id, table_name, pk_field_id,
                       pk_logical_type, operation, base_version, client_version,
                       authored_schema_version, authored_schema_hash, lifecycle_state, source_kind,
                       dependency_mutation_id, normalized_mutation_id, sealed_batch_id, sealed_ordinal, atomic_group_id
                FROM _synchro_pending_changes
                WHERE dependency_mutation_id = ? AND lifecycle_state NOT IN ('accepted', 'rejected', 'exceeds_push_limit', 'superseded_before_send', 'cancelled_before_send')
                ORDER BY local_order
                """,
            arguments: [predecessorID]
        )
        return try rows.map { row in
            try PendingChange(row: row, fieldValuesByID: loadFieldValues(db, mutationID: row["mutation_id"]))
        }
    }

    func refreshUnsealedSuccessor(
        _ db: GRDB.Database,
        mutationID: String,
        serverVersion: String
    ) throws {
        try db.execute(
            sql: """
                UPDATE _synchro_pending_changes
                SET base_version = ?, dependency_mutation_id = NULL, updated_at = ?
                WHERE mutation_id = ? AND lifecycle_state = 'unsealed'
                  AND operation IN ('update', 'delete')
                """,
            arguments: [serverVersion, SynchroDateCoding.now(), mutationID]
        )
    }

    func blockDependents(_ db: GRDB.Database, predecessorID: String) throws {
        try blockDescendants(db, of: predecessorID)
        try blockUnsentGroupMembers(db)
    }

    private func blockDescendants(_ db: GRDB.Database, of predecessorID: String) throws {
        try db.execute(
            sql: """
                WITH RECURSIVE descendants(mutation_id) AS (
                    SELECT mutation_id
                    FROM _synchro_pending_changes
                    WHERE dependency_mutation_id = ?
                      AND lifecycle_state NOT IN ('accepted', 'rejected', 'exceeds_push_limit', 'superseded_before_send', 'cancelled_before_send')
                    UNION ALL
                    SELECT child.mutation_id
                    FROM _synchro_pending_changes child
                    JOIN descendants parent ON child.dependency_mutation_id = parent.mutation_id
                    WHERE child.lifecycle_state NOT IN ('accepted', 'rejected', 'exceeds_push_limit', 'superseded_before_send', 'cancelled_before_send')
                )
                UPDATE _synchro_pending_changes
                SET lifecycle_state = 'blocked_by_predecessor', updated_at = ?
                WHERE mutation_id IN (SELECT mutation_id FROM descendants)
                  AND lifecycle_state NOT IN ('accepted', 'rejected', 'exceeds_push_limit', 'superseded_before_send', 'cancelled_before_send')
                """,
            arguments: [predecessorID, SynchroDateCoding.now()]
        )
    }

    /// Marks every unsent member of a group `blocked_by_predecessor` when one member is
    /// blocked, and then blocks the dependents of each newly blocked member.
    ///
    /// A member that depends on a blocked mutation can never be sent, so it also blocks
    /// its group. Otherwise the group waits forever and no later batch is selected.
    private func blockUnsentGroupMembers(_ db: GRDB.Database) throws {
        while true {
            let memberIDs = try String.fetchAll(
                db,
                sql: """
                    SELECT mutation_id FROM _synchro_pending_changes
                    WHERE lifecycle_state = 'unsealed'
                      AND atomic_group_id IN (
                          SELECT member.atomic_group_id
                          FROM _synchro_pending_changes AS member
                          LEFT JOIN _synchro_pending_changes AS predecessor
                            ON predecessor.mutation_id = member.dependency_mutation_id
                          WHERE member.atomic_group_id IS NOT NULL
                            AND 'blocked_by_predecessor' IN (member.lifecycle_state, predecessor.lifecycle_state)
                      )
                    """
            )
            guard !memberIDs.isEmpty else { return }
            for memberID in memberIDs {
                try db.execute(
                    sql: "UPDATE _synchro_pending_changes SET lifecycle_state = 'blocked_by_predecessor', updated_at = ? WHERE mutation_id = ? AND lifecycle_state = 'unsealed'",
                    arguments: [SynchroDateCoding.now(), memberID]
                )
                try blockDescendants(db, of: memberID)
            }
        }
    }

    /// Applies the commit-time group rules that come before measurement and gives the normalized group.
    ///
    /// The rules are the delete rule and chain normalization of the group rows only.
    func normalizeAtomicGroup(_ db: GRDB.Database, groupID: String) throws -> [PendingChange] {
        let group = try loadUnsealedEntries(db, atomicGroupID: groupID)
        var deletedRows = Set<LogicalRowIdentity>()
        for entry in group {
            guard let identity = rowIdentity(entry) else { continue }
            guard !deletedRows.contains(identity) else {
                throw SynchroError.atomicGroupInvalid(reason: .deleteFollowedByWrite)
            }
            if entry.operation == "delete" {
                deletedRows.insert(identity)
            }
        }
        try normalizeRuns(db, entries: group, anyPredecessor: true)
        return try loadUnsealedEntries(db, atomicGroupID: groupID)
    }

    func laterUnresolved(
        _ db: GRDB.Database,
        after predecessor: PendingChange
    ) throws -> [PendingChange] {
        let rows = try Row.fetchAll(
            db,
            sql: """
                SELECT mutation_id, local_order, table_id, record_id, table_name, pk_field_id,
                       pk_logical_type, operation, base_version, client_version,
                       authored_schema_version, authored_schema_hash, lifecycle_state, source_kind,
                       dependency_mutation_id, normalized_mutation_id, sealed_batch_id, sealed_ordinal, atomic_group_id
                FROM _synchro_pending_changes
                WHERE table_id = ? AND pk_field_id = ? AND pk_logical_type = ? AND record_id = ?
                  AND local_order > ?
                  AND lifecycle_state NOT IN ('accepted', 'rejected', 'exceeds_push_limit', 'superseded_before_send', 'cancelled_before_send')
                ORDER BY local_order
                """,
            arguments: [
                predecessor.tableID,
                predecessor.pkFieldID,
                predecessor.pkLogicalType,
                predecessor.recordID,
                predecessor.localOrder,
            ]
        )
        return try rows.map { row in
            try PendingChange(row: row, fieldValuesByID: loadFieldValues(db, mutationID: row["mutation_id"]))
        }
    }

    func removePending(entries: [PendingChange]) throws {
        guard !entries.isEmpty else { return }
        try database.writeTransaction { db in
            for entry in entries {
                try db.execute(
                    sql: "UPDATE _synchro_pending_changes SET lifecycle_state = 'cancelled_before_send', updated_at = ? WHERE mutation_id = ? AND lifecycle_state = 'unsealed'",
                    arguments: [SynchroDateCoding.now(), entry.mutationID]
                )
            }
        }
    }

    func removePendingByIDs(entries: [(tableName: String, recordID: String)]) throws {
        guard !entries.isEmpty else { return }
        try database.writeTransaction { db in
            for entry in entries {
                try db.execute(
                    sql: "UPDATE _synchro_pending_changes SET lifecycle_state = 'cancelled_before_send', updated_at = ? WHERE table_name = ? AND record_id = ? AND lifecycle_state = 'unsealed'",
                    arguments: [SynchroDateCoding.now(), entry.tableName, entry.recordID]
                )
            }
        }
    }

    func clearTable(table: String) throws {
        try database.writeTransaction { db in
            try db.execute(
                sql: "UPDATE _synchro_pending_changes SET lifecycle_state = 'cancelled_before_send', updated_at = ? WHERE table_name = ? AND lifecycle_state = 'unsealed'",
                arguments: [SynchroDateCoding.now(), table]
            )
        }
    }

    func clearAll() throws {
        try database.writeTransaction { db in
            try db.execute(
                sql: "UPDATE _synchro_pending_changes SET lifecycle_state = 'cancelled_before_send', updated_at = ? WHERE lifecycle_state = 'unsealed'",
                arguments: [SynchroDateCoding.now()]
            )
            _ = try SynchroMeta.bumpIntegrityEpoch(db)
        }
    }

    func hasPendingChanges() throws -> Bool {
        try pendingChangeCount() > 0
    }

    func hasUnsealedChanges() throws -> Bool {
        try database.readTransaction { db in
            try Bool.fetchOne(
                db,
                sql: "SELECT EXISTS(SELECT 1 FROM _synchro_pending_changes WHERE lifecycle_state = 'unsealed')"
            ) ?? false
        }
    }

    func pendingChangeCount() throws -> Int {
        let (count, needsNormalization) = try database.readTransaction { db -> (Int, Bool) in
            if try hasPendingNormalizationWork(db) {
                return (0, true)
            }
            return (try countPendingChanges(db), false)
        }
        if !needsNormalization {
            return count
        }
        return try database.writeTransaction { db in
            try normalizeUnsealedChains(db)
            return try countPendingChanges(db)
        }
    }

    /// Cheap read-only check so healthy polls avoid taking a SQLite write lock
    /// while multi-entry chains or newly blocked dependents still normalize on demand.
    private func hasPendingNormalizationWork(_ db: GRDB.Database) throws -> Bool {
        let hasChain = try Bool.fetchOne(
            db,
            sql: """
                SELECT EXISTS(
                    SELECT 1
                    FROM _synchro_pending_changes
                    WHERE lifecycle_state = 'unsealed'
                      AND table_id IS NOT NULL
                      AND pk_field_id IS NOT NULL
                      AND pk_logical_type IS NOT NULL
                    GROUP BY table_id, pk_field_id, pk_logical_type, record_id
                    HAVING COUNT(*) > 1
                )
                """
        ) ?? false
        if hasChain {
            return true
        }
        let hasBlockedDependent = try Bool.fetchOne(
            db,
            sql: """
                SELECT EXISTS(
                    SELECT 1
                    FROM _synchro_pending_changes AS child
                    JOIN _synchro_pending_changes AS parent
                      ON parent.mutation_id = child.dependency_mutation_id
                    WHERE child.lifecycle_state = 'unsealed'
                      AND parent.lifecycle_state IN ('blocked_by_predecessor', 'legacy_blocked')
                )
                """
        ) ?? false
        if hasBlockedDependent {
            return true
        }
        return try Bool.fetchOne(
            db,
            sql: """
                SELECT EXISTS(
                    SELECT 1
                    FROM _synchro_pending_changes AS member
                    WHERE member.lifecycle_state = 'unsealed'
                      AND member.atomic_group_id IS NOT NULL
                      AND member.atomic_group_id IN (
                          SELECT other.atomic_group_id
                          FROM _synchro_pending_changes AS other
                          LEFT JOIN _synchro_pending_changes AS predecessor
                            ON predecessor.mutation_id = other.dependency_mutation_id
                          WHERE other.atomic_group_id IS NOT NULL
                            AND 'blocked_by_predecessor' IN (other.lifecycle_state, predecessor.lifecycle_state)
                      )
                )
                """
        ) ?? false
    }

    func pendingChangeSummary() throws -> PendingChangeSummary {
        try database.readTransaction { db in
            try pendingChangeSummary(db)
        }
    }

    func pendingChangeSummary(_ db: GRDB.Database) throws -> PendingChangeSummary {
        var sendable = 0
        var sealed = 0
        var blocked = 0
        var terminal = 0
        let rows = try Row.fetchAll(
            db,
            sql: "SELECT lifecycle_state, COUNT(*) AS cnt FROM _synchro_pending_changes GROUP BY lifecycle_state"
        )
        for row in rows {
            let state: String = row["lifecycle_state"]
            let count: Int = row["cnt"]
            switch state {
            case "unsealed":
                sendable += count
            case "sealed":
                sealed += count
            case "blocked_by_predecessor", "legacy_blocked", "exceeds_push_limit":
                blocked += count
            case "accepted", "rejected", "superseded_before_send", "cancelled_before_send":
                terminal += count
            default:
                break
            }
        }
        return PendingChangeSummary(
            unresolved: sendable + sealed + blocked,
            sendable: sendable,
            sealed: sealed,
            blocked: blocked,
            terminal: terminal
        )
    }

    /// Counts pending changes without normalization, so a read-only snapshot can use it.
    func countPendingChanges(_ db: GRDB.Database) throws -> Int {
        try Int.fetchOne(
            db,
            sql: "SELECT COUNT(*) FROM _synchro_pending_changes WHERE lifecycle_state NOT IN ('accepted', 'rejected', 'exceeds_push_limit', 'superseded_before_send', 'cancelled_before_send')"
        ) ?? 0
    }

    /// Atomically cancels a complete connected blocked-mutation chain (including
    /// all unsent dependents and atomic group members), releases stale local
    /// projection protection on its affected terminal predecessors, and schedules
    /// authoritative scope refresh.
    func discardBlockedMutations(expectedMutationIDs: [String]) throws {
        guard !expectedMutationIDs.isEmpty else {
            throw SynchroError.invalidResponse(message: "expectedMutationIDs must not be empty")
        }
        var expectedSet = Set<String>()
        for id in expectedMutationIDs {
            let trimmed = id.trimmingCharacters(in: .whitespacesAndNewlines)
            guard !trimmed.isEmpty, expectedSet.insert(id).inserted else {
                throw SynchroError.invalidResponse(message: "expectedMutationIDs contains blank or duplicate mutation IDs")
            }
        }

        try database.writeSyncLockedTransaction { db in
            let eligibleStates: Set<String> = ["blocked_by_predecessor", "exceeds_push_limit"]
            let rows = try Row.fetchAll(
                db,
                sql: """
                    SELECT mutation_id, local_order, table_id, record_id, table_name, pk_field_id,
                           pk_logical_type, operation, base_version, client_version,
                           authored_schema_version, authored_schema_hash, lifecycle_state, source_kind,
                           dependency_mutation_id, normalized_mutation_id, sealed_batch_id, sealed_ordinal,
                           atomic_group_id
                    FROM _synchro_pending_changes
                    WHERE lifecycle_state IN (
                        'unsealed', 'sealed', 'blocked_by_predecessor', 'exceeds_push_limit', 'legacy_blocked'
                    )
                    ORDER BY local_order
                    """
            )
            let allActive = rows.map { PendingChange(row: $0) }
            let activeByID = Dictionary(uniqueKeysWithValues: allActive.map { ($0.mutationID, $0) })

            for id in expectedMutationIDs {
                guard let entry = activeByID[id] else {
                    throw SynchroError.invalidResponse(message: "mutation \(id) is not a discardable blocked mutation")
                }
                guard eligibleStates.contains(entry.lifecycleState),
                      entry.sealedBatchID == nil,
                      rowIdentity(entry) != nil else {
                    throw SynchroError.invalidResponse(message: "mutation \(entry.mutationID) cannot be discarded in state \(entry.lifecycleState)")
                }
            }

            // Compute the single connected component starting from one verified eligible root.
            let seed = activeByID[expectedMutationIDs[0]]!
            var closure: [String: PendingChange] = [seed.mutationID: seed]
            var changed = true
            while changed {
                changed = false
                let groupIDs = Set(closure.values.compactMap(\.atomicGroupID))
                var minOrderByIdentity: [LogicalRowIdentity: Int64] = [:]
                for entry in closure.values {
                    guard let identity = rowIdentity(entry) else { continue }
                    if let existing = minOrderByIdentity[identity] {
                        if entry.localOrder < existing {
                            minOrderByIdentity[identity] = entry.localOrder
                        }
                    } else {
                        minOrderByIdentity[identity] = entry.localOrder
                    }
                }
                for candidate in allActive where closure[candidate.mutationID] == nil {
                    let dependsOnClosure = candidate.dependencyMutationID.map { closure[$0] != nil } ?? false
                    let ancestorOfClosure = closure.values.contains { $0.dependencyMutationID == candidate.mutationID }
                    let sameGroup = candidate.atomicGroupID.map { groupIDs.contains($0) } ?? false
                    let identity = rowIdentity(candidate)
                    let minOrder = identity.flatMap { minOrderByIdentity[$0] }
                    let blockedSameRow = minOrder != nil && eligibleStates.contains(candidate.lifecycleState)
                    let laterOnSameRow = minOrder.map { candidate.localOrder > $0 } ?? false
                    if dependsOnClosure || ancestorOfClosure || sameGroup || blockedSameRow || laterOnSameRow {
                        closure[candidate.mutationID] = candidate
                        changed = true
                    }
                }
            }

            for entry in closure.values {
                guard eligibleStates.contains(entry.lifecycleState),
                      entry.sealedBatchID == nil,
                      rowIdentity(entry) != nil else {
                    throw SynchroError.invalidResponse(message: "connected mutation \(entry.mutationID) cannot be discarded in state \(entry.lifecycleState)")
                }
            }
            guard Set(closure.keys) == expectedSet else {
                throw SynchroError.invalidResponse(message: "expectedMutationIDs does not match the complete connected blocked chain")
            }

            guard let encoded = try SynchroMeta.get(db, key: .localSchema) else {
                throw SynchroError.invalidResponse(message: "verified local schema metadata is missing")
            }
            let decodedTables: [LocalSchemaTable]
            do {
                decodedTables = try JSONDecoder().decode([LocalSchemaTable].self, from: Data(encoded.utf8))
            } catch {
                throw SynchroError.invalidResponse(message: "verified local schema metadata is invalid")
            }
            var storedTablesByID: [ByteExactStringKey: LocalSchemaTable] = [:]
            var installedPhysicalTables = Set<String>()
            for table in decodedTables {
                let key = ByteExactStringKey(table.tableID)
                guard storedTablesByID.updateValue(table, forKey: key) == nil else {
                    throw SynchroError.invalidResponse(message: "installed schema contains duplicate logical table ID \(table.tableID)")
                }
                guard installedPhysicalTables.insert(table.tableName.lowercased()).inserted else {
                    throw SynchroError.invalidResponse(message: "installed schema contains duplicate physical table name \(table.tableName)")
                }
            }

            struct AffectedRowInfo {
                let tableID: String
                let pkFieldID: String
                let pkLogicalType: String
                let recordID: String
                var legacyTableNames: [String]
                var maxOrder: Int64
            }
            var affectedRows: [LogicalRowIdentity: AffectedRowInfo] = [:]
            for entry in closure.values {
                guard let identity = rowIdentity(entry),
                      let tableID = entry.tableID,
                      let pkFieldID = entry.pkFieldID,
                      let pkLogicalType = entry.pkLogicalType else {
                    throw SynchroError.invalidResponse(message: "blocked mutation lacks protocol row identity")
                }
                if var existing = affectedRows[identity] {
                    if !existing.legacyTableNames.contains(where: { utf8BytesEqual($0, entry.tableName) }) {
                        existing.legacyTableNames.append(entry.tableName)
                    }
                    if entry.localOrder > existing.maxOrder {
                        existing.maxOrder = entry.localOrder
                    }
                    affectedRows[identity] = existing
                } else {
                    affectedRows[identity] = AffectedRowInfo(
                        tableID: tableID,
                        pkFieldID: pkFieldID,
                        pkLogicalType: pkLogicalType,
                        recordID: entry.recordID,
                        legacyTableNames: [entry.tableName],
                        maxOrder: entry.localOrder
                    )
                }
            }

            var resolvedTables: [LogicalRowIdentity: LocalSchemaTable?] = [:]
            for (identity, info) in affectedRows {
                let table = storedTablesByID[ByteExactStringKey(info.tableID)]
                if let table {
                    let pkColumns = table.columns.filter { utf8BytesEqual($0.fieldID, info.pkFieldID) }
                    guard utf8BytesEqual(table.primaryKeyFieldID, info.pkFieldID),
                          pkColumns.count == 1,
                          pkColumns[0].isPrimaryKey,
                          utf8BytesEqual(pkColumns[0].logicalType, info.pkLogicalType),
                          table.primaryKey.count == 1,
                          utf8BytesEqual(pkColumns[0].name, table.primaryKey[0]) else {
                        throw SynchroError.invalidResponse(message: "installed schema primary key does not match blocked mutation identity")
                    }
                }
                resolvedTables[identity] = table
            }

            let resolutionID = UUID().uuidString.lowercased()
            let now = SynchroDateCoding.now()

            for entry in closure.values {
                try db.execute(
                    sql: """
                        UPDATE _synchro_pending_changes
                        SET lifecycle_state = 'cancelled_before_send',
                            normalized_mutation_id = ?,
                            discarded_by_resolution_id = ?,
                            updated_at = ?
                        WHERE mutation_id = ?
                        """,
                    arguments: [resolutionID, resolutionID, now, entry.mutationID]
                )
            }

            func safeTableNamesFor(_ info: AffectedRowInfo, installedTable: LocalSchemaTable?) -> [String] {
                if let installedTable {
                    return [installedTable.tableName]
                }
                return info.legacyTableNames.filter { !installedPhysicalTables.contains($0.lowercased()) }
            }

            for (identity, info) in affectedRows {
                let installedTable = resolvedTables[identity] ?? nil
                for tableName in safeTableNamesFor(info, installedTable: installedTable) {
                    try db.execute(
                        sql: """
                            UPDATE _synchro_pending_changes
                            SET discarded_by_resolution_id = ?,
                                updated_at = ?
                            WHERE table_id = ?
                              AND table_name = ?
                              AND record_id = ?
                              AND local_order < ?
                              AND lifecycle_state IN ('rejected', 'exceeds_push_limit')
                              AND discarded_by_resolution_id IS NULL
                              AND NOT EXISTS (
                                  SELECT 1
                                  FROM _synchro_pending_changes AS child
                                  WHERE child.dependency_mutation_id = _synchro_pending_changes.mutation_id
                                    AND child.lifecycle_state IN (
                                        'unsealed', 'sealed', 'blocked_by_predecessor', 'exceeds_push_limit', 'legacy_blocked'
                                    )
                              )
                            """,
                        arguments: [resolutionID, now, info.tableID, tableName, info.recordID, info.maxOrder]
                    )
                }
            }
            for depID in Set(closure.values.compactMap(\.dependencyMutationID)) {
                try db.execute(
                    sql: """
                        UPDATE _synchro_pending_changes
                        SET discarded_by_resolution_id = ?,
                            updated_at = ?
                        WHERE mutation_id = ?
                          AND lifecycle_state IN ('rejected', 'exceeds_push_limit')
                          AND discarded_by_resolution_id IS NULL
                          AND NOT EXISTS (
                              SELECT 1
                              FROM _synchro_pending_changes AS child
                              WHERE child.dependency_mutation_id = _synchro_pending_changes.mutation_id
                                AND child.lifecycle_state IN (
                                    'unsealed', 'sealed', 'blocked_by_predecessor', 'exceeds_push_limit', 'legacy_blocked'
                                )
                          )
                        """,
                    arguments: [resolutionID, now, depID]
                )
                try db.execute(
                    sql: """
                        DELETE FROM _synchro_row_protection
                        WHERE mutation_id = ?
                          AND EXISTS (
                              SELECT 1 FROM _synchro_pending_changes
                              WHERE mutation_id = ? AND discarded_by_resolution_id IS NOT NULL
                          )
                        """,
                    arguments: [depID, depID]
                )
            }
            _ = try SynchroMeta.bumpIntegrityEpoch(db)

            func hasLaterAuthoritativeOutcome(_ info: AffectedRowInfo) throws -> Bool {
                try Row.fetchOne(
                    db,
                    sql: """
                        SELECT 1
                        FROM _synchro_pending_changes AS replacement
                        LEFT JOIN _synchro_rejected_mutations AS outcome ON outcome.mutation_id = replacement.mutation_id
                        WHERE replacement.table_id = ?
                          AND replacement.pk_field_id = ?
                          AND replacement.pk_logical_type = ?
                          AND replacement.record_id = ?
                          AND replacement.local_order > ?
                          AND (replacement.lifecycle_state = 'accepted'
                               OR (replacement.lifecycle_state = 'rejected' AND outcome.status = 'conflict'))
                        LIMIT 1
                        """,
                    arguments: [info.tableID, info.pkFieldID, info.pkLogicalType, info.recordID, info.maxOrder]
                ) != nil
            }

            var invalidatedScopes = Set<String>()
            for (identity, info) in affectedRows {
                if try hasLaterAuthoritativeOutcome(info) {
                    continue
                }
                let installedTable = resolvedTables[identity] ?? nil
                if let installedTable {
                    let physicalTable = installedTable.tableName
                    let scopes = try String.fetchAll(
                        db,
                        sql: "SELECT DISTINCT scope_id FROM _synchro_scope_rows WHERE table_name = ? AND record_id = ?",
                        arguments: [physicalTable, info.recordID]
                    )
                    invalidatedScopes.formUnion(scopes)
                    let pkCol = installedTable.primaryKey[0]
                    if try !PullProcessor.isProtectedApplicationRow(db: db, tableName: physicalTable, recordID: info.recordID) {
                        let quotedTable = SQLiteHelpers.quoteIdentifier(physicalTable)
                        let quotedPK = SQLiteHelpers.quoteIdentifier(pkCol)
                        try db.execute(
                            sql: "DELETE FROM \(quotedTable) WHERE \(quotedPK) = ?",
                            arguments: [info.recordID]
                        )
                        if try !SynchroMeta.hasScopeRows(db, tableName: physicalTable, recordID: info.recordID) {
                            try db.execute(
                                sql: "DELETE FROM _synchro_row_versions WHERE table_name = ? AND record_id = ?",
                                arguments: [physicalTable, info.recordID]
                            )
                        }
                    }
                } else {
                    for tableName in safeTableNamesFor(info, installedTable: nil) {
                        let scopes = try String.fetchAll(
                            db,
                            sql: "SELECT DISTINCT scope_id FROM _synchro_scope_rows WHERE table_name = ? AND record_id = ?",
                            arguments: [tableName, info.recordID]
                        )
                        invalidatedScopes.formUnion(scopes)
                        if try !PullProcessor.isProtectedApplicationRow(db: db, tableName: tableName, recordID: info.recordID),
                           try !SynchroMeta.hasScopeRows(db, tableName: tableName, recordID: info.recordID) {
                            try db.execute(
                                sql: "DELETE FROM _synchro_row_versions WHERE table_name = ? AND record_id = ?",
                                arguments: [tableName, info.recordID]
                            )
                        }
                    }
                }
            }

            for scopeID in invalidatedScopes {
                guard let existing = try SynchroMeta.getScope(db, scopeID: scopeID) else { continue }
                try SynchroMeta.deleteRebuildPageReceipts(db, scopeID: scopeID)
                try SynchroMeta.deleteRebuildAttempt(db, scopeID: scopeID)
                try SynchroMeta.clearRebuildingBackoffForScope(db, scopeID: scopeID)
                try SynchroMeta.upsertScope(
                    db,
                    scopeID: scopeID,
                    cursor: nil,
                    checksum: nil,
                    generation: existing.generation + 1,
                    localChecksum: ""
                )
            }
            try SynchroMeta.retirePullBackoffForInvalidatedScopes(db, scopeIDs: invalidatedScopes)
        }
    }

    // MARK: - Immutable capture normalization

    private func normalizeUnsealedChains(_ db: GRDB.Database) throws {
        try normalizeRuns(
            db,
            entries: loadUnsealedEntries(db).filter { $0.sealedBatchID == nil },
            anyPredecessor: false
        )

        // A delete has no resurrection operation. Keep the delete sendable and
        // block every later action using the typed logical row identity.
        let current = try loadUnsealedEntries(db)
        let currentGrouped = Dictionary(grouping: current, by: rowIdentity)
        for (identity, entriesForIdentity) in currentGrouped where identity != nil {
            let chain = entriesForIdentity.sorted { $0.localOrder < $1.localOrder }
            guard let deleteIndex = chain.firstIndex(where: { $0.operation == "delete" }),
                  deleteIndex < chain.count - 1 else { continue }
            for successor in chain[(deleteIndex + 1)...] where successor.lifecycleState == "unsealed" {
                try db.execute(
                    sql: "UPDATE _synchro_pending_changes SET lifecycle_state = 'blocked_by_predecessor', updated_at = ? WHERE mutation_id = ? AND lifecycle_state = 'unsealed'",
                    arguments: [SynchroDateCoding.now(), successor.mutationID]
                )
            }
        }
        try blockUnsentDependentsOfBlockedPredecessors(db)
        try blockUnsentGroupMembers(db)
    }

    /// Blocks each unsealed mutation whose predecessor is blocked, because that
    /// predecessor can never become accepted. Each pass reaches one more link of a chain.
    private func blockUnsentDependentsOfBlockedPredecessors(_ db: GRDB.Database) throws {
        repeat {
            try db.execute(
                sql: """
                    UPDATE _synchro_pending_changes
                    SET lifecycle_state = 'blocked_by_predecessor', updated_at = ?
                    WHERE lifecycle_state = 'unsealed'
                      AND dependency_mutation_id IN (
                          SELECT mutation_id FROM _synchro_pending_changes
                          WHERE lifecycle_state IN ('blocked_by_predecessor', 'legacy_blocked')
                      )
                    """,
                arguments: [SynchroDateCoding.now()]
            )
        } while db.changesCount > 0
    }

    /// Normalizes the runs of each same-row chain.
    ///
    /// A run is a maximal sequence of chain entries with an equal atomic group, and a
    /// NULL group equals a NULL group. Only the trailing run merges, because a merged
    /// entry gets the next local order. An earlier run that merged would follow a later
    /// group member that depends on it, and that group could never be sent. A
    /// cancellation creates no entry, so an insert and delete cancel in every run.
    ///
    /// A run normalizes only when its first entry depends on the entry before the run.
    /// `anyPredecessor` removes that condition for a new atomic group, because an
    /// unmerged group puts two mutations for one row in one atomic request.
    private func normalizeRuns(
        _ db: GRDB.Database,
        entries: [PendingChange],
        anyPredecessor: Bool
    ) throws {
        for (identity, rowEntries) in Dictionary(grouping: entries, by: rowIdentity) where identity != nil {
            let chain = rowEntries.sorted { $0.localOrder < $1.localOrder }
            var runStart = 0
            for index in chain.indices where index == chain.count - 1 || chain[index + 1].atomicGroupID != chain[index].atomicGroupID {
                let start = runStart
                runStart = index + 1
                let run = Array(chain[start...index])
                guard run.count > 1,
                      anyPredecessor || run[0].dependencyMutationID == (start > 0 ? chain[start - 1].mutationID : nil),
                      zip(run, run.dropFirst()).allSatisfy({ $1.dependencyMutationID == $0.mutationID }) else {
                    continue
                }

                // A normalized payload must never combine two schema bindings. Keep
                // the predecessor sendable and retain every successor dependency.
                let schemaRefs = Set(run.map { "\($0.authoredSchemaVersion ?? 0):\($0.authoredSchemaHash ?? "")" })
                if schemaRefs.count != 1 {
                    if let deleteIndex = run.firstIndex(where: { $0.operation == "delete" }), deleteIndex < run.count - 1 {
                        for successor in run[(deleteIndex + 1)...] {
                            try db.execute(
                                sql: "UPDATE _synchro_pending_changes SET lifecycle_state = 'blocked_by_predecessor', updated_at = ? WHERE mutation_id = ? AND lifecycle_state = 'unsealed'",
                                arguments: [SynchroDateCoding.now(), successor.mutationID]
                            )
                        }
                    }
                    continue
                }

                if index == chain.count - 1 {
                    try normalize(run, db: db)
                } else {
                    try cancelInsertThroughDelete(run, db: db)
                }
            }
        }
    }

    private func rowIdentity(_ entry: PendingChange) -> LogicalRowIdentity? {
        guard let tableID = entry.tableID,
              let pkFieldID = entry.pkFieldID,
              let pkLogicalType = entry.pkLogicalType else { return nil }
        return LogicalRowIdentity(
            tableID: tableID,
            pkFieldID: pkFieldID,
            pkLogicalType: pkLogicalType,
            recordID: entry.recordID
        )
    }

    /// Loads the unsealed entries in capture order. A group ID limits them to that atomic group.
    private func loadUnsealedEntries(_ db: GRDB.Database, atomicGroupID: String? = nil) throws -> [PendingChange] {
        let rows = try fetchInCaptureOrder(
            db,
            where: "candidate.lifecycle_state = 'unsealed' AND (? IS NULL OR candidate.atomic_group_id = ?)",
            arguments: [atomicGroupID, atomicGroupID]
        )
        return try rows.map { row in
            try PendingChange(row: row, fieldValuesByID: loadFieldValues(db, mutationID: row["mutation_id"]))
        }
    }

    /// Fetches the ledger entries that match `condition` in capture order.
    ///
    /// A normalized mutation takes the local order of its first transitive source.
    /// Thus normalization does not move a mutation after a later capture of another
    /// row. The stored local order of the normalized mutation does not change.
    private func fetchInCaptureOrder(
        _ db: GRDB.Database,
        where condition: String,
        arguments: StatementArguments,
        limit: Int = -1
    ) throws -> [Row] {
        try Row.fetchAll(
            db,
            sql: """
                WITH RECURSIVE lineage(candidate_id, local_order, mutation_id) AS (
                    SELECT candidate.mutation_id, candidate.local_order, candidate.mutation_id
                    FROM _synchro_pending_changes candidate
                    WHERE \(condition)
                    UNION ALL
                    SELECT lineage.candidate_id, source.local_order, source.mutation_id
                    FROM lineage
                    JOIN _synchro_pending_changes source ON source.normalized_mutation_id = lineage.mutation_id
                ),
                capture(candidate_id, capture_order) AS (
                    SELECT candidate_id, MIN(local_order) FROM lineage GROUP BY candidate_id
                )
                SELECT candidate.*
                FROM capture
                JOIN _synchro_pending_changes candidate ON candidate.mutation_id = capture.candidate_id
                ORDER BY capture.capture_order
                LIMIT ?
                """,
            arguments: arguments + [limit]
        )
    }

    private func normalize(_ chain: [PendingChange], db: GRDB.Database) throws {
        guard let first = chain.first, let last = chain.last else { return }
        if try cancelInsertThroughDelete(chain, db: db) {
            return
        }
        let deleteIndex = chain.firstIndex(where: { $0.operation == "delete" })
        if let deleteIndex, deleteIndex != chain.count - 1 {
            // The later blocker pass handles the suffix.  The delete itself must
            // retain its original base and identity.
            return
        }

        var finalValues: [String: StoredFieldValue] = [:]
        for entry in chain {
            for (fieldID, value) in entry.fieldValuesByID {
                finalValues[fieldID] = value
            }
        }
        let operation: String
        switch first.operation {
        case "insert": operation = "insert"
        case "update": operation = deleteIndex == nil ? "update" : "delete"
        default: return
        }
        let normalizedID = UUID().uuidString.lowercased()
        let now = SynchroDateCoding.now()
        try db.execute(
            sql: """
                    INSERT INTO _synchro_pending_changes
                    (mutation_id, capture_uuid, table_id, table_name, record_id, pk_field_id, pk_logical_type,
                     operation, authored_schema_version, authored_schema_hash, base_version, client_version,
                     lifecycle_state, source_kind, dependency_mutation_id, atomic_group_id, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'unsealed', 'normalized', ?, ?, ?, ?)
                """,
            arguments: [
                normalizedID, normalizedID, first.tableID, first.tableName, first.recordID,
                first.pkFieldID, first.pkLogicalType, operation, first.authoredSchemaVersion,
                first.authoredSchemaHash, operation == "insert" ? nil : first.baseUpdatedAt,
                last.clientUpdatedAt, first.dependencyMutationID, first.atomicGroupID, now, now,
            ]
        )
        for value in finalValues.values where operation != "delete" {
            try insertValue(db, mutationID: normalizedID, value: value)
        }
        for entry in chain {
            try markSource(db, entry: entry, state: "superseded_before_send", normalizedID: normalizedID)
        }
    }

    /// Cancels an insert through the first later delete, because the row never reaches the server.
    /// A delete has no resurrection, so each entry that depends on the delete becomes blocked.
    @discardableResult
    private func cancelInsertThroughDelete(_ chain: [PendingChange], db: GRDB.Database) throws -> Bool {
        guard chain.first?.operation == "insert",
              let deleteIndex = chain.firstIndex(where: { $0.operation == "delete" }) else { return false }
        let cancellationID = UUID().uuidString.lowercased()
        for entry in chain[...deleteIndex] {
            try markSource(db, entry: entry, state: "cancelled_before_send", normalizedID: cancellationID)
        }
        try db.execute(
            sql: "UPDATE _synchro_pending_changes SET lifecycle_state = 'blocked_by_predecessor', updated_at = ? WHERE dependency_mutation_id = ? AND lifecycle_state = 'unsealed'",
            arguments: [SynchroDateCoding.now(), chain[deleteIndex].mutationID]
        )
        return true
    }

    private func markSource(_ db: GRDB.Database, entry: PendingChange, state: String, normalizedID: String?) throws {
        try db.execute(
            sql: "UPDATE _synchro_pending_changes SET lifecycle_state = ?, normalized_mutation_id = ?, updated_at = ? WHERE mutation_id = ? AND lifecycle_state = 'unsealed'",
            arguments: [state, normalizedID, SynchroDateCoding.now(), entry.mutationID]
        )
    }

    private func insertValue(_ db: GRDB.Database, mutationID: String, value: StoredFieldValue) throws {
        try db.execute(
            sql: """
                INSERT INTO _synchro_mutation_values
                    (mutation_id, field_id, logical_type, value_kind, value_integer, value_real, value_text, value_blob)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
            arguments: [mutationID, value.fieldID, value.logicalType, value.kind, value.integerValue, value.realValue, value.textValue, value.blobValue]
        )
    }

    private func loadFieldValues(_ db: GRDB.Database, mutationID: String) throws -> [String: StoredFieldValue] {
        let rows = try Row.fetchAll(
            db,
            sql: "SELECT field_id, logical_type, value_kind, value_integer, value_real, value_text, value_blob FROM _synchro_mutation_values WHERE mutation_id = ? ORDER BY field_id",
            arguments: [mutationID]
        )
        return Dictionary(uniqueKeysWithValues: rows.map { row in
            let value = StoredFieldValue(
                fieldID: row["field_id"],
                logicalType: row["logical_type"],
                kind: row["value_kind"],
                integerValue: row["value_integer"],
                realValue: row["value_real"],
                textValue: row["value_text"],
                blobValue: row["value_blob"]
            )
            return (value.fieldID, value)
        })
    }

    private func localMutationStatus(for lifecycleState: String) -> LocalMutationStatus? {
        switch lifecycleState {
        case "unsealed": return .pending
        case "sealed": return .sealed
        case "rejected": return .serverRejected
        case "exceeds_push_limit": return .exceedsPushLimit
        case "superseded_before_send": return .supersededBeforeSend
        case "cancelled_before_send": return .cancelledBeforeSend
        case "legacy_blocked", "blocked_by_predecessor": return .blockedByPredecessor
        default: return nil
        }
    }

    private func inspectableOperation(for operation: String) -> Operation? {
        switch operation {
        case "insert": return .insert
        case "update": return .update
        case "delete": return .delete
        default: return nil
        }
    }

}
