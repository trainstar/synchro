import Foundation
import SQLite3
@preconcurrency import GRDB

/// A transaction-scoped application database surface.
///
/// This type intentionally does not expose the writable SQLite connection.
public final class ApplicationTransaction {
    private let database: GRDB.Database
    private let writeExecutor: ((String, () throws -> ExecResult) throws -> ExecResult)?

    fileprivate init(
        database: GRDB.Database,
        writeExecutor: ((String, () throws -> ExecResult) throws -> ExecResult)? = nil
    ) {
        self.database = database
        self.writeExecutor = writeExecutor
    }

    /// A view for an inspection snapshot. The caller keeps the connection read-only.
    convenience init(readOnlyDatabase database: GRDB.Database) {
        self.init(database: database)
    }

    @discardableResult
    public func execute(
        _ sql: String,
        params: [(any DatabaseValueConvertible)?]? = nil
    ) throws -> ExecResult {
        let execute = {
            try self.database.execute(
                sql: sql,
                arguments: StatementArguments(params ?? [])
            )
            return ExecResult(rowsAffected: self.database.changesCount)
        }
        return try writeExecutor?(sql, execute) ?? execute()
    }

    public func query(
        _ sql: String,
        params: [(any DatabaseValueConvertible)?]? = nil
    ) throws -> [Row] {
        try Row.fetchAll(
            readOnlyStatement(sql),
            arguments: StatementArguments(params ?? [])
        )
    }

    public func queryOne(
        _ sql: String,
        params: [(any DatabaseValueConvertible)?]? = nil
    ) throws -> Row? {
        try Row.fetchOne(
            readOnlyStatement(sql),
            arguments: StatementArguments(params ?? [])
        )
    }

    /// The query methods use the writable transaction connection. A write with
    /// RETURNING must fail before it runs, because it bypasses `execute`.
    private func readOnlyStatement(_ sql: String) throws -> GRDB.Statement {
        let statement = try database.makeStatement(sql: sql)
        guard statement.isReadonly else {
            throw SynchroError.databaseError(underlying: ApplicationTransactionError.writableQuery)
        }
        return statement
    }
}

/// Local failures at the managed application write boundary.
enum ApplicationTransactionError: LocalizedError {
    case writableQuery
    case captureContextCleanupFailed(cleanup: any Error, write: (any Error)?)
    case captureContextRemains

    var errorDescription: String? {
        switch self {
        case .writableQuery:
            return "Application queries must be read-only"
        case .captureContextCleanupFailed(let cleanup, let write?):
            return "Capture context cleanup failed: \(cleanup.localizedDescription). "
                + "The write also failed: \(write.localizedDescription)"
        case .captureContextCleanupFailed(let cleanup, nil):
            return "Capture context cleanup failed: \(cleanup.localizedDescription)"
        case .captureContextRemains:
            return "Application write left capture context before commit"
        }
    }
}

private func applicationSQLiteAuthorizer(
    _ context: UnsafeMutableRawPointer?,
    _ actionCode: CInt,
    _ first: UnsafePointer<CChar>?,
    _ second: UnsafePointer<CChar>?,
    _ databaseName: UnsafePointer<CChar>?,
    _ source: UnsafePointer<CChar>?
) -> CInt {
    guard let context else { return SQLITE_DENY }
    return Unmanaged<ApplicationSQLPolicy>
        .fromOpaque(context)
        .takeUnretainedValue()
        .authorize(
            actionCode: actionCode,
            first: first.map(String.init(cString:)),
            second: second.map(String.init(cString:)),
            databaseName: databaseName.map(String.init(cString:)),
            source: source.map(String.init(cString:))
        )
}

private func applicationSQLiteUpdateHook(
    _ context: UnsafeMutableRawPointer?,
    _ operation: CInt,
    _ databaseName: UnsafePointer<CChar>?,
    _ tableName: UnsafePointer<CChar>?,
    _ rowID: sqlite3_int64
) {
    _ = operation
    _ = databaseName
    _ = rowID
    guard let context, let tableName else { return }
    Unmanaged<SQLiteUpdateHookTracker>
        .fromOpaque(context)
        .takeUnretainedValue()
        .record(tableName: String(cString: tableName))
}

private final class SQLiteUpdateHookTracker: @unchecked Sendable {
    private let lock = NSLock()
    private var tables: Set<String> = []
    private var eventCount: Int = 0

    func reset() {
        lock.lock()
        tables.removeAll(keepingCapacity: true)
        eventCount = 0
        lock.unlock()
    }

    func record(tableName: String) {
        lock.lock()
        tables.insert(tableName)
        eventCount += 1
        lock.unlock()
    }

    func snapshot() -> (tables: Set<String>, eventCount: Int) {
        lock.lock()
        let copy = (tables, eventCount)
        lock.unlock()
        return copy
    }
}

/// Enforces the application SQLite boundary at statement compilation time.
///
/// SQLite reports resolved target objects to the authorizer. Aliases, CTEs,
/// views, and trigger bodies cannot hide the object that an operation changes.
final class ApplicationSQLPolicy: @unchecked Sendable {
    private struct State {
        var syncedTables: Set<String> = []
        var captureTriggers: Set<String> = []
        var sdkWriteWindowDepth = 0
        var managedWriteDepth = 0
    }

    private let state = NSLock()
    private var protectedState = State()

    func updateSyncedTables(_ tables: [LocalSchemaTable]) {
        state.lock()
        protectedState.syncedTables = Set(tables.map { normalized($0.tableName) })
        protectedState.captureTriggers = Set(tables.flatMap { table in
            [
                "_synchro_cdc_insert_\(table.tableName)",
                "_synchro_cdc_update_\(table.tableName)",
                "_synchro_cdc_delete_\(table.tableName)",
            ].map(normalized)
        })
        state.unlock()
    }

    /// The SDK writes the capture context rows and the atomic group state
    /// itself, and the reserved-table rule would deny that. The window opens
    /// only around the SDK's own statements on the serial application queue.
    func openSDKWriteWindow() {
        state.lock()
        protectedState.sdkWriteWindowDepth += 1
        state.unlock()
    }

    func closeSDKWriteWindow() {
        state.lock()
        protectedState.sdkWriteWindowDepth -= 1
        state.unlock()
    }

    /// An application COMMIT or SAVEPOINT would end or split the managed
    /// transaction before its commit-time checks. The scope covers only the
    /// application callback. GRDB compiles its own BEGIN, COMMIT, and ROLLBACK
    /// outside the scope.
    func openManagedWriteScope() {
        state.lock()
        protectedState.managedWriteDepth += 1
        state.unlock()
    }

    func closeManagedWriteScope() {
        state.lock()
        protectedState.managedWriteDepth -= 1
        state.unlock()
    }

    func install(on database: GRDB.Database) throws {
        // The generated soft-delete trigger performs a nested update.
        try database.execute(sql: "PRAGMA recursive_triggers = ON")
        try database.execute(sql: "PRAGMA trusted_schema = OFF")
        guard sqlite3_set_authorizer(
            database.sqliteConnection,
            applicationSQLiteAuthorizer,
            Unmanaged.passUnretained(self).toOpaque()
        ) == SQLITE_OK else {
            throw SynchroError.databaseError(
                underlying: DatabaseError(message: "could not install the application SQL authorizer")
            )
        }
    }

    fileprivate func authorize(
        actionCode: CInt,
        first: String?,
        second: String?,
        databaseName: String?,
        source: String?
    ) -> CInt {
        _ = databaseName
        let snapshot = withState { $0 }

        switch actionCode {
        case SQLITE_INSERT, SQLITE_UPDATE, SQLITE_DELETE:
            guard let target = first else { return SQLITE_DENY }
            if isSQLiteCatalog(target) {
                // SQLite emits catalog writes for authorized DDL. Direct catalog
                // writes remain unavailable because writable_schema is denied.
                return SQLITE_OK
            }
            if isSDKWriteTable(target), snapshot.sdkWriteWindowDepth > 0 {
                return SQLITE_OK
            }
            guard isReserved(target) else { return SQLITE_OK }
            return isAuthorizedCaptureWrite(
                target: target,
                source: source,
                snapshot: snapshot
            ) ? SQLITE_OK : SQLITE_DENY

        case SQLITE_CREATE_TABLE, SQLITE_CREATE_TEMP_TABLE,
             SQLITE_DROP_TABLE, SQLITE_DROP_TEMP_TABLE,
             SQLITE_CREATE_VTABLE, SQLITE_DROP_VTABLE:
            return protects(first, snapshot: snapshot) ? SQLITE_DENY : SQLITE_OK

        case SQLITE_ALTER_TABLE:
            // SQLite reports the database name first and the table name second.
            return protects(second, snapshot: snapshot) ? SQLITE_DENY : SQLITE_OK

        case SQLITE_CREATE_INDEX, SQLITE_CREATE_TEMP_INDEX,
             SQLITE_DROP_INDEX, SQLITE_DROP_TEMP_INDEX:
            return protects(first, snapshot: snapshot)
                || protects(second, snapshot: snapshot)
                ? SQLITE_DENY : SQLITE_OK

        case SQLITE_CREATE_TRIGGER, SQLITE_CREATE_TEMP_TRIGGER,
             SQLITE_DROP_TRIGGER, SQLITE_DROP_TEMP_TRIGGER:
            return protects(first, snapshot: snapshot)
                || protects(second, snapshot: snapshot)
                ? SQLITE_DENY : SQLITE_OK

        case SQLITE_CREATE_VIEW, SQLITE_CREATE_TEMP_VIEW,
             SQLITE_DROP_VIEW, SQLITE_DROP_TEMP_VIEW:
            return protects(first, snapshot: snapshot) ? SQLITE_DENY : SQLITE_OK

        case SQLITE_ATTACH, SQLITE_DETACH:
            return SQLITE_DENY

        case SQLITE_TRANSACTION, SQLITE_SAVEPOINT:
            return snapshot.managedWriteDepth > 0 ? SQLITE_DENY : SQLITE_OK

        case SQLITE_PRAGMA:
            return authorizePragma(name: first, argument: second)

        default:
            return SQLITE_OK
        }
    }

    private func isAuthorizedCaptureWrite(
        target: String,
        source: String?,
        snapshot: State
    ) -> Bool {
        guard let source,
              snapshot.captureTriggers.contains(normalized(source)) else {
            return false
        }
        switch normalized(target) {
        case "_synchro_pending_changes", "_synchro_mutation_values":
            return true
        default:
            return false
        }
    }

    private func protects(_ name: String?, snapshot: State) -> Bool {
        guard let name else { return false }
        let normalizedName = normalized(name)
        return isReserved(normalizedName)
            || snapshot.syncedTables.contains(normalizedName)
            || snapshot.captureTriggers.contains(normalizedName)
            || isSQLiteCatalog(normalizedName)
    }

    private func isReserved(_ name: String) -> Bool {
        let name = normalized(name)
        return name.hasPrefix("_synchro_")
            || name == "grdb_migrations"
            || name == "_grdb_migrations"
    }

    private func isSDKWriteTable(_ name: String) -> Bool {
        switch normalized(name) {
        case "_synchro_capture_context", "_synchro_capture_fields",
             "_synchro_meta", "_synchro_pending_changes", "_synchro_mutation_values",
             "_synchro_integrity_state":
            return true
        default:
            return false
        }
    }

    private func isSQLiteCatalog(_ name: String) -> Bool {
        switch normalized(name) {
        case "sqlite_master", "sqlite_schema", "sqlite_temp_master", "sqlite_temp_schema":
            return true
        default:
            return false
        }
    }

    private func authorizePragma(name: String?, argument: String?) -> CInt {
        guard let name else { return SQLITE_DENY }
        if argument == nil {
            return SQLITE_OK
        }

        // These argument-taking pragmas only inspect schema or integrity.
        switch normalized(name) {
        case "table_info", "table_xinfo", "index_info", "index_xinfo",
             "index_list", "foreign_key_list", "integrity_check", "quick_check":
            return SQLITE_OK
        default:
            return SQLITE_DENY
        }
    }

    private func withState<T>(_ body: (State) -> T) -> T {
        state.lock()
        defer { state.unlock() }
        return body(protectedState)
    }

    private func normalized(_ value: String) -> String {
        value.lowercased(with: Locale(identifier: "en_US_POSIX"))
    }
}

/// The authored capture context for one application write transaction.
enum ApplicationCaptureContext {
    /// The application names the table and the columns it authored, and the
    /// capture triggers retain exactly those columns.
    case authored(tableName: String, operation: String, columnNames: [String])
}

enum CommittedTableChanges: Sendable {
    case none
    case tables(Set<String>)
    case fullDatabase
}

final class CommittedTableChangeObserver: TransactionObserver, @unchecked Sendable {
    private let lock = NSLock()
    private var pendingTables: Set<String> = []
    private var pendingUnspecified = false
    private var committedTables: Set<String> = []
    private var committedUnspecified = false

    func observes(eventsOfKind eventKind: DatabaseEventKind) -> Bool {
        true
    }

    func databaseDidChange() {
        // SQLite update hooks do not report WITHOUT ROWID row changes; fall back
        // to full-database notification when unspecified changes occur.
        lock.lock()
        pendingUnspecified = true
        lock.unlock()
    }

    func databaseDidChange(with event: DatabaseEvent) {
        lock.lock()
        pendingTables.insert(event.tableName)
        lock.unlock()
    }

    func databaseDidCommit(_ db: GRDB.Database) {
        _ = db
        lock.lock()
        committedTables.formUnion(pendingTables)
        if pendingUnspecified {
            committedUnspecified = true
        }
        pendingTables.removeAll(keepingCapacity: true)
        pendingUnspecified = false
        lock.unlock()
    }

    func databaseDidRollback(_ db: GRDB.Database) {
        _ = db
        lock.lock()
        pendingTables.removeAll(keepingCapacity: true)
        pendingUnspecified = false
        lock.unlock()
    }

    func resetPendingAndCommitted() {
        lock.lock()
        pendingTables.removeAll(keepingCapacity: true)
        pendingUnspecified = false
        committedTables.removeAll(keepingCapacity: true)
        committedUnspecified = false
        lock.unlock()
    }

    func takeCommittedChanges() -> CommittedTableChanges {
        lock.lock()
        let unspecified = committedUnspecified
        let tables = committedTables
        committedUnspecified = false
        committedTables.removeAll(keepingCapacity: true)
        lock.unlock()
        if unspecified {
            return .fullDatabase
        }
        if tables.isEmpty {
            return .none
        }
        return .tables(tables)
    }
}

final class ApplicationDatabase: @unchecked Sendable {
    private struct VerifiedTriggerCacheKey: Equatable {
        let schemaCookie: Int64
        let schemaHash: String
    }

    private let queue: DatabaseQueue
    private let policy: ApplicationSQLPolicy
    private let updateHookTracker = SQLiteUpdateHookTracker()
    private let writeDrainLock = NSLock()
    private let writableColumnsLock = NSLock()
    private var syncedTablesByName: [String: LocalSchemaTable] = [:]
    private var verifiedTriggerCache: VerifiedTriggerCacheKey?

    init(path: String, policy: ApplicationSQLPolicy) throws {
        self.policy = policy
        let updateHookTracker = self.updateHookTracker
        var configuration = Configuration()
        configuration.busyMode = .timeout(5)
        configuration.prepareDatabase { database in
            try policy.install(on: database)
            // ApplicationSQLPolicy installs sqlite3_set_authorizer, which replaces
            // GRDB's statement authorizer. Track rowid mutations directly through
            // sqlite3_update_hook so committed table-scoped notifications remain exact.
            sqlite3_update_hook(
                database.sqliteConnection,
                applicationSQLiteUpdateHook,
                Unmanaged.passUnretained(updateHookTracker).toOpaque()
            )
        }
        queue = try DatabaseQueue(path: path, configuration: configuration)
    }

    func updateSyncedWritableColumns(_ tables: [LocalSchemaTable]) {
        writableColumnsLock.lock()
        syncedTablesByName = Dictionary(uniqueKeysWithValues: tables.map { table in
            (normalized(table.tableName), table)
        })
        verifiedTriggerCache = nil
        writableColumnsLock.unlock()
    }

    func write<T>(_ body: (ApplicationTransaction) throws -> T) throws -> (result: T, changes: CommittedTableChanges) {
        try managedWrite { database in
            try body(capturingTransaction(database))
        }
    }

    /// Runs one write transaction whose captured mutations form one atomic group.
    ///
    /// `validate` receives the group ID after the body and before commit. An
    /// error from the body or from `validate` rolls back the transaction.
    func atomicWrite<T>(
        validate: (GRDB.Database, String) throws -> Void,
        _ body: (ApplicationTransaction) throws -> T
    ) throws -> (result: T, changes: CommittedTableChanges) {
        try managedWrite { database in
            let groupID = UUID().uuidString.lowercased()
            try sdkWrite {
                try database.execute(
                    sql: "INSERT INTO _synchro_meta (key, value) VALUES ('atomic_group_id', ?)",
                    arguments: [groupID]
                )
            }
            let result = try body(capturingTransaction(database))
            try sdkWrite {
                try validate(database, groupID)
                try database.execute(sql: "DELETE FROM _synchro_meta WHERE key = 'atomic_group_id'")
            }
            return result
        }
    }

    private func capturingTransaction(_ database: GRDB.Database) -> ApplicationTransaction {
        ApplicationTransaction(database: database) { sql, execute in
            guard let context = try self.captureContext(for: sql) else {
                return try execute()
            }
            return try self.withCaptureContext(context, database: database, execute)
        }
    }

    private func sdkWrite<T>(_ body: () throws -> T) throws -> T {
        policy.openSDKWriteWindow()
        defer { policy.closeSDKWriteWindow() }
        return try body()
    }

    func write<T>(
        context: ApplicationCaptureContext,
        _ body: (ApplicationTransaction) throws -> T
    ) throws -> (result: T, changes: CommittedTableChanges) {
        try managedWrite { database in
            try withCaptureContext(context, database: database) {
                try body(ApplicationTransaction(database: database))
            }
        }
    }

    /// GRDB begins the transaction before this closure and commits or rolls
    /// back after it, so the transaction-control scope ends before either.
    private func managedWrite<T>(_ body: (GRDB.Database) throws -> T) throws -> (result: T, changes: CommittedTableChanges) {
        writeDrainLock.lock()
        defer { writeDrainLock.unlock() }
        updateHookTracker.reset()
        let (result, changeDelta, schemaChanged, hookSnapshot): (T, Int, Bool, (tables: Set<String>, eventCount: Int)) = try queue.write { database in
            policy.openManagedWriteScope()
            defer { policy.closeManagedWriteScope() }
            try verifyInstalledCaptureTriggersIfNeeded(database)
            let schemaBefore = try Int64.fetchOne(database, sql: "PRAGMA schema_version") ?? -1
            let changesBefore = database.totalChangesCount
            updateHookTracker.reset()
            let result = try body(database)
            try requireNoCaptureContext(database)
            let delta = database.totalChangesCount - changesBefore
            let schemaAfter = try Int64.fetchOne(database, sql: "PRAGMA schema_version") ?? -1
            let snapshot = updateHookTracker.snapshot()
            if delta > 0 {
                try sdkWrite {
                    _ = try SynchroMeta.bumpIntegrityEpoch(database)
                }
            }
            return (result, delta, schemaAfter != schemaBefore, snapshot)
        }
        let changes: CommittedTableChanges
        if schemaChanged || changeDelta > hookSnapshot.eventCount {
            // DDL or WITHOUT ROWID row writes do not fire sqlite3_update_hook for every change.
            changes = .fullDatabase
        } else if !hookSnapshot.tables.isEmpty {
            changes = .tables(hookSnapshot.tables)
        } else if changeDelta > 0 {
            changes = .fullDatabase
        } else {
            changes = .none
        }
        return (result, changes)
    }

    /// Verifies that every expected CDC trigger definition matches canonical generated DDL
    /// whenever SQLite's schema cookie or Synchro's schema hash changes (M08).
    private func verifyInstalledCaptureTriggersIfNeeded(_ database: GRDB.Database) throws {
        writableColumnsLock.lock()
        let syncedTables = Array(syncedTablesByName.values)
        let cached = verifiedTriggerCache
        writableColumnsLock.unlock()
        guard !syncedTables.isEmpty else { return }

        let schemaCookie = try Int64.fetchOne(database, sql: "PRAGMA schema_version") ?? -1
        let schemaHash = try sdkWrite {
            try SynchroMeta.get(database, key: .schemaHash) ?? ""
        }
        let key = VerifiedTriggerCacheKey(schemaCookie: schemaCookie, schemaHash: schemaHash)
        if schemaCookie >= 0, cached == key {
            return
        }

        var expectedByName: [String: String] = [:]
        for table in syncedTables {
            let names = [
                "_synchro_cdc_insert_\(table.tableName)",
                "_synchro_cdc_update_\(table.tableName)",
                "_synchro_cdc_delete_\(table.tableName)",
            ]
            let generatedCreates = SQLiteSchema.generateCDCTriggers(table: table).filter {
                $0.trimmingCharacters(in: .whitespacesAndNewlines).uppercased().hasPrefix("CREATE TRIGGER")
            }
            guard generatedCreates.count == names.count else {
                throw SynchroError.invalidResponse(message: "generated capture trigger set is invalid")
            }
            for (name, createSQL) in zip(names, generatedCreates) {
                expectedByName[name] = Self.canonicalDDL(createSQL)
            }
        }

        let installedRows = try Row.fetchAll(
            database,
            sql: #"SELECT name, sql FROM sqlite_master WHERE type = 'trigger' AND name LIKE '\_synchro\_cdc\_%' ESCAPE '\'"#
        )
        var installedByName: [String: String] = [:]
        for row in installedRows {
            if let name: String = row["name"], let sql: String = row["sql"], !sql.isEmpty {
                installedByName[name] = Self.canonicalDDL(sql)
            }
        }
        for (name, expectedSQL) in expectedByName {
            guard let installedSQL = installedByName[name], installedSQL == expectedSQL else {
                writableColumnsLock.lock()
                verifiedTriggerCache = nil
                writableColumnsLock.unlock()
                throw SynchroError.invalidResponse(message: "required Synchro capture trigger \(name) is missing or modified")
            }
        }

        if schemaCookie >= 0 {
            writableColumnsLock.lock()
            verifiedTriggerCache = key
            writableColumnsLock.unlock()
        }
    }

    private static func canonicalDDL(_ source: String) -> String {
        var output = String()
        output.reserveCapacity(source.count)
        var pendingSpace = false
        var quote: Character? = nil
        let chars = Array(source)
        var i = 0
        while i < chars.count {
            let ch = chars[i]
            i += 1
            if let q = quote {
                output.append(ch)
                if ch == q {
                    if q != "]", i < chars.count, chars[i] == q {
                        output.append(chars[i])
                        i += 1
                    } else {
                        quote = nil
                    }
                }
            } else if ch.isWhitespace {
                pendingSpace = !output.isEmpty
            } else {
                if pendingSpace { output.append(" ") }
                output.append(ch)
                pendingSpace = false
                if ch == "'" || ch == "\"" || ch == "`" {
                    quote = ch
                } else if ch == "[" {
                    quote = "]"
                }
            }
        }
        var end = output.endIndex
        while end > output.startIndex {
            let prev = output.index(before: end)
            if output[prev] == ";" || output[prev].isWhitespace {
                end = prev
            } else {
                break
            }
        }
        return String(output[..<end])
    }

    /// A callback can catch a statement error and continue. Residual context
    /// changes later capture, so the managed write must not commit it.
    private func requireNoCaptureContext(_ database: GRDB.Database) throws {
        let residual = try Bool.fetchOne(
            database,
            sql: """
                SELECT EXISTS (SELECT 1 FROM _synchro_capture_context)
                    OR EXISTS (SELECT 1 FROM _synchro_capture_fields)
                """
        )
        guard residual == false else {
            throw SynchroError.databaseError(underlying: ApplicationTransactionError.captureContextRemains)
        }
    }

    /// Only INSERT needs an inferred context: it names the authored columns.
    /// UPDATE and DELETE statements are still validated here, but the update
    /// trigger captures changed writable fields when no context exists.
    private func captureContext(for sql: String) throws -> ApplicationCaptureContext? {
        guard let statement = try ApplicationWriteStatement.parse(sql),
              statement.operation == "insert" else { return nil }
        writableColumnsLock.lock()
        let table = syncedTablesByName[normalized(statement.tableName)]
        writableColumnsLock.unlock()
        guard let table else { return nil }

        let requested = statement.columnNames.map { names in
            Set(names.map(normalized))
        }
        let columns = table.columns.compactMap { column -> String? in
            guard column.writable else { return nil }
            guard requested?.contains(normalized(column.name)) ?? true else { return nil }
            return column.name
        }
        return .authored(
            tableName: table.tableName,
            operation: statement.operation,
            columnNames: columns
        )
    }

    private func withCaptureContext<T>(
        _ context: ApplicationCaptureContext,
        database: GRDB.Database,
        _ body: () throws -> T
    ) throws -> T {
        let token = UUID().uuidString
        let outcome = Result<T, any Error> {
            try sdkWrite {
                try installCaptureContext(context, token: token, database: database)
            }
            return try body()
        }
        do {
            try sdkWrite {
                try clearCaptureContext(token: token, database: database)
            }
        } catch {
            let writeError: (any Error)?
            switch outcome {
            case .success:
                writeError = nil
            case let .failure(failure):
                writeError = failure
            }
            throw SynchroError.databaseError(
                underlying: ApplicationTransactionError.captureContextCleanupFailed(
                    cleanup: error,
                    write: writeError
                )
            )
        }
        return try outcome.get()
    }

    private func installCaptureContext(
        _ context: ApplicationCaptureContext,
        token: String,
        database: GRDB.Database
    ) throws {
        var rows: [(table: String, operation: String, columns: [String])]
        switch context {
        case let .authored(tableName, operation, columnNames):
            rows = [(tableName, operation, columnNames)]
        }
        for row in rows {
            try database.execute(
                sql: """
                    INSERT INTO _synchro_capture_context (statement_token, table_name, operation)
                    VALUES (?, ?, ?)
                    """,
                arguments: [token, row.table, row.operation]
            )
            for column in row.columns {
                try database.execute(
                    sql: """
                        INSERT INTO _synchro_capture_fields (statement_token, table_name, column_name)
                        VALUES (?, ?, ?)
                        """,
                    arguments: [token, row.table, column]
                )
            }
        }
    }

    private func clearCaptureContext(token: String, database: GRDB.Database) throws {
        try database.execute(
            sql: "DELETE FROM _synchro_capture_fields WHERE statement_token = ?",
            arguments: [token]
        )
        try database.execute(
            sql: "DELETE FROM _synchro_capture_context WHERE statement_token = ?",
            arguments: [token]
        )
    }

    func close() throws {
        try queue.close()
    }

    private func normalized(_ value: String) -> String {
        value.lowercased(with: Locale(identifier: "en_US_POSIX"))
    }
}

private struct ApplicationWriteStatement {
    let tableName: String
    let operation: String
    let columnNames: [String]?

    static func parse(_ sql: String) throws -> ApplicationWriteStatement? {
        var lexer = Lexer(source: sql)
        var parser = Parser(tokens: try lexer.tokens())
        try parser.skipWithClause()
        switch parser.keyword() {
        case "INSERT":
            return try parser.parseInsert()
        case "UPDATE":
            return try parser.parseUpdate()
        case "DELETE":
            return try parser.parseDelete()
        default:
            return nil
        }
    }

    private enum Token: Equatable {
        case word(String)
        case identifier(String)
        case symbol(Character)
        case other
    }

    private struct Lexer {
        let source: [UnicodeScalar]
        var index = 0

        init(source: String) {
            self.source = Array(source.unicodeScalars)
        }

        mutating func tokens() throws -> [Token] {
            var result: [Token] = []
            while index < source.count {
                if CharacterSet.whitespacesAndNewlines.contains(source[index]) {
                    index += 1
                } else if starts(with: "--") {
                    index += 2
                    while index < source.count, source[index] != "\n", source[index] != "\r" { index += 1 }
                } else if starts(with: "/*") {
                    index += 2
                    while index + 1 < source.count, !starts(with: "*/") { index += 1 }
                    guard index + 1 < source.count else { throw invalidSQL() }
                    index += 2
                } else if source[index] == "'" {
                    try skipQuoted(opening: "'", closing: "'", doubledEscape: true)
                    result.append(.other)
                } else if source[index] == "\"" || source[index] == "`" || source[index] == "[" {
                    let opening = source[index]
                    let closing: UnicodeScalar = opening == "[" ? "]" : opening
                    result.append(.identifier(try quotedIdentifier(
                        opening: opening,
                        closing: closing,
                        doubledEscape: opening != "["
                    )))
                } else if isIdentifierStart(source[index]) {
                    let start = index
                    index += 1
                    while index < source.count, isIdentifierPart(source[index]) { index += 1 }
                    result.append(.word(String(String.UnicodeScalarView(source[start..<index]))))
                } else if source[index] == "?" || source[index] == ":" || source[index] == "@" || source[index] == "$" {
                    index += 1
                    while index < source.count, isIdentifierPart(source[index]) { index += 1 }
                    result.append(.other)
                } else if CharacterSet.decimalDigits.contains(source[index]) {
                    index += 1
                    while index < source.count,
                          CharacterSet.alphanumerics.contains(source[index]) || ".+-".unicodeScalars.contains(source[index]) {
                        index += 1
                    }
                    result.append(.other)
                } else {
                    result.append(.symbol(Character(source[index])))
                    index += 1
                }
            }
            return result
        }

        private mutating func skipQuoted(
            opening: UnicodeScalar,
            closing: UnicodeScalar,
            doubledEscape: Bool
        ) throws {
            _ = try quotedIdentifier(opening: opening, closing: closing, doubledEscape: doubledEscape)
        }

        private mutating func quotedIdentifier(
            opening: UnicodeScalar,
            closing: UnicodeScalar,
            doubledEscape: Bool
        ) throws -> String {
            guard source[index] == opening else { throw invalidSQL() }
            index += 1
            var value: [UnicodeScalar] = []
            while index < source.count {
                let scalar = source[index]
                index += 1
                if scalar == closing {
                    if doubledEscape, index < source.count, source[index] == closing {
                        value.append(closing)
                        index += 1
                    } else {
                        return String(String.UnicodeScalarView(value))
                    }
                } else {
                    value.append(scalar)
                }
            }
            throw invalidSQL()
        }

        private func starts(with value: String) -> Bool {
            let scalars = Array(value.unicodeScalars)
            guard index + scalars.count <= source.count else { return false }
            return Array(source[index..<(index + scalars.count)]) == scalars
        }

        private func isIdentifierStart(_ scalar: UnicodeScalar) -> Bool {
            scalar == "_" || CharacterSet.letters.contains(scalar) || scalar.value >= 128
        }

        private func isIdentifierPart(_ scalar: UnicodeScalar) -> Bool {
            isIdentifierStart(scalar) || CharacterSet.decimalDigits.contains(scalar) || scalar == "$"
        }
    }

    private struct Parser {
        let tokens: [Token]
        var index = 0

        mutating func skipWithClause() throws {
            guard consumeKeyword("WITH") else { return }
            _ = consumeKeyword("RECURSIVE")
            repeat {
                _ = try consumeIdentifier()
                if symbol() == "(" { try skipBalancedParentheses() }
                try requireKeyword("AS")
                if consumeKeyword("NOT") { try requireKeyword("MATERIALIZED") } else { _ = consumeKeyword("MATERIALIZED") }
                try skipBalancedParentheses()
            } while consumeSymbol(",")
        }

        mutating func parseInsert() throws -> ApplicationWriteStatement {
            try requireKeyword("INSERT")
            if consumeKeyword("OR") { index += 1 }
            try requireKeyword("INTO")
            let tableName = try consumeObjectName()
            if consumeKeyword("AS") { _ = try consumeIdentifier() }
            let columns: [String]?
            if symbol() == "(" {
                columns = try consumeIdentifierList()
            } else if keyword() == "DEFAULT" {
                columns = []
            } else {
                columns = nil
            }
            return ApplicationWriteStatement(tableName: tableName, operation: "insert", columnNames: columns)
        }

        mutating func parseUpdate() throws -> ApplicationWriteStatement {
            try requireKeyword("UPDATE")
            if consumeKeyword("OR") { index += 1 }
            let tableName = try consumeObjectName()
            if consumeKeyword("AS") { _ = try consumeIdentifier() }
            try requireKeyword("SET")
            let columns = try consumeUpdateTargets()
            return ApplicationWriteStatement(tableName: tableName, operation: "update", columnNames: columns)
        }

        mutating func parseDelete() throws -> ApplicationWriteStatement {
            try requireKeyword("DELETE")
            try requireKeyword("FROM")
            return ApplicationWriteStatement(
                tableName: try consumeObjectName(),
                operation: "delete",
                columnNames: []
            )
        }

        private mutating func consumeUpdateTargets() throws -> [String] {
            var result: [String] = []
            while true {
                if symbol() == "(" {
                    result.append(contentsOf: try consumeIdentifierList())
                } else {
                    result.append(try consumeIdentifier())
                }
                guard consumeSymbol("=") else { throw invalidSQL() }
                var depth = 0
                var consumedValue = false
                while index < tokens.count {
                    if symbol() == "(" {
                        depth += 1
                    } else if symbol() == ")", depth > 0 {
                        depth -= 1
                    } else if depth == 0, symbol() == "," {
                        index += 1
                        break
                    } else if depth == 0, let keyword = keyword(),
                              ["FROM", "WHERE", "RETURNING", "ORDER", "LIMIT"].contains(keyword) {
                        guard consumedValue else { throw invalidSQL() }
                        return result
                    }
                    consumedValue = true
                    index += 1
                }
                guard consumedValue else { throw invalidSQL() }
                if index >= tokens.count || symbol(at: index - 1) != "," { return result }
            }
        }

        private mutating func consumeIdentifierList() throws -> [String] {
            guard consumeSymbol("(") else { throw invalidSQL() }
            var result: [String] = []
            repeat { result.append(try consumeIdentifier()) } while consumeSymbol(",")
            guard consumeSymbol(")") else { throw invalidSQL() }
            return result
        }

        private mutating func consumeObjectName() throws -> String {
            var result = try consumeIdentifier()
            while consumeSymbol(".") { result = try consumeIdentifier() }
            return result
        }

        private mutating func skipBalancedParentheses() throws {
            guard consumeSymbol("(") else { throw invalidSQL() }
            var depth = 1
            while index < tokens.count {
                if consumeSymbol("(") {
                    depth += 1
                } else if consumeSymbol(")") {
                    depth -= 1
                    if depth == 0 { return }
                } else {
                    index += 1
                }
            }
            throw invalidSQL()
        }

        private mutating func consumeIdentifier() throws -> String {
            defer { index += 1 }
            switch tokens.indices.contains(index) ? tokens[index] : nil {
            case let .word(value), let .identifier(value):
                return value
            default:
                throw invalidSQL()
            }
        }

        private mutating func requireKeyword(_ value: String) throws {
            guard consumeKeyword(value) else { throw invalidSQL() }
        }

        private mutating func consumeKeyword(_ value: String) -> Bool {
            guard keyword() == value else { return false }
            index += 1
            return true
        }

        private mutating func consumeSymbol(_ value: Character) -> Bool {
            guard symbol() == value else { return false }
            index += 1
            return true
        }

        func keyword() -> String? {
            guard case let .word(value)? = tokens.indices.contains(index) ? tokens[index] : nil else { return nil }
            return value.uppercased(with: Locale(identifier: "en_US_POSIX"))
        }

        private func symbol() -> Character? { symbol(at: index) }

        private func symbol(at position: Int) -> Character? {
            guard case let .symbol(value)? = tokens.indices.contains(position) ? tokens[position] : nil else { return nil }
            return value
        }
    }

}

private func invalidSQL() -> SynchroError {
    .invalidResponse(message: "application write SQL is invalid")
}
