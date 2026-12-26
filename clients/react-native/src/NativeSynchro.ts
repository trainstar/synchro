import type { CodegenTypes, TurboModule } from 'react-native';
import { TurboModuleRegistry } from 'react-native';

// Codegen does not support a discriminated union of object and primitive
// parameter types. UnsafeObject keeps the TurboModule boundary representable,
// while the public client validates the tagged values before crossing it.
type NativeSQLiteBindValue = string | number | boolean | null | CodegenTypes.UnsafeObject;
type NativeRow = CodegenTypes.UnsafeObject;
type NativeSQLStatement = {
  sql: string;
  params: ReadonlyArray<NativeSQLiteBindValue>;
};
type StatusEvent = {
  status: string;
  retryAt: string | null;
  operation: string | null;
  failure: CodegenTypes.UnsafeObject | null;
};
type ConflictEvent = {
  table: string;
  recordID: string;
  clientDataJson: string | null;
  serverDataJson: string | null;
};
type SyncEvent = {
  type: string;
  from: string | null;
  to: string | null;
  operation: string | null;
  attempt: number | null;
  retryAt: string | null;
  source: CodegenTypes.UnsafeObject | null;
  target: CodegenTypes.UnsafeObject | null;
  action: string | null;
  mutationID: string | null;
  tableID: string | null;
  mutationStatus: string | null;
  rejectionCode: string | null;
  scopeID: string | null;
  rebuildID: string | null;
  failure: CodegenTypes.UnsafeObject | null;
};
type AuthRequestEvent = { requestID: string };
type ChangeEvent = { observerID: string };
type QueryResultEvent = { observerID: string; rows: ReadonlyArray<NativeRow> };

export interface Spec extends TurboModule {
  // Lifecycle
  initialize(config: {
    dbPath: string;
    serverURL: string;
    clientID: string;
    platform: string;
    appVersion: string;
    syncInterval: number;
    pushDebounce: number;
    maxRetryAttempts: number;
    pullPageSize: number;
    pushBatchSize: number;
    seedDatabasePath?: string;
    transportObservationCapacity: number;
    requireNewDatabase: boolean;
  }): Promise<void>;
  close(): Promise<void>;
  getPath(): Promise<string>;

  // Core SQL
  query(
    sql: string,
    params: ReadonlyArray<NativeSQLiteBindValue>
  ): Promise<ReadonlyArray<NativeRow>>;
  queryOne(
    sql: string,
    params: ReadonlyArray<NativeSQLiteBindValue>
  ): Promise<NativeRow | null>;
  execute(
    sql: string,
    params: ReadonlyArray<NativeSQLiteBindValue>
  ): Promise<{ rowsAffected: number }>;
  executeAuthoredWrite(
    tableName: string,
    operation: string,
    columnNames: ReadonlyArray<string>,
    sql: string,
    values: ReadonlyArray<NativeSQLiteBindValue>
  ): Promise<{ rowsAffected: number }>;
  executeBatch(
    statements: ReadonlyArray<NativeSQLStatement>
  ): Promise<{ totalRowsAffected: number }>;

  // Transactions
  beginWriteTransaction(): Promise<string>;
  beginAtomicWriteTransaction(): Promise<string>;
  beginReadTransaction(): Promise<string>;
  txQuery(
    txID: string,
    sql: string,
    params: ReadonlyArray<NativeSQLiteBindValue>
  ): Promise<ReadonlyArray<NativeRow>>;
  txQueryOne(
    txID: string,
    sql: string,
    params: ReadonlyArray<NativeSQLiteBindValue>
  ): Promise<NativeRow | null>;
  txExecute(
    txID: string,
    sql: string,
    params: ReadonlyArray<NativeSQLiteBindValue>
  ): Promise<{ rowsAffected: number }>;
  commitTransaction(txID: string): Promise<void>;
  rollbackTransaction(txID: string): Promise<void>;

  // Schema
  createTable(
    name: string,
    columnsJson: string,
    optionsJson: string | null
  ): Promise<void>;
  alterTable(name: string, columnsJson: string): Promise<void>;
  createIndex(
    table: string,
    columns: ReadonlyArray<string>,
    unique: boolean
  ): Promise<void>;

  // Observation
  addChangeObserver(
    observerID: string,
    tables: ReadonlyArray<string>
  ): Promise<void>;
  addQueryObserver(
    observerID: string,
    sql: string,
    params: ReadonlyArray<NativeSQLiteBindValue>,
    tables: ReadonlyArray<string>
  ): Promise<void>;
  removeObserver(observerID: string): Promise<void>;

  // Sync
  start(): Promise<void>;
  stop(): Promise<void>;
  enterBackground(): Promise<void>;
  enterForeground(): Promise<void>;
  retryAfterError(): Promise<void>;
  resetSchemaAndStart(): Promise<void>;
  syncNow(): Promise<void>;
  pendingChangeCount(): Promise<number>;
  getSyncStatus(): Promise<string>;
  inspectPendingMutations(): Promise<string>;
  inspectRetainedMutations(): Promise<string>;
  inspectRetainedMutationRecords(): Promise<string>;
  inspectRejectedMutations(): Promise<string>;
  inspectRejectedMutationRecords(): Promise<string>;
  inspectClientStateSnapshot(
    rowStatements: ReadonlyArray<NativeSQLStatement>
  ): Promise<{ inspection: string; applicationRows: ReadonlyArray<NativeRow> }>;
  inspectDurableState(tableName: string, recordID: string): Promise<string>;
  inspectTransportObservations(): Promise<string>;
  armTransportPause(operationClass: string): Promise<void>;
  awaitTransportPause(operationClass: string, timeoutMs: number): Promise<void>;
  resumeTransportPause(): Promise<void>;
  getProcessIdentity(): Promise<string>;
  clearRejectedMutations(): Promise<void>;
  discardBlockedMutations(expectedMutationIDs: ReadonlyArray<string>): Promise<void>;

  // Bidirectional responses
  resolveAuthRequest(requestID: string, token: string): void;
  rejectAuthRequest(requestID: string, error: string): void;

  // Typed events
  readonly onStatusChange: CodegenTypes.EventEmitter<StatusEvent>;
  readonly onSyncEvent: CodegenTypes.EventEmitter<SyncEvent>;
  readonly onConflict: CodegenTypes.EventEmitter<ConflictEvent>;
  readonly onAuthRequest: CodegenTypes.EventEmitter<AuthRequestEvent>;
  readonly onChange: CodegenTypes.EventEmitter<ChangeEvent>;
  readonly onQueryResult: CodegenTypes.EventEmitter<QueryResultEvent>;

  // NativeEventEmitter compatibility
  addListener(eventName: string): void;
  removeListeners(count: number): void;
}

export default TurboModuleRegistry.getEnforcing<Spec>('SynchroModule');
