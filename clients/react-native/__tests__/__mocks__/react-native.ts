// Mock for react-native TurboModule + Codegen EventEmitter

export type EventSubscription = { remove: () => void };

const listeners: Record<string, Array<(...args: unknown[]) => void>> = {};

// Helper to create a mock EventEmitter function (Codegen pattern)
function createEventEmitter(eventName: string) {
  return jest.fn((callback: (...args: unknown[]) => void) => {
    if (!listeners[eventName]) listeners[eventName] = [];
    listeners[eventName].push(callback);
    return {
      remove: jest.fn(() => {
        const idx = listeners[eventName]?.indexOf(callback);
        if (idx !== undefined && idx >= 0) listeners[eventName].splice(idx, 1);
      }),
    };
  });
}

// The mock native module — tests can override individual methods
export const mockNativeModule: Record<string, jest.Mock> = {
  initialize: jest.fn().mockResolvedValue(undefined),
  close: jest.fn().mockResolvedValue(undefined),
  getPath: jest.fn().mockResolvedValue('/mock/path'),
  query: jest.fn().mockResolvedValue([]),
  queryOne: jest.fn().mockResolvedValue(null),
  execute: jest.fn().mockResolvedValue({ rowsAffected: 0 }),
  executeAuthoredWrite: jest.fn().mockResolvedValue({ rowsAffected: 0 }),
  executeBatch: jest.fn().mockResolvedValue({ totalRowsAffected: 0 }),
  beginWriteTransaction: jest.fn().mockResolvedValue('tx-1'),
  beginAtomicWriteTransaction: jest.fn().mockResolvedValue('tx-atomic-1'),
  beginReadTransaction: jest.fn().mockResolvedValue('tx-1'),
  txQuery: jest.fn().mockResolvedValue([]),
  txQueryOne: jest.fn().mockResolvedValue(null),
  txExecute: jest.fn().mockResolvedValue({ rowsAffected: 0 }),
  commitTransaction: jest.fn().mockResolvedValue(undefined),
  rollbackTransaction: jest.fn().mockResolvedValue(undefined),
  createTable: jest.fn().mockResolvedValue(undefined),
  alterTable: jest.fn().mockResolvedValue(undefined),
  createIndex: jest.fn().mockResolvedValue(undefined),
  addChangeObserver: jest.fn().mockResolvedValue(undefined),
  addQueryObserver: jest.fn().mockResolvedValue(undefined),
  removeObserver: jest.fn().mockResolvedValue(undefined),
  start: jest.fn().mockResolvedValue(undefined),
  stop: jest.fn().mockResolvedValue(undefined),
  enterBackground: jest.fn().mockResolvedValue(undefined),
  enterForeground: jest.fn().mockResolvedValue(undefined),
  retryAfterError: jest.fn().mockResolvedValue(undefined),
  resetSchemaAndStart: jest.fn().mockResolvedValue(undefined),
  syncNow: jest.fn().mockResolvedValue(undefined),
  pendingChangeCount: jest.fn().mockResolvedValue(0),
  getSyncStatus: jest.fn().mockResolvedValue(
    '{"status":"stopped","retryAt":null,"operation":null,"failure":null}'
  ),
  inspectPendingMutations: jest.fn().mockResolvedValue('[]'),
  inspectRetainedMutations: jest.fn().mockResolvedValue('[]'),
  inspectRetainedMutationRecords: jest.fn().mockResolvedValue('[]'),
  inspectRejectedMutations: jest.fn().mockResolvedValue('[]'),
  inspectRejectedMutationRecords: jest.fn().mockResolvedValue('[]'),
  inspectClientStateSnapshot: jest.fn().mockResolvedValue({
    inspection:
      '{"client_state":{"schema":null,"scope_states":[],"scope_rows":[],"rebuild_attempts":[],"application_row_count":0,"mutation_ledger_count":0,"mutation_outcome_count":0,"sealed_batch_count":0,"rejected_mutation_count":0,"scope_state_count":0,"scope_row_count":0,"provenance_count":0,"row_metadata_count":0,"rebuild_attempt_count":0,"rebuild_receipt_count":0,"provenance_maintenance_work_cursor":"0","capture_overflowed":false},"retained_mutations":[],"rejected_mutations":[],"migration_journal":null,"migration_journal_truncated":false,"physical_schema":[],"physical_schema_truncated":false,"accepted_mutation_outcomes":{},"accepted_mutation_outcomes_truncated":false}',
    applicationRows: [],
  }),
  inspectDurableState: jest.fn().mockResolvedValue(
    '{"row_metadata":null,"rebuild_receipts":[]}'
  ),
  inspectTransportObservations: jest.fn().mockResolvedValue(
    '{"observations":[],"overflowed":false,"sequence_checkpoint":0}'
  ),
  armTransportPause: jest.fn().mockResolvedValue(undefined),
  awaitTransportPause: jest.fn().mockResolvedValue(undefined),
  resumeTransportPause: jest.fn().mockResolvedValue(undefined),
  getProcessIdentity: jest.fn().mockResolvedValue('ios-app:1234'),
  clearRejectedMutations: jest.fn().mockResolvedValue(undefined),
  discardBlockedMutations: jest.fn().mockResolvedValue(undefined),
  resolveAuthRequest: jest.fn(),
  rejectAuthRequest: jest.fn(),
  addListener: jest.fn(),
  removeListeners: jest.fn(),
  // Codegen EventEmitter pattern
  onStatusChange: createEventEmitter('onStatusChange'),
  onSyncEvent: createEventEmitter('onSyncEvent'),
  onConflict: createEventEmitter('onConflict'),
  onAuthRequest: createEventEmitter('onAuthRequest'),
  onChange: createEventEmitter('onChange'),
  onQueryResult: createEventEmitter('onQueryResult'),
};

export const TurboModuleRegistry = {
  getEnforcing: jest.fn(() => mockNativeModule),
};

export const Platform = {
  OS: 'ios',
  select: jest.fn((obj: Record<string, unknown>) => obj.ios),
};

export function resetNativeModuleMockState() {
  Object.values(mockNativeModule).forEach((value) => {
    if (typeof value?.mockClear === 'function') {
      value.mockClear();
    }
  });
  Object.keys(listeners).forEach((eventName) => {
    delete listeners[eventName];
  });
}

// Helper: emit a native event to all JS listeners
export function emitNativeEvent(eventName: string, data: unknown) {
  const callbacks = [...(listeners[eventName] ?? [])];
  callbacks.forEach((callback) => callback(data));
  return callbacks.length;
}
