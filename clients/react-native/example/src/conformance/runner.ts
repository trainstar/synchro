import { SYNC_STATUS_TYPES, SynchroClient, SynchroError } from '@trainstar/synchro-react-native';
import {
  isCanonicalBase64Url,
  isCanonicalInt64,
  sha256Hex,
  SynchroInspection,
} from '@trainstar/synchro-react-native/inspection';
import type {
  ClientStateInspection,
  ClientStateSnapshotInspection,
  DurableStateInspection,
  ScopeRowInspection,
  TransportObservationSnapshot,
  MigrationJournalInspection,
  PhysicalSchemaColumnInspection,
  MigrationCheckpoint,
  TransportOperationClass,
} from '@trainstar/synchro-react-native/inspection';
import type {
  PendingMutationInspection,
  RetainedMutationInspection,
  RejectedMutationInspection,
  RetainedRejectionInspection,
  Row,
  SQLiteBindValue,
  SyncEvent,
  SyncFailure,
  SyncStatus,
} from '@trainstar/synchro-react-native';
import type {
  ConformanceCommand,
  ConformanceErrorCode,
  JSONScalar,
  LifecycleOperation,
  RowSelector,
  ScenarioOperation,
  SynchronizeCompletion,
  SynchronizeMethod,
} from './types';
import {
  assertBoundedJSON,
  MAXIMUM_RESULT_BYTES,
  isCallID,
  isLifecycleOperation,
  isSynchronizeMethod,
  utf8ByteLength,
} from './types';

// The native runners bound a detail record set at 512 and a row set at 256.
// React Native held both at 256, so a capture that the other surfaces accept
// failed here.
const MAXIMUM_CAPTURE_VALUES = 512;
const MAXIMUM_CAPTURE_ROWS = 256;
const MAXIMUM_EVENTS = 256;
const POLL_INTERVAL_MS = 100;
// The Kotlin runner awaits a call without its own cap inside the command
// budget. A capped wait expired during in-call backoff retries that the
// device spec budget accommodates, so the cap matches the spec budget.
const COMPLETION_TIMEOUT_MS = 540000;
const IDENTIFIER_PATTERN = /^[A-Za-z_][A-Za-z0-9_]*$/;
const DATABASE_NAME_PATTERN = /^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$/;

export class ConformanceUnavailableError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'ConformanceUnavailableError';
  }
}

export class ConformanceCommandError extends Error {
  // execution_failed is a catch-all, so the originating message is kept. Without
  // it a device failure reports only the code and cannot be diagnosed.
  constructor(readonly code: ConformanceErrorCode, cause?: unknown) {
    super(cause === undefined ? code : `${code}: ${describeCause(cause)}`);
    this.name = 'ConformanceCommandError';
  }
}

function describeCause(cause: unknown): string {
  if (cause instanceof Error) {
    const code = (cause as { code?: unknown }).code;
    return typeof code === 'string' ? `${code} ${cause.message}` : cause.message;
  }
  return String(cause);
}

export type RawSyncStatus = {
  state: string;
  retry_at: string | null;
  operation: string | null;
  failure: RawFailure | null;
};

export type RawFailure = {
  operation: string;
  code: string;
  retryable: boolean;
  recovery_action: string;
};

export type RawProcessIdentity = {
  process_id: string;
  database_identity_fingerprint: string;
};

export type RawEvent = Record<string, JSONScalar | Record<string, JSONScalar> | null>;

export type ConformanceActionResult =
  | { kind: 'opened'; status: RawSyncStatus; process: RawProcessIdentity }
  | { kind: 'local-action'; rows_affected: number; process: RawProcessIdentity }
  | {
      kind: 'synchronized';
      completion: SynchronizeCompletion;
      status: RawSyncStatus;
      process: RawProcessIdentity;
    }
  | { kind: 'call-begun'; call_id: string; state: 'in_flight'; process: RawProcessIdentity }
  | {
      kind: 'call-completed';
      call_id: string;
      state: 'completed';
      completion: SynchronizeCompletion;
      status: RawSyncStatus;
      process: RawProcessIdentity;
    }
  | { kind: 'awaited'; status: RawSyncStatus; process: RawProcessIdentity }
  | { kind: 'pause-control'; operation: 'arm' | 'await' | 'resume'; target: string | null; process: RawProcessIdentity }
  | {
      kind: 'lifecycle';
      operation: LifecycleOperation;
      status: RawSyncStatus;
      process: RawProcessIdentity;
    }
  | { kind: 'capture'; capture: ConformanceCapture; process: RawProcessIdentity };

export interface ConformanceCapture {
  application_rows?: Row[];
  application_row_storage_classes?: Row[];
  pending_mutations?: PendingMutationInspection[];
  rejected_mutations?: RejectedMutationInspection[];
  client_state?: ClientStateInspection & {
    capture_overflowed: boolean;
    migration_journal: MigrationJournalInspection | null;
    migration_journal_truncated: boolean;
    physical_schema: PhysicalSchemaColumnInspection[];
    physical_schema_truncated: boolean;
    accepted_mutation_outcomes: Record<string, string>;
    accepted_mutation_outcomes_truncated: boolean;
  };
  durable_proof?: RawDurableProof;
  provenance?: ScopeRowInspection[];
  request_trace?: TransportObservationSnapshot;
  sync_status?: RawSyncStatus;
  sync_events?: RawEvent[];
}

export interface RawDurableProof {
  row_metadata: DurableStateInspection['row_metadata'];
  rebuild_receipt_proofs: Array<{
    rebuild_id_fingerprint: string;
    page_count: number;
    returned_record_count: number;
    request_chain_valid: boolean;
    records_in_canonical_order: boolean;
    row_checksums_valid: boolean;
    scope_checksum_valid: boolean;
    final_checksum_matches_local: boolean;
  }>;
}

export interface PublicConformanceRunnerOptions {
  serverURL: string;
  authToken: string;
  appVersion: string;
}

interface ClientSession {
  runtime: ConformanceCommand['runtime'];
  requireNewDatabase: boolean;
  client: SynchroClient | null;
  inspection: SynchroInspection | null;
  events: SyncEvent[];
  unsubscribeEvents: (() => void) | null;
  pendingSynchronization: Promise<Error | undefined> | null;
  pausedMigrationCheckpoint: MigrationCheckpoint | null;
}

interface ClientCall {
  clientKey: string;
  task: Promise<Error | undefined>;
  backoff: { status: SyncStatus | null };
  unsubscribeStatus: () => void;
}

interface CompletionObservation {
  completion: SynchronizeCompletion;
  status: SyncStatus;
}

/**
 * PublicConformanceRunner maps one closed host action to public JavaScript APIs.
 * It returns raw facts only. It does not load scenarios or evaluate outcomes.
 */
export class PublicConformanceRunner {
  private readonly sessions = new Map<string, ClientSession>();
  private readonly calls = new Map<string, ClientCall>();
  private activeClientKey: string | null = null;

  constructor(private readonly options: PublicConformanceRunnerOptions) {}

  async execute(command: ConformanceCommand): Promise<ConformanceActionResult> {
    try {
      requirePairedRuntimeConnection(command.runtime);
      const action = command.action.action;
      switch (`${action.actor}/${action.command}`) {
        case 'client/open':
          return this.boundedResult(await this.open(command));
        case 'client/execute-step':
          return this.boundedResult(await this.executeLocalAction(command));
        case 'client/execute-steps':
          return this.boundedResult(await this.executeLocalActions(command));
        case 'client/synchronize-step':
          return this.boundedResult(await this.synchronize(command));
        case 'client/begin-call':
          return this.boundedResult(await this.beginCall(command));
        case 'client/await-call':
          return this.boundedResult(await this.awaitCall(command));
        case 'client/lifecycle':
          return this.boundedResult(await this.lifecycle(command));
        case 'observer/await-step':
          return this.boundedResult(await this.awaitStep(command));
        case 'observer/transport-pause':
          return this.boundedResult(await this.transportPause(command));
        case 'observer/capture':
          return this.boundedResult(await this.capture(command));
        default:
          throw new ConformanceUnavailableError('host action is not exposed by the public JavaScript client');
      }
    } catch (error) {
      if (error instanceof ConformanceCommandError) {
        throw error;
      }
      if (error instanceof ConformanceUnavailableError) {
        throw new ConformanceCommandError('unavailable');
      }
      throw new ConformanceCommandError('execution_failed', error);
    }
  }

  async close(): Promise<void> {
    const sessions = [...this.sessions.values()];
    const calls = [...this.calls.values()];
    calls.forEach((call) => call.unsubscribeStatus());
    for (const session of sessions) {
      session.unsubscribeEvents?.();
      if (session.client !== null) {
        await session.client.close();
      }
      await session.pendingSynchronization;
    }
    await Promise.all(calls.map(({ task }) => task));
    this.sessions.clear();
    this.calls.clear();
    this.activeClientKey = null;
  }

  private async open(command: ConformanceCommand): Promise<ConformanceActionResult> {
    const clientKey = requireClientKey(command);
    const parameters = command.action.action.parameters;
    const mode = requiredString(parameters.database_mode);
    if ((mode !== 'create' && mode !== 'reuse') || this.sessions.has(clientKey) ||
      (parameters.initialization === 'current' && mode !== 'create')) {
      throw new ConformanceCommandError('invalid_command', new Error('open mode is invalid or the client session already exists'));
    }
    const databasePath = appPrivateDatabasePath(command.runtime.database_path);
    if (mode === 'create' && command.runtime.seed_database_path !== undefined) {
      throw new ConformanceCommandError('invalid_command');
    }
    let fixture: { tableName: string; id: string; value: string } | null = null;
    if (parameters.local_fixture !== undefined) {
      const input = requiredRecord(parameters.local_fixture);
      const tableName = requiredIdentifier(input.table_name);
      const id = requiredString(input.id);
      const value = requiredString(input.value);
      if (mode !== 'create' || Object.keys(input).length !== 3 ||
        !Object.keys(input).every((key) => ['table_name', 'id', 'value'].includes(key)) ||
        tableName.length > 128 || tableName.toLowerCase().startsWith('sqlite_') ||
        ['grdb_migrations', '_grdb_migrations'].includes(tableName.toLowerCase()) ||
        tableName.toLowerCase().startsWith('_synchro_') ||
        utf8ByteLength(id) > 256 || utf8ByteLength(value) > 1024) {
        throw new ConformanceCommandError('invalid_command');
      }
      fixture = { tableName, id, value };
    }
    this.sessions.set(clientKey, {
      runtime: {
        ...command.runtime,
        database_path: databasePath,
        ...(command.runtime.seed_database_path === undefined
          ? {}
          : { seed_database_path: appPrivateSeedPath(command.runtime.seed_database_path) }),
      },
      requireNewDatabase: mode === 'create',
      client: null,
      inspection: null,
      events: [],
      unsubscribeEvents: null,
      pendingSynchronization: null,
      pausedMigrationCheckpoint: null,
    });
    let client: SynchroClient;
    try {
      client = await this.activate(clientKey);
    } catch (error) {
      if (error instanceof SynchroError && error.code === 'INVALID_CONFIG') {
        this.sessions.delete(clientKey);
        throw new ConformanceCommandError('invalid_command');
      }
      throw error;
    }
    if (fixture !== null) {
      await client.createTable(fixture.tableName, [
        { name: 'id', type: 'TEXT', nullable: false, primaryKey: true },
        { name: 'value', type: 'TEXT', nullable: false },
      ], { ifNotExists: false });
      await client.execute(`INSERT INTO ${quoteIdentifier(fixture.tableName)} (id, value) VALUES (?, ?)`, [fixture.id, fixture.value]);
    }
    if (parameters.initialization === 'current') {
      const task = client.start().then(
        () => undefined,
        (error: unknown) => toError(error)
      );
      await task;
      const observation = await this.waitForCompletion(client, task, false);
      if (observation.completion !== 'idle') {
        throw new ConformanceCommandError('execution_failed');
      }
      await client.stop();
    }
    return {
      kind: 'opened',
      status: rawStatus(await client.getSyncStatus()),
      process: await this.processIdentity(clientKey, client),
    };
  }

  private async executeLocalAction(command: ConformanceCommand): Promise<ConformanceActionResult> {
    const clientKey = requireClientKey(command);
    const operation = requireOneLocalOperation(command);
    const client = await this.activate(clientKey);
    const action = decodeLocalAction(operation);
    const result = await client.executeAuthoredWrite(
      action.tableName,
      action.operation,
      action.columnNames,
      action.sql,
      action.values
    );
    return {
      kind: 'local-action',
      rows_affected: result.rowsAffected,
      process: await this.processIdentity(clientKey, client),
    };
  }

  // execute-steps transports a bounded batch of authored local operations in
  // one command, because every command crosses the device text field. Each
  // operation executes through the same per-operation transaction path that
  // execute-step uses, in authored order.
  private async executeLocalActions(command: ConformanceCommand): Promise<ConformanceActionResult> {
    const clientKey = requireClientKey(command);
    const operations = requireLocalOperationBatch(command);
    const client = await this.activate(clientKey);
    let rowsAffected = 0;
    for (const operation of operations) {
      const action = decodeLocalAction(operation);
      const result = await client.executeAuthoredWrite(
        action.tableName,
        action.operation,
        action.columnNames,
        action.sql,
        action.values
      );
      rowsAffected += result.rowsAffected;
    }
    return {
      kind: 'local-action',
      rows_affected: rowsAffected,
      process: await this.processIdentity(clientKey, client),
    };
  }

  private async synchronize(command: ConformanceCommand): Promise<ConformanceActionResult> {
    const clientKey = requireClientKey(command);
    const parameters = command.action.action.parameters;
    const method = requireSynchronizeMethod(parameters.method);
    const completion = requireCompletion(parameters.completion);
    const session = this.requireSession(clientKey);
    if (session.pendingSynchronization !== null) {
      throw new ConformanceCommandError('invalid_command');
    }
    const client = await this.activate(clientKey);
    const task = this.invokeSynchronizeMethod(client, method).then(
      () => undefined,
      (error: unknown) => toError(error)
    );
    if (completion === 'blocked') {
      session.pendingSynchronization = task;
    } else {
      await task;
    }
    const observation = await this.waitForCompletion(client, task, completion === undefined || completion === 'blocked');
    return {
      kind: 'synchronized',
      completion: observation.completion,
      status: rawStatus(observation.status),
      process: await this.processIdentity(clientKey, client),
    };
  }

  private async beginCall(command: ConformanceCommand): Promise<ConformanceActionResult> {
    const clientKey = requireClientKey(command);
    const parameters = command.action.action.parameters;
    const callID = requireCallID(parameters.call_id);
    if (this.calls.has(callID) || this.requireSession(clientKey).pendingSynchronization !== null ||
      [...this.calls.values()].some((call) => call.clientKey === clientKey)) {
      throw new ConformanceCommandError('invalid_command');
    }
    const client = await this.activate(clientKey);
    const method = requireSynchronizeMethod(parameters.method);
    // Host commands can arrive after the native retry has left backoff.
    const backoff: ClientCall['backoff'] = { status: null };
    const unsubscribeStatus = client.onStatusChange((status) => {
      if (status.status === 'backoff' && backoff.status === null) {
        backoff.status = status;
      }
    });
    const task = this.invokeSynchronizeMethod(client, method).then(
      () => undefined,
      (error: unknown) => toError(error)
    );
    this.calls.set(callID, { clientKey, task, backoff, unsubscribeStatus });
    return {
      kind: 'call-begun',
      call_id: callID,
      state: 'in_flight',
      process: await this.processIdentity(clientKey, client),
    };
  }

  private async awaitCall(command: ConformanceCommand): Promise<ConformanceActionResult> {
    const clientKey = requireClientKey(command);
    const callID = requireCallID(command.action.action.parameters.call_id);
    const completion = requireCompletion(command.action.action.parameters.completion);
    const call = this.calls.get(callID);
    if (call === undefined || call.clientKey !== clientKey) {
      throw new ConformanceCommandError('invalid_command');
    }
    const client = await this.activate(clientKey);
    await call.task;
    const observation = await this.waitForCompletion(
      client, call.task, completion === undefined || completion === 'blocked', call
    );
    call.unsubscribeStatus();
    this.calls.delete(callID);
    return {
      kind: 'call-completed',
      call_id: callID,
      state: 'completed',
      completion: observation.completion,
      status: rawStatus(observation.status),
      process: await this.processIdentity(clientKey, client),
    };
  }

  private async lifecycle(command: ConformanceCommand): Promise<ConformanceActionResult> {
    const clientKey = requireClientKey(command);
    const operation = command.action.action.parameters.operation;
    if (!isLifecycleOperation(operation) || [...this.calls.values()].some((call) => call.clientKey === clientKey)) {
      throw new ConformanceCommandError('invalid_command');
    }
    const session = this.requireSession(clientKey);
    if (session.pendingSynchronization !== null && operation !== 'stop') {
      throw new ConformanceCommandError('invalid_command');
    }
    const client = await this.activate(clientKey);
    switch (operation) {
      case 'stop':
        await client.stop();
        await session.pendingSynchronization;
        session.pendingSynchronization = null;
        break;
      case 'enter-background':
        await client.enterBackground();
        break;
      case 'enter-foreground':
        await client.enterForeground();
        break;
    }
    return {
      kind: 'lifecycle',
      operation,
      status: rawStatus(await client.getSyncStatus()),
      process: await this.processIdentity(clientKey, client),
    };
  }

  private async awaitStep(command: ConformanceCommand): Promise<ConformanceActionResult> {
    const clientKey = requireClientKey(command);
    const parameters = command.action.action.parameters;
    const callID = parameters.call_id;
    const waitForCompletion = parameters.wait_for_completion;
    const waitForStatus = parameters.wait_for_status;
    if (
      (waitForCompletion !== undefined && typeof waitForCompletion !== 'boolean') ||
      (waitForStatus !== undefined && !SYNC_STATUS_TYPES.some((value) => value === waitForStatus)) ||
      (callID !== undefined && (!isCallID(callID) || this.calls.get(callID)?.clientKey !== clientKey)) ||
      ((waitForCompletion === true || waitForStatus !== undefined) && callID === undefined) ||
      (waitForCompletion === true && waitForStatus !== undefined)
    ) {
      throw new ConformanceCommandError('invalid_command');
    }
    const client = await this.activate(clientKey);
    const call = callID === undefined ? undefined : this.calls.get(requireCallID(callID));
    let status: SyncStatus;
    if (waitForStatus !== undefined) {
      let invocationError: Error | undefined;
      call?.task.then((error) => { invocationError = error; });
      const deadline = Date.now() + COMPLETION_TIMEOUT_MS;
      do {
        status = await client.getSyncStatus();
        if (invocationError !== undefined) {
          throw new ConformanceCommandError('execution_failed', invocationError);
        }
        if (status.status === waitForStatus || status.status === 'error') {
          break;
        }
        if (Date.now() >= deadline) {
          throw new ConformanceCommandError('execution_failed', new Error('native call did not reach its status barrier'));
        }
        await sleep(POLL_INTERVAL_MS);
      } while (true);
    } else {
      status = waitForCompletion === true
        ? (await this.waitForCompletion(client, call?.task, true, call)).status
        : await client.getSyncStatus();
    }
    return {
      kind: 'awaited',
      status: rawStatus(status),
      process: await this.processIdentity(clientKey, client),
    };
  }

  private async transportPause(command: ConformanceCommand): Promise<ConformanceActionResult> {
    const clientKey = requireClientKey(command);
    const parameters = command.action.action.parameters;
    const operation = parameters.operation;
    if (operation !== 'arm' && operation !== 'await' && operation !== 'resume') {
      throw new ConformanceCommandError('invalid_command');
    }
    const client = await this.activate(clientKey);
    const inspection = this.requireInspection(clientKey);
    const session = this.requireSession(clientKey);
    let target: TransportOperationClass | MigrationCheckpoint | null = null;
    if (operation === 'resume') {
      if (parameters.transport_operation !== undefined || parameters.timeout_ms !== undefined) {
        throw new ConformanceCommandError('invalid_command');
      }
      await inspection.resumeTransportPause();
      session.pausedMigrationCheckpoint = null;
    } else {
      const value = parameters.transport_operation;
      if (typeof value !== 'string' || ![
        'connect', 'pull', 'push', 'checkpoint', 'schemas', 'rebuild', 'other',
        'migration_prepared', 'migration_committed',
      ].includes(value)) {
        throw new ConformanceCommandError('invalid_command');
      }
      target = value as TransportOperationClass | MigrationCheckpoint;
      if (operation === 'arm') {
        if (parameters.timeout_ms !== undefined) throw new ConformanceCommandError('invalid_command');
        await inspection.armTransportPause(target);
      } else {
        const timeout = parameters.timeout_ms;
        if (typeof timeout !== 'number' || !Number.isSafeInteger(timeout) || timeout < 1 || timeout > 60_000) {
          throw new ConformanceCommandError('invalid_command');
        }
        await inspection.awaitTransportPause(target, timeout);
        session.pausedMigrationCheckpoint = target === 'migration_prepared' || target === 'migration_committed'
          ? target : null;
      }
    }
    return { kind: 'pause-control', operation, target, process: await this.processIdentity(clientKey, client) };
  }

  private async capture(command: ConformanceCommand): Promise<ConformanceActionResult> {
    const parameters = command.action.action.parameters;
    const clientKeys = requiredStringArray(parameters.client_keys);
    const sources = requiredStringArray(parameters.sources);
    if (clientKeys.length !== 1 || clientKeys[0] !== command.runtime.client_key) {
      throw new ConformanceCommandError('invalid_command');
    }
    const client = await this.activate(clientKeys[0]);
    const inspection = this.requireInspection(clientKeys[0]);
    const selectors = sources.includes('application-rows') || sources.includes('application-row-storage-classes')
      ? decodeSelectors(parameters.row_selectors)
      : [];
    // Every inspection source reads the same snapshot, taken at its first use.
    let snapshot: Promise<ClientStateSnapshotInspection> | null = null;
    const normalize = this.requireSession(clientKeys[0]).pausedMigrationCheckpoint === null;
    const state = () => (snapshot ??= captureSnapshot(client, inspection, selectors, normalize));
    const capture: ConformanceCapture = {};
    for (const source of sources) {
      switch (source) {
        case 'application-rows':
          capture.application_rows = (await state()).applicationRows;
          if (capture.application_rows.length > MAXIMUM_CAPTURE_ROWS) {
            throw new ConformanceCommandError('execution_failed', new Error(`captured ${capture.application_rows.length} rows, bound is ${MAXIMUM_CAPTURE_ROWS}`));
          }
          break;
        case 'application-row-storage-classes':
          // Requested only with application-rows on an idle client. The
          // entries follow the application_rows order.
          capture.application_row_storage_classes = await captureStorageClasses(inspection, selectors);
          if (capture.application_row_storage_classes.length !== (await state()).applicationRows.length) {
            throw new ConformanceCommandError('capture_inspection_failed');
          }
          break;
        case 'pending-mutations': {
          // The native runners capture the complete retained ledger for this
          // source, pending states plus rejected_terminal. The pending-only
          // inspection excludes rejected_terminal by design. Row selectors
          // bound a capture whose ledger exceeds the snapshot bound, so that
          // path reads the retained ledger directly after normalization.
          if (parameters.retained_mutation_rows === undefined) {
            const captured = await state();
            capture.pending_mutations = currentMutations(
              capturedDetail(captured.retainedMutations, captured.clientState.mutationLedgerCount, 'pending-mutations')
            );
            break;
          }
          const rows = decodeRetainedMutationRows(parameters.retained_mutation_rows);
          let retained: RetainedMutationInspection[];
          try {
            if (normalize) await client.pendingChangeCount();
            retained = await client.inspectRetainedMutationRecords();
          } catch {
            throw new ConformanceCommandError('capture_inspection_failed');
          }
          capture.pending_mutations = currentMutations(bounded(
            retained.filter((mutation) =>
              rows.some((row) => row.tableName === mutation.tableName && row.recordID === mutation.recordID)
            ),
            'pending-mutations'
          ));
          break;
        }
        case 'rejected-mutations': {
          const captured = await state();
          capture.rejected_mutations = currentRejections(
            capturedDetail(
              captured.rejectedMutations,
              captured.clientState.rejectedMutationCount,
              'rejected-mutations'
            )
          );
          break;
        }
        case 'sync-status':
          capture.sync_status = rawStatus(await client.getSyncStatus());
          break;
        case 'sync-events':
          capture.sync_events = bounded(rawEvents(this.requireSession(clientKeys[0]).events), 'sync-events');
          break;
        case 'scope-state': {
          const captured = await state();
          capture.client_state = {
            ...captured.clientState,
            capture_overflowed: captured.captureOverflowed,
            migration_journal: captured.migrationJournal,
            migration_journal_truncated: captured.migrationJournalTruncated,
            physical_schema: captured.physicalSchema,
            physical_schema_truncated: captured.physicalSchemaTruncated,
            accepted_mutation_outcomes: captured.acceptedMutationOutcomes,
            accepted_mutation_outcomes_truncated: captured.acceptedMutationOutcomesTruncated,
          };
          break;
        }
        case 'durable-proof': {
          const captured = await state();
          const identity = durableProofIdentity(parameters.durable_proof_identity, captured.clientState.scopeRows);
          // The snapshot bounds row metadata at 512 records, so the proof reads its
          // identity directly, as it did before the snapshot existed.
          try {
            capture.durable_proof = normalizeDurableProof(
              await inspection.durableState(identity.tableName, identity.recordID)
            );
          } catch {
            throw new ConformanceCommandError('capture_inspection_failed');
          }
          break;
        }
        case 'provenance':
          capture.provenance = bounded((await state()).clientState.scopeRows, 'provenance');
          break;
        case 'request-trace':
          capture.request_trace = await inspection.transportObservations();
          break;
        default:
          throw new ConformanceUnavailableError('capture source is not exposed by the public JavaScript client');
      }
    }
    return {
      kind: 'capture',
      capture,
      process: await this.processIdentity(clientKeys[0], client),
    };
  }

  private async activate(clientKey: string): Promise<SynchroClient> {
    const session = this.requireSession(clientKey);
    if (this.activeClientKey === clientKey && session.client !== null) {
      return session.client;
    }
    if (this.calls.size !== 0) {
      throw new ConformanceUnavailableError('the public bridge exposes one active native client');
    }
    if (this.activeClientKey !== null) {
      const active = this.requireSession(this.activeClientKey);
      active.unsubscribeEvents?.();
      active.unsubscribeEvents = null;
      await active.client?.close();
      await active.pendingSynchronization;
      active.pendingSynchronization = null;
      active.client = null;
      active.inspection = null;
    }
    const client = new SynchroClient({
      dbPath: session.runtime.database_path,
      serverURL: session.runtime.server_url ?? this.options.serverURL,
      authProvider: async () => session.runtime.auth_token ?? this.options.authToken,
      clientID: session.runtime.client_id,
      appVersion: this.options.appVersion,
      // Scenarios own the pull sequence. A positive interval also enables live wakeups.
      syncInterval: 0,
      pushDebounce: 3600,
      seedDatabasePath: session.runtime.seed_database_path,
      // The coordinator sends the authored pull page size when a scenario
      // authors one. The client default matches the native runner openings.
      ...(session.runtime.pull_page_size === undefined ? {} : { pullPageSize: session.runtime.pull_page_size }),
      ...(session.runtime.push_batch_size === undefined ? {} : { pushBatchSize: session.runtime.push_batch_size }),
    });
    const inspection = new SynchroInspection(client, {
      transportObservationCapacity: 512,
      requireNewDatabase: session.requireNewDatabase,
    });
    await client.initialize();
    session.requireNewDatabase = false;
    session.client = client;
    session.inspection = inspection;
    session.unsubscribeEvents = client.onSyncEvent((event) => {
      // The console line reaches the device log, so a stalled engine names
      // its state transitions with timestamps during a device-log capture.
      console.log(`synchro-conformance event ${clientKey}: ${JSON.stringify(event)}`);
      if (session.events.length >= MAXIMUM_EVENTS) {
        session.events.shift();
      }
      session.events.push(event);
    });
    this.activeClientKey = clientKey;
    return client;
  }

  private requireSession(clientKey: string): ClientSession {
    const session = this.sessions.get(clientKey);
    if (session === undefined) {
      throw new ConformanceCommandError('invalid_command', new Error('client session is unavailable'));
    }
    return session;
  }

  private requireInspection(clientKey: string): SynchroInspection {
    const inspection = this.requireSession(clientKey).inspection;
    if (inspection === null) {
      throw new ConformanceCommandError('invalid_command');
    }
    return inspection;
  }

  private async invokeSynchronizeMethod(
    client: SynchroClient,
    method: SynchronizeMethod
  ): Promise<void> {
    switch (method) {
      case 'start':
        return client.start();
      case 'sync-now':
        return client.syncNow();
      case 'retry-after-error':
        return client.retryAfterError();
      case 'reset-schema-and-start':
        return client.resetSchemaAndStart();
    }
  }

  private async waitForCompletion(
    client: SynchroClient,
    task?: Promise<Error | undefined>,
    stopAtBackoff = true,
    call?: ClientCall
  ): Promise<CompletionObservation> {
    let settled = task === undefined;
    let invocationError: Error | undefined;
    task?.then((error) => {
      invocationError = error;
      settled = true;
    });
    const deadline = Date.now() + COMPLETION_TIMEOUT_MS;
    let lastStatus = 'none';
    while (Date.now() < deadline) {
      const status = await client.getSyncStatus();
      lastStatus = status.status;
      if (invocationError !== undefined || status.status === 'error') {
        return { completion: 'error', status };
      }
      if (status.status === 'ready' && settled) {
        return { completion: 'idle', status };
      }
      if (stopAtBackoff && call?.backoff.status) {
        const observed = call.backoff.status;
        call.backoff.status = null;
        return { completion: 'blocked', status: observed };
      }
      if (status.status === 'backoff' && stopAtBackoff) {
        if (call !== undefined) call.backoff.status = null;
        return { completion: 'blocked', status };
      }
      await sleep(POLL_INTERVAL_MS);
    }
    // Name the status the client rested in. A bare code cannot separate a slow
    // synchronization from one that never left its starting state.
    throw new ConformanceCommandError(
      'execution_failed',
      new Error(`sync did not complete within ${COMPLETION_TIMEOUT_MS} ms, last status ${lastStatus}`)
    );
  }

  private async processIdentity(
    clientKey: string,
    client: SynchroClient
  ): Promise<RawProcessIdentity> {
    return {
      process_id: await this.requireInspection(clientKey).processIdentity(),
      database_identity_fingerprint: sha256Hex(await client.getPath()),
    };
  }

  private boundedResult(result: ConformanceActionResult): ConformanceActionResult {
    try {
      // The Kotlin runner bounds a response at one mebibyte, and the response
      // envelope carries the same bound. A smaller inner bound rejected a
      // capture that both other surfaces accept.
      assertBoundedJSON(result, MAXIMUM_RESULT_BYTES);
      return result;
    } catch (error) {
      // Name the bound. A capture that outgrows it reads as a generic failure.
      throw new ConformanceCommandError('execution_failed', new Error(`command result exceeds its byte bound: ${describeBoundFailure(error)}`));
    }
  }
}

function requireCompletion(value: unknown): SynchronizeCompletion | undefined {
  if (value === undefined || value === 'idle' || value === 'blocked' || value === 'error') {
    return value;
  }
  throw new ConformanceCommandError('invalid_command');
}

function requirePairedRuntimeConnection(runtime: ConformanceCommand['runtime']): void {
  const hasServerURL = runtime.server_url !== undefined;
  const hasAuthToken = runtime.auth_token !== undefined;
  if (hasServerURL !== hasAuthToken) {
    throw new ConformanceCommandError('invalid_command');
  }
}

function requireClientKey(command: ConformanceCommand): string {
  const clientKey = requiredString(command.action.action.parameters.client_key);
  if (clientKey !== command.runtime.client_key) {
    throw new ConformanceCommandError('invalid_command', new Error('command and runtime client identities differ'));
  }
  return clientKey;
}

const MAXIMUM_LOCAL_OPERATION_BATCH = 64;

function requireLocalOperationBatch(command: ConformanceCommand): ScenarioOperation[] {
  const steps = command.action.steps;
  if (steps.length < 1 || steps.length > MAXIMUM_LOCAL_OPERATION_BATCH) {
    throw new ConformanceCommandError('invalid_command', new Error(`local operation batch count ${steps.length} is outside its bound`));
  }
  return steps.map((step) => {
    const operation = step.operation;
    if (operation.contract_operation !== 'local' || operation.name !== 'write') {
      throw new ConformanceUnavailableError('local operation is not exposed by the public JavaScript client');
    }
    return operation;
  });
}

function requireOneLocalOperation(command: ConformanceCommand): ScenarioOperation {
  if (command.action.steps.length !== 1) {
    throw new ConformanceCommandError('invalid_command');
  }
  const operation = command.action.steps[0].operation;
  if (operation.contract_operation !== 'local' || operation.name !== 'write') {
    throw new ConformanceUnavailableError('local operation is not exposed by the public JavaScript client');
  }
  return operation;
}

function decodeLocalAction(operation: ScenarioOperation): {
  tableName: string;
  operation: string;
  columnNames: string[];
  sql: string;
  values: SQLiteBindValue[];
} {
  const payload = operation.payload as Record<string, unknown>;
  // The controller transforms local/write into runtime physical identifiers,
  // so table_id and field_id members carry the table and column names the
  // authored capture context matches.
  const tableName = requiredIdentifier(payload.table_id);
  // The contract authors pk as a field identifier to value object, the same
  // shape as columns, so it normalizes through the same decoder. A registered
  // relation carries exactly one primary key column.
  const primaryKeyColumns = decodeColumns(decodeColumnValues(payload.pk));
  if (primaryKeyColumns.length !== 1) {
    throw new ConformanceCommandError('invalid_command', new Error('local primary key does not name exactly one column'));
  }
  const primaryKeyField = primaryKeyColumns[0].name;
  const primaryKeyValue = primaryKeyColumns[0].value;
  const action = requiredString(payload.operation);
  const columns = payload.columns === undefined ? [] : decodeColumnValues(payload.columns);
  const columnNames = decodeAuthoredColumnNames(columns);
  const values: SQLiteBindValue[] = [];
  switch (action) {
    case 'insert': {
      const fields = decodeColumns(columns);
      const names = [primaryKeyField, ...fields.map((field) => field.name)];
      values.push(primaryKeyValue, ...fields.map((field) => field.value));
      return {
        tableName,
        operation: action,
        columnNames,
        sql: `INSERT INTO ${quoteIdentifier(tableName)} (${names.map(quoteIdentifier).join(', ')}) VALUES (${names.map(() => '?').join(', ')})`,
        values,
      };
    }
    case 'update': {
      const fields = decodeColumns(columns);
      if (fields.length === 0) {
        throw new ConformanceCommandError('invalid_command', new Error('local update has no columns'));
      }
      values.push(...fields.map((field) => field.value), primaryKeyValue);
      return {
        tableName,
        operation: action,
        columnNames,
        sql: `UPDATE ${quoteIdentifier(tableName)} SET ${fields.map((field) => `${quoteIdentifier(field.name)} = ?`).join(', ')} WHERE ${quoteIdentifier(primaryKeyField)} = ?`,
        values,
      };
    }
    case 'delete':
      if (columns.length !== 0) {
        throw new ConformanceCommandError('invalid_command', new Error('local delete unexpectedly supplies columns'));
      }
      return {
        tableName,
        operation: action,
        columnNames,
        sql: `DELETE FROM ${quoteIdentifier(tableName)} WHERE ${quoteIdentifier(primaryKeyField)} = ?`,
        values: [primaryKeyValue],
      };
    default:
      throw new ConformanceUnavailableError('local write operation is not exposed by the public JavaScript client');
  }
}

function decodeAuthoredColumnNames(columns: unknown[]): string[] {
  // A column the controller injected as a runtime support value carries the
  // support marker and is not authored, so it stays out of the capture
  // context while the physical statement still writes it.
  const columnNames = columns
    .filter((value) => requiredRecord(value).support !== true)
    .map((value) => {
      const column = requiredRecord(value);
      return requiredIdentifier(column.field_id);
    });
  if (new Set(columnNames).size !== columnNames.length) {
    throw new ConformanceCommandError('invalid_command', new Error('local write repeats an authored column'));
  }
  return columnNames;
}

function decodeColumnValues(value: unknown): unknown[] {
  if (Array.isArray(value)) {
    return value;
  }
  const fields = requiredRecord(value);
  return Object.entries(fields).map(([field_id, fieldValue]) => ({
    field_id,
    value: fieldValue,
  }));
}

function decodeColumns(values: unknown[]): Array<{ name: string; value: SQLiteBindValue }> {
  const fields = values.map((value) => {
    const column = requiredRecord(value);
    return { name: requiredIdentifier(column.field_id), value: sqliteBindValue(column.value) };
  });
  if (new Set(fields.map((field) => field.name)).size !== fields.length) {
    throw new ConformanceCommandError('invalid_command', new Error('local write repeats a physical column'));
  }
  return fields.sort((left, right) => left.name.localeCompare(right.name));
}

function decodeSelectors(value: unknown): RowSelector[] {
  if (value === undefined) {
    throw new ConformanceUnavailableError('application row capture requires public row selectors');
  }
  const selectors = requiredArray(value).map((item) => {
    const selector = requiredRecord(item);
    const primaryKey = selector.primary_key;
    if (!isJSONScalar(primaryKey)) {
      throw new ConformanceCommandError('invalid_command');
    }
    return {
      table_name: requiredIdentifier(selector.table_name),
      primary_key_field: requiredIdentifier(selector.primary_key_field),
      primary_key: primaryKey,
    };
  });
  if (new Set(selectors.map((selector) => `${selector.table_name}\u0000${selector.primary_key_field}\u0000${String(selector.primary_key)}`)).size !== selectors.length) {
    throw new ConformanceCommandError('invalid_command');
  }
  return selectors;
}

function decodeRetainedMutationRows(value: unknown): { tableName: string; recordID: string }[] {
  return requiredArray(value).map((member) => {
    const row = requiredRecord(member);
    if (Object.keys(row).length !== 2) {
      throw new ConformanceCommandError('invalid_command');
    }
    return { tableName: requiredIdentifier(row.table_name), recordID: requiredString(row.record_id) };
  });
}

function durableProofIdentity(
  value: unknown,
  scopeRows: ScopeRowInspection[]
): { tableName: string; recordID: string } {
  if (value === undefined) {
    if (scopeRows.length !== 1) {
      throw new ConformanceCommandError('capture_inspection_failed');
    }
    return { tableName: scopeRows[0].tableName, recordID: scopeRows[0].recordID };
  }
  const identity = requiredRecord(value);
  if (Object.keys(identity).length !== 2) {
    throw new ConformanceCommandError('invalid_command');
  }
  return {
    tableName: requiredIdentifier(identity.table_name),
    recordID: requiredString(identity.record_id),
  };
}

// Direct inspection does not normalize. Normalize first, as the native runners
// do, so that the one snapshot reports normalized counts and details together.
// The bridge value of a blob or of an integral real is ambiguous, so SQLite
// typeof() reports the storage class of each selected row column.
async function captureStorageClasses(inspection: SynchroInspection, selectors: RowSelector[]): Promise<Row[]> {
  try {
    const tables = [...new Set(selectors.map((selector) => selector.table_name))];
    const columns = (await inspection.captureSnapshot(tables.map((table) => ({
      sql: 'SELECT ? AS table_name, name FROM pragma_table_info(?)',
      params: [table, table],
    })))).applicationRows;
    const statements = selectors.map((selector) => {
      const names = columns.filter((column) => column.table_name === selector.table_name).map((column) => quoteIdentifier(String(column.name)));
      return {
        sql: `SELECT ${names.map((name) => `typeof(${name}) AS ${name}`).join(', ')} FROM ${quoteIdentifier(selector.table_name)} WHERE ${quoteIdentifier(selector.primary_key_field)} = ?`,
        params: [sqliteBindValue(selector.primary_key)],
      };
    });
    return (await inspection.captureSnapshot(statements)).applicationRows;
  } catch {
    throw new ConformanceCommandError('capture_inspection_failed');
  }
}

async function captureSnapshot(
  client: SynchroClient,
  inspection: SynchroInspection,
  selectors: RowSelector[],
  normalize: boolean
): Promise<ClientStateSnapshotInspection> {
  try {
    if (normalize) await client.pendingChangeCount();
    return await inspection.captureSnapshot(
      selectors.map((selector) => ({
        sql: `SELECT * FROM ${quoteIdentifier(selector.table_name)} WHERE ${quoteIdentifier(selector.primary_key_field)} = ?`,
        params: [sqliteBindValue(selector.primary_key)],
      }))
    );
  } catch {
    throw new ConformanceCommandError('capture_inspection_failed');
  }
}

// The snapshot omits a detail list whose record count exceeds the native bound.
function capturedDetail<T>(values: T[] | null, count: number, source: string): T[] {
  if (values === null) {
    throw new ConformanceCommandError('execution_failed', new Error(`capture source ${source} holds ${count} values, bound is ${MAXIMUM_CAPTURE_VALUES}`));
  }
  return bounded(values, source);
}

function rawStatus(status: SyncStatus): RawSyncStatus {
  return {
    state: status.status,
    retry_at: status.retryAt?.toISOString() ?? null,
    operation: status.operation,
    failure: status.failure === null ? null : rawFailure(status.failure),
  };
}

function rawFailure(failure: SyncFailure): RawFailure {
  return {
    operation: failure.operation,
    code: failure.code,
    retryable: failure.retryable,
    recovery_action: failure.recoveryAction,
  };
}

function rawEvents(events: SyncEvent[]): RawEvent[] {
  return events.map((event): RawEvent => {
    switch (event.type) {
      case 'state_changed':
        return { type: event.type, from: event.from, to: event.to };
      case 'backoff':
        return {
          type: event.type,
          operation: event.operation,
          attempt: event.attempt,
          retry_at: event.retryAt.toISOString(),
        };
      case 'schema_applying':
      case 'schema_applied':
        return {
          type: event.type,
          source: { version: event.source.version, hash: event.source.hash },
          target: { version: event.target.version, hash: event.target.hash },
          action: event.action,
        };
      case 'mutation_accepted':
      case 'mutation_rejected':
        return {
          type: event.type,
          mutation_id: event.mutationID,
          table_id: event.tableID,
          rejection_code: event.rejectionCode,
        };
      case 'rebuild_requested':
      case 'rebuild_completed':
        return { type: event.type, scope_id: event.scopeID, rebuild_id: event.rebuildID };
      case 'failure':
        return { type: event.type, failure: rawFailure(event.failure) };
    }
  });
}

function describeBoundFailure(error: unknown): string {
  return error instanceof Error ? error.message : 'result is not bounded';
}

// The harness capture has only the current record shape, as in the native runners.
// A legacy import fails the capture instead of reaching the harness with invented bindings.
function currentMutations(values: RetainedMutationInspection[]): PendingMutationInspection[] {
  return values.map((value) => {
    if (value.representation !== 'current') {
      throw new ConformanceCommandError('capture_inspection_failed');
    }
    const mutation: PendingMutationInspection & { representation?: 'current' } = { ...value };
    delete mutation.representation;
    return mutation;
  });
}

// A legacy rejection has no exact mutation or rejection, so it fails the capture.
function currentRejections(values: RetainedRejectionInspection[]): RejectedMutationInspection[] {
  return values.map((value) => {
    if (value.representation !== 'current') {
      throw new ConformanceCommandError('capture_inspection_failed');
    }
    const rejection: RejectedMutationInspection & { representation?: 'current' } = { ...value };
    delete rejection.representation;
    return rejection;
  });
}

function bounded<T>(values: T[], source: string): T[] {
  if (values.length > MAXIMUM_CAPTURE_VALUES) {
    throw new ConformanceCommandError('execution_failed', new Error(`capture source ${source} holds ${values.length} values, bound is ${MAXIMUM_CAPTURE_VALUES}`));
  }
  return values;
}

function requiredRecord(value: unknown): Record<string, unknown> {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) {
    throw new ConformanceCommandError('invalid_command', new Error('command member must be an object'));
  }
  return value as Record<string, unknown>;
}

function requiredArray(value: unknown): unknown[] {
  if (!Array.isArray(value) || value.length > MAXIMUM_CAPTURE_VALUES) {
    throw new ConformanceCommandError('invalid_command');
  }
  return value;
}

function requiredStringArray(value: unknown): string[] {
  const result = requiredArray(value).map(requiredString);
  if (new Set(result).size !== result.length) {
    throw new ConformanceCommandError('invalid_command');
  }
  return result;
}

function requiredString(value: unknown): string {
  if (typeof value !== 'string' || value.length === 0 || value.length > 4096) {
    throw new ConformanceCommandError('invalid_command', new Error('command string is missing or exceeds its bound'));
  }
  return value;
}

function requireSynchronizeMethod(value: unknown): SynchronizeMethod {
  if (!isSynchronizeMethod(value)) {
    throw new ConformanceCommandError('invalid_command');
  }
  return value;
}

function requireCallID(value: unknown): string {
  if (!isCallID(value)) {
    throw new ConformanceCommandError('invalid_command');
  }
  return value;
}

function requiredIdentifier(value: unknown): string {
  const identifier = requiredString(value);
  if (!IDENTIFIER_PATTERN.test(identifier) || identifier.startsWith('_synchro_')) {
    throw new ConformanceCommandError('invalid_command', new Error('command SQL identifier is invalid or reserved'));
  }
  return identifier;
}

function quoteIdentifier(identifier: string): string {
  return `"${identifier}"`;
}

function sqliteBindValue(value: unknown): SQLiteBindValue {
  if (
    value === null ||
    typeof value === 'string' ||
    typeof value === 'boolean' ||
    (typeof value === 'number' && Number.isFinite(value) && (!Number.isInteger(value) || Number.isSafeInteger(value)))
  ) {
    return value;
  }
  const typed = requiredRecord(value);
  if (
    typed.type === 'bytes' &&
    typeof typed.base64 === 'string' &&
    isCanonicalBase64Url(typed.base64) &&
    Object.keys(typed).length === 2
  ) {
    return { type: 'bytes', base64: typed.base64 };
  }
  if (
    typed.type === 'int64' &&
    typeof typed.value === 'string' &&
    isCanonicalInt64(typed.value) &&
    Object.keys(typed).length === 2
  ) {
    return { type: 'int64', value: typed.value };
  }
  throw new ConformanceUnavailableError('local value is not a public SQLite bind value');
}

function isJSONScalar(value: unknown): value is JSONScalar {
  return (
    value === null ||
    typeof value === 'string' ||
    typeof value === 'boolean' ||
    (typeof value === 'number' &&
      Number.isFinite(value) &&
      (!Number.isInteger(value) || Number.isSafeInteger(value)))
  );
}

function sleep(milliseconds: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, milliseconds));
}

function toError(error: unknown): Error {
  return error instanceof Error ? error : new Error(String(error));
}

function appPrivateDatabasePath(value: string): string {
  const name = requiredString(value);
  if (!DATABASE_NAME_PATTERN.test(name) || name.includes('..')) {
    throw new ConformanceCommandError('invalid_command');
  }
  return name.endsWith('.db') ? name : `${name}.db`;
}

function appPrivateSeedPath(value: string): string {
  const name = requiredString(value);
  if (!DATABASE_NAME_PATTERN.test(name) || name.includes('..')) {
    throw new ConformanceCommandError('invalid_command');
  }
  return name;
}

function normalizeDurableProof(value: DurableStateInspection): RawDurableProof {
  return {
    row_metadata: value.row_metadata,
    rebuild_receipt_proofs: value.rebuild_receipts.map((receipt) => ({
      rebuild_id_fingerprint: receipt.rebuild_id_fingerprint,
      page_count: receipt.page_count,
      returned_record_count: receipt.returned_record_count,
      request_chain_valid: equalStrings(
        receipt.request_chain_expected,
        receipt.request_chain_observed
      ),
      records_in_canonical_order:
        new Set(receipt.record_identities_hex).size === receipt.record_identities_hex.length &&
        equalStrings(receipt.record_identities_hex, [...receipt.record_identities_hex].sort()),
      row_checksums_valid: equalStrings(
        receipt.received_row_checksums,
        receipt.computed_row_checksums
      ),
      scope_checksum_valid:
        receipt.computed_scope_checksum !== null &&
        receipt.computed_scope_checksum === receipt.final_scope_checksum,
      final_checksum_matches_local:
        receipt.final_scope_checksum !== null &&
        receipt.final_scope_checksum === receipt.stored_scope_checksum &&
        receipt.final_scope_checksum === receipt.local_scope_checksum,
    })),
  };
}

function equalStrings(left: string[], right: string[]): boolean {
  return left.length === right.length && left.every((value, index) => value === right[index]);
}
