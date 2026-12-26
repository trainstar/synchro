import { renderHook, act, waitFor } from '@testing-library/react-native';
import { useQuery } from '../src/hooks/useQuery';
import { usePendingChanges } from '../src/hooks/usePendingChanges';
import { SynchroClient } from '../src/SynchroClient';
import {
  resetNativeModuleMockState,
  emitNativeEvent,
} from './__mocks__/react-native';
import type { Row } from '../src/types';

function makeClient(clientID: string): SynchroClient {
  return new SynchroClient({
    dbPath: `/${clientID}.db`,
    serverURL: 'http://localhost:8080',
    authProvider: async () => `token-${clientID}`,
    clientID,
    appVersion: '1.0.0',
  });
}

beforeEach(() => {
  resetNativeModuleMockState();
});

describe('Phase 2C React Native isolation and listener ownership', () => {
  it('M13: useQuery never renders stale rows from a previous client even for one render frame', async () => {
    const clientA = makeClient('account-a');
    const clientB = makeClient('account-b');

    let resolveB: ((rows: Row[]) => void) | null = null;
    jest.spyOn(clientA, 'query').mockResolvedValue([{ id: 'secret-a', owner: 'A' }]);
    jest.spyOn(clientB, 'query').mockImplementation(
      () => new Promise<Row[]>((resolve) => { resolveB = resolve; })
    );

    const observedFrames: Array<{ client: string; data: Row[]; loading: boolean }> = [];
    const { result, rerender } = renderHook(
      ({ client, label }: { client: SynchroClient; label: string }) => {
        const res = useQuery(client, 'SELECT * FROM items');
        observedFrames.push({ client: label, data: res.data, loading: res.loading });
        return res;
      },
      { initialProps: { client: clientA, label: 'A' } }
    );

    await waitFor(() => expect(result.current.data).toEqual([{ id: 'secret-a', owner: 'A' }]));

    // Switch to account B while B's query is still pending.
    rerender({ client: clientB, label: 'B' });

    // Every single frame rendered for client B must NEVER contain client A's rows.
    const framesForB = observedFrames.filter((f) => f.client === 'B');
    expect(framesForB.length).toBeGreaterThan(0);
    for (const frame of framesForB) {
      expect(frame.data).toEqual([]);
      expect(frame.loading).toBe(true);
    }

    await act(async () => {
      resolveB?.([{ id: 'row-b', owner: 'B' }]);
    });
    await waitFor(() => expect(result.current.data).toEqual([{ id: 'row-b', owner: 'B' }]));
  });

  it('M13: usePendingChanges resets immediately on client switch without flashing prior count', async () => {
    const clientA = makeClient('pending-a');
    const clientB = makeClient('pending-b');

    jest.spyOn(clientA, 'pendingChangeCount').mockResolvedValue(7);
    let resolveB: ((n: number) => void) | null = null;
    jest.spyOn(clientB, 'pendingChangeCount').mockImplementation(
      () => new Promise<number>((resolve) => { resolveB = resolve; })
    );

    const seenForB: number[] = [];
    const { result, rerender } = renderHook(
      ({ client, label }: { client: SynchroClient; label: string }) => {
        const count = usePendingChanges(client, 0);
        if (label === 'B') seenForB.push(count);
        return count;
      },
      { initialProps: { client: clientA, label: 'A' } }
    );

    await waitFor(() => expect(result.current).toBe(7));
    rerender({ client: clientB, label: 'B' });
    expect(seenForB.every((n) => n === 0)).toBe(true);

    await act(async () => {
      resolveB?.(2);
    });
    await waitFor(() => expect(result.current).toBe(2));
  });

  it('M14: close() disposes all listeners so late native events never reach a closed client', async () => {
    const clientA = makeClient('owner-a');
    await clientA.initialize();

    const statusCalls: string[] = [];
    const conflictCalls: string[] = [];
    const eventCalls: string[] = [];

    clientA.onStatusChange((s) => statusCalls.push(s.status));
    clientA.onConflict((c) => conflictCalls.push(c.recordID));
    clientA.onSyncEvent((e) => eventCalls.push(e.type));

    emitNativeEvent('onStatusChange', {
      status: 'ready',
      retryAt: null,
      operation: null,
      failure: null,
    });
    expect(statusCalls).toEqual(['ready']);

    await clientA.close();

    // Events emitted after close (or belonging to a successor client) must not fire on clientA.
    emitNativeEvent('onStatusChange', {
      status: 'pulling',
      retryAt: null,
      operation: null,
      failure: null,
    });
    emitNativeEvent('onConflict', {
      table: 'items',
      recordID: 'r1',
      clientDataJson: null,
      serverDataJson: null,
    });
    emitNativeEvent('onSyncEvent', {
      type: 'state_changed',
      from: 'ready',
      to: 'pulling',
      operation: null,
      attempt: null,
      retryAt: null,
      source: null,
      target: null,
      action: null,
      mutationID: null,
      tableID: null,
      mutationStatus: null,
      rejectionCode: null,
      scopeID: null,
      rebuildID: null,
      failure: null,
    });

    expect(statusCalls).toEqual(['ready']);
    expect(conflictCalls).toEqual([]);
    expect(eventCalls).toEqual([]);
  });

  it('pre-initialize listeners remain active after initialize() and unsubscribe is idempotent across close()', async () => {
    const client = makeClient('pre-init-owner');
    const seen: string[] = [];
    const unsubscribe = client.onStatusChange((s) => seen.push(s.status));

    await client.initialize();
    emitNativeEvent('onStatusChange', {
      status: 'ready',
      retryAt: null,
      operation: null,
      failure: null,
    });
    expect(seen).toEqual(['ready']);

    await client.close();
    expect(() => unsubscribe()).not.toThrow();
  });

  it('usePendingChanges preserves count when only pollInterval changes', async () => {
    const client = makeClient('interval-change');
    jest.spyOn(client, 'pendingChangeCount').mockResolvedValue(4);

    const { result, rerender, unmount } = renderHook(
      ({ interval }: { interval: number }) => usePendingChanges(client, interval),
      { initialProps: { interval: 0 } }
    );
    await waitFor(() => expect(result.current).toBe(4));

    await act(async () => {
      rerender({ interval: 5000 });
    });
    expect(result.current).toBe(4);
    unmount();
  });
});
