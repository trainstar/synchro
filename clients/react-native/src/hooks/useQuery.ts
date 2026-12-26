import { useState, useEffect, useCallback, useRef } from 'react';
import type { SynchroClient } from '../SynchroClient';
import type { AsyncUnsubscribe, Row, SQLiteBindValue } from '../types';
import { mapNativeError, type SynchroError } from '../errors';

interface UseQueryResult {
  data: Row[];
  loading: boolean;
  error: SynchroError | null;
  refresh: () => void;
}

interface QuerySnapshot {
  client: SynchroClient;
  key: string;
  data: Row[];
  loading: boolean;
  error: SynchroError | null;
}

function serializeBindValue(value: SQLiteBindValue): string {
  if (value === null) return 'n';
  if (typeof value === 'boolean') return value ? 'b:1' : 'b:0';
  if (typeof value === 'number') return `d:${Object.is(value, -0) ? '-0' : String(value)}`;
  if (typeof value === 'string') return `s:${JSON.stringify(value)}`;
  if (value.type === 'int64') return `i64:${JSON.stringify(value.value)}`;
  if (value.type === 'bytes') return `blob:${JSON.stringify(value.base64)}`;
  return `u:${JSON.stringify(value)}`;
}

function buildQueryKey(
  sql: string,
  params?: readonly SQLiteBindValue[],
  tables?: readonly string[]
): string {
  const encodedParams = params ? params.map(serializeBindValue).join(',') : '';
  const encodedTables = tables ? tables.map((t) => JSON.stringify(t)).join(',') : '';
  return `${JSON.stringify(sql)}|p:[${encodedParams}]|t:[${encodedTables}]`;
}

function arraysEqual(
  a?: readonly SQLiteBindValue[],
  b?: readonly SQLiteBindValue[]
): boolean {
  if (a === b) return true;
  if (!a || !b) return !a && !b;
  if (a.length !== b.length) return false;
  for (let i = 0; i < a.length; i += 1) {
    const left = a[i];
    const right = b[i];
    if (left === right) continue;
    if (
      typeof left !== 'object' || left === null ||
      typeof right !== 'object' || right === null
    ) return false;
    const leftKeys = Object.keys(left);
    const rightKeys = Object.keys(right);
    if (
      leftKeys.length !== 2 || rightKeys.length !== 2 ||
      !leftKeys.includes('type') || !rightKeys.includes('type')
    ) return false;
    if (left.type === 'int64' && right.type === 'int64') {
      if (!leftKeys.includes('value') || !rightKeys.includes('value')) return false;
      if (typeof left.value !== 'string' || left.value !== right.value) return false;
    } else if (left.type === 'bytes' && right.type === 'bytes') {
      if (!leftKeys.includes('base64') || !rightKeys.includes('base64')) return false;
      if (typeof left.base64 !== 'string' || left.base64 !== right.base64) return false;
    } else {
      return false;
    }
  }
  return true;
}

function useStableArray<T extends SQLiteBindValue>(value?: readonly T[]): readonly T[] | undefined {
  const ref = useRef<readonly T[] | undefined>(value);
  if (!arraysEqual(ref.current, value)) {
    ref.current = value ? [...value] : value;
  }
  return ref.current;
}

export function useQuery(
  client: SynchroClient,
  sql: string,
  params?: SQLiteBindValue[],
  tables?: string[]
): UseQueryResult {
  const stableParams = useStableArray(params);
  const stableTables = useStableArray(tables) as readonly string[] | undefined;
  const queryKey = buildQueryKey(sql, stableParams, stableTables);

  const [snapshot, setSnapshot] = useState<QuerySnapshot>({
    client,
    key: queryKey,
    data: [],
    loading: true,
    error: null,
  });
  const operationGen = useRef(0);
  const [refreshTrigger, setRefreshTrigger] = useState(0);

  const refresh = useCallback(() => {
    setRefreshTrigger((prev) => prev + 1);
  }, []);

  useEffect(() => {
    const gen = ++operationGen.current;
    setSnapshot((prev) =>
      prev.client === client && prev.key === queryKey
        ? { ...prev, loading: true }
        : { client, key: queryKey, data: [], loading: true, error: null }
    );

    if (stableTables && stableTables.length > 0) {
      let disposed = false;
      let unsubscribe: AsyncUnsubscribe | null = null;
      client
        .watch(sql, stableParams, [...stableTables], (rows) => {
          if (disposed || operationGen.current !== gen) return;
          setSnapshot({
            client,
            key: queryKey,
            data: rows,
            loading: false,
            error: null,
          });
        })
        .then((remove) => {
          if (disposed || operationGen.current !== gen) {
            void remove().catch(() => {});
          } else {
            unsubscribe = remove;
          }
        })
        .catch((err: unknown) => {
          if (!disposed && operationGen.current === gen) {
            setSnapshot({
              client,
              key: queryKey,
              data: [],
              loading: false,
              error: mapNativeError(err),
            });
          }
        });
      return () => {
        disposed = true;
        if (unsubscribe) {
          void unsubscribe().catch(() => {});
        }
      };
    } else {
      let cancelled = false;
      client
        .query(sql, stableParams)
        .then((rows) => {
          if (!cancelled && operationGen.current === gen) {
            setSnapshot({
              client,
              key: queryKey,
              data: rows,
              loading: false,
              error: null,
            });
          }
        })
        .catch((err: unknown) => {
          if (!cancelled && operationGen.current === gen) {
            setSnapshot({
              client,
              key: queryKey,
              data: [],
              loading: false,
              error: mapNativeError(err),
            });
          }
        });
      return () => {
        cancelled = true;
      };
    }
  }, [client, sql, stableParams, stableTables, queryKey, refreshTrigger]);

  // Isolate render state immediately when client or query identity changes so
  // rows from a previous account or query never flash for a single frame.
  if (snapshot.client !== client || snapshot.key !== queryKey) {
    return { data: [], loading: true, error: null, refresh };
  }

  return {
    data: snapshot.data,
    loading: snapshot.loading,
    error: snapshot.error,
    refresh,
  };
}
