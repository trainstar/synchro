import { useState, useEffect } from 'react';
import type { SynchroClient } from '../SynchroClient';

export function usePendingChanges(
  client: SynchroClient,
  pollInterval = 2000
): number {
  const [snapshot, setSnapshot] = useState<{
    client: SynchroClient;
    count: number;
  }>({ client, count: 0 });

  useEffect(() => {
    let active = true;
    let requestSeq = 0;
    let latestAppliedSeq = 0;
    setSnapshot((prev) => (prev.client === client ? prev : { client, count: 0 }));

    const poll = async () => {
      const seq = ++requestSeq;
      try {
        const c = await client.pendingChangeCount();
        if (active && seq > latestAppliedSeq) {
          latestAppliedSeq = seq;
          setSnapshot({ client, count: c });
        }
      } catch {
        // ignore poll errors
      }
    };

    void poll();
    const interval = pollInterval > 0 ? setInterval(() => { void poll(); }, pollInterval) : null;

    return () => {
      active = false;
      if (interval !== null) clearInterval(interval);
    };
  }, [client, pollInterval]);

  if (snapshot.client !== client) return 0;
  return snapshot.count;
}
