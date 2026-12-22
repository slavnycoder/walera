import { connect, type Connection, type Options, type Status } from "./connect.ts";

export interface StoreSnapshot<T> {
  status: Status;
  tables: { [K in keyof T]: ReadonlyMap<string, T[K]> };
}

export interface Store<T> extends Connection {
  /** Returns the function that unsubscribes. */
  subscribe(listener: () => void): () => void;
  /** The same object until something changes. */
  getSnapshot(): StoreSnapshot<T>;
}

/** A connection that keeps the rows. */
export function createStore<T extends { [K in keyof T]: object }>(options: Options<T>): Store<T> {
  type Tables = Record<string, Map<string, object>>;
  const empty = (): Tables => Object.fromEntries(Object.keys(options.tables).map((name) => [name, new Map()]));

  let status: Status = { state: "connecting" };
  let tables = empty();
  let snapshot = { status, tables };
  const listeners = new Set<() => void>();
  const publish = () => {
    snapshot = { status, tables };
    for (const listener of [...listeners]) {
      try {
        listener();
      } catch (error) {
        console.error("walera: listener failed", error);
      }
    }
  };

  const connection = connect<T>({
    ...options,
    onSnapshot(next) {
      tables = next as unknown as Tables; // published with the "live" that follows
    },
    onTx({ changes }) {
      if (changes.length === 0) return; // only tables that are not listed
      const next = { ...tables };
      for (const change of changes) {
        if (next[change.table] === tables[change.table]) next[change.table] = new Map(tables[change.table]);
        const rows = next[change.table]!;
        if (change.op === "delete") rows.delete(change.key);
        else rows.set(change.key, { ...rows.get(change.key), ...change.data });
      }
      tables = next;
      publish();
    },
    onStatus(next) {
      status = next;
      if (next.state === "stopped") tables = empty();
      publish();
    },
  });

  return {
    get status() {
      return status;
    },
    synced: connection.synced,
    refresh: connection.refresh,
    close: connection.close,
    subscribe(listener) {
      listeners.add(listener);
      return () => void listeners.delete(listener);
    },
    getSnapshot: () => snapshot as unknown as StoreSnapshot<T>,
  };
}
