import { connect, type Connection, type Options, type Status } from "./connect.ts";

export interface StoreSnapshot<T> {
  readonly status: Status;
  readonly tables: { readonly [K in keyof T]: ReadonlyMap<string, T[K]> };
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

  let tables = empty();
  let snapshot = { status: { state: "connecting" } as Status, tables };
  const listeners = new Set<() => void>();
  const publish = (status: Status) => {
    snapshot = { status, tables };
    for (const listener of [...listeners]) {
      if (!listeners.has(listener)) continue; // removed by an earlier one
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
      let next = tables;
      for (const change of changes) {
        const { table, key } = change;
        if (change.op === "delete" && !next[table]!.has(key)) continue;
        if (next === tables) next = { ...tables };
        if (next[table] === tables[table]) next[table] = new Map(tables[table]);
        const rows = next[table]!;
        if (change.op === "delete") rows.delete(key);
        else rows.set(key, { ...rows.get(key), ...change.data });
      }
      if (next === tables) return;
      tables = next;
      publish(snapshot.status);
    },
    onStatus(status) {
      if (status.state === "stopped") tables = empty();
      publish(status);
    },
  });
  const { close } = connection;

  return Object.assign(connection, {
    subscribe(listener: () => void) {
      listeners.add(listener);
      return () => void listeners.delete(listener);
    },
    getSnapshot: () => snapshot as unknown as StoreSnapshot<T>,
    close() {
      listeners.clear();
      close();
    },
  });
}
