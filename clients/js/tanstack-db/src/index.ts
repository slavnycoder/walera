import type { CollectionConfig } from "@tanstack/db";
import { connect, type Connection, type Options, type Status } from "@walera/client";

export interface SourceOptions<T> extends Options<T> {
  /** Every change of the connection's state, after the collections have it. */
  onStatus?(status: Status): void;
}

export interface Source<T> {
  /** The options of one table's collection, for `createCollection`. */
  options<K extends keyof T & string>(table: K): CollectionConfig<T[K] & object, Key>;
  /**
   * Resolves once the write is in the collections, or when there is nothing
   * left to wait for: the write itself has succeeded. Without an id it takes a
   * snapshot.
   */
  synced(txId?: string | number | bigint | null): Promise<void>;
}

type Key = string | number;
type Row = Record<string, unknown>;
type SyncParams = Parameters<CollectionConfig<Row, Key>["sync"]["sync"]>[0];
type Message = Parameters<SyncParams["write"]>[0];

/** One collection between the start of its sync and its cleanup. */
interface Run {
  table: string;
  params: SyncParams;
  filled?: boolean; // took a snapshot
  held?: Promise<void>; // the last commit, while its rows are not visible
}

/** `commit` and `markReady` rethrow what the application's code throws: a listener, or `compare` while rows are applied. */
function guard(call: () => void): void {
  try {
    call();
  } catch (error) {
    console.error("walera: a collection or its listener failed", error);
  }
}

/** Throws only for a row the collection does not take; it then keeps what it had. */
function deliver(run: Run, messages: Message[], snapshot: boolean): void {
  const { params } = run;
  params.begin({ snapshot });
  try {
    for (const message of messages) params.write(message);
  } catch (error) {
    const cancel = new AbortController(); // not AbortSignal.abort(): old React Native does not have it
    cancel.abort();
    guard(() => params.commit(cancel.signal));
    throw error;
  }
  guard(() => {
    const receipt = params.commit();
    run.held = receipt === true ? undefined : receipt;
    const seen = () => {
      if (run.held === receipt) run.held = undefined;
    };
    if (receipt !== true) receipt.then(seen, seen);
  });
  if (!snapshot) return;
  run.filled = true;
  guard(() => params.markReady());
}

/** One Walera connection that feeds a collection per table. */
export function createSource<T extends { [K in keyof T]: object }>(options: SourceOptions<T>): Source<T> {
  if (!Array.isArray(options.tables)) throw new Error('walera: "tables" must be a list of table names');
  if (!options.tables.includes(options.table)) throw new Error(`walera: "tables" does not list the root table "${options.table}"`);
  const untyped = options as unknown as SourceOptions<Record<string, Row>>;
  const runs = new Set<Run>();
  let connection: Connection | undefined;
  let rows: Record<string, Map<string, Row>> | undefined; // by the key as text; set by the first snapshot
  let outage: Error | undefined;

  const keyColumns = new Map(Object.entries(untyped.key ?? {})); // not the object: a table may be called "constructor"
  const keyColumn = (table: string): string => keyColumns.get(table) ?? "id";

  const inserts = (table: string): Message[] =>
    [...rows![table]!.values()].map((value) => ({ type: "insert", value }));

  /** A bad row fails the stream, but only after the other collections have theirs. */
  function deliverAll(messagesOf: (table: string) => Message[] | undefined, snapshot: boolean): void {
    const errors: unknown[] = [];
    for (const run of [...runs]) {
      const messages = messagesOf(run.table);
      if (!messages) continue;
      try {
        deliver(run, messages, snapshot);
      } catch (error) {
        errors.push(error);
      }
    }
    if (errors.length > 0) throw errors[0];
  }

  /** Applies a change to `rows`; returns what a collection has to do. */
  function apply(table: string, key: string, data: Row | undefined): Message | undefined {
    const known = rows![table]!;
    const old = known.get(key);
    const column = keyColumn(table);
    if (!data) {
      known.delete(key);
      return old && { type: "delete", value: old };
    }
    const value = { ...old, ...data };
    if (old) value[column] = old[column]; // a bigint is a number in many snapshots, text in changes
    known.set(key, value);
    return { type: old ? "update" : "insert", value };
  }

  /** Clears what the user may no longer see, then fails every collection. */
  function stop(error: Error): void {
    const stopped = [...runs];
    rows = outage = undefined;
    // All are cleared before the first fails: its listener may reload(), which ends these runs.
    for (const run of stopped) {
      if (run.filled) deliver(run, [], true); // an empty snapshot would complete a reload under way
    }
    for (const { params } of stopped) params.fail(error);
  }

  function open(): void {
    connection = connect<Record<string, Row>>({
      ...untyped,
      onSnapshot(tables) {
        rows = tables;
        deliverAll(inserts, true);
      },
      onTx({ changes }) {
        const messages: Record<string, Message[]> = Object.create(null); // not {}: a table may be called "constructor"
        for (const change of changes) {
          const message = apply(change.table, change.key, change.op === "delete" ? undefined : change.data);
          if (message) (messages[change.table] ??= []).push(message);
        }
        deliverAll((table) => messages[table], false);
      },
      onStatus(status) {
        const { state, reason } = status;
        if (state === "live") {
          outage = undefined;
          for (const { params } of [...runs]) params.reportHealthy();
        } else if (state === "stale" && reason !== "refresh") {
          // One error per outage: TanStack DB lists every distinct one.
          outage ??= new Error(`walera: ${reason}`, { cause: status });
          for (const { params } of [...runs]) params.reportError(outage);
        } else if (state === "stopped") {
          stop(new Error(`walera: stopped: ${reason}`, { cause: status }));
        } else if (state === "connecting" && !reason) {
          // Restarted after a stop: only a reload takes a collection out of its failure.
          for (const { params } of [...runs]) params.collection.reload().catch(() => {}); // the collection has the error
        }
        return options.onStatus?.(status); // returned: the client logs a rejection
      },
    });
  }

  function start(run: Run): () => void {
    if (!connection) open();
    else if (connection.status.state === "stopped") connection.refresh();
    if (rows) deliver(run, inserts(run.table), true);
    if (outage) run.params.reportError(outage);
    runs.add(run); // last: a start that throws gets no cleanup
    return () => {
      runs.delete(run);
      // Not at once: reload() cleans up and starts again.
      queueMicrotask(() => {
        if (runs.size > 0) return;
        connection?.close();
        connection = rows = outage = undefined;
      });
    };
  }

  return {
    options<K extends keyof T & string>(table: K) {
      if (!options.tables.includes(table)) throw new Error(`walera: "tables" does not list "${table}"`);
      // No id: two sources of one root would share it, and useLiveQuery refuses that.
      const config: CollectionConfig<Row, Key> = {
        getKey(row) {
          const key = row[keyColumn(table)];
          // TanStack DB checks too, but its error quotes the row.
          if ((typeof key !== "string" && typeof key !== "number") || Number.isNaN(key)) {
            throw new Error(`walera: a key of "${table}" must be a string or a number after "parse"`);
          }
          return key;
        },
        gcTime: 1_000, // TanStack DB's five minutes would hold a stream for every page visited
        sync: { rowUpdateMode: "full", sync: (params) => start({ table, params }) },
      };
      return config as unknown as CollectionConfig<T[K] & object, Key>;
    },

    async synced(txId) {
      if (txId != null) BigInt(txId); // a malformed id is the caller's bug: throw
      // Rejecting would roll a saved write back on the screen.
      await connection?.synced(txId).catch(() => {});
      // While another write to a collection is pending, TanStack DB holds back every
      // change but a snapshot. The row just saved would be gone from the screen until then.
      setTimeout(() => {
        for (const run of [...runs]) {
          if (run.held && rows) guard(() => deliver(run, inserts(run.table), true));
        }
      });
    },
  };
}
