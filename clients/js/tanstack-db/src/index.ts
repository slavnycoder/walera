import type { CollectionConfig } from "@tanstack/db";
import { connect, type Connection, type Options, type Status } from "@walera/client";

export interface SourceOptions<T> extends Options<T> {
  /** Every change of the connection's state. */
  onStatus?(status: Status): void;
}

export interface Source<T> {
  /** The options of one table's collection, for `createCollection`. */
  options<K extends keyof T & string>(table: K): CollectionConfig<T[K] & object, Key>;
}

type Key = string | number;
type Row = Record<string, unknown>;
type SyncParams = Parameters<CollectionConfig<Row, Key>["sync"]["sync"]>[0];
type Message = Parameters<SyncParams["write"]>[0];

/** One collection between the start of its sync and its cleanup. */
interface Run {
  table: string;
  params: SyncParams;
}

/** `commit` and `markReady` rethrow what the application's listeners throw, after doing their work. */
function guard(call: () => void): void {
  try {
    call();
  } catch (error) {
    console.error("walera: a listener of a collection failed", error);
  }
}

/** Throws only for a row the collection does not take; it then keeps what it had. */
function deliver({ params }: Run, messages: Message[], snapshot: boolean): void {
  params.begin({ snapshot });
  try {
    for (const message of messages) params.write(message);
  } catch (error) {
    const cancel = new AbortController(); // not AbortSignal.abort(): old React Native does not have it
    cancel.abort();
    guard(() => params.commit(cancel.signal));
    throw error;
  }
  guard(() => params.commit());
  if (snapshot) guard(() => params.markReady());
}

/** One Walera connection that feeds a collection per table. */
export function createSource<T extends { [K in keyof T]: object }>(options: SourceOptions<T>): Source<T> {
  const runs = new Set<Run>();
  let connection: Connection | undefined;
  let rows: Record<string, Map<string, Row>> | undefined; // by the key as text; set by the first snapshot

  const keyColumn = (table: string): string => options.tables[table as keyof T].key ?? "id";

  const inserts = (table: string): Message[] =>
    [...rows![table]!.values()].map((value) => ({ type: "insert", value }));

  /** A bad row fails the stream, but only after the other collections have theirs. */
  function deliverAll(messagesOf: (table: string) => Message[] | undefined, snapshot: boolean): void {
    let failure: unknown;
    for (const run of [...runs]) {
      const messages = messagesOf(run.table);
      if (!messages) continue;
      try {
        deliver(run, messages, snapshot);
      } catch (error) {
        failure ??= error;
      }
    }
    if (failure) throw failure;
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

  function close(): void {
    connection?.close();
    connection = undefined;
    rows = undefined;
  }

  function open(): void {
    connection = connect<T>({
      ...options,
      onSnapshot(tables) {
        rows = tables as unknown as typeof rows;
        deliverAll(inserts, true);
      },
      onTx({ changes }) {
        const messages = new Map<string, Message[]>();
        for (const change of changes) {
          const message = apply(change.table, change.key, change.op === "delete" ? undefined : (change.data as Row));
          if (!message) continue;
          if (!messages.has(change.table)) messages.set(change.table, []);
          messages.get(change.table)!.push(message);
        }
        deliverAll((table) => messages.get(table), false);
      },
    });
  }

  function start(run: Run): () => void {
    if (!connection) open();
    if (rows) deliver(run, inserts(run.table), true);
    runs.add(run); // last: a start that throws gets no cleanup
    return () => {
      runs.delete(run);
      // Not at once: reload() cleans up and starts again.
      queueMicrotask(() => {
        if (runs.size === 0) close();
      });
    };
  }

  return {
    options<K extends keyof T & string>(table: K) {
      if (!Object.hasOwn(options.tables, table)) throw new Error(`walera: "tables" does not list "${table}"`);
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
        gcTime: 1_000, // TanStack DB's five minutes would hold a user's 10 streams after ten pages
        sync: { rowUpdateMode: "full", sync: (params) => start({ table, params }) },
      };
      return config as unknown as CollectionConfig<T[K] & object, Key>;
    },
  };
}
