import { createReader, type TableOptions } from "./rows.ts";
import { readFrames } from "./sse.ts";

export interface Status {
  state: "connecting" | "live" | "stale" | "stopped";
  /** Why the last stream or attempt ended: Walera's reason or one of the client's. */
  reason?: string;
  httpStatus?: number;
  error?: unknown;
}

export interface Options<T> {
  /** Walera's address, for example "https://live.example.com". */
  url: string;
  /** The root table. */
  table: keyof T & string;
  /** The root row's key exactly as PostgreSQL prints it, or "all" for the whole table. */
  pk: string | number | bigint;
  /** Every table of the screen. */
  tables: { [K in keyof T]: TableOptions<T[K]> };
  /** Called before every connection attempt. */
  token?: () => string | null | undefined | Promise<string | null | undefined>;
  /** For cookies, extra headers, or a platform without a streaming fetch. */
  fetch?: typeof fetch;
}

export type Change<T> = {
  [K in keyof T & string]:
    | { op: "insert" | "update"; table: K; key: string; data: Partial<T[K]> }
    | { op: "delete"; table: K; key: string };
}[keyof T & string];

export interface Tx<T> {
  txId: number;
  commitTs: string;
  changes: Change<T>[];
}

export interface ConnectOptions<T> extends Options<T> {
  /** Replaces everything received before. A returned promise delays the next frame, so it must not wait for synced(). */
  onSnapshot(tables: { [K in keyof T]: Map<string, T[K]> }): void | Promise<void>;
  /** One committed transaction. Merge `data` into the row, or create it. */
  onTx(tx: Tx<T>): void | Promise<void>;
  onStatus?(status: Status): void;
}

export interface Connection {
  readonly status: Status;
  /**
   * Resolves once the write is in the data: its transaction has arrived, or a
   * snapshot requested after this call has. Without an id it takes a snapshot.
   */
  synced(txId?: string | number | bigint | null): Promise<void>;
  /** Reconnects for a new snapshot; also restarts a stopped connection. */
  refresh(): void;
  close(): void;
}

/** How an attempt ended. */
interface End extends Omit<Status, "state"> {
  reason: string;
}

interface Waiter {
  txId?: number;
  after: number;
  timer?: ReturnType<typeof setTimeout>;
  resolve(): void;
  reject(error: Error): void;
}

const SILENCE_MS = 40_000; // Walera sends something every 15 s and may take 20 s to open
const STEADY_MS = 10_000;
const SPREAD_MS = 2_000; // after replication_gap every client comes back at once
const MAX_PAUSE_MS = 30_000;
const SYNC_TIMEOUT_MS = 5_000;
const SEEN_TX_IDS = 1_000;
const FINAL = [400, 401, 403, 404];

class HandlerError extends Error {}

/** Runs the application's code, so its errors can be told from network errors. */
async function app<R>(run: () => R): Promise<Awaited<R>> {
  try {
    return await run();
  } catch (error) {
    throw new HandlerError("walera: handler failed", { cause: error });
  }
}

function parseJSON(text: string): any {
  try {
    return JSON.parse(text);
  } catch {
    throw new Error("walera: a frame is not valid JSON"); // the original error quotes row data
  }
}

export function connect<T extends { [K in keyof T]: object }>(options: ConnectOptions<T>): Connection {
  const { table, pk } = options;
  if (pk == null || pk === "") throw new Error('walera: "pk" is empty; use "all" for the whole table');
  if (!Object.hasOwn(options.tables, table)) throw new Error(`walera: "tables" does not list the root table "${table}"`);
  const url = `${options.url.replace(/\/+$/, "")}/sse/v1/${table}/${encodeURIComponent(String(pk))}`;
  const request = options.fetch ?? fetch;
  const reader = createReader(options.tables);

  let status: Status = { state: "connecting" };
  let closed = false;
  let current: AbortController | undefined; // the attempt or stream in progress
  let attempts = 0;
  let loadedAt = 0; // when the current attempt delivered its snapshot
  let again = false; // refresh() was called while an attempt was under way
  let failures = 0;
  let pause: ReturnType<typeof setTimeout> | undefined;
  let handling: Promise<void> | undefined; // outlives its stream: handlers never overlap
  const seen = new Set<number>();
  const waiters = new Set<Waiter>();

  function setStatus(next: Status): void {
    status = next;
    app(() => options.onStatus?.(next)).catch((error) => console.error("walera: onStatus failed", error.cause));
  }

  function settle(done: (waiter: Waiter) => boolean, error?: Error): void {
    for (const waiter of [...waiters]) {
      if (!done(waiter)) continue;
      waiters.delete(waiter);
      clearTimeout(waiter.timer);
      if (error) waiter.reject(error);
      else waiter.resolve();
    }
  }

  async function open(): Promise<void> {
    if (closed || current) return; // onStatus called close() or refresh() while refresh() was reporting
    const abort = new AbortController();
    const aborted = new Promise<never>((_, reject) => {
      abort.signal.addEventListener("abort", () => reject(abort.signal.reason));
    });
    current = abort;
    attempts++;
    loadedAt = 0;
    again = false;
    let end: End;
    try {
      end = await Promise.race([aborted, stream(abort)]);
    } catch (error) {
      end = error instanceof HandlerError
        ? { reason: "handler_error", error: error.cause }
        : { reason: "connection_lost", error };
    }
    if (current !== abort) return; // replaced by refresh() or closed
    current = undefined;
    abort.abort();
    if (end.reason === "handler_error") console.error("walera: handler failed", end.error);

    if (end.reason === "no_snapshot" || FINAL.includes(end.httpStatus!)) {
      seen.clear(); // the application drops its data
      settle(() => true, new Error(`walera: stopped: ${end.reason}`));
      setStatus({ state: "stopped", ...end });
      if (again) refresh();
      return;
    }
    const steady = loadedAt > 0 && Date.now() - loadedAt >= STEADY_MS;
    if (steady || again) failures = 0;
    let delay = 0;
    if (!again) {
      delay = steady && end.reason !== "handler_error"
        ? Math.random() * SPREAD_MS
        : Math.min(MAX_PAUSE_MS, 1000 * 2 ** failures++) * (0.5 + Math.random() / 2);
    }
    pause = setTimeout(open, delay);
    setStatus({ state: loadedAt > 0 || status.state === "stale" ? "stale" : "connecting", ...end });
  }

  /** May still be waiting for the application after an abort, so it checks after every await. */
  async function stream(abort: AbortController): Promise<End> {
    const { signal } = abort;
    const attempt = attempts;
    const check = () => {
      if (signal.aborted) throw signal.reason;
    };
    let watchdog: ReturnType<typeof setTimeout> | undefined;
    const alive = () => {
      clearTimeout(watchdog);
      watchdog = setTimeout(() => abort.abort(new Error("walera: no data for 40 s")), SILENCE_MS);
    };
    signal.addEventListener("abort", () => clearTimeout(watchdog));
    const getToken = () => {
      check();
      return app(() => options.token?.());
    };
    const send = (token: string | null | undefined) => {
      check();
      alive();
      const headers: Record<string, string> = { Accept: "text/event-stream" };
      if (token) headers["Authorization"] = `Bearer ${token}`;
      try {
        new Headers(headers);
      } catch {
        throw new Error("walera: the token is not a valid header value"); // the original error quotes it
      }
      return request(url, { headers, signal, cache: "no-store" });
    };
    const handle = async (run: () => void | Promise<void>) => {
      await handling;
      check();
      const result = app(run);
      handling = result.catch(() => {});
      await result;
    };

    alive();
    const token = await getToken();
    let response = await send(token);
    if (response.status === 401 && options.token) {
      response.body?.cancel().catch(() => {});
      const fresh = await getToken();
      if (fresh !== token) response = await send(fresh);
    }
    // A wrong url often finds a web page, which is a 200 too.
    if (response.status !== 200 || !response.headers.get("content-type")?.startsWith("text/event-stream")) {
      return { reason: "http_error", httpStatus: response.status };
    }
    if (!response.body) throw new Error("walera: this fetch cannot stream; pass one that can as options.fetch");

    for await (const frame of readFrames(response.body, signal, alive)) {
      const data = frame && parseJSON(frame.data);
      if (frame?.event === "error") return { reason: data.reason };
      if (frame?.event === "shutdown") return { reason: "shutdown" };
      if (frame?.event === "initial_data") {
        await handle(() => options.onSnapshot(reader.snapshot(data) as never));
        check();
        loadedAt = Date.now();
        settle((waiter) => waiter.after < attempt);
        setStatus({ state: "live" });
        if (again) return { reason: "refresh" };
      } else if (loadedAt === 0) {
        return { reason: "no_snapshot" };
      } else if (frame?.event === "tx") {
        await handle(() =>
          options.onTx({ txId: data.tx_id, commitTs: data.commit_ts, changes: reader.changes(data.changes) as Change<T>[] }),
        );
        check();
        seen.add(data.tx_id);
        if (seen.size > SEEN_TX_IDS) seen.delete(seen.values().next().value!);
        settle((waiter) => waiter.txId === data.tx_id);
      }
    }
    return { reason: "connection_lost", error: signal.reason };
  }

  function refresh(): void {
    if (closed) return;
    if (current && loadedAt === 0) {
      again = true;
      return;
    }
    const old = current;
    current = undefined;
    old?.abort();
    clearTimeout(pause);
    failures = 0;
    if (status.state === "live") setStatus({ state: "stale", reason: "refresh" });
    else if (status.state === "stopped") setStatus({ state: "connecting" });
    void open();
  }

  async function synced(txId?: string | number | bigint | null): Promise<void> {
    // pg_current_xact_id() is 64-bit; frames carry the low 32 bits.
    const id = txId == null ? undefined : Number(BigInt.asUintN(32, BigInt(txId)));
    if (closed || status.state === "stopped") throw new Error("walera: the connection is not running");
    if (id !== undefined && seen.has(id)) return;
    return new Promise((resolve, reject) => {
      const waiter: Waiter = { txId: id, after: attempts, resolve, reject };
      waiters.add(waiter);
      if (id === undefined) return refresh();
      waiter.timer = setTimeout(() => {
        // Otherwise a later attempt is already under way or scheduled.
        if (attempts === waiter.after && current) refresh();
      }, SYNC_TIMEOUT_MS);
    });
  }

  function close(): void {
    closed = true;
    const old = current;
    current = undefined;
    old?.abort();
    clearTimeout(pause);
    settle(() => true, new Error("walera: the connection was closed"));
  }

  void open();
  return {
    get status() {
      return status;
    },
    synced,
    refresh,
    close,
  };
}
