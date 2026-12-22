import type { TestContext } from "node:test";

const encoder = new TextEncoder();

export interface Request {
  url: string;
  token: string | undefined;
  signal: AbortSignal;
  respond(status: number, contentType?: string): void;
  /** Answers 200 and starts the stream with Walera's prelude. */
  stream(): void;
  send(text: string): void;
  snapshot(data: unknown): void;
  tx(txId: number, ...changes: unknown[]): void;
  error(reason: string): void;
  end(): void;
  fail(): void;
}

/** A fetch whose answers the test controls. */
export function fakeServer() {
  const requests: Request[] = [];
  const fetch = ((url: string, init: RequestInit) =>
    new Promise<Response>((resolve, reject) => {
      let body!: ReadableStreamDefaultController<Uint8Array>;
      const signal = init.signal!;
      signal.addEventListener("abort", () => {
        reject(signal.reason);
        try {
          body?.error(signal.reason);
        } catch {}
      });
      const frame = (event: string, data: unknown) =>
        request.send(`event: ${event}\ndata: ${JSON.stringify(data)}\n\n`);
      const request: Request = {
        url,
        token: new Headers(init.headers).get("authorization") ?? undefined,
        signal,
        respond: (status, type) => resolve(new Response(null, { status, headers: type ? { "content-type": type } : {} })),
        stream() {
          resolve(
            new Response(new ReadableStream({ start: (controller) => void (body = controller) }), {
              headers: { "content-type": "text/event-stream" },
            }),
          );
          request.send("retry: 15000\n\n");
        },
        send: (text) => body.enqueue(encoder.encode(text)),
        snapshot: (data) => frame("initial_data", data),
        tx: (tx_id, ...changes) => frame("tx", { tx_id, commit_ts: "2026-12-22T10:00:00Z", changes }),
        error: (reason) => frame("error", { reason }),
        end: () => body.close(),
        fail: () => reject(new TypeError("fetch failed")),
      };
      requests.push(request);
    })) as unknown as typeof globalThis.fetch;
  return {
    fetch,
    requests,
    get last(): Request {
      return requests.at(-1)!;
    },
    /** Answers the latest request with a stream and its snapshot. */
    async live(data: unknown): Promise<void> {
      await settle();
      requests.at(-1)!.stream();
      requests.at(-1)!.snapshot(data);
      await settle();
    },
  };
}

/** Lets pending promises and streams run; mocked timers stay where they are. */
export async function settle(): Promise<void> {
  for (let i = 0; i < 10; i++) await new Promise((resolve) => setImmediate(resolve));
}

/** Mocked timers and Date; Math.random is 0.5. */
export function fakeTime(t: TestContext) {
  t.mock.timers.enable({ apis: ["setTimeout", "setInterval", "Date"], now: 1_000_000 });
  t.mock.method(Math, "random", () => 0.5);
  return async (ms: number) => {
    await settle();
    t.mock.timers.tick(ms);
    await settle();
  };
}
