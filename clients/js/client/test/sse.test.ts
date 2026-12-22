import assert from "node:assert/strict";
import { test } from "node:test";
import { type Frame, readFrames } from "../src/sse.ts";

function body(chunks: Uint8Array[]): ReadableStream<Uint8Array> {
  return new ReadableStream({
    pull(controller) {
      const chunk = chunks.shift();
      if (chunk) controller.enqueue(chunk);
      else controller.close();
    },
  });
}

async function collect(chunks: Uint8Array[]): Promise<(Frame | null)[]> {
  const frames: (Frame | null)[] = [];
  for await (const frame of readFrames(body(chunks), new AbortController().signal, () => {})) frames.push(frame);
  return frames;
}

const wire = new TextEncoder().encode(
  'retry: 15000\n\nevent: initial_data\ndata: {"a":"жук 🐞"}\n\n:\n\nevent: tx\nid: 7\ndata: {"tx_id":7}\n\nevent: tx\ndata: cut',
);
const want = [{ event: "initial_data", data: '{"a":"жук 🐞"}' }, null, { event: "tx", data: '{"tx_id":7}' }];

test("frames survive a cut at any byte; an unfinished frame is dropped", async () => {
  for (let at = 0; at <= wire.length; at++) {
    assert.deepEqual(await collect([wire.slice(0, at), wire.slice(at)]), want, `cut at ${at}`);
  }
  assert.deepEqual(await collect([...wire].map((byte) => Uint8Array.of(byte))), want);
});

test("a 10 MiB frame in small chunks is joined in linear time", async () => {
  const chunk = new Uint8Array(1024).fill(120);
  const encode = (text: string) => new TextEncoder().encode(text);
  const started = performance.now();
  const frames = await collect([encode("event: tx\ndata: "), ...Array(10 * 1024).fill(chunk), encode("\n\n")]);
  assert.equal(frames[0]?.data.length, 10 * 1024 * 1024);
  assert.ok(performance.now() - started < 5_000);
});

test("abort ends the sequence, also between frames of one chunk", async () => {
  const abort = new AbortController();
  const got: unknown[] = [];
  const open = new ReadableStream<Uint8Array>({ start: (c) => c.enqueue(new TextEncoder().encode(":\n\n:\n\n")) });
  for await (const frame of readFrames(open, abort.signal, () => {})) {
    got.push(frame);
    abort.abort();
  }
  assert.equal(got.length, 1);

  const silent = new AbortController();
  setTimeout(() => silent.abort(), 10);
  for await (const _ of readFrames(new ReadableStream(), silent.signal, () => {})) assert.fail();
});

test("nothing is yielded once the signal is aborted", async () => {
  for await (const _ of readFrames(new ReadableStream(), AbortSignal.abort(), () => {})) assert.fail();

  const abort = new AbortController();
  const late = new ReadableStream<Uint8Array>({
    pull(controller) {
      controller.enqueue(new TextEncoder().encode(":\n\n")); // resolves the pending read
      abort.abort();
    },
  });
  for await (const _ of readFrames(late, abort.signal, () => {})) assert.fail();
});

test("leaving the loop early releases the body", async () => {
  let cancelled = false;
  const open = new ReadableStream<Uint8Array>({
    start: (c) => c.enqueue(new TextEncoder().encode(":\n\n")),
    cancel: () => void (cancelled = true),
  });
  for await (const _ of readFrames(open, new AbortController().signal, () => {})) break;
  assert.ok(cancelled);
});

test("onBytes is called once per chunk", async () => {
  let calls = 0;
  const chunks = [":\n", "\n:\n\n:", "\n\n"].map((text) => new TextEncoder().encode(text));
  for await (const _ of readFrames(body(chunks), new AbortController().signal, () => calls++));
  assert.equal(calls, 3);
});
