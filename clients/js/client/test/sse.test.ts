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

test("an abort, before or while reading, ends the sequence and releases the body", async () => {
  for (const early of [true, false]) {
    const abort = new AbortController();
    if (early) abort.abort();
    else setImmediate(() => abort.abort());
    let cancelled = false;
    const silent = new ReadableStream<Uint8Array>({ cancel: () => void (cancelled = true) });
    for await (const _ of readFrames(silent, abort.signal, () => {})) assert.fail();
    assert.ok(cancelled);
  }
});

test("onBytes is called once per chunk", async () => {
  let calls = 0;
  const chunks = [":\n", "\n:\n\n:", "\n\n"].map((text) => new TextEncoder().encode(text));
  for await (const _ of readFrames(body(chunks), new AbortController().signal, () => calls++));
  assert.equal(calls, 3);
});
