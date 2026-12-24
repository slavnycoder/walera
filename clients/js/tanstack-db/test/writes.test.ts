import assert from "node:assert/strict";
import { test, type TestContext } from "node:test";
import { createOptimisticAction } from "@tanstack/db";
import { fakeTime, live, milk, order, plain, put, refuse, settle, setup, show } from "./helpers.ts";

/** A screen whose API call the test finishes. */
async function screen(t: TestContext) {
  const base = await live(t);
  const { source, orders, items } = base;
  let respond!: (txId?: string) => void;
  let fail!: (error: Error) => void;
  const reply = new Promise<string | undefined>((resolve, reject) => {
    respond = resolve;
    fail = reject;
  });
  const addItem = createOptimisticAction<string>({
    onMutate: (title) => {
      items.insert({ id: -1, order_id: 1, title });
      orders.update(1, (draft) => void draft.count++);
    },
    mutationFn: async () => source.synced(await reply),
  });
  return { ...base, addItem, respond, fail };
}

const eggs = { id: 8, order_id: 1, title: "Eggs" };

test("the temporary row gives way to the real one in one step", async (t) => {
  const { server, items, orders, addItem, respond } = await screen(t);
  const seen: string[] = [];
  items.subscribeChanges(() => seen.push([...items.keys()].sort().join()));
  const action = addItem("Eggs");
  assert.deepEqual([...items.keys()].sort(), [-1, 7]);
  server.last.tx(5, put("insert", "items", eggs), put("update", "orders", { ...order, count: 2 }));
  await settle();
  respond("4294967301"); // 2^32 + 5: a frame carries the low 32 bits
  await action.when("settled");
  assert.deepEqual(plain(items), [milk, eggs]);
  assert.deepEqual(plain(orders), [{ ...order, count: 2 }]);
  assert.deepEqual([...new Set(seen)], ["-1,7", "7,8"]);
});

test("without an id the write waits for a new snapshot", async (t) => {
  const { server, items, addItem, respond } = await screen(t);
  const action = addItem("Eggs");
  respond();
  await settle();
  assert.deepEqual([...items.keys()].sort(), [-1, 7]);
  await server.live({ orders: [{ ...order, count: 2 }], items: [milk, eggs] });
  await action.when("settled");
  assert.deepEqual(plain(items), [milk, eggs]);
});

test("a row created with its final key is there once", async (t) => {
  const { server, source, items } = await screen(t);
  const create = createOptimisticAction<void>({
    onMutate: () => void items.insert(eggs),
    mutationFn: () => source.synced("5"),
  });
  const action = create();
  server.last.tx(5, put("insert", "items", { ...eggs, title: "Eggs, 10" }));
  await action.when("settled");
  assert.deepEqual(plain(items), [milk, { ...eggs, title: "Eggs, 10" }]);
});

test("changes and snapshots that arrive during a write survive its failure", async (t) => {
  const { server, source, items, orders, addItem, fail } = await screen(t);
  const action = addItem("Eggs");
  server.last.tx(1, put("update", "items", { ...milk, title: "Oat milk" }));
  void source.synced();
  await server.live({ orders: [{ ...order, count: 5 }], items: [{ ...milk, title: "Soy milk" }] });
  server.last.tx(2, put("insert", "items", eggs));
  await settle();
  fail(new Error("409"));
  await assert.rejects(action.when("settled"), /409/);
  assert.deepEqual(plain(items), [{ ...milk, title: "Soy milk" }, eggs]);
  assert.deepEqual(plain(orders), [{ ...order, count: 5 }]);
});

test("a failed write is rolled back", async (t) => {
  const { items, orders, addItem, fail } = await screen(t);
  const action = addItem("Eggs");
  fail(new Error("409"));
  await assert.rejects(action.when("settled"), /409/);
  assert.deepEqual(plain(items), [milk]);
  assert.deepEqual(plain(orders), [order]);
});

/** Writes to `items` whose API calls the test finishes, in the order they were made. */
async function overlapping(t: TestContext) {
  const base = await live(t);
  const { source, items } = base;
  const replies: Array<{ respond(txId: string): void; fail(error: Error): void }> = [];
  const add = createOptimisticAction<{ id: number; title: string }>({
    onMutate: (row) => void items.insert({ ...row, order_id: 1 }),
    mutationFn: async () =>
      source.synced(await new Promise<string>((respond, fail) => void replies.push({ respond, fail }))),
  });
  return { ...base, add, replies, titles: () => plain(items).map((row) => (row as { title: string }).title).sort() };
}

const timers = () => new Promise((resolve) => setTimeout(resolve, 5));
const a = { id: 8, order_id: 1, title: "A" };
const b = { id: 9, order_id: 1, title: "B" };

test("a saved row stays while another write is pending", async (t) => {
  const { server, items, add, replies, titles } = await overlapping(t);
  const first = add({ id: -1, title: "A" });
  const second = add({ id: -2, title: "B" });
  server.last.tx(5, put("insert", "items", a));
  await settle();
  replies[0]!.respond("5");
  await first.when("settled");
  await timers();
  assert.deepEqual(titles(), ["A", "B", "Milk"]);
  server.last.tx(6, put("insert", "items", b));
  await settle();
  replies[1]!.respond("6");
  await second.when("settled");
  await timers();
  assert.deepEqual(plain(items), [milk, a, b]);
});

test("a saved row stays when the other write fails", async (t) => {
  const { server, items, add, replies, titles } = await overlapping(t);
  const first = add({ id: -1, title: "A" });
  const second = add({ id: -2, title: "B" });
  server.last.tx(5, put("insert", "items", a));
  await settle();
  replies[0]!.respond("5");
  await first.when("settled");
  await timers();
  assert.deepEqual(titles(), ["A", "B", "Milk"]);
  replies[1]!.fail(new Error("409"));
  await assert.rejects(second.when("settled"), /409/);
  await timers();
  assert.deepEqual(plain(items), [milk, a]);
});

test("a cleanup right after synced() leaves nothing behind", async (t) => {
  const { server, source, orders, items, add, replies } = await overlapping(t);
  const logged = t.mock.method(console, "error", () => {});
  const pending = add({ id: -2, title: "B" });
  server.last.tx(5, put("insert", "items", a));
  await settle();
  await source.synced("5"); // the change is held, and the timer has not run
  await Promise.all([orders.cleanup(), items.cleanup()]);
  await timers();
  assert.equal(items.size, 0);
  assert.ok(server.requests.every((request) => request.signal.aborted));
  replies[0]!.respond("6");
  await pending.when("settled");
  await timers();
  assert.equal(server.requests.length, 1);
  assert.equal(logged.mock.callCount(), 0);
});

test("a saved write does not fail when the client stops", async (t) => {
  const tick = fakeTime(t);
  const { server, items, addItem, respond } = await screen(t);
  const action = addItem("Eggs");
  respond("5");
  await refuse(server, tick);
  await action.when("settled");
  assert.equal(items.size, 0);
});

test("synced() has nothing to wait for without a connection", async (t) => {
  const { source, orders, items, server } = setup(t);
  await source.synced("5");
  show(items);
  await server.live({ items: [] });
  const waiting = source.synced("5");
  await Promise.all([orders.cleanup(), items.cleanup()]);
  await waiting;
});

test("a malformed id is an error", async (t) => {
  await assert.rejects(setup(t).source.synced("abc"), SyntaxError);
});
