import assert from "node:assert/strict";
import { test, type TestContext } from "node:test";
import { createOptimisticAction } from "@tanstack/db";
import { fakeTime, milk, order, plain, put, settle, setup, show } from "./helpers.ts";

/** A screen whose API call the test finishes. */
async function screen(t: TestContext) {
  const base = setup(t);
  const { server, source, orders, items } = base;
  let respond!: (txId: string | undefined) => void;
  let refuse!: (error: Error) => void;
  const addItem = createOptimisticAction<string>({
    onMutate: (title) => {
      items.insert({ id: -1, order_id: 1, title });
      orders.update(1, (draft) => void draft.count++);
    },
    mutationFn: async () => {
      const txId = await new Promise<string | undefined>((resolve, reject) => {
        respond = resolve;
        refuse = reject;
      });
      await source.synced(txId);
    },
  });
  show(orders);
  show(items);
  await server.live({ orders: [order], items: [milk] });
  return { ...base, addItem, respond: (txId?: string) => respond(txId), refuse: (error: Error) => refuse(error) };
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
  const { server, source, items, orders, addItem, refuse } = await screen(t);
  const action = addItem("Eggs");
  server.last.tx(1, put("update", "items", { ...milk, title: "Oat milk" }));
  void source.synced();
  await server.live({ orders: [{ ...order, count: 5 }], items: [{ ...milk, title: "Soy milk" }] });
  server.last.tx(2, put("insert", "items", eggs));
  await settle();
  refuse(new Error("409"));
  await assert.rejects(action.when("settled"), /409/);
  assert.deepEqual(plain(items), [{ ...milk, title: "Soy milk" }, eggs]);
  assert.deepEqual(plain(orders), [{ ...order, count: 5 }]);
});

test("a failed write is rolled back", async (t) => {
  const { items, orders, addItem, refuse } = await screen(t);
  const action = addItem("Eggs");
  refuse(new Error("409"));
  await assert.rejects(action.when("settled"), /409/);
  assert.deepEqual(plain(items), [milk]);
  assert.deepEqual(plain(orders), [order]);
});

test("a saved write does not fail when the client stops", async (t) => {
  const tick = fakeTime(t);
  const { server, items, addItem, respond } = await screen(t);
  const action = addItem("Eggs");
  respond("5");
  server.last.error("grants_changed");
  await tick(2_000);
  server.last.respond(403);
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
