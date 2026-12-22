import assert from "node:assert/strict";
import { type TestContext, test } from "node:test";
import { createStore } from "../src/index.ts";
import { fakeServer, fakeTime, settle } from "./helpers.ts";

interface Tables {
  orders: { id: number; title: string; note?: string };
  items: { id: number; price: number };
}

async function setup(t: TestContext) {
  const tick = fakeTime(t);
  const server = fakeServer();
  const store = createStore<Tables>({
    url: "http://walera",
    table: "orders",
    pk: 42,
    tables: { orders: {}, items: { parse: { price: Number } } },
    fetch: server.fetch,
  });
  t.after(() => store.close());
  await settle();
  return { store, server, tick };
}

test("tables exist before the first snapshot", async (t) => {
  const { store } = await setup(t);
  assert.deepEqual(store.getSnapshot().status, { state: "connecting" });
  assert.equal(store.getSnapshot().tables.items.size, 0);
  assert.equal(store.getSnapshot(), store.getSnapshot());
});

test("one notification per transaction; untouched tables and rows keep their identity", async (t) => {
  const { store, server } = await setup(t);
  server.last.stream();
  server.last.snapshot({ orders: [{ id: 42, title: "a", note: "n" }], items: [{ id: 1, price: "1" }, { id: 2, price: "2" }] });
  await settle();
  const before = store.getSnapshot();
  let calls = 0;
  const unsubscribe = store.subscribe(() => calls++);
  server.last.tx(
    7,
    { op: "update", table: "items", pk: "1", data: { id: 1, price: "10" } },
    { op: "insert", table: "items", pk: "3", data: { id: 3, price: "3" } },
    { op: "delete", table: "items", pk: "9" },
  );
  await settle();
  const after = store.getSnapshot();
  assert.equal(calls, 1);
  assert.deepEqual([...after.tables.items.values()].map((r) => r.price), [10, 2, 3]);
  assert.equal(before.tables.items.get("1")!.price, 1);
  assert.equal(after.tables.orders, before.tables.orders);
  assert.equal(after.tables.items.get("2"), before.tables.items.get("2"));

  // A column that did not change is absent from the change and stays.
  server.last.tx(8, { op: "update", table: "orders", pk: "42", data: { id: 42, title: "b" } });
  await settle();
  assert.deepEqual(store.getSnapshot().tables.orders.get("42"), { id: 42, title: "b", note: "n" });

  unsubscribe();
  server.last.tx(9, { op: "delete", table: "items", pk: "1" });
  await settle();
  assert.equal(calls, 2);
  assert.equal(store.getSnapshot().tables.items.has("1"), false);
});

test("rows stay while stale, are replaced by the next snapshot and cleared when stopped", async (t) => {
  const { store, server, tick } = await setup(t);
  server.last.stream();
  server.last.snapshot({ orders: [{ id: 42, title: "a" }], items: [{ id: 1, price: "1" }] });
  await settle();
  server.last.error("replication_gap");
  await settle();
  assert.equal(store.status.state, "stale");
  assert.equal(store.getSnapshot().tables.items.size, 1);
  await tick(1_000);
  server.last.stream();
  server.last.snapshot({ orders: [{ id: 42, title: "b" }] });
  await settle();
  assert.equal(store.getSnapshot().status.state, "live");
  assert.equal(store.getSnapshot().tables.items.size, 0);
  server.last.error("auth_revoked");
  await tick(2_000);
  server.last.respond(403);
  await settle();
  assert.equal(store.getSnapshot().status.state, "stopped");
  assert.equal(store.getSnapshot().tables.orders.size, 0);
});

test("methods work without their object", async (t) => {
  const { store, server } = await setup(t);
  const { subscribe, getSnapshot, refresh, synced, close } = store;
  subscribe(() => {})();
  getSnapshot();
  refresh();
  server.last.stream();
  server.last.snapshot({ orders: [] });
  await settle();
  synced().catch(() => {});
  close();
});

test("the first snapshot is one notification: no rows while still connecting", async (t) => {
  const { store, server } = await setup(t);
  const seen: string[] = [];
  store.subscribe(() => seen.push(`${store.getSnapshot().status.state} ${store.getSnapshot().tables.orders.size}`));
  server.last.stream();
  server.last.snapshot({ orders: [{ id: 42, title: "a" }] });
  await settle();
  assert.deepEqual(seen, ["live 1"]);
});

test("a listener that throws harms neither the stream nor the other listeners", async (t) => {
  const { store, server } = await setup(t);
  const log = t.mock.method(console, "error", () => {});
  const failure = new Error("boom");
  let calls = 0;
  store.subscribe(() => {
    throw failure;
  });
  store.subscribe(() => calls++);
  server.last.stream();
  server.last.snapshot({ orders: [{ id: 42, title: "a" }] });
  await settle();
  server.last.tx(7, { op: "update", table: "orders", pk: "42", data: { title: "b" } });
  await settle();
  assert.equal(store.status.state, "live");
  assert.equal(store.getSnapshot().tables.orders.get("42")!.title, "b");
  assert.equal(calls, 2);
  assert.deepEqual(log.mock.calls.map((call) => call.arguments), [
    ["walera: listener failed", failure],
    ["walera: listener failed", failure],
  ]);
});

test("a transaction without listed tables or known rows changes nothing", async (t) => {
  const { store, server } = await setup(t);
  t.mock.method(console, "warn", () => {});
  server.last.stream();
  server.last.snapshot({ orders: [{ id: 42, title: "a" }] });
  await settle();
  const before = store.getSnapshot();
  let calls = 0;
  store.subscribe(() => calls++);
  server.last.tx(7, { op: "insert", table: "audit", pk: "1", data: { id: 1 } }, { op: "delete", table: "orders", pk: "9" });
  await settle();
  assert.equal(calls, 0);
  assert.equal(store.getSnapshot(), before);
  await store.synced(7);
});

test("changes of one transaction build on each other", async (t) => {
  const { store, server } = await setup(t);
  server.last.stream();
  server.last.snapshot({ orders: [{ id: 42, title: "a" }] });
  await settle();
  server.last.tx(
    7,
    { op: "update", table: "orders", pk: "42", data: { title: "b" } },
    { op: "update", table: "orders", pk: "42", data: { note: "n" } },
    { op: "insert", table: "items", pk: "1", data: { id: 1, price: "1" } },
    { op: "delete", table: "items", pk: "1" },
    { op: "update", table: "items", pk: "2", data: { price: "2" } },
  );
  await settle();
  const { orders, items } = store.getSnapshot().tables;
  assert.deepEqual(orders.get("42"), { id: 42, title: "b", note: "n" });
  assert.deepEqual([...items], [["2", { price: 2 }]]);
});

test("a listener may unsubscribe, refresh and close", async (t) => {
  const { store, server } = await setup(t);
  server.last.stream();
  server.last.snapshot({ orders: [{ id: 42, title: "a" }] });
  await settle();
  const seen: string[] = [];
  const unsubscribe = store.subscribe(() => {
    unsubscribe();
    store.refresh();
    seen.push(`first ${store.getSnapshot().status.state}`);
  });
  store.subscribe(() => {
    assert.equal(store.getSnapshot(), store.getSnapshot());
    seen.push(`second ${store.getSnapshot().status.state}`);
    if (store.status.state === "live") store.close();
  });
  server.last.tx(7, { op: "update", table: "orders", pk: "42", data: { title: "b" } });
  await settle();
  // refresh() reports "stale" from inside the notification about the transaction.
  assert.deepEqual(seen, ["second stale", "first stale", "second stale"]);
  assert.equal(server.requests.length, 2);
  server.last.stream();
  server.last.snapshot({ orders: [{ id: 42, title: "c" }] });
  await settle();
  const closed = store.getSnapshot();
  assert.equal(closed.tables.orders.get("42")!.title, "c");
  assert.ok(server.last.signal.aborted, "the connection is closed");
  await settle();
  assert.equal(store.getSnapshot(), closed);
  assert.equal(seen.length, 4);
});

test("a listener removed during a notification is not called", async (t) => {
  const { store, server } = await setup(t);
  server.last.stream();
  server.last.snapshot({ orders: [{ id: 42, title: "a" }] });
  await settle();
  const seen: string[] = [];
  store.subscribe(() => {
    seen.push("first");
    removeSecond();
    if (seen.length > 1) store.close();
  });
  const removeSecond = store.subscribe(() => seen.push("second"));
  server.last.tx(7, { op: "update", table: "orders", pk: "42", data: { title: "b" } });
  await settle();
  assert.deepEqual(seen, ["first"]);
  store.subscribe(() => seen.push("third"));
  server.last.tx(8, { op: "update", table: "orders", pk: "42", data: { title: "c" } });
  await settle();
  assert.deepEqual(seen, ["first", "first"]);
});

test("after synced() the transaction is in the snapshot", async (t) => {
  const { store, server } = await setup(t);
  server.last.stream();
  server.last.snapshot({ orders: [{ id: 42, title: "a" }] });
  await settle();
  const synced = store.synced(7);
  server.last.tx(7, { op: "update", table: "orders", pk: "42", data: { title: "b" } });
  await synced;
  assert.equal(store.getSnapshot().tables.orders.get("42")!.title, "b");
});

test("after synced() the new rows are in the snapshot, which is live", async (t) => {
  const { store, server } = await setup(t);
  server.last.stream();
  server.last.snapshot({ orders: [{ id: 42, title: "a" }] });
  await settle();
  const synced = store.synced();
  await settle();
  server.last.stream();
  server.last.snapshot({ orders: [{ id: 42, title: "b" }] });
  await synced;
  assert.equal(store.getSnapshot().status.state, "live");
  assert.equal(store.getSnapshot().tables.orders.get("42")!.title, "b");
});
