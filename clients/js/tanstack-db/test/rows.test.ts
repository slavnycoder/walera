import assert from "node:assert/strict";
import { test } from "node:test";
import { inspect } from "node:util";
import { createCollection } from "@tanstack/db";
import { createSource } from "../src/index.ts";
import { fakeServer, fakeTime, milk, order, plain, put, remove, settle, setup, show } from "./helpers.ts";

test("a snapshot fills the collections and the next one replaces the rows", async (t) => {
  const tick = fakeTime(t);
  const { server, orders, items } = setup(t);
  show(orders);
  show(items);
  assert.equal(items.status, "loading");
  await server.live({ orders: [order], items: [milk] });
  assert.equal(items.status, "ready");
  assert.deepEqual(plain(orders), [order]);
  assert.deepEqual(plain(items), [milk]);

  server.last.error("replication_gap");
  await tick(1_000);
  await server.live({ orders: [{ ...order, count: 0 }] });
  assert.deepEqual(plain(orders), [{ ...order, count: 0 }]);
  assert.deepEqual(plain(items), []);
});

test("changes insert, merge and delete by whether the row is known", async (t) => {
  const { server, orders, items } = setup(t);
  show(orders);
  show(items);
  await server.live({ orders: [order], items: [milk] });
  server.last.tx(
    1,
    put("insert", "items", { id: "8", order_id: "1", title: "Eggs" }),
    put("update", "items", { id: "7", title: "Oat milk" }),
    put("insert", "orders", { id: "1", count: 2 }), // already in the snapshot
    put("update", "items", { id: "9", title: "Bread" }), // unknown here
    remove("items", 100),
  );
  await settle();
  assert.deepEqual(plain(orders), [{ ...order, count: 2 }]);
  assert.deepEqual(plain(items), [
    { ...milk, title: "Oat milk" },
    { id: 8, order_id: 1, title: "Eggs" },
    { id: 9, title: "Bread" },
  ]);

  server.last.tx(2, remove("items", 7), remove("items", 8), put("insert", "items", { ...milk, title: "New milk" }));
  await settle();
  assert.deepEqual(plain(items), [{ ...milk, title: "New milk" }, { id: 9, title: "Bread" }]);
  assert.equal(server.requests.length, 1);
});

test("keys have the type of the row, and keep it when a change brings another", async (t) => {
  const server = fakeServer();
  const source = createSource<{ notes: { slug: number; text: string } }>({
    url: "https://live.test",
    table: "notes",
    pk: "all",
    fetch: server.fetch,
    tables: { notes: { key: "slug" } }, // no parse: changes bring the key as text
  });
  const notes = createCollection(source.options("notes"));
  t.after(() => notes.cleanup());
  show(notes);
  await server.live({ notes: [{ slug: 5, text: "a" }] });
  server.last.tx(1, { op: "update", table: "notes", pk: "5", data: { slug: "5", text: "b" } });
  await settle();
  assert.deepEqual([...notes.keys()], [5]);
  assert.deepEqual(plain(notes), [{ slug: 5, text: "b" }]);
  server.last.tx(2, remove("notes", 5));
  await settle();
  assert.equal(notes.size, 0);
});

test("a transaction does not touch the collections it does not concern", async (t) => {
  const { server, orders, items } = setup(t);
  let events = 0;
  orders.subscribeChanges(() => events++);
  show(items);
  await server.live({ orders: [order], items: [milk] });
  events = 0;
  server.last.tx(1, put("update", "items", { ...milk, title: "Oat milk" }));
  await settle();
  assert.equal(events, 0);
});

test("one connection serves all collections, from the first read to the last cleanup", async (t) => {
  const { server, orders, items } = setup(t);
  await settle();
  assert.equal(server.requests.length, 0);
  show(orders);
  show(items);
  await server.live({ orders: [order], items: [milk] });
  assert.equal(server.requests.length, 1);

  await orders.cleanup();
  assert.equal(server.last.signal.aborted, false);
  await items.cleanup();
  await settle();
  assert.equal(server.last.signal.aborted, true);

  show(items);
  await server.live({ orders: [order], items: [] });
  assert.equal(server.requests.length, 2);
  assert.deepEqual(plain(items), []);
});

test("a collection that starts later has the current rows at once", async (t) => {
  const { server, orders, items, source } = setup(t);
  show(orders);
  await server.live({ orders: [order], items: [milk] });
  server.last.tx(1, put("update", "items", { ...milk, title: "Oat milk" }));
  await settle();
  show(items);
  assert.equal(items.status, "ready");
  assert.deepEqual(plain(items), [{ ...milk, title: "Oat milk" }]);

  const twin = createCollection(source.options("items"));
  t.after(() => twin.cleanup());
  show(twin);
  server.last.tx(2, remove("items", 7));
  await settle();
  assert.deepEqual([items.size, twin.size], [0, 0]);
  assert.equal(server.requests.length, 1);
});

test("reload() of a healthy collection keeps the connection and the rows", async (t) => {
  const { server, items } = setup(t);
  show(items);
  await server.live({ orders: [order], items: [milk] });
  await items.reload();
  await settle();
  assert.deepEqual(plain(items), [milk]);
  assert.equal(server.requests.length, 1);
  assert.equal(server.last.signal.aborted, false);
});

test("a collection without readers is dropped after a second", (t) => {
  assert.equal(setup(t).source.options("items").gcTime, 1_000);
});

test("a key of a type TanStack DB does not take is reported", async (t) => {
  const server = fakeServer();
  const logged = t.mock.method(console, "error", () => {});
  const source = createSource<{ notes: { id: bigint; text: string } }>({
    url: "https://live.test",
    table: "notes",
    pk: "all",
    fetch: server.fetch,
    tables: { notes: { parse: { id: BigInt } } },
  });
  const notes = createCollection(source.options("notes"));
  t.after(() => notes.cleanup());
  show(notes);
  await server.live({ notes: [{ id: "98765", text: "private" }] });
  assert.equal(notes.status, "loading");
  assert.equal(logged.mock.calls[0]!.arguments[0], "walera: handler failed");
  const output = inspect(logged.mock.calls.map((call) => call.arguments), { depth: Infinity, showHidden: true });
  assert.match(output, /a key of "notes" must be a string or a number after "parse"/);
  assert.doesNotMatch(output, /private|98765/);
});

test("NaN is not a key", async (t) => {
  const { server, orders, items } = setup(t);
  const logged = t.mock.method(console, "error", () => {});
  show(orders);
  show(items);
  await server.live({ orders: [order], items: [{ ...milk, id: "0b9c-uuid" }] });
  assert.equal(items.status, "loading");
  assert.match(String(logged.mock.calls[0]!.arguments[1]), /a key of "items" must be a string or a number/);
});

test("a listener that throws on the first snapshot harms neither the stream nor the other collections", async (t) => {
  const tick = fakeTime(t);
  const { server, orders, items } = setup(t);
  const logged = t.mock.method(console, "error", () => {});
  const error = new Error("listener");
  orders.subscribeChanges(() => {
    throw error;
  });
  show(items);
  await server.live({ orders: [order], items: [milk] });
  await tick(1_000);
  assert.deepEqual([orders.status, items.status], ["ready", "ready"]);
  assert.deepEqual([plain(orders), plain(items)], [[order], [milk]]);
  assert.equal(server.requests.length, 1);
  assert.deepEqual(logged.mock.calls[0]!.arguments, ["walera: a collection or its listener failed", error]);
});

test("a listener that throws on a transaction harms neither the stream nor the other collections", async (t) => {
  const tick = fakeTime(t);
  const { server, orders, items } = setup(t);
  const logged = t.mock.method(console, "error", () => {});
  let broken = false;
  orders.subscribeChanges(() => {
    if (broken) throw new Error("listener");
  });
  show(items);
  await server.live({ orders: [order], items: [milk] });
  broken = true;
  server.last.tx(1, put("update", "orders", { ...order, count: 2 }), put("update", "items", { ...milk, title: "Oat milk" }));
  await tick(1_000);
  assert.deepEqual([plain(orders), plain(items)], [[{ ...order, count: 2 }], [{ ...milk, title: "Oat milk" }]]);
  assert.equal(server.requests.length, 1);
  assert.equal(logged.mock.calls.length, 1);
});

test("a listener that throws while a collection starts leaves it live", async (t) => {
  const { server, orders, items } = setup(t);
  const logged = t.mock.method(console, "error", () => {});
  let broken = false;
  show(orders);
  items.subscribeChanges(() => {
    if (broken) throw new Error("listener");
  });
  await server.live({ orders: [order], items: [milk] });
  broken = true;
  await items.reload();
  broken = false;
  assert.equal(items.status, "ready");
  assert.equal(logged.mock.calls[0]!.arguments[0], "walera: a collection or its listener failed");
  server.last.tx(1, put("update", "items", { ...milk, title: "Oat milk" }));
  await settle();
  assert.deepEqual(plain(items), [{ ...milk, title: "Oat milk" }]);
  assert.equal(server.requests.length, 1);
});

test("a bad key fails the stream after the other collections have their rows, and leaves nothing behind", async (t) => {
  const tick = fakeTime(t);
  const { server, statuses, orders, items } = setup(t);
  t.mock.method(console, "error", () => {});
  show(items); // first, so that its failure comes before the delivery to orders
  show(orders);
  const bad = { ...milk, id: "bad" };
  await server.live({ orders: [order], items: [milk, bad] });
  assert.deepEqual([orders.status, items.status], ["ready", "loading"]);
  assert.deepEqual(plain(orders), [order]);
  assert.equal(statuses.at(-1)!.reason, "handler_error");

  await tick(1_000);
  await server.live({ orders: [order], items: [milk] });
  const eggs = { id: 8, order_id: 1, title: "Eggs" };
  server.last.tx(1, put("insert", "items", eggs), put("insert", "items", bad), put("update", "orders", { ...order, count: 2 }));
  await settle();
  assert.deepEqual(plain(orders), [{ ...order, count: 2 }]);
  assert.deepEqual(plain(items), [milk]);
  assert.equal(statuses.at(-1)!.reason, "handler_error");

  await tick(2_000);
  await server.live({ orders: [order], items: [milk] });
  assert.deepEqual(plain(items), [milk]);
  server.last.tx(2, put("insert", "items", { ...eggs, title: "Six eggs" }));
  await settle();
  assert.deepEqual(plain(items), [milk, { ...eggs, title: "Six eggs" }]);
  assert.equal(statuses.at(-1)!.state, "live");
});

test("a collection that fails to start does not hold the connection", async (t) => {
  fakeTime(t); // a connection left open would keep the process alive
  const server = fakeServer();
  const source = createSource<{ orders: { id: number }; notes: { id: bigint } }>({
    url: "https://live.test",
    table: "orders",
    pk: 1,
    fetch: server.fetch,
    tables: { orders: {}, notes: { parse: { id: BigInt } } },
  });
  const orders = createCollection(source.options("orders"));
  const notes = createCollection(source.options("notes"));
  t.after(() => Promise.all([orders.cleanup(), notes.cleanup()]));
  show(orders);
  await server.live({ orders: [{ id: 1 }], notes: [{ id: "5" }] });
  assert.throws(() => show(notes), /a key of "notes" must be/);
  assert.equal(server.last.signal.aborted, false);
  await orders.cleanup();
  await settle();
  assert.equal(server.last.signal.aborted, true);
});

test("tables and columns are checked", (t) => {
  const { source, items } = setup(t);
  // @ts-expect-error not a table of the screen
  assert.throws(() => source.options("users"), /"tables" does not list "users"/);
  // @ts-expect-error not a column
  () => items.update(7, (draft) => void (draft.colour = "red"));
});
