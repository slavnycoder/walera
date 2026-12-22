import assert from "node:assert/strict";
import { test } from "node:test";
import { createCollection } from "@tanstack/db";
import type { Status } from "@walera/client";
import { fakeTime, milk, order, plain, put, settle, setup, show } from "./helpers.ts";

test("an outage keeps the rows and shows one error until the next snapshot", async (t) => {
  const tick = fakeTime(t);
  const { server, source, statuses, orders, items } = setup(t);
  show(orders);
  await server.live({ orders: [order], items: [milk] });
  server.last.error("replication_gap");
  await settle();
  assert.equal(orders.health.failureReason?.message, "walera: replication_gap");
  for (const pause of [2_000, 2_000, 4_000]) {
    await tick(pause);
    server.last.respond(503);
    await settle();
  }
  assert.equal(server.requests.length, 4);
  assert.equal(orders.health.failureReason?.errors.length, 1);
  assert.equal(orders.status, "ready");
  assert.deepEqual(plain(orders), [order]);

  show(items); // starts during the outage
  assert.deepEqual(plain(items), [milk]);
  assert.equal(items.health.failureReason?.message, "walera: replication_gap");

  await tick(30_000);
  await server.live({ orders: [order], items: [] });
  assert.equal(orders.health.failureReason, null);
  assert.equal(items.health.failureReason, null);
  assert.deepEqual(plain(items), []);
  assert.deepEqual(statuses.map((status) => status.state), ["live", "stale", "stale", "stale", "stale", "live"]);

  const twin = createCollection(source.options("items"));
  t.after(() => twin.cleanup());
  show(twin);
  assert.equal(twin.health.failureReason, null);
  server.last.error("overloaded");
  await settle();
  for (const collection of [orders, twin]) {
    const { message, cause } = collection.health.failureReason!.errors[0]!;
    assert.equal(message, "walera: overloaded");
    assert.deepEqual((cause as Error).cause, { state: "stale", reason: "overloaded" });
  }
});

test("a snapshot the application asked for is not an outage", async (t) => {
  const { server, source, items } = setup(t);
  show(items);
  await server.live({ items: [] });
  const synced = source.synced();
  assert.equal(items.health.failureReason, null);
  await server.live({ items: [milk] });
  await synced;
  assert.deepEqual(plain(items), [milk]);
});

test("a refusal clears the rows; reload() of one collection restarts all", async (t) => {
  const tick = fakeTime(t);
  const { server, orders, items } = setup(t);
  show(orders);
  show(items);
  await server.live({ orders: [order], items: [milk] });
  server.last.error("grants_changed");
  await tick(2_000);
  server.last.respond(403);
  await settle();
  for (const collection of [orders, items]) {
    assert.equal(collection.size, 0);
    assert.equal(collection.health.error?.message, "walera: stopped: http_error");
  }

  const reloaded = items.reload();
  await server.live({ orders: [order], items: [milk] });
  await reloaded;
  assert.equal(server.requests.length, 3);
  assert.deepEqual(plain(orders), [order]);
  assert.deepEqual(plain(items), [milk]);
  assert.equal(orders.health.error, null);
  assert.equal(items.health.error, null);
  server.last.tx(1, put("update", "orders", { ...order, count: 2 }));
  await settle();
  assert.deepEqual(plain(orders), [{ ...order, count: 2 }]);
});

test("a refusal before the first rows fails the first load", async (t) => {
  const { server, orders, items } = setup(t);
  show(orders);
  const loaded = items.preload();
  await settle();
  server.last.respond(403);
  await assert.rejects(loaded, (error: Error) => {
    assert.equal(error.message, "walera: stopped: http_error");
    assert.equal((error.cause as { httpStatus: number }).httpStatus, 403);
    return true;
  });
  assert.equal(orders.status, "error");

  void orders.reload();
  await server.live({ orders: [order], items: [milk] });
  assert.equal(orders.status, "ready");
  assert.equal(items.status, "ready");
  assert.deepEqual(plain(items), [milk]);
});

test("a refused reload rejects", async (t) => {
  const tick = fakeTime(t);
  const { server, orders, items } = setup(t);
  show(orders);
  show(items);
  await server.live({ orders: [order], items: [milk] });
  server.last.error("grants_changed");
  await tick(2_000);
  server.last.respond(403);
  await settle();
  const reloaded = items.reload();
  await settle();
  server.last.respond(403);
  await assert.rejects(reloaded, /walera: stopped: http_error/);
  assert.equal(orders.health.error?.message, "walera: stopped: http_error");
});

test("a refusal after rows a collection does not take rejects its reload", async (t) => {
  const tick = fakeTime(t);
  t.mock.method(console, "error", () => {});
  const { server, orders, items } = setup(t);
  show(orders);
  show(items);
  await server.live({ orders: [order], items: [milk] });
  server.last.error("grants_changed");
  await tick(2_000);
  server.last.respond(403);
  await settle();
  const reloaded = items.reload();
  await server.live({ orders: [order], items: [{ ...milk, id: "bad" }] });
  assert.deepEqual(plain(orders), [order]);
  await tick(2_000);
  server.last.respond(403);
  await assert.rejects(reloaded, /walera: stopped: http_error/);
  assert.equal(orders.size, 0);
});

test("collections recover when the connection restarts itself after a refusal", async (t) => {
  const { server, source, statuses, orders, items } = setup(t);
  show(orders);
  show(items);
  await settle();
  const synced = source.synced(); // asks for one more attempt
  server.last.respond(403);
  await synced;
  await server.live({ orders: [order], items: [milk] });
  assert.equal(server.requests.length, 2);
  assert.deepEqual(statuses.map((status) => status.state), ["stopped", "connecting", "live"]);
  for (const collection of [orders, items]) {
    assert.equal(collection.status, "ready");
    assert.equal(collection.health.error, null);
  }
  server.last.tx(1, put("update", "items", { ...milk, title: "Oat milk" }));
  await settle();
  assert.deepEqual(plain(items), [{ ...milk, title: "Oat milk" }]);
});

test("a listener that throws while the rows are cleared does not hide the refusal", async (t) => {
  const tick = fakeTime(t);
  const { server, statuses, orders, items } = setup(t);
  const logged = t.mock.method(console, "error", () => {});
  let broken = false;
  orders.subscribeChanges(() => {
    if (broken) throw new Error("listener");
  });
  show(items);
  await server.live({ orders: [order], items: [milk] });
  server.last.error("grants_changed");
  await tick(2_000);
  broken = true;
  server.last.respond(403);
  await settle();
  for (const collection of [orders, items]) {
    assert.equal(collection.size, 0);
    assert.equal(collection.health.error?.message, "walera: stopped: http_error");
  }
  assert.equal(statuses.at(-1)!.state, "stopped");
  assert.equal(logged.mock.calls.length, 1);
});

test("onStatus comes after the collections have the state, and its rejection is logged", async (t) => {
  const tick = fakeTime(t);
  const logged = t.mock.method(console, "error", () => {});
  const seen: unknown[] = [];
  const { server, items } = setup(t, async ({ state }: Status) => {
    const { failureReason, error } = items.health;
    seen.push([state, items.size, (failureReason ?? error)?.message]);
    throw new Error("onStatus");
  });
  show(items);
  await server.live({ items: [milk] });
  server.last.error("replication_gap");
  await tick(2_000);
  await server.live({ items: [milk] });
  server.last.error("grants_changed");
  await tick(2_000);
  server.last.respond(403);
  await settle();
  assert.deepEqual(seen, [
    ["live", 1, undefined],
    ["stale", 1, "walera: replication_gap"],
    ["live", 1, undefined],
    ["stale", 1, "walera: grants_changed"],
    ["stopped", 0, "walera: stopped: http_error"],
  ]);
  assert.deepEqual(logged.mock.calls.map((call) => call.arguments[0]), seen.map(() => "walera: onStatus failed"));
});
