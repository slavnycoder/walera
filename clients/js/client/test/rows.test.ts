import assert from "node:assert/strict";
import { test } from "node:test";
import { createReader } from "../src/rows.ts";

test("snapshot rows are keyed by the text of their key, custom column included", () => {
  const reader = createReader({ orders: {}, tags: { key: "slug" } });
  const tables = reader.snapshot({ orders: [{ id: 1 }, { id: "2" }], tags: [{ slug: "a" }] });
  assert.deepEqual([...tables.orders!.keys()], ["1", "2"]);
  assert.deepEqual([...tables.tags!.keys()], ["a"]);
});

test("a listed table missing from the snapshot is empty", () => {
  assert.equal(createReader({ orders: {}, items: {} }).snapshot({ orders: [] }).items!.size, 0);
});

test("parse converts by column, skips null and absent columns, leaves the input alone", () => {
  const reader = createReader({ items: { parse: { price: Number, at: (v: string) => new Date(v) } } });
  const raw = { id: 1, price: "9.50", at: null };
  assert.deepEqual(reader.snapshot({ items: [raw] }).items!.get("1"), { id: 1, price: 9.5, at: null });
  assert.equal(raw.price, "9.50");
  assert.deepEqual(reader.changes([{ op: "update", table: "items", pk: "1", data: { id: 1, price: "3" } }]), [
    { op: "update", table: "items", key: "1", data: { id: 1, price: 3 } },
  ]);
  assert.deepEqual(reader.changes([{ op: "delete", table: "items", pk: "1" }]), [
    { op: "delete", table: "items", key: "1" },
  ]);
});

test("a malformed snapshot fails without quoting rows", () => {
  const reader = createReader({ items: {} });
  for (const raw of [null, [], "x", { items: {} }, { items: [{ secret: "s3cret" }] }, { items: [{ id: null, secret: "s3cret" }] }, { items: [null] }]) {
    assert.throws(
      () => reader.snapshot(raw),
      (error: Error) => error.message.startsWith("walera: ") && !error.message.includes("s3cret"),
      JSON.stringify(raw),
    );
  }
});

test("a numeric key too large to be exact fails without quoting it", () => {
  const reader = createReader({ tags: { key: "no" } });
  const max = Number.MAX_SAFE_INTEGER;
  assert.deepEqual([...reader.snapshot({ tags: [{ no: max }, { no: "9007199254740993" }] }).tags!.keys()], [`${max}`, "9007199254740993"]);
  for (const key of ["9007199254740993", "-9007199254740993"]) {
    assert.throws(
      () => reader.snapshot(JSON.parse(`{"tags":[{"no":${key}}]}`)),
      (error: Error) => /initial_data\.tags.*"no".*string/.test(error.message) && !error.message.includes("900"),
    );
  }
});

test("an unlisted table is ignored with one warning, even one named like an Object method", (t) => {
  const warn = t.mock.method(console, "warn", () => {});
  const reader = createReader({ items: {} });
  assert.deepEqual(Object.keys(reader.snapshot({ items: [], itmes: [{ id: 1 }], toString: [] })), ["items"]);
  assert.deepEqual(reader.changes([{ op: "delete", table: "itmes", pk: "1" }]), []);
  assert.equal(warn.mock.callCount(), 2);
  assert.match(String(warn.mock.calls[0]!.arguments[0]), /"itmes"/);
});
