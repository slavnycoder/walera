import assert from "node:assert/strict";
import { test } from "node:test";
import { createReader } from "../src/rows.ts";

test("snapshot rows are keyed by the text of their key, custom column included", () => {
  const reader = createReader({ tables: ["orders", "tags"], key: { tags: "slug" } });
  const tables = reader.snapshot({ orders: [{ id: 1 }, { id: "2" }], tags: [{ slug: "a" }] });
  assert.deepEqual([...tables.orders!.keys()], ["1", "2"]);
  assert.deepEqual([...tables.tags!.keys()], ["a"]);
});

test("parse converts by column, skips null and absent columns", () => {
  const reader = createReader({ tables: ["items"], parse: { items: { price: Number, at: (v: string) => new Date(v) } } });
  assert.deepEqual(reader.snapshot({ items: [{ id: 1, price: "9.50", at: null }] }).items!.get("1"), { id: 1, price: 9.5, at: null });
  assert.deepEqual(reader.changes([{ op: "update", table: "items", pk: "1", data: { id: 1, price: "3" } }]), [
    { op: "update", table: "items", key: "1", data: { id: 1, price: 3 } },
  ]);
  assert.deepEqual(reader.changes([{ op: "delete", table: "items", pk: "1" }]), [
    { op: "delete", table: "items", key: "1" },
  ]);
});

test("parse and key may leave a table undefined", () => {
  const reader = createReader({ tables: ["items"], parse: { items: undefined }, key: { items: undefined } });
  assert.deepEqual(reader.snapshot({ items: [{ id: 1 }] }).items!.get("1"), { id: 1 });
});

test("a malformed snapshot fails without quoting rows", () => {
  const reader = createReader({ tables: ["items"] });
  for (const raw of [null, [], "x", { items: {} }, { items: [{ secret: "s3cret" }] }, { items: [{ id: null, secret: "s3cret" }] }, { items: [null] }]) {
    assert.throws(
      () => reader.snapshot(raw),
      (error: Error) => error.message.startsWith("walera: ") && !error.message.includes("s3cret"),
      JSON.stringify(raw),
    );
  }
});

test("a numeric key too large to be exact fails without quoting it", () => {
  const reader = createReader({ tables: ["tags"], key: { tags: "no" } });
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
  const reader = createReader({ tables: ["items"] });
  assert.deepEqual(Object.keys(reader.snapshot({ items: [], itmes: [{ id: 1 }], toString: [] })), ["items"]);
  assert.deepEqual(reader.changes([{ op: "delete", table: "itmes", pk: "1" }]), []);
  assert.equal(warn.mock.callCount(), 2);
  assert.match(String(warn.mock.calls[0]!.arguments[0]), /"itmes"/);
});

test("a table may be named like an Object method", () => {
  const reader = createReader({ tables: ["constructor"] });
  assert.deepEqual(Object.values(reader.snapshot({ constructor: [{ id: 1 }] })), [new Map([["1", { id: 1 }]])]);
});
