# Changelog

## 0.3.0

- No changes: released together with Walera 0.3.0. Upgrading from 0.2.x needs nothing.

## 0.2.1

- The README no longer names server versions that do not exist.

## 0.2.0

- **Breaking:** `tables` is a list of names; `parse` and `key` stand beside it, by table.
  Before: `tables: { orders: {}, items: { key: "uuid", parse: { price: Number } } }`.
  Now: `tables: ["orders", "items"], parse: { items: { price: Number } }, key: { items: "uuid" }`.
  The old form fails at once with `walera: "tables" must be a list of table names`.
  TypeScript no longer reports a table that is missing from the list.
  The type `TableOptions` is now `TablesOptions`.
- The types need TypeScript 5.4 or later.

## 0.1.0

First release: `connect` and `createStore`.
