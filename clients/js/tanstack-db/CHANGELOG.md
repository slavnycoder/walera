# Changelog

## 0.3.0

- Needs `@walera/client` 0.3.0. No other changes: released together with Walera 0.3.0.

## 0.2.1

- Fixed: a saved row was gone from the screen while another write to the same
  collection was still pending.

## 0.2.0

- **Breaking:** `tables` is a list of names; `parse` and `key` stand beside it, as in
  `@walera/client` 0.2.0, which this version needs. TypeScript no longer reports a
  table that is missing from the list.
- `createSource` throws at once when `tables` does not list the root table.
- The types need TypeScript 5.4 or later.

## 0.1.0

First release: `createSource`.
