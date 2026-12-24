# Changelog

## Unreleased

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
