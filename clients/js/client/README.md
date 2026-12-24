# @walera/client

Keeps a screen in step with your PostgreSQL through
[Walera](https://github.com/slavnycoder/walera): you read through Walera and
write through your own API. The client holds one row with its child rows, or a
whole table, and takes a fresh snapshot on every reconnect. No dependencies.

For TanStack DB there is an adapter,
[`@walera/tanstack-db`](https://github.com/slavnycoder/walera/tree/master/clients/js/tanstack-db#readme).

```bash
npm install @walera/client
```

It needs a Walera server and an auth backend that returns the snapshot, the
full state of the screen, as
[`initial_data`](https://github.com/slavnycoder/walera/blob/master/docs/auth.md#snapshot).
The example backend of Walera's quick start does not. The types need TypeScript
5.4 or later.

Do not filter rows in the snapshot, by status for example: Walera does not
filter changes. A row that stops matching would stay, and an excluded one would
appear when it changes, possibly without its large unchanged columns. Return all
rows of the screen with the column to filter by, and filter while rendering.

If your page and Walera have different origins, list the page's origin in
Walera's `WALERA_CORS_ORIGINS`.

## Quick start

```ts
import { createStore } from "@walera/client";

// Rows as your code sees them, after `parse`. bigint ids are text, integer ids numbers.
interface Tables {
  orders: { id: string; title: string };
  items: { id: string; order_id: string; title: string; price: number; created_at: Date };
}

const openOrder = (id: number) =>
  createStore<Tables>({
    url: "https://live.example.com",
    table: "orders", // the root table
    pk: id, // its row, or "all" for the whole table
    token: () => getAccessToken(), // yours; called before every connection attempt
    tables: ["orders", "items"], // every table of the screen
    // numeric and timestamps come as text
    parse: { items: { price: Number, created_at: (v) => new Date(v) } },
  });

const order = openOrder(42);
order.subscribe(() => {
  const { status, tables } = order.getSnapshot();
  console.log(status, tables.orders.get("42"), [...tables.items.values()]);
});
```

- Rows are in a `Map` by primary key, always as text: `tables.items.get("7")`.
  The key column is `id`; set another with `key: { tags: "slug" }`.
- `tables` is what the client keeps, not a request: your backend decides what
  arrives. Rows of a table that is not listed are ignored with a warning.
- `<Tables>` gives the rows their types and has the names of tables and columns
  checked; without it the rows are `any`. TypeScript does not notice a table that
  is missing from the list: `tables.items` is then `undefined`, and reading it
  fails. A list kept in a variable needs `as const`; for names known only at run
  time use `createStore<Record<string, any>>`. `TablesOptions<Tables>` is the type
  of `tables`, `parse` and `key` together.
- Every table needs a single-column primary key of type `smallint`, `integer`,
  `bigint`, `uuid` or `text`. Walera sends no changes for other tables.
- Write `pk` as PostgreSQL prints it: `42`, not `042`; UUIDs in lower case.
  Otherwise no change ever arrives.
- `token` must return a valid token: refresh an expired one inside it.
- `parse` converts columns, in snapshots and in changes alike. Walera sends
  `bigint` and `numeric` as strings and timestamps as RFC 3339
  ([value types](https://github.com/slavnycoder/walera/blob/master/docs/protocol.md#frames)). It is not
  called for `null`.
- Send `bigint` ids, Django's default, as text in the snapshot too
  ([with Django](https://github.com/slavnycoder/walera/blob/master/docs/django.md#permissions-and-snapshot)).
  Numbers would turn into text when the row changes, and
  `item.order_id === order.id` would stop matching.
- Text sorts `"10"` before `"9"`. If you want ids as numbers, or cannot change what
  the backend sends, convert every id and every column that refers to one:
  `parse: { orders: { id: Number }, items: { id: Number, order_id: Number } }`.
  Ids above 2^53 must be text in the snapshot; do not convert them.

## React

```tsx
import { useEffect, useState, useSyncExternalStore } from "react";
import type { Store } from "@walera/client";

function OrderPage({ id }: { id: number }) {
  const [store, setStore] = useState<Store<Tables> | null>(null);
  useEffect(() => {
    const next = openOrder(id);
    setStore(next);
    return () => next.close();
  }, [id]);
  return store && <Items store={store} />;
}

function Items({ store }: { store: Store<Tables> }) {
  const { status, tables } = useSyncExternalStore(store.subscribe, store.getSnapshot);
  if (status.state === "connecting") return <p>Loading…</p>;
  if (status.state === "stopped") return <p>Not available</p>;
  return (
    <>
      {status.state === "stale" && <p>Reconnecting…</p>}
      <ul>
        {[...tables.items.values()].map((item) => <li key={item.id}>{item.title}</li>)}
      </ul>
    </>
  );
}
```

- Create the store in an effect, as here: it opens a connection at once, and
  `StrictMode` mounts twice.
- Render the page as `<OrderPage key={id} id={id} />`. Without `key` the old
  order shows for one render when `id` changes.
- Sort, filter and sum during render, not by `setState` in an effect: a burst of
  transactions can then trigger "Maximum update depth exceeded".

## States

| `status.state` | Meaning | Rows |
| --- | --- | --- |
| `connecting` | No snapshot yet. If an attempt has failed, `status.reason` says why. | empty |
| `live` | The stream is open. | current |
| `stale` | The stream ended; reconnecting. | the last known |
| `stopped` | Retrying is pointless. | cleared |

After `close()` the store keeps its rows and last status.

On logout call `close()` on every store, in every open tab, and drop it. Walera 6 does
not learn of a logout: an open stream
[goes on](https://github.com/slavnycoder/walera/blob/master/docs/auth.md#which-credentials-to-give).

After a login call `refresh()` once to leave `stopped`. Do not call it on every
`stopped`: while the server keeps refusing, that loops without a pause.

`status.reason` tells why the last stream or attempt ended. Unless it says
"stops", the client retries, with pauses of up to 30 s; after `grants_changed` at
once, because the new snapshot shows what the user may see now.

- One of [Walera's reasons](https://github.com/slavnycoder/walera/blob/master/docs/protocol.md#error-reasons),
  or `shutdown`: Walera is stopping.
- `connection_lost`: a network error, a stream that broke off, or 40 s without
  data. `status.error` has the error, if there was one.
- `http_error`: the answer was not a stream; see `status.httpStatus`. The client
  stops on `400`, `401`, `403` and `404`. On `401` it first calls `token` again:
  a new token gets one more try, the same one stops the client and clears the
  rows.
- `handler_error`: `parse`, `token`, `onSnapshot` or `onTx` threw, or the
  snapshot is malformed; see `status.error` or the console.
- `no_snapshot`: the backend sent no `initial_data`. The client stops at the
  first change or heartbeat, which can take 15 s.
- `refresh`: `refresh()` or `synced()` asked for a new snapshot.

A connection that dies silently stays `live` for up to 45 s.

While Walera itself has lost PostgreSQL, an open stream stays `live` but no changes
arrive. Once Walera is back, streams end with `replication_gap`. A new stream cannot
open meanwhile: it stays `connecting` with `http_error` and `httpStatus` 503, and
`refresh()`, or `synced()` when it falls back to a snapshot, turns a `live` store
`stale` until Walera is back.

## After a write

```ts
const { tx_id } = await api.renameItem(7, "Milk");
try {
  await order.synced(tx_id); // the change is in the store now
} catch {
  // the client was stopped or closed; the write itself has succeeded
}
```

Your API returns `pg_current_xact_id()::text` from the transaction that made
the change. `synced` resolves when that transaction has arrived, even if it did
before the call.

If it does not arrive within 5 s, the client takes a new snapshot instead. This
happens when the transaction
[did not touch the root row](https://github.com/slavnycoder/walera#writer-side-discipline),
changed nothing the user may see, or was already in a snapshot. While the
server is failing it can take longer: `synced` then waits for the next scheduled
attempt.

Without an id, `synced()` takes a snapshot at once.

Both forms reject when the client stops or is closed, also while waiting, for
example when the user leaves the page. Do not roll the write back then.

## Without the store

`connect` takes the same options plus handlers and keeps no rows. Use it to
feed your own state:

```ts
import { connect } from "@walera/client";

const connection = connect<Tables>({
  ...options, // as for createStore
  onSnapshot: (tables) => replaceEverything(tables), // a Map per table
  onTx: ({ changes }) => {
    for (const change of changes) {
      if (change.op === "delete") remove(change.table, change.key);
      else merge(change.table, change.key, change.data); // or create the row
    }
  },
  onStatus: (status) => {
    if (status.state === "stopped") clearEverything();
  }, // not called for the initial "connecting"
});
// when done: connection.close()
```

- Handlers are synchronous: an asynchronous store needs its own queue.
- Redux Toolkit takes neither a `Map` nor a `Date`: pass it
  `Object.fromEntries(tables.items)` and leave dates as text.

## Good to know

- **Cookies and extra headers:** pass your own `fetch`:
  `fetch: (url, init) => fetch(url, { ...init, credentials: "include" })`.
  When adding headers, keep the client's:
  `headers: { ...init?.headers, "X-Tenant": "a" }`. Walera must be told to
  [forward them](https://github.com/slavnycoder/walera/blob/master/docs/auth.md#forwarding-cookies-and-headers).
- **Limits:** every store is one stream, in every tab, and a user may have 100
  (`WALERA_MAX_STREAMS_PER_USER` on the server; 10 before Walera 5.1).
  The next one gets `429` and keeps retrying, asking your backend for a snapshot
  each time. Over HTTP/1.1 browsers also allow only 6 connections per host; once
  they are taken, your app's own requests to that host wait too. For HTTP/2 they
  need TLS, which Walera leaves to a
  [reverse proxy](https://github.com/slavnycoder/walera/blob/master/docs/operations.md#running).
- **Proxy errors:** while Walera is down, a proxy in front of it should answer
  `502` or `503`. A `404` stops the client.
- **Table size:** a transaction copies the `Map` of every table it changes. Keep a
  table to some 10,000 rows.
- **Platforms:** current browsers and Node 22+. Not tested on React Native; it
  needs a streaming `fetch`.
