# @walera/tanstack-db

[TanStack DB](https://tanstack.com/db) collections that
[Walera](https://github.com/slavnycoder/walera) keeps in step with your
PostgreSQL. You read through Walera, write through your own API, and an edit is
on the screen before the server answers.

```bash
npm install @walera/tanstack-db @tanstack/react-db
```

It needs a Walera server and an auth backend that returns a snapshot. Start with
the [README of `@walera/client`](https://github.com/slavnycoder/walera/tree/master/clients/js/client#readme):
the connection options are the same, and so are the rules for snapshots, ids and
`parse`.

## Quick start

```tsx
import { useState } from "react";
import { createCollection, createOptimisticAction, useLiveQuery } from "@tanstack/react-db";
import { createSource } from "@walera/tanstack-db";

// Rows as your code sees them, after `parse`.
interface Tables {
  orders: { id: number; title: string };
  items: { id: number; order_id: number; title: string };
}

function openOrder(id: number) {
  const source = createSource<Tables>({
    url: "https://live.example.com",
    table: "orders", // the root table
    pk: id, // its row, or "all" for the whole table
    token: () => getAccessToken(),
    tables: {
      // every table of the screen
      orders: { parse: { id: Number } },
      items: { parse: { id: Number, order_id: Number } },
    },
  });
  const orders = createCollection(source.options("orders"));
  const items = createCollection(source.options("items"));

  const addItem = createOptimisticAction<string>({
    onMutate: (title) => {
      items.insert({ id: -Date.now(), order_id: id, title }); // a temporary id
    },
    mutationFn: async (title) => {
      const { tx_id } = await api.addItem(id, title);
      await source.synced(tx_id);
    },
  });
  return { orders, items, addItem };
}

function OrderPage({ id }: { id: number }) {
  const [order] = useState(() => openOrder(id));
  const { data, isLoading, isLoadingError, isSyncError } = useLiveQuery((q) =>
    q.from({ item: order.items }).orderBy(({ item }) => item.id),
  );
  if (isLoading) return <p>Loading…</p>;
  if (isLoadingError) return <p>Not available</p>;
  return (
    <>
      {isSyncError && <p>Not up to date</p>}
      <ul>{data.map((item) => <li key={item.id}>{item.title}</li>)}</ul>
      <button onClick={() => order.addItem("Milk")}>Add milk</button>
    </>
  );
}
```

- Render the page as `<OrderPage key={id} id={id} />`, so that another `id`
  opens another order.
- One source is one connection, whatever the number of collections. It opens
  when a collection is first read and closes about a second after the last
  reader has left. Creating a source during render is therefore safe.
- `source.options(table)` returns ordinary collection options. Add others by
  spreading: `createCollection({ ...source.options("items"), onUpdate })`.
- A longer `gcTime` keeps the stream open after the page is left. A user may
  have [10 streams](https://github.com/slavnycoder/walera/tree/master/clients/js/client#good-to-know).
- Collections are keyed by the primary key as `parse` returns it:
  `items.update(7, …)`. It must be a number or a string. With a `bigint`, or the
  `NaN` that `Number` makes of a uuid, the client keeps reconnecting with
  `handler_error`; the console and `onStatus` say why.

## Writes

Wait for `source.synced(tx_id)` in every `mutationFn`, `onInsert`, `onUpdate`
and `onDelete`. TanStack DB drops the temporary state when the function returns;
without the wait the old rows would show until the change arrives.

- `tx_id` is `pg_current_xact_id()::text` from the transaction that made the
  change. Without it `synced()` takes a new snapshot.
- When your API call throws, the edit is rolled back. Handle the error through
  `order.addItem("Milk").when("settled")`.
- `synced` rejects only a malformed id. When the user leaves or the client
  stops, it resolves: the write itself has succeeded.
- Until the function returns, TanStack DB holds back other changes to the
  collections the edit touched. If Walera is unreachable, the edit stays on the
  screen until the client is connected again.

## States and errors

| | `useLiveQuery` | Rows | `collection.health` |
| --- | --- | --- | --- |
| No snapshot yet | `isLoading` | empty | |
| Connected | `isReady` | current | |
| Reconnecting | `isReady`, `isSyncError` | the last known | `failureReason` |
| Refused before the first rows | `isLoadingError` | empty | `error` |
| Refused later | `isReady`, `isSyncError` | cleared | `error` |

"Refused" is an answer after which the client stops, such as `403` or `404`.
A row under an edit that is still being saved stays visible until that write
settles.

`health.error.cause.cause`, or the same of `failureReason`, is the client's
[status](https://github.com/slavnycoder/walera/tree/master/clients/js/client#states)
with `reason` and `httpStatus`. The option `onStatus` receives every status, also
those of failed attempts before the first snapshot, and `connecting` when a
reload restarts the source after a stop.

After a login open the page anew, for example by changing its `key`.
`reload()` of one collection also restarts all collections of the source, but a
live query that failed before its first rows needs its own `reload()`.

## Good to know

- React renders a transaction that touches several tables once. Outside React,
  a live query over two collections reports it in two steps, and the first one
  still has old rows of the second table.
- An error thrown by a listener or a live query of one collection is logged to the
  console and does not disturb the others.
- Joins are faster with an index: spread
  `autoIndex: "eager", defaultIndexType: BasicIndex` into the options.
- No server rendering: a live screen starts in the browser.
- TanStack DB 1.0 is a release candidate; tested with 1.0.0-rc.1.10.
