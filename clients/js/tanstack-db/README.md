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
`parse`. The types need TypeScript 5.4 or later.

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
    token: () => getAccessToken(), // yours
    tables: ["orders", "items"], // every table of the screen
    // bigint ids come as text, which would sort "10" before "9"
    parse: { orders: { id: Number }, items: { id: Number, order_id: Number } },
  });
  const orders = createCollection(source.options("orders"));
  const items = createCollection(source.options("items"));

  const addItem = createOptimisticAction<string>({
    onMutate: (title) => {
      items.insert({ id: Date.now(), order_id: id, title }); // a temporary id
    },
    mutationFn: async (title) => {
      const { tx_id } = await api.addItem(id, title); // your API
      await source.synced(tx_id);
    },
  });
  return { orders, items, addItem };
}

function OrderPage({ id }: { id: number }) {
  const [order] = useState(() => openOrder(id));
  const { data, isLoading, isLoadingError, isSyncError, health } = useLiveQuery((q) =>
    q.from({ item: order.items }).orderBy(({ item }) => item.id),
  );
  const refused = isLoadingError || health?.sources.some((source) => source.error);
  if (isLoading) return <p>Loading…</p>;
  if (refused) return <p>Not available</p>;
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
  when a collection is first read and closes within one to three seconds after
  the last reader has left and no write is pending: TanStack DB also waits for
  the browser to be idle. With `useLiveQuery`, creating a source during render is
  therefore safe.
- With `useLiveSuspenseQuery`, create the source above the `<Suspense>` boundary,
  never in the component that suspends: React drops its state on every retry, and
  each retry would open another connection.
- TanStack DB keeps the queries of `useLiveSuspenseQuery` and
  `createLiveQueryCollection` for five seconds; the connection then closes that
  much later.
- `source.options(table)` returns ordinary collection options. Add others by
  spreading: `createCollection({ ...source.options("items"), onUpdate })`.
- A longer `gcTime`, or `0`, which turns the cleanup off, keeps the stream open
  after the page is left. The number of streams per user is
  [limited](https://github.com/slavnycoder/walera/tree/master/clients/js/client#good-to-know).
- Collections are keyed by the primary key as `parse` returns it, a number or a
  string: `items.update(7, …)`. With a JavaScript `BigInt`, or the `NaN` that
  `Number` makes of a uuid, the client keeps reconnecting with `handler_error`.

## Writes

Wait for `source.synced(tx_id)` in every `mutationFn`, `onInsert`, `onUpdate`
and `onDelete`; otherwise the old rows show again until the change arrives.

- `tx_id` is `pg_current_xact_id()::text` from the transaction that made the
  change. Without it `synced()` takes a new snapshot.
- When your API call throws, the edit is rolled back. Handle the error with
  `order.addItem("Milk").when("settled").catch(showError)`.
- `synced` does not reject when the client stops: the write itself has succeeded.
- Until the function returns, TanStack DB holds back other changes to the
  collections the edit touched. Make `source.synced(tx_id)` the last thing it
  does, or the new row can show twice for a moment. If Walera is unreachable, the
  edit stays on the screen until the client is connected again.
- When two writes to one collection overlap, a new row with a temporary id can
  show twice: from the moment the other write finishes until its own API call
  returns. To avoid that, create the row with its final key, for example a uuid
  that you make in the browser and send to your API.

## States and errors

| | `useLiveQuery` | Rows | `collection.health` |
| --- | --- | --- | --- |
| No snapshot yet | `isLoading` | empty | |
| Connected | `isReady` | current | |
| Reconnecting | `isReady`, `isSyncError` | the last known | `failureReason` |
| Refused before the first rows | `isLoadingError` | empty | `error` |
| Refused later | `isReady`, `isSyncError` | cleared | `error` |

"Refused" means that the client has stopped, for example on `403` or `404`. It
also stops when the backend sends no `initial_data`: the page shows "Loading…" for
up to 15 s, then "Not available". A row under an edit that is still being saved
stays visible until that write settles.

The option `onStatus` receives the client's
[status](https://github.com/slavnycoder/walera/tree/master/clients/js/client#states):
its `reason` and `httpStatus` say what went wrong, also for failed attempts before
the first snapshot. `useLiveQuery` has the health of the collections it queries
under `health.sources`; over a derived live query the error is one level deeper
(`health.sources[0].sources[0].error`), and `useLiveQuery(order.items)` has it at
`health.error`. On such screens detect a refusal with `onStatus`.

After a login open the page anew, for example by changing its `key`: a
collection's `reload()` does not revive a live query that failed before its first
rows.

## Good to know

- React renders a transaction that touches several tables once. Outside React,
  a live query over two collections reports it in two steps, and the first one
  still has old rows of the second table.
- Joins are faster with an index: spread
  `autoIndex: "eager", defaultIndexType: BasicIndex` into the options; `BasicIndex`
  comes from `@tanstack/react-db`.
- No server rendering.
- TanStack DB 1.0 is a release candidate; tested with 1.0.0-rc.1.10.
