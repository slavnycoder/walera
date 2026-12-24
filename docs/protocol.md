# Protocol

What Walera sends and what a client does with it, for writing your own client. In a
browser use [`@walera/client`](../clients/js/client/README.md) or
[`@walera/tanstack-db`](../clients/js/tanstack-db/README.md): they open the stream, apply
the frames, and reconnect for a new snapshot when something was missed. They need a
backend that sends [`initial_data`](auth.md#snapshot).

## Subscribing

| Endpoint | Streams |
| --- | --- |
| `GET /sse/v1/{table}/{pk}` | Transactions that touch one row. |
| `GET /sse/v1/{table}/all` | Transactions that touch any row of the table. |

`{table}` is a table in the `public` schema, by its
[alias](../README.md#table-aliases) if it has one (lowercase, `[a-z_][a-z0-9_]*`,
at most 64 characters); `{pk}` is the primary-key value as text (at most 256
characters). A row whose primary key is literally `all` cannot be subscribed
to: that path is the table stream. The table must be in the publication and
needs a single-column primary key of type `smallint`, `integer`, `bigint`,
`uuid` or `text`.

Write `{pk}` exactly as PostgreSQL prints it: `42`, not `042`; UUIDs in lower
case with hyphens. With another spelling your backend may still find the row
and send a snapshot, but no change ever arrives.

Request options:

- `Authorization: Bearer <token>` — passed to your auth backend when the stream
  opens. It may be omitted when a forwarded cookie or header carries the credentials
  ([auth.md](auth.md#forwarding-cookies-and-headers)).
- `X-Request-ID` — optional, up to 128 characters of `[A-Za-z0-9._-]`;
  forwarded to the auth backend. Walera generates one when absent.
- `?since_lsn=16/B374D848` — skip transactions committed at or before this
  WAL position. Default: the last position Walera has processed. It filters
  only; it cannot replay older changes. A value ahead of the database's
  current position hides new changes, and the stream may then miss what its
  snapshot does not have.
- CORS: origins listed in `WALERA_CORS_ORIGINS` get
  `Access-Control-Allow-Origin` and `Access-Control-Allow-Credentials: true`.
  `OPTIONS` preflights are answered for both endpoints.

Browsers' `EventSource` cannot send an `Authorization` header. Use a
fetch-based client, or forward a session cookie with
`WALERA_AUTH_FORWARD_COOKIES`.

Send no request body: the answer is `400`, over HTTP/2 only if the request states its
length. `HEAD` is answered with `405`.

## Frames

The stream starts with `retry: 15000` (reconnect after 15 s). Then:

| Frame | Meaning |
| --- | --- |
| `event: initial_data` | Sent first when the backend returned `initial_data`: the full state of the screen. |
| `event: tx` | One committed transaction. `id:` is the PostgreSQL transaction ID. |
| `event: error` | The stream is ending. `data: {"reason":"…"}`, see below. |
| `event: shutdown` | Walera is stopping. `data: {"reason":"service_restart"}`. Reconnect. |
| `:` | Heartbeat comment after 15 s without other frames. |

A `tx` frame:

```json
{
  "tx_id": 757,
  "commit_ts": "2026-10-29T19:10:33.862668Z",
  "changes": [
    {"op": "update", "table": "items", "pk": "1", "data": {"done": true, "id": 1, "title": "buy milk"}}
  ]
}
```

- `op` is `insert`, `update` or `delete`. `pk` is always a string.
- `data` holds only the columns the auth backend allowed, plus the primary
  key. For `update` it is the new row; columns whose large (TOASTed) value
  did not change are left out. `delete` has no `data`.
  [Generated columns](postgres.md#tables) are missing unless the publication
  includes them.
- Value types: `smallint`/`integer`/`real`/`double precision` become JSON
  numbers (but `"NaN"`, `"Infinity"` and `"-Infinity"` are strings),
  `boolean` becomes a boolean, `json`/`jsonb` are embedded as JSON,
  timestamps become RFC 3339 UTC strings,
  `bytea` becomes base64, supported arrays become JSON arrays, and everything else (including `bigint` and
  `numeric`, to keep precision) is a string. Dates and intervals are ISO 8601
  strings (`"2026-02-01"`, `"P1DT2H"`), whatever the settings of the database.
  Dates, timestamps and, from PostgreSQL 17, intervals can also be `"infinity"`
  and `"-infinity"`. RFC 3339 has no years BC or after 9999: such timestamps come as
  PostgreSQL prints them, `"0044-03-15 00:00:00 BC"`.
- An `update` that leaves no allowed column besides the primary key is not
  sent.

## Applying frames

- `initial_data` is an object: table name → array of rows
  ([format](auth.md#snapshot)). Replace local state with it.
- Find rows by table and primary key, compared as strings: `pk` is always a
  string, while a key in the snapshot may be a number. The client must know
  which column is each table's primary key: `pk` carries only its value.
- `insert` and `update` do the same: merge the columns in `data` into the row
  with that key, or create the row if it is absent.
- `delete` removes the row; an absent row is not an error.
- If reopening the stream returns `401`, `403` or `404`, clear what the
  client shows.
- Close the stream when the user logs out:
  [Walera does not learn of it](auth.md#which-credentials-to-give).
- With `EventSource`, `event: error` frames and connection errors reach the
  same `error` listener; only the frames have `data`.

A change may be in both the snapshot and the stream; these rules make that
harmless. An older value may show briefly until the frames after it arrive.

If your backend sends no snapshot, the client loads the state from your API
itself, **every time a stream opens, automatic reconnects included**:

1. Wait for the `200` (the `open` event of `EventSource`).
2. Load the state, keeping the `tx` frames that arrive meanwhile.
3. Replace local state with it, then apply the kept frames in order.

## Error reasons

| Reason | Cause |
| --- | --- |
| `auth_revoked` | A permission refresh denied the stream (401/403/404, table gone from the grant, or a different `user_id`), or the [`expires_at`](auth.md#response) of your backend has come. Reconnect with the user's current credentials. |
| `auth_unavailable` | A permission refresh kept failing after retries. |
| `slow_consumer` | The client did not keep up (its queue filled up). |
| `tx_too_large` | A transaction had more than 10,000 changes for this subscriber, or its frame exceeded 10 MiB. |
| `replication_gap` | Walera started a new replication slot, usually after losing the connection to PostgreSQL; changes committed before it were not streamed. Also when a change this subscriber may see could not be decoded. While the connection is down, open streams stay and carry only heartbeats; new ones get `503`. |
| `multi_root` | A transaction changed two rows of the subscribed table (row streams only). Walera sees this only if the [publication](postgres.md#publication) leaves no changes out. |
| `grants_changed` | A permission refresh returned a different set of tables or columns. |

After any of these, or when the connection drops without one, reconnect: a
new stream starts with a fresh snapshot, or, if your backend sends none, the
client [loads the state again](#applying-frames). A `503` is normal at that
point, and so is a `429` while the old streams are still closing or while many
clients reconnect at the same time; try again after a few seconds.
`EventSource` reconnects by itself only until it gets an answer other than
`200`: then create a new one. It does not show the status either, so telling
`503` or `429` from `401`, `403` or `404` takes a fetch-based client.

## Handshake errors

| Status | When |
| --- | --- |
| `400` | A request body, or an invalid table or primary key (`{"error":"invalid_channel"}`), `since_lsn` (`invalid_since_lsn`) or `X-Request-ID` (`invalid_request_id`). |
| `401` | No credentials, or the auth backend answered `401` (its body is passed through). |
| `403` | The auth backend answered `403` (body passed through), or its grant does not include the table (`{"reason":"not_allowed"}`). |
| `404` | The auth backend answered `404` (body passed through). |
| `429` | Too many streams of this user, or too many being opened, with the same credentials or in all (see [the limits](operations.md#fixed-limits)). |
| `503` | Walera has no replication slot (starting, or PostgreSQL is unreachable), `WALERA_MAX_CONNECTIONS` reached, the auth backend is unreachable or answered anything else, or the stream was interrupted while opening. Sent with `Retry-After: 5`. |

## Delivery guarantees

- **Atomic.** One `tx` frame per committed transaction, containing all of
  that transaction's changes the subscriber may see — never part of one.
- **Ordered.** Frames arrive in commit order. No transaction is sent twice.
- **Complete on open.** A transaction that touches the subscribed row (for a
  table stream, any row of the table) and commits while the backend reads the
  snapshot is in the snapshot, follows it as a `tx` frame, or both. For
  changes to child rows only, see [rule 2](../README.md#writer-side-discipline). Without
  a snapshot, the client gets the same by [loading the state after the stream
  opens](#applying-frames).
- **No silent gaps.** Walera stores nothing and has no `Last-Event-ID`
  replay. When it knows a stream missed something, it closes it with
  `replication_gap` or `multi_root`. A change with a value Walera cannot decode counts
  as missed. Not reported:
  - `TRUNCATE`;
  - a changed primary key: the stream of the old row gets nothing, and a
    table stream gets an `update` with the new key but no `delete` of the old;
  - changes of a table that Walera skips, also when that begins while it runs: it has no
    [usable primary key](postgres.md#tables), a `REPLICA IDENTITY` other than `DEFAULT`,
    or a name that is another table's alias (logged as `relation skipped`);
  - with `publish_via_partition_root`, a delete in a partition with `REPLICA IDENTITY
    USING INDEX`: row streams get nothing, and table streams an empty `pk`
    ([details](postgres.md#partitioned-tables));
  - with synchronous replication, a transaction streamed just before it
    became visible to the query that read the snapshot.

A row subscriber receives a transaction when it touches that row. The frame
then also carries the transaction's other changes in the `public` schema that
the user may see — this is how child rows (an order's line items) reach the
order's subscribers.
