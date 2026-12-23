# Walera

Walera streams PostgreSQL row changes to browsers over Server-Sent Events:
one stream per row (or per table), authorized by your own backend, with
every row filtered down to the columns the user may see.

```
PostgreSQL ──(logical replication)──▶ Walera ──(SSE)──▶ clients
                                        │
                                        └──▶ your auth backend (POST /auth/sessions)
```

It is a single Go binary with no broker and no extra storage. It targets small
projects that want live updates without building change-data-capture
plumbing, and it fails closed: no grant, no data.

## Quick start

You need Docker and Python 3.9+.

1. Start the example auth backend from [docs/auth.md](docs/auth.md#example-backend):
   save it as `auth.py` and run `python3 auth.py`. It listens on port 9000
   and accepts the token `alice-token`.

2. Start PostgreSQL (with a demo table `items`) and Walera:

   ```bash
   docker compose up
   ```

3. Subscribe to row 1 of `items`:

   ```bash
   curl -N -H "Authorization: Bearer alice-token" localhost:8080/sse/v1/items/1
   ```

4. In another terminal, write to the row:

   ```bash
   docker compose exec postgres psql -U walera -c "INSERT INTO items (title) VALUES ('buy milk')"
   docker compose exec postgres psql -U walera -c "UPDATE items SET done = true WHERE id = 1"
   ```

   The `curl` window prints:

   ```
   retry: 15000

   event: tx
   id: 756
   data: {"tx_id":756,"commit_ts":"2026-10-29T19:10:33.780755Z","changes":[{"op":"insert","table":"items","pk":"1","data":{"done":false,"id":1,"title":"buy milk"}}]}

   event: tx
   id: 757
   data: {"tx_id":757,"commit_ts":"2026-10-29T19:10:33.862668Z","changes":[{"op":"update","table":"items","pk":"1","data":{"done":true,"id":1,"title":"buy milk"}}]}
   ```

The compose file points Walera at `http://host.docker.internal:9000`. Set
`WALERA_AUTH_URL` (and `WALERA_TABLES` for your own tables) in your shell to
change that.

## Configuration

Walera reads environment variables only. There is no config file and no
command-line configuration.

| Variable | Required | Default | Meaning |
| --- | --- | --- | --- |
| `WALERA_DATABASE_URL` | yes | | PostgreSQL URL (`postgres://` or `postgresql://`; the key=value form is not accepted), e.g. `postgres://walera:secret@db:5432/app`. Walera adds `replication=database` itself for the replication connection. |
| `WALERA_AUTH_URL` | yes | | Base URL of your auth backend; Walera calls `<url>/auth/sessions`. Must be `https://` unless `WALERA_AUTH_ALLOW_PLAINTEXT=1`. |
| `WALERA_ADDR` | no | `:8080` | Listen address for SSE, health and metrics. |
| `WALERA_PUBLICATION` | no | `walera_pub` | Name of the publication to stream. An unquoted identifier (`[A-Za-z_][A-Za-z0-9_]{0,62}`), not `walera` (the slot name prefix). Folded to lower case, as PostgreSQL does: `MyPub` means `mypub`. |
| `WALERA_TABLES` | no | empty | Comma-separated `schema.table` list, folded to lower case like `WALERA_PUBLICATION`. Used to create the publication when it does not exist; compared against it (warning only) when it does. |
| `WALERA_CORS_ORIGINS` | no | empty | Comma-separated origins allowed to read streams cross-origin, e.g. `https://app.example`. Empty means no CORS headers. |
| `WALERA_AUTH_TTL` | no | `60s` | How often a live stream re-checks its permissions. Go duration, at least `1s`. |
| `WALERA_AUTH_FORWARD_COOKIES` | no | empty | Comma-separated cookie names forwarded from the client to the auth backend. |
| `WALERA_AUTH_FORWARD_HEADERS` | no | empty | Comma-separated header names forwarded from the client to the auth backend. |
| `WALERA_AUTH_ALLOW_PLAINTEXT` | no | `0` | `1` allows an `http://` auth URL. For local development only. |
| `WALERA_MAX_CONNECTIONS` | no | `50000` | Maximum concurrent SSE connections; beyond it new ones get `503`. |
| `WALERA_LOG_LEVEL` | no | `info` | `debug`, `info`, `warn` or `error`. |

Startup fails on any other `WALERA_*` variable, so a typo or an outdated
name never silently falls back to a default. Configuration errors name the
variable but never print its value.

## Subscribing

In a browser, use the [`@walera/client`](clients/js/client/README.md) package:
it opens the stream, applies the frames, and reconnects for a new snapshot when
something was missed. Your backend must send
[`initial_data`](docs/auth.md#snapshot). For TanStack DB use
[`@walera/tanstack-db`](clients/js/tanstack-db/README.md). The rest of this
section describes the protocol, for writing your own client.

| Endpoint | Streams |
| --- | --- |
| `GET /sse/v1/{table}/{pk}` | Transactions that touch one row. |
| `GET /sse/v1/{table}/all` | Transactions that touch any row of the table. |

`{table}` is a table in the `public` schema (lowercase, `[a-z_][a-z0-9_]*`,
at most 64 characters); `{pk}` is the primary-key value as text (at most 256
characters). A row whose primary key is literally `all` cannot be subscribed
to: that path is the table stream. The table must be in the publication and
needs a single-column primary key of type `smallint`, `integer`, `bigint`,
`uuid` or `text`.

Write `{pk}` exactly as PostgreSQL prints it: `42`, not `042`; UUIDs in lower
case with hyphens. With another spelling your backend may still find the row
and send a snapshot, but no change ever arrives.

Request options:

- `Authorization: Bearer <token>` — passed to your auth backend. It may be
  omitted when a forwarded cookie or header carries the credentials
  ([docs/auth.md](docs/auth.md#forwarding-cookies-and-headers)).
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

### Frames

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
- Value types: `smallint`/`integer`/`real`/`double precision` become JSON
  numbers (but `"NaN"`, `"Infinity"` and `"-Infinity"` are strings),
  `boolean` becomes a boolean, `json`/`jsonb` are embedded as JSON,
  timestamps become RFC 3339 UTC strings (or `"infinity"` and `"-infinity"`),
  `bytea` becomes base64, supported arrays become JSON arrays, and everything else (including `bigint` and
  `numeric`, to keep precision) is a string.
- An `update` that leaves no allowed column besides the primary key is not
  sent.

### Applying frames

- `initial_data` is an object: table name → array of rows
  ([format](docs/auth.md#snapshot)). Replace local state with it.
- Find rows by table and primary key, compared as strings: `pk` is always a
  string, while a key in the snapshot may be a number. The client must know
  which column is each table's primary key: `pk` carries only its value.
- `insert` and `update` do the same: merge the columns in `data` into the row
  with that key, or create the row if it is absent.
- `delete` removes the row; an absent row is not an error.
- If reopening the stream returns `401`, `403` or `404`, clear what the
  client shows.
- With `EventSource`, `event: error` frames and connection errors reach the
  same `error` listener; only the frames have `data`.

A change may be in both the snapshot and the stream; these rules make that
harmless. An older value may show briefly until the frames after it arrive.

If your backend sends no snapshot, the client loads the state from your API
itself, **every time a stream opens, automatic reconnects included**:

1. Wait for the `200` (the `open` event of `EventSource`).
2. Load the state, keeping the `tx` frames that arrive meanwhile.
3. Replace local state with it, then apply the kept frames in order.

### Error reasons

| Reason | Cause |
| --- | --- |
| `auth_revoked` | A permission refresh denied the stream (401/403/404, table gone from the grant, or a different `user_id`). |
| `auth_unavailable` | A permission refresh kept failing after retries. |
| `slow_consumer` | The client did not keep up (its queue filled up). |
| `tx_too_large` | A transaction had more than 10,000 changes for this subscriber, or its frame exceeded 10 MiB. |
| `replication_gap` | Walera started a new replication slot, usually after losing the connection to PostgreSQL; changes committed before it were not streamed. While the connection is down, streams stay open and carry only heartbeats. |
| `multi_root` | A transaction changed two rows of the subscribed table (row streams only). |
| `grants_changed` | A permission refresh returned a different set of tables or columns. |

After any of these, or when the connection drops without one, reconnect: a
new stream starts with a fresh snapshot, or, if your backend sends none, the
client [loads the state again](#applying-frames). A `503` is normal at that
point, and so is a `429` while the old streams are still closing; try again
after a few seconds. `EventSource` reconnects by itself only until it
gets an answer other than `200`: then create a new one. It does not show the
status either, so telling `503` or `429` from `401`, `403` or `404` takes a
fetch-based client.

### Handshake errors

| Status | When |
| --- | --- |
| `400` | Invalid table or primary key (`{"error":"invalid_channel"}`), `since_lsn` (`invalid_since_lsn`) or `X-Request-ID` (`invalid_request_id`). |
| `401` | No credentials, or the auth backend answered `401` (its body is passed through). |
| `403` | The auth backend answered `403` (body passed through), or its grant does not include the table (`{"reason":"not_allowed"}`). |
| `404` | The auth backend answered `404` (body passed through). |
| `429` | The user already has 10 open streams, or 10 streams are being opened with the same credentials. |
| `503` | `WALERA_MAX_CONNECTIONS` reached, the auth backend is unreachable or answered anything else, or the stream was interrupted while opening. Sent with `Retry-After: 5`. |

## Delivery guarantees

- **Atomic.** One `tx` frame per committed transaction, containing all of
  that transaction's changes the subscriber may see — never part of one.
- **Ordered.** Frames arrive in commit order. No transaction is sent twice.
- **Complete on open.** A transaction that touches the subscribed row (for a
  table stream, any row of the table) and commits while the backend reads the
  snapshot is in the snapshot, follows it as a `tx` frame, or both. For
  changes to child rows only, see [rule 2](#writer-side-discipline). Without
  a snapshot, the client gets the same by [loading the state after the stream
  opens](#applying-frames).
- **No silent gaps.** Walera stores nothing and has no `Last-Event-ID`
  replay. When it knows a stream missed something, it closes it with
  `replication_gap` or `multi_root`. Not reported:
  - `TRUNCATE`;
  - a changed primary key: the stream of the old row gets nothing, and a
    table stream gets an `update` with the new key but no `delete` of the old;
  - a change that cannot be decoded, such as a timestamp BC or after the year
    9999 (logged as `change skipped`);
  - with synchronous replication, a transaction streamed just before it
    became visible to the query that read the snapshot.

A row subscriber receives a transaction when it touches that row. The frame
then also carries the transaction's other changes in the `public` schema that
the user may see — this is how child rows (an order's line items) reach the
order's subscribers.

### Writer-side discipline

1. **One root row per transaction.** A transaction that changes two different
   rows of the subscribed table (say `orders` 42 and 99) closes the streams of
   both rows with `multi_root`; table (`/all`) subscribers receive it as
   usual. To move a child between roots, touch both in one transaction: both
   rows' clients then get a fresh snapshot.
2. **Touch the root with its children.** A change to a child row reaches the
   root's subscribers only if the same transaction also changes the root row.
   An `updated_at` trigger on the child table does this; it must cover inserts,
   updates and deletes ([example](docs/django.md#trigger-and-publication)).
3. **Do not mix children of different roots.** Walera does not follow
   foreign keys: in a transaction that touches `orders` 42 and a line item of
   order 99, the line item reaches order 42's subscribers. Split such
   writes, unless you are moving a child (rule 1).

## Authorization

Walera never decides access itself. On every subscription, and again every
`WALERA_AUTH_TTL` while it is open, it calls `POST <WALERA_AUTH_URL>/auth/sessions`
with the client's credentials and the channel (`items:1`). Your backend
answers with the user ID and, per table, the columns that user may see.
Anything else — a denial, an error, a timeout — closes or refuses the
stream. Contract and example backend: [docs/auth.md](docs/auth.md). For a Django
project, with triggers, writes and a test: [docs/django.md](docs/django.md).

Table streams (`/all`) reveal every primary key that changes; grant them
only for publicly enumerable tables.

## PostgreSQL requirements

- PostgreSQL 14 or newer with `wal_level = logical`, connected directly (not
  through PgBouncer).
- A role with the `REPLICATION` attribute. Walera itself needs no `SELECT` on
  the published tables (it does not copy initial data).
- A publication listing tables explicitly (`FOR TABLE …`), or `WALERA_TABLES`
  so Walera creates one. `FOR ALL TABLES` and `FOR TABLES IN SCHEMA` are
  refused.

Details: [docs/postgres.md](docs/postgres.md).

## Health and metrics

| Endpoint | Purpose |
| --- | --- |
| `GET /healthz` | `200` while Walera is streaming from PostgreSQL, otherwise `503`. |
| `GET /readyz` | Same check, cached and refreshed every 5 s. Does not call the auth backend. |
| `GET /metrics` | Prometheus metrics. |

Metrics: `walera_subscribers_active`, `walera_events_sent_total`,
`walera_subscriber_disconnects_total`, `walera_auth_requests_total`,
`walera_pg_connection_status`, plus the Go runtime and process collectors.
Alerts, limits, logs and shutdown: [docs/operations.md](docs/operations.md).
How it works inside: [docs/architecture.md](docs/architecture.md).

## Development

Go 1.26; Docker for the integration tests; Node.js 22.6+ for them and the
JavaScript client.

```bash
make test                                       # unit tests with -race
make testbin/cdc-sse && make test-integration   # end-to-end against PostgreSQL in Docker
make lint                                       # golangci-lint
(cd clients/js && npm ci && npm run build && npm test)   # JavaScript packages
```

## License

MIT — see [LICENSE](LICENSE).
