# Architecture

## Pipeline

```
PostgreSQL
    │  logical replication (pgoutput, temporary slot)
    ▼
┌──────────────────────────────┐
│ WAL reader          internal/wal
│  one goroutine owns the      │
│  replication connection:     │──── standby status every 5 s
│  receive, decode, build tx   │
└──────────────┬───────────────┘
               │ committed transactions (channel, 128)
               ▼
┌──────────────────────────────┐
│ Router           internal/router
│  find subscribers by         │
│  table:pk and table,         │
│  filter by whitelist,        │
│  encode frame, enqueue       │
└──────┬───────────────┬───────┘
       │ non-blocking  │
       ▼               ▼
┌─────────────┐  ┌─────────────┐
│ stream loop │  │ stream loop │   internal/sse, one per client
│ queue → SSE │  │ queue → SSE │   (the HTTP handler goroutine)
└─────────────┘  └─────────────┘
       ▲
       │ handshake and refresh: POST /auth/permissions   internal/auth
```

1. **WAL reader.** A single goroutine connects with `replication=database`,
   creates a temporary slot and receives `pgoutput` messages. It assembles
   `BEGIN … COMMIT` into one transaction, decodes values into JSON types and
   hands the committed transaction to the router. Here a table gets its
   [alias](../README.md#table-aliases): the router and the frames have only that name.
2. **Router.** For each transaction it collects every row subscriber
   (`public.items:1`) and table subscriber (`public.items`) touched by any
   change, filters the transaction and encodes one `tx` frame for all whose
   whitelists agree on [the tables it touched](#filtering), and offers it to the
   subscribers' queues. Offering never blocks.
3. **Stream loop.** Each client's HTTP handler goroutine owns its response.
   It writes queued frames (several at once when they pile up), heartbeats
   when idle, and the final `error` or `shutdown` frame.

## Opening a stream

The subscriber is registered before the backend reads its snapshot, so no
transaction can fall between the two:

1. Refuse if there is no replication slot: a snapshot would look live and never
   change. Take a connection slot and check that the client sent credentials.
   Take, or wait for, one of the [opening slots](operations.md#fixed-limits) of these
   credentials and one of the 200 for all clients together. Both are kept until the
   backend has answered for the last time (step 4): answers can be large, and the user
   is unknown until the first one.
2. Register with the router, starting at the last WAL position processed by now, not
   on arrival: a change that passed during the wait will be in the snapshot and must
   not cost a second one. Refuse if the slot has gone meanwhile, or if a new one starts
   before that last position (after a failover): the stream would skip changes.
   Without a grant the router keeps nothing for the subscriber; it only notes
   that a matching transaction passed.
3. Call the auth backend with the client's credentials. Check the per-user limit and
   that the grant contains the table, by its alias if it has one.
4. `Activate` installs the grant, starts delivery into the queue and tells
   whether a transaction was missed. If one was and the answer had a snapshot,
   call the backend again: delivery is on now, so the second snapshot cannot
   be older than the stream.
5. Forget the credentials, start the refresh, free the opening slot, send the headers
   and the snapshot, release it, and enter the stream loop.

If the subscriber is dropped before step 5, the backend call is cancelled and
the client gets `503`, so shutdown does not wait for a slow backend.

## One owner for the replication connection

`pgconn.PgConn` is not safe for concurrent use, so only the reader goroutine
touches it. It wakes up at least every 5 s to send a standby status update, which
asks PostgreSQL for a reply. When the router is busy and the hand-off channel is
full, the reader keeps sending those updates while it waits, so PostgreSQL does not
hit `wal_sender_timeout` and cut the connection. Back-pressure therefore slows
reading instead of losing the connection.

If the connection fails, stays silent for 60 s while the reader listens, or
PostgreSQL reports an error or a missing publication on it, the reader reconnects
with backoff (1 s up to 30 s) and a new temporary slot. Transactions committed in
between are not replayed, so after creating any slot, including the first, and before
starting replication it closes every registered subscriber with
`replication_gap`. Whoever registers later reads a snapshot newer than the
slot.

## Filtering

The handshake answer is a whitelist: table → allowed columns. For every
subscriber and transaction the router:

- skips changes in other schemas and in tables the whitelist does not list;
- keeps only allowed columns, plus the primary key;
- drops an update left with no allowed column besides the key;
- sends nothing unless the subscriber's own row (or, for table streams, a
  row of its table) survived filtering;
- for row subscribers, closes the stream with `multi_root` when the
  transaction changed two different rows of the subscribed table, because the
  other row's children would otherwise reach this subscriber;
- closes the stream with `replication_gap` when it would send a change that could
  not be decoded: which columns changed is then unknown.

Subscribers share a frame only if their whitelists list the same columns of every
table the transaction touched, so nobody gets a frame shaped by a grant that differs
there. The cost of a transaction therefore grows with the number of whitelists that
differ in its tables: give users of one role the same tables and columns.

## Refresh

Every TTL, each stream asks the auth backend again, with the `user_id` of the
handshake answer and the shared secret. The whitelist never changes during a
stream, because a client cannot patch its state to a different grant: a
changed or denied grant ends the stream (reasons and retries:
[docs/auth.md](auth.md#status-codes)). Frames still queued when a stream ends
are discarded, so nothing sent under an old grant leaks after a revocation.

`expires_at` has a timer of its own, which also fires while a refresh waits for its next
attempt. Timers stand still while the host is suspended, so every refresh compares the
clock as well: such a stream ends at the first refresh after the host is back.

## Slow consumers

A client gets a bounded queue (64 frames for a row stream, 512 for a table
stream) and a 5 s deadline for every 64 KiB written, so a large snapshot can
reach a slow but live client. A full queue or a missed deadline ends that
stream with `slow_consumer`. On Linux the kernel keeps at most about 128 KiB
unsent for a connection, so writes to a client that has stopped reading soon
block and meet the deadline. On a busy stream the queue fills before that: with
1,000 frames of 300 bytes a second a table stream survives a pause of 1 s, but
not of 2 s. On HTTP/2 a stream's deadline cannot free a connection whose client
stopped reading, so the server also closes any connection that accepts no bytes
for 5 s. Neither the router nor the WAL reader ever waits for a client.

## Shutdown

`SIGTERM`, or a failing part such as the HTTP server, cancels the context
every long-running goroutine shares, so the WAL reader and the router's
ingest loop stop at once; the replication connection closes and the slot is
dropped. Meanwhile the router marks every subscriber `shutdown` (later
arrivals too), and each stream loop writes `event: shutdown` and returns; the
HTTP server stops accepting connections and waits for them. A 10 s timer
forces exit if anything hangs, and so does a second signal.

## Security decisions

- **Fail closed.** No credentials, no grant, an unreachable or confused
  auth backend, an unknown table: the stream is refused or ended. There is
  no cached or default grant and no circuit breaker that opens access. Every
  check asks the backend; equal answers only share one parsed copy in memory.
- **Credentials are used once.** After the opening Walera neither uses nor stores them:
  `Authorization`, `Cookie` and forwarded headers are removed from the request, which
  lives as long as the stream. A dump of its memory can still show those of clients
  that are connected or were a moment ago, because Go's `net/http` holds on to them while
  a connection lives: over HTTP/1.1 the raw request stays in the buffer, also in that of
  an idle connection to the auth backend, and over HTTP/2, usually from your proxy, recent
  headers stay in the compression table. So give Walera short-lived ones.
- **Nothing sent to a stranger.** Redirects from the auth backend are not followed, so
  neither credentials nor the secret travel to another host. Plain `http://` to the
  backend needs an explicit opt-in.
- **Nothing sensitive in logs or errors.** Row data, tokens, cookies and
  secrets are never logged; primary keys and user IDs are. Configuration
  errors name the variable, not its value; that includes the database URL.
- **No broad publications.** `FOR ALL TABLES` and `FOR TABLES IN SCHEMA`
  are refused at startup: every streamed table is listed on purpose.
- **Strict configuration.** Unknown `WALERA_*` variables and unknown keys in the
  configuration file stop startup.
- **Bounded resources.** Limits of connections, of streams per user and of streams being
  opened (with the same credentials and in all), queue sizes, and caps on frames and on
  answers of the auth backend keep one client from exhausting the process. Requests with
  a body are refused, and every write to a client has a deadline.

## Packages

| Package | Role |
| --- | --- |
| `cmd/cdc-sse` | Entry point, `--config`, `--healthcheck`, `--dev-log`. |
| `internal/app` | Configuration from the environment and a file, PostgreSQL startup checks, wiring, HTTP server, shutdown. |
| `internal/wal` | Replication reader, `pgoutput` decoding, value mapping. |
| `internal/router` | Subscriber index, per-transaction routing and filtering. |
| `internal/sse` | HTTP handlers, handshake, stream loop, frame encoding, CORS. |
| `internal/auth` | Auth backend client, whitelist, refresh loop. |
| `internal/limits` | Limits of connections, of streams per user and of streams being opened. |
| `internal/health` | `/healthz`, `/readyz`, `/metrics`. |
| `internal/metrics` | Prometheus registry. |
| `internal/config` | Error formatting, connection errors without the database URL. |
