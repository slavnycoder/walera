# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).
Before 1.0.0 a minor version may break compatibility.

Walera and its JavaScript packages, `@walera/client` and `@walera/tanstack-db`, share the
minor version: 0.3.x works with 0.3.x. Patch versions are released separately.

## [Unreleased]

### Added

- `docs/operations.md` has a [Capacity](docs/operations.md#capacity) section: how much one
  and two CPUs carry, measured with the new load stand (`make bench-capacity`).

### Fixed

- A client that stops reading, a laptop gone to sleep for example, is dropped with
  `slow_consumer` when a write to it stays blocked for 5 s. Writes now block once about
  128 KiB wait in the kernel; it used to be up to 4 MB, and a few hundred such clients could
  exhaust the memory. The price: on a busy stream a live client may pause for less long,
  because its queue fills before the 5 s are over. With 1,000 frames of 300 bytes a second
  on a table stream 1 s is still fine, 2 s no longer; it used to take 4 s. Linux only.
- Clients about four times slower are kept: the write limit is 64 KiB in 5 s instead of
  256 KiB. On every system.
- A transaction with too many changes for a stream no longer closes it with
  `replication_gap` when one of the changes could not be decoded; the reason is
  `tx_too_large`.

### Changed

- Streams whose `tables` the backend sends with the same text share one copy of them, and a
  re-check with an unchanged answer no longer parses them. With 50 tables of 30 columns
  reading such an answer takes about a tenth of the CPU time it did, and each further stream
  about 140 KB less memory.
- Streams share the work on a transaction when their grants agree on the tables it touched.
  They used to share it only when the whole grants were equal.
- Walera reads the memory limit of its container or systemd unit. It sets the limit of the Go
  runtime accordingly, and lowers the default of `WALERA_MAX_CONNECTIONS` to what fits: new
  clients get `503` instead of the kernel ending every stream. See
  [Memory](docs/operations.md#memory).

## [0.3.0] - 2026-12-24

### Changed

- **Breaking:** `/readyz` answers exactly like `/healthz`: `200` with an empty body, or `503`
  with `pg disconnected`. The JSON body is gone; the status codes are the same. The `503`
  body of `/healthz` now ends with a newline.
- **Breaking:** `/healthz`, `/readyz` and `/metrics` send no CORS headers. They are not for
  browsers, and the public proxy should not pass them.
- The log messages `HandleInsert error; change skipped`, `HandleUpdate error; …` and
  `HandleDelete error; …` are one now: `change skipped`. Its `error` names the operation and
  the table, or the table's OID if Walera skips that table.
- `WALERA_PUBLICATION` may be `walera`: PostgreSQL never confuses it with a slot name.
- The startup logs about free replication slots no longer have `slot_headroom_min`: it was
  always 2.

### Removed

- **Breaking:** the `since_lsn` parameter of a stream. It is ignored like any unknown
  parameter: a stream starts at the last position Walera has processed. No frame carries
  a position to pass there, and a wrong value silently hid changes.

### Fixed

- A `bytea` value over 64 MiB no longer closes the streams that must not see its column.
  The ones that would have got it are closed with `tx_too_large`, not `replication_gap`.

## [0.2.1] - 2026-12-24

### Security

All of this concerns 0.2.0. The first two entries are leaks to users: update if their
conditions can apply to you.

- A row stream could receive child rows of another row. This took a transaction that
  changed two rows of the subscribed table, the other one with a value in any column
  that Walera could not read, such as a timestamp BC or after the year 9999. Walera then
  missed the second row and did not close the stream with `multi_root`. Only tables and
  columns granted to the user were sent. The stream is closed now.
- A column the user was not granted could be sent. This affected published tables with
  `REPLICA IDENTITY USING INDEX` on a single column of type `smallint`, `integer`,
  `bigint`, `uuid` or `text`: Walera took that column for the primary key and sent its
  value to everyone who was granted the table. Row streams were matched by it too: with an
  index on `user_id`, a stream of row 42 could receive the changes of another row that had
  42 there, in all granted columns, together with child rows from the same transaction.
  Such tables are skipped now.
- Parts of an answer of the auth backend, which can be row data, could get into the log.
  This took a backend whose answers were longer than their `Content-Length` or not valid
  HTTP. The log now names only the problem.
- Clients, also without credentials, could keep connections busy without limit. Requests
  with a body are refused now, and a client has 5 s to take any response that is not a
  stream.
- Opening streams was limited only per credentials, so one client could fill the memory
  with answers of the auth backend. There is a limit for all clients together now.

### Fixed

- Timestamps BC or after the year 9999 are sent as text; the whole change was left out
  before.
- A change with a value that cannot be decoded closes the streams that would have got it
  with `replication_gap`; they missed it unnoticed before.
- A large transaction no longer takes extra processor time for every stream that receives
  it. The log line `subscriber dropped: tx_too_large` has lost its field `filtered_count`.
- A stream no longer gets `503` because the auth backend has just closed an idle
  connection: Walera asks again.
- Forwarded cookies reach the auth backend exactly as they came. Quotes around a value
  were removed, and cookies with a quote or a backslash inside were dropped.
- `WALERA_CORS_ORIGINS` entries with a default port, such as `https://app.example:443`,
  match now.
- Cross-origin requests may carry `Last-Event-ID`, which some clients send when they
  reconnect. Browsers blocked them before.
- A `lock_timeout` set for the database or the role no longer keeps Walera from creating
  its replication slot.
- The startup check looks at the role that logs in, not at one set with
  `ALTER ROLE … SET role`.
- `--healthcheck` ignores `HTTP_PROXY`.
- `walera_subscribers_active` and `walera_events_sent_total` are there from the start,
  with the value 0.

### Changed

These can stop or alter an existing setup:

- Tables with `REPLICA IDENTITY USING INDEX` are skipped, like those with `FULL` or
  `NOTHING`: set them to `DEFAULT` ([docs/postgres.md](docs/postgres.md#tables)).
- Requests with a body get `400`, also a `GET`. Over HTTP/1.1 `Transfer-Encoding: chunked`
  counts as a body even if it is empty; over HTTP/2 only a body with a stated length is
  refused. `OPTIONS *` gets `400` too.
- `HEAD` on a stream address gets `405`. It opened a stream that sent nothing.
- An answer of the auth backend with `null` for the columns of a table is refused like
  any unusable one. It granted the primary key alone; send `[]` for that.
- A `WALERA_DATABASE_URL` with a parameter that cannot be read, for example because of a
  `;`, stops startup. The parameter was ignored before, even if it was `sslmode`.
- `WALERA_CORS_ORIGINS` entries that can never match, with a `*` or with letters outside
  ASCII, stop startup.
- With `WALERA_TABLES` naming a partitioned table without partitions, the first start stops
  with `has no tables`, like every later one. It succeeded before.
- Connecting to PostgreSQL at startup ends after 30 s per address, even with a longer
  `connect_timeout`, and the startup checks 30 s after that. Walera then exits and names
  the step it waited for.
- At most 200 streams per instance can be in the middle of opening at once; the number of
  open streams is limited as before. The others wait up to 10 s and then get `429`, for
  example when all clients reconnect after a restart of PostgreSQL
  ([docs/operations.md](docs/operations.md#health-and-readiness)).

Nothing to do for these:

- Walera warns at startup when the connection to PostgreSQL does not verify the server
  ([docs/postgres.md](docs/postgres.md#tls)), and when a publication it has just created
  differs from `WALERA_TABLES`, as with a partitioned table.
- It also warns about a publication with a `WHERE`, or without `insert`, `update` or
  `delete`: child rows of one row can then reach the subscribers of another
  ([docs/postgres.md](docs/postgres.md#publication)).
- Messages of Go's HTTP server are JSON lines like the rest of the log.
- Streams and refusals are sent with `Cache-Control: no-store`.

## [0.2.0] - 2026-12-24

First public version, numbered like the JavaScript packages.

- Streams of one row with its children, or of a whole table, over Server-Sent Events: one
  frame per committed transaction, cut down to the columns the user may see
  ([docs/protocol.md](docs/protocol.md)).
- Permissions and the first snapshot come from your own backend,
  `POST /auth/permissions`, and are checked again while a stream is open
  ([docs/auth.md](docs/auth.md)).
- Logical replication from PostgreSQL 15 or newer through a temporary slot
  ([docs/postgres.md](docs/postgres.md)).
- Configuration by environment variables and an optional TOML file, with table aliases
  ([README](README.md#configuration-file)).
- Prometheus metrics, health checks and limits per instance
  ([docs/operations.md](docs/operations.md)).
