# Operations

## Running

Walera ships as a distroless, non-root image that listens on port 8080:

```bash
docker run --rm -p 8080:8080 \
  -e WALERA_DATABASE_URL='postgres://walera:secret@db.internal:5432/app' \
  -e WALERA_AUTH_URL='https://api.example.com/internal' \
  -e WALERA_AUTH_SECRET="$WALERA_AUTH_SECRET" \
  ghcr.io/slavnycoder/walera:latest
```

[The secret](auth.md#the-secret) is the one your auth backend knows. The configuration is
in environment variables and an optional file (see the
[README](../README.md#configuration)). Walera ignores the service-link
variables Kubernetes injects for a Service named `walera` or `walera-…`
(for example `walera-postgresql`): names ending in `_SERVICE_HOST`,
`_SERVICE_PORT[_<name>]`, `_PORT` or `_PORT_<n>_<TCP|UDP|SCTP>[_PROTO|_PORT|_ADDR]`,
such as `WALERA_POSTGRESQL_SERVICE_HOST` or `WALERA_PORT_8080_TCP_ADDR`.
Every other unknown `WALERA_*` variable stops startup.

The listener speaks HTTP/1.1 and unencrypted HTTP/2 (h2c) and has no TLS.
Put a reverse proxy in front for TLS, and disable response buffering for
`/sse/` there (Walera sends `X-Accel-Buffering: no` for nginx). The proxy must
not add a body to `GET` requests: Walera refuses them. Over HTTP/1.1 a `GET` with
`Transfer-Encoding: chunked` counts as one with a body, even if the body is empty.
Keep the proxy's read timeout above 30 s: a stream can wait 10 s for
[its turn to open](#fixed-limits) and then take two auth backend calls of up to
10 s each.

Between a proxy on the same network and Walera prefer HTTP/1.1 (nginx:
`proxy_http_version 1.1`, the default only since 1.29.7): h2c costs about twice the
CPU time for the same frames. Browsers still get HTTP/2 from the proxy, but each stream
takes a connection to Walera, and one proxy address has about 28,000 ports by default on
Linux.

Let the public proxy pass only `/sse/`: `/metrics`, `/healthz` and `/readyz` answer
without credentials on the same port.

Browsers send all streams of a page, and often of several tabs, over one HTTP/2
connection. If a user may have more than about 100 streams, raise the proxy's limit
of streams per connection too (nginx: `http2_max_concurrent_streams`, 128 by
default); beyond it further requests to that host wait.

Three flags exist besides the environment:

- `--healthcheck` — request `/healthz` at the configured address (127.0.0.1 when
  the host is empty or a wildcard) and exit 0 on `200`, 1 otherwise. The image has no shell or
  curl, so use this for container health checks:

  ```yaml
  healthcheck:
    test: ["CMD", "/cdc-sse", "--healthcheck"]
    interval: 10s
  ```

- `--config` — path of the [configuration file](#configuration-file). `--healthcheck` takes
  it too, but needs it only for an address set in a file elsewhere.
- `--dev-log` — human-readable console logs instead of JSON.

## Configuration file

Mount the file read-only as `/walera/walera.toml`, where the image looks for it. The
database URL and the auth secret stay in the environment:

```yaml
services:
  walera:
    image: ghcr.io/slavnycoder/walera:latest
    command: ["--config", "/walera/walera.toml"]
    environment:
      WALERA_DATABASE_URL: ${WALERA_DATABASE_URL}
      WALERA_AUTH_SECRET: ${WALERA_AUTH_SECRET}
    volumes:
      - ./walera.toml:/walera/walera.toml:ro
```

`command` is optional here, but with it Walera refuses to start without the file. Without
it a missing file is only logged (`no walera.toml in the working directory`), and Walera
runs on the environment alone, without your [aliases](../README.md#table-aliases).

In Kubernetes put the file into a `ConfigMap` under the key `walera.toml`, mount it as a
volume at `/walera`, set `args` like `command` above, and take `WALERA_DATABASE_URL` and
`WALERA_AUTH_SECRET` from a `Secret`.

- The image runs as UID 65532, so the file must be readable by others (`chmod 644`).
- `configuration file: read …: is a directory` usually means that the file did not exist on
  the host: Docker then creates a directory in its place.
- Restart Walera after an edit (`docker compose restart walera`): `docker compose up`
  may not notice a change inside a mounted file.
- Set an address other than `:8080` with `WALERA_ADDR`, not in the file: `--healthcheck`
  reads the file at every probe, so an edit could fail the probe of a healthy Walera
  before its restart.
- Give all instances the same file; aliases are added in [this order](auth.md#adding-an-alias).

## Running several instances

Instances share nothing: start as many as you need with the same configuration and
put a load balancer in front.

What more instances give you:

- **Availability.** When one stops, only its clients reconnect. They get a fresh
  snapshot through another instance, so sticky sessions are not needed.
- **Connections and delivery.** Both are divided between the instances; each filters and
  encodes a transaction once per different set of allowed tables and columns it serves.

They do not help with a heavy write load: every instance decodes the whole
stream of changes, and PostgreSQL does that work once more for each of them.

Keep in mind:

- **PostgreSQL.** Every instance takes one replication slot and one WAL sender;
  [leave spare ones](postgres.md#server-settings) for a rolling update. An instance
  without a slot answers `503` on `/readyz` and keeps trying; the others are not
  affected.
- **Restarts of PostgreSQL.** After a restart or a failover the clients of all
  instances reconnect at about the same time: more instances do not soften that load
  on the auth backend.
- **Balancer.** Send new streams to the instance with the fewest connections
  (nginx: `least_conn`) and only while its `/readyz` answers `200`: otherwise it
  refuses them with `503`. Open-source nginx has no active health checks: let it
  try one more instance with `proxy_next_upstream error timeout http_503` and
  `proxy_next_upstream_tries 2`, and set `max_fails=0` on every `server`, or a
  single `503` takes that instance out for 10 s. Walera also answers `503` when the
  auth backend fails, so those handshakes are repeated on another instance too.
  Open streams do not move, so a new instance fills up as clients reconnect.
- **Limits are per instance.** With three instances a user can have up to three
  times `WALERA_MAX_STREAMS_PER_USER` streams.
- **Metrics are per instance.** Scrape each one directly, not through the balancer.

## Health and readiness

| Endpoint | `200` | `503` |
| --- | --- | --- |
| `GET /healthz`, `GET /readyz` | Connected to PostgreSQL and has a replication slot. | Body `pg disconnected`. |

Both are the same check, made on each request, and it covers PostgreSQL
only. Neither calls the auth backend, so an auth outage does not take Walera
out of rotation — it refuses new streams with `503` instead.

When the replication connection drops, Walera reconnects by itself with
backoff (1 s doubling to 30 s, with jitter) and the endpoints turn `503`
meanwhile. So do new streams: without a slot a snapshot would look live and never
change. Open streams stay until the new slot exists.

A network that is lost without an error is noticed within about a minute: Walera asks
PostgreSQL for an answer every 5 s, and 60 s without one count as a lost connection.
Until then the endpoints answer `200`. A healthy PostgreSQL answers in time even while
it decodes a huge transaction: at most 39 s passed in a test with 4000 `CREATE TABLE`.
Connecting again gives up after 30 s per address, or after a shorter `connect_timeout`
in `WALERA_DATABASE_URL`, and is repeated. Creating the slot after that has no limit,
since it waits for open transactions; the endpoints answer `503` meanwhile.

The port opens only after the
[startup checks](postgres.md#what-walera-checks-at-startup): until then probes get no
connection. From then on, and after a reconnect, the endpoints stay `503` until the new slot
exists. PostgreSQL creates it only after the write transactions open at that
moment have finished, so one long transaction delays it
(log: `creating replication slot; waiting for open transactions to finish`).
A restart does not help and starts the wait again: do not let a liveness
check restart Walera during it.

Walera closes every stream with `replication_gap` each time it creates a slot,
on every reconnect attempt, even if replication then fails to start. All clients
then reconnect at once, and the auth backend has to serve a snapshot for each
stream. At most 200 streams per instance open at the same time; the others wait up
to 10 s and then get `429`. Clients must retry with a growing, random pause, as
`@walera/client` does. Until all are back it takes at least streams × answer time
of the backend / 200: about two minutes for 50,000 streams on one instance at 0.5 s.

## Metrics

`GET /metrics` serves these, plus the standard Go runtime and process
collectors:

| Metric | Type | Labels |
| --- | --- | --- |
| `walera_subscribers_active` | gauge | `type`: `exact`, `wildcard` — includes streams still being opened, but not those waiting for their turn |
| `walera_events_sent_total` | counter | `type`: `exact`, `wildcard` — `tx` frames written |
| `walera_subscriber_disconnects_total` | counter | `reason`: `client_closed`, `slow_consumer`, `tx_too_large`, `shutdown`, `auth_revoked`, `auth_unavailable`, `grants_changed`, `replication_gap`, `multi_root` — opened streams only |
| `walera_auth_requests_total` | counter | `result`: `ok`, `unauthorized`, `forbidden`, `not_found`, `unavailable` (handshakes and refreshes) |
| `walera_pg_connection_status` | gauge | `1` has a replication slot, `0` disconnected or still creating the slot |

Useful queries:

```promql
sum by (type) (walera_subscribers_active)
sum by (type) (rate(walera_events_sent_total[5m]))
sum by (reason) (rate(walera_subscriber_disconnects_total[5m]))
sum by (result) (rate(walera_auth_requests_total[5m]))
```

Example alerting rules:

```yaml
groups:
  - name: walera
    rules:
      - alert: WaleraPostgresDisconnected
        expr: walera_pg_connection_status == 0
        for: 1m
        annotations:
          summary: Walera is disconnected or still creating its slot; no changes are streamed.
      - alert: WaleraAuthBackendFailing
        expr: |
          sum(rate(walera_auth_requests_total{result="unavailable"}[5m]))
            / sum(rate(walera_auth_requests_total[5m])) > 0.05
        for: 5m
        annotations:
          summary: More than 5% of auth backend calls fail; streams are refused or dropped.
      - alert: WaleraNearlyFull
        expr: sum without (type) (walera_subscribers_active) > 45000 # 90 % of WALERA_MAX_CONNECTIONS
        for: 5m
        annotations:
          summary: Near the limit of connections; beyond it new streams get 503.
      - alert: WaleraSlowConsumers
        expr: increase(walera_subscriber_disconnects_total{reason="slow_consumer"}[15m]) > 10
        annotations:
          summary: Clients are being dropped for not keeping up.
      - alert: WaleraReplicationGap
        expr: increase(walera_subscriber_disconnects_total{reason="replication_gap"}[15m]) > 0
        annotations:
          summary: Replication was interrupted and all streams were closed, or a value could not be decoded (log `change skipped`) and only the streams that would have got it.
```

## Shutdown

On `SIGTERM` or `SIGINT`, at the same time:

- the WAL reader stops and closes the replication connection, which drops
  the temporary slot; no further transactions are routed;
- the HTTP server stops accepting connections and waits up to 9 s for open
  streams to finish;
- every open stream gets `event: shutdown` (`{"reason":"service_restart"}`),
  unless it is in the middle of a large frame, and closes; streams still
  opening get `503`. Clients reconnect elsewhere or later.

This normally takes well under a second, and the exit status is 0. If it is not done
after 10 s, or if Walera stopped because of an error, such as a busy `WALERA_ADDR`, the
status is 1. A second signal kills Walera at once. Give the container at least 10 s to
stop (the `docker stop` default).

## Fixed limits

Only `WALERA_MAX_CONNECTIONS` and `WALERA_MAX_STREAMS_PER_USER` are configurable.
All limits are per instance.

| Limit | Value | When exceeded |
| --- | --- | --- |
| Concurrent connections | `WALERA_MAX_CONNECTIONS` (50,000, or [what fits the memory](#memory)) | `503`, `Retry-After: 5` |
| Streams per `user_id` | `WALERA_MAX_STREAMS_PER_USER` (100) | `429` |
| Streams being opened with the same credentials | 10 at once; the rest wait up to 10 s, at most `WALERA_MAX_STREAMS_PER_USER` in all | `429` |
| Streams being opened in all | 200 at once; the rest wait within the same 10 s | `429` |
| Queued frames per row stream | 64 | stream ends with `slow_consumer` |
| Queued frames per table stream | 512 | stream ends with `slow_consumer` |
| Time to write 64 KiB to a client | 5 s | stream ends with `slow_consumer` |
| Time to take any other response, such as `/metrics` | 5 s | connection closed; over HTTP/2 the stream |
| HTTP/2 connection accepting no bytes | 5 s | connection closed with all its streams |
| Changes per transaction, per subscriber (after filtering) | 10,000 | stream ends with `tx_too_large` |
| `tx` frame size | 10 MiB | stream ends with `tx_too_large` |
| Heartbeat interval | 15 s | |
| Auth backend timeout | 10 s to open, 2 s to refresh | handshake `503`; refresh retried |
| Auth response body | 10 MiB | treated as unavailable |
| Auth refresh retries | 1 s, 3 s, 9 s | stream ends with `auth_unavailable` |
| Request headers | 16 KiB | `431` |
| Request body | none | `400` |
| Shutdown | 10 s | exit status 1 |

A stream that misses the write limit, or is closed in the middle of a large
frame, ends without a final `error` or `shutdown` frame.

Memory peaks at about three copies of a snapshot per stream being opened, for at most
200 streams at a time. An open stream holds one copy until its client has taken it,
which a slow client can draw out for minutes; nothing of it stays after that. Plan for
600 times your usual snapshot for the openings, plus one for each open stream whose
client is still receiving its snapshot. One user can hold up to
`WALERA_MAX_STREAMS_PER_USER` snapshots: lower the limit if yours are large.

## Capacity

The highest load at which 99 % of the frames arrived within a second of the commit and none
was lost. Measured with `make bench-capacity` on whole cores of a Ryzen 7 5700X, PostgreSQL
19 on the same machine; a cloud vCPU is usually slower.

| Load | 1 CPU, 256 MB | 2 CPUs, 512 MB |
| --- | --- | --- |
| 1,000 streams of one table, equal grants | 900 tx/s | 1,500 tx/s |
| The same, all grants different in that table | 130 tx/s | 170 tx/s |
| 3,000 streams, each of its own row, one row per transaction | 21,000 tx/s | 20,000 tx/s |
| A mix: 78 % row streams, 20 % table streams, 2 % clients that stop reading and are dropped | 3,500 streams, 87 tx/s | 7,000 streams, 170 tx/s |
| Rows in one `UPDATE` before the other streams wait over a second | about 150,000 | about 150,000 |
| Rows in one `UPDATE` before Walera runs out of memory; the other streams wait for seconds | 400,000 | 820,000 |

More CPUs for Walera do not help streams of single rows: PostgreSQL decodes the WAL for it in
one process, and that is the limit. Spare CPUs for PostgreSQL do. The mix ends at the default
[limit of connections](#memory). The `UPDATE`s had three short columns and 100 streams open:
with more of either, fewer rows fit.

## Memory

An open stream takes about 60 KB, more with a large grant that no other stream shares.
Beyond its memory limit the kernel kills Walera and ends every stream, so Walera reads the
limit of its container or (cgroup v2 only) systemd unit at startup:

- The Go runtime collects garbage harder from 90 % of it. `GOMEMLIMIT` overrides this.
- `WALERA_MAX_CONNECTIONS`, unless you set it, is at most 90 % of the limit divided by 64 KB:
  3,686 streams with 256 MB. Further clients get `503`, without a log line or a metric:
  [watch the number of streams](#metrics). A number of your own that does not fit only logs
  a warning.

Snapshots come on top, see above. So does a transaction, held in memory until it commits even
if nobody watches its tables: up to 1 KB per changed row of a few columns, several times that
with 20 or more columns or long values. If you have bulk updates, set
`WALERA_MAX_CONNECTIONS` lower, give Walera more memory or split the update.

## Logs

JSON lines on stderr. Logs carry identifiers — user ID, primary key, channel,
subscriber ID, client IP — but never row data, tokens, cookies, forwarded
header values, the auth secret or `initial_data`. Messages worth watching:

| Message | Level | Meaning |
| --- | --- | --- |
| `WALERA_MAX_CONNECTIONS does not fit the memory limit: Walera may run out of memory` | warn | You set more `connections` than `fit`, the number Walera would choose for `memory_bytes`, the [limit](#memory). Set fewer or give Walera more memory. |
| `the memory limit allows fewer connections; set WALERA_MAX_CONNECTIONS to choose the number` | info | Walera now takes at most `connections`, the number that fits `memory_bytes`, the [limit](#memory); put 90 % of it into the [alert](#metrics) `WaleraNearlyFull`. |
| `connecting to PostgreSQL for the startup checks` | info | If nothing follows, PostgreSQL does not answer. Walera gives up after 30 s per address. |
| `the connection to PostgreSQL does not verify the server; set sslmode=verify-full (docs/postgres.md#tls)` | warn | Somebody in the network could read or change what PostgreSQL sends. Harmless on a private network (see [docs/postgres.md](postgres.md#tls)). |
| `creating the publication; waiting for locks on its tables` | info | If `publication created` does not follow, another transaction holds a lock on one of the tables. Walera gives up 30 s after the checks began. |
| `WAL reader: transient error; reconnecting` | warn | Replication connection lost, not established, or without any answer from PostgreSQL for 60 s; or PostgreSQL reported an error, for example that the publication is missing (SQLSTATE `55000`, up to PostgreSQL 17 `42704`). An error that PostgreSQL reports in the running replication is logged with its SQLSTATE only, since its text can quote row data: look in the PostgreSQL log. Errors of connecting are logged in full. Streams are closed with `replication_gap` once it is back. |
| `creating replication slot; waiting for open transactions to finish` | info | Nothing is streamed until `replication started`. If that takes long, look for a long write transaction in `pg_stat_activity`. |
| `replication gap: subscribers dropped` | warn | A new replication slot was created and `subscribers` streams, including those still opening, were closed (see [Health and readiness](#health-and-readiness)). |
| `standby status update failed` | warn | Could not confirm the WAL position to PostgreSQL; repeated, PostgreSQL may drop the connection. |
| `relation skipped: PK constraint not met` | warn | A published table has no usable primary key or not `REPLICA IDENTITY DEFAULT` (see [docs/postgres.md](postgres.md#tables)); its changes are skipped. If it is a partition whose rows still arrive under the parent's name, set it back to `DEFAULT`, or [its deletes get lost](postgres.md#partitioned-tables). |
| `relation skipped: its name is the alias of another table` | error | While Walera ran, a table was added to the publication, or renamed, and its name is the [alias](../README.md#table-aliases) of another one. Its changes are skipped, and the next start will fail: give it an alias too or, if it is the aliased table itself, renamed to its own alias, remove that alias. Then restart. For a partition [it can be harmless](postgres.md#partitioned-tables). |
| `change skipped` | warn | A change could not be decoded, usually because of one of the two messages above. If only a value was unreadable, the streams that would have got the change are closed with `replication_gap`. |
| `subscriber dropped: slow_consumer` | warn | A client's queue filled up. |
| `subscriber dropped: tx_too_large` | warn | Too many changes in one transaction for this subscriber. |
| `subscriber dropped: tx_too_large (payload cap)` | warn | Frame over 10 MiB. |
| `subscriber dropped: multi_root (writer-side discipline violation)` | warn | A transaction changed two rows of a subscribed table; the row stream was closed (see the [README](../README.md#writer-side-discipline)). |
| `auth backend granted tables by names that aliases hide; it must use the aliases` | warn | The names in `tables` grant nothing; `channel` and `auth_request_id` tell which handshake it was. Expected while you [add an alias](auth.md#adding-an-alias). |
| `auth permission refresh failed` | warn | A refresh attempt failed; `result` says how. |
| `auth: unexpected backend status` | warn | The auth backend answered something other than 200/401/403/404. With `503` check that both sides have the same [secret](auth.md#the-secret). |
| `auth: HTTP dispatch failed` | warn | The auth backend was unreachable or timed out, or its answer was not valid HTTP, for example after a wrong `Content-Length`. |
| `auth: response body read failed` | warn | The connection broke or the timeout passed in the middle of the answer, for example a large snapshot. |
| `auth: response too large` | warn | A response body was over 10 MiB. |
| `auth: response parse failed` | warn | A `200` body was not valid JSON, had no `user_id`, had `null` for the columns of a table or had [an unusable `expires_at`](auth.md#response). |
| `Unsolicited response received on idle HTTP channel` | warn | The auth backend sent more bytes than its `Content-Length` announced, often a length counted in characters. |
| `bootstrap: publication membership differs from WALERA_TABLES; reconcile manually via ALTER PUBLICATION` | warn | The publication and `WALERA_TABLES` disagree. |
| `the publication leaves out changes; child rows of one row can reach the subscribers of another (docs/postgres.md#publication)` | warn | The publication has a `WHERE` or does not publish `insert`, `update` and `delete`; `left_out` says which. Transactions that change two rows of a table can then go unnoticed (see [docs/postgres.md](postgres.md#publication)). |
| `WARNING: low replication slot headroom — risk of slot exhaustion` | warn | Fewer than 2 free replication slots at startup. |
| `walera failed; shutting down` | error | A part of Walera stopped with `error`, for example a busy `WALERA_ADDR`. The exit status is 1. |
| `shutdown: hard cap reached; forced exit` | error | Shutdown took longer than 10 s. |

`info` (default) logs `sse subscriber connected` and
`sse subscriber disconnected` (with its `reason`). `WALERA_LOG_LEVEL=debug`
adds `subscriber registered` and `subscriber deregistered` (refused streams
too) and ignored WAL messages (type, origin, truncate).
