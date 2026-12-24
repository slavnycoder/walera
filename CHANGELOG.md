# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [6.0.0] - 2026-12-24

Moving from 5.x takes a change in your auth backend first:
[Upgrading from 5.x](docs/auth.md#upgrading-from-5x).

### Added

- `expires_at` in the answer of the auth backend: the time, in Unix seconds, when the
  stream ends with `auth_revoked` ([docs/auth.md](docs/auth.md#response)).

### Changed

- **Breaking:** Walera calls `POST <WALERA_AUTH_URL>/auth/permissions` instead of
  `/auth/sessions`.
- **Breaking:** `WALERA_AUTH_SECRET` is required. Walera sends it with every request to the
  auth backend as `X-Walera-Secret`, which therefore cannot be in
  `WALERA_AUTH_FORWARD_HEADERS` ([docs/auth.md](docs/auth.md#the-secret)).
- **Breaking:** Walera uses the client's credentials only to open a stream. A re-check
  sends `user_id` instead of `Authorization`, cookies and forwarded headers. The
  field `snapshot` is gone: a request without `user_id` opens a stream
  ([docs/auth.md](docs/auth.md#request)).
- **Breaking:** an expired token or a logout no longer ends an open stream. Close it on the
  page and send `expires_at`
  ([docs/auth.md](docs/auth.md#which-credentials-to-give)).
- **Breaking:** PostgreSQL 15 is the oldest supported version. Walera does not start with an
  older one.

## [5.2.0] - 2026-12-24

### Added

- Settings can come from a TOML file, `walera.toml` in the working directory (`/walera` in
  the image) or the one named by `--config`; variables win over it
  ([README](README.md#configuration-file)).
- Table aliases, set in that file: clients and the auth backend see `orders` instead of
  `shop_order` ([README](README.md#table-aliases)).

### Changed

- `ttl_seconds` from the auth backend is limited to one hour. A larger number, such as
  milliseconds or a timestamp by mistake, used to put off the re-check of a live stream's
  rights for as long ([docs/auth.md](docs/auth.md#response)).
- The working directory of the image is `/walera`, not `/home/nonroot`: a relative path,
  such as `sslrootcert` in the database URL, is resolved there.
- An argument that is not a flag stops startup and fails `--healthcheck`; it used to be
  ignored together with every flag after it.
- A transaction is filtered and encoded once for each different set of allowed tables and
  columns, not once for every stream, so many streams with the same rights cost
  far less CPU ([docs/architecture.md](docs/architecture.md#filtering)).
- `GOMAXPROCS` now comes from the Go runtime, which follows the container's CPU limit: a
  fractional limit is rounded up instead of down, and it is at least 2 where the machine
  has them.
- An `X-Request-ID` that Walera makes itself is now 26 letters and digits instead of 32
  hexadecimal digits, and so is `subscriber_id` in the logs.

### Fixed

- A stream of one row could receive another row of its table when a transaction changed
  both and one of them had an empty text primary key. It is now closed with
  `multi_root`, as for any two rows.
- When the network to PostgreSQL was lost without an error, Walera kept reporting ready
  and opened streams that never received a change, for up to 15 minutes, and behind a TCP
  proxy without end. It now reconnects after 60 s without an answer from PostgreSQL, and
  connecting again gives up after 30 s per address
  ([docs/operations.md](docs/operations.md#health-and-readiness)). For its replication
  connection Walera sets `wal_sender_timeout` to 60 s
  ([docs/postgres.md](docs/postgres.md#replication-slot)).
- After a failover to a server with a lower WAL position, a new stream could receive
  transactions of the old server that were still queued.
- With `default_query_exec_mode`, `statement_cache_capacity` or
  `description_cache_capacity` in `WALERA_DATABASE_URL`, PostgreSQL refused the
  replication connection and Walera reconnected without end. They now apply to the
  startup checks only.
- An unescaped `&` in `?password=` of `WALERA_DATABASE_URL` ended in a misleading error,
  and the rest of the password could get into the log. A parameter without `=` now stops
  the start with a hint to write `&` as `%26`. A rest that contains `=` still cannot be
  told from a parameter.
- With the host only in a parameter and no database in the path, as in
  `postgres://?host=db&user=walera`, Walera ignored all of `WALERA_DATABASE_URL` and
  tried the local socket. A URL with nothing before its parameters and no `host` among
  them, like `postgres://?sslmode=disable`, is now refused.
- `SIGTERM` or `SIGINT` during the startup checks of PostgreSQL gave exit status 1 and a
  `fatal` log line. The status is now 0.

## [5.1.0] - 2026-12-23

### Added

- `WALERA_MAX_STREAMS_PER_USER`: streams per `user_id`, 100 by default. It was
  fixed at 10, too few for a dashboard or a user with many tabs.
- Running several instances behind a load balancer is documented and tested
  ([docs/operations.md](docs/operations.md#running-several-instances)).
- PostgreSQL 19 works with its default `wal_level = replica`: `logical` is no longer
  required there ([docs/postgres.md](docs/postgres.md#server-settings)).

### Changed

- When more than 10 streams are being opened with the same credentials, the
  rest wait up to 10 s for their turn instead of getting `429` at once. That is
  still the answer beyond `WALERA_MAX_STREAMS_PER_USER` opening and waiting in
  all. Keep the proxy's read timeout above 30 s.
- With the default limit a user can hold up to ten times more snapshots in memory
  than before: lower `WALERA_MAX_STREAMS_PER_USER` if yours are large
  ([docs/operations.md](docs/operations.md#fixed-limits)).
- New streams get `503` while Walera has no replication slot: at startup and while the
  connection to PostgreSQL is lost. They used to get a snapshot and no changes until
  the slot existed, and were closed then. A native `EventSource` does not reconnect
  after a `503`: create a new one ([docs/protocol.md](docs/protocol.md#error-reasons)).
- The ordinary PostgreSQL connection is closed after the startup checks. It used to
  stay open, unused.
- `/readyz` and `walera_pg_connection_status` show the current state. They were up to 5 s
  old, and `/readyz` answered `not yet probed` right after the start.
- The replication slot is named `walera_<hostname>_<random>` instead of
  `walera_<hostname>_<pid>`, and the startup warning about low slot headroom no
  longer names it.
- A second `SIGTERM` or `SIGINT` kills Walera at once instead of being ignored while
  it waits for open streams.

### Security

- An invalid `default_query_exec_mode`, `statement_cache_capacity` or
  `description_cache_capacity` in `WALERA_DATABASE_URL` put the URL into the startup
  error, with the password if it was given as `?password=`. So did a certificate file
  that went missing or broke later, in the log on every reconnect. These errors no
  longer contain the URL.

### Fixed

- After an error of the replication stream Walera stopped streaming but kept reporting
  itself healthy, for example when the publication was dropped, even if it was created
  again. PostgreSQL 18 and later only warn about a missing publication, and changes were
  skipped until it was back. Now Walera reconnects in both cases and closes the open
  streams with `replication_gap`.
- Slot names were not unique: instances with the same hostname and PID, such as
  containers on the host network, could not run at the same time, and after a lost
  connection an instance could collide with its own old slot while PostgreSQL still
  held it.
- Values depended on the settings of the database. Changes were lost (`change skipped`)
  under a `DateStyle` other than `ISO` or `bytea_output = 'escape'`, non-ASCII text was
  corrupted when the database's encoding or `client_encoding` was not UTF-8, and floats
  lost digits under a low `extra_float_digits`. Walera now fixes these settings,
  `IntervalStyle` and `TimeZone` for its own connection. This also changes types sent as
  plain text: `tstzrange` is always in UTC, `interval[]` always in ISO 8601. In a
  `SQL_ASCII` database bytes that are not UTF-8 still arrive as `U+FFFD`.
- The string `"NULL"` in an array arrived as `null`.
- After a failover to a server with a lower WAL position, a stream opened at that
  moment could skip changes silently. It now gets `503`.
- Walera exited with code 0 when it could not listen on `WALERA_ADDR`. Now it is 1, so
  that `restart: on-failure` and similar rules work.
- Instances started together on a database without the publication raced to
  create it, and the losers exited.

## [5.0.0] - 2026-12-22

### Changed

- **Breaking: `multi_root` closes the row stream** instead of skipping the
  transaction; the client reconnects for a fresh snapshot.
- **Breaking: a changed grant ends the stream** with `grants_changed`. Column
  changes used to apply mid-stream.
- **Breaking: the backend request carries `snapshot`**, `true` on open and
  `false` on refresh. Opening may call the backend twice.
- Opening a stream allows the backend 10 s (was 2 s). Every backend response,
  on open and on refresh, may be up to 10 MiB (was 64 KiB).
- `subscriber registered` and `subscriber deregistered` are logged at `debug`;
  `sse subscriber disconnected` (`info`) gives the reason a stream ended. The
  `multi_root` warning now starts with `subscriber dropped:`.
- `walera_subscribers_active` includes streams still being opened.
- At most 10 streams can be opening at once with the same credentials; more get
  `429`. The limit per `user_id` applied only after the backend had answered.
- `/healthz`, `/readyz` and `walera_pg_connection_status` report healthy only
  once the replication slot exists. Creating it waits for open write
  transactions, which is now logged.

### Added

- Streams are closed with `replication_gap` when Walera starts a new
  replication slot, including the first one.

### Security

- After a table change that Walera rejects (such as `REPLICA IDENTITY FULL`
  together with a dropped column), a hidden column's value could be sent under
  the name of an allowed one. The table's changes are now skipped.
- Decoding errors no longer write the column's value to the log.
- Built with Go 1.26.12, which fixes four vulnerabilities in `net/http` that
  affect Walera, among them a crash of the HTTP/1 server (GO-2026-6859).

### Fixed

- A change committed while the backend was reading `initial_data` could be
  missing from both the snapshot and the stream.
- A transaction committed exactly at the start of a new replication slot
  could be missed.
- `NaN` or `Infinity` in a `real` or `double precision` column emptied the
  whole transaction's frame. They are now sent as strings, as in `to_json`.
- A row with `infinity` or `-infinity` in a `timestamp` or `timestamptz` column
  was skipped. They are now sent as strings.
- A transaction that cannot be encoded ends the stream instead of arriving as
  an empty frame.
- `walera_subscriber_disconnects_total` has all its `reason` series from the
  start, so `increase()` sees the first event.
- Large frames no longer have to reach the client within 5 s as a whole.
- An HTTP/2 (h2c) client that stopped reading could hold its connection slot
  indefinitely; its connection is now closed after 5 s.

## [4.0.0] - 2026-10-29

### Security

- **`FOR TABLES IN SCHEMA` publications are refused.** On PostgreSQL 15+
  such a publication streams every table in the schema, including tables
  added later; Walera now fails startup on it, like `FOR ALL TABLES`.
- **`WALERA_DATABASE_URL` never appears in errors.** It must be a
  `postgres://` or `postgresql://` URL; the key=value form, which could
  carry the password into a startup log, is refused. An invalid URL is
  reported by variable name only, without the URL or the parser's message.

### Changed

- **Documentation rewritten.** README plus docs/auth.md, docs/postgres.md, docs/operations.md and docs/architecture.md replace the spec, ADRs, invariants files and llm.txt.
- **Subscriber index is a plain map under one RWMutex.** The xxhash-sharded index and the direct github.com/cespare/xxhash/v2 dependency are gone.
- **Configuration is environment-only.** The config file, `--config`,
  koanf and every tuning key are gone; Walera reads 12 `WALERA_*`
  variables (`WALERA_DATABASE_URL` and `WALERA_AUTH_URL` are required) and
  fails startup on any other `WALERA_*` variable. Renamed:
  `WALERA_AUTH_BACKEND_URL` → `WALERA_AUTH_URL`,
  `WALERA_WAL_PUBLICATION_NAME` → `WALERA_PUBLICATION`,
  `WALERA_WAL_BOOTSTRAP_TABLES` → `WALERA_TABLES`,
  `WALERA_HTTP_CORS_ORIGINS` → `WALERA_CORS_ORIGINS`,
  `WALERA_HTTP_ADDR` → `WALERA_ADDR`,
  `limits.global_concurrent` → `WALERA_MAX_CONNECTIONS`,
  `auth.default_ttl_seconds` → `WALERA_AUTH_TTL` (now a duration, e.g. `60s`),
  `auth.forwarded_cookies` / `auth.forwarded_headers` →
  `WALERA_AUTH_FORWARD_COOKIES` / `WALERA_AUTH_FORWARD_HEADERS`.
  Kubernetes service-link variables for Services named `walera` or
  `walera-…` (`WALERA_SERVICE_HOST`, `WALERA_POSTGRESQL_PORT_5432_TCP_ADDR`,
  …) are ignored. `WALERA_LOG_LEVEL` is case-insensitive.
- **Publication bootstrap has no modes.** An existing publication is
  verified; a missing one is created `FOR TABLE` from `WALERA_TABLES`, or
  startup fails with instructions. `wal.bootstrap.mode` and role creation
  are removed.

### Fixed

- **The binary reports its version.** `-X main.version` now sets a real
  variable, and Walera logs `starting walera` with the version at startup.
- **Pre-release tags no longer move `:latest`.** A `v*` tag containing `-`
  (e.g. `v4.0.0-rc.1`) publishes only its own image tag.
- **`--healthcheck` works when `WALERA_ADDR` names a specific host.** The
  probe dials that host instead of always 127.0.0.1.
- **Mixed-case `WALERA_PUBLICATION` / `WALERA_TABLES` work after a restart.**
  Both are folded to lower case, as PostgreSQL folds unquoted identifiers,
  so a publication created as `MyPub` is found again as `mypub` and
  `public.Items` no longer reports a false membership difference.
- **The replication slot no longer holds back WAL while published tables
  are quiet.** On PostgreSQL 15+ writes to unpublished tables reach Walera
  only as keepalives; Walera now confirms their WAL position, so
  `confirmed_flush_lsn` keeps advancing and `pg_wal` no longer grows until
  a published table changes.
- **Standby updates keep flowing under backpressure.** While the router is
  slow to accept a transaction, the WAL reader still reports its position,
  so PostgreSQL no longer drops the replication connection after
  `wal_sender_timeout`. A standby write that cannot complete within 5s now
  fails instead of blocking the reader and shutdown.

### Removed

- **Load-testing and deployment scaffolding.** `testbench/`, `cmd/writer`,
  `cmd/loadgen`, Go benchmarks, the perf gate, Kubernetes manifests,
  Prometheus rule files and `docker-compose.dev.yaml` are gone, along with
  the `testbench-smoke`, `bench-regression`, `flake-detect` and `coverage`
  workflows and the comment-hygiene scripts. A runnable demo lives in the
  separate `walera-demo` repository.
- **Metrics trimmed to five.** Kept: `walera_subscribers_active`,
  `walera_events_sent_total`, `walera_subscriber_disconnects_total{reason}`,
  `walera_auth_requests_total{result}`, `walera_pg_connection_status`.
  All other `walera_*` series, the WAL lag sampler and the routing-index
  sampler are removed; drops and reconnects are visible in the logs.
  The config keys `wal.lag_sample_interval` and `metrics.*` are removed.
- **pprof listener and trusted-proxy parsing.** `http.pprof_addr`,
  `WALERA_PPROF_ALLOW_PUBLIC` and `limits.trusted_proxies` are gone; the
  `client_ip` log field is now the TCP peer address.

## [3.0.1] - 2026-10-29

### Fixed

- **WAL standby status updates no longer fail with `i/o timeout`.** They
  were sent from a second goroutine on the replication connection, and
  about half failed when the concurrent receive timed out (warn every
  ~10s, `walera_wal_standby_ack_failures_total` climbing). The reader
  now owns the connection from one loop and sends standby updates
  between receives, at least every 5s even on a busy stream.

## [3.0.0] - 2026-10-29

### Security

- **Go 1.26.10, pgx v5.9.2, golang.org/x/text v0.41.0.** Fixes the
  standard-library (`net/http`, `crypto/tls`, `crypto/x509`, `net/url`),
  pgx (dollar-quoted placeholder confusion) and x/text vulnerabilities
  reported by `govulncheck`; the Docker build stage uses `golang:1.26.10-alpine`.
- **`Origin` cannot be forwarded to the auth backend.** It is now a
  reserved header: listing it in `auth.forwarded_headers` fails startup.
  Forwarded headers are scrubbed from the request after the handshake,
  so forwarding `Origin` silently broke CORS for browser streams. The
  scrub now also runs when the handshake is rejected early.
- **Auth backend redirects are no longer followed.** A `3xx` from
  `/auth/sessions` now fails closed as `auth_unavailable` / `503`.
  Previously the client followed it, sending allowlisted forwarded headers
  to the redirect target and trusting its response as the whitelist.
- **No more `FOR ALL TABLES`.** `wal.bootstrap.mode=auto` now requires
  `wal.bootstrap.tables`; startup fails without it. Tables clients never
  subscribe to (users, credentials) no longer leave Postgres. An existing
  `FOR ALL TABLES` publication now also fails startup in `verify` and
  `auto` modes.
- **Permission refresh is always on.** `auth.default_ttl_seconds` now
  defaults to `60` and `0` is rejected at startup. Previously the default
  was `0`, so a revoked user kept receiving a live stream until it
  disconnected.
- **Auth refresh is fail-closed.** An open circuit breaker no longer skips
  the periodic permission refresh. A failed refresh drops the stream with
  `auth_unavailable` after its retries, so a revoked user can no longer keep
  streaming for the whole duration of an auth-backend outage.
- **Router is fail-closed on a missing filter.** A subscriber registered
  without a whitelist filter now receives nothing instead of unfiltered rows.
- **Permission refresh replays the client's own credentials.** Every TTL,
  Walera re-calls `POST /auth/sessions` with the bearer / forwarded
  cookies / headers the stream was opened with. Logout and token expiry now
  end live streams (`auth_revoked`); a refresh that resolves to a different
  `user_id` also revokes. The credentials are kept in memory for the stream's
  lifetime and are never logged.

### Changed

- **Wildcard subscribers receive multi-root transactions.** The multi-root
  guard now applies only to exact (`/{table}/{pk}`) subscribers; wildcard
  (`/{table}/all`) subscribers, which are authorized for every row, no longer
  silently miss bulk writes.
- **SSE writes are batched.** Frames already queued for a subscriber are
  written with a single flush.
- **SSE streams are written by their own handler goroutine.** No more
  shared writer pool, 1 ms busy-poll, or TCP hijack: a slow client only
  blocks itself, and in-process TLS / HTTP/2 work. Queue capacity now comes
  from `router.exact_buffer` / `router.wildcard_buffer`;
  `walera_events_sent_total` no longer counts heartbeats.
- **Removed config keys fail startup.** `auth.signing.*`, `auth.breaker.*`,
  `auth.health_channel`, `shutdown.drain_deadline` and the former SSE
  writer-pool keys (`http.pool_factor`, `http.sub_queue_size`,
  `http.max_wait_ms`, `http.drain_threshold_subs`,
  `http.max_batch_bytes_per_sub`, `http.batching_disabled`) — and their
  `WALERA_*` env forms — are rejected with an error naming the key.

### Fixed

- **No missed events right after connecting.** A subscriber is now
  registered before the first byte of the response is flushed, so a row
  written as soon as the client sees `200` is delivered.
- **Client disconnects no longer count as auth-backend failures.** A
  handshake or refresh abandoned because the client went away no longer
  increments `walera_auth_requests_total{result="unavailable"}` or logs
  `auth permission refresh failed`, so `WaleraAuthBackendUnavailable`
  is not triggered by ordinary reconnect churn. This also covers a
  disconnect that happens after the backend's response headers arrive but
  before the body is fully read.

### Removed

- HMAC-signed `POST /auth/permissions`, `auth.signing.*`,
  `auth.health_channel`, the auth circuit breaker (`auth.breaker.*`,
  `walera_auth_circuit_breaker_state`, alert `WaleraAuthBreakerOpen`) and the
  auth-backend readiness probe. The backend contract is now a single
  endpoint, `POST /auth/sessions`; readiness tracks Postgres only. New alert:
  `WaleraAuthBackendUnavailable`.
- Breaker-close stale-refresh fan-out (`auth.breaker.stale_refresh_jitter`,
  `walera_auth_breaker_stale_subscribers`, alert
  `WaleraAuthBreakerStaleSubscribersOutsideBreaker`). Fail-closed refresh
  leaves no stale subscribers for it to catch.
- **Panics are no longer swallowed.** Removed `internal/safego`; a panic in
  any goroutine (WAL reader, auth refresh, shutdown) now crashes the process
  so the orchestrator restarts it, instead of leaving it running without
  replication or without permission refresh.
- SSE writer pool and its knobs (`http.pool_factor`, `http.sub_queue_size`,
  `http.max_wait_ms`, `http.drain_threshold_subs`,
  `http.max_batch_bytes_per_sub`, `http.batching_disabled`), the
  `walera_pool_*` metrics, and the `sse-stress` / `sse-soak` flake jobs.
- `shutdown.drain_deadline`. `Broadcaster.Shutdown` now just drops every
  subscriber; the wait for streams to close is `http.Server.Shutdown`, bounded
  by `shutdown.deadline`. Old configs that still set the key are ignored.
- `POST /sse/v1/refresh` and `walera_refresh_ondemand_total`. Clients whose
  token expires reconnect with a fresh one.
- Testbench follows the single-endpoint auth contract: mock-auth drops the
  HMAC refresh endpoint, and the breaker failure-mode script, panels and
  alert are removed.

## [2.2.0] - 2026-06-08

### Security

- Build with **Go 1.26.4** and base the production and testbench images on
  `golang:1.26.4-alpine`, clearing the two reachable standard-library
  advisories `GO-2026-5037` (inefficient candidate-hostname parsing in
  `crypto/x509`) and `GO-2026-5039` (unescaped inputs in `net/textproto`
  errors). The shipped binaries are now compiled against the patched
  standard library, not just the CI `govulncheck` scan.

### Fixed

- **README + `docs/auth.md` auth-contract accuracy.** The "Auth model" /
  "Request format" sections described the session open as a `GET
  /auth/permissions` request; the open is actually `POST /auth/sessions`
  (refresh is `POST /auth/permissions`). Corrected both, documented the
  now-optional bearer when a cookie/header is forwarded, and noted that
  native `EventSource` cookies pair with `auth.forwarded_cookies`.

### Tests

- Repointed the testbench `smoke-05` substrate check (SC3/SC4) at the v2.0
  `POST /auth/sessions` wire; the retired `GET /auth/permissions` bearer
  endpoint returned `404` and reddened the Testbench Smoke workflow. Removed
  an unused metrics-gather helper duplicated into the auth tests that tripped
  `staticcheck` (U1000) and reddened the Checks workflow.

## [2.1.0] - 2026-06-08

### Added

- Config-allowlisted forwarding of client cookies and headers to the
  auth backend on session open. Two opt-in name allowlists —
  `auth.forwarded_cookies` (`[]string`) and `auth.forwarded_headers`
  (`[]string`) — thread matching credentials from the SSE handshake into
  the `POST /auth/sessions` open call. Empty (the default) forwards
  nothing. Forwarding applies to the open call only, never to the
  HMAC-signed periodic refresh. With an allowlisted cookie or header
  present, the bearer token becomes **optional**: an open is rejected
  `401` (`{"reason":"missing_credentials"}`) only when no credential at
  all is supplied. Cookie names match case-sensitively (RFC 6265),
  header names case-insensitively; reserved headers managed by Walera
  (`Authorization`, `Host`, `Content-Length`, `Content-Type`, `Accept`,
  `Connection`, `Transfer-Encoding`, `Cookie`, `X-Request-Id`,
  `X-Walera-Sig`, `X-Walera-Kid`) can never be forwarded and are
  rejected at startup. Forwarded values are never logged.

## [2.0.1] - 2026-06-02

No functional or API changes — a documentation correction and expanded
security test coverage only.

### Fixed

- **README "Rule 3" (don't mix children of different roots) example.** The
  previous SQL anchored both roots, which actually trips the Rule 1 multi-root
  guard and is dropped — not leaked — so it did not demonstrate a real leak.
  Replaced it with a faithful case (one root anchored once plus a child of a
  different root) and corrected the prose that claimed it leaks "even with each
  root anchored."

### Tests

- Security integration coverage: cross-subscriber field isolation on a shared
  row, case-sensitive whitelist (no column-name normalization bypass),
  no-PII/token in frames or logs, mid-stream field narrowing via refresh,
  wildcard routing confinement, breaker fail-open for existing subscribers, and
  a table-driven handshake-admission suite (400 / 429 / 503 with slot-release
  assertions).
- Auth unit coverage (`-race`): refresh-LSN narrowing-boundary no-leak through
  the real swap path, bounded fail-open with revoke-on-recovery, and concurrent
  grant-swap/drop versus delivery.

## [2.0.0] - 2026-05-28

### Removed (breaking)

- In-process per-IP and per-user **token-bucket rate limiting**. The
  `limits.AllowPreAuthRate` and `limits.AllowPerUserRate` admission
  gates, their `golang.org/x/time/rate` token buckets, the rate-entry
  sweeper, and the associated config + metric surface are gone. Rate
  limiting is now delegated to the upstream proxy (traefik / NGINX /
  ingress), which can apply it uniformly across replicas and shed
  pathological traffic before it consumes a Goroutine.
- Removed config keys (presence in YAML now produces no
  `limits.*` section override — they are no longer recognized; supply
  them and `koanf` will silently ignore them since they map to no
  struct field):
  - `limits.per_user_rate_per_second` / `WALERA_LIMITS_PER_USER_RATE_PER_SECOND`
  - `limits.per_user_burst` / `WALERA_LIMITS_PER_USER_BURST`
  - `limits.pre_auth_rate_per_second` / `WALERA_LIMITS_PRE_AUTH_RATE_PER_SECOND`
  - `limits.pre_auth_burst` / `WALERA_LIMITS_PRE_AUTH_BURST`
  - `limits.sweep_interval` / `WALERA_LIMITS_SWEEP_INTERVAL`
  - `limits.sweep_idle_threshold` / `WALERA_LIMITS_SWEEP_IDLE_THRESHOLD`
- Removed Prometheus metric labels
  `walera_limit_rejected_total{kind="pre_auth_rate"}` and
  `walera_limit_rejected_total{kind="per_user_rate"}`. Existing alerts
  / dashboards referencing them will report no series.
- Removed `limits-sweeper` runnable. The sweeper only existed to GC
  idle rate-bucket entries from `sync.Map`s that no longer exist.

### Changed (breaking)

- SSE handshake gate sequence collapses from six gates to four:
  1. `limits.AcquireGlobal` → 503 + `Retry-After: 5` on overflow.
  2. Bearer present + `authClient.OpenSession` (breaker-gated).
  3. `limits.AcquirePerUser` → 429 on overflow (still in-process —
     a proxy cannot enforce per-`user_id` concurrency without seeing
     the authenticated identity).
  4. Table in `authMap.Tables` → 403 `{"reason":"not_allowed"}`.
- `internal/sse/INVARIANTS.md` invariant 10 rewritten to reflect the
  new sequence.
- `spec/03-subscriptions-and-sse.md` §3.2 handshake list renumbered
  (former step 3 — per-user rate limit — removed).
- `CLAUDE.md` "Token-Bucket Rate Limiter" section rewritten:
  `golang.org/x/time/rate` is no longer in the limits package
  (the writer commit-loop still uses it for `WaitN` pacing, so the
  module stays in `go.mod`).

### Migration

The only operator action required is to **delete** any
`limits.per_user_rate_per_second` / `*_burst` / `*_pre_auth_*` /
`*_sweep_*` keys from your YAML or env. If you needed those caps,
configure equivalent rate limiting at the upstream proxy:

- **traefik**: `RateLimit` middleware keyed on `client.ip` (pre-auth)
  and / or `request.header.X-Forwarded-For`.
- **NGINX**: `limit_req_zone` + `limit_req`.
- **Cloud LB / ingress**: per-vendor rate-limit policy.

Per-user (post-auth) rate limiting cannot move outside Walera because
the proxy does not see `user_id`. If you need it, build it against
`walera_auth_requests_total` exported by Walera + a downstream policy
engine.

### Added

- Optional `initial_data` field in the auth backend's open-time
  permission response. When present, Walera emits its raw JSON value
  to the subscriber as a single `event: initial_data` SSE frame before
  any `tx` events. Payloads exceeding `max_payload_bytes` are dropped
  with a warning; the stream opens normally without the frame. The
  field is opaque to Walera (any JSON value is forwarded verbatim
  after whitespace compaction) and emitted only on the open-time map —
  not re-emitted on permission refresh.

## [1.0.1] - 2026-05-27

### Changed

- Applied `gofmt` to `test/integration/15_large_tx_test.go` (trailing
  newline removed). No functional changes.

## [1.0.0] - 2026-05-25

Initial public release of Walera: PostgreSQL CDC over SSE with
authorization refresh, routing fan-out, slow-client handling, Prometheus
metrics, health endpoints, container publishing, and deployment
documentation.

### Added

- Phase 1: root-level `LICENSE` file (MIT) and `docs/licenses.md`
  enumerating every direct dependency with its SPDX identifier. The
  published container image embeds `org.opencontainers.image.licenses=MIT`
  in its OCI metadata.
- Phase 3: long-form architecture documentation under `docs/` —
  `architecture.md`, `auth.md`, `delivery-semantics.md`,
  `operations.md` — plus four foundational ADRs under `docs/adr/`
  (delivery semantics, auth model, slow-client policy, replication-slot
  policy).
- Phase 6: `make deps-check` Makefile target that enforces the
  directional `internal/` import graph. Any back-edge between
  packages fails the build with a named violation message.
- Phase 8: `## Configuration` section in `docs/operations.md`
  partitioning every `WALERA_*` env var into Required runtime /
  Operational tuning / Development-only tables with safe defaults and
  per-field validation rules.
- Phase 8: `make config-check` Makefile target that fails when a
  production-build source file declares an `EXPERIMENTAL_` /
  `DEBUG_FORCE_` / `PLAN_` env var without the `dev` build tag.
- Phase 9: new Prometheus counter `walera_slow_client_drops_total`
  documented in `docs/operations.md` Metrics section. Increments
  alongside the existing `walera_subscriber_disconnects_total{reason="slow_consumer"}`
  counter on every slow-client drop.
- Phase 9: `make sse-stress` Makefile target running
  `go test -race -count=100 ./internal/sse` against an expanded
  `TestPoolSlowClientIsolationStress` covering N=100 mixed
  healthy/stalled/disconnected subscribers.
- Phase 10: `make wal-stress` Makefile target running
  `go test -race -count=10 ./internal/wal`.
- Phase 10: integration tests covering publication / temporary-slot
  lifecycle (`test/integration/14_slot_lifecycle_test.go`) and
  bounded-memory behaviour for a 10k-row transaction
  (`test/integration/15_large_tx_test.go`).
- Phase 11: `CHANGELOG.md` (this file) and the
  `.github/workflows/release.yml` workflow that publishes a GitHub
  Release with CHANGELOG-derived notes on every `v*` tag push.
- Phase 11: `.github/workflows/checks.yml` PR gate workflow with
  parallel `format`, `vet`, `vulncheck`, `test-race`, `deps-check`,
  and `config-check` jobs.
- Phase 11: `.github/workflows/flake-detect.yml` scheduled workflow
  running `make sse-stress`, `make wal-stress`, and a router-package
  stress in parallel daily at 06:00 UTC. On failure, the workflow
  opens an issue labelled `flake` with a link to the failing run.
- Phase 11: `## Container images`, `## Upgrade`, and `## Rollback`
  sections in `docs/operations.md` with concrete kubectl commands and
  a prominent "`:latest` is NOT for production" warning.

### Changed

- Phase 2: comment hygiene pass across the codebase — removed stale
  planning-prose comments, restored Go doc-comment conventions on
  exported identifiers, removed phase / plan citations from shipped
  source files.
- Phase 3: `README.md` rewritten in place — reduced from 761 lines to
  407 lines, locked H2 section order, cross-links to every `docs/*`
  and `docs/adr/*` artifact. No content removed; long-form material
  relocated to `docs/`.
- Phase 4: every exported identifier under `internal/` audited
  against the API-surface test (>1 caller or boundary-crossing).
  Zero-caller exports removed; redundant accessor methods retired.
  The exported surface of every `internal/` package shrunk without
  any production-call-site changes.
- Phase 5: `internal/sse/pool.go` (1429 lines) split into focused
  pipeline-stage files (`pool.go`, `drain.go`, `attach.go`, `errors.go`)
  with every file under the 600-line cap. `internal/wal/assembly.go`
  renamed to `decode.go`; slot bootstrap extracted into
  `internal/wal/slot.go`.
- Phase 6: `internal/config` reduced to a primitives-only package
  exposing `LoadKoanf(path, applyDefaults)`. Each `internal/<pkg>`
  now owns its own `LoadConfig(*koanf.Koanf) (Config, error)` plus
  `ApplyDefaults(*koanf.Koanf)` companion. The aggregate `AppConfig`
  lives in `cmd/cdc-sse/config.go`. `internal/config` no longer
  imports any sibling `internal/*` package.
- Phase 6: `internal/health` declares its own consumer-owned
  `PgChecker` / `AuthChecker` interfaces; the concrete `Health` and
  `CheckAuth` methods live on `*wal.Reader` / `*auth.Client`. The
  health package no longer imports `internal/wal` or `internal/auth`.
- Phase 7: every heavy constructor under `internal/` and `cmd/`
  reshaped to a uniform `New(cfg Config, deps Deps)` signature with
  nil-checked required `Deps` fields. The migration is wire-compatible
  — every callsite was updated atomically.
- Phase 7: `cmd/cdc-sse/main.go` reduced from 799 lines to 611 lines
  (with `func main()` body down from 706 to 288 lines); bootstrap
  helpers relocated to `cmd/cdc-sse/bootstrap.go`.
- Phase 8: per-package `LoadConfig` now layers schema validation
  (DSN/URL parseable, port range, non-negative durations, identifier
  regex) and cross-package combination validation (`per_user_burst >=
  per_user_rate_per_second`, `breaker.cooldown >= breaker.probe_timeout`,
  `http.write_timeout >= http.read_timeout`, etc.). Errors follow the
  format `config: <KEY_OR_PAIR> (<value>) <problem>; <remediation>`
  with DSN passwords redacted.
- Phase 9: `internal/sse` and `internal/wal` test suites now run
  under `go.uber.org/goleak` via `TestMain` — any goroutine leak in
  the SSE or WAL lifecycle fails the test run.
- Phase 9: every `chan` declaration in `internal/sse` production code
  carries a four-field doc-comment block (owner / closer / publishers
  / post-close) on a `// ch <name>:` grep anchor.
- Phase 10: `internal/wal/slot.go` carries an inline doc comment at
  the slot-create call site cross-referencing ADR 0004. The
  temporary-slot policy is now locked end-to-end by integration test.
- Phase 11: every PR runs the `Checks` workflow gating on format /
  vet+staticcheck / govulncheck / `go test -race ./...` /
  `make deps-check` / `make config-check`. Tag pushes (`v*`) produce
  both the published Docker image (existing behaviour) and a published
  GitHub Release with notes extracted from this file.

### Fixed

- Phase 5: the `internal/sse` 1429-line `pool.go` no longer hides
  worker-pickup logic inline; the new `pickWorker` helper makes the
  `xxhash.Sum64String(subID) % poolSize` mapping a single auditable
  function.
- Phase 6: removed an import cycle that previously forced
  `internal/config` to know about every consumer's config shape.
  Adding a new `internal/<pkg>` no longer requires editing
  `internal/config`.

### Removed

- Phase 1: every remaining `License: TBD` marker in shipped artifacts
  (README, OCI labels, `.planning/PROJECT.md`, `.planning/STATE.md`).
- Phase 4: zero-caller exported symbols under `internal/metrics`
  (`SubscriberQueueDepth` accessor), `internal/config`
  (`WALConfig.SlotName` duplicate of `wal.Config.SlotName`), and
  others identified by the per-package audit. No production callsite
  was affected.
- Phase 6: `internal/config`'s imports of every sibling `internal/*`
  package. The package is now leaf-only by design.
- Phase 7: positional-argument constructor overloads — `NewHandler`
  no longer accepts 11 positional arguments; `NewPool`, `NewBreaker`,
  `NewSubscriber`, `NewSubscribers`, `router.New`, `wal.New`,
  `limits.New`, `health.New`, `writer.NewServer`, and `auth.New` all
  follow the `(Config, Deps)` shape.
