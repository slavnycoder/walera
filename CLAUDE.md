# Walera

## Project

Walera is a Go service that streams PostgreSQL row changes to clients over
Server-Sent Events. A client subscribes to one row (`/sse/v1/{table}/{pk}`) or
one table (`/sse/v1/{table}/all`); Walera asks the operator's auth backend
(`POST /auth/permissions`) which tables and columns the user may see, tails the
WAL through `pgoutput` logical replication, and delivers each committed
transaction as one SSE frame filtered down to the allowed columns.

The goal is a lightweight, secure real-time layer for small projects: one
binary, configured by environment variables and an optional TOML file, no broker
and no storage.
It fails closed — no grant, no data — and re-checks permissions on live
streams every TTL.

User-facing docs: `README.md`, `docs/auth.md`, `docs/postgres.md`,
`docs/operations.md`, `docs/architecture.md`, `docs/django.md`,
`docs/protocol.md`, `clients/js/client/README.md`,
`clients/js/tanstack-db/README.md`. Keep them in sync with the code; user-visible changes also go into `CHANGELOG.md` under
`## [Unreleased]`, those of a JavaScript package into its own.

## Constraints

- Go 1.26 (`go.mod`: `go 1.26.12`).
- Replication via `github.com/jackc/pglogrepl` and `pgoutput`; no `wal2json`,
  no Debezium/Kafka.
- PostgreSQL ≥ 15, `wal_level = logical` (19+ also `replica`), direct
  connection (no PgBouncer), temporary replication slot only.
- Instances share nothing; no clustering, no persistence, no `Last-Event-ID`
  resume. Limits are per instance.
- Must be `-race`-clean.
- Security/PII: never log row data, tokens, or secrets; PK values are OK (identifiers, not content); wildcards intended for publicly-enumerable entities only.
- Configuration errors name the variable, never its value; errors never
  contain the DSN.
- SSE endpoint is versioned (`/sse/v1/`); frame format changes need `/v2/`.
- Do not add dependencies without a strong reason.

## Stack

| Module | Use |
| --- | --- |
| `github.com/jackc/pglogrepl` | Replication protocol, `pgoutput` decoding |
| `github.com/jackc/pgx/v5` | Startup checks, `pgconn` for replication |
| `github.com/pelletier/go-toml/v2` | Configuration file |
| `github.com/prometheus/client_golang` | Metrics |
| `github.com/rs/zerolog` | JSON logging |
| `github.com/testcontainers/testcontainers-go` (+ `modules/postgres`) | Integration tests |
| `go.uber.org/goleak`, `github.com/prometheus/client_model` | Tests |

HTTP is stdlib `net/http` (`http.ServeMux` patterns, h2c); no web framework.

`clients/js` holds the npm packages, TypeScript and ESM: `client`
(`@walera/client`, no runtime dependencies) and `tanstack-db`
(`@walera/tanstack-db`, collections on top of it). They are released together,
with one version and tag (`js-v*`); each has its own `CHANGELOG.md`. The server and
the packages share the minor version, patches are separate.

## Commands

```bash
make build                                      # ./cdc-sse
make test                                       # go test -race ./...
make testbin/cdc-sse && make test-integration   # needs Docker and Node.js 22.6+; TEST_POSTGRES_IMAGE picks the server
golangci-lint run ./... && golangci-lint run --build-tags=integration ./...   # v2.15.0; also go vet, gofmt and goimports
# the JavaScript packages, Node.js 22.6+
(cd clients/js && npm ci && npm run build && npm run typecheck && npm test)
```

## Release

A merge into `master` with a new version releases it, after an approval on GitHub
(`.github/workflows/release.yml`). Never push the tags by hand.

- Server: a dated section `## [x.y.z] - YYYY-MM-DD` in `CHANGELOG.md`.
- Packages: the same new version in both `package.json` under `clients/js`, in the
  lock file and in their `CHANGELOG.md`. A new minor version also changes the range of
  `@walera/client` in `tanstack-db`.

## Conventions

- Configuration lives in `internal/app/env.go` (`envVars`, `LoadConfig`) and
  `internal/app/file.go` (the same settings from a file);
  fixed limits are the `Defaults()` of each package.
- Dependencies are passed explicitly (`Config` + `Deps` structs, hand-wired
  in `internal/app/initialize.go`).
- The replication connection has exactly one owner goroutine (the WAL
  reader loop).
- The router never blocks on a subscriber; each stream's HTTP handler owns
  its writes.
- Comments are sparse and explain why. Conventional commits.
