# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).
Before 1.0.0 a minor version may break compatibility.

Walera and its JavaScript packages, `@walera/client` and `@walera/tanstack-db`, share the
minor version: 0.2.x works with 0.2.x. Patch versions are released separately.

## [Unreleased]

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
