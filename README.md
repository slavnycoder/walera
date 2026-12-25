# Walera

Live screens on your own PostgreSQL and your own backend, in any language.
**Read through Walera, write through your own API.**

A page opens one stream for what it shows, say an order with its items. Walera asks
your backend what this user may see, passes on the snapshot your backend returns, and
then sends every committed transaction that changes the page, cut down to the columns
the user may see. You keep your API, your permissions and your tables; there is no
broker, no second database and no query language to learn.

![The Walera demo: a control room moved by rows in PostgreSQL](https://raw.githubusercontent.com/slavnycoder/walera-demo/master/docs/control-room.gif)

Every needle here is a row in PostgreSQL. [Run it yourself](https://github.com/slavnycoder/walera-demo)
with `docker compose up`.

```
browser ─── your API: writes ───▶ your backend ───▶ PostgreSQL
   ▲                                   ▲                │ logical replication
   │                                   │ who may see    │
   └──── SSE: snapshot, changes ──── Walera ◀───────────┘
```

Walera is a single Go binary configured by environment variables and, if you like, a
file. It stores nothing, and it fails closed: no grant, no data.

## How it looks

**Your backend answers one question**, when a stream opens and, without the data, again
every minute:

```json
{
  "user_id": "alice",
  "tables": {"orders": ["id", "title"], "items": ["id", "order_id", "title"]},
  "initial_data": {
    "orders": [{"id": "42", "title": "Food"}],
    "items": [{"id": "7", "order_id": "42", "title": "Milk"}]
  }
}
```

These ids are `bigint`, which Walera sends as text in the changes, so they are text
here too; `integer` ids stay numbers ([value formats](docs/auth.md#snapshot)).

**The page reads**, here with [`@walera/client`](clients/js/client/README.md):

```ts
const order = createStore({
  url: "https://live.example.com",
  table: "orders",
  pk: 42,
  token: () => getAccessToken(),
  tables: ["orders", "items"],
});
order.subscribe(() => render(order.getSnapshot().tables));
```

**The page writes** to your API. It returns the ID of its transaction, so the page knows
when the change has come back:

```ts
const { tx_id } = await api.renameItem(7, "Oat milk");
await order.synced(tx_id);
```

With [TanStack DB](clients/js/tanstack-db/README.md) the edit is on the screen before the
server answers, and goes back if the server refuses.

## What it asks of you

- **No filters.** A stream is one row with its children, or a whole table. There are no
  conditions and no joins: if your screens are searches over large tables, take one of
  the tools below.
- **No offline work and no replay.** After a break the page gets a new snapshot from your
  backend. When Walera knows that a stream has missed something, it closes the stream
  with a reason; [the few exceptions](docs/protocol.md#delivery-guarantees) are listed.
- **No clustering.** Instances share nothing.
  [Several behind a load balancer](docs/operations.md#running-several-instances) carry
  more clients and survive the loss of one, but do not help with a heavy write load.
- **Discipline in your writes.** There are three rules, right below. Walera cannot check
  them for you, and a page whose rule is broken may just stop moving.

### Writer-side discipline

Walera knows neither your foreign keys nor your queries: the root row, changed in the
same transaction, is the only thing that tells it whose page a change belongs to. Keep
to three rules in every piece of code that writes, and the rest is seamless: whole
transactions in order, no events to publish by hand, no channels to name.

1. **One root row per transaction.** A transaction that changes two different
   rows of the subscribed table (say `orders` 42 and 99) closes the streams of
   both rows with `multi_root`; table (`/all`) subscribers receive it as
   usual. To move a child between roots, touch both in one transaction: both
   rows' clients then get a fresh snapshot.
2. **Touch the root with its children.** A change to a child row reaches the
   root's subscribers only if the same transaction also changes the root row;
   otherwise it is left out, without an error. This goes for inserts, updates
   and deletes. Updating the root's `updated_at` next to the write is enough
   ([example](docs/django.md#the-rule-your-writes-must-follow)); a
   [trigger](docs/django.md#a-trigger-instead) can do it for every writer.
3. **Do not mix children of different roots.** Walera does not follow
   foreign keys: in a transaction that touches `orders` 42 and a line item of
   order 99, the line item reaches order 42's subscribers. Split such
   writes, unless you are moving a child (rule 1).

## Compared with

Checked against their documentation in December 2026. If something here is wrong or out
of date, please open an issue.

| | Walera | [Supabase Realtime](https://supabase.com/docs/guides/realtime/postgres-changes), Postgres Changes | [Electric](https://electric.ax/docs/sync/guides/shapes) | [Zero](https://zero.rocicorp.dev/docs/introduction) | [Hasura](https://hasura.io/docs/2.0/subscriptions/postgres/livequery/execution/) 2, live queries |
| --- | --- | --- | --- | --- | --- |
| **You subscribe to** | one row with its children, or a table | changes of a table, with [conditions joined by AND](https://supabase.com/docs/guides/realtime/postgres-changes-filters) | the rows of one table that match a `where` clause, subqueries included | [queries](https://zero.rocicorp.dev/docs/queries) defined in your code | a GraphQL query, run again every second by default, many subscribers in one batch |
| **Who decides what a user sees** | an endpoint of your backend, asked again while the stream is open | row level security in the database; [not applied to deletes](https://supabase.com/docs/guides/realtime/postgres-changes) | [your proxy or API](https://electric.ax/docs/sync/guides/auth) in front of it | [your query endpoint](https://zero.rocicorp.dev/docs/auth) | [rules per role](https://hasura.io/docs/2.0/auth/authorization/permissions/) for rows and columns, kept in Hasura |
| **Writes** | your API | not part of it | [your API](https://electric.ax/docs/sync/guides/writes) | [mutators](https://zero.rocicorp.dev/docs/mutators), in the client and in an endpoint of yours | GraphQL mutations |
| **Runs beside PostgreSQL** | one process, no disk | the Realtime server, usually with the rest of Supabase | a sync service [with a persistent disk](https://electric.ax/docs/sync/guides/deployment), better behind a caching proxy | [`zero-cache`](https://zero.rocicorp.dev/docs/deployment) with a SQLite replica of your data | the GraphQL engine |
| **Take it for** | pages about one thing (an order, a chat, a machine) on a backend you already have | projects on Supabase; it also has messages between clients and presence | syncing filtered parts of tables, and many readers behind a CDN | apps in TypeScript that should feel local, with queries over synced data | one GraphQL API over the whole database |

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
`WALERA_AUTH_URL` and `WALERA_AUTH_SECRET` (and `WALERA_TABLES` for your own
tables) in your shell to change that.

## Documentation

- [Walera and Django](docs/django.md): a whole example: the rule for writes, permissions, the page and a test
- [Auth backend](docs/auth.md): the one endpoint you write, with an example in Python
- JavaScript: [`@walera/client`](clients/js/client/README.md),
  [`@walera/tanstack-db`](clients/js/tanstack-db/README.md)
- [Protocol](docs/protocol.md): addresses, frames, reasons, guarantees
- [PostgreSQL setup](docs/postgres.md), [operations](docs/operations.md),
  [architecture](docs/architecture.md)

## Configuration

Walera reads environment variables and, if there is one, a TOML
[configuration file](#configuration-file).

| Variable | Required | Default | Meaning |
| --- | --- | --- | --- |
| `WALERA_DATABASE_URL` | yes | | PostgreSQL URL (`postgres://` or `postgresql://`; the key=value form is not accepted), e.g. `postgres://walera:secret@db:5432/app`. Walera adds `replication=database` itself for the replication connection. |
| `WALERA_AUTH_URL` | yes | | Base URL of your auth backend; Walera calls `<url>/auth/permissions`. Must be `https://` unless `WALERA_AUTH_ALLOW_PLAINTEXT=1`. |
| `WALERA_AUTH_SECRET` | yes | | [Shared secret](docs/auth.md#the-secret) that proves to the backend that Walera is asking. At least 32 visible ASCII characters without spaces: `openssl rand -hex 32`. |
| `WALERA_ADDR` | no | `:8080` | Listen address for SSE, health and metrics. |
| `WALERA_PUBLICATION` | no | `walera_pub` | Name of the publication to stream. An unquoted identifier (`[A-Za-z_][A-Za-z0-9_]{0,62}`). Folded to lower case, as PostgreSQL does: `MyPub` means `mypub`. |
| `WALERA_TABLES` | no | empty | Comma-separated `schema.table` list, folded to lower case like `WALERA_PUBLICATION`. Used to create the publication when it does not exist; compared against it (warning only) when it does. |
| `WALERA_CORS_ORIGINS` | no | empty | Comma-separated origins allowed to read streams cross-origin, e.g. `https://app.example`. Compared exactly; there are no wildcards. Empty means no CORS headers. |
| `WALERA_AUTH_TTL` | no | `60s` | How often a live stream re-checks its permissions. Go duration, at least `1s`. |
| `WALERA_AUTH_FORWARD_COOKIES` | no | empty | Comma-separated cookie names forwarded from the client to the auth backend when a stream opens. |
| `WALERA_AUTH_FORWARD_HEADERS` | no | empty | Comma-separated header names forwarded from the client to the auth backend when a stream opens. |
| `WALERA_AUTH_ALLOW_PLAINTEXT` | no | `0` | `1` allows an `http://` auth URL. For local development only. |
| `WALERA_MAX_CONNECTIONS` | no | `50000`, or [what fits the memory limit](docs/operations.md#memory) | Maximum concurrent SSE connections; beyond it new ones get `503`. Per instance. |
| `WALERA_MAX_STREAMS_PER_USER` | no | `100` | Maximum concurrent streams of one `user_id`, over all tabs and devices; beyond it new ones get `429`. Per instance. |
| `WALERA_LOG_LEVEL` | no | `info` | `debug`, `info`, `warn` or `error`. |

Startup fails on any other `WALERA_*` variable, so a typo or an outdated
name never silently falls back to a default. Configuration errors name the
variable but never print its value.

### Configuration file

Walera reads `walera.toml` in its working directory (`/walera` in the image) if it
exists. With `--config` it reads that file instead, and the file must exist.

```toml
# walera.toml
auth_url = "https://api.example.com/internal"
cors_origins = ["https://app.example.com"]
max_streams_per_user = 50
tables = ["public.shop_order", "public.shop_orderitem"]
```

- A key is the variable's name without `WALERA_`, in lower case. Lists are arrays,
  the two limits are numbers, `auth_allow_plaintext` is `true` or `false`, and the
  rest are strings.
- A variable that is set and not empty wins over the file; a list is replaced as a whole.
- `WALERA_DATABASE_URL` and `WALERA_AUTH_SECRET` are secrets and have no key.
- The server reads the file once, at startup. An unknown key stops startup.

[How to mount it](docs/operations.md#configuration-file).

### Table aliases

By default clients and your auth backend see the names of your tables. To give them
other names, end the file with an `[aliases]` section:

```toml
[aliases]
"public.shop_order" = "orders"
"public.shop_orderitem" = "items"
```

`shop_order` is now `orders` everywhere outside Walera: `/sse/v1/orders/42`, the
`channel` and `tables` of the [auth contract](docs/auth.md#table-aliases), and the
frames. The setting `tables`, `WALERA_TABLES` and the publication keep the real names.

- The left side is the table exactly as PostgreSQL stores it, `public.` included and in
  quotes. The table must be in the publication; for a partitioned table see
  [docs/postgres.md](docs/postgres.md#partitioned-tables).
- The right side is lower case, `[a-z_][a-z0-9_]*`, at most 64 characters.
- If `orders` is the alias of one table, another published table that is really called
  `orders` needs an alias of its own.
- An alias also makes a table with upper-case letters (`"public.Order" = "orders"`)
  streamable. Create its publication yourself: `WALERA_TABLES` is folded to lower case.

An alias is not access control: the grants are. Column names stay visible.

On a running system, follow the steps to [add](docs/auth.md#adding-an-alias) or
[change](docs/auth.md#changing-or-removing-an-alias) an alias, and to
[rename its table](docs/auth.md#renaming-a-table-that-has-an-alias).

## Authorization

Walera never decides access itself. On every subscription it calls
`POST <WALERA_AUTH_URL>/auth/permissions` with the client's credentials and the
channel (`items:1`). Your backend answers with the user ID and, per table, the
columns that user may see. Every `WALERA_AUTH_TTL` while the stream is open Walera
asks again, now with the user ID instead of the credentials. If the backend refuses,
fails or does not answer, the stream does not open, or ends.

A stream therefore goes on after a logout or the end of the token, unless your page
closes it or your backend [sets a limit](docs/auth.md#which-credentials-to-give).
Contract and example backend: [docs/auth.md](docs/auth.md).

Table streams (`/all`) reveal every primary key that changes; grant them
only for publicly enumerable tables.

See it at work: [one patient record, four people](https://github.com/slavnycoder/walera-demo-clinic),
with six ways to try to break in.

## PostgreSQL requirements

- PostgreSQL 15 or newer, connected directly (not through PgBouncer). Before
  PostgreSQL 19 it needs `wal_level = logical`; 19 works with its defaults.
- A role with the `REPLICATION` attribute. Walera itself needs no `SELECT` on
  the published tables (it does not copy initial data).
- A publication listing tables explicitly (`FOR TABLE …`), or `WALERA_TABLES`
  so Walera creates one. `FOR ALL TABLES` and `FOR TABLES IN SCHEMA` are
  refused.

Details: [docs/postgres.md](docs/postgres.md).

## Health and metrics

| Endpoint | Purpose |
| --- | --- |
| `GET /healthz` | `200` while Walera has a replication slot in PostgreSQL, otherwise `503`. |
| `GET /readyz` | The same. Neither calls the auth backend. |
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
