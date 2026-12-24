# PostgreSQL setup

Walera reads changes through logical replication with the built-in
`pgoutput` plugin. No extension is needed. Supported: PostgreSQL 15 or newer.

## Server settings

```ini
# postgresql.conf — changing wal_level needs a restart
wal_level = logical          # not needed on PostgreSQL 19
max_replication_slots = 10   # each Walera instance uses 1
max_wal_senders = 10         # each Walera instance uses 1
```

The defaults for `max_replication_slots` and `max_wal_senders` (10) are
enough for a few instances. Walera only requires at least 1 of each and warns
(`low replication slot headroom`) when fewer than 2 slots are free.

PostgreSQL 19 works with its default `wal_level = replica`: it turns logical
decoding on when Walera creates its slot and off again when no logical slot is
left. `SHOW effective_wal_level` tells the current state.

Commits made with `synchronous_commit = off` reach Walera when the WAL writer flushes
them: usually within 200 ms (`wal_writer_delay`), at most three times that.

Connect Walera to PostgreSQL directly. PgBouncer and other poolers do not
support the replication protocol.

## Replication role

```sql
CREATE ROLE walera LOGIN REPLICATION PASSWORD 'change-me';
```

Walera checks at startup that the connecting role has the `REPLICATION`
attribute or is a superuser (`pg_roles.rolreplication` / `rolsuper`), and
refuses to start otherwise. It never reads your tables directly, so the role
needs no `SELECT` privilege. To let Walera create the publication (see below),
the role must also own the tables and have `CREATE` on the database;
otherwise create the publication yourself.

## TLS

Every change of the published tables travels over the connection to PostgreSQL. Unless
both sides share a host or a private network, add `sslmode=verify-full` to
`WALERA_DATABASE_URL`, with `sslrootcert` if the certificate is not from a public
authority. Without `sslmode` the connection may fall back to plain text, and `require`
does not check who answers; `verify-ca` needs `sslrootcert`, or any public certificate
will do. Walera logs a warning at startup when the server is not verified; it is harmless
on a private network.

## Tables

Each streamed table needs:

- a single-column primary key of type `smallint`, `integer`, `bigint`,
  `uuid` or `text`;
- `REPLICA IDENTITY DEFAULT` (the default), so updates and deletes carry
  the primary key. With any other setting something else is sent as key: every
  column (`FULL`), the columns of an index (`USING INDEX`) or none (`NOTHING`).
  Walera skips such tables, also when the setting changes while it runs, and logs
  `relation skipped: PK constraint not met`.

Generated columns are not sent by default. On PostgreSQL 18 and newer the publication can
include the stored ones, never the virtual ones:
`ALTER PUBLICATION walera_pub SET (publish_generated_columns = stored)`. Compute all
others in the client, or leave them out of the snapshot: no change would update them.

Only tables in the `public` schema can be subscribed to.

To shrink a bloated table on PostgreSQL 19, `REPACK (CONCURRENTLY)` neither
interrupts the streams nor sends anything to them.

## Publication

Walera streams the publication named by `WALERA_PUBLICATION` (default
`walera_pub`). Either create it yourself:

```sql
CREATE PUBLICATION walera_pub FOR TABLE public.items, public.item_tags
  WITH (publish = 'insert, update, delete');
```

or set `WALERA_TABLES=public.items,public.item_tags` and Walera runs exactly
that statement on first start, when the publication does not exist yet.
`TRUNCATE` is never streamed.

A publication of your own must publish `insert`, `update` and `delete`, and have no
`WHERE`. Otherwise Walera cannot see that a transaction changed a second row of a table,
and that row's children can reach the subscribers of the first. Walera logs a warning at
startup and keeps running.

Add or remove tables later with `ALTER PUBLICATION walera_pub ADD TABLE …` /
`DROP TABLE …`. Walera does not change an existing publication.

### Partitioned tables

By default PostgreSQL publishes the partitions, not the partitioned table: for clients
each partition is a table with its own name, and an [alias](../README.md#table-aliases)
names a partition. If Walera is to create the publication, list the partitions in
`WALERA_TABLES`, not the parent. Later partitions then have to be added to the
publication like any other table.

To stream all partitions as one table, create the publication yourself. The alias then
names the parent, `public.events`:

```sql
CREATE PUBLICATION walera_pub FOR TABLE public.events
  WITH (publish = 'insert, update, delete', publish_via_partition_root = true);
```

Every partition then needs `REPLICA IDENTITY DEFAULT` as well: setting it on the parent
does not change the partitions. With `USING INDEX` on a partition its deletes arrive
without the primary key: row streams miss them, and table streams get an empty `pk`.
Walera logs `relation skipped: PK constraint not met` with the name of the partition,
although its inserts and updates still arrive under the parent's name. Set the partition
back to `DEFAULT`.

If a partition has the parent's alias as its own name, for example the old table `orders`
attached to `orders_all` with `"public.orders_all" = "orders"`, Walera logs
`relation skipped: its name is the alias of another table` for it. Ignore that here: the
rows arrive under the alias.

With an alias of the parent and `WALERA_TABLES=public.events`, Walera creates a
publication of the partitions and then refuses to start: run
`ALTER PUBLICATION walera_pub SET (publish_via_partition_root = true)` and start it again.

## What Walera checks at startup

In order; any failure stops startup with a message that says how to fix it:

1. The server is PostgreSQL 15 or newer. `wal_level` is `logical`, or `replica` on
   PostgreSQL 19 and newer; `max_replication_slots` and `max_wal_senders` are at least 1.
2. The role that logs in has `REPLICATION` or is a superuser. A role it switches to
   (`ALTER ROLE … SET role`) does not count.
3. The publication exists, or `WALERA_TABLES` is set so Walera can create it.
4. The publication is not `FOR ALL TABLES` and does not include
   `FOR TABLES IN SCHEMA`. Both would stream tables nobody chose, including ones
   added later.
5. The publication has at least one table.
6. Every table with an [alias](../README.md#table-aliases) is in the publication, and no
   other table in it has a name that is an alias.

Connecting may take 30 s per address, or a shorter `connect_timeout` in
`WALERA_DATABASE_URL`, and after that all checks together 30 s. Then Walera exits and names
the step it waited for. Creating the publication can wait that long for locks on its
tables: look for a migration, `CREATE INDEX` or `VACUUM` in `pg_stat_activity`. Ordinary
writes do not block it.

If `WALERA_TABLES` is set and the publication lists different tables, Walera logs a
warning naming the missing and extra tables and keeps running with the publication as it
is.

## Replication slot

Walera creates a **temporary** slot (`walera_<hostname>_<random>`) on every
connection. PostgreSQL drops it as soon as the connection closes, so a
stopped Walera never holds back WAL and there is nothing to clean up.
Creating the slot waits for every write transaction open at that moment, so
avoid long ones: Walera streams nothing and reports itself unhealthy until
they end. The
price: changes committed while Walera is down or reconnecting are never
delivered. After a reconnect Walera closes the open streams, so that clients
come back for a fresh snapshot (see [docs/operations.md](operations.md#health-and-readiness)).

Walera confirms its position to PostgreSQL every 5 s, also while it is busy
routing earlier transactions, so `wal_sender_timeout` does not cut it off. For its own
connection Walera sets that timeout to 60 s, whatever the server, the database or the
role says. It never waits for a slow subscriber. The confirmed position follows the
server's WAL end even when no published table changes (PostgreSQL sends only
keepalives for writes to other tables), so busy unpublished tables do not make the
slot hold back WAL.

## Managed PostgreSQL

- **Amazon RDS / Aurora:** set `rds.logical_replication = 1` in the
  parameter group and reboot. Walera's startup check
  requires `rolreplication` or `rolsuper` in `pg_roles` for the connecting
  role. Membership in `rds_replication` alone does not set either, so a role
  that has only that membership is refused at startup.
- **Google Cloud SQL:** set the `cloudsql.logical_decoding` flag to `on`, then
  `ALTER ROLE walera REPLICATION`.
- Connect to the database host itself, not to a provider's connection pooler.
