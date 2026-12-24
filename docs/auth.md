# Auth backend contract

Walera does not authenticate users or store permissions. It asks your
backend, through one endpoint, and enforces the answer. Every unclear
outcome closes or refuses the stream.

## When Walera calls it

- **Handshake.** Before the stream opens. The client waits for the answer
  (10 s timeout). A second request follows if the data changed meanwhile, see
  [Snapshot](#snapshot).
- **Refresh.** While the stream is open, every TTL. The TTL is the
  `ttl_seconds` of the handshake response, or `WALERA_AUTH_TTL` (default
  `60s`) when it is absent or zero. The first refresh is delayed by a random
  extra 0 – TTL/2 so streams opened together do not refresh together. The
  timeout is 2 s.

A refresh carries the same credentials as the handshake, so logout, token
expiry and permission changes reach streams that are already open.

## Request

```http
POST /auth/sessions HTTP/1.1
Authorization: Bearer alice-token
Content-Type: application/json
Accept: application/json
X-Request-ID: 4KQZ7M2XWB5RJTN3HCYVGE6PLA

{"channel":"items:1","snapshot":true}
```

- The URL is `WALERA_AUTH_URL` + `/auth/sessions`; a base path such as
  `https://api.example/internal` is kept. Give the URL without a trailing
  slash.
- `channel` is `<table>:<pk>`, or `<table>:all` for a table stream.
- `snapshot` is `true` when a stream opens and `false` on refresh. Read and
  return `initial_data` only when it is `true`.
- `Authorization` is the client's own `Authorization: Bearer …` header. It
  is omitted when the client sent none.
- `X-Request-ID` is the client's header on the handshake (Walera generates
  one when absent) and a fresh random ID on each refresh.
- Allowlisted cookies and headers are forwarded too, see below.

A client that sends neither a bearer token nor a forwarded cookie or header
gets `401` from Walera without a backend call.

## Response

`200` with JSON:

```json
{
  "user_id": "alice",
  "tables": {
    "items": ["id", "title", "done"],
    "item_tags": ["id", "item_id", "tag"]
  },
  "ttl_seconds": 60,
  "initial_data": {
    "items": [{"id": 1, "title": "buy milk", "done": false}],
    "item_tags": [{"id": 7, "item_id": 1, "tag": "home"}]
  }
}
```

| Field | Meaning |
| --- | --- |
| `user_id` | Required, non-empty. Used in logs and for the limit of streams per user (`WALERA_MAX_STREAMS_PER_USER`). |
| `tables` | Table name (no schema), or its [alias](#table-aliases) if it has one → columns the user may receive. The subscribed table must be present, otherwise the handshake gets `403 {"reason":"not_allowed"}`. Changes to tables not listed here are never sent; the primary key is always sent. Users with exactly the same tables and columns share the work of filtering and encoding, so give users of one role identical lists. |
| `ttl_seconds` | Optional refresh interval for this stream, at most 3600: Walera takes a larger number as one hour, so that a mistake here cannot switch the re-checks off. Read from the handshake only. |
| `initial_data` | Optional. Sent to the client as the first frame (`event: initial_data`), see [Snapshot](#snapshot). |

A body over 10 MiB, one Walera cannot parse, or one without `user_id` counts
as unavailable.

## Table aliases

With [aliases](../README.md#table-aliases) the backend uses them too: `channel` is
`orders:42`, and `tables` and `initial_data` have the key `orders`, not `shop_order`.
Walera passes `initial_data` and the bodies of refusals on as they are, so a real name
there reaches the client.

A name that an alias hides grants nothing. A client that subscribes to it, or whose
table is granted only by it, gets `403 {"reason":"not_allowed"}`. At the handshake
Walera logs one [warning](operations.md#logs) that lists all such names in `tables`.

### Adding an alias

**Take a name that no published table has and that clients do not know yet.** If
`orders` is also a real published table, an instance without the alias sends its rows to
users who were granted `shop_order`, and a backend that still means the real table does
the reverse. Walera cannot detect either. If it has to be that name, stop all instances,
update the backend, and only then start them with the new file.

1. Let the backend accept both names in `channel` and return both in `tables` and
   `initial_data`.
2. Restart all instances with the alias. Pages that use the old name now get `403` and
   must be reloaded after step 3.
3. Only then release the clients that use the alias: an instance without it would accept
   them, send the snapshot and then no changes.
4. Drop the old name from the backend.

Steps 1 and 4 change the grant, so open streams end once with `grants_changed` and
reconnect.

### Changing or removing an alias

Follow the same steps. The rule for the new name holds too. After a removal the new name
is the table's own: if clients know it as another table, stop all instances, update the
backend, and only then start them.

One thing differs: Walera does not refuse the old alias, so pages that still use it get
a snapshot and then no changes. Do step 4 right after step 2: new streams of the old name
then get `403`, and open ones end with `auth_revoked` at their next refresh.

### Renaming a table that has an alias

After `ALTER TABLE shop_order RENAME TO sales_order` the alias no longer matches. The
rows go out as `sales_order`, which nobody was granted: streams of `orders`, open and
new, stay open without changes, and nothing is logged.

Right after the rename, change the left side of the alias to `public.sales_order`, and
the name in `tables` if it is there, and restart all instances at once; clients then get
a new snapshot. The file cannot be changed first: Walera does not start with an alias of
a table that is not in the publication.

## Snapshot

Return the full state of the screen as `initial_data`, one array per table,
with the same column names and [value formats](protocol.md#frames) as in
`tx` frames; `bigint` and `numeric`, for example, are strings there, and
`integer` is a number.

- Read it from the primary database while handling the request, never from a
  cache or a replica, and in one `REPEATABLE READ` transaction when it takes
  several queries.
- If the subscribed row (for a table stream, any row of the table) changes
  before your snapshot arrives, Walera asks once more and sends only the
  second snapshot. Both requests carry the same `X-Request-ID`: do not
  deduplicate by it. If the second answer has no snapshot or a different
  grant, the client gets `503` with `Retry-After: 5`.
- When the row or list does not exist, return an empty snapshot
  (`{"items":[]}`) or answer `404`. With a `null` or missing `initial_data`, a
  reconnecting client would keep showing deleted data.
- Do not filter rows, by status for example: Walera does not filter changes. A
  row that stops matching would stay on the screen, and an excluded one would
  appear when it changes, possibly without its large unchanged columns. Return
  all rows of the screen with the column to filter by; the client filters.
- Include the primary key of every row, and otherwise only columns listed in
  `tables`: Walera does not check the snapshot.

## Status codes

| Backend answer | On handshake | On refresh |
| --- | --- | --- |
| `200` | Stream opens. | The grant must be unchanged. A different set of tables or columns ends the stream with `grants_changed`; a different `user_id` or a missing subscribed table with `auth_revoked`. |
| `401`, `403`, `404` | Same status to the client, with your response body. | Stream ends with `auth_revoked`. |
| Anything else, including redirects (never followed), `429`, `5xx`, timeouts, connection errors | `503` with `Retry-After: 5`. | Retried after 1 s, 3 s and 9 s; if all four attempts fail, the stream ends with `auth_unavailable`. |

Deny bodies reach the client verbatim with `Content-Type: application/json`,
so do not put anything there the client must not see.

A revocation therefore takes effect at the next refresh: within one TTL, or
1.5 TTL for a stream's first refresh. During a backend outage a stream
outlives a failed refresh by at most about 21 s (13 s of backoff plus 2 s
timeouts).

## Forwarding cookies and headers

Browsers' `EventSource` cannot set `Authorization`, but it sends cookies.
To use a session cookie (or a custom header) instead of a bearer token, list
the names to forward:

```bash
WALERA_AUTH_FORWARD_COOKIES=sessionid
WALERA_AUTH_FORWARD_HEADERS=X-Tenant
```

- Both lists are empty by default: nothing is forwarded unless named.
- Cookie names match exactly (case-sensitive); header names match
  case-insensitively. Names must be valid HTTP tokens.
- Forwarded headers are added to the CORS preflight `Access-Control-Allow-Headers`.
- These headers are managed by Walera and cannot be forwarded (startup fails):
  `Authorization`, `Host`, `Content-Length`, `Content-Type`, `Accept`,
  `Connection`, `Transfer-Encoding`, `Cookie`, `X-Request-Id`, `Origin`.
- The same cookies and headers are sent on every refresh.

## Plain HTTP

`WALERA_AUTH_URL` must use `https://`: the request carries the user's
credentials. `WALERA_AUTH_ALLOW_PLAINTEXT=1` allows `http://` for local
development, such as the quick start.

## Credential handling

Tokens, cookies, forwarded header values and `initial_data` are never logged.
After the handshake Walera removes `Authorization`, `Cookie` and forwarded
headers from the request it keeps, holding only the copy each stream needs to
refresh.

## Table streams

`/sse/v1/{table}/all` (channel `<table>:all`) delivers every row of the table
the user may see, which reveals every primary key that changes. Grant table
streams only for publicly enumerable tables; refuse `:all` channels
otherwise, as the example below does.

## Example backend

A minimal backend for local development, standard library only (Python
3.9+). It accepts one hard-coded token, grants three columns of `items`, and
refuses table streams. It has no database, so it sends no snapshot.

```python
# Minimal Walera auth backend for local development. Not for production.
import json
from http.server import BaseHTTPRequestHandler, HTTPServer

TOKENS = {"alice-token": "alice"}           # bearer token -> user id
GRANTS = {"items": ["id", "title", "done"]}  # table -> columns the user may see


class AuthHandler(BaseHTTPRequestHandler):
    def do_POST(self):
        if self.path != "/auth/sessions":
            return self.reply(404, {"reason": "not_found"})
        token = self.headers.get("Authorization", "").removeprefix("Bearer ")
        if token not in TOKENS:
            return self.reply(401, {"reason": "invalid_token"})
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        table, _, pk = body["channel"].partition(":")
        # Wildcards (pk "all") reveal every key: grant them for public tables only.
        if table not in GRANTS or pk == "all":
            return self.reply(403, {"reason": "forbidden"})
        self.reply(200, {"user_id": TOKENS[token], "tables": GRANTS, "ttl_seconds": 60})

    def reply(self, status, payload):
        data = json.dumps(payload).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)


HTTPServer(("0.0.0.0", 9000), AuthHandler).serve_forever()
```

It listens on all interfaces so the Walera container can reach it; do not run
it on a public network. Check it with curl:

```bash
curl -i -X POST localhost:9000/auth/sessions \
  -H "Authorization: Bearer alice-token" -H "Content-Type: application/json" \
  -d '{"channel":"items:1","snapshot":true}'
# HTTP/1.0 200 OK ... {"user_id": "alice", "tables": {"items": ["id", "title", "done"]}, "ttl_seconds": 60}
```

A real backend looks the token or session up the same way the rest of your
API does, and returns only the tables and columns that user may read.
