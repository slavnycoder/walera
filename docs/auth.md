# Auth backend contract

Walera does not authenticate users or store permissions. It asks your
backend, through one endpoint, and enforces the answer. Every unclear
outcome closes or refuses the stream.

The address and the request changed in 6.0: see [Upgrading from 5.x](#upgrading-from-5x).

## When Walera calls it

- **Handshake.** Before the stream opens, with the client's own credentials: who is
  this, and what may they see? The client waits for the answer (10 s timeout). A second
  request follows if the data changed meanwhile, see [Snapshot](#snapshot).
- **Refresh.** While the stream is open, every TTL, with the `user_id` of the
  handshake answer instead of credentials: may this user still see it? The TTL is the
  `ttl_seconds` of the handshake response, or `WALERA_AUTH_TTL` (default
  `60s`) when it is absent or zero. The first refresh is delayed by a random
  extra 0 – TTL/2 so streams opened together do not refresh together. The
  timeout is 2 s.

So a changed permission or a disabled user reaches streams that are already open. An
expired token or a logout does not: see
[Which credentials to give](#which-credentials-to-give).

## Request

When a stream opens:

```http
POST /auth/permissions HTTP/1.1
X-Walera-Secret: 5f0c…e9
Authorization: Bearer alice-token
Content-Type: application/json
Accept: application/json
X-Request-ID: 4KQZ7M2XWB5RJTN3HCYVGE6PLA

{"channel":"items:1"}
```

On every refresh:

```http
POST /auth/permissions HTTP/1.1
X-Walera-Secret: 5f0c…e9
Content-Type: application/json
Accept: application/json
X-Request-ID: QH2VN6TJYB4MWK7RXD3CGA5EZS

{"channel":"items:1","user_id":"alice"}
```

The URL is `WALERA_AUTH_URL` + `/auth/permissions`; a base path such as
`https://api.example/internal` is kept. Give the URL without a trailing slash.

| Part | Handshake | Refresh |
| --- | --- | --- |
| `X-Walera-Secret` | [The secret](#the-secret). Check it before anything else. | The same. |
| `channel` | `<table>:<pk>`, or `<table>:all` for a table stream. | The same. |
| `user_id` | Absent: find the user by the credentials, and return the [snapshot](#snapshot). | The `user_id` you answered with at the handshake. Only the permissions are needed; Walera ignores `initial_data`. |
| `Authorization` | The client's own `Authorization: Bearer …` header, if it sent one. | Absent. |
| Cookies and other headers | Those you [allowed](#forwarding-cookies-and-headers). | Absent. |
| `X-Request-ID` | The client's, or one Walera generates. | A new random one each time. |

**The permissions must follow from `user_id` and `channel` alone**, because a refresh
has nothing else. If they also depend on a header such as `X-Tenant` or on a field of
the token, put that into `user_id`: `"7:acme"`. For Walera it is an opaque string, but it
appears in the logs, so keep secrets out of it, and `WALERA_MAX_STREAMS_PER_USER` counts
the streams of each different value.

Keep the address out of any middleware that demands a login: a refresh has none.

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
  "expires_at": 1798146000,
  "initial_data": {
    "items": [{"id": 1, "title": "buy milk", "done": false}],
    "item_tags": [{"id": 7, "item_id": 1, "tag": "home"}]
  }
}
```

| Field | Meaning |
| --- | --- |
| `user_id` | Required, a non-empty string, on a refresh too. Walera [sends it back](#request) on every refresh. |
| `tables` | Table name (no schema), or its [alias](#table-aliases) if it has one → columns the user may receive. The subscribed table must be present, otherwise the handshake gets `403 {"reason":"not_allowed"}`. Changes to tables not listed here are never sent; the primary key is always sent. Users with exactly the same tables and columns share the work of filtering and encoding, so give users of one role identical lists. |
| `ttl_seconds` | Optional refresh interval for this stream, at most 3600: Walera takes a larger number as one hour, so that a mistake here cannot switch the re-checks off. Read from the handshake only. |
| `expires_at` | Optional end of this stream: a whole number of Unix seconds, like `exp` in a JWT. At that time, or at once if it has passed, the stream ends with `auth_revoked`, and the client opens a new one with its current credentials. Without the field, or with `null` or `0`, there is no limit, so make sure that a missing `exp` does not end up here. Read from the handshake only. |
| `initial_data` | Optional. Sent to the client as the first frame (`event: initial_data`), see [Snapshot](#snapshot). |

A body over 10 MiB, one Walera cannot parse, or one without `user_id` counts
as unavailable. So does an `expires_at` that is a fraction, a text, or more than a year
from now in either direction, such as milliseconds or a duration (`3600`) by mistake; on
a refresh as well, although its value is not used there.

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

Answer a wrong secret with `503`, not `401`: it is a mistake in the configuration, not a
refusal of this user. After a `401` clients give up and clear the screen; after a `503`
they keep trying, and Walera logs `auth: unexpected backend status`.

Deny bodies reach the client verbatim with `Content-Type: application/json`,
so do not put anything there the client must not see.

A revocation therefore takes effect at the next refresh: within one TTL, or
1.5 TTL for a stream's first refresh. During a backend outage a stream
outlives a failed refresh by at most about 21 s (13 s of backoff plus 2 s
timeouts).

## The secret

A refresh carries no credentials, so your backend has to know that it is Walera who
asks. Both sides share a secret, and Walera sends it with every request as
`X-Walera-Secret`:

```bash
openssl rand -hex 32   # the value of WALERA_AUTH_SECRET
```

- It is at least 32 visible ASCII characters without spaces. Walera reads it only from
  the environment, not from the configuration file, and does not start without it.
- Compare it in constant time (`hmac.compare_digest` in Python), and do not let the
  backend start with an empty one: a request without the header would then pass.
- All instances of Walera get the same one.
- To replace it without an interruption, let the backend accept both the old and the new
  one, restart Walera with the new one, then drop the old.

## Which credentials to give

Walera needs the client's credentials once, to open a stream. Give it what your API
takes: a short-lived access token or the session cookie, never a refresh token.

An open stream outlives them, also one opened with a stolen token. Therefore:

- **Close the streams on logout, in every open tab.** Walera does not learn of a logout.
  `close()` in [`@walera/client`](../clients/js/client/README.md#states) covers only its
  own page; a `BroadcastChannel` can tell the other tabs. Streams on other devices go on
  until `expires_at`.
- **Send `expires_at`**, for example 12 hours from now, so that no stream goes on for
  ever. The time in the token's `exp` ties the stream to the token, but every new stream
  costs a snapshot: with tokens of 15 minutes, four an hour for each open page.
- **For "log out everywhere"** give each user a version number and write it into every
  token or session you issue. Answer with the number from the token, `"7:3"`, not with the
  one in the user's record. Such a logout raises the number in the record; from then on
  answer `401` to an older one, on a refresh and also when a stream opens. Otherwise a
  stolen token that has not expired opens a new stream.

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
  `Connection`, `Transfer-Encoding`, `Cookie`, `X-Request-Id`, `Origin`,
  `X-Walera-Secret`.

## Plain HTTP

`WALERA_AUTH_URL` must use `https://`: the request carries the user's
credentials and the secret. `WALERA_AUTH_ALLOW_PLAINTEXT=1` allows `http://` for local
development, such as the quick start.

## Credential handling

The secret, tokens, cookies, forwarded header values and `initial_data` are never
logged. After the opening Walera neither uses nor stores the client's credentials, but a
dump of its memory can still show those of clients that are connected or were a moment
ago ([why](architecture.md#security-decisions)), so give it short-lived ones.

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
import hmac
import json
from http.server import BaseHTTPRequestHandler, HTTPServer

SECRET = "local-development-secret-only-000"  # WALERA_AUTH_SECRET
TOKENS = {"alice-token": "alice"}             # bearer token -> user id
GRANTS = {"items": ["id", "title", "done"]}   # table -> columns the user may see


class AuthHandler(BaseHTTPRequestHandler):
    def do_POST(self):
        if self.path != "/auth/permissions":
            return self.reply(404, {"reason": "not_found"})
        if not hmac.compare_digest(self.headers.get("X-Walera-Secret", "").encode(), SECRET.encode()):
            return self.reply(503, {"reason": "wrong_secret"})
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        user = body.get("user_id")  # a refresh of an open stream
        if user is None:            # a new stream: the client's own token
            user = TOKENS.get(self.headers.get("Authorization", "").removeprefix("Bearer "))
        if user not in TOKENS.values():
            return self.reply(401, {"reason": "invalid_token"})
        table, _, pk = body["channel"].partition(":")
        # Wildcards (pk "all") reveal every key: grant them for public tables only.
        if table not in GRANTS or pk == "all":
            return self.reply(403, {"reason": "forbidden"})
        self.reply(200, {"user_id": user, "tables": GRANTS, "ttl_seconds": 60})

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
curl -i -X POST localhost:9000/auth/permissions \
  -H "X-Walera-Secret: local-development-secret-only-000" \
  -H "Authorization: Bearer alice-token" -H "Content-Type: application/json" \
  -d '{"channel":"items:1"}'
# HTTP/1.0 200 OK ... {"user_id": "alice", "tables": {"items": ["id", "title", "done"]}, "ttl_seconds": 60}
```

A real backend looks the token or session up the same way the rest of your
API does, and on a refresh the user, who may have been disabled since. It returns only
the tables and columns that user may read.

## Upgrading from 5.x

| | 5.x | 6.0 |
| --- | --- | --- |
| Address | `/auth/sessions` | `/auth/permissions` |
| Who is asking | not checked | `X-Walera-Secret` |
| New stream | `"snapshot": true` | no `user_id` |
| Refresh | `"snapshot": false`, with the credentials | `user_id`, without credentials |
| The token expires | the stream ends at the next refresh | the stream goes on, unless you send `expires_at` |
| The user logs out | the stream ends at the next refresh | the page [closes it](#which-credentials-to-give) |
| The user is disabled, or their permissions change | the stream ends at the next refresh | the same |

The answer only gains `expires_at`, but its `user_id` must now be
[enough to decide the permissions](#request). Walera also needs PostgreSQL 15 or newer.

1. Generate [the secret](#the-secret). Add `/auth/permissions` to the backend and keep
   `/auth/sessions` as it is. Exceptions made for the old address, from CSRF checks or the
   redirect to HTTPS for example, are needed for the new one too. A rule that demands a
   login must not cover it: a refresh has no credentials, so streams would open and then
   end at their first refresh. Let your pages close their streams
   [on logout](#which-credentials-to-give).
2. Update Walera to 6.0 and set `WALERA_AUTH_SECRET` in the same step: 5.x does not know
   the variable and does not start with it. Instances of both versions can run side by
   side.
3. Remove `/auth/sessions` once no 5.x is left and you do not want to go back. Going back
   also means removing `WALERA_AUTH_SECRET`.

Do not update Walera first. Your backend would answer `404` to the new address, and on
`404` `@walera/client` stops and clears the screen instead of trying again.
