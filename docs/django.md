# Walera and Django

How to put live updates into a Django project: the browser reads through Walera
and writes through your own views. The example is a page with one order and its
items. It needs Django with PostgreSQL and nothing else; for a larger example see
[walera-demo](https://github.com/slavnycoder/walera-demo).

## The rule your writes must follow

Walera holds you to a discipline, and it is better to know it before the first line of
code:

> **Whoever changes an item saves its order in the same transaction.**

```python
with transaction.atomic():
    item.save()
    item.order.save(update_fields=["updated_at"])
```

The page is subscribed to one row, order 42: its *root*. PostgreSQL reports "row 7 of
`order_items` changed", and Walera does not follow foreign keys, so it cannot tell whose
page that is. The order, changed in the same transaction, is the address.

**Walera does not remind you.** Without the second line the item is saved and nothing is
logged, but the open pages do not show it until they take a new snapshot. If `synced()`
(below) takes five seconds, look here first. The rule holds for every write, not only for
views:

| You write | Save as well |
| --- | --- |
| `item.save()`, `Item.objects.create(…)` | its order |
| `item.delete()` | its order, or the deleted item stays on the open pages |
| `bulk_create`, `QuerySet.update()`, `QuerySet.delete()` | the order, once |
| an item that moves to another order | both orders; both pages start over with a fresh snapshot |
| `order.save()` | nothing, the order is the root itself |
| admin: `Order` with its items as an inline | nothing, the admin saves the order too |
| admin: `Item` on its own; commands, Celery tasks, `psql` | the order, in the same transaction |

Keep to one order per transaction: when several change at once, their pages close and
start over ([all three rules](../README.md#writer-side-discipline)).

In return the rest is seamless. A transaction arrives whole, in one frame, so the page
never shows half of a change; there are no events to publish by hand and no channels to
name; and the page knows when its own write has come back. A [test](#test) keeps the rule
for you, and if too many places write, a [trigger](#a-trigger-instead) does.

## Models

```python
# shop/models.py
from django.conf import settings
from django.db import models


class Order(models.Model):
    owner = models.ForeignKey(settings.AUTH_USER_MODEL, models.CASCADE)
    title = models.TextField()
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "orders"


class Item(models.Model):
    order = models.ForeignKey(Order, models.CASCADE)
    title = models.TextField()
    price = models.DecimalField(max_digits=10, decimal_places=2)

    class Meta:
        db_table = "order_items"
```

`db_table` is optional. The browser sees these names in the address of the stream
and in the data. For existing tables [aliases](../README.md#table-aliases) do the same
without renaming anything: with `"public.shop_order" = "orders"` and
`"public.shop_item" = "order_items"` the view below stays as it is, and only SQL, such as
the publication, uses the real names.

`updated_at` is what the rule writes: `auto_now` gives it a new value on every save.

## Publication

It tells PostgreSQL which tables Walera may stream:

```python
# shop/migrations/0002_live.py
from django.db import migrations


class Migration(migrations.Migration):
    dependencies = [("shop", "0001_initial")]
    operations = [
        migrations.RunSQL(
            "CREATE PUBLICATION walera_pub FOR TABLE orders, order_items"
            " WITH (publish = 'insert, update, delete')",
            "DROP PUBLICATION walera_pub",
        )
    ]
```

- A further child table needs a place in it: `ALTER PUBLICATION walera_pub ADD TABLE …`.
- The role that runs the migrations must own the tables and have `CREATE` on the
  database.

## Permissions and snapshot

Walera asks this view who may open a stream, which columns they may see, and what
is on the screen now ([contract](auth.md)).

```python
# shop/live.py
import json
import time

from django.conf import settings
from django.contrib.auth import get_user_model
from django.db import connection, transaction
from django.http import JsonResponse
from django.utils.crypto import constant_time_compare
from django.views.decorators.csrf import csrf_exempt
from django.views.decorators.http import require_POST

from .models import Item, Order

User = get_user_model()
COLUMNS = {
    "orders": ["id", "title", "updated_at"],
    "order_items": ["id", "order_id", "title", "price"],
}


@csrf_exempt  # Walera has no CSRF token, and the view changes nothing
@transaction.non_atomic_requests  # the snapshot opens its own transaction
@require_POST
def permissions(request):
    if not constant_time_compare(request.headers.get("X-Walera-Secret", ""), settings.WALERA_AUTH_SECRET):
        return JsonResponse({"reason": "wrong secret"}, status=503)
    body = json.loads(request.body)
    opening = "user_id" not in body
    if opening:  # the browser's own session cookie
        user = request.user if request.user.is_authenticated else None
    else:        # a stream that is open already
        user = User.objects.filter(pk=body["user_id"], is_active=True).first()
    if user is None:
        return JsonResponse({"reason": "no user"}, status=401)
    table, _, pk = body["channel"].partition(":")
    order = None
    if table == "orders" and pk.isdecimal():
        order = Order.objects.filter(pk=int(pk), owner=user).first()
    if order is None or str(order.pk) != pk:  # "042" would never receive a change
        return JsonResponse({"reason": "no such order"}, status=404)
    answer = {"user_id": str(user.pk), "tables": COLUMNS}
    if opening:
        answer["initial_data"] = read_screen(order.pk)
        answer["expires_at"] = int(time.time()) + 12 * 3600
    return JsonResponse(answer)


def read_screen(order_id):
    """All rows of the page as of one moment."""
    with transaction.atomic():
        with connection.cursor() as cursor:
            cursor.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        return {
            "orders": read(Order.objects.filter(pk=order_id), COLUMNS["orders"]),
            "order_items": read(Item.objects.filter(order=order_id), COLUMNS["order_items"]),
        }


def read(queryset, columns):
    """The rows as Walera sends them later: bigint as text."""
    model = queryset.model._meta
    big = [c for c in columns if model.get_field(c).db_type(connection) == "bigint"]
    rows = queryset.values(*columns)
    return [row | {c: str(row[c]) for c in big if row[c] is not None} for row in rows]
```

Add it to the root URLs as `path("auth/permissions", live.permissions)`. Only Walera
needs to reach it, so keep it out of your public proxy if you can.

- Walera sends the browser's cookie once, when a stream opens. Then it asks every minute
  (`WALERA_AUTH_TTL`) by `user_id`, so a user with `is_active = False` loses the stream,
  but one who has logged out does not: at logout call `close()` in every open tab.
  `expires_at` ends every stream after 12 hours at the latest, on other devices too
  ([more](auth.md#which-credentials-to-give)).
- With JWT instead of sessions check the token where the view reads `request.user`; the
  rest stays the same.
- The rows are read by the same `COLUMNS` that go into the grant. Walera filters
  the changes but not the snapshot: a column too many here reaches the browser.
- Grant at least one column of `orders` besides `id`. Otherwise Walera leaves the order
  out, and the items of that transaction with it.
- Different users may get different columns. If the answer changes while a stream
  is open, the page starts over with a new snapshot within a minute.
- Ids are `bigint` in Django by default, and Walera sends `bigint` as text, because
  JavaScript numbers are not exact above 2^53. `read` does the same, or an id would
  turn from a number into text when its row changes. `JsonResponse` already writes a
  `Decimal` as text.

## Settings

Walera forwards the session cookie, so the browser needs no other token:

```bash
WALERA_DATABASE_URL=postgres://walera:secret@db:5432/app
WALERA_AUTH_URL=https://app.internal
WALERA_AUTH_SECRET=…  # openssl rand -hex 32
WALERA_AUTH_FORWARD_COOKIES=sessionid
```

Django gets the same secret, so that nobody else can ask the view about a user:

```python
# settings.py
import os

WALERA_AUTH_SECRET = os.environ["WALERA_AUTH_SECRET"]
if not WALERA_AUTH_SECRET:  # a request without the header would pass
    raise ValueError("WALERA_AUTH_SECRET is empty")
```

The role `walera` needs only `REPLICATION`, and the server, before PostgreSQL 19,
`wal_level = logical` ([PostgreSQL setup](postgres.md)). The simplest arrangement
for the cookie is one origin: let your proxy pass `/sse/` to Walera and the rest
to Django.

Walera calls Django as `app.internal` here:

- Add that name to `ALLOWED_HOSTS`. Otherwise Django answers `400` and the stream
  gets `503`.
- With `SECURE_SSL_REDIRECT` use an `https://` address, or add
  `r"^auth/permissions$"` to `SECURE_REDIRECT_EXEMPT`: Walera does not follow
  redirects.

## Writes

Here is [the rule](#the-rule-your-writes-must-follow) in a view. It also returns the ID of
its transaction, so the page knows when the change has come back:

```python
# shop/views.py
from django.contrib.auth.decorators import login_required
from django.db import connection, transaction
from django.http import JsonResponse
from django.shortcuts import get_object_or_404
from django.views.decorators.http import require_POST

from .models import Item


@login_required
@require_POST
def rename_item(request, pk):
    with transaction.atomic():
        item = get_object_or_404(Item, pk=pk, order__owner=request.user)
        item.title = request.POST["title"]
        item.save(update_fields=["title"])
        item.order.save(update_fields=["updated_at"])  # without it the page does not move
        return JsonResponse({"tx_id": current_tx_id()})


@login_required
@require_POST
def delete_item(request, pk):
    with transaction.atomic():
        item = get_object_or_404(Item, pk=pk, order__owner=request.user)
        item.delete()
        item.order.save(update_fields=["updated_at"])
        return JsonResponse({"tx_id": current_tx_id()})


def current_tx_id():
    """Call it inside the atomic() block that writes."""
    with connection.cursor() as cursor:
        cursor.execute("SELECT pg_current_xact_id()::text")
        return cursor.fetchone()[0]
```

The test below expects them at `items/<int:pk>/rename` and `items/<int:pk>/delete`.

## In the browser

```ts
import { createStore } from "@walera/client";

const order = createStore({
  url: location.origin,
  table: "orders",
  pk: 42,
  tables: ["orders", "order_items"],
  parse: { orders: { updated_at: (v) => new Date(v) }, order_items: { price: Number } },
});

const { tx_id } = await renameItem(7, "Milk"); // your fetch, with the CSRF token
await order.synced(tx_id); // the new title is in order.getSnapshot() now
```

The ids are text here, `"42"`. More, React included:
[`@walera/client`](../clients/js/client/README.md) and
[`@walera/tanstack-db`](../clients/js/tanstack-db/README.md).

## Counts, sums and other computed values

Walera streams rows, not the results of queries. An `annotate(Count(…))`, a `Sum`, a
`@property` or a column joined from elsewhere is not in the row, so put into the snapshot
it would stay as it was when the page opened. There are two ways to keep it live.

**The page has all the rows: compute it in the browser.** The order page above has every
item, so there is nothing to store:

```ts
const { order_items } = order.getSnapshot().tables;
const total = [...order_items.values()].reduce((sum, item) => sum + item.price, 0);
```

**It does not: store the value in the parent row.** Take a list of orders with their
totals, or a page that gets only the last 50 items. Give `Order` a column, here
`total = models.DecimalField(max_digits=12, decimal_places=2, default=0)`, add it to
`COLUMNS`, and compute it again in every transaction that changes the items:

```python
with transaction.atomic():
    order = Order.objects.select_for_update().get(pk=order_id)  # first, see below
    order.item_set.create(title="Milk", price="1.20")  # or an update, or a delete
    order.total = order.item_set.aggregate(total=Sum("price", default=0))["total"]
    order.save(update_fields=["total", "updated_at"])
```

- This keeps [the rule](#the-rule-your-writes-must-follow) as well: the order is saved,
  and the item and the new total arrive in one frame.
- Lock the order before you write. Otherwise two transactions at the same time do not see
  each other's items, and the later one stores a wrong total.
- Fill the column for the existing orders in the migration that adds it.
- The [trigger](#a-trigger-instead) below saves the order but does not compute the total.
- A page with many orders needs a root of its own, say the customer they belong to: save
  that row in the same transaction too. `orders/all` has no filter by user, so it is only
  for orders that everyone may see.

## Test

A forgotten order fails silently, so let a test notice. PostgreSQL keeps in `xmin` which
transaction wrote a row; for the order it must differ after every write. Give each view,
command and task that writes items such a check:

```python
# shop/tests.py
from contextlib import contextmanager

from django.contrib.auth.models import User
from django.db import connection
from django.test import TransactionTestCase

from .models import Item, Order


class LiveTest(TransactionTestCase):  # TestCase would put everything into one transaction
    @contextmanager
    def assertReachesPage(self, order):
        before = self.last_writer(order)
        yield
        self.assertNotEqual(self.last_writer(order), before, "the order was not saved")

    def last_writer(self, order):
        with connection.cursor() as cursor:
            cursor.execute("SELECT xmin::text FROM orders WHERE id = %s", [order.pk])
            return cursor.fetchone()[0]

    def test_writes_reach_the_page(self):
        ann = User.objects.create(username="ann")
        self.client.force_login(ann)
        order = Order.objects.create(owner=ann, title="Food")
        item = Item.objects.create(order=order, title="Milk", price="1.20")
        with self.assertReachesPage(order):
            self.client.post(f"/items/{item.pk}/rename", {"title": "Oat milk"})
        with self.assertReachesPage(order):
            self.client.post(f"/items/{item.pk}/delete")
```

The check does not see whether both writes shared a transaction; `atomic()` around them
does that.

## A trigger instead

If items are written from many places, or by programs that are not Django, the database
can keep the rule for all of them. The views then need no `order.save()`, though it does
no harm. Add this to the migration:

```python
FORWARD = """
CREATE FUNCTION touch_order() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    UPDATE orders SET updated_at = now()
    WHERE id IN (OLD.order_id, NEW.order_id)
      AND xmin <> pg_current_xact_id()::xid; -- once per transaction is enough
    RETURN NULL;
END $$;

CREATE TRIGGER touch_order AFTER INSERT OR UPDATE OR DELETE ON order_items
    FOR EACH ROW EXECUTE FUNCTION touch_order();
"""

BACKWARD = """
DROP TRIGGER touch_order ON order_items;
DROP FUNCTION touch_order;
"""

# operations: migrations.RunSQL(FORWARD, BACKWARD)
```

- `OLD` and `NEW` together cover an item that moves to another order.
- Each further child table needs the trigger too.
- One order per transaction is still up to you.

## Traps

- **One root per transaction.** Items of two orders written in one transaction
  close the pages of both with `multi_root`; they come back with a fresh snapshot.
  That is harmless now and then, for example when the admin saves a list with
  `list_editable`. In a loop over many orders give each its own `atomic()`.
- **`TRUNCATE` is not streamed**, and a row-level trigger does not see it either.
- **`LoginRequiredMiddleware`** sends a refresh, which has no session, to the login page:
  streams open and end with `auth_unavailable` after their first refresh. Put
  `@login_not_required` from `django.contrib.auth.decorators` on `permissions`.
- **[django-modern-rest](https://github.com/wemake-services/django-modern-rest)**
  answers a `POST` with `201` unless told otherwise, and Walera accepts only `200`.
  Its `DjangoSessionSyncAuth` demands a CSRF token, which Walera does not have, and a
  session, which it sends only when a stream opens: find the user in the handler, as above.
