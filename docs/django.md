# Walera and Django

How to put live updates into a Django project: the browser reads through Walera
and writes through your own views. The example is a page with one order and its
items. It needs Django with PostgreSQL and nothing else; for a larger example see
[walera-demo](https://github.com/slavnycoder/walera-demo).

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
and in the data.

## Trigger and publication

The page subscribes to one row of `orders`, its root. Walera sends a change of an
item only if the same transaction also changes the order
([why](../README.md#writer-side-discipline)). A trigger does this for every writer:
your views, the admin, `bulk_create`, `psql`.

```python
# shop/migrations/0002_live.py
from django.db import migrations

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

CREATE PUBLICATION walera_pub FOR TABLE orders, order_items
    WITH (publish = 'insert, update, delete');
"""

BACKWARD = """
DROP PUBLICATION walera_pub;
DROP TRIGGER touch_order ON order_items;
DROP FUNCTION touch_order;
"""


class Migration(migrations.Migration):
    dependencies = [("shop", "0001_initial")]
    operations = [migrations.RunSQL(FORWARD, BACKWARD)]
```

- Do not leave out `DELETE`: a deleted item would stay on the open pages.
- `OLD` and `NEW` together cover an item that moves to another order. Both orders
  change then, so both pages start over with a fresh snapshot.
- Each further child table needs the trigger too, and a place in the publication:
  `ALTER PUBLICATION walera_pub ADD TABLE …`.
- The role that runs the migrations must own the tables and have `CREATE` on the
  database.

## Permissions and snapshot

Walera asks this view who may open a stream, which columns they may see, and what
is on the screen now ([contract](auth.md)).

```python
# shop/live.py
import json

from django.db import connection, transaction
from django.http import JsonResponse
from django.views.decorators.csrf import csrf_exempt
from django.views.decorators.http import require_POST

from .models import Item, Order

COLUMNS = {
    "orders": ["id", "title", "updated_at"],
    "order_items": ["id", "order_id", "title", "price"],
}


@csrf_exempt  # Walera has no CSRF token, and the view changes nothing
@transaction.non_atomic_requests  # the snapshot opens its own transaction
@require_POST
def sessions(request):
    if not request.user.is_authenticated:
        return JsonResponse({"reason": "no session"}, status=401)
    body = json.loads(request.body)
    table, _, pk = body["channel"].partition(":")
    order = None
    if table == "orders" and pk.isdecimal():
        order = Order.objects.filter(pk=int(pk), owner=request.user).first()
    if order is None or str(order.pk) != pk:  # "042" would never receive a change
        return JsonResponse({"reason": "no such order"}, status=404)
    answer = {"user_id": str(request.user.pk), "tables": COLUMNS}
    if body["snapshot"]:
        answer["initial_data"] = read_screen(order.pk)
    return JsonResponse(answer)


def read_screen(order_id):
    """All rows of the page as of one moment."""
    with transaction.atomic():
        with connection.cursor() as cursor:
            cursor.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        return {
            "orders": list(Order.objects.filter(pk=order_id).values(*COLUMNS["orders"])),
            "order_items": list(Item.objects.filter(order=order_id).values(*COLUMNS["order_items"])),
        }
```

Add it to the root URLs as `path("auth/sessions", live.sessions)`. Only Walera
needs to reach it, so keep it out of your public proxy if you can.

- The rows are read by the same `COLUMNS` that go into the grant. Walera filters
  the changes but not the snapshot: a column too many here reaches the browser.
- Different users may get different columns. If the answer changes while a stream
  is open, the page starts over with a new snapshot within a minute
  (`WALERA_AUTH_TTL`).
- `JsonResponse` already writes a `Decimal` as text, as Walera does.

## Settings

Walera forwards the session cookie, so the browser needs no other token:

```bash
WALERA_DATABASE_URL=postgres://walera:secret@db:5432/app
WALERA_AUTH_URL=https://app.internal
WALERA_AUTH_FORWARD_COOKIES=sessionid
```

The role `walera` needs only `REPLICATION`, and the server `wal_level = logical`
([PostgreSQL setup](postgres.md)). The simplest arrangement for the cookie is one
origin: let your proxy pass `/sse/` to Walera and the rest to Django.

Walera calls Django as `app.internal` here:

- Add that name to `ALLOWED_HOSTS`. Otherwise Django answers `400` and the stream
  gets `503`.
- With `SECURE_SSL_REDIRECT` use an `https://` address, or add
  `r"^auth/sessions$"` to `SECURE_REDIRECT_EXEMPT`: Walera does not follow
  redirects.

## Writes

A view returns the ID of its transaction, and the page knows when that change has
come back:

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
        return JsonResponse({"tx_id": current_tx_id()})


def current_tx_id():
    """Call it inside the atomic() block that writes."""
    with connection.cursor() as cursor:
        cursor.execute("SELECT pg_current_xact_id()::text")
        return cursor.fetchone()[0]
```

## In the browser

```ts
import { createStore } from "@walera/client";

const order = createStore({
  url: location.origin,
  table: "orders",
  pk: 42,
  tables: {
    orders: { parse: { id: Number, updated_at: (v) => new Date(v) } },
    order_items: { parse: { id: Number, order_id: Number, price: Number } },
  },
});

const { tx_id } = await renameItem(7, "Milk"); // your fetch, with the CSRF token
await order.synced(tx_id); // the new title is in order.getSnapshot() now
```

Convert the ids as here: Django's `bigint` keys are numbers in the snapshot and
text in the changes. More, React included:
[`@walera/client`](../clients/js/client/README.md) and
[`@walera/tanstack-db`](../clients/js/tanstack-db/README.md).

## Test

A child table without the trigger fails silently: the page just does not move.
This test notices. PostgreSQL keeps in `xmin` which transaction wrote a row, so it
must differ after every write:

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
        self.assertNotEqual(self.last_writer(order), before, "the order was not touched")

    def last_writer(self, order):
        with connection.cursor() as cursor:
            cursor.execute("SELECT xmin::text FROM orders WHERE id = %s", [order.pk])
            return cursor.fetchone()[0]

    def test_items_reach_the_page(self):
        order = Order.objects.create(owner=User.objects.create(username="ann"), title="Food")
        with self.assertReachesPage(order):
            item = Item.objects.create(order=order, title="Milk", price="1.20")
        with self.assertReachesPage(order):
            Item.objects.filter(pk=item.pk).update(title="Oat milk")
        with self.assertReachesPage(order):
            item.delete()
```

## Traps

- **One root per transaction.** Items of two orders written in one transaction
  close the pages of both with `multi_root`; they come back with a fresh snapshot.
  That is harmless now and then, for example when the admin saves a list with
  `list_editable`. In a loop over many orders give each its own `atomic()`.
- **`TRUNCATE` is not streamed**, and neither the trigger nor Walera sees it.
- **[django-modern-rest](https://github.com/wemake-services/django-modern-rest)**
  answers a `POST` with `201` unless told otherwise, and Walera accepts only `200`.
  Its `DjangoSessionSyncAuth` demands a CSRF token, which Walera does not have:
  check `request.user` in the handler, as above.
