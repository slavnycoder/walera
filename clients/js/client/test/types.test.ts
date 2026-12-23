import { createStore, type Change } from "../src/index.ts";

interface Order {
  id: string;
  title: string;
}
interface Item {
  id: string;
  order_id: string;
  title: string;
  price: number;
  created_at: Date;
}

// Checked by tsc; never run.
export function types(): void {
  const order = createStore<{ orders: Order; items: Item }>({
    url: "https://live.example.com",
    table: "orders",
    pk: 42,
    token: () => "token",
    tables: ["orders", "items"],
    parse: { items: { price: Number, created_at: (v) => new Date(v) } },
  });
  const price: number | undefined = order.getSnapshot().tables.items.get("7")?.price;

  const base = { url: "", table: "orders", pk: 1 } as const;
  // @ts-expect-error: no such column
  createStore<{ orders: Order }>({ ...base, tables: ["orders"], parse: { orders: { titel: String } } });
  // @ts-expect-error: no such key column
  createStore<{ orders: Order }>({ ...base, tables: ["orders"], key: { orders: "uuid" } });
  // @ts-expect-error: no such root table
  createStore<{ orders: Order }>({ ...base, table: "items", tables: ["orders"] });
  // @ts-expect-error: a price is a number
  createStore<{ items: Item }>({ ...base, table: "items", tables: ["items"], parse: { items: { price: String } } });
  // @ts-expect-error: no such table
  createStore<{ orders: Order }>({ ...base, tables: ["orders", "itmes"] });
  // @ts-expect-error: no such table to convert
  createStore<{ orders: Order }>({ ...base, tables: ["orders"], parse: { itmes: { price: Number } } });
  // @ts-expect-error: no such table to key
  createStore<{ orders: Order }>({ ...base, tables: ["orders"], key: { itmes: "id" } });

  // Without <Tables> the names come from the list, and the rows are any.
  const inferred = createStore({ ...base, tables: ["orders", "items"], parse: { items: { price: Number } }, key: { items: "uuid" } });
  inferred.getSnapshot().tables.orders.get("42")?.title.trim();
  // @ts-expect-error: no such table to convert
  createStore({ ...base, tables: ["orders", "items"], parse: { itmes: { price: Number } } });

  // @ts-expect-error: the snapshot is read-only
  order.getSnapshot().tables.items.clear();
  // @ts-expect-error: the snapshot is read-only
  order.getSnapshot().tables.items = new Map<string, Item>();

  const change = {} as Change<{ orders: Order; items: Item }>;
  if (change.op !== "delete" && change.table === "items") change.data.price?.toFixed(2);
}
