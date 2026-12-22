import { test } from "node:test";
import { createStore, type Change } from "../src/index.ts";

interface Order {
  id: number;
  title: string;
}
interface Item {
  id: number;
  order_id: number;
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
    tables: {
      orders: {},
      items: { parse: { price: Number, created_at: (v) => new Date(v) } },
    },
  });
  const price: number | undefined = order.getSnapshot().tables.items.get("7")?.price;
  void price;

  const base = { url: "", table: "orders", pk: 1 } as const;
  // @ts-expect-error: no such column
  createStore<{ orders: Order }>({ ...base, tables: { orders: { parse: { titel: String } } } });
  // @ts-expect-error: no such key column
  createStore<{ orders: Order }>({ ...base, tables: { orders: { key: "uuid" } } });
  // @ts-expect-error: a table is missing
  createStore<{ orders: Order; items: Item }>({ ...base, tables: { orders: {} } });
  // @ts-expect-error: the snapshot is read-only
  order.getSnapshot().tables.items.clear();

  const change = {} as Change<{ orders: Order; items: Item }>;
  if (change.op !== "delete" && change.table === "items") change.data.price?.toFixed(2);
}

test("types compile", () => {});
