import { createCollection, type Collection } from "@tanstack/db";
import type { Status } from "@walera/client";
import type { TestContext } from "node:test";
import { fakeServer } from "../../client/test/helpers.ts";
import { createSource } from "../src/index.ts";

export { fakeServer, fakeTime, settle } from "../../client/test/helpers.ts";

export interface Tables {
  orders: { id: number; title: string; count: number };
  items: { id: number; order_id: number; title: string };
}

/** What Walera and the backend send: ids of changes are text. */
export const order = { id: 1, title: "Party", count: 1 };
export const milk = { id: 7, order_id: 1, title: "Milk" };
export const put = (op: string, table: string, data: { id: unknown; [column: string]: unknown }) => ({ op, table, pk: String(data.id), data });
export const remove = (table: string, id: number) => ({ op: "delete", table, pk: String(id) });

export function setup(t: TestContext, onStatus?: (status: Status) => void) {
  const server = fakeServer();
  const statuses: Status[] = [];
  const source = createSource<Tables>({
    url: "https://live.test",
    table: "orders",
    pk: 1,
    fetch: server.fetch,
    tables: { orders: { parse: { id: Number } }, items: { parse: { id: Number, order_id: Number } } },
    onStatus(status) {
      statuses.push(status);
      return onStatus?.(status);
    },
  });
  const orders = createCollection(source.options("orders"));
  const items = createCollection(source.options("items"));
  t.after(() => Promise.all([orders.cleanup(), items.cleanup()]));
  return { server, statuses, source, orders, items };
}

/** Starts a collection the way a screen does; the caller awaits the data. */
export function show(collection: Collection<any, any, any, any, any>): void {
  collection.subscribeChanges(() => {});
}

/** The rows without the fields TanStack DB adds, in key order. */
export function plain(collection: Collection<any, any, any, any, any>): unknown[] {
  return [...collection.keys()].sort().map((key) =>
    Object.fromEntries(Object.entries(collection.get(key)).filter(([name]) => !name.startsWith("$"))),
  );
}
