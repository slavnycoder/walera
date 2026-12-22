import assert from "node:assert/strict";
import { test } from "node:test";
import { createCollection, eq } from "@tanstack/db";
import { Window } from "happy-dom";
import { createSource } from "../src/index.ts";
import { fakeServer, milk, order, put, settle, type Tables } from "./helpers.ts";

const window = new Window();
Object.assign(globalThis, { window, document: window.document });
// After the globals: React looks for a DOM when it loads.
const { createElement, StrictMode, useState } = await import("react");
const { createRoot } = await import("react-dom/client");
const { useLiveQuery } = await import("@tanstack/react-db");

test("a component gets one connection and never half a transaction", async (t) => {
  const server = fakeServer();
  const renders: string[] = [];

  function openOrder() {
    const source = createSource<Tables>({
      url: "https://live.test",
      table: "orders",
      pk: 1,
      fetch: server.fetch,
      tables: { orders: {}, items: {} },
    });
    return { orders: createCollection(source.options("orders")), items: createCollection(source.options("items")) };
  }

  function Page() {
    const [{ orders, items }] = useState(openOrder);
    const head = useLiveQuery((q) => q.from({ o: orders }));
    const list = useLiveQuery((q) =>
      q
        .from({ i: items })
        .innerJoin({ o: orders }, ({ i, o }) => eq(i.order_id, o.id))
        .select(({ i, o }) => ({ id: i.id, count: o.count })),
    );
    renders.push(`${head.data[0]?.count}: ${list.data.map((row) => `${row.id}/${row.count}`).join(" ")}`);
    return null;
  }

  const root = createRoot(window.document.createElement("div") as never);
  t.after(() => root.unmount()); // a failed test must not leave the stream open
  root.render(createElement(StrictMode, null, createElement(Page)));
  await settle();
  await server.live({ orders: [order], items: [milk] });
  assert.equal(server.requests.length, 1);
  assert.equal(renders.at(-1), "1: 7/1");

  renders.length = 0;
  server.last.tx(1, put("insert", "items", { ...milk, id: 8 }), put("update", "orders", { ...order, count: 2 }));
  await settle();
  assert.deepEqual([...new Set(renders)], ["2: 7/2 8/2"]);

  root.unmount();
  const { signal } = server.last;
  if (!signal.aborted) await new Promise((resolve) => signal.addEventListener("abort", resolve));
});
