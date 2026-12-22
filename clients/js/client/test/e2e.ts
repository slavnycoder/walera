// Driven by test/integration/22_js_client_test.go. Prints every state of one
// store per list as a JSON line; a transaction id on stdin is passed to synced().
import { createInterface } from "node:readline";
import { createStore } from "../src/index.ts";

interface Tables {
  todo_lists: { id: number; title: string };
  tasks: { id: number; todo_list_id: number; title: string };
}

const [url, token, ...lists] = process.argv.slice(2);
const print = (value: unknown) => console.log(JSON.stringify(value));

const stores = lists.map((list) => {
  const store = createStore<Tables>({
    url: url!,
    table: "todo_lists",
    pk: list,
    token: () => token,
    tables: { todo_lists: {}, tasks: {} },
  });
  store.subscribe(() => {
    const { status, tables } = store.getSnapshot();
    print({
      list,
      state: status.state,
      reason: status.reason,
      httpStatus: status.httpStatus,
      titles: [...tables.todo_lists.values()].map((row) => row.title),
      tasks: [...tables.tasks.values()].map((row) => row.title),
    });
  });
  return store;
});

createInterface({ input: process.stdin })
  .on("line", async (txId) => {
    await stores[0]!.synced(txId);
    print({ synced: txId });
  })
  .on("close", () => process.exit()); // the test is gone, even if it was killed
