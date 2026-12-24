import assert from "node:assert/strict";
import { type TestContext, test } from "node:test";
import { inspect } from "node:util";
import { connect, type ConnectOptions, type Status } from "../src/connect.ts";
import { createStore } from "../src/store.ts";
import { fakeServer, fakeTime, settle } from "./helpers.ts";

interface Tables {
  orders: { id: number; title: string };
}
const row = { orders: [{ id: 42, title: "a" }] };
const update = { op: "update", table: "orders", pk: "42", data: { id: 42, title: "b" } };

const bare = { url: "", table: "orders", pk: 1, tables: ["orders"], onSnapshot() {}, onTx() {} } as const;

/** A connection to a fake server with mocked time and a log of its callbacks. */
function setup(t: TestContext, options: Partial<ConnectOptions<Tables>> = {}) {
  const tick = fakeTime(t);
  const server = fakeServer();
  const log: string[] = [];
  const statuses: Status[] = [];
  const connection = connect<Tables>({
    url: "http://walera/",
    table: "orders",
    pk: 42,
    tables: ["orders"],
    fetch: server.fetch,
    onSnapshot: (tables) => void log.push(`snapshot ${tables.orders.size}`),
    onTx: (tx) => void log.push(`tx ${tx.txId} ${tx.changes.length}`),
    onStatus(status) {
      statuses.push(status);
      log.push([status.state, status.reason, status.httpStatus].filter(Boolean).join(" "));
    },
    ...options,
  });
  t.after(() => connection.close());
  /** Asserts that the next request comes after ms, not earlier. */
  const nextRequestAfter = async (ms: number) => {
    const before = server.requests.length;
    await tick(ms - 1);
    assert.equal(server.requests.length, before, `request earlier than ${ms} ms`);
    await tick(1);
    assert.equal(server.requests.length, before + 1, `no request after ${ms} ms`);
  };
  return { connection, server, log, statuses, tick, nextRequestAfter };
}

test("delivers the snapshot, then transactions", async (t) => {
  const { connection, server, log } = setup(t, { token: () => "secret" });
  assert.deepEqual(connection.status, { state: "connecting" });
  await server.live(row);
  server.last.tx(7, update);
  await settle();
  assert.deepEqual(log, ["snapshot 1", "live", "tx 7 1"]);
  assert.equal(server.last.url, "http://walera/sse/v1/orders/42");
  assert.equal(server.last.token, "Bearer secret");
});

test("the key is encoded; an empty key or an unlisted root table throws", async (t) => {
  const { server } = setup(t, { pk: "a/b c" });
  await settle();
  assert.equal(server.last.url, "http://walera/sse/v1/orders/a%2Fb%20c");
  assert.equal(server.last.token, undefined);
  for (const pk of ["", undefined, null]) {
    assert.throws(() => connect<Tables>({ ...bare, pk: pk as never }), /"pk" is empty/);
  }
  assert.throws(() => connect<Tables>({ ...bare, table: "order" as never }), /does not list/);
});

test("tables that are not a list throw at once", () => {
  for (const tables of [{ orders: {} }, "orders", undefined]) {
    assert.throws(() => connect<Tables>({ ...bare, tables: tables as never }), /"tables" must be a list/);
    assert.throws(() => createStore<Tables>({ ...bare, tables: tables as never }), /"tables" must be a list/);
  }
});

test("a steady stream that closes is reopened within 2 s", async (t) => {
  const { server, log, tick, nextRequestAfter } = setup(t);
  await server.live(row);
  await tick(10_000);
  server.last.error("replication_gap");
  await settle();
  assert.equal(log.at(-1), "stale replication_gap");
  assert.ok(server.last.signal.aborted, "the old response is released");
  await nextRequestAfter(1_000); // random is 0.5
  await server.live(row);
  assert.deepEqual(log.slice(-2), ["snapshot 1", "live"]);
});

test("shutdown and a silent end are reasons too", async (t) => {
  const { server, log, tick } = setup(t);
  await server.live(row);
  server.last.send('event: shutdown\ndata: {"reason":"service_restart"}\n\n');
  await settle();
  assert.equal(log.at(-1), "stale shutdown");
  await tick(30_000);
  await server.live(row);
  server.last.end();
  await settle();
  assert.equal(log.at(-1), "stale connection_lost");
});

test("failed attempts back off to 30 s", async (t) => {
  const { server, log, nextRequestAfter } = setup(t);
  await settle();
  const statuses = [503, 429, 500, 502, 302, 418, 503];
  for (const [i, pause] of [1, 2, 4, 8, 16, 30, 30].entries()) {
    server.last.respond(statuses[i]!);
    await settle();
    assert.equal(log.at(-1), `connecting http_error ${statuses[i]}`);
    await nextRequestAfter(pause * 750); // between half and all of it; random is 0.5
  }
  server.last.fail();
  await settle();
  assert.equal(log.at(-1), "connecting connection_lost");
});

test("a web page or a fetch without streams is an error, not an empty stream", async (t) => {
  const { server, log, statuses, tick } = setup(t);
  await settle();
  server.last.respond(200, "text/html");
  await settle();
  assert.equal(log.at(-1), "connecting http_error 200");
  await tick(1_000);
  server.last.respond(200, "text/event-stream");
  await settle();
  assert.match(String(statuses.at(-1)!.error), /cannot stream/);
});

test("a stream that closes soon after its snapshot counts as a failure", async (t) => {
  const { server, nextRequestAfter, tick } = setup(t);
  for (const pause of [750, 1_500, 3_000]) {
    await server.live(row);
    await tick(9_999);
    server.last.error("multi_root");
    await settle();
    await nextRequestAfter(pause);
  }
});

test("changed grants are no failure: reopened at once, however often", async (t) => {
  const { server, log, tick, nextRequestAfter } = setup(t);
  await settle();
  server.last.respond(503);
  await settle();
  await tick(750);
  for (let turn = 0; turn < 5; turn++) {
    await server.live(row);
    await tick(1_000);
    const before = server.requests.length;
    server.last.error("grants_changed");
    await settle();
    assert.equal(log.at(-1), "stale grants_changed");
    await tick(0);
    assert.equal(server.requests.length, before + 1);
  }
  server.last.respond(503);
  await settle();
  await nextRequestAfter(750); // the first pause again
});

for (const status of [400, 403, 404]) {
  test(`${status} stops`, async (t) => {
    const { connection, server, log, tick } = setup(t);
    await settle();
    const waiting = assert.rejects(connection.synced(7), /stopped/);
    server.last.respond(status);
    await waiting;
    assert.deepEqual(log, [`stopped http_error ${status}`]);
    await tick(120_000);
    assert.equal(server.requests.length, 1);
    await assert.rejects(connection.synced(), /not running/);
  });
}

test("401 is retried once, only with a new token", async (t) => {
  const tokens = ["old", "new", "new", "new"];
  const { connection, server, log } = setup(t, { token: async () => tokens.shift() });
  await settle();
  server.last.respond(401);
  await settle();
  assert.deepEqual(server.requests.map((r) => r.token), ["Bearer old", "Bearer new"]);
  server.last.respond(401);
  await settle();
  assert.deepEqual(log, ["stopped http_error 401"]);

  connection.refresh(); // for example after logging in again
  await settle();
  assert.equal(log.at(-1), "connecting");
  server.last.respond(401);
  await settle();
  assert.equal(server.requests.length, 3, "same token: no second request");
  assert.equal(connection.status.state, "stopped");
});

test("a backend without snapshots stops the connection", async (t) => {
  for (const first of [":\n\n", 'event: tx\ndata: {"tx_id":1,"changes":[]}\n\n']) {
    await t.test(JSON.stringify(first), async (t) => {
      const { server, log } = setup(t);
      await settle();
      server.last.stream();
      server.last.send(first);
      await settle();
      assert.deepEqual(log, ["stopped no_snapshot"]);
    });
  }
});

// Silence is checked every 5 s, so it is noticed after 40 to 45 s.
test("40 s of silence end the attempt and the stream; a heartbeat resets the clock", async (t) => {
  const { server, log, statuses, tick } = setup(t);
  await tick(39_999);
  assert.deepEqual(log, []);
  await tick(5_001);
  assert.equal(log.at(-1), "connecting connection_lost");
  assert.match(String(statuses.at(-1)!.error), /no data for 40 s/);
  assert.ok(server.requests[0]!.signal.aborted);
  await tick(1_000);
  await server.live(row);
  await tick(39_999);
  server.last.send(":\n\n");
  await tick(39_999);
  assert.equal(log.at(-1), "live");
  await tick(5_001);
  assert.equal(log.at(-1), "stale connection_lost");
  assert.ok(server.last.signal.aborted);
});

test("the clock tells the silence, not the timer: sleep counts, a clock set back does not hide it", async (t) => {
  for (const waitingFor of ["token", "response", "bytes"]) {
    for (const jump of [3_600_000, -3_600_000]) {
      await t.test(`${waitingFor}, ${jump} ms`, async (t) => {
        const { server, statuses, tick } = setup(t, {
          token: () => (waitingFor === "token" ? new Promise<string>(() => {}) : "token"),
        });
        await settle();
        if (waitingFor === "bytes") await server.live(row);
        const { now } = Date;
        t.mock.method(Date, "now", () => now() + jump); // timers do not see it
        await tick(5_000);
        assert.equal(statuses.at(-1)?.reason, "connection_lost");
        assert.match(String(statuses.at(-1)!.error), /no data for 40 s/);
      });
    }
  }
});

test("a token callback that never answers does not block forever", async (t) => {
  let calls = 0;
  const { log, tick } = setup(t, { token: () => (calls++, new Promise<string>(() => {})) });
  await tick(39_999);
  assert.deepEqual(log, []);
  await tick(5_001);
  assert.equal(log.at(-1), "connecting connection_lost");
  await tick(1_000);
  assert.equal(calls, 2);
});

test("an exception in the application's code takes a new snapshot", async (t) => {
  const errors = t.mock.method(console, "error", () => {});
  const boom = new Error("boom");
  let broken = true;
  const { connection, server, statuses, tick } = setup(t, {
    onTx() {
      if (broken) throw boom;
    },
  });
  await server.live(row);
  server.last.tx(7, update);
  await settle();
  assert.deepEqual(statuses.at(-1), { state: "stale", reason: "handler_error", error: boom });
  assert.equal(errors.mock.callCount(), 1);
  broken = false;
  await tick(1_000);
  await server.live(row);
  assert.equal(connection.status.state, "live");
});

test("a failing token callback is retried", async (t) => {
  t.mock.method(console, "error", () => {});
  let calls = 0;
  const { connection, server, log, tick } = setup(t, {
    token: () => (calls++ ? "ok" : Promise.reject(new Error("offline"))),
  });
  await settle();
  assert.equal(log.at(-1), "connecting handler_error");
  await tick(1_000);
  await server.live(row);
  assert.equal(connection.status.state, "live");
});

test("an error in onStatus is only logged", async (t) => {
  const errors = t.mock.method(console, "error", () => {});
  const boom = () => {
    throw new Error("boom");
  };
  for (const onStatus of [boom, async () => boom()]) {
    await t.test(async (t) => {
      const { connection, server } = setup(t, { onStatus });
      await server.live(row);
      assert.equal(connection.status.state, "live");
    });
  }
  assert.equal(errors.mock.callCount(), 2);
});

test("synced(id) resolves with its transaction, before or after the call", async (t) => {
  const { connection, server, tick } = setup(t);
  await server.live(row);
  server.last.tx(7, update);
  await settle();
  await connection.synced(7);
  await connection.synced("4294967303"); // 2^32 + 7: the 64-bit form
  let done = false;
  const later = connection.synced(8n).then(() => (done = true));
  await tick(4_999);
  assert.equal(done, false);
  server.last.tx(8, update);
  await later;
  await tick(60_000 - 25_000);
  assert.equal(server.requests.length, 1, "no refresh once resolved");
  await assert.rejects(connection.synced("not a number"));
});

test("the last 1000 transactions are remembered", async (t) => {
  const { connection, server } = setup(t);
  await server.live(row);
  for (let id = 1; id <= 1_001; id++) server.last.tx(id);
  await settle();
  await connection.synced(2);
  const forgotten = assert.rejects(connection.synced(1), /closed/);
  connection.close();
  await forgotten;
});

test("synced(id) without its transaction takes one snapshot after 5 s", async (t) => {
  const { connection, server, log, tick } = setup(t);
  await server.live(row);
  let done = 0;
  void connection.synced(8).then(() => done++);
  await tick(1_000);
  void connection.synced(9).then(() => done++);
  await tick(4_000);
  assert.equal(log.at(-1), "stale refresh");
  assert.equal(server.requests.length, 2);
  await tick(1_000); // the second one also times out; the open attempt serves it
  await server.live(row);
  assert.equal(done, 2);
  await tick(0); // an extra attempt would start on a timer
  assert.equal(server.requests.length, 2);
});

test("synced() does not accept a snapshot requested before the call", async (t) => {
  const { connection, server, tick } = setup(t);
  await settle();
  let done = 0;
  void connection.synced().then(() => done++);
  void connection.synced(null).then(() => done++);
  await server.live(row);
  assert.equal(done, 0);
  await tick(0);
  assert.equal(server.requests.length, 2, "one more attempt for both");
  await server.live(row);
  assert.equal(done, 2);
  await tick(0);
  assert.equal(server.requests.length, 2);
});

test("refresh() skips the pause and keeps the state stale until the snapshot", async (t) => {
  const { connection, server, log, tick, nextRequestAfter } = setup(t);
  await server.live(row);
  connection.refresh();
  assert.equal(log.at(-1), "stale refresh");
  assert.ok(server.requests[0]!.signal.aborted);
  await settle();
  assert.equal(server.requests.length, 2);
  server.last.respond(503);
  await settle();
  assert.equal(log.at(-1), "stale http_error 503");
  connection.refresh();
  await settle();
  assert.equal(server.requests.length, 3);
  server.last.respond(503);
  await settle();
  await nextRequestAfter(750); // the count of failures starts over

  connection.refresh(); // during an attempt: the same, once it has ended
  server.last.respond(503);
  await tick(0);
  assert.equal(server.requests.length, 5);
  server.last.respond(503);
  await settle();
  await nextRequestAfter(750);
});

test("a final answer drops the data even when a refresh is queued, then starts over", async (t) => {
  for (const [inStopped, requests] of [["nothing", 3], ["refresh", 3], ["close", 2]] as const) {
    await t.test(`onStatus calls ${inStopped}`, async (t) => {
      const states: string[] = [];
      const { connection, server, tick } = setup(t, {
        onStatus({ state }) {
          states.push(state);
          if (state === "stopped" && inStopped !== "nothing") connection[inStopped]();
        },
      });
      await server.live(row);
      server.last.error("auth_revoked");
      await tick(2_000);
      const waiting = assert.rejects(connection.synced(), /stopped/);
      server.last.respond(403);
      await settle();
      assert.deepEqual(states, ["live", "stale", "stopped", ...(inStopped === "close" ? [] : ["connecting"])]);
      await waiting;
      await tick(30_000);
      assert.equal(server.requests.length, requests);
    });
  }
});

test("a handler error after a long life is a failure, the first one again", async (t) => {
  t.mock.method(console, "error", () => {});
  const { server, tick, nextRequestAfter } = setup(t, {
    onTx() {
      throw new Error("boom");
    },
  });
  for (const pause of [750, 1_500]) {
    await settle();
    server.last.respond(503);
    await settle();
    await nextRequestAfter(pause);
  }
  await server.live(row);
  await tick(10_000);
  server.last.tx(7, update);
  await settle();
  await nextRequestAfter(750);
});

test("the body of the first 401 is released before the second request", async (t) => {
  const log: string[] = [];
  let calls = 0;
  setup(t, {
    token: () => `t${calls++}`,
    fetch: async () => {
      log.push("request");
      return new Response(new ReadableStream({ cancel: () => void log.push("cancel") }), { status: 401 });
    },
  });
  await settle();
  assert.deepEqual(log, ["request", "cancel", "request"]);
});

test("after close() nothing is called, requested or left waiting", async (t) => {
  const { connection, server, log, tick } = setup(t);
  await server.live(row);
  const waiting = assert.rejects(connection.synced(8), /closed/);
  server.last.tx(7, update);
  connection.close();
  await waiting;
  const before = log.length;
  connection.refresh();
  await tick(120_000);
  assert.equal(log.length, before);
  assert.equal(server.requests.length, 1);
  assert.ok(server.last.signal.aborted);
  await assert.rejects(connection.synced(), /not running/);
});

test("neither close() nor a final answer leaves a timer behind", async () => {
  for (const status of [200, 503, 403]) {
    const server = fakeServer();
    const connection = connect<Tables>({ ...bare, fetch: server.fetch });
    await settle();
    if (status === 200) server.last.stream();
    else server.last.respond(status);
    await settle();
    assert.equal(process.getActiveResourcesInfo().includes("Timeout"), status !== 403);
    connection.close();
    await settle();
    assert.ok(!process.getActiveResourcesInfo().includes("Timeout"), `after ${status}`);
  }
});

test("close() from inside a callback stops at once", async (t) => {
  for (const at of ["snapshot", "live", "tx", "refresh"]) {
    await t.test(at, async (t) => {
      const calls: string[] = [];
      const on = (name: string) => {
        calls.push(name);
        if (name === at) connection.close();
      };
      const { connection, server, tick } = setup(t, {
        onSnapshot: () => on("snapshot"),
        onTx: () => on("tx"),
        onStatus: (status) => on(status.reason ?? status.state),
      });
      await settle();
      server.last.stream();
      server.last.snapshot(row);
      server.last.tx(7, update);
      server.last.tx(8, update);
      await settle();
      connection.refresh();
      await tick(60_000);
      assert.equal(calls.at(-1), at);
      assert.equal(server.requests.length, 1);
    });
  }
});

test("the client's own errors quote neither rows nor the token", async (t) => {
  let token = "good";
  const { server, statuses, tick } = setup(t, { token: () => token });
  await server.live(row);
  server.last.send('event: tx\ndata: {"title": secret-row}\n\n');
  await settle();
  token = "secret\ntoken"; // fetch quotes an invalid header value
  await tick(1_000);
  assert.deepEqual(statuses.slice(1).map((s) => [s.state, s.reason]), [["stale", "connection_lost"], ["stale", "connection_lost"]]);
  for (const { error } of statuses.slice(1)) {
    assert.match(String(error), /walera: /);
    assert.doesNotMatch(inspect(error), /secret/);
  }
});

test("refresh() from inside onStatus does not open two streams", async (t) => {
  const { connection, server } = setup(t, {
    onStatus(status) {
      if (status.reason === "refresh") connection.refresh();
    },
  });
  await server.live(row);
  connection.refresh();
  await settle();
  assert.equal(server.requests.filter((r) => !r.signal.aborted).length, 1);
  assert.equal(server.requests.length, 2);
});

test("synced(id) does not vouch for data that is gone", async (t) => {
  const { connection, server, tick } = setup(t);
  await server.live(row);
  server.last.tx(7, update);
  await settle();
  await connection.synced(7);
  connection.refresh();
  await settle();
  server.last.respond(403);
  await settle();
  await assert.rejects(connection.synced(7), /not running/);
  connection.refresh();
  let done = false;
  void connection.synced(7).then(() => (done = true), () => {});
  await settle();
  assert.equal(done, false, "no data yet");
  await server.live(row);
  server.last.tx(9);
  await tick(0);
  connection.close();
  await assert.rejects(connection.synced(9), /not running/);
});

test("synced(id) does not shorten a pause", async (t) => {
  const { connection, server, tick } = setup(t);
  for (const pause of [750, 1_500, 3_000, 0]) {
    await settle();
    server.last.respond(503);
    await tick(pause);
  }
  void connection.synced(7).catch(() => {});
  await tick(5_999); // the fourth pause is 6 s
  assert.equal(server.requests.length, 4);
});

test("close() right after the token or a 401 arrives leaves nothing behind", async (t) => {
  for (let ticks = 0; ticks < 12; ticks++) {
    for (const status of [undefined, 401]) {
      let closed = false;
      const late: string[] = [];
      const closeSoon = async () => {
        for (let i = 0; i < ticks; i++) await null;
        closed = true;
        connection.close();
      };
      const connection = connect<Tables>({
        ...bare,
        token() {
          if (closed) late.push("token");
          if (!status) void Promise.resolve().then(closeSoon);
          return Promise.resolve("token");
        },
        fetch: async () => {
          if (closed) late.push("fetch");
          if (status) void closeSoon();
          return new Response(null, { status: status ?? 503 });
        },
      });
      await settle();
      connection.close();
      assert.deepEqual(late, [], `${ticks} ticks, ${status}`);
      assert.ok(!process.getActiveResourcesInfo().includes("Timeout"), `timer after ${ticks} ticks, ${status}`);
    }
  }
});

test("close() at any moment of a frame's delivery is the last thing heard", async () => {
  for (let ticks = 0; ticks < 40; ticks++) {
    let closed = false;
    const late: string[] = [];
    const server = fakeServer();
    const on = (name: string) => () => void (closed && late.push(name));
    const connection = connect<Tables>({
      ...bare, fetch: server.fetch,
      onSnapshot: on("snapshot"), onTx: on("tx"), onStatus: on("status"),
    });
    await settle();
    server.last.stream();
    await settle();
    server.last.snapshot(row);
    server.last.tx(7, update);
    for (let i = 0; i < ticks; i++) await null;
    closed = true;
    connection.close();
    await settle();
    assert.deepEqual(late, [], `${ticks} ticks`);
  }
});

test("works with React Native's AbortSignal, which has no throwIfAborted", async (t) => {
  const { throwIfAborted } = AbortSignal.prototype;
  t.after(() => void (AbortSignal.prototype.throwIfAborted = throwIfAborted));
  delete (AbortSignal.prototype as Partial<AbortSignal>).throwIfAborted;
  const { server, log } = setup(t);
  await server.live(row);
  server.last.tx(7, update);
  await settle();
  assert.deepEqual(log, ["snapshot 1", "live", "tx 7 1"]);
});
