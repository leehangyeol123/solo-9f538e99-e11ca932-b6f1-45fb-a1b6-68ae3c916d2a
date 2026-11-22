/* Multi-tab shared-stream tests.
 *
 * Simulates several same-origin tabs in one browser (fake BroadcastChannel,
 * Web Locks, and an SSE server with a bounded ring) and drives the real
 * app/static/app.js in each.  Asserts the delivery contract:
 *
 *   1. N watching tabs hold exactly ONE server SSE connection.
 *   2. Closing the oldest tab leaves the others watching with no refresh and
 *      no extra connection.
 *   3. "模拟断线" pauses only the current tab; other tabs keep their data.
 *   4. When the last watching tab pauses, the server connection is released.
 *   5. Resuming a tab backfills from that tab's own cursor over HTTP; lines
 *      evicted meanwhile are reported as an exact gap; replayed and live lines
 *      appear once, in order.
 */
"use strict";

const assert = require("node:assert/strict");
const { World, sleep } = require("./shared_harness");

async function settle(ms = 40) {
  await sleep(ms);
}

/** Wait until predicate() is true or fail. */
async function until(predicate, timeout = 3000, interval = 10, label = "condition") {
  const deadline = Date.now() + timeout;
  while (Date.now() < deadline) {
    if (await predicate()) return;
    await sleep(interval);
  }
  throw new Error(`timed out waiting for ${label}`);
}

const distinct = (values) => [...new Set(values)];

function unionSorted(tabs) {
  return tabs
    .flatMap((t) => t.seqs())
    .sort((a, b) => a - b);
}

function emitted(lines) {
  return lines.map((l) => l.seq);
}

const tests = [];
const test = (name, fn) => tests.push([name, fn]);

/* 1. One SSE connection for all watching tabs. */
test("multiple watching tabs share exactly one server stream", async () => {
  const world = new World({ capacity: 200 });
  try {
    world.server.append(5);
    const a = world.open("A");
    await settle(220);
    assert.equal(world.openStreams().length, 1, "first tab opens the stream");
    assert.equal(a.openStreams.length, 1);

    const b = world.open("B");
    const c = world.open("C");
    await settle(260);
    assert.equal(world.openStreams().length, 1, "three tabs, still one stream");
    assert.deepEqual(distinct(world.server.conns.map((x) => x.es.tab.label)), ["A"]);

    for (const tab of [a, b, c]) {
      assert.deepEqual(tab.seqs(), [1, 2, 3, 4, 5], `${tab.label} painted all retained lines`);
    }

    world.server.append(3);
    await settle(80);
    for (const tab of [a, b, c]) {
      assert.deepEqual(tab.seqs(), [1, 2, 3, 4, 5, 6, 7, 8], `${tab.label} received live lines`);
      assert.equal(tab.gaps().length, 0);
    }
  } finally {
    world.tearDown();
  }
});

/* 2. Closing the hub (oldest) tab promotes another tab without a refresh. */
test("closing the stream-holding tab lets the others continue without refresh", async () => {
  const world = new World({ capacity: 200 });
  try {
    world.server.append(4);
    const a = world.open("A");
    await settle(220);
    const b = world.open("B");
    await settle(220);
    assert.equal(world.openStreams().length, 1);
    assert.equal(a.openStreams.length, 1);

    a.destroy(); // close the tab that holds the stream
    await until(() => world.openStreams().length === 1, 3000, 10, "replacement stream");
    assert.equal(b.openStreams.length, 1, "B took over the single stream");
    assert.equal(world.openStreams()[0].es.tab.label, "B");

    world.server.append(2);
    await settle(80);
    assert.deepEqual(b.seqs(), [1, 2, 3, 4, 5, 6], "B kept receiving after the handoff");
    assert.equal(b.gaps().length, 0, "no gap across the handoff");
    assert.equal(world.openStreams().length, 1, "handoff did not leave a duplicate stream");
  } finally {
    world.tearDown();
  }
});

/* 3. "Simulate disconnect" pauses only the current tab. */
test("pause only affects the current tab; others keep receiving", async () => {
  const world = new World({ capacity: 200 });
  try {
    world.server.append(3);
    const a = world.open("A");
    await settle(220);
    const b = world.open("B");
    await settle(220);
    assert.equal(world.openStreams().length, 1);

    b.click("disconnect"); // B stops watching, hub is A
    await settle(60);
    assert.equal(world.openStreams().length, 1, "the hub's stream is untouched");
    assert.equal(a.conn(), "已连接");

    world.server.append(2);
    await settle(80);
    assert.deepEqual(a.seqs(), [1, 2, 3, 4, 5], "A still receives live lines");
    assert.deepEqual(b.seqs(), [1, 2, 3], "B stayed paused");
    assert.match(b.doc.getElementById("shared").textContent, /暂停/);

    // B resumes: no new server stream, backfills over HTTP from its cursor.
    b.click("reconnect");
    await until(() => b.seqs().length === 5, 2000, 10, "B backfill");
    assert.deepEqual(b.seqs(), [1, 2, 3, 4, 5]);
    assert.equal(world.openStreams().length, 1, "resume reused the shared stream");
  } finally {
    world.tearDown();
  }
});

/* 4. The last watching tab pausing releases the server connection. */
test("pausing the last watching tab releases the log connection", async () => {
  const world = new World({ capacity: 200 });
  try {
    world.server.append(3);
    const a = world.open("A");
    await settle(220);
    assert.equal(world.openStreams().length, 1);

    a.click("disconnect");
    await until(() => world.openStreams().length === 0, 2000, 10, "connection release");
    assert.equal(a.openStreams.length, 0);
    assert.equal(world.server.statusPayload().active_streams, 0);

    a.click("reconnect");
    await until(() => world.openStreams().length === 1, 2000, 10, "stream reopened");
    assert.equal(a.openStreams.length, 1, "the resuming tab holds the only stream");
  } finally {
    world.tearDown();
  }
});

/* 5. Resume after a pause backfills from that tab's own cursor; missed lines
 *    that were evicted are reported as an exact gap. */
test("resume backfills from the tab cursor and reports evicted lines as a gap", async () => {
  const world = new World({ capacity: 6 });
  try {
    world.server.append(2); // seq 1..2
    const a = world.open("A");
    await settle(220);
    const b = world.open("B");
    await settle(220);
    assert.deepEqual(b.seqs(), [1, 2]);

    // B pauses (A remains hub).  A lot happens while B is away: 11 more lines
    // push the tiny ring to 8..13, so B can only recover 8..13.
    b.click("disconnect");
    await settle(40);
    world.server.append(11); // seq 3..13, ring keeps 8..13
    await settle(100);
    assert.deepEqual(world.server.retained.map((l) => l.seq), [8, 9, 10, 11, 12, 13]);
    assert.deepEqual(b.seqs(), [1, 2], "B still shows only what it had");

    b.click("reconnect");
    await until(() => b.seqs().length >= 8, 2000, 10, "B recovery");
    assert.deepEqual(b.seqs(), [1, 2, 8, 9, 10, 11, 12, 13], "B resumed from oldest retained after the gap");
    assert.deepEqual(b.gaps(), [[3, 7]], "missing interval reported exactly");
    assert.equal(world.openStreams().length, 1, "recovery reused A's shared stream");

    // The hub (A) never paused and never showed a gap, since it was live.
    assert.deepEqual(a.seqs(), Array.from({ length: 13 }, (_, i) => i + 1));
    assert.equal(a.gaps().length, 0);
  } finally {
    world.tearDown();
  }
});

/* 6. Live pushes arriving during a slow backfill splice in order, once. */
test("live pushes during backfill appear once and in order", async () => {
  const world = new World({ capacity: 200 });
  try {
    const a = world.open("A");
    await settle(220);
    world.server.append(10);
    await settle(80);
    const b = world.open("B");
    await settle(60);

    b.click("disconnect");
    await settle(40);
    world.server.append(5); // 11..15 while B is paused
    await settle(60);

    // Resume with a deliberately slow /api/logs/tail so live lines arrive
    // while the replay is still in flight.
    world.server.sliceDelay = 30;
    b.click("reconnect");
    await settle(5); // election window passes; backfill begins
    world.server.append(5); // 16..20 races the backfill
    await settle(40);
    world.server.append(5); // 21..25
    await until(() => b.seqs().length === 25, 3000, 10, "B caught up");
    world.server.sliceDelay = 0;

    const seqs = b.seqs();
    assert.deepEqual(seqs, Array.from({ length: 25 }, (_, i) => i + 1), "dense and ordered");
    assert.equal(new Set(seqs).size, seqs.length, "no duplicate line numbers");
    assert.equal(b.gaps().length, 0, "no false gap from spliced live data");
    assert.deepEqual(a.seqs().slice(-5), [21, 22, 23, 24, 25], "hub also current");
  } finally {
    world.tearDown();
  }
});

/* 7. A new tab joining an active build paints the same content as the hub. */
test("a late-joining tab catches up to the same content as the hub", async () => {
  const world = new World({ capacity: 200 });
  try {
    const a = world.open("A");
    await settle(220);
    world.server.append(30);
    await settle(100);
    const b = world.open("B");
    await until(() => b.seqs().length === 30, 2000, 10, "B initial paint");
    assert.deepEqual(b.seqs(), a.seqs());
    assert.equal(world.openStreams().length, 1, "join did not add a stream");

    world.server.append(4);
    await settle(80);
    assert.deepEqual(a.seqs(), b.seqs(), "both tabs stay in lockstep");
    assert.equal(a.seqs().at(-1), 34);
  } finally {
    world.tearDown();
  }
});

/* 8. All tabs closed → zero server connections; a fresh tab reopens one and
 *    resumes from the oldest retained line. */
test("all tabs closed releases the stream; a new tab starts one again", async () => {
  const world = new World({ capacity: 5 });
  try {
    world.server.append(3);
    const a = world.open("A");
    await settle(220);
    const b = world.open("B");
    await settle(220);
    assert.equal(world.openStreams().length, 1);

    a.destroy();
    b.destroy();
    await until(() => world.openStreams().length === 0, 2500, 10, "all streams closed");

    world.server.append(10); // ring keeps 9..13
    const c = world.open("C");
    await settle(260);
    assert.equal(world.openStreams().length, 1, "new tab opens a fresh stream");
    assert.deepEqual(c.seqs(), [9, 10, 11, 12, 13], "fresh viewer paints retained window, no gap");
    assert.equal(c.gaps().length, 0);
  } finally {
    world.tearDown();
  }
});

/* 9. Pausing the non-hub tab does not release the shared stream. */
test("pausing a non-hub tab leaves the shared stream in place", async () => {
  const world = new World({ capacity: 200 });
  try {
    world.server.append(2);
    const a = world.open("A");
    await settle(220);
    const b = world.open("B");
    await settle(220);
    const hubStream = world.openStreams()[0];
    assert.equal(hubStream.es.tab.label, "A");

    b.click("disconnect");
    await settle(80);
    assert.equal(world.openStreams().length, 1);
    assert.equal(world.openStreams()[0], hubStream, "same stream object still alive");

    world.server.append(1);
    await settle(60);
    assert.deepEqual(a.seqs(), [1, 2, 3]);
    assert.deepEqual(b.seqs(), [1, 2]);
  } finally {
    world.tearDown();
  }
});

/* 10. Server restart (epoch change) while paused: resume starts over cleanly. */
test("resume after a server restart clears stale rows instead of faking a gap", async () => {
  const world = new World({ capacity: 200 });
  try {
    world.server.append(3);
    const a = world.open("A");
    await settle(220);
    a.click("disconnect");
    await until(() => world.openStreams().length === 0, 2000, 10, "release");

    // New process: fresh sequence numbers, new session id.
    world.server.sessionId = "epoch-b";
    world.server.retained = [];
    world.server.nextSeq = 1;
    world.server.appendLine("fresh line", "stdout"); // seq 1 of the new session

    a.click("reconnect");
    await settle(260);
    assert.deepEqual(a.seqs(), [1], "stale rows cleared and new session shown");
    assert.equal(a.gaps().length, 0, "restart is not reported as missing lines");
    assert.match(a.cursorText(), /第 1 行/);
  } finally {
    world.tearDown();
  }
});

/* 11. The hub relays lines to viewers even if a viewer joined mid-stream. */
test("hub relay keeps every viewer's line order dense under rapid output", async () => {
  const world = new World({ capacity: 200 });
  try {
    const tabs = [world.open("A"), world.open("B"), world.open("C")];
    await settle(300);
    assert.equal(world.openStreams().length, 1);

    for (let round = 0; round < 5; round += 1) {
      world.server.append(20);
      await sleep(15);
    }
    await settle(200);
    const expected = Array.from({ length: 100 }, (_, i) => i + 1);
    for (const tab of tabs) {
      assert.deepEqual(tab.seqs(), expected, `${tab.label} saw all lines once, in order`);
      assert.equal(tab.gaps().length, 0);
    }
  } finally {
    world.tearDown();
  }
});

/* 12. No BroadcastChannel support → legacy per-tab stream still works. */
test("without Web Locks/BroadcastChannel, tabs fall back to private streams", async () => {
  const world = new World({ capacity: 200 });
  try {
    world.server.append(3);
    // A legacy tab is built in a window with the sharing APIs absent.
    const legacy = world.open("L", { share: false });
    await settle(140);
    assert.equal(legacy.openStreams.length, 1, "legacy tab opens its own stream");
    assert.match(legacy.doc.getElementById("shared").textContent, /不支持跨页共享/);
    assert.deepEqual(legacy.seqs(), [1, 2, 3]);
    legacy.click("disconnect");
    assert.equal(legacy.openStreams.length, 0, "legacy pause closes its private stream");
  } finally {
    world.tearDown();
  }
});

/* 13. A hub that crashes or freezes (no `bye`, lock released by the browser)
 *     is detected by heartbeat staleness and another tab takes over. */
test("a crashed hub tab is detected and another tab takes over", async () => {
  const world = new World({ capacity: 200 });
  try {
    world.server.append(3);
    const a = world.open("A");
    await settle(220);
    const b = world.open("B");
    await settle(220);
    assert.equal(world.openStreams().length, 1);
    assert.equal(world.openStreams()[0].es.tab.label, "A");

    a.crash();
    await until(
      () => world.openStreams().length === 1 && world.openStreams()[0].es.tab.label === "B",
      7000,
      25,
      "B takeover after the hub crash",
    );
    world.server.append(2);
    await settle(120);
    assert.deepEqual(b.seqs(), [1, 2, 3, 4, 5], "B reopened the stream and caught up");
    assert.equal(b.gaps().length, 0);
    assert.match(b.doc.getElementById("shared").textContent, /本页持有/);
  } finally {
    world.tearDown();
  }
});

/* 14. Everyone pauses while the build runs; the server keeps collecting.  A
 *     tab resumes from its own cursor and gets every line still retained,
 *     with an exact gap for what was evicted. */
test("resume after every tab paused uses the tab cursor against continued collection", async () => {
  const world = new World({ capacity: 8 });
  try {
    world.server.append(3); // 1..3
    const a = world.open("A");
    await settle(220);
    const b = world.open("B");
    await settle(220);
    a.click("disconnect");
    b.click("disconnect");
    await until(() => world.openStreams().length === 0, 2000, 10, "release");

    world.server.append(10); // 4..13, ring keeps 6..13 while nobody watches
    await settle(100);
    assert.deepEqual(world.server.retained.map((l) => l.seq), [6, 7, 8, 9, 10, 11, 12, 13]);

    b.click("reconnect"); // B resumes first; it is the only stream at this moment
    await until(() => b.seqs().length === 3 + 8, 2000, 10, "B recovery");
    assert.deepEqual(b.seqs(), [1, 2, 3, 6, 7, 8, 9, 10, 11, 12, 13]);
    assert.deepEqual(b.gaps(), [[4, 5]], "exact evicted range reported");
    assert.equal(world.openStreams().length, 1);

    // A resumes too: it still shows 1..3, so it recovers the same retained
    // window (6..13) from the shared stream without a second connection.
    a.click("reconnect");
    await until(() => a.seqs().length === 3 + 8, 2000, 10, "A recovery");
    assert.deepEqual(a.seqs(), [1, 2, 3, 6, 7, 8, 9, 10, 11, 12, 13]);
    assert.deepEqual(a.gaps(), [[4, 5]]);
    assert.equal(world.openStreams().length, 1, "second resume still one connection");
  } finally {
    world.tearDown();
  }
});

test("starting a build from a tab that already follows the hub", async () => {
  const world = new World({ capacity: 200 });
  try {
    const a = world.open("A");
    await settle(220);
    const b = world.open("B");
    await settle(220);
    assert.equal(world.openStreams().length, 1);

    await b.click("start");
    await until(() => a.seqs().length > 0 && b.seqs().length > 0, 2000, 10, "new run visible");
    assert.equal(world.server.status, "running");
    assert.equal(a.seqs().length, b.seqs().length, "both tabs see the run header");
    assert.equal(world.openStreams().length, 1, "no extra stream from clicking start");
  } finally {
    world.tearDown();
  }
});

(async () => {
  let failed = 0;
  for (const [name, fn] of tests) {
    try {
      await fn();
      console.log(`ok - ${name}`);
    } catch (err) {
      failed += 1;
      console.error(`FAIL - ${name}\n${err.stack}\n`);
    }
  }
  console.log(`\n${tests.length - failed}/${tests.length} shared-stream tests passed`);
  process.exit(failed ? 1 : 0);
})();
