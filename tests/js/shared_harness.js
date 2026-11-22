/* Simulated same-origin tabs for the shared-stream tests.
 *
 * jsdom gives each page its own window.  The pieces browsers share between
 * same-origin tabs are emulated at the window boundary:
 *   - BroadcastChannel  : async message fan-out between tabs, never to self
 *   - Web Locks         : one named exclusive lock, `ifAvailable` support
 *   - SSE + HTTP        : one fake server with a bounded ring, real EventSource
 *                         semantics (hello, replay, gap, live lines, status)
 *
 * Nothing here is production code; tests drive the real app/static/app.js.
 */
"use strict";

const fs = require("node:fs");
const path = require("node:path");
const { JSDOM, VirtualConsole } = require("jsdom");

const ROOT = path.resolve(__dirname, "../..");
const HTML = fs.readFileSync(path.join(ROOT, "app/static/index.html"), "utf8");
const SCRIPT = fs.readFileSync(path.join(ROOT, "app/static/app.js"), "utf8");

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const tick = () => sleep(0);

function clone(value) {
  return value === undefined ? undefined : JSON.parse(JSON.stringify(value));
}

/* ---------- fake log/build server ---------- */

class FakeServer {
  constructor(capacity = 200) {
    this.capacity = capacity;
    this.retained = [];
    this.nextSeq = 1;
    this.sessionId = "epoch-a";
    this.status = "idle";
    this.runId = 0;
    this.conns = [];
    this.startedAt = 1000;
    this.finishedAt = null;
    this.exitCode = null;
    this.sliceDelay = 0; // ms delay before answering /api/logs/tail
  }

  makeLine(seq, text = `line ${seq}`, stream = "stdout") {
    return { seq, text, stream, ts: 1000 + seq };
  }

  appendLine(text = null, stream = "stdout") {
    const seq = this.nextSeq++;
    const line = this.makeLine(seq, text === null ? `line ${seq}` : text, stream);
    this.retained.push(line);
    while (this.retained.length > this.capacity) this.retained.shift();
    for (const conn of this.conns) this.pushLive(conn, line);
    return line;
  }

  append(n) {
    const out = [];
    for (let i = 0; i < n; i += 1) out.push(this.appendLine());
    return out;
  }

  start() {
    this.runId += 1;
    this.status = "running";
    this.finishedAt = null;
    this.exitCode = null;
    this.appendLine(`──── build #${this.runId} started ────`, "system");
  }

  finish(status = "succeeded", exitCode = 0) {
    this.status = status;
    this.exitCode = exitCode;
    this.finishedAt = 1002;
    for (const conn of [...this.conns]) {
      this.emit(conn, "status", { ...this.statusPayload(), cursor: this.lastSeq });
    }
  }

  get lastSeq() {
    return this.nextSeq - 1;
  }

  get firstSeq() {
    return this.retained.length ? this.retained[0].seq : null;
  }

  statusPayload() {
    return {
      status: this.status,
      session_id: this.sessionId,
      run_id: this.runId,
      pid: this.status === "running" ? 1234 : null,
      command: ["python", "sample_build.py"],
      started_at: this.runId ? this.startedAt : null,
      finished_at: this.finishedAt,
      exit_code: this.exitCode,
      stdout_bytes: 10,
      stderr_bytes: 0,
      buffered: this.retained.length,
      capacity: this.capacity,
      first_seq: this.firstSeq,
      last_seq: this.lastSeq,
      active_streams: this.conns.filter((c) => !c.closed && !c.es.closed).length,
      server_time: 1000,
    };
  }

  readAfter(after) {
    if (!this.retained.length) return { lines: [], gap: null };
    const first = this.retained[0].seq;
    let gap = null;
    let from = after;
    if (after < first - 1) {
      gap = { first: after + 1, last: first - 1 };
      from = first - 1;
    }
    return { lines: this.retained.filter((l) => l.seq > from), gap };
  }

  attach(es, after, epoch) {
    let cursor;
    if (epoch !== null && epoch !== undefined && epoch !== this.sessionId) cursor = this.startCursor();
    else if (after === null || after === undefined || after > this.lastSeq) cursor = this.startCursor();
    else cursor = after;
    const conn = { es, cursor, closed: false };
    this.conns.push(conn);
    this.emit(conn, "hello", { ...this.statusPayload(), cursor });
    if (es.closed) { conn.closed = true; return; }
    const { lines, gap } = this.readAfter(cursor);
    if (gap) this.emit(conn, "gap", gap);
    this.emitLines(conn, lines);
  }

  startCursor() {
    return this.firstSeq === null ? this.lastSeq : this.firstSeq - 1;
  }

  emit(conn, name, data) {
    if (conn.closed || conn.es.closed) return;
    conn.es.emit(name, data);
  }

  emitLines(conn, lines) {
    if (!lines.length) return;
    const chunk = lines.slice(0, this.capacity || 200);
    conn.cursor = chunk[chunk.length - 1].seq;
    this.emit(conn, "lines", { lines: chunk });
    if (lines.length > chunk.length) {
      const rest = lines.slice(chunk.length);
      setTimeout(() => this.emitLines(conn, rest), 0);
    }
  }

  pushLive(conn, line) {
    if (conn.closed || conn.es.closed) return;
    if (line.seq <= conn.cursor) return;
    const { gap, lines } = this.readAfter(conn.cursor);
    if (gap) this.emit(conn, "gap", gap);
    this.emitLines(conn, lines);
  }

  closeAll() {
    for (const conn of this.conns) {
      conn.closed = true;
      conn.es.close();
    }
  }
}

/* ---------- cross-tab primitives ---------- */

class ChannelBus {
  constructor() {
    this.channels = new Set();
    this.log = [];
  }
}

class FakeBroadcastChannel {
  constructor(bus, name, ownerId, ownerTab = null) {
    this.bus = bus;
    this.name = name;
    this.ownerId = ownerId;
    this.ownerTab = ownerTab;
    this.onmessage = null;
    this.closed = false;
    bus.channels.add(this);
  }
  postMessage(message) {
    if (this.closed) return;
    this.bus.log.push({ from: this.ownerId, name: this.name, message });
    const payload = clone(message);
    setTimeout(() => {
      for (const ch of [...this.bus.channels]) {
        if (ch === this || ch.closed || ch.name !== this.name) continue;
        if (ch.ownerTab && ch.ownerTab.closed) continue;
        if (ch.onmessage) ch.onmessage({ data: clone(payload) });
      }
    }, 0);
  }
  close() {
    this.closed = true;
    this.bus.channels.delete(this);
  }
}

class FakeLocks {
  constructor() {
    this.holder = null;
  }
  acquireIfAvailable(name) {
    if (this.holder) return null;
    const token = { name };
    this.holder = token;
    return token;
  }
  release(token) {
    if (this.holder === token) this.holder = null;
  }
  api() {
    const locks = this;
    return {
      request(name, options, callback) {
        if (typeof options === "function") { callback = options; options = {}; }
        const token = locks.acquireIfAvailable(name);
        if (!token) {
          if (options && options.ifAvailable) return Promise.resolve(callback(null));
          return new Promise((resolve) => {
            const timer = setInterval(() => {
              const t = locks.acquireIfAvailable(name);
              if (t) {
                clearInterval(timer);
                Promise.resolve(callback(t)).finally(() => resolve());
              }
            }, 5);
          });
        }
        return Promise.resolve(callback(token)).finally(() => locks.release(token));
      },
    };
  }
}

/* ---------- a simulated tab ---------- */

class FakeEventSource {
  constructor(tab, server, url) {
    this.tab = tab;
    this.server = server;
    this.url = url;
    this.listeners = Object.create(null);
    this.onerror = null;
    this.closed = false;
    this.delivered = [];
    tab.esInstances.push(this);
    const parsed = new URL(url, "http://localhost/");
    const after = parsed.searchParams.get("after");
    const epoch = parsed.searchParams.get("epoch");
    setTimeout(() => {
      if (this.closed) return;
      server.attach(this, after === null ? null : Number(after), epoch);
    }, 0);
  }
  addEventListener(type, fn) {
    (this.listeners[type] ||= []).push(fn);
  }
  emit(type, data) {
    if (this.closed) return;
    if (type === "lines") this.delivered.push(...data.lines.map((l) => l.seq));
    const ev = { data: JSON.stringify(data) };
    for (const fn of this.listeners[type] || []) fn(ev);
  }
  fail() {
    if (!this.closed && this.onerror) this.onerror({});
  }
  close() {
    this.closed = true;
  }
}

class Tab {
  constructor(world, label, { share = true } = {}) {
    this.world = world;
    this.label = label;
    this.id = Math.random().toString(16).slice(2);
    this.esInstances = [];
    this.closed = false;
    const virtualConsole = new VirtualConsole();
    virtualConsole.on("jsdomError", (err) => {
      if (!/not implemented/i.test(String(err))) throw err;
    });
    this.dom = new JSDOM(HTML, {
      runScripts: "outside-only",
      url: "http://localhost/",
      virtualConsole,
    });
    this.window = this.dom.window;
    this.doc = this.window.document;
    const w = this.window;
    const tab = this;
    w.EventSource = function (url) { return new FakeEventSource(tab, world.server, url); };
    if (share) {
      w.BroadcastChannel = function (name) {
        return new FakeBroadcastChannel(world.bus, name, tab.id, tab);
      };
      Object.defineProperty(w.navigator, "locks", { value: world.locks.api(), configurable: true });
    }
    w.fetch = (input, opts = {}) => tab.handleFetch(String(input), opts);
    w.alert = (msg) => { world.alerts.push(msg); };
    w.eval(SCRIPT);
  }

  async handleFetch(url, opts = {}) {
    const server = this.world.server;
    const method = opts.method || "GET";
    this.world.requests.push({ tab: this.label, url, method });
    const fail = (status) => ({ ok: false, status, json: async () => ({ detail: "error" }) });
    if (url.startsWith("/api/status")) {
      return { ok: true, status: 200, json: async () => server.statusPayload() };
    }
    if (url.startsWith("/api/build/start")) {
      if (server.status === "running") return fail(409);
      server.start();
      return { ok: true, status: 202, json: async () => server.statusPayload() };
    }
    if (url.startsWith("/api/build/cancel")) {
      server.finish("cancelled", null);
      return { ok: true, status: 200, json: async () => ({ ...server.statusPayload(), cancelled: true }) };
    }
    if (url.startsWith("/api/logs/tail")) {
      if (server.sliceDelay) await sleep(server.sliceDelay);
      const params = new URL(url, "http://localhost/").searchParams;
      const after = Number(params.get("after") || 0);
      const limit = Math.max(1, Math.min(Number(params.get("limit") || 200), server.capacity));
      const { lines, gap } = server.readAfter(after);
      const chunk = lines.slice(0, limit);
      return {
        ok: true,
        status: 200,
        json: async () => ({
          lines: chunk,
          gap,
          cursor: chunk.length ? chunk[chunk.length - 1].seq : after,
          has_more: lines.length > chunk.length,
          status: server.statusPayload(),
        }),
      };
    }
    return { ok: false, status: 404, json: async () => ({}) };
  }

  get openStreams() {
    return this.esInstances.filter((e) => !e.closed);
  }

  rows() {
    return [...this.doc.querySelectorAll(".row")];
  }

  seqs() {
    return this.rows().map((r) => Number(r.querySelector(".lineno").textContent));
  }

  gaps() {
    return [...this.doc.querySelectorAll(".gap-row")].map((g) => [
      Number(g.dataset.first),
      Number(g.dataset.last),
    ]);
  }

  cursorText() {
    return this.doc.getElementById("cursor").textContent;
  }

  conn() {
    return this.doc.getElementById("conn-pill").textContent;
  }

  click(id) {
    this.doc.getElementById(id).click();
  }

  /** Simulate the user closing the tab. */
  destroy() {
    this.closed = true;
    this.window.dispatchEvent(new this.window.Event("pagehide"));
    for (const es of this.esInstances) es.close();
    this.window.close();
  }

  /** Simulate the tab crashing/freezing: timers stop, channel and stream die,
   * the browser releases its lock, and no `bye` is delivered. */
  crash() {
    this.closed = true;
    this.window.close();
    for (const ch of this.world.bus.channels) {
      if (ch.ownerId === this.id) ch.closed = true;
    }
    for (const es of this.esInstances) {
      es.close();
      for (const conn of this.world.server.conns) {
        if (conn.es === es) conn.closed = true;
      }
    }
    if (this.world.locks.holder) this.world.locks.holder = null;
  }
}

class World {
  constructor({ capacity = 200 } = {}) {
    this.server = new FakeServer(capacity);
    this.bus = new ChannelBus();
    this.locks = new FakeLocks();
    this.tabs = [];
    this.requests = [];
    this.alerts = [];
  }

  open(label, options) {
    const tab = new Tab(this, label, options);
    this.tabs.push(tab);
    return tab;
  }

  openStreams() {
    return this.server.conns.filter((c) => !c.closed && !c.es.closed);
  }

  tearDown() {
    for (const tab of this.tabs) {
      if (!tab.closed) tab.destroy();
    }
    this.server.closeAll();
  }
}

module.exports = { World, FakeServer, sleep, tick };
