/* Build log viewer: bounded DOM, resumable SSE, one shared same-origin stream.
 *
 * Same-origin tabs elect one "hub" tab using the Web Locks API.  Only the hub
 * holds the EventSource to the server; every other tab receives the hub's
 * events over BroadcastChannel and renders them with its own cursor.  When the
 * hub pauses, closes, or crashes, another watching tab takes the lock and opens
 * the one stream from its own last displayed line; the server replays what it
 * still retains and flags an exact gap for anything evicted.
 *
 * A tab that resumes watching while another tab already holds the stream does
 * not open a second one: it backfills over plain HTTP (`/api/logs/tail`) from
 * its own cursor, buffering the hub's live pushes meanwhile, then applies the
 * buffered pushes in order.  The cursor makes every line appear once.
 *
 * Browsers without BroadcastChannel + Web Locks fall back to one EventSource
 * per tab, which is the original behaviour.
 */
(() => {
  "use strict";

  const MAX_DOM_ROWS = 1200;      // client-side display cap; server keeps 200
  const MAX_SEEN_GAPS = 50;

  // ---- shared-stream protocol --------------------------------------------
  const HUB_CHANNEL = "buildlog-hub-v1";
  const HUB_LOCK = "buildlog-hub-v1";
  const HEARTBEAT_MS = 1000;      // presence + hub liveness
  const LEADER_STALE_MS = 3200;   // a silent hub is presumed gone
  const ELECTION_DELAY_MS = 140;  // let an existing hub answer hello first
  const SYNC_PAGE = 200;          // lines per backfill request
  const SYNC_MAX_PAGES = 2000;    // guard against a pathological loop
  const MAX_LIVE_BUFFER = 4000;   // hub events held during a slow backfill

  const el = {
    log: document.getElementById("log"),
    start: document.getElementById("start"),
    cancel: document.getElementById("cancel"),
    disconnect: document.getElementById("disconnect"),
    reconnect: document.getElementById("reconnect"),
    follow: document.getElementById("follow"),
    statusPill: document.getElementById("status-pill"),
    connPill: document.getElementById("conn-pill"),
    shared: document.getElementById("shared"),
    runId: document.getElementById("run-id"),
    meta: document.getElementById("meta"),
    cursor: document.getElementById("cursor"),
    capacity: document.getElementById("capacity"),
    gapCount: document.getElementById("gap-count"),
    jumpBottom: document.getElementById("jump-bottom"),
  };

  // Rendering state is per tab, shared mode or not.
  const state = {
    cursor: 0,              // last line number handed to the DOM
    epoch: null,            // server session id the cursor belongs to
    es: null,
    connected: false,
    paused: false,          // this tab is not watching
    retry: 0,
    retryTimer: null,
    runStatus: "idle",
    rows: 0,
    gaps: 0,
    missingTotal: 0,
    capacity: 200,
  };

  const nearBottom = () =>
    el.log.scrollHeight - el.log.scrollTop - el.log.clientHeight < 48;

  function scrollToBottom() {
    el.log.scrollTop = el.log.scrollHeight;
    el.jumpBottom.hidden = true;
  }

  function maybeFollow(wasNear) {
    if (el.follow.checked && wasNear) scrollToBottom();
    else if (!el.follow.checked || !wasNear) el.jumpBottom.hidden = false;
  }

  function clearPlaceholder() {
    const ph = el.log.querySelector(".placeholder");
    if (ph) ph.remove();
  }

  function trimDom() {
    while (state.rows > MAX_DOM_ROWS && el.log.firstElementChild) {
      const first = el.log.firstElementChild;
      if (first.classList.contains("row")) state.rows -= 1;
      first.remove();
    }
  }

  function renderLines(lines) {
    if (!lines || !lines.length) return;
    clearPlaceholder();
    const wasNear = nearBottom();
    const frag = document.createDocumentFragment();
    let appended = 0;
    for (const line of lines) {
      // Sequence numbers only grow, so anything at or below the cursor was
      // already rendered (a replay overlapping the live push).
      if (line.seq <= state.cursor) continue;
      if (line.seq > state.cursor + 1) {
        // Server normally reports evictions via a "gap" event; this branch is
        // a safety net so the page never silently skips line numbers.
        addGap(frag, state.cursor + 1, line.seq - 1, true);
      }
      const row = document.createElement("div");
      row.className = "row " + (line.stream === "stderr" ? "stderr" : line.stream === "system" ? "system" : "stdout");
      const no = document.createElement("span");
      no.className = "lineno";
      no.textContent = line.seq;
      const text = document.createElement("span");
      text.className = "text";
      text.textContent = line.text === "" ? " " : line.text;
      row.append(no, text);
      frag.appendChild(row);
      state.cursor = line.seq;
      state.rows += 1;
      appended += 1;
    }
    if (appended) {
      el.log.appendChild(frag);
      trimDom();
      maybeFollow(wasNear);
    }
    updateCursorLabel();
  }

  function addGap(parent, first, last, implicit) {
    if (last < first) return;
    const count = last - first + 1;
    state.gaps += 1;
    state.missingTotal += count;
    const box = document.createElement("div");
    box.className = "gap-row";
    box.dataset.first = first;
    box.dataset.last = last;
    const label = document.createElement("span");
    const range = first === last ? `第 ${first} 行` : `第 ${first}–${last} 行`;
    label.textContent = `⚠ 日志缺失：${range}（共 ${count} 行）。服务端缓冲仅保留最近 ${state.capacity} 行，已从最早可用的行继续。`;
    if (implicit) label.textContent += "（客户端未收到缺失通知，按行号推断）";
    box.appendChild(label);
    if (state.gaps > MAX_SEEN_GAPS) {
      const old = el.log.querySelector(".gap-row");
      if (old) old.remove();
    }
    parent.appendChild(box);
    updateCursorLabel();
  }

  function renderGap(first, last) {
    if (!(last >= first)) return;
    if (last <= state.cursor) return;   // already acknowledged
    // Another tab's gap notice may overlap lines this tab already rendered
    // from its own backfill; only flag the part still missing here.
    first = Math.max(first, state.cursor + 1);
    if (last < first) return;
    clearPlaceholder();
    const wasNear = nearBottom();
    const frag = document.createDocumentFragment();
    addGap(frag, first, last, false);
    el.log.appendChild(frag);
    state.cursor = Math.max(state.cursor, last);
    maybeFollow(wasNear);
    updateCursorLabel();
  }

  function updateCursorLabel() {
    el.cursor.textContent = `已显示至第 ${state.cursor} 行`;
    el.gapCount.textContent = state.gaps
      ? `缺失区间 ${state.gaps} 段，共 ${state.missingTotal} 行`
      : "";
  }

  function setStatus(status, payload) {
    state.runStatus = status || "idle";
    el.statusPill.className = "pill " + state.runStatus;
    el.statusPill.textContent = state.runStatus;
    const running = state.runStatus === "running";
    el.start.disabled = running;
    el.cancel.disabled = !running;
    if (payload) {
      if (payload.run_id) el.runId.textContent = `#${payload.run_id}`;
      const bits = [];
      if (payload.capacity) {
        state.capacity = payload.capacity;
        el.capacity.textContent = payload.capacity;
        bits.push(`缓冲 ${payload.buffered ?? "?"}/${payload.capacity}`);
      }
      if (payload.pid) bits.push(`pid ${payload.pid}`);
      if (payload.exit_code !== null && payload.exit_code !== undefined) bits.push(`exit ${payload.exit_code}`);
      if (payload.finished_at && payload.started_at) {
        bits.push(`用时 ${(payload.finished_at - payload.started_at).toFixed(1)}s`);
      }
      el.meta.textContent = bits.join(" · ");
    }
  }

  function setConn(kind, text) {
    el.connPill.className = "pill conn-" + kind;
    el.connPill.textContent = text;
  }

  function resetView(serverCursor) {
    // Server restarted: old line numbers are meaningless, so clear the page
    // and adopt the server's starting point (oldest retained line).
    el.log.replaceChildren();
    state.rows = 0;
    state.gaps = 0;
    state.missingTotal = 0;
    state.cursor = typeof serverCursor === "number" ? serverCursor : 0;
    const ph = document.createElement("div");
    ph.className = "placeholder";
    ph.textContent = "服务已重启，正在重新加载保留的日志…";
    el.log.appendChild(ph);
    updateCursorLabel();
  }

  function applyHello(data) {
    state.connected = true;
    state.retry = 0;
    if (state.epoch && data.session_id && data.session_id !== state.epoch) {
      resetView(data.cursor);
    }
    if (data.session_id) state.epoch = data.session_id;
    if (typeof data.cursor === "number" && data.cursor > state.cursor) {
      // Server picked a later starting point (fresh page on retained logs);
      // adopt it so implicitly-skipped lines are not misreported as a gap.
      state.cursor = data.cursor;
      updateCursorLabel();
    }
    setStatus(data.status, data);
  }

  function applyEvent(name, data) {
    switch (name) {
      case "hello": applyHello(data); break;
      case "lines": renderLines(data.lines); break;
      case "gap": renderGap(data.first, data.last); break;
      case "status": setStatus(data.status, data); break;
      case "end":
        setStatus(data.status || "idle", null);
        dropStream();
        state.connected = false;
        setConn("off", "服务端已关闭");
        break;
      default: break;
    }
  }

  function dropStream() {
    if (state.es) {
      const es = state.es;
      state.es = null;
      es.close();
    }
    if (state.retryTimer) {
      clearTimeout(state.retryTimer);
      state.retryTimer = null;
    }
    state.connected = false;
  }

  /* ======================================================================
   * Legacy mode: no BroadcastChannel / Web Locks.  One EventSource per tab.
   * ==================================================================== */

  function legacyConnect() {
    dropStream();
    state.paused = false;
    // Always resume strictly after the last rendered line; a fresh page
    // (cursor 0) sends no cursor and the server starts at the oldest retained.
    const params = [];
    if (state.cursor > 0) {
      params.push(`after=${encodeURIComponent(state.cursor)}`);
      if (state.epoch) params.push(`epoch=${encodeURIComponent(state.epoch)}`);
    }
    const url = params.length ? `/api/logs/stream?${params.join("&")}` : "/api/logs/stream";
    setConn("retry", "连接中…");
    const es = new EventSource(url);
    state.es = es;

    const on = (name, fn) => es.addEventListener(name, fn);
    on("hello", (ev) => {
      applyEvent("hello", JSON.parse(ev.data));
      setConn("on", "已连接");
    });
    on("lines", (ev) => applyEvent("lines", JSON.parse(ev.data)));
    on("gap", (ev) => applyEvent("gap", JSON.parse(ev.data)));
    on("status", (ev) => applyEvent("status", JSON.parse(ev.data)));
    on("end", (ev) => {
      applyEvent("end", JSON.parse(ev.data));
      setConn("off", "服务端已关闭");
    });

    es.onerror = () => {
      if (state.paused) return;
      dropStream();
      state.retry += 1;
      const delay = Math.min(500 * 2 ** (state.retry - 1), 8000);
      setConn("retry", `断线，${(delay / 1000).toFixed(1)}s 后续读`);
      state.retryTimer = setTimeout(legacyConnect, delay);
    };
  }

  function legacyPause() {
    state.paused = true;
    dropStream();
    setConn("off", "已断开");
  }

  /* ======================================================================
   * Shared mode: elect one hub tab; everyone else reads its relay.
   * ==================================================================== */

  const tabId = (() => {
    const buf = new Uint8Array(12);
    (window.crypto || {}).getRandomValues?.(buf);
    return [...buf].map((b) => b.toString(16).padStart(2, "0")).join("") ||
      `${Date.now()}-${Math.random().toString(16).slice(2)}`;
  })();

  let role = "idle";        // "hub" | "viewer" | "idle"
  let hubId = null;         // tab id currently holding the stream
  let lastHubSeen = 0;
  let bc = null;
  let acquiring = false;
  let releaseLock = null;   // resolves the hub lock callback
  let heartbeatTimer = null;
  let syncing = false;
  let ready = false;        // this tab finished its first backfill
  let syncAgain = false;
  let liveBuffer = [];      // hub events held while a backfill is in flight

  function hubPost(message) {
    if (!bc) return;
    try { bc.postMessage({ ...message, from: tabId }); } catch (_) { /* closing */ }
  }

  function updateShared() {
    if (!el.shared) return;
    if (state.paused) el.shared.textContent = "本页已暂停观看（其他页不受影响）";
    else if (role === "hub") el.shared.textContent = "共享日志连接：本页持有";
    else if (role === "viewer") el.shared.textContent = "共享日志连接：复用其他标签页";
    else el.shared.textContent = "";
  }

  function now() {
    return Date.now();
  }

  function startHeartbeat() {
    if (heartbeatTimer) return;
    heartbeatTimer = setInterval(() => {
      if (!bc) return;
      if (role === "hub") {
        hubPost({ type: "hub-alive" });
      } else if (!state.paused) {
        if (hubId && now() - lastHubSeen > LEADER_STALE_MS) {
          hubId = null;              // hub tab closed or froze without a bye
        }
        if (!hubId && role !== "hub") tryAcquireHub();
      }
    }, HEARTBEAT_MS);
  }

  let pendingDecision = null; // resolves when a hub bid settles

  function tryAcquireHub() {
    if (!bc || state.paused || acquiring || role === "hub") return Promise.resolve(role);
    acquiring = true;
    return new Promise((resolve) => {
      pendingDecision = resolve;
      navigator.locks.request(HUB_LOCK, { ifAvailable: true }, async (lock) => {
        acquiring = false;
        if (!lock) {
          // Someone else holds the shared stream: stay a reader and make sure
          // this tab has not missed lines the hub no longer relays.
          if (role !== "hub") role = "viewer";
          updateShared();
          settleDecision();
          if (!state.connected) resync();
          return;
        }
        if (state.paused) {           // paused while waiting: leave it free
          settleDecision();
          return;
        }
        role = "hub";
        ready = true;                 // the hub renders its own stream directly
        liveBuffer = [];
        hubId = tabId;
        lastHubSeen = now();
        updateShared();
        settleDecision();
        hubPost({ type: "hub-alive" });
        openHubStream();
        await new Promise((done) => { releaseLock = done; });
        releaseLock = null;
        if (role === "hub") role = "viewer";
        updateShared();
      }).catch(() => {
        acquiring = false;
        settleDecision();
      });
    });
  }

  function settleDecision() {
    const resolve = pendingDecision;
    pendingDecision = null;
    if (resolve) resolve(role);
  }

  function leaveHub() {
    if (role !== "hub") return;
    hubPost({ type: "bye" });
    dropStream();
    role = "viewer";
    hubId = null;
    const release = releaseLock;
    releaseLock = null;
    if (release) release();
    updateShared();
  }

  function openHubStream() {
    dropStream();
    const params = [];
    if (state.cursor > 0) {
      params.push(`after=${encodeURIComponent(state.cursor)}`);
      if (state.epoch) params.push(`epoch=${encodeURIComponent(state.epoch)}`);
    }
    const url = params.length ? `/api/logs/stream?${params.join("&")}` : "/api/logs/stream";
    setConn("retry", "连接中…");
    const es = new EventSource(url);
    state.es = es;

    const handler = (name) => (ev) => {
      if (es !== state.es) return;              // superseded connection
      const data = JSON.parse(ev.data);
      applyEvent(name, data);
      if (name === "hello") {
        state.connected = true;
        state.retry = 0;
        setConn("on", "已连接");
      }
      if (role === "hub") hubPost({ type: "sse", event: name, data });
    };

    for (const name of ["hello", "lines", "gap", "status", "end"]) {
      es.addEventListener(name, handler(name));
    }
    es.onerror = () => {
      if (state.paused || role !== "hub" || es !== state.es) return;
      dropStream();
      state.retry += 1;
      const delay = Math.min(500 * 2 ** (state.retry - 1), 8000);
      setConn("retry", `断线，${(delay / 1000).toFixed(1)}s 后续读`);
      state.retryTimer = setTimeout(() => {
        if (role === "hub" && !state.paused) openHubStream();
      }, delay);
    };
  }

  async function fetchJSON(url, opts) {
    const res = await fetch(url, opts);
    if (!res.ok) throw new Error(`${url}: HTTP ${res.status}`);
    return res.json();
  }

  function startCursor(status) {
    if (status && status.first_seq !== null && status.first_seq !== undefined) {
      return status.first_seq - 1;
    }
    return (status && status.last_seq) || 0;
  }

  /* Backfill this tab from its own cursor over plain HTTP.  Live hub pushes
   * that arrive meanwhile are buffered and applied afterwards, so replay and
   * live data splice in line-number order with no duplicates. */
  async function resync() {
    if (syncing) { syncAgain = true; return; }
    syncing = true;
    try {
      let status;
      try {
        status = await fetchJSON("/api/status", { cache: "no-store" });
      } catch (_) {
        return;
      }
      if (!state.paused) {
        if (state.epoch && status.session_id && status.session_id !== state.epoch) {
          resetView(startCursor(status));
        }
        if (status.session_id) state.epoch = status.session_id;
        let after = state.cursor > 0 ? state.cursor : startCursor(status);
        for (let page = 0; page < SYNC_MAX_PAGES; page += 1) {
          let body;
          try {
            body = await fetchJSON(`/api/logs/tail?after=${after}&limit=${SYNC_PAGE}`, { cache: "no-store" });
          } catch (_) {
            break;
          }
          if (state.paused) break;
          if (body.gap) renderGap(body.gap.first, body.gap.last);
          if (body.lines && body.lines.length) renderLines(body.lines);
          if (body.status) setStatus(body.status.status, body.status);
          const next = typeof body.cursor === "number" ? body.cursor : after;
          if (!body.has_more || next <= after) break;
          after = next;
        }
      }
    } finally {
      syncing = false;
      ready = true;
      flushLiveBuffer();
      if (syncAgain) {
        syncAgain = false;
        if (!state.paused) resync();
      }
    }
  }

  function flushLiveBuffer() {
    if (state.paused) { liveBuffer = []; return; }
    const buffered = liveBuffer;
    liveBuffer = [];
    for (const item of buffered) applyEvent(item.event, item.data);
  }

  function receiveSse(message) {
    if (state.paused) return;
    hubId = message.from;
    lastHubSeen = now();
    if (role === "hub") return;   // our own relay
    if (message.event === "hello") {
      if (!ready) {
        // The hub connected at our exact cursor, so a tail read would be
        // redundant; still wait for this hello before trusting live pushes.
        liveBuffer.push({ event: "hello", data: message.data });
        return;
      }
      // A new hub took over while we were following: catch up on anything the
      // previous hub relayed while we were briefly without a stream.
      resync().then(() => {
        if (!state.paused) applyEvent("hello", message.data);
        updateShared();
      });
      return;
    }
    if (!ready || syncing) {
      // Hold live pushes until the backfill is done; applying them first
      // would make the replay look like a duplicate (or a false gap).  The
      // buffer only holds what arrives during a short HTTP catch-up; if it
      // ever overflows, drop it and backfill again afterwards.
      if (liveBuffer.length >= MAX_LIVE_BUFFER) {
        liveBuffer = [];
        syncAgain = true;
      }
      liveBuffer.push({ event: message.event, data: message.data });
      return;
    }
    applyEvent(message.event, message.data);
  }

  function onHubMessage(msg) {
    if (!msg || msg.from === tabId) return;
    switch (msg.type) {
      case "hello-request":
        if (role === "hub") hubPost({ type: "hub-alive" });
        break;
      case "hub-alive":
        hubId = msg.from;
        lastHubSeen = now();
        updateShared();
        break;
      case "bye":
        if (role === "hub") break;
        hubId = null;
        lastHubSeen = 0;
        if (!state.paused) tryAcquireHub();
        break;
      case "sse":
        if (role === "hub") break;
        receiveSse(msg);
        break;
      default:
        break;
    }
  }

  function joinAsViewer() {
    role = "viewer";
    ready = false;
    liveBuffer = [];
    updateShared();
    resync().then(() => {
      if (!state.paused) setConn("on", "共享中");
    });
    return Promise.resolve(role);
  }

  /* Start (or resume) this tab in shared mode: adopt an existing hub, or
   * become one.  A tab that stays a viewer backfills from its own cursor. */
  async function sharedStart() {
    if (state.paused) return;
    setConn("retry", "连接中…");
    ready = false;
    hubPost({ type: "hello-request" });
    await new Promise((r) => setTimeout(r, ELECTION_DELAY_MS));
    if (state.paused) return;                 // paused during the election
    if (hubId && now() - lastHubSeen <= LEADER_STALE_MS) {
      await joinAsViewer();
      return;
    }
    const decided = await tryAcquireHub();
    if (decided === "hub" || state.paused) return;
    // Lock busy but no live hub relay: still join as a reader and backfill.
    await joinAsViewer();
  }

  function sharedPause() {
    state.paused = true;
    if (role === "hub") {
      leaveHub();               // releases the one server connection
    } else {
      dropStream();
      setConn("off", "已暂停");
    }
    liveBuffer = [];
    state.connected = false;
    updateShared();
  }

  function sharedResume() {
    if (!state.paused) return;
    state.paused = false;
    state.retry = 0;
    updateShared();
    sharedStart();
  }

  const canShare =
    typeof window.BroadcastChannel === "function" &&
    !!(navigator.locks && typeof navigator.locks.request === "function");

  function boot() {
    if (!canShare) {
      if (el.shared) el.shared.textContent = "本浏览器不支持跨页共享，本页独立连接";
      legacyConnect();
      return;
    }
    bc = new BroadcastChannel(HUB_CHANNEL);
    bc.onmessage = (ev) => onHubMessage(ev.data);
    startHeartbeat();
    sharedStart();
  }

  /* ======================================================================
   * Page controls
   * ==================================================================== */

  async function postJSON(url) {
    const res = await fetch(url, { method: "POST" });
    let body = null;
    try { body = await res.json(); } catch (_) { /* ignore */ }
    if (!res.ok) {
      const msg = body && body.detail ? (typeof body.detail === "string" ? body.detail : JSON.stringify(body.detail)) : res.statusText;
      throw new Error(msg);
    }
    return body;
  }

  el.start.addEventListener("click", async () => {
    el.start.disabled = true;
    try {
      const body = await postJSON("/api/build/start");
      setStatus(body.status, body);
      if (canShare) {
        if (state.paused) sharedResume();
        else await resync();   // pull any lines emitted since this tab last looked
      } else if (!state.connected) {
        legacyConnect();
      }
    } catch (err) {
      alert("启动失败：" + err.message);
      el.start.disabled = false;
    }
  });

  el.cancel.addEventListener("click", async () => {
    el.cancel.disabled = true;
    try {
      const body = await postJSON("/api/build/cancel");
      setStatus(body.status, body);
    } catch (err) {
      alert("停止失败：" + err.message);
    }
  });

  el.disconnect.addEventListener("click", () => {
    if (canShare) sharedPause();
    else legacyPause();
  });

  el.reconnect.addEventListener("click", () => {
    state.retry = 0;
    if (canShare) sharedResume();
    else legacyConnect();
  });

  el.follow.addEventListener("change", () => {
    if (el.follow.checked) scrollToBottom();
  });

  el.log.addEventListener("scroll", () => {
    if (nearBottom()) el.jumpBottom.hidden = true;
  });

  el.jumpBottom.addEventListener("click", () => {
    el.follow.checked = true;
    scrollToBottom();
  });

  window.addEventListener("pagehide", () => {
    // `bye` is best-effort: if the channel closes before it is delivered, the
    // remaining tabs fall back to heartbeat-staleness detection.
    if (role === "hub") leaveHub();
    dropStream();
    if (bc) { try { bc.close(); } catch (_) { /* ignore */ } bc = null; }
  });

  window.addEventListener("beforeunload", () => {
    if (role === "hub") leaveHub();
    dropStream();
  });

  // Initial paint: join the shared stream or open a private one.
  boot();

  // Periodically refresh status so a build started in another window shows up.
  setInterval(async () => {
    try {
      const res = await fetch("/api/status", { cache: "no-store" });
      if (res.ok) {
        const body = await res.json();
        setStatus(body.status, body);
      }
    } catch (_) { /* offline; stream reconnect handles it */ }
  }, 4000);
})();
