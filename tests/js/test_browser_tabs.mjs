/* Real-browser multi-tab check (optional; needs Playwright + a Chromium).
 *
 *   cd tests/js && npm install && npx playwright install chromium
 *   node test_browser_tabs.mjs
 *
 * Unlike test_shared.js (jsdom + fake BroadcastChannel/Web Locks), this drives
 * real Chromium tabs against a real uvicorn server, using the browser's actual
 * BroadcastChannel, Web Locks, and EventSource.  It asserts the connection
 * count from the server's side too (GET /api/status -> active_streams).
 */
import { chromium } from "playwright";
import { spawn } from "node:child_process";
import path from "node:path";
import process from "node:process";
import { fileURLToPath } from "node:url";

const HERE = path.dirname(fileURLToPath(import.meta.url));
const ROOT = path.resolve(HERE, "../..");
const PORT = Number(process.env.BROWSER_TEST_PORT || 8123);
const BASE = `http://127.0.0.1:${PORT}`;
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

const failures = [];
const check = (cond, msg) => {
  console.log((cond ? "  ok  " : "  FAIL ") + msg);
  if (!cond) failures.push(msg);
};

const status = async () => (await fetch(`${BASE}/api/status`)).json();
async function waitUp() {
  for (let i = 0; i < 150; i += 1) {
    try { if ((await fetch(`${BASE}/healthz`)).ok) return; } catch { /* retry */ }
    await sleep(100);
  }
  throw new Error("server did not start");
}
const rows = (page) => page.$$eval(".row .lineno", (els) => els.map((e) => Number(e.textContent)));
const lastLine = async (page) => { const r = await rows(page); return r.length ? r.at(-1) : 0; };
async function waitRows(page, n, timeout = 20000) {
  const t0 = Date.now();
  while (Date.now() - t0 < timeout) {
    const r = await rows(page);
    if (r.length >= n) return r;
    await sleep(50);
  }
  throw new Error(`timed out waiting for ${n} rows`);
}

const srv = spawn(
  process.env.PYTHON || "python3",
  ["-m", "uvicorn", "app.main:app", "--host", "127.0.0.1", "--port", String(PORT), "--log-level", "warning"],
  {
    cwd: ROOT,
    env: { ...process.env, BUILDLOG_CAPACITY: "400", SYNTH_LINES: "240", SYNTH_DELAY: "0.02" },
    stdio: ["ignore", "inherit", "inherit"],
  },
);

let browser = null;
try {
  await waitUp();
  browser = await chromium.launch();
  const ctx = await browser.newContext();
  const pages = await Promise.all([0, 1, 2].map(async () => {
    const p = await ctx.newPage();
    await p.goto(BASE + "/");
    return p;
  }));
  await sleep(1200);
  check((await status()).active_streams === 1, "3 tabs hold one server SSE connection");

  await pages[0].click("#start");
  await waitRows(pages[0], 20);
  await sleep(600);
  let st = await status();
  check(st.active_streams === 1, `still one SSE while the build emits (${st.active_streams})`);
  for (const p of pages) await waitRows(p, 10);

  const tails = await Promise.all(pages.map(lastLine));
  check(Math.max(...tails) - Math.min(...tails) <= 2, `all tabs in lockstep (${tails})`);

  // Close the oldest tab while the build keeps running.
  const before = await lastLine(pages[1]);
  await pages[0].close();
  await sleep(400);
  check((await status()).active_streams === 1, "closing the first tab leaves one SSE");
  await sleep(1200);
  const a1 = await lastLine(pages[1]);
  const a2 = await lastLine(pages[2]);
  check(a1 > before && a2 > before, `remaining tabs keep streaming without reload (${before} -> ${a1}/${a2})`);

  // Pause one tab: the other keeps going and the count stays one.
  const b3 = await lastLine(pages[2]);
  await pages[1].click("#disconnect");
  await sleep(1500);
  check((await status()).active_streams === 1, "pausing one tab keeps one SSE");
  check((await lastLine(pages[2])) > b3, "the other tab keeps receiving while one is paused");

  // Resume: backfill over HTTP on the shared connection, no duplicates.
  const pausedTail = await lastLine(pages[1]);
  await pages[1].click("#reconnect");
  await sleep(1500);
  check((await status()).active_streams === 1, "resume reuses the shared SSE");
  const resumed = await rows(pages[1]);
  check(resumed.at(-1) >= pausedTail, `resumed tab advanced (${pausedTail} -> ${resumed.at(-1)})`);
  check(new Set(resumed).size === resumed.length, "resumed tab has no duplicate rows");
  check(resumed.every((v, i) => i === 0 || resumed[i - 1] < v), "resumed tab rows strictly increasing");

  // Pause every watching tab: the server connection is released.
  await pages[1].click("#disconnect");
  await pages[2].click("#disconnect");
  await sleep(800);
  check((await status()).active_streams === 0, "all watching tabs paused -> zero SSE");
  await pages[2].click("#reconnect");
  await sleep(800);
  check((await status()).active_streams === 1, "a resuming tab opens exactly one SSE");
  const r2 = await rows(pages[2]);
  check(r2.length > 0 && new Set(r2).size === r2.length, "resumed sole tab renders cleanly");
} catch (err) {
  failures.push(String(err));
  console.error(err);
} finally {
  if (browser) await browser.close();
  srv.kill("SIGTERM");
  await sleep(400);
}

console.log(failures.length ? `\nRESULT: ${failures.length} browser check(s) failed` : "\nRESULT: browser e2e all passed");
process.exit(failures.length ? 1 : 0);
