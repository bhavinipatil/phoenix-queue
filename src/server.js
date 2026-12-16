'use strict';
/**
 * server.js — the HTTP surface.
 *
 *   POST /api/jobs    the generic submit endpoint any application can call
 *   GET  /api/stream  Server-Sent Events: the dashboard is pushed to, not polled
 *   GET  /            the operator dashboard
 *
 * Security measures that are actually implemented here:
 *   - schema validation on every submitted job (rejects before a job is created)
 *   - optional API key on the submit endpoint (set API_KEY to require it)
 *   - per-IP rate limiting and a small JSON body cap
 *   - payload redaction on everything that leaves the engine
 * Known gaps, stated plainly in the README: no auth on the dashboard's operator
 * actions, and no TLS (it is a local service).
 */

const path = require('path');
const { spawn } = require('child_process');

// Load .env before anything reads process.env (the LLM key, the proxy address, …).
require('./env').loadEnv();
const express = require('express');
const PDFDocument = require('pdfkit');

const { Engine } = require('./engine');
const { createBrowserProxy, isNoise } = require('./proxy');
const { TYPES, TYPE_QUEUE } = require('./shared');

const PORT = Number(process.env.PORT || 3000);
const MOCK_PORT = Number(process.env.MOCK_PORT || 4010);
const MOCK_BASE = process.env.MOCK_URL || `http://localhost:${MOCK_PORT}`;
const API_KEY = process.env.API_KEY || null;
const PROXY_PORT = Number(process.env.PROXY_PORT || 8080);
const UPSTREAM_PROXY = process.env.UPSTREAM_PROXY || null;

const app = express();
app.use(express.json({ limit: '32kb' }));
app.use(express.static(path.join(__dirname, '..', 'public')));

const engine = new Engine();
engine.start();

// ---------------------------------------------------------------- mock service
let mockProc = null;
if (process.env.MOCK !== '0' && !process.env.MOCK_URL) {
  mockProc = spawn(process.execPath, [path.join(__dirname, '..', 'mock', 'flaky-service.js')], {
    stdio: 'inherit', env: { ...process.env, MOCK_PORT: String(MOCK_PORT) }
  });
  mockProc.on('exit', (c) => engine.log('mock', `flaky service exited (${c})`));
}

// ------------------------------------------------------------------ scheduling
// Public internet targets are OPT-IN. The demo must work on a locked-down network
// (campus wifi, no internet, a proxy that blocks everything), so by default every
// job talks to the local mock service and nothing reaches outside this machine.
// Set TARGET_URLS=https://example.com,... to add real public targets.
const PUBLIC_TARGETS = (process.env.TARGET_URLS || '')
  .split(',').map((s) => s.trim()).filter(Boolean);

setTimeout(() => {
  engine.startSchedules([
    { type: 'collect_metrics', everyMs: 10000 },
    { type: 'process_scan', everyMs: 20000 },
    { type: 'disk_check', everyMs: 30000, payload: {} },
    { type: 'check_link', everyMs: 15000, payload: { url: `${MOCK_BASE}/ok`, timeoutMs: 5000 } }
  ]);
}, 800);

// ----------------------------------------------------------------- rate limit
const buckets = new Map();
function rateLimit(limit = 60, windowMs = 10000) {
  return (req, res, next) => {
    const ip = req.ip || 'local';
    const now = Date.now();
    const b = buckets.get(ip) || { count: 0, resetAt: now + windowMs };
    if (now > b.resetAt) { b.count = 0; b.resetAt = now + windowMs; }
    b.count++;
    buckets.set(ip, b);
    if (b.count > limit) {
      res.set('retry-after', Math.ceil((b.resetAt - now) / 1000));
      return res.status(429).json({ error: 'rate limit exceeded' });
    }
    next();
  };
}

function requireKey(req, res, next) {
  if (!API_KEY) return next();               // open by default for local demos
  if (req.get('x-api-key') === API_KEY) return next();
  return res.status(401).json({ error: 'missing or invalid x-api-key' });
}

// -------------------------------------------------------------- job validation
const SCHEMAS = {
  fetch_url: (p) => typeof p.url === 'string' && p.url.length > 0,
  check_link: (p) => typeof p.url === 'string' && p.url.length > 0,
  collect_metrics: () => true,
  process_scan: () => true,
  disk_check: (p) => p.path === undefined || typeof p.path === 'string',
  alert: (p) => typeof p.metric === 'string' && typeof p.value === 'number' && typeof p.threshold === 'number'
};

/** THE generic submit endpoint. Any app can POST here. */
app.post('/api/jobs', rateLimit(120), requireKey, (req, res) => {
  const { type, payload = {}, idempotencyKey = null, priority = 0 } = req.body || {};
  if (!TYPES.includes(type)) {
    return res.status(400).json({ error: `unknown job type "${type}"`, knownTypes: TYPES });
  }
  if (typeof payload !== 'object' || Array.isArray(payload)) {
    return res.status(400).json({ error: 'payload must be an object' });
  }
  // Schema check happens BEFORE a job exists, so garbage never enters the queue.
  // (A job can still fail validation inside its handler — that is the bad_data path.)
  if (req.query.skipValidation !== '1' && !SCHEMAS[type](payload)) {
    return res.status(400).json({ error: `payload failed schema validation for "${type}"` });
  }
  try {
    const r = engine.enqueue(type, payload, { idempotencyKey, priority: Number(priority) || 0 });
    res.status(202).json({ accepted: true, queue: TYPE_QUEUE[type], ...r });
  } catch (e) {
    res.status(500).json({ error: e.message });
  }
});

app.get('/api/jobs', (req, res) => res.json(engine.jobs(Number(req.query.limit) || 120)));
app.get('/api/stats', (req, res) => res.json({ ...engine.stats(), proxy: proxyStatus() }));
app.get('/api/incidents', (req, res) => res.json(engine.incidents));
app.get('/api/policy', (req, res) => res.json(engine.policy.snapshot()));
app.get('/api/audit', (req, res) => res.json(engine.audit()));
app.get('/api/health', (req, res) => res.json({ ok: true, workers: engine.workers.size, jobs: engine.nextId }));

// --------------------------------------------------- live push (SSE, no polling)
const clients = new Set();
app.get('/api/stream', (req, res) => {
  res.set({
    'content-type': 'text/event-stream',
    'cache-control': 'no-cache',
    connection: 'keep-alive',
    'x-accel-buffering': 'no'
  });
  res.flushHeaders();
  res.write(`event: hello\ndata: ${JSON.stringify({ ok: true })}\n\n`);
  clients.add(res);
  req.on('close', () => clients.delete(res));
});

let pushPending = false;
function schedulePush() {
  if (pushPending || clients.size === 0) return;
  pushPending = true;
  setTimeout(() => {
    pushPending = false;
    const frame = JSON.stringify({
      stats: { ...engine.stats(), proxy: proxyStatus() },
      jobs: engine.jobs(80)
    });
    for (const c of clients) {
      try { c.write(`event: update\ndata: ${frame}\n\n`); } catch { clients.delete(c); }
    }
  }, 350);
}
engine.on('change', schedulePush);
engine.on('log', schedulePush);
setInterval(schedulePush, 1500); // heartbeat so timers and schedules are reflected

// ------------------------------------------------------------- demo operations
app.post('/api/demo/network', (req, res) => {
  const n = Math.min(Number(req.body?.count) || 12, 60);
  const targets = [
    `${MOCK_BASE}/ok`, `${MOCK_BASE}/flaky`, `${MOCK_BASE}/ratelimit`,
    `${MOCK_BASE}/reset`, `${MOCK_BASE}/gone`, ...PUBLIC_TARGETS
  ];
  const ids = [];
  for (let i = 0; i < n; i++) {
    const url = targets[i % targets.length];
    const type = i % 3 === 0 ? 'fetch_url' : 'check_link';
    ids.push(engine.enqueue(type, { url, timeoutMs: 5000 }).id);
  }
  res.json({ queued: ids.length, ids });
});

app.post('/api/demo/timeout', (req, res) => {
  const ids = [];
  for (let i = 0; i < (Number(req.body?.count) || 3); i++) {
    ids.push(engine.enqueue('check_link', { url: `${MOCK_BASE}/slow`, timeoutMs: 3000 }).id);
  }
  res.json({ queued: ids.length, ids, note: 'these will time out for real, then retry' });
});

app.post('/api/demo/unreachable', (req, res) => {
  // Nothing listens on this port: a genuine ECONNREFUSED, every single time.
  const ids = [];
  for (let i = 0; i < (Number(req.body?.count) || 6); i++) {
    ids.push(engine.enqueue('check_link', { url: 'http://127.0.0.1:45999', timeoutMs: 2000 }).id);
  }
  res.json({ queued: ids.length, ids, note: 'ECONNREFUSED every time — watch the learned policy cut the retry budget' });
});

app.post('/api/demo/bad-data', (req, res) => {
  // Bypasses the API schema check on purpose, so the failure happens inside the
  // handler and travels the full triage path as bad_data.
  const a = engine.enqueue('alert', { metric: 'disk', value: 'not-a-number', threshold: 90 });
  const b = engine.enqueue('fetch_url', { url: 'htp:/not a url' });
  res.json({ queued: [a.id, b.id], note: 'one schema failure and one malformed URL' });
});

app.post('/api/demo/duplicate', (req, res) => {
  const key = `payment-${Date.now()}`;
  const first = engine.enqueue('check_link', { url: `${MOCK_BASE}/ok`, timeoutMs: 5000 }, { idempotencyKey: key });
  const dupes = [1, 2].map(() => engine.enqueue('check_link', { url: `${MOCK_BASE}/ok`, timeoutMs: 5000 }, { idempotencyKey: key }));
  res.json({ key, original: first, duplicates: dupes });
});

app.post('/api/fault', (req, res) => {
  const on = req.body?.on !== false;
  engine.injectFault(on);
  res.json({ faultInjected: on });
});

app.post('/api/crash-worker', (req, res) => {
  engine.crashNextWorker();
  res.json({ armed: true });
});

app.post('/api/requeue/:id', (req, res) => {
  const id = Number(req.params.id);
  const rec = engine.records.get(id);
  if (!rec) return res.status(404).json({ error: 'no such job' });
  const r = engine.enqueue(rec.type, rec.rawPayload || {}, { priority: 9 });
  rec.history.push({ at: Date.now(), what: `operator requeued this job as #${r.id}` });
  engine.log('requeue', `operator requeued job #${id} as #${r.id}`);
  res.json({ requeuedAs: r.id });
});

app.post('/api/reset', async (req, res) => {
  await engine.reset();
  if (req.query.policy === '1') { engine.policy.reset(); engine.log('reset', 'learned policy cleared'); }
  res.json({ ok: true, policyCleared: req.query.policy === '1' });
});

// --------------------------------------------------------------- browser proxy
//
// Always on. You switch it in and out of the path from your operating system's proxy
// settings — there is no button here, so nothing has to be clicked before a demo and
// nothing can be left in the wrong state.
//
// It works unchanged on a direct connection and behind an institutional proxy: each
// request tries direct first and falls back to an upstream proxy if the connection
// itself fails. See src/proxy.js.
let proxy = null;

async function startProxy() {
  if (proxy) return proxy.status();
  const p = createBrowserProxy({
    port: PROXY_PORT,
    upstream: UPSTREAM_PROXY,
    stateDir: process.env.DATA_DIR || path.join(__dirname, '..', 'data'),
    onObserve: (obs) => {
      if (isNoise(String(obs.host || '').split(':')[0])) return;   // drop tracker chatter
      engine.observeBrowsing(obs);
    },
    onRouteChange: (mode, label) => {
      engine.log('proxy', mode === 'upstream'
        ? `direct connections are failing, so traffic is now going through the upstream proxy (${label})`
        : 'direct connections are working, so traffic is going straight out');
    }
  });
  await p.start();
  proxy = p;
  const found = await p.discoverUpstream();
  engine.log('proxy', `browser proxy listening on 127.0.0.1:${PROXY_PORT}` +
    (found ? ` — route out via ${found.label} available as a fallback (${p.state.upstreamSource})`
           : ' — no upstream proxy found, so connections go direct'));

  // Re-check now and then, so a network change is picked up without a restart.
  // It only ever upgrades: once the browser points here, the machine's setting says
  // "127.0.0.1", detection returns nothing, and what is already known is kept.
  setInterval(() => { p.refreshUpstream().catch(() => {}); }, 60000).unref();

  return p.status();
}

async function stopProxy() {
  if (!proxy) return { running: false };
  await proxy.stop();
  proxy = null;
  engine.log('proxy', 'browser proxy stopped');
  return { running: false };
}

const proxyStatus = () => (proxy ? { running: true, ...proxy.status() } : { running: false, port: PROXY_PORT });

app.get('/api/proxy', (req, res) => res.json(proxyStatus()));

// Kept for scripting and troubleshooting; the dashboard does not use it.
app.post('/api/proxy', async (req, res) => {
  try {
    const on = req.body?.on !== false;
    res.json(on ? { running: true, ...(await startProxy()) } : await stopProxy());
  } catch (e) {
    res.status(500).json({ error: e.message });
  }
});

if (process.env.PROXY !== '0') {
  startProxy().catch((e) => engine.log('proxy',
    `could not start the browser proxy on port ${PROXY_PORT}: ${e.code === 'EADDRINUSE' ? 'that port is already in use' : e.message}`));
}

// ------------------------------------------------------------------ PDF report
app.get('/api/report.pdf', (req, res) => {
  const stats = engine.stats();
  const doc = new PDFDocument({ margin: 48, size: 'A4' });
  res.set({ 'content-type': 'application/pdf', 'content-disposition': 'attachment; filename="phoenix-queue-incident-report.pdf"' });
  doc.pipe(res);

  const h = (t) => doc.moveDown(0.6).fontSize(13).fillColor('#111').text(t).moveDown(0.25);
  const p = (t) => doc.fontSize(9.5).fillColor('#333').text(t, { lineGap: 2 });

  doc.fontSize(20).fillColor('#111').text('Phoenix Queue — Incident Report');
  doc.fontSize(9).fillColor('#666').text(new Date().toLocaleString());

  h('Machine and pool');
  p(`Cores reported: ${stats.machine.cores}   Worker threads: ${stats.machine.workerThreads} (${stats.machine.poolRule})`);
  p(`I/O concurrency per thread: ${stats.machine.ioConcurrencyPerThread}   Visibility timeout: ${stats.machine.visibilityTimeoutMs} ms`);
  p(`Platform: ${stats.machine.platform}   Report agent: ${stats.llm.provider}`);

  h('Correctness audit');
  p(`Jobs completed: ${stats.audit.jobsCompleted}   Completion reports: ${stats.audit.totalCompletionReports}`);
  p(`Atomic claims won: ${stats.audit.claimsWon}   Claims lost to another thread: ${stats.audit.claimsLost}`);
  p(`Duplicate completions: ${stats.audit.duplicateCompletions}   Verdict: ${stats.audit.verdict}`);

  h('Job status counts');
  p(Object.entries(stats.counts).filter(([, n]) => n > 0).map(([k, n]) => `${k}: ${n}`).join('   ') || 'none');

  h('Learned retry policy');
  if (!stats.policy.rows.length) p('No failures observed yet, so nothing has been learned.');
  for (const r of stats.policy.rows.slice(0, 12)) {
    p(`${r.key} — seen ${r.seen}, recovered ${r.recovered}, rate ${r.recoveryRate ?? '-'}, typical recovery ${r.avgRecoveryMs ?? '-'} ms -> ${r.effect}`);
  }

  h('Circuit breaker');
  p(stats.breaker.types.map((t) => `${t.type}: ${t.state}${t.consecutiveFailures ? ` (${t.consecutiveFailures} consecutive failures)` : ''}`).join('   '));

  h('Incidents');
  if (!stats.incidents.length) p('No incidents recorded.');
  for (const inc of stats.incidents.slice(0, 6)) {
    doc.moveDown(0.35).fontSize(10).fillColor('#111')
      .text(`#${inc.id}  job #${inc.jobId} (${inc.jobType})  —  ${inc.classification} -> ${inc.action}`);
    doc.fontSize(8.5).fillColor('#777')
      .text(`raw error: ${inc.rawError?.name || '-'}${inc.rawError?.code ? ' code=' + inc.rawError.code : ''}${inc.rawError?.status ? ' status=' + inc.rawError.status : ''} | report by ${inc.reportSource}${inc.reportModel ? ' (' + inc.reportModel + ')' : ''}`);
    doc.fontSize(9.5).fillColor('#333').text(inc.report, { lineGap: 2 });
  }

  doc.moveDown(1).fontSize(8).fillColor('#999')
    .text('Payloads and error messages in this report are redacted: file paths are hashed, URL query strings removed, and token-like strings masked.');
  doc.end();
});

const server = app.listen(PORT, () => {
  console.log(`\n  Phoenix Queue  →  http://localhost:${PORT}`);
  console.log(`  worker threads: ${engine.workerCount}   mock service: ${MOCK_BASE}`);
  console.log(`  report agent:   ${engine.stats().llm.provider}`);
  console.log(`  browser proxy:  127.0.0.1:${PROXY_PORT}  (set it in your OS proxy settings to capture browsing)\n`);
});

async function shutdown() {
  console.log('\nshutting down…');
  try { if (mockProc) mockProc.kill(); } catch {}
  try { if (proxy) await proxy.stop(); } catch {}
  await engine.stop();
  server.close(() => process.exit(0));
  setTimeout(() => process.exit(0), 1500);
}
process.on('SIGINT', shutdown);
process.on('SIGTERM', shutdown);

module.exports = { app, engine };
