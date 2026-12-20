'use strict';
/**
 * server.js — the HTTP surface of the platform.
 *
 *   GET  /api/problems            the problem list (never the hidden tests)
 *   POST /api/submissions         submit code -> 202 Accepted with a submission id
 *   GET  /api/submissions[/:id]   verdicts, live status, copy-check results
 *   GET  /api/stream              Server-Sent Events: the page is pushed to, not polled
 *   GET  /api/stats               queue, workers, breaker, audit, persistence
 *   POST /api/admin/...           operator actions (chaos, contest rush, reset)
 *
 * Security measures that are actually implemented (details in src/security.js):
 *   - binds to 127.0.0.1 by default; exposing it needs HOST=... AND an OPERATOR_TOKEN
 *   - every operator action needs the operator token; the page carries it when opened
 *     on this machine
 *   - Host-header check against DNS rebinding while bound to localhost
 *   - validation of every submission before anything is saved or queued
 *   - optional API key for scripted submissions (set API_KEY to require it)
 *   - per-IP rate limiting with expiring buckets, and a body size cap
 *   - submitted programs run with a minimal environment (no server secrets)
 * Known gaps, stated plainly in the README: no TLS, and no OS-level sandbox for
 * submitted code (it is meant to run on your own machine, not as a public service).
 */

const fs = require('fs');
const os = require('os');
const path = require('path');

// Optional .env file (see .env.example), loaded before anything reads process.env.
require('./env').loadEnv();
const express = require('express');

const { Engine, BackpressureError, ShuttingDownError, PersistError } = require('./queue/engine');
const { MAX_PRIORITY } = require('./queue/shared');
const { ProblemSet } = require('./judge/problems');
const { SubmissionStore, readSource } = require('./judge/store');
const { JudgeService } = require('./judge/service');
const { loadExamples } = require('./judge/examples');
const { workRootFor, reapLeftovers } = require('./judge/reaper');
const { resolveExposure, createGuard, createRateLimiter, isLoopbackAddress } = require('./security');

const REGISTRY = path.join(__dirname, 'judge', 'registry.js');

/**
 * How many submissions to judge at once. A judge MEASURES time, so it must not
 * crowd the CPU: two hyper-threads share one physical core, and a laptop slows its
 * cores down when all of them are busy. Half the logical cores (at least 2) keeps
 * run times fair; WORKERS overrides it.
 */
function judgeWorkerCount(env) {
  if (env.WORKERS) return Math.max(1, Number(env.WORKERS));
  const logical = typeof os.availableParallelism === 'function' ? os.availableParallelism() : os.cpus().length;
  return Math.max(2, Math.floor(logical / 2));
}

/**
 * The right HTTP answer for each reason a submission can be refused:
 *   bad request          400                — fix the request
 *   busy (backpressure)  429 + Retry-After  — come back in N seconds
 *   language missing     503                — this server cannot judge that language
 *   shutting down        503 + Retry-After  — the server is stopping
 *   could not save       503                — disk problem, the submission was NOT accepted
 */
function sendSubmitError(res, e) {
  if (e instanceof BackpressureError) {
    res.set('retry-after', String(e.retryAfterSeconds));
    return res.status(429).json({ error: e.message, retryAfterSeconds: e.retryAfterSeconds });
  }
  if (e instanceof ShuttingDownError) {
    res.set('retry-after', '5');
    return res.status(503).json({ error: e.message });
  }
  if (e instanceof PersistError || /arena full/.test(e.message)) return res.status(503).json({ error: e.message });
  if (e.status) return res.status(e.status).json({ error: e.message });
  return res.status(400).json({ error: e.message });
}

/**
 * Build the whole service without starting it. Tests call this with their own
 * settings and port 0 (a random free port); `npm start` calls main() below.
 */
function buildServer(options = {}) {
  const env = options.env || process.env;
  const exposure = resolveExposure(env);
  const PORT = options.port !== undefined ? options.port : Number(env.PORT || 3000);
  const API_KEY = env.API_KEY || null;
  const dataDir = options.dataDir || env.DATA_DIR || path.join(__dirname, '..', 'data');
  const workRoot = workRootFor(dataDir);

  const engine = options.engine || new Engine({
    registry: REGISTRY,
    dataDir,
    walFile: env.WAL === '0' ? null : path.join(dataDir, 'jobs.wal'),
    // A whole submission (compile + every test) must finish inside one job's run
    // limit, so the visibility timeout is a minute rather than a few seconds.
    visibilityTimeoutMs: Number(env.VISIBILITY_TIMEOUT_MS || 60000),
    // At most this many submissions waiting or running. Backpressure refuses new ones
    // at 80% of it (HTTP 429 + Retry-After) and accepts again below 60%.
    arenaSlots: Number(env.ARENA_SLOTS || 1000),
    workerCount: judgeWorkerCount(env),
    appConfig: { workRoot },
    poolRule: env.WORKERS ? `WORKERS=${env.WORKERS}` : 'half the logical cores, at least 2 (fair timing)',
    ...(options.engineOptions || {})
  });
  const problems = options.problems || new ProblemSet(options.problemsDir || env.PROBLEMS_DIR || undefined);
  const store = options.store || new SubmissionStore(dataDir);
  const judge = new JudgeService({ engine, store, problems, copyCheck: env.COPY_CHECK !== '0' });

  const app = express();
  const timers = [];

  // ---- security first: everything below sits behind the guard ---------------
  app.disable('x-powered-by');
  app.use(createGuard(exposure));
  app.use(express.json({ limit: '96kb' }));

  // The page, with the operator token embedded — but only for a browser on this
  // machine. A viewer on another machine gets the page without it.
  const indexFile = path.join(__dirname, '..', 'public', 'index.html');
  const servePage = (req, res) => {
    let html = fs.readFileSync(indexFile, 'utf8');
    const local = isLoopbackAddress(req.socket.remoteAddress);
    const meta = `<meta name="operator-token" content="${local ? exposure.operatorToken : ''}">`;
    html = html.replace('<meta charset="utf-8">', `<meta charset="utf-8">\n${meta}`);
    res.set({ 'content-type': 'text/html; charset=utf-8', 'cache-control': 'no-store', 'referrer-policy': 'no-referrer' });
    res.send(html);
  };
  app.get('/', servePage);
  app.get('/index.html', servePage);
  app.use(express.static(path.join(__dirname, '..', 'public'), { index: false }));

  // ---- rate limit (buckets are swept, not kept forever) ----------------------
  const submitLimiter = createRateLimiter({ limit: Number(env.SUBMIT_RATE_LIMIT || 60), windowMs: 10000 });
  const sweepTimer = setInterval(() => submitLimiter.sweep(), 60000);
  sweepTimer.unref();
  timers.push(sweepTimer);

  function requireKey(req, res, next) {
    if (!API_KEY) return next();
    if (req.get('x-api-key') === API_KEY) return next();
    return res.status(401).json({ error: 'missing or invalid x-api-key' });
  }

  // ---- problems & languages ---------------------------------------------------
  app.get('/api/problems', (req, res) => res.json(problems.publicList()));
  app.get('/api/problems/:id', (req, res) => {
    const p = problems.publicView(req.params.id);
    return p ? res.json(p) : res.status(404).json({ error: 'no such problem' });
  });
  app.get('/api/languages', (req, res) => res.json(judge.languages()));

  // ---- submissions -------------------------------------------------------------
  app.post('/api/submissions', submitLimiter.middleware, requireKey, (req, res) => {
    const { problem, language, code, author, priority = 5 } = req.body || {};
    if (!Number.isInteger(priority) || priority < 0 || priority > MAX_PRIORITY) {
      return res.status(400).json({ error: `priority must be a whole number from 0 to ${MAX_PRIORITY}` });
    }
    try {
      const meta = judge.submit({ problem, language, code, author, priority });
      return res.status(202).json({ accepted: true, id: meta.id, status: 'queued' });
    } catch (e) {
      return sendSubmitError(res, e);
    }
  });

  const summary = (m) => ({
    id: m.id, problem: m.problem, language: m.language, author: m.author,
    submittedAt: m.submittedAt, judgedAt: m.judgedAt || null, status: m.status,
    verdict: m.result ? m.result.verdict : null,
    passed: m.result ? m.result.passed : null, total: m.result ? m.result.total : null,
    timeMs: m.result ? m.result.timeMs : null,
    copyFlagged: !!(m.copyCheck && m.copyCheck.flagged),
    copyStatus: m.copyCheck ? m.copyCheck.status : null,
    simulated: !!m.simulated
  });

  app.get('/api/submissions', (req, res) => {
    const limit = Math.min(Number(req.query.limit) || 50, 500);
    res.json(judge.list({ limit, problem: req.query.problem || null, author: req.query.author || null }).map(summary));
  });
  app.get('/api/submissions/:id', (req, res) => {
    const id = Number(req.params.id);
    const view = Number.isInteger(id) ? judge.view(id) : null;
    if (!view) return res.status(404).json({ error: 'no such submission' });
    let code = null;
    try { code = readSource(dataDir, id, view.language); } catch { /* removed */ }
    return res.json({ ...view, code });
  });

  // ---- queue internals --------------------------------------------------------
  const stats = () => ({ ...engine.stats(), judge: store.counts(), languages: judge.languages() });
  app.get('/api/stats', (req, res) => res.json(stats()));
  app.get('/api/audit', (req, res) => res.json(engine.audit()));
  app.get('/api/health', (req, res) => res.json({
    ok: !engine.draining, workers: engine.workers.size, activeJobs: engine.activeJobs(), intake: engine.intakeStatus()
  }));

  // ---- live push (SSE, no polling) ---------------------------------------------
  const clients = new Set();
  app.get('/api/stream', (req, res) => {
    res.set({ 'content-type': 'text/event-stream', 'cache-control': 'no-cache', connection: 'keep-alive', 'x-accel-buffering': 'no' });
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
      const frame = JSON.stringify({ stats: stats(), submissions: judge.list({ limit: 60 }).map(summary) });
      for (const c of clients) {
        try { c.write(`event: update\ndata: ${frame}\n\n`); } catch { clients.delete(c); }
      }
    }, 300);
  }
  engine.on('change', schedulePush);
  engine.on('log', schedulePush);
  const heartbeat = setInterval(schedulePush, 1500);
  timers.push(heartbeat);

  // ---- operator actions (all need the operator token, enforced by the guard) ----
  const examples = loadExamples();
  app.post('/api/admin/rush', (req, res) => {
    // "Contest rush": many students submit at the same moment — to ONE problem, as in
    // the last minutes of a contest, or spread over all of them. Uses the sample
    // programs in examples/, so every expected verdict is known in advance. These are
    // simulated students: marked as such, and left out of the copy check (they share
    // the same sample code on purpose).
    const count = Math.max(1, Math.min(Number(req.body && req.body.count) || 50, 1000));
    const problem = req.body && req.body.problem ? String(req.body.problem) : null;
    if (problem && !problems.get(problem)) return res.status(400).json({ error: `unknown problem "${problem}"` });
    const usable = examples.filter((x) => judge.toolchains[x.language] && judge.toolchains[x.language].available && (!problem || x.problem === problem));
    if (!usable.length) return res.status(503).json({ error: 'no sample program for that problem can be judged on this machine' });
    let accepted = 0, refused = 0, retryAfter = null;
    for (let i = 0; i < count; i++) {
      const x = usable[i % usable.length];
      try {
        judge.submit({ problem: x.problem, language: x.language, code: x.code, author: `student-${(i % 40) + 1}`, simulated: true });
        accepted++;
      } catch (e) {
        refused++;
        if (e instanceof BackpressureError) retryAfter = e.retryAfterSeconds;
      }
    }
    engine.log('rush', `contest rush on ${problem || 'all problems'}: ${accepted} submitted at once, ${refused} refused${retryAfter ? ` (queue busy, retry in ${retryAfter}s)` : ''}`);
    res.json({ problem: problem || 'all', accepted, refused, retryAfterSeconds: retryAfter });
  });

  app.post('/api/admin/fault', (req, res) => {
    const on = !(req.body && req.body.on === false);
    engine.injectFault(on);
    res.json({ faultInjected: on, affects: 'C++ judging (the toolchain reports itself as broken)' });
  });

  app.post('/api/admin/crash-worker', (req, res) => {
    engine.crashNextWorker();
    res.json({ armed: true });
  });

  app.post('/api/admin/reset', async (req, res) => {
    await engine.reset();
    if (req.query.policy === '1') { engine.policy.reset(); engine.log('reset', 'learned retry policy cleared'); }
    // Submissions that were waiting lost their jobs with the reset: queue them again.
    const requeued = judge.recover();
    res.json({ ok: true, requeued, note: 'queue state cleared; stored submissions are kept and unfinished ones queued again' });
  });

  // ---- lifecycle ------------------------------------------------------------------
  let server = null;

  async function listen() {
    // Programs left running by a judge that crashed would slow every new submission.
    const reaped = reapLeftovers(workRoot);
    if (reaped) engine.log('recovery', `stopped ${reaped} program(s) left running by the previous run`);
    if (!options.engine) engine.start();
    judge.recover();
    await new Promise((resolve, reject) => {
      server = app.listen(PORT, exposure.host, resolve);
      server.once('error', reject);
    });
    return server.address();
  }

  /**
   * Graceful shutdown: stop taking connections, let running judging jobs finish
   * (engine.drain), save the job log, then close everything. Safe to call twice.
   */
  let shuttingDown = null;
  function shutdown() {
    if (shuttingDown) return shuttingDown;
    shuttingDown = (async () => {
      for (const t of timers) { clearInterval(t); clearTimeout(t); }
      if (server) server.close();
      for (const c of clients) { try { c.end(); } catch { /* gone */ } }
      clients.clear();
      const result = await engine.drain();
      if (server) {
        if (typeof server.closeAllConnections === 'function') server.closeAllConnections();
        await new Promise((r) => server.close(() => r()));
      }
      return result;
    })();
    return shuttingDown;
  }

  async function close() {
    for (const t of timers) { clearInterval(t); clearTimeout(t); }
    for (const c of clients) { try { c.end(); } catch { /* gone */ } }
    clients.clear();
    if (!options.engine) await engine.stop();
    if (server) {
      if (typeof server.closeAllConnections === 'function') server.closeAllConnections();
      await new Promise((r) => server.close(() => r()));
    }
  }

  return {
    app, engine, judge, store, problems, exposure, listen, close, shutdown,
    get address() { return server ? server.address() : null; }
  };
}

async function main() {
  let svc;
  try {
    svc = buildServer();
  } catch (e) {
    console.error(`\n  Phoenix did not start: ${e.message}\n`);
    process.exit(1);
  }
  const { exposure, engine, judge } = svc;
  try {
    await svc.listen();
  } catch (e) {
    const why = e.code === 'EADDRINUSE' ? `port ${e.port || ''} is already in use (is it already running?)` : e.message;
    console.error(`\n  Phoenix did not start: ${why}\n`);
    await svc.close().catch(() => {});
    process.exit(1);
  }
  const shown = exposure.exposed ? exposure.host : 'localhost';
  console.log(`\n  Phoenix  →  http://${shown}:${svc.address.port}`);
  console.log(`  listening on:   ${exposure.host}${exposure.exposed ? '  (EXPOSED to the network — operator token required)' : '  (this machine only)'}`);
  console.log(`  worker threads: ${engine.workerCount}`);
  console.log(`  languages:      ${judge.languages().map((l) => `${l.name} ${l.available ? '✓' : '✗ (not installed)'}`).join('   ')}`);
  if (!exposure.tokenFromEnv) console.log('  operator token: generated for this run and embedded in the page');
  const ps = engine.persistenceStatus();
  const reapedNote = engine.events.find((e) => /left running by the previous run/.test(e.message));
  if (reapedNote) console.log(`  cleanup:        ${reapedNote.message}`);
  console.log(`  job log:        ${ps.enabled ? ps.file + (ps.lastRestore && ps.lastRestore.restored ? ` — ${ps.lastRestore.restored} unfinished job(s) restored from the last run` : '') : 'off (WAL=0): jobs live in memory only'}`);
  console.log('');

  // Ctrl+C (SIGINT), a service stop (SIGTERM), closing the window on Windows (SIGHUP)
  // or Ctrl+Break (SIGBREAK): finish running jobs first. A second Ctrl+C forces it —
  // nothing is lost even then, because every unfinished job is in the job log.
  let stopping = false;
  async function onSignal(sig) {
    if (stopping) {
      console.log('\n  forced exit — unfinished submissions are safe in the job log and will be judged after the next start\n');
      process.exit(1);
    }
    stopping = true;
    console.log(`\n  shutting down (${sig}) — finishing running jobs; press Ctrl+C again to force`);
    setTimeout(() => {
      console.log('  shutdown took too long — exiting; unfinished submissions are safe in the job log');
      process.exit(1);
    }, engine.jobTimeoutMs + 8000).unref();
    try {
      const r = await svc.shutdown();
      console.log(`  done: ${r.finished} running job(s) finished, ${r.handedBack} handed back for next time\n`);
      process.exit(0);
    } catch (e) {
      console.error(`  shutdown error: ${e.message}`);
      process.exit(1);
    }
  }
  for (const sig of ['SIGINT', 'SIGTERM', 'SIGHUP', 'SIGBREAK']) {
    try { process.on(sig, () => onSignal(sig)); } catch { /* signal not supported on this platform */ }
  }
}

if (require.main === module) main();

module.exports = { buildServer, sendSubmitError };
