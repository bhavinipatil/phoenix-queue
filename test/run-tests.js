'use strict';
/**
 * run-tests.js — automated checks for every behaviour the project claims.
 *
 *   node test/run-tests.js
 *
 * These are the assertions behind the README and the resume. If a claim is not
 * tested here, it should not be claimed anywhere.
 */

const os = require('os');
const path = require('path');
const fsp = require('fs/promises');
const { spawn } = require('child_process');

const TMP = path.join(os.tmpdir(), `pq-test-${process.pid}`);
process.env.DATA_DIR = TMP;
process.env.MOCK = '0';
process.env.BREAKER_COOLDOWN_MS = '2500';   // keep the test fast
process.env.BREAKER_THRESHOLD = '3';

const { Engine } = require('../src/engine');
const { STATUS_NAME, base, F_STATUS, S } = require('../src/shared');

const MOCK_PORT = 4029;
const M = `http://127.0.0.1:${MOCK_PORT}`;
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

let pass = 0, fail = 0;
function check(name, condition, detail) {
  if (condition) { pass++; console.log(`  ok    ${name}`); }
  else { fail++; console.log(`  FAIL  ${name}${detail ? '  -> ' + detail : ''}`); }
}

function statusOf(engine, id) {
  return STATUS_NAME[Atomics.load(engine.v.slots, base(id) + F_STATUS)];
}

/** Wait until a job reaches a terminal state (or the timeout expires). */
async function settle(engine, id, timeoutMs = 25000) {
  const terminal = new Set(['completed', 'dead_letter', 'quarantined', 'skipped_dup']);
  const until = Date.now() + timeoutMs;
  while (Date.now() < until) {
    if (terminal.has(statusOf(engine, id))) return statusOf(engine, id);
    await sleep(60);
  }
  return statusOf(engine, id);
}

async function waitFor(fn, timeoutMs = 20000, interval = 100) {
  const until = Date.now() + timeoutMs;
  while (Date.now() < until) {
    if (await fn()) return true;
    await sleep(interval);
  }
  return false;
}

async function main() {
  await fsp.mkdir(TMP, { recursive: true });
  const mock = spawn(process.execPath, [path.join(__dirname, '..', 'mock', 'flaky-service.js')],
    { stdio: 'ignore', env: { ...process.env, MOCK_PORT: String(MOCK_PORT) } });

  await waitFor(async () => {
    try { const r = await fetch(`${M}/ok`); await r.text(); return r.ok; } catch { return false; }
  }, 5000);

  const engine = new Engine({ workerCount: 4, ioConcurrency: 3 });
  engine.start();
  await sleep (400);

  console.log('\n  Phoenix Queue — behaviour tests\n');

  // ---------------------------------------------------------------- 1. success
  console.log('  [1] a real network job succeeds');
  {
    const { id } = engine.enqueue('check_link', { url: `${M}/ok`, timeoutMs: 4000 });
    const st = await settle(engine, id);
    const rec = engine.records.get(id);
    check('job completes', st === 'completed', st);
    check('result carries the real HTTP status', rec.result && rec.result.status === 200, JSON.stringify(rec.result));
    check('a worker thread id is recorded', !!rec.threadId, String(rec.threadId));
  }

  // ------------------------------------------------------- 2. real system jobs
  console.log('\n  [2] real system readings');
  {
    const m = engine.enqueue('collect_metrics', {});
    const p = engine.enqueue('process_scan', {});
    const d = engine.enqueue('disk_check', {});
    await Promise.all([settle(engine, m.id), settle(engine, p.id), settle(engine, d.id)]);
    const mr = engine.records.get(m.id).result;
    const pr = engine.records.get(p.id).result;
    const dr = engine.records.get(d.id).result;
    check('metrics report this machine\'s real core count', mr && mr.cores === (os.availableParallelism?.() ?? os.cpus().length), JSON.stringify(mr));
    check('metrics report a plausible memory total', mr && mr.memTotalMb > 100, String(mr && mr.memTotalMb));
    check('process scan found real processes', pr && pr.processCount > 0, JSON.stringify(pr && pr.processCount));
    check('disk check returned real free space', dr && dr.freeMb > 0, JSON.stringify(dr));
  }

  // ------------------------------------------------------- 3. transient + retry
  console.log('\n  [3] transient failure is retried and recovers (real 503s from the mock service)');
  {
    // /transient returns a real 503 the first two times for each key, then a real 200.
    // Deterministic, so "a retry recovered it" is a fact rather than a coin flip.
    const ids = [];
    for (let i = 0; i < 10; i++) ids.push(engine.enqueue('check_link', { url: `${M}/transient?k=a${i}`, timeoutMs: 4000 }).id);
    await Promise.all(ids.map((id) => settle(engine, id, 30000)));
    const recs = ids.map((id) => engine.records.get(id));
    const retried = recs.filter((r) => r.attempts > 1);
    const recovered = retried.filter((r) => statusOf(engine, r.id) === 'completed');
    const gotTransient = recs.find((r) => r.lastVerdict && r.lastVerdict.classification === 'transient');
    check('at least one job needed a retry', retried.length > 0, `retried ${retried.length}/10`);
    check('at least one retried job then succeeded', recovered.length > 0, `recovered ${recovered.length}/${retried.length}`);
    check('a 503 was classified transient', !!gotTransient, gotTransient ? gotTransient.lastVerdict.reason : 'none');
    check('the learning layer recorded a recovery', Object.values(engine.policy.stats).some((s) => s.recovered > 0),
      JSON.stringify(engine.policy.snapshot().rows.slice(0, 2)));
  }

  // --------------------------------------------------------- 4. real ECONNREFUSED
  console.log('\n  [4] permanently unreachable target: learned policy cuts the retry budget');
  {
    const ids = [];
    for (let i = 0; i < 8; i++) ids.push(engine.enqueue('check_link', { url: 'http://127.0.0.1:45999', timeoutMs: 1500 }).id);
    await Promise.all(ids.map((id) => settle(engine, id, 40000)));
    const codes = ids.map((id) => (engine.records.get(id).errors.at(-1) || {}).code);
    check('a real ECONNREFUSED was produced', codes.includes('ECONNREFUSED'), JSON.stringify([...new Set(codes)]));

    const key = Object.keys(engine.policy.stats).find((k) => k.startsWith('ECONNREFUSED@'));
    const st = key ? engine.policy.stats[key] : null;
    check('enough samples gathered to learn', !!st && st.seen >= 5, st ? `seen ${st.seen}` : 'no stats');
    check('recovery rate learned as zero', !!st && st.recoveryRate === 0, st ? String(st.recoveryRate) : '-');
    const decision = engine.policy.decide('ECONNREFUSED', '127.0.0.1:45999', 'transient');
    check('retry budget reduced to 1 by learning', decision.maxAttempts === 1 && decision.source === 'learned',
      `${decision.maxAttempts} attempts, source ${decision.source}`);
    console.log(`        learned: ${decision.why}`);
  }

  // ------------------------------- 4b. the two targets must learn DIFFERENT policies
  console.log('\n  [4b] a recovering target keeps a bigger retry budget than a dead one');
  {
    const ids = [];
    for (let i = 0; i < 14; i++) ids.push(engine.enqueue('check_link', { url: `${M}/transient?k=b${i}`, timeoutMs: 3000 }).id);
    await Promise.all(ids.map((id) => settle(engine, id, 40000)));

    const flaky = Object.entries(engine.policy.stats).find(([k]) => k.startsWith('HTTP503@'));
    check('the flaky target was learned separately by status code', !!flaky, Object.keys(engine.policy.stats).join(', '));

    if (flaky) {
      const [, s] = flaky;
      // The denominator must count failure EPISODES, not attempts, or retrying a job
      // several times would drag the rate towards zero all by itself.
      check('recovery episodes were recorded', s.recovered > 0, `recovered ${s.recovered} of ${s.seen}`);
      check('recovery rate is above zero', s.recoveryRate > 0, String(s.recoveryRate));
      check('a typical recovery time was measured', s.avgRecoveryMs > 0, String(s.avgRecoveryMs));

      const at = flaky[0].lastIndexOf('@');
      const good = engine.policy.decide(flaky[0].slice(0, at), flaky[0].slice(at + 1), 'transient');
      const dead = engine.policy.decide('ECONNREFUSED', '127.0.0.1:45999', 'transient');
      check('the recovering target gets more attempts than the dead one',
        good.maxAttempts > dead.maxAttempts, `${good.maxAttempts} vs ${dead.maxAttempts}`);
      check('its backoff is seeded from the measured recovery time',
        good.baseBackoffMs === Math.min(20000, Math.max(500, s.avgRecoveryMs)), `${good.baseBackoffMs} vs ${s.avgRecoveryMs}`);
      console.log(`        recovering: ${good.why}`);
      console.log(`        dead:       ${dead.why}`);
    }

    // Exploration: a budget of 1 must not be a permanent sentence.
    let sawProbe = false;
    for (let i = 0; i < 12; i++) {
      const d = engine.policy.decide('ECONNREFUSED', '127.0.0.1:45999', 'transient', true);
      if (d.maxAttempts > 1) sawProbe = true;
    }
    check('a "not recoverable" verdict is periodically re-tested', sawProbe,
      'no exploration attempt fired in 12 decisions');
  }

  // ----------------------------------------------------------- 5. bad data path
  console.log('\n  [5] bad data is quarantined, never retried');
  {
    const a = engine.enqueue('alert', { metric: 'cpu', value: 'not-a-number', threshold: 90 });
    const b = engine.enqueue('fetch_url', { url: 'not-a-url-at-all' });
    const c = engine.enqueue('fetch_url', { url: 'ftp://example.com/file' });
    const sa = await settle(engine, a.id);
    const sb = await settle(engine, b.id);
    const sc = await settle(engine, c.id);
    const ra = engine.records.get(a.id), rb = engine.records.get(b.id), rc = engine.records.get(c.id);
    check('schema failure is quarantined', sa === 'quarantined', sa);
    check('schema failure classified bad_data', ra.lastVerdict?.classification === 'bad_data', ra.lastVerdict?.classification);
    check('quarantined after exactly one attempt', ra.attempts === 1, String(ra.attempts));
    check('malformed URL is quarantined', sb === 'quarantined', sb);
    check('malformed URL produced a real ERR_INVALID_URL', (rb.errors.at(-1) || {}).code === 'ERR_INVALID_URL',
      JSON.stringify(rb.errors.at(-1)));
    check('unsupported scheme is quarantined as bad_data', sc === 'quarantined' && rc.lastVerdict?.classification === 'bad_data',
      `${sc}/${rc.lastVerdict?.classification}`);
    check('an incident report was written', !!ra.agent && ra.agent.report.length > 50, ra.agent ? ra.agent.reportSource : 'none');
  }

  // -------------------------------------------------------- 6. 404 is bad data
  console.log('\n  [6] a real 404 is bad data, a real 429 is transient');
  {
    const g = engine.enqueue('check_link', { url: `${M}/gone`, timeoutMs: 4000 });
    const r = engine.enqueue('check_link', { url: `${M}/ratelimit`, timeoutMs: 4000 });
    await Promise.all([settle(engine, g.id), settle(engine, r.id, 30000)]);
    const rg = engine.records.get(g.id), rr = engine.records.get(r.id);
    check('404 -> bad_data', rg.lastVerdict?.classification === 'bad_data', rg.lastVerdict?.classification);
    check('404 status captured from the real response', (rg.errors.at(-1) || {}).status === 404, JSON.stringify(rg.errors.at(-1)));
    check('429 -> transient', rr.lastVerdict?.classification === 'transient', rr.lastVerdict?.classification);
    check('429 was retried more than once', rr.attempts > 1, String(rr.attempts));
  }

  // ------------------------------------------------------------ 7. idempotency
  console.log('\n  [7] idempotency: the same unit of work never runs twice');
  {
    const key = 'invoice-9001';
    const first = engine.enqueue('check_link', { url: `${M}/ok`, timeoutMs: 4000 }, { idempotencyKey: key });
    const d1 = engine.enqueue('check_link', { url: `${M}/ok`, timeoutMs: 4000 }, { idempotencyKey: key });
    const d2 = engine.enqueue('check_link', { url: `${M}/ok`, timeoutMs: 4000 }, { idempotencyKey: key });
    await settle(engine, first.id);
    check('first submission is accepted', first.skipped === false, JSON.stringify(first));
    check('second submission is skipped', d1.skipped === true && d1.duplicateOf === first.id, JSON.stringify(d1));
    check('third submission is skipped', d2.skipped === true, JSON.stringify(d2));
    check('skipped jobs never executed', engine.completionCounts.get(d1.id) === undefined, String(engine.completionCounts.get(d1.id)));
  }

  // ------------------------------------------- 8. systemic fault + circuit breaker
  console.log('\n  [8] injected code fault -> systemic -> circuit breaker contains it');
  {
    engine.injectFault(true);
    const ids = [];
    for (let i = 0; i < 5; i++) ids.push(engine.enqueue('disk_check', {}).id);
    await Promise.all(ids.map((id) => settle(engine, id, 25000)));

    const recs = ids.map((id) => engine.records.get(id)).filter(Boolean);
    const sys = recs.find((r) => r.lastVerdict?.classification === 'systemic');
    check('TypeError classified systemic', !!sys, recs.map((r) => r.lastVerdict?.classification).join(','));
    check('a real TypeError was captured', recs.some((r) => (r.errors.at(-1) || {}).name === 'TypeError'),
      JSON.stringify(recs[0]?.errors.at(-1)));
    check('systemic jobs are not retried', recs.every((r) => r.attempts <= 1), recs.map((r) => r.attempts).join(','));

    const opened = await waitFor(() => engine.breaker.snapshot().types.find((t) => t.type === 'disk_check').state === 'open', 15000);
    check('circuit breaker opened for disk_check', opened,
      JSON.stringify(engine.breaker.snapshot().types.find((t) => t.type === 'disk_check')));
    check('other job types are still closed',
      engine.breaker.snapshot().types.filter((t) => t.type !== 'disk_check').every((t) => t.state === 'closed'),
      JSON.stringify(engine.breaker.snapshot().types));

    // The whole point: healthy work keeps flowing while one type is paused.
    const healthy = engine.enqueue('check_link', { url: `${M}/ok`, timeoutMs: 4000 });
    const hs = await settle(engine, healthy.id, 15000);
    check('healthy job types keep processing while the breaker is open', hs === 'completed', hs);

    const held = engine.enqueue('disk_check', {});
    await sleep(600);
    check('new jobs of the paused type are held, not run', statusOf(engine, held.id) === 'breaker_held', statusOf(engine, held.id));
  }

  // --------------------------------------------------- 9. breaker self-healing
  console.log('\n  [9] fix the fault -> half-open probe -> job type resumes by itself');
  {
    engine.injectFault(false);
    const closed = await waitFor(
      () => engine.breaker.snapshot().types.find((t) => t.type === 'disk_check').state === 'closed',
      20000, 200
    );
    check('breaker closed again after a successful probe', closed,
      JSON.stringify(engine.breaker.snapshot().types.find((t) => t.type === 'disk_check')));
    const drained = await waitFor(() => engine.counts().breaker_held === 0, 15000);
    check('held jobs were released and processed', drained, `held: ${engine.counts().breaker_held}`);
    check('a half-open transition is in the breaker history',
      engine.breaker.snapshot().history.some((h) => h.to === 'half_open'),
      JSON.stringify(engine.breaker.snapshot().history.slice(0, 3)));
  }

  // -------------------------------------------------- 10. thread crash recovery
  console.log('\n  [10] a worker thread is killed mid-job -> the job is recovered');
  {
    const before = engine.workers.size;
    engine.crashNextWorker();
    const ids = [];
    for (let i = 0; i < 4; i++) ids.push(engine.enqueue('check_link', { url: `${M}/ok`, timeoutMs: 4000 }).id);

    const results = await Promise.all(ids.map((id) => settle(engine, id, 30000)));
    check('every job still reached completion after the crash', results.every((r) => r === 'completed'), results.join(','));

    const recovered = ids.some((id) => engine.records.get(id).history.some((h) => /requeued/i.test(h.what)));
    check('a job was explicitly requeued by crash recovery', recovered,
      JSON.stringify(ids.map((id) => engine.records.get(id).history.map((h) => h.what))));

    const respawned = await waitFor(() => engine.workers.size >= before, 10000);
    check('the dead thread was respawned', respawned, `${engine.workers.size} of ${before}`);
    check('no job was executed twice despite the crash', engine.audit().duplicateCompletions === 0,
      JSON.stringify(engine.audit()));
  }

  // ------------------------------------------------------------ 11. job chaining
  console.log('\n  [11] a job can create another job (metrics -> alert)');
  {
    const a = engine.enqueue('alert', { metric: 'test', value: 99, threshold: 50 });
    const st = await settle(engine, a.id);
    const rec = engine.records.get(a.id);
    check('alert job completes', st === 'completed', st);
    check('alert severity computed', rec.result && rec.result.severity === 'critical', JSON.stringify(rec.result));
  }

  // --------------------------------------------------------------- 12. redaction
  console.log('\n  [12] redaction: nothing sensitive leaves the engine');
  {
    const j = engine.enqueue('fetch_url', { url: `${M}/ok?token=supersecret123456&user=alex@example.com` });
    await settle(engine, j.id);
    const shown = engine.jobs(200).find((x) => x.id === j.id);
    const asText = JSON.stringify(shown);
    check('query string is removed from displayed URL', !asText.includes('supersecret123456'), asText.slice(0, 200));
    check('email is not displayed', !asText.includes('alex@example.com'), asText.slice(0, 200));
    check('the host is still shown (needed for the learning key)', asText.includes('127.0.0.1'), asText.slice(0, 160));
  }

  // ----------------------------------------------------------- 13. report agent
  console.log('\n  [13] the report agent produces a usable incident report');
  {
    const inc = engine.incidents[0];
    check('at least one incident exists', !!inc, String(engine.incidents.length));
    if (inc) {
      check('report names the classification and action', !!inc.classification && !!inc.action, `${inc.classification}/${inc.action}`);
      check('report text is substantial', inc.report.length > 80, String(inc.report.length));
      check('report source is declared honestly', ['llm', 'template'].includes(inc.reportSource), inc.reportSource);
      check('the raw error is kept alongside the verdict', !!inc.rawError, JSON.stringify(inc.rawError));
      console.log(`        source=${inc.reportSource}  "${inc.report.slice(0, 110)}…"`);
    }
  }

  // --------------------------------------------- 13b. browser proxy observations
  console.log('\n  [13b] the browser proxy records real browsing and produces real jobs');
  {
    const http = require('http');
    const net = require('net');
    const { createBrowserProxy, isNoise } = require('../src/proxy');

    const PROXY_PORT = 8097;
    const seen = [];
    const proxy = createBrowserProxy({ port: PROXY_PORT, onObserve: (o) => seen.push(o) });
    await proxy.start();

    const viaProxy = (absoluteUrl) => new Promise((resolve, reject) => {
      const u = new URL(absoluteUrl);
      const r = http.request(
        { host: '127.0.0.1', port: PROXY_PORT, method: 'GET', path: absoluteUrl, headers: { host: u.host } },
        (res) => { res.resume(); res.on('end', () => resolve(res.statusCode)); }
      );
      r.on('error', reject);
      r.end();
    });

    const okStatus = await viaProxy(`${M}/ok`);
    check('plain HTTP is forwarded unchanged', okStatus === 200, String(okStatus));

    const goneStatus = await viaProxy(`${M}/gone`);
    check('the real status code is passed through', goneStatus === 404, String(goneStatus));

    // A host that cannot resolve must still get an answer — never a hang.
    const badStatus = await viaProxy('http://this-host-does-not-exist.invalid/');
    check('an unreachable host returns 502 rather than hanging', badStatus === 502, String(badStatus));
    check('the real DNS error was captured', seen.some((o) => o.error === 'ENOTFOUND'),
      JSON.stringify(seen.map((o) => o.error)));

    // HTTPS: a CONNECT tunnel, where only the hostname is visible.
    const tunnelled = await new Promise((resolve) => {
      const s = net.connect(PROXY_PORT, '127.0.0.1', () => {
        s.write(`CONNECT 127.0.0.1:${MOCK_PORT} HTTP/1.1\r\nHost: 127.0.0.1:${MOCK_PORT}\r\n\r\n`);
      });
      let buf = '';
      s.on('data', (c) => {
        buf += c.toString();
        if (buf.includes('\r\n\r\n')) { s.destroy(); resolve(buf.startsWith('HTTP/1.1 200')); }
      });
      s.on('error', () => resolve(false));
      setTimeout(() => { s.destroy(); resolve(false); }, 4000);
    });
    check('a CONNECT tunnel is established for HTTPS', tunnelled, String(tunnelled));

    // The tunnel is recorded when the socket closes, so give that event a moment.
    await waitFor(() => seen.some((o) => o.scheme === 'https'), 3000, 50);
    const https = seen.find((o) => o.scheme === 'https');
    check('only the hostname is recorded for an encrypted connection',
      !!https && https.path === null, JSON.stringify(https));

    check('analytics and tracker hosts are filtered out',
      isNoise('www.google-analytics.com') && isNoise('stats.g.doubleclick.net') && !isNoise('www.youtube.com'),
      'noise filter');

    // Feed it into the engine and confirm a real job is produced per host.
    const before = engine.nextId;
    engine.observeBrowsing({ scheme: 'https', host: 'example-site-one.test:443', path: null, status: 200, bytes: 2048, ms: 40 });
    engine.observeBrowsing({ scheme: 'https', host: 'example-site-one.test:443', path: null, status: 200, bytes: 900, ms: 12 });
    check('a visited host produces exactly one job, not one per request',
      engine.nextId === before + 1, `${engine.nextId - before} jobs created for two requests`);
    check('the observation is on the live feed', engine.browsing.length >= 2, String(engine.browsing.length));
    check('the feed marks https as encrypted', engine.browsing[0].encrypted === true, JSON.stringify(engine.browsing[0]));

    await proxy.stop();
    check('the proxy stops cleanly', true);
  }

  // ------------------------------- 13b-ii. works on a campus proxy AND a hotspot
  console.log('\n  [13b-ii] falls back to an upstream proxy when a direct connection fails');
  {
    const http = require('http');
    const { createBrowserProxy, parseUpstream } = require('../src/proxy');

    // Loop prevention: once the browser points at us, the OS proxy setting IS us.
    check('an upstream pointing at this machine is refused', parseUpstream('http://127.0.0.1:8080') === null, 'loop guard');
    check('localhost is refused as an upstream', parseUpstream('localhost:3128') === null, 'loop guard');
    check('a real upstream address is accepted',
      (parseUpstream('http://campus-proxy.example:3128') || {}).port === 3128, 'parse');

    // A stand-in for a campus proxy: it answers absolute-URL requests.
    let upstreamHits = 0;
    const fakeUpstream = http.createServer((req, res) => {
      upstreamHits++;
      res.writeHead(200, { 'content-type': 'text/html' });
      res.end('<html><head><title>served by the upstream proxy</title></head><body>ok</body></html>');
    });
    await new Promise((r) => fakeUpstream.listen(8098, r));

    const PORT2 = 8099;
    const seen2 = [];
    const routeChanges = [];
    const proxy2 = createBrowserProxy({
      port: PORT2,
      upstream: 'http://127.0.0.2:8098',          // not local-loopback-blocked, reachable here
      onObserve: (o) => seen2.push(o),
      onRouteChange: (mode) => routeChanges.push(mode)
    });
    await proxy2.start();

    const viaProxy2 = (absoluteUrl) => new Promise((resolve, reject) => {
      const u = new URL(absoluteUrl);
      const r = http.request(
        { host: '127.0.0.1', port: PORT2, method: 'GET', path: absoluteUrl, headers: { host: u.host } },
        (res) => { let d = ''; res.on('data', (c) => { d += c; }); res.on('end', () => resolve({ status: res.statusCode, body: d })); }
      );
      r.on('error', reject);
      r.end();
    });

    // This host cannot resolve, so the direct attempt must fail and the upstream must serve it.
    const fellBack = await viaProxy2('http://cannot-resolve-this-host.invalid/page');
    check('a request that fails directly is served by the upstream proxy',
      fellBack.status === 200 && /upstream proxy/.test(fellBack.body), JSON.stringify(fellBack).slice(0, 120));
    check('the upstream proxy actually received it', upstreamHits > 0, String(upstreamHits));
    check('the observation records which route was used',
      seen2.some((o) => o.route === 'upstream'), JSON.stringify(seen2.map((o) => o.route)));
    check('one failure alone does NOT reroute everything through the upstream',
      !routeChanges.includes('upstream'), JSON.stringify(routeChanges));

    // A host that IS reachable directly must still go direct.
    const before = upstreamHits;
    const direct = await viaProxy2(`${M}/ok`);
    check('a reachable host still goes direct', direct.status === 200 && upstreamHits === before,
      `status ${direct.status}, upstream hits ${upstreamHits - before}`);

    // Repeated direct failures DO mean the network is closed: then it switches.
    for (let i = 0; i < 3; i++) await viaProxy2(`http://also-cannot-resolve-${i}.invalid/`);
    check('after repeated direct failures it prefers the upstream route',
      proxy2.status().route === 'upstream', JSON.stringify(proxy2.status()));

    const st = proxy2.status();
    check('status reports both routes', st.routed.direct > 0 && st.routed.upstream > 0, JSON.stringify(st.routed));

    await proxy2.stop();
    await new Promise((r) => fakeUpstream.close(r));
  }

  // ------------------- 13b-iii. the route out survives the browser being switched over
  console.log('\n  [13b-iii] the way out is remembered, so no manual setup is ever needed');
  {
    const { createBrowserProxy, rememberUpstream, recallUpstream } = require('../src/proxy');
    const dir = path.join(TMP, 'proxy-state');

    // First run: the machine's proxy setting is still the institution's, so it is seen.
    rememberUpstream(dir, { label: '172.31.2.3:8080' });
    const back = recallUpstream(dir);
    check('a detected upstream is written down', !!back && back.port === 8080, JSON.stringify(back));
    check('and read back as a usable address', back.host === '172.31.2.3', JSON.stringify(back));

    // Second run: the browser now points at us, so detection finds only "127.0.0.1"
    // and refuses it. Without memory there would be no route out at all.
    const p3 = createBrowserProxy({ port: 8096, stateDir: dir, upstream: null });
    await p3.start();
    const found = await p3.discoverUpstream();
    check('after the browser is switched over, the earlier route is still known',
      !!found && found.label === '172.31.2.3:8080', JSON.stringify(found));
    check('and it is reported as remembered rather than detected',
      /remember/i.test(p3.state.upstreamSource || ''), String(p3.state.upstreamSource));
    await p3.stop();

    // An explicitly configured upstream must win over anything remembered.
    const p4 = createBrowserProxy({ port: 8095, stateDir: dir, upstream: 'http://10.0.0.9:3128' });
    await p4.start();
    const forced = await p4.discoverUpstream();
    check('an explicitly configured upstream takes priority', forced.label === '10.0.0.9:3128', JSON.stringify(forced));
    await p4.stop();
  }

  // ------------------------- 13b-iv. "is it up" must not mean "does it serve a page"
  console.log('\n  [13b-iv] a reachability check accepts any answer; a page check does not');
  {
    // A 404 is a real answer from a real server. For a host the browser just visited,
    // that proves it is up — API subdomains legitimately have nothing at their root.
    const reach = engine.enqueue('check_link', { url: `${M}/gone`, timeoutMs: 4000, expectOk: false });
    const strict = engine.enqueue('check_link', { url: `${M}/gone`, timeoutMs: 4000 });
    const sr = await settle(engine, reach.id);
    const ss = await settle(engine, strict.id);
    const rr = engine.records.get(reach.id);

    check('a 404 counts as reachable when only reachability matters', sr === 'completed', sr);
    check('and the real status is still recorded', rr.result && rr.result.status === 404, JSON.stringify(rr.result));
    check('it reports that no page was served', rr.result && rr.result.servedPage === false, JSON.stringify(rr.result));
    check('the same 404 still fails a strict page check', ss === 'quarantined', ss);

    // A connection failure is a genuine outage in BOTH modes.
    const down = engine.enqueue('check_link', { url: 'http://127.0.0.1:45999/', timeoutMs: 1500, expectOk: false });
    const ds = await settle(engine, down.id, 20000);
    check('an unreachable host still fails in reachability mode', ds === 'dead_letter', ds);
    check('with the real connection error', (engine.records.get(down.id).errors.at(-1) || {}).code === 'ECONNREFUSED',
      JSON.stringify(engine.records.get(down.id).errors.at(-1)));

    // Browsing-generated checks must use reachability mode.
    const before = engine.nextId;
    engine.observeBrowsing({ scheme: 'https', host: 'api-subdomain.test:443', path: null, status: 200, bytes: 100, ms: 5 });
    const generated = engine.records.get(before);
    check('checks generated from browsing ask only for reachability',
      generated && generated.rawPayload && generated.rawPayload.expectOk === false,
      JSON.stringify(generated && generated.rawPayload));
  }

  // ------------------------------------------------- 13c. machine readings panel
  console.log('\n  [13c] the dashboard gets real readings from this machine');
  {
    const ok = await waitFor(() => engine.system.metrics && engine.system.processes && engine.system.disk, 40000, 500);
    check('metrics, processes and disk readings all captured', ok,
      JSON.stringify({ m: !!engine.system.metrics, p: !!engine.system.processes, d: !!engine.system.disk }));
    if (ok) {
      check('CPU percentage is a real number', typeof engine.system.metrics.cpuBusyPct === 'number', String(engine.system.metrics.cpuBusyPct));
      check('a real process list was captured', engine.system.processes.processCount > 0, String(engine.system.processes.processCount));
      check('top processes are named', Array.isArray(engine.system.processes.top) && engine.system.processes.top.length > 0,
        JSON.stringify(engine.system.processes.top && engine.system.processes.top[0]));
    }
  }

  // -------------------------------------------------------------- 14. final audit
  console.log('\n  [14] overall correctness audit');
  {
    const a = engine.audit();
    check('no duplicate completions anywhere in this run', a.duplicateCompletions === 0, JSON.stringify(a.offenders));
    check('atomic claims were actually exercised', a.claimsWon > 40, String(a.claimsWon));
    console.log(`        claims won ${a.claimsWon}, lost to a peer thread ${a.claimsLostToPeer}, stale misses ${a.claimsMissed}`);
    console.log(`        verdict: ${a.verdict}`);
  }

  await engine.stop();
  mock.kill();
  await fsp.rm(TMP, { recursive: true, force: true }).catch(() => {});

  console.log(`\n  ${pass} passed, ${fail} failed\n`);
  process.exit(fail === 0 ? 0 : 1);
}

main().catch((e) => { console.error(e); process.exit(1); });
