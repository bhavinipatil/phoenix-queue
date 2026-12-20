'use strict';
/**
 * http.test.js — the HTTP API and its security rules, over real sockets.
 */

const http = require('http');
const { check, section, waitFor, tmpDir } = require('./harness');
const security = require('../src/security');
const { buildServer } = require('../src/server');
const { BackpressureError } = require('../src/queue/engine');

module.exports = async function httpTests() {
  section('exposure rules');
  {
    const ex = security.resolveExposure({});
    check('by default the judge listens on 127.0.0.1 only', ex.host === '127.0.0.1' && !ex.exposed);
    let threw = '';
    try { security.resolveExposure({ HOST: '0.0.0.0' }); } catch (e) { threw = e.message; }
    check('exposing it to the network without OPERATOR_TOKEN refuses to start', /OPERATOR_TOKEN must be set/.test(threw), threw);
    const ok = security.resolveExposure({ HOST: '0.0.0.0', OPERATOR_TOKEN: 'long-secret' });
    check('with a token it is allowed (explicit opt-in)', ok.exposed && ok.operatorToken === 'long-secret');
    check('a generated token is long and random', security.newToken().length >= 40 && security.newToken() !== security.newToken());
  }

  section('the API over HTTP');
  const dataDir = tmpDir('http');
  const svc = buildServer({ port: 0, dataDir, env: { DATA_DIR: dataDir, WAL: '0', SUBMIT_RATE_LIMIT: '1000' }, engineOptions: { workerCount: 2 } });
  const addr = await svc.listen();
  await svc.engine.whenReady();
  const D = `http://127.0.0.1:${addr.port}`;
  const TOKEN = svc.exposure.operatorToken;
  const post = (p, body = {}, headers = {}) => fetch(D + p, { method: 'POST', headers: { 'content-type': 'application/json', ...headers }, body: JSON.stringify(body) });
  const get = async (p) => { const r = await fetch(D + p); return { status: r.status, body: await r.json().catch(() => null), headers: r.headers }; };
  const raw = (opts) => new Promise((resolve) => {
    const req = http.request({ host: '127.0.0.1', port: addr.port, ...opts }, (res) => { let b = ''; res.on('data', (c) => { b += c; }); res.on('end', () => resolve({ status: res.statusCode, body: b })); });
    req.on('error', (err) => resolve({ status: 0, body: err.code }));
    req.end();
  });
  try {
    check('the server is bound to 127.0.0.1', addr.address === '127.0.0.1', addr.address);
    const probs = await get('/api/problems');
    check('GET /api/problems lists the problems without test data', probs.status === 200 && probs.body.length === 6 && !JSON.stringify(probs.body).includes('.in"'));
    check('GET /api/problems/:id returns the statement; an unknown id is 404', (await get('/api/problems/lis')).body.statement.includes('Increasing') && (await get('/api/problems/nope')).status === 404);
    const langs = await get('/api/languages');
    check('GET /api/languages says which languages this machine can judge', langs.body.length === 3 && langs.body.every((l) => typeof l.available === 'boolean'));

    const code = 'a, b = map(int, input().split())\nprint(a + b)\n';
    const r1 = await post('/api/submissions', { problem: 'sum-of-two', language: 'python', code, author: 'Ravi' });
    const b1 = await r1.json();
    check('POST /api/submissions answers 202 Accepted with an id, at once', r1.status === 202 && b1.id === 1 && b1.status === 'queued', JSON.stringify(b1));
    await waitFor(async () => (await get(`/api/submissions/${b1.id}`)).body.status === 'judged', 20000, 50);
    const s1 = (await get(`/api/submissions/${b1.id}`)).body;
    check('GET /api/submissions/:id shows the verdict and the code', s1.result.verdict === 'AC' && s1.code === code);
    const list = await get('/api/submissions?limit=10');
    check('GET /api/submissions lists summaries, newest first', list.body[0].id === b1.id && list.body[0].verdict === 'AC' && !('code' in list.body[0]));
    check('a bad request is a 400 with a reason: unknown problem / language / empty code / bad priority',
      (await post('/api/submissions', { problem: 'x', language: 'python', code, author: 'a' })).status === 400 &&
      (await post('/api/submissions', { problem: 'sum-of-two', language: 'cobol', code, author: 'a' })).status === 400 &&
      (await post('/api/submissions', { problem: 'sum-of-two', language: 'python', code: ' ', author: 'a' })).status === 400 &&
      (await post('/api/submissions', { problem: 'sum-of-two', language: 'python', code, author: 'a', priority: 42 })).status === 400);
    check('an unknown submission is 404', (await get('/api/submissions/999')).status === 404 && (await get('/api/submissions/abc')).status === 404);

    // ---- security: operator actions need the token ----
    const r403 = await post('/api/admin/reset');
    const rWrong = await post('/api/admin/reset', {}, { 'x-operator-token': 'guess' });
    check('operator actions without the token (or with a wrong one) are refused', r403.status === 403 && rWrong.status === 403);
    const rc = await post('/api/admin/crash-worker');
    const rf = await post('/api/admin/fault');
    check('so no worker was armed to crash and no fault was injected', rc.status === 403 && rf.status === 403 && !svc.engine.stats().faultInjected);
    const form = await fetch(D + '/api/admin/crash-worker', { method: 'POST', headers: { 'content-type': 'text/plain' }, body: 'x' });
    check('a cross-site form post (cannot add the header) is refused', form.status === 403);
    const page = await (await fetch(D + '/')).text();
    check('the page opened on this machine carries the token', page.includes(`<meta name="operator-token" content="${TOKEN}">`));
    const rebind = await raw({ path: '/api/stats', headers: { host: 'evil.example:3000' } });
    const rebindPage = await raw({ path: '/', headers: { host: 'evil.example' } });
    check('DNS rebinding (a foreign Host header) is refused, and the token is not served to it', rebind.status === 403 && rebindPage.status === 403 && !rebindPage.body.includes(TOKEN));
    const guard = security.createGuard({ exposed: true, operatorToken: 'abc' });
    const fake = (p, method, headers = {}, query = {}) => {
      const out = { code: null, nexted: false };
      const req = { method, path: p, headers: { host: '192.168.1.5:3000', ...headers }, query, socket: { remoteAddress: '192.168.1.20' }, get: (h) => headers[h.toLowerCase()] };
      guard(req, { status(c) { out.code = c; return this; }, json() { return this; } }, () => { out.nexted = true; });
      return out;
    };
    check('another machine cannot read submissions without the token', fake('/api/submissions', 'GET').code === 401);
    check('another machine with the token is let through', fake('/api/admin/reset', 'POST', { 'x-operator-token': 'abc' }).nexted);
    check('the live stream accepts the token in the URL; nothing else does', fake('/api/stream', 'GET', {}, { token: 'abc' }).nexted && fake('/api/admin/reset', 'POST', {}, { token: 'abc' }).code === 401);

    // ---- operator actions with the token ----
    const okReset = await post('/api/admin/reset', {}, { 'x-operator-token': TOKEN });
    check('with the token, operator actions work', okReset.status === 200);
    const rush = await (await post('/api/admin/rush', { count: 12 }, { 'x-operator-token': TOKEN })).json();
    check('contest rush submits that many sample programs at once', rush.accepted === 12, JSON.stringify(rush));
    const one = await (await post('/api/admin/rush', { count: 10, problem: 'max-subarray' }, { 'x-operator-token': TOKEN })).json();
    check('a rush can target ONE problem, as in the last minutes of a contest', one.accepted === 10 && one.problem === 'max-subarray', JSON.stringify(one));
    check('a rush on an unknown problem is refused', (await post('/api/admin/rush', { count: 5, problem: 'nope' }, { 'x-operator-token': TOKEN })).status === 400);
    await waitFor(async () => (await get('/api/submissions?limit=100')).body.every((s) => s.status === 'judged'), 90000, 100);
    const after = (await get('/api/submissions?limit=100')).body;
    check('and every one of them is judged', after.every((s) => s.status === 'judged'));
    const targeted = after.slice(0, 10);
    check('the targeted rush went to that problem only, and is marked as simulated students', targeted.every((s) => s.problem === 'max-subarray' && s.simulated));
    check('simulated students share sample code on purpose, so they are not copy-checked', after.filter((s) => s.simulated).every((s) => s.copyStatus === null));

    // ---- live stream ----
    const sse = await new Promise((resolve) => {
      const req = http.get({ host: '127.0.0.1', port: addr.port, path: '/api/stream' }, (res) => {
        let buf = '';
        res.on('data', (c) => { buf += c; if (buf.includes('event: update')) { req.destroy(); resolve({ type: res.headers['content-type'], buf }); } });
      });
      setTimeout(() => { req.destroy(); resolve({ buf: 'timeout' }); }, 5000);
    });
    check('the live stream pushes updates (Server-Sent Events)', /text\/event-stream/.test(sse.type || '') && /event: update/.test(sse.buf));
    check('health and stats endpoints answer', (await get('/api/health')).body.ok === true && (await get('/api/stats')).body.audit.duplicateCompletions === 0);
  } finally {
    await svc.close();
  }

  section('the API under overload');
  {
    const dir = tmpDir('http-busy');
    const busy = buildServer({ port: 0, dataDir: dir, env: { DATA_DIR: dir, WAL: '0', SUBMIT_RATE_LIMIT: '1000', ARENA_SLOTS: '10' }, engineOptions: { workerCount: 1 } });
    // never started: nothing drains, so the queue fills up
    const a = await new Promise((resolve) => { const s = busy.app.listen(0, '127.0.0.1', () => resolve(s)); });
    const B = `http://127.0.0.1:${a.address().port}`;
    let last;
    for (let i = 0; i < 9; i++) last = await fetch(B + '/api/submissions', { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ problem: 'sum-of-two', language: 'python', code: 'print(1)', author: `s${i}` }) });
    const body = await last.json();
    check('when the queue is too full the API answers 429 with Retry-After', last.status === 429 && Number(last.headers.get('retry-after')) >= 1 && body.retryAfterSeconds === Number(last.headers.get('retry-after')), `${last.status} ${JSON.stringify(body)}`);
    check('and a refused submission leaves nothing behind in the store', busy.store.counts().total === 8, String(busy.store.counts().total));
    let typed = null;
    try { busy.judge.submit({ problem: 'sum-of-two', language: 'python', code: 'print(1)', author: 'z' }); } catch (e) { typed = e; }
    check('inside the service the refusal is a BackpressureError (so callers can tell "busy" from "broken")', typed instanceof BackpressureError);
    await new Promise((r) => a.close(r));
    await busy.engine.stop();
  }
  {
    const dir = tmpDir('http-rate');
    const rl = buildServer({ port: 0, dataDir: dir, env: { DATA_DIR: dir, WAL: '0', SUBMIT_RATE_LIMIT: '3' }, engineOptions: { workerCount: 1 } });
    const a = await new Promise((resolve) => { const s = rl.app.listen(0, '127.0.0.1', () => resolve(s)); });
    const B = `http://127.0.0.1:${a.address().port}`;
    const codes = [];
    for (let i = 0; i < 5; i++) codes.push((await fetch(B + '/api/submissions', { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ problem: 'sum-of-two', language: 'python', code: 'print(1)', author: 'spam' }) })).status);
    check('one client flooding submissions is rate-limited (429) after the limit', codes.slice(0, 3).every((c) => c === 202) && codes.slice(3).every((c) => c === 429), codes.join(','));
    await new Promise((r) => a.close(r));
    await rl.engine.stop();
    let t = 1000;
    const lim = security.createRateLimiter({ limit: 2, windowMs: 1000, now: () => t });
    const hit = (ip) => { let code = 200; lim.middleware({ socket: { remoteAddress: ip } }, { set() {}, status(c) { code = c; return this; }, json() { return this; } }, () => {}); return code; };
    hit('10.0.0.1'); hit('10.0.0.2'); hit('10.0.0.3');
    t += 1500;
    check('rate-limit buckets of finished windows are swept, so memory cannot grow forever', lim.sweep() === 3 && lim.buckets.size === 0);
  }
};
