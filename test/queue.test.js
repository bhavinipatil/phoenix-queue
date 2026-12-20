'use strict';
/**
 * queue.test.js — the job queue engine on its own (src/queue), with a test registry.
 *
 * Every block builds its own small engine with settings chosen to make one behaviour
 * happen quickly and on purpose (a 1.5 s visibility timeout, a 20-slot arena, ...).
 */

const fs = require('fs');
const path = require('path');
const { spawn } = require('child_process');
const readline = require('readline');

const { check, section, sleep, waitFor, tmpDir } = require('./harness');
const { Engine, safeJobTimeout, BackpressureError, ShuttingDownError, PersistError } = require('../src/queue/engine');
const SH = require('../src/queue/shared');
const { S, base, F_STATUS, F_CLAIMED_AT, tryClaim, claimScore } = SH;
const { CircuitBreaker, OPEN, HALF_OPEN, CLOSED } = require('../src/queue/breaker');
const { LearnedPolicy } = require('../src/queue/policy');
const { classify } = require('../src/queue/classify');
const { WriteAheadLog, replay } = require('../src/queue/wal');

const ROOT = path.join(__dirname, '..');
const REG = path.join(__dirname, 'fixtures', 'test-registry.js');
const CRASH_CHILD = path.join(__dirname, 'fixtures', 'crash-child.js');

const kids = new Set();
process.on('exit', () => { for (const k of kids) { try { k.kill('SIGKILL'); } catch { /* gone */ } } });

const mk = (opts = {}) => new Engine({ registry: REG, dataDir: tmpDir('engine'), ...opts });
const TERMINAL = ['completed', 'dead_letter', 'quarantined', 'skipped_dup'];
const settle = async (e, id, ms = 15000) => { await waitFor(() => TERMINAL.includes(e.statusOf(id)), ms, 20); return e.statusOf(id); };
const rawStatus = (e, id) => { const r = e.records.get(id); return r && r.slot !== null ? Atomics.load(e.v.slots, base(r.slot) + F_STATUS) : null; };
const lines = (file) => fs.readFileSync(file, 'utf8').split('\n').filter(Boolean);
const freshWal = (name) => path.join(tmpDir(name), 'jobs.wal');

module.exports = async function queueTests() {
  // ===================================================================== basics
  section('engine basics: generic registry, job lifecycle');
  {
    let err = '';
    try { new Engine({}); } catch (x) { err = x.message; }
    check('the engine refuses to start without a job registry', /opts\.registry/.test(err), err);
    let dup = '';
    try { SH.buildTypeTable([{ name: 'a' }, { name: 'a' }]); } catch (x) { dup = x.message; }
    check('job type names must be unique', /unique/.test(dup), dup);

    const e = mk({ workerCount: 2 });
    e.start(); await e.whenReady();
    const { id } = e.enqueue('quick', { n: 7 });
    const st = await settle(e, id);
    const rec = e.records.get(id);
    check('a job completes and its result comes back from the worker thread', st === 'completed' && rec.result && rec.result.n === 7, JSON.stringify(rec.result));
    check('the worker and OS thread that ran it are recorded', !!rec.workerId && !!rec.threadId);
    let unknown = '';
    try { e.enqueue('nope', {}); } catch (x) { unknown = x.message; }
    check('an unknown job type is refused', /unknown job type/.test(unknown), unknown);
    let finished = null;
    e.once('finished', (r) => { finished = r; });
    const j2 = e.enqueue('quick', {}).id;
    await settle(e, j2);
    check('the engine announces every finished job (the application hooks into this)', finished && finished.id === j2 && finished.status === 'completed');
    await e.stop();
  }

  // ============================================================ claiming & fencing
  section('a job can never run past the visibility timeout, and a late result is fenced off');
  {
    const d = safeJobTimeout(12000);
    check('default job run limit is below the visibility timeout', d.jobTimeoutMs === 9000, JSON.stringify(d));
    const c = safeJobTimeout(12000, 60000);
    check('a configured limit that is too long is cut down to fit', c.jobTimeoutMs === 9000 && c.capped, JSON.stringify(c));
    check('a short visibility timeout keeps a margin too', safeJobTimeout(1500).jobTimeoutMs === 1000);
  }
  {
    const e = mk({ workerCount: 2, ioConcurrency: 2, visibilityTimeoutMs: 3000 });
    e.start(); await e.whenReady();
    const { id } = e.enqueue('io', { hang: true });
    const t0 = Date.now();
    await waitFor(() => e.records.get(id).errors.length >= 1, 8000, 20);
    const first = e.records.get(id).errors[0] || {};
    check('a job that never finishes is stopped at its run limit', first.code === 'ETIMEDOUT' && Date.now() - t0 < 3000, `${first.code} after ${Date.now() - t0}ms`);
    check('so it is never requeued by the visibility timeout', e.audit().visibilityRequeues === 0);
    await e.stop();
  }
  process.env.PHOENIX_TEST_HOOKS = '1';
  {
    // A FROZEN thread (a deliberate busy loop; in real life a long GC pause or
    // blocking code) cannot be stopped by the run limit. The job is requeued and done
    // by another thread; the frozen thread's late result must then be refused.
    const e = mk({ workerCount: 2, ioConcurrency: 1, visibilityTimeoutMs: 1500, sweepIntervalMs: 250 });
    e.start(); await e.whenReady();
    const { id } = e.enqueue('slow', { __testStallMs: 3000 });
    const st = await settle(e, id, 10000);
    await waitFor(() => e.audit().lateResultsRejected >= 1, 6000, 25);
    const a = e.audit();
    const hist = e.records.get(id).history.map((h) => h.what);
    check('the frozen job was requeued by the visibility timeout', a.visibilityRequeues >= 1, String(a.visibilityRequeues));
    check('another thread completed it (attempt 2)', st === 'completed' && hist.some((h) => /on attempt 2/.test(h)), hist.join(' | '));
    check('the frozen thread\'s late result was rejected by fencing', a.lateResultsRejected >= 1);
    check('exactly one result was accepted (no duplicate completion)', a.duplicateCompletions === 0 && e.completionCounts.get(id) === 1, JSON.stringify(a));
    await e.stop();
  }
  delete process.env.PHOENIX_TEST_HOOKS;
  {
    // Fencing step by step, with no threads involved: the test plays the worker.
    const e = mk({ workerCount: 1 });
    const { id } = e.enqueue('quick', {});
    const slot = e.records.get(id).slot;
    const c1 = tryClaim(e.v, slot, 7, 0);
    const msg = (token, jobId = id) => ({ t: 'done', slot, jobId, token, type: 'quick', workerId: 7, threadId: 1, attempts: 1, result: { ok: 1 }, elapsedMs: 1 });
    e._onWorkerMessage(msg(c1.token + 1));
    check('a result with the wrong claim token is rejected', e.statusOf(id) === 'processing' && e.audit().lateResultsRejected === 1);
    e._onWorkerMessage(msg(c1.token));
    check('the result with the current token is accepted', e.statusOf(id) === 'completed');
    e._onWorkerMessage(msg(c1.token));
    check('the same result arriving twice is not accepted twice', e.completionCounts.get(id) === 1 && e.audit().lateResultsRejected === 2);
    const n = e.enqueue('quick', {});
    check('the freed slot is reused by the next job', e.records.get(n.id).slot === slot);
    e._onWorkerMessage(msg(c1.token));
    check('a stale result for the OLD job cannot complete the NEW job in that slot', e.statusOf(n.id) === 'pending', e.statusOf(n.id));
    const c2 = tryClaim(e.v, slot, 7, 0);
    e._onWorkerMessage({ t: 'fail', slot, jobId: n.id, token: c2.token - 1, type: 'quick', workerId: 7, attempts: 1, err: { name: 'Error', code: 'ECONNRESET' } });
    check('a stale failure report is fenced too', e.statusOf(n.id) === 'processing' && e.records.get(n.id).errors.length === 0);
    await e.stop();
  }
  {
    // The sweep must never time out a half-written claim.
    const e = mk({ workerCount: 1, visibilityTimeoutMs: 2000 });
    e.epoch = Date.now() - 60000;
    const { id } = e.enqueue('quick', {});
    const slot = e.records.get(id).slot;
    Atomics.compareExchange(e.v.slots, base(slot) + F_STATUS, S.PENDING, S.CLAIMING);
    Atomics.store(e.v.slots, base(slot) + F_CLAIMED_AT, 0);
    e._tick();
    check('a claim in progress is not mistaken for a timed-out job', rawStatus(e, id) === S.CLAIMING && e.audit().visibilityRequeues === 0);
    e._tick();
    check('a claim stuck for two sweeps (thread died mid-claim) is recovered', rawStatus(e, id) === S.PENDING);
    const c = tryClaim(e.v, slot, 3, 0);
    e._tick();
    check('a really expired claim IS requeued', c.won && rawStatus(e, id) === S.PENDING && e.audit().visibilityRequeues === 1);
    await e.stop();
  }
  {
    // Crash recovery fast path: the visibility timeout is a full minute here, so only
    // the thread-exit path can bring the jobs back quickly.
    const e = mk({ workerCount: 2, ioConcurrency: 1, visibilityTimeoutMs: 60000 });
    e.start(); await e.whenReady();
    const before = e.workers.size;
    e.crashNextWorker();
    const ids = [0, 1, 2, 3].map(() => e.enqueue('io', { ms: 20 }).id);
    const t0 = Date.now();
    const all = await waitFor(() => ids.every((i) => e.statusOf(i) === 'completed'), 10000, 25);
    check('jobs held by a killed thread are requeued at once, not after the timeout', all && Date.now() - t0 < 8000, `${Date.now() - t0}ms`);
    check('the crash requeue was counted and is in the job history', e.audit().crashRequeues >= 1 &&
      ids.some((i) => e.records.get(i).history.some((h) => /requeued immediately/.test(h.what))));
    await waitFor(() => e.workers.size === before, 5000, 25);
    check('the dead thread was replaced', e.workers.size === before, `${e.workers.size}/${before}`);
    check('no job ran twice despite the crash', e.audit().duplicateCompletions === 0);
    await e.stop();
  }

  // ================================================================ priority
  section('priority is honoured, and low priority cannot starve');
  check('higher priority scores higher when both are fresh', claimScore(9, 0, 5000) > claimScore(0, 0, 5000));
  check('a low-priority job that waited 50 s outranks a fresh priority-9 job', claimScore(0, 50000, 5000) > claimScore(9, 0, 5000));
  check('priority is clamped to 0..9', SH.clampPriority(42) === 9 && SH.clampPriority(-3) === 0 && SH.clampPriority('x') === 0);
  process.env.PHOENIX_TEST_HOOKS = '1';
  {
    const e = mk({ workerCount: 1, ioConcurrency: 1 });
    e.start(); await e.whenReady();
    const order = [];
    e.on('finished', (r) => { if (r.type === 'quick') order.push(r.id); });
    const blocker = e.enqueue('slow', { __testStallMs: 500 }).id;
    await waitFor(() => e.statusOf(blocker) === 'processing', 3000, 5);
    const lows = [0, 1, 2, 3, 4].map(() => e.enqueue('quick', {}, { priority: 0 }).id);
    const high = e.enqueue('quick', {}, { priority: 9 }).id;
    await waitFor(() => [...lows, high].every((i) => e.statusOf(i) === 'completed'), 8000, 20);
    check('a priority-9 job submitted LAST runs before five earlier priority-0 jobs', lows.every((l) => order.indexOf(high) < order.indexOf(l)), JSON.stringify(order));
    check('equal-priority jobs keep first-in-first-out order', lows.every((l, i) => i === 0 || order.indexOf(lows[i - 1]) < order.indexOf(l)), JSON.stringify(order));
    await e.stop();
  }
  async function starvationRun(agingMs) {
    const e = mk({ workerCount: 1, ioConcurrency: 1, agingMs });
    e.start(); await e.whenReady();
    const blocker = e.enqueue('slow', { __testStallMs: 200 }).id;
    await waitFor(() => e.statusOf(blocker) === 'processing', 3000, 5);
    const low = e.enqueue('quick', {}, { priority: 0 }).id;
    const t0 = Date.now();
    let lowDoneAt = null;
    const producer = setInterval(() => {
      try { e.enqueue('slow', { __testStallMs: 60 }, { priority: 9 }); } catch { /* full */ }
      if (lowDoneAt === null && e.statusOf(low) === 'completed') lowDoneAt = Date.now() - t0;
    }, 30);
    await sleep(3500);
    clearInterval(producer);
    if (lowDoneAt === null && e.statusOf(low) === 'completed') lowDoneAt = Date.now() - t0;
    await e.stop();
    return lowDoneAt;
  }
  {
    const withAging = await starvationRun(100);
    check('with aging, a priority-0 job gets through a never-ending stream of priority-9 jobs', withAging !== null && withAging < 3500, `done after ${withAging}ms`);
    const noAging = await starvationRun(1e12);
    check('control: with aging switched off, the same job is starved for the whole run', noAging === null, `done after ${noAging}ms`);
  }
  delete process.env.PHOENIX_TEST_HOOKS;

  // ================================================================ slots
  section('finished job slots are reused, so the arena never fills up');
  {
    const e = mk({ workerCount: 2, ioConcurrency: 4, arenaSlots: 20 });
    e.start(); await e.whenReady();
    const ids = [];
    const until = Date.now() + 20000;
    while (ids.length < 300 && Date.now() < until) {
      try { ids.push(e.enqueue('quick', { n: ids.length }).id); } catch (err) {
        if (err instanceof BackpressureError || /arena full/.test(err.message)) await sleep(5); else throw err;
      }
    }
    await waitFor(() => e.counts().completed === ids.length, 20000, 25);
    check('300 jobs ran through a 20-slot arena', ids.length === 300 && e.counts().completed === 300, JSON.stringify(e.counts()));
    check('the arena never grew past 20 slots, and every slot is free afterwards', e.highWater <= 20 && e.activeJobs() === 0);
    check('no job was completed twice across slot reuse', e.audit().duplicateCompletions === 0 && e.audit().jobsCompleted === 300);
    check('job ids keep increasing even though slots repeat', new Set(ids).size === 300 && ids[299] === ids[0] + 299);
    await e.stop();
  }
  {
    const e = mk({ workerCount: 1, arenaSlots: 3, backpressure: false });
    for (let i = 0; i < 3; i++) e.enqueue('quick', {});
    const before = e.nextId;
    let msg = '';
    try { e.enqueue('quick', {}); } catch (err) { msg = err.message; }
    check('when every slot holds an ACTIVE job, enqueue says so clearly', /arena full: all 3 slots hold active jobs/.test(msg), msg);
    check('a refused enqueue does not use up a job id', e.nextId === before);
    const f = mk({ workerCount: 1, arenaSlots: 3 });
    let big = '';
    try { f.enqueue('quick', { text: 'x'.repeat(600) }); } catch (err) { big = err.message; }
    check('an oversized payload is refused before it takes a slot', /payload too large/.test(big) && f.activeJobs() === 0 && f.nextId === 0);
    f.enqueue('quick', {}, { idempotencyKey: 'k' });
    f.enqueue('quick', {}, { idempotencyKey: 'k' });
    check('a skipped duplicate does not take a slot', f.activeJobs() === 1 && f.counts().skipped_dup === 1);
    await e.stop(); await f.stop();
  }
  {
    const e = mk({ workerCount: 1, idempotencyTtlMs: 60 });
    const a = e.enqueue('quick', {}, { idempotencyKey: 'once' });
    const b = e.enqueue('quick', {}, { idempotencyKey: 'once' });
    await sleep(90);
    const c = e.enqueue('quick', {}, { idempotencyKey: 'once' });
    check('idempotency keys block duplicates inside their window', !a.skipped && b.skipped && b.duplicateOf === a.id);
    check('and expire after it, so the key map cannot grow forever', !c.skipped);
    e.idempotency.set('old', { jobId: 1, at: Date.now() - 1000 });
    check('the periodic sweep removes expired keys', e._sweepMaps().keys >= 1 && !e.idempotency.has('old'));
    await e.stop();
  }

  // ======================================================== failures & learning
  section('failures: transient ones are retried, bad data is quarantined, the policy learns');
  {
    const e = mk({ workerCount: 2, ioConcurrency: 2 });
    e.start(); await e.whenReady();
    const flaky = e.enqueue('io', { failTimes: 2, code: 'ECONNRESET', host: 'flaky.test' }).id;
    const bad = e.enqueue('quick', { bad: true }).id;
    const http404 = e.enqueue('io', { forever: true, status: 404, host: 'gone.test' }).id;
    const http429 = e.enqueue('io', { failTimes: 1, status: 429, host: 'busy.test' }).id;
    const [sf, sb, s4, s9] = await Promise.all([settle(e, flaky, 30000), settle(e, bad), settle(e, http404), settle(e, http429, 30000)]);
    const rf = e.records.get(flaky);
    check('a temporary failure (ECONNRESET) is retried and then succeeds', sf === 'completed' && rf.attempts === 3, `${sf}, ${rf.attempts} attempts`);
    check('it was classified transient from its real error code', rf.lastVerdict && rf.lastVerdict.classification === 'transient');
    check('the policy recorded the recovery', Object.values(e.policy.stats).some((s) => s.recovered > 0));
    check('bad data is quarantined after exactly one attempt', sb === 'quarantined' && e.records.get(bad).attempts === 1, `${sb}`);
    check('an HTTP 404 is bad data (retrying sends the same wrong request)', s4 === 'quarantined' && e.records.get(http404).lastVerdict.classification === 'bad_data');
    check('an HTTP 429 is transient and retried', s9 === 'completed' && e.records.get(http429).attempts === 2);
    check('a job that gave up is explained as an incident', e.incidents.some((i) => i.jobId === bad && i.classification === 'bad_data' && i.action === 'quarantine'));
    await e.stop();
  }
  {
    // A target that never recovers: the learned policy cuts its retry budget to 1.
    const e = mk({ workerCount: 2, ioConcurrency: 2 });
    e.start(); await e.whenReady();
    const ids = [];
    for (let i = 0; i < 6; i++) ids.push(e.enqueue('io', { forever: true, code: 'ECONNREFUSED', host: 'down.test' }).id);
    await Promise.all(ids.map((id) => settle(e, id, 60000)));
    const k = LearnedPolicy.key('ECONNREFUSED', 'down.test');
    const st = e.policy.stats[k];
    check('enough failure episodes were seen to learn from', !!st && st.seen >= 5, st && `seen ${st.seen}`);
    check('their recovery rate was learned as zero', !!st && st.recoveryRate === 0, st && String(st.recoveryRate));
    const d = e.policy.decide('ECONNREFUSED', 'down.test', 'transient');
    check('so the retry budget was cut to one attempt, by learning', d.maxAttempts === 1 && d.source === 'learned', JSON.stringify(d));
    // and a recovering target keeps a bigger budget
    const rec = [];
    for (let i = 0; i < 6; i++) rec.push(e.enqueue('io', { failTimes: 1, code: 'ECONNRESET', host: 'flaky2.test' }).id);
    await Promise.all(rec.map((id) => settle(e, id, 60000)));
    const d2 = e.policy.decide('ECONNRESET', 'flaky2.test', 'transient');
    check('a target that recovers keeps more attempts than a dead one', d2.maxAttempts > d.maxAttempts && d2.source === 'learned', JSON.stringify(d2));
    check('and its backoff is seeded from the measured recovery time', d2.baseBackoffMs > 0);
    await e.stop();
  }
  {
    const p = new LearnedPolicy(null);
    const k = LearnedPolicy.key('EWEIRD', 'host-a');
    p.stats[k] = { seen: 10, resolved: 3, recovered: 3, recoveryRate: 1, avgRecoveryMs: 500, learnedClass: 'transient', lastSeen: Date.now() };
    check('no policy change from too little evidence (needs 5 finished outcomes)', p.learnedClassFor('EWEIRD', 'host-a') === null && p.decide('EWEIRD', 'host-a', 'unknown').source === 'default');
    p.stats[k].resolved = 5; p.stats[k].recovered = 5;
    check('with 5 finished outcomes the learned answer is used', p.learnedClassFor('EWEIRD', 'host-a') === 'transient' && p.decide('EWEIRD', 'host-a', 'transient').source === 'learned');
    check('a toolchain failure is systemic (an operator must fix it)', classify({ code: 'ETOOLCHAIN' }).klass === 'systemic');
    check('a full disk is systemic', classify({ code: 'ENOSPC' }).klass === 'systemic');
    check('a runtime TypeError inside a handler is a code defect (systemic)', classify({ name: 'TypeError' }).klass === 'systemic');
  }

  // ==================================================== circuit breaker
  section('a broken job type is paused by the circuit breaker, and heals itself');
  {
    const e = mk({ workerCount: 2, ioConcurrency: 1, breaker: { threshold: 3, cooldownMs: 800 }, sweepIntervalMs: 100 });
    e.start(); await e.whenReady();
    e.injectFault(true);
    const doomed = [0, 1, 2].map(() => e.enqueue('broken', {}).id);
    await Promise.all(doomed.map((id) => settle(e, id)));
    check('a real TypeError was classified systemic and not retried', doomed.every((id) => e.records.get(id).attempts === 1 &&
      e.records.get(id).lastVerdict.classification === 'systemic' && (e.records.get(id).errors[0] || {}).name === 'TypeError'));
    check('after 3 systemic failures the breaker opened for that type only', e.breaker.state('broken') === OPEN && e.breaker.state('quick') === CLOSED);
    const held = e.enqueue('broken', {}).id;
    const healthy = e.enqueue('quick', {}).id;
    await settle(e, healthy);
    check('other job types keep running while it is open', e.statusOf(healthy) === 'completed');
    check('new jobs of the paused type are held, not run', e.statusOf(held) === 'breaker_held');
    e.injectFault(false);
    const resumed = await waitFor(() => e.breaker.state('broken') === CLOSED && e.statusOf(held) === 'completed', 8000, 25);
    check('fixed: a half-open probe succeeds and the type resumes by itself', resumed, `${STATE(e)} ${e.statusOf(held)}`);
    check('the breaker history shows open -> half-open -> closed', ['open', 'half_open', 'closed'].every((s) => e.breaker.history.some((h) => h.to === s)));
    await e.stop();
  }
  {
    const v = { breaker: new Int32Array(4 * 2) };
    const b4 = new CircuitBreaker(v, ['a', 'b', 'c', 'd'], { threshold: 4 });
    for (let i = 0; i < 3; i++) b4.onFailure('c', 'systemic');
    const after3 = b4.state('c');
    b4.onFailure('c', 'systemic');
    check('the breaker opens at exactly the configured threshold', after3 === CLOSED && b4.state('c') === OPEN);
    b4.onFailure('b', 'transient');
    check('a temporary failure never opens the breaker (left to the retry policy)', b4.state('b') === CLOSED && b4.consecutive.b === 0);
    let now = 2147483647 * 3 - 1000;
    const b = new CircuitBreaker({ breaker: new Int32Array(2) }, ['x'], { threshold: 1, cooldownMs: 30000, now: () => now });
    b.onFailure('x', 'systemic');
    now += 31000;
    check('breaker time stays correct across the 2^31 ms wrap point', b.openFor('x') === 31000 && b.allows('x') && b.state('x') === HALF_OPEN);
  }
  {
    // Shared-memory times are Int32 ms since start; they wrap after ~24.8 days.
    const e = mk({ workerCount: 1, visibilityTimeoutMs: 2000 });
    e.epoch = Date.now() - (2 ** 31 - 1000);
    const j1 = e.enqueue('quick', {}).id;
    tryClaim(e.v, e.records.get(j1).slot, 3, SH.engineNow(e.epoch));
    const j2 = e.enqueue('quick', {}).id;
    const s2 = e.records.get(j2).slot;
    tryClaim(e.v, s2, 3, SH.engineNow(e.epoch));
    Atomics.store(e.v.slots, base(s2) + SH.F_NEXT_RUN_AT, (SH.engineNow(e.epoch) + 500) | 0);
    Atomics.store(e.v.slots, base(s2) + F_STATUS, S.RETRY_WAIT);
    e._tick();
    const okBefore = rawStatus(e, j1) === S.PROCESSING && rawStatus(e, j2) === S.RETRY_WAIT;
    e.epoch -= 1500;
    e._tick();
    const okAfter = rawStatus(e, j1) === S.PROCESSING && rawStatus(e, j2) === S.PENDING;
    e.epoch -= 1000;
    e._tick();
    check('across the Int32 clock wrap: no early timeouts, due retries wake, expired claims requeue', okBefore && okAfter && rawStatus(e, j1) === S.PENDING);
    await e.stop();
  }

  // ======================================================== write-ahead log
  section('the job log: unfinished jobs survive a restart');
  {
    const r = replay([
      { op: 'meta', v: 1 },
      { op: 'add', id: 0, type: 'quick', payload: { a: 1 }, priority: 2, key: 'k0', at: 1 },
      { op: 'add', id: 1, type: 'quick', payload: {}, at: 2 },
      { op: 'retry', id: 1, attempts: 2, next: 999 },
      { op: 'add', id: 2, type: 'quick', payload: {}, at: 3 },
      { op: 'done', id: 2, s: 'completed' },
      { op: 'something-from-the-future', id: 7 },
      { op: 'ids', next: 50 }
    ]);
    check('replay keeps unfinished jobs and drops finished ones', r.jobs.size === 2 && r.jobs.has(0) && r.jobs.has(1) && !r.jobs.has(2));
    check('replay carries retry state, idempotency keys and the id counter', r.jobs.get(1).attempts === 2 && r.keys.get('k0').jobId === 0 && r.maxId === 49);
    check('a reset record clears everything before it', replay([{ op: 'add', id: 0, type: 'quick', at: 1 }, { op: 'reset' }]).jobs.size === 0);
  }
  {
    const wal = freshWal('roundtrip');
    const a = mk({ workerCount: 1, walFile: wal });
    const j0 = a.enqueue('quick', { n: 0 }, { priority: 7, idempotencyKey: 'pay-1' }).id;
    const j1 = a.enqueue('io', { ms: 1, note: 'keep-me' }).id;
    check('each job is written to the log when it is accepted', [j0, j1].every((id) => lines(wal).some((l) => JSON.parse(l).op === 'add' && JSON.parse(l).id === id)));
    await a.stop();
    const b = mk({ workerCount: 1, walFile: wal });
    check('after a restart the unfinished jobs are back, same ids', b.restoreReport.restored === 2 && b.statusOf(j0) === 'pending' && b.statusOf(j1) === 'pending');
    check('with their original payload and priority', b.records.get(j1).rawPayload.note === 'keep-me' && b.records.get(j0).priority === 7);
    check('new ids continue the sequence, and old idempotency keys still block duplicates', b.enqueue('quick', {}).id === j1 + 1 && b.enqueue('quick', {}, { idempotencyKey: 'pay-1' }).skipped);
    await b.stop();
  }
  {
    const wal = freshWal('finished');
    const a = mk({ workerCount: 2, walFile: wal });
    a.start(); await a.whenReady();
    const ids = [0, 1, 2].map(() => a.enqueue('quick', {}).id);
    await waitFor(() => ids.every((id) => a.statusOf(id) === 'completed'), 8000, 20);
    await a.stop();
    const b = mk({ workerCount: 1, walFile: wal });
    check('finished jobs are NOT restored (they must not run again)', b.restoreReport.restored === 0);
    await b.stop();
  }
  {
    const wal = freshWal('retry-state');
    const now = Date.now();
    fs.writeFileSync(wal, [
      { op: 'add', id: 0, type: 'quick', payload: {}, at: now }, { op: 'retry', id: 0, attempts: 2, next: now + 60000 },
      { op: 'add', id: 1, type: 'quick', payload: {}, at: now }, { op: 'retry', id: 1, attempts: 1, next: now - 1000 }
    ].map((r) => JSON.stringify(r)).join('\n') + '\n');
    const e = mk({ workerCount: 1, walFile: wal });
    check('a retry due later is restored as waiting; one already due as pending', e.statusOf(0) === 'retry_wait' && e.statusOf(1) === 'pending');
    check('the attempt count is restored', e.records.get(0).attempts === 2);
    await e.stop();
  }
  {
    const wal = freshWal('torn');
    fs.writeFileSync(wal,
      JSON.stringify({ op: 'add', id: 0, type: 'quick', payload: {}, at: Date.now() }) + '\n' +
      'this line is garbage\n' +
      JSON.stringify({ op: 'add', id: 1, type: 'quick', payload: {}, at: Date.now() }) + '\n' +
      JSON.stringify({ op: 'add', id: 2, type: 'no_such_type', payload: {}, at: Date.now() }) + '\n' +
      '{"op":"add","id":3,"type":"qu');
    const e = mk({ workerCount: 1, walFile: wal });
    check('a half-written last line (a crash mid-write) is skipped, the rest restored', e.restoreReport.restored === 2 && e.restoreReport.corruptLines === 2, JSON.stringify(e.restoreReport));
    check('a job of an unknown type is skipped and counted, not fatal', e.restoreReport.skipped === 1);
    check('after start-up the log is rewritten clean', new WriteAheadLog(wal).read().corrupt === 0);
    await e.stop();
  }
  {
    const wal = freshWal('compact-crash');
    fs.writeFileSync(wal, JSON.stringify({ op: 'add', id: 0, type: 'quick', payload: {}, at: Date.now() }) + '\n');
    fs.writeFileSync(wal + '.tmp', '{"op":"meta"}\n{"op":"add","id":0,"ty');
    const e = mk({ workerCount: 1, walFile: wal });
    check('an interrupted compaction is ignored and its temp file removed', e.restoreReport.restored === 1 && !fs.existsSync(wal + '.tmp'));
    await e.stop();
  }
  {
    const wal = freshWal('compaction');
    const a = mk({ workerCount: 2, ioConcurrency: 4, walFile: wal, walCompactEvery: 50, sweepIntervalMs: 100 });
    a.start(); await a.whenReady();
    a.enqueue('quick', {}, { idempotencyKey: 'only-once' });
    for (let i = 0; i < 200; i++) a.enqueue('quick', { n: i });
    await waitFor(() => a.counts().completed >= 201, 15000, 20);
    await sleep(300);
    const size = lines(wal).length;
    check('after 201 finished jobs the log has been compacted (far below 400+ lines)', size < 150, `${size} lines`);
    await a.stop();
    const b = mk({ workerCount: 1, walFile: wal });
    check('ids and idempotency keys survive compaction', b.restoreReport.restored === 0 && b.nextId >= 201 && b.enqueue('quick', {}, { idempotencyKey: 'only-once' }).skipped);
    await b.stop();
  }
  {
    const wal = freshWal('backlog');
    const a = mk({ workerCount: 1, walFile: wal, arenaSlots: 50, backpressure: false });
    const ids = [];
    for (let i = 0; i < 30; i++) ids.push(a.enqueue('quick', {}).id);
    await a.stop();
    const b = mk({ workerCount: 2, walFile: wal, arenaSlots: 10, backpressure: false, sweepIntervalMs: 100 });
    check('jobs that do not fit after a restart wait for a slot instead of being dropped', b.restoreReport.restored === 10 && b.restoreReport.waitingForSlot === 20);
    b._compact();
    check('a compaction while they wait still keeps all 30 in the log', lines(wal).map((l) => JSON.parse(l)).filter((r) => r.op === 'add').length === 30);
    b.start(); await b.whenReady();
    check('all 30 complete once slots free up', await waitFor(() => ids.every((id) => b.statusOf(id) === 'completed'), 15000, 20));
    await b.stop();
  }
  {
    const wal = freshWal('write-fail');
    const e = mk({ workerCount: 1, walFile: wal });
    const before = { next: e.nextId, active: e.activeJobs() };
    fs.closeSync(e.wal.fd);
    let err = null;
    try { e.enqueue('quick', {}); } catch (x) { err = x; }
    check('if a job cannot be saved, it is refused, not silently accepted', err instanceof PersistError, err && err.message);
    check('and nothing is left half-created (no slot, no id used)', e.nextId === before.next && e.activeJobs() === before.active && e.persistenceStatus().writeErrors === 1);
    e.wal.fd = null;
    await e.stop();
  }
  {
    const shared = freshWal('lock');
    const owner = mk({ workerCount: 1, walFile: shared });
    let lockErr = '';
    try { mk({ workerCount: 1, walFile: shared }); } catch (x) { lockErr = x.message; }
    check('a second engine on the same job log is refused while the first has it open', /already open/.test(lockErr), lockErr);
    await owner.stop();
    check('the lock file is removed on a clean stop', !fs.existsSync(shared + '.lock'));
    fs.writeFileSync(shared + '.lock', '2147483646');
    let stale = true;
    try { const s2 = mk({ workerCount: 1, walFile: shared }); await s2.stop(); } catch { stale = false; }
    check('a lock left behind by a dead process is taken over', stale);
    fs.writeFileSync(shared + '.lock', String(process.ppid));
    const old = new Date(Date.now() - 60000);
    fs.utimesSync(shared + '.lock', old, old);
    let reused = true;
    try { const s3 = mk({ workerCount: 1, walFile: shared }); await s3.stop(); } catch (x) { reused = x.message; }
    check('a lock whose process id now belongs to another program is taken over (old heartbeat)', reused === true, String(reused));
  }

  // ======================================================== a real kill -9
  section('a real crash: the process is killed mid-work (kill -9), then restarted');
  {
    const wal = freshWal('kill9');
    const runChild = (mode, count) => {
      const child = spawn(process.execPath, [CRASH_CHILD, wal, mode, String(count || 0)], {
        env: { ...process.env, PHOENIX_TEST_HOOKS: '1' }, stdio: ['pipe', 'pipe', 'inherit']
      });
      kids.add(child); child.on('exit', () => kids.delete(child));
      const events = [];
      readline.createInterface({ input: child.stdout }).on('line', (l) => { try { events.push(JSON.parse(l)); } catch { /* ignore */ } });
      const exited = new Promise((r) => child.on('exit', (code, sig) => r({ code, sig })));
      return { child, events, exited, done: () => events.filter((x) => x.done !== undefined).map((x) => x.done) };
    };
    const first = runChild('produce', 20);
    await waitFor(() => first.done().length >= 4, 30000, 20);
    const all = (first.events.find((x) => x.enqueued) || { enqueued: [] }).enqueued;
    first.child.kill('SIGKILL');
    await first.exited;
    const doneBefore = new Set(first.done());
    check('the process was killed with work still unfinished', all.length === 20 && doneBefore.size > 0 && doneBefore.size < 20, `${doneBefore.size}/${all.length}`);
    const second = runChild('resume');
    await waitFor(() => second.events.some((x) => x.restored), 30000, 20);
    await waitFor(() => all.every((id) => doneBefore.has(id) || second.done().includes(id)), 30000, 25);
    const doneAfter = new Set(second.done());
    const lost = all.filter((id) => !doneBefore.has(id) && !doneAfter.has(id));
    const twice = all.filter((id) => doneBefore.has(id) && doneAfter.has(id));
    check('the killed process\'s leftover lock did not block the restart', second.events.some((x) => x.restored));
    check('NO job was lost: all 20 completed in one run or the other', lost.length === 0, `lost ${JSON.stringify(lost)}`);
    check('at most the jobs running at the moment of the crash ran again (at-least-once)', twice.length <= 2, `twice ${JSON.stringify(twice)}`);
    second.child.stdin.write('drain\n');
    const ex2 = await second.exited;
    check('the restarted process then shut down gracefully (exit code 0)', ex2.code === 0, JSON.stringify(ex2));
    const third = mk({ workerCount: 1, walFile: wal });
    check('a third start finds nothing left, and ids keep increasing', third.restoreReport.restored === 0 && third.enqueue('quick', {}).id > Math.max(...all));
    await third.stop();
  }

  // ======================================================== graceful shutdown
  section('graceful shutdown: running jobs finish, nothing new comes in, nothing is lost');
  process.env.PHOENIX_TEST_HOOKS = '1';
  {
    const wal = freshWal('drain');
    const e = mk({ workerCount: 1, ioConcurrency: 1, walFile: wal });
    e.start(); await e.whenReady();
    const id = e.enqueue('slow', { __testStallMs: 800 }).id;
    await waitFor(() => e.statusOf(id) === 'processing', 5000, 5);
    const r = await e.drain();
    check('a job running when shutdown began was allowed to finish', e.statusOf(id) === 'completed' && r.finished === 1 && r.handedBack === 0, JSON.stringify(r));
    let refused = null;
    try { e.enqueue('quick', {}); } catch (x) { refused = x; }
    check('new jobs are refused during shutdown, with a clear reason', refused instanceof ShuttingDownError);
    check('calling shutdown twice is harmless', JSON.stringify(await e.drain()) === JSON.stringify(r));
  }
  {
    const wal = freshWal('drain-timeout');
    const e = mk({ workerCount: 1, ioConcurrency: 1, walFile: wal });
    e.start(); await e.whenReady();
    const id = e.enqueue('slow', { __testStallMs: 3000 }).id;
    await waitFor(() => e.statusOf(id) === 'processing', 5000, 5);
    const r = await e.drain({ timeoutMs: 300 });
    check('a job still running when the wait runs out is handed back, not lost', r.handedBack === 1, JSON.stringify(r));
    const b = mk({ workerCount: 1, walFile: wal });
    check('and it is restored on the next start', b.restoreReport.restored === 1 && b.statusOf(id) === 'pending');
    b.start(); await b.whenReady();
    check('where it then completes', await waitFor(() => b.statusOf(id) === 'completed', 8000, 20));
    await b.stop();
  }
  delete process.env.PHOENIX_TEST_HOOKS;

  // ======================================================== backpressure
  section('backpressure: when the queue is too full, new work gets "429, retry in N seconds"');
  {
    const e = mk({ workerCount: 1, arenaSlots: 20 });
    let accepted = 0, err = null;
    for (let i = 0; i < 30 && !err; i++) { try { e.enqueue('quick', {}); accepted++; } catch (x) { err = x; } }
    check('jobs are refused at 80% of the arena (16 of 20), before it is full', accepted === 16 && err instanceof BackpressureError, `${accepted}`);
    check('the refusal says when to come back (1–60 s)', err && err.retryAfterSeconds >= 1 && err.retryAfterSeconds <= 60);
    const pending = [...e.records.values()].filter((r) => r.slot !== null);
    const finishOne = () => { const r = pending.shift(); e._finish(r, r.slot, 'completed'); };
    finishOne(); finishOne();
    let at14 = null; try { e.enqueue('quick', {}); } catch (x) { at14 = x; }
    check('between the marks (14 active) it still refuses — no flapping', at14 instanceof BackpressureError);
    finishOne(); finishOne();
    let ok12 = true; try { e.enqueue('quick', {}); } catch { ok12 = false; }
    check('at the low mark (12 active) it accepts again', ok12);
    e.drainRate = 2;
    for (let i = 0; i < 10; i++) { try { e.enqueue('quick', {}); } catch { /* busy */ } }
    let est = null; try { e.enqueue('quick', {}); } catch (x) { est = x; }
    check('the wait is estimated from the measured drain rate (4 extra jobs at 2/s = 2 s)', est && est.retryAfterSeconds === 2, est && String(est.retryAfterSeconds));
    await e.stop();
  }
  {
    const wal = freshWal('bp-restore');
    const a = mk({ workerCount: 1, walFile: wal, arenaSlots: 100, backpressure: false });
    for (let i = 0; i < 30; i++) a.enqueue('quick', {});
    await a.stop();
    const b = mk({ workerCount: 1, walFile: wal, arenaSlots: 20 });
    check('restored work is never refused (it was already accepted before the restart)', b.restoreReport.restored + b.restoreReport.waitingForSlot === 30);
    let refused = false; try { b.enqueue('quick', {}); } catch (x) { refused = x instanceof BackpressureError; }
    check('but NEW work is refused while the restored work fills the queue', refused);
    await b.stop();
  }
  {
    const e = mk({ workerCount: 2, ioConcurrency: 4, sweepIntervalMs: 200 });
    e.start(); await e.whenReady();
    for (let i = 0; i < 60; i++) e.enqueue('quick', {});
    await waitFor(() => e.counts().completed >= 60, 10000, 20);
    await sleep(450);
    check('the drain rate is measured from real completions', e.intakeStatus().drainRatePerSec > 0);
    await e.stop();
  }

  // ======================================================== redaction
  section('redaction: nothing sensitive leaves the engine');
  {
    const e = mk({ workerCount: 1 });
    const { id } = e.enqueue('quick', { url: 'http://127.0.0.1:9/x?token=supersecret123456', note: 'mail alex@example.com', apiKey: 'k' });
    const shown = JSON.stringify(e.jobs().find((j) => j.id === id).payload);
    check('query strings, emails and key-like fields are hidden in what the engine shows', !shown.includes('supersecret') && !shown.includes('alex@example.com') && shown.includes('[redacted]'), shown);
    check('but the job keeps its real payload to run with', e.records.get(id).rawPayload.note.includes('alex@example.com'));
    await e.stop();
  }

  // ======================================================== source hygiene
  section('the README and code agree');
  {
    const readme = fs.readFileSync(path.join(ROOT, 'README.md'), 'utf8');
    const def = /BREAKER_THRESHOLD \|\| (\d+)/.exec(fs.readFileSync(path.join(ROOT, 'src', 'queue', 'breaker.js'), 'utf8'))[1];
    check('README states the same default breaker threshold as the code', readme.includes(`| \`BREAKER_THRESHOLD\` | ${def} |`), `code default ${def}`);
  }
};

function STATE(e) { return e.breaker.snapshot().types.map((t) => `${t.type}:${t.state}`).join(','); }
