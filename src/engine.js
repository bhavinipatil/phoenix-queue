'use strict';
/**
 * engine.js — the main thread. It owns bookkeeping; the worker threads own the work.
 *
 * Division of labour:
 *   worker threads  -> claim jobs atomically and execute handlers (the parallel part)
 *   main thread     -> job records, scheduling, classification, learning, agents,
 *                      the circuit breaker and crash recovery (the single-owner part)
 *
 * Keeping the learned statistics and the breaker in one owner is deliberate: they are
 * global state, and a single owner removes any need to lock them.
 */

const os = require('os');
const path = require('path');
const fs = require('fs');
const { Worker } = require('worker_threads');
const EventEmitter = require('events');

const SH = require('./shared');
const {
  S, STATUS_NAME, base, views, createSharedState,
  F_STATUS, F_ATTEMPTS, F_CLAIMED_BY, F_CLAIMED_AT, F_NEXT_RUN_AT, F_PRIORITY, F_TYPE_ID, F_QUEUE_ID,
  C_WORK_SIGNAL, C_SHUTDOWN, C_JOB_COUNT, C_CLAIM_WON, C_CLAIM_LOST, C_CLAIM_MISS, C_COMPLETIONS, C_FAULT_INJECT, C_CRASH_NEXT,
  TYPES, TYPE_ID, QUEUES, TYPE_QUEUE, MAX_JOBS, writePayload, signalWork
} = SH;
const { LearnedPolicy } = require('./policy');
const { CircuitBreaker, OPEN, HALF_OPEN, STATE_NAME } = require('./breaker');
const { redactPayload, redactError, isExpired } = require('./redact');
const agents = require('./agents');

const DATA_DIR = process.env.DATA_DIR || path.join(__dirname, '..', 'data');
const VISIBILITY_TIMEOUT_MS = Number(process.env.VISIBILITY_TIMEOUT_MS || 12000);
const SWEEP_INTERVAL_MS = 1000;

/** Pool size follows the machine, not a magic number. */
function defaultWorkerCount() {
  if (process.env.WORKERS) return Math.max(1, Number(process.env.WORKERS));
  const cores = typeof os.availableParallelism === 'function' ? os.availableParallelism() : os.cpus().length;
  return Math.max(2, cores - 1); // one core left for the main thread + HTTP server
}

class Engine extends EventEmitter {
  constructor(opts = {}) {
    super();
    this.epoch = Date.now();
    this.shared = createSharedState();
    this.v = views(this.shared);

    this.workerCount = opts.workerCount || defaultWorkerCount();
    this.ioConcurrency = Number(process.env.IO_CONCURRENCY || opts.ioConcurrency || 4);
    // Contention test instrument: make every thread race for the same slot.
    this.stampede = opts.stampede !== undefined ? !!opts.stampede : process.env.STAMPEDE === '1';

    this.policy = new LearnedPolicy(path.join(DATA_DIR, 'policy.json'));
    this.breaker = new CircuitBreaker(this.v, this.policy);

    this.records = new Map();          // jobId -> record (payload, errors, agent output)
    this.idempotency = new Map();      // key -> jobId
    this.inFlight = new Map();         // workerId -> Set(jobId)
    this.workers = new Map();          // workerId -> Worker
    this.completionCounts = new Map(); // jobId -> how many times a worker reported done
    this.perWorker = new Map();        // workerId -> { won, lost, done, failed, threadId }
    this.events = [];                  // recent engine events for the dashboard
    this.incidents = [];               // agent reports
    this.browsing = [];                // live feed from the browser proxy
    this.lastHostJobAt = new Map();    // host -> when we last queued a check for it
    this.system = { metrics: null, processes: null, disk: null, at: null };
    this.nextId = 0;
    this.started = false;
    this.schedules = [];
  }

  // ---------------------------------------------------------------- lifecycle

  start() {
    if (this.started) return;
    fs.mkdirSync(DATA_DIR, { recursive: true });
    this.started = true;
    for (let i = 1; i <= this.workerCount; i++) this._spawn(i);
    this.sweepTimer = setInterval(() => this._tick(), SWEEP_INTERVAL_MS);
    this.log('engine', `started with ${this.workerCount} worker threads (machine reports ${typeof os.availableParallelism === 'function' ? os.availableParallelism() : os.cpus().length} available cores), io concurrency ${this.ioConcurrency} per thread`);
  }

  async stop() {
    Atomics.store(this.v.ctrl, C_SHUTDOWN, 1);
    signalWork(this.v);
    clearInterval(this.sweepTimer);
    for (const t of this.schedules) clearInterval(t);
    this.policy.save();
    await Promise.all([...this.workers.values()].map((w) => w.terminate().catch(() => {})));
    this.workers.clear();
    this.started = false;
  }

  _spawn(workerId) {
    const w = new Worker(path.join(__dirname, 'worker.js'), {
      workerData: {
        shared: this.shared, workerId,
        ioConcurrency: this.ioConcurrency, epoch: this.epoch,
        stampede: this.stampede
      }
    });
    this.inFlight.set(workerId, new Set());
    if (!this.perWorker.has(workerId)) this.perWorker.set(workerId, { won: 0, lost: 0, done: 0, failed: 0, threadId: null });

    w.on('message', (m) => this._onWorkerMessage(m));
    w.on('error', (e) => {
      this.log('worker_error', `worker ${workerId} errored: ${e.message}`);
      this._recoverWorkerJobs(workerId, `thread error: ${e.message}`);
    });
    w.on('exit', (code) => {
      const held = this.inFlight.get(workerId);
      if (held && held.size) {
        this._recoverWorkerJobs(workerId, `thread exited with code ${code} while holding ${held.size} job(s)`);
      }
      this.workers.delete(workerId);
      if (this.started) {
        this.log('respawn', `worker ${workerId} died (exit ${code}) — respawning it`);
        setTimeout(() => { if (this.started) this._spawn(workerId); }, 150);
      }
    });

    this.workers.set(workerId, w);
  }

  // ------------------------------------------------------------- job creation

  /**
   * Put a job on a queue.
   * @returns { id, skipped } — skipped=true when the idempotency key was already seen.
   */
  enqueue(type, payload = {}, opts = {}) {
    if (!TYPES.includes(type)) throw new Error(`unknown job type "${type}"`);
    if (this.nextId >= MAX_JOBS) throw new Error(`job arena full (${MAX_JOBS} slots) — reset to continue`);

    // Idempotency: the same logical unit of work must never run twice.
    const key = opts.idempotencyKey || null;
    if (key && this.idempotency.has(key)) {
      const originalId = this.idempotency.get(key);
      const id = this.nextId++;
      const b = base(id);
      this.v.slots[b + F_TYPE_ID] = TYPE_ID[type];
      this.v.slots[b + F_QUEUE_ID] = QUEUES.indexOf(TYPE_QUEUE[type]);
      Atomics.store(this.v.slots, b + F_STATUS, S.SKIPPED_DUP);
      Atomics.store(this.v.ctrl, C_JOB_COUNT, this.nextId);
      this.records.set(id, {
        id, type, queue: TYPE_QUEUE[type], payload: redactPayload(payload),
        idempotencyKey: key, duplicateOf: originalId,
        createdAt: Date.now(), finishedAt: Date.now(),
        attempts: 0, errors: [], result: null, agent: null, history: [
          { at: Date.now(), what: `skipped: idempotency key "${key}" already belongs to job #${originalId}` }
        ]
      });
      this.log('idempotency', `job #${id} skipped — duplicate of #${originalId} (key ${key})`);
      return { id, skipped: true, duplicateOf: originalId };
    }

    const id = this.nextId++;
    const b = base(id);
    writePayload(this.v, id, payload);
    this.v.slots[b + F_ATTEMPTS] = 0;
    this.v.slots[b + F_CLAIMED_BY] = 0;
    this.v.slots[b + F_CLAIMED_AT] = 0;
    this.v.slots[b + F_NEXT_RUN_AT] = 0;
    this.v.slots[b + F_PRIORITY] = opts.priority || 0;
    this.v.slots[b + F_TYPE_ID] = TYPE_ID[type];
    this.v.slots[b + F_QUEUE_ID] = QUEUES.indexOf(TYPE_QUEUE[type]);

    const held = this.breaker.state(type) === OPEN;
    Atomics.store(this.v.slots, b + F_STATUS, held ? S.BREAKER_HELD : S.PENDING);
    Atomics.store(this.v.ctrl, C_JOB_COUNT, this.nextId);

    if (key) this.idempotency.set(key, id);

    this.records.set(id, {
      id, type, queue: TYPE_QUEUE[type],
      payload: redactPayload(payload), rawPayload: payload,
      idempotencyKey: key, duplicateOf: null,
      createdAt: Date.now(), finishedAt: null,
      attempts: 0, errors: [], result: null, agent: null,
      firstFailureAt: null, history: [{ at: Date.now(), what: held ? 'created but held by open circuit breaker' : 'created, pending' }]
    });

    if (!held) signalWork(this.v);
    return { id, skipped: false };
  }

  // -------------------------------------------------- worker message handling

  _onWorkerMessage(m) {
    if (!m) return;
    switch (m.t) {
      case 'ready': {
        const pw = this.perWorker.get(m.workerId); if (pw) pw.threadId = m.threadId;
        this.log('worker', `worker ${m.workerId} ready (OS thread ${m.threadId}, pid ${m.pid})`);
        return;
      }
      case 'stat': {
        const pw = this.perWorker.get(m.workerId);
        if (pw) { pw.won += m.won; pw.lost += m.lost; }
        return;
      }
      case 'crashing': {
        this.log('crash', `worker ${m.workerId} (thread ${m.threadId}) killed deliberately while holding job #${m.id}`);
        return;
      }
      case 'worker_error': {
        this.log('worker_error', `worker ${m.workerId}: ${m.err && m.err.message}`);
        return;
      }
      case 'done': return this._onDone(m);
      case 'fail': return this._onFail(m);
    }
  }

  _track(workerId, jobId, add) {
    const set = this.inFlight.get(workerId);
    if (!set) return;
    if (add) set.add(jobId); else set.delete(jobId);
  }

  _onDone(m) {
    const rec = this.records.get(m.id);
    const b = base(m.id);

    // ---- the duplicate-completion audit -----------------------------------
    // If the atomic claim were broken, two threads would both finish the same job
    // and this counter would exceed 1. It is the correctness test for the whole
    // concurrency design.
    const count = (this.completionCounts.get(m.id) || 0) + 1;
    this.completionCounts.set(m.id, count);
    Atomics.add(this.v.ctrl, C_COMPLETIONS, 1);
    if (count > 1) {
      this.log('AUDIT_FAILURE', `job #${m.id} was completed ${count} times — the atomic claim did not hold`);
    }

    Atomics.store(this.v.slots, b + F_STATUS, S.COMPLETED);
    this._track(m.workerId, m.id, false);
    const pw = this.perWorker.get(m.workerId); if (pw) pw.done++;

    if (rec) {
      rec.result = m.result;
      rec.attempts = m.attempts;
      rec.finishedAt = Date.now();
      rec.workerId = m.workerId;
      rec.threadId = m.threadId;
      rec.elapsedMs = m.elapsedMs;
      rec.history.push({ at: Date.now(), what: `completed by worker ${m.workerId} (thread ${m.threadId}) in ${m.elapsedMs}ms on attempt ${m.attempts}` });
    }

    // Keep the latest real readings so the dashboard can show the machine's state.
    if (m.result) {
      if (m.type === 'collect_metrics') this.system.metrics = m.result;
      else if (m.type === 'process_scan') this.system.processes = m.result;
      else if (m.type === 'disk_check') this.system.disk = m.result;
      if (['collect_metrics', 'process_scan', 'disk_check'].includes(m.type)) this.system.at = Date.now();
    }

    this.policy.recordRun(m.type, false);

    // ---- the learning observation ------------------------------------------
    // This job had failed before and has now succeeded. That is the evidence the
    // adaptive policy is built from: retrying THIS error on THIS host works.
    if (rec && rec.errors.length > 0) {
      const last = rec.errors[rec.errors.length - 1];
      const msToRecover = Date.now() - (rec.firstFailureAt || rec.createdAt);
      const lastKey = LearnedPolicy.codeOf(last);
      this.policy.recordRecovery(lastKey, last.host || rec.type, msToRecover);
      this.log('learn', `recovered: ${lastKey || last.name}@${last.host || rec.type} succeeded after ${msToRecover}ms — retry budget and backoff updated from this outcome`);
    }

    const resumed = this.breaker.onSuccess(m.type);
    if (resumed.resumed) {
      this.log('breaker', `circuit closed for "${m.type}" — probe succeeded, releasing held jobs`);
      this._releaseHeld(m.type);
    }

    this._maybeRaiseAlert(m);
    this.emit('change');
  }

  _onFail(m) {
    const rec = this.records.get(m.id);
    const b = base(m.id);
    this._track(m.workerId, m.id, false);
    const pw = this.perWorker.get(m.workerId); if (pw) pw.failed++;

    const err = m.err || { name: 'Error', message: 'unknown' };
    const target = err.host || m.type;
    // An HTTP failure has no OS code, so it is identified by its status instead.
    const errKey = LearnedPolicy.codeOf(err);

    // ---- AGENT 1: TRIAGE — what kind of failure is this? -------------------
    const ctx = { ...this.policy.typeContext(m.type), jobType: m.type };
    const verdict = agents.triageAgent(err, ctx, this.policy);

    this.policy.recordRun(m.type, true);
    // `attempts === 1` means this is the job's FIRST failure, i.e. a new episode.
    this.policy.recordFailure(errKey, target, m.attempts === 1);

    // ---- AGENT 2: REMEDIATION — what should be done about it? --------------
    const attempts = m.attempts;
    const decision = agents.remediationAgent(
      verdict, this.policy, errKey, target, attempts,
      STATE_NAME[this.breaker.state(m.type)]
    );

    if (rec) {
      rec.attempts = attempts;
      rec.workerId = m.workerId;
      rec.threadId = m.threadId;
      if (!rec.firstFailureAt) rec.firstFailureAt = Date.now();
      rec.errors.push({ ...redactError(err), code: err.code, host: err.host, at: Date.now(), attempt: attempts });
      rec.lastVerdict = verdict;
      rec.lastDecision = decision;
    }

    const bk = this.breaker.onFailure(m.type, verdict.classification);
    if (bk.opened) {
      this.log('breaker', `circuit OPEN for "${m.type}" (${bk.reason}) — this job type is paused, every other type keeps running`);
      this._holdType(m.type);
    }

    const canRetry = attempts < decision.maxAttempts && verdict.classification !== 'bad_data' && verdict.classification !== 'systemic';

    if (canRetry) {
      const waitMs = this.policy.backoffFor(attempts, decision.baseBackoffMs);
      Atomics.store(this.v.slots, b + F_NEXT_RUN_AT, (Date.now() - this.epoch) + waitMs);
      Atomics.store(this.v.slots, b + F_STATUS, S.RETRY_WAIT);
      if (rec) rec.history.push({
        at: Date.now(),
        what: `attempt ${attempts} failed with ${err.code || err.name} — ${verdict.classification}; retry ${attempts + 1}/${decision.maxAttempts} in ${waitMs}ms (${decision.policySource} policy: ${decision.policyWhy})`
      });
      this.log('retry', `job #${m.id} (${m.type}) ${err.code || err.name} -> ${verdict.classification}, retrying in ${waitMs}ms [${decision.policySource}]`);
    } else {
      // 3. Terminal. Where it lands depends on WHY it failed.
      const finalStatus = verdict.classification === 'bad_data' ? S.QUARANTINED : S.DEAD_LETTER;
      Atomics.store(this.v.slots, b + F_STATUS, finalStatus);
      this.policy.recordPermanentFailure(errKey, target);
      if (rec) {
        rec.finishedAt = Date.now();
        rec.history.push({
          at: Date.now(),
          what: `gave up after ${attempts} attempt(s) — ${STATUS_NAME[finalStatus]} (${verdict.classification}: ${verdict.reason})`
        });
      }
      this.log(STATUS_NAME[finalStatus], `job #${m.id} (${m.type}) -> ${STATUS_NAME[finalStatus]} after ${attempts} attempt(s): ${err.code || err.name}`);
      this._runAgents(m.id, verdict, decision, bk);
    }

    this.emit('change');
  }

  /** A completed metrics job can raise an alert job — a job creating a job. */
  _maybeRaiseAlert(m) {
    if (m.type !== 'collect_metrics' || !m.result) return;
    const cpu = m.result.cpuBusyPct;
    const memPct = m.result.memUsedPct;
    const THRESH = Number(process.env.CPU_ALERT_PCT || 85);
    if (typeof cpu === 'number' && cpu >= THRESH) {
      this.enqueue('alert', { metric: 'cpuBusyPct', value: cpu, threshold: THRESH },
        { idempotencyKey: `cpu-alert-${Math.floor(Date.now() / 60000)}`, priority: 5 });
      this.log('alert', `cpu at ${cpu}% crossed ${THRESH}% — alert job queued by the metrics job`);
    } else if (typeof memPct === 'number' && memPct >= 95) {
      this.enqueue('alert', { metric: 'memUsedPct', value: memPct, threshold: 95 },
        { idempotencyKey: `mem-alert-${Math.floor(Date.now() / 60000)}`, priority: 5 });
    }
  }

  // ------------------------------------------------------------------ agents

  async _runAgents(jobId, verdict, decision, breakerResult) {
    const rec = this.records.get(jobId);
    if (!rec) return;
    const incident = await agents.handle({
      job: rec,
      verdict,
      decision,
      breaker: { opened: !!breakerResult.opened, state: STATE_NAME[this.breaker.state(rec.type)] },
      policySnapshot: this.policy.snapshot(),
      typeContext: this.policy.typeContext(rec.type)
    });
    rec.agent = incident;
    this.incidents.unshift(incident);
    this.incidents = this.incidents.slice(0, 50);
    this.log('agents', `incident #${incident.id} for job #${jobId}: ${incident.classification} -> ${incident.action} (report by ${incident.reportSource})`);
    this.emit('change');
  }

  // ------------------------------------------------------- breaker hold/release

  _holdType(type) {
    let n = 0;
    for (let id = 0; id < this.nextId; id++) {
      const b = base(id);
      if (this.v.slots[b + F_TYPE_ID] !== TYPE_ID[type]) continue;
      const prev = Atomics.compareExchange(this.v.slots, b + F_STATUS, S.PENDING, S.BREAKER_HELD);
      if (prev === S.PENDING) n++;
    }
    if (n) this.log('breaker', `${n} pending "${type}" job(s) held back by the open circuit`);
  }

  _releaseHeld(type, limit = Infinity) {
    let n = 0;
    for (let id = 0; id < this.nextId && n < limit; id++) {
      const b = base(id);
      if (this.v.slots[b + F_TYPE_ID] !== TYPE_ID[type]) continue;
      const prev = Atomics.compareExchange(this.v.slots, b + F_STATUS, S.BREAKER_HELD, S.PENDING);
      if (prev === S.BREAKER_HELD) n++;
    }
    if (n) { signalWork(this.v); this.log('breaker', `released ${n} held "${type}" job(s)`); }
    return n;
  }

  // ---------------------------------------------------------- periodic upkeep

  _tick() {
    const nowOff = Date.now() - this.epoch;
    let woke = false;

    for (let id = 0; id < this.nextId; id++) {
      const b = base(id);
      const status = Atomics.load(this.v.slots, b + F_STATUS);

      // a) backoff elapsed -> make it claimable again
      if (status === S.RETRY_WAIT && Atomics.load(this.v.slots, b + F_NEXT_RUN_AT) <= nowOff) {
        if (Atomics.compareExchange(this.v.slots, b + F_STATUS, S.RETRY_WAIT, S.PENDING) === S.RETRY_WAIT) woke = true;
      }

      // b) visibility timeout: a job held too long is assumed lost (backstop path)
      if (status === S.PROCESSING) {
        const heldFor = nowOff - Atomics.load(this.v.slots, b + F_CLAIMED_AT);
        if (heldFor > VISIBILITY_TIMEOUT_MS) {
          if (Atomics.compareExchange(this.v.slots, b + F_STATUS, S.PROCESSING, S.PENDING) === S.PROCESSING) {
            const wid = Atomics.load(this.v.slots, b + F_CLAIMED_BY);
            this._track(wid, id, false);
            const rec = this.records.get(id);
            if (rec) rec.history.push({ at: Date.now(), what: `visibility timeout: held ${heldFor}ms by worker ${wid} with no result — requeued` });
            this.log('recovery', `job #${id} exceeded the ${VISIBILITY_TIMEOUT_MS}ms visibility timeout under worker ${wid} — requeued`);
            woke = true;
          }
        }
      }
    }

    // c) half-open probe: release exactly ONE held job per paused type
    for (const type of TYPES) {
      const st = this.breaker.state(type);
      if (st === OPEN && this.breaker.allows(type)) {
        if (this.breaker.state(type) === HALF_OPEN) {
          const released = this._releaseHeld(type, 1);
          this.log('breaker', `half-open probe for "${type}": released ${released} job to test whether the fault is gone`);
        }
      }
    }

    // d) retention: old finished records are dropped rather than kept forever
    for (const [id, rec] of this.records) {
      if (isExpired(rec)) { this.records.delete(id); this.completionCounts.delete(id); }
    }

    if (woke) signalWork(this.v);
    this.policy.save();
  }

  /** Fast-path crash recovery: a dead thread's jobs go back immediately. */
  _recoverWorkerJobs(workerId, why) {
    const held = this.inFlight.get(workerId);
    if (!held || held.size === 0) return;
    for (const id of [...held]) {
      const b = base(id);
      const prev = Atomics.compareExchange(this.v.slots, b + F_STATUS, S.PROCESSING, S.PENDING);
      if (prev === S.PROCESSING) {
        const rec = this.records.get(id);
        if (rec) rec.history.push({ at: Date.now(), what: `requeued immediately: ${why}` });
        this.log('recovery', `job #${id} requeued at once — ${why}`);
      }
      held.delete(id);
    }
    signalWork(this.v);
    this.emit('change');
  }

  // -------------------------------------------------------------- scheduling

  /** Recurring jobs — this is what makes it a monitoring pipeline, not a one-shot queue. */
  startSchedules(specs) {
    for (const s of specs) {
      const fire = () => {
        try { this.enqueue(s.type, s.payload || {}, { priority: s.priority || 0 }); }
        catch (e) { this.log('schedule_error', e.message); }
      };
      fire();
      this.schedules.push(setInterval(fire, s.everyMs));
      this.log('schedule', `"${s.type}" scheduled every ${Math.round(s.everyMs / 1000)}s`);
    }
  }

  // --------------------------------------------------- browser proxy intake

  /**
   * One real browser request, seen by the proxy.
   *
   * Two things happen, and they are deliberately different:
   *   1. the request is RECORDED as an observation — the proxy already forwarded
   *      it, so no worker executed this; calling it a job would be a lie
   *   2. the host it names PRODUCES a real job — a genuine availability check that
   *      a worker thread really performs
   *
   * So browsing is the producer, and the queue does real work because of it.
   */
  observeBrowsing(obs) {
    const entry = {
      at: Date.now(),
      scheme: obs.scheme,
      host: obs.host,
      path: obs.path ? String(obs.path).slice(0, 80) : null,
      status: obs.status ?? null,
      bytes: obs.bytes || 0,
      ms: obs.ms || 0,
      error: obs.error || null,
      encrypted: obs.scheme === 'https',
      jobId: null
    };

    // One check per host at most every 30s, so opening a page with 40 assets
    // does not flood the queue.
    const bareHost = String(obs.host || '').split(':')[0];
    const last = this.lastHostJobAt.get(bareHost) || 0;
    if (bareHost && Date.now() - last > 30000) {
      this.lastHostJobAt.set(bareHost, Date.now());
      try {
        const url = `${obs.scheme === 'https' ? 'https' : 'http'}://${bareHost}/`;
        // Reachability only: this host answered the browser, so a 404 at its root
        // says nothing about whether it is up.
        const { id } = this.enqueue('check_link', { url, timeoutMs: 6000, expectOk: false }, { priority: 3 });
        entry.jobId = id;
        this.log('browsing', `visited ${bareHost} — queued availability check as job #${id}`);
      } catch (e) {
        this.log('browsing', `could not queue a check for ${bareHost}: ${e.message}`);
      }
    }

    this.browsing.unshift(entry);
    this.browsing = this.browsing.slice(0, 60);
    this.emit('change');
  }

  // ------------------------------------------------------------- demo levers

  injectFault(on) {
    Atomics.store(this.v.ctrl, C_FAULT_INJECT, on ? 1 : 0);
    this.log('fault_injection', on
      ? 'code fault INJECTED into the disk_check handler — it will now throw a real TypeError'
      : 'code fault REMOVED — the next circuit-breaker probe should succeed and resume the job type');
    if (!on) this.breaker.consecutive['disk_check'] = 0;
    this.emit('change');
  }

  crashNextWorker() {
    Atomics.store(this.v.ctrl, C_CRASH_NEXT, 1);
    this.log('crash', 'armed: the next worker thread to claim a job will be killed mid-job');
    this.emit('change');
  }

  // ------------------------------------------------------------------ reading

  log(kind, message) {
    const e = { at: new Date().toISOString(), kind, message };
    this.events.unshift(e);
    this.events = this.events.slice(0, 300);
    this.emit('log', e);
  }

  counts() {
    const c = {};
    for (const name of Object.values(STATUS_NAME)) c[name] = 0;
    for (let id = 0; id < this.nextId; id++) {
      c[STATUS_NAME[Atomics.load(this.v.slots, base(id) + F_STATUS)]]++;
    }
    return c;
  }

  audit() {
    let duplicates = 0;
    const offenders = [];
    for (const [id, n] of this.completionCounts) {
      if (n > 1) { duplicates++; offenders.push({ id, completions: n }); }
    }
    return {
      jobsCompleted: this.completionCounts.size,
      totalCompletionReports: Atomics.load(this.v.ctrl, C_COMPLETIONS),
      duplicateCompletions: duplicates,
      offenders,
      claimsWon: Atomics.load(this.v.ctrl, C_CLAIM_WON),
      claimsLostToPeer: Atomics.load(this.v.ctrl, C_CLAIM_LOST),
      claimsMissed: Atomics.load(this.v.ctrl, C_CLAIM_MISS),
      claimAttempts: Atomics.load(this.v.ctrl, C_CLAIM_WON)
        + Atomics.load(this.v.ctrl, C_CLAIM_LOST)
        + Atomics.load(this.v.ctrl, C_CLAIM_MISS),
      verdict: duplicates === 0 ? 'PASS — no job was executed twice' : 'FAIL — duplicate execution detected'
    };
  }

  jobs(limit = 120) {
    const out = [];
    for (let id = this.nextId - 1; id >= 0 && out.length < limit; id--) {
      const rec = this.records.get(id);
      if (!rec) continue;
      const b = base(id);
      out.push({
        id, type: rec.type, queue: rec.queue,
        status: STATUS_NAME[Atomics.load(this.v.slots, b + F_STATUS)],
        attempts: Atomics.load(this.v.slots, b + F_ATTEMPTS),
        workerId: rec.workerId || Atomics.load(this.v.slots, b + F_CLAIMED_BY) || null,
        threadId: rec.threadId || null,
        payload: rec.payload,
        result: rec.result,
        errors: rec.errors.map((e) => ({ name: e.name, code: e.code, status: e.status, message: e.message, stackTop: e.stackTop, attempt: e.attempt })),
        verdict: rec.lastVerdict || null,
        decision: rec.lastDecision || null,
        idempotencyKey: rec.idempotencyKey,
        duplicateOf: rec.duplicateOf,
        elapsedMs: rec.elapsedMs || null,
        history: rec.history.slice(-8),
        incidentId: rec.agent ? rec.agent.id : null
      });
    }
    return out;
  }

  stats() {
    const cores = typeof os.availableParallelism === 'function' ? os.availableParallelism() : os.cpus().length;
    return {
      machine: {
        cores, platform: `${os.platform()} ${os.arch()}`,
        workerThreads: this.workerCount,
        ioConcurrencyPerThread: this.ioConcurrency,
        poolRule: `max(2, availableParallelism() - 1) = ${this.workerCount}`,
        visibilityTimeoutMs: VISIBILITY_TIMEOUT_MS,
        stampede: this.stampede,
        pid: process.pid
      },
      counts: this.counts(),
      queues: QUEUES.map((q) => {
        const c = { queue: q, pending: 0, processing: 0, done: 0, failed: 0 };
        for (let id = 0; id < this.nextId; id++) {
          const b = base(id);
          if (QUEUES[this.v.slots[b + F_QUEUE_ID]] !== q) continue;
          const s = Atomics.load(this.v.slots, b + F_STATUS);
          if (s === S.PENDING || s === S.RETRY_WAIT || s === S.BREAKER_HELD) c.pending++;
          else if (s === S.PROCESSING) c.processing++;
          else if (s === S.COMPLETED) c.done++;
          else if (s === S.DEAD_LETTER || s === S.QUARANTINED) c.failed++;
        }
        return c;
      }),
      workers: [...this.perWorker.entries()].map(([id, w]) => ({ workerId: id, ...w, alive: this.workers.has(id), holding: (this.inFlight.get(id) || new Set()).size })),
      audit: this.audit(),
      policy: this.policy.snapshot(),
      breaker: this.breaker.snapshot(),
      system: this.system,
      browsing: this.browsing.slice(0, 25),
      faultInjected: Atomics.load(this.v.ctrl, C_FAULT_INJECT) === 1,
      llm: agents.status(),
      events: this.events.slice(0, 60),
      incidents: this.incidents.slice(0, 10)
    };
  }

  async reset() {
    for (let id = 0; id < this.nextId; id++) {
      const b = base(id);
      for (let f = 0; f < SH.SLOT_INTS; f++) Atomics.store(this.v.slots, b + f, 0);
      Atomics.store(this.v.payloadLens, id, 0);
    }
    Atomics.store(this.v.ctrl, C_JOB_COUNT, 0);
    Atomics.store(this.v.ctrl, C_CLAIM_WON, 0);
    Atomics.store(this.v.ctrl, C_CLAIM_LOST, 0);
    Atomics.store(this.v.ctrl, C_CLAIM_MISS, 0);
    Atomics.store(this.v.ctrl, C_COMPLETIONS, 0);
    Atomics.store(this.v.ctrl, C_FAULT_INJECT, 0);
    this.nextId = 0;
    this.records.clear();
    this.idempotency.clear();
    this.completionCounts.clear();
    this.incidents = [];
    this.events = [];
    this.browsing = [];
    this.lastHostJobAt.clear();
    for (const [, s] of this.inFlight) s.clear();
    for (const [, w] of this.perWorker) { w.won = 0; w.lost = 0; w.done = 0; w.failed = 0; }
    this.breaker.reset();
    this.log('reset', 'all jobs cleared (the learned policy is kept — use /api/reset?policy=1 to clear that too)');
    this.emit('change');
  }
}

module.exports = { Engine, VISIBILITY_TIMEOUT_MS, defaultWorkerCount };
