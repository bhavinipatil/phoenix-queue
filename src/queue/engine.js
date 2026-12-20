'use strict';
/**
 * engine.js — the main thread. It owns bookkeeping; the worker threads own the work.
 *
 * The engine is generic: it knows nothing about what a job does. The application
 * passes a REGISTRY module (see src/judge/registry.js) that lists the job types and
 * their handler functions. The worker threads load the same module.
 *
 * Division of labour:
 *   worker threads  -> claim jobs atomically and execute handlers (the parallel part)
 *   main thread     -> job records, classification, learning, retries,
 *                      the circuit breaker and crash recovery (the single-owner part)
 *
 * Keeping the learned statistics and the breaker in one owner is deliberate: they are
 * global state, and a single owner removes any need to lock them.
 *
 * Who may change a slot's status:
 *   workers      PENDING -> CLAIMING -> PROCESSING          (the claim, see shared.js)
 *   main thread  everything else (results, retries, timeouts, breaker, free/reuse)
 * Because the main thread is one thread, its own steps never race each other.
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
  F_TOKEN, F_ENQUEUED_AT, F_JOB_ID,
  C_SHUTDOWN, C_JOB_COUNT, C_CLAIM_WON, C_CLAIM_LOST, C_CLAIM_MISS, C_COMPLETIONS, C_FAULT_INJECT, C_CRASH_NEXT,
  MAX_JOBS, DEFAULT_AGING_MS, buildTypeTable,
  encodePayload, writePayloadBytes, signalWork, clampPriority, engineNow, elapsed
} = SH;
const { LearnedPolicy } = require('./policy');
const { CircuitBreaker, CLOSED, OPEN, HALF_OPEN, STATE_NAME } = require('./breaker');
const { redactPayload, redactError, isExpired } = require('./redact');
const { triage, remediate } = require('./recovery');
const { WriteAheadLog, replay } = require('./wal');

const DEFAULT_DATA_DIR = process.env.DATA_DIR || path.join(__dirname, '..', '..', 'data');
const VISIBILITY_TIMEOUT_MS = Number(process.env.VISIBILITY_TIMEOUT_MS || 12000);
const SWEEP_INTERVAL_MS = 1000;
const IDEMPOTENCY_TTL_MS = Number(process.env.IDEMPOTENCY_TTL_MS || 24 * 60 * 60 * 1000);
const TERMINAL = ['completed', 'dead_letter', 'quarantined', 'skipped_dup'];
const COMPACT_EVERY = Number(process.env.WAL_COMPACT_EVERY || 5000);   // log lines between compactions

/** Thrown when the queue is too full to accept new work right now (HTTP 429). */
class BackpressureError extends Error {
  constructor(active, limit, retryAfterSeconds) {
    super(`queue is busy: ${active} active jobs (limit ${limit}) — retry in ${retryAfterSeconds}s`);
    this.name = 'BackpressureError';
    this.code = 'EQUEUEBUSY';
    this.retryAfterSeconds = retryAfterSeconds;
  }
}
/** Thrown while the engine is shutting down (HTTP 503). */
class ShuttingDownError extends Error {
  constructor() { super('the queue is shutting down and not accepting new jobs'); this.name = 'ShuttingDownError'; this.code = 'ESHUTTINGDOWN'; }
}
/** Thrown when a job could not be written to the job log, so it was NOT accepted (HTTP 503). */
class PersistError extends Error {
  constructor(cause) { super(`could not save the job to the job log (${cause.code || cause.message}) — it was not accepted`); this.name = 'PersistError'; this.code = 'EPERSIST'; this.cause = cause; }
}

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

/** Pool size follows the machine, not a magic number. */
function defaultWorkerCount() {
  if (process.env.WORKERS) return Math.max(1, Number(process.env.WORKERS));
  const cores = typeof os.availableParallelism === 'function' ? os.availableParallelism() : os.cpus().length;
  return Math.max(2, cores - 1); // one core left for the main thread + HTTP server
}

/**
 * The job run limit must stay safely BELOW the visibility timeout.
 *
 * If a job were allowed to run longer than the visibility timeout, the main thread
 * would decide it was lost and give it to another thread while the first was still
 * working: two threads, one job. So the limit is the visibility timeout minus a
 * safety margin (3 s at the default 12 s, i.e. a 9 s limit). A larger value asked for
 * in config is cut down to fit, never the other way round.
 */
function safeJobTimeout(visibilityMs, requestedMs) {
  const margin = Math.min(3000, Math.round(visibilityMs / 3));
  const ceiling = Math.max(100, visibilityMs - margin);
  if (!requestedMs) return { jobTimeoutMs: ceiling, capped: false, ceiling };
  return { jobTimeoutMs: Math.min(requestedMs, ceiling), capped: requestedMs > ceiling, ceiling };
}

class Engine extends EventEmitter {
  constructor(opts = {}) {
    super();
    if (!opts.registry) throw new Error('Engine needs opts.registry: the path of a module exporting { types, handlers }');
    this.registryPath = require.resolve(opts.registry);
    const registry = require(this.registryPath);
    this.typeDefs = registry.types.map((t) => ({ name: t.name, queue: t.queue, cpuBound: !!t.cpuBound }));
    this.T = buildTypeTable(this.typeDefs);
    this.dataDir = opts.dataDir || DEFAULT_DATA_DIR;
    // Plain settings the application wants every handler to see (as ctx.config).
    this.appConfig = { dataDir: this.dataDir, ...(opts.appConfig || {}) };

    this.epoch = Date.now();
    this.arenaSlots = opts.arenaSlots || MAX_JOBS;
    this.shared = createSharedState(this.arenaSlots, this.T.TYPES.length);
    this.v = views(this.shared);

    this.workerCount = opts.workerCount || defaultWorkerCount();
    this.poolRule = process.env.WORKERS ? `WORKERS=${process.env.WORKERS}`
      : opts.workerCount ? (opts.poolRule || `set by the application = ${this.workerCount}`)
        : `max(2, availableParallelism() - 1) = ${this.workerCount}`;
    this.ioConcurrency = Number(process.env.IO_CONCURRENCY || opts.ioConcurrency || 4);
    // Contention test instrument: make every thread race for the same slot.
    this.stampede = opts.stampede !== undefined ? !!opts.stampede : process.env.STAMPEDE === '1';
    this.visibilityTimeoutMs = opts.visibilityTimeoutMs || VISIBILITY_TIMEOUT_MS;
    const jt = safeJobTimeout(this.visibilityTimeoutMs, opts.jobTimeoutMs || Number(process.env.JOB_TIMEOUT_MS) || 0);
    this.jobTimeoutMs = jt.jobTimeoutMs;
    this.jobTimeoutCapped = jt.capped;
    this.agingMs = opts.agingMs || DEFAULT_AGING_MS;
    this.sweepIntervalMs = opts.sweepIntervalMs || SWEEP_INTERVAL_MS;
    this.idempotencyTtlMs = opts.idempotencyTtlMs || IDEMPOTENCY_TTL_MS;

    this.policy = new LearnedPolicy(opts.policyFile === null ? null : (opts.policyFile || path.join(this.dataDir, 'policy.json')));
    this.breaker = new CircuitBreaker(this.v, this.T.TYPES, opts.breaker || {});

    // ---- slots vs jobs ----------------------------------------------------
    this.slotJob = new Int32Array(this.arenaSlots).fill(-1); // slot -> job id (-1 = free)
    this.freeSlots = [];                                     // finished slots, ready for reuse
    this.highWater = 0;                                      // slots ever used

    this.records = new Map();          // jobId -> record (payload, errors, result, history)
    this.idempotency = new Map();      // key -> { jobId, at }
    this.workers = new Map();          // workerId -> Worker
    this.completionCounts = new Map(); // jobId -> how many results were ACCEPTED for it
    this.perWorker = new Map();        // workerId -> { won, lost, done, failed, late, threadId }
    this.totals = this._emptyTotals(); // lifetime terminal counts (survive record expiry)
    this.events = [];                  // recent engine events for the dashboard
    this.incidents = [];               // terminal failures, explained
    this.incidentSeq = 0;
    this.claimingSeen = new Map();     // slot -> token, for a claim that never finished
    this.nextId = 0;                   // next JOB id (ever-increasing, unlike slots)
    this.ticks = 0;
    this.readyWorkers = new Set();     // workers that have finished starting up
    this._readyWaiters = [];
    this.started = false;
    this.draining = false;

    // ---- backpressure (#15) ---------------------------------------------------
    // Start refusing new work at 80% of the arena, accept again below 60%. The gap
    // between the two (hysteresis) stops the queue flipping open/closed on every job.
    const bp = opts.backpressure === false ? null : (opts.backpressure || {});
    this.bpEnabled = !!bp;
    const hiFrac = bp && bp.high !== undefined ? bp.high : Number(process.env.BACKPRESSURE_HIGH || 0.8);
    const loFrac = bp && bp.low !== undefined ? bp.low : Number(process.env.BACKPRESSURE_LOW || 0.6);
    this.bpHigh = Math.max(1, Math.floor(this.arenaSlots * hiFrac));
    this.bpLow = Math.max(0, Math.min(this.bpHigh - 1, Math.floor(this.arenaSlots * loFrac)));
    this.rejecting = false;
    this.rejectedTotal = 0;
    this.drainRate = 0;                // finished jobs per second, smoothed
    this._lastFinishedCount = 0;
    this._lastRateAt = Date.now();

    // ---- durability (#14) -----------------------------------------------------
    this.backlog = [];                 // restored jobs waiting for a free slot
    this.persistErrors = 0;
    this.restoreReport = null;
    this.wal = null;
    if (opts.walFile) {
      this.wal = new WriteAheadLog(opts.walFile, { fsync: opts.walFsync, fsyncIntervalMs: opts.walFsyncIntervalMs });
      this.compactEvery = opts.walCompactEvery || COMPACT_EVERY;
      this._restoreFromLog();
    }
  }

  _emptyTotals() {
    const byQueue = Object.fromEntries(this.T.QUEUES.map((q) => [q, { done: 0, failed: 0 }]));
    return {
      completed: 0, dead_letter: 0, quarantined: 0, skipped_dup: 0,
      distinctCompleted: 0, duplicateCompletions: 0, lateResultsRejected: 0,
      visibilityRequeues: 0, crashRequeues: 0, byQueue
    };
  }

  // ---------------------------------------------------------------- lifecycle

  start() {
    if (this.started) return;
    fs.mkdirSync(this.dataDir, { recursive: true });
    this.started = true;
    for (let i = 1; i <= this.workerCount; i++) this._spawn(i);
    this.sweepTimer = setInterval(() => this._tick(), this.sweepIntervalMs);
    const cores = typeof os.availableParallelism === 'function' ? os.availableParallelism() : os.cpus().length;
    this.log('engine', `started with ${this.workerCount} worker threads (machine reports ${cores} available cores), io concurrency ${this.ioConcurrency} per thread`);
    this.log('engine', `job run limit ${this.jobTimeoutMs}ms, safely below the ${this.visibilityTimeoutMs}ms visibility timeout` +
      (this.jobTimeoutCapped ? ' (the configured JOB_TIMEOUT_MS was too close to the visibility timeout, so it was cut down)' : ''));
  }

  /**
   * Resolves once every worker thread has started and said "ready". Starting a thread
   * means loading its modules, which takes a moment (much longer on a slow disk), so
   * callers that need the pool running should wait for this instead of guessing.
   */
  whenReady(timeoutMs = 60000) {
    if (this.readyWorkers.size >= this.workerCount) return Promise.resolve(true);
    return new Promise((resolve) => {
      const t = setTimeout(() => resolve(false), timeoutMs);
      this._readyWaiters.push(() => { clearTimeout(t); resolve(true); });
    });
  }

  async stop() {
    this.started = false;
    Atomics.store(this.v.ctrl, C_SHUTDOWN, 1);
    signalWork(this.v);
    clearInterval(this.sweepTimer);
    this.policy.save();
    await Promise.all([...this.workers.values()].map((w) => w.terminate().catch(() => {})));
    this.workers.clear();
    if (this.wal) this.wal.close();
  }

  /** How many jobs a thread is working on right now. */
  inFlight() {
    let n = 0;
    for (let slot = 0; slot < this.highWater; slot++) {
      const st = Atomics.load(this.v.slots, base(slot) + F_STATUS);
      if (st === S.PROCESSING || st === S.CLAIMING) n++;
    }
    return n;
  }

  /**
   * GRACEFUL SHUTDOWN (#16).
   *
   *   1. stop taking new jobs (enqueue now refuses)
   *   2. tell the threads to stop claiming — but let the jobs they hold finish
   *   3. wait up to `timeoutMs`; the default is longer than the job run limit, so in
   *      practice every running job finishes or hits its limit — nothing is cut off
   *   4. anything still running after that is handed back as pending, and because it
   *      is in the job log it will run after the next start
   *   5. write everything to disk, close the log, stop the threads
   *
   * Like a restaurant at closing time: lock the door to new guests, let the tables
   * that are eating finish, then switch off the lights.
   */
  async drain({ timeoutMs } = {}) {
    if (this.draining) return this._drainResult || { finished: 0, handedBack: 0 };
    const limit = timeoutMs !== undefined ? timeoutMs : this.jobTimeoutMs + 1500;
    this.draining = true;
    this.started = false;                              // threads that end are not respawned
    Atomics.store(this.v.ctrl, C_SHUTDOWN, 1);         // threads: stop claiming new jobs
    signalWork(this.v);

    const before = this.inFlight();
    this.log('shutdown', `stopping: no new jobs accepted; waiting up to ${limit}ms for ${before} running job(s) to finish`);
    const until = Date.now() + limit;
    while (this.inFlight() > 0 && Date.now() < until) await sleep(25);

    // Hand back whatever is still running.
    let handedBack = 0;
    for (let slot = 0; slot < this.highWater; slot++) {
      const b = base(slot);
      for (let spins = 0; spins < 1e6; spins++) {
        const st = Atomics.load(this.v.slots, b + F_STATUS);
        if (st === S.CLAIMING) continue;
        if (st === S.PROCESSING && this.slotJob[slot] >= 0 &&
            Atomics.compareExchange(this.v.slots, b + F_STATUS, S.PROCESSING, S.PENDING) === S.PROCESSING) {
          handedBack++;
          const rec = this.records.get(this.slotJob[slot]);
          if (rec) rec.history.push({ at: Date.now(), what: 'handed back at shutdown (still running when the wait ran out) — it will run after the next start' });
        }
        break;
      }
    }
    const finished = before - handedBack;
    this.log('shutdown', `${finished} running job(s) finished, ${handedBack} handed back; job log saved`);
    if (this.wal) { try { this._compact(); } catch (e) { this.log('persist_error', `could not compact the job log at shutdown: ${e.message}`); } }
    await this.stop();
    this._drainResult = { finished, handedBack };
    return this._drainResult;
  }

  _spawn(workerId) {
    const w = new Worker(path.join(__dirname, 'worker.js'), {
      workerData: {
        shared: this.shared, workerId,
        registryPath: this.registryPath, typeDefs: this.typeDefs, appConfig: this.appConfig,
        ioConcurrency: this.ioConcurrency, epoch: this.epoch,
        stampede: this.stampede, jobTimeoutMs: this.jobTimeoutMs, agingMs: this.agingMs
      }
    });
    if (!this.perWorker.has(workerId)) this.perWorker.set(workerId, { won: 0, lost: 0, done: 0, failed: 0, late: 0, threadId: null });

    w.on('message', (m) => this._onWorkerMessage(m));
    w.on('error', (e) => {
      this.log('worker_error', `worker ${workerId} errored: ${e.message}`);
      this._recoverWorkerJobs(workerId, `thread error: ${e.message}`);
    });
    w.on('exit', (code) => {
      // FAST PATH crash recovery: the thread is gone, so every job it held is
      // definitely abandoned. Find them in shared memory (CLAIMED_BY = this worker)
      // and requeue them now, instead of waiting for the visibility timeout.
      this.readyWorkers.delete(workerId);
      if (this.started) this._recoverWorkerJobs(workerId, `thread exited with code ${code}`);
      this.workers.delete(workerId);
      if (this.started) {
        this.log('respawn', `worker ${workerId} died (exit ${code}) — respawning it`);
        setTimeout(() => { if (this.started) this._spawn(workerId); }, 150);
      }
    });

    this.workers.set(workerId, w);
  }

  // ------------------------------------------------------------- slot arena

  _allocSlot() {
    if (this.freeSlots.length) return this.freeSlots.pop();
    if (this.highWater < this.arenaSlots) {
      const slot = this.highWater++;
      Atomics.store(this.v.ctrl, C_JOB_COUNT, this.highWater);
      return slot;
    }
    return -1;
  }

  /** Give a finished job's slot back. Its claim token is NOT reset (see fencing). */
  _freeSlot(slot) {
    Atomics.store(this.v.slots, base(slot) + F_STATUS, S.EMPTY);
    Atomics.store(this.v.payloadLens, slot, 0);
    this.slotJob[slot] = -1;
    this.freeSlots.push(slot);
  }

  activeJobs() { return this.highWater - this.freeSlots.length; }

  // ------------------------------------------------------------- job creation

  /**
   * Put a job on a queue.
   * @returns { id, skipped } — skipped=true when the idempotency key was already seen.
   */
  enqueue(type, payload = {}, opts = {}) {
    if (!(type in this.T.TYPE_ID)) throw new Error(`unknown job type "${type}"`);
    if (this.draining) throw new ShuttingDownError();
    const now = Date.now();

    // Idempotency: the same logical unit of work must never run twice. A duplicate
    // needs no slot at all — it is recorded and finished on the spot.
    const key = opts.idempotencyKey || null;
    const seen = key ? this.idempotency.get(key) : null;
    if (seen && now - seen.at < this.idempotencyTtlMs) {
      const id = this.nextId++;
      this.records.set(id, {
        id, type, queue: this.T.TYPE_QUEUE[type], payload: redactPayload(payload),
        idempotencyKey: key, duplicateOf: seen.jobId, priority: clampPriority(opts.priority),
        slot: null, status: 'skipped_dup',
        createdAt: now, finishedAt: now,
        attempts: 0, errors: [], result: null, history: [
          { at: now, what: `skipped: idempotency key "${key}" already belongs to job #${seen.jobId}` }
        ]
      });
      this.totals.skipped_dup++;
      this.log('idempotency', `job #${id} skipped — duplicate of #${seen.jobId} (key ${key})`);
      return { id, skipped: true, duplicateOf: seen.jobId };
    }

    // Backpressure: refuse new work early, with a time to come back, instead of
    // accepting everything until the arena is completely full.
    if (this._overloaded()) {
      this.rejectedTotal++;
      throw new BackpressureError(this.activeJobs() + this.backlog.length, this.bpHigh, this._retryAfterSeconds());
    }

    // Check the payload BEFORE taking a slot, so a rejected job leaks nothing.
    const bytes = encodePayload(payload);
    const slot = this._allocSlot();
    if (slot < 0) {
      throw new Error(`job arena full: all ${this.arenaSlots} slots hold active jobs (finished jobs free their slot automatically)`);
    }

    const id = this.nextId;
    const priority = clampPriority(opts.priority);

    // WRITE-AHEAD: the job is written to the log BEFORE it is accepted. If that write
    // fails, the job is refused and nothing is left half-created.
    if (this.wal) {
      try {
        this.wal.append({ op: 'add', id, type, payload, priority, key, at: now });
      } catch (e) {
        this._freeSlot(slot);
        this.persistErrors++;
        this.log('persist_error', `job refused: could not write it to the job log (${e.code || e.message})`);
        throw new PersistError(e);
      }
    }
    this.nextId++;

    this._place(slot, { id, type, payload, bytes, priority, key, createdAt: now, attempts: 0, nextWall: 0, restored: false });
    if (key) this.idempotency.set(key, { jobId: id, at: now });
    return { id, skipped: false };
  }

  /** Put an accepted (or restored) job into a slot and make it visible to the threads. */
  _place(slot, j) {
    const b = base(slot);
    const now = Date.now();
    writePayloadBytes(this.v, slot, j.bytes || encodePayload(j.payload));
    Atomics.store(this.v.slots, b + F_ATTEMPTS, j.attempts || 0);
    Atomics.store(this.v.slots, b + F_CLAIMED_BY, 0);
    Atomics.store(this.v.slots, b + F_CLAIMED_AT, 0);
    const waitMs = j.nextWall ? j.nextWall - now : 0;
    Atomics.store(this.v.slots, b + F_NEXT_RUN_AT, waitMs > 0 ? (engineNow(this.epoch) + waitMs) | 0 : 0);
    Atomics.store(this.v.slots, b + F_PRIORITY, j.priority);
    Atomics.store(this.v.slots, b + F_TYPE_ID, this.T.TYPE_ID[j.type]);
    Atomics.store(this.v.slots, b + F_QUEUE_ID, this.T.QUEUE_ID[this.T.TYPE_QUEUE[j.type]]);
    Atomics.store(this.v.slots, b + F_ENQUEUED_AT, engineNow(this.epoch));
    Atomics.store(this.v.slots, b + F_JOB_ID, j.id);
    this.slotJob[slot] = j.id;

    // Held if the breaker is anything but closed: while half-open, only the single
    // probe job released by the sweep may run. A restored retry keeps its wait.
    const held = this.breaker.state(j.type) !== CLOSED;
    const status = held ? S.BREAKER_HELD : (waitMs > 0 ? S.RETRY_WAIT : S.PENDING);

    const existing = this.records.get(j.id);
    const what = j.restored
      ? `restored after a restart (${j.attempts} attempt(s) so far${waitMs > 0 ? `, retry due in ${Math.round(waitMs / 1000)}s` : ''})`
      : (held ? 'created but held by the circuit breaker' : `created, pending (priority ${j.priority})`);
    if (existing) {
      existing.slot = slot; existing.status = null;
      existing.history.push({ at: now, what: 'got a free slot after the restart' });
    } else {
      this.records.set(j.id, {
        id: j.id, type: j.type, queue: this.T.TYPE_QUEUE[j.type], priority: j.priority, slot, status: null,
        payload: redactPayload(j.payload), rawPayload: j.payload,
        idempotencyKey: j.key, duplicateOf: null,
        createdAt: j.createdAt, finishedAt: null,
        attempts: j.attempts || 0, errors: [], result: null,
        firstFailureAt: null, restored: !!j.restored, history: [{ at: now, what }]
      });
    }

    // Publishing the status LAST is what makes every field above visible to a worker
    // before it can possibly claim the job.
    Atomics.store(this.v.slots, b + F_STATUS, status);
    if (status === S.PENDING) signalWork(this.v);
  }

  // ------------------------------------------------------------ backpressure

  /** Is the queue too full to take new work? Uses two marks so it does not flap. */
  _overloaded() {
    if (!this.bpEnabled) return false;
    const active = this.activeJobs() + this.backlog.length;
    if (!this.rejecting && active >= this.bpHigh) {
      this.rejecting = true;
      this.log('backpressure', `${active} active jobs reached the limit of ${this.bpHigh} — refusing new jobs (HTTP 429) until it drops to ${this.bpLow}`);
    } else if (this.rejecting && active <= this.bpLow) {
      this.rejecting = false;
      this.log('backpressure', `back down to ${active} active jobs — accepting new jobs again`);
    }
    return this.rejecting;
  }

  /** How long a refused caller should wait: the time to drain back to the low mark at the measured rate. */
  _retryAfterSeconds() {
    const excess = Math.max(1, this.activeJobs() + this.backlog.length - this.bpLow);
    if (this.drainRate <= 0) return 5;
    return Math.max(1, Math.min(60, Math.ceil(excess / this.drainRate)));
  }

  _updateDrainRate() {
    const now = Date.now();
    const done = this.totals.completed + this.totals.dead_letter + this.totals.quarantined;
    const secs = (now - this._lastRateAt) / 1000;
    if (secs <= 0) return;
    const instant = (done - this._lastFinishedCount) / secs;
    this.drainRate = this.drainRate === 0 ? instant : this.drainRate + 0.3 * (instant - this.drainRate);
    this._lastFinishedCount = done;
    this._lastRateAt = now;
  }

  // -------------------------------------------------------------- durability

  /** Read the job log and put every unfinished job back. Runs once, at construction. */
  _restoreFromLog() {
    let read;
    try {
      this.wal.open();
      read = this.wal.read();
    } catch (e) {
      // Without a working log we must not pretend jobs are safe.
      try { this.wal.close(); } catch { /* release the lock if we took it */ }
      if (e.code === 'EWALLOCKED') throw e;
      const err = new Error(`cannot open the job log ${this.wal.file}: ${e.code || e.message}`);
      err.code = e.code;
      throw err;
    }
    const { jobs, keys, maxId } = replay(read.records);
    if (maxId + 1 > this.nextId) this.nextId = maxId + 1;

    const now = Date.now();
    for (const [k, v] of keys) if (now - v.at < this.idempotencyTtlMs) this.idempotency.set(k, v);

    let restored = 0, skipped = 0;
    for (const j of [...jobs.values()].sort((a, b) => a.id - b.id)) {
      if (!(j.type in this.T.TYPE_ID)) { skipped++; continue; }
      let bytes;
      try { bytes = encodePayload(j.payload); } catch { skipped++; continue; }
      const job = { ...j, bytes, priority: clampPriority(j.priority), createdAt: j.at, nextWall: j.next, restored: true };
      const slot = this._allocSlot();
      if (slot < 0) { this._addToBacklog(job); continue; }
      this._place(slot, job);
      restored++;
    }

    this.restoreReport = {
      restored, waitingForSlot: this.backlog.length, skipped,
      corruptLines: read.corrupt, linesRead: read.lines, idempotencyKeys: this.idempotency.size
    };
    if (restored || this.backlog.length || read.corrupt || skipped) {
      this.log('restore', `job log replayed: ${restored} unfinished job(s) restored` +
        (this.backlog.length ? `, ${this.backlog.length} waiting for a free slot` : '') +
        (skipped ? `, ${skipped} unreadable job(s) skipped` : '') +
        (read.corrupt ? `, ${read.corrupt} damaged line(s) ignored (e.g. a write cut off by a crash)` : ''));
    }
    // Start from a clean, compact log.
    try { this._compact(); } catch (e) { this.log('persist_error', `could not compact the job log: ${e.message}`); }
  }

  _addToBacklog(job) {
    this.backlog.push(job);
    if (!this.records.has(job.id)) {
      this.records.set(job.id, {
        id: job.id, type: job.type, queue: this.T.TYPE_QUEUE[job.type], priority: job.priority, slot: null, status: 'pending',
        payload: redactPayload(job.payload), rawPayload: job.payload, idempotencyKey: job.key, duplicateOf: null,
        createdAt: job.createdAt, finishedAt: null, attempts: job.attempts || 0, errors: [], result: null,
        firstFailureAt: null, restored: true,
        history: [{ at: Date.now(), what: 'restored after a restart; waiting for a free slot' }]
      });
    }
  }

  /** Restored jobs that did not fit get a slot as soon as one frees up. */
  _admitBacklog() {
    while (this.backlog.length) {
      const slot = this._allocSlot();
      if (slot < 0) return;
      this._place(slot, this.backlog.shift());
    }
  }

  /** Write one line to the job log; a failure is counted and logged, never thrown. */
  _persist(record) {
    if (!this.wal) return;
    try {
      this.wal.append(record);
    } catch (e) {
      this.persistErrors++;
      this.log('persist_error', `could not write "${record.op}" for job #${record.id} to the job log (${e.code || e.message}); after a restart this job may run again`);
    }
  }

  /** Everything still unfinished, as log records: the content of a compacted log. */
  _snapshot() {
    const out = [{ op: 'ids', next: this.nextId }];
    const active = new Set();
    const nowOff = engineNow(this.epoch);
    for (let slot = 0; slot < this.highWater; slot++) {
      const id = this.slotJob[slot];
      if (id < 0) continue;
      const rec = this.records.get(id);
      if (!rec) continue;
      const b = base(slot);
      active.add(id);
      const st = Atomics.load(this.v.slots, b + F_STATUS);
      const nextWall = st === S.RETRY_WAIT
        ? Date.now() + Math.max(0, elapsed(Atomics.load(this.v.slots, b + F_NEXT_RUN_AT), nowOff)) : 0;
      out.push({ op: 'add', id, type: rec.type, payload: rec.rawPayload || {}, priority: rec.priority || 0,
        key: rec.idempotencyKey || null, at: rec.createdAt,
        attempts: Atomics.load(this.v.slots, b + F_ATTEMPTS), next: nextWall });
    }
    for (const j of this.backlog) {
      active.add(j.id);
      out.push({ op: 'add', id: j.id, type: j.type, payload: j.payload, priority: j.priority, key: j.key || null, at: j.createdAt, attempts: j.attempts || 0, next: j.nextWall || 0 });
    }
    const now = Date.now();
    for (const [key, v] of this.idempotency) {
      if (!active.has(v.jobId) && now - v.at < this.idempotencyTtlMs) out.push({ op: 'key', key, id: v.jobId, at: v.at });
    }
    return out;
  }

  /** Rewrite the log so it holds only unfinished work (atomic replace). */
  _compact() {
    if (!this.wal || !this.wal.isOpen) return;
    this.wal.rewrite(this._snapshot());
  }

  persistenceStatus() {
    return {
      enabled: !!this.wal,
      file: this.wal ? path.basename(this.wal.file) : null,
      fsync: this.wal ? this.wal.fsyncMode : null,
      logBytes: this.wal ? this.wal.bytes : 0,
      linesSinceCompact: this.wal ? this.wal.linesSinceCompact : 0,
      writeErrors: this.persistErrors,
      lastRestore: this.restoreReport,
      waitingForSlot: this.backlog.length
    };
  }

  intakeStatus() {
    return {
      enabled: this.bpEnabled,
      active: this.activeJobs() + this.backlog.length,
      high: this.bpHigh, low: this.bpLow,
      accepting: !this.rejecting && !this.draining,
      draining: this.draining,
      rejectedTotal: this.rejectedTotal,
      drainRatePerSec: +this.drainRate.toFixed(1)
    };
  }

  /** Current status name of a job, whether it is still active or already finished. */
  statusOf(id) {
    const rec = this.records.get(id);
    if (!rec) return null;
    if (rec.slot === null || rec.slot === undefined) return rec.status;
    const st = Atomics.load(this.v.slots, base(rec.slot) + F_STATUS);
    return st === S.CLAIMING ? 'processing' : STATUS_NAME[st];
  }

  /** A job reached a terminal state: record it, count it, and free its slot. */
  _finish(rec, slot, statusName) {
    this._persist({ op: 'done', id: rec.id, s: statusName });
    this.totals[statusName]++;
    if (statusName === 'completed') this.totals.byQueue[rec.queue].done++;
    else this.totals.byQueue[rec.queue].failed++;
    rec.status = statusName;
    rec.finishedAt = Date.now();
    rec.attempts = Atomics.load(this.v.slots, base(slot) + F_ATTEMPTS);
    rec.slot = null;
    this._freeSlot(slot);
    this.emit('finished', rec);
  }

  // -------------------------------------------------- worker message handling

  _onWorkerMessage(m) {
    if (!m) return;
    switch (m.t) {
      case 'ready': {
        const pw = this.perWorker.get(m.workerId); if (pw) pw.threadId = m.threadId;
        this.readyWorkers.add(m.workerId);
        this.log('worker', `worker ${m.workerId} ready (OS thread ${m.threadId}, pid ${m.pid})`);
        if (this.readyWorkers.size >= this.workerCount) {
          for (const w of this._readyWaiters.splice(0)) w();
        }
        return;
      }
      case 'stat': {
        const pw = this.perWorker.get(m.workerId);
        if (pw) { pw.won += m.won; pw.lost += m.lost; }
        return;
      }
      case 'crashing': {
        this.log('crash', `worker ${m.workerId} (thread ${m.threadId}) killed deliberately while holding job #${this.slotJob[m.slot]}`);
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

  /**
   * FENCING — is this result still allowed to count?
   *
   * Accept a result only if the slot is still PROCESSING under the SAME claim token
   * the worker was given. If the job was requeued after a timeout (and maybe claimed
   * again by another thread), the token has moved on and this late result is
   * rejected — it can no longer overwrite the newer attempt.
   *
   * Like a hotel key card: when the room is given to someone else the lock is
   * re-coded, and the old card simply stops opening it.
   */
  _fence(m) {
    const b = base(m.slot);
    const jobId = this.slotJob[m.slot];
    const st = Atomics.load(this.v.slots, b + F_STATUS);
    const tok = Atomics.load(this.v.slots, b + F_TOKEN);
    if (jobId >= 0 && jobId === m.jobId && st === S.PROCESSING && tok === m.token) return jobId;

    this.totals.lateResultsRejected++;
    const pw = this.perWorker.get(m.workerId); if (pw) pw.late++;
    const rec = this.records.get(m.jobId);
    const why = `late "${m.t}" from worker ${m.workerId} (attempt ${m.attempts}, claim token ${m.token}) rejected — that claim was superseded`;
    if (rec) rec.history.push({ at: Date.now(), what: why });
    this.log('fenced', `job #${m.jobId}: ${why}`);
    this.emit('change');
    return null;
  }

  _onDone(m) {
    const jobId = this._fence(m);
    if (jobId === null) return;
    const rec = this.records.get(jobId);

    // ---- the duplicate-completion audit -----------------------------------
    // Counts ACCEPTED results per job. If the claim or the fencing were broken, two
    // results for one job would get through and this would exceed 1.
    const count = (this.completionCounts.get(jobId) || 0) + 1;
    this.completionCounts.set(jobId, count);
    Atomics.add(this.v.ctrl, C_COMPLETIONS, 1);
    if (count === 1) this.totals.distinctCompleted++;
    else {
      this.totals.duplicateCompletions++;
      this.log('AUDIT_FAILURE', `job #${jobId} was completed ${count} times — the atomic claim did not hold`);
    }

    const pw = this.perWorker.get(m.workerId); if (pw) pw.done++;

    if (rec) {
      rec.result = m.result;
      rec.workerId = m.workerId;
      rec.threadId = m.threadId;
      rec.elapsedMs = m.elapsedMs;
      rec.history.push({ at: Date.now(), what: `completed by worker ${m.workerId} (thread ${m.threadId}) in ${m.elapsedMs}ms on attempt ${m.attempts}` });
      this._finish(rec, m.slot, 'completed');
    } else {
      this._freeSlot(m.slot);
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

    this.emit('change');
  }

  _onFail(m) {
    const jobId = this._fence(m);
    if (jobId === null) return;
    const rec = this.records.get(jobId);
    const b = base(m.slot);
    const pw = this.perWorker.get(m.workerId); if (pw) pw.failed++;

    const err = m.err || { name: 'Error', message: 'unknown' };
    const target = err.host || m.type;
    // An HTTP failure has no OS code, so it is identified by its status instead.
    const errKey = LearnedPolicy.codeOf(err);

    // ---- step 1: triage — whose fault is this? -----------------------------
    const ctx = { ...this.policy.typeContext(m.type), jobType: m.type };
    const verdict = triage(err, ctx, this.policy);

    this.policy.recordRun(m.type, true);
    // `attempts === 1` means this is the job's FIRST failure, i.e. a new episode.
    this.policy.recordFailure(errKey, target, m.attempts === 1);

    // ---- step 2: remediation — what should be done about it? --------------
    const attempts = m.attempts;
    const decision = remediate(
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
      Atomics.store(this.v.slots, b + F_NEXT_RUN_AT, (engineNow(this.epoch) + waitMs) | 0);
      Atomics.store(this.v.slots, b + F_STATUS, S.RETRY_WAIT);
      this._persist({ op: 'retry', id: jobId, attempts, next: Date.now() + waitMs });
      if (rec) rec.history.push({
        at: Date.now(),
        what: `attempt ${attempts} failed with ${err.code || err.name} — ${verdict.classification}; retry ${attempts + 1}/${decision.maxAttempts} in ${waitMs}ms (${decision.policySource} policy: ${decision.policyWhy})`
      });
      this.log('retry', `job #${jobId} (${m.type}) ${err.code || err.name} -> ${verdict.classification}, retrying in ${waitMs}ms [${decision.policySource}]`);
    } else {
      // Terminal. Where it lands depends on WHY it failed.
      const finalName = verdict.classification === 'bad_data' ? 'quarantined' : 'dead_letter';
      this.policy.recordPermanentFailure(errKey, target);
      if (rec) {
        rec.history.push({
          at: Date.now(),
          what: `gave up after ${attempts} attempt(s) — ${finalName} (${verdict.classification}: ${verdict.reason})`
        });
        this._finish(rec, m.slot, finalName);
      } else {
        this._freeSlot(m.slot);
      }
      this.log(finalName, `job #${jobId} (${m.type}) -> ${finalName} after ${attempts} attempt(s): ${err.code || err.name}`);
      this._recordIncident(jobId, err, verdict, decision);
    }

    this.emit('change');
  }

  // --------------------------------------------------------------- incidents

  /** A job gave up for good: keep a short, readable explanation for the operator. */
  _recordIncident(jobId, err, verdict, decision) {
    const rec = this.records.get(jobId);
    const incident = {
      id: ++this.incidentSeq,
      at: new Date().toISOString(),
      jobId,
      jobType: rec ? rec.type : null,
      attempts: rec ? rec.attempts : null,
      error: redactError(err),
      classification: verdict.classification,
      reason: verdict.reason,
      action: decision.action,
      rationale: decision.rationale,
      breakerState: rec ? STATE_NAME[this.breaker.state(rec.type)] : null
    };
    if (rec) rec.incidentId = incident.id;
    this.incidents.unshift(incident);
    this.incidents = this.incidents.slice(0, 50);
    this.log('incident', `incident #${incident.id} for job #${jobId}: ${incident.classification} -> ${incident.action}`);
  }

  // ------------------------------------------------------- breaker hold/release

  _holdType(type) {
    let n = 0;
    for (let slot = 0; slot < this.highWater; slot++) {
      const b = base(slot);
      if (this.slotJob[slot] < 0 || Atomics.load(this.v.slots, b + F_TYPE_ID) !== this.T.TYPE_ID[type]) continue;
      if (Atomics.compareExchange(this.v.slots, b + F_STATUS, S.PENDING, S.BREAKER_HELD) === S.PENDING) n++;
    }
    if (n) this.log('breaker', `${n} pending "${type}" job(s) held back by the open circuit`);
  }

  _releaseHeld(type, limit = Infinity) {
    let n = 0;
    const nowOff = engineNow(this.epoch);
    for (let slot = 0; slot < this.highWater && n < limit; slot++) {
      const b = base(slot);
      if (this.slotJob[slot] < 0 || Atomics.load(this.v.slots, b + F_TYPE_ID) !== this.T.TYPE_ID[type]) continue;
      if (Atomics.load(this.v.slots, b + F_STATUS) !== S.BREAKER_HELD) continue;
      Atomics.store(this.v.slots, b + F_ENQUEUED_AT, nowOff);
      if (Atomics.compareExchange(this.v.slots, b + F_STATUS, S.BREAKER_HELD, S.PENDING) === S.BREAKER_HELD) n++;
    }
    if (n) { signalWork(this.v); this.log('breaker', `released ${n} held "${type}" job(s)`); }
    return n;
  }

  /**
   * Make a job claimable again (after backoff, a timeout or a crash). If its job
   * type is paused by the breaker it goes to BREAKER_HELD instead, so a half-open
   * breaker really does let exactly one probe through.
   */
  _makeClaimable(slot, from) {
    const b = base(slot);
    const type = this.T.TYPES[Atomics.load(this.v.slots, b + F_TYPE_ID)];
    const target = this.breaker.state(type) === CLOSED ? S.PENDING : S.BREAKER_HELD;
    Atomics.store(this.v.slots, b + F_ENQUEUED_AT, engineNow(this.epoch));
    return Atomics.compareExchange(this.v.slots, b + F_STATUS, from, target) === from;
  }

  // ---------------------------------------------------------- periodic upkeep

  _tick() {
    const nowOff = engineNow(this.epoch);
    let woke = false;
    this.ticks++;

    for (let slot = 0; slot < this.highWater; slot++) {
      const b = base(slot);
      const status = Atomics.load(this.v.slots, b + F_STATUS);
      const jobId = this.slotJob[slot];

      // a) backoff elapsed -> make it claimable again
      if (status === S.RETRY_WAIT && elapsed(nowOff, Atomics.load(this.v.slots, b + F_NEXT_RUN_AT)) >= 0) {
        if (this._makeClaimable(slot, S.RETRY_WAIT)) woke = true;
      }

      // b) visibility timeout: a job held too long is assumed lost (backstop path).
      //    Only PROCESSING is checked — never CLAIMING, whose timestamp is not written yet.
      if (status === S.PROCESSING) {
        if (jobId < 0) {
          // Defensive: a claim on a slot that belongs to no job. Empty it; it is
          // already on the free list (reset puts every slot there).
          Atomics.compareExchange(this.v.slots, b + F_STATUS, S.PROCESSING, S.EMPTY);
          continue;
        }
        const heldFor = elapsed(nowOff, Atomics.load(this.v.slots, b + F_CLAIMED_AT));
        if (heldFor > this.visibilityTimeoutMs && this._makeClaimable(slot, S.PROCESSING)) {
          const wid = Atomics.load(this.v.slots, b + F_CLAIMED_BY);
          const rec = this.records.get(jobId);
          if (rec) rec.history.push({ at: Date.now(), what: `visibility timeout: held ${heldFor}ms by worker ${wid} with no result — requeued` });
          this.totals.visibilityRequeues++;
          this.log('recovery', `job #${jobId} exceeded the ${this.visibilityTimeoutMs}ms visibility timeout under worker ${wid} — requeued`);
          woke = true;
        }
      }

      // c) a claim that never finished: CLAIMING lasts nanoseconds in a live thread,
      //    so seeing the same one on two sweeps means the thread died mid-claim.
      if (status === S.CLAIMING) {
        const tok = Atomics.load(this.v.slots, b + F_TOKEN);
        if (this.claimingSeen.get(slot) === tok) {
          if (Atomics.compareExchange(this.v.slots, b + F_STATUS, S.CLAIMING, S.PENDING) === S.CLAIMING) {
            this.log('recovery', `job #${jobId} was stuck mid-claim — requeued`);
            woke = true;
          }
          this.claimingSeen.delete(slot);
        } else {
          this.claimingSeen.set(slot, tok);
        }
      } else if (this.claimingSeen.has(slot)) {
        this.claimingSeen.delete(slot);
      }
    }

    // d) half-open probe: release exactly ONE held job per paused type
    for (const type of this.T.TYPES) {
      if (this.breaker.state(type) === OPEN && this.breaker.allows(type) && this.breaker.state(type) === HALF_OPEN) {
        const released = this._releaseHeld(type, 1);
        this.log('breaker', `half-open probe for "${type}": released ${released} job to test whether the fault is gone`);
      }
    }

    // e) retention: old finished records and old idempotency keys are dropped
    //    rather than kept forever.
    for (const [id, rec] of this.records) {
      if (isExpired(rec)) { this.records.delete(id); this.completionCounts.delete(id); }
    }
    if (this.ticks % 30 === 0) this._sweepMaps();

    // f) restored jobs waiting for a slot; drain rate for Retry-After; let the
    //    backpressure state fall back to "accepting" once below the low mark
    this._admitBacklog();
    this._updateDrainRate();
    this._overloaded();

    // g) keep the job log small: rewrite it with only unfinished work
    if (this.wal && this.wal.isOpen && this.wal.linesSinceCompact >= this.compactEvery) {
      try { this._compact(); } catch (e) { this.persistErrors++; this.log('persist_error', `job log compaction failed, keeping the old log: ${e.code || e.message}`); }
    }

    if (woke) signalWork(this.v);
    this.policy.save();
  }

  _sweepMaps(now = Date.now()) {
    let keys = 0;
    for (const [k, e] of this.idempotency) {
      if (now - e.at >= this.idempotencyTtlMs) { this.idempotency.delete(k); keys++; }
    }
    return { keys };
  }

  /** Fast-path crash recovery: a dead thread's jobs go back immediately. */
  _recoverWorkerJobs(workerId, why) {
    let n = 0;
    for (let slot = 0; slot < this.highWater; slot++) {
      const b = base(slot);
      if (this.slotJob[slot] < 0) continue;
      if (Atomics.load(this.v.slots, b + F_STATUS) !== S.PROCESSING) continue;
      if (Atomics.load(this.v.slots, b + F_CLAIMED_BY) !== workerId) continue;
      if (this._makeClaimable(slot, S.PROCESSING)) {
        n++;
        this.totals.crashRequeues++;
        const id = this.slotJob[slot];
        const rec = this.records.get(id);
        if (rec) rec.history.push({ at: Date.now(), what: `requeued immediately: ${why}` });
        this.log('recovery', `job #${id} requeued at once — ${why}`);
      }
    }
    if (n) { signalWork(this.v); this.emit('change'); }
    return n;
  }

  // ------------------------------------------------------------- demo levers

  /**
   * Chaos switch. While on, handlers see ctx.faultInjected = true and the registry
   * decides what breaks (in the judge: the C++ toolchain fails as if it were broken).
   */
  injectFault(on) {
    Atomics.store(this.v.ctrl, C_FAULT_INJECT, on ? 1 : 0);
    this.log('fault_injection', on
      ? 'fault INJECTED — the affected job type will now fail with a systemic error'
      : 'fault REMOVED — the next circuit-breaker probe should succeed and resume the job type');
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
    for (const name of Object.values(STATUS_NAME)) if (name !== 'claiming') c[name] = 0;
    for (let slot = 0; slot < this.highWater; slot++) {
      if (this.slotJob[slot] < 0) continue;
      const st = Atomics.load(this.v.slots, base(slot) + F_STATUS);
      const name = st === S.CLAIMING ? 'processing' : STATUS_NAME[st];
      if (name in c && !TERMINAL.includes(name)) c[name]++;
    }
    for (const t of TERMINAL) c[t] = this.totals[t];
    c.pending += this.backlog.length;     // restored jobs still waiting for a slot
    return c;
  }

  audit() {
    const offenders = [];
    for (const [id, n] of this.completionCounts) if (n > 1) offenders.push({ id, completions: n });
    const dupes = this.totals.duplicateCompletions;
    return {
      jobsCompleted: this.totals.distinctCompleted,
      totalCompletionReports: Atomics.load(this.v.ctrl, C_COMPLETIONS),
      duplicateCompletions: dupes,
      offenders,
      lateResultsRejected: this.totals.lateResultsRejected,
      visibilityRequeues: this.totals.visibilityRequeues,
      crashRequeues: this.totals.crashRequeues,
      claimsWon: Atomics.load(this.v.ctrl, C_CLAIM_WON),
      claimsLostToPeer: Atomics.load(this.v.ctrl, C_CLAIM_LOST),
      claimsMissed: Atomics.load(this.v.ctrl, C_CLAIM_MISS),
      claimAttempts: Atomics.load(this.v.ctrl, C_CLAIM_WON)
        + Atomics.load(this.v.ctrl, C_CLAIM_LOST)
        + Atomics.load(this.v.ctrl, C_CLAIM_MISS),
      verdict: dupes === 0 ? 'PASS — every job had exactly one result accepted' : 'FAIL — a job had more than one result accepted'
    };
  }

  jobs(limit = 120) {
    const out = [];
    const ids = [...this.records.keys()];
    for (let i = ids.length - 1; i >= 0 && out.length < limit; i--) {
      const id = ids[i];
      const rec = this.records.get(id);
      const active = rec.slot !== null && rec.slot !== undefined;
      const b = active ? base(rec.slot) : 0;
      out.push({
        id, type: rec.type, queue: rec.queue, priority: rec.priority ?? 0,
        status: this.statusOf(id),
        attempts: active ? Atomics.load(this.v.slots, b + F_ATTEMPTS) : rec.attempts,
        workerId: rec.workerId || (active ? Atomics.load(this.v.slots, b + F_CLAIMED_BY) : null) || null,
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
        incidentId: rec.incidentId || null
      });
    }
    return out;
  }

  stats() {
    const cores = typeof os.availableParallelism === 'function' ? os.availableParallelism() : os.cpus().length;
    const holding = new Map();
    const { QUEUES, TYPE_QUEUE } = this.T;
    const queues = Object.fromEntries(QUEUES.map((q) => [q, { queue: q, pending: 0, processing: 0, done: 0, failed: 0 }]));
    for (let slot = 0; slot < this.highWater; slot++) {
      if (this.slotJob[slot] < 0) continue;
      const b = base(slot);
      const s = Atomics.load(this.v.slots, b + F_STATUS);
      const q = queues[QUEUES[Atomics.load(this.v.slots, b + F_QUEUE_ID)]];
      if (s === S.PENDING || s === S.RETRY_WAIT || s === S.BREAKER_HELD) q.pending++;
      else if (s === S.PROCESSING || s === S.CLAIMING) {
        q.processing++;
        const w = Atomics.load(this.v.slots, b + F_CLAIMED_BY);
        holding.set(w, (holding.get(w) || 0) + 1);
      }
    }
    for (const j of this.backlog) queues[TYPE_QUEUE[j.type]].pending++;
    for (const q of QUEUES) {
      queues[q].done = this.totals.byQueue[q].done;
      queues[q].failed = this.totals.byQueue[q].failed;
    }
    return {
      machine: {
        cores, platform: `${os.platform()} ${os.arch()}`,
        workerThreads: this.workerCount,
        ioConcurrencyPerThread: this.ioConcurrency,
        poolRule: this.poolRule,
        visibilityTimeoutMs: this.visibilityTimeoutMs,
        jobTimeoutMs: this.jobTimeoutMs,
        priorityAgingMs: this.agingMs,
        arenaSlots: this.arenaSlots,
        arenaInUse: this.activeJobs(),
        stampede: this.stampede,
        pid: process.pid
      },
      counts: this.counts(),
      queues: Object.values(queues),
      workers: [...this.perWorker.entries()].map(([id, w]) => ({ workerId: id, ...w, alive: this.workers.has(id), holding: holding.get(id) || 0 })),
      audit: this.audit(),
      policy: this.policy.snapshot(),
      breaker: this.breaker.snapshot(),
      faultInjected: Atomics.load(this.v.ctrl, C_FAULT_INJECT) === 1,
      persistence: this.persistenceStatus(),
      intake: this.intakeStatus(),
      events: this.events.slice(0, 60),
      incidents: this.incidents.slice(0, 10)
    };
  }

  async reset() {
    for (let slot = 0; slot < this.highWater; slot++) {
      const b = base(slot);
      // Empty every slot with a CAS. A slot caught mid-claim (CLAIMING) is given a
      // moment to finish — that state lasts nanoseconds — then emptied too. The claim
      // TOKEN is deliberately left alone, so any result still in flight from before
      // the reset is rejected by fencing instead of landing on a new job.
      for (let spins = 0; spins < 1e6; spins++) {
        const st = Atomics.load(this.v.slots, b + F_STATUS);
        if (st === S.EMPTY) break;
        if (st === S.CLAIMING) continue;
        if (Atomics.compareExchange(this.v.slots, b + F_STATUS, st, S.EMPTY) === st) break;
      }
      Atomics.store(this.v.payloadLens, slot, 0);
      this.slotJob[slot] = -1;
    }
    this.freeSlots = [];
    for (let slot = this.highWater - 1; slot >= 0; slot--) this.freeSlots.push(slot);
    Atomics.store(this.v.ctrl, C_CLAIM_WON, 0);
    Atomics.store(this.v.ctrl, C_CLAIM_LOST, 0);
    Atomics.store(this.v.ctrl, C_CLAIM_MISS, 0);
    Atomics.store(this.v.ctrl, C_COMPLETIONS, 0);
    Atomics.store(this.v.ctrl, C_FAULT_INJECT, 0);
    this.records.clear();
    this.idempotency.clear();
    this.completionCounts.clear();
    this.claimingSeen.clear();
    this.totals = this._emptyTotals();
    this.incidents = [];
    this.events = [];
    for (const [, w] of this.perWorker) { w.won = 0; w.lost = 0; w.done = 0; w.failed = 0; w.late = 0; }
    this.breaker.reset();
    this.backlog = [];
    this.rejecting = false;
    if (this.wal && this.wal.isOpen) {
      try { this._compact(); } catch (e) { this.log('persist_error', `could not clear the job log: ${e.message}`); }
    }
    this.log('reset', 'all jobs cleared (the learned policy is kept — use /api/reset?policy=1 to clear that too)');
    this.emit('change');
  }
}

module.exports = { Engine, VISIBILITY_TIMEOUT_MS, defaultWorkerCount, safeJobTimeout, BackpressureError, ShuttingDownError, PersistError };
