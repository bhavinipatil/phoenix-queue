'use strict';
/**
 * worker.js — the entry point for ONE real OS thread.
 *
 * Several copies of this file run at the same instant on different CPU cores. They
 * share one block of memory and coordinate with nothing but atomic instructions:
 * no lock, no mutex, no coordinator process, no database.
 *
 * Each thread can run several I/O-bound jobs CONCURRENTLY, because a thread waiting
 * on I/O is doing nothing useful. CPU-bound jobs (judging a submission is one) get one
 * slot per thread, since more than one per core only causes context switching — and,
 * for a judge, would make measured run times unfair.
 *
 * The job handlers come from the application's registry module, whose path the main
 * thread passes in workerData. The worker itself knows nothing about what a job does.
 */

const { parentPort, workerData, threadId } = require('worker_threads');
const {
  views, base, S,
  F_STATUS, F_ATTEMPTS, F_TYPE_ID, F_PRIORITY, F_ENQUEUED_AT, F_JOB_ID,
  C_WORK_SIGNAL, C_SHUTDOWN, C_JOB_COUNT, C_FAULT_INJECT, C_CRASH_NEXT,
  buildTypeTable, readPayload, tryClaim, claimScore, engineNow, elapsed
} = require('./shared');
const { OPEN } = require('./breaker');
const { serialiseError } = require('./classify');

const { shared, workerId, registryPath, typeDefs, appConfig, ioConcurrency, epoch, stampede, jobTimeoutMs, agingMs } = workerData;
const v = views(shared);
const { TYPES, CPU_BOUND } = buildTypeTable(typeDefs);
const registry = require(registryPath);

function getHandler(type) {
  const h = registry.handlers[type];
  if (!h) {
    const e = new Error(`no handler registered for job type "${type}"`);
    e.name = 'NoHandlerError';
    e.code = 'ERR_NO_HANDLER';
    throw e;
  }
  return h;
}

// Test-only lever, never set by the server: lets a test freeze a thread on purpose
// to prove the fencing token works. Off unless PHOENIX_TEST_HOOKS=1.
const TEST_HOOKS = process.env.PHOENIX_TEST_HOOKS === '1';

/**
 * STAMPEDE MODE — the correctness test instrument.
 *
 * Every thread picks the same "best" job, and a short busy-spin widens the gap
 * between reading PENDING and running the CAS. That is the worst case for a claim,
 * and it is what the benchmark runs to show that no job is ever claimed twice.
 * This runs only in the benchmark, never in normal operation.
 */
const STAMPEDE = !!stampede;
const SPIN_ITERS = Number(process.env.CLAIM_SPIN_ITERS || 60000);
function widenRaceWindow() {
  let x = 0;
  for (let i = 0; i < SPIN_ITERS; i++) x += i % 7;
  return x;
}

function busyWait(ms) {
  const until = Date.now() + ms;
  while (Date.now() < until) { /* a frozen thread: no event loop, no messages */ }
}

const nowOffset = () => engineNow(epoch);
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

let inFlight = 0;
let cpuInFlight = 0;
let won = 0, lost = 0;
let alive = true;

/**
 * Pick the best claimable job: highest score = priority + waiting time / AGING_MS.
 * Ties go to the job that has waited longest (FIFO inside the same priority).
 */
function pickBest() {
  const count = Atomics.load(v.ctrl, C_JOB_COUNT);
  const now = nowOffset();
  let best = -1, bestScore = -Infinity, bestWaited = -Infinity;

  for (let slot = 0; slot < count; slot++) {
    const b = base(slot);
    if (Atomics.load(v.slots, b + F_STATUS) !== S.PENDING) continue;

    const typeId = Atomics.load(v.slots, b + F_TYPE_ID);
    const type = TYPES[typeId];
    if (!type) continue;

    // The circuit breaker has paused this job type: leave it alone.
    if (Atomics.load(v.breaker, typeId * 2) === OPEN) continue;

    // Respect the per-thread CPU slot limit.
    if (CPU_BOUND.has(type) && cpuInFlight >= 1) continue;

    const at = Atomics.load(v.slots, b + F_ENQUEUED_AT);
    const waited = elapsed(now, at);
    const score = claimScore(Atomics.load(v.slots, b + F_PRIORITY), waited, agingMs);
    if (score > bestScore || (score === bestScore && waited > bestWaited)) {
      best = slot; bestScore = score; bestWaited = waited;
    }
  }
  return best;
}

/** Find the best job and try to win it. A lost race just means: look again. */
function findAndClaim() {
  for (let tries = 0; tries < 4; tries++) {
    const slot = pickBest();
    if (slot < 0) return null;
    if (STAMPEDE) widenRaceWindow();

    const claim = tryClaim(v, slot, workerId, nowOffset());
    if (claim.won) {
      won++;
      // Read the job's details only AFTER winning: the slot is ours now, so it can
      // no longer be freed and reused for a different job underneath us.
      const type = TYPES[Atomics.load(v.slots, base(slot) + F_TYPE_ID)];
      const jobId = Atomics.load(v.slots, base(slot) + F_JOB_ID);
      return { slot, jobId, type, isCpu: CPU_BOUND.has(type), token: claim.token };
    }
    if (claim.prev === S.PROCESSING || claim.prev === S.CLAIMING) lost++;
  }
  return null;
}

async function run(job) {
  const b = base(job.slot);
  const attempts = Atomics.add(v.slots, b + F_ATTEMPTS, 1) + 1;
  const payload = readPayload(v, job.slot);
  const startedAt = Date.now();
  const reply = { slot: job.slot, jobId: job.jobId, token: job.token, type: job.type, workerId, threadId, attempts };

  if (TEST_HOOKS && payload.__testStallMs && attempts === 1) busyWait(Number(payload.__testStallMs));

  // Deliberate hard crash: kill this thread mid-job so crash recovery has something
  // real to recover from.
  if (Atomics.compareExchange(v.ctrl, C_CRASH_NEXT, 1, 0) === 1) {
    parentPort.postMessage({ t: 'crashing', slot: job.slot, workerId, threadId });
    setTimeout(() => process.exit(137), 10);
    await sleep(5000);
    return;
  }

  // ---- the job's run limit ------------------------------------------------
  // Every job must finish (or be abandoned) safely BEFORE the visibility timeout,
  // otherwise the main thread would assume it lost and hand it to another thread
  // while this one is still working. The engine guarantees jobTimeoutMs is below the
  // visibility timeout; here it is enforced, and the handler is told to stop.
  const ac = new AbortController();
  let timer = null;
  const deadline = new Promise((_, reject) => {
    timer = setTimeout(() => {
      const e = new Error(`job exceeded its ${jobTimeoutMs}ms run limit`);
      e.name = 'JobTimeoutError';
      e.code = 'ETIMEDOUT';
      ac.abort(e);
      reject(e);
    }, jobTimeoutMs);
  });

  const ctx = {
    workerId,
    threadId,
    config: appConfig,
    signal: ac.signal,
    deadlineAt: startedAt + jobTimeoutMs,
    attempts,
    faultInjected: Atomics.load(v.ctrl, C_FAULT_INJECT) === 1
  };

  try {
    const handler = getHandler(job.type);
    const result = await Promise.race([handler(payload, ctx), deadline]);
    parentPort.postMessage({ t: 'done', ...reply, result, elapsedMs: Date.now() - startedAt });
  } catch (e) {
    parentPort.postMessage({ t: 'fail', ...reply, err: serialiseError(e), elapsedMs: Date.now() - startedAt });
  } finally {
    clearTimeout(timer);
  }
}

async function loop() {
  while (alive) {
    if (Atomics.load(v.ctrl, C_SHUTDOWN) === 1) break;

    let claimedAny = false;
    while (inFlight < ioConcurrency) {
      const job = findAndClaim();
      if (!job) break;
      claimedAny = true;
      inFlight++;
      if (job.isCpu) cpuInFlight++;
      run(job).finally(() => {
        inFlight--;
        if (job.isCpu) cpuInFlight--;
      });
    }

    if (!claimedAny && inFlight === 0) {
      // Genuinely idle: park the thread on the shared work signal rather than
      // spinning the CPU. The main thread bumps + notifies it when work arrives.
      // (A 50 ms cap means a retry whose backoff just ended is picked up promptly.)
      //
      // IMPORTANT: this only happens when NOTHING is in flight. Atomics.wait blocks
      // the thread synchronously, which would also stop this thread's event loop —
      // so parking while async jobs were still pending would prevent their callbacks
      // from ever running.
      const seen = Atomics.load(v.ctrl, C_WORK_SIGNAL);
      Atomics.wait(v.ctrl, C_WORK_SIGNAL, seen, 50);
    } else {
      // Work is in progress: yield to the event loop so I/O callbacks can run.
      await sleep(claimedAny ? 0 : 2);
    }

    if (won + lost > 0) {
      parentPort.postMessage({ t: 'stat', workerId, won, lost });
      won = 0; lost = 0;
    }
  }
}

parentPort.on('message', (m) => {
  if (m && m.t === 'stop') alive = false;
});

parentPort.postMessage({ t: 'ready', workerId, threadId, pid: process.pid });
loop().catch((e) => {
  parentPort.postMessage({ t: 'worker_error', workerId, threadId, err: serialiseError(e) });
});
