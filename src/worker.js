'use strict';
/**
 * worker.js — the entry point for ONE real OS thread.
 *
 * Several copies of this file run at the same instant on different CPU cores. They
 * share one block of memory and coordinate with nothing but atomic instructions:
 * no lock, no mutex, no coordinator process, no database.
 *
 * Each thread also runs several I/O-bound jobs CONCURRENTLY, because a thread
 * waiting on a network reply is doing nothing useful. CPU-bound jobs get one slot,
 * since more than one per core only causes context switching.
 */

const { parentPort, workerData, threadId } = require('worker_threads');
const {
  views, base, S,
  F_STATUS, F_ATTEMPTS, F_TYPE_ID,
  C_WORK_SIGNAL, C_SHUTDOWN, C_JOB_COUNT, C_FAULT_INJECT, C_CRASH_NEXT,
  TYPES, readPayload, tryClaim
} = require('./shared');
const { OPEN } = require('./breaker');
const { getHandler } = require('./handlers');
const { serialiseError } = require('./classify');

const { shared, workerId, ioConcurrency, epoch, stampede } = workerData;
const v = views(shared);

/**
 * STAMPEDE MODE — the correctness test instrument.
 *
 * Normally each thread starts its scan at a random slot, which spreads the threads
 * out and is what you want in production. That also means they rarely contend, so
 * it proves nothing about the claim.
 *
 * With stampede on, every thread scans from slot 0, so all of them go for the SAME
 * job in the same instant, every time. That is the worst case for a claim, and it
 * is what the benchmark runs to show that no job is ever executed twice.
 */
const STAMPEDE = !!stampede;

/**
 * In normal running, the gap between "I read PENDING" and "I run the CAS" is a few
 * nanoseconds, so two threads almost never collide and the claim is never really
 * tested. The stampede test deliberately WIDENS that window with a short busy-spin,
 * which is the standard way to test a compare-and-swap: it makes the interleaving
 * that would otherwise be a one-in-a-million event happen on nearly every job.
 *
 * This runs only in the benchmark, never in normal operation.
 */
const SPIN_ITERS = Number(process.env.CLAIM_SPIN_ITERS || 60000);
function widenRaceWindow() {
  let x = 0;
  for (let i = 0; i < SPIN_ITERS; i++) x += i % 7;
  return x;
}

const CPU_BOUND = new Set(['collect_metrics', 'disk_check', 'process_scan']);
const nowOffset = () => Date.now() - epoch;
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

let inFlight = 0;
let cpuInFlight = 0;
let won = 0, lost = 0;
let alive = true;

/** Scan the arena for a job this thread is allowed to take, and try to win it. */
function findAndClaim() {
  const count = Atomics.load(v.ctrl, C_JOB_COUNT);
  if (count === 0) return null;

  // Production: start at a random offset so threads spread out over the arena.
  // Stampede test: always start at 0 so every thread fights for the same slot.
  const start = STAMPEDE ? 0 : Math.floor(Math.random() * count);

  for (let n = 0; n < count; n++) {
    const id = (start + n) % count;
    const b = base(id);

    if (Atomics.load(v.slots, b + F_STATUS) !== S.PENDING) continue;

    const type = TYPES[Atomics.load(v.slots, b + F_TYPE_ID)];
    if (!type) continue;

    // The circuit breaker has paused this job type: leave it alone.
    if (Atomics.load(v.breaker, Atomics.load(v.slots, b + F_TYPE_ID) * 2) === OPEN) continue;

    // Respect the per-thread CPU slot limit.
    const isCpu = CPU_BOUND.has(type);
    if (isCpu && cpuInFlight >= 1) continue;

    if (STAMPEDE) widenRaceWindow();

    const claim = tryClaim(v, id, workerId, nowOffset());
    if (claim.won) {
      won++;
      return { id, type, isCpu };
    }
    // prev === PROCESSING means a peer thread won it in the window above: a real race.
    if (claim.prev === S.PROCESSING) lost++;
  }
  return null;
}

async function run(job) {
  const b = base(job.id);
  const attempts = Atomics.add(v.slots, b + F_ATTEMPTS, 1) + 1;
  const payload = readPayload(v, job.id);
  const startedAt = Date.now();

  // Deliberate hard crash: kill this thread mid-job so the visibility timeout
  // has something real to recover from.
  if (Atomics.compareExchange(v.ctrl, C_CRASH_NEXT, 1, 0) === 1) {
    parentPort.postMessage({ t: 'crashing', id: job.id, workerId, threadId });
    // Give the message a tick to leave, then die for real.
    setTimeout(() => process.exit(137), 10);
    await sleep(5000);
    return;
  }

  const ctx = {
    workerId,
    threadId,
    faultInjected: Atomics.load(v.ctrl, C_FAULT_INJECT) === 1
  };

  try {
    const handler = getHandler(job.type);
    const result = await handler(payload, ctx);
    parentPort.postMessage({
      t: 'done', id: job.id, type: job.type, workerId, threadId,
      attempts, result, elapsedMs: Date.now() - startedAt
    });
  } catch (e) {
    parentPort.postMessage({
      t: 'fail', id: job.id, type: job.type, workerId, threadId,
      attempts, err: serialiseError(e), elapsedMs: Date.now() - startedAt
    });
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
      //
      // IMPORTANT: this only happens when NOTHING is in flight. Atomics.wait blocks
      // the thread synchronously, which would also stop this thread's event loop —
      // so parking while async jobs were still pending would prevent their callbacks
      // from ever running. (That bug cost real throughput before it was found.)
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
