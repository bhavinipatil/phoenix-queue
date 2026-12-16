'use strict';
/**
 * shared.js — the shared-memory layout.
 *
 * This is the heart of the concurrency design. Every worker thread sees the SAME
 * physical bytes of RAM through a SharedArrayBuffer. A job is claimed with a single
 * CPU-level atomic compare-and-swap (CAS), so no locks and no coordinator are needed:
 * exactly one thread can ever win a given job.
 */

const MAX_JOBS = 20000;       // fixed-size arena; documented limitation
const PAYLOAD_BYTES = 512;    // bytes reserved per job payload (JSON, UTF-8)

// ---- per-job slot fields (Int32 each) -------------------------------------
const SLOT_INTS = 8;
const F_STATUS = 0;
const F_ATTEMPTS = 1;
const F_CLAIMED_BY = 2;  // worker thread id that holds it
const F_CLAIMED_AT = 3;  // ms since engine epoch (visibility timeout basis)
const F_NEXT_RUN_AT = 4; // ms since engine epoch (backoff / schedule)
const F_PRIORITY = 5;    // higher wins
const F_TYPE_ID = 6;     // index into TYPES
const F_QUEUE_ID = 7;    // index into QUEUES

// ---- job statuses ---------------------------------------------------------
const S = {
  EMPTY: 0,
  PENDING: 1,       // claimable
  PROCESSING: 2,    // held by a worker
  COMPLETED: 3,
  RETRY_WAIT: 4,    // waiting for backoff to elapse
  DEAD_LETTER: 5,   // failed too many times -> agents inspect
  QUARANTINED: 6,   // bad data: a human must fix the input
  SKIPPED_DUP: 7,   // idempotency key already seen
  BREAKER_HELD: 8   // job type paused by the circuit breaker
};
const STATUS_NAME = Object.fromEntries(Object.entries(S).map(([k, v]) => [v, k.toLowerCase()]));

// ---- control block (shared counters & flags) ------------------------------
const CTRL_INTS = 12;
const C_WORK_SIGNAL = 0;  // bumped + notified when new work is available
const C_FAULT_INJECT = 1; // 1 = deliberately break the disk_check handler
const C_SHUTDOWN = 2;
const C_JOB_COUNT = 3;    // high-water mark of allocated slots
const C_CLAIM_WON = 4;    // successful CAS claims
const C_CLAIM_LOST = 5;   // CAS attempts that lost the race
const C_COMPLETIONS = 6;  // total completion reports (duplicate audit basis)
const C_CRASH_NEXT = 7;   // 1 = next claim should hard-crash its thread
const C_CLAIM_MISS = 8;   // CAS attempts on a slot that was already finished

// ---- job types (index must stay stable; breaker state is keyed by it) -----
const TYPES = [
  'fetch_url',
  'check_link',
  'collect_metrics',
  'disk_check',
  'process_scan',
  'alert'
];
const TYPE_ID = Object.fromEntries(TYPES.map((t, i) => [t, i]));

const QUEUES = ['network', 'system', 'alerts'];
const QUEUE_ID = Object.fromEntries(QUEUES.map((q, i) => [q, i]));

// Which queue each type belongs to
const TYPE_QUEUE = {
  fetch_url: 'network',
  check_link: 'network',
  collect_metrics: 'system',
  disk_check: 'system',
  process_scan: 'system',
  alert: 'alerts'
};

// Per-type breaker state lives in shared memory so workers can skip held types
const BREAKER_INTS = TYPES.length * 2;
const B_STATE = 0;      // 0 closed, 1 open, 2 half-open
const B_OPENED_AT = 1;

function createSharedState() {
  return {
    slots: new SharedArrayBuffer(MAX_JOBS * SLOT_INTS * 4),
    payloads: new SharedArrayBuffer(MAX_JOBS * PAYLOAD_BYTES),
    payloadLens: new SharedArrayBuffer(MAX_JOBS * 4),
    ctrl: new SharedArrayBuffer(CTRL_INTS * 4),
    breaker: new SharedArrayBuffer(BREAKER_INTS * 4)
  };
}

/** Typed views over the raw buffers. Both main thread and workers build these. */
function views(shared) {
  return {
    slots: new Int32Array(shared.slots),
    payloads: new Uint8Array(shared.payloads),
    payloadLens: new Int32Array(shared.payloadLens),
    ctrl: new Int32Array(shared.ctrl),
    breaker: new Int32Array(shared.breaker)
  };
}

const base = (id) => id * SLOT_INTS;

const encoder = new TextEncoder();
const decoder = new TextDecoder();

function writePayload(v, id, obj) {
  const bytes = encoder.encode(JSON.stringify(obj));
  if (bytes.length > PAYLOAD_BYTES) {
    throw new Error(`payload too large: ${bytes.length} > ${PAYLOAD_BYTES} bytes`);
  }
  v.payloads.set(bytes, id * PAYLOAD_BYTES);
  Atomics.store(v.payloadLens, id, bytes.length);
}

function readPayload(v, id) {
  const len = Atomics.load(v.payloadLens, id);
  if (len <= 0) return {};
  const slice = v.payloads.subarray(id * PAYLOAD_BYTES, id * PAYLOAD_BYTES + len);
  try {
    return JSON.parse(decoder.decode(slice));
  } catch {
    return {};
  }
}

/**
 * THE ATOMIC CLAIM.
 *
 * compareExchange(view, index, expected, replacement) does three things as ONE
 * indivisible CPU instruction: read the value, compare it to `expected`, and write
 * `replacement` only if they matched. It returns whatever was there before.
 *
 * So if four threads run this on the same job in the same nanosecond, exactly one
 * sees PENDING come back and wins. The other three see PROCESSING and move on.
 * No lock is taken, so no thread ever waits -> lock-free, not mutual exclusion.
 *
 * The three outcomes are counted separately, because only one of them is a race:
 *   won      — this thread got the job
 *   lost     — the slot was already PROCESSING: a peer thread beat us to it by
 *              nanoseconds. THIS is the race being resolved, and it is the number
 *              that matters for the correctness claim.
 *   miss     — the slot had already finished; not contention, just a stale read.
 */
function tryClaim(v, id, workerId, nowOffset) {
  const prev = Atomics.compareExchange(v.slots, base(id) + F_STATUS, S.PENDING, S.PROCESSING);
  if (prev === S.PENDING) {
    Atomics.store(v.slots, base(id) + F_CLAIMED_BY, workerId);
    Atomics.store(v.slots, base(id) + F_CLAIMED_AT, nowOffset);
    Atomics.add(v.ctrl, C_CLAIM_WON, 1);
    return { won: true, prev };
  }
  if (prev === S.PROCESSING) Atomics.add(v.ctrl, C_CLAIM_LOST, 1);
  else Atomics.add(v.ctrl, C_CLAIM_MISS, 1);
  return { won: false, prev };
}

function signalWork(v) {
  Atomics.add(v.ctrl, C_WORK_SIGNAL, 1);
  Atomics.notify(v.ctrl, C_WORK_SIGNAL);
}

module.exports = {
  MAX_JOBS, PAYLOAD_BYTES, SLOT_INTS,
  F_STATUS, F_ATTEMPTS, F_CLAIMED_BY, F_CLAIMED_AT, F_NEXT_RUN_AT, F_PRIORITY, F_TYPE_ID, F_QUEUE_ID,
  S, STATUS_NAME,
  CTRL_INTS, C_WORK_SIGNAL, C_FAULT_INJECT, C_SHUTDOWN, C_JOB_COUNT,
  C_CLAIM_WON, C_CLAIM_LOST, C_CLAIM_MISS, C_COMPLETIONS, C_CRASH_NEXT,
  TYPES, TYPE_ID, QUEUES, QUEUE_ID, TYPE_QUEUE,
  BREAKER_INTS, B_STATE, B_OPENED_AT,
  createSharedState, views, base, writePayload, readPayload, tryClaim, signalWork
};
