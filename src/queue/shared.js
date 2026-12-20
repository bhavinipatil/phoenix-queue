'use strict';
/**
 * shared.js — the shared-memory layout.
 *
 * This is the heart of the concurrency design. Every worker thread sees the SAME
 * physical bytes of RAM through a SharedArrayBuffer. A job is claimed with a single
 * CPU-level atomic compare-and-swap (CAS), so no locks and no coordinator are needed:
 * exactly one thread can ever win a given job.
 *
 * SLOTS vs JOB IDS
 * The arena is a fixed number of SLOTS (default 20,000). A job id is a separate,
 * ever-increasing number. When a job finishes, its slot goes back on a free list and
 * a later job reuses it — like a restaurant table that is cleared for the next guest.
 * So the arena limits how many jobs can be ACTIVE at once, not how many can ever be
 * submitted.
 */

const MAX_JOBS = Number(process.env.ARENA_SLOTS || 20000); // active-job capacity
const PAYLOAD_BYTES = 512;    // bytes reserved per job payload (JSON, UTF-8)

// ---- per-slot fields (Int32 each) -----------------------------------------
const SLOT_INTS = 11;
const F_STATUS = 0;
const F_ATTEMPTS = 1;
const F_CLAIMED_BY = 2;   // worker id that holds it
const F_CLAIMED_AT = 3;   // ms since engine epoch (visibility timeout basis)
const F_NEXT_RUN_AT = 4;  // ms since engine epoch (backoff)
const F_PRIORITY = 5;     // 0..9, higher runs first
const F_TYPE_ID = 6;      // index into TYPES
const F_QUEUE_ID = 7;     // index into QUEUES
const F_TOKEN = 8;        // claim token (fencing): +1 on every successful claim, never reset
const F_ENQUEUED_AT = 9;  // ms since engine epoch when it last became claimable (for aging)
const F_JOB_ID = 10;      // which job currently owns this slot (slots are reused)

// ---- job statuses ---------------------------------------------------------
const S = {
  EMPTY: 0,
  PENDING: 1,       // claimable
  PROCESSING: 2,    // held by a worker
  COMPLETED: 3,
  RETRY_WAIT: 4,    // waiting for backoff to elapse
  DEAD_LETTER: 5,   // gave up after its retry budget -> recorded as an incident
  QUARANTINED: 6,   // bad data: a human must fix the input
  SKIPPED_DUP: 7,   // idempotency key already seen
  BREAKER_HELD: 8,  // job type paused by the circuit breaker
  CLAIMING: 9       // a thread has won the CAS and is writing its claim (nanoseconds)
};
const STATUS_NAME = Object.fromEntries(Object.entries(S).map(([k, v]) => [v, k.toLowerCase()]));

// ---- control block (shared counters & flags) ------------------------------
const CTRL_INTS = 12;
const C_WORK_SIGNAL = 0;  // bumped + notified when new work is available
const C_FAULT_INJECT = 1; // 1 = chaos switch: handlers see ctx.faultInjected and fail on purpose
const C_SHUTDOWN = 2;
const C_JOB_COUNT = 3;    // high-water mark of slots ever used (workers scan up to here)
const C_CLAIM_WON = 4;    // successful CAS claims
const C_CLAIM_LOST = 5;   // CAS attempts that lost the race
const C_COMPLETIONS = 6;  // accepted completion reports (duplicate audit basis)
const C_CRASH_NEXT = 7;   // 1 = next claim should hard-crash its thread
const C_CLAIM_MISS = 8;   // CAS attempts on a slot that was no longer pending

// ---- job types ----------------------------------------------------------------
// The engine knows nothing about what a job DOES. The application hands it a list of
// job types (see src/judge/registry.js); each type has a stable index, belongs to a
// queue, and says whether it is CPU-bound. Breaker state in shared memory is keyed by
// that index, so the order of the list must not change while jobs are in flight.
function buildTypeTable(defs) {
  if (!Array.isArray(defs) || defs.length === 0) throw new Error('at least one job type is required');
  const TYPES = defs.map((d) => d.name);
  if (new Set(TYPES).size !== TYPES.length) throw new Error('job type names must be unique');
  const QUEUES = [...new Set(defs.map((d) => d.queue || 'default'))];
  return {
    TYPES,
    TYPE_ID: Object.fromEntries(TYPES.map((t, i) => [t, i])),
    QUEUES,
    QUEUE_ID: Object.fromEntries(QUEUES.map((q, i) => [q, i])),
    TYPE_QUEUE: Object.fromEntries(defs.map((d) => [d.name, d.queue || 'default'])),
    CPU_BOUND: new Set(defs.filter((d) => d.cpuBound).map((d) => d.name))
  };
}

// Per-type breaker STATE lives in shared memory so workers can skip a paused type.
// Only the state is shared; the timestamps stay on the main thread (see breaker.js).
const B_STATE = 0;      // 0 closed, 1 open, 2 half-open

// ---- priority -------------------------------------------------------------
const MAX_PRIORITY = 9;
// Aging: every AGING_MS a job waits adds +1 to its score. So a low-priority job can
// only be overtaken by jobs that arrived at most 9 x AGING_MS after it. That bound is
// what "no starvation" means here.
const DEFAULT_AGING_MS = Number(process.env.PRIORITY_AGING_MS || 5000);

function clampPriority(p) {
  const n = Math.trunc(Number(p) || 0);
  return Math.max(0, Math.min(MAX_PRIORITY, n));
}

/** Higher score runs first: priority plus one point per AGING_MS of waiting. */
function claimScore(priority, waitedMs, agingMs = DEFAULT_AGING_MS) {
  return priority + Math.max(0, waitedMs) / agingMs;
}

/**
 * TIME IN SHARED MEMORY
 *
 * Times are stored as Int32 milliseconds since the engine started. An Int32 overflows
 * after 2^31 ms (about 24.8 days), and a server can easily run that long.
 * So times are never compared directly; only the DIFFERENCE is used, squeezed back into
 * 32 bits with `| 0`. Two's-complement arithmetic makes that difference correct even
 * when the clock has wrapped in between, as long as the real gap is under ~24 days —
 * the same trick TCP uses for its sequence numbers.
 */
const engineNow = (epoch) => (Date.now() - epoch) | 0;
const elapsed = (later, earlier) => (later - earlier) | 0;

function createSharedState(maxJobs = MAX_JOBS, typeCount = 1) {
  return {
    maxJobs,
    typeCount,
    slots: new SharedArrayBuffer(maxJobs * SLOT_INTS * 4),
    payloads: new SharedArrayBuffer(maxJobs * PAYLOAD_BYTES),
    payloadLens: new SharedArrayBuffer(maxJobs * 4),
    ctrl: new SharedArrayBuffer(CTRL_INTS * 4),
    breaker: new SharedArrayBuffer(typeCount * 2 * 4)
  };
}

/** Typed views over the raw buffers. Both main thread and workers build these. */
function views(shared) {
  return {
    maxJobs: shared.maxJobs || MAX_JOBS,
    slots: new Int32Array(shared.slots),
    payloads: new Uint8Array(shared.payloads),
    payloadLens: new Int32Array(shared.payloadLens),
    ctrl: new Int32Array(shared.ctrl),
    breaker: new Int32Array(shared.breaker)
  };
}

const base = (slot) => slot * SLOT_INTS;

const encoder = new TextEncoder();
const decoder = new TextDecoder();

/** Encode first, so an oversized payload is rejected BEFORE a slot is taken. */
function encodePayload(obj) {
  const bytes = encoder.encode(JSON.stringify(obj));
  if (bytes.length > PAYLOAD_BYTES) {
    throw new Error(`payload too large: ${bytes.length} > ${PAYLOAD_BYTES} bytes`);
  }
  return bytes;
}

function writePayloadBytes(v, slot, bytes) {
  v.payloads.set(bytes, slot * PAYLOAD_BYTES);
  Atomics.store(v.payloadLens, slot, bytes.length);
}

function writePayload(v, slot, obj) {
  writePayloadBytes(v, slot, encodePayload(obj));
}

function readPayload(v, slot) {
  const len = Atomics.load(v.payloadLens, slot);
  if (len <= 0) return {};
  const slice = v.payloads.subarray(slot * PAYLOAD_BYTES, slot * PAYLOAD_BYTES + len);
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
 * sees PENDING come back and wins. The other three move on. No lock is taken, so no
 * thread ever waits -> lock-free, not mutual exclusion.
 *
 * Two steps, on purpose:
 *   1. CAS PENDING -> CLAIMING        (who wins is decided here, in one instruction)
 *   2. write who / when / token, then publish PROCESSING
 * The main thread's timeout sweep only looks at PROCESSING, so it can never read a
 * half-written claim (an old CLAIMED_AT left over from the previous attempt) and
 * wrongly decide that a job claimed a microsecond ago has been held for minutes.
 *
 * The CLAIM TOKEN is the fencing number. Every successful claim gets a new one. The
 * thread sends it back with its result, and the main thread accepts the result only
 * if the token still matches. A thread that lost the job (it overran the visibility
 * timeout and another thread took over) therefore cannot overwrite the newer outcome.
 *
 * Outcomes are counted separately, because only one of them is a race:
 *   won   — this thread got the job
 *   lost  — another thread got there first (CLAIMING/PROCESSING): a real race
 *   miss  — the slot was no longer pending for another reason; not contention
 */
function tryClaim(v, slot, workerId, nowOffset) {
  const b = base(slot);
  const prev = Atomics.compareExchange(v.slots, b + F_STATUS, S.PENDING, S.CLAIMING);
  if (prev === S.PENDING) {
    Atomics.store(v.slots, b + F_CLAIMED_BY, workerId);
    Atomics.store(v.slots, b + F_CLAIMED_AT, nowOffset);
    const token = Atomics.add(v.slots, b + F_TOKEN, 1) + 1;
    Atomics.store(v.slots, b + F_STATUS, S.PROCESSING);   // publish the finished claim
    Atomics.add(v.ctrl, C_CLAIM_WON, 1);
    return { won: true, prev, token };
  }
  if (prev === S.PROCESSING || prev === S.CLAIMING) Atomics.add(v.ctrl, C_CLAIM_LOST, 1);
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
  F_TOKEN, F_ENQUEUED_AT, F_JOB_ID,
  S, STATUS_NAME,
  CTRL_INTS, C_WORK_SIGNAL, C_FAULT_INJECT, C_SHUTDOWN, C_JOB_COUNT,
  C_CLAIM_WON, C_CLAIM_LOST, C_CLAIM_MISS, C_COMPLETIONS, C_CRASH_NEXT,
  buildTypeTable, B_STATE,
  MAX_PRIORITY, DEFAULT_AGING_MS, clampPriority, claimScore, engineNow, elapsed,
  createSharedState, views, base, encodePayload, writePayloadBytes, writePayload, readPayload,
  tryClaim, signalWork
};
