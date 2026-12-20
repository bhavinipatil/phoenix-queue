'use strict';
/**
 * breaker.js — circuit breaker, per job type.
 *
 * Why it exists: a broken handler fails every job of its type. Without a breaker
 * those jobs keep being claimed, keep failing, and starve the healthy job types.
 * The breaker CONTAINS the damage: it pauses only the sick type and lets the rest
 * of the system keep running.
 *
 * States:
 *   closed    — normal.
 *   open      — FAILURE_THRESHOLD consecutive systemic failures; the type is paused.
 *   half_open — after a cooldown, let exactly ONE job through as a probe.
 *               Probe succeeds -> close (self-heal). Probe fails -> open again.
 *
 * Only the STATE is in shared memory (workers read it to skip a paused type). The
 * time the breaker opened is kept here on the main thread as a normal JavaScript
 * number. It used to be squeezed into a 32-bit shared slot as Date.now() % 2^31,
 * which wraps around every ~24.8 days — at the wrap the elapsed time comes out
 * negative and the breaker would stay open for weeks. Only the main thread ever
 * reads it, so it never needed to be shared.
 */

const { B_STATE } = require('./shared');

const FAILURE_THRESHOLD = Number(process.env.BREAKER_THRESHOLD || 3); // consecutive systemic failures before opening
const COOLDOWN_MS = Number(process.env.BREAKER_COOLDOWN_MS || 30000); // how long to stay open before probing
const CLOSED = 0, OPEN = 1, HALF_OPEN = 2;
const STATE_NAME = { 0: 'closed', 1: 'open', 2: 'half_open' };

class CircuitBreaker {
  /**
   * @param v      shared views (only v.breaker is used)
   * @param types  the job type names, in their stable index order
   * @param opts   { threshold, cooldownMs, now } — `now` is injectable so tests can
   *               put the clock anywhere, including across the old wrap point.
   */
  constructor(v, types, opts = {}) {
    this.v = v;
    this.types = types;
    this.typeId = Object.fromEntries(types.map((t, i) => [t, i]));
    this.threshold = opts.threshold || FAILURE_THRESHOLD;
    this.cooldownMs = opts.cooldownMs || COOLDOWN_MS;
    this.now = opts.now || (() => Date.now());
    this.consecutive = Object.create(null);   // type -> consecutive failure count
    this.probeInFlight = Object.create(null); // type -> true while a probe runs
    this.openedAt = Object.create(null);      // type -> ms timestamp (full precision)
    this.history = [];                        // state transitions, for the dashboard
    for (const t of types) this.consecutive[t] = 0;
  }

  _slot(type) { return this.typeId[type] * 2; }

  state(type) {
    return Atomics.load(this.v.breaker, this._slot(type) + B_STATE);
  }

  _set(type, state, note) {
    const prev = this.state(type);
    if (prev === state) return;
    Atomics.store(this.v.breaker, this._slot(type) + B_STATE, state);
    if (state === OPEN) this.openedAt[type] = this.now();
    this.history.unshift({
      at: new Date().toISOString(), type,
      from: STATE_NAME[prev], to: STATE_NAME[state], note: note || ''
    });
    this.history = this.history.slice(0, 40);
  }

  /** Milliseconds since the breaker for this type opened (never negative). */
  openFor(type) {
    const at = this.openedAt[type];
    return at === undefined ? 0 : Math.max(0, this.now() - at);
  }

  /** Is this job type allowed to run right now? */
  allows(type) {
    const s = this.state(type);
    if (s === CLOSED) return true;
    if (s === OPEN) {
      if (this.openFor(type) >= this.cooldownMs) {
        this._set(type, HALF_OPEN, `cooldown of ${this.cooldownMs}ms elapsed, sending one probe job`);
        this.probeInFlight[type] = false;
        return true;
      }
      return false;
    }
    // half_open: exactly one probe at a time
    if (this.probeInFlight[type]) return false;
    this.probeInFlight[type] = true;
    return true;
  }

  onSuccess(type) {
    this.consecutive[type] = 0;
    const s = this.state(type);
    if (s === HALF_OPEN) {
      this.probeInFlight[type] = false;
      this._set(type, CLOSED, 'probe job succeeded — job type resumed automatically');
      return { resumed: true };
    }
    return { resumed: false };
  }

  onFailure(type, klass) {
    const s = this.state(type);
    if (s === HALF_OPEN) {
      this.probeInFlight[type] = false;
      this._set(type, OPEN, 'probe job failed — staying paused for another cooldown');
      return { opened: true, reason: 'probe failed' };
    }

    // The breaker is scoped to SYSTEMIC failures: a broken handler or a broken
    // toolchain, where every job of the type is doomed until someone fixes it.
    //
    // In the judge, each language is its own job type. If the C++ compiler is missing
    // or broken, every C++ submission fails the same way, so C++ judging is paused
    // while Python and Java keep running. A temporary failure (a busy machine, a
    // process that could not be started) is left to the retry policy instead, because
    // pausing a whole language for one hiccup would be the wrong response.
    if (klass !== 'systemic') {
      this.consecutive[type] = 0;
      return { opened: false, reason: 'not a handler defect — left to the retry policy' };
    }

    this.consecutive[type] = (this.consecutive[type] || 0) + 1;
    if (this.consecutive[type] >= this.threshold) {
      this._set(type, OPEN,
        `${this.consecutive[type]} consecutive systemic failures — pausing this job type so a broken handler cannot starve the healthy ones`);
      return { opened: true, reason: 'systemic' };
    }
    return { opened: false };
  }

  snapshot() {
    return {
      failureThreshold: this.threshold,
      cooldownMs: this.cooldownMs,
      types: this.types.map((t) => ({
        type: t,
        state: STATE_NAME[this.state(t)],
        consecutiveFailures: this.consecutive[t] || 0
      })),
      history: this.history
    };
  }

  reset() {
    for (const t of this.types) {
      Atomics.store(this.v.breaker, this._slot(t) + B_STATE, CLOSED);
      this.consecutive[t] = 0;
      this.probeInFlight[t] = false;
      delete this.openedAt[t];
    }
    this.history = [];
  }
}

module.exports = { CircuitBreaker, CLOSED, OPEN, HALF_OPEN, STATE_NAME, COOLDOWN_MS, FAILURE_THRESHOLD };
