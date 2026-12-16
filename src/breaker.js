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
 *   open      — too many consecutive failures; the type is paused.
 *   half_open — after a cooldown, let exactly ONE job through as a probe.
 *               Probe succeeds -> close (self-heal). Probe fails -> open again.
 */

const { TYPES, TYPE_ID, B_STATE, B_OPENED_AT } = require('./shared');

const FAILURE_THRESHOLD = Number(process.env.BREAKER_THRESHOLD || 4); // consecutive failures before opening
const COOLDOWN_MS = Number(process.env.BREAKER_COOLDOWN_MS || 30000); // how long to stay open before probing
const CLOSED = 0, OPEN = 1, HALF_OPEN = 2;
const STATE_NAME = { 0: 'closed', 1: 'open', 2: 'half_open' };

class CircuitBreaker {
  constructor(v, policy) {
    this.v = v;
    this.policy = policy;
    this.consecutive = Object.create(null);   // type -> consecutive failure count
    this.probeInFlight = Object.create(null); // type -> true while a probe runs
    this.history = [];                        // state transitions, for the dashboard
    for (const t of TYPES) this.consecutive[t] = 0;
  }

  _slot(type) { return TYPE_ID[type] * 2; }

  state(type) {
    return Atomics.load(this.v.breaker, this._slot(type) + B_STATE);
  }

  _set(type, state, note) {
    const prev = this.state(type);
    if (prev === state) return;
    Atomics.store(this.v.breaker, this._slot(type) + B_STATE, state);
    Atomics.store(this.v.breaker, this._slot(type) + B_OPENED_AT, Date.now() % 2147483647);
    this.history.unshift({
      at: new Date().toISOString(), type,
      from: STATE_NAME[prev], to: STATE_NAME[state], note: note || ''
    });
    this.history = this.history.slice(0, 40);
  }

  /** Is this job type allowed to run right now? */
  allows(type) {
    const s = this.state(type);
    if (s === CLOSED) return true;
    if (s === OPEN) {
      const openedAt = Atomics.load(this.v.breaker, this._slot(type) + B_OPENED_AT);
      const elapsed = (Date.now() % 2147483647) - openedAt;
      if (elapsed >= COOLDOWN_MS) {
        this._set(type, HALF_OPEN, `cooldown of ${COOLDOWN_MS}ms elapsed, sending one probe job`);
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

    // The breaker is scoped to HANDLER DEFECTS, not to flaky remote hosts.
    //
    // This distinction matters. A job type is one piece of our code; a remote host
    // is one of many targets that code talks to. If `check_link` fails because one
    // website is down, pausing every link check would be wrong — the other targets
    // are fine, and the adaptive retry policy already cuts the wasted retries for
    // that specific host. But if the `disk_check` handler itself throws, every job
    // of that type is doomed until someone edits the code, and that is exactly what
    // the breaker is for.
    //
    // (A per-host breaker for remote dependencies is the natural next step; it is
    //  listed as a known gap rather than claimed as built.)
    if (klass !== 'systemic') {
      this.consecutive[type] = 0;
      return { opened: false, reason: 'not a handler defect — left to the retry policy' };
    }

    this.consecutive[type] = (this.consecutive[type] || 0) + 1;
    if (this.consecutive[type] >= Math.min(FAILURE_THRESHOLD, 3)) {
      this._set(type, OPEN,
        `${this.consecutive[type]} consecutive systemic failures — pausing this job type so a broken handler cannot starve the healthy ones`);
      return { opened: true, reason: 'systemic' };
    }
    return { opened: false };
  }

  snapshot() {
    return {
      failureThreshold: FAILURE_THRESHOLD,
      cooldownMs: COOLDOWN_MS,
      types: TYPES.map((t) => ({
        type: t,
        state: STATE_NAME[this.state(t)],
        consecutiveFailures: this.consecutive[t] || 0
      })),
      history: this.history
    };
  }

  reset() {
    for (const t of TYPES) {
      Atomics.store(this.v.breaker, this._slot(t) + B_STATE, CLOSED);
      this.consecutive[t] = 0;
      this.probeInFlight[t] = false;
    }
    this.history = [];
  }
}

module.exports = { CircuitBreaker, CLOSED, OPEN, HALF_OPEN, STATE_NAME, COOLDOWN_MS, FAILURE_THRESHOLD };
