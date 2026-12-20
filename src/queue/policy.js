'use strict';
/**
 * policy.js — the learning loop.
 *
 * The retry policy is NOT a hardcoded table. For every (error code @ target) the
 * engine records what actually happened when it retried, and later decisions are
 * read back out of those numbers:
 *
 *   recoveryRate  = how often a retry eventually succeeded   -> how many retries to allow
 *   avgRecoveryMs = how long it typically took to come back   -> where to start the backoff
 *
 * Unknown error codes get their class LEARNED the same way: retry once, watch the
 * outcome, and after MIN_SAMPLES decide whether the code is transient or permanent.
 *
 * Two guards keep this honest rather than naive:
 *   - MIN_SAMPLES: never change policy off a single event.
 *   - EMA (exponential moving average): recent outcomes weigh more than ancient
 *     ones, so the policy follows reality when conditions change.
 */

const fs = require('fs');
const path = require('path');

const MIN_SAMPLES = 5;        // evidence needed before trusting a rate
const EMA_ALPHA = 0.3;        // weight of the newest observation
const DEFAULT_MAX_ATTEMPTS = 4;
const DEFAULT_BASE_BACKOFF_MS = 2000;
const MAX_BACKOFF_MS = 20000;
const PROBE_EVERY = 10;       // 1 decision in 10 re-tests a 'not recoverable' verdict
const DECAY_AFTER_MS = 30 * 60 * 1000; // stats older than this start losing weight

class LearnedPolicy {
  constructor(file) {
    this.file = file;
    /** key -> { seen, recovered, recoveryRate, avgRecoveryMs, learnedClass, lastSeen } */
    this.stats = Object.create(null);
    /** jobType -> { runs, failures, failureRate } for the systemic/bad-data split */
    this.types = Object.create(null);
    this.load();
  }

  static key(errCode, target) {
    return `${errCode || 'UNKNOWN'}@${target || '-'}`;
  }

  /**
   * The identity of a failure, for learning purposes.
   *
   * An OS code (ECONNREFUSED) identifies itself. An HTTP failure has no code, so it
   * is identified by its status — otherwise a 404 and a 503 against the same host
   * would share one bucket and the engine would learn nonsense from the mixture.
   */
  static codeOf(err = {}) {
    if (err.code) return err.code;
    if (typeof err.status === 'number') return `HTTP${err.status}`;
    return null;
  }

  load() {
    if (!this.file) return;            // in-memory only (used by tests)
    try {
      const raw = JSON.parse(fs.readFileSync(this.file, 'utf8'));
      this.stats = raw.stats || Object.create(null);
      this.types = raw.types || Object.create(null);
    } catch { /* first run: start empty */ }
  }

  save() {
    if (!this.file) return;
    try {
      fs.mkdirSync(path.dirname(this.file), { recursive: true });
      const tmp = this.file + '.tmp';
      fs.writeFileSync(tmp, JSON.stringify({ stats: this.stats, types: this.types }, null, 2));
      fs.renameSync(tmp, this.file);
    } catch { /* best effort */ }
  }

  entry(key) {
    if (!this.stats[key]) {
      this.stats[key] = {
        seen: 0,        // failure episodes STARTED
        resolved: 0,    // episodes whose outcome is now known
        recovered: 0,   // of those, how many a retry rescued
        recoveryRate: null,
        avgRecoveryMs: null, learnedClass: null, lastSeen: 0
      };
    }
    return this.stats[key];
  }

  // ---- recording outcomes ------------------------------------------------

  /** A job of this type ran. Used to tell "one bad input" from "the handler is broken". */
  recordRun(jobType, failed) {
    const t = this.types[jobType] || (this.types[jobType] = { runs: 0, failures: 0, failureRate: 0 });
    t.runs++;
    if (failed) t.failures++;
    // EMA over the last outcomes rather than lifetime average
    t.failureRate = t.failureRate === 0 && t.runs === 1
      ? (failed ? 1 : 0)
      : t.failureRate + EMA_ALPHA * ((failed ? 1 : 0) - t.failureRate);
  }

  /**
   * A failure happened.
   *
   * `seen` counts FAILURE EPISODES, not attempts — one per job that hit this error,
   * however many times it is then retried. That matters: `recovered` can only ever
   * increment once per job, so counting attempts in the denominator would push the
   * rate towards zero purely because a job was retried several times, and the engine
   * would "learn" that nothing is recoverable.
   */
  recordFailure(errCode, target, isFirstFailureOfJob = true) {
    const e = this.entry(LearnedPolicy.key(errCode, target));
    if (isFirstFailureOfJob) e.seen++;
    e.attempts = (e.attempts || 0) + 1;   // kept for display only
    e.lastSeen = Date.now();
    this._recompute(e);
  }

  /**
   * A job that had previously failed with this error has now SUCCEEDED on retry.
   * This is the observation the whole loop turns on.
   */
  recordRecovery(errCode, target, msToRecover) {
    const e = this.entry(LearnedPolicy.key(errCode, target));
    e.recovered++;
    e.resolved++;
    e.lastSeen = Date.now();
    e.avgRecoveryMs = e.avgRecoveryMs === null
      ? msToRecover
      : Math.round(e.avgRecoveryMs + EMA_ALPHA * (msToRecover - e.avgRecoveryMs));
    this._recompute(e);
  }

  /** A job with this error gave up for good (dead-lettered). */
  recordPermanentFailure(errCode, target) {
    const e = this.entry(LearnedPolicy.key(errCode, target));
    e.resolved++;
    e.lastSeen = Date.now();
    this._recompute(e);
  }

  /**
   * The rate is computed over RESOLVED episodes only — ones that either recovered or
   * finally gave up. An episode still being retried has no outcome yet, and counting
   * it as a failure would be wrong: during a burst of simultaneous failures against
   * one target, every episode is briefly unresolved, and judging then would conclude
   * "nothing ever recovers" before a single retry had been given the chance to succeed.
   * The engine would then cut the retry budget and make that conclusion come true.
   */
  _recompute(e) {
    if (e.resolved > 0) e.recoveryRate = +(e.recovered / e.resolved).toFixed(3);
    if (e.resolved >= MIN_SAMPLES) {
      // Enough evidence to commit to a learned class.
      if (e.recoveryRate >= 0.5) e.learnedClass = 'transient';
      else if (e.recoveryRate === 0) e.learnedClass = 'permanent';
      else e.learnedClass = 'flaky';
    }
  }

  // ---- reading decisions back out ----------------------------------------

  /** One rule for "do we know enough yet?", used by every decision. */
  hasEnoughEvidence(e) {
    return !!e && e.resolved >= MIN_SAMPLES && e.recoveryRate !== null;
  }

  /**
   * How many attempts are worth spending, and how long to wait between them.
   * Returns the numbers AND the reason, so the dashboard can show WHY.
   */
  decide(errCode, target, klass, isRealDecision = false) {
    const key = LearnedPolicy.key(errCode, target);
    const e = this.stats[key];
    const confident = this.hasEnoughEvidence(e);

    // Classes that can never be fixed by waiting: do not spend attempts on them.
    if (klass === 'bad_data') {
      return { maxAttempts: 1, baseBackoffMs: 0, source: 'rule', why: 'bad data cannot be fixed by retrying' };
    }
    if (klass === 'systemic') {
      return { maxAttempts: 1, baseBackoffMs: 0, source: 'rule', why: 'a code defect cannot be fixed by retrying' };
    }

    if (!confident) {
      const attempts = klass === 'unknown' ? 2 : DEFAULT_MAX_ATTEMPTS;
      return {
        maxAttempts: attempts,
        baseBackoffMs: DEFAULT_BASE_BACKOFF_MS,
        source: 'default',
        why: `only ${e ? e.resolved : 0} of ${MIN_SAMPLES} finished outcomes so far, so using the cautious default`
      };
    }

    // Learned: spend attempts in proportion to how often retrying actually worked.
    let maxAttempts;
    if (e.recoveryRate >= 0.6) maxAttempts = 4;
    else if (e.recoveryRate >= 0.2) maxAttempts = 2;
    else maxAttempts = 1;

    // ---- exploration -------------------------------------------------------
    // A budget of 1 removes the only way to observe a recovery, so a rate of zero
    // would freeze forever even after the outside world came back. Every so often
    // the engine spends an extra attempt purely to re-test its own conclusion.
    if (maxAttempts === 1 && isRealDecision) {
      e.sinceProbe = (e.sinceProbe || 0) + 1;
      if (e.sinceProbe >= PROBE_EVERY) {
        e.sinceProbe = 0;
        return {
          maxAttempts: 2,
          baseBackoffMs: Math.min(MAX_BACKOFF_MS, Math.max(1000, e.avgRecoveryMs || DEFAULT_BASE_BACKOFF_MS)),
          source: 'learned',
          why: `${e.recovered}/${e.resolved} finished episodes recovered (rate ${e.recoveryRate}) so the budget is normally 1, but this is the 1-in-${PROBE_EVERY} exploration attempt to re-test whether the target has come back`
        };
      }
    }

    // Start the backoff near the observed recovery time instead of a fixed 2s.
    const baseBackoffMs = Math.min(
      MAX_BACKOFF_MS,
      Math.max(500, e.avgRecoveryMs || DEFAULT_BASE_BACKOFF_MS)
    );

    return {
      maxAttempts,
      baseBackoffMs,
      source: 'learned',
      why: `${e.recovered}/${e.resolved} finished episodes of ${key} recovered (rate ${e.recoveryRate}), typical recovery ${e.avgRecoveryMs ?? '-'}ms`
    };
  }

  /**
   * The class the engine learned for an error code it had no rule for.
   *
   * Uses the SAME evidence rule as decide(): MIN_SAMPLES *finished* outcomes
   * (resolved), not episodes started (seen). An episode still being retried has no
   * outcome yet, so it cannot count as evidence for either verdict.
   */
  learnedClassFor(errCode, target) {
    const e = this.stats[LearnedPolicy.key(errCode, target)];
    if (!this.hasEnoughEvidence(e) || !e.learnedClass) return null;
    if (e.learnedClass === 'permanent') return 'bad_data';
    if (e.learnedClass === 'transient') return 'transient';
    return 'transient'; // flaky: still worth one or two tries
  }

  typeContext(jobType) {
    const t = this.types[jobType];
    return { typeFailureRate: t ? t.failureRate : 0, typeSamples: t ? t.runs : 0 };
  }

  /** Exponential backoff with full jitter, seeded by the LEARNED base delay. */
  backoffFor(attempt, baseBackoffMs) {
    if (!baseBackoffMs) return 0;
    const ideal = Math.min(MAX_BACKOFF_MS, baseBackoffMs * Math.pow(2, Math.max(0, attempt - 1)));
    // Jitter stops many failed jobs retrying in the same instant (thundering herd).
    return Math.round(ideal * (0.5 + Math.random() * 0.5));
  }

  /** Snapshot for the dashboard's "Learned Policy" panel. */
  snapshot() {
    const now = Date.now();
    const rows = Object.entries(this.stats).map(([key, e]) => {
      const stale = now - e.lastSeen > DECAY_AFTER_MS;
      // Derive the displayed effect from the SAME function that makes the real
      // decision, so the panel can never disagree with what the engine does.
      const at = key.lastIndexOf('@');
      const d = this.decide(key.slice(0, at), key.slice(at + 1), 'transient');
      const effect = d.source === 'learned'
        ? `retry ${d.maxAttempts}x from ${d.baseBackoffMs}ms — learned${d.maxAttempts === 1 ? ' (not recoverable)' : ''}`
        : `default (${e.resolved}/${MIN_SAMPLES} outcomes)`;
      return {
        key, seen: e.seen, resolved: e.resolved, recovered: e.recovered,
        recoveryRate: e.recoveryRate, avgRecoveryMs: e.avgRecoveryMs,
        learnedClass: e.learnedClass, effect, stale
      };
    });
    rows.sort((a, b) => b.seen - a.seen);
    return {
      minSamples: MIN_SAMPLES,
      emaAlpha: EMA_ALPHA,
      rows,
      types: Object.entries(this.types).map(([type, t]) => ({
        type, runs: t.runs, failures: t.failures, failureRate: +t.failureRate.toFixed(3)
      }))
    };
  }

  reset() {
    this.stats = Object.create(null);
    this.types = Object.create(null);
    this.save();
  }
}

module.exports = { LearnedPolicy, MIN_SAMPLES, DEFAULT_MAX_ATTEMPTS, MAX_BACKOFF_MS, PROBE_EVERY };
