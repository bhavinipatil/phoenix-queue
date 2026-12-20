'use strict';
/**
 * service.js — code execution and grading on top of the queue.
 *
 *   submit()        validate -> save the code -> queue a judging job -> 202 Accepted
 *   on 'finished'   store the verdict, then queue the background copy check
 *   recover()       after a restart, make sure every unfinished submission has a job
 *
 * The verdict a student sees is decided ONLY by the judging job's result. If the
 * system fails (a worker crash, a broken toolchain), the queue retries or the
 * submission is marked "system error — not your fault"; it is never turned into a
 * wrong verdict.
 */

const { LANGUAGES, languageByJobType, detectToolchains } = require('./languages');

// Verdicts first: judging runs at priority 5, the background copy check at 0. Aging
// in the queue still guarantees the copy checks run during a long rush.
const JUDGE_PRIORITY = 5;
const COPY_CHECK_PRIORITY = 0;
const TERMINAL = new Set(['completed', 'dead_letter', 'quarantined', 'skipped_dup']);

class JudgeService {
  constructor({ engine, store, problems, copyCheck = true }) {
    this.engine = engine;
    this.store = store;
    this.problems = problems;
    this.copyCheck = copyCheck;
    this.toolchains = detectToolchains();
    engine.on('finished', (rec) => this._onFinished(rec));
  }

  languages() {
    return Object.values(LANGUAGES).map((l) => ({
      id: l.id, name: l.name, timeFactor: l.timeFactor,
      available: !!(this.toolchains[l.id] && this.toolchains[l.id].available),
      version: this.toolchains[l.id] ? this.toolchains[l.id].version : null
    }));
  }

  /**
   * Accept a submission. Throws an Error with .status 400 for a bad request; queue
   * errors (busy, shutting down, could not save) are passed through unchanged.
   */
  submit({ problem, language, code, author, priority = JUDGE_PRIORITY, simulated = false }) {
    if (!this.problems.get(problem)) throw badRequest(`unknown problem "${problem}"`);
    const lang = LANGUAGES[language];
    if (!lang) throw badRequest(`unknown language "${language}"`);
    if (!this.toolchains[language] || !this.toolchains[language].available) {
      const e = new Error(`${lang.name} is not available on this server (no compiler/interpreter found)`);
      e.status = 503;
      throw e;
    }
    const meta = this.store.create({ problem, language, code, author, simulated });
    try {
      const { id } = this.engine.enqueue(lang.jobType, { sid: meta.id }, { idempotencyKey: `judge:${meta.id}`, priority });
      return this.store.update(meta.id, { jobId: id });
    } catch (e) {
      // Not accepted (busy, shutting down, disk problem): leave no trace behind.
      this.store.discard(meta.id);
      throw e;
    }
  }

  /** A queue job reached a final state. */
  _onFinished(rec) {
    const sid = rec.rawPayload && rec.rawPayload.sid;
    if (!sid || !this.store.get(sid)) return;

    if (rec.type === 'copy_check') {
      if (rec.status === 'completed') this.store.update(sid, { copyCheck: rec.result });
      else this.store.update(sid, { copyCheck: { status: 'failed', reason: lastError(rec) } });
      return;
    }
    if (!languageByJobType(rec.type)) return;

    if (rec.status === 'completed') {
      const meta = this.store.update(sid, { status: 'judged', result: rec.result, judgedAt: new Date().toISOString(), attempts: rec.attempts });
      // Simulated students (the contest-rush demo) share sample code on purpose, so
      // they are not checked for copying.
      if (this.copyCheck && meta.result.verdict !== 'CE' && !meta.simulated) this._queueCopyCheck(sid);
    } else {
      // Dead-lettered or quarantined: the system could not judge it. Say so honestly.
      this.store.update(sid, {
        status: 'system_error',
        result: null,
        systemError: { reason: lastError(rec), attempts: rec.attempts, outcome: rec.status },
        judgedAt: new Date().toISOString()
      });
    }
  }

  _queueCopyCheck(sid, again = false) {
    try {
      this.engine.enqueue('copy_check', { sid }, { idempotencyKey: `copy:${sid}${again ? `:${Date.now()}` : ''}`, priority: COPY_CHECK_PRIORITY });
      this.store.update(sid, { copyCheck: { status: 'queued' } });
    } catch (e) {
      // The check is a background extra: if the queue is busy it is skipped, not fatal.
      this.store.update(sid, { copyCheck: { status: 'skipped', reason: e.message } });
    }
  }

  /**
   * After a restart (or an operator reset): the job log already brought back every
   * unfinished job. A submission that is still waiting but has no job — the job log
   * was turned off, or the queue was reset — gets a fresh judging job, so no
   * submission is ever silently lost.
   */
  recover() {
    const judging = new Set();
    const checking = new Set();
    for (const rec of this.engine.records.values()) {
      const sid = rec.rawPayload && rec.rawPayload.sid;
      if (!sid || TERMINAL.has(rec.status)) continue;
      if (rec.type === 'copy_check') checking.add(sid);
      else if (languageByJobType(rec.type)) judging.add(sid);
    }
    let requeued = 0;
    for (const m of this.store.unfinished()) {
      if (judging.has(m.id)) continue;
      const lang = LANGUAGES[m.language];
      try {
        const { id } = this.engine.enqueue(lang.jobType, { sid: m.id }, { idempotencyKey: `judge:${m.id}:recovered:${Date.now()}`, priority: JUDGE_PRIORITY });
        this.store.update(m.id, { jobId: id, status: 'queued' });
        requeued++;
      } catch (e) {
        this.engine.log('recovery', `could not requeue submission #${m.id}: ${e.message}`);
      }
    }
    // A copy check that was waiting when its job disappeared is simply queued again.
    for (const m of this.store.list({ limit: Infinity })) {
      if (m.status === 'judged' && m.copyCheck && m.copyCheck.status === 'queued' && !checking.has(m.id)) this._queueCopyCheck(m.id, true);
    }
    if (requeued) this.engine.log('recovery', `${requeued} unfinished submission(s) had no job — queued again`);
    return requeued;
  }

  /** Live status of one submission: stored state, plus "judging" while a worker holds it. */
  view(sid) {
    const m = this.store.get(sid);
    if (!m) return null;
    let status = m.status;
    if (status === 'queued' && m.jobId !== null) {
      const s = this.engine.statusOf(m.jobId);
      if (s === 'processing') status = 'judging';
      else if (s === 'retry_wait') status = 'retrying';
      else if (s === 'breaker_held') status = 'paused';
    }
    return { ...m, status };
  }

  list(opts) {
    return this.store.list(opts).map((m) => this.view(m.id));
  }
}

function lastError(rec) {
  const e = rec.errors && rec.errors[rec.errors.length - 1];
  return e ? `${e.code || e.name}: ${e.message}` : rec.status;
}

function badRequest(message) {
  const e = new Error(message);
  e.status = 400;
  return e;
}

module.exports = { JudgeService, JUDGE_PRIORITY, COPY_CHECK_PRIORITY };
