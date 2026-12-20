'use strict';
/**
 * registry.js — the job types of the platform, and the code that runs each one.
 *
 * The queue engine (src/queue) is generic; this file is the only place that tells it
 * what the jobs are. Both the main thread and every worker thread load it.
 *
 *   judge_cpp / judge_java / judge_python   compile + run one submission on the hidden
 *                                           tests. One job type per language, so the
 *                                           circuit breaker can pause one language alone.
 *   copy_check                              compare a judged submission with the others
 *                                           (background, after the verdict is out)
 *
 * All are CPU-bound: one at a time per worker thread, so measured run times stay fair.
 */

const { judge } = require('./runner');
const { problemSet } = require('./problems');
const { readMeta, readSource, listMetas } = require('./store');
const { LANGUAGES } = require('./languages');
const { checkForCopies } = require('../similarity/copy-check');

const TEST_HOOKS = process.env.PHOENIX_TEST_HOOKS === '1';

const types = [
  ...Object.values(LANGUAGES).map((l) => ({ name: l.jobType, queue: 'judge', cpuBound: true })),
  { name: 'copy_check', queue: 'analysis', cpuBound: true }
];

function validationError(message) {
  const e = new Error(message);
  e.name = 'ValidationError';
  return e;
}

/** Test-only lever (off unless PHOENIX_TEST_HOOKS=1): fail the first N attempts. */
function testFailure(payload, ctx) {
  if (!TEST_HOOKS || !payload.__failTimes || ctx.attempts > payload.__failTimes) return;
  const e = new Error(`simulated temporary failure (attempt ${ctx.attempts})`);
  e.code = payload.__failCode || 'EAGAIN';
  throw e;
}

function makeJudgeHandler(language) {
  return async function judgeHandler(payload, ctx) {
    testFailure(payload, ctx);
    const meta = readMeta(ctx.config.dataDir, payload.sid);
    if (!meta) throw validationError(`submission ${payload.sid} does not exist`);
    const problem = problemSet().get(meta.problem);
    if (!problem) throw validationError(`problem "${meta.problem}" does not exist`);
    const source = readSource(ctx.config.dataDir, payload.sid, language);
    return judge({
      source, language, problem,
      signal: ctx.signal,
      deadlineAt: ctx.deadlineAt,
      faultInjected: ctx.faultInjected,
      workRoot: ctx.config.workRoot
    });
  };
}

async function copyCheckHandler(payload, ctx) {
  testFailure(payload, ctx);
  const dataDir = ctx.config.dataDir;
  const meta = readMeta(dataDir, payload.sid);
  if (!meta) throw validationError(`submission ${payload.sid} does not exist`);
  const withCode = (m) => ({ id: m.id, author: m.author, problem: m.problem, language: m.language, code: readSource(dataDir, m.id, m.language) });
  const candidates = listMetas(dataDir)
    .filter((m) => m.id !== meta.id && m.problem === meta.problem && m.language === meta.language && m.author !== meta.author && !m.simulated &&
      m.status === 'judged' && m.result && m.result.verdict !== 'CE')
    .map(withCode);
  return checkForCopies(withCode(meta), candidates);
}

const handlers = Object.fromEntries(Object.values(LANGUAGES).map((l) => [l.jobType, makeJudgeHandler(l.id)]));
handlers.copy_check = copyCheckHandler;

module.exports = { types, handlers };
