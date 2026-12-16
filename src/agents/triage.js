'use strict';
/**
 * AGENT 1 — TRIAGE.
 *
 * Input:  the real error object, plus how widely this job type is failing.
 * Output: one of transient | bad_data | systemic, with the evidence it used.
 *
 * It answers one question: whose fault is this — theirs, the data's, or ours?
 * It never guesses from the message text; it reads the error's code/status, and
 * for codes it has no rule for it asks the learned policy what past outcomes showed.
 */

const { classify } = require('../classify');
const { LearnedPolicy } = require('../policy');

function triageAgent(err, typeContext, policy) {
  const target = err.host || null;
  let verdict = classify(err, typeContext);

  if (verdict.klass === 'unknown') {
    const errKey = LearnedPolicy.codeOf(err);
    const learned = policy.learnedClassFor(errKey, target || typeContext.jobType);
    if (learned) {
      const key = LearnedPolicy.key(errKey, target || typeContext.jobType);
      const e = policy.stats[key];
      verdict = {
        klass: learned,
        reason: `no built-in rule for ${errKey}; learned from ${e.seen} past outcomes (${e.recovered} recovered) that it behaves as ${learned}`,
        evidence: { code: errKey, learnedFrom: key, samples: e.seen, recoveryRate: e.recoveryRate },
        learned: true
      };
    }
  }

  return {
    agent: 'triage',
    classification: verdict.klass,
    reason: verdict.reason,
    evidence: verdict.evidence,
    learned: !!verdict.learned,
    rawError: {
      name: err.name, code: err.code, status: err.status,
      message: err.message, stackTop: err.stackTop
    }
  };
}

module.exports = { triageAgent };
