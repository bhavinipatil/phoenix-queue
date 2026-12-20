'use strict';
/**
 * recovery.js — what to do when a job fails.
 *
 * Two steps, each with one job:
 *
 *   triage()     whose fault is it?   transient | bad_data | systemic | unknown
 *   remediate()  what should happen?  retry (how often, how long to wait) or give up
 *
 * Triage reads the error's real code or status (see classify.js); for a code it has
 * no rule for, it asks the learned policy what past outcomes showed. Remediation
 * reads the retry budget and backoff out of the learned statistics, so the decision
 * reflects what actually worked on this machine in the recent past.
 *
 * Both are plain functions with no I/O, which keeps them easy to test.
 */

const { classify } = require('./classify');
const { LearnedPolicy } = require('./policy');

function triage(err, typeContext, policy) {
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
        reason: `no built-in rule for ${errKey}; learned from ${e.resolved} finished outcomes (${e.recovered} recovered) that it behaves as ${learned}`,
        evidence: { code: errKey, learnedFrom: key, samples: e.resolved, recoveryRate: e.recoveryRate },
        learned: true
      };
    }
  }

  return {
    classification: verdict.klass,
    reason: verdict.reason,
    evidence: verdict.evidence,
    learned: !!verdict.learned
  };
}

function remediate(verdict, policy, errCode, target, attempts, breakerState) {
  // isRealDecision=true: this is the live decision, so exploration may fire here
  const tuning = policy.decide(errCode, target, verdict.classification, true);
  const exhausted = attempts >= tuning.maxAttempts;

  let action, rationale;
  switch (verdict.classification) {
    case 'transient':
      if (exhausted) {
        action = 'dead_letter';
        rationale = `retryable, but the learned budget of ${tuning.maxAttempts} attempt(s) is spent, so it is parked rather than retried forever`;
      } else {
        action = 'retry_with_backoff';
        rationale = `recoverable failure; ${tuning.source} policy allows ${tuning.maxAttempts} attempts starting at ${tuning.baseBackoffMs}ms`;
      }
      break;
    case 'bad_data':
      action = 'quarantine';
      rationale = 'the input itself is invalid, so every retry would repeat the same mistake';
      break;
    case 'systemic':
      action = breakerState === 'open' ? 'escalate_and_pause_type' : 'escalate';
      rationale = 'a defect in our own handler or toolchain; retrying cannot help, so an operator must fix it';
      break;
    default:
      action = exhausted ? 'dead_letter' : 'probe_retry';
      rationale = 'error not yet understood; it is retried once and the outcome is recorded so the policy can learn it';
  }

  return {
    action,
    rationale,
    maxAttempts: tuning.maxAttempts,
    baseBackoffMs: tuning.baseBackoffMs,
    policySource: tuning.source,   // 'learned' | 'default' | 'rule'
    policyWhy: tuning.why
  };
}

module.exports = { triage, remediate };
