'use strict';
/**
 * AGENT 2 — REMEDIATION.
 *
 * Input:  the triage classification.
 * Output: what to do about it, and how hard to try.
 *
 * The important part: the retry budget and the backoff delay are NOT constants.
 * They are read out of the learned statistics, so the decision reflects what
 * actually worked on this machine against this target in the recent past.
 */

function remediationAgent(verdict, policy, errCode, target, attempts, breakerState) {
  // isRealDecision=true: this is the live decision, so exploration may fire here
  const tuning = policy.decide(errCode, target, verdict.classification, true);
  const exhausted = attempts >= tuning.maxAttempts;

  let action, rationale;
  switch (verdict.classification) {
    case 'transient':
      if (exhausted) {
        action = 'dead_letter_for_retry_later';
        rationale = `retryable, but the learned budget of ${tuning.maxAttempts} attempt(s) is spent, so it is parked rather than retried forever`;
      } else {
        action = 'auto_retry_with_backoff';
        rationale = `recoverable failure; ${tuning.source} policy allows ${tuning.maxAttempts} attempts starting at ${tuning.baseBackoffMs}ms`;
      }
      break;
    case 'bad_data':
      action = 'quarantine_for_review';
      rationale = 'the payload itself is invalid, so every retry would repeat the same mistake — a human must correct the input and resubmit';
      break;
    case 'systemic':
      action = breakerState === 'open' ? 'escalate_to_oncall_and_pause_type' : 'escalate_to_oncall';
      rationale = 'a defect in our own handler; retrying cannot help, so the job type is contained and an engineer is paged';
      break;
    default:
      action = exhausted ? 'dead_letter_unclassified' : 'probe_retry_once';
      rationale = 'error not yet understood; it is retried once and the outcome is recorded so the classifier can learn it';
  }

  return {
    agent: 'remediation',
    action,
    rationale,
    maxAttempts: tuning.maxAttempts,
    baseBackoffMs: tuning.baseBackoffMs,
    policySource: tuning.source,   // 'learned' | 'default' | 'rule'
    policyWhy: tuning.why
  };
}

module.exports = { remediationAgent };
