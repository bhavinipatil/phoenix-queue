'use strict';
/**
 * The 3-agent pipeline. Each agent has one responsibility, its own inputs and its
 * own output, and the output of one is the input of the next:
 *
 *   triage  ->  remediation  ->  report
 *  (what is   (what to do    (explain it to
 *   wrong?)    about it?)     a human)
 *
 * Agents 1 and 2 are rule-based and statistics-driven; agent 3 can be backed by a
 * real LLM. The system always reports which path produced the text.
 */

const { triageAgent } = require('./triage');
const { remediationAgent } = require('./remediation');
const { reportAgent } = require('./report');
const llm = require('./llm');

let incidentSeq = 0;

/** Called for every terminal failure (dead-lettered or quarantined). */
async function handle(input) {
  const report = await reportAgent({
    job: input.job,
    verdict: input.verdict,
    decision: input.decision,
    breaker: input.breaker,
    typeContext: input.typeContext
  });

  return {
    id: ++incidentSeq,
    at: new Date().toISOString(),
    jobId: input.job.id,
    jobType: input.job.type,
    queue: input.job.queue,

    // agent 1
    classification: input.verdict.classification,
    triageReason: input.verdict.reason,
    triageEvidence: input.verdict.evidence,
    triageLearned: !!input.verdict.learned,
    rawError: input.verdict.rawError,

    // agent 2
    action: input.decision.action,
    remediationRationale: input.decision.rationale,
    policySource: input.decision.policySource,
    policyWhy: input.decision.policyWhy,
    maxAttempts: input.decision.maxAttempts,

    // agent 3
    report: report.text,
    reportSource: report.source,
    reportModel: report.model,

    breakerState: input.breaker.state,
    breakerOpened: input.breaker.opened,
    attempts: input.job.attempts
  };
}

module.exports = {
  handle,
  triageAgent,
  remediationAgent,
  reportAgent,
  status: llm.status,
  llmAvailable: llm.available
};
