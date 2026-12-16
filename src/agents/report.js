'use strict';
/**
 * AGENT 3 — REPORT.
 *
 * Input:  the job, the triage verdict, the remediation action, the breaker state.
 * Output: an incident summary a human can act on.
 *
 * Two paths, and the dashboard always says which one produced the text:
 *   llm      — a real model wrote it (Gemini or Groq), so each report is different
 *   template — deterministic fallback, used when no key is set or the call fails
 */

const llm = require('./llm');

const SYSTEM_PROMPT = `You are the reporting agent inside a job-queue system.
Write a short incident report for an engineer. Rules:
- 3 to 5 sentences, plain prose, no bullet points, no markdown headings.
- State what failed, the evidence (error code or HTTP status), why it was classified the way it was, and what the system did about it.
- If the classification is systemic, say clearly that a human must fix the code and name the handler.
- Never invent details that are not in the data you are given.
- Do not speculate about causes you have no evidence for.`;

function buildPrompt(input) {
  const { job, verdict, decision, breaker, typeContext } = input;
  const errs = job.errors.slice(-3).map((e, i) =>
    `  attempt ${e.attempt}: ${e.name}${e.code ? ' code=' + e.code : ''}${e.status ? ' status=' + e.status : ''} — ${e.message}`
  ).join('\n');

  return `JOB
  id: ${job.id}
  type: ${job.type}
  queue: ${job.queue}
  attempts made: ${job.attempts}
  payload (redacted): ${JSON.stringify(job.payload)}

ERRORS (most recent last)
${errs || '  none recorded'}
${job.errors.at(-1)?.stackTop ? `  stack: ${job.errors.at(-1).stackTop}` : ''}

TRIAGE
  classification: ${verdict.classification}
  reason: ${verdict.reason}
  learned from past outcomes: ${verdict.learned ? 'yes' : 'no'}
  recent failure rate for this job type: ${Math.round((typeContext.typeFailureRate || 0) * 100)}% over ${typeContext.typeSamples || 0} runs

REMEDIATION
  action taken: ${decision.action}
  rationale: ${decision.rationale}
  retry budget used: ${job.attempts}/${decision.maxAttempts} (policy source: ${decision.policySource})
  policy basis: ${decision.policyWhy}

CIRCUIT BREAKER
  state for this job type: ${breaker.state}
  opened by this failure: ${breaker.opened ? 'yes' : 'no'}`;
}

function template(input) {
  const { job, verdict, decision, breaker, typeContext } = input;
  const last = job.errors.at(-1) || {};
  const ev = last.code ? `code ${last.code}` : last.status ? `HTTP ${last.status}` : last.name || 'an unidentified error';

  const lines = [];
  lines.push(`Job #${job.id} of type "${job.type}" on the ${job.queue} queue failed ${job.attempts} time(s), most recently with ${ev}: ${last.message || 'no message'}.`);
  lines.push(`Triage classified this as ${verdict.classification} because ${verdict.reason}.`);

  if (verdict.classification === 'systemic') {
    lines.push(`This is a defect in our own handler rather than an environmental problem, so retrying cannot help and a developer has to change the code${last.stackTop ? ` (stack: ${last.stackTop})` : ''}.`);
  } else if (verdict.classification === 'bad_data') {
    lines.push(`The payload itself is invalid, so the job has been quarantined rather than retried; someone needs to correct the input and resubmit it.`);
  } else {
    lines.push(`The failure is recoverable in principle, and the retry budget for this error was ${decision.maxAttempts} attempt(s) (${decision.policySource} policy: ${decision.policyWhy}).`);
  }

  lines.push(`Action taken: ${decision.action.replace(/_/g, ' ')} — ${decision.rationale}.`);
  lines.push(`Circuit breaker for "${job.type}" is ${breaker.state}${breaker.opened ? ', opened by this failure, so only this job type is paused while every other type keeps processing' : ''}. Recent failure rate for this type is ${Math.round((typeContext.typeFailureRate || 0) * 100)}% over ${typeContext.typeSamples || 0} runs.`);

  return lines.join(' ');
}

async function reportAgent(input) {
  const llmText = await llm.generate(SYSTEM_PROMPT, buildPrompt(input));
  if (llmText && llmText.length > 40) {
    return { text: llmText, source: 'llm', model: llm.status().model };
  }
  return { text: template(input), source: 'template', model: null };
}

module.exports = { reportAgent, template, SYSTEM_PROMPT, buildPrompt };
