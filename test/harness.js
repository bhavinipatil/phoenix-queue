'use strict';
/**
 * harness.js — the smallest possible test runner: named checks, one pass/fail count.
 * No framework, so the tests run anywhere Node runs (including CI) with `npm test`.
 */

const fs = require('fs');
const os = require('os');
const path = require('path');

let passed = 0;
let failed = 0;
const failures = [];

function check(name, ok, detail) {
  if (ok) {
    passed++;
    console.log(`  pass  ${name}`);
  } else {
    failed++;
    failures.push(name);
    console.log(`  FAIL  ${name}${detail !== undefined ? `  —  ${String(detail).slice(0, 2000)}` : ''}`);
  }
}

function section(title) { console.log(`\n  [${title}]`); }

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

/** Poll until fn() is truthy or the time runs out. Never hangs a test run. */
async function waitFor(fn, timeoutMs = 10000, everyMs = 25) {
  const until = Date.now() + timeoutMs;
  while (Date.now() < until) {
    try { if (await fn()) return true; } catch { /* keep polling */ }
    await sleep(everyMs);
  }
  return !!(await fn());
}

const TMP_ROOT = fs.mkdtempSync(path.join(os.tmpdir(), 'phoenix-tests-'));
let tmpN = 0;
/** A fresh empty folder under the run's temp root. */
function tmpDir(name = 'dir') {
  const d = path.join(TMP_ROOT, `${name}-${++tmpN}`);
  fs.mkdirSync(d, { recursive: true });
  return d;
}

function summary() {
  return { passed, failed, failures };
}

module.exports = { check, section, sleep, waitFor, tmpDir, summary, TMP_ROOT };
