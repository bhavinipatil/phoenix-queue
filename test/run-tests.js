'use strict';
/**
 * run-tests.js — runs every test file and prints one pass/fail count.
 *
 *   npm test                  everything
 *   node test/run-tests.js queue judge    only the named files
 *
 * A file that throws is reported as a failure; the others still run.
 */

const path = require('path');
const fs = require('fs');
const { check, summary, TMP_ROOT } = require('./harness');

const FILES = ['queue', 'judge', 'http', 'e2e'];

(async () => {
  const only = process.argv.slice(2);
  const run = only.length ? FILES.filter((f) => only.includes(f)) : FILES;
  console.log('\n  Phoenix — tests');
  const t0 = Date.now();
  for (const name of run) {
    console.log(`\n  ===== ${name}.test.js =====`);
    try {
      await require(path.join(__dirname, `${name}.test.js`))();
    } catch (e) {
      check(`${name}.test.js ran to the end without crashing`, false, e && e.stack);
    }
  }
  const s = summary();
  console.log(`\n  ${s.passed} passed, ${s.failed} failed  (${((Date.now() - t0) / 1000).toFixed(1)} s)`);
  if (s.failed) console.log(`  failed:\n    - ${s.failures.join('\n    - ')}`);
  try { fs.rmSync(TMP_ROOT, { recursive: true, force: true }); } catch { /* best effort */ }
  process.exit(s.failed ? 1 : 0);
})();
