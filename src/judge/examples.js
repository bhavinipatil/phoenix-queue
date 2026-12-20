'use strict';
/**
 * examples.js — sample programs in examples/<problem>/<expected-verdict>.<ext>.
 *
 * The file name says what the judge must answer (accepted, wrong-answer, ...), so the
 * same files serve the "contest rush" demo, the load test and the end-to-end tests.
 */

const fs = require('fs');
const path = require('path');

const DIR = path.join(__dirname, '..', '..', 'examples');
const EXPECT = { 'accepted': 'AC', 'wrong-answer': 'WA', 'time-limit': 'TLE', 'runtime-error': 'RE', 'compile-error': 'CE', 'memory-limit': 'MLE' };
const LANG_OF_EXT = { cpp: 'cpp', py: 'python', java: 'java' };

function loadExamples(dir = DIR) {
  const out = [];
  if (!fs.existsSync(dir)) return out;
  for (const problem of fs.readdirSync(dir).sort()) {
    const folder = path.join(dir, problem);
    if (!fs.statSync(folder).isDirectory()) continue;
    for (const file of fs.readdirSync(folder).sort()) {
      const m = file.match(/^([a-z-]+)\.(cpp|py|java)$/);
      if (!m || !EXPECT[m[1]]) continue;
      out.push({ problem, language: LANG_OF_EXT[m[2]], expected: EXPECT[m[1]], file: `${problem}/${file}`, code: fs.readFileSync(path.join(folder, file), 'utf8') });
    }
  }
  return out;
}

module.exports = { loadExamples };
