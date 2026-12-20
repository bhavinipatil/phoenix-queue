#!/usr/bin/env node
'use strict';
/**
 * load-test.js — a contest rush: N submissions arrive at the same moment.
 *
 *   npm run load-test                      500 submissions
 *   node bench/load-test.js --count 1200   more than the queue accepts: some get 429
 *
 * Uses the sample programs in examples/ (correct, wrong, too slow, crashing, not
 * compiling), so every verdict is known in advance and checked. Runs the real server
 * code in this process with the job log ON, on this machine's cores.
 *
 * Reports: how many were accepted / refused, end-to-end time from submit to verdict
 * (median, 95th percentile, max), verdicts per second, and the correctness checks —
 * lost submissions, duplicate results, wrong verdicts. Writes bench/load-results.md.
 */

const fs = require('fs');
const os = require('os');
const path = require('path');
const { buildServer } = require('../src/server');
const { loadExamples } = require('../src/judge/examples');
const { BackpressureError } = require('../src/queue/engine');

const arg = (name, def) => { const i = process.argv.indexOf(name); return i > 0 ? Number(process.argv[i + 1]) : def; };
const COUNT = arg('--count', 500);

const pct = (arr, p) => { if (!arr.length) return 0; const s = [...arr].sort((a, b) => a - b); return s[Math.min(s.length - 1, Math.floor((p / 100) * s.length))]; };

(async () => {
  const dataDir = fs.mkdtempSync(path.join(os.tmpdir(), 'phoenix-load-'));
  const svc = buildServer({ port: 0, dataDir, env: { ...process.env, DATA_DIR: dataDir, COPY_CHECK: '0' } });
  svc.engine.start();
  await svc.engine.whenReady();
  const usable = loadExamples().filter((x) => svc.judge.toolchains[x.language] && svc.judge.toolchains[x.language].available);
  if (!usable.length) { console.error('no sample program can be judged on this machine'); process.exit(1); }

  console.log(`\n  contest rush: ${COUNT} submissions at once, ${svc.engine.workerCount} worker threads on ${os.availableParallelism ? os.availableParallelism() : os.cpus().length} cores\n`);
  const sent = new Map();          // submission id -> { at, expected }
  let refused = 0, retryAfter = null;
  const t0 = Date.now();
  for (let i = 0; i < COUNT; i++) {
    const x = usable[i % usable.length];
    try {
      const m = svc.judge.submit({ problem: x.problem, language: x.language, code: x.code, author: `student-${i}` });
      sent.set(m.id, { at: Date.now(), expected: x.expected });
    } catch (e) {
      if (!(e instanceof BackpressureError)) throw e;
      refused++;
      retryAfter = e.retryAfterSeconds;
    }
  }
  const submitMs = Date.now() - t0;

  const latencies = [];
  const pending = new Set(sent.keys());
  const wrong = [];
  let systemErrors = 0;
  svc.engine.on('finished', (rec) => {
    const sid = rec.rawPayload && rec.rawPayload.sid;
    if (!pending.has(sid) || !rec.type.startsWith('judge_')) return;
    pending.delete(sid);
    const s = sent.get(sid);
    latencies.push(Date.now() - s.at);
    if (rec.status !== 'completed') systemErrors++;
    else if (rec.result.verdict !== s.expected) wrong.push({ sid, expected: s.expected, got: rec.result.verdict });
  });
  const limit = Date.now() + 30 * 60 * 1000;
  while (pending.size && Date.now() < limit) await new Promise((r) => setTimeout(r, 100));
  const totalMs = Date.now() - t0;
  const audit = svc.engine.audit();
  await svc.close();

  const lines = [
    `# Load test — contest rush`,
    ``,
    `Machine: ${os.cpus()[0].model.trim()}, ${os.availableParallelism ? os.availableParallelism() : os.cpus().length} cores, ${os.platform()} ${os.release()}, Node ${process.version}`,
    `Worker threads: ${svc.engine.workerCount}. Job log: on (fsync batch). Copy check: off (measured separately).`,
    ``,
    `| Measure | Result |`,
    `|---|---|`,
    `| Submissions sent at once | ${COUNT} |`,
    `| Accepted | ${sent.size} (in ${submitMs} ms) |`,
    `| Refused with 429 + Retry-After | ${refused}${retryAfter ? ` (retry in ${retryAfter} s)` : ''} |`,
    `| All accepted ones judged in | ${(totalMs / 1000).toFixed(1)} s |`,
    `| Verdicts per second | ${(sent.size / (totalMs / 1000)).toFixed(1)} |`,
    `| Submit → verdict, median | ${(pct(latencies, 50) / 1000).toFixed(1)} s |`,
    `| Submit → verdict, 95th percentile | ${(pct(latencies, 95) / 1000).toFixed(1)} s |`,
    `| Submit → verdict, max | ${(Math.max(0, ...latencies) / 1000).toFixed(1)} s |`,
    `| Lost (accepted but never judged) | ${pending.size} |`,
    `| Judged twice (duplicate results accepted) | ${audit.duplicateCompletions} |`,
    `| Wrong verdicts | ${wrong.length} |`,
    `| System errors | ${systemErrors} |`,
    ``,
    `The time each submission waits is mostly queueing: a burst of ${COUNT} is ${Math.round(COUNT / svc.engine.workerCount)} submissions per worker thread,`,
    `and some sample programs deliberately run until their time limit.`,
    ``
  ];
  fs.writeFileSync(path.join(__dirname, 'load-results.md'), lines.join('\n'));
  console.log(lines.slice(5).join('\n'));
  fs.rmSync(dataDir, { recursive: true, force: true });
  process.exit(pending.size || audit.duplicateCompletions || wrong.length ? 1 : 0);
})().catch((e) => { console.error(e); process.exit(1); });
