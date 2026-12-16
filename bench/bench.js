'use strict';
/**
 * bench.js — the measurement harness. Every number quoted about this project comes
 * from here, on the machine it is run on.
 *
 *   node bench/bench.js                 default: 400 jobs, pool = cores - 1
 *   node bench/bench.js 800             800 jobs
 *   node bench/bench.js --sweep         throughput curve at 1,2,4,8,16 threads
 *
 * It runs in STAMPEDE mode: every worker thread scans from slot 0, so all threads
 * fight for the same job in the same instant. That is the worst case for the atomic
 * claim and the only honest way to show that no job is ever executed twice.
 */

const os = require('os');
const path = require('path');
const fsp = require('fs/promises');
const { spawn } = require('child_process');

const TMP = path.join(os.tmpdir(), `pq-bench-${process.pid}`);
process.env.DATA_DIR = TMP;              // keep the real learned policy untouched
process.env.MOCK = '0';

const { Engine } = require('../src/engine');

const MOCK_PORT = Number(process.env.BENCH_MOCK_PORT || 4019);
const TARGET = `http://127.0.0.1:${MOCK_PORT}/ok`;
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

function startMock() {
  const p = spawn(process.execPath, [path.join(__dirname, '..', 'mock', 'flaky-service.js')], {
    stdio: 'ignore', env: { ...process.env, MOCK_PORT: String(MOCK_PORT) }
  });
  return p;
}

async function waitForMock(timeoutMs = 5000) {
  const until = Date.now() + timeoutMs;
  while (Date.now() < until) {
    try {
      const r = await fetch(TARGET);
      if (r.ok) { await r.text(); return true; }
    } catch { /* not up yet */ }
    await sleep(100);
  }
  return false;
}

const TERMINAL = new Set(['completed', 'dead_letter', 'quarantined', 'skipped_dup']);

async function runOnce({ jobs, workers, label }) {
  const engine = new Engine({ workerCount: workers, stampede: true, ioConcurrency: 4 });
  engine.start();
  await sleep(250);                       // let threads come up

  const t0 = Date.now();
  for (let i = 0; i < jobs; i++) {
    engine.enqueue('check_link', { url: TARGET, timeoutMs: 5000 });
  }

  // Wait for every job to reach a terminal state.
  let guard = 0;
  for (;;) {
    const c = engine.counts();
    const terminal = [...TERMINAL].reduce((a, k) => a + (c[k] || 0), 0);
    if (terminal >= jobs) break;
    if (++guard > 1200) { console.log('  ! timed out waiting for drain'); break; }
    await sleep(50);
  }
  const elapsedMs = Date.now() - t0;

  const audit = engine.audit();
  const counts = engine.counts();
  const perWorker = [...engine.perWorker.entries()].map(([id, w]) => `w${id}:${w.done}`).join(' ');
  await engine.stop();

  const row = {
    label: label || `${workers} threads`,
    workers,
    jobs,
    elapsedMs,
    throughput: +(jobs / (elapsedMs / 1000)).toFixed(1),
    claimsWon: audit.claimsWon,
    claimsLost: audit.claimsLostToPeer,
    claimsMissed: audit.claimsMissed,
    claimAttempts: audit.claimAttempts,
    completed: counts.completed || 0,
    failed: (counts.dead_letter || 0) + (counts.quarantined || 0),
    duplicateCompletions: audit.duplicateCompletions,
    verdict: audit.verdict,
    perWorker
  };
  return row;
}

function printRow(r) {
  console.log(
    `  ${String(r.label).padEnd(12)} ` +
    `jobs ${String(r.jobs).padStart(4)}  ` +
    `${String(r.elapsedMs + 'ms').padStart(8)}  ` +
    `${String(r.throughput).padStart(7)} jobs/s  ` +
    `claim attempts ${String(r.claimAttempts).padStart(5)} (won ${r.claimsWon} / lost ${r.claimsLost})  ` +
    `duplicates ${r.duplicateCompletions}`
  );
}

async function main() {
  const args = process.argv.slice(2);
  const sweep = args.includes('--sweep');
  const jobs = Number(args.find((a) => /^\d+$/.test(a))) || 400;

  const cores = typeof os.availableParallelism === 'function' ? os.availableParallelism() : os.cpus().length;

  await fsp.mkdir(TMP, { recursive: true });
  const mock = startMock();
  const up = await waitForMock();
  if (!up) { console.error('mock service did not start'); mock.kill(); process.exit(1); }

  console.log('\n  Phoenix Queue — benchmark');
  console.log(`  machine: ${os.platform()} ${os.arch()}, ${cores} cores reported, node ${process.version}`);
  console.log(`  target:  ${TARGET} (local HTTP, so network latency does not dominate)`);
  console.log(`  mode:    STAMPEDE — every thread scans from slot 0, maximum claim contention\n`);

  const rows = [];
  try {
    if (sweep) {
      const sizes = [1, 2, 4, 8, 16].filter((n, i) => i === 0 || n <= Math.max(16, cores * 4));
      for (const w of sizes) {
        const r = await runOnce({ jobs, workers: w, label: `${w} thread${w > 1 ? 's' : ''}` });
        rows.push(r); printRow(r);
        await sleep(300);
      }
    } else {
      const w = Math.max(2, cores - 1);
      const r = await runOnce({ jobs, workers: w, label: `${w} threads` });
      rows.push(r); printRow(r);
    }
  } finally {
    mock.kill();
    await fsp.rm(TMP, { recursive: true, force: true }).catch(() => {});
  }

  const totalAttempts = rows.reduce((a, r) => a + r.claimAttempts, 0);
  const totalDupes = rows.reduce((a, r) => a + r.duplicateCompletions, 0);
  const best = rows.reduce((a, r) => (r.throughput > a.throughput ? r : a), rows[0]);

  console.log('\n  ---- summary -------------------------------------------------');
  console.log(`  total atomic claim attempts across all runs : ${totalAttempts}`);
  console.log(`  duplicate completions                       : ${totalDupes}`);
  console.log(`  peak throughput                             : ${best.throughput} jobs/s at ${best.workers} threads`);
  console.log(`  correctness verdict                         : ${totalDupes === 0 ? 'PASS — no job was ever executed twice' : 'FAIL'}`);
  console.log('  --------------------------------------------------------------\n');

  if (sweep) {
    console.log('  Copy this line for your notes:');
    console.log(`  "${jobs} jobs per run, pool sizes ${rows.map((r) => r.workers).join('/')} threads, ` +
      `peak ${best.throughput} jobs/s at ${best.workers} threads, ` +
      `${totalAttempts} atomic claim attempts, ${totalDupes} duplicate executions."\n`);
  }

  process.exit(totalDupes === 0 ? 0 : 1);
}

main().catch((e) => { console.error(e); process.exit(1); });
