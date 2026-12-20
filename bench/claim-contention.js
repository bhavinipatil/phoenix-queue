'use strict';
/**
 * claim-contention.js — how fast and how safely worker threads claim jobs.
 *
 *   npm run bench:claims                default: 400 jobs, pool = cores - 1
 *   node bench/claim-contention.js 800  800 jobs
 *   npm run bench:sweep                 throughput curve at 1, 2, 4, 8, 16 threads
 *
 * It runs in STAMPEDE mode: every worker thread picks the same best job and a short
 * busy-spin widens the race window, so all threads fight for the same job in the same instant. That is the worst case for the atomic
 * claim and the only honest way to show that no job is ever executed twice.
 */

const os = require('os');
const path = require('path');
const http = require('http');
const fsp = require('fs/promises');

const TMP = path.join(os.tmpdir(), `pq-bench-${process.pid}`);
const { Engine } = require('../src/queue/engine');

let TARGET = null;
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

/** A tiny local HTTP server for the jobs to call. */
function startTarget() {
  return new Promise((resolve) => {
    const server = http.createServer((req, res) => { res.setHeader('content-type', 'text/plain'); res.end('ok'); });
    server.keepAliveTimeout = 1000;
    server.listen(0, '127.0.0.1', () => resolve(server));
  });
}

const TERMINAL = new Set(['completed', 'dead_letter', 'quarantined', 'skipped_dup']);

async function runOnce({ jobs, workers, label }) {
  const engine = new Engine({
    registry: path.join(__dirname, 'bench-registry.js'), dataDir: TMP, policyFile: null,
    workerCount: workers, stampede: true, ioConcurrency: 4
  });
  engine.start();
  await engine.whenReady();               // start the clock only once every thread is up

  const t0 = Date.now();
  for (let i = 0; i < jobs; i++) {
    engine.enqueue('ping', { url: TARGET });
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
    lateResultsRejected: audit.lateResultsRejected,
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
    `duplicates ${r.duplicateCompletions}  late-rejected ${r.lateResultsRejected}`
  );
}

async function main() {
  const args = process.argv.slice(2);
  const sweep = args.includes('--sweep');
  const jobs = Number(args.find((a) => /^\d+$/.test(a))) || 400;

  const cores = typeof os.availableParallelism === 'function' ? os.availableParallelism() : os.cpus().length;

  await fsp.mkdir(TMP, { recursive: true });
  const target = await startTarget();
  TARGET = `http://127.0.0.1:${target.address().port}/`;

  console.log('\n  Phoenix — claim benchmark');
  console.log(`  machine: ${os.platform()} ${os.arch()}, ${cores} cores reported, node ${process.version}`);
  console.log(`  target:  ${TARGET} (local HTTP, so network latency does not dominate)`);
  console.log(`  mode:    STAMPEDE — every thread goes for the same job, maximum claim contention\n`);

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
    target.close();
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
    console.log('  Summary:');
    console.log(`  "${jobs} jobs per run, pool sizes ${rows.map((r) => r.workers).join('/')} threads, ` +
      `peak ${best.throughput} jobs/s at ${best.workers} threads, ` +
      `${totalAttempts} atomic claim attempts, ${totalDupes} duplicate executions."\n`);
  }

  // A ready-to-paste Markdown table, so the README quotes THIS machine's numbers.
  const cpu = (os.cpus()[0] && os.cpus()[0].model || 'unknown CPU').replace(/\s+/g, ' ').trim();
  const totalLost = rows.reduce((a, r) => a + r.claimsLost, 0);
  const md = [
    `From \`npm run ${sweep ? 'bench:sweep' : 'bench:claims'}\` on ${new Date().toISOString().slice(0, 10)}: ${cpu}, ` +
      `${cores} cores reported, ${os.platform()} ${os.arch()}, Node ${process.version}, ${jobs} jobs per run.`,
    '',
    `| threads | ${jobs} jobs in | throughput | claim attempts | contended | duplicates |`,
    '|---|---|---|---|---|---|',
    ...rows.map((r) => `| ${r.workers} | ${r.elapsedMs} ms | ${Math.round(r.throughput)} jobs/s | ${r.claimAttempts} | ${r.claimsLost} | ${r.duplicateCompletions} |`),
    '',
    `**${totalAttempts.toLocaleString('en-US')} atomic claim attempts, ${totalLost.toLocaleString('en-US')} genuinely contended, ${totalDupes} duplicate executions.**`,
    ''
  ].join('\n');
  const out = path.join(__dirname, 'claim-results.md');
  await fsp.writeFile(out, md);
  console.log(`  Results table written to ${out}\n`);

  process.exit(totalDupes === 0 ? 0 : 1);
}

main().catch((e) => { console.error(e); process.exit(1); });
