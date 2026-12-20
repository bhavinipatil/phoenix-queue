'use strict';
/**
 * e2e.test.js — the whole judge as a real process, attacked on purpose:
 * a contest rush, a worker thread killed mid-judging, then the server itself killed
 * with kill -9 and restarted. Every submission must still get exactly the verdict
 * its program deserves, exactly once.
 */

const path = require('path');
const { spawn } = require('child_process');
const { check, section, sleep, waitFor, tmpDir } = require('./harness');
const { loadExamples } = require('../src/judge/examples');

const ROOT = path.join(__dirname, '..');
const TOKEN = 'e2e-operator-token-0123456789abcdef';
const kids = new Set();
process.on('exit', () => { for (const k of kids) { try { k.kill('SIGKILL'); } catch { /* gone */ } } });

function startServer(dataDir, extraEnv = {}) {
  const child = spawn(process.execPath, [path.join(ROOT, 'src', 'server.js')], {
    env: { ...process.env, PORT: '0', HOST: '127.0.0.1', DATA_DIR: dataDir, OPERATOR_TOKEN: TOKEN, SUBMIT_RATE_LIMIT: '100000', ...extraEnv },
    stdio: ['ignore', 'pipe', 'pipe']
  });
  kids.add(child);
  child.on('exit', () => kids.delete(child));
  let out = '';
  child.stdout.on('data', (d) => { out += d; });
  child.stderr.on('data', (d) => { out += d; });
  const exited = new Promise((r) => child.on('exit', (code, sig) => r({ code, sig })));
  const port = () => { const m = /http:\/\/localhost:(\d+)/.exec(out); return m ? Number(m[1]) : null; };
  return { child, exited, port, out: () => out };
}

module.exports = async function e2eTests() {
  section('end to end: contest rush + a killed worker + kill -9 of the whole server');
  const dataDir = tmpDir('e2e');
  const examples = loadExamples();

  const s1 = startServer(dataDir);
  check('the server starts as its own process', await waitFor(() => s1.port(), 30000, 50), s1.out());
  const B1 = `http://127.0.0.1:${s1.port()}`;
  const op = (base, p, body = {}) => fetch(base + p, { method: 'POST', headers: { 'content-type': 'application/json', 'x-operator-token': TOKEN }, body: JSON.stringify(body) });
  const list = async (base) => (await (await fetch(`${base}/api/submissions?limit=500`)).json());

  await op(B1, '/api/admin/crash-worker');
  const rush = await (await op(B1, '/api/admin/rush', { count: 60 })).json();
  check('60 students submit at the same moment; all are accepted', rush.accepted === 60, JSON.stringify(rush));
  await waitFor(async () => (await list(B1)).filter((s) => s.status === 'judged').length >= 15, 120000, 100);
  const stats1 = await (await fetch(`${B1}/api/stats`)).json();
  check('a worker thread was killed mid-judging and its submission was requeued at once', stats1.audit.crashRequeues >= 1, JSON.stringify(stats1.audit));
  const judgedBefore = (await list(B1)).filter((s) => s.status === 'judged').length;

  s1.child.kill('SIGKILL');                                           // no warning, no cleanup
  await s1.exited;
  check('the whole server was killed (kill -9) with submissions still waiting', judgedBefore > 0 && judgedBefore < 60, `${judgedBefore}/60 judged`);

  const s2 = startServer(dataDir);
  check('it starts again on the same data (the dead process\'s lock does not block it)', await waitFor(() => s2.port(), 30000, 50), s2.out());
  // The start-up lines can arrive in several pieces through the pipe, so wait for them.
  await waitFor(() => /job log:/.test(s2.out()), 10000, 50);
  check('and reports how many unfinished jobs it restored from the job log', /restored from the last run/.test(s2.out()), s2.out().split('\n').find((l) => /job log/.test(l)));
  check('programs the killed server left running were found and stopped (they would slow every new submission)',
    !/left running by the previous run/.test(s2.out()) || /stopped \d+ program\(s\)/.test(s2.out()), s2.out());
  const B2 = `http://127.0.0.1:${s2.port()}`;
  const finished = await waitFor(async () => (await list(B2)).every((s) => s.status === 'judged' || s.status === 'system_error'), 240000, 200);
  const all = await list(B2);
  check('after the restart, every one of the 60 submissions was judged — none lost', finished && all.length === 60 && all.every((s) => s.status === 'judged'), `${all.filter((s) => s.status === 'judged').length}/60`);

  const wrong = [];
  let checked = 0;
  for (const s of all) {
    const full = await (await fetch(`${B2}/api/submissions/${s.id}`)).json();
    const x = examples.find((e) => e.code === full.code);
    if (!x) continue;
    checked++;
    if (!full.result || full.result.verdict !== x.expected) {
      wrong.push(`${x.file}: expected ${x.expected}, got ${full.result ? `${full.result.verdict} on test ${full.result.failedTest} (${full.result.timeMs} ms) ${(full.result.detail || '').split('\n')[0]}` : full.status}`);
    }
  }
  check('and each got exactly the verdict its program deserves, despite both crashes', checked === 60 && wrong.length === 0,
    `${wrong.length} wrong of ${checked}:\n      ${[...new Set(wrong)].join('\n      ')}`);
  const stats2 = await (await fetch(`${B2}/api/stats`)).json();
  check('the restarted server accepted exactly one result per job', stats2.audit.duplicateCompletions === 0, JSON.stringify(stats2.audit));

  if (process.platform === 'win32') {
    console.log('  skip  Ctrl+C test (Windows cannot send Ctrl+C to another process from a script; the same shutdown code runs in the queue tests)');
    s2.child.kill();
    await s2.exited;
  } else {
    // Ctrl+C while a submission is being judged: it finishes, then the server exits.
    const slow = examples.find((x) => x.expected === 'TLE' && x.language === 'python') || examples.find((x) => x.expected === 'TLE');
    const r = await fetch(`${B2}/api/submissions`, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ problem: slow.problem, language: slow.language, code: slow.code, author: 'last' }) });
    const { id } = await r.json();
    await waitFor(async () => (await (await fetch(`${B2}/api/submissions/${id}`)).json()).status === 'judging', 20000, 50);
    s2.child.kill('SIGINT');
    const ex = await Promise.race([s2.exited, sleep(60000).then(() => ({ code: 'timeout' }))]);
    check('Ctrl+C: the submission being judged finishes first, then the server exits cleanly (code 0)', ex.code === 0 && /1 running job\(s\) finished, 0 handed back/.test(s2.out()),
      `exit ${JSON.stringify(ex)} | ${s2.out().split('\n').filter((l) => /shutting|done/.test(l)).join(' | ')}`);
    const s3 = startServer(dataDir);
    await waitFor(() => s3.port(), 30000, 50);
    const B3 = `http://127.0.0.1:${s3.port()}`;
    const last = await (await fetch(`${B3}/api/submissions/${id}`)).json();
    check('and its verdict was saved before exiting', last.status === 'judged' && last.result.verdict === slow.expected, JSON.stringify(last.result));
    s3.child.kill('SIGKILL');
    await s3.exited;
  }
};
