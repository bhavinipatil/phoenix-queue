'use strict';
/**
 * judge.test.js — grading: verdicts, limits, the submission store, the
 * judge service on the real queue, and copy detection.
 */

const fs = require('fs');
const os = require('os');
const path = require('path');
const crypto = require('crypto');
const { spawnSync } = require('child_process');

const { check, section, waitFor, tmpDir } = require('./harness');
const { judge, runProcess, spawnFailure, cleanCompilerOutput, needsWarmup, JudgeSystemError } = require('../src/judge/runner');
const { detectToolchains, minimalEnv } = require('../src/judge/languages');
const { ProblemSet } = require('../src/judge/problems');
const { sameOutput } = require('../src/judge/compare');
const { SubmissionStore, MAX_SOURCE_BYTES } = require('../src/judge/store');
const { JudgeService } = require('../src/judge/service');
const { loadExamples } = require('../src/judge/examples');
const { Engine } = require('../src/queue/engine');
const { OPEN, CLOSED } = require('../src/queue/breaker');
const { tokenize } = require('../src/similarity/tokenize');
const { fingerprint, features, lcsLength, winnow, gramHashes } = require('../src/similarity/features');
const { loadModel, score } = require('../src/similarity/model');
const { checkForCopies } = require('../src/similarity/copy-check');

const ROOT = path.join(__dirname, '..');
const SOL = path.join(__dirname, 'fixtures', 'solutions');
const REGISTRY = path.join(ROOT, 'src', 'judge', 'registry.js');
const problems = new ProblemSet();
const tc = detectToolchains();
const has = (lang) => !!(tc[lang] && tc[lang].available);
const run = (file, problemId, extra = {}) => {
  const ext = file.split('.').pop();
  const language = { cpp: 'cpp', py: 'python', java: 'java' }[ext];
  return judge({ source: fs.readFileSync(path.join(SOL, file), 'utf8'), language, problem: problems.get(problemId), deadlineAt: Date.now() + 55000, ...extra });
};

module.exports = async function judgeTests() {
  // ================================================================ problems
  section('the problem set');
  {
    const list = problems.publicList();
    check('six problems are loaded, each with hidden tests', list.length === 6 && list.every((p) => p.tests >= 4), JSON.stringify(list.map((p) => `${p.id}:${p.tests}`)));
    const view = problems.publicView('max-subarray');
    check('what the browser sees has the statement but never the test data', view.statement.includes('Maximum') && !('input' in view) && !JSON.stringify(view).includes('.in'));
    check('every test has an expected output', [...problems.problems.values()].every((p) => p.tests.every((t) => fs.existsSync(t.output))));
    const py = spawnSync(process.platform === 'win32' ? 'python' : 'python3', ['--version']);
    if (py.status === 0) {
      const out = tmpDir('rebuild');
      const r = spawnSync(process.platform === 'win32' ? 'python' : 'python3', [path.join(ROOT, 'tools', 'build-problems.py'), '--out', out], { encoding: 'utf8' });
      const hash = (dir) => {
        const h = crypto.createHash('sha256');
        const walk = (d) => fs.readdirSync(d).sort().forEach((f) => { const p = path.join(d, f); if (fs.statSync(p).isDirectory()) walk(p); else h.update(f).update(fs.readFileSync(p)); });
        walk(dir);
        return h.digest('hex');
      };
      check('the tests are reproducible: regenerating them gives byte-identical files', r.status === 0 && hash(out) === hash(path.join(ROOT, 'problems')), r.stderr);
    } else {
      console.log('  skip  test regeneration (Python not found)');
    }
  }

  // ================================================================ compare
  section('output comparison');
  check('extra spaces, blank lines and Windows line endings are not a Wrong Answer', sameOutput(Buffer.from('1 2\r\n3  \n\n'), Buffer.from('1 2\n3\n')));
  check('a different number is a Wrong Answer', !sameOutput(Buffer.from('1 2 4'), Buffer.from('1 2 3')));
  check('missing or extra output is a Wrong Answer', !sameOutput(Buffer.from('1 2'), Buffer.from('1 2 3')) && !sameOutput(Buffer.from('1 2 3 4'), Buffer.from('1 2 3')));

  // ================================================================ verdicts
  section('verdicts: every way a submission can end');
  check('at least one toolchain is installed on this machine', has('cpp') || has('python') || has('java'), JSON.stringify(tc));
  for (const [lang, name] of [['cpp', 'C++ (g++)'], ['python', 'Python 3'], ['java', 'Java (JDK)']]) {
    if (!has(lang)) console.log(`  skip  ${name} tests — not installed here (the judge simply offers the other languages)`);
  }
  if (has('cpp')) {
    const ok = await run('max-subarray.ok.cpp', 'max-subarray');
    check('C++: a correct solution is Accepted on every test', ok.verdict === 'AC' && ok.passed === ok.total, JSON.stringify(ok));
    const ovf = await run('max-subarray.overflow.cpp', 'max-subarray');
    check('C++: a 32-bit overflow is a Wrong Answer, on the first big test', ovf.verdict === 'WA' && ovf.failedTest > 1, JSON.stringify(ovf));
    const slow = await run('max-subarray.slow.cpp', 'max-subarray');
    check('C++: an O(n²) solution passes the small tests, then hits Time Limit Exceeded', slow.verdict === 'TLE' && slow.passed >= 3, JSON.stringify(slow));
    const ce = await run('sum-of-two.compile-error.cpp', 'sum-of-two');
    check('C++: a syntax error is a Compilation Error, with the compiler\'s message', ce.verdict === 'CE' && /error/.test(ce.detail), JSON.stringify(ce).slice(0, 200));
    check('the compiler message does not reveal the server\'s folders', !ce.detail.includes(os.tmpdir()), ce.detail.slice(0, 160));
    const crash = await run('sum-of-two.crash.cpp', 'sum-of-two');
    check('C++: a null-pointer write is a Runtime Error that names the crash', crash.verdict === 'RE' && /SIGSEGV|access violation/.test(crash.detail), JSON.stringify(crash));
    const rec = await run('islands.recursive.cpp', 'islands');
    check('C++: a correct DEEP recursion (≈180,000 calls) is not killed by the default stack', rec.verdict === 'AC', JSON.stringify(rec));
    if (process.platform !== 'win32') {
      const mle = await run('sum-of-two.memory.cpp', 'sum-of-two');
      check('C++: allocating past the memory limit is Memory Limit Exceeded', mle.verdict === 'MLE', JSON.stringify(mle));
    } else {
      console.log('  skip  memory limit for C++ (Windows has no per-process address-space limit; Java\'s -Xmx still applies)');
    }
  }
  if (has('python')) {
    const ok = await run('max-subarray.ok.py', 'max-subarray');
    check('Python: a correct solution is Accepted', ok.verdict === 'AC', JSON.stringify(ok));
    const inf = await run('sum-of-two.infinite.py', 'sum-of-two');
    check('Python: an infinite loop is killed at the time limit (×3 for Python)', inf.verdict === 'TLE' && inf.timeMs === 6000, JSON.stringify(inf));
    const flood = await run('sum-of-two.flood.py', 'sum-of-two');
    check('Python: printing endlessly is Output Limit Exceeded, killed early', flood.verdict === 'OLE', JSON.stringify(flood));
    const deep = await run('islands.recursive.py', 'islands');
    check('Python: recursing too deep is a Runtime Error, with the reason shown', deep.verdict === 'RE' && /RecursionError|stack overflow/.test(deep.detail), JSON.stringify(deep).slice(0, 240));
  }
  if (has('java')) {
    const ok = await run('max-subarray.ok.java', 'max-subarray');
    check('Java: a correct solution is Accepted', ok.verdict === 'AC', JSON.stringify(ok));
    const ok2 = await run('sum-of-two.ok.java', 'sum-of-two');
    check('Java: java.util.Scanner works too', ok2.verdict === 'AC', JSON.stringify(ok2));
  }
  {
    const ex = loadExamples();
    const runnable = ex.filter((x) => has(x.language)).length;
    const results = [];
    for (const x of ex) {
      if (!has(x.language)) continue;
      const r = await judge({ source: x.code, language: x.language, problem: problems.get(x.problem), deadlineAt: Date.now() + 55000 });
      results.push({ file: x.file, expected: x.expected, got: r.verdict });
    }
    const wrong = results.filter((r) => r.expected !== r.got);
    check(`all ${results.length} sample programs in examples/ get exactly the verdict their file name promises`, runnable > 0 && results.length === runnable && wrong.length === 0, JSON.stringify(wrong));
  }

  // ======================================================== limits & safety
  section('limits and safety around submitted programs');
  if (has('python')) {
    process.env.PHOENIX_SECRET_FOR_TEST = 'do-not-leak-me';
    const dir = tmpDir('env');
    fs.writeFileSync(path.join(dir, 'p.py'), 'import os\nprint("\\n".join(f"{k}={v}" for k, v in os.environ.items()))\n');
    const r = await runProcess({ cmd: tc.python.tool, args: ['p.py'], cwd: dir, timeLimitMs: 5000, outputLimitBytes: 1 << 20 });
    const out = r.stdout.toString();
    check('a submitted program does NOT see the server\'s environment (tokens, keys)', !out.includes('do-not-leak-me') && !out.includes('OPERATOR_TOKEN'), out.slice(0, 200));
    check('it gets only a minimal environment', Object.keys(minimalEnv()).every((k) => ['PATH', 'LANG', 'PYTHONIOENCODING', 'PYTHONDONTWRITEBYTECODE', 'SYSTEMROOT', 'SystemRoot', 'TEMP', 'TMP', 'COMSPEC', 'PATHEXT', 'WINDIR'].includes(k)));
    delete process.env.PHOENIX_SECRET_FOR_TEST;

    if (process.platform !== 'win32') {
      const d2 = tmpDir('cpu');
      fs.writeFileSync(path.join(d2, 'spin.py'), 'while True:\n    pass\n');
      const t0 = Date.now();
      const spin = await runProcess({ cmd: tc.python.tool, args: ['spin.py'], cwd: d2, cpuLimitSeconds: 1 });
      check('the kernel CPU limit kills a runaway program even with no timer watching it (no orphans if the server dies)',
        (spin.signal === 'SIGKILL' || spin.signal === 'SIGXCPU') && Date.now() - t0 < 5000, `${spin.signal} after ${Date.now() - t0}ms`);
    }

    {
      // A judge killed mid-run leaves its programs running (on Windows nothing stops
      // them). On start-up the next judge must find them by their folder and stop them.
      const { workRootFor, reapLeftovers, findProcesses } = require('../src/judge/reaper');
      const root = workRootFor(tmpDir('reap-data'));
      const runDir = path.join(root, 'python-leftover');
      fs.mkdirSync(runDir, { recursive: true });
      fs.writeFileSync(path.join(runDir, 'main.py'), 'while True:\n    pass\n');
      const { spawn } = require('child_process');
      const orphan = spawn(tc.python.tool, [path.join(runDir, 'main.py')], { stdio: 'ignore', windowsHide: true });
      const gone = new Promise((r) => orphan.on('exit', () => r(true)));
      await waitFor(() => findProcesses(root).includes(orphan.pid), 15000, 200);
      const found = findProcesses(root).includes(orphan.pid);
      const stopped = reapLeftovers(root);
      const exited = await Promise.race([gone, new Promise((r) => setTimeout(() => r(false), 10000))]);
      if (!exited) { try { orphan.kill('SIGKILL'); } catch { /* gone */ } }
      check('a program left running by a crashed judge is found by its folder and stopped at the next start', found && stopped >= 1 && exited, `found ${found}, stopped ${stopped}, exited ${exited}`);
      check('and the old run folders are cleared', fs.existsSync(root) && fs.readdirSync(root).length === 0);
      check('two data folders never share a work root (one judge cannot stop another\'s programs)', workRootFor(tmpDir('a')) !== workRootFor(tmpDir('b')));
    }

    const before = fs.existsSync(path.join(os.tmpdir(), 'phoenix-judge')) ? fs.readdirSync(path.join(os.tmpdir(), 'phoenix-judge')).length : 0;
    await run('sum-of-two.ok.py', 'sum-of-two');
    await waitFor(() => (fs.existsSync(path.join(os.tmpdir(), 'phoenix-judge')) ? fs.readdirSync(path.join(os.tmpdir(), 'phoenix-judge')).length : 0) <= before, 3000, 50);
    const after = fs.readdirSync(path.join(os.tmpdir(), 'phoenix-judge')).length;
    check('each run\'s private working folder is deleted afterwards', after <= before, `${before} -> ${after}`);

    const budget = await run('max-subarray.ok.py', 'max-subarray', { deadlineAt: Date.now() + 2000 });
    check('if the job\'s total time is nearly used up, the verdict is TLE (the student\'s), not a crashed job', budget.verdict === 'TLE' && /total time/.test(budget.detail), JSON.stringify(budget));

    const ac = new AbortController();
    setTimeout(() => ac.abort(Object.assign(new Error('job exceeded its run limit'), { code: 'ETIMEDOUT' })), 300);
    let aborted = null;
    try { await run('sum-of-two.infinite.py', 'sum-of-two', { signal: ac.signal }); } catch (e) { aborted = e; }
    check('when the queue stops a job, the running program is killed and the job fails (to be retried)', aborted && aborted.code === 'ETIMEDOUT', aborted && aborted.message);
  }
  {
    let e1 = null;
    try { await judge({ source: 'int main(){}', language: 'cpp', problem: problems.get('sum-of-two'), faultInjected: true }); } catch (e) { e1 = e; }
    check('fault switch on: C++ judging fails as a SYSTEM error (ETOOLCHAIN), not a verdict', e1 instanceof JudgeSystemError && e1.code === 'ETOOLCHAIN');
    if (has('python')) {
      const r = await judge({ source: 'print(int(input().split()[0]) + int(input().split()[0]) if False else sum(map(int, input().split())))', language: 'python', problem: problems.get('sum-of-two'), faultInjected: true, deadlineAt: Date.now() + 55000 });
      check('the fault switch does not affect Python', r.verdict === 'AC', JSON.stringify(r));
    }
    const gone = spawnFailure(Object.assign(new Error('spawn x ENOENT'), { code: 'ENOENT' }), 'could not start the compiler');
    check('a compiler that cannot be found is a toolchain failure (systemic), never a Compilation Error', gone.code === 'ETOOLCHAIN');
    const busy = spawnFailure(Object.assign(new Error('spawn EAGAIN'), { code: 'EAGAIN' }), 'could not start the program');
    check('a process that could not start for lack of resources is a temporary failure', busy.code === 'EAGAIN');
    check('compiler output is cleaned of the working folder path', cleanCompilerOutput(`${path.join(os.tmpdir(), 'x')}${path.sep}main.cpp:3: error`, path.join(os.tmpdir(), 'x')) === 'main.cpp:3: error');
    let unknown = null;
    try { await judge({ source: 'x', language: 'cobol', problem: problems.get('sum-of-two') }); } catch (e) { unknown = e; }
    check('an unknown language is bad data (quarantined, not retried)', unknown && unknown.name === 'ValidationError');
  }

  {
    // Windows Defender scans a freshly built .exe on its first start; the judge starts
    // compiled programs once, untimed, before timing them (JUDGE_WARMUP, default 'auto').
    const saved = process.env.JUDGE_WARMUP;
    process.env.JUDGE_WARMUP = 'auto';
    check('warm-up launch: by default only on Windows, and only for C++',
      needsWarmup('cpp') === (process.platform === 'win32') && !needsWarmup('python') && !needsWarmup('java'));
    process.env.JUDGE_WARMUP = '0';
    check('warm-up launch can be switched off (JUDGE_WARMUP=0)', !needsWarmup('cpp'));
    if (has('cpp')) {
      process.env.JUDGE_WARMUP = '1';
      const ok = await run('max-subarray.ok.cpp', 'max-subarray');
      const slow = await run('max-subarray.slow.cpp', 'max-subarray');
      const wrong = await run('max-subarray.overflow.cpp', 'max-subarray');
      check('with the warm-up launch on, verdicts are unchanged (AC / TLE / WA) and the warm-up is reported',
        ok.verdict === 'AC' && typeof ok.warmupMs === 'number' && slow.verdict === 'TLE' && wrong.verdict === 'WA',
        JSON.stringify({ ok: ok.verdict, warmupMs: ok.warmupMs, slow: slow.verdict, wrong: wrong.verdict }));
      process.env.JUDGE_WARMUP = '0';
      const plain = await run('max-subarray.ok.cpp', 'max-subarray');
      check('with it off, no warm-up is reported', plain.verdict === 'AC' && plain.warmupMs === undefined, JSON.stringify(plain));
    } else {
      console.log('  skip  warm-up verdict checks — C++ not installed here');
    }
    if (has('cpp')) {
      // A machine that is briefly overloaded: the program is slow on its first run only.
      process.env.JUDGE_WARMUP = '0';
      const onceSlow = [
        '#include <bits/stdc++.h>',
        'int main() {',
        '  std::ifstream seen("seen");',
        '  if (!seen.good()) { std::ofstream("seen") << 1; std::this_thread::sleep_for(std::chrono::milliseconds(3500)); return 0; }',
        '  long long a, b; std::cin >> a >> b; std::cout << a + b << "\\n";',
        '}'
      ].join('\n');
      const t = await judge({ source: onceSlow, language: 'cpp', problem: problems.get('sum-of-two'), deadlineAt: Date.now() + 55000 });
      check('a one-off slowdown is not a TLE: a time-out is confirmed by a second run first',
        t.verdict === 'AC' && t.tleRechecks === 1, JSON.stringify(t));
      const slow = await run('max-subarray.slow.cpp', 'max-subarray');
      check('a genuinely slow program still gets TLE (it fails the second run too)',
        slow.verdict === 'TLE' && slow.tleRechecks === 1, JSON.stringify(slow));
    }
    if (saved === undefined) delete process.env.JUDGE_WARMUP; else process.env.JUDGE_WARMUP = saved;
  }

  // ================================================================ store
  section('the submission store');
  {
    const dir = tmpDir('store');
    const s = new SubmissionStore(dir);
    const bad = (input) => { try { s.create(input); return null; } catch (e) { return e; } };
    check('empty code is refused with 400', (bad({ problem: 'sum-of-two', language: 'python', code: '  ', author: 'a' }) || {}).status === 400);
    check(`code over ${MAX_SOURCE_BYTES / 1024} KB is refused`, (bad({ problem: 'sum-of-two', language: 'python', code: 'x'.repeat(MAX_SOURCE_BYTES + 1), author: 'a' }) || {}).status === 400);
    check('a missing or odd name is refused', (bad({ problem: 'sum-of-two', language: 'python', code: 'print(1)', author: '<script>' }) || {}).status === 400);
    check('an unknown language is refused', (bad({ problem: 'sum-of-two', language: 'cobol', code: 'x', author: 'a' }) || {}).status === 400);
    const m = s.create({ problem: 'sum-of-two', language: 'python', code: 'print(1)\n', author: 'Asha K' });
    check('a valid submission is saved with its code', m.id === 1 && fs.readFileSync(path.join(dir, 'submissions', '1', 'main.py'), 'utf8') === 'print(1)\n');
    check('no temporary files are left behind by the atomic writes', !fs.readdirSync(path.join(dir, 'submissions', '1')).some((f) => f.endsWith('.tmp')));
    s.update(1, { status: 'judged', result: { verdict: 'AC' } });
    const s2 = new SubmissionStore(dir);
    check('after a restart the store reloads every submission and continues the ids', s2.get(1).status === 'judged' && s2.create({ problem: 'sum-of-two', language: 'python', code: 'print(2)', author: 'b' }).id === 2);
    s2.discard(2);
    check('a submission that was never accepted can be removed without a trace', !s2.get(2) && !fs.existsSync(path.join(dir, 'submissions', '2')));
  }

  // ================================================================ service
  section('the judge service on the real queue');
  {
    const dataDir = tmpDir('service');
    process.env.PHOENIX_TEST_HOOKS = '1';
    const engine = new Engine({ registry: REGISTRY, dataDir, workerCount: 2, visibilityTimeoutMs: 60000, breaker: { threshold: 3, cooldownMs: 1500 }, sweepIntervalMs: 200 });
    const store = new SubmissionStore(dataDir);
    const svc = new JudgeService({ engine, store, problems });
    engine.start(); await engine.whenReady();
    const done = (id, ms = 30000) => waitFor(() => ['judged', 'system_error'].includes(store.get(id).status), ms, 25);

    const py = (code, author = 'ana') => svc.submit({ problem: 'sum-of-two', language: 'python', code, author });
    const a = py('a, b = map(int, input().split())\nprint(a + b)\n');
    check('submitting returns at once with status "queued"', a.status === 'queued' && a.jobId !== null);
    await done(a.id);
    check('then the verdict is stored: Accepted', store.get(a.id).status === 'judged' && store.get(a.id).result.verdict === 'AC', JSON.stringify(store.get(a.id)));
    let e1 = null;
    try { svc.submit({ problem: 'no-such', language: 'python', code: 'x', author: 'a' }); } catch (e) { e1 = e; }
    check('an unknown problem is refused before anything is saved', e1 && e1.status === 400 && store.counts().total === 1);

    // a temporary system failure: retried, and the student still gets the right verdict
    const m = store.create({ problem: 'sum-of-two', language: 'python', code: 'a, b = map(int, input().split())\nprint(a + b)\n', author: 'ben' });
    const { id: jobId } = engine.enqueue('judge_python', { sid: m.id, __failTimes: 2, __failCode: 'EAGAIN' });
    store.update(m.id, { jobId });
    await done(m.id);
    check('a temporary system failure is retried, then judged correctly (the student never sees it)', store.get(m.id).result && store.get(m.id).result.verdict === 'AC' && store.get(m.id).attempts === 3,
      JSON.stringify(store.get(m.id)).slice(0, 200));

    // a broken toolchain: systemic -> "system error", never a wrong verdict; breaker pauses C++ only
    if (has('cpp')) {
      engine.injectFault(true);
      const cpp = [0, 1, 2].map((i) => svc.submit({ problem: 'sum-of-two', language: 'cpp', code: fs.readFileSync(path.join(ROOT, 'examples', 'sum-of-two', 'accepted.cpp'), 'utf8'), author: `c${i}` }));
      await Promise.all(cpp.map((s) => done(s.id)));
      check('with the C++ toolchain broken, C++ submissions are marked "system error", not given a verdict', cpp.every((s) => store.get(s.id).status === 'system_error' && store.get(s.id).result === null));
      check('after 3 systemic failures the breaker paused C++ judging only', engine.breaker.state('judge_cpp') === OPEN && engine.breaker.state('judge_python') === CLOSED);
      const held = svc.submit({ problem: 'sum-of-two', language: 'cpp', code: fs.readFileSync(path.join(ROOT, 'examples', 'sum-of-two', 'accepted.cpp'), 'utf8'), author: 'held' });
      const pyMeanwhile = py('print(sum(map(int, input().split())))', 'dee');
      await done(pyMeanwhile.id);
      check('Python submissions keep being judged meanwhile', store.get(pyMeanwhile.id).result.verdict === 'AC');
      check('a new C++ submission waits, shown as "paused"', svc.view(held.id).status === 'paused', svc.view(held.id).status);
      engine.injectFault(false);
      await done(held.id);
      check('once the toolchain works again, a probe closes the breaker and the waiting submission is judged', engine.breaker.state('judge_cpp') === CLOSED && store.get(held.id).result.verdict === 'AC');
    }

    // copy check runs in the background after the verdict
    const orig = fs.readFileSync(path.join(ROOT, 'examples', 'max-subarray', 'accepted.py'), 'utf8');
    const renamed = orig.replace(/\bbest\b/g, 'answer').replace(/\bcur\b/g, 'running').replace(/\bdata\b/g, 'tokens').replace(/\bmain\b/g, 'solve') + '\n# my own work\n';
    const o = svc.submit({ problem: 'max-subarray', language: 'python', code: orig, author: 'orig-author' });
    await done(o.id);
    const c = svc.submit({ problem: 'max-subarray', language: 'python', code: renamed, author: 'copier' });
    await done(c.id);
    await waitFor(() => store.get(c.id).copyCheck && store.get(c.id).copyCheck.status === 'checked', 15000, 25);
    const cc = store.get(c.id).copyCheck;
    check('a copy with renamed variables and an added comment is flagged by the background check', cc && cc.flagged && cc.best.id === o.id, JSON.stringify(cc).slice(0, 300));
    const self = svc.submit({ problem: 'max-subarray', language: 'python', code: renamed, author: 'copier' });
    await done(self.id);
    await waitFor(() => store.get(self.id).copyCheck && store.get(self.id).copyCheck.status === 'checked', 15000, 25);
    check('resubmitting your OWN code is never compared with itself', store.get(self.id).copyCheck.best.author !== 'copier');

    // recovery: a submission left "queued" with no job (job log off) is queued again
    const lost = store.create({ problem: 'sum-of-two', language: 'python', code: 'print(sum(map(int, input().split())))', author: 'lost' });
    const n = svc.recover();
    await done(lost.id);
    check('after a restart, a submission with no job is found and judged (none is silently lost)', n === 1 && store.get(lost.id).result.verdict === 'AC');
    // an operator reset drops every job: waiting submissions must be queued again
    const w = svc.submit({ problem: 'lis', language: 'python', code: fs.readFileSync(path.join(ROOT, 'examples', 'lis', 'time-limit.py'), 'utf8'), author: 'waiting' });
    const w2 = svc.submit({ problem: 'sum-of-two', language: 'python', code: 'print(sum(map(int, input().split())))', author: 'waiting2' });
    await engine.reset();
    const again = svc.recover();
    await Promise.all([done(w.id, 60000), done(w2.id)]);
    check('after an operator reset, submissions that were waiting are queued again and judged', again >= 1 && store.get(w2.id).result.verdict === 'AC' && store.get(w.id).status === 'judged', `requeued ${again}`);
    check('across all of this, no job completed twice', engine.audit().duplicateCompletions === 0, JSON.stringify(engine.audit()));
    await engine.stop();
    delete process.env.PHOENIX_TEST_HOOKS;
  }

  // ======================================================== copy detection
  section('copy detection: tokens, fingerprints, the trained model');
  {
    const t = tokenize('int total = 0; // sum\n/* note */ total += 42; printf("hi");', 'c');
    check('comments vanish, identifiers become I, numbers N, strings S', t.norm.join(' ') === 'int I = N ; I += N ; I ( S ) ;', t.norm.join(' '));
    check('the raw stream keeps the real names', t.raw.includes('total') && t.raw.includes('printf'));
    const p = tokenize('def f(x):\n    # comment\n    return x + 1  # more\n', 'python');
    check('Python comments are removed too', p.norm.join(' ') === 'def I ( I ) : return I + N', p.norm.join(' '));
    check('the LCS of two token lists is computed exactly', lcsLength(['a', 'b', 'c', 'd'], ['b', 'x', 'c', 'd']) === 3);
    const hs = gramHashes('a b c d e f g h i j'.split(' '), 3);
    check('winnowing keeps a small subset of the k-gram hashes', winnow(hs, 4).size > 0 && winnow(hs, 4).size <= hs.length);

    const model = loadModel();
    check('the trained model is present, with weights for all five features and its measured test score', Object.keys(model.weights).length === 5 && model.test && model.test.f1 > 0.5, JSON.stringify(model.test));
    const a = fs.readFileSync(path.join(ROOT, 'examples', 'max-subarray', 'accepted.cpp'), 'utf8');
    const disguised = a.replace(/\bbest\b/g, 'ans').replace(/\bcur\b/g, 'acc').replace(/\bx\b/g, 'val').replace('int main() {', '// solution\nint main() {');
    const f1 = features(fingerprint(a, 'cpp'), fingerprint(disguised, 'cpp'));
    check('renaming variables does not hide a copy (normalised fingerprints still match)', f1.winnowJaccard > 0.8 && score(f1).flagged, JSON.stringify(f1));
    const other = fs.readFileSync(path.join(ROOT, 'examples', 'lis', 'accepted.cpp'), 'utf8');
    const f2 = features(fingerprint(a, 'cpp'), fingerprint(other, 'cpp'));
    check('two unrelated programs score low', score(f2).probability < 0.2, JSON.stringify(f2));
    const r = checkForCopies({ id: 3, author: 'x', problem: 'p', language: 'cpp', code: disguised }, [
      { id: 1, author: 'y', problem: 'p', language: 'cpp', code: a },
      { id: 2, author: 'x', problem: 'p', language: 'cpp', code: a },
      { id: 4, author: 'z', problem: 'other', language: 'cpp', code: a }
    ]);
    check('only other people\'s submissions to the same problem and language are compared', r.compared === 1 && r.best.id === 1 && r.flagged);
    const evalReport = fs.readFileSync(path.join(ROOT, 'eval', 'copy-detection.md'), 'utf8');
    check('the evaluation report matches the shipped model\'s numbers', evalReport.includes(`${(model.test.f1 * 100).toFixed(1)}%`), `${(model.test.f1 * 100).toFixed(1)}%`);
  }
};
