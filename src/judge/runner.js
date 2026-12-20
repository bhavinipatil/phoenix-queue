'use strict';
/**
 * runner.js — compile a submission, run it on every hidden test, give a verdict.
 *
 * Runs inside a worker thread. Each program runs as a separate OS process with:
 *   - a wall-clock time limit per test (killed when it is exceeded -> TLE), plus a
 *     kernel CPU-time limit on Linux/macOS as a backstop if the server itself dies
 *   - an output limit (killed when it prints too much -> OLE)
 *   - a memory limit: the address-space limit on Linux/macOS (ulimit -v) for C++ and
 *     Python, and the JVM heap limit (-Xmx) for Java; on Windows only Java's applies
 *   - an empty working folder of its own, deleted afterwards
 *   - a minimal environment: the server's secrets are never passed to student code
 *
 * Two kinds of failure, kept strictly apart:
 *   the STUDENT'S fault  -> a verdict (WA, TLE, RE, CE, ...). The job SUCCEEDS.
 *   the SYSTEM'S fault   -> an exception (toolchain broken, process could not start).
 *                           The job FAILS, and the queue retries it or pauses the
 *                           language. A student is never punished for our failure.
 *
 * This is NOT a security sandbox: a hostile program could still read files or use
 * the network. For a public judge every run must go into an isolated container
 * (nsjail, gVisor, a throwaway VM). The README says so plainly.
 */

const fs = require('fs');
const os = require('os');
const path = require('path');
const { spawn } = require('child_process');
const { LANGUAGES, IS_WINDOWS, minimalEnv, detectToolchains } = require('./languages');
const { sameOutput } = require('./compare');

const COMPILE_TIMEOUT_MS = Number(process.env.COMPILE_TIMEOUT_MS || 20000);
const STDERR_KEEP = 2048;
const DETAIL_KEEP = 600;

const VERDICTS = {
  AC: 'Accepted',
  WA: 'Wrong Answer',
  TLE: 'Time Limit Exceeded',
  MLE: 'Memory Limit Exceeded',
  OLE: 'Output Limit Exceeded',
  RE: 'Runtime Error',
  CE: 'Compilation Error'
};

/** A failure that is the judge's fault, not the student's. */
class JudgeSystemError extends Error {
  constructor(message, code, cause) {
    super(message);
    this.name = 'JudgeSystemError';
    this.code = code;
    if (cause) this.cause = cause;
  }
}

/**
 * Run one process to completion (or until a limit is hit).
 * Resolves with what happened; rejects only if the process could not be started.
 */
function runProcess({ cmd, args, cwd, inputFile, timeLimitMs, outputLimitBytes, memoryLimitMb, limitMemory, cpuLimitSeconds, signal }) {
  return new Promise((resolve, reject) => {
    let file = cmd;
    let argv = args;
    // On Linux/macOS the shell's ulimit sets real kernel limits before exec:
    //   -t  CPU seconds: the kernel itself kills a runaway program, even if this
    //       server has died in the meantime (no orphaned infinite loops)
    //   -v  address space = the memory limit (C++ and Python)
    //   -s  stack = the memory limit, as competitive judges do, so a correct deep
    //       recursion (a DFS on 10^5 nodes) does not crash on the default 8 MB stack
    if (!IS_WINDOWS && (cpuLimitSeconds || (limitMemory && memoryLimitMb))) {
      const limits = [];
      if (cpuLimitSeconds) limits.push(`ulimit -t ${Math.ceil(cpuLimitSeconds)} 2>/dev/null;`);
      if (limitMemory && memoryLimitMb) {
        const kb = memoryLimitMb * 1024;
        limits.push(`ulimit -v ${kb} 2>/dev/null;`, `ulimit -s ${kb} 2>/dev/null || ulimit -s unlimited 2>/dev/null;`);
      }
      file = '/bin/sh';
      argv = ['-c', `${limits.join(' ')} exec "$@"`, 'judge', cmd, ...args];
    }

    let child;
    try {
      child = spawn(file, argv, {
        cwd,
        env: minimalEnv(),
        stdio: ['pipe', 'pipe', 'pipe'],
        windowsHide: true,
        detached: !IS_WINDOWS            // own process group, so a whole tree can be killed
      });
    } catch (e) {
      reject(e);
      return;
    }

    const started = process.hrtime.bigint();
    const out = [];
    let outBytes = 0;
    let errText = '';
    let timedOut = false;
    let outputExceeded = false;
    let aborted = false;
    let settled = false;

    const kill = () => {
      try {
        if (!IS_WINDOWS && child.pid) process.kill(-child.pid, 'SIGKILL');
        else child.kill('SIGKILL');
      } catch { /* already gone */ }
    };

    const timer = timeLimitMs ? setTimeout(() => { timedOut = true; kill(); }, timeLimitMs) : null;
    const onAbort = () => { aborted = true; kill(); };
    if (signal) {
      if (signal.aborted) onAbort();
      else signal.addEventListener('abort', onAbort, { once: true });
    }

    child.stdout.on('data', (chunk) => {
      if (outputExceeded) return;
      outBytes += chunk.length;
      if (outputLimitBytes && outBytes > outputLimitBytes) { outputExceeded = true; kill(); return; }
      out.push(chunk);
    });
    child.stderr.on('data', (chunk) => {
      if (errText.length < STDERR_KEEP) errText += chunk.toString('utf8');
    });

    child.on('error', (e) => {
      if (settled) return;
      settled = true;
      if (timer) clearTimeout(timer);
      if (signal) signal.removeEventListener('abort', onAbort);
      reject(e);
    });

    child.on('close', (exitCode, sig) => {
      if (settled) return;
      settled = true;
      if (timer) clearTimeout(timer);
      if (signal) signal.removeEventListener('abort', onAbort);
      const timeMs = Number(process.hrtime.bigint() - started) / 1e6;
      resolve({
        exitCode, signal: sig, timedOut, outputExceeded, aborted,
        stdout: Buffer.concat(out), stderr: errText.slice(0, STDERR_KEEP), timeMs
      });
    });

    // Feed the input. A program that exits without reading it all closes the pipe
    // early; that is normal (EPIPE), not an error.
    child.stdin.on('error', () => {});
    if (inputFile) {
      const rs = fs.createReadStream(inputFile);
      rs.on('error', () => { try { child.stdin.end(); } catch { /* closed */ } });
      rs.pipe(child.stdin);
    } else {
      child.stdin.end();
    }
  });
}

/** Paths in compiler output would leak the server's folder layout. */
function cleanCompilerOutput(text, workDir) {
  return String(text)
    .split(workDir + path.sep).join('')
    .split(workDir).join('.')
    .replace(/\r/g, '')
    .slice(0, 4000);
}

function looksLikeMemoryFailure(stderr) {
  return /std::bad_alloc|MemoryError|OutOfMemoryError|Cannot allocate memory|could not reserve enough space/i.test(stderr);
}

/** Turn "the program stopped" into a short, student-readable reason. */
function describeExit(r) {
  if (r.signal) {
    const names = { SIGSEGV: 'segmentation fault (invalid memory access or stack overflow)', SIGABRT: 'aborted', SIGFPE: 'arithmetic error (e.g. division by zero)', SIGBUS: 'bus error', SIGKILL: 'killed' };
    return `${r.signal}: ${names[r.signal] || 'terminated by a signal'}`;
  }
  // Windows reports a crash as a large exit code (NTSTATUS).
  const win = { 3221225477: 'access violation (invalid memory access)', 3221225725: 'stack overflow', 3221225620: 'division by zero' };
  if (win[r.exitCode]) return `exit code ${r.exitCode}: ${win[r.exitCode]}`;
  return `exit code ${r.exitCode}`;
}

/**
 * Judge one submission.
 * @param {object} p
 *   source      program text
 *   language    'cpp' | 'java' | 'python'
 *   problem     a problem from ProblemSet (with tests)
 *   signal      AbortSignal — the job's own run limit
 *   deadlineAt  ms timestamp; tests stop before this so the verdict is still delivered
 *   faultInjected  chaos switch: behave as if the C++ toolchain were broken
 * @returns verdict object (always, for anything that is the student's fault)
 * @throws  JudgeSystemError for anything that is the system's fault
 */
async function judge({ source, language, problem, signal, deadlineAt, faultInjected = false, workRoot }) {
  const lang = LANGUAGES[language];
  if (!lang) {
    const e = new Error(`unknown language "${language}"`);
    e.name = 'ValidationError';
    throw e;
  }
  if (faultInjected && language === 'cpp') {
    throw new JudgeSystemError('injected fault: the C++ toolchain is reported as broken', 'ETOOLCHAIN');
  }
  const tc = detectToolchains()[language];
  if (!tc || !tc.available) {
    throw new JudgeSystemError(`no working ${lang.name} toolchain on this machine`, 'ETOOLCHAIN');
  }

  const root = workRoot || defaultWorkRoot();
  fs.mkdirSync(root, { recursive: true });
  const workDir = fs.mkdtempSync(path.join(root, `${language}-`));
  try {
    fs.writeFileSync(path.join(workDir, lang.sourceFile), source);

    // ---- compile -----------------------------------------------------------
    let compileMs = 0;
    if (lang.compile) {
      const c = lang.compile(tc.tool, workDir);
      let r;
      try {
        r = await runProcess({ cmd: c.cmd, args: c.args, cwd: workDir, timeLimitMs: COMPILE_TIMEOUT_MS, outputLimitBytes: 1 << 20, signal });
      } catch (e) {
        throw spawnFailure(e, `could not start the ${lang.name} compiler`);
      }
      if (r.aborted) throw abortError(signal);
      compileMs = Math.round(r.timeMs);
      if (r.timedOut) {
        // A compiler that hangs for 20 s is far more likely a stressed machine than a
        // student's mistake, so this is retried rather than given as a verdict.
        throw new JudgeSystemError(`the ${lang.name} compiler did not finish within ${COMPILE_TIMEOUT_MS} ms`, 'ETIMEDOUT');
      }
      if (r.signal) {
        throw new JudgeSystemError(`the ${lang.name} compiler crashed (${r.signal})`, 'EAGAIN');
      }
      if (r.exitCode !== 0) {
        const msg = cleanCompilerOutput(r.stderr || r.stdout.toString('utf8'), workDir);
        return result('CE', { passed: 0, total: problem.tests.length, compileMs, detail: msg || 'the compiler reported an error' });
      }
    }

    // ---- run every test, stop at the first failure (like most judges) --------
    const timeLimitMs = Math.round(problem.timeLimitMs * lang.timeFactor);
    const run = lang.run(tc.tool, problem.memoryLimitMb, workDir);

    // ---- warm-up launch (Windows, compiled programs) --------------------------
    // Windows Defender scans a newly built .exe the first time it starts: measured at
    // 100-750 ms on a laptop, and several seconds when many programs are compiled at
    // once. That delay belongs to the machine, not to the submitted program, so the
    // program is started once, untimed, on the first test's input (output discarded)
    // before any test is timed.
    let warmupMs;
    if (needsWarmup(language) && problem.tests.length > 0) {
      let w;
      try {
        w = await runProcess({
          cmd: run.cmd, args: run.args, cwd: workDir, inputFile: problem.tests[0].input,
          timeLimitMs: WARMUP_LIMIT_MS, outputLimitBytes: 64 * 1024,
          memoryLimitMb: problem.memoryLimitMb, limitMemory: lang.limitsMemory, signal
        });
      } catch (e) {
        throw spawnFailure(e, 'could not start the program');
      }
      if (w.aborted) throw abortError(signal);
      warmupMs = Math.round(w.timeMs);
    }
    let maxTime = 0;
    let tleRechecks = 0;
    for (let i = 0; i < problem.tests.length; i++) {
      const t = problem.tests[i];
      // Keep enough time to report the verdict before the job's own limit runs out.
      if (deadlineAt && Date.now() + timeLimitMs + 500 > deadlineAt) {
        return result('TLE', { passed: i, total: problem.tests.length, failedTest: i + 1, timeMs: Math.round(maxTime), compileMs,
          detail: 'the total time for all tests ran out' });
      }
      const expectedSize = fs.statSync(t.output).size;
      const runTest = async () => {
        try {
          return await runProcess({
            cmd: run.cmd, args: run.args, cwd: workDir, inputFile: t.input,
            timeLimitMs, outputLimitBytes: Math.max(64 * 1024, expectedSize * 2 + 1024),
            memoryLimitMb: problem.memoryLimitMb, limitMemory: lang.limitsMemory,
            // generous: the wall-clock limit above is the real one; this is the backstop
            cpuLimitSeconds: (timeLimitMs * (language === 'java' ? 3 : 2)) / 1000 + 1,
            signal
          });
        } catch (e) {
          throw spawnFailure(e, 'could not start the program');
        }
      };
      let r = await runTest();
      if (r.aborted) throw abortError(signal);
      // Times are wall-clock, so a machine that is briefly overloaded can make a fast
      // program look slow. A time-out is therefore confirmed by running the same test
      // once more before it becomes a TLE: a genuinely slow program fails both runs.
      if (r.timedOut && !(deadlineAt && Date.now() + TLE_RECHECK_PAUSE_MS + timeLimitMs + 500 > deadlineAt)) {
        tleRechecks++;
        // A short pause first, so the second run does not land in the same burst of load.
        await new Promise((resolve) => setTimeout(resolve, TLE_RECHECK_PAUSE_MS));
        if (signal && signal.aborted) throw abortError(signal);
        r = await runTest();
        if (r.aborted) throw abortError(signal);
      }
      maxTime = Math.max(maxTime, r.timeMs);
      const base = { passed: i, total: problem.tests.length, failedTest: i + 1, timeMs: Math.round(maxTime), compileMs, warmupMs, tleRechecks };

      if (r.timedOut) return result('TLE', { ...base, timeMs: timeLimitMs, detail: `ran longer than ${timeLimitMs} ms` });
      if (r.outputExceeded) return result('OLE', { ...base, detail: 'printed far more output than expected' });
      if (r.exitCode !== 0 || r.signal) {
        if (looksLikeMemoryFailure(r.stderr)) return result('MLE', { ...base, detail: `needed more than ${problem.memoryLimitMb} MB` });
        const tail = r.stderr.trim().split('\n').slice(-6).join('\n');
        return result('RE', { ...base, detail: `${describeExit(r)}${tail ? `\n${tail}` : ''}`.slice(0, DETAIL_KEEP) });
      }
      const expected = fs.readFileSync(t.output);
      if (!sameOutput(r.stdout, expected)) return result('WA', { ...base, detail: `wrong output on test ${i + 1}` });
    }
    return result('AC', { passed: problem.tests.length, total: problem.tests.length, timeMs: Math.round(maxTime), compileMs, warmupMs, tleRechecks });
  } finally {
    fs.rm(workDir, { recursive: true, force: true, maxRetries: 3, retryDelay: 100 }, () => {});
  }
}

function result(verdict, extra) {
  const r = { verdict, verdictName: VERDICTS[verdict], ...extra };
  if (r.warmupMs === undefined) delete r.warmupMs;
  if (!r.tleRechecks) delete r.tleRechecks;
  return r;
}

/** Pause before the second run that confirms a time-out. */
const TLE_RECHECK_PAUSE_MS = Number(process.env.TLE_RECHECK_PAUSE_MS || 1000);

/** The untimed warm-up launch is capped; it only has to absorb the start-up scan. */
const WARMUP_LIMIT_MS = Number(process.env.JUDGE_WARMUP_LIMIT_MS || 5000);

/**
 * Whether to start a freshly compiled program once before timing it.
 * JUDGE_WARMUP: 'auto' (default) = on Windows for compiled languages only; '1' = always
 * for compiled languages; '0' = never. Read on every call so tests can switch it.
 */
function needsWarmup(language) {
  if (!LANGUAGES[language] || !LANGUAGES[language].compile || language === 'java') return false;
  const mode = (process.env.JUDGE_WARMUP || 'auto').toLowerCase();
  if (mode === '0' || mode === 'off') return false;
  if (mode === '1' || mode === 'on') return true;
  return IS_WINDOWS;
}

/** A process that could not even be started is the system's problem. */
function spawnFailure(e, what) {
  if (e && e.code === 'ENOENT') return new JudgeSystemError(`${what}: program not found`, 'ETOOLCHAIN', e);
  return new JudgeSystemError(`${what}: ${e.code || e.message}`, e.code || 'EAGAIN', e);
}

function abortError(signal) {
  const reason = signal && signal.reason;
  if (reason instanceof Error) return reason;
  const e = new Error('judging was stopped');
  e.code = 'ETIMEDOUT';
  return e;
}

function defaultWorkRoot() { return path.join(os.tmpdir(), 'phoenix-judge', 'default'); }

module.exports = { judge, runProcess, spawnFailure, cleanCompilerOutput, defaultWorkRoot, needsWarmup, VERDICTS, JudgeSystemError };
