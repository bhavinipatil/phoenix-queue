'use strict';
/**
 * languages.js — the languages the judge accepts and how to build and run each one.
 *
 * Each language is its own job type (judge_cpp, judge_java, judge_python). That is a
 * deliberate choice: the circuit breaker works per job type, so a broken C++ compiler
 * pauses C++ judging only, while Java and Python submissions keep being judged.
 *
 * Toolchains are found once per process. A language whose compiler or interpreter is
 * missing is reported as unavailable, and the API refuses submissions in it with a
 * clear message instead of accepting work that can never be judged.
 */

const path = require('path');
const { spawnSync } = require('child_process');

const IS_WINDOWS = process.platform === 'win32';
const EXE = IS_WINDOWS ? '.exe' : '';

/**
 * Time limits are written for C++. Interpreted and JIT languages get a multiplier,
 * as most online judges do; the multipliers are stated in the README.
 */
const LANGUAGES = {
  cpp: {
    id: 'cpp',
    name: 'C++17',
    jobType: 'judge_cpp',
    sourceFile: 'main.cpp',
    timeFactor: 1,
    candidates: () => [process.env.JUDGE_CXX, 'g++', 'clang++'].filter(Boolean),
    versionArgs: ['--version'],
    // Every command names files by their FULL path inside the run's private folder, so
    // a leftover process can always be recognised as ours (see reaper.js).
    compile: (tool, workDir) => ({
      cmd: tool,
      // A 256 MB stack on Windows, where the default is only 1 MB: a deep but correct
      // recursive solution must not crash just because of the operating system.
      args: ['-std=c++17', '-O2', '-pipe', '-o', path.join(workDir, `main${EXE}`), path.join(workDir, 'main.cpp'),
        ...(IS_WINDOWS ? ['-Wl,--stack,268435456'] : [])]
    }),
    run: (tool, memoryMb, workDir) => ({ cmd: path.join(workDir, `main${EXE}`), args: [] }),
    limitsMemory: true
  },
  java: {
    id: 'java',
    name: 'Java 17+',
    jobType: 'judge_java',
    sourceFile: 'Main.java',
    timeFactor: 2,
    candidates: () => [process.env.JUDGE_JAVAC, 'javac'].filter(Boolean),
    versionArgs: ['-version'],
    compile: (tool, workDir) => ({ cmd: tool, args: ['-encoding', 'UTF-8', '-J-Xms16m', '-d', workDir, path.join(workDir, 'Main.java')] }),
    // The JVM reserves far more virtual memory than it uses, so an OS address-space
    // limit would kill every Java program. Its heap is limited with -Xmx instead.
    run: (tool, memoryMb, workDir) => ({
      cmd: tool.replace(/javac(\.exe)?$/i, IS_WINDOWS ? 'java.exe' : 'java'),
      args: [`-Xmx${memoryMb}m`, '-Xss64m', '-XX:+UseSerialGC', '-cp', workDir, 'Main']
    }),
    limitsMemory: false
  },
  python: {
    id: 'python',
    name: 'Python 3',
    jobType: 'judge_python',
    sourceFile: 'main.py',
    timeFactor: 3,
    candidates: () => [process.env.JUDGE_PYTHON, IS_WINDOWS ? 'python' : 'python3', 'python'].filter(Boolean),
    versionArgs: ['--version'],
    compile: null,
    run: (tool, memoryMb, workDir) => ({ cmd: tool, args: [path.join(workDir, 'main.py')] }),
    limitsMemory: true
  }
};

let detected = null;

/** Finds a working compiler / interpreter for every language (cached). */
function detectToolchains({ refresh = false } = {}) {
  if (detected && !refresh) return detected;
  const out = {};
  for (const lang of Object.values(LANGUAGES)) {
    out[lang.id] = { available: false, tool: null, version: null };
    for (const tool of lang.candidates()) {
      const r = spawnSync(tool, lang.versionArgs, { encoding: 'utf8', timeout: 15000, windowsHide: true, env: minimalEnv() });
      if (r.error || r.status !== 0) {
        // A Microsoft Store "python" stub exits with 9009 and prints nothing useful.
        continue;
      }
      const text = `${r.stdout || ''}${r.stderr || ''}`.split(/\r?\n/).find((l) => l.trim()) || '';
      out[lang.id] = { available: true, tool, version: text.trim().slice(0, 80) };
      break;
    }
  }
  detected = out;
  return out;
}

/**
 * The environment a submitted program sees: just enough to run, nothing more.
 * The server's own environment (operator token, API keys, paths) is never passed on.
 */
function minimalEnv() {
  const keep = IS_WINDOWS
    ? ['PATH', 'SYSTEMROOT', 'SystemRoot', 'TEMP', 'TMP', 'COMSPEC', 'PATHEXT', 'WINDIR']
    : ['PATH'];
  const env = {};
  for (const k of keep) if (process.env[k] !== undefined) env[k] = process.env[k];
  if (!IS_WINDOWS) env.LANG = 'C.UTF-8';
  env.PYTHONIOENCODING = 'utf-8';
  env.PYTHONDONTWRITEBYTECODE = '1';
  return env;
}

function languageByJobType(type) {
  return Object.values(LANGUAGES).find((l) => l.jobType === type) || null;
}

module.exports = { LANGUAGES, IS_WINDOWS, EXE, detectToolchains, minimalEnv, languageByJobType };
