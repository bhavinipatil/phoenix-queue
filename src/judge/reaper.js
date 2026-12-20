'use strict';
/**
 * reaper.js — stop programs left running by a judge that crashed.
 *
 * When the server is killed (kill -9, a power cut, closing the window), the programs
 * it was judging are not killed with it — on Windows they simply keep running, and a
 * deliberately slow submission could keep a CPU core busy for hours. That would make
 * every later submission slower and unfairly push correct ones over their time limit.
 *
 * Every run happens in a private folder under this judge's own work root, and every
 * command names its files by full path. So on start-up the judge looks for processes
 * whose command line contains its work root, stops them, and clears the folder.
 * Each data folder has its own work root, so two judges on one machine never touch
 * each other's programs.
 *
 * (Linux and macOS also have a kernel CPU-time limit on every run as a backstop.)
 */

const fs = require('fs');
const os = require('os');
const path = require('path');
const crypto = require('crypto');
const { spawnSync } = require('child_process');

const IS_WINDOWS = process.platform === 'win32';

/** The folder under which this data folder's runs happen. */
function workRootFor(dataDir) {
  const id = crypto.createHash('sha1').update(path.resolve(dataDir)).digest('hex').slice(0, 12);
  return path.join(os.tmpdir(), 'phoenix-judge', id);
}

/** Process ids whose command line mentions `root`. */
function findProcesses(root) {
  const me = process.pid;
  if (IS_WINDOWS) {
    // The root is passed in an environment variable, never pasted into the command.
    const r = spawnSync('powershell.exe', ['-NoProfile', '-NonInteractive', '-Command',
      '$r = $env:PHOENIX_REAP_ROOT; Get-CimInstance Win32_Process | Where-Object { $_.CommandLine -and $_.CommandLine.Contains($r) } | ForEach-Object { $_.ProcessId }'],
    { encoding: 'utf8', timeout: 20000, windowsHide: true, env: { ...process.env, PHOENIX_REAP_ROOT: root } });
    if (r.error || r.status !== 0) return [];
    return r.stdout.split(/\s+/).map(Number).filter((pid) => pid > 0 && pid !== me);
  }
  const r = spawnSync('ps', ['-eo', 'pid=,args='], { encoding: 'utf8', timeout: 10000 });
  if (r.error || r.status !== 0) return [];
  return r.stdout.split('\n')
    .map((line) => line.trim().match(/^(\d+)\s+(.*)$/))
    .filter((m) => m && m[2].includes(root))
    .map((m) => Number(m[1]))
    .filter((pid) => pid !== me);
}

/**
 * Stop leftover processes from an earlier run and empty the work root.
 * @returns {number} how many processes were stopped
 */
function reapLeftovers(root) {
  let stopped = 0;
  for (const pid of findProcesses(root)) {
    try { process.kill(pid, 'SIGKILL'); stopped++; } catch { /* already gone */ }
  }
  try {
    fs.rmSync(root, { recursive: true, force: true, maxRetries: 5, retryDelay: 200 });
  } catch { /* a file still locked for a moment is harmless */ }
  fs.mkdirSync(root, { recursive: true });
  return stopped;
}

module.exports = { workRootFor, reapLeftovers, findProcesses };
