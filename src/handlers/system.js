'use strict';
/**
 * system.js — REAL system jobs. These read the actual machine the queue runs on.
 *
 * This is what a monitoring agent does (Datadog's agent, Prometheus node_exporter,
 * the kubelet's cAdvisor): collect readings on a schedule and hand them on. The
 * numbers are genuine OS readings, and the failures are genuine OS errors.
 *
 * Cross-platform: Windows and Linux/macOS are both handled.
 */

const os = require('os');
const fs = require('fs');
const { execFile } = require('child_process');
const { ValidationError } = require('./errors');

const exec = (cmd, args, timeout = 8000) => new Promise((resolve, reject) => {
  execFile(cmd, args, { timeout, windowsHide: true, maxBuffer: 8 * 1024 * 1024 }, (err, stdout, stderr) => {
    if (err) {
      // Preserve the real OS code (ENOENT if the command is missing, EACCES, ...)
      if (!err.code || typeof err.code === 'number') err.code = err.code === 'ENOENT' ? 'ENOENT' : err.code;
      err.message = `${cmd}: ${String(err.message).slice(0, 200)}${stderr ? ' | ' + String(stderr).slice(0, 200) : ''}`;
      return reject(err);
    }
    resolve(stdout);
  });
});

/**
 * collect_metrics — real CPU, memory and uptime readings for this machine.
 */
async function collect_metrics() {
  const total = os.totalmem();
  const free = os.freemem();
  const cpus = os.cpus();

  // Real CPU busy-percentage, sampled over a short window from /proc-equivalent ticks.
  const sample = () => os.cpus().map((c) => {
    const t = c.times;
    return { idle: t.idle, total: t.user + t.nice + t.sys + t.idle + t.irq };
  });
  const a = sample();
  await new Promise((r) => setTimeout(r, 120));
  const b = sample();
  let busySum = 0;
  for (let i = 0; i < a.length; i++) {
    const dTotal = b[i].total - a[i].total;
    const dIdle = b[i].idle - a[i].idle;
    busySum += dTotal > 0 ? (1 - dIdle / dTotal) : 0;
  }
  const cpuBusyPct = +((busySum / a.length) * 100).toFixed(1);

  return {
    hostname: os.hostname().slice(0, 40),
    platform: `${os.platform()} ${os.release()}`,
    cores: cpus.length,
    cpuModel: (cpus[0] && cpus[0].model || 'unknown').slice(0, 60),
    cpuBusyPct,
    loadAvg1m: +os.loadavg()[0].toFixed(2),
    memTotalMb: Math.round(total / 1048576),
    memFreeMb: Math.round(free / 1048576),
    memUsedPct: +(((total - free) / total) * 100).toFixed(1),
    uptimeHours: +(os.uptime() / 3600).toFixed(1)
  };
}

/**
 * disk_check — real free space for a real path.
 *
 * `ctx.faultInjected` makes this handler throw a genuine TypeError, which is how
 * the demo shows a *systemic* failure. The error is real; only the trigger is
 * deliberate. That is fault injection, the same technique Chaos Monkey uses.
 */
async function disk_check(payload = {}, ctx = {}) {
  const target = payload.path || (os.platform() === 'win32' ? 'C:\\' : '/');

  let info = null;
  if (typeof fs.statfsSync === 'function') {
    try {
      const st = fs.statfsSync(target);           // throws real ENOENT / EACCES
      info = {
        totalMb: Math.round((st.blocks * st.bsize) / 1048576),
        freeMb: Math.round((st.bavail * st.bsize) / 1048576)
      };
    } catch (e) {
      if (e.code === 'ENOENT' || e.code === 'EACCES' || e.code === 'EPERM') throw e;
      info = null; // statfs unsupported here: fall through to the CLI route
    }
  }

  if (!info) {
    if (os.platform() === 'win32') {
      const out = await exec('cmd', ['/c', 'wmic', 'logicaldisk', 'get', 'size,freespace,caption']);
      const line = out.split(/\r?\n/).map((l) => l.trim()).filter(Boolean)
        .find((l) => l.toUpperCase().startsWith(target.slice(0, 2).toUpperCase()));
      if (!line) { const e = new Error(`drive ${target} not reported by wmic`); e.code = 'ENOENT'; throw e; }
      const parts = line.split(/\s+/);
      info = { freeMb: Math.round(Number(parts[1]) / 1048576), totalMb: Math.round(Number(parts[2]) / 1048576) };
    } else {
      const out = await exec('df', ['-Pk', target]);
      const row = out.trim().split('\n').pop().split(/\s+/);
      info = { totalMb: Math.round(Number(row[1]) / 1024), freeMb: Math.round(Number(row[3]) / 1024) };
    }
  }

  // ---- deliberate fault injection -----------------------------------------
  if (ctx.faultInjected) {
    // A realistic bug: reading a field that does not exist on the stats object,
    // then calling a method on the resulting `undefined`. Real TypeError, real stack.
    const bavail = info.availableBlocks;            // undefined — the bug
    return { freeGb: bavail.toFixed(2) };           // TypeError thrown here
  }

  if (typeof info.freeMb !== 'number' || Number.isNaN(info.freeMb)) {
    const e = new Error(`could not read free space for ${target}`);
    e.code = 'ENOENT';
    throw e;
  }

  const usedPct = info.totalMb ? +(((info.totalMb - info.freeMb) / info.totalMb) * 100).toFixed(1) : null;
  return {
    path: target,
    totalMb: info.totalMb,
    freeMb: info.freeMb,
    usedPct,
    low: usedPct !== null && usedPct > 90
  };
}

/**
 * process_scan — list the real running processes and flag the heaviest.
 * Real failures: a process can exit between being listed and being read (ESRCH),
 * and protected processes refuse to be inspected (EACCES / EPERM).
 */
async function process_scan() {
  let rows = [];
  if (os.platform() === 'win32') {
    const out = await exec('cmd', ['/c', 'tasklist', '/FO', 'CSV', '/NH']);
    rows = out.split(/\r?\n/).filter(Boolean).map((line) => {
      const cols = line.split('","').map((c) => c.replace(/^"|"$/g, ''));
      return { name: (cols[0] || '').slice(0, 40), pid: Number(cols[1]), memKb: Number(String(cols[4] || '').replace(/[^\d]/g, '')) || 0, cpuPct: null };
    }).filter((r) => Number.isFinite(r.pid));
  } else {
    const out = await exec('ps', ['-eo', 'pid,comm,pcpu,pmem', '--no-headers']);
    rows = out.split('\n').map((l) => l.trim()).filter(Boolean).map((l) => {
      const p = l.split(/\s+/);
      return { pid: Number(p[0]), name: (p[1] || '').split('/').pop().slice(0, 40), cpuPct: Number(p[2]), memPct: Number(p[3]) };
    }).filter((r) => Number.isFinite(r.pid));
  }

  if (rows.length === 0) {
    const e = new Error('process listing returned no rows');
    e.code = 'ESRCH';
    throw e;
  }

  const sortKey = rows[0].cpuPct !== null && rows[0].cpuPct !== undefined ? 'cpuPct' : 'memKb';
  const top = [...rows].sort((a, b) => (b[sortKey] || 0) - (a[sortKey] || 0)).slice(0, 5)
    .map((r) => ({ name: r.name, pid: r.pid, cpuPct: r.cpuPct ?? null, memKb: r.memKb ?? null, memPct: r.memPct ?? null }));

  return { processCount: rows.length, rankedBy: sortKey, top };
}

/**
 * alert — raised by the engine when a metric crosses a threshold.
 * This is a job CREATING another job (job chaining). It validates its own input,
 * which is where the demo's `bad_data` failures come from.
 */
async function alert(payload = {}) {
  const { metric, value, threshold } = payload;
  if (!metric || typeof metric !== 'string') {
    throw new ValidationError('alert requires a string "metric" field');
  }
  if (typeof value !== 'number' || typeof threshold !== 'number') {
    throw new ValidationError(`alert "${metric}" requires numeric "value" and "threshold" fields`);
  }
  return {
    metric,
    value,
    threshold,
    severity: value > threshold * 1.2 ? 'critical' : 'warning',
    raisedAt: new Date().toISOString()
  };
}

module.exports = { collect_metrics, disk_check, process_scan, alert };
