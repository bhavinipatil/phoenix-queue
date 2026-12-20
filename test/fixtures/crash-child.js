'use strict';
/**
 * crash-child.js — a separate process the tests can kill for real.
 *
 *   node crash-child.js <walFile> produce <count>   enqueue <count> slow jobs, then run
 *   node crash-child.js <walFile> resume            just run whatever the log restores
 *
 * It prints one JSON line per event so the parent test can follow along:
 *   {"restored":{...},"nextId":N}   right after start-up (what the log gave back)
 *   {"enqueued":[ids]}              produce mode only
 *   {"done":id}                     a job completed (printed BEFORE the "done" record
 *                                   is written, so printed ⊇ saved — the safe direction)
 *   {"drained":{...}}               after a graceful shutdown requested on stdin
 *
 * The log runs with fsync OFF on purpose: a killed PROCESS must lose nothing even
 * without forcing lines to disk, because the operating system already has them.
 */
const [, , walFile, mode, countStr] = process.argv;
const path = require('path');
const { Engine } = require('../../src/queue/engine');

const say = (o) => process.stdout.write(JSON.stringify(o) + '\n');

(async () => {
  const e = new Engine({
    registry: path.join(__dirname, 'test-registry.js'),
    dataDir: path.dirname(walFile),
    workerCount: 2, ioConcurrency: 1, walFile, walFsync: 'off'
  });
  const orig = e._finish.bind(e);
  e._finish = (rec, slot, status) => {
    if (status === 'completed') say({ done: rec.id });
    return orig(rec, slot, status);
  };
  say({ restored: e.restoreReport, nextId: e.nextId });
  e.start();
  await e.whenReady();
  if (mode === 'produce') {
    const ids = [];
    for (let i = 0; i < Number(countStr || 20); i++) ids.push(e.enqueue('slow', { __testStallMs: 250, n: i }).id);
    say({ enqueued: ids });
  }
  say({ ready: true });
  process.stdin.on('data', async (d) => {
    if (String(d).includes('drain')) {
      const r = await e.drain();
      say({ drained: r });
      process.exit(0);
    }
  });
  process.stdin.resume();
})().catch((err) => { say({ error: err.message }); process.exit(1); });
