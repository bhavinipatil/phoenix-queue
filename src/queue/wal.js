'use strict';
/**
 * wal.js — the write-ahead log that makes jobs survive a restart.
 *
 * In plain words: every time something important happens to a job, one line is added
 * to the end of a file BEFORE the queue relies on it:
 *
 *   {"op":"add",   "id":7, "type":"judge_cpp", "payload":{...}, ...}   job accepted
 *   {"op":"retry", "id":7, "attempts":1, "next":1765870000000}          job will retry at that time
 *   {"op":"done",  "id":7, "s":"completed"}                             job finished
 *
 * On start-up the file is read from top to bottom. Every job with an "add" but no
 * "done" is unfinished, so it is put back in the queue. Like a shop's order book:
 * if the lights go out, you reopen the book and carry on with every order that was
 * not ticked off.
 *
 * Why appending is safe: a line is only ever added at the end, never edited. If the
 * process is killed mid-write, at worst the LAST line is half-written; it fails to
 * parse and is skipped. Everything before it is intact.
 *
 * How much can be lost:
 *   - the process crashes / is killed  -> nothing. Each line is handed to the operating
 *     system before the call returns, and the OS writes it out even if we are dead.
 *   - the whole machine loses power    -> up to the last FSYNC interval (100 ms by
 *     default) of lines, because the OS may not have reached the disk yet. Set
 *     WAL_FSYNC=always to force every line to disk (slower), or off for speed.
 *
 * One owner only: a small lock file (jobs.wal.lock) stops a second copy of the program
 * from using the same log at the same time — two writers would corrupt each other.
 * The owner "touches" the lock every 2 s (a heartbeat). A lock is treated as left
 * behind by a crash when its process is gone OR its heartbeat is older than 6 s. The
 * heartbeat matters because a process id alone can lie: after a crash or a reboot the
 * same number can belong to a completely different program (Windows reuses ids
 * quickly), and a killed process can linger as a "zombie" that still looks alive.
 *
 * Keeping it small (compaction): finished jobs are useless history, so every N lines
 * the log is rewritten to contain only the unfinished jobs. It is written to a
 * temporary file first and then renamed over the old one; a rename is atomic, so a
 * crash in the middle leaves either the complete old log or the complete new one,
 * never a mix.
 */

const fs = require('fs');
const path = require('path');

const VERSION = 1;
const HEARTBEAT_MS = 2000;                 // the owner refreshes its lock this often
const STALE_MS = 6000;                     // a lock not refreshed for this long is abandoned

function sleepSync(ms) {
  Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, ms);
}

class WriteAheadLog {
  /**
   * @param file             path of the log file
   * @param opts.fsync       'batch' (default) | 'always' | 'off'
   * @param opts.fsyncIntervalMs  how often 'batch' forces lines to disk
   */
  constructor(file, opts = {}) {
    this.file = file;
    this.tmp = file + '.tmp';
    this.lockFile = file + '.lock';
    this.ownsLock = false;
    this.heartbeat = null;
    this.fsyncMode = opts.fsync || process.env.WAL_FSYNC || 'batch';
    this.fsyncIntervalMs = opts.fsyncIntervalMs || 100;
    this.fd = null;
    this.dirty = false;
    this.linesSinceCompact = 0;
    this.bytes = 0;
    this.timer = null;
  }

  /** Is a process with this id still running? */
  static alive(pid) {
    if (!Number.isInteger(pid) || pid <= 0) return false;
    if (pid === process.pid) return true;
    try { process.kill(pid, 0); return true; } catch (e) { return e.code === 'EPERM'; }
  }

  /** How long ago the lock was last refreshed, in ms (Infinity if it cannot be read). */
  _lockAge() {
    try { return Date.now() - fs.statSync(this.lockFile).mtimeMs; } catch { return Infinity; }
  }

  _readOwner() {
    try { return Number(fs.readFileSync(this.lockFile, 'utf8').trim()); } catch { return NaN; }
  }

  /** Take the single-owner lock, or throw a clear error if another live process has it. */
  _lock() {
    const giveUpAt = Date.now() + STALE_MS + HEARTBEAT_MS;
    for (;;) {
      try {
        const fd = fs.openSync(this.lockFile, 'wx');      // fails if the file already exists
        fs.writeSync(fd, String(process.pid));
        fs.closeSync(fd);
        this.ownsLock = true;
        this.heartbeat = setInterval(() => {
          const t = new Date();
          try { fs.utimesSync(this.lockFile, t, t); } catch { /* lock removed underneath us */ }
        }, HEARTBEAT_MS);
        this.heartbeat.unref();
        return;
      } catch (e) {
        if (e.code !== 'EEXIST') throw e;
      }
      const owner = this._readOwner();
      if (owner === process.pid) {
        const err = new Error('this job log is already open in this process');
        err.code = 'EWALLOCKED';
        throw err;
      }
      // Abandoned: its process is gone, or it has not been refreshed for STALE_MS.
      if (!WriteAheadLog.alive(owner) || this._lockAge() > STALE_MS) {
        try { fs.unlinkSync(this.lockFile); } catch { /* someone else removed it */ }
        continue;
      }
      // Looks alive and was refreshed recently. Wait for one heartbeat window: a live
      // owner keeps refreshing it; a dead one's lock goes stale and is taken over.
      if (Date.now() > giveUpAt) {
        const err = new Error(`another Phoenix instance (process ${owner}) is already using this job log — stop it first`);
        err.code = 'EWALLOCKED';
        throw err;
      }
      sleepSync(250);
    }
  }

  _unlock() {
    if (this.heartbeat) { clearInterval(this.heartbeat); this.heartbeat = null; }
    if (!this.ownsLock) return;
    try {
      if (Number(fs.readFileSync(this.lockFile, 'utf8').trim()) === process.pid) fs.unlinkSync(this.lockFile);
    } catch { /* already gone */ }
    this.ownsLock = false;
  }

  /** Open for appending. Creates the folder and file if needed. Throws if it cannot. */
  open() {
    fs.mkdirSync(path.dirname(this.file), { recursive: true });
    this._lock();
    // A leftover .tmp means a compaction was interrupted. The real log is still the
    // complete old one, so the half-written copy is simply discarded.
    try { fs.unlinkSync(this.tmp); } catch { /* none */ }
    try {
      this.fd = fs.openSync(this.file, 'a');
    } catch (e) {
      this._unlock();
      throw e;
    }
    try { this.bytes = fs.fstatSync(this.fd).size; } catch { this.bytes = 0; }
    if (this.fsyncMode === 'batch') {
      this.timer = setInterval(() => { try { this.flush(); } catch { /* reported on next append */ } }, this.fsyncIntervalMs);
      this.timer.unref();
    }
    return this;
  }

  get isOpen() { return this.fd !== null; }

  /**
   * Read every record. A line that does not parse (a torn last write, or damage) is
   * skipped and counted, never fatal.
   */
  read() {
    let text = '';
    try { text = fs.readFileSync(this.file, 'utf8'); } catch (e) {
      if (e.code === 'ENOENT') return { records: [], corrupt: 0, lines: 0 };
      throw e;
    }
    const records = [];
    let corrupt = 0, lines = 0;
    for (const raw of text.split('\n')) {
      const line = raw.trim();
      if (!line) continue;
      lines++;
      try {
        const r = JSON.parse(line);
        if (r && typeof r.op === 'string') records.push(r); else corrupt++;
      } catch { corrupt++; }
    }
    return { records, corrupt, lines };
  }

  _writeAll(fd, text) {
    const buf = Buffer.from(text, 'utf8');
    let off = 0;
    while (off < buf.length) off += fs.writeSync(fd, buf, off, buf.length - off);
    return buf.length;
  }

  /** Add one record. Throws if it cannot be written — the caller must not proceed. */
  append(record) {
    if (this.fd === null) {
      const e = new Error('job log is closed'); e.code = 'EWALCLOSED'; throw e;
    }
    this.bytes += this._writeAll(this.fd, JSON.stringify(record) + '\n');
    this.linesSinceCompact++;
    if (this.fsyncMode === 'always') fs.fsyncSync(this.fd);
    else this.dirty = true;
  }

  /** Force everything written so far onto the disk. */
  flush() {
    if (this.fd !== null && this.dirty && this.fsyncMode !== 'off') {
      fs.fsyncSync(this.fd);
    }
    this.dirty = false;
  }

  /**
   * Replace the whole log with these records (compaction, or a reset).
   * Write a temp file, force it to disk, then atomically rename it over the log.
   * If anything fails, the old log is kept and reopened, and the error is thrown.
   */
  rewrite(records) {
    const text = [{ op: 'meta', v: VERSION, at: Date.now() }, ...records].map((r) => JSON.stringify(r)).join('\n') + '\n';
    const tfd = fs.openSync(this.tmp, 'w');
    try {
      this._writeAll(tfd, text);
      fs.fsyncSync(tfd);
    } finally {
      fs.closeSync(tfd);
    }

    // Windows will not rename over a file that is open, so close our handle first.
    this.flush();
    if (this.fd !== null) { fs.closeSync(this.fd); this.fd = null; }
    let lastErr = null;
    for (let attempt = 0; attempt < 6; attempt++) {
      try {
        fs.renameSync(this.tmp, this.file);
        lastErr = null;
        break;
      } catch (e) {
        // On Windows an antivirus scan can hold the file for a moment.
        lastErr = e;
        sleepSync(25 * (attempt + 1));
      }
    }
    this.fd = fs.openSync(this.file, 'a');           // reopen whichever log is now in place
    if (lastErr) {
      try { fs.unlinkSync(this.tmp); } catch { /* ignore */ }
      throw lastErr;
    }
    // Make the rename itself durable (POSIX only; Windows cannot open a folder).
    try { const d = fs.openSync(path.dirname(this.file), 'r'); fs.fsyncSync(d); fs.closeSync(d); } catch { /* not supported */ }
    this.bytes = Buffer.byteLength(text);
    this.linesSinceCompact = 0;
    this.dirty = false;
  }

  close() {
    if (this.timer) { clearInterval(this.timer); this.timer = null; }
    if (this.fd !== null) {
      try { this.flush(); } catch { /* best effort */ }
      try { fs.closeSync(this.fd); } catch { /* ignore */ }
      this.fd = null;
    }
    this._unlock();
  }
}

/**
 * Turn the records back into "what is unfinished". Pure function, so it is easy to test.
 * @returns { jobs: Map(id -> job), keys: Map(key -> {jobId, at}), maxId }
 */
function replay(records) {
  const jobs = new Map();
  const keys = new Map();
  let maxId = -1;
  for (const r of records) {
    switch (r.op) {
      case 'add':
        if (!Number.isInteger(r.id) || typeof r.type !== 'string') break;
        jobs.set(r.id, {
          id: r.id, type: r.type, payload: r.payload || {}, priority: r.priority || 0,
          key: r.key || null, at: r.at || Date.now(), attempts: r.attempts || 0, next: r.next || 0
        });
        if (r.key) keys.set(r.key, { jobId: r.id, at: r.at || Date.now() });
        if (r.id > maxId) maxId = r.id;
        break;
      case 'retry': {
        const j = jobs.get(r.id);
        if (j) { j.attempts = r.attempts || j.attempts; j.next = r.next || 0; }
        break;
      }
      case 'done':
        jobs.delete(r.id);
        break;
      case 'key':
        if (r.key) keys.set(r.key, { jobId: r.id, at: r.at || Date.now() });
        if (Number.isInteger(r.id) && r.id > maxId) maxId = r.id;
        break;
      case 'ids':
        if (Number.isInteger(r.next) && r.next - 1 > maxId) maxId = r.next - 1;
        break;
      case 'reset':
        jobs.clear();
        keys.clear();
        break;
      default:
        break; // 'meta' and anything unknown: ignored, so old code can read newer logs
    }
  }
  return { jobs, keys, maxId };
}

module.exports = { WriteAheadLog, replay, VERSION };
