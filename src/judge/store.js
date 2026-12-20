'use strict';
/**
 * store.js — where submissions live: one folder per submission.
 *
 *   data/submissions/<id>/meta.json   who, what, when, status, verdict, copy check
 *   data/submissions/<id>/<source>    the code exactly as submitted
 *
 * The code is written to disk (and flushed) BEFORE the judging job is queued, and the
 * job carries only the submission id. That keeps job payloads tiny and means a
 * crash can never leave a queued job pointing at code that was not saved.
 *
 * Writes are atomic: write a temporary file, flush it, rename it over the old one.
 * A crash mid-write leaves the previous version intact, never half a file.
 *
 * The main thread owns the index and every write. Worker threads only read
 * (readSource / readMeta / listMetas), so there is no write race between threads.
 */

const fs = require('fs');
const path = require('path');
const { LANGUAGES } = require('./languages');

const MAX_SOURCE_BYTES = 64 * 1024;
const AUTHOR_RE = /^[\p{L}\p{N} ._-]{1,40}$/u;

function sleepSync(ms) {
  Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, ms);
}

function atomicWrite(file, data) {
  const tmp = `${file}.${process.pid}.tmp`;
  const fd = fs.openSync(tmp, 'w');
  try {
    fs.writeSync(fd, data);
    fs.fsyncSync(fd);
  } finally {
    fs.closeSync(fd);
  }
  // On Windows a rename fails while another program (an antivirus scanner, a worker
  // thread reading the file) has it open for a moment, so a few short retries.
  for (let attempt = 0; ; attempt++) {
    try { fs.renameSync(tmp, file); return; } catch (e) {
      if (attempt >= 20 || !['EPERM', 'EBUSY', 'EACCES'].includes(e.code)) throw e;
      sleepSync(25);
    }
  }
}

function submissionsDir(dataDir) { return path.join(dataDir, 'submissions'); }
function folderOf(dataDir, id) { return path.join(submissionsDir(dataDir), String(id)); }

// ------------------------------------------------------------------ read-only helpers

function readMeta(dataDir, id) {
  try { return JSON.parse(fs.readFileSync(path.join(folderOf(dataDir, id), 'meta.json'), 'utf8')); } catch { return null; }
}

function readSource(dataDir, id, language) {
  const lang = LANGUAGES[language];
  return fs.readFileSync(path.join(folderOf(dataDir, id), lang.sourceFile), 'utf8');
}

function listMetas(dataDir) {
  const dir = submissionsDir(dataDir);
  if (!fs.existsSync(dir)) return [];
  const out = [];
  for (const name of fs.readdirSync(dir)) {
    if (!/^\d+$/.test(name)) continue;
    const m = readMeta(dataDir, Number(name));
    if (m) out.push(m);
  }
  return out.sort((a, b) => a.id - b.id);
}

// ------------------------------------------------------------------ the store

class SubmissionStore {
  constructor(dataDir) {
    this.dataDir = dataDir;
    fs.mkdirSync(submissionsDir(dataDir), { recursive: true });
    this.index = new Map();
    for (const m of listMetas(dataDir)) this.index.set(m.id, m);
    this.nextId = this.index.size ? Math.max(...this.index.keys()) + 1 : 1;
  }

  /** Validate and save a new submission. Returns its meta. Throws a 400-style error. */
  create({ problem, language, code, author, simulated = false }) {
    const lang = LANGUAGES[language];
    if (!lang) throw badRequest(`unknown language "${language}" (use one of: ${Object.keys(LANGUAGES).join(', ')})`);
    if (typeof code !== 'string' || !code.trim()) throw badRequest('code is empty');
    if (Buffer.byteLength(code) > MAX_SOURCE_BYTES) throw badRequest(`code is larger than ${MAX_SOURCE_BYTES / 1024} KB`);
    const who = String(author || '').trim();
    if (!AUTHOR_RE.test(who)) throw badRequest('name must be 1-40 letters, digits, spaces, dots, dashes or underscores');

    const id = this.nextId++;
    const folder = folderOf(this.dataDir, id);
    fs.mkdirSync(folder, { recursive: true });
    atomicWrite(path.join(folder, lang.sourceFile), code);
    const meta = {
      id, problem, language, author: who,
      submittedAt: new Date().toISOString(),
      simulated: !!simulated,    // true for the contest-rush demo's simulated students
      status: 'queued',          // queued -> judging -> judged | system_error
      jobId: null,
      result: null,              // the verdict object from runner.js
      copyCheck: null            // { status, ... } from the copy_check job
    };
    this._write(meta);
    return meta;
  }

  /** Remove a submission that was never accepted (e.g. the queue said "busy"). */
  discard(id) {
    this.index.delete(id);
    fs.rmSync(folderOf(this.dataDir, id), { recursive: true, force: true });
  }

  get(id) { return this.index.get(id) || null; }

  update(id, patch) {
    const m = this.index.get(id);
    if (!m) return null;
    Object.assign(m, patch);
    this._write(m);
    return m;
  }

  /** Newest first. */
  list({ limit = 100, problem = null, author = null } = {}) {
    const out = [];
    const ids = [...this.index.keys()].sort((a, b) => b - a);
    for (const id of ids) {
      const m = this.index.get(id);
      if (problem && m.problem !== problem) continue;
      if (author && m.author !== author) continue;
      out.push(m);
      if (out.length >= limit) break;
    }
    return out;
  }

  /** Submissions whose judging never finished (used to recover after a restart). */
  unfinished() {
    return [...this.index.values()].filter((m) => m.status === 'queued' || m.status === 'judging');
  }

  counts() {
    const c = { total: this.index.size, queued: 0, judged: 0, systemError: 0, flagged: 0, byVerdict: {} };
    for (const m of this.index.values()) {
      if (m.status === 'judged') {
        c.judged++;
        c.byVerdict[m.result.verdict] = (c.byVerdict[m.result.verdict] || 0) + 1;
      } else if (m.status === 'system_error') c.systemError++;
      else c.queued++;
      if (m.copyCheck && m.copyCheck.flagged) c.flagged++;
    }
    return c;
  }

  _write(meta) {
    this.index.set(meta.id, meta);
    atomicWrite(path.join(folderOf(this.dataDir, meta.id), 'meta.json'), JSON.stringify(meta, null, 2));
  }
}

function badRequest(message) {
  const e = new Error(message);
  e.status = 400;
  return e;
}

module.exports = { SubmissionStore, readMeta, readSource, listMetas, atomicWrite, MAX_SOURCE_BYTES };
