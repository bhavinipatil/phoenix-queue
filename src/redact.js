'use strict';
/**
 * redact.js — privacy by design.
 *
 * Job payloads and error messages can contain real data from the machine the queue
 * runs on. Nothing sensitive should reach the dashboard, the stored job records or
 * the exported PDF. So everything that leaves the engine passes through here:
 *   - file paths are reduced to a hash plus the extension
 *   - URLs keep scheme + host + path shape, and drop query strings and credentials
 *   - process names are kept, process command lines are not
 *   - anything that looks like a token, key or email is masked
 */

const crypto = require('crypto');

const SECRET_PATTERNS = [
  /[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}/g,          // email
  /\b(?:sk|pk|ghp|gho|AIza)[-_A-Za-z0-9]{12,}\b/g,            // common API key shapes
  /\bBearer\s+[A-Za-z0-9._-]+/gi,
  /\b\d{12,19}\b/g                                            // long digit runs
];

function shortHash(s) {
  return crypto.createHash('sha256').update(String(s)).digest('hex').slice(0, 10);
}

function maskSecrets(text) {
  let out = String(text);
  for (const p of SECRET_PATTERNS) out = out.replace(p, '[redacted]');
  return out;
}

/** A path never leaves as a path: only its extension and a stable hash. */
function redactPath(p) {
  if (!p) return null;
  const str = String(p);
  const ext = (str.match(/\.[A-Za-z0-9]{1,6}$/) || [''])[0];
  return `file:${shortHash(str)}${ext}`;
}

/** Keep the host (needed for the learning key) but drop query strings and auth. */
function redactUrl(u) {
  if (!u) return null;
  try {
    const parsed = new URL(String(u));
    const hadQuery = parsed.search && parsed.search.length > 1;
    return `${parsed.protocol}//${parsed.host}${parsed.pathname}${hadQuery ? '?[redacted]' : ''}`;
  } catch {
    return maskSecrets(String(u)).slice(0, 120);
  }
}

function redactPayload(payload = {}) {
  const out = {};
  for (const [k, val] of Object.entries(payload)) {
    if (val === null || val === undefined) { out[k] = val; continue; }
    const key = k.toLowerCase();
    if (key.includes('url') || key.includes('endpoint')) out[k] = redactUrl(val);
    else if (key.includes('path') || key.includes('file') || key.includes('dir')) out[k] = redactPath(val);
    else if (key.includes('token') || key.includes('key') || key.includes('secret') || key.includes('password')) out[k] = '[redacted]';
    else if (typeof val === 'string') out[k] = maskSecrets(val).slice(0, 200);
    else if (typeof val === 'object') out[k] = '[object]';
    else out[k] = val;
  }
  return out;
}

function redactError(err = {}) {
  return {
    name: err.name || 'Error',
    code: err.code || null,
    status: err.status ?? null,
    host: err.host || null,
    message: maskSecrets(err.message || '').slice(0, 300),
    stackTop: err.stackTop ? maskSecrets(err.stackTop).slice(0, 300) : null
  };
}

/** Job records are not kept forever. */
const RETENTION_MS = 60 * 60 * 1000; // 1 hour
function isExpired(record, now = Date.now()) {
  return record && record.finishedAt && now - record.finishedAt > RETENTION_MS;
}

module.exports = { redactPayload, redactError, redactUrl, redactPath, maskSecrets, shortHash, isExpired, RETENTION_MS };
