'use strict';
/**
 * classify.js — turns a REAL error into one of four classes.
 *
 * Nothing here is invented. Node and the operating system stamp every failure with
 * a `code` (ENOTFOUND, ETIMEDOUT, ...) or an HTTP status. We read those.
 * This is the difference from a keyword search on an error message string.
 */

// OS / Node network + filesystem codes that are worth retrying.
const TRANSIENT_CODES = new Set([
  'ENOTFOUND',     // DNS lookup failed (e.g. Wi-Fi off)
  'EAI_AGAIN',     // DNS temporary failure
  'ETIMEDOUT',     // server never answered
  'ECONNREFUSED',  // nothing listening on that port
  'ECONNRESET',    // connection dropped mid-transfer
  'EPIPE',         // write to a closed socket
  'EHOSTUNREACH',
  'ENETUNREACH',
  'ENETDOWN',
  'EBUSY',         // file locked by another program
  'EAGAIN',
  'ESRCH',         // process vanished between listing and reading it
  'UND_ERR_CONNECT_TIMEOUT',
  'UND_ERR_HEADERS_TIMEOUT',
  'UND_ERR_SOCKET',
  'ENETFAIL'       // fetch() failed with no recoverable cause: still a network fault
]);

// Codes where the input or environment is wrong; retrying repeats the mistake.
const BAD_DATA_CODES = new Set([
  'ERR_INVALID_URL',
  'ERR_UNESCAPED_CHARACTERS',
  'ENOENT',              // the path given does not exist
  'ENOTDIR',
  'EISDIR',
  'CERT_HAS_EXPIRED',    // the target's certificate is genuinely invalid
  'ERR_TLS_CERT_ALTNAME_INVALID',
  'DEPTH_ZERO_SELF_SIGNED_CERT'
]);

// Our own code or environment is broken; a human must fix it.
const SYSTEMIC_CODES = new Set([
  'EACCES',   // we are not allowed to do this -> config/permissions problem
  'EPERM',
  'EMFILE',   // we leaked file descriptors
  'ENOMEM',
  'ENOSPC',   // the disk is full
  'ETOOLCHAIN', // a compiler or interpreter is missing or broken (see judge/languages.js)
  'ERR_NO_HANDLER',
  'ERR_MISSING_CONFIG'
]);

const CLASSES = ['transient', 'bad_data', 'systemic', 'unknown'];

/**
 * @param err  a plain object serialised from a real Error
 *             { name, code, status, message, stackTop }
 * @param ctx  { typeFailureRate, typeSamples }  how widely this job TYPE is failing
 * @returns    { klass, reason, evidence }
 */
function classify(err = {}, ctx = {}) {
  const code = err.code || null;
  const status = typeof err.status === 'number' ? err.status : null;
  const name = err.name || 'Error';

  // 1. A JavaScript runtime error means OUR code is broken — but ONLY if no real
  //    OS/network code was found underneath it (see findRealCode: fetch() disguises
  //    network failures as TypeError).
  if (!code && (name === 'TypeError' || name === 'ReferenceError' || name === 'SyntaxError' || name === 'RangeError')) {
    return {
      klass: 'systemic',
      reason: `${name} thrown inside our own handler — a code defect, not an input or network problem`,
      evidence: { name, code, status, stackTop: err.stackTop || null }
    };
  }

  // 2. Our own schema validation rejected the payload.
  if (name === 'ValidationError') {
    return {
      klass: 'bad_data',
      reason: 'payload failed schema validation, so no retry can make it valid',
      evidence: { name, message: err.message }
    };
  }

  // 3. Known OS/Node codes.
  if (code && SYSTEMIC_CODES.has(code)) {
    return { klass: 'systemic', reason: `OS code ${code} indicates a permissions or configuration fault`, evidence: { code } };
  }
  if (code && TRANSIENT_CODES.has(code)) {
    return { klass: 'transient', reason: `OS/network code ${code} is temporary by nature`, evidence: { code } };
  }
  if (code && BAD_DATA_CODES.has(code)) {
    return { klass: 'bad_data', reason: `code ${code} means the input itself is wrong`, evidence: { code } };
  }

  // 4. HTTP status codes. 5xx/429 = their server. 4xx = our request.
  if (status !== null) {
    if (status >= 500 || status === 429 || status === 408) {
      return { klass: 'transient', reason: `HTTP ${status} is a server-side or rate-limit failure, so retrying can succeed`, evidence: { status } };
    }
    if (status >= 400) {
      return { klass: 'bad_data', reason: `HTTP ${status} means the request we sent is wrong, so retrying sends the same wrong request`, evidence: { status } };
    }
  }

  // 5. Widespread failure of one job type points at our code, not at inputs.
  if (ctx.typeSamples >= 5 && ctx.typeFailureRate >= 0.9) {
    return {
      klass: 'systemic',
      reason: `unrecognised error, but ${Math.round(ctx.typeFailureRate * 100)}% of recent jobs of this type failed, so the handler is suspect`,
      evidence: { code, status, typeFailureRate: ctx.typeFailureRate, typeSamples: ctx.typeSamples }
    };
  }

  // 6. Genuinely unknown. The learning layer decides what to do, from outcomes.
  return {
    klass: 'unknown',
    reason: 'error code not in any ruleset — classification will be learned from retry outcomes',
    evidence: { name, code, status }
  };
}

/**
 * Dig the real OS error code out of a thrown error.
 *
 * This matters more than it looks. Node's fetch() (undici) does not surface network
 * failures directly — it throws `TypeError: fetch failed` and hides the real cause
 * one or two levels down, sometimes inside an AggregateError's `errors` array. If
 * you only read the top-level error you see a TypeError and wrongly conclude your
 * own code is broken. So we walk the cause chain until we find a real code.
 */
function findRealCode(e, depth = 0) {
  if (!e || depth > 4) return null;
  if (typeof e.code === 'string' && e.code) return e.code;
  if (Array.isArray(e.errors)) {                       // AggregateError
    for (const sub of e.errors) {
      const c = findRealCode(sub, depth + 1);
      if (c) return c;
    }
  }
  return findRealCode(e.cause, depth + 1);
}

/** Normalise a thrown Error into something serialisable across a thread boundary. */
function serialiseError(e) {
  if (!e) return { name: 'Error', message: 'unknown failure' };
  const code = findRealCode(e);
  const isWrappedNetworkError = e.name === 'TypeError' && /fetch failed/i.test(String(e.message || ''));
  return {
    // A TypeError that is really a network failure must not look like a code defect.
    name: isWrappedNetworkError ? 'FetchError' : (e.name || 'Error'),
    code: code || (isWrappedNetworkError ? 'ENETFAIL' : null),
    status: typeof e.status === 'number' ? e.status : null,
    host: e.host || null,
    message: String(e.message || e),
    stackTop: e.stack ? String(e.stack).split('\n').slice(0, 3).join(' | ') : null
  };
}

module.exports = { classify, serialiseError, CLASSES, TRANSIENT_CODES, BAD_DATA_CODES, SYSTEMIC_CODES };
