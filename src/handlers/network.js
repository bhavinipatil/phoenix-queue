'use strict';
/**
 * network.js — REAL network jobs. These make genuine HTTP requests.
 *
 * Every failure here is produced by the operating system or the remote server:
 * turn Wi-Fi off and you get a real ENOTFOUND; point at a closed port and you get
 * a real ECONNREFUSED; hit a 503 and you get a real 503. Nothing is simulated.
 */

const { ValidationError } = require('./errors');
const { fetchVia } = require('./net-agent');

const DEFAULT_TIMEOUT_MS = 8000;

/** Build an Error that carries the real HTTP status so the classifier can read it. */
function httpError(status, statusText, url) {
  const e = new Error(`HTTP ${status} ${statusText || ''} from ${url}`.trim());
  e.status = status;
  e.code = null;
  try { e.host = new URL(url).host; } catch { e.host = null; }
  return e;
}

/**
 * Validate the URL before any request is made.
 * `new URL()` throws ERR_INVALID_URL for genuinely malformed input, and anything
 * that parses but is not http/https is our caller's mistake, not a network problem.
 */
function parseTarget(url, jobType) {
  if (!url || typeof url !== 'string') {
    throw new ValidationError(`${jobType} requires a string "url" field`);
  }
  const parsed = new URL(url);                    // throws ERR_INVALID_URL
  if (parsed.protocol !== 'http:' && parsed.protocol !== 'https:') {
    throw new ValidationError(`${jobType} supports http/https only, got "${parsed.protocol}"`);
  }
  if (!parsed.host) {
    throw new ValidationError(`${jobType} was given a URL with no host: "${url}"`);
  }
  return parsed;
}

/** An aborted request IS a timeout; relabel it with the conventional OS code. */
function normaliseAbort(e, url, timeoutMs) {
  if (e && (e.name === 'AbortError' || e.name === 'TimeoutError')) {
    const t = new Error(`request to ${url} exceeded ${timeoutMs}ms with no response`);
    t.code = 'ETIMEDOUT';
    try { t.host = new URL(url).host; } catch { t.host = null; }
    return t;
  }
  if (e && !e.host) {
    try { e.host = new URL(url).host; } catch { /* leave null */ }
  }
  // fetch() wraps the OS error in `cause`; lift the real code up.
  if (e && !e.code && e.cause && e.cause.code) e.code = e.cause.code;
  return e;
}

async function request(url, { method = 'GET', timeoutMs = DEFAULT_TIMEOUT_MS } = {}) {
  const ac = new AbortController();
  const timer = setTimeout(() => ac.abort(), timeoutMs);
  try {
    // fetchVia routes through the machine's proxy when there is one, so these jobs
    // work on a restricted network as well as an open one.
    return await fetchVia(url, { method, signal: ac.signal, redirect: 'follow' });
  } catch (e) {
    throw normaliseAbort(e, url, timeoutMs);
  } finally {
    clearTimeout(timer);
  }
}

/**
 * fetch_url — download a page and pull its <title> out.
 * Real work: a real request over the real network, and real HTML parsing.
 */
async function fetch_url(payload) {
  const { url, timeoutMs } = payload;
  const parsed = parseTarget(url, 'fetch_url');

  const started = Date.now();
  const res = await request(url, { timeoutMs });
  if (!res.ok) throw httpError(res.status, res.statusText, url);

  const body = await res.text();
  const m = body.match(/<title[^>]*>([\s\S]{0,300}?)<\/title>/i);
  return {
    host: parsed.host,
    status: res.status,
    bytes: body.length,
    title: m ? m[1].replace(/\s+/g, ' ').trim().slice(0, 120) : null,
    contentType: res.headers.get('content-type') || null,
    elapsedMs: Date.now() - started
  };
}

/**
 * check_link — is this URL alive?
 *
 * Two modes, because "alive" means different things in different situations:
 *
 *   expectOk: true  (default, for a URL someone typed in)
 *       The page itself must work. A 404 is a failure, because the person asked
 *       for that specific page and it is not there.
 *
 *   expectOk: false (for checks generated from browsing)
 *       Only REACHABILITY matters. Any HTTP response at all — 200, 404, 403 —
 *       proves the host answered, so it is up. Only a connection-level failure
 *       (ENOTFOUND, ECONNREFUSED, ETIMEDOUT) means it is down.
 *
 * The second mode exists because of what real traffic looks like. Browsing one page
 * touches API subdomains with no homepage (`clients4.google.com/` is a genuine 404)
 * and sites that refuse HEAD requests from non-browsers (`claude.ai/` returns 403).
 * Treating those as outages produced a 98% failure rate that said nothing about
 * whether anything was actually wrong.
 */
async function check_link(payload) {
  const { url, timeoutMs, expectOk = true } = payload;
  const parsed = parseTarget(url, 'check_link');
  const started = Date.now();

  // A connection failure here is a genuine outage and is allowed to throw.
  let res = await request(url, { method: 'HEAD', timeoutMs });
  if (res.status === 405 || res.status === 501) {
    // Some servers reject HEAD outright; ask properly before judging them.
    res = await request(url, { method: 'GET', timeoutMs });
  }

  if (expectOk && !res.ok) throw httpError(res.status, res.statusText, url);

  return {
    host: parsed.host,
    status: res.status,
    up: true,
    reachable: true,
    servedPage: res.ok,
    mode: expectOk ? 'page must work' : 'host must answer',
    latencyMs: Date.now() - started,
    server: res.headers.get('server') || null
  };
}

module.exports = { fetch_url, check_link };
