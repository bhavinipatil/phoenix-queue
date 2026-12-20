'use strict';
/**
 * security.js — who is allowed to use the judge and the operator buttons.
 *
 * The rules, in plain words:
 *
 *   1. LISTEN ON THIS MACHINE ONLY by default (127.0.0.1). Someone else on the same
 *      Wi-Fi cannot even connect. Exposing it is an explicit opt-in (HOST=0.0.0.0),
 *      and then an OPERATOR_TOKEN must be set or the server refuses to start.
 *
 *   2. EVERY ACTION THAT CHANGES SOMETHING needs the operator token, sent in the
 *      `x-operator-token` header. The page gets the token embedded in it when it is
 *      opened from this machine. The one exception is POST /api/submissions, which
 *      scripts may call with their own optional API_KEY instead.
 *      Why this also stops a malicious website you happen to visit: a web page can
 *      fire a plain POST at http://localhost:3000, but it cannot attach a custom
 *      header to a cross-site request without the browser asking this server first
 *      (a CORS preflight), which this server never approves. And it cannot read the
 *      token out of the dashboard page, because the browser's same-origin rule
 *      forbids reading another site's pages.
 *
 *   3. THE HOST HEADER MUST NAME THIS MACHINE while bound to localhost. That blocks
 *      "DNS rebinding", where an attacker's domain is made to resolve to 127.0.0.1 so
 *      that their page counts as same-origin with the dashboard.
 *
 *   4. FROM ANOTHER MACHINE (only possible when exposed), EVERYTHING under /api needs
 *      the token — including reads, because submissions contain people's code.
 */

const crypto = require('crypto');

const LOOPBACK_NAMES = new Set(['localhost', '127.0.0.1', '[::1]', '::1']);

function isLoopbackAddress(addr) {
  if (!addr) return false;
  const a = String(addr).replace(/^::ffff:/, '');
  return a === '::1' || a === '127.0.0.1' || a.startsWith('127.');
}

function isLoopbackHostname(host) {
  if (!host) return false;
  const h = String(host).toLowerCase().replace(/\.$/, '');
  return LOOPBACK_NAMES.has(h) || /^127\.\d+\.\d+\.\d+$/.test(h) || h.endsWith('.localhost');
}

/** "localhost:3000" -> "localhost", "[::1]:3000" -> "[::1]" */
function hostnameOf(hostHeader) {
  const h = String(hostHeader || '');
  if (h.startsWith('[')) return h.slice(0, h.indexOf(']') + 1);
  return h.split(':')[0];
}

function newToken() {
  return crypto.randomBytes(24).toString('hex');
}

/** Constant-time comparison, so the token cannot be guessed one character at a time. */
function tokenMatches(given, expected) {
  if (typeof given !== 'string' || typeof expected !== 'string') return false;
  const a = Buffer.from(given);
  const b = Buffer.from(expected);
  return a.length === b.length && crypto.timingSafeEqual(a, b);
}

/**
 * Decide the bind address and token from the environment.
 * Throws with a clear message for the one unsafe combination.
 */
function resolveExposure(env = process.env) {
  const host = env.HOST || '127.0.0.1';
  const exposed = !isLoopbackHostname(host) && !isLoopbackAddress(host);
  if (exposed && !env.OPERATOR_TOKEN) {
    throw new Error(`HOST=${host} would expose the judge to the network, so OPERATOR_TOKEN must be set (any long random string). Refusing to start without it.`);
  }
  return {
    host,
    exposed,
    operatorToken: env.OPERATOR_TOKEN || newToken(),
    tokenFromEnv: !!env.OPERATOR_TOKEN
  };
}

function remoteAddress(req) {
  return (req.socket && req.socket.remoteAddress) || req.ip || '';
}

/** The token from the header, or from ?token= for the live stream (EventSource cannot send headers). */
function presentedToken(req) {
  const h = req.get ? req.get('x-operator-token') : req.headers && req.headers['x-operator-token'];
  if (h) return h;
  if ((req.path || '') === '/api/stream') return req.query && req.query.token;
  return null;
}

/**
 * Middleware factory. Applies rules 2–4 above.
 * @param opts { exposed, operatorToken }
 */
function createGuard({ exposed, operatorToken }) {
  return function guard(req, res, next) {
    const fromHere = isLoopbackAddress(remoteAddress(req));

    // Rule 3: anti DNS-rebinding, only meaningful while bound to localhost.
    if (!exposed && !isLoopbackHostname(hostnameOf(req.headers.host))) {
      return res.status(403).json({ error: 'host header does not name this machine' });
    }

    const isApi = req.path.startsWith('/api/');
    if (!isApi) return next();                      // static files: the page itself

    const okToken = tokenMatches(presentedToken(req), operatorToken);

    // Rule 4: another machine needs the token for anything under /api.
    if (!fromHere && !okToken) {
      return res.status(401).json({ error: 'operator token required from another machine' });
    }

    // Rule 2: any change needs the token, even from this machine. The one exception is
    // submitting code, which has its own optional API_KEY for scripts.
    const changes = req.method !== 'GET' && req.method !== 'HEAD';
    if (changes && req.path !== '/api/submissions' && !okToken) {
      return res.status(403).json({ error: 'missing or wrong x-operator-token' });
    }
    return next();
  };
}

/**
 * Per-IP fixed-window rate limiter whose buckets are cleaned up.
 *
 * The old version added one entry per client IP and never removed any, so the map
 * grew for as long as the server ran. Now an entry whose window has ended is useless
 * and is deleted by sweep(), which runs on a timer.
 */
function createRateLimiter({ limit = 60, windowMs = 10000, now = () => Date.now() } = {}) {
  const buckets = new Map();
  function middleware(req, res, next) {
    const ip = remoteAddress(req) || 'local';
    const t = now();
    let b = buckets.get(ip);
    if (!b || t > b.resetAt) { b = { count: 0, resetAt: t + windowMs }; buckets.set(ip, b); }
    b.count++;
    if (b.count > limit) {
      res.set('retry-after', String(Math.ceil((b.resetAt - t) / 1000)));
      return res.status(429).json({ error: 'rate limit exceeded' });
    }
    next();
  }
  function sweep() {
    const t = now();
    let removed = 0;
    for (const [ip, b] of buckets) if (t > b.resetAt) { buckets.delete(ip); removed++; }
    return removed;
  }
  return { middleware, sweep, buckets };
}

module.exports = {
  isLoopbackAddress, isLoopbackHostname, hostnameOf, newToken, tokenMatches,
  resolveExposure, createGuard, createRateLimiter, presentedToken
};
