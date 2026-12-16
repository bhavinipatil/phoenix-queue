'use strict';
/**
 * flaky-service.js — a REAL HTTP server that fails in real ways.
 *
 * Why this exists: a demo must be reproducible. Public websites are usually up, so
 * without a controlled dependency you cannot show a 503 or a connection reset on
 * demand. This service is a genuine HTTP server returning genuine status codes and
 * genuinely resetting sockets — it is a test double, which is standard practice in
 * fault-injection testing. The errors the queue sees are real; only their timing
 * is under our control.
 *
 * Endpoints:
 *   /ok        200 with a small HTML page
 *   /flaky     503 roughly half the time, 200 otherwise (good for a live demo)
 *   /transient 503 the first two times per ?k= key, then 200 — a deterministic
 *              outage-then-recovery, so tests do not depend on chance
 *   /slow      holds the request open for 15s -> the client times out for real
 *   /gone      404
 *   /reset     destroys the socket -> real ECONNRESET on the client
 *   /ratelimit 429
 */

const http = require('http');

const PORT = Number(process.env.MOCK_PORT || 4010);
let hits = 0;

// /transient — a DETERMINISTIC outage, used by the test suite.
// For each key, the first FAIL_TIMES requests return 503 and every one after that
// returns 200. That models "it was down, then it came back" exactly, so a test can
// assert that a retry recovered without depending on a coin flip.
const FAIL_TIMES = 2;
const transientCounts = new Map();

const page = (title, body) =>
  `<!doctype html><html><head><title>${title}</title></head><body><p>${body}</p></body></html>`;

const server = http.createServer((req, res) => {
  hits++;
  const url = new URL(req.url, `http://localhost:${PORT}`);
  const path = url.pathname;

  if (path === '/ok' || path === '/') {
    res.writeHead(200, { 'content-type': 'text/html' });
    return res.end(page('Flaky Service OK', `request ${hits} served normally`));
  }

  if (path === '/transient') {
    const key = url.searchParams.get('k') || 'default';
    const n = (transientCounts.get(key) || 0) + 1;
    transientCounts.set(key, n);
    if (n <= FAIL_TIMES) {
      res.writeHead(503, { 'content-type': 'text/plain', 'retry-after': '1' });
      return res.end(`temporarily unavailable (attempt ${n} of ${FAIL_TIMES} before recovery)`);
    }
    res.writeHead(200, { 'content-type': 'text/html' });
    return res.end(page('Recovered', `key ${key} recovered on attempt ${n}`));
  }

  if (path === '/flaky') {
    if (Math.random() < 0.5) {
      res.writeHead(503, { 'content-type': 'text/plain', 'retry-after': '2' });
      return res.end('service temporarily unavailable');
    }
    res.writeHead(200, { 'content-type': 'text/html' });
    return res.end(page('Flaky Service recovered', `request ${hits} succeeded this time`));
  }

  if (path === '/slow') {
    // Never answers in time: the caller's own timeout fires -> real ETIMEDOUT.
    return setTimeout(() => {
      try { res.writeHead(200); res.end(page('late', 'too late')); } catch { /* client gone */ }
    }, 15000);
  }

  if (path === '/gone') {
    res.writeHead(404, { 'content-type': 'text/plain' });
    return res.end('not found');
  }

  if (path === '/ratelimit') {
    res.writeHead(429, { 'content-type': 'text/plain', 'retry-after': '1' });
    return res.end('too many requests');
  }

  if (path === '/reset') {
    // Kill the TCP connection mid-response -> real ECONNRESET at the client.
    res.socket.destroy();
    return;
  }

  res.writeHead(404, { 'content-type': 'text/plain' });
  res.end('unknown endpoint');
});

server.listen(PORT, () => {
  console.log(`[mock] flaky service listening on http://localhost:${PORT}`);
  console.log('[mock] endpoints: /ok /flaky /transient /slow /gone /reset /ratelimit');
});
