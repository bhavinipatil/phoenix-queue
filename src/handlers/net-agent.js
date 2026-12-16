'use strict';
/**
 * net-agent.js — makes the job handlers' own requests work on a restricted network.
 *
 * The browser proxy already falls back to an institutional proxy. The JOBS did not:
 * `fetch()` in a worker thread goes straight out and ignores the machine's proxy
 * settings entirely. On a campus network that meant every external check failed with
 * ENOTFOUND, because the name could only be resolved by the proxy.
 *
 * So handlers route through the same upstream proxy the browser proxy discovered. The
 * address is read from `data/upstream.json` (written when it was first detected), or
 * from the usual environment variables, and re-read periodically so a network change
 * is picked up without a restart.
 *
 * Localhost is always direct: sending a request for 127.0.0.1 to a proxy is nonsense
 * and would break the mock service and the dashboard's own checks.
 */

const fs = require('fs');
const path = require('path');
const { ProxyAgent, fetch: undiciFetch } = require('undici');

const RECHECK_MS = 30000;
const LOCAL = /^(localhost|127\.|0\.0\.0\.0|\[?::1\]?|192\.168\.|10\.|172\.(1[6-9]|2\d|3[01])\.)/i;

let cache = { at: 0, label: null, agent: null };

function dataDir() {
  return process.env.DATA_DIR || path.join(__dirname, '..', '..', 'data');
}

function readUpstreamLabel() {
  if (process.env.UPSTREAM_PROXY) return process.env.UPSTREAM_PROXY;
  try {
    const raw = JSON.parse(fs.readFileSync(path.join(dataDir(), 'upstream.json'), 'utf8'));
    if (raw && raw.label) return raw.label;
  } catch { /* nothing saved yet */ }
  return process.env.HTTPS_PROXY || process.env.https_proxy || process.env.HTTP_PROXY || process.env.http_proxy || null;
}

function currentAgent() {
  const now = Date.now();
  if (now - cache.at < RECHECK_MS) return cache.agent;

  const label = readUpstreamLabel();
  if (label !== cache.label) {
    try { if (cache.agent) cache.agent.close(); } catch { /* ignore */ }
    cache.agent = label ? new ProxyAgent(label.includes('://') ? label : `http://${label}`) : null;
    cache.label = label;
  }
  cache.at = now;
  return cache.agent;
}

/**
 * fetch(), but routed through the upstream proxy when one is known and the target is
 * not on this machine. Falls back to a direct request if the proxy itself fails, so a
 * stale proxy address can never make the system unusable.
 */
async function fetchVia(url, options = {}) {
  let host = '';
  try { host = new URL(url).hostname; } catch { /* let fetch report it */ }

  const agent = LOCAL.test(host) ? null : currentAgent();
  if (!agent) return undiciFetch(url, options);

  try {
    return await undiciFetch(url, { ...options, dispatcher: agent });
  } catch (e) {
    // The proxy may be the wrong one for this network; a direct attempt may work.
    if (options.signal && options.signal.aborted) throw e;
    return undiciFetch(url, options);
  }
}

function proxyLabel() {
  currentAgent();
  return cache.label;
}

module.exports = { fetchVia, proxyLabel };
