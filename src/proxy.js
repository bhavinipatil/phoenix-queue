'use strict';
/**
 * proxy.js — turns real browsing into real queue work.
 *
 * It runs from startup, always. You switch it on and off in your operating system's
 * proxy settings, not here, so there is nothing to click before a demo.
 *
 * NETWORK-AGNOSTIC BY DESIGN
 * The same binary has to work on a direct connection (phone hotspot) and behind an
 * institutional proxy (campus wifi), without being reconfigured between them. So for
 * each request it tries a direct connection first, and if that fails at the
 * CONNECTION level — DNS failure, refused, timed out — it retries through an upstream
 * proxy. Whichever worked is remembered for the next request, so the fallback is paid
 * once rather than on every page.
 *
 * An HTTP error status is NOT a reason to fall back: a real 404 from a real server is
 * a successful connection, and retrying it through another route would be wrong.
 *
 * The upstream proxy is found from UPSTREAM_PROXY, or detected from the operating
 * system. Any address pointing at this machine is ignored — pointing the proxy at
 * itself would be an infinite loop, and that is exactly what the OS setting says once
 * the browser has been pointed here.
 *
 * WHAT IT CAN AND CANNOT SEE
 *   Plain HTTP — the full URL, status and byte count.
 *   HTTPS      — the browser sends `CONNECT www.youtube.com:443` and everything after
 *                that is encrypted end to end. The hostname and the byte count are
 *                visible; the path and the content are not. Reading them would mean
 *                installing a certificate authority and decrypting the traffic, which
 *                this deliberately does not do.
 *
 * SAFETY: browsing must never break because of this. Traffic is forwarded first and
 * recorded second, recording errors are swallowed, and a request that cannot be
 * served gets a 502 immediately rather than hanging.
 */

const http = require('http');
const net = require('net');
const os = require('os');
const fs = require('fs');
const path = require('path');
const { execFile } = require('child_process');
const { URL } = require('url');

// How many direct connections must fail in a row before the proxy concludes it is
// behind an institutional proxy and prefers the upstream route. One unreachable
// website is not evidence that the network has changed.
const DIRECT_FAIL_THRESHOLD = 3;

const CONNECTION_ERRORS = new Set([
  'ENOTFOUND', 'EAI_AGAIN', 'ECONNREFUSED', 'ETIMEDOUT',
  'ECONNRESET', 'EHOSTUNREACH', 'ENETUNREACH', 'EPIPE'
]);

// Background chatter: telemetry, beacons, connectivity probes and CDN plumbing.
// None of it is a site anyone chose to visit, and all of it is noise in a demo.
const IGNORED_HOST_PATTERNS = [
  /(^|\.)google-analytics\.com$/i,
  /(^|\.)doubleclick\.net$/i,
  /(^|\.)googletagmanager\.com$/i,
  /(^|\.)gstatic\.com$/i,
  /(^|\.)googleapis\.com$/i,
  /(^|\.)fbcdn\.net$/i,
  /(^|\.)safebrowsing\./i,
  /(^|\.)gvt1\.com$/i,
  /(^|\.)gvt2\.com$/i,
  /^clients\d*\.google\.com$/i,
  /^beacons?\d*\./i,
  /^msgstore[-.]/i,
  /(^|\.)crashlytics\.com$/i,
  /(^|\.)sentry\.io$/i,
  /(^|\.)segment\.(io|com)$/i,
  /(^|\.)mixpanel\.com$/i,
  /(^|\.)amplitude\.com$/i,
  /^ocsp\./i,
  /^crl\d*\./i,
  /connectivity-check/i,
  /^detectportal\./i
];

/** Background chatter is noise in a demo; the sites the person opened are not. */
function isNoise(host) {
  return IGNORED_HOST_PATTERNS.some((re) => re.test(host));
}

const LOCAL_HOSTS = new Set(['127.0.0.1', 'localhost', '::1', '0.0.0.0', '[::1]']);

function parseUpstream(value) {
  if (!value) return null;
  try {
    const raw = String(value).trim();
    if (!raw) return null;
    const u = new URL(raw.includes('://') ? raw : `http://${raw}`);
    // Never chain to ourselves: once the browser is pointed here, the OS proxy
    // setting IS this proxy, and following it would loop forever.
    if (LOCAL_HOSTS.has(u.hostname)) return null;
    return {
      host: u.hostname,
      port: Number(u.port || 80),
      label: `${u.hostname}:${u.port || 80}`,
      auth: u.username
        ? Buffer.from(`${decodeURIComponent(u.username)}:${decodeURIComponent(u.password || '')}`).toString('base64')
        : null
    };
  } catch {
    return null;
  }
}

const run = (cmd, args) => new Promise((resolve) => {
  execFile(cmd, args, { timeout: 4000, windowsHide: true }, (err, stdout) => resolve(err ? '' : String(stdout)));
});

/**
 * Ask the operating system what proxy it is configured to use.
 * Best effort, never throws, and ignores anything pointing back at this machine.
 */
async function detectSystemProxy() {
  try {
    if (os.platform() === 'win32') {
      // What the browser uses, which is the per-user Internet Settings key.
      const reg = await run('reg', ['query', 'HKCU\\Software\\Microsoft\\Windows\\CurrentVersion\\Internet Settings', '/v', 'ProxyServer']);
      const m = reg.match(/ProxyServer\s+REG_SZ\s+(\S+)/i);
      if (m) {
        // Can be "host:port" or "http=host:port;https=host:port"
        const value = m[1];
        const pair = value.includes('=')
          ? (value.split(';').find((p) => /^https?=/i.test(p)) || '').split('=')[1]
          : value;
        const parsed = parseUpstream(pair);
        if (parsed) return parsed;
      }
      const winhttp = await run('netsh', ['winhttp', 'show', 'proxy']);
      const w = winhttp.match(/Proxy Server\(s\)\s*:\s*(\S+)/i);
      if (w) {
        const parsed = parseUpstream(w[1].split(';')[0].replace(/^https?=/i, ''));
        if (parsed) return parsed;
      }
    }
  } catch { /* detection is optional */ }

  // Standard environment variables, on every platform.
  for (const key of ['HTTPS_PROXY', 'https_proxy', 'HTTP_PROXY', 'http_proxy']) {
    const parsed = parseUpstream(process.env[key]);
    if (parsed) return parsed;
  }
  return null;
}

/**
 * The upstream proxy is REMEMBERED on disk.
 *
 * This closes the one hole that would otherwise need manual setup. Detection reads the
 * machine's proxy setting — but the moment the browser is pointed at this proxy, that
 * setting says "127.0.0.1", which is us. So the institutional proxy is detectable only
 * BEFORE the switch, and invisible afterwards.
 *
 * Writing it down the first time it is seen fixes that permanently: switch the operating
 * system's proxy on or off as often as you like, and the route out is still known.
 */
function upstreamFile(dir) { return path.join(dir || '.', 'upstream.json'); }

function rememberUpstream(dir, found) {
  try {
    fs.mkdirSync(dir, { recursive: true });
    fs.writeFileSync(upstreamFile(dir), JSON.stringify({ label: found.label, at: new Date().toISOString() }, null, 2));
  } catch { /* best effort */ }
}

function recallUpstream(dir) {
  try {
    const raw = JSON.parse(fs.readFileSync(upstreamFile(dir), 'utf8'));
    return parseUpstream(raw.label);
  } catch {
    return null;
  }
}

function createBrowserProxy({ port = 8080, onObserve = () => {}, upstream = null, onRouteChange = () => {}, stateDir = null } = {}) {
  const observe = (o) => { try { onObserve(o); } catch { /* recording must never break browsing */ } };

  const state = {
    upstream: parseUpstream(upstream),   // may be replaced by detection
    upstreamSource: upstream ? 'configured' : null,
    preferred: null,                     // 'direct' | 'upstream' — the route to try first
    consecutiveDirectFailures: 0,
    directFailures: 0,
    upstreamFailures: 0,
    routed: { direct: 0, upstream: 0 }
  };

  const setPreferred = (mode) => {
    if (state.preferred === mode) return;
    state.preferred = mode;
    try { onRouteChange(mode, state.upstream ? state.upstream.label : null); } catch {}
  };

  /**
   * Record the outcome of an attempt and decide which route to try first next time.
   *
   * A direct success is immediate evidence the network is open, so it wins at once.
   * An upstream success only changes the preference once direct has failed several
   * times in a row — otherwise a single unreachable website would push every later
   * request through the upstream proxy, which would be wrong on an open network.
   */
  const recordOutcome = (mode, ok) => {
    if (mode === 'direct') {
      if (ok) { state.consecutiveDirectFailures = 0; setPreferred('direct'); }
      else { state.consecutiveDirectFailures++; state.directFailures++; }
      return;
    }
    if (ok) {
      if (state.consecutiveDirectFailures >= DIRECT_FAIL_THRESHOLD) setPreferred('upstream');
    } else {
      state.upstreamFailures++;
    }
  };

  /** Which routes to try, in order. */
  const routes = () => {
    const available = state.upstream ? ['direct', 'upstream'] : ['direct'];
    if (state.preferred === 'upstream') return ['upstream', 'direct'].filter((r) => available.includes(r));
    return available;
  };

  // ------------------------------------------------------------- plain HTTP
  const server = http.createServer((req, res) => {
    let target;
    try {
      target = new URL(req.url.startsWith('http') ? req.url : `http://${req.headers.host}${req.url}`);
    } catch {
      res.writeHead(400); return res.end('bad request line');
    }

    const started = Date.now();

    // Buffer the request body so a retry on the other route is possible.
    // Anything large is streamed directly and simply does not get a second attempt.
    const chunks = [];
    let size = 0;
    let tooBig = false;
    req.on('data', (c) => {
      if (tooBig) return;
      size += c.length;
      if (size > 1048576) { tooBig = true; chunks.length = 0; return; }
      chunks.push(c);
    });

    req.on('end', () => {
      const body = tooBig ? null : Buffer.concat(chunks);
      const order = routes();

      const attempt = (i) => {
        const mode = order[i];
        const viaUpstream = mode === 'upstream';
        const options = viaUpstream
          ? {
              host: state.upstream.host, port: state.upstream.port, method: req.method,
              path: target.href,
              headers: { ...req.headers, ...(state.upstream.auth ? { 'proxy-authorization': `Basic ${state.upstream.auth}` } : {}) }
            }
          : {
              host: target.hostname, port: Number(target.port || 80), method: req.method,
              path: target.pathname + target.search, headers: req.headers
            };

        const fwd = http.request(options, (upstreamRes) => {
          // A real response, whatever its status: this route works.
          recordOutcome(mode, true);
          state.routed[mode]++;
          let bytes = 0;
          upstreamRes.on('data', (c) => { bytes += c.length; });
          upstreamRes.on('end', () => observe({
            scheme: 'http', host: target.host, path: target.pathname,
            status: upstreamRes.statusCode, bytes, ms: Date.now() - started, error: null, route: mode
          }));
          if (!res.headersSent) res.writeHead(upstreamRes.statusCode, upstreamRes.headers);
          upstreamRes.pipe(res);
        });

        fwd.on('error', (e) => {
          const code = e.code || e.message;
          recordOutcome(mode, false);

          // Connection-level failure and another route left? Try it.
          if (CONNECTION_ERRORS.has(code) && i + 1 < order.length && body !== null) {
            return attempt(i + 1);
          }
          observe({
            scheme: 'http', host: target.host, path: target.pathname,
            status: null, bytes: 0, ms: Date.now() - started, error: code, route: mode
          });
          if (!res.headersSent) res.writeHead(502, { 'content-type': 'text/plain' });
          res.end(`phoenix-queue proxy could not reach ${target.host}: ${code}`);
        });

        if (body && body.length) fwd.write(body);
        fwd.end();
      };

      if (tooBig) {
        // Streamed, single attempt only.
        const mode = order[0];
        const options = mode === 'upstream'
          ? { host: state.upstream.host, port: state.upstream.port, method: req.method, path: target.href,
              headers: { ...req.headers, ...(state.upstream.auth ? { 'proxy-authorization': `Basic ${state.upstream.auth}` } : {}) } }
          : { host: target.hostname, port: Number(target.port || 80), method: req.method,
              path: target.pathname + target.search, headers: req.headers };
        const fwd = http.request(options, (ur) => {
          if (!res.headersSent) res.writeHead(ur.statusCode, ur.headers);
          ur.pipe(res);
          observe({ scheme: 'http', host: target.host, path: target.pathname, status: ur.statusCode, bytes: -1, ms: Date.now() - started, error: null, route: mode });
        });
        fwd.on('error', (e) => {
          observe({ scheme: 'http', host: target.host, path: target.pathname, status: null, bytes: 0, ms: Date.now() - started, error: e.code || e.message, route: mode });
          if (!res.headersSent) res.writeHead(502);
          res.end('upload could not be forwarded');
        });
        req.pipe(fwd);
        return;
      }

      attempt(0);
    });

    req.on('error', () => { try { res.destroy(); } catch {} });
  });

  // --------------------------------------------------- HTTPS (CONNECT tunnel)
  server.on('connect', (req, clientSocket, head) => {
    const [hostname, portStr] = req.url.split(':');
    const targetPort = Number(portStr || 443);
    const started = Date.now();
    const order = routes();
    let bytes = 0;
    let settled = false;

    const finish = (error, route) => {
      if (settled) return;
      settled = true;
      observe({
        scheme: 'https', host: `${hostname}:${targetPort}`, path: null,
        status: error ? null : 200, bytes, ms: Date.now() - started, error, route
      });
    };

    const wire = (serverSocket, mode) => {
      recordOutcome(mode, true);
      state.routed[mode]++;
      clientSocket.write('HTTP/1.1 200 Connection Established\r\nProxy-Agent: phoenix-queue\r\n\r\n');
      if (head && head.length) serverSocket.write(head);
      serverSocket.on('data', (c) => { bytes += c.length; });
      clientSocket.on('data', (c) => { bytes += c.length; });
      serverSocket.pipe(clientSocket);
      clientSocket.pipe(serverSocket);
      const bye = () => { finish(null, mode); try { serverSocket.destroy(); } catch {} try { clientSocket.destroy(); } catch {} };
      serverSocket.on('close', bye);
      clientSocket.on('close', bye);
      serverSocket.on('error', () => bye());
      clientSocket.on('error', () => bye());
    };

    const attempt = (i) => {
      const mode = order[i];
      const giveUp = (code) => {
        if (i + 1 < order.length) return attempt(i + 1);
        finish(code, mode);
        try { clientSocket.end('HTTP/1.1 502 Bad Gateway\r\n\r\n'); } catch {}
      };

      if (mode === 'upstream') {
        const s = net.connect(state.upstream.port, state.upstream.host, () => {
          s.write(`CONNECT ${hostname}:${targetPort} HTTP/1.1\r\nHost: ${hostname}:${targetPort}\r\n` +
            (state.upstream.auth ? `Proxy-Authorization: Basic ${state.upstream.auth}\r\n` : '') + '\r\n');
        });
        s.once('data', (chunk) => {
          if (/^HTTP\/1\.[01] 200/.test(chunk.toString('utf8', 0, 20))) return wire(s, mode);
          recordOutcome(mode, false);
          s.destroy();
          giveUp('upstream proxy refused CONNECT');
        });
        s.on('error', (e) => { recordOutcome(mode, false); giveUp(e.code || e.message); });
      } else {
        const s = net.connect(targetPort, hostname, () => wire(s, mode));
        s.on('error', (e) => { recordOutcome(mode, false); giveUp(e.code || e.message); });
      }
    };

    attempt(0);
  });

  server.on('clientError', (err, socket) => {
    try { socket.end('HTTP/1.1 400 Bad Request\r\n\r\n'); } catch {}
  });

  return {
    server,
    state,

    /**
     * Work out the way to the outside world, in order of trustworthiness:
     *   1. what was configured explicitly
     *   2. what this machine is currently set to use
     *   3. what was seen on an earlier run and written down
     */
    async discoverUpstream() {
      if (state.upstream && state.upstreamSource === 'configured') return state.upstream;

      const found = await detectSystemProxy();
      if (found) {
        state.upstream = found;
        state.upstreamSource = 'detected from this machine';
        if (stateDir) rememberUpstream(stateDir, found);
        return state.upstream;
      }

      if (!state.upstream && stateDir) {
        const remembered = recallUpstream(stateDir);
        if (remembered) {
          state.upstream = remembered;
          state.upstreamSource = 'remembered from an earlier run';
        }
      }
      return state.upstream;
    },

    /**
     * Re-check periodically. Only ever upgrades: if the machine's setting currently
     * points at this proxy (because the browser has been switched over), detection
     * returns nothing and whatever is already known is kept.
     */
    async refreshUpstream() {
      if (state.upstreamSource === 'configured') return state.upstream;
      const found = await detectSystemProxy();
      if (found && (!state.upstream || found.label !== state.upstream.label)) {
        state.upstream = found;
        state.upstreamSource = 'detected from this machine';
        if (stateDir) rememberUpstream(stateDir, found);
      }
      return state.upstream;
    },

    status() {
      return {
        port,
        upstream: state.upstream ? state.upstream.label : null,
        upstreamSource: state.upstreamSource,
        route: state.preferred || 'direct (not yet switched)',
        consecutiveDirectFailures: state.consecutiveDirectFailures,
        switchAfter: DIRECT_FAIL_THRESHOLD,
        routed: { ...state.routed },
        directFailures: state.directFailures,
        upstreamFailures: state.upstreamFailures
      };
    },

    start() {
      return new Promise((resolve, reject) => {
        server.once('error', reject);
        server.listen(port, () => resolve(port));
      });
    },

    stop() {
      return new Promise((resolve) => server.close(() => resolve()));
    }
  };
}

module.exports = {
  createBrowserProxy, isNoise, parseUpstream, detectSystemProxy,
  rememberUpstream, recallUpstream,
  CONNECTION_ERRORS, DIRECT_FAIL_THRESHOLD
};
