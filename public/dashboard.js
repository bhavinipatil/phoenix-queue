'use strict';
/**
 * dashboard.js — operator view.
 *
 * Updates arrive over Server-Sent Events: the server pushes a frame whenever
 * something changes, so this page does not poll on a timer.
 */

const $ = (id) => document.getElementById(id);
const esc = (s) => String(s ?? '').replace(/[&<>"]/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]));
const st = (v) => `<span class="st ${esc(v)}">${esc(String(v).replace(/_/g, ' '))}</span>`;

let lastIncidentId = null;
let faultOn = false;
let proxyOn = false;
let proxyPort = 8080;

// ----------------------------------------------------------------- live stream
function connect() {
  const es = new EventSource('/api/stream');
  es.addEventListener('hello', () => { $('conn').className = 'conn on'; $('conn').textContent = 'live — pushed over Server-Sent Events, not polled'; });
  es.addEventListener('update', (e) => { try { render(JSON.parse(e.data)); } catch (err) { console.error(err); } });
  es.onerror = () => {
    $('conn').className = 'conn off';
    $('conn').textContent = 'disconnected — retrying';
  };
}

// --------------------------------------------------------------------- actions
document.querySelectorAll('button[data-post]').forEach((b) => {
  b.addEventListener('click', async () => {
    b.disabled = true;
    try {
      await fetch(b.dataset.post, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: b.dataset.body || '{}'
      });
    } finally { setTimeout(() => { b.disabled = false; }, 300); }
  });
});

$('faultBtn').addEventListener('click', async () => {
  const next = !faultOn;
  await fetch('/api/fault', {
    method: 'POST', headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ on: next })
  });
});

/** Submit any URL the operator types, as a real fetch_url job. */
async function submitUrl() {
  const input = $('urlInput');
  const hint = $('urlHint');
  let url = input.value.trim();
  if (!url) { input.focus(); return; }
  if (!/^https?:\/\//i.test(url)) url = 'https://' + url;   // be forgiving

  try {
    const res = await fetch('/api/jobs', {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ type: 'fetch_url', payload: { url, timeoutMs: 8000 }, priority: 5 })
    });
    const body = await res.json();
    if (res.ok) {
      hint.innerHTML = `Queued job <b>#${body.id}</b> for <b>${esc(url)}</b> — watch the job stream.`;
      input.value = '';
    } else {
      hint.innerHTML = `Rejected before it became a job: <b>${esc(body.error || res.status)}</b>. That is the schema check refusing bad input up front.`;
    }
  } catch (e) {
    hint.innerHTML = `Could not reach the queue: ${esc(e.message)}`;
  }
}

$('urlGo').addEventListener('click', submitUrl);
$('urlInput').addEventListener('keydown', (e) => { if (e.key === 'Enter') submitUrl(); });

async function requeue(id) {
  await fetch(`/api/requeue/${id}`, { method: 'POST' });
}
window.requeue = requeue;

// ---------------------------------------------------------------------- render
function render({ stats, jobs }) {
  const m = stats.machine;

  // header chips
  const a = stats.audit;
  const auditOk = a.duplicateCompletions === 0;
  $('machine').innerHTML = [
    `<span class="chip">cores <b>${m.cores}</b></span>`,
    `<span class="chip">worker threads <b>${m.workerThreads}</b></span>`,
    `<span class="chip">i/o per thread <b>${m.ioConcurrencyPerThread}</b></span>`,
    `<span class="chip">visibility timeout <b>${m.visibilityTimeoutMs}ms</b></span>`,
    `<span class="chip ${auditOk ? 'good' : 'bad'}">duplicate executions <b>${a.duplicateCompletions}</b></span>`,
    `<span class="chip">${esc(m.platform)}</span>`
  ].join('');
  $('poolNote').textContent = m.poolRule;
  $('llmNote').textContent = `report agent: ${stats.llm.provider}`;

  // fault button state
  faultOn = !!stats.faultInjected;
  const fb = $('faultBtn');
  fb.textContent = faultOn ? 'Remove code fault' : 'Inject code fault';
  fb.className = faultOn ? 'p' : 'warn';

  // threads
  $('threads').innerHTML = stats.workers.map((w) => {
    const busyPct = Math.min(100, (w.holding / Math.max(1, m.ioConcurrencyPerThread)) * 100);
    return `<div class="thread ${w.alive ? '' : 'dead'}">
      <div class="id">worker ${w.workerId}</div>
      <div class="os">OS thread ${w.threadId ?? '—'}${w.alive ? '' : ' · dead'}</div>
      <div class="kv"><span>claimed</span><b>${w.won}</b></div>
      <div class="kv"><span>lost race</span><b>${w.lost}</b></div>
      <div class="kv"><span>done</span><b>${w.done}</b></div>
      <div class="kv"><span>failed</span><b>${w.failed}</b></div>
      <div class="busy"><i style="width:${busyPct}%"></i></div>
    </div>`;
  }).join('');

  $('queueLegend').innerHTML = stats.queues.map((q) =>
    `<div><b style="color:var(--text)">${esc(q.queue)}</b> queue — waiting ${q.pending}, running ${q.processing}, done ${q.done}, failed ${q.failed}</div>`
  ).join('');

  // audit
  $('audit').innerHTML = `
    <table>
      <tr><th>metric</th><th>value</th><th>meaning</th></tr>
      <tr><td>atomic claim attempts</td><td class="mono">${a.claimAttempts}</td><td style="color:var(--dim)">compare-and-swap calls made by all threads</td></tr>
      <tr><td>claims won</td><td class="mono">${a.claimsWon}</td><td style="color:var(--dim)">the thread got the job</td></tr>
      <tr><td>races lost to a peer thread</td><td class="mono">${a.claimsLostToPeer}</td><td style="color:var(--dim)">two threads went for the same job; the CAS let only one through</td></tr>
      <tr><td>jobs completed</td><td class="mono">${a.jobsCompleted}</td><td style="color:var(--dim)">distinct jobs that finished</td></tr>
      <tr><td>completion reports</td><td class="mono">${a.totalCompletionReports}</td><td style="color:var(--dim)">equal to the line above if nothing ran twice</td></tr>
      <tr><td><b>duplicate executions</b></td><td class="mono" style="color:${auditOk ? 'var(--ok)' : 'var(--bad)'}"><b>${a.duplicateCompletions}</b></td><td style="color:${auditOk ? 'var(--ok)' : 'var(--bad)'}">${esc(a.verdict)}</td></tr>
    </table>
    <div class="legend">Counts reset with the job list. Run <span class="mono">npm run bench -- --sweep</span> for the full contention test, where every thread deliberately races for the same slot.</div>`;

  // ---- your machine -------------------------------------------------------
  renderSystem(stats.system, stats.machine);

  // ---- live browsing ------------------------------------------------------
  renderBrowsing(stats.browsing || [], stats.proxy || {});

  // job stream
  $('jobs').innerHTML = jobs.length ? jobs.map(renderJob).join('') : '<div class="empty">No jobs yet. Scheduled system jobs appear on their own; use the buttons above to submit network jobs.</div>';

  // learned policy
  const p = stats.policy;
  $('policy').innerHTML = p.rows.length ? `
    <table>
      <tr><th>error @ target</th><th>seen</th><th>done</th><th>recovered</th><th>rate</th><th>typical</th><th>policy now</th></tr>
      ${p.rows.map((r) => `<tr>
        <td class="mono">${esc(r.key)}${r.learnedClass ? ' ' + st('learned') : ''}</td>
        <td class="mono">${r.seen}</td>
        <td class="mono">${r.resolved ?? 0}</td>
        <td class="mono">${r.recovered}</td>
        <td class="mono">${r.recoveryRate ?? '—'}</td>
        <td class="mono">${r.avgRecoveryMs ? r.avgRecoveryMs + 'ms' : '—'}</td>
        <td style="color:${/not recoverable/.test(r.effect) ? 'var(--bad)' : /4x/.test(r.effect) ? 'var(--ok)' : 'var(--dim)'}">${esc(r.effect)}</td>
      </tr>`).join('')}
    </table>
    <div class="legend"><b>seen</b> is failure episodes started, <b>done</b> is how many have finished (recovered or finally given up), and the rate is computed over <b>done</b> only — an episode still being retried has no outcome yet, so counting it would make the engine conclude nothing ever recovers. A row needs <b>${p.minSamples}</b> finished outcomes before it overrides the default, and recent ones weigh more (moving average, α=${p.emaAlpha}).</div>`
    : '<div class="empty">Nothing learned yet — no failures observed. Click “Unreachable target” a few times and watch a row appear, then change its own policy once it has 5 samples.</div>';

  // breaker
  const b = stats.breaker;
  $('breaker').innerHTML = `
    <table>
      <tr><th>job type</th><th>state</th><th>consecutive failures</th></tr>
      ${b.types.map((t) => `<tr><td class="mono">${esc(t.type)}</td><td>${st(t.state)}</td><td class="mono">${t.consecutiveFailures}</td></tr>`).join('')}
    </table>
    <div class="legend">Opens after ${b.failureThreshold} consecutive failures (sooner for a systemic fault), waits ${Math.round(b.cooldownMs / 1000)}s, then lets exactly one probe job through. If the probe passes, the job type resumes by itself.</div>
    ${b.history.length ? `<div class="log" style="max-height:140px;margin-top:10px">${b.history.map((h) =>
      `<div><span class="k breaker">${esc(h.type)}</span><span class="m">${esc(h.from)} → ${esc(h.to)} · ${esc(h.note)}</span></div>`).join('')}</div>` : ''}`;

  // incidents
  const incs = stats.incidents;
  if (incs.length && incs[0].id !== lastIncidentId) lastIncidentId = incs[0].id;
  $('incidents').innerHTML = incs.length ? incs.map((i, idx) => `
    <div class="incident ${idx === 0 ? 'flash' : ''}">
      <div class="top">
        <div><b>Incident #${i.id}</b> <span style="color:var(--faint)">job #${i.jobId} · ${esc(i.jobType)} · ${esc(i.queue)} queue</span></div>
        <div>${st(i.classification)} <span class="chain arrow">→</span> <span class="mono" style="color:var(--dim)">${esc(i.action)}</span> ${st(i.reportSource)}</div>
      </div>
      <div class="err">${esc(i.rawError?.name || 'Error')}${i.rawError?.code ? ' · code=' + esc(i.rawError.code) : ''}${i.rawError?.status ? ' · status=' + esc(i.rawError.status) : ''}
${esc(i.rawError?.message || '')}${i.rawError?.stackTop ? '\n' + esc(i.rawError.stackTop) : ''}</div>
      <div class="rep" style="margin-top:9px">${esc(i.report)}</div>
      <div class="meta">triage: ${esc(i.triageReason)}${i.triageLearned ? ' [learned]' : ''}</div>
      <div class="meta">policy: ${esc(i.policySource)} — ${esc(i.policyWhy)}</div>
      ${i.reportModel ? `<div class="meta">report written by ${esc(i.reportModel)}</div>` : ''}
      <div style="margin-top:9px"><button class="ghost" onclick="requeue(${i.jobId})">Requeue this job</button></div>
    </div>`).join('')
    : '<div class="empty">No incidents yet. The three agents run when a job fails terminally — try “Inject code fault” or “Bad data”.</div>';

  // log
  $('log').innerHTML = stats.events.map((e) =>
    `<div><span class="k ${esc(e.kind)}">${esc(e.kind)}</span><span class="m">${esc(e.message)}</span></div>`).join('');
}

/**
 * A job in one readable line.
 *
 * The raw JSON is still there, behind a toggle — an interviewer who wants the evidence
 * can open it, but nobody has to read it to follow what is happening.
 */
function jobSummary(j) {
  const r = j.result;
  if (!r) return null;
  switch (j.type) {
    case 'collect_metrics':
      return `CPU ${r.cpuBusyPct}% · memory ${r.memUsedPct}% of ${(r.memTotalMb / 1024).toFixed(1)} GB · ${r.cores} cores`;
    case 'process_scan': {
      const top = (r.top || []).slice(0, 2)
        .map((t) => `${t.name} ${t.memKb ? Math.round(t.memKb / 1024) + ' MB' : (t.cpuPct ?? 0) + '% cpu'}`)
        .join(', ');
      return `${r.processCount} processes running · heaviest: ${top}`;
    }
    case 'disk_check':
      return `${r.path} is ${r.usedPct}% full · ${(r.freeMb / 1024).toFixed(1)} GB free`;
    case 'check_link':
      return r.servedPage === false
        ? `${r.host} answered ${r.status} — reachable, but nothing at its root · ${r.latencyMs}ms`
        : `${r.host} is up · HTTP ${r.status} in ${r.latencyMs}ms${r.server ? ' · ' + r.server : ''}`;
    case 'fetch_url':
      return `${r.host} · ${r.title ? '"' + r.title + '"' : 'no title'} · ${(r.bytes / 1024).toFixed(1)} KB in ${r.elapsedMs}ms`;
    case 'alert':
      return `${r.metric} hit ${r.value} (limit ${r.threshold}) · ${r.severity}`;
    default:
      return null;
  }
}

function jobTarget(j) {
  if (j.payload && j.payload.url) {
    try { return new URL(j.payload.url).host; } catch { return j.payload.url; }
  }
  return null;
}

function renderJob(j) {
  const lastErr = j.errors && j.errors.length ? j.errors[j.errors.length - 1] : null;
  const summary = jobSummary(j);
  const target = jobTarget(j);
  const showChain = lastErr && j.verdict;

  return `<div style="padding:9px 0;border-bottom:1px solid #1a2334">
    <div style="display:flex;gap:9px;align-items:center;flex-wrap:wrap">
      <span class="mono" style="color:var(--faint)">#${j.id}</span>
      <b style="font-size:12.5px">${esc(j.type)}</b>
      ${target ? `<span class="mono" style="color:var(--dim)">${esc(target)}</span>` : ''}
      ${st(j.status)}
      ${j.attempts > 1 ? `<span class="mono" style="color:var(--warn)">attempt ${j.attempts}</span>` : ''}
      ${j.threadId ? `<span class="mono" style="color:var(--accent)">thread ${j.threadId}</span>` : ''}
      ${j.elapsedMs != null ? `<span class="mono" style="color:var(--faint)">${j.elapsedMs}ms</span>` : ''}
      ${j.duplicateOf != null ? `<span class="mono" style="color:var(--faint)">duplicate of #${j.duplicateOf}</span>` : ''}
    </div>
    ${summary ? `<div style="color:#8fd9b4;margin-top:4px;font-size:12px">${esc(summary)}</div>` : ''}
    ${lastErr ? `<div class="err">${esc(lastErr.name)}${lastErr.code ? ' · code=' + esc(lastErr.code) : ''}${lastErr.status ? ' · status=' + esc(lastErr.status) : ''}
${esc(lastErr.message)}</div>` : ''}
    ${showChain ? `<div class="chain">
        <span>raw error</span><span class="arrow">→</span>
        ${st(j.verdict.classification)}<span class="arrow">→</span>
        <span class="mono">${esc(j.decision ? j.decision.action : '')}</span>
        ${j.decision ? st(j.decision.policySource) : ''}
      </div>
      <div class="why">${esc(j.verdict.reason)}</div>` : ''}
    ${j.result || (j.payload && Object.keys(j.payload).length) ? `<details class="raw"><summary>raw data</summary><div class="mono">${esc(JSON.stringify({ payload: j.payload, result: j.result }))}</div></details>` : ''}
    ${j.status === 'dead_letter' || j.status === 'quarantined' ? `<div style="margin-top:6px"><button class="ghost" onclick="requeue(${j.id})">Requeue</button></div>` : ''}
  </div>`;
}

// ---------------------------------------------------------- machine readings
const bar = (pct, good) => {
  const p = Math.max(0, Math.min(100, Number(pct) || 0));
  const color = p > 90 ? 'var(--bad)' : p > 75 ? 'var(--warn)' : (good || 'var(--ok)');
  return `<div class="meter"><i style="width:${p}%;background:${color}"></i></div>`;
};

function renderSystem(sys, machine) {
  if (!sys || !sys.at) {
    $('system').innerHTML = '<div class="empty">Waiting for the first scheduled system job. These run every 10–30 seconds and read this machine directly.</div>';
    $('sysAge').textContent = 'no readings yet';
    return;
  }
  const age = Math.round((Date.now() - sys.at) / 1000);
  $('sysAge').textContent = `updated ${age}s ago`;

  const m = sys.metrics, d = sys.disk, p = sys.processes;
  const out = [];

  if (m) {
    out.push(`<div class="stat"><span>CPU busy</span><b>${m.cpuBusyPct}%</b></div>${bar(m.cpuBusyPct)}`);
    out.push(`<div class="stat"><span>Memory used</span><b>${m.memUsedPct}% <span style="color:var(--faint);font-size:11px">of ${(m.memTotalMb / 1024).toFixed(1)} GB</span></b></div>${bar(m.memUsedPct)}`);
  }
  if (d && d.usedPct != null) {
    out.push(`<div class="stat"><span>Disk used</span><b>${d.usedPct}% <span style="color:var(--faint);font-size:11px">${(d.freeMb / 1024).toFixed(1)} GB free</span></b></div>${bar(d.usedPct)}`);
  }
  if (m) {
    out.push(`<div class="legend">${esc(m.cpuModel)} · ${m.cores} cores · up ${m.uptimeHours}h · load ${m.loadAvg1m}</div>`);
  }
  if (p && p.top) {
    out.push(`<div style="margin-top:12px;color:var(--faint);font-size:11px;text-transform:uppercase;letter-spacing:.5px">Top processes · ${p.processCount} running</div>`);
    out.push(p.top.map((r) => `<div class="proc">
        <span class="n">${esc(r.name)}</span>
        <span class="v">${r.cpuPct != null ? r.cpuPct + '% cpu' : r.memKb != null ? Math.round(r.memKb / 1024) + ' MB' : ''}</span>
      </div>`).join(''));
  }
  if (machine && machine.platform && machine.platform.startsWith('linux') && p && p.processCount < 15) {
    out.push(`<div class="legend" style="color:var(--warn)">Only ${p.processCount} processes visible — this is running inside a container, which can only see its own processes. Run it with <span class="mono">npm start</span> to read the host machine.</div>`);
  }
  $('system').innerHTML = out.join('');
}

// --------------------------------------------------------------- browsing feed
//
// Grouped by site, not one row per request. Opening a single page fires dozens of
// requests at CDNs, trackers and video servers; listing each one is unreadable and
// buries the sites you actually chose to visit.
const BACKGROUND_HOST = [
  /^rr\d+---/i, /googlevideo\.com$/i, /ctfassets\.net$/i, /splunkcloud\.com$/i,
  /mktoresp\.com$/i, /pdscrb\.com$/i, /cloudfront\.net$/i, /akamai/i, /fastly/i,
  /edgekey|edgesuite/i, /^cdn[.-]/i, /\.cdn\./i, /^(analytics|telemetry|metrics|logs?)\./i,
  /^http-inputs-/i, /msftconnecttest|msftncsi/i, /^wcs\./i, /^bat\./i, /^verifi\./i
];
const isBackground = (host) => BACKGROUND_HOST.some((re) => re.test(String(host).split(':')[0]));

function groupBrowsing(feed) {
  const byHost = new Map();
  for (const b of feed) {
    const host = String(b.host || '').split(':')[0];
    if (!host) continue;
    const g = byHost.get(host) || { host, requests: 0, bytes: 0, lastMs: 0, jobId: null, error: null, scheme: b.scheme, at: 0 };
    g.requests++;
    if (b.bytes > 0) g.bytes += b.bytes;
    g.lastMs = b.ms || g.lastMs;
    if (b.jobId != null && g.jobId == null) g.jobId = b.jobId;
    if (b.error) g.error = b.error;
    if (b.at > g.at) g.at = b.at;
    byHost.set(host, g);
  }
  return [...byHost.values()].sort((a, b) => b.at - a.at);
}

function browseRow(g, dim) {
  return `<div class="browse"${dim ? ' style="opacity:.55"' : ''}>
      <span class="tag ${g.scheme}">${g.scheme}</span>
      <span class="h">${esc(g.host)}</span>
      ${g.requests > 1 ? `<span class="mono" style="color:var(--faint)">${g.requests}&times;</span>` : ''}
      ${g.error ? `<span class="st dead_letter">${esc(g.error)}</span>`
                : `<span class="mono" style="color:var(--faint)">${g.bytes > 0 ? (g.bytes / 1024).toFixed(0) + ' KB' : ''}</span>`}
      ${g.jobId != null ? `<span class="st learned">job #${g.jobId}</span>` : ''}
    </div>`;
}

function renderBrowsing(feed, proxy) {
  proxyPort = proxy.port || 8080;
  const running = !!proxy.running;

  $('proxyNote').textContent = running
    ? (proxy.upstream
        ? `127.0.0.1:${proxyPort} · route ${esc(proxy.route)} · fallback ${esc(proxy.upstream)}`
        : `127.0.0.1:${proxyPort} · direct`)
    : 'not running';

  if (!running) {
    $('browsing').innerHTML = `<div class="setup">
      The browser proxy is not running — port <code>${proxyPort}</code> may already be in use.
      Check the engine log below.
    </div>`;
    return;
  }

  const setup = `<div class="setup">
      <b>To capture your browsing:</b> Windows <b>Settings → Network &amp; Internet → Proxy</b>,
      turn on <b>Manual proxy setup</b>, address <code>127.0.0.1</code> port <code>${proxyPort}</code>,
      and put <code>localhost;127.0.0.1</code> in the bypass box. Turn it off there when you are done.
      ${proxy.upstream ? `<br><br>Your network's proxy (<code>${esc(proxy.upstream)}</code>) was found
      and is used automatically when a direct connection fails, so this works on campus wifi
      and on a hotspot without changing anything.` : ''}
    </div>`;

  if (!feed.length) { $('browsing').innerHTML = setup; return; }

  const groups = groupBrowsing(feed);
  const sites = groups.filter((g) => !isBackground(g.host));
  const background = groups.filter((g) => isBackground(g.host));
  const bgRequests = background.reduce((n, g) => n + g.requests, 0);

  $('browsing').innerHTML =
    (sites.length
      ? `<div style="color:var(--faint);font-size:11px;text-transform:uppercase;letter-spacing:.5px;margin-bottom:6px">Sites you visited</div>` +
        sites.map((g) => browseRow(g, false)).join('')
      : '<div class="empty">No sites yet — open something in your browser.</div>') +
    (background.length
      ? `<details class="raw" style="margin-top:10px"><summary>${background.length} background hosts, ${bgRequests} requests (CDNs, trackers, video servers)</summary>` +
        background.map((g) => browseRow(g, true)).join('') + '</details>'
      : '') +
    `<div class="legend">Grouped by site. One page load fires dozens of requests at content networks and trackers, so those are collapsed above. Each new site queues one real availability check (at most one per 30 seconds). For <b>https</b> only the hostname is visible — the page itself is encrypted between your browser and the site.</div>`;
}

// Open the live stream last, once every renderer above is defined.
connect();
