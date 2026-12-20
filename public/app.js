'use strict';
/* The judge's page. No framework, no build step: plain DOM + Server-Sent Events. */

const $ = (sel) => document.querySelector(sel);
const TOKEN = (document.querySelector('meta[name="operator-token"]') || {}).content || '';

const state = {
  problems: [],
  languages: [],
  current: null,          // selected problem id
  submissions: [],
  stats: null,
  faultOn: false
};

// ------------------------------------------------------------------ helpers

function esc(s) {
  return String(s ?? '').replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
}

async function api(path, opts = {}) {
  const headers = { 'content-type': 'application/json' };
  if (TOKEN) headers['x-operator-token'] = TOKEN;
  const res = await fetch(path, { ...opts, headers: { ...headers, ...(opts.headers || {}) } });
  let body = null;
  try { body = await res.json(); } catch { /* empty body */ }
  return { ok: res.ok, status: res.status, body, retryAfter: res.headers.get('retry-after') };
}

/** A tiny, safe Markdown subset for problem statements: escape first, then format. */
function markdown(md) {
  const blocks = [];
  let text = esc(md).replace(/```([\s\S]*?)```/g, (_, code) => {
    blocks.push(`<pre><code>${code.replace(/^\n/, '')}</code></pre>`);
    return `\u0000${blocks.length - 1}\u0000`;
  });
  text = text
    .replace(/^### (.*)$/gm, '<h3>$1</h3>')
    .replace(/^## (.*)$/gm, '<h2>$1</h2>')
    .replace(/^# (.*)$/gm, '<h1>$1</h1>')
    .replace(/\*\*(.+?)\*\*/g, '<strong>$1</strong>')
    .replace(/(^|[^*])\*([^*\n]+)\*/g, '$1<em>$2</em>')
    .replace(/`([^`\n]+)`/g, '<code>$1</code>');
  text = text.split(/\n{2,}/).map((p) => (/^\s*(<h\d|\u0000)/.test(p) ? p : `<p>${p.replace(/\n/g, ' ')}</p>`)).join('\n');
  return text.replace(/\u0000(\d+)\u0000/g, (_, i) => blocks[Number(i)]);
}

const VERDICT_LABEL = { AC: 'Accepted', WA: 'Wrong Answer', TLE: 'Time Limit', MLE: 'Memory Limit', OLE: 'Output Limit', RE: 'Runtime Error', CE: 'Compile Error' };
const WAIT_LABEL = { queued: 'In queue', judging: 'Judging…', retrying: 'Retrying…', paused: 'Paused (breaker)' };

function verdictChip(s) {
  if (s.status === 'judged' && s.verdict) return `<span class="v ${s.verdict}" title="${esc(VERDICT_LABEL[s.verdict] || '')}">${s.verdict}</span>`;
  if (s.status === 'system_error') return '<span class="v sys" title="The system could not judge it — not your fault">System error</span>';
  return `<span class="v wait">${esc(WAIT_LABEL[s.status] || s.status)}</span>`;
}

function copyCell(s) {
  if (s.simulated) return '<span class="muted">— (simulated)</span>';
  if (s.copyFlagged) return '<span class="flag">⚑ possible copy</span>';
  if (s.copyStatus === 'checked') return '<span class="muted">clear</span>';
  if (s.copyStatus === 'queued') return '<span class="muted">checking…</span>';
  return '<span class="muted">—</span>';
}

function ago(iso) {
  if (!iso) return '';
  const s = Math.max(0, Math.round((Date.now() - new Date(iso).getTime()) / 1000));
  if (s < 60) return `${s}s ago`;
  if (s < 3600) return `${Math.floor(s / 60)}m ago`;
  return new Date(iso).toLocaleTimeString();
}

const langName = (id) => (state.languages.find((l) => l.id === id) || { name: id }).name;

// ------------------------------------------------------------------ tabs

document.querySelectorAll('.tab').forEach((b) => b.addEventListener('click', () => {
  document.querySelectorAll('.tab').forEach((x) => x.classList.toggle('active', x === b));
  document.querySelectorAll('.view').forEach((v) => v.classList.toggle('active', v.id === `tab-${b.dataset.tab}`));
}));

// ------------------------------------------------------------------ problems

function renderProblemList() {
  $('#problemList').innerHTML = state.problems.map((p) => `
    <button class="problem-item ${p.id === state.current ? 'active' : ''}" data-id="${esc(p.id)}">
      <div class="t">${esc(p.title)}${p.difficulty ? `<span class="diff ${esc(p.difficulty)}">${esc(p.difficulty)}</span>` : ''}</div>
      <div class="m">${p.tests} hidden tests · ${p.timeLimitMs} ms</div>
    </button>`).join('');
  document.querySelectorAll('.problem-item').forEach((b) => b.addEventListener('click', () => openProblem(b.dataset.id)));
}

const STARTERS = {
  cpp: '#include <bits/stdc++.h>\nusing namespace std;\n\nint main() {\n    ios::sync_with_stdio(false);\n    cin.tie(nullptr);\n\n    return 0;\n}\n',
  java: 'import java.io.*;\nimport java.util.*;\n\npublic class Main {\n    public static void main(String[] args) throws IOException {\n        BufferedReader in = new BufferedReader(new InputStreamReader(System.in));\n\n    }\n}\n',
  python: 'import sys\n\ndef main():\n    data = sys.stdin.read().split()\n\nmain()\n'
};

async function openProblem(id) {
  state.current = id;
  renderProblemList();
  if ($('#rushProblem').options.length) $('#rushProblem').value = id;   // rush the problem you are looking at
  const r = await api(`/api/problems/${encodeURIComponent(id)}`);
  if (!r.ok) { $('#statement').innerHTML = '<p class="muted">Could not load the problem.</p>'; return; }
  const p = r.body;
  const factors = state.languages.map((l) => `${esc(l.name)} ${p.timeLimitMs * l.timeFactor} ms`).join(' · ');
  $('#statement').innerHTML = `<div class="limits">Time limit: ${factors} — Memory: ${p.memoryLimitMb} MB — ${p.tests} hidden tests</div>${markdown(p.statement)}`;
  $('#editor').hidden = false;
  const draft = localStorage.getItem(`draft:${id}:${$('#language').value}`);
  $('#code').value = draft || STARTERS[$('#language').value] || '';
  $('#submitMsg').textContent = '';
  renderMySubs();
}

function renderLanguages() {
  const sel = $('#language');
  const saved = localStorage.getItem('language');
  sel.innerHTML = state.languages.map((l) => `<option value="${esc(l.id)}" ${l.available ? '' : 'disabled'}>${esc(l.name)}${l.available ? '' : ' (not installed)'}</option>`).join('');
  const firstOk = state.languages.find((l) => l.available);
  sel.value = saved && state.languages.some((l) => l.id === saved && l.available) ? saved : (firstOk ? firstOk.id : '');
  updateLangNote();
}

function updateLangNote() {
  const l = state.languages.find((x) => x.id === $('#language').value);
  $('#langNote').textContent = l ? `${l.version || ''}${l.id === 'java' ? ' — the class must be named Main' : ''}` : '';
}

$('#language').addEventListener('change', () => {
  localStorage.setItem('language', $('#language').value);
  updateLangNote();
  if (state.current) {
    const draft = localStorage.getItem(`draft:${state.current}:${$('#language').value}`);
    $('#code').value = draft || STARTERS[$('#language').value] || '';
  }
});

$('#author').value = localStorage.getItem('author') || '';
$('#author').addEventListener('input', () => localStorage.setItem('author', $('#author').value.trim()));

$('#code').addEventListener('input', () => {
  if (state.current) localStorage.setItem(`draft:${state.current}:${$('#language').value}`, $('#code').value);
});
// Tab inserts four spaces instead of leaving the editor.
$('#code').addEventListener('keydown', (e) => {
  if (e.key !== 'Tab') return;
  e.preventDefault();
  const t = e.target;
  const s = t.selectionStart;
  t.value = t.value.slice(0, s) + '    ' + t.value.slice(t.selectionEnd);
  t.selectionStart = t.selectionEnd = s + 4;
});

$('#submitBtn').addEventListener('click', async () => {
  const author = $('#author').value.trim();
  if (!author) { $('#submitMsg').textContent = 'Please enter your name first.'; $('#author').focus(); return; }
  $('#submitBtn').disabled = true;
  const r = await api('/api/submissions', {
    method: 'POST',
    body: JSON.stringify({ problem: state.current, language: $('#language').value, code: $('#code').value, author })
  });
  $('#submitBtn').disabled = false;
  if (r.status === 202) { state.lastSubmitted = r.body.id; $('#submitMsg').textContent = `Submitted as #${r.body.id} — in the queue.`; }
  else if (r.status === 429) $('#submitMsg').textContent = `The judge is busy — please retry in ${r.retryAfter || r.body?.retryAfterSeconds || 'a few'} s. Your code is still in the editor.`;
  else $('#submitMsg').textContent = `Not submitted: ${r.body?.error || r.status}`;
  refreshSubmissions();
});

function renderMySubs() {
  const last = state.submissions.find((s) => s.id === state.lastSubmitted);
  if (last && last.status === 'judged' && last.verdict) {
    $('#submitMsg').textContent = `Submission #${last.id}: ${VERDICT_LABEL[last.verdict] || last.verdict}.`;
  } else if (last && last.status === 'system_error') {
    $('#submitMsg').textContent = `Submission #${last.id} could not be judged (system error — not your code).`;
  }
  const author = $('#author').value.trim();
  const mine = state.submissions.filter((s) => s.problem === state.current && (!author || s.author === author)).slice(0, 8);
  $('#mySubs tbody').innerHTML = mine.length
    ? mine.map((s) => `<tr class="click" data-id="${s.id}"><td>#${s.id}</td><td>${esc(langName(s.language))}</td><td>${verdictChip(s)}</td><td>${s.passed ?? ''}${s.total ? `/${s.total}` : ''}</td><td>${s.timeMs != null && s.status === 'judged' ? `${s.timeMs} ms` : ''}</td><td class="muted">${ago(s.submittedAt)}</td></tr>`).join('')
    : '<tr><td class="muted">No submissions yet.</td></tr>';
  bindRows('#mySubs');
}

// ------------------------------------------------------------------ submissions

function renderAllSubs() {
  $('#allSubs tbody').innerHTML = state.submissions.map((s) => `
    <tr class="click" data-id="${s.id}">
      <td>#${s.id}</td><td class="muted">${ago(s.submittedAt)}</td><td>${esc(s.author)}${s.simulated ? ' <span class="muted small">(simulated)</span>' : ''}</td>
      <td>${esc(s.problem)}</td><td>${esc(langName(s.language))}</td><td>${verdictChip(s)}</td>
      <td>${s.passed ?? ''}${s.total ? `/${s.total}` : ''}</td><td>${s.timeMs != null && s.status === 'judged' ? `${s.timeMs} ms` : ''}</td>
      <td>${copyCell(s)}</td>
    </tr>`).join('') || '<tr><td class="muted" colspan="9">No submissions yet.</td></tr>';
  bindRows('#allSubs');
}

function bindRows(table) {
  document.querySelectorAll(`${table} tr.click`).forEach((tr) => tr.addEventListener('click', () => showDetail(Number(tr.dataset.id))));
}

async function showDetail(id) {
  const r = await api(`/api/submissions/${id}`);
  if (!r.ok) return;
  const s = r.body;
  const res = s.result;
  const cc = s.copyCheck;
  let verdictHtml;
  if (s.status === 'judged' && res) {
    verdictHtml = `<p>${verdictChip({ status: 'judged', verdict: res.verdict })} <strong>${esc(res.verdictName)}</strong>
      — passed ${res.passed} of ${res.total} tests${res.failedTest ? `, failed on test ${res.failedTest}` : ''}${res.timeMs != null ? ` · slowest test ${res.timeMs} ms` : ''}${res.compileMs ? ` · compiled in ${res.compileMs} ms` : ''}${s.attempts > 1 ? ` · judged on attempt ${s.attempts} (the system retried after a failure of its own)` : ''}</p>
      ${res.detail ? `<pre>${esc(res.detail)}</pre>` : ''}`;
  } else if (s.status === 'system_error') {
    verdictHtml = `<p>${verdictChip(s)} The judge itself failed ${s.systemError ? `(${esc(s.systemError.reason)})` : ''}. This is not a verdict on your code.</p>`;
  } else {
    verdictHtml = `<p>${verdictChip(s)}</p>`;
  }
  let copyHtml = '<p class="muted">Not checked.</p>';
  if (cc && cc.status === 'checked') {
    copyHtml = cc.best
      ? `<p>${cc.flagged ? '<span class="flag">⚑ Looks similar to another student\'s submission.</span>' : 'No likely copy found.'} Compared with ${cc.compared} submission(s) by other people.</p>
         <table class="grid compact"><thead><tr><th>Match</th><th>Author</th><th>Copy probability</th><th>Fingerprint overlap</th><th>Same names</th><th>Common subsequence</th></tr></thead><tbody>
         ${cc.matches.map((m) => `<tr><td>#${m.id}</td><td>${esc(m.author)}</td><td>${(m.probability * 100).toFixed(0)}%${m.flagged ? ' <span class="flag">⚑</span>' : ''}</td><td>${(m.features.winnowContainment * 100).toFixed(0)}%</td><td>${(m.features.rawJaccard * 100).toFixed(0)}%</td><td>${(m.features.lcsRatio * 100).toFixed(0)}%</td></tr>`).join('')}
         </tbody></table><p class="muted small">A flag is a reason for a person to look, not proof of copying.</p>`
      : `<p>No other submissions to compare with yet.</p>`;
  } else if (cc) {
    copyHtml = `<p class="muted">Copy check: ${esc(cc.status)}${cc.reason ? ` — ${esc(cc.reason)}` : ''}</p>`;
  }
  $('#detailBody').innerHTML = `
    <h2>Submission #${s.id} — ${esc(s.problem)} · ${esc(langName(s.language))} · ${esc(s.author)}</h2>
    <p class="muted small">Submitted ${new Date(s.submittedAt).toLocaleString()}</p>
    ${verdictHtml}
    <h3>Copy check</h3>${copyHtml}
    <h3>Code</h3><pre class="mono">${esc(s.code || '(not available)')}</pre>`;
  $('#detail').showModal();
}

// ------------------------------------------------------------------ system

function kv(obj) {
  return `<dl class="kv">${Object.entries(obj).map(([k, v]) => `<dt>${esc(k)}</dt><dd>${v}</dd>`).join('')}</dl>`;
}

function renderSystem() {
  const st = state.stats;
  if (!st) return;
  const a = st.audit;
  $('#audit').innerHTML = kv({
    'Jobs completed': a.jobsCompleted,
    'Atomic claims won': a.claimsWon,
    'Lost a race to another thread': a.claimsLostToPeer,
    'Late results rejected (fencing)': a.lateResultsRejected,
    'Requeued after a thread crash': a.crashRequeues,
    'Requeued after a timeout': a.visibilityRequeues,
    'Duplicate completions': `<strong>${a.duplicateCompletions}</strong>`,
    'Verdict': `<span class="${a.duplicateCompletions === 0 ? 'state closed' : 'state open'}">${esc(a.verdict)}</span>`
  });
  $('#queues').innerHTML = st.queues.map((q) => `<div><strong>${esc(q.queue)}</strong> — ${q.pending} waiting · ${q.processing} running · ${q.done} done · ${q.failed} failed</div>`).join('');
  const it = st.intake;
  const pct = it.high ? Math.min(100, Math.round((it.active / it.high) * 100)) : 0;
  $('#intake').innerHTML = `<div class="small">${it.active} active of ${it.high} (refuse above, accept again below ${it.low}) · ${it.accepting ? 'accepting' : '<span class="flag">refusing (429)</span>'} · drain ${it.drainRatePerSec}/s · refused so far ${it.rejectedTotal}</div><div class="bar"><span style="width:${pct}%"></span></div>`;
  $('#workers tbody').innerHTML = st.workers.map((w) => `<tr><td>${w.workerId}</td><td>${w.alive ? '✓' : '✗'}</td><td>${w.holding}</td><td>${w.won}</td><td>${w.lost}</td><td>${w.done}</td><td>${w.failed}</td><td>${w.late}</td></tr>`).join('');
  $('#machine').textContent = `${st.machine.cores} cores · ${st.machine.workerThreads} worker threads (${st.machine.poolRule}) · job run limit ${st.machine.jobTimeoutMs} ms under a ${st.machine.visibilityTimeoutMs} ms visibility timeout`;
  $('#breakers').innerHTML = st.breaker.types.map((t) => `<div><span class="mono">${esc(t.type)}</span> — <span class="state ${t.state}">${t.state.replace('_', '-')}</span>${t.consecutiveFailures ? ` (${t.consecutiveFailures} systemic failure(s) in a row)` : ''}</div>`).join('') +
    `<div class="muted small">Opens after ${st.breaker.failureThreshold} systemic failures in a row; probes again after ${Math.round(st.breaker.cooldownMs / 1000)} s.</div>`;
  const p = st.persistence;
  $('#persistence').innerHTML = p.enabled
    ? `<div class="small">${esc(p.file)} · fsync ${esc(p.fsync)} · ${p.logBytes} bytes · write errors ${p.writeErrors}${p.lastRestore && p.lastRestore.restored ? ` · restored ${p.lastRestore.restored} job(s) at start` : ''}</div>`
    : '<div class="small muted">off — jobs live in memory only</div>';
  $('#policy').innerHTML = st.policy.rows.length
    ? `<table class="grid compact"><thead><tr><th>Error @ job type</th><th>Seen</th><th>Recovered</th><th>Effect</th></tr></thead><tbody>${st.policy.rows.slice(0, 8).map((r) => `<tr><td class="mono">${esc(r.key)}</td><td>${r.seen}</td><td>${r.recovered}/${r.resolved}</td><td class="small">${esc(r.effect)}</td></tr>`).join('')}</tbody></table>`
    : '<p class="muted small">No system failures yet, so nothing has been learned. Retries start from safe defaults and adapt from what actually recovers.</p>';
  $('#incidents').innerHTML = st.incidents.length
    ? st.incidents.slice(0, 6).map((i) => `<div class="small"><strong>#${i.id}</strong> job #${i.jobId} (${esc(i.jobType)}) — ${esc(i.classification)} → ${esc(i.action)}<div class="muted">${esc(i.error.code || i.error.name)}: ${esc(i.error.message)}</div></div>`).join('')
    : '<p class="muted small">None. A job that gives up for good is explained here.</p>';
  $('#events').innerHTML = st.events.slice(0, 80).map((e) => `<div><span class="muted">${esc(new Date(e.at).toLocaleTimeString())}</span> <span class="k">${esc(e.kind)}</span>${esc(e.message)}</div>`).join('');
  state.faultOn = st.faultInjected;
  $('#faultBtn').textContent = st.faultInjected ? 'Fix the C++ compiler' : 'Break the C++ compiler';
  $('#faultBtn').classList.toggle('danger-on', st.faultInjected);
}

function renderPills() {
  const st = state.stats;
  if (!st) return;
  const q = st.queues.find((x) => x.queue === 'judge') || { pending: 0, processing: 0 };
  const alive = st.workers.filter((w) => w.alive).length;
  const open = st.breaker.types.filter((t) => t.state !== 'closed').length;
  $('#pills').innerHTML = [
    `<span class="pill">${alive}/${st.machine.workerThreads} workers</span>`,
    `<span class="pill">${q.pending} in queue · ${q.processing} judging</span>`,
    `<span class="pill ${st.audit.duplicateCompletions === 0 ? 'ok' : 'bad'}">${st.audit.duplicateCompletions === 0 ? '0 duplicates' : `${st.audit.duplicateCompletions} duplicates!`}</span>`,
    open ? `<span class="pill bad">${open} breaker open</span>` : '',
    st.intake.accepting ? '' : '<span class="pill warn">busy — refusing</span>'
  ].join('');
}

async function action(path, body, describe) {
  const r = await api(path, { method: 'POST', body: JSON.stringify(body || {}) });
  $('#actionMsg').textContent = r.ok ? describe(r.body) : `Failed: ${r.body?.error || r.status}`;
}
$('#rushBtn').addEventListener('click', () => {
  const problem = $('#rushProblem').value;
  action('/api/admin/rush', { count: Number($('#rushCount').value) || 200, ...(problem ? { problem } : {}) },
    (b) => `${b.accepted} simulated students submitted to ${problem || 'all problems'} at once${b.refused ? `, ${b.refused} refused (busy${b.retryAfterSeconds ? `, retry in ${b.retryAfterSeconds} s` : ''})` : ''}. Now submit your own solution on the Problems tab and watch it wait its turn.`);
});

function renderRushProblems() {
  const sel = $('#rushProblem');
  const keep = sel.value || state.current || '';
  sel.innerHTML = state.problems.map((p) => `<option value="${esc(p.id)}">${esc(p.title)}</option>`).join('') + '<option value="">All problems (mixed)</option>';
  sel.value = state.problems.some((p) => p.id === keep) ? keep : (state.problems[0] ? state.problems[0].id : '');
}
$('#crashBtn').addEventListener('click', () => action('/api/admin/crash-worker', {}, () => 'Armed: the next worker to pick up a job will be killed mid-judging.'));
$('#faultBtn').addEventListener('click', () => action('/api/admin/fault', { on: !state.faultOn }, (b) => (b.faultInjected ? 'C++ toolchain broken. Submit C++ code (or run a rush) and watch the breaker.' : 'C++ toolchain fixed. The next probe will resume C++ judging.')));
$('#resetBtn').addEventListener('click', () => action('/api/admin/reset', {}, () => 'Queue state cleared.'));

// ------------------------------------------------------------------ data flow

async function refreshSubmissions() {
  const r = await api('/api/submissions?limit=60');
  if (r.ok) { state.submissions = r.body; renderAllSubs(); renderMySubs(); }
}

function connect() {
  const es = new EventSource(`/api/stream${TOKEN ? `?token=${encodeURIComponent(TOKEN)}` : ''}`);
  es.addEventListener('update', (ev) => {
    const d = JSON.parse(ev.data);
    state.stats = d.stats;
    state.submissions = d.submissions;
    renderPills();
    renderAllSubs();
    renderMySubs();
    renderSystem();
  });
  es.onerror = () => { es.close(); setTimeout(connect, 2000); };
}

(async function init() {
  const [p, l] = await Promise.all([api('/api/problems'), api('/api/languages')]);
  state.problems = p.body || [];
  state.languages = l.body || [];
  renderLanguages();
  renderProblemList();
  renderRushProblems();
  if (state.problems.length) openProblem(state.problems[0].id);
  refreshSubmissions();
  connect();
})();
