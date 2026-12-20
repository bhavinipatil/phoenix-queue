#!/usr/bin/env node
'use strict';
/**
 * Trains and evaluates the copy detector on ConPlag, a public dataset of
 * competitive-programming submission pairs labelled "plagiarised" or "not" by
 * human reviewers (Slobodkin & Sadovnikov, 2023 — https://arxiv.org/abs/2303.10763).
 * Every non-plagiarised pair is two DIFFERENT solutions to the SAME problem, which is
 * exactly the hard case a judge faces: same task, similar code, yet not copied.
 *
 * Usage:
 *   node tools/eval-copy-detection.js --data <folder with version_1/ and version_2/>
 *
 * Protocol (the test split is looked at once, at the end):
 *   1. features for every pair (src/similarity/features.js)
 *   2. logistic regression fitted on TRAIN only (features standardised with TRAIN stats)
 *   3. decision threshold chosen on VALIDATION (the one with the best F1)
 *   4. precision / recall / F1 reported on TEST, with a 95% bootstrap interval
 * The same protocol is run for each single feature with a tuned threshold, as
 * baselines — "winnowJaccard alone" is essentially how MOSS scores a pair.
 *
 * Writes src/similarity/model.json (trained on version_1) and eval/copy-detection.md.
 */

const fs = require('fs');
const path = require('path');
const { fingerprint, features, FEATURE_NAMES } = require('../src/similarity/features');
const { sigmoid } = require('../src/similarity/model');

const ROOT = path.join(__dirname, '..');
const arg = (name, def) => { const i = process.argv.indexOf(name); return i > 0 ? process.argv[i + 1] : def; };
const DATA = path.resolve(arg('--data', path.join(ROOT, 'data', 'copy-detection', 'conplag')));
const SPLITS = ['train', 'validation', 'test'];

// ------------------------------------------------------------------ CSV (RFC 4180)
function parseCsv(text) {
  const rows = [];
  let row = [], field = '', i = 0, quoted = false;
  while (i < text.length) {
    const c = text[i];
    if (quoted) {
      if (c === '"') {
        if (text[i + 1] === '"') { field += '"'; i += 2; continue; }
        quoted = false; i++; continue;
      }
      field += c; i++; continue;
    }
    if (c === '"') { quoted = true; i++; continue; }
    if (c === ',') { row.push(field); field = ''; i++; continue; }
    if (c === '\n' || c === '\r') {
      if (c === '\r' && text[i + 1] === '\n') i++;
      row.push(field); rows.push(row); row = []; field = ''; i++; continue;
    }
    field += c; i++;
  }
  if (field.length || row.length) { row.push(field); rows.push(row); }
  const [head, ...body] = rows.filter((r) => r.length > 1);
  return body.map((r) => Object.fromEntries(head.map((h, k) => [h, r[k]])));
}

function loadSplit(version, split) {
  const rows = parseCsv(fs.readFileSync(path.join(DATA, version, `${split}.csv`), 'utf8'));
  return rows.map((r) => ({ a: r.code_1, b: r.code_2, y: Number(r.labels) }));
}

// --------------------------------------------------------------------- metrics
function confusion(pred, ys) {
  let tp = 0, fp = 0, fn = 0, tn = 0;
  for (let i = 0; i < ys.length; i++) {
    if (pred[i] && ys[i]) tp++; else if (pred[i]) fp++; else if (ys[i]) fn++; else tn++;
  }
  const precision = tp + fp ? tp / (tp + fp) : 0;
  const recall = tp + fn ? tp / (tp + fn) : 0;
  const f1 = precision + recall ? 2 * precision * recall / (precision + recall) : 0;
  return { tp, fp, fn, tn, precision, recall, f1, accuracy: (tp + tn) / ys.length };
}

function rocAuc(scores, ys) {
  const pos = [], neg = [];
  scores.forEach((s, i) => (ys[i] ? pos : neg).push(s));
  let wins = 0;
  for (const p of pos) for (const q of neg) wins += p > q ? 1 : p === q ? 0.5 : 0;
  return pos.length && neg.length ? wins / (pos.length * neg.length) : NaN;
}

function bestThreshold(scores, ys) {
  const cands = [...new Set(scores)].sort((x, y) => x - y);
  let best = { f1: -1, t: 0.5 };
  for (const t of cands) {
    const m = confusion(scores.map((s) => s >= t), ys);
    if (m.f1 > best.f1) best = { f1: m.f1, t };
  }
  return best.t;
}

/** Seeded PRNG so the bootstrap interval is reproducible. */
function mulberry32(seed) {
  return () => { seed |= 0; seed = seed + 0x6D2B79F5 | 0; let t = Math.imul(seed ^ seed >>> 15, 1 | seed); t = t + Math.imul(t ^ t >>> 7, 61 | t) ^ t; return ((t ^ t >>> 14) >>> 0) / 4294967296; };
}

function bootstrapF1(scores, ys, t, rounds = 2000) {
  const rnd = mulberry32(42);
  const vals = [];
  for (let r = 0; r < rounds; r++) {
    const idx = Array.from({ length: ys.length }, () => Math.floor(rnd() * ys.length));
    vals.push(confusion(idx.map((i) => scores[i] >= t), idx.map((i) => ys[i])).f1);
  }
  vals.sort((x, y) => x - y);
  return [vals[Math.floor(rounds * 0.025)], vals[Math.floor(rounds * 0.975)]];
}

// ---------------------------------------------------------- logistic regression
function fitLogistic(X, ys, { l2 = 0.01, lr = 0.1, epochs = 4000 } = {}) {
  const d = X[0].length;
  const w = new Array(d).fill(0);
  let b = 0;
  const n = X.length;
  for (let e = 0; e < epochs; e++) {
    const gw = new Array(d).fill(0);
    let gb = 0;
    for (let i = 0; i < n; i++) {
      let z = b;
      for (let k = 0; k < d; k++) z += w[k] * X[i][k];
      const err = sigmoid(z) - ys[i];
      for (let k = 0; k < d; k++) gw[k] += err * X[i][k];
      gb += err;
    }
    for (let k = 0; k < d; k++) w[k] -= lr * (gw[k] / n + l2 * w[k]);
    b -= lr * gb / n;
  }
  return { w, b };
}

// --------------------------------------------------------------------- run
function featureRows(pairs) {
  return pairs.map((p) => features(fingerprint(p.a, 'java'), fingerprint(p.b, 'java')));
}

const fmt = (x) => (x * 100).toFixed(1);

function evaluateVersion(version) {
  const t0 = Date.now();
  const data = {};
  for (const s of SPLITS) {
    const pairs = loadSplit(version, s);
    data[s] = { ys: pairs.map((p) => p.y), feats: featureRows(pairs) };
  }
  const featureMs = Date.now() - t0;

  // standardise with TRAIN statistics only
  const scale = {};
  for (const f of FEATURE_NAMES) {
    const v = data.train.feats.map((r) => r[f]);
    const mean = v.reduce((a, x) => a + x, 0) / v.length;
    const std = Math.sqrt(v.reduce((a, x) => a + (x - mean) ** 2, 0) / v.length) || 1;
    scale[f] = { mean, std };
  }
  const toX = (rows) => rows.map((r) => FEATURE_NAMES.map((f) => (r[f] - scale[f].mean) / scale[f].std));

  const { w, b } = fitLogistic(toX(data.train.feats), data.train.ys);
  const prob = (rows) => toX(rows).map((x) => sigmoid(b + x.reduce((a, xi, k) => a + xi * w[k], 0)));
  const valP = prob(data.validation.feats);
  const threshold = bestThreshold(valP, data.validation.ys);
  const testP = prob(data.test.feats);
  const lrTest = confusion(testP.map((p) => p >= threshold), data.test.ys);
  const lr = { ...lrTest, auc: rocAuc(testP, data.test.ys), ci: bootstrapF1(testP, data.test.ys, threshold), threshold };

  const baselines = {};
  for (const f of FEATURE_NAMES) {
    const vs = data.validation.feats.map((r) => r[f]);
    const t = bestThreshold(vs, data.validation.ys);
    const ts = data.test.feats.map((r) => r[f]);
    baselines[f] = { ...confusion(ts.map((s) => s >= t), data.test.ys), auc: rocAuc(ts, data.test.ys), threshold: t };
  }

  return {
    version,
    sizes: Object.fromEntries(SPLITS.map((s) => [s, { pairs: data[s].ys.length, copies: data[s].ys.filter(Boolean).length }])),
    featureMs,
    model: {
      weights: Object.fromEntries(FEATURE_NAMES.map((f, k) => [f, +w[k].toFixed(6)])),
      bias: +b.toFixed(6),
      scale: Object.fromEntries(FEATURE_NAMES.map((f) => [f, { mean: +scale[f].mean.toFixed(6), std: +scale[f].std.toFixed(6) }])),
      threshold: +threshold.toFixed(6)
    },
    lr,
    baselines
  };
}

function main() {
  if (!fs.existsSync(path.join(DATA, 'version_1', 'train.csv'))) {
    console.error(`ConPlag not found in ${DATA}. Pass --data <folder containing version_1/ and version_2/>.`);
    process.exit(1);
  }
  const results = ['version_1', 'version_2'].map(evaluateVersion);
  const [raw, noTemplate] = results;

  const model = {
    about: 'Logistic regression over five code-similarity features. Produced by tools/eval-copy-detection.js; do not edit by hand.',
    trainedOn: 'ConPlag version_1 (raw submissions), train split; threshold chosen on the validation split',
    features: FEATURE_NAMES,
    ...raw.model,
    test: {
      pairs: raw.sizes.test.pairs, copies: raw.sizes.test.copies,
      precision: +raw.lr.precision.toFixed(4), recall: +raw.lr.recall.toFixed(4), f1: +raw.lr.f1.toFixed(4),
      f1Ci95: raw.lr.ci.map((x) => +x.toFixed(4)), auc: +raw.lr.auc.toFixed(4)
    }
  };
  fs.writeFileSync(path.join(ROOT, 'src', 'similarity', 'model.json'), JSON.stringify(model, null, 2) + '\n');

  const L = [];
  L.push('# Copy detection — evaluation');
  L.push('');
  L.push('Generated by `node tools/eval-copy-detection.js`. Do not edit by hand.');
  L.push('');
  L.push('**Dataset:** ConPlag (Slobodkin & Sadovnikov, 2023, [arXiv:2303.10763](https://arxiv.org/abs/2303.10763)) — Java submissions to');
  L.push('Codeforces problems, in pairs labelled *plagiarised* or *not* by human reviewers. Every negative pair is two different solutions');
  L.push('to the same problem. Splits (70 / 15 / 15) as published in the Hugging Face copy `buelfhood/ConPlag_Split`.');
  L.push('`version_1` is the raw code; `version_2` has the shared competitive-programming templates removed.');
  L.push('');
  L.push('**Protocol:** logistic regression fitted on *train*, threshold chosen on *validation* (best F1), reported once on *test*.');
  L.push('95% interval for F1 from 2,000 bootstrap resamples of the test pairs. Baselines: one feature with a threshold tuned the same way.');
  L.push('');
  for (const r of results) {
    L.push(`## ${r.version === 'version_1' ? 'Raw submissions (version_1)' : 'Templates removed (version_2)'}`);
    L.push('');
    L.push(`Pairs — train ${r.sizes.train.pairs} (${r.sizes.train.copies} copies), validation ${r.sizes.validation.pairs} (${r.sizes.validation.copies}), test ${r.sizes.test.pairs} (${r.sizes.test.copies}).`);
    L.push('');
    L.push('| Method (test split) | Precision | Recall | F1 | ROC-AUC |');
    L.push('|---|---|---|---|---|');
    L.push(`| **Logistic regression, 5 features** | **${fmt(r.lr.precision)}%** | **${fmt(r.lr.recall)}%** | **${fmt(r.lr.f1)}%** (95% CI ${fmt(r.lr.ci[0])}–${fmt(r.lr.ci[1])}) | ${r.lr.auc.toFixed(3)} |`);
    for (const [f, m] of Object.entries(r.baselines)) {
      L.push(`| ${f} alone${f === 'winnowJaccard' ? ' (MOSS-style)' : ''} | ${fmt(m.precision)}% | ${fmt(m.recall)}% | ${fmt(m.f1)}% | ${m.auc.toFixed(3)} |`);
    }
    L.push('');
    L.push(`Confusion on test (logistic regression): ${r.lr.tp} copies caught, ${r.lr.fn} missed, ${r.lr.fp} false alarms, ${r.lr.tn} correctly cleared.`);
    L.push('');
  }
  L.push('## What this does and does not show');
  L.push('');
  L.push('- The judge ships the version_1 model (`src/similarity/model.json`), because real submissions contain templates.');
  L.push('- ConPlag is Java only. The tokenizer treats C, C++ and Java alike, and Python with its own comment and string rules, but the');
  L.push('  numbers above are measured on Java; accuracy on C++ and Python submissions has not been measured separately.');
  L.push(`- The test split is small (${raw.sizes.test.pairs} pairs), so the interval is wide; treat the result as indicative, not exact.`);
  L.push('- A flag is a reason for a human to look, never an automatic penalty.');
  L.push('');
  fs.mkdirSync(path.join(ROOT, 'eval'), { recursive: true });
  fs.writeFileSync(path.join(ROOT, 'eval', 'copy-detection.md'), L.join('\n'));

  for (const r of [raw, noTemplate]) {
    console.log(`${r.version}: LR test P=${fmt(r.lr.precision)} R=${fmt(r.lr.recall)} F1=${fmt(r.lr.f1)} [${fmt(r.lr.ci[0])}-${fmt(r.lr.ci[1])}] AUC=${r.lr.auc.toFixed(3)} thr=${r.lr.threshold.toFixed(3)} (features ${r.featureMs} ms)`);
    for (const [f, m] of Object.entries(r.baselines)) console.log(`   ${f.padEnd(18)} F1=${fmt(m.f1)} P=${fmt(m.precision)} R=${fmt(m.recall)} AUC=${m.auc.toFixed(3)}`);
  }
}

main();
