'use strict';
/**
 * features.js — how similar are two programs? Five numbers, each between 0 and 1.
 *
 *   winnowJaccard      overlap of WINNOWED fingerprints of the normalised tokens
 *   winnowContainment  the same overlap, divided by the SMALLER program — catches a
 *                      copy hidden inside a longer file (extra functions, dead code)
 *   rawJaccard         overlap of token 4-grams with identifiers KEPT — high only if
 *                      even the variable names match
 *   lcsRatio           longest common subsequence of the normalised token streams,
 *                      divided by the longer one — robust to inserted / deleted lines
 *   lengthRatio        shorter / longer token count
 *
 * Winnowing (Schleimer, Wilkerson & Aiken, SIGMOD 2003) is the algorithm behind
 * Stanford's MOSS: hash every k-gram of tokens, then keep only the minimum hash in
 * each window of w hashes. Any shared run of at least w + k - 1 tokens is guaranteed
 * to share a fingerprint, while the fingerprint set stays small.
 *
 * These numbers are the inputs to a small logistic-regression model (model.js); the
 * weights are learned from labelled pairs (see tools/eval-copy-detection.js).
 */

const { tokenize, familyOf } = require('./tokenize');

const K_NORM = 5;        // tokens per k-gram for winnowing
const WINDOW = 4;        // winnowing window
const K_RAW = 4;         // tokens per k-gram for the raw (identifier-keeping) overlap
const LCS_CAP = 3000;    // tokens; longer programs are compared on their first LCS_CAP tokens

/** 32-bit FNV-1a over the k tokens starting at i. */
function hashGram(tokens, i, k) {
  let h = 0x811c9dc5;
  for (let t = i; t < i + k; t++) {
    const s = tokens[t];
    for (let c = 0; c < s.length; c++) {
      h ^= s.charCodeAt(c);
      h = Math.imul(h, 0x01000193);
    }
    h ^= 0x1f;                          // token separator
    h = Math.imul(h, 0x01000193);
  }
  return h >>> 0;
}

function gramHashes(tokens, k) {
  const out = [];
  for (let i = 0; i + k <= tokens.length; i++) out.push(hashGram(tokens, i, k));
  return out;
}

/** Winnowing: the minimum hash of every window of w consecutive hashes, as a set. */
function winnow(hashes, w = WINDOW) {
  const picked = new Set();
  if (hashes.length === 0) return picked;
  if (hashes.length <= w) { picked.add(Math.min(...hashes)); return picked; }
  for (let i = 0; i + w <= hashes.length; i++) {
    let min = hashes[i];
    for (let j = i + 1; j < i + w; j++) if (hashes[j] < min) min = hashes[j];
    picked.add(min);
  }
  return picked;
}

/** Everything needed to compare a program, computed once per submission. */
function fingerprint(code, language) {
  const { raw, norm } = tokenize(code, familyOf(language));
  return {
    tokens: norm.length,
    winnow: [...winnow(gramHashes(norm, K_NORM))],
    rawGrams: [...new Set(gramHashes(raw, K_RAW))],
    norm: norm.slice(0, LCS_CAP)
  };
}

function overlap(a, b) {
  if (!a.length || !b.length) return 0;
  const small = a.length < b.length ? a : b;
  const big = new Set(a.length < b.length ? b : a);
  let shared = 0;
  for (const x of small) if (big.has(x)) shared++;
  return shared;
}

/** Length of the longest common subsequence, in O(n·m) time and O(m) memory. */
function lcsLength(a, b) {
  if (!a.length || !b.length) return 0;
  // Map tokens to small integers so the inner loop compares numbers, not strings.
  const ids = new Map();
  const toIds = (arr) => Int32Array.from(arr, (t) => { if (!ids.has(t)) ids.set(t, ids.size); return ids.get(t); });
  const x = toIds(a), y = toIds(b);
  let prev = new Int32Array(y.length + 1);
  let cur = new Int32Array(y.length + 1);
  for (let i = 1; i <= x.length; i++) {
    const xi = x[i - 1];
    for (let j = 1; j <= y.length; j++) {
      cur[j] = xi === y[j - 1] ? prev[j - 1] + 1 : (prev[j] > cur[j - 1] ? prev[j] : cur[j - 1]);
    }
    const t = prev; prev = cur; cur = t;
  }
  return prev[y.length];
}

/** The cheap score used to pick candidates before the precise comparison. */
function quickScore(fa, fb) {
  const shared = overlap(fa.winnow, fb.winnow);
  const minSize = Math.min(fa.winnow.length, fb.winnow.length);
  return minSize ? shared / minSize : 0;
}

/** The five features for one pair of programs. */
function features(fa, fb) {
  const sharedW = overlap(fa.winnow, fb.winnow);
  const unionW = fa.winnow.length + fb.winnow.length - sharedW;
  const minW = Math.min(fa.winnow.length, fb.winnow.length);
  const sharedR = overlap(fa.rawGrams, fb.rawGrams);
  const unionR = fa.rawGrams.length + fb.rawGrams.length - sharedR;
  const maxLen = Math.max(fa.norm.length, fb.norm.length);
  return {
    winnowJaccard: unionW ? sharedW / unionW : 0,
    winnowContainment: minW ? sharedW / minW : 0,
    rawJaccard: unionR ? sharedR / unionR : 0,
    lcsRatio: maxLen ? lcsLength(fa.norm, fb.norm) / maxLen : 0,
    lengthRatio: Math.max(fa.tokens, fb.tokens) ? Math.min(fa.tokens, fb.tokens) / Math.max(fa.tokens, fb.tokens) : 0
  };
}

const FEATURE_NAMES = ['winnowJaccard', 'winnowContainment', 'rawJaccard', 'lcsRatio', 'lengthRatio'];

module.exports = { fingerprint, features, quickScore, lcsLength, winnow, gramHashes, FEATURE_NAMES, K_NORM, WINDOW, K_RAW };
