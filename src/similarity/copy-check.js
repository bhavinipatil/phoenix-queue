'use strict';
/**
 * copy-check.js — the background job that looks for copied code.
 *
 * Runs after a submission is judged, so the student never waits for it.
 * Compares the submission with every other submission to the SAME problem, in
 * the SAME language, by a DIFFERENT author (resubmitting your own code is not copying).
 *
 * Two stages, like a search engine:
 *   1. a cheap score (shared winnowing fingerprints) over all candidates
 *   2. the full five-feature model only for the closest few
 * so the cost stays low as the number of submissions grows.
 */

const { fingerprint, features, quickScore } = require('./features');
const { score } = require('./model');

const TOP_K = 5;
const CACHE_MAX = 5000;

// Fingerprints are pure functions of the code, so each thread keeps a small cache.
const cache = new Map();
function cachedFingerprint(id, code, language) {
  const key = `${id}:${language}`;
  let fp = cache.get(key);
  if (!fp) {
    fp = fingerprint(code, language);
    cache.set(key, fp);
    if (cache.size > CACHE_MAX) cache.delete(cache.keys().next().value);
  }
  return fp;
}

/**
 * @param target      { id, author, problem, language, code }
 * @param candidates  [{ id, author, problem, language, code }] — any order
 */
function checkForCopies(target, candidates) {
  const fpT = cachedFingerprint(target.id, target.code, target.language);
  const pool = candidates.filter((c) => c.id !== target.id && c.problem === target.problem &&
    c.language === target.language && c.author !== target.author);

  const ranked = pool
    .map((c) => ({ c, fp: cachedFingerprint(c.id, c.code, c.language) }))
    .map((x) => ({ ...x, quick: quickScore(fpT, x.fp) }))
    .sort((a, b) => b.quick - a.quick)
    .slice(0, TOP_K);

  const matches = ranked.map(({ c, fp }) => {
    const f = features(fpT, fp);
    const s = score(f);
    return {
      id: c.id,
      author: c.author,
      probability: +s.probability.toFixed(3),
      flagged: s.flagged,
      features: Object.fromEntries(Object.entries(f).map(([k, v]) => [k, +v.toFixed(3)]))
    };
  }).sort((a, b) => b.probability - a.probability);

  const best = matches[0] || null;
  return {
    status: 'checked',
    compared: pool.length,
    flagged: !!(best && best.flagged),
    best,
    matches: matches.slice(0, 3)
  };
}

module.exports = { checkForCopies };
