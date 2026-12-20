'use strict';
/**
 * model.js — turns the five similarity features into a probability of copying.
 *
 * A logistic regression: p = sigmoid(bias + Σ weight_i · z_i), where z_i is feature i
 * standardised with the mean and spread seen in training. The weights, the scaling
 * and the decision threshold live in model.json, produced by
 * tools/eval-copy-detection.js from labelled pairs — none of them is hand-tuned.
 */

const path = require('path');
const fs = require('fs');
const { FEATURE_NAMES } = require('./features');

const MODEL_FILE = path.join(__dirname, 'model.json');
let cached = null;

function loadModel(file = MODEL_FILE) {
  if (!cached || file !== MODEL_FILE) {
    const m = JSON.parse(fs.readFileSync(file, 'utf8'));
    for (const name of FEATURE_NAMES) {
      if (!(name in m.weights)) throw new Error(`model.json has no weight for feature "${name}"`);
    }
    if (file !== MODEL_FILE) return m;
    cached = m;
  }
  return cached;
}

function sigmoid(x) { return 1 / (1 + Math.exp(-x)); }

/** Probability (0..1) that the pair is a copy, and whether it crosses the threshold. */
function score(feats, model = loadModel()) {
  let z = model.bias;
  for (const name of FEATURE_NAMES) {
    const s = model.scale[name];
    z += model.weights[name] * ((feats[name] - s.mean) / (s.std || 1));
  }
  const probability = sigmoid(z);
  return { probability, flagged: probability >= model.threshold, threshold: model.threshold };
}

module.exports = { loadModel, score, sigmoid };
