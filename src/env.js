'use strict';
/**
 * env.js — load a .env file, with no dependency.
 *
 * Exists so an API key can be written down once instead of being re-exported into
 * every new terminal. An environment variable that is already set always wins, so
 * `GEMINI_API_KEY=... npm start` still overrides the file.
 */

const fs = require('fs');
const path = require('path');

function loadEnv(file) {
  const target = file || path.join(__dirname, '..', '.env');
  let raw;
  try {
    raw = fs.readFileSync(target, 'utf8');
  } catch {
    return { loaded: false, keys: [] };
  }

  const keys = [];
  for (const line of raw.split(/\r?\n/)) {
    const trimmed = line.trim();
    if (!trimmed || trimmed.startsWith('#')) continue;
    const eq = trimmed.indexOf('=');
    if (eq < 1) continue;

    const key = trimmed.slice(0, eq).trim();
    let value = trimmed.slice(eq + 1).trim();
    // Strip matching quotes, which people add out of habit.
    if ((value.startsWith('"') && value.endsWith('"')) || (value.startsWith("'") && value.endsWith("'"))) {
      value = value.slice(1, -1);
    }
    if (process.env[key] === undefined) {
      process.env[key] = value;
      keys.push(key);
    }
  }
  return { loaded: true, keys };
}

module.exports = { loadEnv };
