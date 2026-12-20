'use strict';
/**
 * compare.js — is the program's output the expected answer?
 *
 * Token by token, ignoring differences in spaces, tabs and line endings (so a
 * trailing space or a Windows "\r\n" is never a Wrong Answer). This is the default
 * checker on most online judges; every problem in this set has a unique answer.
 */

function tokens(buf) {
  const text = Buffer.isBuffer(buf) ? buf.toString('utf8') : String(buf);
  return text.split(/\s+/).filter(Boolean);
}

function sameOutput(actual, expected) {
  const a = tokens(actual);
  const b = tokens(expected);
  if (a.length !== b.length) return false;
  for (let i = 0; i < a.length; i++) if (a[i] !== b[i]) return false;
  return true;
}

module.exports = { sameOutput, tokens };
