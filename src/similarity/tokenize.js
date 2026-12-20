'use strict';
/**
 * tokenize.js — turn source code into a sequence of tokens for comparison.
 *
 * Copying code and then "disguising" it usually means renaming variables, changing
 * comments and spacing, and reordering a few lines. So comparison works on tokens:
 *
 *   - comments and whitespace are dropped
 *   - every string literal becomes S, every number becomes N
 *   - in the NORMALISED stream every identifier becomes I, so renaming changes nothing;
 *     keywords, operators and brackets are kept, because they are the program's shape
 *   - the RAW stream keeps identifiers, so an untouched copy scores higher still
 *
 * Works for C, C++, Java and Python. It is a lexer, not a parser: good enough to
 * compare shapes, and it never fails on code that does not compile.
 */

const KEYWORDS = new Set([
  // C / C++
  'auto', 'break', 'case', 'char', 'const', 'continue', 'default', 'do', 'double', 'else', 'enum',
  'extern', 'float', 'for', 'goto', 'if', 'int', 'long', 'register', 'return', 'short', 'signed',
  'sizeof', 'static', 'struct', 'switch', 'typedef', 'union', 'unsigned', 'void', 'volatile', 'while',
  'bool', 'class', 'namespace', 'using', 'template', 'typename', 'public', 'private', 'protected',
  'new', 'delete', 'this', 'true', 'false', 'nullptr', 'operator', 'virtual', 'inline', 'friend',
  'try', 'catch', 'throw', 'constexpr', 'include', 'define',
  // Java
  'import', 'package', 'extends', 'implements', 'interface', 'final', 'boolean', 'byte', 'null',
  'instanceof', 'super', 'throws', 'synchronized', 'abstract', 'native', 'transient', 'finally',
  // Python
  'def', 'lambda', 'pass', 'None', 'True', 'False', 'and', 'or', 'not', 'in', 'is', 'elif',
  'from', 'as', 'with', 'yield', 'global', 'nonlocal', 'assert', 'del', 'raise', 'except', 'print', 'range'
]);

// Longest operators first, so ">>=" is one token rather than ">>" and "=".
const OPERATORS = ['>>>=', '<<=', '>>=', '>>>', '...', '->*', '**=', '//=', '::', '->', '++', '--', '<<', '>>',
  '<=', '>=', '==', '!=', '&&', '||', '+=', '-=', '*=', '/=', '%=', '&=', '|=', '^=', '**', '//', ':=',
  '+', '-', '*', '/', '%', '<', '>', '=', '!', '~', '&', '|', '^', '?', ':', ';', ',', '.', '(', ')', '[', ']', '{', '}', '@'];

function isIdentStart(c) { return /[A-Za-z_$]/.test(c); }
function isIdentPart(c) { return /[A-Za-z0-9_$]/.test(c); }

/**
 * @param {string} code
 * @param {'c'|'python'} family  'c' for C, C++ and Java; 'python' for Python
 * @returns {{ raw: string[], norm: string[] }}
 */
function tokenize(code, family = 'c') {
  const raw = [];
  const norm = [];
  const push = (r, n) => { raw.push(r); norm.push(n); };
  const s = String(code);
  const n = s.length;
  let i = 0;

  while (i < n) {
    const c = s[i];

    // whitespace
    if (c === ' ' || c === '\t' || c === '\n' || c === '\r' || c === '\f' || c === '\v') { i++; continue; }

    // comments
    if (family === 'python' && c === '#') {
      while (i < n && s[i] !== '\n') i++;
      continue;
    }
    if (family === 'c' && c === '/' && s[i + 1] === '/') {
      while (i < n && s[i] !== '\n') i++;
      continue;
    }
    if (family === 'c' && c === '/' && s[i + 1] === '*') {
      const end = s.indexOf('*/', i + 2);
      i = end < 0 ? n : end + 2;
      continue;
    }
    // C preprocessor lines (#include, #define): keep only the directive word
    if (family === 'c' && c === '#') {
      let j = i + 1;
      while (j < n && (s[j] === ' ' || s[j] === '\t')) j++;
      let k = j;
      while (k < n && isIdentPart(s[k])) k++;
      const word = s.slice(j, k);
      push(`#${word}`, `#${word}`);
      while (i < n && s[i] !== '\n') i++;
      continue;
    }

    // strings (Python triple quotes too); docstrings count as strings
    if (c === '"' || c === "'" || (family === 'c' && c === '`')) {
      const triple = family === 'python' && s.startsWith(c.repeat(3), i);
      const quote = triple ? c.repeat(3) : c;
      let j = i + quote.length;
      while (j < n) {
        if (s[j] === '\\') { j += 2; continue; }
        if (s.startsWith(quote, j)) { j += quote.length; break; }
        if (!triple && s[j] === '\n') break;
        j++;
      }
      push(s.slice(i, Math.min(j, i + 40)), 'S');
      i = j;
      continue;
    }

    // numbers (decimal, hex, floats, suffixes like 1e9, 10LL, 0x1F)
    if (/[0-9]/.test(c) || (c === '.' && /[0-9]/.test(s[i + 1] || ''))) {
      let j = i + 1;
      while (j < n && /[0-9A-Za-z_.]/.test(s[j])) {
        if ((s[j] === '+' || s[j] === '-') && /[eE]/.test(s[j - 1])) { j++; continue; }
        j++;
      }
      push(s.slice(i, j), 'N');
      i = j;
      continue;
    }

    // identifiers and keywords
    if (isIdentStart(c)) {
      let j = i + 1;
      while (j < n && isIdentPart(s[j])) j++;
      const word = s.slice(i, j);
      push(word, KEYWORDS.has(word) ? word : 'I');
      i = j;
      continue;
    }

    // operators and punctuation
    let op = null;
    for (const o of OPERATORS) if (s.startsWith(o, i)) { op = o; break; }
    if (op) { push(op, op); i += op.length; continue; }

    i++; // anything else (stray unicode) is ignored
  }
  return { raw, norm };
}

function familyOf(language) {
  return language === 'python' ? 'python' : 'c';
}

module.exports = { tokenize, familyOf, KEYWORDS };
