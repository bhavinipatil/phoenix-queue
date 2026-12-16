'use strict';
/**
 * llm.js — optional LLM provider for the report agent.
 *
 * Provider-agnostic on purpose: Gemini and Groq both work, chosen by env var.
 * If no key is configured, or the call fails or times out, the report agent falls
 * back to the deterministic template. The demo therefore never breaks on stage,
 * and the system never pretends an LLM ran when it did not.
 *
 *   LLM_PROVIDER = gemini | groq | none      (default: auto-detect from keys)
 *   GEMINI_API_KEY=...   or   GROQ_API_KEY=...
 */

const { fetchVia } = require('../handlers/net-agent');

const TIMEOUT_MS = Number(process.env.LLM_TIMEOUT_MS || 12000);

const GEMINI_MODEL = process.env.GEMINI_MODEL || 'gemini-2.0-flash';
const GROQ_MODEL = process.env.GROQ_MODEL || 'llama-3.3-70b-versatile';

function detectProvider() {
  const explicit = (process.env.LLM_PROVIDER || '').toLowerCase();
  if (explicit === 'none') return null;
  if (explicit === 'gemini' && process.env.GEMINI_API_KEY) return 'gemini';
  if (explicit === 'groq' && process.env.GROQ_API_KEY) return 'groq';
  if (!explicit) {
    if (process.env.GEMINI_API_KEY) return 'gemini';
    if (process.env.GROQ_API_KEY) return 'groq';
  }
  return null;
}

const state = {
  provider: detectProvider(),
  calls: 0,
  failures: 0,
  lastError: null,
  lastLatencyMs: null
};

function available() { return !!state.provider; }

function status() {
  return {
    provider: state.provider || 'none (rule-based template in use)',
    model: state.provider === 'gemini' ? GEMINI_MODEL : state.provider === 'groq' ? GROQ_MODEL : null,
    configured: available(),
    calls: state.calls,
    failures: state.failures,
    lastError: state.lastError,
    lastLatencyMs: state.lastLatencyMs
  };
}

async function post(url, body, headers) {
  const ac = new AbortController();
  const timer = setTimeout(() => ac.abort(), TIMEOUT_MS);
  try {
    // Routed through the machine's proxy when there is one, so the report agent
    // works on a restricted network instead of silently falling back to the template.
    const res = await fetchVia(url, {
      method: 'POST',
      headers: { 'content-type': 'application/json', ...headers },
      body: JSON.stringify(body),
      signal: ac.signal
    });
    const text = await res.text();
    if (!res.ok) {
      const e = new Error(`LLM HTTP ${res.status}: ${text.slice(0, 200)}`);
      e.status = res.status;
      throw e;
    }
    return JSON.parse(text);
  } finally {
    clearTimeout(timer);
  }
}

/**
 * @returns the generated text, or null if no provider is configured or the call failed.
 */
async function generate(systemPrompt, userPrompt) {
  if (!available()) return null;
  const started = Date.now();
  state.calls++;
  try {
    let out = null;
    if (state.provider === 'gemini') {
      const url = `https://generativelanguage.googleapis.com/v1beta/models/${GEMINI_MODEL}:generateContent?key=${encodeURIComponent(process.env.GEMINI_API_KEY)}`;
      const json = await post(url, {
        systemInstruction: { parts: [{ text: systemPrompt }] },
        contents: [{ role: 'user', parts: [{ text: userPrompt }] }],
        generationConfig: { temperature: 0.4, maxOutputTokens: 400 }
      });
      out = json?.candidates?.[0]?.content?.parts?.map((p) => p.text).join('').trim() || null;
    } else if (state.provider === 'groq') {
      const json = await post('https://api.groq.com/openai/v1/chat/completions', {
        model: GROQ_MODEL,
        temperature: 0.4,
        max_tokens: 400,
        messages: [
          { role: 'system', content: systemPrompt },
          { role: 'user', content: userPrompt }
        ]
      }, { authorization: `Bearer ${process.env.GROQ_API_KEY}` });
      out = json?.choices?.[0]?.message?.content?.trim() || null;
    }
    state.lastLatencyMs = Date.now() - started;
    state.lastError = null;
    return out;
  } catch (e) {
    state.failures++;
    state.lastError = String(e.message || e).slice(0, 200);
    state.lastLatencyMs = Date.now() - started;
    return null; // caller falls back to the template
  }
}

module.exports = { generate, available, status, detectProvider };
