'use strict';
/**
 * A job registry used only by the queue tests. Each type reproduces one kind of
 * behaviour on demand, so the engine can be tested without compilers or a network:
 *
 *   quick   returns at once; { bad: true } fails validation (bad data)
 *   io      async work: { ms } sleeps; { failTimes, code, status, host } fails the first
 *           N attempts with that error; { forever: true } always fails; { hang: true }
 *           never finishes on its own (only the job's run limit stops it)
 *   slow    CPU-bound; pair it with __testStallMs to freeze a thread on purpose
 *   broken  throws a real TypeError (a code defect) while the fault switch is on
 */

const types = [
  { name: 'quick', queue: 'fast' },
  { name: 'io', queue: 'io' },
  { name: 'slow', queue: 'cpu', cpuBound: true },
  { name: 'broken', queue: 'cpu', cpuBound: true }
];

const sleep = (ms, signal) => new Promise((resolve, reject) => {
  const t = setTimeout(resolve, ms);
  if (signal) signal.addEventListener('abort', () => { clearTimeout(t); reject(signal.reason); }, { once: true });
});

const handlers = {
  quick(p) {
    if (p.bad) {
      const e = new Error('payload failed validation');
      e.name = 'ValidationError';
      throw e;
    }
    return { ok: true, n: p.n ?? null };
  },
  async io(p, ctx) {
    if (p.hang) await new Promise((_, reject) => ctx.signal.addEventListener('abort', () => reject(ctx.signal.reason), { once: true }));
    if (p.ms) await sleep(p.ms, ctx.signal);
    if (p.forever || (p.failTimes && ctx.attempts <= p.failTimes)) {
      const e = new Error(`simulated failure (attempt ${ctx.attempts})`);
      if (p.code) e.code = p.code;
      if (p.status) e.status = p.status;
      if (p.host) e.host = p.host;
      throw e;
    }
    return { ok: true, attempts: ctx.attempts };
  },
  slow() { return { ok: true }; },
  broken(p, ctx) {
    if (ctx.faultInjected || p.broken) {
      const thing = null;
      return thing.field;            // a genuine TypeError, thrown by the runtime
    }
    return { ok: true };
  }
};

module.exports = { types, handlers };
