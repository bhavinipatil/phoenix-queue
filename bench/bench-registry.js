'use strict';
/**
 * The one job type the claim benchmark uses: fetch a URL from a tiny HTTP server on
 * this machine. Real asynchronous I/O, but local, so network latency does not hide
 * the cost of claiming jobs.
 */
const types = [{ name: 'ping', queue: 'bench' }];
const handlers = {
  async ping(payload, ctx) {
    const r = await fetch(payload.url, { signal: ctx.signal });
    await r.arrayBuffer();
    return { status: r.status };
  }
};
module.exports = { types, handlers };
