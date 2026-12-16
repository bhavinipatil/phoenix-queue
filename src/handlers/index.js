'use strict';
/**
 * The handler registry. Adding a new kind of background work means writing one
 * function and registering it here — the engine itself never changes.
 */

const network = require('./network');
const system = require('./system');
const { NoHandlerError } = require('./errors');

const HANDLERS = {
  fetch_url: network.fetch_url,
  check_link: network.check_link,
  collect_metrics: system.collect_metrics,
  disk_check: system.disk_check,
  process_scan: system.process_scan,
  alert: system.alert
};

function getHandler(type) {
  const h = HANDLERS[type];
  if (!h) throw new NoHandlerError(type);
  return h;
}

module.exports = { HANDLERS, getHandler };
