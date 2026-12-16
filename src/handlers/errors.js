'use strict';

/** Thrown by our own schema checks. The classifier maps this to `bad_data`. */
class ValidationError extends Error {
  constructor(message) {
    super(message);
    this.name = 'ValidationError';
  }
}

/** Thrown when a job type has no registered handler. Classified `systemic`. */
class NoHandlerError extends Error {
  constructor(type) {
    super(`no handler registered for job type "${type}"`);
    this.name = 'NoHandlerError';
    this.code = 'ERR_NO_HANDLER';
  }
}

module.exports = { ValidationError, NoHandlerError };
