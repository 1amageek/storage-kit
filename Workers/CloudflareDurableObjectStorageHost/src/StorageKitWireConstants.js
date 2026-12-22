export const protocolVersion = 1;

export const operation = Object.freeze({
  readiness: 1,
  read: 2,
  range: 3,
  commit: 4,
  rangeSize: 5,
  rangeSplitPoints: 6,
  readBatch: 8,
});

export const statusCode = Object.freeze({
  ok: 0,
  transactionConflict: 1,
  invalidOperation: 2,
  backendFailure: 3,
  resourceUnavailable: 4,
  backendContractViolation: 5,
});

export const mutationType = Object.freeze({
  add: 1,
  setVersionstampedKey: 2,
  setVersionstampedValue: 3,
  bitOr: 4,
  bitAnd: 5,
  bitXor: 6,
  max: 7,
  min: 8,
  compareAndClear: 9,
});
