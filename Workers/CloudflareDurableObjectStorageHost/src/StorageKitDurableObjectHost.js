import { StorageKitSQLiteStore } from "./StorageKitSQLiteStore.js";
import { StorageKitWire } from "./StorageKitWire.js";
import { statusCode } from "./StorageKitWireConstants.js";
import { StorageKitWireError } from "./StorageKitWireError.js";

export class StorageKitDurableObjectHost {
  constructor(sql, transactionSync) {
    this.store = new StorageKitSQLiteStore(sql, transactionSync);
  }

  migrate() {
    this.store.migrate();
  }

  hasCurrentSchema() {
    return this.store.hasCurrentSchema();
  }

  // The caller holds exclusive access to this owner for the entire operation.
  async withExclusiveRead(operation) {
    if (this.store.readScope) throw StorageKitWireError.invalidOperation("Overlapping read lease");
    this.store.readScope = {};
    try {
      return await operation();
    } finally {
      this.store.readScope = null;
    }
  }

  dispatchBytes(bytes) {
    try {
      const view = bytes instanceof Uint8Array ? bytes : new Uint8Array(bytes);
      if (view.byteLength >= 4
          && view[0] === 83
          && view[1] === 82
          && view[2] === 81
          && view[3] === 49) {
        return this.store.dispatchRelation(view);
      }
      const request = StorageKitWire.decodeRequest(view);
      const response = this.store.dispatch(request);
      return StorageKitWire.encodeResponse(response);
    } catch (error) {
      return StorageKitWire.encodeFailure(statusForError(error), error.message);
    }
  }
}

function statusForError(error) {
  if (error instanceof StorageKitWireError) {
    switch (error.code) {
      case "transactionConflict":
        return statusCode.transactionConflict;
      case "resourceUnavailable":
        return statusCode.resourceUnavailable;
      case "backendContractViolation":
        return statusCode.backendContractViolation;
      case "invalidOperation":
      case "invalidPartitionIdentity":
      case "partitionIdentityMismatch":
      case "invalidRangeContinuation":
      case "limitExceeded":
      case "unsupportedProtocolVersion":
      case "unknownOperation":
      case "unknownStatus":
      case "unknownRangeBoundary":
      case "unknownMutationType":
      case "unknownWriteOperation":
      case "invalidBool":
      case "invalidUTF8":
      case "trailingBytes":
      case "byteCountOverflow":
      case "truncated":
        return statusCode.invalidOperation;
      default:
        return statusCode.backendFailure;
    }
  }
  return statusCode.backendFailure;
}
