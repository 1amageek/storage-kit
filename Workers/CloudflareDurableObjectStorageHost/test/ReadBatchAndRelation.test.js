import assert from "node:assert/strict";
import { DatabaseSync } from "node:sqlite";
import test from "node:test";
import {
  StorageKitDurableObjectHost,
  nameForPartitionIdentity,
} from "../src/index.js";
import { StorageKitWire } from "../src/StorageKitWire.js";
import { operation, statusCode } from "../src/StorageKitWireConstants.js";
import { StorageKitWireReader } from "../src/StorageKitWireReader.js";
import { StorageKitWireWriter } from "../src/StorageKitWireWriter.js";

const partitionIdentity = {
  databaseID: "calendar-test",
  tenantID: null,
  workspaceID: "production",
};

function createSQLiteHost() {
  const db = new DatabaseSync(":memory:");
  let sqlCount = 0;
  const sql = {
    exec(statement, ...bindings) {
      sqlCount += 1;
      const prepared = db.prepare(statement);
      if (/^\s*(?:SELECT|WITH|PRAGMA)\b/i.test(statement)) {
        const rows = prepared.all(...bindings);
        return { toArray: () => rows, [Symbol.iterator]: () => rows[Symbol.iterator]() };
      }
      prepared.run(...bindings);
      return { toArray: () => [], [Symbol.iterator]: () => [][Symbol.iterator]() };
    },
  };
  const host = new StorageKitDurableObjectHost(sql, (fn) => {
    db.exec("BEGIN IMMEDIATE");
    try {
      const result = fn();
      db.exec("COMMIT");
      return result;
    } catch (error) {
      db.exec("ROLLBACK");
      throw error;
    }
  });
  host.migrate();
  return { db, host, resetCount: () => { sqlCount = 0; }, getCount: () => sqlCount };
}

test("readBatch fetches multiple keys in one SQL statement preserving order and nil slots", () => {
  const { db, host, resetCount, getCount } = createSQLiteHost();
  try {
    const commitReq = StorageKitWire.encodeRequest({
      operation: operation.commit,
      partitionIdentity,
      observedReadVersion: null,
      mutations: [
        { tag: 1, key: new Uint8Array([1]), value: new Uint8Array([10, 11]) },
        { tag: 1, key: new Uint8Array([3]), value: new Uint8Array([30]) },
      ],
      readConflictRanges: [],
      writeConflictRanges: [],
    });
    const commitRes = StorageKitWire.decodeResponse(host.dispatchBytes(commitReq));
    assert.equal(commitRes.status, statusCode.ok);
    assert.equal(commitRes.committedVersion, 1n);

    resetCount();
    const batchReq = StorageKitWire.encodeRequest({
      operation: operation.readBatch,
      partitionIdentity,
      keys: [
        new Uint8Array([3]),
        new Uint8Array([2]),
        new Uint8Array([1]),
        new Uint8Array([3]),
      ],
      snapshot: true,
      expectedReadVersion: 1n,
    });
    const batchRes = StorageKitWire.decodeResponse(host.dispatchBytes(batchReq));
    assert.equal(batchRes.status, statusCode.ok);
    assert.equal(batchRes.currentCommitVersion, 1n);
    assert.equal(batchRes.values.length, 4);
    assert.deepEqual(Array.from(batchRes.values[0]), [30]);
    assert.equal(batchRes.values[1], null);
    assert.deepEqual(Array.from(batchRes.values[2]), [10, 11]);
    assert.deepEqual(Array.from(batchRes.values[3]), [30]);
    // 1 commitVersion check + 1 IN (...) query = 2 SQL statements total (partition cached).
    assert.equal(getCount(), 2);
  } finally {
    db.close();
  }
});

test("dispatchBytes handles SRQ1 relation read frames and rejects write SQL", () => {
  const { db, host } = createSQLiteHost();
  try {
    db.exec("CREATE TABLE test_rel (id INTEGER PRIMARY KEY, label TEXT, score REAL)");
    db.prepare("INSERT INTO test_rel VALUES (?, ?, ?)").run(1, "alpha", 35.5);
    db.prepare("INSERT INTO test_rel VALUES (?, ?, ?)").run(2, "beta", null);

    const frame = StorageKitWireWriter.encodeExact((writer) => {
      writer.writeUInt32(0x31515253);
      writer.writeString(nameForPartitionIdentity(partitionIdentity));
      writer.writeInt64(0n);
      writer.writeString("SELECT id, label, score FROM test_rel WHERE id >= ? ORDER BY id ASC");
      writer.writeUInt32(10);
      writer.writeUInt32(1);
      writer.writeUInt8(1);
      writer.writeInt64(1n);
    });
    const reply = host.dispatchBytes(frame);
    const reader = new StorageKitWireReader(reply);
    assert.equal(reader.readUInt32(), 0x31515253);
    assert.equal(reader.readInt64(), 0n);
    assert.equal(reader.readUInt32(), 2);
    // Row 1
    assert.equal(reader.readUInt8(), 1);
    assert.equal(reader.readInt64(), 1n);
    assert.equal(reader.readUInt8(), 2);
    assert.equal(reader.readString(64), "alpha");
    assert.equal(reader.readUInt8(), 3);
    const bits = reader.readInt64();
    const dv = new DataView(new ArrayBuffer(8));
    dv.setBigInt64(0, bits, true);
    assert.equal(dv.getFloat64(0, true), 35.5);
    // Row 2
    assert.equal(reader.readUInt8(), 1);
    assert.equal(reader.readInt64(), 2n);
    assert.equal(reader.readUInt8(), 2);
    assert.equal(reader.readString(64), "beta");
    assert.equal(reader.readUInt8(), 0);
    reader.ensureFullyRead();

    // Reject mutating SQL over SRQ1
    const badFrame = StorageKitWireWriter.encodeExact((writer) => {
      writer.writeUInt32(0x31515253);
      writer.writeString(nameForPartitionIdentity(partitionIdentity));
      writer.writeInt64(0n);
      writer.writeString("DELETE FROM test_rel");
      writer.writeUInt32(10);
      writer.writeUInt32(0);
    });
    const badReply = StorageKitWire.decodeResponse(host.dispatchBytes(badFrame));
    assert.equal(badReply.status, statusCode.invalidOperation);
  } finally {
    db.close();
  }
});

test("one exclusive read pins metadata only until release, including failure", async () => {
  const {host,db,resetCount,getCount} = createSQLiteHost();
  try {
    const store = host.store;
    resetCount();
    await assert.rejects(host.withExclusiveRead(async () => {
      assert.equal(store.currentCommitVersion(),0n);
      store.verifyReadConflicts(0n,[{begin:Uint8Array.of(1),end:Uint8Array.of(2)}]);
      assert.equal(store.currentCommitVersion(),0n);
      assert.equal(getCount(),1);
      throw Error("cancel");
    }),/cancel/);
    db.exec("UPDATE storagekit_metadata SET value='1' WHERE key='commitVersion'");
    await host.withExclusiveRead(async () => assert.equal(store.currentCommitVersion(),1n));
  } finally { db.close(); }
});

test("relation reads cannot hide a mutation in a common table expression", () => {
  const {host,db} = createSQLiteHost();
  try {
    db.exec("CREATE TABLE facts(id INTEGER)");
    const frame = StorageKitWireWriter.encodeExact(writer => {
      writer.writeUInt32(0x31515253);
      writer.writeString(nameForPartitionIdentity(partitionIdentity));
      writer.writeInt64(0n);
      writer.writeString("WITH v AS (SELECT 1) INSERT INTO facts SELECT * FROM v RETURNING id");
      writer.writeUInt32(1);
      writer.writeUInt32(0);
    });
    host.dispatchBytes(frame);
    assert.equal(db.prepare("SELECT COUNT(*) n FROM facts").get().n,0);
  } finally { db.close(); }
});
