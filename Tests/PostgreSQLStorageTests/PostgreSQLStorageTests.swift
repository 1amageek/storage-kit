import StorageKitSystemClock
import DatabaseTypes
import Testing
import Foundation
@testable import PostgreSQLStorage
@testable import StorageKit

/// PostgreSQL storage backend tests.
///
/// Requires a running PostgreSQL instance. Set these environment variables:
/// - `POSTGRES_TEST_HOST` (required, e.g. "localhost")
/// - `POSTGRES_TEST_PORT` (optional, default: 5432)
/// - `POSTGRES_TEST_USER` (optional, default: "postgres")
/// - `POSTGRES_TEST_PASSWORD` (optional, default: "")
/// - `POSTGRES_TEST_DB` (optional, default: "storage_kit_test")
///
/// Quick start with Docker:
/// ```
/// docker run --rm -d -p 5432:5432 \
///   -e POSTGRES_PASSWORD=test \
///   -e POSTGRES_DB=storage_kit_test \
///   postgres:16
/// ```
extension SerializedPostgreSQLStorageTests {
@Suite("PostgreSQLStorage Tests", .serialized, .enabled(if: PostgreSQLTestEnvironment.isConfigured))
struct PostgreSQLStorageTests {

    private func makeEngine() async throws -> PostgreSQLStorageEngine {
        let engine = try await PostgreSQLTestEnvironment.makeEngine()

        // Clean all data — suites are serialized so no concurrent conflict
        try await engine.withTransaction { tx in
            try tx.clearRange(beginKey: [0x00], endKey: [0xFF, 0xFF])
        }

        return engine
    }

    private func collectRange(
        _ tx: some TransactionAccess,
        begin: ByteString, end: ByteString,
        limit: Int = 0,
        reverse: Bool = false
    ) async throws -> [(key: ByteString, value: ByteString)] {
        try await tx.collectRange(
            begin: begin,
            end: end,
            limit: limit,
            reverse: reverse
        )
    }

    // =========================================================================
    // MARK: - Basic CRUD
    // =========================================================================

    @Test func relationalOwnershipAndGaps() async throws {
        let engine = try await makeEngine()
        defer { await engine.waitUntilShutdown() }
        let parent = RelationPlan.Table(41, columns: [.integer, .text])
        let child = RelationPlan.Table(42, columns: [.integer, .integer, .integer, .integer], parent: 41)
        let scope = UUID().uuidString
        let name = "a' OR 1=1 --"
        let locations = RelationPlan.Table(43, columns: [.integer, .optionalReal, .optionalReal])
        try await engine.withTransaction { transaction in
            _ = try await transaction.executeRelation(.init(scope: scope, table: locations,
                action: .create(unique: [], indexes: [[1, 2]])))
            for (key, longitude) in [179.0, -179.9, -90.0, 179.0].enumerated() {
                _ = try await transaction.executeRelation(.init(scope: scope, table: locations,
                    action: .insert([.integer(Int64(key)), .real(0), .real(longitude)])))
            }
            _ = try await transaction.executeRelation(.init(scope: scope, table: locations,
                action: .insert([.integer(4), .null, .null])))
            let spatial = RelationPlan.Spatial(latitude: 1, longitude: 2, center: (0, 180),
                                               radius: 150000, bounds: [179, -1, -179, 1])
            let nearby = try await transaction.executeRelation(.init(scope: scope, table: locations,
                action: .select(fields: [0], limit: 2), spatial: spatial))
            #expect(nearby == [[.integer(1)], [.integer(0)]])
            let next = try await transaction.executeRelation(.init(scope: scope, table: locations,
                action: .select(fields: [0], limit: 2), spatial: spatial, offset: 2))
            #expect(next == [[.integer(3)]])
            let exact = try await transaction.executeRelation(.init(scope: scope, table: locations,
                action: .count, spatial: .init(latitude: 1, longitude: 2, center: (0, 179), radius: 0)))
            #expect(exact == [[.integer(2)]])
        }
        try await engine.withTransaction { transaction in
            for table in [parent, child] {
                _ = try await transaction.executeRelation(.init(scope: scope, table: table,
                    action: .create(unique: [], indexes: [])))
            }
            _ = try await transaction.executeRelation(.init(scope: scope, table: parent,
                action: .insert([.integer(1), .text(name)])))
            for ordinal: Int64 in 0...1 {
                _ = try await transaction.executeRelation(.init(scope: scope, table: child,
                    action: .insert([.integer(1), .integer(ordinal), .integer(ordinal*10), .integer(ordinal*10+2)])))
            }
        }
        try await engine.withTransaction { transaction in
            let matches = try await transaction.executeRelation(.init(scope: scope, table: parent, action: .count,
                matching: [.init(child, where: [.init(2, .atMost, .integer(5)), .init(3, .atLeast, .integer(5))])]))
            #expect(matches == [[.integer(0)]])
            let records = try await transaction.executeRelation(.init(scope: scope, table: parent,
                action: .select(fields: [1], limit: 1), filters: [.init(1, .equal, .text(name))]))
            #expect(records == [[.text(name)]])
            let outside = try await transaction.executeRelation(.init(scope: scope + ".outside", table: parent, action: .count))
            #expect(outside == [[.integer(0)]])
        }
        let directory = RelationPlan.Table(45, columns: [.text, .integer])
        try await engine.withTransaction { transaction in
            _ = try await transaction.executeRelation(.init(scope: scope, table: directory,
                action: .create(unique: [], indexes: [])))
            for id in 1000..<1300 {
                _ = try await transaction.executeRelation(.init(scope: scope, table: directory,
                    action: .insert([.text(String(id)), .integer(Int64(id))])))
            }
        }
        try await engine.withTransaction { transaction in
            for after in [999, 1029] {
                let filters: [RelationPlan.Filter] = after == 999 ? [] : [.init(0, .greater, .text(String(after)))]
                let budget = RelationWork(clock: SystemStorageClock(), maximumUnits: 32, timeoutMilliseconds: 10_000)
                let page = try await transaction.executeRelation(.init(scope: scope, table: directory,
                    action: .select(fields: [1], limit: 31), filters: filters, work: budget))
                #expect(page.count == 31)
                #expect(page.first == [.integer(Int64(after + 1))])
                #expect(budget.units == 32)
            }
        }
        let order = RelationPlan.Spatial(latitude: 1, longitude: 2, center: (0, 180))
        let clock = SystemStorageClock()
        for limit in [1, 6] {
            let allowance = RelationWork(clock: clock, maximumUnits: UInt64(limit), timeoutMilliseconds: 10_000)
            do {
                try await engine.withTransaction { transaction in
                    let action: RelationPlan.Action = limit == 1 ? .count : .select(fields: [0], limit: 1)
                    _ = try await transaction.executeRelation(.init(scope: scope, table: locations,
                        action: action, spatial: order, work: allowance))
                }
                Issue.record("Expected bounded spatial work to be rejected")
            } catch RelationWork.Failure.exhausted {}
        }
        let remaining = RelationWork(clock: clock, maximumUnits: 100, timeoutMilliseconds: 10_000)
        try await engine.withTransaction { transaction in
            let count = try await transaction.executeRelation(.init(scope: scope, table: locations,
                action: .count, spatial: order, work: remaining))
            #expect(count == [[.integer(4)]])
            let first = try await transaction.executeRelation(.init(scope: scope, table: locations,
                action: .select(fields: [0], limit: 1), spatial: order, work: remaining))
            #expect(first == [[.integer(1)]])
        }
        try await engine.withTransaction { transaction in
            _ = try await transaction.executeRelation(.init(scope: "other", table: parent, action: .create(unique: [], indexes: [])))
        }
        await #expect(throws: (any Error).self) {
            try await engine.withTransaction { transaction in
                _ = try await transaction.executeRelation(.init(scope: "other", table: child,
                    action: .insert([.integer(1), .integer(0), .integer(0), .integer(1)])))
            }
        }
    }

    @Test func basicSetAndGet() async throws {
        let engine = try await makeEngine()
        defer { await engine.waitUntilShutdown() }

        let key: ByteString = [0x01, 0x02, 0x03]
        let value: ByteString = [0xAA, 0xBB, 0xCC]

        try await engine.withTransaction { tx in
            try tx.setValue(value, for: key)
        }

        let result = try await engine.withTransaction { tx in
            try await tx.getValue(for: key)
        }
        let storedValue = try #require(result)
        #expect(storedValue == value)
        #expect(storedValue.retainedByteCount == nil)
    }

    @Test("PostgreSQL bounded point reads preserve read-your-writes and bounds")
    func boundedPointReadPreservesReadYourWritesAndBounds() async throws {
        let engine = try await makeEngine()
        defer { await engine.waitUntilShutdown() }
        let key: ByteString = [0x09]
        let value: ByteString = [0x01, 0x02, 0x03]

        try await engine.withTransaction { transaction in
            try transaction.setValue(value, for: key)
            #expect(
                try await transaction.getValue(
                    for: key,
                    snapshot: false,
                    maximumByteCount: value.count
                ) == value
            )
        }

        let transaction = try engine.createTransaction()
        var failure: StorageError?
        do {
            _ = try await transaction.getValue(
                for: key,
                snapshot: true,
                maximumByteCount: value.count - 1
            )
        } catch let error as StorageError {
            failure = error
        }
        #expect(failure?.code == .valueTooLarge)
        #expect(failure?.backend == .postgreSQL)
        #expect(
            failure?.byteLimitViolation?.observedByteCount
                == UInt64(value.count)
        )
        #expect(
            failure?.byteLimitViolation?.maximumByteCount
                == UInt64(value.count - 1)
        )
        #expect(transaction.storageFailure == nil)

        // A caller-owned bound violation does not invalidate the transaction.
        // The same transaction must still read and cancel after the failed
        // native fetch.
        #expect(
            try await transaction.getValue(
                for: key,
                snapshot: true,
                maximumByteCount: value.count
            ) == value
        )
        try await transaction.cancel()

        let missing = try await engine.withTransaction { transaction in
            try await transaction.getValue(
                for: [0xFF],
                snapshot: true,
                maximumByteCount: 0
            )
        }
        #expect(missing == nil)

        do {
            _ = try await engine.withTransaction { transaction in
                try await transaction.getValue(
                    for: key,
                    snapshot: true,
                    maximumByteCount: -1
                )
            }
            Issue.record("Expected an invalid point-read maximum")
        } catch let error as StorageError {
            #expect(error.code == .invalidOperation)
            #expect(error.backend == .postgreSQL)
        }
    }

    @Test("PostgreSQL bounded reads apply atomics before enforcing the final bound")
    func boundedPointReadReplaysAtomicsBeforeApplyingBound() async throws {
        let engine = try await makeEngine()
        defer { await engine.waitUntilShutdown() }

        let addKey: ByteString = [0x0A]
        let compareAndClearKey: ByteString = [0x0B]
        let oversizedValue: ByteString = [0xFF, 0xFF, 0xFF]
        let compareValue: ByteString = [0xA1, 0xB2, 0xC3]

        try await engine.withTransaction { transaction in
            try transaction.setValue(oversizedValue, for: addKey)
            try transaction.setValue(compareValue, for: compareAndClearKey)
        }

        let transaction = try engine.createTransaction()
        try transaction.atomicOp(
            key: addKey,
            param: [0x01],
            mutationType: .add
        )
        #expect(
            try await transaction.getValue(
                for: addKey,
                snapshot: true,
                maximumByteCount: 1
            ) == [0x00]
        )

        try transaction.atomicOp(
            key: compareAndClearKey,
            param: compareValue,
            mutationType: .compareAndClear
        )
        #expect(
            try await transaction.getValue(
                for: compareAndClearKey,
                snapshot: true,
                maximumByteCount: 0
            ) == nil
        )
        #expect(transaction.storageFailure == nil)

        // The same transaction remains usable after both bounded reads.
        #expect(
            try await transaction.getValue(
                for: addKey,
                snapshot: true,
                maximumByteCount: 1
            ) == [0x00]
        )
        try await transaction.cancel()
    }

    @Test func clearKey() async throws {
        let engine = try await makeEngine()
        defer { await engine.waitUntilShutdown() }

        let key: ByteString = [0x10]
        let value: ByteString = [0x20]

        try await engine.withTransaction { tx in
            try tx.setValue(value, for: key)
        }

        try await engine.withTransaction { tx in
            try tx.clear(key: key)
        }

        let result = try await engine.withTransaction { tx in
            try await tx.getValue(for: key)
        }
        #expect(result == nil)
    }

    @Test func clearRange() async throws {
        let engine = try await makeEngine()
        defer { await engine.waitUntilShutdown() }

        try await engine.withTransaction { tx in
            try tx.setValue([1], for: [0x01])
            try tx.setValue([2], for: [0x02])
            try tx.setValue([3], for: [0x03])
            try tx.setValue([4], for: [0x04])
        }

        try await engine.withTransaction { tx in
            try tx.clearRange(beginKey: [0x02], endKey: [0x04])
        }

        let results = try await engine.withTransaction { tx -> [ByteString?] in
            let r1 = try await tx.getValue(for: [0x01])
            let r2 = try await tx.getValue(for: [0x02])
            let r3 = try await tx.getValue(for: [0x03])
            let r4 = try await tx.getValue(for: [0x04])
            return [r1, r2, r3, r4]
        }
        #expect(results[0] == [1])
        #expect(results[1] == nil)
        #expect(results[2] == nil)
        #expect(results[3] == [4])
    }

    @Test func rangeQuery() async throws {
        let engine = try await makeEngine()
        defer { await engine.waitUntilShutdown() }

        try await engine.withTransaction { tx in
            try tx.setValue([10], for: [0x0A])
            try tx.setValue([20], for: [0x14])
            try tx.setValue([30], for: [0x1E])
            try tx.setValue([40], for: [0x28])
        }

        let results = try await engine.withTransaction { tx -> [(ByteString, ByteString)] in
            try await tx.collectRange(
                begin: [0x0A], end: [0x28]
            )
        }

        #expect(results.count == 3)
        #expect(results[0].0 == [0x0A])
        #expect(results[1].0 == [0x14])
        #expect(results[2].0 == [0x1E])
    }

    @Test func getKeySupportsStandardSelectorsAndReadYourWrites() async throws {
        let engine = try await makeEngine()
        defer { await engine.waitUntilShutdown() }

        let selected = try await engine.withTransaction { transaction in
            try transaction.setValue([1], for: [0x10])
            try transaction.setValue([2], for: [0x20])
            try transaction.setValue([3], for: [0x30])
            let firstGreaterOrEqual = try await transaction.getKey(
                selector: .firstGreaterOrEqual([0x18]),
                snapshot: false
            )
            let firstGreaterThan = try await transaction.getKey(
                selector: .firstGreaterThan([0x20]),
                snapshot: false
            )
            let lastLessOrEqual = try await transaction.getKey(
                selector: .lastLessOrEqual([0x20]),
                snapshot: false
            )
            let lastLessThan = try await transaction.getKey(
                selector: .lastLessThan([0x20]),
                snapshot: false
            )
            let resolvedRange = try await transaction.collectRange(
                from: .lastLessOrEqual([0x20]),
                to: .lastLessOrEqual([0x30]),
                limit: 0,
                reverse: false,
                snapshot: false,
                streamingMode: .iterator
            )
            return (
                firstGreaterOrEqual,
                firstGreaterThan,
                lastLessOrEqual,
                lastLessThan,
                resolvedRange.map(\.0)
            )
        }

        #expect(selected.0 == [0x20])
        #expect(selected.1 == [0x30])
        #expect(selected.2 == [0x20])
        #expect(selected.3 == [0x10])
        #expect(selected.4 == [[0x20]])
    }

    // =========================================================================
    // MARK: - Write Buffer Reverse Scan
    //
    // getValue iterates writeBuffer.reversed(). The FIRST matching operation
    // found in reverse order determines the result. Unmatched operations are
    // skipped; if no match, fall through to PostgreSQL.
    // =========================================================================

    @Test func setThenClear_clearWins() async throws {
        let engine = try await makeEngine()
        defer { await engine.waitUntilShutdown() }

        let result = try await engine.withTransaction { tx -> ByteString? in
            try tx.setValue([1], for: [0x01])
            try tx.clear(key: [0x01])
            return try await tx.getValue(for: [0x01])
        }
        #expect(result == nil)
    }

    @Test func setThenClearThenSet_lastSetWins() async throws {
        let engine = try await makeEngine()
        defer { await engine.waitUntilShutdown() }

        let result = try await engine.withTransaction { tx -> ByteString? in
            try tx.setValue([1], for: [0x01])
            try tx.clear(key: [0x01])
            try tx.setValue([2], for: [0x01])
            return try await tx.getValue(for: [0x01])
        }
        #expect(result == [2])
    }

    @Test func setThenClearRange_clearRangeWins() async throws {
        let engine = try await makeEngine()
        defer { await engine.waitUntilShutdown() }

        let result = try await engine.withTransaction { tx -> ByteString? in
            try tx.setValue([1], for: [0x02])
            try tx.clearRange(beginKey: [0x01], endKey: [0x05])
            return try await tx.getValue(for: [0x02])
        }
        #expect(result == nil)
    }

    @Test func clearRangeThenSet_setWins() async throws {
        let engine = try await makeEngine()
        defer { await engine.waitUntilShutdown() }

        let result = try await engine.withTransaction { tx -> ByteString? in
            try tx.clearRange(beginKey: [0x01], endKey: [0x05])
            try tx.setValue([99], for: [0x03])
            return try await tx.getValue(for: [0x03])
        }
        #expect(result == [99])
    }

    @Test func multipleOverwrites_lastWins() async throws {
        let engine = try await makeEngine()
        defer { await engine.waitUntilShutdown() }

        let result = try await engine.withTransaction { tx -> ByteString? in
            try tx.setValue([1], for: [0x01])
            try tx.setValue([2], for: [0x01])
            try tx.setValue([3], for: [0x01])
            return try await tx.getValue(for: [0x01])
        }
        #expect(result == [3])
    }

    @Test func setClearRangeSetClearRange_lastClearRangeWins() async throws {
        let engine = try await makeEngine()
        defer { await engine.waitUntilShutdown() }

        let result = try await engine.withTransaction { tx -> ByteString? in
            try tx.setValue([1], for: [0x02])
            try tx.clearRange(beginKey: [0x01], endKey: [0x05])
            try tx.setValue([2], for: [0x02])
            try tx.clearRange(beginKey: [0x01], endKey: [0x05])
            return try await tx.getValue(for: [0x02])
        }
        #expect(result == nil)
    }

    @Test func bufferOverridesPersistedValue() async throws {
        let engine = try await makeEngine()
        defer { await engine.waitUntilShutdown() }

        try await engine.withTransaction { tx in
            try tx.setValue([10], for: [0x01])
        }

        let result = try await engine.withTransaction { tx -> ByteString? in
            try tx.setValue([20], for: [0x01])
            return try await tx.getValue(for: [0x01])
        }
        #expect(result == [20])
    }

    @Test func clearInBufferHidesPersistedValue() async throws {
        let engine = try await makeEngine()
        defer { await engine.waitUntilShutdown() }

        try await engine.withTransaction { tx in
            try tx.setValue([10], for: [0x01])
        }

        let result = try await engine.withTransaction { tx -> ByteString? in
            try tx.clear(key: [0x01])
            return try await tx.getValue(for: [0x01])
        }
        #expect(result == nil)
    }

    @Test func noMatchInBufferFallsThroughToPostgreSQL() async throws {
        let engine = try await makeEngine()
        defer { await engine.waitUntilShutdown() }

        try await engine.withTransaction { tx in
            try tx.setValue([10], for: [0x01])
        }

        let result = try await engine.withTransaction { tx -> ByteString? in
            try tx.setValue([99], for: [0xFF]) // different key
            // [0x01] not in buffer → falls through to PostgreSQL
            return try await tx.getValue(for: [0x01])
        }
        #expect(result == [10])
    }

    // =========================================================================
    // MARK: - clearRange Boundary Semantics
    //
    // compareBytes(key, begin) >= 0 && compareBytes(key, end) < 0
    // begin INCLUSIVE, end EXCLUSIVE.
    // =========================================================================

    @Test func clearRange_beginInclusive() async throws {
        let engine = try await makeEngine()
        defer { await engine.waitUntilShutdown() }

        let result = try await engine.withTransaction { tx -> ByteString? in
            try tx.setValue([1], for: [0x02])
            try tx.clearRange(beginKey: [0x02], endKey: [0x05])
            return try await tx.getValue(for: [0x02])
        }
        #expect(result == nil)
    }

    @Test func clearRange_endExclusive() async throws {
        let engine = try await makeEngine()
        defer { await engine.waitUntilShutdown() }

        let result = try await engine.withTransaction { tx -> ByteString? in
            try tx.setValue([1], for: [0x05])
            try tx.clearRange(beginKey: [0x02], endKey: [0x05])
            return try await tx.getValue(for: [0x05])
        }
        #expect(result == [1])
    }

    @Test func clearRange_justBeforeEnd() async throws {
        let engine = try await makeEngine()
        defer { await engine.waitUntilShutdown() }

        let result = try await engine.withTransaction { tx -> ByteString? in
            try tx.setValue([1], for: [0x04])
            try tx.clearRange(beginKey: [0x02], endKey: [0x05])
            return try await tx.getValue(for: [0x04])
        }
        #expect(result == nil)
    }

    @Test func clearRange_justBeforeBegin() async throws {
        let engine = try await makeEngine()
        defer { await engine.waitUntilShutdown() }

        let result = try await engine.withTransaction { tx -> ByteString? in
            try tx.setValue([1], for: [0x01])
            try tx.clearRange(beginKey: [0x02], endKey: [0x05])
            return try await tx.getValue(for: [0x01])
        }
        #expect(result == [1])
    }

    @Test func clearRange_multiByteKeyBoundary() async throws {
        let engine = try await makeEngine()
        defer { await engine.waitUntilShutdown() }

        let results = try await engine.withTransaction { tx -> (ByteString?, ByteString?) in
            try tx.setValue([1], for: [0x01, 0xFF])
            try tx.setValue([2], for: [0x02, 0x00])
            try tx.clearRange(beginKey: [0x02, 0x00], endKey: [0x03, 0x00])
            // [0x01, 0xFF] < begin → preserved
            let preserved = try await tx.getValue(for: [0x01, 0xFF])
            // [0x02, 0x00] == begin → cleared
            let cleared = try await tx.getValue(for: [0x02, 0x00])
            return (preserved, cleared)
        }
        #expect(results.0 == [1])
        #expect(results.1 == nil)
    }

    @Test func clearRange_boundaryOnPersistedData() async throws {
        let engine = try await makeEngine()
        defer { await engine.waitUntilShutdown() }

        try await engine.withTransaction { tx in
            try tx.setValue([1], for: [0x01])
            try tx.setValue([2], for: [0x02])
            try tx.setValue([3], for: [0x03])
            try tx.setValue([4], for: [0x04])
            try tx.setValue([5], for: [0x05])
        }

        try await engine.withTransaction { tx in
            try tx.clearRange(beginKey: [0x02], endKey: [0x05])
        }

        try await engine.withTransaction { tx in
            let v1 = try await tx.getValue(for: [0x01])
            let v2 = try await tx.getValue(for: [0x02])
            let v3 = try await tx.getValue(for: [0x03])
            let v4 = try await tx.getValue(for: [0x04])
            let v5 = try await tx.getValue(for: [0x05])
            #expect(v1 == [1])   // before range
            #expect(v2 == nil)   // begin inclusive
            #expect(v3 == nil)   // within range
            #expect(v4 == nil)   // within range
            #expect(v5 == [5])   // end exclusive
        }
    }

    // =========================================================================
    // MARK: - Flush Semantics
    //
    // PostgreSQL's getRange flushes the write buffer before executing SQL.
    // After flush, the buffer is empty. Subsequent getValue calls
    // will find no match in buffer and read from PostgreSQL instead.
    // =========================================================================

    @Test func flush_getValueAfterFlushReadsPostgreSQL() async throws {
        let engine = try await makeEngine()
        defer { await engine.waitUntilShutdown() }

        try await engine.withTransaction { tx in
            // Buffer has set(0x01, [10])
            try tx.setValue([10], for: [0x01])

            // getRange triggers flush → buffer is now empty, data is in PostgreSQL
            _ = try await collectRange(tx, begin: [0x00], end: [0xFF])

            // getValue: no match in (now empty) buffer → reads PostgreSQL → [10]
            let value = try await tx.getValue(for: [0x01])
            #expect(value == [10])
        }
    }

    @Test func flush_writesAfterFlushAreBuffered() async throws {
        let engine = try await makeEngine()
        defer { await engine.waitUntilShutdown() }

        try await engine.withTransaction { tx in
            try tx.setValue([10], for: [0x01])
            _ = try await collectRange(tx, begin: [0x00], end: [0xFF]) // flush

            // New writes go into a fresh buffer
            try tx.setValue([20], for: [0x02])
            try tx.clear(key: [0x01])

            // getValue for [0x01]: clear in buffer → nil
            let clearedAfterFlush = try await tx.getValue(for: [0x01])
            #expect(clearedAfterFlush == nil)

            // getValue for [0x02]: set in buffer → [20]
            let newAfterFlush = try await tx.getValue(for: [0x02])
            #expect(newAfterFlush == [20])
        }
    }

    @Test func flush_multipleFlushesAreIdempotent() async throws {
        let engine = try await makeEngine()
        defer { await engine.waitUntilShutdown() }

        try await engine.withTransaction { tx in
            try tx.setValue([10], for: [0x01])
            _ = try await collectRange(tx, begin: [0x00], end: [0xFF]) // flush 1

            try tx.setValue([20], for: [0x02])
            _ = try await collectRange(tx, begin: [0x00], end: [0xFF]) // flush 2

            try tx.setValue([30], for: [0x03])
            let range = try await collectRange(tx, begin: [0x00], end: [0xFF]) // flush 3

            #expect(range.count == 3)
            #expect(range[0].key == [0x01])
            #expect(range[1].key == [0x02])
            #expect(range[2].key == [0x03])
        }
    }

    @Test func flush_clearAfterFlushThenGetRange() async throws {
        let engine = try await makeEngine()
        defer { await engine.waitUntilShutdown() }

        try await engine.withTransaction { tx in
            try tx.setValue([10], for: [0x01])
            try tx.setValue([20], for: [0x02])
            _ = try await collectRange(tx, begin: [0x00], end: [0xFF]) // flush

            try tx.clear(key: [0x01]) // buffer: clear(0x01)
            let range = try await collectRange(tx, begin: [0x00], end: [0xFF]) // flush again

            // After second flush: PostgreSQL has [0x02] only
            #expect(range.count == 1)
            #expect(range[0].key == [0x02])
        }
    }

    // =========================================================================
    // MARK: - getValue / getRange Consistency
    // =========================================================================

    @Test func consistency_setClearSet() async throws {
        let engine = try await makeEngine()
        defer { await engine.waitUntilShutdown() }

        try await engine.withTransaction { tx in
            try tx.setValue([1], for: [0x01])
            try tx.clear(key: [0x01])
            try tx.setValue([2], for: [0x01])

            let value = try await tx.getValue(for: [0x01])
            #expect(value == [2])

            let range = try await collectRange(tx, begin: [0x00], end: [0xFF])
            #expect(range.count == 1)
            #expect(range[0].value == [2])
        }
    }

    @Test func consistency_clearRangeThenSet() async throws {
        let engine = try await makeEngine()
        defer { await engine.waitUntilShutdown() }

        try await engine.withTransaction { tx in
            try tx.setValue([10], for: [0x01])
            try tx.setValue([20], for: [0x02])
            try tx.setValue([30], for: [0x03])
        }

        try await engine.withTransaction { tx in
            try tx.clearRange(beginKey: [0x01], endKey: [0x04])
            try tx.setValue([99], for: [0x02])

            let v1 = try await tx.getValue(for: [0x01])
            let v2 = try await tx.getValue(for: [0x02])
            let v3 = try await tx.getValue(for: [0x03])
            #expect(v1 == nil)
            #expect(v2 == [99])
            #expect(v3 == nil)

            // getRange flushes: clearRange then set(0x02,99) applied to PostgreSQL
            let range = try await collectRange(tx, begin: [0x00], end: [0xFF])
            #expect(range.count == 1)
            #expect(range[0].key == [0x02])
            #expect(range[0].value == [99])
        }
    }

    @Test func consistency_overwriteAndClearRange() async throws {
        let engine = try await makeEngine()
        defer { await engine.waitUntilShutdown() }

        try await engine.withTransaction { tx in
            try tx.setValue([10], for: [0x01])
            try tx.setValue([20], for: [0x02])
        }

        try await engine.withTransaction { tx in
            try tx.setValue([99], for: [0x01])    // overwrite
            try tx.clearRange(beginKey: [0x01], endKey: [0x03])  // then clear range

            let v1 = try await tx.getValue(for: [0x01])
            let v2 = try await tx.getValue(for: [0x02])
            #expect(v1 == nil)
            #expect(v2 == nil)

            let range = try await collectRange(tx, begin: [0x00], end: [0xFF])
            #expect(range.count == 0)
        }
    }

    // =========================================================================
    // MARK: - Read-Your-Writes
    // =========================================================================

    @Test func readYourWritesWithinTransaction() async throws {
        let engine = try await makeEngine()
        defer { await engine.waitUntilShutdown() }

        let result = try await engine.withTransaction { tx -> ByteString? in
            try tx.setValue([0xFF], for: [0x42])
            return try await tx.getValue(for: [0x42])
        }
        #expect(result == [0xFF])
    }

    @Test func readYourWritesClearWithinTransaction() async throws {
        let engine = try await makeEngine()
        defer { await engine.waitUntilShutdown() }

        try await engine.withTransaction { tx in
            try tx.setValue([1], for: [0x50])
        }

        let result = try await engine.withTransaction { tx -> ByteString? in
            try tx.clear(key: [0x50])
            return try await tx.getValue(for: [0x50])
        }
        #expect(result == nil)
    }

    // =========================================================================
    // MARK: - Transaction Lifecycle
    //
    // PostgreSQL uses withTransaction for all operations.
    // The engine handles BEGIN/COMMIT/ROLLBACK automatically.
    // =========================================================================

    @Test func commitPersistsAcrossTransactions() async throws {
        let engine = try await makeEngine()
        defer { await engine.waitUntilShutdown() }

        try await engine.withTransaction { tx in
            try tx.setValue([42], for: [0x01])
        }

        let value = try await engine.withTransaction { tx in
            try await tx.getValue(for: [0x01])
        }
        #expect(value == [42])
    }

    @Test func withTransaction_errorCausesRollback() async throws {
        let engine = try await makeEngine()
        defer { await engine.waitUntilShutdown() }
        struct TransactionBodyFailure: Error {}

        do {
            try await engine.withTransaction { tx in
                try tx.setValue([42], for: [0x01])
                throw TransactionBodyFailure()
            }
        } catch is TransactionBodyFailure {}

        let rolledBackValue = try await engine.withTransaction { tx in
            try await tx.getValue(for: [0x01])
        }
        #expect(rolledBackValue == nil)
    }

    @Test func cancelledTransactionRejectsCommitAndDropsWrites() async throws {
        let engine = try await makeEngine()
        defer { await engine.waitUntilShutdown() }
        let transaction = try engine.createTransaction()
        try transaction.setValue([42], for: [0x01])
        try await transaction.cancel()

        do {
            try transaction.setValue([43], for: [0x02])
            Issue.record("Expected cancelled transaction write to throw")
        } catch let error as StorageError {
            #expect(error.code == .invalidOperation)
        } catch {
            Issue.record("Expected StorageError")
        }
        await #expect(throws: StorageError.self) {
            try await transaction.commit()
        }

        let value = try await engine.withTransaction { tx in
            try await tx.getValue(for: [0x01])
        }
        #expect(value == nil)
    }

    @Test func cancelledTransactionThrowsOnRead() async throws {
        let engine = try await makeEngine()
        defer { await engine.waitUntilShutdown() }
        let transaction = try engine.createTransaction()
        try await transaction.cancel()

        do {
            _ = try await transaction.getValue(for: [0x01])
            Issue.record("Expected error")
        } catch let error as StorageError {
            guard error.code == .invalidOperation else {
                Issue.record("Expected invalidOperation, got \(error)")
                return
            }
        }
    }

    @Test func cancelledTransactionReturnsErrorOnGetRange() async throws {
        let engine = try await makeEngine()
        defer { await engine.waitUntilShutdown() }
        let transaction = try engine.createTransaction()
        try await transaction.cancel()

        do {
            _ = try await transaction.collectRange(
                begin: [0x00],
                end: [0xFF]
            )
            Issue.record("Expected error")
        } catch let error as StorageError {
            guard error.code == .invalidOperation else {
                Issue.record("Expected invalidOperation, got \(error)")
                return
            }
        }
    }

    @Test func sequentialTransactions() async throws {
        let engine = try await makeEngine()
        defer { await engine.waitUntilShutdown() }

        for i: UInt8 in 0..<10 {
            try await engine.withTransaction { tx in
                try tx.setValue([i], for: [i])
            }
        }

        let range = try await engine.withTransaction { tx in
            try await collectRange(tx, begin: [0x00], end: [0xFF])
        }
        #expect(range.count == 10)
    }

    // =========================================================================
    // MARK: - getRange Reverse + Limit
    // =========================================================================

    @Test func getRange_reverseThenLimit() async throws {
        let engine = try await makeEngine()
        defer { await engine.waitUntilShutdown() }

        try await engine.withTransaction { tx in
            for i: UInt8 in 1...5 {
                try tx.setValue([i * 10], for: [i])
            }
        }

        let collected = try await engine.withTransaction { tx in
            try await collectRange(tx, begin: [0x01], end: [0x06], limit: 2, reverse: true)
        }
        // Last 2 items: [5]=50, [4]=40
        #expect(collected.count == 2)
        #expect(collected[0].key == [0x05])
        #expect(collected[0].value == [50])
        #expect(collected[1].key == [0x04])
        #expect(collected[1].value == [40])
    }

    @Test func getRange_limitForward() async throws {
        let engine = try await makeEngine()
        defer { await engine.waitUntilShutdown() }

        try await engine.withTransaction { tx in
            for i: UInt8 in 1...5 {
                try tx.setValue([i * 10], for: [i])
            }
        }

        let collected = try await engine.withTransaction { tx in
            try await collectRange(tx, begin: [0x01], end: [0x06], limit: 3, reverse: false)
        }
        #expect(collected.count == 3)
        #expect(collected[0].key == [0x01])
        #expect(collected[1].key == [0x02])
        #expect(collected[2].key == [0x03])
    }

    @Test func getRange_emptyResult() async throws {
        let engine = try await makeEngine()
        defer { await engine.waitUntilShutdown() }

        let collected = try await engine.withTransaction { tx in
            try await collectRange(tx, begin: [0x01], end: [0x05])
        }
        #expect(collected.count == 0)
    }

    // =========================================================================
    // MARK: - Ordering (BYTEA comparison)
    // =========================================================================

    @Test func byteOrdering() async throws {
        let engine = try await makeEngine()
        defer { await engine.waitUntilShutdown() }

        // Verify BYTEA comparison matches lexicographic ordering
        try await engine.withTransaction { tx in
            try tx.setValue([1], for: [0x00, 0x01])
            try tx.setValue([2], for: [0x00, 0xFF])
            try tx.setValue([3], for: [0x01, 0x00])
        }

        let results = try await engine.withTransaction { tx -> [(ByteString, ByteString)] in
            try await tx.collectRange(
                begin: [0x00], end: [0x02]
            )
        }
        #expect(results.count == 3)
        #expect(results[0].0 == [0x00, 0x01])
        #expect(results[1].0 == [0x00, 0xFF])
        #expect(results[2].0 == [0x01, 0x00])
    }

    @Test func blobOrderingMatchesLexicographic() async throws {
        let engine = try await makeEngine()
        defer { await engine.waitUntilShutdown() }

        try await engine.withTransaction { tx in
            // Insert keys that test BYTEA ordering
            try tx.setValue([1], for: [0x01, 0x02])
            try tx.setValue([2], for: [0x01])
            try tx.setValue([3], for: [0x01, 0x02, 0x03])
            try tx.setValue([4], for: [0x02])
        }

        let range = try await engine.withTransaction { tx in
            try await collectRange(tx, begin: [0x00], end: [0xFF])
        }
        // Shorter prefix comes first in lexicographic order
        #expect(range[0].key == [0x01])
        #expect(range[1].key == [0x01, 0x02])
        #expect(range[2].key == [0x01, 0x02, 0x03])
        #expect(range[3].key == [0x02])
    }

    // =========================================================================
    // MARK: - Tuple/Subspace Integration
    // =========================================================================

    @Test func subspaceRangeIsolation() async throws {
        let engine = try await makeEngine()
        defer { await engine.waitUntilShutdown() }
        let spaceA = Subspace("alpha")
        let spaceB = Subspace("beta")

        try await engine.withTransaction { tx in
            try tx.setValue([1], for: spaceA.pack(Tuple(Int64(1))))
            try tx.setValue([2], for: spaceA.pack(Tuple(Int64(2))))
            try tx.setValue([3], for: spaceB.pack(Tuple(Int64(1))))
        }

        let range = try await engine.withTransaction { tx in
            let (begin, end) = spaceA.range()
            return try await collectRange(tx, begin: begin, end: end)
        }
        #expect(range.count == 2)
    }

    // =========================================================================
    // MARK: - Nested Transactions
    // =========================================================================

    @Test func nestedTransactionReuse() async throws {
        let engine = try await makeEngine()
        defer { await engine.waitUntilShutdown() }

        try await engine.withTransaction { tx in
            try tx.setValue([1], for: [0x60])

            // Nested withTransaction should reuse the same transaction
            try await engine.withTransaction { innerTx in
                try innerTx.setValue([2], for: [0x61])
            }
        }

        let r1 = try await engine.withTransaction { tx in
            try await tx.getValue(for: [0x60])
        }
        let r2 = try await engine.withTransaction { tx in
            try await tx.getValue(for: [0x61])
        }
        #expect(r1 == [1])
        #expect(r2 == [2])
    }

    @Test func nestedWithTransaction_innerSeesOuterWrites() async throws {
        let engine = try await makeEngine()
        defer { await engine.waitUntilShutdown() }

        try await engine.withTransaction { outerTx in
            try outerTx.setValue([10], for: [0x01])

            try await engine.withTransaction { innerTx in
                try innerTx.setValue([20], for: [0x02])

                // Inner should see outer's writes
                let v1 = try await innerTx.getValue(for: [0x01])
                #expect(v1 == [10])
            }

            // Outer should see inner's writes
            let v2 = try await outerTx.getValue(for: [0x02])
            #expect(v2 == [20])
        }
    }

    @Test func nestedWithTransaction_errorInInner_propagatesToOuter() async throws {
        let engine = try await makeEngine()
        defer { await engine.waitUntilShutdown() }
        struct NestedTransactionBodyFailure: Error {}

        do {
            try await engine.withTransaction { outerTx in
                try outerTx.setValue([10], for: [0x01])

                try await engine.withTransaction { innerTx in
                    try innerTx.setValue([20], for: [0x02])
                    throw NestedTransactionBodyFailure()
                }
            }
            Issue.record("Expected error")
        } catch is NestedTransactionBodyFailure {}

        // Everything should be rolled back
        let v1 = try await engine.withTransaction { tx in
            try await tx.getValue(for: [0x01])
        }
        let v2 = try await engine.withTransaction { tx in
            try await tx.getValue(for: [0x02])
        }
        #expect(v1 == nil)
        #expect(v2 == nil)
    }

    @Test func multipleSequentialNestedTransactions() async throws {
        let engine = try await makeEngine()
        defer { await engine.waitUntilShutdown() }

        try await engine.withTransaction { outerTx in
            try outerTx.setValue([10], for: [0x01])

            try await engine.withTransaction { inner1 in
                try inner1.setValue([20], for: [0x02])
            }

            try await engine.withTransaction { inner2 in
                try inner2.setValue([30], for: [0x03])
                // Should see writes from both outer and inner1
                let v1 = try await inner2.getValue(for: [0x01])
                let v2 = try await inner2.getValue(for: [0x02])
                #expect(v1 == [10])
                #expect(v2 == [20])
            }
        }

        let results = try await engine.withTransaction { tx -> (ByteString?, ByteString?, ByteString?) in
            let v1 = try await tx.getValue(for: [0x01])
            let v2 = try await tx.getValue(for: [0x02])
            let v3 = try await tx.getValue(for: [0x03])
            return (v1, v2, v3)
        }
        #expect(results.0 == [10])
        #expect(results.1 == [20])
        #expect(results.2 == [30])
    }

    // =========================================================================
    // MARK: - Shutdown / Lifecycle
    // =========================================================================

    @Test func shutdown_idempotent() async throws {
        let engine = try await makeEngine()
        await engine.shutdown()
        await engine.shutdown()
    }

    @Test func readinessCheckVerifiesConnectionAndTable() async throws {
        let engine = try await makeEngine()
        defer { await engine.waitUntilShutdown() }

        let report = try await engine.checkReadiness()
        #expect(report.tableName == "kv_store")
        #expect(report.schemaManagement == .createIfNeeded)
    }

    // =========================================================================
    // MARK: - PostgreSQLRangeResult Error Path
    // =========================================================================

    @Test func rangeResult_errorThrowsOnIteration() async throws {
        let result = PostgreSQLRangeResult(error: StorageError.backendError("test"))
        var cursor = result.makeCursor()

        do {
            _ = try await cursor.next()
            Issue.record("Expected error to be thrown")
        } catch let error as StorageError {
            guard error.code == .backendFailure else {
                Issue.record("Expected backendError, got \(error)")
                return
            }
        }
    }

    // =========================================================================
    // MARK: - Concurrent Transactions (MVCC)
    //
    // PostgreSQL supports concurrent transactions via MVCC.
    // Multiple withTransaction calls can run in parallel.
    // =========================================================================

    @Test(.timeLimit(.minutes(1)))
    func concurrentTransactions_noBlocking() async throws {
        let engine = try await makeEngine()
        defer { await engine.waitUntilShutdown() }

        // Multiple concurrent withTransaction calls must all complete
        try await withThrowingTaskGroup(of: Void.self) { group in
            for i: UInt8 in 0..<20 {
                group.addTask {
                    try await engine.withTransaction { tx in
                        try tx.setValue([i], for: [i])
                    }
                }
            }
            try await group.waitForAll()
        }

        let range = try await engine.withTransaction { tx in
            try await collectRange(tx, begin: [0x00], end: [0xFF])
        }
        #expect(range.count == 20)
    }

    @Test(.timeLimit(.minutes(1)))
    func concurrentTransactions_differentKeys() async throws {
        let engine = try await makeEngine()
        defer { await engine.waitUntilShutdown() }

        // Concurrent writes to different keys should not interfere
        try await withThrowingTaskGroup(of: Void.self) { group in
            for i: UInt8 in 0..<10 {
                group.addTask {
                    try await engine.withTransaction { tx in
                        // Write to unique key and then read it back
                        try tx.setValue([i * 10], for: [0xA0 + i])
                    }
                }
            }
            try await group.waitForAll()
        }

        // Verify all writes are visible
        for i: UInt8 in 0..<10 {
            let value = try await engine.withTransaction { tx in
                try await tx.getValue(for: [0xA0 + i])
            }
            #expect(value == [i * 10])
        }
    }

    @Test(.timeLimit(.minutes(1)))
    func concurrentReadAndWrite() async throws {
        let engine = try await makeEngine()
        defer { await engine.waitUntilShutdown() }

        // Seed data
        try await engine.withTransaction { tx in
            try tx.setValue([42], for: [0x01])
        }

        // Concurrent reads + writes to different keys
        try await withThrowingTaskGroup(of: Void.self) { group in
            // Readers
            for _ in 0..<10 {
                group.addTask {
                    let value = try await engine.withTransaction { tx in
                        try await tx.getValue(for: [0x01])
                    }
                    #expect(value == [42])
                }
            }
            // Writers (different keys)
            for i: UInt8 in 0..<10 {
                group.addTask {
                    try await engine.withTransaction { tx in
                        try tx.setValue([i], for: [0xF0 + i])
                    }
                }
            }
            try await group.waitForAll()
        }
    }

    // =========================================================================
    // MARK: - Error Recovery
    // =========================================================================

    @Test func errorRecovery_transactionFailThenSucceed() async throws {
        let engine = try await makeEngine()
        defer { await engine.waitUntilShutdown() }
        struct TransactionBodyFailure: Error {}

        // Three consecutive failing transactions
        for _ in 0..<3 {
            do {
                try await engine.withTransaction { tx in
                    try tx.setValue([1], for: [0x01])
                    throw TransactionBodyFailure()
                }
            } catch is TransactionBodyFailure {}
        }

        // Must still work after repeated failures
        try await engine.withTransaction { tx in
            try tx.setValue([99], for: [0x01])
        }

        let value = try await engine.withTransaction { tx in
            try await tx.getValue(for: [0x01])
        }
        #expect(value == [99])
    }

    // =========================================================================
    // MARK: - Atomic Operations
    // =========================================================================

    @Test func atomicOp_addOnNewKey() async throws {
        let engine = try await makeEngine()
        defer { await engine.waitUntilShutdown() }

        // atomicOp(.add) on non-existent key: should create entry
        // Param = 5 as little-endian Int64
        var addend: Int64 = 5
        let param = withUnsafeBytes(of: &addend) { ByteString(Array($0)) }

        try await engine.withTransaction { tx in
            try tx.atomicOp(key: [0x01], param: param, mutationType: .add)
        }

        let result = try await engine.withTransaction { tx in
            try await tx.getValue(for: [0x01])
        }
        #expect(result != nil)
        if let result {
            #expect(result.count == 8)
            let value = result.withUnsafeBytes { $0.loadUnaligned(as: Int64.self) }
            #expect(value == 5) // 0 + 5 = 5
        }
    }

    @Test func atomicOp_addOnExistingKey() async throws {
        let engine = try await makeEngine()
        defer { await engine.waitUntilShutdown() }

        // Set initial value = 10 as little-endian Int64
        var initial: Int64 = 10
        let initialBytes = withUnsafeBytes(of: &initial) { ByteString(Array($0)) }

        try await engine.withTransaction { tx in
            try tx.setValue(initialBytes, for: [0x01])
        }

        // Add 7
        var addend: Int64 = 7
        let param = withUnsafeBytes(of: &addend) { ByteString(Array($0)) }

        try await engine.withTransaction { tx in
            try tx.atomicOp(key: [0x01], param: param, mutationType: .add)
        }

        let result = try await engine.withTransaction { tx in
            try await tx.getValue(for: [0x01])
        }
        #expect(result != nil)
        if let result {
            let value = result.withUnsafeBytes { $0.loadUnaligned(as: Int64.self) }
            #expect(value == 17) // 10 + 7 = 17
        }
    }

    @Test func atomicOp_addAccumulates() async throws {
        let engine = try await makeEngine()
        defer { await engine.waitUntilShutdown() }

        // Multiple sequential adds
        for i: Int64 in 1...5 {
            var addend = i
            let param = withUnsafeBytes(of: &addend) { ByteString(Array($0)) }
            try await engine.withTransaction { tx in
                try tx.atomicOp(key: [0x01], param: param, mutationType: .add)
            }
        }

        let result = try await engine.withTransaction { tx in
            try await tx.getValue(for: [0x01])
        }
        #expect(result != nil)
        if let result {
            let value = result.withUnsafeBytes { $0.loadUnaligned(as: Int64.self) }
            #expect(value == 15) // 1+2+3+4+5 = 15
        }
    }

    @Test func atomicOp_maxMinBitwiseApply() async throws {
        let engine = try await makeEngine()
        defer { await engine.waitUntilShutdown() }

        // The PostgreSQL backend implements every non-versionstamp mutation via a
        // row-locked read-modify-write that delegates to MutationType.apply. This
        // confirms that wiring for .max / .min / .bitOr; the arithmetic itself is
        // covered by MutationTypeApplyTests.

        try await engine.withTransaction { tx in
            try tx.setValue([42], for: [0x01])
        }

        // .max: existing 42 vs param 255 (little-endian) -> 255 wins.
        try await engine.withTransaction { tx in
            try tx.atomicOp(key: [0x01], param: [0xFF], mutationType: .max)
        }
        let maxResult = try await engine.withTransaction { tx in
            try await tx.getValue(for: [0x01])
        }
        #expect(maxResult == [0xFF])

        // .min: existing 255 vs param 42 -> 42 wins.
        try await engine.withTransaction { tx in
            try tx.atomicOp(key: [0x01], param: [42], mutationType: .min)
        }
        let minResult = try await engine.withTransaction { tx in
            try await tx.getValue(for: [0x01])
        }
        #expect(minResult == [42])

        // .bitOr: 0b0010_1010 (42) | 0b0001_0101 (21) = 0b0011_1111 (63).
        try await engine.withTransaction { tx in
            try tx.atomicOp(key: [0x01], param: [21], mutationType: .bitOr)
        }
        let orResult = try await engine.withTransaction { tx in
            try await tx.getValue(for: [0x01])
        }
        #expect(orResult == [63])
    }

    @Test func atomicOp_versionstampThrows() async throws {
        let engine = try await makeEngine()
        defer { await engine.waitUntilShutdown() }

        do {
            try await engine.withTransaction { tx in
                try tx.atomicOp(key: [0x01], param: [0x00], mutationType: .setVersionstampedKey)
            }
            Issue.record("Expected error for versionstamp")
        } catch let error as StorageError {
            guard error.code == .invalidOperation else {
                Issue.record("Expected invalidOperation, got \(error)")
                return
            }
        }
    }

    // =========================================================================
    // MARK: - Error Mapping (Static)
    // =========================================================================

    @Test func mapError_storageErrorPassthrough() {
        let original = StorageError.transactionConflict
        let mapped = PostgreSQLStorageEngine.mapError(original)
        if mapped.code == .transactionConflict {
            // pass
        } else {
            Issue.record("Expected passthrough, got \(mapped)")
        }
    }

    @Test func mapError_unknownErrorWrapped() {
        struct UnclassifiedBackendFailure: Error {}
        let mapped = PostgreSQLStorageEngine.mapError(UnclassifiedBackendFailure())
        if mapped.code == .backendFailure {
            // pass
        } else {
            Issue.record("Expected backendError, got \(mapped)")
        }
    }

    // =========================================================================
    // MARK: - Large Data
    // =========================================================================

    @Test func largeValue() async throws {
        let engine = try await makeEngine()
        defer { await engine.waitUntilShutdown() }

        let key: ByteString = [0x01]
        let value: ByteString = ByteString([UInt8](repeating: 0xAB, count: 100_000))

        try await engine.withTransaction { tx in
            try tx.setValue(value, for: key)
        }

        let result = try await engine.withTransaction { tx in
            try await tx.getValue(for: key)
        }
        #expect(result == value)
    }

    @Test func manyKeys() async throws {
        let engine = try await makeEngine()
        defer { await engine.waitUntilShutdown() }

        let count = 100
        // Use a dedicated prefix (0x50) to avoid collisions with other test suites
        let prefix: UInt8 = 0x50
        try await engine.withTransaction { tx in
            for i in 0..<count {
                let key = indexedKey(prefix: prefix, index: i)
                try tx.setValue([UInt8(i % 256)], for: key)
            }
        }

        let range = try await engine.withTransaction { tx in
            try await collectRange(tx, begin: [prefix, 0x00], end: [prefix + 1])
        }
        #expect(range.count == count)
    }

    @Test func batchedSetCrossesMaxBindRowsBoundary() async throws {
        let engine = try await makeEngine()
        defer { await engine.waitUntilShutdown() }

        let count = PostgreSQLStorageTransaction.maxBindRows + 1
        let prefix: UInt8 = 0x51

        try await engine.withTransaction { tx in
            for i in 0..<count {
                let key = indexedKey(prefix: prefix, index: i)
                try tx.setValue([UInt8(i % 256)], for: key)
            }
        }

        let range = try await engine.withTransaction { tx in
            try await collectRange(tx, begin: [prefix, 0x00], end: [prefix + 1])
        }
        #expect(range.count == count)
        #expect(range.first?.value == [0x00])
        #expect(range.last?.value == [UInt8((count - 1) % 256)])
    }

    @Test func batchedClearCrossesMaxBindRowsBoundary() async throws {
        let engine = try await makeEngine()
        defer { await engine.waitUntilShutdown() }

        let count = PostgreSQLStorageTransaction.maxBindRows + 1
        let prefix: UInt8 = 0x52

        try await engine.withTransaction { tx in
            for i in 0..<count {
                let key = indexedKey(prefix: prefix, index: i)
                try tx.setValue([UInt8(i % 256)], for: key)
            }
        }

        try await engine.withTransaction { tx in
            for i in 0..<count {
                let key = indexedKey(prefix: prefix, index: i)
                try tx.clear(key: key)
            }
        }

        let range = try await engine.withTransaction { tx in
            try await collectRange(tx, begin: [prefix, 0x00], end: [prefix + 1])
        }
        #expect(range.isEmpty)
    }

    private func indexedKey(prefix: UInt8, index: Int) -> ByteString {
        let indexBytes = withUnsafeBytes(of: UInt32(index).bigEndian) {
            Array($0)
        }
        return ByteString([prefix] + indexBytes)
    }
}
} // extension SerializedPostgreSQLStorageTests
