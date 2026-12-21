import Foundation
import SQLiteLibrary

/// A single synchronous owner. Statements borrow this connection only for
/// the duration of a call. The connection is never transferred between tasks.
public final class RelationStore {
    public enum Value: Equatable, Sendable {
        case integer(Int64), real(Double), text(String), bytes(Data), null
    }

    public enum Failure: Error {
        case invalid, excess, storage(Int32, String), rollback(Error, Error)
    }

    private let handle: OpaquePointer

    public init(path: String, readOnly: Bool = false, create: Bool = true) throws {
        var pointer: OpaquePointer?
        let mode = readOnly ? SQLITE_OPEN_READONLY : SQLITE_OPEN_READWRITE | (create ? SQLITE_OPEN_CREATE : 0)
        let result = sqlite3_open_v2(path, &pointer, mode, nil)
        guard result == SQLITE_OK, let pointer else {
            sqlite3_close_v2(pointer)
            throw Failure.storage(result, "open")
        }
        handle = pointer
        try perform("PRAGMA foreign_keys=ON")
        guard try rows("PRAGMA foreign_keys", limit: 1) == [[.integer(1)]] else { throw Failure.invalid }
        if readOnly {
            // SQLite establishes a snapshot at the first read, not at BEGIN.
            // Finalizing this read-only handle releases the snapshot.
            try perform("BEGIN")
            _ = try rows("SELECT rootpage FROM sqlite_schema LIMIT 1", limit: 1)
        }
    }

    deinit { sqlite3_close_v2(handle) }

    public func write<Result>(_ body: () throws -> Result) throws -> Result {
        try perform("BEGIN IMMEDIATE")
        do {
            let result = try body()
            try perform("COMMIT")
            return result
        } catch let reason {
            if sqlite3_get_autocommit(handle) == 0 {
                let status = sqlite3_exec(handle, "ROLLBACK", nil, nil, nil)
                guard status == SQLITE_OK else { throw Failure.rollback(reason, failure(status)) }
            }
            throw reason
        }
    }

    private func failure(_ code: Int32) -> Failure {
        .storage(code, String(cString: sqlite3_errmsg(handle)))
    }

    public func perform(_ statement: String, _ values: [Value] = []) throws {
        _ = try rows(statement, values, limit: 0)
    }

    public func rows(_ sql: String, _ values: [Value] = [], limit: Int) throws -> [[Value]] {
        try measuredRows(sql,values,limit:limit).rows
    }

    @_spi(Verification)
    public func measuredRows(_ sql: String, _ values: [Value] = [], limit: Int) throws -> (rows:[[Value]],steps:Int) {
        guard (0...100_000).contains(limit), !sql.utf8.contains(0), sql.utf8.count <= 81920 else { throw Failure.invalid }
        try Task.checkCancellation()
        var prepared: OpaquePointer?
        let status = sql.withCString { source in
            var tail: UnsafePointer<CChar>?
            let code = sqlite3_prepare_v2(handle, source, -1, &prepared, &tail)
            if code == SQLITE_OK, let tail, tail.pointee != 0 { return SQLITE_MISUSE }
            return code
        }
        defer { sqlite3_finalize(prepared) }
        guard status == SQLITE_OK else { throw failure(status) }
        guard let prepared, Int(sqlite3_bind_parameter_count(prepared)) == values.count else { throw Failure.invalid }
        // SQLite owns a copy after each bounded bind. The source pointers
        // expire before the first step and finalize releases all bound data.
        let copy = unsafeBitCast(-1, to: sqlite3_destructor_type.self)
        for (offset, value) in values.enumerated() {
            let slot = Int32(offset + 1)
            let result: Int32
            switch value {
            case .integer(let number): result = sqlite3_bind_int64(prepared, slot, number)
            case .real(let number):
                guard number.isFinite else { throw Failure.invalid }
                result = sqlite3_bind_double(prepared, slot, number)
            case .text(let text):
                guard !text.utf8.contains(0), text.utf8.count <= 2097152 else { throw Failure.invalid }
                result = sqlite3_bind_text(prepared, slot, text, -1, copy)
            case .bytes(let bytes):
                guard bytes.count <= 2097152 else { throw Failure.invalid }
                result = bytes.isEmpty ? sqlite3_bind_zeroblob(prepared, slot, 0) : bytes.withUnsafeBytes {
                    sqlite3_bind_blob(prepared, slot, $0.baseAddress, Int32($0.count), copy)
                }
            case .null: result = sqlite3_bind_null(prepared, slot)
            }
            guard result == SQLITE_OK else { throw failure(result) }
        }
        var rows = [[Value]]()
        var remaining = 64 * 1024 * 1024
        while true {
            try Task.checkCancellation()
            let step = sqlite3_step(prepared)
            if step == SQLITE_DONE { return (rows,Int(sqlite3_stmt_status(prepared, SQLITE_STMTSTATUS_VM_STEP, 0))) }
            guard step == SQLITE_ROW else { throw failure(step) }
            guard rows.count < limit else { throw Failure.excess }
            var row: [Value] = []
            for index in 0..<sqlite3_column_count(prepared) {
                let type = sqlite3_column_type(prepared, index)
                switch type {
                case SQLITE_INTEGER: row.append(.integer(sqlite3_column_int64(prepared, index)))
                case SQLITE_FLOAT: row.append(.real(sqlite3_column_double(prepared, index)))
                case SQLITE_NULL: row.append(.null)
                case SQLITE_TEXT, SQLITE_BLOB:
                    let length = Int(sqlite3_column_bytes(prepared, index))
                    remaining -= length
                    guard remaining >= 0 else { throw Failure.excess }
                    // Materialize before stepping again. SQLite invalidates
                    // its column view when advancing or finalizing the statement.
                    if type == SQLITE_TEXT {
                        guard let address = sqlite3_column_text(prepared, index),
                              let value = String(validating: UnsafeBufferPointer(start: address, count: length), as: UTF8.self)
                        else { throw Failure.invalid }
                        row.append(.text(value))
                    } else if length == 0 { row.append(.bytes(Data())) }
                    else {
                        guard let address = sqlite3_column_blob(prepared, index) else { throw Failure.invalid }
                        row.append(.bytes(Data(bytes: address, count: length)))
                    }
                default: throw Failure.invalid
                }
            }
            rows.append(row)
        }
    }
}
