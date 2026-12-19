import SQLiteLibrary
import StorageKit
#if canImport(Darwin)
import Darwin
#elseif canImport(Glibc)
import Glibc
#else
import Foundation
#endif

enum SpatialFunctions {
    static func install(on database: OpaquePointer) throws {
        guard sqlite3_compileoption_used("ENABLE_MATH_FUNCTIONS") == 0 else { return }
        let flags = SQLITE_UTF8 | SQLITE_DETERMINISTIC
        func require(_ status: Int32) throws {
            guard status == SQLITE_OK else {
                throw StorageError(code: .backendFailure, operation: .open, backend: .sqlite, message: "Spatial function registration failed (\(status))")
            }
        }
        // SQLite fixes arity at registration. Arguments borrow SQLite memory
        // only until the result has been copied back into the calling context.
        try require(sqlite3_create_function_v2(database, "pi", 0, flags, nil, { context, _, _ in
            sqlite3_result_double(context, Double.pi)
        }, nil, nil, nil))
        try require(sqlite3_create_function_v2(database, "sqrt", 1, flags, nil, { context, _, values in
            guard let value = values?[0], sqlite3_value_type(value) != SQLITE_NULL else { return }
            let number = sqlite3_value_double(value)
            if number >= 0 { sqlite3_result_double(context, number.squareRoot()) }
        }, nil, nil, nil))
        try require(sqlite3_create_function_v2(database, "sin", 1, flags, nil, { context, _, values in
            guard let value = values?[0], sqlite3_value_type(value) != SQLITE_NULL else { return }
            sqlite3_result_double(context, sin(sqlite3_value_double(value)))
        }, nil, nil, nil))
        try require(sqlite3_create_function_v2(database, "cos", 1, flags, nil, { context, _, values in
            guard let value = values?[0], sqlite3_value_type(value) != SQLITE_NULL else { return }
            sqlite3_result_double(context, cos(sqlite3_value_double(value)))
        }, nil, nil, nil))
        try require(sqlite3_create_function_v2(database, "atan2", 2, flags, nil, { context, _, values in
            guard let y = values?[0], let x = values?[1],
                  sqlite3_value_type(y) != SQLITE_NULL, sqlite3_value_type(x) != SQLITE_NULL else { return }
            sqlite3_result_double(context, atan2(sqlite3_value_double(y), sqlite3_value_double(x)))
        }, nil, nil, nil))
    }
}
