import StorageKit
import PostgresNIO
import Logging

/// Counts bounded logical inputs on the same transaction snapshot as the read.
struct RelationAdmission {
    let connection: PostgresConnection
    let logger: Logger
    let work: RelationWork

    func admit(_ statement: RelationPlan.Statement) async throws -> String {
        guard case .text(let scope) = statement.arguments.first, !statement.inputs.isEmpty else {
            throw RelationPlan.Failure.invalid
        }
        try work.charge(1)
        let settings = try await connection.query(
            "SELECT current_setting('statement_timeout'), current_setting('transaction_isolation')", logger: logger)
        var previous: String?
        for try await row in settings {
            let (timeout, isolation) = try row.decode((String, String).self)
            guard isolation == "serializable" || isolation == "repeatable read" else {
                throw RelationPlan.Failure.unsupported
            }
            previous = timeout
        }
        guard let previous else { throw RelationPlan.Failure.corrupt }
        if let bound = statement.keyWindow {
            try work.charge(bound)
            try await applyDeadline()
            return previous
        }
        for (index, source) in statement.inputs.enumerated() {
            try await applyDeadline()
            let limit = min(UInt64(Int64.max - 1), work.maximumUnits - work.units) + 1
            var bindings = PostgresBindings()
            bindings.append(scope)
            bindings.append(Int64(limit))
            let sql = "SELECT count(*) FROM (SELECT 1 FROM " + source +
                " WHERE scope=(SELECT id FROM storagekit_scopes WHERE name=$1) LIMIT $2) AS inputs"
            let rows = try await connection.query(PostgresQuery(unsafeSQL: sql, binds: bindings), logger: logger)
            var found = false
            for try await row in rows {
                let count = try row.decode(Int64.self)
                guard count >= 0 else { throw RelationPlan.Failure.corrupt }
                found = true
                try work.charge(UInt64(count))
                if index == 0, statement.sortsByDistance, count > 1 {
                    let levels = Int64.bitWidth - (count - 1).leadingZeroBitCount
                    for _ in 0..<levels { try work.charge(UInt64(count)) }
                }
            }
            guard found else { throw RelationPlan.Failure.corrupt }
        }
        try await applyDeadline()
        return previous
    }

    private func applyDeadline() async throws {
        try Task.checkCancellation()
        let remaining = min(work.remaining, .seconds(2_147_483)).components
        guard remaining.seconds >= 0 else { throw RelationWork.Failure.deadline }
        let milliseconds = remaining.seconds * 1000 + remaining.attoseconds / 1_000_000_000_000_000
        guard milliseconds > 0 else { throw RelationWork.Failure.deadline }
        let settings = try await connection.query(
            "SELECT set_config('statement_timeout', least(nullif(setting::bigint, 0), \(milliseconds))::text, true) FROM pg_settings WHERE name='statement_timeout'",
            logger: logger)
        var changed = false
        for try await _ in settings { changed = true }
        guard changed else { throw RelationPlan.Failure.unsupported }
    }

    func finish(_ previous: String) async throws {
        let restored = try await connection.query(
            "SELECT set_config('statement_timeout', \(previous), true)", logger: logger)
        for try await _ in restored {}
        try Task.checkCancellation()
        guard work.remaining > .zero else { throw RelationWork.Failure.deadline }
    }
}
