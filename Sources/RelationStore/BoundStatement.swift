import Foundation

/// Owned bindings for a transaction submitted to a synchronous SQL owner.
public struct BoundStatement: Codable, Sendable {
    public let sql: String
    public let arguments: [Parameter]
    public let expected: [[Parameter]]?

    public enum Parameter: Codable, Sendable {
        case text(String), integer(Int64), real(Double), null
        public var value: RelationStore.Value {
            switch self {
            case .integer(let n): .integer(n)
            case .real(let d): .real(d)
            case .text(let s): .text(s)
            case .null: .null
            }
        }
    }

    public init(_ sql: String, _ arguments: [Parameter], expecting: [[Parameter]]? = nil) {
        self.sql = sql
        self.arguments = arguments
        self.expected = expecting
    }
}

extension RelationStore {
    public func execute(_ statements: [BoundStatement]) throws {
        try write {
            for statement in statements {
                let expected = statement.expected ?? []
                let results = try rows(statement.sql, statement.arguments.map(\.value), limit: expected.count)
                guard results == expected.map({ $0.map(\.value) }) else { throw Failure.invalid }
            }
        }
    }
}
