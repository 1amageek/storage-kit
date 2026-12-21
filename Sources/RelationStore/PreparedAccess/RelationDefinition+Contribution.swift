extension RelationDefinition {
    /// Compiles one contribution and its state merge for the same write transaction.
    /// Bind state keys, retained dimension, incoming flags, then the remaining group keys.
    public func contribution(
        flags: String, retaining dimension: String, totals: RelationDefinition,
        counters: [(name: String, required: Int, any: Int)]
    ) throws -> (increment: Operation, merge: Operation) {
        let names = counters.map(\.name)
        let extra = totals.key.filter { !key.contains($0) && $0 != dimension }
        let input = key + [dimension, flags] + extra
        let columns = totals.key + names
        _ = try checked(key + [dimension, flags])
        _ = try totals.checked(columns)
        guard Set(input).count == input.count, totals.key.contains(dimension),
              Set(columns) == Set(totals.columns), !names.isEmpty,
              fields.contains(where: { $0.column == (flags, .integer) }),
              totals.fields.filter({ names.contains($0.column.0) }).allSatisfy({ $0.column.1 == .integer }),
              counters.allSatisfy({ $0.required >= 0 && $0.any >= 0 && ($0.required | $0.any) > 0 })
        else { throw Failure.invalidField }
        let bindings = input.map { _ in "?" }.joined(separator:",")
        let match = key.map { "prior.\($0)=incoming.\($0)" }.joined(separator:" AND ")
        let group = totals.key.map { $0 == dimension ? "coalesce(prior.\($0),incoming.\($0))" : "incoming.\($0)" }
        let before = "coalesce(prior.\(flags),0)"
        let after = "(\(before)|incoming.\(flags))"
        let changes = counters.map { counter in
            func matches(_ value: String) -> String {
                let all = "(\(value)&\(counter.required))=\(counter.required)"
                let other = counter.any == 0 ? "" : " AND (\(value)&\(counter.any))<>0"
                return "(\(all)\(other))"
            }
            return matches(after) + "-" + matches(before)
        }
        let updates = names.map { "\($0)=\($0)+excluded.\($0)" }.joined(separator:",")
        let increment = Operation("""
            WITH incoming(\(input.joined(separator:","))) AS (VALUES(\(bindings)))
            INSERT INTO \(totals.name)(\(columns.joined(separator:",")))
            SELECT \((group + changes).joined(separator:",")) FROM incoming
            LEFT JOIN \(name) prior ON \(match) WHERE true
            ON CONFLICT(\(totals.key.joined(separator:","))) DO UPDATE SET \(updates)
            """)
        let placeholders = self.columns.map { _ in "?" }.joined(separator:",")
        let merge = Operation("""
            INSERT INTO \(name)(\(self.columns.joined(separator:","))) VALUES(\(placeholders))
            ON CONFLICT(\(key.joined(separator:","))) DO UPDATE SET \(flags)=\(flags)|excluded.\(flags)
            """)
        return (increment,merge)
    }
}
