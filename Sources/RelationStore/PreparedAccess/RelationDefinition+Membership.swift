extension RelationDefinition {
    /// Resolves ordered text keys through primary-key probes, preserving repeated matches.
    public func matchingKeys() throws -> Operation {
        guard key.count == 1, fields.contains(where: { $0.column == (key[0], .text) }) else {
            throw Failure.invalidField
        }
        return Operation("""
            SELECT input.value AS identifier FROM json_each(?) input CROSS JOIN \(name) stored
            WHERE input.key<64 AND stored.\(key[0])=input.value ORDER BY input.key LIMIT 64
            """)
    }
}
