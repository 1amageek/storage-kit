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

extension RelationDefinition {
    /// Deletes an ordered slice atomically, returning one marker per affected key.
    public func removePage(matching condition: Condition, order: [String], limit: Int) throws -> Operation {
        guard limit > 0, Set(key).isSubset(of:order) else { throw Failure.invalidOperation }
        let identity = try checked(key)
        let page = try fetch(key, matching:[condition], order:order, limit:limit)
        return Operation("DELETE FROM \(name) WHERE (\(identity)) IN (\(page.statement)) RETURNING 1 AS removed")
    }
}

extension RelationDefinition {
    /// Counts only up to the admission threshold without exporting identities.
    public func count(matching condition: Condition, upTo limit: Int) throws -> Operation {
        let page = try fetch(key, matching:[condition], limit:limit)
        return Operation("SELECT count(*) AS total FROM (\(page.statement))")
    }

    /// Deletes dependents of the next page of a two-part key in one scope.
    /// Bind the owning scope once. The parent page must remain unchanged
    /// until both operations complete in the calling transaction.
    public func removeDependents(of parent: Self, scope: String, member: String, limit: Int) throws -> Operation {
        _ = try checked([scope,member])
        guard parent.key == [scope,member], key.first == scope, limit > 0 else { throw Failure.invalidField }
        return Operation("""
            WITH owner(id) AS (VALUES(?))
            DELETE FROM \(name) WHERE \(scope)=(SELECT id FROM owner) AND \(member) IN
            (SELECT \(member) FROM \(parent.name) WHERE \(scope)=(SELECT id FROM owner) ORDER BY \(member) LIMIT \(limit))
            """)
    }
}

extension RelationDefinition {
    /// Tests membership without returning or sorting the requested identities.
    public func containsAll(upTo limit: Int) throws -> Operation {
        guard limit > 0, key.count == 1, fields.contains(where: { $0.column == (key[0], .text) })
        else { throw Failure.invalidField }
        return Operation("""
            SELECT NOT EXISTS(
              SELECT 1 FROM json_each(?) input
              WHERE input.key>=\(limit) OR input.type<>'text' OR NOT EXISTS(
                SELECT 1 FROM \(name) stored WHERE stored.\(key[0])=input.value)
            ) AS present
            """)
    }
}
