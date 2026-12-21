extension RelationDefinition {
    public indirect enum Constraint {
        case integers(String,[Int]), values(String,[String]), range(String,Int,Int)
        case all([Constraint]), any([Constraint]), missing(String), required(String)
    }
    func check(_ rule:Constraint) throws -> String {
        switch rule {
        case .integers(let f,let numbers):
            guard !numbers.isEmpty else { throw Failure.invalidOperation }
            return try checked([f]) + " IN (" + numbers.map(String.init).joined(separator:",") + ")"
        case .values(let f,let strings): return try condition(.among(f,strings))
        case .range(let f,let low,let high): return try checked([f]) + " BETWEEN \(low) AND \(high)"
        case .missing(let f): return try checked([f]) + " IS NULL"
        case .required(let f): return try condition(.present(f))
        case .all(let rules), .any(let rules):
            guard !rules.isEmpty else { throw Failure.invalidOperation }
            let separator: String
            if case .all = rule { separator = " AND " } else { separator = " OR " }
            return try "(" + rules.map(check).joined(separator:separator) + ")"
        }
    }

    /// Installs the schema without overwriting existing records.
    public func create(checks:[Constraint] = [], compact: Bool = true) throws -> Operation {
        var parts = fields.map { field in
            let (column,kind) = field.column
            var definition = column + " " + kind.rawValue
            if key == [column] {
                definition += " PRIMARY KEY"
                if singleton { definition += " CHECK(id=1)" }
            } else if !optional.contains(column) { definition += " NOT NULL" }
            if let link = references[column] {
                definition += " REFERENCES \(link.0)(\(link.1)) ON DELETE RESTRICT"
            }
            return definition
        }
        if key.count > 1 { parts.append("PRIMARY KEY(" + key.joined(separator:",") + ")") }
        for rule in checks { parts.append(try "CHECK(" + check(rule) + ")") }
        return Operation("CREATE TABLE IF NOT EXISTS \(name) (" + parts.joined(separator:", ") + ")" +
                         (compact && !singleton ? " WITHOUT ROWID" : ""))
    }

    public func index(_ title:String, _ names:[String], matching:[Condition] = []) throws -> Operation {
        guard Self.accepts(title) else { throw Failure.invalidName }
        let suffix = try selection(matching)
        guard !suffix.contains("?") else { throw Failure.invalidOperation }
        return try Operation("CREATE INDEX IF NOT EXISTS \(title) ON \(name)(" + checked(names) + ")" + suffix)
    }

    public var exists:Operation { Operation("SELECT 1 FROM pragma_table_info('\(name)') LIMIT 1") }
    public static var referencesEnabled:Operation { Operation("PRAGMA foreign_keys") }
    public var brokenReferences:Operation { Operation("PRAGMA foreign_key_check(\(name))") }

    /// Returns only the projected fields from a declared relationship.
    public func joined(_ fields:[String], to other:Self, on link:(String,String),
                       including:[String] = [], matching:[Condition] = [], related:[Condition] = [],
                       order:[String] = [], limit:Int) throws -> Operation {
        if !fields.isEmpty { _ = try checked(fields) }
        if !including.isEmpty { _ = try other.checked(including) }
        let projection = fields.map { "a."+$0 } + including.map { "b."+$0 }
        guard !projection.isEmpty, limit > 0, Set(fields).isDisjoint(with:including) else { throw Failure.invalidField }
        var query = "SELECT " + projection.joined(separator:",") + " FROM \(name) a CROSS JOIN \(other.name) b"
        query += try " ON a." + checked([link.0]) + "=b." + other.checked([link.1])
        let clauses = try matching.map { try condition($0,prefix:"a.") } + related.map { try other.condition($0,prefix:"b.") }
        if !clauses.isEmpty { query += " WHERE " + clauses.joined(separator:" AND ") }
        if !order.isEmpty { query += try " ORDER BY " + other.checked(order) }
        return Operation(query + " LIMIT \(limit)")
    }

    public func removeUnreferenced(by parent:Self, field:String) throws -> Operation {
        guard key.count == 1 else { throw Failure.invalidField }
        return try Operation("DELETE FROM \(name) WHERE \(key[0]) NOT IN (SELECT " +
            parent.checked([field]) + " FROM \(parent.name))")
    }

    public func property(_ field:String, in document:String, matching:[Condition]) throws -> Operation {
        guard Self.accepts(field) else { throw Failure.invalidField }
        return try Operation("SELECT json_extract(" + checked([document]) +
                             ",'$.\(field)') AS \(field) FROM \(name)" + selection(matching))
    }
}
