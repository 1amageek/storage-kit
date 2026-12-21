import Foundation

/// A declaration checked before installing any operations on a connection.
public struct RelationDefinition {
    public enum Failure: Error { case invalidName, invalidField, invalidOperation }
    public enum Kind: String { case integer = "INTEGER", text = "TEXT", real = "REAL", bytes = "BLOB" }
    public enum Field {
        case integer(String), text(String), real(String), bytes(String)
        var column: (String, Kind) {
            switch self {
            case .integer(let name): (name,.integer)
            case .text(let name): (name,.text)
            case .real(let name): (name,.real)
            case .bytes(let name): (name,.bytes)
            }
        }
    }
    public struct Operation {
        public let statement: String
        public let bindings: Int
        init(_ statement: String) {
            self.statement = statement
            bindings = statement.utf8.filter { $0 == 63 }.count
        }
    }
    public enum Condition {
        case equal(String), before(String), through(String), after(String), from(String), differs(String)
        case isText(String,String), present(String), constant(String,Int), among(String,[String])
    }
    public enum Change {
        case value(String), text(String,String), clear(String)
    }
    public enum Conflict {
        case fail, ignore, replace, merge([String]), increment([String]), minimum(String)
    }
    public enum Value {
        case argument, number(Int), text(String), null
    }

    let name: String
    let fields: [Field]
    let optional: Set<String>
    let singleton: Bool
    let references: [String:(String,String)]
    public let columns: [String]
    public let key: [String]

    public static func accepts(_ name: String) -> Bool {
        !name.isEmpty && name.utf8.count <= 128 && name.first?.isNumber == false &&
        name.utf8.allSatisfy { (65...90).contains($0) || (97...122).contains($0) || (48...57).contains($0) || $0 == 95 }
    }

    public init(_ name: String, _ fields: [Field], key: [String], optional: Set<String> = [],
                singleton: Bool = false, references: [String:(String,String)] = [:]) throws {
        let names = fields.map { $0.column.0 }
        guard Self.accepts(name), names.allSatisfy(Self.accepts),
              references.values.allSatisfy({ Self.accepts($0.0) && Self.accepts($0.1) }) else { throw Failure.invalidName }
        guard !key.isEmpty, Set(key).count == key.count, Set(names).count == names.count,
              Set(key).isSubset(of:names), optional.isSubset(of:names), optional.isDisjoint(with:key),
              Set(references.keys).isSubset(of:names),
              !singleton || (key == ["id"] && fields.first?.column.1 == .integer && names.first == "id")
        else { throw Failure.invalidField }
        self.name = name
        self.fields = fields
        self.key = key
        self.columns = names
        self.optional = optional
        self.singleton = singleton
        self.references = references
    }

    func checked(_ fields: [String]) throws -> String {
        guard !fields.isEmpty, Set(fields).count == fields.count, Set(fields).isSubset(of:columns)
        else { throw Failure.invalidField }
        return fields.joined(separator:",")
    }

    static func literal(_ text: String) throws -> String {
        guard text.utf8.count <= 256, !text.contains("?"), !text.contains(";"), !text.utf8.contains(0)
        else { throw Failure.invalidOperation }
        return "'" + text.replacingOccurrences(of:"'",with:"''") + "'"
    }

    func condition(_ clause:Condition, prefix:String = "") throws -> String {
        let field:String, predicate:String
        switch clause {
        case .equal(let f): (field,predicate) = (f,"=?")
        case .before(let f): (field,predicate) = (f,"<?")
        case .after(let f): (field,predicate) = (f,">?")
        case .through(let f): (field,predicate) = (f,"<=?")
        case .from(let f): (field,predicate) = (f,">=?")
        case .differs(let f): (field,predicate) = (f,"<>?")
        case .constant(let f,let n): (field,predicate) = (f,"=\(n)")
        case .isText(let f,let t): (field,predicate) = (f,try "=" + Self.literal(t))
        case .present(let f): (field,predicate) = (f," IS NOT NULL")
        case .among(let f,let values):
            guard !values.isEmpty else { throw Failure.invalidOperation }
            let list = try values.map(Self.literal)
            (field,predicate) = (f," IN (" + list.joined(separator:",") + ")")
        }
        return try prefix + checked([field]) + predicate
    }

    func selection(_ clauses:[Condition]) throws -> String {
        let tests = try clauses.map { try condition($0) }
        return tests.isEmpty ? "" : " WHERE " + tests.joined(separator:" AND ")
    }

    /// Selects a declared projection using bound predicate values.
    public func fetch(_ names:[String] = [], matching:[Condition] = [], order:[String] = [],
                      limit:Int? = nil) throws -> Operation {
        let projection = try checked(names.isEmpty ? columns : names)
        var query = "SELECT \(projection) FROM \(name)"
        query += try selection(matching)
        if !order.isEmpty { query += try " ORDER BY " + checked(order) }
        if let limit {
            guard limit > 0 else { throw Failure.invalidOperation }
            query += " LIMIT \(limit)"
        }
        return Operation(query)
    }

    public func remove(_ clauses:[Condition]) throws -> Operation {
        guard !clauses.isEmpty else { throw Failure.invalidOperation }
        return try Operation("DELETE FROM \(name)" + selection(clauses))
    }

    public func change(_ changes:[Change], matching:[Condition]) throws -> Operation {
        guard !matching.isEmpty else { throw Failure.invalidOperation }
        var names = [String]()
        let assignments = try changes.map { change -> String in
            switch change {
            case .value(let f): names.append(f); return f + "=?"
            case .text(let f, let t): names.append(f); return try f + "=" + Self.literal(t)
            case .clear(let f): names.append(f); return f + "=NULL"
            }
        }
        _ = try checked(names)
        guard Set(names).isDisjoint(with:key) else { throw Failure.invalidField }
        return try Operation("UPDATE \(name) SET " + assignments.joined(separator:",") + selection(matching))
    }

    public func insert(_ names:[String] = [], values:[Value] = [], conflict:Conflict = .fail) throws -> Operation {
        let selected = names.isEmpty ? columns : names
        let list = try checked(selected)
        let args = values.isEmpty ? Array(repeating:Value.argument,count:selected.count) : values
        guard args.count == selected.count, Set(key).isSubset(of:selected) else { throw Failure.invalidOperation }
        let bindings = try args.map { arg -> String in
            switch arg {
            case .argument: "?"
            case .number(let value): String(value)
            case .text(let value): try Self.literal(value)
            case .null: "NULL"
            }
        }
        let target = " INTO \(name)(\(list)) VALUES (" + bindings.joined(separator:",") + ")"
        let base = "INSERT" + target
        let merge = base + " ON CONFLICT(" + key.joined(separator:",") + ") DO "
        let changes:[String]
        let assignments:[String]
        switch conflict {
        case .fail: return Operation(base)
        case .replace: return Operation("INSERT OR REPLACE" + target)
        case .ignore: return Operation(merge + "NOTHING")
        case .merge(let names):
            changes = names
            assignments = names.map { "\($0)=excluded.\($0)" }
        case .increment(let names):
            changes = names
            assignments = names.map { "\($0)=\($0)+excluded.\($0)" }
        case .minimum(let f):
            changes = [f]
            assignments = ["\(f)=min(\(f),excluded.\(f))"]
        }
        _ = try checked(changes)
        guard Set(changes).isSubset(of:selected), Set(changes).isDisjoint(with:key) else { throw Failure.invalidField }
        return Operation(merge + "UPDATE SET " + assignments.joined(separator:","))
    }
}
