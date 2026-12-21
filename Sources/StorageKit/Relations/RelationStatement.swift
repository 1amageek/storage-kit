extension RelationPlan {
    package struct Statement: Sendable {
        package let text: String
        package let arguments: [Value]
        package let columns: [Column]
        package let maximum: Int
        package var work: RelationWork? = nil
        package var inputs: [String] = []
        package var sortsByDistance = false
        package var keyWindow: UInt64? = nil
    }

    package func compile(postgres: Bool, partition: String = "", covered: Bool = false) throws -> [Statement] {
        try work?.charge(0)
        let statements = try compileStatements(postgres: postgres, partition: partition, covered: covered)
        guard let work else { return statements }
        guard !isMutation else { throw Failure.invalid }
        return statements.map { statement in
            var measured = statement
            measured.work = work
            return measured
        }
    }

    private func compileStatements(postgres: Bool, partition: String, covered: Bool) throws -> [Statement] {
        guard !scope.isEmpty, !scope.utf8.contains(0), !partition.utf8.contains(0),
              table.columns.first == .integer || table.columns.first == .text, table.columns.count <= 128,
              offset >= 0, !isMutation || (spatial == nil && offset == 0 && filters.isEmpty && matching.isEmpty && ownerKeys == nil) else { throw Failure.invalid }
        if refreshStatistics {
            guard case .create = action, !postgres, !covered else { throw Failure.unsupported }
        }
        if !sorting.isEmpty || after != nil {
            guard case .select = action, table.columns.first == .text, !sorting.isEmpty,
                  sorting.count <= 32, Set(sorting.map { $0.field }).count == sorting.count,
                  sorting.contains(where: { $0.field == 0 }), after == nil || after?.count == sorting.count,
                  after == nil || offset == 0 else { throw Failure.invalid }
        }
        let namespace = String(partition.utf8.count) + ":" + partition + scope
        let name: String
        if table.columns.first == .text {
            guard table.parent == nil, ownerKeys == nil, matching.isEmpty, spatial == nil,
                  table.columns.count <= 32 else { throw Failure.invalid }
            let signature = table.columns.map { column in
                switch column {
                case .text: "t"
                case .integer: "i"
                case .optionalInteger: "n"
                case .optionalReal: "r"
                case .real: "d"
                }
            }.joined()
            name = "storagekit_rows_\(table.number)_" + signature
        } else {
            name = "storagekit_relation_\(table.number)"
        }
        let integer = postgres ? "BIGINT" : "INTEGER"
        let text = postgres ? "TEXT COLLATE \"C\"" : "TEXT COLLATE BINARY"
        let keys = table.parent == nil ? "scope,c0" : "scope,c0,c1"
        var arguments = [Value]()
        func field(_ index: Int, in source: Table) throws -> String {
            guard source.columns.indices.contains(index) else { throw Failure.invalid }
            return "c" + String(index)
        }
        func bind(_ value: Value, _ column: Column) throws -> String {
            switch (value, column) {
            case (.text(let value), .text):
                guard (!postgres && !covered) || !value.utf8.contains(0) else { throw Failure.invalid }
            case (.real(let number), .optionalReal) where number.isFinite,
                 (.real(let number), .real) where number.isFinite: break
            case (.null, .optionalReal): break
            case (.integer, .integer), (.integer, .optionalInteger), (.null, .optionalInteger): break
            default: throw Failure.invalid
            }
            arguments.append(value)
            return (postgres ? "$" : "?") + String(arguments.count)
        }
        func condition(_ filter: Filter, _ source: Table, _ alias: String) throws -> String {
            let column = try field(filter.field, in: source)
            let op: String
            switch filter.comparison {
            case .equal: op = "="
            case .atMost: op = "<="
            case .atLeast: op = ">="
            case .greater: op = ">"
            case .less: op = "<"
            }
            guard filter.value != .null else { throw Failure.invalid }
            return try alias + "." + column + op + bind(filter.value, source.columns[filter.field])
        }
        func scopeKey() throws -> String {
            let value = try bind(.text(namespace), .text)
            return "(SELECT id FROM storagekit_scopes WHERE name=\(value))"
        }
        switch action {
        case .create(let unique, let indexes):
            let identity = postgres ? "BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY" : "INTEGER PRIMARY KEY"
            let options = postgres ? "" : " STRICT"
            let register = "CREATE TABLE IF NOT EXISTS storagekit_scopes(id \(identity),name \(text) NOT NULL UNIQUE)\(options)"
            let value = try bind(.text(namespace), .text)
            let admit = "INSERT INTO storagekit_scopes(name) VALUES(\(value)) ON CONFLICT(name) DO NOTHING"
            var parts = ["scope \(integer) NOT NULL REFERENCES storagekit_scopes(id)"]
            for (index, type) in table.columns.enumerated() {
                let kind = type == .text ? text : (type == .optionalReal || type == .real) ? (postgres ? "DOUBLE PRECISION" : "REAL") : integer
                parts.append("c\(index) " + kind + (type == .optionalInteger || type == .optionalReal ? "" : " NOT NULL"))
            }
            parts.append("PRIMARY KEY(\(keys))")
            if let parent = table.parent {
                guard table.columns.count > 1, table.columns[1] == .integer, parent != table.number else { throw Failure.invalid }
                parts.append("FOREIGN KEY(scope,c0) REFERENCES storagekit_relation_\(parent)(scope,c0)")
            }
            for index in unique { parts.append("UNIQUE(scope," + (try field(index, in: table)) + ")") }
            let suffix = postgres ? "" : " STRICT, WITHOUT ROWID"
            var statements = ["CREATE TABLE IF NOT EXISTS \(name)(\(parts.joined(separator: ",")))\(suffix)"]
            for (number, fields) in indexes.enumerated() {
                let list = try fields.map { try field($0, in: table) }.joined(separator: ",")
                guard !list.isEmpty else { throw Failure.invalid }
                // Tables with the same scalar signature may serve multiple
                // models. A declaration ordinal is local to a single model.
                let key = !postgres && table.columns.first == .text
                    ? "keys_" + fields.map(String.init).joined(separator: "_")
                    : "i" + String(number)
                statements.append("CREATE INDEX IF NOT EXISTS \(name)_\(key) ON \(name)(scope,\(list))")
            }
            if refreshStatistics { statements.append("ANALYZE \(name)") }
            let setup = [
                Statement(text: register, arguments: [], columns: [], maximum: 0),
                Statement(text: admit, arguments: arguments, columns: [], maximum: 0)
            ]
            return setup + statements.map { Statement(text: $0, arguments: [], columns: [], maximum: 0) }
        case .remove(let id):
            guard table.columns.first == .text, !id.isEmpty else { throw Failure.invalid }
            let key = try scopeKey()
            let identity = try bind(.text(id), .text)
            return [Statement(text: "DELETE FROM \(name) WHERE scope=\(key) AND c0=\(identity)",
                              arguments: arguments, columns: [], maximum: 0)]
        case .insert(let values), .replace(let values):
            guard values.count == table.columns.count else { throw Failure.invalid }
            var slots = [try scopeKey()]
            for (value, type) in zip(values, table.columns) { slots.append(try bind(value, type)) }
            var text = "INSERT INTO \(name) VALUES(\(slots.joined(separator: ",")))"
            if case .replace = action {
                guard table.columns.first == .text else { throw Failure.invalid }
                let assignments = values.indices.dropFirst().map { "c\($0)=excluded.c\($0)" }
                text += assignments.isEmpty ? " ON CONFLICT(scope,c0) DO NOTHING"
                    : " ON CONFLICT(scope,c0) DO UPDATE SET " + assignments.joined(separator: ",")
            }
            return [Statement(text: text,
                              arguments: arguments, columns: [], maximum: 0)]
        case .count, .select:
            // A covered lookup is a mapping, not a SQL-ordered result. The
            // owner checks and assembles the page in the requested rank order.
            let inputs = postgres && work != nil
                ? [name] + matching.map { "storagekit_relation_\($0.table.number)" } : []
            let packed = covered && ownerKeys != nil
            var clauses = [String]()
            var source = name + " p"
            var path = ""
            if packed {
                guard !postgres, let ownerKeys, !ownerKeys.isEmpty, ownerKeys.count <= 64,
                      ownerKeys.allSatisfy({ $0 >= 0 }), case .select(let fields, let limit) = action,
                      fields == [0,1], limit == ownerKeys.count, offset == 0, filters.isEmpty,
                      table.parent == nil, table.columns.count >= 2, table.columns[1] == .text
                else { throw Failure.unsupported }
                let scope = try bind(.text(namespace), .text)
                let ranks = try ownerKeys.map { "(" + (try bind(.integer($0), .integer)) + ")" }
                let blocks = Set(ownerKeys.map { $0 / 256 }).sorted()
                source = name + "_cover p CROSS JOIN (VALUES " + ranks.joined(separator:",") + ") r"
                path = "'$['||(CAST(r.column1 AS INTEGER)%256)||']'"
                guard let first = blocks.first, let last = blocks.last else { throw Failure.invalid }
                let restriction = last - first + 1 == Int64(blocks.count)
                    ? "p.block BETWEEN " + String(first) + " AND " + String(last)
                    : "p.block IN (" + blocks.map { String($0) }.joined(separator:",") + ")"
                clauses = ["p.scope=" + scope, restriction, "p.block=CAST(r.column1 AS INTEGER)/256"]
            } else {
                clauses.append("p.scope=" + (try scopeKey()))
            }
            func scalar(_ index: Int) throws -> String {
                let column = try field(index, in: table)
                return packed ? "json_extract(p.records,\(path)||'[\(index)]')" : "p." + column
            }
            if !packed, let ownerKeys {
                guard !ownerKeys.isEmpty, ownerKeys.count <= 1024 else { throw Failure.invalid }
                let keys = try ownerKeys.map { try bind(.integer($0), .integer) }
                clauses.append("p.c0 IN (" + keys.joined(separator: ",") + ")")
            }
            for filter in filters { clauses.append(try condition(filter, table, "p")) }
            for match in matching {
                guard match.table.parent == table.number else { throw Failure.invalid }
                if packed {
                    let child = path + "||'.\"" + String(match.table.number) + "\"'"
                    if match.filters.count == 1, let term = match.filters.first, term.field == 2,
                       term.comparison == .equal, case .text = term.value {
                        let value = try bind(term.value, .text)
                        clauses.append("instr(json_extract(p.children,\(child)),','||hex(\(value))||',')>0")
                    } else {
                        guard match.filters.count == 2, match.filters[0].field == 2,
                              match.filters[0].comparison == .atMost, match.filters[1].field == 3,
                              match.filters[1].comparison == .atLeast else { throw Failure.unsupported }
                        let high = try bind(match.filters[0].value, .integer)
                        let low = try bind(match.filters[1].value, .integer)
                        let ordinals = (0..<128).map { "(" + String($0) + ")" }.joined(separator:",")
                        let interval = child + "||'['||d.column1||']'"
                        clauses.append("EXISTS(SELECT 1 FROM (VALUES \(ordinals)) d WHERE json_extract(p.children,\(interval)||'[0]')<=\(high) AND json_extract(p.children,\(interval)||'[1]')>=\(low))")
                    }
                    continue
                }
                var predicates = ["d.scope=p.scope", "d.c0=p.c0"]
                for filter in match.filters { predicates.append(try condition(filter, match.table, "d")) }
                clauses.append("EXISTS(SELECT 1 FROM storagekit_relation_\(match.table.number) d WHERE " +
                               predicates.joined(separator: " AND ") + ")")
            }
            var ordering = table.parent == nil ? "p.c0" : "p.c0,p.c1"
            if let spatial {
                let lat = try scalar(spatial.latitude)
                let lon = try scalar(spatial.longitude)
                guard spatial.latitude != spatial.longitude, table.columns[spatial.latitude] == .optionalReal,
                      table.columns[spatial.longitude] == .optionalReal, spatial.center != nil || spatial.bounds != nil
                else { throw Failure.invalid }
                clauses += [lat + " IS NOT NULL", lon + " IS NOT NULL"]
                func number(_ value: Double) throws -> String { try bind(.real(value), .optionalReal) }
                if let b = spatial.bounds {
                    guard b.count == 4, (-180...180).contains(b[0]), (-180...180).contains(b[2]),
                          b[1] >= -90, b[3] <= 90, b[1] <= b[3] else { throw Failure.invalid }
                    let south = try number(b[1]), north = try number(b[3])
                    let west = try number(b[0]), east = try number(b[2])
                    clauses.append("\(lat) BETWEEN \(south) AND \(north)")
                    let conjunction = b[0] > b[2] ? " OR " : " AND "
                    clauses.append("(\(lon)>=\(west)" + conjunction + "\(lon)<=\(east))")
                }
                if let (y, x) = spatial.center {
                    guard (-90...90).contains(y), (-180...180).contains(x) else { throw Failure.invalid }
                    if let radius = spatial.radius {
                        guard radius.isFinite, radius >= 0 else { throw Failure.invalid }
                        let delta = min(180.0, radius / 6371000 * 180 / .pi) + 1e-9
                        let south = try number(y - delta), north = try number(y + delta)
                        clauses.append("\(lat) BETWEEN \(south) AND \(north)")
                    }
                    if case .count = action, spatial.radius == nil {
                        // Ordering does not change an unbounded count.
                        let from = " FROM \(source) WHERE " + clauses.joined(separator: " AND ")
                        return [Statement(text: "SELECT COUNT(*)" + from, arguments: arguments, columns: [.integer], maximum: 1, inputs: inputs)]
                    }
                    // The ranked page already defines the order. Only a radius
                    // predicate consumes center parameters on the covered path.
                    if !packed || spatial.radius != nil {
                        let cy = try number(y), cx = try number(x)
                        let dy = "sin((\(lat)-\(cy))*pi()/180.0/2.0)"
                        let dx = "sin((\(lon)-\(cx))*pi()/180.0/2.0)"
                        let h = "(\(dy)*\(dy)+cos(\(cy)*pi()/180.0)*cos(\(lat)*pi()/180.0)*\(dx)*\(dx))"
                        let clamped = postgres ? "least(1.0,greatest(0.0,\(h)))" : "min(1.0,max(0.0,\(h)))"
                        let distance = "(12742000.0*atan2(sqrt(\(clamped)),sqrt(1.0-\(clamped))))"
                        if let radius = spatial.radius {
                            let maximum = try number(radius)
                            clauses.append(distance + "<=" + maximum)
                        }
                        ordering = distance + "," + ordering
                    }
                } else if spatial.radius != nil { throw Failure.invalid }
            }
            if !sorting.isEmpty {
                var order = [String]()
                var equal = [String]()
                var alternatives = [String]()
                for (i,key) in sorting.enumerated() {
                    let column = try scalar(key.field)
                    let type = table.columns[key.field]
                    guard type == .text || type == .integer || type == .real else { throw Failure.unsupported }
                    order.append(column + (key.descending ? " DESC" : " ASC"))
                    if let after {
                        let parameter = try bind(after[i],type)
                        let comparison = column + (key.descending ? "<" : ">") + parameter
                        alternatives.append("(" + (equal + [comparison]).joined(separator:" AND ") + ")")
                        equal.append(column + "=" + parameter)
                    }
                }
                ordering = order.joined(separator:",")
                if after != nil { clauses.append("(" + alternatives.joined(separator:" OR ") + ")") }
            }
            let from = " FROM \(source) WHERE " + clauses.joined(separator: " AND ")
            if case .select(let fields, let limit) = action {
                guard !fields.isEmpty, limit > 0, limit <= 4096 else { throw Failure.invalid }
                let list = try fields.map { try scalar($0) }.joined(separator: ",")
                if packed {
                    return [Statement(text: "SELECT " + list + from + " LIMIT \(limit)",
                                      arguments: arguments, columns: fields.map { table.columns[$0] }, maximum: limit)]
                }
                // The primary key already orders an exact range in this scope.
                // A residual predicate may reject rows before LIMIT is filled.
                let primaryOrder = sorting.isEmpty || (sorting.count == 1 && sorting[0].field == 0)
                let bounded = primaryOrder && spatial == nil && matching.isEmpty && ownerKeys == nil &&
                    filters.allSatisfy { $0.field == 0 }
                let bound = bounded ? UInt64(offset) + UInt64(limit) : nil
                let order = ordering
                return [Statement(text: "SELECT " + list + from + " ORDER BY " + order + " LIMIT \(limit) OFFSET \(offset)",
                                  arguments: arguments, columns: fields.map { table.columns[$0] }, maximum: limit, inputs: inputs,
                                  sortsByDistance: spatial?.center != nil, keyWindow: bound)]
            }
            return [Statement(text: "SELECT COUNT(*)" + from, arguments: arguments, columns: [.integer], maximum: 1, inputs: inputs)]
        }
    }
}
