import Foundation
import SQLiteLibrary

/// Prepare mutations offline. Only the authenticated publication owner can
/// commit them, together with its checked cursor, in a storage transaction.
public enum PublicationStorage {
    public enum Failure: Error { case invalidInput, invalidStore, invalidBatch }
    public struct Member: Sendable, Equatable {
        public let id: String
        public let children: Int
        public init(id: String, children: Int) {
            self.id = id
            self.children = children
        }
    }

    public struct Frame: Sendable {
        public let schema: [String]
        public let entries: [[String]]
        public let destination: String
        public let reads, writes: Int
        public let validation: String
    }

    public struct Mount: Sendable {
        public let reader: [String:String]
        public let validation: String
        public let paged: Bool
    }

    public static func prepare(base: URL, file: URL, baseline: String, baselineDigest: String, revision: String,
        source: String, prefix: String, total: Int, postingFamily: String, pointFamily: String,
        incremental: Bool,
        projection: ([Member], [Member]) throws -> KeyProjection,
        placement: ([Member], [Member], Set<String>) throws -> BlockChanges,
        emit: (Frame) throws -> Void) throws -> Mount {
        for label in [baseline, baselineDigest, revision, source, prefix, postingFamily, pointFamily] {
            guard !label.isEmpty, label.utf8.count <= 128,
                  label.utf8.allSatisfy({ (48...58).contains($0) || (97...122).contains($0) || $0 == 95 })
            else { throw Failure.invalidInput }
        }
        guard pointFamily.hasPrefix(postingFamily), total > 0, source != prefix, source.hasPrefix("pub_"), prefix.hasPrefix("pub_") else {
            throw Failure.invalidInput
        }
        let delta = prefix + "changes"
        var handle: OpaquePointer?
        let uri = file.absoluteString + "?immutable=1"
        guard sqlite3_open_v2(uri, &handle, SQLITE_OPEN_READONLY | SQLITE_OPEN_URI, nil) == SQLITE_OK,
              let db = handle else { throw Failure.invalidStore }
        defer { sqlite3_close(db) }
        let old = base.absoluteString.replacingOccurrences(of: "'", with: "''")
        guard sqlite3_exec(db, "ATTACH DATABASE '\(old)?immutable=1' AS previous", nil, nil, nil) == SQLITE_OK
            else { throw Failure.invalidStore }
        func scan(_ sql: String, _ body: (OpaquePointer) throws -> Void) throws {
            var query: OpaquePointer?
            guard sqlite3_prepare_v2(db, sql, -1, &query, nil) == SQLITE_OK, let query else { throw Failure.invalidStore }
            defer { sqlite3_finalize(query) }
            while true {
                switch sqlite3_step(query) {
                case SQLITE_ROW: try body(query)
                case SQLITE_DONE: return
                default: throw Failure.invalidStore
                }
            }
        }
        func members(_ store: String) throws -> [Member] {
            var result = [Member]()
            try scan("""
                SELECT p.c0,p.c1,
                (SELECT count(*) FROM \(store).storagekit_relation_102 c WHERE c.scope=p.scope AND c.c0=p.c0)
                +(SELECT count(*) FROM \(store).storagekit_relation_103 c WHERE c.scope=p.scope AND c.c0=p.c0)
                FROM \(store).storagekit_relation_101 p WHERE p.scope=1 ORDER BY p.c0
                """) { row in
                guard sqlite3_column_int64(row,0) == result.count else { throw Failure.invalidStore }
                result.append(Member(id:String(cString:sqlite3_column_text(row,1)),
                                     children:Int(sqlite3_column_int64(row,2))))
            }
            return result
        }
        let previous = incremental ? try members("previous") : []
        let target = try members("main")
        var excluded = [String]()
        if !incremental {
            try scan("""
                WITH old AS (SELECT p.key k, t.key IS NULL removed FROM previous.kv_store p
                  LEFT JOIN main.kv_store t ON t.key=p.key),
                runs AS (SELECT k,removed,sum(1-removed) OVER (ORDER BY k) grp FROM old)
                SELECT hex(min(k)),hex(max(k)) FROM runs WHERE removed GROUP BY grp
                """) { row in
                let lower = String(cString: sqlite3_column_text(row,0))
                let upper = String(cString: sqlite3_column_text(row,1))
                excluded.append("k.key NOT BETWEEN X'\(lower)' AND X'\(upper)'")
            }
        }
        var retained = excluded.isEmpty ? "1" : excluded.joined(separator:" AND ")
        var pages: StableKeys?
        var transformation: KeyProjection?
        func hex(_ bytes: Data) -> String {
            bytes.map { String(format:"%02X",$0) }.joined()
        }
        var layers = KeyDirectory()
        var flat: (views:[String],point:String,window:String)?
        var directory = [String:AddressRuns]()
        var inherited = [String:AddressRuns]()
        if incremental {
            let parentFile = base.deletingLastPathComponent().appendingPathComponent("reader.json")
            let hasParent: Bool
            if FileManager.default.fileExists(atPath:parentFile.path) {
                let settings = try JSONDecoder().decode([String:String].self,from:Data(contentsOf:parentFile))
                hasParent = settings["owner"] == source
                if hasParent {
                    guard let data = settings["addressRuns"] else { throw Failure.invalidStore }
                    guard let owners = settings["keyDirectory"] else { throw Failure.invalidStore }
                    layers = try JSONDecoder().decode(KeyDirectory.self,from:Data(owners.utf8))
                    guard !layers.leaves.isEmpty else { throw Failure.invalidStore }
                    inherited = try JSONDecoder().decode([String:AddressRuns].self,from:Data(data.utf8))
                    for entry in inherited.values.flatMap(\.runs) {
                        guard entry.table.range(of:"^pub_[0-9a-f]{64}_storagekit_relation_10[123](_cover)?(_changes)?$",options:.regularExpression) != nil else {
                            throw Failure.invalidStore
                        }
                    }
                }
            } else { hasParent = false }
            let rule = try projection(previous,target)
            let pattern = hex(Data((revision+"|").utf8))
            try scan("SELECT hex(substr(key,1,instr(key,X'\(pattern)')-1)) FROM main.kv_store WHERE instr(key,X'\(pattern)')>0 LIMIT 1") { row in
                let stem = String(cString:sqlite3_column_text(row,0))
                let old = stem + hex(Data((baseline+"|").utf8))
                let new = stem + pattern
                pages = StableKeys(source:source,prefix:prefix,prior:old,current:new,instruction:hex(rule.descriptor), requiresDecoding:hasParent || !rule.windows.isEmpty, windows:rule.windows)
                transformation = rule
            }
            guard let keys = pages else { throw Failure.invalidStore }
            retained = "(k.key<\(keys.priorNamespace) OR k.key>=X'\(keys.prior)FF')"
            layers = try layers.extending(keys,projection:rule)
        }
        let direct = prefix + (pages == nil ? "storagekit_kv" : "storagekit_direct")
        let visible = incremental ? " WHERE length(value)>0" : ""
        let root = layers.leaves.last.map { String($0.table.dropLast("storagekit_kv".count)) } ?? source
        var schema = [
            "CREATE TABLE \(delta)(key BLOB PRIMARY KEY,value BLOB NOT NULL) WITHOUT ROWID",
            "CREATE TABLE \(prefix)storagekit_metadata(key TEXT PRIMARY KEY,value TEXT NOT NULL) WITHOUT ROWID",
            "INSERT INTO \(prefix)storagekit_metadata SELECT key,value FROM \(source)storagekit_metadata WHERE key NOT IN ('verifiedPublication','coveredPublication','postingPages')",
            "CREATE VIEW \(prefix)storagekit_conflicts AS SELECT * FROM \(root)storagekit_conflicts",
            "CREATE VIEW \(prefix)storagekit_conflict_versions AS SELECT * FROM \(root)storagekit_conflict_versions"
        ]
        if let pages {
            schema.removeFirst()
            schema.insert(contentsOf:layers.storage(pages),at:0)
        }
        if layers.leaves.count <= 1 {
            schema.insert(
            """
            CREATE VIEW \(direct) AS SELECT key,value FROM \(delta) \(visible)
            UNION ALL SELECT k.key,k.value FROM \(source)storagekit_kv k WHERE \(retained)
            AND NOT EXISTS(SELECT 1 FROM \(delta) d WHERE d.key=k.key)
            """, at: incremental ? 3 : 1)
            schema += pages?.views ?? []
        }
        var initial = true
        func append(_ sql: [String], entries: [[String]] = [], destination: String? = nil,
                    reads: Int, writes: Int, validation: String = "1") throws {
            let statements = initial ? schema + sql : sql
            guard statements.allSatisfy({ $0.utf8.count <= 81920 }) else { throw Failure.invalidBatch }
            try emit(Frame(schema:statements, entries:entries, destination:destination ?? delta,
                reads:reads, writes:writes, validation:validation))
            initial = false
        }
        var entries = [[String]]()
        var count = 0
        let alias = try pages.flatMap { try layers.physicalNamespace($0) }
        let entryTable = delta
        func flush() throws {
            if entries.isEmpty { return }
            try append([], entries: entries, destination:entryTable, reads:3*entries.count, writes:2*entries.count)
            entries.removeAll(keepingCapacity: true)
            count = 0
        }
        func add(_ key: Data, _ value: Data) throws {
            var address = key
            if let alias, key.starts(with:alias.logical) {
                address.replaceSubrange(0..<alias.logical.count,with:alias.physical)
            }
            let pair = [address.base64EncodedString(),value.base64EncodedString()]
            let size = pair[0].count + pair[1].count + 10
            if entries.count >= 256 || count + size > 1_850_000 { try flush() }
            entries.append(pair)
            count += size
        }
        func bytes(_ row: OpaquePointer, _ index: Int32) throws -> Data {
            let length = Int(sqlite3_column_bytes(row,index))
            guard sqlite3_column_type(row,index)==SQLITE_BLOB else { throw Failure.invalidStore }
            if length == 0 { return Data() }
            guard let data = sqlite3_column_blob(row,index) else { throw Failure.invalidStore }
            return Data(bytes:data,count:length)
        }
        var skip = ""
        if let pages, let transformation {
            let prior = pages.priorNamespace
            let current = pages.namespace
            skip = " AND (t.key<\(current) OR t.key>=X'\(pages.current)FF')"
            let suffix = pages.current.count/2+1
            try scan("""
                SELECT t.key,t.value,b.value FROM main.kv_store t
                LEFT JOIN previous.kv_store b ON b.key=CAST(\(prior)||substr(t.key,\(suffix)) AS BLOB)
                WHERE t.key>=\(current) AND t.key<X'\(pages.current)FF'
                """) { row in
                let value = try bytes(row,1)
                if sqlite3_column_type(row,2) != SQLITE_NULL {
                    let key = try bytes(row,0)
                    if pages.containsWindow(key.suffix(from:suffix-1)) { return }
                    let original = try bytes(row,2)
                    let projected = try transformation.restore(transformation.descriptor + original)
                    if projected == value { return }
                }
                try add(bytes(row,0), value)
            }
            try scan("""
                SELECT CAST(\(current)||substr(b.key,\(suffix)) AS BLOB) FROM previous.kv_store b
                WHERE b.key>=\(prior) AND b.key<X'\(pages.prior)FF' AND NOT EXISTS(
                 SELECT 1 FROM main.kv_store t WHERE t.key=CAST(\(current)||substr(b.key,\(suffix)) AS BLOB))
                """) { row in try add(bytes(row,0), Data()) }
        }
        try scan("""
            SELECT t.key,t.value FROM main.kv_store t LEFT JOIN previous.kv_store p ON t.key=p.key
            WHERE p.value IS NOT t.value \(skip) ORDER BY t.key
            """) { row in try add(bytes(row,0),bytes(row,1)) }
        if let pages {
            try scan("""
                SELECT b.key FROM previous.kv_store b
                WHERE (b.key<\(pages.priorNamespace) OR b.key>=X'\(pages.prior)FF')
                 AND NOT EXISTS(SELECT 1 FROM main.kv_store t WHERE t.key=b.key)
                """) { row in try add(bytes(row,0),Data()) }
        }
        try flush()
        let tables = ["storagekit_scopes","storagekit_relation_101","storagekit_relation_102","storagekit_relation_103"]
        var parents: RelationDelta?
        var changedRanks = Set<Int>()
        var childCounts = [Int:Int]()
        var childRows = [Int:String]()
        for (i,table) in tables.enumerated() {
            let differential = incremental && i > 0
            let destination = prefix + table + (differential ? "_changes" : "")
            var relation = RelationDelta(table:table, parent:i == 1,
                columns:["","c1,c2,c3,c4,c5,c6","c1,c2,c3","c1,c2"][i],
                source:source, destination:destination)
            relation.previous = inherited[table] ?? AddressRuns()
            var definitions = [String]()
            try scan("SELECT sql FROM sqlite_schema WHERE tbl_name='\(table)' AND sql IS NOT NULL ORDER BY rowid") { row in
                let definition = String(cString: sqlite3_column_text(row,0))
                guard (definition.hasPrefix("CREATE TABLE \(table)(") || definition.hasPrefix("CREATE INDEX \(table)_i")),
                      !definition.contains(";") else { throw Failure.invalidStore }
                var ddl = definition.replacingOccurrences(of:"storagekit_",with:prefix + "storagekit_")
                if differential {
                    ddl = ddl.replacingOccurrences(of:prefix + table, with:destination)
                    // An inherited parent lives in the mounted view. Completeness
                    // is checked against the import before the plan can be signed.
                    if i > 1, definition.hasPrefix("CREATE TABLE") {
                        let reference = ",FOREIGN KEY(scope,c0) REFERENCES \(prefix)storagekit_relation_101(scope,c0)"
                        guard ddl.contains(reference) else { throw Failure.invalidStore }
                        ddl = ddl.replacingOccurrences(of:reference,with:"")
                    }
                }
                definitions.append(ddl)
            }
            guard definitions.count == [1,4,2,2][i] else { throw Failure.invalidStore }
            if differential {
                let pool = "publication_"+table
                definitions = definitions.map {
                    $0.replacingOccurrences(of:destination,with:pool)
                        .replacingOccurrences(of:"CREATE TABLE ",with:"CREATE TABLE IF NOT EXISTS ")
                        .replacingOccurrences(of:"CREATE INDEX ",with:"CREATE INDEX IF NOT EXISTS ")
                        .replacingOccurrences(of:"scope INTEGER NOT NULL REFERENCES \(prefix)storagekit_scopes(id)",with:"scope TEXT NOT NULL")
                }
                definitions.append("CREATE VIEW \(destination) AS SELECT 1 AS scope,c0,\(relation.columns) FROM \(pool) WHERE scope='\(destination)'")
            }
            try append(definitions,reads:128,writes:256)
            let insert = "INSERT INTO " + (differential ? "publication_"+table : destination) + " VALUES"
            var values = [String]()
            var size = insert.utf8.count
            func emitValues(_ close: [String] = []) throws {
                if values.isEmpty && close.isEmpty { return }
                let statements = values.isEmpty ? [] : [insert + values.joined(separator:",")]
                try append(statements + close, reads:values.count*4 + 128, writes:values.count*[2,5,2,2][i] + 32)
                values.removeAll(keepingCapacity:true)
                size = insert.utf8.count
            }
            var rows = 0
            let query = differential ? relation.comparison : "SELECT * FROM \(table) ORDER BY 1,2"
            try scan(query) { row in
                rows += 1
                if incremental && sqlite3_column_int64(row,0) != 1 { throw Failure.invalidStore }
                if i >= 2 {
                    let rank = Int(sqlite3_column_int64(row,1))
                    guard (0..<total).contains(rank) else { throw Failure.invalidStore }
                    childCounts[rank, default:0] += 1
                }
                if differential, try relation.retain(row, rank:sqlite3_column_int64(row,1)) { return }
                if differential { changedRanks.insert(Int(sqlite3_column_int64(row,1))) }
                var fields = [String]()
                for column in 0..<(sqlite3_column_count(row) - (differential ? 3 : 0)) {
                    switch sqlite3_column_type(row,column) {
                    case SQLITE_INTEGER: fields.append(differential && column == 0 ? "'\(destination)'" : String(sqlite3_column_int64(row,column)))
                    case SQLITE_FLOAT:
                        let number = sqlite3_column_double(row,column)
                        guard number.isFinite else { throw Failure.invalidStore }
                        fields.append(String(number))
                    case SQLITE_NULL: fields.append("NULL")
                    case SQLITE_TEXT:
                        let value = String(cString: sqlite3_column_text(row,column))
                        guard value.utf8.count == sqlite3_column_bytes(row,column) else { throw Failure.invalidStore }
                        fields.append("'" + value.replacingOccurrences(of:"'",with:"''") + "'")
                    default: throw Failure.invalidStore
                    }
                }
                let value = "(" + fields.joined(separator:",") + ")"
                if values.count >= 384 || size + value.utf8.count + 1 > 81920 { try emitValues() }
                values.append(value)
                size += value.utf8.count + 1
            }
            let close = differential ? ["CREATE VIEW \(prefix)\(table) AS " + relation.rows()] : []
            try emitValues(close)
            if differential {
                if i > 1 { childRows[i] = "(" + relation.rows(forParent:true) + ")" }
            }
            if differential { directory[table] = relation.addresses }
            if i == 1 { parents = relation }
            if i == 1 && rows != total { throw Failure.invalidStore }
        }
        guard incremental else { return Mount(reader:[:], validation:"1", paged:false) }
        guard let parents, target.count == total, changedRanks.allSatisfy(target.indices.contains) else { throw Failure.invalidStore }
        let changes = try placement(previous,target,Set(changedRanks.map { target[$0].id }))
        guard changes.positions.count == total, changes.sourceCount == previous.count else { throw Failure.invalidStore }
        var names = [String]()
        try scan("SELECT name FROM previous.storagekit_scopes UNION ALL SELECT name FROM main.storagekit_scopes") {
            names.append(String(cString:sqlite3_column_text($0,0)).replacingOccurrences(of:"'",with:"''"))
        }
        guard names.count == 2, names[0].hasSuffix("|"+baseline), names[1].hasSuffix("|"+revision) else {
            throw Failure.invalidStore
        }
        let cover = "storagekit_relation_101_cover"
        let blocks = try CoverDirectory(changes,previous:inherited[cover] ?? AddressRuns(),source:source,
            destination:prefix+cover+"_changes",old:names[0],new:names[1])
        directory[cover] = blocks.addresses
        try prepareBlocks(changes, source:source, prefix:prefix, old:names[0], new:names[1],
                          directory:blocks,parents:parents, children:childRows, counts:childCounts, emit:emit)
        if layers.leaves.count > 1, let pages, let transformation {
            let resolved = try layers.mount(pages,width:transformation.width,blocks:blocks.addresses)
            flat = resolved
            try append(resolved.views,reads:128,writes:32)
        }
        var reader = [String:String]()
        if let pages {
            try scan("""
              SELECT hex(min(k)) FROM (
                SELECT t.key AS k FROM main.kv_store t LEFT JOIN previous.kv_store b ON b.key=t.key
                WHERE b.value IS NOT t.value
                UNION ALL SELECT b.key FROM previous.kv_store b WHERE NOT EXISTS(
                SELECT 1 FROM main.kv_store t WHERE t.key=b.key))
              """) { row in
                reader = pages.statements(minimum:String(cString:sqlite3_column_text(row,0)))
            }
        }
        let encoder = JSONEncoder()
        encoder.outputFormatting = [.sortedKeys]
        if let flat {
            reader["SELECT value FROM storagekit_kv WHERE key = ?"] = flat.point
            reader["rangeSource"] = flat.window
            for key in Array(reader.keys) {
                if key.hasPrefix("unchanged:") { reader.removeValue(forKey:key) }
                if key.hasPrefix("SELECT key, "), key.contains(" FROM storagekit_kv WHERE ") {
                    reader[key] = key.replacingOccurrences(of:"length(value) AS value_size",with:"value")
                        .replacingOccurrences(of:" FROM storagekit_kv ",with:" FROM (#window) ")
                        .replacingOccurrences(of:"key >= ? AND key < ?",with:"key >= ?1 AND key < ?2")
                }
            }
        }
        reader["keyDirectory"] = String(decoding:try encoder.encode(layers),as:UTF8.self)
        reader["addressRuns"] = String(decoding:try encoder.encode(directory),as:UTF8.self)
        reader["instruction"] = transformation?.descriptor.base64EncodedString()
        let validation = """
        EXISTS(SELECT 1 FROM \(prefix)storagekit_scopes WHERE id=1 AND name='\(names[1])')
        AND EXISTS(SELECT 1 FROM \(source)storagekit_metadata m JOIN \(source)checkpoint c ON c.id=1
          WHERE m.key='coveredPublication' AND m.value='\(baseline):\(baselineDigest):\(previous.count):'||c.position)
        """
        return Mount(reader:reader,validation:validation,paged:pages != nil)
    }
}
