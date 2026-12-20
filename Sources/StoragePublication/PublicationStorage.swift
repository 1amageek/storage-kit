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
        var excluded = [String]()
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
        let retained = excluded.isEmpty ? "1" : excluded.joined(separator:" AND ")
        let pageKey = "instr(t.key,CAST('\(revision)|' AS BLOB))"
        let suffixOffset = revision.utf8.count + 1
        // Scope names dominate the high-cardinality postings. Date nodes,
        // geographic cells, rank blocks and common filters stay direct so
        // the hot query path does not pay a second lookup for each probe.
        let eligible = "instr(t.key,CAST('\(revision)|\(postingFamily)' AS BLOB))>0 AND length(t.value)<=4096 AND length(t.key)<=512"
        let originalKey = "unhex(replace(hex(t.key),hex('\(revision)|'),hex('\(baseline)|')))"
        var pages: PostingPages?
        if incremental {
            try scan("""
              SELECT DISTINCT hex(substr(t.key,1,\(pageKey)-1)) FROM main.kv_store t
              JOIN previous.kv_store b ON b.key=\(originalKey) WHERE \(eligible)
              """) { row in
                guard pages == nil else { throw Failure.invalidStore }
                let stem = String(cString:sqlite3_column_text(row,0))
                pages = PostingPages(revision:revision, prefix:prefix, source:source, previous:baseline, stem:"'\(stem)'")
            }
        }
        let direct = prefix + (pages == nil ? "storagekit_kv" : "storagekit_direct")
        let schema = [
            "CREATE TABLE \(delta)(key BLOB PRIMARY KEY,value BLOB NOT NULL) WITHOUT ROWID",
            """
            CREATE VIEW \(direct) AS SELECT key,value FROM \(delta)
            UNION ALL SELECT k.key,k.value FROM \(source)storagekit_kv k WHERE \(retained)
            AND NOT EXISTS(SELECT 1 FROM \(delta) d WHERE d.key=k.key)
            """,
            "CREATE TABLE \(prefix)storagekit_metadata(key TEXT PRIMARY KEY,value TEXT NOT NULL) WITHOUT ROWID",
            "INSERT INTO \(prefix)storagekit_metadata SELECT key,value FROM \(source)storagekit_metadata WHERE key NOT IN ('verifiedPublication','coveredPublication')",
            "CREATE VIEW \(prefix)storagekit_conflicts AS SELECT * FROM \(source)storagekit_conflicts",
            "CREATE VIEW \(prefix)storagekit_conflict_versions AS SELECT * FROM \(source)storagekit_conflict_versions"
        ] + (pages?.schema ?? [])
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
        var entryTable = delta
        func flush() throws {
            if entries.isEmpty { return }
            try append([], entries: entries, destination:entryTable, reads:3*entries.count, writes:2*entries.count)
            entries.removeAll(keepingCapacity: true)
            count = 0
        }
        let inherited = pages == nil ? "" : "AND NOT (\(eligible) AND EXISTS(SELECT 1 FROM previous.kv_store b WHERE b.key=\(originalKey)))"
        try scan("""
            SELECT t.key,t.value FROM main.kv_store t LEFT JOIN previous.kv_store p ON t.key=p.key
            WHERE p.value IS NOT t.value \(inherited) ORDER BY t.key
            """) { row in
            var pair = [String]()
            for i in Int32(0)...1 {
                let length = Int(sqlite3_column_bytes(row,i))
                guard sqlite3_column_type(row,i) == SQLITE_BLOB else { throw Failure.invalidStore }
                // SQLite owns the value until the next step. Retain only the encoded frame.
                if let bytes = sqlite3_column_blob(row,i) {
                    pair.append(Data(bytes:bytes,count:length).base64EncodedString())
                } else if length == 0 { pair.append("") }
                else { throw Failure.invalidStore }
            }
            let size = pair[0].count + pair[1].count + 10
            if entries.count >= 256 || count + size > 1_850_000 { try flush() }
            entries.append(pair)
            count += size
        }
        try flush()
        if pages != nil {
            entryTable = prefix + "storagekit_pages"
            let version = Data(revision.utf8)
            let inlinePrefix = Data(pointFamily.utf8).map { String(format:"%02X",$0) }.joined()
            var first = Data()
            var page = [String:[Any]]()
            func emitPage() throws {
                if page.isEmpty { return }
                let value = try JSONSerialization.data(withJSONObject:page,options:.sortedKeys)
                let pair = [first.base64EncodedString(),value.base64EncodedString()]
                let size = pair[0].count + pair[1].count + 10
                if count + size > 1_850_000 { try flush() }
                entries.append(pair)
                count += size
                page.removeAll(keepingCapacity:true)
            }
            try scan("""
                SELECT t.key,t.value,b.value,hex(substr(t.key,\(pageKey)+\(suffixOffset)))
                FROM main.kv_store t JOIN previous.kv_store b ON b.key=\(originalKey)
                WHERE \(eligible) ORDER BY t.key
                """) { row in
                func bytes(_ i: Int32) throws -> Data {
                    guard let data = sqlite3_column_blob(row,i) else { throw Failure.invalidStore }
                    return Data(bytes:data,count:Int(sqlite3_column_bytes(row,i)))
                }
                if page.isEmpty { first = try bytes(0) }
                let suffix = String(cString:sqlite3_column_text(row,3))
                let value = try bytes(1)
                let baseValue = try bytes(2)
                page[suffix] = PostingPages.patch(value,reusing:baseValue,revision:version,
                                                  inline:suffix.hasPrefix(inlinePrefix))
                if page.count == 128 { try emitPage() }
            }
            try emitPage()
            try flush()
        }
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
            try append(definitions, reads:128, writes:256)
            let insert = "INSERT INTO \(destination) VALUES "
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
                if differential, relation.retain(row, rank:sqlite3_column_int64(row,1)) { return }
                if differential { changedRanks.insert(Int(sqlite3_column_int64(row,1))) }
                var fields = [String]()
                for column in 0..<(sqlite3_column_count(row) - (differential ? 3 : 0)) {
                    switch sqlite3_column_type(row,column) {
                    case SQLITE_INTEGER: fields.append(String(sqlite3_column_int64(row,column)))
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
            try emitValues(differential ? ["CREATE VIEW \(prefix)\(table) AS " + relation.rows()] : [])
            if differential {
                if i > 1 { childRows[i] = "(" + relation.rows(forParent:true) + ")" }
            }
            if i == 1 { parents = relation }
            if i == 1 && rows != total { throw Failure.invalidStore }
        }
        guard incremental else { return Mount(reader:[:], validation:"1", paged:false) }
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
        let previous = try members("previous")
        let target = try members("main")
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
        try prepareBlocks(changes, source:source, prefix:prefix, old:names[0], new:names[1],
                          parents:parents, children:childRows, counts:childCounts, emit:emit)
        var reader = [String:String]()
        if let pages {
            try scan("""
              SELECT hex(min(k)),\(pages.keyPrefix)||hex('\(postingFamily)') FROM (
                SELECT t.key AS k FROM main.kv_store t LEFT JOIN previous.kv_store b ON b.key=t.key
                WHERE b.value IS NOT t.value
                UNION ALL SELECT b.key FROM previous.kv_store b WHERE NOT EXISTS(
                SELECT 1 FROM main.kv_store t WHERE t.key=b.key))
              """) { row in
                let minimum = String(cString:sqlite3_column_text(row,0))
                PostingPages.bindReads(to:&reader,source:source,prefix:prefix,minimum:minimum,
                                       family:String(cString:sqlite3_column_text(row,1)))
            }
        }
        let validation = """
        EXISTS(SELECT 1 FROM \(prefix)storagekit_scopes WHERE id=1 AND name='\(names[1])')
        AND EXISTS(SELECT 1 FROM \(source)storagekit_metadata m JOIN \(source)checkpoint c ON c.id=1
          WHERE m.key='coveredPublication' AND m.value='\(baseline):\(baselineDigest):\(previous.count):'||c.position)
        """
        return Mount(reader:reader,validation:validation,paged:pages != nil)
    }
}
