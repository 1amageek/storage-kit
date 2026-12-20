import Foundation
import SQLiteLibrary

/// Always run in an isolated replay, never in the serving transaction.
/// The caller owns the attached databases and connection for this synchronous call.
public enum PublicationAudit {
    public enum Failure: Error { case invalidInput, invalidFrame, sql(String), mismatch }
    /// Check the exact statement chosen by the mounted reader, including
    /// missing keys and pages on either side of a boundary.
    static func verifyReads(_ db: OpaquePointer, reader: [String:String], prefix: String, family: String, restore: (Data) throws -> Data) throws {
        let lookup = "SELECT value FROM storagekit_kv WHERE key = ?"
        guard let sql = reader[lookup], sql.hasPrefix("SELECT "), !sql.contains(";") else { throw Failure.invalidInput }
        var items: OpaquePointer?
        var query: OpaquePointer?
        defer { sqlite3_finalize(items); sqlite3_finalize(query) }
        let keys = """
        SELECT key,value FROM expected.kv_store WHERE instr(key,'|\(family)')>0 OR instr(key,'|ids:')>0
        UNION ALL SELECT key,NULL FROM foundation.kv_store WHERE instr(key,'|\(family)')>0
        """
        let point = sql.replacingOccurrences(of:"@",with:prefix)
        guard sqlite3_prepare_v2(db,keys,-1,&items,nil) == SQLITE_OK,
              sqlite3_prepare_v2(db,point,-1,&query,nil) == SQLITE_OK else {
            throw Failure.sql(String(cString:sqlite3_errmsg(db)))
        }
        var probes = 0
        while true {
            let step = sqlite3_step(items)
            if step == SQLITE_DONE { break }
            guard step == SQLITE_ROW, sqlite3_reset(query) == SQLITE_OK,
                  sqlite3_bind_value(query,1,sqlite3_column_value(items,0)) == SQLITE_OK else { throw Failure.invalidFrame }
            if sqlite3_column_type(items,1) != SQLITE_NULL {
                guard sqlite3_step(query) == SQLITE_ROW, sqlite3_column_type(query,0) == SQLITE_BLOB,

                      let source = sqlite3_column_blob(items,1), let result = sqlite3_column_blob(query,0),
                      try restore(Data(bytes:result,count:Int(sqlite3_column_bytes(query,0)))) == Data(bytes:source,count:Int(sqlite3_column_bytes(items,1))) else { throw Failure.mismatch }
            }
            guard sqlite3_step(query) == SQLITE_DONE,
                  sqlite3_stmt_status(query,SQLITE_STMTSTATUS_FULLSCAN_STEP,1) <= 128,
                  sqlite3_stmt_status(query,SQLITE_STMTSTATUS_VM_STEP,1) < 50_000 else { throw Failure.mismatch }
            probes += 1
        }
        print("Verified \(probes) posting point reads and misses")
    }

    /// Compare ordered reads spanning a posting page boundary to the independent import.
    static func verifyRanges(_ db: OpaquePointer, reader: [String:String], prefix: String, restore: (Data) throws -> Data) throws {
        func prepare(_ sql: String) throws -> OpaquePointer {
            var statement: OpaquePointer?
            guard sqlite3_prepare_v2(db,sql,-1,&statement,nil) == SQLITE_OK, let statement else {
                throw Failure.sql(String(cString:sqlite3_errmsg(db)))
            }
            return statement
        }
        let bounds = try prepare("""
          WITH boundary AS (
            SELECT key FROM expected.kv_store WHERE instr(key,'|facet:')>0 ORDER BY key LIMIT 1
          ), windowKeys AS (
            SELECT key FROM (SELECT key FROM expected.kv_store WHERE key<(SELECT key FROM boundary)
                             ORDER BY key DESC LIMIT 15)
            UNION ALL
            SELECT key FROM (SELECT key FROM expected.kv_store WHERE key>=(SELECT key FROM boundary)
                             ORDER BY key LIMIT 16)
          )
          SELECT min(key),max(key),(SELECT key FROM boundary) FROM windowKeys
          """)
        defer { sqlite3_finalize(bounds) }
        guard sqlite3_step(bounds) == SQLITE_ROW, sqlite3_column_type(bounds,2) == SQLITE_BLOB else {
            throw Failure.invalidFrame
        }
        for order in ["ASC","DESC"] {
            let cursor = order == "ASC" ? " AND key > ?" : " AND key < ?"
            for suffix in ["",cursor] {
                for column in ["value","length(value) AS value_size"] {
                    let range = "SELECT key, \(column) FROM storagekit_kv WHERE key >= ? AND key < ?\(suffix) ORDER BY key \(order) LIMIT ?"
                    guard let sql = reader[range] else { throw Failure.invalidInput }
                    let field = column == "value" ? "value" : "value_size"
                    func ordered(_ query: String) throws -> OpaquePointer {
                        try prepare("SELECT key,\(field) FROM (\(query))")
                    }
                    let expected = try ordered(range.replacingOccurrences(of:"storagekit_kv",with:"expected.kv_store"))
                    defer { sqlite3_finalize(expected) }
                    let expanded = sql.replacingOccurrences(of:"#window",with:reader["rangeSource"] ?? "#window")
                    let actual = try prepare(expanded.replacingOccurrences(of:"@",with:prefix))
                    defer { sqlite3_finalize(actual) }
                    let limit: Int32 = suffix.isEmpty ? 3 : 4
                    for statement in [expected,actual] {
                        for index in 1..<limit {
                            guard sqlite3_bind_value(statement,index,sqlite3_column_value(bounds,index-1)) == SQLITE_OK
                            else { throw Failure.invalidFrame }
                        }
                        guard sqlite3_bind_int(statement,limit,25) == SQLITE_OK, sqlite3_step(statement) == SQLITE_ROW
                        else { throw Failure.sql(String(cString:sqlite3_errmsg(db))) }
                    }
                    while sqlite3_column_type(expected,0) != SQLITE_NULL {
                        func bytes(_ row: OpaquePointer, _ index: Int32) throws -> Data {
                            guard let data = sqlite3_column_blob(row,index) else { throw Failure.invalidFrame }
                            return Data(bytes:data,count:Int(sqlite3_column_bytes(row,index)))
                        }
                        guard try bytes(expected,0) == bytes(actual,0) else { throw Failure.mismatch }
                        if field == "value" {
                            guard try restore(bytes(actual,1)) == bytes(expected,1) else { throw Failure.mismatch }
                        } else if sqlite3_column_type(actual,1) == SQLITE_BLOB {
                            guard try restore(bytes(actual,1)).count == sqlite3_column_int64(expected,1) else { throw Failure.mismatch }
                        } else if sqlite3_column_int64(expected,1) != sqlite3_column_int64(actual,1) {
                            throw Failure.mismatch
                        }
                        let step = sqlite3_step(expected)
                        guard step == sqlite3_step(actual), step == SQLITE_DONE || step == SQLITE_ROW else { throw Failure.mismatch }
                        if step == SQLITE_DONE { break }
                    }
                }
            }
        }
        print("Verified ordered posting ranges with and without continuation keys")
    }


    public static func checkpoint(_ db: OpaquePointer, validation: String, recovering: Bool,
                                  require: (String) throws -> Void) throws {
            if !recovering {
                // A seal or checkpoint may look up a block but may never recount
                // the normalized catalog. Enforce this on the executed statement.
                guard sqlite3_set_authorizer(db, { _, action, name, _, _, _ in
                    guard action == SQLITE_READ, let name else { return SQLITE_OK }
                    let table = String(cString:name)
                    for id in 101...103 where table.hasSuffix("storagekit_relation_\(id)") ||
                        table.hasSuffix("storagekit_relation_\(id)_changes") { return SQLITE_DENY }
                    return SQLITE_OK
                },nil) == SQLITE_OK else { throw Failure.invalidFrame }
            }
            defer {
                if !recovering { sqlite3_set_authorizer(db,nil,nil) }
            }
            try require("EXISTS(\(validation))")

    }

    public static func installFoundation(_ baseline: String, execute: (String) throws -> Void) throws {
        for name in ["scopes","relation_101","relation_102","relation_103"] {
            let table = "storagekit_" + name
            try execute("CREATE TABLE \(baseline)\(table) AS SELECT * FROM foundation.\(table)")
            if name != "scopes" {
                try execute("CREATE INDEX \(baseline)\(name)_rank ON \(baseline)\(table)(scope,c0,c1)")
            }
        }

        let layout = PublicationStorage.coveringIndex(prefix:baseline,total:0,terms:0)
        try execute(layout.definition)
        try execute(layout.populate)
    }

    public static func compare(_ db: OpaquePointer, prefix: String, baseline: String, prior: String, revision: String,
                               family: String, total: Int, frames: Int, recovering: Bool,
                               reader: [String:String], indexChanges: Int64, documentChanges: Int64,
                               completionChanges: Int64, restore: (Data) throws -> Data = { $0 }, require: (String) throws -> Void) throws {
        var rows: OpaquePointer?
        defer { sqlite3_finalize(rows) }
        let joined = "SELECT a.value,e.value FROM \(prefix)storagekit_kv a LEFT JOIN expected.kv_store e ON a.key=e.key"
        guard sqlite3_prepare_v2(db,joined,-1,&rows,nil)==SQLITE_OK,let rows else { throw Failure.invalidFrame }
        var compared = 0
        while true {
            let rc = sqlite3_step(rows)
            if rc == SQLITE_DONE { break }
            guard rc == SQLITE_ROW,sqlite3_column_type(rows,1)==SQLITE_BLOB else { throw Failure.mismatch }
            func data(_ column: Int32) throws -> Data {
                if sqlite3_column_bytes(rows,column)==0 { return Data() }
                guard let bytes = sqlite3_column_blob(rows,column) else { throw Failure.invalidFrame }
                return Data(bytes:bytes,count:Int(sqlite3_column_bytes(rows,column)))
            }
            guard try restore(data(0)) == data(1) else { throw Failure.mismatch }
            compared += 1
        }
        try require("(SELECT count(*) FROM expected.kv_store)=\(compared)")
        for name in ["scopes","relation_101","relation_102","relation_103"] {
            let actual = prefix + "storagekit_" + name
            let target = "expected." + (name == "kv" ? "kv_store" : "storagekit_" + name)
            try require("(SELECT count(*) FROM \(actual))=(SELECT count(*) FROM \(target))")
            try require("NOT EXISTS(SELECT * FROM \(actual) EXCEPT SELECT * FROM \(target))")
            try require("NOT EXISTS(SELECT * FROM \(target) EXCEPT SELECT * FROM \(actual))")
        }
        // A reversal only remounts an existing generation. Its original
        // forward cost is not incurred again. Keep all integrity checks.
        if !recovering {
            // Independent oracle: match rows by event identity and child ordinal.
            // The checkpoint, scope, inherited metadata and each cover block
            // are the only non-event rows created in schema statements.
            let allowance = """
            WITH parents AS (
              SELECT t.c0 rank, b.c0 prior,
                b.c0 IS NULL OR (b.c2,b.c3,b.c4,b.c5,b.c6) IS NOT (t.c2,t.c3,t.c4,t.c5,t.c6) changed
              FROM expected.storagekit_relation_101 t
              LEFT JOIN foundation.storagekit_relation_101 b ON b.c1=t.c1
            )
            SELECT (SELECT sum(changed) FROM parents)
              + (SELECT count(*) FROM parents p JOIN expected.storagekit_relation_102 d ON d.c0=p.rank
                 LEFT JOIN foundation.storagekit_relation_102 b ON b.scope=d.scope AND b.c0=p.prior AND b.c1=d.c1
                 WHERE b.c0 IS NULL OR (b.c2,b.c3) IS NOT (d.c2,d.c3))
              + (SELECT count(*) FROM parents p JOIN expected.storagekit_relation_103 d ON d.c0=p.rank
                 LEFT JOIN foundation.storagekit_relation_103 b ON b.scope=d.scope AND b.c0=p.prior AND b.c1=d.c1
                 WHERE b.c0 IS NULL OR b.c2 IS NOT d.c2)
              + 2 + (SELECT count(*) FROM \(baseline)storagekit_metadata WHERE key NOT IN ('verifiedPublication','coveredPublication'))
              + (SELECT count(*) FROM (
                    SELECT c0/256 AS block FROM (
                      SELECT * FROM expected.storagekit_relation_101 EXCEPT SELECT * FROM foundation.storagekit_relation_101)
                    UNION SELECT c0/256 FROM (
                      SELECT * FROM expected.storagekit_relation_102 EXCEPT SELECT * FROM foundation.storagekit_relation_102)
                    UNION SELECT c0/256 FROM (
                      SELECT * FROM expected.storagekit_relation_103 EXCEPT SELECT * FROM foundation.storagekit_relation_103)
                    UNION SELECT c0/256 FROM (
                      SELECT * FROM foundation.storagekit_relation_101 EXCEPT SELECT * FROM expected.storagekit_relation_101)
                    UNION SELECT c0/256 FROM (
                      SELECT * FROM foundation.storagekit_relation_102 EXCEPT SELECT * FROM expected.storagekit_relation_102)
                    UNION SELECT c0/256 FROM (
                      SELECT * FROM foundation.storagekit_relation_103 EXCEPT SELECT * FROM expected.storagekit_relation_103)
                  ) AS changed WHERE changed.block * 256 < \(total))
            """
            func count(_ sql: String) throws -> Int64 {
                var statement: OpaquePointer?
                guard sqlite3_prepare_v2(db,sql,-1,&statement,nil) == SQLITE_OK, let statement else {
                    throw Failure.sql(String(cString:sqlite3_errmsg(db)))
                }
                defer { sqlite3_finalize(statement) }
                guard sqlite3_step(statement) == SQLITE_ROW, sqlite3_column_type(statement,0) == SQLITE_INTEGER else {
                    throw Failure.invalidFrame
                }
                return sqlite3_column_int64(statement,0)
            }
            let limit = try count(allowance)
            print("Index replay writes \(indexChanges), allowed \(limit)")
            guard indexChanges <= limit else { throw Failure.mismatch }
            // Direct writes must have a different logical value from the
            // corresponding inherited key, including deletion tombstones.
            guard let descriptor = reader["instruction"], descriptor.count.isMultiple(of:2),
                  let program = Data(base64Encoded:descriptor) else { throw Failure.invalidInput }
            let edits = """
              SELECT d.value,b.value,instr(d.key,CAST('\(revision)|' AS BLOB))>0
              FROM \(prefix)\(reader["rangeSource"] == nil ? "changes" : "logical_edits") d
              LEFT JOIN foundation.kv_store b ON b.key=unhex(replace(hex(d.key),hex('\(revision)|'),hex('\(prior)|')))
              """
            var editsQuery: OpaquePointer?
            guard sqlite3_prepare_v2(db,edits,-1,&editsQuery,nil)==SQLITE_OK,let editsQuery else { throw Failure.invalidFrame }
            defer { sqlite3_finalize(editsQuery) }
            var seen: Int64 = 0
            while true {
                let result = sqlite3_step(editsQuery)
                if result == SQLITE_DONE { break }
                guard result == SQLITE_ROW else { throw Failure.invalidFrame }
                seen += 1
                let removal = sqlite3_column_bytes(editsQuery,0)==0
                if sqlite3_column_type(editsQuery,1) == SQLITE_NULL {
                    guard !removal else { throw Failure.invalidFrame }
                    continue
                }
                if removal { continue }
                guard let current = sqlite3_column_blob(editsQuery,0), let old = sqlite3_column_blob(editsQuery,1) else {
                    throw Failure.invalidFrame
                }
                var inherited = Data(bytes:old,count:Int(sqlite3_column_bytes(editsQuery,1)))
                if sqlite3_column_int(editsQuery,2) != 0 { inherited = try restore(program+inherited) }
                guard inherited != Data(bytes:current,count:Int(sqlite3_column_bytes(editsQuery,0))) else { throw Failure.mismatch }
            }
            guard seen == documentChanges else { throw Failure.mismatch }
            print("Verified \(seen) direct writes against the parent")
            let marker = try count("SELECT count(*) FROM \(prefix)storagekit_metadata WHERE key='postingPages' AND value='1'")
            guard marker == 1, completionChanges == Int64(frames) + 3 + marker else {
                throw Failure.invalidFrame
            }
            if try count("SELECT EXISTS(SELECT 1 FROM expected.kv_store WHERE instr(key,'|\(family)')>0)") != 0 {
                try verifyReads(db,reader:reader,prefix:prefix,family:family,restore:restore)
                try verifyRanges(db,reader:reader,prefix:prefix,restore:restore)
            }
        }
        // Inspect individual ranks against the independent offline authority.
        try require("(SELECT count(*) FROM \(prefix)storagekit_relation_101_cover)=\((total+255)/256)")
        try require("""
        NOT EXISTS(SELECT 1 FROM expected.storagekit_relation_101 p
          JOIN expected.storagekit_scopes s ON s.id=p.scope
          LEFT JOIN \(prefix)storagekit_relation_101_cover b ON b.scope=s.name AND b.block=p.c0/256
          WHERE json_extract(b.records,'$['||(p.c0%256)||']') IS NOT json_array(p.c0,p.c1,p.c2,p.c3,p.c4,p.c5,p.c6)
          OR json_extract(b.children,'$['||(p.c0%256)||']."102"') IS NOT (
            SELECT json_group_array(json_array(c2,c3) ORDER BY c1) FROM expected.storagekit_relation_102
            WHERE scope=p.scope AND c0=p.c0)
          OR json_extract(b.children,'$['||(p.c0%256)||']."103"') IS NOT (
            SELECT ','||group_concat(hex(c2),',' ORDER BY c1)||',' FROM expected.storagekit_relation_103
            WHERE scope=p.scope AND c0=p.c0))
        """)
    }
}
