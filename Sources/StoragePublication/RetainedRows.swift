import Foundation
import SQLiteLibrary

extension PublicationStorage {
    /// A run is contiguous in the foundation's primary-key order. A gap
    /// splits the run even if the target removed the row at that position.
    struct RetainedRun {
        var start: Int64
        let first: Int64
        let shift: Int64
        var end: Int64
        var last: Int64
        var position: Int64

        var owner: String = ""
        var bounds: String { "[\(start),\(first),\(end),\(last),\(shift)]" }
    }

    struct RelationDelta {
        let table: String
        let parent: Bool
        let columns: String
        let source: String
        let destination: String
        var runs = [RetainedRun]()

        var previous = AddressRuns()
        var addresses = AddressRuns()
        var inserted: Int64 = 0

        var comparison: String {
            let ordinal = parent ? "0" : "b.c1"
            let match = parent ? "b.c1=t.c1" : "b.c0=p.c0 AND b.c1=t.c1"
            let join = parent ? "" : """
                JOIN main.storagekit_relation_101 e ON e.scope=t.scope AND e.c0=t.c0
                LEFT JOIN previous.storagekit_relation_101 p ON p.scope=e.scope AND p.c1=e.c1
                """
            let equal = columns.split(separator:",").dropFirst().map { "t.\($0) IS b.\($0)" }.joined(separator:" AND ")
            return """
            WITH prior AS (
              SELECT *,row_number() OVER (ORDER BY scope,c0,c1) AS pos FROM previous.\(table)
            )
            SELECT t.*,b.c0,\(ordinal),b.pos FROM main.\(table) t \(join)
            LEFT JOIN prior b ON b.scope=t.scope AND \(match) AND \(equal)
            ORDER BY t.scope,t.c0,t.c1
            """
        }

        mutating func retain(_ row: OpaquePointer, rank: Int64) throws -> Bool {
            let index = sqlite3_column_count(row) - 3
            guard sqlite3_column_type(row,index) == SQLITE_INTEGER else {
                inserted += 1
                addresses.append(table:destination,ordinal:inserted,shift:0)
                return false
            }
            let (owner,position,offset) = try previous.address(at:sqlite3_column_int64(row,index+2), fallback:source+table)
            let prior = sqlite3_column_int64(row,index)-offset
            let ordinal = sqlite3_column_int64(row,index+1)
            let shift = rank - prior
            addresses.append(table:owner,ordinal:position,shift:shift)
            if let last = runs.last, last.owner == owner, last.position + 1 == position, last.shift == shift {
                let i = runs.count - 1
                runs[i].end = prior
                runs[i].last = ordinal
                runs[i].position = position
            } else {
                runs.append(RetainedRun(start:prior,first:ordinal,shift:shift,end:prior,last:ordinal,position:position,owner:owner))
            }
            return true
        }

        // Cover construction binds the original child primary key directly.
        // A predicate on the computed rank would rescan all children per event.
        func rows(forParent: Bool = false, within window: Range<Int>? = nil) -> String {
            // Restrict original keys before applying the rank offset. Testing
            // only the translated rank would visit all prior parents per block.
            var statement = "SELECT * FROM \(destination) \(forParent ? "WHERE scope=p.scope AND c0=p.c0" : "")"
            let groups = Dictionary(grouping:runs,by:{ $0.owner.hasSuffix("_changes") ? "publication_"+table : $0.owner })
            for owner in groups.keys.sorted() {
                let pooled = owner == "publication_"+table
                let ranges = groups[owner,default:[]].compactMap { run -> String? in
                    func span(_ row: RetainedRun) -> String {
                        pooled ? String(row.bounds.dropLast()) + ",\"\(row.owner)\"]" : row.bounds
                    }
                    guard let window else { return span(run) }
                    var clipped = run
                    clipped.start = max(run.start,Int64(window.lowerBound)-run.shift)
                    clipped.end = min(run.end,Int64(window.upperBound)-1-run.shift)
                    return clipped.start <= clipped.end ? span(clipped) : nil
                }.joined(separator:",")
                let projected = columns.split(separator:",").map { "b." + $0 }.joined(separator:",")
                let bounds = parent ? "" : """
                AND (b.c0>r.value->>0 OR b.c1>=r.value->>1)
                AND (b.c0<r.value->>2 OR b.c1<=r.value->>3)
                """
                let seek = forParent ? "AND p.c0 BETWEEN (r.value->>0)+(r.value->>4) AND (r.value->>2)+(r.value->>4) AND b.c0=p.c0-(r.value->>4)" : "AND b.c0 BETWEEN (r.value->>0) AND (r.value->>2)"
                if ranges.isEmpty { continue }
                statement += """

                UNION ALL SELECT 1 AS scope,b.c0+(r.value->>4) AS c0,\(projected)
                FROM json_each('[\(ranges)]') r CROSS JOIN \(owner) b
                WHERE b.scope=\(pooled ? "(r.value->>5)" : "1")
                \(bounds) \(seek)
                """
            }
            return statement
        }
    }

}
