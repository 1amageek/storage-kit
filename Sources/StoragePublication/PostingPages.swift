import Foundation

extension PublicationStorage {
    /// Only immutable keys that differ by their publication ID are paired.
    struct PostingPages {
        let revision: String
        let prefix: String
        let source: String
        let previous: String
        let stem: String

        var keyPrefix: String { stem + "||hex('\(revision)|')" }
        var priorPrefix: String { stem + "||hex('\(previous)|')" }

        // Both scans and point lookups decode exactly the same two borrowed
        // spans, separated by the new revision. A literal has no dependency
        // on the prior value's layout.
        static func restoredValue(patch: String, prior: String, version: String) -> String {
            """
            CASE WHEN json_array_length(\(patch))=1 THEN unhex(\(patch)->>0)
            ELSE CAST(unhex(\(patch)->>0) ||
              substr(\(prior),(\(patch)->>1),(\(patch)->>2)) || \(version) ||
              substr(\(prior),(\(patch)->>3),(\(patch)->>4)) || unhex(\(patch)->>5) AS BLOB) END
            """
        }

        var schema: [String] {
            let value = Self.restoredValue(patch:"entry.value",prior:"b.value",version:"'\(revision)'")
            return [
                "CREATE TABLE \(prefix)storagekit_pages(key BLOB PRIMARY KEY,value BLOB NOT NULL) WITHOUT ROWID",
                """
                CREATE VIEW \(prefix)storagekit_directory AS
                SELECT key,value,unhex(\(keyPrefix)) AS stem,unhex(\(priorPrefix)) AS prior,'\(revision)' AS version
                FROM \(prefix)storagekit_pages
                """,
                """
                CREATE VIEW \(prefix)storagekit_postings AS
                SELECT page.key AS first,unhex(\(keyPrefix)||entry.key) AS key,\(value) AS value
                FROM \(prefix)storagekit_pages page CROSS JOIN json_each(CAST(page.value AS TEXT)) entry
                CROSS JOIN \(source)storagekit_kv b WHERE b.key=unhex(\(priorPrefix)||entry.key)
                """,
                """
                CREATE VIEW \(prefix)storagekit_kv AS SELECT key,value FROM \(prefix)storagekit_direct
                UNION ALL SELECT key,value FROM \(prefix)storagekit_postings
                """
            ]
        }

        static func point(_ baselinePrefix: String, prefix: String, family: String) -> String {
            let value = restoredValue(patch:"patch",prior:"original",version:"version")
            return """
            SELECT value FROM (WITH candidate AS (
              SELECT version,stem,prior,json_extract(CAST(value AS TEXT),
                '$."'||hex(substr(?1,length(stem)+1))||'"') AS patch
              FROM @storagekit_directory WHERE key<=?1
                AND ('@'<>'\(prefix)' OR substr(?1,1,length(X'\(family)'))=X'\(family)')
              ORDER BY key DESC LIMIT 1
            ), resolved AS (
              SELECT version,patch,(SELECT value FROM \(baselinePrefix)storagekit_kv
                WHERE key=CAST(prior||substr(?1,length(stem)+1) AS BLOB) LIMIT 1) AS original
              FROM candidate WHERE substr(?1,1,length(stem))=stem AND patch IS NOT NULL
            )
            SELECT value FROM @storagekit_direct WHERE key=?1
            UNION ALL SELECT \(value) AS value FROM resolved LIMIT 1)
            """
        }

        static func bindReads(to reader: inout [String:String], source: String, prefix: String, minimum: String, family: String = "") {
            // The host uses this statement exclusively to check schema readiness.
            // Publication seals and checkpoints have their own verification path.
            let keys = ["schemaVersion","commitVersion","conflictEntryCount","conflictByteCount","minimumConflictVersion"]
            reader["SELECT key, value FROM storagekit_metadata"] = keys.map {
                "SELECT key,value FROM @storagekit_metadata WHERE key='\($0)'"
            }.joined(separator:" UNION ALL ")
            reader["SELECT value FROM storagekit_kv WHERE key = ?"] = point(source,prefix:prefix,family:family)
            // Seek to the page preceding the lower key. A range wholly
            // below the first posting (including schema reads) visits none.
            for order in ["ASC","DESC"] {
                let cursor = order == "ASC" ? " AND key > ?" : " AND key < ?"
                for suffix in ["",cursor] {
                    for columns in ["key, value","key, length(value) AS value_size"] {
                        let range = "WHERE key >= ? AND key < ?\(suffix) ORDER BY key \(order) LIMIT ?"
                        let sql = "SELECT \(columns) FROM storagekit_kv \(range)"
                        // The proof is valid only for this immutable overlay. A
                        // previous publication uses its own directory after reversal.
                        let unchanged = "('@'='\(prefix)' AND ?2<=X'\(minimum)')"
                        let resume = suffix.isEmpty ? "" : suffix+"3"
                        let limit = suffix.isEmpty ? "?3" : "?4"
                        let window = "key >= ?1 AND key < ?2\(resume) ORDER BY key \(order) LIMIT \(limit)"
                        reader[sql] = """
                        SELECT \(columns) FROM (
                          SELECT * FROM (SELECT key,value FROM \(source)storagekit_kv
                            WHERE \(unchanged) AND \(window))
                          UNION ALL SELECT key,value FROM @storagekit_direct WHERE NOT \(unchanged)
                          UNION ALL SELECT key,value FROM @storagekit_postings
                          WHERE NOT \(unchanged)
                          AND first < ?2 AND first >= CASE WHEN \(unchanged) THEN X'' ELSE COALESCE((
                            SELECT key FROM @storagekit_pages WHERE key<=?1 ORDER BY key DESC LIMIT 1
                          ),X'') END
                        ) WHERE \(window)
                        """
                    }
                }
            }
        }

        static func patch(_ bytes: Data, reusing base: Data, revision: Data, inline: Bool) -> [Any] {
            let digits = Array("0123456789ABCDEF".utf8)
            func hex(_ range: Range<Int>) -> String {
                var text = [UInt8]()
                text.reserveCapacity(range.count*2)
                for byte in bytes[range] {
                    text.append(digits[Int(byte >> 4)])
                    text.append(digits[Int(byte & 15)])
                }
                return String(decoding:text,as:UTF8.self)
            }
            // Inline frequently accessed small values so individual posting probes need no second
            // lookup. At 128 entries the literal payload is at most 80 KiB.
            guard !inline || bytes.count > 320, let stamp = bytes.range(of:revision), stamp.upperBound <= base.count else {
                return [hex(0..<bytes.count)]
            }
            var start = stamp.lowerBound
            while start > 0 && bytes[start-1] == base[start-1] { start -= 1 }
            var end = stamp.upperBound
            while end < min(bytes.count,base.count) && bytes[end] == base[end] { end += 1 }
            return [hex(0..<start), start+1, stamp.lowerBound-start,
                    stamp.upperBound+1, end-stamp.upperBound, hex(end..<bytes.count)]
        }
    }

}

extension PublicationStorage {
    public static func defaultReader(source: String) -> [String:String] {
        var reader = [String:String]()
        PostingPages.bindReads(to:&reader,source:source,prefix:"",minimum:"")
        return reader
    }
}
