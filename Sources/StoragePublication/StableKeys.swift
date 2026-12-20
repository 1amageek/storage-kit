import Foundation

extension PublicationStorage {
    struct StableKeys {
        let source, prefix, prior, current, instruction: String
        let requiresDecoding: Bool
        let windows: [KeyProjection.Window]
        func containsWindow(_ suffix: Data) -> Bool {
            guard suffix.starts(with:"ids:".utf8), suffix.last == 0,
                  let index = Int(String(decoding:suffix.dropFirst(4).dropLast(),as:UTF8.self)) else { return false }
            return windows.contains { ($0.first..<$0.end).contains(index) }
        }
        // Keep the record envelope and append the ordered, zero-delimited
        // identifiers. The projection checks and rebuilds the list in Swift.
        var borrowedValue: String {
            let original = "CAST(X'\(instruction)'||k.value AS BLOB)"
            if windows.isEmpty { return original }
            let index = "CAST(substr(k.key,\(prior.count/2+5)) AS INTEGER)"
            let ranges = windows.map { run in
                let lower = "(\(index)*\(run.width)-\(run.shift))"
                return """
                WHEN \(index) BETWEEN \(run.first) AND \(run.end-1) THEN
                  CAST(X'\(instruction)53494431'||(SELECT printf('%08d',length(CAST(group_concat(p.c1,char(0) ORDER BY p.c0) AS BLOB)))||group_concat(p.c1,char(0) ORDER BY p.c0)
                    FROM \(source)storagekit_relation_101 p WHERE p.scope=1 AND p.c0>=\(lower)
                    AND p.c0<\(lower)+\(run.width))||k.value AS BLOB)
                """
            }.joined(separator:" ")
            return "CASE WHEN substr(k.key,\(prior.count/2+1),4)=X'6964733A' THEN CASE \(ranges) ELSE \(original) END ELSE \(original) END"
        }
        var namespace: String { "X'\(current)'" }
        var priorNamespace: String { "X'\(prior)'" }
        var views: [String] {
            let key = "CAST(\(namespace)||substr(k.key,\(prior.count/2+1)) AS BLOB)"
            return [
                """
                CREATE VIEW \(prefix)storagekit_borrowed AS
                SELECT \(key) AS key,\(borrowedValue) AS value
                FROM \(source)storagekit_kv k WHERE k.key>=\(priorNamespace) AND k.key<X'\(prior)FF'
                  AND NOT EXISTS(SELECT 1 FROM \(prefix)changes d WHERE d.key=\(key))
                """,
                """
                CREATE VIEW \(prefix)storagekit_kv AS SELECT key,value FROM \(prefix)storagekit_direct
                UNION ALL SELECT key,value FROM \(prefix)storagekit_borrowed
                """
            ]
        }

        func statements(minimum: String) -> [String:String] {
            var reader = ["projection":"SPR1","bound":minimum,"owner":prefix]
            PostingPages.bindReads(to:&reader,source:source,prefix:prefix,minimum:minimum)
            reader["SELECT value FROM storagekit_kv WHERE key = ?"] = """
            SELECT value FROM (
              SELECT value FROM @changes WHERE key=?1 AND length(value)>0
              UNION ALL SELECT \(borrowedValue) FROM \(source)storagekit_kv k
                WHERE ?1>=\(namespace) AND ?1<X'\(current)FF'
                AND NOT EXISTS(SELECT 1 FROM @changes WHERE key=?1) AND key=CAST(\(priorNamespace)||substr(?1,\(current.count/2+1)) AS BLOB)
              UNION ALL SELECT value FROM @storagekit_direct WHERE key=?1 AND (?1<\(namespace) OR ?1>=X'\(current)FF')
            ) LIMIT 1
            """
            for order in ["ASC","DESC"] {
                for cursor in ["",order == "ASC" ? " AND key > ?" : " AND key < ?"] {
                    for columns in ["key, value","key, length(value) AS value_size"] {
                        let tail = "WHERE key >= ? AND key < ?\(cursor) ORDER BY key \(order) LIMIT ?"
                        reader["unchanged:SELECT \(columns) FROM storagekit_kv \(tail)"] = "SELECT \(columns) FROM \(source)storagekit_kv \(tail)"
                        let resume = cursor.isEmpty ? "" : cursor+"3"
                        let limit = cursor.isEmpty ? "?3" : "?4"
                        let window = "key>=?1 AND key<?2\(resume) ORDER BY key \(order) LIMIT \(limit)"
                        let unchanged = "('@'='\(prefix)' AND ?2<=X'\(minimum)')"
                        let projection = columns == "key, value" || requiresDecoding ? "key, value" : """
                            key,CASE WHEN substr(key,1,\(current.count/2))=\(namespace)
                            AND substr(value,1,4)=X'53505231' THEN length(value)-\(instruction.count/2)
                            ELSE length(value) END AS value_size
                            """
                        reader["SELECT \(columns) FROM storagekit_kv \(tail)"] = """
                        SELECT \(projection) FROM (
                            SELECT * FROM (SELECT key,value FROM \(source)storagekit_kv WHERE \(unchanged) AND \(window))
                            UNION ALL SELECT key,value FROM @storagekit_direct WHERE NOT \(unchanged)
                            UNION ALL SELECT CAST(\(namespace)||substr(k.key,\(prior.count/2+1)) AS BLOB),
                                \(borrowedValue)
                              FROM \(source)storagekit_kv k WHERE NOT \(unchanged)
                               AND k.key>=CASE WHEN ?1<\(namespace) THEN \(priorNamespace) WHEN ?1>=X'\(current)FF' THEN X'FF'
                                    ELSE CAST(\(priorNamespace)||substr(?1,\(current.count/2+1)) AS BLOB) END
                               AND k.key<CASE WHEN ?2<=\(namespace) THEN X'' WHEN ?2>=X'\(current)FF' THEN X'\(prior)FF'
                                    ELSE CAST(\(priorNamespace)||substr(?2,\(current.count/2+1)) AS BLOB) END
                               AND NOT EXISTS(SELECT 1 FROM @changes d WHERE d.key=CAST(\(namespace)||substr(k.key,\(prior.count/2+1)) AS BLOB))
                        ) WHERE \(window)
                        """
                    }
                }
            }
            if requiresDecoding { reader["sizes"] = "project" }
            return reader
        }
    }
}
