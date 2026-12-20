import Foundation

extension PublicationStorage {
    /// Each layer names a physical leaf. No lookup calls a previous logical view.
    struct KeyDirectory: Codable {
        struct Leaf: Codable {
            let table, namespace: String
            let descriptor: Data
        }
        var leaves: [Leaf] = []

        func extending(_ keys: StableKeys, projection: KeyProjection) throws -> KeyDirectory {
            let physical = keys.source + (leaves.isEmpty ? "storagekit_kv" : "changes")
            var result = KeyDirectory(leaves:[Leaf(table:physical,namespace:keys.prior,
                descriptor:projection.descriptor)])
            for leaf in leaves {
                guard leaf.table.range(of:"^pub_[0-9a-f]{64}_(storagekit_kv|changes)$",options:.regularExpression) != nil,
                      leaf.namespace.count == keys.prior.count, leaf.namespace.allSatisfy(\.isHexDigit)
                else { throw Failure.invalidStore }
                let descriptor = try projection.compose(leaf.descriptor)
                result.leaves.append(Leaf(table:leaf.table,namespace:leaf.namespace,
                    descriptor:descriptor))
            }
            return result
        }

        // The first edit's namespace fixes the physical sort order. Revision
        // numbers order candidates for one key, never unrelated keys.
        func physicalNamespace(_ keys: StableKeys) throws -> (logical: Data, physical: Data)? {
            guard let first = leaves.dropLast().last else { return nil }
            func prefix(_ text: String) throws -> Data {
                var bytes = Data()
                guard text.count.isMultiple(of:2) else { throw Failure.invalidStore }
                var remaining = text[...]
                while !remaining.isEmpty {
                    guard let byte = UInt8(remaining.prefix(2),radix:16) else { throw Failure.invalidStore }
                    bytes.append(byte)
                    remaining = remaining.dropFirst(2)
                }
                return bytes
            }
            return try (prefix(keys.current),prefix(first.namespace))
        }

        func storage(_ keys: StableKeys) -> [String] {
            let owner = keys.prefix + "changes"
            let stable = leaves.dropLast().last?.namespace ?? keys.current
            let end = stable.count/2
            func remap(_ column: String, from: String, to: String) -> String {
                if from == to { return column }
                return "CASE WHEN substr(\(column),1,\(end))=X'\(from)' THEN CAST(X'\(to)'||substr(\(column),\(end+1)) AS BLOB) ELSE \(column) END"
            }
            let visible = remap("key",from:stable,to:keys.current)
            var schema = [
                "CREATE TABLE IF NOT EXISTS publication_edits(key BLOB,depth INTEGER,owner TEXT,value BLOB NOT NULL,PRIMARY KEY(key,depth DESC,owner)) WITHOUT ROWID",
                "CREATE VIEW \(owner) AS SELECT key,value FROM publication_edits WHERE depth=\(leaves.count) AND owner='\(owner)'",
                """
                CREATE TRIGGER \(keys.prefix)record INSTEAD OF INSERT ON \(owner) BEGIN
                  INSERT INTO publication_edits VALUES(NEW.key,\(leaves.count),'\(owner)',NEW.value);
                END
                """
            ]
            if stable != keys.current {
                schema.append("CREATE VIEW \(keys.prefix)logical_edits AS SELECT \(visible) AS key,value FROM \(owner)")
            }
            return schema
        }

        func mount(_ keys: StableKeys, width: Int, blocks: AddressRuns) throws -> (views:[String],point:String,window:String) {
            guard let root = leaves.last, root.table.hasSuffix("storagekit_kv") else { throw Failure.invalidStore }
            let end = keys.current.count/2+1
            let current = keys.namespace
            let parent = "X'\(root.namespace)'"
            let upper = "X'\(keys.current)FF'"
            let rootUpper = "X'\(root.namespace)FF'"
            let edits = keys.prefix+"changes"
            guard let first = leaves.dropLast().last else { throw Failure.invalidStore }
            let stable = "X'\(first.namespace)'"
            let prior = leaves.dropLast().map {
                "\"\($0.table)\":\"\($0.descriptor.map { String(format:"%02X",$0) }.joined())\""
            }
            let history = "{" + (["\"\(edits)\":\"\""]+prior).joined(separator:",") + "}"
            let tag = "json_extract('\(history)','$.'||e.owner)"
            let rootTag = root.descriptor.map { String(format:"%02X",$0) }.joined()
            // Search newest first and stop on a tombstone. A discarded sibling
            // can never enter this snapshot, even if its sequence is newer.
            let matched = """
            SELECT * FROM (SELECT e.value AS payload,unhex(\(tag)) AS tag FROM publication_edits e
              WHERE e.key=CASE WHEN ?1>=\(current) AND ?1<\(upper)
               THEN CAST(\(stable)||substr(?1,\(end)) AS BLOB) ELSE ?1 END
              AND \(tag) IS NOT NULL ORDER BY e.depth DESC LIMIT 1)
            UNION ALL SELECT value,X'\(rootTag)' FROM \(root.table) WHERE key=
              CASE WHEN ?1>=\(current) AND ?1<\(upper) THEN CAST(\(parent)||substr(?1,\(end)) AS BLOB) ELSE ?1 END
            LIMIT 1
            """
            let start = "(CAST(substr(k.key,\(end+4)) AS INTEGER)*\(width))"
            let page = IdentifierWindow(width:width)
            let fragments: [String]
            // Inline short directories so a window spanning several blocks
            // pays only for the blocks, without traversing a virtual table.
            // Keep compound statement size bounded for fragmented directories.
            if blocks.runs.count <= 5 {
                fragments = blocks.runs.map { run in
                    let shared = run.table.hasSuffix("_changes")
                    return page.fragment(owner:shared ? "publication_blocks" : run.table,
                        shift:String(run.shift),lower:"max(\(run.first-1),\(start))",
                        upper:"min(\(run.last),\(start)+\(width))",scope:shared ? "'\(run.table)'" : nil)
                }
            } else {
                let groups = Dictionary(grouping:blocks.runs) { $0.table.hasSuffix("_changes") ? "publication_blocks" : $0.table }
                fragments = groups.keys.sorted().map { table in
                    // Expand just the spans intersecting this identifier page.
                    // The expression is balanced to avoid deep SQL trees.
                    func spans(_ runs: ArraySlice<AddressRuns.Run>) -> String {
                        guard let run = runs.first else { return "''" }
                        if runs.count == 1 {
                            return """
                            CASE WHEN \(start)<\(run.last) AND \(start)+\(width)>\(run.first-1)
                              THEN '[\(run.first-1),\(run.last),\(run.shift),"\(run.table)"],' ELSE '' END
                            """
                        }
                        let middle = runs.count/2
                        return "(\(spans(runs.prefix(middle)))||\(spans(runs.dropFirst(middle))))"
                    }
                    let selected = spans(groups[table,default:[]][...])
                    return page.fragment(owner:table,shift:"r.value->>2",
                        lower:"max(r.value->>0,\(start))",upper:"min(r.value->>1,\(start)+\(width))",
                        from:"json_each('['||rtrim(\(selected),',')||']') r CROSS JOIN ",
                        scope:table=="publication_blocks" ? "(r.value->>3)" : nil)
                }
            }
            let ids = page.identifiers(in:fragments)
            let body = """
            CASE WHEN k.key<\(current) OR k.key>=\(upper) OR length(k.tag)=0 THEN k.payload
            ELSE CAST(k.tag|| CASE WHEN substr(k.key,\(end),4)=X'6964733A' THEN X'53494431'||\(ids) ELSE X'' END || k.payload AS BLOB) END
            """
            let point = """
            SELECT \(body) AS value FROM (SELECT ?1 AS key,* FROM (\(matched))) k
             WHERE length(k.payload)>0 AND substr(?1,1,\(end-1)) NOT IN (\(parent),\(stable))
            """
            // A non-versioned control key can sort between the physical
            // namespace and the visible namespace. Seek both disjoint sets
            // before ranking, translating only the versioned interval.
            func interval(_ key: String, _ namespace: String) -> String {
                """
                 AND (
                   (\(key)>=?1 AND \(key)<?2 AND substr(\(key),1,\(end-1))<>\(namespace)
                     AND (?1<\(current) OR ?2>\(upper)))
                   OR
                   (\(key)>=CASE WHEN ?1<\(current) THEN \(namespace)
                      ELSE CAST(\(namespace)||substr(?1,\(end)) AS BLOB) END
                    AND \(key)<CASE WHEN ?2>=\(upper) THEN CAST(\(namespace)||X'FF' AS BLOB)
                      ELSE CAST(\(namespace)||substr(?2,\(end)) AS BLOB) END
                    AND ?1<\(upper) AND ?2>\(current)))
                """
            }
            func snapshot(bounded: Bool) -> String {
                let edits = bounded ? interval("e.key",stable) : ""
                let original = bounded ? " WHERE 1"+interval("key",parent) : ""
                return """
                WITH edits AS (
                  SELECT CASE WHEN substr(e.key,1,\(end-1))=\(stable)
                    THEN CAST(\(current)||substr(e.key,\(end)) AS BLOB) ELSE e.key END AS key,
                    e.value AS payload,unhex(\(tag)) AS tag,-e.depth AS priority
                  FROM publication_edits e WHERE \(tag) IS NOT NULL\(edits)
                  UNION ALL SELECT CASE WHEN key>=\(parent) AND key<\(rootUpper)
                    THEN CAST(\(current)||substr(key,\(end)) AS BLOB) ELSE key END,value,X'\(rootTag)',\(leaves.count)
                  FROM \(root.table)\(original)
                ), ranked AS (SELECT *,row_number() OVER (PARTITION BY key ORDER BY priority) AS winner FROM edits)
                SELECT k.key,\(body) AS value FROM ranked k WHERE winner=1 AND length(k.payload)>0
                """
            }
            let all = "CREATE VIEW \(keys.prefix)storagekit_kv AS "+snapshot(bounded:false)
            return ([all],point,snapshot(bounded:true))
        }
    }
}
