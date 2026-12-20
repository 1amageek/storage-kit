import Foundation

extension PublicationStorage {
    /// Each layer names a physical leaf. No lookup calls a previous logical view.
    struct KeyDirectory: Codable {
        struct Leaf: Codable {
            let table, namespace: String
            let descriptor: Data
            let exclusions: [String]
        }
        var leaves: [Leaf] = []

        func extending(_ keys: StableKeys, exclusions: [String], projection: KeyProjection) throws -> KeyDirectory {
            let physical = keys.source + (leaves.isEmpty ? "storagekit_kv" : "changes")
            var result = KeyDirectory(leaves:[Leaf(table:physical,namespace:keys.prior,
                descriptor:projection.descriptor,exclusions:exclusions)])
            for leaf in leaves {
                guard leaf.table.range(of:"^pub_[0-9a-f]{64}_(storagekit_kv|changes)$",options:.regularExpression) != nil,
                      leaf.namespace.count == keys.prior.count, leaf.namespace.allSatisfy(\.isHexDigit),
                      leaf.exclusions.allSatisfy({$0.range(of:"^k.key NOT BETWEEN X'[0-9A-F]+' AND X'[0-9A-F]+'$",options:.regularExpression) != nil})
                else { throw Failure.invalidStore }
                let descriptor = try projection.compose(leaf.descriptor)
                result.leaves.append(Leaf(table:leaf.table,namespace:leaf.namespace,
                    descriptor:descriptor,exclusions:leaf.exclusions))
            }
            return result
        }

        func mount(_ keys: StableKeys, width: Int) -> (views:[String],point:String) {
            let end = keys.current.count/2+1
            let current = keys.namespace
            let destination = keys.prefix+"changes"
            var ordinary = ["SELECT key,value FROM \(destination) WHERE key<\(current) OR key>=X'\(keys.current)FF'"]
            var postings = ["SELECT key,value FROM \(destination) WHERE key>=\(current) AND key<X'\(keys.current)FF' AND length(value)>0"]
            var points = ["SELECT value FROM \(destination) WHERE key=?1 AND length(value)>0"]
            var newer = [(destination,keys.current)]
            var removed = Set<String>()
            for leaf in leaves {
                let stem = leaf.namespace
                let earlier = "X'\(stem)'"
                removed.formUnion(leaf.exclusions)
                let direct = newer.map { "NOT EXISTS(SELECT 1 FROM \($0.0) d WHERE d.key=k.key)" }
                let retained = (removed.sorted()+direct).joined(separator:" AND ")
                ordinary.append("SELECT k.key,k.value FROM \(leaf.table) k WHERE (k.key<\(earlier) OR k.key>=X'\(stem)FF') AND \(retained)")
                let suffix = "substr(k.key,\(end))"
                let shadows = newer.map { "NOT EXISTS(SELECT 1 FROM \($0.0) d WHERE d.key=CAST(X'\($0.1)'||\(suffix) AS BLOB))" }.joined(separator:" AND ")
                let descriptor = leaf.descriptor.map { String(format:"%02X",$0) }.joined()
                let start = "(CAST(substr(k.key,\(end+4)) AS INTEGER)*\(width))"
                let ids = """
                (SELECT printf('%08d',length(CAST(group_concat(p.c1,char(0) ORDER BY p.c0) AS BLOB)))||group_concat(p.c1,char(0) ORDER BY p.c0)
                 FROM \(keys.prefix)storagekit_relation_101 p WHERE p.scope=1 AND p.c0>=\(start) AND p.c0<\(start)+\(width))
                """
                let body = """
                CAST(X'\(descriptor)'|| CASE WHEN substr(k.key,\(end),4)=X'6964733A' THEN X'53494431'||\(ids) ELSE X'' END || k.value AS BLOB)
                """
                let visible = "k.key>=\(earlier) AND k.key<X'\(stem)FF' AND length(k.value)>0 AND \(shadows)"
                postings.append("SELECT CAST(\(current)||\(suffix) AS BLOB) AS key,\(body) AS value FROM \(leaf.table) k WHERE \(visible)")
                points.append("SELECT \(body) FROM \(leaf.table) k WHERE ?1>=\(current) AND ?1<X'\(keys.current)FF' AND k.key=CAST(\(earlier)||substr(?1,\(end)) AS BLOB) AND \(visible)")
                newer.append((leaf.table,stem))
            }
            let table = keys.prefix+"storagekit_direct"
            points.append("SELECT value FROM \(table) WHERE key=?1 AND (?1<\(current) OR ?1>=X'\(keys.current)FF')")
            let views = ["CREATE VIEW \(table) AS "+ordinary.joined(separator:" UNION ALL "),
                         "CREATE VIEW \(keys.prefix)storagekit_kv AS SELECT * FROM \(table) UNION ALL "+postings.joined(separator:" UNION ALL ")]
            return (views,"SELECT value FROM ("+points.joined(separator:" UNION ALL ")+") LIMIT 1")
        }
    }
}
