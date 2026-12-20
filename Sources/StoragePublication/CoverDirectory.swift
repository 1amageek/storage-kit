extension PublicationStorage {
    /// Map logical slots to the immutable block that last supplied their payload.
    /// A publication never needs to open its parent's composed cover.
    struct CoverDirectory {
        let addresses: AddressRuns
        let slots: [(String,Int)?]
        let projection: String
        let base: String
        let old: String
        let usesPhysicalOwners: Bool

        init(_ changes: BlockChanges, previous: AddressRuns, source: String, destination: String, old: String, new: String) throws {
            self.base = source+"storagekit_relation_101_cover"
            self.old = old
            self.usesPhysicalOwners = !previous.runs.isEmpty
            let dirty = Set(changes.changed)
            var addresses = AddressRuns()
            var slots = [(String,Int)?]()
            for (slot,prior) in changes.positions.enumerated() {
                if let prior {
                    let reference = try previous.address(at:Int64(prior+1),fallback:base)
                    slots.append((reference.0,Int(reference.1)-1))
                } else { slots.append(nil) }
                let row = Int64(slot+1)
                // Preserve the contiguous foundation span even inside a rebuilt
                // block. Otherwise each insertion spills one extra physical
                // owner across the next boundary. Coalesce edits in this block.
                if dirty.contains(slot/256), slots[slot]?.0.hasSuffix("_changes") != false {
                    addresses.append(table:destination,ordinal:row,shift:0)
                } else if let (owner,rank) = slots[slot] {
                    addresses.append(table:owner,ordinal:Int64(rank+1),shift:Int64(slot-rank))
                } else { throw Failure.invalidStore }
            }
            self.addresses = addresses
            self.slots = slots
            if previous.runs.isEmpty {
                self.projection = changes.projection(table:base,old:old,new:new)
                return
            }
            let sourceRuns = addresses.runs.filter { $0.table != destination }
            let parts = Self.sources(sourceRuns).map { source in
                """
                SELECT b.block*256+j.key+(r.value->>2) AS slot,j.value AS record,
                 jsonb_extract(b.children,'$['||j.key||']') AS child
                FROM json_each('[\(source.spans)]') r CROSS JOIN \(source.table) b CROSS JOIN json_each(b.records) j
                WHERE (r.value->>0)<(o.block+1)*256 AND (r.value->>1)>o.block*256
                 AND b.scope=\(source.scope)
                 AND b.block BETWEEN (max(r.value->>0,o.block*256)-(r.value->>2))/256
                     AND (min(r.value->>1,(o.block+1)*256)-1-(r.value->>2))/256
                 AND b.block*256+j.key+(r.value->>2) BETWEEN max(r.value->>0,o.block*256)
                     AND min(r.value->>1,(o.block+1)*256)-1
                """
            }
            let records = parts.joined(separator:" UNION ALL ")
            let retained = dirty.isEmpty ? "1" : "o.block NOT IN ("+dirty.sorted().map(String.init).joined(separator:",")+")"
            // Correlate both aggregates with a filtered output block. Grouping
            // expanded slots first needlessly materializes the entire snapshot.
            self.projection = parts.isEmpty ? "" : """
             UNION ALL SELECT '\(new)',o.block,
               (SELECT jsonb_group_array(jsonb_set(record,'$[0]',slot) ORDER BY slot) FROM (\(records))),
               (SELECT jsonb_group_array(jsonb(child) ORDER BY slot) FROM (\(records)))
             FROM (WITH RECURSIVE blocks(block) AS (
                VALUES(0) UNION ALL SELECT block+1 FROM blocks WHERE block<\((changes.positions.count-1)/256)
             ) SELECT block FROM blocks) o WHERE \(retained)
            """
        }

        static func sources(_ runs: [AddressRuns.Run]) -> [(table:String,scope:String,spans:String)] {
            let groups = Dictionary(grouping:runs) { $0.table.hasSuffix("_changes") ? "publication_blocks" : $0.table }
            return groups.keys.sorted().map { table in
                let spans = groups[table,default:[]].map {
                    "[\($0.first-1),\($0.last),\($0.shift),\"\($0.table)\"]"
                }.joined(separator:",")
                return (table,table=="publication_blocks" ? "(r.value->>3)" : scope(table),spans)
            }
        }

        static func scope(_ table: String) -> String {
            let suffix = table.hasSuffix("_changes") ? "storagekit_relation_101_cover_changes" : "storagekit_relation_101_cover"
            return "(SELECT name FROM \(table.dropLast(suffix.count))storagekit_scopes WHERE id=1)"
        }

        func child(in ranks: Range<Int>, at prior: String) -> String {
            let owners = slots[ranks].map { $0?.0 ?? "" }
            let physical = Set(owners.filter { !$0.isEmpty })
            if physical.isEmpty { return "NULL" }
            let root = physical.first { !$0.hasSuffix("_changes") }
            let pool = physical.filter { $0.hasSuffix("_changes") }
            func lookup(_ table: String, _ scope: String) -> String {
                "(SELECT jsonb_extract(b.children,'$['||((\(prior))%256)||']') FROM \(table) b WHERE b.scope=\(scope) AND b.block=(\(prior))/256)"
            }
            if let root, pool.isEmpty { return lookup(root,root == base ? "'\(old)'" : Self.scope(root)) }
            if root == nil, let only = pool.first, pool.count == 1 { return lookup("publication_blocks","'\(only)'") }
            let keys = physical.sorted()
            let ordinal = owners.map { String(keys.firstIndex(of:$0) ?? -1) }.joined(separator:",")
            let selector = "json_extract('[\(ordinal)]','$['||(p.c0%256)||']')"
            let owner = "json_extract('[\"\(keys.joined(separator:"\",\""))\"]','$['||(\(selector))||']')"
            let shared = lookup("publication_blocks",owner)
            guard let root else { return shared }
            return "CASE WHEN \(owner)='\(root)' THEN \(lookup(root,Self.scope(root))) ELSE \(shared) END"
        }
    }
}
