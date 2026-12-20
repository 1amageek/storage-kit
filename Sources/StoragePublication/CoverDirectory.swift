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
                if dirty.contains(slot/256) {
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
            let groups = Dictionary(grouping:sourceRuns,by: \.table)
            var parts = [String]()
            for table in groups.keys.sorted() {
                let spans = groups[table,default:[]].map { "[\($0.first-1),\($0.last),\($0.shift)]" }.joined(separator:",")
                let scope = Self.scope(table)
                parts.append("""
                SELECT b.block*256+j.key+(r.value->>2) AS slot, j.value AS record,
                  jsonb_extract(b.children,'$['||j.key||']') AS child
                FROM json_each('[\(spans)]') r CROSS JOIN \(table) b CROSS JOIN json_each(b.records) j
                WHERE b.scope=\(scope) AND b.block BETWEEN ((r.value->>0)-(r.value->>2))/256
                  AND ((r.value->>1)-1-(r.value->>2))/256
                  AND b.block*256+j.key+(r.value->>2) BETWEEN (r.value->>0) AND (r.value->>1)-1
                """)
            }
            self.projection = parts.isEmpty ? "" : """
             UNION ALL SELECT '\(new)',slot/256,
               jsonb_group_array(jsonb_set(record,'$[0]',slot) ORDER BY slot),
               jsonb_group_array(child ORDER BY slot) FROM (\(parts.joined(separator:" UNION ALL "))) GROUP BY slot/256
            """
        }

        static func scope(_ table: String) -> String {
            let suffix = table.hasSuffix("_changes") ? "storagekit_relation_101_cover_changes" : "storagekit_relation_101_cover"
            return "(SELECT name FROM \(table.dropLast(suffix.count))storagekit_scopes WHERE id=1)"
        }

        func child(in ranks: Range<Int>, at prior: String) -> String {
            let owners = Set(slots[ranks].compactMap { $0?.0 }).sorted()
            var options = [String]()
            for owner in owners {
                let scope = owner == base ? "'\(old)'" : Self.scope(owner)
                let lookup = """
                (SELECT jsonb_extract(b.children,'$['||((\(prior))%256)||']')
                 FROM \(owner) b WHERE b.scope=\(scope) AND b.block=(\(prior))/256)
                """
                if owners.count == 1 { return lookup }
                let list = ranks.filter { slots[$0]?.0 == owner }.map(String.init).joined(separator:",")
                options.append("WHEN p.c0 IN (\(list)) THEN \(lookup)")
            }
            return options.isEmpty ? "NULL" : "CASE "+options.joined(separator:" ")+" END"
        }
    }
}
