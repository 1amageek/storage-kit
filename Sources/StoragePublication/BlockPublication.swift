extension PublicationStorage {
    /// Preserve the layout consumed by RelationStatement. A shifted member
    /// borrows its sealed child value by prior slot, never by its new rank.
    static func prepareBlocks(_ changes: BlockChanges, source: String, prefix: String, old: String, new: String,
                              parents: RelationDelta, children: [Int:String], counts: [Int:Int],
                              emit: (Frame) throws -> Void) throws {
        guard let intervals = children[2], let terms = children[3] else { throw Failure.invalidStore }
        let cover = "storagekit_relation_101_cover"
        let destination = prefix + cover + "_changes"
        let whole = changes.retained.map(String.init).joined(separator:",")
        let base = source + cover
        let union = whole.isEmpty ? "" : """
         UNION ALL SELECT '\(new)',block,records,children FROM \(base)
         WHERE scope='\(old)' AND block IN (\(whole))
        """
        var definitions = [
            """
            CREATE TABLE \(destination)(scope TEXT NOT NULL,block INTEGER NOT NULL,
            records BLOB NOT NULL,children BLOB NOT NULL,PRIMARY KEY(scope,block),
            CHECK(length(records)+length(children)<1900000)) STRICT, WITHOUT ROWID
            """,
            "CREATE VIEW \(prefix)\(cover) AS SELECT * FROM \(destination)" + union
        ]
        for block in changes.changed {
            let lower = block * 256
            let end = min(lower + 256, changes.positions.count)
            let ranks = lower..<end
            let oldSlots = changes.positions[ranks].map { $0.map(String.init) ?? "null" }.joined(separator:",")
            let prior = "json_extract('[\(oldSlots)]','$['||(p.c0%256)||']')"
            let insert = """
            INSERT INTO \(destination)
            SELECT '\(new)',\(block),
            jsonb_group_array(jsonb_array(p.c0,p.c1,p.c2,p.c3,p.c4,p.c5,p.c6) ORDER BY p.c0),
            jsonb_group_array(CASE WHEN \(prior) IS NOT NULL THEN
                (SELECT jsonb_extract(b.children,'$['||((\(prior))%256)||']')
                 FROM \(base) b WHERE b.scope='\(old)' AND b.block=(\(prior))/256)
              ELSE jsonb_object(
                '102',(SELECT jsonb_group_array(jsonb_array(d.c2,d.c3) ORDER BY d.c1)
                  FROM \(intervals) d WHERE d.scope=p.scope AND d.c0=p.c0),
                '103',(SELECT ','||group_concat(hex(d.c2),',' ORDER BY d.c1)||','
                  FROM \(terms) d WHERE d.scope=p.scope AND d.c0=p.c0)) END ORDER BY p.c0)
            FROM (\(parents.rows(within:ranks))) p
            WHERE p.scope=1 AND p.c0>=\(lower) AND p.c0<\(end)
            """
            // Each inherited child array costs one point probe. Only changed
            // members visit the normalized occurrence and facet relations.
            let changedRows = ranks.reduce(0) { cost, rank in
                cost + (changes.positions[rank] == nil ? counts[rank,default:0] : 0)
            }
            let reads = 2048 + 8 * ranks.count + 3 * changedRows
            let proof = """
            EXISTS(SELECT 1 FROM \(destination) WHERE scope='\(new)' AND block=\(block)
              AND json_array_length(records)=\(ranks.count) AND json_array_length(children)=\(ranks.count)
              AND NOT EXISTS(SELECT 1 FROM json_each(children) WHERE type!='object'))
            """
            guard reads+512 <= 100_000 else { throw Failure.invalidBatch }
            try emit(Frame(schema:definitions+[insert],entries:[],destination:prefix+"changes",
                           reads:reads,writes:128,validation:proof))
            definitions.removeAll()
        }
        if !definitions.isEmpty {
            try emit(Frame(schema:definitions,entries:[],destination:prefix+"changes",
                           reads:128,writes:128,validation:"1"))
        }
    }
}
