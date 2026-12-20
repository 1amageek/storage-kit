extension BlockChanges {
    /// A shifted run references immutable source blocks directly. Seek to
    /// the requested output block before unpacking either boundary slice.
    func projection(table: String, old: String, new: String) -> String {
        guard !borrowed.isEmpty else { return "" }
        let spans = borrowed.map { "[\($0.lower),\($0.upper),\($0.prior)]" }.joined(separator:",")
        let start = "max(b.block*256, s.value->>2)"
        let limit = "min((b.block+1)*256, (s.value->>2)+(s.value->>1)-(s.value->>0))"
        let displacement = "((s.value->>0)-(s.value->>2))"
        let slot = "(b.block*256+j.key+\(displacement))"
        return """
         UNION ALL SELECT '\(new)', output.block,
          jsonb_group_array(jsonb_set(j.value,'$[0]',\(slot)) ORDER BY \(slot)),
          jsonb_group_array(jsonb_extract(b.children,'$['||j.key||']') ORDER BY \(slot))
         FROM (WITH RECURSIVE blocks(block) AS (
           VALUES(0) UNION ALL SELECT block+1 FROM blocks WHERE block<\((positions.count-1)/256)
         ) SELECT block FROM blocks) output
         CROSS JOIN json_each('[\(spans)]') s
         CROSS JOIN \(table) b CROSS JOIN json_each(b.records) j
         WHERE output.block BETWEEN (s.value->>0)/256 AND ((s.value->>1)-1)/256
          AND b.scope='\(old)' AND b.block BETWEEN max(0,output.block*256-\(displacement))/256
             AND ((output.block+1)*256-1-\(displacement))/256
          AND b.block*256+j.key>=\(start) AND b.block*256+j.key<\(limit)
          AND \(slot)/256=output.block GROUP BY output.block
        """
    }
}
