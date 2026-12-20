extension PublicationStorage {
    /// Read the original covering blocks, never a view computing all display ranks.
    /// Each fragment identifies a half-open logical span in one physical owner.
    struct IdentifierWindow {
        let width: Int

        func fragment(owner: String, shift: String, lower: String, upper: String, from: String = "", scope: String? = nil) -> String {
            let left = "(\(lower)-(\(shift)))"
            let right = "(\(upper)-(\(shift)))"
            return """
            SELECT b.records AS payload,b.block*256+(\(shift)) AS rank,
             max(0,\(left)-b.block*256) AS lo,min(256,\(right)-b.block*256) AS hi
            FROM \(from)\(owner) b
            WHERE \(lower)<\(upper) AND b.scope=\(scope ?? CoverDirectory.scope(owner))
            AND b.block BETWEEN \(left)/256 AND (\(right)-1)/256
            """
        }

        func identifiers(in fragments: [String]) -> String {
            // Bound expression depth for wider pages. Expanding all offsets via
            // json_each charges for every slot of the underlying 256-row block.
            let stride = min(width,30)
            let parts = fragments.joined(separator:" UNION ALL ")
            let fields = (0..<stride).map { i in
                let separator = i == 0 ? "" : "char(0)||"
                return "CASE WHEN lo+\(i)<hi THEN \(separator)json_extract(payload,'$['||(lo+\(i))||'][1]') ELSE '' END"
            }.joined(separator:"||")
            if width <= stride {
                return """
                (SELECT printf('%08d',length(CAST(list AS BLOB)))||list
                 FROM (SELECT group_concat(\(fields),char(0) ORDER BY rank+lo) AS list FROM (\(parts))))
                """
            }
            let continuation = width > stride ? """
            UNION ALL SELECT payload,rank,lo+\(stride),hi FROM windows WHERE lo+\(stride)<hi
            """ : ""
            return """
            (WITH RECURSIVE parts AS MATERIALIZED (\(parts)),
             windows AS (SELECT * FROM parts \(continuation)),
             ids AS (SELECT group_concat(\(fields),char(0) ORDER BY rank+lo) AS list FROM windows)
             SELECT printf('%08d',length(CAST(list AS BLOB)))||list FROM ids)
            """
        }
    }
}
