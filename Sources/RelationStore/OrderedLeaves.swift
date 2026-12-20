/// A compact covering index for a strict (ordering,id) key. The owner
/// installs its triggers only after the one-time bulk load. Each edit
/// rewrites at most two existing leaves. SQLite serializes writers.
public enum OrderedLeaves {
    public static var tables: [String] { [
        "CREATE TABLE key_leaves(upper_order TEXT,upper_id TEXT,entries TEXT NOT NULL,packed TEXT NOT NULL,PRIMARY KEY(upper_order,upper_id)) STRICT, WITHOUT ROWID",
        "CREATE TABLE leaf_edit(upper_order TEXT,upper_id TEXT,entries TEXT NOT NULL,packed TEXT NOT NULL,PRIMARY KEY(upper_order,upper_id)) STRICT, WITHOUT ROWID"
    ] }

    // All text fields are non-empty and contain no NUL. Encode with hex
    // before concatenation so commas and punctuation are unambiguous.
    public static func page(limit: Int) -> String {
        precondition((1...30).contains(limit))
        // The outer loop is an indexed, ordered two-fence seek. Enumerate
        // literal positions in SQLite's VALUES order and validate the
        // strict order again when decoding the bounded wire value.
        return """
        SELECT group_concat(hex(a)||'!'||hex(b),',') AS packed FROM (
          SELECT json_extract(entries,'$['||pos||'][0]') AS a,
                 json_extract(entries,'$['||pos||'][1]') AS b
          FROM (SELECT entries FROM key_leaves WHERE (upper_order,upper_id)>(?1,?2)
                ORDER BY upper_order,upper_id LIMIT 2)
          CROSS JOIN (SELECT column1 AS pos FROM (VALUES \(positions)))
          WHERE pos<json_array_length(entries) AND (a,b)>(?1,?2)
          LIMIT \(limit)
        ) HAVING count(*)>0
        """
    }

    private static var positions: String {
        (0..<60).map { "(" + String($0) + ")" }.joined(separator: ",")
    }

    /// Relational source for evaluating predicates within the storage engine.
    /// Fences are identified by (a,b), independently of their physical slots.
    public static var windows: String {
        let slots = (0..<batchWidth).map { "(" + String($0) + ")" }.joined(separator: ",")
        return """
        SELECT json_extract(data,'$['||ix||'][0]') AS a,
               json_extract(data,'$['||ix||'][1]') AS b,
               jsonb_extract(data,'$['||ix||'][2]') AS items
        FROM window_pages CROSS JOIN (SELECT column1 AS ix FROM (VALUES \(slots)))
        WHERE json_type(data,'$['||ix||']')='array'
        """
    }

    public static var windowPositions: String {
        "(SELECT column1 AS pos FROM (VALUES " + positions + "))"
    }

    public static var populate: String {
        "INSERT INTO key_leaves " + partition("SELECT ordering AS a,id AS b FROM members",bulk: true)
    }

    private static func partition(_ input: String, bulk: Bool = false, adding: Bool = false) -> String {
        // Retain the last ordered pair as the searchable upper fence.
        let group:String
        if adding {
            // A full fence splits at its previous 30th key. The inserted
            // row joins either half, so both stay within 30...31 entries.
            let pivot = "SELECT json_extract(entries,'$[29][0]'),json_extract(entries,'$[29][1]') FROM leaf_edit WHERE json_array_length(entries)=60"
            group = "coalesce((a,b)>("+pivot+"),0)"
        } else {
            let width = bulk ? "60" : "(SELECT CASE WHEN n<=60 THEN 60 ELSE (n+1)/2 END FROM (SELECT sum(json_array_length(entries))-1 AS n FROM leaf_edit))"
            group = "(row_number() OVER (ORDER BY a,b)-1)/"+width
        }
        return "SELECT json_extract(entries,'$[#-1][0]'),json_extract(entries,'$[#-1][1]'),entries,packed FROM (" +
        "SELECT json_group_array(json_array(a,b) ORDER BY a,b) AS entries,group_concat(hex(a)||'!'||hex(b),',' ORDER BY a,b) AS packed FROM (" +
        "SELECT a,b," + group + " AS bucket FROM (" + input +
        ")) GROUP BY bucket)"
    }

    private static func refresh(adding: Bool) -> String {
        let key = adding ? "NEW" : "OLD"
        let select = "SELECT * FROM key_leaves WHERE (upper_order,upper_id)>=(\(key).ordering,\(key).id) ORDER BY upper_order,upper_id LIMIT " + (adding ? "1" : "2")
        let last = adding ? "INSERT INTO leaf_edit SELECT * FROM (SELECT * FROM key_leaves ORDER BY upper_order DESC,upper_id DESC LIMIT 1) WHERE NOT EXISTS(SELECT 1 FROM leaf_edit);" : ""
        let slots = (0..<60).map { "("+String($0)+")" }.joined(separator:",")
        let values = "SELECT json_extract(entries,'$['||column1||'][0]') AS a,json_extract(entries,'$['||column1||'][1]') AS b FROM leaf_edit CROSS JOIN (VALUES"+slots+") WHERE column1<json_array_length(entries) "
        let changed = adding ? "UNION ALL SELECT NEW.ordering,NEW.id" : "AND b<>OLD.id"
        return "INSERT INTO leaf_edit " + select + ";" + last +
            "DELETE FROM key_leaves WHERE (upper_order,upper_id) IN (SELECT upper_order,upper_id FROM leaf_edit);" +
            "INSERT INTO key_leaves " + partition(values + changed, adding: adding) + ";DELETE FROM leaf_edit;"
    }

    public static var maintenance: [String] {
        let add = refresh(adding: true)
        let remove = refresh(adding: false)
        return [
            "CREATE TRIGGER add_key AFTER INSERT ON members BEGIN " + add + " END",
            "CREATE TRIGGER remove_key AFTER DELETE ON members BEGIN " + remove + " END",
            "CREATE TRIGGER move_key AFTER UPDATE OF ordering ON members WHEN NEW.ordering<>OLD.ordering BEGIN " + remove + add + " END"
        ]
    }
}

extension OrderedLeaves {
    public enum Failure: Error { case invalidIndex }

    private static func decode(_ field: ArraySlice<UInt8>) throws(Failure) -> String {
        guard !field.isEmpty, field.count.isMultiple(of: 2) else { throw .invalidIndex }
        var bytes = [UInt8]()
        bytes.reserveCapacity(field.count / 2)
        var high: UInt8 = 0
        for (i,digit) in field.enumerated() {
            let value: UInt8
            switch digit {
            case 48...57: value = digit - 48
            case 65...70: value = digit - 55
            default: throw .invalidIndex
            }
            if i.isMultiple(of: 2) { high = value << 4 }
            else { bytes.append(high | value) }
        }
        let string = String(decoding: bytes, as: UTF8.self)
        guard string.utf8.elementsEqual(bytes) else { throw .invalidIndex }
        return string
    }

    public static func unpack(_ leaves: [String], after cursor: (String,String)?, limit: Int) throws(Failure) -> [[String]] {
        guard (1...30).contains(limit), leaves.count <= 1 else { throw .invalidIndex }
        var result = [[String]]()
        for leaf in leaves {
            guard !leaf.isEmpty else { throw .invalidIndex }
            for entry in Array(leaf.utf8).split(separator: 44,omittingEmptySubsequences: false) {
                guard let separator = entry.firstIndex(of: 33) else { throw .invalidIndex }
                let order = try decode(entry[..<separator])
                let id = try decode(entry[(separator+1)...])
                if let (a,b) = result.last.map({ ($0[1],$0[0]) }) ?? cursor {
                    if order.utf8.lexicographicallyPrecedes(a.utf8) { throw .invalidIndex }
                    if a.utf8.elementsEqual(order.utf8), !b.utf8.lexicographicallyPrecedes(id.utf8) { throw .invalidIndex }
                }
                guard result.count < limit else { throw .invalidIndex }
                result.append([id,order])
            }
        }
        return result
    }
}

extension OrderedLeaves {
    public static var vacancy:String { "(SELECT slot FROM window_vacancies ORDER BY slot LIMIT 1)" }
    public static var batchWidth:Int { 12 }

    public static var batchStorage:[String] {
        let width = String(batchWidth)
        let empty = "["+Array(repeating:"null",count:batchWidth).joined(separator:",")+"]"
        let slot = "'$['||((NEW.slot-1)%"+width+")||']'"
        let value = "json_array(NEW.a,NEW.b,json(NEW.items))"
        let page = "(NEW.slot-1)/"+width
        let prior = "(OLD.slot-1)/"+width
        return [
            "CREATE TABLE window_pages(page INTEGER PRIMARY KEY,n INTEGER NOT NULL CHECK(n BETWEEN 1 AND "+width+"),data TEXT NOT NULL) STRICT",
            "CREATE TABLE window_vacancies(slot INTEGER PRIMARY KEY) STRICT",
            "CREATE TRIGGER fill_slot AFTER INSERT ON window_leaves BEGIN " +
            "DELETE FROM window_vacancies WHERE slot=NEW.slot; " +
            "INSERT INTO window_pages VALUES("+page+",1,json_set('"+empty+"',"+slot+","+value+")) " +
            "ON CONFLICT(page) DO UPDATE SET n=n+1,data=json_set(data,"+slot+","+value+"); END",
            "CREATE TRIGGER update_slot AFTER UPDATE OF items ON window_leaves BEGIN " +
            "UPDATE window_pages SET data=json_set(data,"+slot+","+value+") WHERE page="+page+"; END",
            "CREATE TRIGGER release_slot AFTER DELETE ON window_leaves BEGIN " +
            "DELETE FROM window_pages WHERE page="+prior+" AND n=1; " +
            "UPDATE window_pages SET n=n-1,data=json_set(data,'$['||((OLD.slot-1)%"+width+")||']',NULL) WHERE page="+prior+"; " +
            "INSERT INTO window_vacancies SELECT OLD.slot WHERE EXISTS(SELECT 1 FROM window_leaves WHERE slot>OLD.slot); END"
        ]
    }
}
