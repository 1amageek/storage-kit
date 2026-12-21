/// Each record is [id, category, flag, latitude, longitude, first, last,
/// interval count, ordering]. The ordered upper fence survives deletions.
/// The sentinel owns the remaining coordinate space, including an empty tree.
public enum SpatialBlocks {
    public static let capacity = 600

    // Latitude strips cluster longitudes together inside each strip.
    private static func band(_ latitude:String) -> String {
        "(CAST(("+latitude+")+90 AS INTEGER)-90)"
    }

    // Keep summary and points in the same write. No additional table reads
    // or trigger recursion are needed to repair either side of a split.
    /// Returning NULL forces exact evaluation. The extra group detects overflow.
    public static func frequencies(in batch: String, positions: String) -> String {
        func field(_ index: Int) -> String { "json_extract(\(batch),'$['||pos||'][\(index)]')" }
        return """
        (SELECT CASE WHEN count(*) BETWEEN 1 AND 32 AND min(single)=1
           THEN json_group_array(json_array(category,lo,hi,n)) END
         FROM (SELECT \(field(1)) AS category,\(field(5)) AS lo,\(field(6)) AS hi,
                      count(*) AS n,min(coalesce(\(field(7))=1,0)) AS single
               FROM \(positions) WHERE pos<json_array_length(\(batch))
               GROUP BY 1,2,3 ORDER BY 1,2,3 LIMIT 33))
        """
    }

    private static func bounds(_ positions: String) -> String {
        func value(_ i:Int) -> String { "json_extract(batch,'$['||pos||'][\(i)]')" }
        return """
        (SELECT json_array(min(\(value(3))),max(\(value(3))),min(\(value(4))),max(\(value(4))),
                           max(\(value(5))),min(\(value(6))),max(\(value(7))),count(*),
                           CASE WHEN min(\(value(7)))=1 AND max(\(value(7)))=1 THEN
                             CASE WHEN min(\(value(1)))=max(\(value(1))) AND min(\(value(5)))=max(\(value(5)))
                                        AND min(\(value(6)))=max(\(value(6)))
                                  THEN json_array(json_array(min(\(value(1))),min(\(value(5))),min(\(value(6))),count(*)))
                                  WHEN count(*)<=32 THEN json(\(frequencies(in:"batch",positions:ordinals(32))))
                             END END)
         FROM \(positions) WHERE pos<json_array_length(batch))
        """
    }

    // Limit the size of the complete trigger program compiled for every
    // update. A split only visits the 301 possible entries on either side.
    private static var splitPositions: String {
        ordinals(301)
    }

    public static var schema: [String] {
        [
            """
            CREATE TABLE spatial_blocks(north REAL,east REAL,fence TEXT,points TEXT NOT NULL
              CHECK(json_array_length(points)<=601),summary TEXT,PRIMARY KEY(north,east,fence)) STRICT, WITHOUT ROWID
            """,
            """
            CREATE TRIGGER split_points AFTER UPDATE OF points ON spatial_blocks
            WHEN json_array_length(NEW.points)>600 BEGIN
              INSERT INTO spatial_blocks
              SELECT \(band("json_extract(batch,'$[#-1][3]')")),json_extract(batch,'$[#-1][4]'),
                     json_extract(batch,'$[#-1][0]'),batch,\(bounds(splitPositions)) FROM (
                SELECT (SELECT json_group_array(jsonb_extract(data,'$['||pos||']')) FROM \(splitPositions) WHERE pos<300) AS batch
                FROM (SELECT jsonb(NEW.points) AS data LIMIT -1 OFFSET 0) LIMIT -1 OFFSET 0);
              UPDATE spatial_blocks SET (points,summary)=(
                SELECT batch,\(bounds(splitPositions)) FROM (SELECT (
                SELECT (SELECT json_group_array(jsonb_extract(data,'$['||(pos+300)||']')) FROM \(splitPositions) WHERE pos<=300)
                FROM (SELECT jsonb(NEW.points) AS data LIMIT -1 OFFSET 0)) AS batch LIMIT -1 OFFSET 0))
              WHERE (north,east,fence)=(NEW.north,NEW.east,NEW.fence);
            END
            """
        ]
    }

    /// Run before enabling the edit triggers, inside the install transaction.
    public static func populate(from records: String) -> String {
        """
        INSERT INTO spatial_blocks
        WITH ranked AS (
          SELECT point,row_number() OVER(ORDER BY \(band("point->>3")),point->>4,point->>0) AS n
          FROM (\(records)) WHERE point->>3 IS NOT NULL
        ), batches AS (
          SELECT (n-1)/540 AS bucket,json_group_array(json(point) ORDER BY n) AS batch,
                 json_array(min(point->>3),max(point->>3),min(point->>4),max(point->>4),
                            max(point->>5),min(point->>6),max(point->>7),count(*)) AS summary
          FROM ranked GROUP BY 1
        ), covered AS (
          SELECT bucket,batch,json_insert(summary,'$[#]',json(\(frequencies(in:"batch",positions:positions)))) AS summary FROM batches
        )
        SELECT \(band("batch->>'$[#-1][3]'")),batch->>'$[#-1][4]',batch->>'$[#-1][0]',batch,summary
        FROM covered WHERE bucket<(SELECT max(bucket) FROM batches)
        UNION ALL SELECT 91,181,'',coalesce((SELECT batch FROM covered ORDER BY bucket DESC LIMIT 1),'[]'),(SELECT summary FROM covered ORDER BY bucket DESC LIMIT 1)
        """
    }

    private static func owner(_ latitude:String,_ longitude:String,_ id:String) -> String {
        "(north,east,fence)=(SELECT north,east,fence FROM spatial_blocks WHERE (north,east,fence)>=( " +
        band(latitude) + "," + longitude + "," + id + ") ORDER BY north,east,fence LIMIT 1)"
    }

    public static func insert(latitude:String, longitude:String, id:String, point:String) -> String {
        // Maintain the sort invariant within the one owning block. Positions
        // are literal ordinals, including the new slot for a pending split.
        let key = "("+band(latitude)+","+longitude+","+id+")"
        func existing(_ entry:String) -> String {
            return "("+band("("+entry+")->>3")+",("+entry+")->>4,("+entry+")->>0)"
        }
        // Find the insertion boundary without a second linear traversal.
        let before = existing("jsonb_extract(data,'$['||((lo+hi)/2)||']')")+"<"+key
        let insertion = """
        WITH RECURSIVE search(lo,hi) AS (
          SELECT 0,n UNION ALL
          SELECT CASE WHEN \(before) THEN (lo+hi)/2+1 ELSE lo END,
                 CASE WHEN \(before) THEN hi ELSE (lo+hi)/2 END
          FROM search WHERE lo<hi
        ) SELECT lo FROM search WHERE lo=hi
        """
        return """
        UPDATE spatial_blocks SET (points,summary)=(
                SELECT batch,\(bounds(positions)) FROM (SELECT (
          SELECT CASE
            WHEN n=0 OR \(existing("points->'$[#-1]'"))<\(key) THEN json_insert(points,'$[#]',json(item))
            WHEN \(key)<\(existing("points->'$[0]'")) THEN '['||item||','||substr(points,2)
            ELSE (
              SELECT (SELECT json_group_array(CASE WHEN pos=atIndex THEN jsonb(item)
                  ELSE jsonb_extract(data,'$['||(pos-(pos>atIndex))||']') END)
                FROM \(ordinals(capacity+1)) WHERE pos<=n)
              FROM (SELECT (\(insertion)) AS atIndex
                    LIMIT -1 OFFSET 0))
            END
          FROM (SELECT jsonb(points) AS data,json_array_length(points) AS n,json(\(point)) AS item LIMIT -1 OFFSET 0)
        ) AS batch LIMIT -1 OFFSET 0)) WHERE \(owner(latitude,longitude,id));
        SELECT CASE WHEN changes()!=1 THEN RAISE(ABORT,'missing spatial owner') END;
        """
    }

    public static var positions: String { ordinals(capacity) }

    private static func ordinals(_ count:Int) -> String {
        "(SELECT column1 AS pos FROM (VALUES " + (0..<count).map { "(" + String($0) + ")" }.joined(separator:",") + "))"
    }

    public static func remove(latitude:String, longitude:String, id:String) -> String {
        """
        UPDATE spatial_blocks SET (points,summary)=(SELECT batch,\(bounds(positions)) FROM (SELECT json_remove(points,coalesce((
          SELECT '$['||pos||']' FROM \(positions) WHERE pos<json_array_length(points) AND json_extract(points,'$['||pos||'][0]')=\(id)
        ),RAISE(ABORT,'missing point'))) AS batch LIMIT -1 OFFSET 0)) WHERE \(owner(latitude,longitude,id));
        SELECT CASE WHEN changes()!=1 THEN RAISE(ABORT,'missing spatial owner') END;
        """
    }

    /// Include the first block straddling the high end, but no later blocks.
    public static func range(south:String,north:String) -> String {
        "spatial_blocks WHERE north BETWEEN ("+band(south)+") AND coalesce((SELECT min(north) FROM spatial_blocks WHERE north>("+band(north)+")),91)"
    }
}

extension SpatialBlocks {
    /// A block crossing a gap cannot certify containment, even if both
    /// endpoints are in the query. Unknown bounds require point checks.
    public static func contained(west: String, south: String, east: String, north: String, crossing: Bool) -> String {
        let join = crossing ? " OR " : " AND "
        return "coalesce((summary->>7)>0 AND (summary->>0)>=" + south +
            " AND (summary->>1)<=" + north + " AND ((summary->>2)>=" +
            west + join + "(summary->>3)<=" + east + "),0)"
    }
}
