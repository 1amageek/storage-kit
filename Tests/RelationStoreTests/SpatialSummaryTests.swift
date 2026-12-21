import RelationStore
import Testing

@Test func editsKeepBothSpatialSummaries() throws {
    let db = try RelationStore(path:":memory:")
    for sql in SpatialBlocks.schema { try db.perform(sql) }
    try db.perform("CREATE TABLE places(id TEXT PRIMARY KEY,x REAL,y REAL)")
    try db.perform("WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<540) INSERT INTO places SELECT printf('%03d',i),35,i/10.0 FROM n")
    try db.perform(SpatialBlocks.populate(from:"SELECT json_array(id,'a',1,x,y,1,2,1) point FROM places"))
    let add = SpatialBlocks.insert(latitude:"NEW.x",longitude:"NEW.y",id:"NEW.id",point:"json_array(NEW.id,'a',1,NEW.x,NEW.y,1,2,1)")
    let remove = SpatialBlocks.remove(latitude:"OLD.x",longitude:"OLD.y",id:"OLD.id")
    try db.perform("CREATE TRIGGER add_point AFTER INSERT ON places BEGIN "+add+" END")
    try db.perform("CREATE TRIGGER drop_point AFTER DELETE ON places BEGIN "+remove+" END")
    func check(_ n:Int64) throws {
        let totals = try db.rows("""
        SELECT count(*),sum(json_array_length(points)),sum(summary IS (
          SELECT json_array(min(value->>3),max(value->>3),min(value->>4),max(value->>4),
            max(value->>5),min(value->>6),max(value->>7),count(*)) FROM json_each(points)))
        FROM spatial_blocks
        """,limit:1)
        #expect(totals == [[.integer(2),.integer(n),.integer(2)]])
    }
    try db.write {
        try db.perform("WITH RECURSIVE n(i) AS (VALUES(541) UNION ALL SELECT i+1 FROM n WHERE i<601) INSERT INTO places SELECT printf('%03d',i),35,i/10.0 FROM n")
        try check(601)
    }
    enum Stop: Error { case abort }
    do {
        try db.write {
            try db.perform("DELETE FROM places WHERE id IN ('001','601')")
            try check(599)
            throw Stop.abort
        }
    } catch Stop.abort {}
    try check(601)
    try db.perform("DELETE FROM places WHERE id='002'")
    try db.perform("INSERT INTO places VALUES('002',34,-15)")
    try check(601)
}

@Test func containmentRequiresCompleteBoundsAndKnownCount() throws {
    let db = try RelationStore(path: ":memory:")
    let test = SpatialBlocks.contained(west:"170",south:"-10",east:"-170",north:"10",crossing:true)
    let sql = "SELECT "+test+" FROM (SELECT ? AS summary)"
    for (value, expected) in [("[0,1,175,179,1,2,1,2]",1),("[0,1,-179,-175,1,2,1,2]",1),("[0,1,-179,179,1,2,1,2]",0),("[0,11,175,179,1,2,1,2]",0),("null",0)] {
        #expect(try db.rows(sql,[.text(value)],limit:1) == [[.integer(Int64(expected))]])
    }
}
