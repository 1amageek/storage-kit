import RelationStore
import Testing

@Test func orderedLeavesSurviveSplitsMovesAndRemoval() throws {
    let db = try RelationStore(path: ":memory:")
    try db.perform("CREATE TABLE members(id TEXT PRIMARY KEY,ordering TEXT NOT NULL)")
    try db.perform("CREATE INDEX member_order ON members(ordering,id)")
    for sql in OrderedLeaves.tables { try db.perform(sql) }
    try db.perform(OrderedLeaves.populate)
    for sql in OrderedLeaves.maintenance { try db.perform(sql) }
    for number in (1...180).reversed() {
        try db.perform("INSERT INTO members VALUES(?,?)",[.text(String(number)),.text("one")])
    }
    try db.perform("UPDATE members SET ordering='two' WHERE id IN ('1','50','88','112')")
    try db.perform("DELETE FROM members WHERE CAST(id AS INTEGER)%3=1")
    let count = try db.rows("SELECT count(*) FROM leaf_edit",limit: 1)
    #expect(count == [[.integer(0)]])
    let expected = try db.rows("SELECT ordering,id FROM members ORDER BY ordering,id",limit: 200)
    let actual = try db.rows("SELECT json_extract(value,'$[0]'),json_extract(value,'$[1]') FROM key_leaves CROSS JOIN json_each(entries) ORDER BY upper_order,upper_id,key",limit: 200)
    #expect(expected == actual)
    let fences = try db.rows("SELECT json_array_length(entries) FROM key_leaves ORDER BY upper_order,upper_id",limit: 200)
    for row in fences.dropLast() {
        guard case .integer(let n) = row.first else { throw RelationStore.Failure.invalid }
        #expect((30...60).contains(n))
    }
    let page = try db.rows(OrderedLeaves.page(limit:30),[.text(""),.text("")],limit: 2)
    #expect(page.count == 1)
}

@Test func strictByteOrderAndDamagedEntry() throws {
    let result = try OrderedLeaves.unpack(["61!2C,62!41"],after: ("a","!"),limit: 2)
    #expect(result == [[",","a"],["A","b"]])
    #expect(throws: OrderedLeaves.Failure.self) {
        try OrderedLeaves.unpack(["FF!2C"],after: nil,limit: 2)
    }
}

@Test func bulkLeavesFillAndSplitInOrder() throws {
    let db = try RelationStore(path: ":memory:")
    try db.perform("CREATE TABLE members(id TEXT PRIMARY KEY,ordering TEXT NOT NULL)")
    try db.perform("WITH RECURSIVE r(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM r WHERE i<120) INSERT INTO members SELECT printf('%03d',i),'one' FROM r")
    for sql in OrderedLeaves.tables + [OrderedLeaves.populate] + OrderedLeaves.maintenance { try db.perform(sql) }
    let count = try db.rows("SELECT count(*) FROM key_leaves",limit: 1)
    #expect(count == [[.integer(2)]])
    try db.perform("INSERT INTO members VALUES('000','one')")
    let rows = try db.rows(OrderedLeaves.page(limit:30),[.text("one"),.text("028")],limit:2)
    let values = try rows.map { row in
        guard case .text(let value) = row.first else { throw RelationStore.Failure.invalid }
        return value
    }
    let next = try OrderedLeaves.unpack(values,after: ("one","028"),limit:30)
    #expect(next.map { $0[0] } == (29...58).map { "0" + String($0) })
}

@Test func vacantFenceSlotsAreReusedWithoutReordering() throws {
    let db = try RelationStore(path:":memory:")
    try db.perform("CREATE TABLE window_leaves(a TEXT,b TEXT,items TEXT,slot INTEGER PRIMARY KEY,UNIQUE(a,b))")
    for sql in OrderedLeaves.batchStorage { try db.perform(sql) }
    try db.perform("INSERT INTO window_leaves VALUES('x','a','[]',NULL),('y','b','[]',NULL)")
    try db.perform("DELETE FROM window_leaves WHERE a='x'")
    try db.perform("INSERT INTO window_leaves VALUES('a','c','[]',"+OrderedLeaves.vacancy+")")
    let keys = try db.rows("SELECT slot FROM window_leaves ORDER BY a",limit:2)
    #expect(keys == [[.integer(1)],[.integer(2)]])
    try db.perform("UPDATE window_leaves SET items='[[1]]' WHERE a='a'")
    let values = try db.rows("SELECT json_extract(data,'$[0][2][0][0]') FROM window_pages",limit:1)
    #expect(values == [[.integer(1)]])
    try db.perform("DELETE FROM window_leaves")
    #expect(try db.rows("SELECT page FROM window_pages",limit:1).isEmpty)
}

@Test func storageReturnsOnlyRequestedKeys() throws {
    let db = try RelationStore(path: ":memory:")
    try db.perform("CREATE TABLE members(id TEXT PRIMARY KEY,ordering TEXT NOT NULL)")
    try db.perform("WITH RECURSIVE r(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM r WHERE i<150) INSERT INTO members SELECT printf('%03d',i),'one' FROM r")
    for sql in OrderedLeaves.tables + [OrderedLeaves.populate] { try db.perform(sql) }
    let rows = try db.rows(OrderedLeaves.page(limit:30),[.text("one"),.text("048")],limit:2)
    let wire = try rows.map { row in
        guard case .text(let text) = row[0] else { throw RelationStore.Failure.invalid }
        return text
    }
    #expect(wire.reduce(0) { $0 + $1.split(separator:",").count } == 30)
    #expect(try OrderedLeaves.unpack(wire,after:nil,limit:30).map { $0[0] } == (49...78).map { "0"+String($0) })
}


@Test func storageRespectsShortPagesAndRejectsOverdelivery() throws {
    let db = try RelationStore(path: ":memory:")
    try db.perform("CREATE TABLE members(id TEXT PRIMARY KEY,ordering TEXT NOT NULL)")
    try db.perform("INSERT INTO members VALUES('a','1'),('b','1'),('c','1')")
    for sql in OrderedLeaves.tables + [OrderedLeaves.populate] { try db.perform(sql) }
    let page = try db.rows(OrderedLeaves.page(limit:1),[.text("1"),.text("a")],limit:1)
    #expect(page == [[.text("31!62")]])
    #expect(try db.rows(OrderedLeaves.page(limit:1),[.text("1"),.text("c")],limit:1).isEmpty)
    #expect(throws: OrderedLeaves.Failure.self) {
        try OrderedLeaves.unpack(["31!61,31!62"],after:nil,limit:1)
    }
    #expect(throws: OrderedLeaves.Failure.self) {
        try OrderedLeaves.unpack(["31!61"],after:("1","a"),limit:1)
    }
}

@Test func spatialIndexSeeksANarrowBand() throws {
    let db = try RelationStore(path:":memory:")
    for sql in SpatialBlocks.schema { try db.perform(sql) }
    try db.perform(SpatialBlocks.populate(from:"SELECT null AS point WHERE 0"))
    try db.perform("CREATE TABLE points(id TEXT PRIMARY KEY,lat REAL)")
    let add = SpatialBlocks.insert(latitude:"NEW.lat",longitude:"0",id:"NEW.id",point:"json_array(NEW.id,'',0,NEW.lat,0)")
    let remove = SpatialBlocks.remove(latitude:"OLD.lat",longitude:"0",id:"OLD.id")
    try db.perform("CREATE TRIGGER add_point AFTER INSERT ON points BEGIN "+add+" END")
    try db.perform("CREATE TRIGGER drop_point AFTER DELETE ON points BEGIN "+remove+" END")
    try db.perform("WITH RECURSIVE seq(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM seq WHERE n<1250) INSERT INTO points SELECT printf('%05d',n),n/10.0-70 FROM seq")
    try db.perform("DELETE FROM points WHERE lat BETWEEN 0 AND 1")
    let range = SpatialBlocks.range(south:"0",north:"3")
    let query = "SELECT sum(json_array_length(points)) FROM "+range
    let plan = try db.rows("EXPLAIN QUERY PLAN "+query,limit:12)
    #expect(String(describing:plan).contains("SEARCH spatial_blocks USING PRIMARY KEY"))
    #expect(try db.rows(query,limit:1) == [[.integer(289)]])
    #expect(try db.rows("SELECT sum(json_array_length(points)) FROM spatial_blocks",limit:1) == [[.integer(1239)]])
}

@Test func aMovedBoundaryCannotReuseTheOldSpatialExtent() throws {
    let db = try RelationStore(path:":memory:")
    for sql in SpatialBlocks.schema { try db.perform(sql) }
    try db.perform(SpatialBlocks.populate(from:"SELECT json_array('p','g',1,40,120,1,2,1,'x') AS point"))
    #expect(try db.rows("SELECT summary FROM spatial_blocks",limit:1) == [[.text(#"[40,40,120,120,1,2,1,1,[["g",1,2,1]]]"#)]])
    try db.perform("CREATE TABLE additions(id TEXT)")
    let insert = SpatialBlocks.insert(latitude:"60",longitude:"100",id:"NEW.id",point:"json_array(NEW.id,'g',1,60,100,1,2,1,'y')")
    try db.perform("CREATE TRIGGER add_point AFTER INSERT ON additions BEGIN "+insert+" END")
    try db.perform("INSERT INTO additions VALUES('q')")
    #expect(try db.rows("SELECT summary,json_array_length(points) FROM spatial_blocks",limit:1) == [[.text(#"[40,60,100,120,1,2,1,2,[["g",1,2,2]]]"#),.integer(2)]])
}

@Test func spatialBlocksClusterLongitudeWithinLatitudeBands() throws {
    let db = try RelationStore(path:":memory:")
    for sql in SpatialBlocks.schema { try db.perform(sql) }
    let source = """
    WITH RECURSIVE seq(n) AS (VALUES(0) UNION ALL SELECT n+1 FROM seq WHERE n<1079)
    SELECT json_array(printf('%04d',n),'g',0,-0.9+n/2000.0,CASE n%2 WHEN 1 THEN -160 ELSE 160 END,0,2,1,'z') AS point FROM seq
    """
    try db.perform(SpatialBlocks.populate(from:source))
    let band = SpatialBlocks.range(south:"-1",north:"-0.01")
    #expect(try db.rows("SELECT sum(json_array_length(points)) FROM "+band,limit:1) == [[.integer(1080)]])
    let result = try db.rows("SELECT summary->>2,summary->>3 FROM spatial_blocks ORDER BY north",limit:2)
    #expect(result == [[.integer(-160),.integer(-160)],[.integer(160),.integer(160)]])
}

@Test func trailingSlotsNeedNoExtraVacancyWrite() throws {
    let db = try RelationStore(path:":memory:")
    try db.perform("CREATE TABLE window_leaves(a TEXT,b TEXT,items TEXT,slot INTEGER PRIMARY KEY)")
    for sql in OrderedLeaves.batchStorage { try db.perform(sql) }
    try db.perform("INSERT INTO window_leaves VALUES('a','a','[]',1),('b','b','[]',2)")
    try db.perform("DELETE FROM window_leaves WHERE slot=2")
    #expect(try db.rows("SELECT slot FROM window_vacancies",limit:2).isEmpty)
}

@Test func spatialEditsPreserveOrderBeforeAndAfterSplitting() throws {
    let db = try RelationStore(path:":memory:")
    for sql in SpatialBlocks.schema { try db.perform(sql) }
    try db.perform(SpatialBlocks.populate(from:"SELECT null AS point WHERE 0"))
    try db.perform("CREATE TABLE arrivals(id TEXT)")
    let add = SpatialBlocks.insert(latitude:"35",longitude:"139",id:"NEW.id",point:"json_array(NEW.id,'g',1,35,139)")
    try db.perform("CREATE TRIGGER locate AFTER INSERT ON arrivals BEGIN "+add+" END")
    try db.perform("INSERT INTO arrivals VALUES('003'),('001'),('002')")
    #expect(try db.rows("SELECT points->>'$[1][0]' FROM spatial_blocks",limit:1) == [[.text("002")]])
    try db.perform("WITH RECURSIVE seq(n) AS (VALUES(601) UNION ALL SELECT n-1 FROM seq WHERE n>4) INSERT INTO arrivals SELECT printf('%03d',n) FROM seq")
    try db.perform("INSERT INTO arrivals VALUES('050a')")
    let edges = try db.rows("SELECT points->>'$[0][0]',points->>'$[#-1][0]',json_array_length(points) FROM spatial_blocks ORDER BY north,east,fence",limit:2)
    #expect(edges == [[.text("001"),.text("300"),.integer(301)],[.text("301"),.text("601"),.integer(301)]])
}
