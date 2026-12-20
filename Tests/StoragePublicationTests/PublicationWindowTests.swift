import SQLiteLibrary
import Testing
@testable import StoragePublication

@Test func publicationReadsOnlyTheShiftedWindowAndClearsFailedAudit() throws {
    var connection: OpaquePointer?
    try #require(sqlite3_open(":memory:", &connection) == SQLITE_OK)
    let db = try #require(connection)
    defer { sqlite3_close(db) }
    func execute(_ sql: String) -> Int32 { sqlite3_exec(db, sql, nil, nil, nil) }
    try #require(execute("""
        CREATE TABLE pub_storagekit_relation_101(scope INTEGER,c0 INTEGER,c1 TEXT,PRIMARY KEY(scope,c0)) WITHOUT ROWID;
        CREATE TABLE changes AS SELECT * FROM pub_storagekit_relation_101;
        WITH RECURSIVE ranks(n) AS (VALUES(0) UNION ALL SELECT n+1 FROM ranks WHERE n<4999)
        INSERT INTO pub_storagekit_relation_101 SELECT 1,n,'event-'||n FROM ranks;
        """) == SQLITE_OK)
    let run = PublicationStorage.RetainedRun(start:0,first:0,shift:1,end:4999,last:0,position:5000,owner:"pub_storagekit_relation_101")
    let delta = PublicationStorage.RelationDelta(table:"storagekit_relation_101",parent:true,
        columns:"c1",source:"pub_",destination:"changes",runs:[run])
    let query = "SELECT c0,c1 FROM (" + delta.rows(within:2048..<2050) + ") ORDER BY c0"
    var statement: OpaquePointer?
    try #require(sqlite3_prepare_v2(db,query,-1,&statement,nil) == SQLITE_OK)
    defer { sqlite3_finalize(statement) }
    for rank in 2048..<2050 {
        try #require(sqlite3_step(statement) == SQLITE_ROW)
        #expect(sqlite3_column_int64(statement,0) == rank)
        #expect(String(cString:sqlite3_column_text(statement,1)) == "event-\(rank-1)")
    }
    #expect(sqlite3_step(statement) == SQLITE_DONE)
    #expect(sqlite3_stmt_status(statement,SQLITE_STMTSTATUS_VM_STEP,0) < 500)
    let recount = "SELECT count(*) FROM pub_storagekit_relation_101"
    var rejected = false
    do {
        try PublicationAudit.checkpoint(db,validation:recount,recovering:false) { expression in
            let status = execute("SELECT " + expression)
            if status == SQLITE_AUTH { throw PublicationAudit.Failure.invalidFrame }
        }
    } catch PublicationAudit.Failure.invalidFrame { rejected = true }
    #expect(rejected)
    #expect(execute(recount) == SQLITE_OK)
}

@Test(arguments:[0,25_000,50_000])
func shiftedReadsKeepEveryOriginalChild(at position: Int) throws {
    var handle: OpaquePointer?
    try #require(sqlite3_open(":memory:", &handle) == SQLITE_OK)
    let db = try #require(handle)
    defer { sqlite3_close(db) }
    func run(_ sql: String) throws {
        let rc = sqlite3_exec(db,sql,nil,nil,nil)
        try #require(rc == SQLITE_OK, "\(String(cString:sqlite3_errmsg(db)))")
    }
    try run("""
        CREATE TABLE pages(scope TEXT, block INTEGER, records BLOB, children BLOB, PRIMARY KEY(scope,block)) WITHOUT ROWID;
        WITH RECURSIVE r(n) AS (VALUES(0) UNION ALL SELECT n+1 FROM r WHERE n<49999)
        INSERT INTO pages SELECT 'old',n/256,jsonb_group_array(jsonb_array(n,'id-'||n) ORDER BY n),
        jsonb_group_array(jsonb_object('member',n) ORDER BY n) FROM r GROUP BY n/256;
        CREATE TABLE checks(ok INTEGER CHECK(ok=1));
        """)
    var order = (0..<50_000).map(Optional.some)
    order.insert(nil, at: position)
    let plan = try BlockChanges(sourceCount:50_000,positions:order)
    let body = plan.projection(table:"pages",old:"old",new:"new")
    try run("CREATE VIEW borrowed AS SELECT * FROM pages WHERE 0 " + body)
    let lower = min(50_001,(position/256+1)*256)
    try run("""
        INSERT INTO checks SELECT count(*)=\(50_001-lower) AND
            count(DISTINCT p.block*256+j.key)=\(50_001-lower) AND
            count(*) FILTER(WHERE j.value->>0=p.block*256+j.key AND
            j.value->>1='id-'||(p.block*256+j.key-1) AND
            json_extract(p.children,'$['||j.key||'].member')=p.block*256+j.key-1)=\(50_001-lower)
            FROM borrowed p,json_each(p.records) j;
        """)
}

@Test func distantBlockReadAfterTwentyFrontInsertions() throws {
    var handle: OpaquePointer?
    try #require(sqlite3_open(":memory:", &handle) == SQLITE_OK)
    let db = try #require(handle)
    defer { sqlite3_close(db) }
    func execute(_ sql: String) throws {
        let result = sqlite3_exec(db,sql,nil,nil,nil)
        try #require(result == SQLITE_OK, "\(String(cString:sqlite3_errmsg(db)))")
    }
    try execute("""
        CREATE TABLE pub_storagekit_scopes(id INTEGER PRIMARY KEY,name TEXT);
        INSERT INTO pub_storagekit_scopes VALUES(1,'root');
        CREATE TABLE pub_storagekit_relation_101_cover(scope TEXT, block INTEGER, records BLOB, children BLOB,
            PRIMARY KEY(scope,block)) WITHOUT ROWID;
        CREATE TABLE publication_blocks AS SELECT * FROM pub_storagekit_relation_101_cover;
        WITH RECURSIVE r(n) AS (VALUES(0) UNION ALL SELECT n+1 FROM r WHERE n<49999)
        INSERT INTO pub_storagekit_relation_101_cover SELECT 'root',n/256,jsonb_group_array(jsonb_array(n,'id-'||n) ORDER BY n),
            jsonb_group_array(jsonb_object('member',n) ORDER BY n) FROM r GROUP BY n/256;
        """)
    var previous = PublicationStorage.AddressRuns()
    var projection = ""
    for generation in 1...20 {
        let count = 49_999 + generation
        let order = [nil] + (0..<count).map(Optional.some)
        let changes = try BlockChanges(sourceCount:count,positions:order)
        #expect(changes.changed == [0])
        let directory = try PublicationStorage.CoverDirectory(changes,previous:previous,source:"pub_",
            destination:"pub_\(generation)_storagekit_relation_101_cover_changes",old:"root",new:"active")
        previous = directory.addresses
        #expect(previous.runs.count == 2)
        projection = directory.projection
    }
    try execute("CREATE VIEW active AS SELECT * FROM publication_blocks WHERE 0 " + projection)
    let query = """
        SELECT json_extract(records,'$[64][0]'),json_extract(records,'$[64][1]'),json_extract(children,'$[64].member')
        FROM active WHERE scope='active' AND block BETWEEN 156 AND 156 LIMIT 1
        """
    var statement: OpaquePointer?
    try #require(sqlite3_prepare_v2(db,query,-1,&statement,nil) == SQLITE_OK)
    defer { sqlite3_finalize(statement) }
    try #require(sqlite3_step(statement) == SQLITE_ROW)
    #expect(sqlite3_column_int(statement,0) == 40_000)
    #expect(String(cString:sqlite3_column_text(statement,1)) == "id-39980")
    #expect(sqlite3_column_int(statement,2) == 39_980)
    #expect(sqlite3_stmt_status(statement,SQLITE_STMTSTATUS_VM_STEP,0) < 100_000)
}

@Test func rangeIncludesUnversionedKeysWhenRevisionsCrossTheirSortPosition() throws {
    var handle: OpaquePointer?
    try #require(sqlite3_open(":memory:", &handle) == SQLITE_OK)
    let db = try #require(handle)
    defer { sqlite3_close(db) }
    func execute(_ sql: String) throws {
        let code = sqlite3_exec(db,sql,nil,nil,nil)
        try #require(code == SQLITE_OK, "\(String(cString:sqlite3_errmsg(db)))")
    }
    typealias Store = PublicationStorage
    let keys = Store.StableKeys(source:"parent_",prefix:"latest_",prior:"6162",current:"6165",
        instruction:"",requiresDecoding:true,windows:[])
    let directory = Store.KeyDirectory(leaves:[
        .init(table:"parent_changes",namespace:"6162",descriptor:.init()),
        .init(table:"root_storagekit_kv",namespace:"6161",descriptor:.init())
    ])
    var blocks = Store.AddressRuns()
    blocks.append(table:"parent_changes",ordinal:1,shift:0)
    let mapping = try #require(try directory.physicalNamespace(keys))
    #expect(Array(mapping.logical) == [0x61,0x65])
    #expect(Array(mapping.physical) == [0x61,0x62])
    let mount = try directory.mount(keys,width:30,blocks:blocks)
    try execute("""
        CREATE TABLE root_storagekit_kv(key BLOB PRIMARY KEY,value BLOB);
        INSERT INTO root_storagekit_kv VALUES(X'616101',X'01'),(X'6163',X'02'),(X'616102',X'03');
        CREATE TABLE publication_blocks(scope TEXT,block INTEGER,records BLOB);
        """)
    for sql in directory.storage(keys) { try execute(sql) }
    try execute("""
        INSERT INTO publication_edits VALUES(X'616201',1,'parent_changes',X'04'),
          (X'616201',3,'discarded_changes',X'05');
        INSERT INTO latest_changes VALUES(X'616202',X'');
        CREATE TABLE assertions(ok INTEGER NOT NULL CHECK(ok=1));
        """)
    let verification = "SELECT 1 AS ok FROM latest_changes WHERE key=X'616202' AND value=X''"
    var statement: OpaquePointer?
    try #require(sqlite3_prepare_v2(db,verification,-1,&statement,nil) == SQLITE_OK)
    defer { sqlite3_finalize(statement) }
    #expect(sqlite3_step(statement) == SQLITE_ROW)
    #expect(sqlite3_stmt_status(statement,SQLITE_STMTSTATUS_FULLSCAN_STEP,0) == 0)
    let range = mount.window.replacingOccurrences(of:"?1",with:"X'6163'").replacingOccurrences(of:"?2",with:"X'616503'")
    try execute("""
        INSERT INTO assertions SELECT group_concat(hex(key)||':'||hex(value) ORDER BY key)='6163:02,616501:04'
        FROM (\(range)) WHERE key>=X'6163' AND key<X'616503';
        """)
    for (key,expected) in [("6163","02"),("616501","04"),("616502",""),("616201","")] {
        let point = mount.point.replacingOccurrences(of:"?1",with:"X'\(key)'")
        try execute("INSERT INTO assertions SELECT hex((\(point)))='\(expected)'")
    }
}
