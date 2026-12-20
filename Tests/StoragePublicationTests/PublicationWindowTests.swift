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
    let run = PublicationStorage.RetainedRun(start:0,first:0,shift:1,end:4999,last:0,position:5000)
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
