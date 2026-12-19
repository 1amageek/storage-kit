@testable import SQLiteStorage
import StorageKit
import Testing

@Suite struct RelationCoverTests {
    @Test func exactPageAcrossBlocks() throws {
        let connection = try SQLiteConnection(path: ":memory:")
        defer { connection.close() }
        try connection.execute("""
            CREATE TABLE storagekit_relation_1_cover(
              scope TEXT,block INTEGER,records TEXT,children TEXT,PRIMARY KEY(scope,block)
            ) WITHOUT ROWID
            """)
        try connection.execute("""
            INSERT INTO storagekit_relation_1_cover VALUES
              ('0:a',0,'[[0,"first",0,179.9],[1,"gap",0,179.9],[2,"outside",20,-179.9],[3,"absent",null,null]]',
               '[{"2":[[1,1],[4,6]],"3":",4141,41,"},{"2":[[1,3],[7,9]],"3":",41,"},{"2":[[4,6]],"3":",41,"},{"2":[[4,6]],"3":",41,"}]'),
              ('0:a',1,'[[256,"last",0,-179.9],[257,"other",0,179.9]]',
               '[{"2":[[6,8]],"3":",41,"},{"2":[[4,5]],"3":",4141,"}]'),
              ('0:b',0,'[[0,"wrong",0,179.9]]','[{"2":[[4,6]],"3":",41,"}]')
            """)
        let table = RelationPlan.Table(1,columns:[.integer,.text,.optionalReal,.optionalReal])
        let days = RelationPlan.Table(2,columns:[.integer,.integer,.integer,.integer],parent:1)
        let terms = RelationPlan.Table(3,columns:[.integer,.integer,.text],parent:1)
        let query = RelationPlan(scope:"a",table:table,action:.select(fields:[0,1],limit:6),
            matching:[.init(days,where:[.init(2,.atMost,.integer(6)),.init(3,.atLeast,.integer(4))]),
                      .init(terms,where:[.init(2,.equal,.text("A"))])],
            ownerKeys:[257,256,3,2,1,0],
            spatial:.init(latitude:2,longitude:3,center:(0,180),radius:20000,bounds:[179,-30,-179,30]))
        let statements = try query.compile(postgres:false,covered:true)
        let statement = try #require(statements.first)
        let rows = try connection.executeRelation(statement)
        #expect(rows.count == 2)
        #expect(rows.contains([.integer(0),.text("first")]))
        #expect(rows.contains([.integer(256),.text("last")]))
        let nearest = RelationPlan(scope: "a", table: table, action: .select(fields: [0, 1], limit: 2),
            ownerKeys: [0, 256], spatial: .init(latitude: 2, longitude: 3, center: (0, 180), radius: nil, bounds: nil))
        let unbounded = try nearest.compile(postgres: false, covered: true)
        let page = try #require(unbounded.first)
        #expect(page.arguments.count == 3)
        let found = try connection.executeRelation(page)
        #expect(found.count == 2)
        let invalid = RelationPlan(scope:"a",table:table,action:.select(fields:[0,1],limit:1),ownerKeys:[-1])
        #expect(throws: RelationPlan.Failure.self) { try invalid.compile(postgres:false,covered:true) }
    }
}
