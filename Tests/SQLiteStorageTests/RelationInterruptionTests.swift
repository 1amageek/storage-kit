import StorageKit
import StorageKitSystemClock
import Testing
@testable import SQLiteStorage

extension SQLiteConnection {
    func executeRelation(_ plan: RelationPlan.Statement) throws -> [[RelationPlan.Value]] {
        let deadline = plan.work.map { ContinuousClock.now.advanced(by: $0.remaining) }
        return try executeRelation(plan, deadline: deadline)
    }
}

@Suite struct RelationInterruptionTests {
    private func catalog() throws -> SQLiteConnection {
        let connection = try SQLiteConnection(path: ":memory:")
        try connection.execute("CREATE TABLE storagekit_scopes(id INTEGER PRIMARY KEY, name TEXT UNIQUE)")
        try connection.execute("INSERT INTO storagekit_scopes VALUES(1,'0:catalog')")
        try connection.execute("CREATE TABLE storagekit_relation_71(scope INTEGER,c0 INTEGER,c1 REAL,c2 REAL,PRIMARY KEY(scope,c0)) WITHOUT ROWID")
        try connection.execute("""
            WITH RECURSIVE points(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM points WHERE n<50000)
            INSERT INTO storagekit_relation_71 SELECT 1,n,(n%1000)/100.0,(n%700)/100.0 FROM points
            """)
        return connection
    }
    private func request(_ action: RelationPlan.Action) throws -> RelationPlan.Statement {
        let table = RelationPlan.Table(71, columns: [.integer,.optionalReal,.optionalReal])
        let plan = RelationPlan(scope: "catalog", table: table, action: action,
                                spatial: .init(latitude: 1, longitude: 2, center: (4,3), radius: 1_000_000))
        let statements = try plan.compile(postgres: false)
        return try #require(statements.first)
    }
    @Test func aggregateAndNearest() throws {
        let connection = try catalog()
        defer { connection.close() }
        var count = try request(.count)
        var nearest = try request(.select(fields: [0], limit: 30))
        for pass in 0..<4 {
            let budget = RelationWork(clock: SystemStorageClock(), maximumUnits: 1_000_000, timeoutMilliseconds: 30_000)
            count.work = budget
            nearest.work = budget
            let start = ContinuousClock.now
            let total = try connection.executeRelation(count)
            let rows = try connection.executeRelation(nearest)
            print("Relation sample",pass, start.duration(to: .now), total, rows.count, budget.units)
            #expect(budget.units > 50_000)
            #expect(total == [[.integer(50000)]])
            #expect(rows.count == 30)
        }
    }
}

extension RelationInterruptionTests {
    @Test func limitsAndRecovery() throws {
        let connection = try catalog()
        defer { connection.close() }
        let full = try request(.count)
        for action in [RelationPlan.Action.count,.select(fields: [0], limit: 30)] {
            var query = try request(action)
            query.work = RelationWork(clock: SystemStorageClock(), maximumUnits: 8, timeoutMilliseconds: 30_000)
            #expect(throws: RelationWork.Failure.exhausted) { try connection.executeRelation(query) }
            #expect(query.work?.units == 8)
            query.work = RelationWork(clock: SystemStorageClock(), maximumUnits: .max, timeoutMilliseconds: 1)
            #expect(throws: RelationWork.Failure.deadline) { try connection.executeRelation(query) }
            let result = try connection.executeRelation(full)
            #expect(result == [[.integer(50000)]])
        }
    }

    @Test func pageSharesOneDeadline() async throws {
        let connection = try catalog()
        defer { connection.close() }
        let work = RelationWork(clock: SystemStorageClock(), maximumUnits: .max, timeoutMilliseconds: 250)
        var count = try request(.count)
        count.work = work
        let total = try connection.executeRelation(count)
        #expect(total == [[.integer(50000)]])
        try await Task.sleep(for: .milliseconds(260))
        var next = try request(.select(fields: [0], limit: 30))
        next.work = work
        #expect(throws: RelationWork.Failure.deadline) { try connection.executeRelation(next) }
        next.work = nil
        let rows = try connection.executeRelation(next)
        #expect(rows.count == 30)
    }

    @Test func cancelDuringStep() async throws {
        let allowance = RelationWork(clock: SystemStorageClock(), maximumUnits: .max, timeoutMilliseconds: 30_000)
        let read = Task.detached {
            let connection = try catalog()
            defer { connection.close() }
            var query = try request(.select(fields: [0], limit: 30))
            query.work = allowance
            return try connection.executeRelation(query)
        }
        let deadline = ContinuousClock.now.advanced(by: .seconds(2))
        while allowance.units < 48 && ContinuousClock.now < deadline { await Task.yield() }
        read.cancel()
        await #expect(throws: CancellationError.self) { try await read.value }
        #expect(allowance.units >= 48)
    }
}

extension RelationInterruptionTests {
    @Test func sharedShapeKeepsBothIndexDefinitions() throws {
        let db = try SQLiteConnection(path: ":memory:")
        defer { db.close() }
        let table = RelationPlan.Table(78,columns:[.text,.integer,.integer])
        for field in [1,2,1] {
            let schema = RelationPlan(scope:"items",table:table,action:.create(unique:[],indexes:[[field]]))
            for statement in try schema.compile(postgres:false) { _ = try db.executeRelation(statement) }
        }
        try db.execute("""
            WITH RECURSIVE r(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM r WHERE n<10000)
            INSERT INTO storagekit_rows_78_tii SELECT 1,printf('%05d',n),n,n FROM r
            """)
        for field in [1,2] {
            let meter = RelationWork(clock:SystemStorageClock(),maximumUnits:200,timeoutMilliseconds:5000)
            let selection = RelationPlan(scope:"items",table:table,action:.select(fields:[0],limit:1),
                filters:[.init(field,.equal,.integer(9999))],work:meter)
            let query = try #require(selection.compile(postgres:false).first)
            #expect(try db.executeRelation(query) == [[.text("09999")]])
        }
    }
}

extension RelationInterruptionTests {
    @Test func populatedSelectionNeedsPlannerStatistics() throws {
        let db = try SQLiteConnection(path:":memory:")
        defer { db.close() }
        let table = RelationPlan.Table(79,columns:[.text,.text,.text,.text])
        let setup = RelationPlan(scope:"proofs",table:table,action:.create(unique:[],indexes:[[1],[1,2]]))
        for statement in try setup.compile(postgres:false) { _ = try db.executeRelation(statement) }
        try db.execute("""
            WITH RECURSIVE r(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM r WHERE n<10000)
            INSERT INTO storagekit_rows_79_tttt SELECT 1,printf('%05d',n),printf('%05d',n),'claim','evidence' FROM r
            """)
        let migration = RelationPlan(scope:"proofs",table:table,action:setup.action,refreshStatistics:true)
        for statement in try migration.compile(postgres:false) { _ = try db.executeRelation(statement) }
        let meter = RelationWork(clock:SystemStorageClock(),maximumUnits:200,timeoutMilliseconds:5000)
        let query = RelationPlan(scope:"proofs",table:table,action:.select(fields:[0,1,2,3],limit:129),
            filters:[.init(1,.equal,.text("09999"))],work:meter)
        let statement = try #require(query.compile(postgres:false).first)
        #expect(try db.executeRelation(statement).count == 1)
    }
}
