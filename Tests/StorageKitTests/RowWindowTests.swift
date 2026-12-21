import StorageKit
import Testing

@Test func admissionChargesOnlyPrimaryKeyWindow() throws {
    let table = RelationPlan.Table(1,columns:[.text,.integer])
    for cursor: [RelationPlan.Value]? in [nil,[.text("continued")]] {
        let order = [RelationPlan.Sort(0,descending:false)]
        let query = RelationPlan(scope:"stock",table:table,action:.select(fields:[0],limit:31),sorting:order,after:cursor)
        for postgres in [false,true] {
            let statement = try #require(query.compile(postgres:postgres).first)
            #expect(statement.keyWindow == 31)
        }
    }
}

@Test func orderedWindowAdmitsAnInitialOffsetOnly() throws {
    let table = RelationPlan.Table(1, columns: [.text, .integer])
    let order = [RelationPlan.Sort(1, descending: true), RelationPlan.Sort(0, descending: false)]
    for postgres in [false, true] {
        let initial = RelationPlan(scope: "tenant", table: table, action: .select(fields: [0], limit: 1),
                                   offset: 2, sorting: order)
        let statement = try #require(initial.compile(postgres: postgres).first)
        #expect(statement.keyWindow == nil)
        let invalid = RelationPlan(scope: "tenant", table: table, action: .select(fields: [0], limit: 1),
                                   offset: 2, sorting: order, after: [.integer(1), .text("item")])
        #expect(throws: RelationPlan.Failure.self) { try invalid.compile(postgres: postgres) }
    }
}
