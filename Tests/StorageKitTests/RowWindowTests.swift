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
