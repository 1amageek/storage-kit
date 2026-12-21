import RelationStore
import Testing

@Test func operationsUseOnlyDeclaredFields() throws {
    let records = try RelationDefinition("records", [.text("name"), .integer("count")], key: ["name"])
    let db = try RelationStore(path: ":memory:")
    try db.perform(records.create().statement)
    let put = try records.insert(conflict: .increment(["count"]))
    #expect(put.bindings == 2)
    for _ in 1...2 { try db.perform(put.statement, [.text("'; drop table records;"), .integer(3)]) }
    let operation = try records.fetch(["count"], matching: [.equal("name")])
    let rows = try db.rows(operation.statement, [.text("'; drop table records;")], limit: 1)
    #expect(rows == [[.integer(6)]])
    #expect(throws: RelationDefinition.Failure.self) { try records.fetch(["other"]) }
    #expect(throws: RelationDefinition.Failure.self) { try records.remove([]) }
    #expect(throws: RelationDefinition.Failure.self) {
        try RelationDefinition("r;drop", [.text("id")], key: ["id"])
    }
}
