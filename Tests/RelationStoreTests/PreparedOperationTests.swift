import Foundation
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

@Test func inspectionNeverReturnsUnboundedValues() throws {
    let db = try RelationStore(path: ":memory:")
    try db.perform("CREATE TABLE storagekit_kv(key BLOB PRIMARY KEY,value BLOB NOT NULL)")
    try db.perform("INSERT INTO storagekit_kv VALUES(x'01',x'AA'),(x'02',zeroblob(1048577))")
    let rows = try db.rows(StoreInspection.page(after:false).statement,
        [.bytes(Data([1])),.bytes(Data([3]))],limit:2)
    #expect(rows == [[.text("01"),.integer(1),.bytes(Data([170]))],[.text("02"),.integer(1048577),.null]])
    let points = try db.rows(StoreInspection.requestedValues.statement,[.text(#"["03","01","01"]"#)],limit:3)
    #expect(points == [[.text("03"),.integer(0),.null],[.text("01"),.integer(1),.bytes(Data([170]))],[.text("01"),.integer(1),.bytes(Data([170]))]])
}

@Test func orderedMembershipPreservesRepeatedKeys() throws {
    let records = try RelationDefinition("records", [.text("name")], key:["name"])
    let db = try RelationStore(path:":memory:")
    try db.perform(records.create().statement)
    try db.perform("INSERT INTO records VALUES('a'),('b')")
    let query = try records.matchingKeys()
    let rows = try db.rows(query.statement,[.text(#"["b","c","b","a"]"#)],limit:3)
    #expect(rows == [[.text("b")],[.text("b")],[.text("a")]])
}

@Test func oversizedPagesWithholdTheOverflowAndResume() throws {
    let db = try RelationStore(path: ":memory:")
    try db.perform("CREATE TABLE storagekit_kv(key BLOB PRIMARY KEY, value BLOB NOT NULL)")
    try db.perform("INSERT INTO storagekit_kv VALUES(x'01',zeroblob(1048576)),(x'02',zeroblob(1048576)),(x'03',x'07')")
    let rows = try db.rows(StoreInspection.page(after:false).statement,[.bytes(Data([1])),.bytes(Data([4]))],limit:3)
    #expect(rows[2] == [.text("03"),.integer(1),.null])
    let last = try db.rows(StoreInspection.page(after:true).statement,[.bytes(Data([2])),.bytes(Data([4]))],limit:1)
    #expect(last == [[.text("03"),.integer(1),.bytes(Data([7]))]])
    let small = try db.rows(StoreInspection.smallValues.statement,[.text(#"["03","01","04"]"#)],limit:3)
    #expect(small == [last[0],[.text("01"),.integer(1048576),.null],[.text("04"),.integer(0),.null]])
}
