import Testing
import RelationStore

@Test func dailyRatesValidateCohortsWithoutAuxiliaryLookups() throws {
    let members = try RelationDefinition("items",[.text("id"),.text("end")],key:["id"])
    let cells = try RelationDefinition("observations",[.text("day"),.text("member"),.text("policy"),.text("source"),.integer("n"),.integer("p"),.integer("r")],key:["day","member","policy","source"])
    let query = try members.standardizedRates(through:"end",observations:cells,member:"member",policy:"policy",day:"day",cohort:"source",allowed:["x","y","z","w"],trials:"n",primary:"p",secondary:"r",limit:4)
    let db = try RelationStore(path:":memory:")
    try db.perform(members.create().statement)
    try db.perform(cells.create().statement)
    try db.perform(cells.index("by_member",["member","policy","day","source"]).statement)
    try db.perform("INSERT INTO items VALUES('a','2028-03-02')")
    try db.perform("INSERT INTO observations VALUES ('2028-02-29','a','v','x',5,4,2),('2028-03-01','a','v','x',7,3,1),('2028-03-01','b','v','x',7,7,7)")
    let parameters:[RelationStore.Value] = [.text("2028-03-01"),.text("v"),.text("2028-02-29"),.text("2028-03-01"),.integer(1),.integer(1),.integer(1),.integer(1),.integer(1)]
    let rows = try db.rows(query.statement,parameters,limit:4)
    #expect(rows.count == 1)
    #expect(rows.first?[1] == .integer(12))
    let plan = try db.rows("EXPLAIN " + query.statement,parameters,limit:2000)
    #expect(!plan.contains { row in
        guard case .text(let detail) = row[1] else { return false }
        return ["Found","NotFound"].contains(detail) && row[5] == .text("1")
    })
    try db.perform("UPDATE observations SET source='other' WHERE member='a' AND day='2028-03-01'")
    let invalid = try db.rows(query.statement,parameters,limit:4)
    #expect(invalid.count == 1)
    #expect(invalid.first?.first == .null)
}
