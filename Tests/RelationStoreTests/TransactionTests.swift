import Foundation
import RelationStore
import Testing

@Test func failureRollsBackRowsAndCheckpoint() throws {
    let store = try RelationStore(path: ":memory:")
    try store.perform("CREATE TABLE records(id TEXT PRIMARY KEY, content BLOB NOT NULL) STRICT")
    try store.perform("INSERT INTO records VALUES(?,?)", [.text("a"), .bytes(Data([0,1]))])
    #expect(throws: RelationStore.Failure.self) {
        try store.write {
            try store.perform("UPDATE records SET content=?", [.bytes(Data())])
            try store.perform("INSERT INTO records VALUES('a', X'00')")
        }
    }
    let values = try store.rows("SELECT content FROM records", limit: 1)
    #expect(values == [[.bytes(Data([0,1]))]])
    #expect(throws: RelationStore.Failure.self) {
        try store.rows("SELECT 1 UNION ALL SELECT 2", limit: 1)
    }
}

@Test func rejectsPartialStatementsAndUnboundValues() throws {
    let store = try RelationStore(path: ":memory:")
    #expect(throws: RelationStore.Failure.self) { try store.perform("SELECT 1; SELECT 2") }
    #expect(throws: RelationStore.Failure.self) { try store.rows("SELECT ?", limit: 1) }
    try store.write {
        try store.perform("CREATE TABLE samples(id INTEGER PRIMARY KEY, value BLOB) STRICT")
        try store.perform("INSERT INTO samples VALUES(1,?)", [.bytes(Data())])
        let values = try store.rows("SELECT value FROM samples WHERE id=1", limit: 1)
        #expect(values == [[.bytes(Data())]])
    }
}

@Test func staleCompareAndSwapAbortsEarlierWrites() throws {
    let store = try RelationStore(path: ":memory:")
    try store.perform("CREATE TABLE head(id INTEGER PRIMARY KEY, version TEXT)")
    try store.perform("INSERT INTO head VALUES(1,'a')")
    #expect(throws: RelationStore.Failure.self) {
        try store.execute([
            .init("INSERT INTO head VALUES(2,'b')", []),
            .init("UPDATE head SET version=? WHERE version='stale' RETURNING version", [.text("c")], expecting: [[.text("c")]])
        ])
    }
    let heads = try store.rows("SELECT version FROM head", limit: 1)
    #expect(heads == [[.text("a")]])
}
