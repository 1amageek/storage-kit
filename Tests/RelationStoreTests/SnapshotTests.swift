import Foundation
import RelationStore
import Testing

@Test func snapshotKeepsOneReadPositionDuringConcurrentCommit() throws {
    let directory = FileManager.default.temporaryDirectory.appending(path: UUID().uuidString)
    try FileManager.default.createDirectory(at: directory, withIntermediateDirectories: false)
    defer { do { try FileManager.default.removeItem(at: directory) } catch { Issue.record(error) } }
    let path = directory.appending(path: "owner.sqlite").path
    let writer = try RelationStore(path: path)
    _ = try writer.rows("PRAGMA journal_mode=WAL", limit: 1)
    try writer.perform("CREATE TABLE points(id INTEGER PRIMARY KEY)")
    try writer.perform("INSERT INTO points VALUES(1)")
    let snapshot = try RelationStore(path: path, readOnly: true)
    let before = try snapshot.rows("SELECT id FROM points", limit: 2)
    try writer.perform("INSERT INTO points VALUES(2)")
    let after = try snapshot.rows("SELECT id FROM points", limit: 2)
    #expect(before == after)
    #expect(throws: RelationStore.Failure.self) { try snapshot.perform("DELETE FROM points") }
    let fresh = try RelationStore(path: path, readOnly: true)
    #expect(try fresh.rows("SELECT id FROM points", limit: 2).count == 2)
}

@Test func readFramingCannotChangeParameterBoundaries() throws {
    _ = try ReadRequest("SELECT ?", arguments: ["京都"])
    #expect(throws: ReadRequest.Failure.self) { try ReadRequest("DELETE FROM points", arguments: []) }
    #expect(throws: ReadRequest.Failure.self) { try ReadRequest("SELECT ?\0", arguments: []) }
    #expect(throws: ReadRequest.Failure.self) { try ReadRequest("SELECT ?", arguments: ["a\0b"]) }
    #expect(throws: ReadRequest.Failure.self) {
        try ReadRequest("SELECT ?", arguments: [String(repeating: "a", count: 2097152)])
    }
}

@Test func existingOwnerNeverCreatesAMissingStore() throws {
    let path = FileManager.default.temporaryDirectory.appending(path: UUID().uuidString).path
    #expect(throws: RelationStore.Failure.self) { try RelationStore(path: path, create: false) }
    #expect(!FileManager.default.fileExists(atPath: path))
}
