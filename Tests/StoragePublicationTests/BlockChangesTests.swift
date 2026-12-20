import Testing
@testable import StoragePublication

@Test func unchangedBlocksAreBorrowedAndLastBlockShrinkIsVisible() throws {
    var positions = (0..<489).map(Optional.some)
    positions.insert(nil,at:351)
    let change = try BlockChanges(sourceCount:489,positions:positions)
    #expect(change.changed == [1])
    #expect(change.retained == [0])
    #expect(try BlockChanges(sourceCount:490,positions:(0..<489).map(Optional.some)).changed == [1])
    #expect(try BlockChanges(sourceCount:490,positions:(0..<256).map(Optional.some)).changed.isEmpty)
    #expect(throws: BlockChanges.Failure.self) { try BlockChanges(sourceCount:10,positions:[0,0]) }
    #expect(throws: BlockChanges.Failure.self) { try BlockChanges(sourceCount:10,positions:[10]) }
}
