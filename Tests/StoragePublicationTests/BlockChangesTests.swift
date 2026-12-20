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

@Test(arguments: [0, 25_000, 50_000])
func insertionTouchesOnePhysicalBlock(at rank: Int) throws {
    var positions = (0..<50_000).map(Optional.some)
    positions.insert(nil, at: rank)
    let delta = try BlockChanges(sourceCount: 50_000, positions: positions)
    let count = delta.changed.count
    #expect(count == 1)
}

@Test func repeatedFrontInsertionDoesNotRewritePreviousPages() throws {
    for count in 50_000..<50_008 {
        let delta = try BlockChanges(sourceCount: count, positions: [nil] + (0..<count).map(Optional.some))
        let writes = delta.changed.count
        #expect(writes == 1)
    }
}
