/// A dense slot is an address within exactly one generation.
public struct BlockChanges: Sendable {
    public enum Failure: Error { case invalidSlot }
    public let changed: [Int]
    public let retained: [Int]
    let positions: [Int?]
    public let sourceCount: Int

    public init(sourceCount: Int, positions: [Int?]) throws {
        var visited = Set<Int>()
        guard sourceCount >= 0, !positions.isEmpty else { throw Failure.invalidSlot }
        var changed = [Int](), retained = [Int]()
        for start in stride(from: 0, to: positions.count, by: 256) {
            let end = min(positions.count, start + 256)
            var identical = end == min(sourceCount, start + 256)
            for slot in start..<end {
                if let old = positions[slot] {
                    guard old >= 0, old < sourceCount, visited.insert(old).inserted else { throw Failure.invalidSlot }
                }
                if positions[slot] != slot { identical = false }
            }
            if identical { retained.append(start / 256) } else { changed.append(start / 256) }
        }
        self.changed = changed
        self.retained = retained
        self.positions = positions
        self.sourceCount = sourceCount
    }
}
