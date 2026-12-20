/// Position in the new order is not an address in the previous store.
public struct BlockChanges: Sendable {
    public enum Failure: Error { case invalidSlot }
    public let changed: [Int]
    public let retained: [Int]
    let positions: [Int?]
    public let sourceCount: Int
    struct Slice {
        let lower: Int
        let upper: Int
        let prior: Int
    }
    let borrowed: [Slice]

    public init(sourceCount: Int, positions: [Int?]) throws {
        guard sourceCount >= 0, !positions.isEmpty else { throw Failure.invalidSlot }
        var seen = Set<Int>()
        var changed = [Int](), retained = [Int](), slices = [Slice]()
        for start in stride(from: 0, to: positions.count, by: 256) {
            let end = min(start + 256, positions.count)
            var dirty = false
            var same = true
            for slot in start..<end {
                guard let old = positions[slot] else { dirty = true; continue }
                guard old >= 0, old < sourceCount, seen.insert(old).inserted else { throw Failure.invalidSlot }
                if old != slot { same = false }
            }
            if dirty || (same && end < min(start + 256, sourceCount)) {
                changed.append(start / 256)
            } else if same {
                retained.append(start / 256)
            } else {
                var cursor = start
                while cursor < end {
                    guard let old = positions[cursor] else { throw Failure.invalidSlot }
                    let lower = cursor
                    cursor += 1
                    while cursor < end && positions[cursor] == old + (cursor - lower) { cursor += 1 }
                    if let last = slices.last, last.upper == lower, last.prior + lower - last.lower == old {
                        slices.removeLast()
                        slices.append(Slice(lower:last.lower, upper:cursor, prior:last.prior))
                    } else {
                        slices.append(Slice(lower:lower, upper:cursor, prior:old))
                    }
                }
            }
        }
        self.changed = changed
        self.retained = retained
        self.positions = positions
        self.sourceCount = sourceCount
        self.borrowed = slices
    }
}
