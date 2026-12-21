import Synchronization

/// Shared by all statements of a single read. Work is independent of result count.
public final class RelationWork: Sendable {
    public enum Failure: Error, Sendable, Equatable { case exhausted, deadline }
    public let maximumUnits: UInt64
    private let clock: any StorageMonotonicClock
    private let deadline: StorageInstant
    package var remaining: Duration { clock.now.duration(to: deadline) }
    private let consumed = Mutex<UInt64>(0)

    public init(clock: any StorageMonotonicClock, maximumUnits: UInt64, timeoutMilliseconds: UInt32) {
        self.maximumUnits = maximumUnits
        self.clock = clock
        self.deadline = clock.now.advanced(by: .milliseconds(Int64(timeoutMilliseconds)))
    }

    public init(clock: any StorageMonotonicClock, maximumUnits: UInt64, deadline: StorageInstant) {
        self.maximumUnits = maximumUnits
        self.clock = clock
        self.deadline = deadline
    }

    public var units: UInt64 { consumed.withLock { $0 } }

    package func charge(_ amount: UInt64) throws {
        try ensureStorageTaskIsActive()
        try consumed.withLock { current in
            guard amount <= maximumUnits - current else { throw Failure.exhausted }
            current += amount
        }
    }
}
