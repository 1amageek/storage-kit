import StorageKit
import StorageKitSystemClock
import Testing

/// Cancellation before a statement must leave its work allowance intact.
@Test func cancelledAdmissionPreservesRelationAllowance() async throws {
    let work = RelationWork(clock: SystemStorageClock(), maximumUnits: 4, timeoutMilliseconds: 1000)
    let probe = Task {
        withUnsafeCurrentTask { $0?.cancel() }
        try work.charge(1)
    }
    await #expect(throws: CancellationError.self) { try await probe.value }
    #expect(work.units == 0)
    try work.charge(1)
    #expect(work.units == 1)
}
