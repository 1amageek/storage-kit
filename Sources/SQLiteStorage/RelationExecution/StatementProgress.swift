import SQLiteLibrary
import StorageKit

/// Owned by one synchronous call under SQLiteConnectionHandle's lock.
final class StatementProgress {
    let work: RelationWork?
    let deadline: ContinuousClock.Instant?
    private let block: UInt64
    private(set) var failure: (any Error)?

    init(work: RelationWork?, deadline: ContinuousClock.Instant?) {
        if let work, work.maximumUnits - work.units < 256 {
            block = 1
        } else {
            block = 16
        }
        self.work = work
        self.deadline = deadline
    }

    func check() throws {
        if let failure { throw failure }
        try Task.checkCancellation()
        if let deadline, ContinuousClock.now >= deadline { throw RelationWork.Failure.deadline }
    }

    func observe(_ db: OpaquePointer) throws {
        try check()
        try work?.charge(block)
        // The caller retains this instance until the hook is unregistered.
        // SQLite invokes it synchronously on this connection, with no escaping borrow.
        sqlite3_progress_handler(db, Int32(block) * 64, { context in
            guard let context else { return 1 }
            let progress = Unmanaged<StatementProgress>.fromOpaque(context).takeUnretainedValue()
            return progress.advance()
        }, Unmanaged.passUnretained(self).toOpaque())
    }

    private func advance() -> Int32 {
        do {
            try check()
            try work?.charge(block)
            return 0
        } catch {
            failure = error
            return 1
        }
    }
}
