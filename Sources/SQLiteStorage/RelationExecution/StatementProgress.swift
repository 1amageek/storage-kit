import SQLiteLibrary
import StorageKit

/// Owned by one synchronous call under SQLiteConnectionHandle's lock.
final class StatementProgress {
    let work: RelationWork?
    let deadline: ContinuousClock.Instant?
    private(set) var failure: (any Error)?

    init(work: RelationWork?, deadline: ContinuousClock.Instant?) {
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
        try work?.charge(1)
        // The caller retains this instance until the hook is unregistered.
        // SQLite invokes it synchronously on this connection, with no escaping borrow.
        sqlite3_progress_handler(db, 64, { context in
            guard let context else { return 1 }
            let progress = Unmanaged<StatementProgress>.fromOpaque(context).takeUnretainedValue()
            return progress.advance()
        }, Unmanaged.passUnretained(self).toOpaque())
    }

    private func advance() -> Int32 {
        do {
            try check()
            try work?.charge(1)
            return 0
        } catch {
            failure = error
            return 1
        }
    }
}
