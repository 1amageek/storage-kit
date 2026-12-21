/// Engines whose native transactions support mutable typed row relations.
public protocol SQLRowStorageEngine: StorageEngine {}

extension SQLRowStorageEngine {
    /// The capability guaranteed by a mutable row engine.
    public var admitsSQLRows: Bool { true }
}
