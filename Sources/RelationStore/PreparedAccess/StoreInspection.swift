/// Bounded read-only access to stored values and database identity.
public enum StoreInspection {
    public enum Metadata: String {
        case commitVersion, partitionIdentityName, schemaVersion, partitionIdentity,
             conflictEntryCount, conflictByteCount, minimumConflictVersion
    }
    public static var installed:RelationDefinition.Operation {
        .init("SELECT name FROM sqlite_master WHERE name='storagekit_metadata'")
    }
    public static func tables(_ names:[String]) throws -> RelationDefinition.Operation {
        guard !names.isEmpty, names.allSatisfy(RelationDefinition.accepts) else { throw RelationDefinition.Failure.invalidName }
        return .init("SELECT name FROM sqlite_master WHERE type='table' AND name IN ('" +
                     names.joined(separator:"','") + "') ORDER BY name")
    }
    public static func metadata(_ names:[Metadata]) throws -> RelationDefinition.Operation {
        guard !names.isEmpty else { throw RelationDefinition.Failure.invalidField }
        let list = names.map { $0.rawValue }.joined(separator:"','")
        return .init("SELECT key, value FROM storagekit_metadata WHERE key IN ('\(list)')")
    }
    public static var value:RelationDefinition.Operation {
        .init("SELECT value FROM storagekit_metadata WHERE key=?")
    }
    public static func keys(after:Bool) -> RelationDefinition.Operation {
        .init("SELECT key, length(value) AS bytes FROM storagekit_kv WHERE key " +
              (after ? ">" : ">=") + " ? AND key < ? ORDER BY key LIMIT 128")
    }
    public static func prefix(_ bytes:Int) throws -> RelationDefinition.Operation {
        guard (1...1048576).contains(bytes) else { throw RelationDefinition.Failure.invalidOperation }
        return .init("SELECT substr(value,1,\(bytes+1)) AS value, length(value) AS bytes FROM storagekit_kv WHERE key=?")
    }
}
