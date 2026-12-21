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
}

extension StoreInspection {
    /// Projects a bounded key range, withholding values beyond the page budget.
    public static func page(after: Bool) -> RelationDefinition.Operation {
        let comparison = after ? ">" : ">="
        return projection("""
            SELECT key AS identifier, lower(hex(key)) AS requested, length(value) AS bytes, key AS position
            FROM storagekit_kv WHERE key \(comparison) ? AND key < ? ORDER BY key LIMIT 128
            """)
    }

    /// Looks up up to sixteen ordered hexadecimal keys, including missing keys.
    public static var requestedValues: RelationDefinition.Operation {
        projection("""
            SELECT unhex(j.value) AS identifier, j.value AS requested,
                   coalesce(length(k.value),0) AS bytes, j.key AS position
            FROM json_each(?) j LEFT JOIN storagekit_kv k ON k.key=unhex(j.value)
            ORDER BY j.key LIMIT 16
            """)
    }

    /// Projects a small inspection using one primary-key lookup per requested key.
    public static var smallValues: RelationDefinition.Operation {
        .init("""
            SELECT j.value AS key, coalesce(length(k.value),0) AS bytes,
                   CASE WHEN length(k.value)<=65536 THEN k.value END AS value
            FROM json_each(?) j LEFT JOIN storagekit_kv k ON k.key=unhex(j.value)
            ORDER BY j.key LIMIT 16
            """)
    }

    private static func projection(_ source: String) -> RelationDefinition.Operation {
        .init("""
            WITH selected AS MATERIALIZED (\(source)),
            sized AS (SELECT *,sum(bytes) OVER (ORDER BY position ROWS UNBOUNDED PRECEDING) AS consumed FROM selected)
            SELECT requested AS key,bytes,
                   CASE WHEN bytes<=1048576 AND consumed<=2097152 THEN
                      (SELECT value FROM storagekit_kv WHERE key=sized.identifier)
                   END AS value
            FROM sized ORDER BY position
            """)
    }
}
