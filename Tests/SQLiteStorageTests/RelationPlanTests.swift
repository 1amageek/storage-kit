import SQLiteStorage
import StorageKit
import Testing

@Suite struct RelationPlanTests {
    @Test func constraintsAndSnapshots() async throws {
        let engine = try SQLiteStorageEngine(configuration: .inMemory)
        defer { await engine.waitUntilShutdown() }
        let parent = RelationPlan.Table(41, columns: [.integer, .text])
        let child = RelationPlan.Table(42, columns: [.integer, .integer, .integer, .integer], parent: 41)
        let scope = "collection"
        let name = "a' OR 1=1 --"
        let locations = RelationPlan.Table(43, columns: [.integer, .optionalReal, .optionalReal])
        try await engine.withTransaction { transaction in
            _ = try await transaction.executeRelation(.init(scope: scope, table: locations,
                action: .create(unique: [], indexes: [[1, 2]])))
            for (key, longitude) in [179.0, -179.9, -90.0, 179.0].enumerated() {
                _ = try await transaction.executeRelation(.init(scope: scope, table: locations,
                    action: .insert([.integer(Int64(key)), .real(0), .real(longitude)])))
            }
            _ = try await transaction.executeRelation(.init(scope: scope, table: locations,
                action: .insert([.integer(4), .null, .null])))
            let spatial = RelationPlan.Spatial(latitude: 1, longitude: 2, center: (0, 180),
                                               radius: 150000, bounds: [179, -1, -179, 1])
            let nearby = try await transaction.executeRelation(.init(scope: scope, table: locations,
                action: .select(fields: [0], limit: 2), spatial: spatial))
            #expect(nearby == [[.integer(1)], [.integer(0)]])
            let next = try await transaction.executeRelation(.init(scope: scope, table: locations,
                action: .select(fields: [0], limit: 2), spatial: spatial, offset: 2))
            #expect(next == [[.integer(3)]])
            let exact = try await transaction.executeRelation(.init(scope: scope, table: locations,
                action: .count, spatial: .init(latitude: 1, longitude: 2, center: (0, 179), radius: 0)))
            #expect(exact == [[.integer(2)]])
        }
        try await engine.withTransaction { transaction in
            for table in [parent, child] {
                _ = try await transaction.executeRelation(.init(scope: scope, table: table,
                    action: .create(unique: [], indexes: [])))
            }
            _ = try await transaction.executeRelation(.init(scope: scope, table: parent,
                action: .insert([.integer(1), .text(name)])))
            for ordinal: Int64 in 0...1 {
                _ = try await transaction.executeRelation(.init(scope: scope, table: child,
                    action: .insert([.integer(1), .integer(ordinal), .integer(ordinal*10), .integer(ordinal*10+2)])))
            }
        }
        try await engine.withTransaction { transaction in
            let matches = try await transaction.executeRelation(.init(scope: scope, table: parent, action: .count,
                matching: [.init(child, where: [.init(2, .atMost, .integer(5)), .init(3, .atLeast, .integer(5))])]))
            #expect(matches == [[.integer(0)]])
            let records = try await transaction.executeRelation(.init(scope: scope, table: parent,
                action: .select(fields: [1], limit: 1), filters: [.init(1, .equal, .text(name))]))
            #expect(records == [[.text(name)]])
            let outside = try await transaction.executeRelation(.init(scope: scope + ".outside", table: parent, action: .count))
            #expect(outside == [[.integer(0)]])
        }
        try await engine.withTransaction { transaction in
            _ = try await transaction.executeRelation(.init(scope: "other", table: parent, action: .create(unique: [], indexes: [])))
            for key: Int64 in [2, 3] {
                _ = try await transaction.executeRelation(.init(scope: scope, table: parent,
                    action: .insert([.integer(key), .text("other")])))
            }
            let selected = try await transaction.executeRelation(.init(scope: scope, table: parent,
                action: .select(fields: [0], limit: 2), ownerKeys: [3, 1]))
            #expect(selected == [[.integer(1)], [.integer(3)]])
        }
        await #expect(throws: (any Error).self) {
            try await engine.withTransaction { transaction in
                _ = try await transaction.executeRelation(.init(scope: "other", table: child,
                    action: .insert([.integer(1), .integer(0), .integer(0), .integer(1)])))
            }
        }
    }
}
