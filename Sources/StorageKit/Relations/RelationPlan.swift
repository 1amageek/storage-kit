/// A closed physical vocabulary. Callers cannot inject SQL or name an
/// unrelated table. All rows are partitioned by the resolved store scope.
public struct RelationPlan: Sendable {
    public enum Failure: Error, Sendable { case unsupported, invalid, corrupt, excessRows }
    public enum Value: Sendable, Equatable {
        case integer(Int64), real(Double), text(String), null
    }
    public enum Column: Sendable {
        case integer, text, real, optionalInteger, optionalReal
    }
    public struct Table: Sendable {
        public let number: UInt16
        public let columns: [Column]
        public let parent: UInt16?
        public init(_ number: UInt16, columns: [Column], parent: UInt16? = nil) {
            self.number = number
            self.columns = columns
            self.parent = parent
        }
    }
    public enum Comparison: Sendable { case equal, atMost, atLeast, greater, less }
    public struct Filter: Sendable {
        let field: Int
        let comparison: Comparison
        let value: Value
        public init(_ field: Int, _ comparison: Comparison, _ value: Value) {
            self.field = field
            self.comparison = comparison
            self.value = value
        }
    }
    public struct Match: Sendable {
        let table: Table
        let filters: [Filter]
        public init(_ table: Table, where filters: [Filter]) {
            self.table = table
            self.filters = filters
        }
    }
    public enum Action: Sendable {
        case create(unique: [Int], indexes: [[Int]])
        case insert([Value])
        case replace([Value])
        case remove(String)
        case count
        case select(fields: [Int], limit: Int)
    }
    /// Coordinates are degrees, radius is expressed in meters. West greater
    /// than east denotes a closed window crossing the antimeridian.
    public struct Spatial: Sendable {
        let latitude: Int
        let longitude: Int
        let center: (Double, Double)?
        let radius: Double?
        let bounds: [Double]?
        public init(latitude: Int, longitude: Int, center: (Double, Double)? = nil,
                    radius: Double? = nil, bounds: [Double]? = nil) {
            self.latitude = latitude
            self.longitude = longitude
            self.center = center
            self.radius = radius
            self.bounds = bounds
        }
    }
    public struct Sort: Sendable {
        let field: Int
        let descending: Bool
        public init(_ field: Int, descending: Bool) {
            self.field = field
            self.descending = descending
        }
    }
    let sorting: [Sort]
    let after: [Value]?
    let spatial: Spatial?
    let offset: Int
    public let work: RelationWork?
    let refreshStatistics: Bool
    package let isDerivedIndex: Bool
    public let scope: String
    public let table: Table
    public let action: Action
    public let filters: [Filter]
    public let matching: [Match]
    public let ownerKeys: [Int64]?
    public init(scope: String, table: Table, action: Action, filters: [Filter] = [], matching: [Match] = [], ownerKeys: [Int64]? = nil,
                spatial: Spatial? = nil, offset: Int = 0, sorting: [Sort] = [], after: [Value]? = nil, work: RelationWork? = nil, isDerivedIndex: Bool = false,
                refreshStatistics: Bool = false) {
        self.refreshStatistics = refreshStatistics
        self.isDerivedIndex = isDerivedIndex
        self.sorting = sorting
        self.after = after
        self.work = work
        self.spatial = spatial
        self.offset = offset
        self.scope = scope
        self.table = table
        self.action = action
        self.filters = filters
        self.matching = matching
        self.ownerKeys = ownerKeys
    }
    public var isMutation: Bool {
        switch action {
        case .create, .insert, .replace, .remove: true
        case .count, .select: false
        }
    }
}
