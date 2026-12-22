import CloudflareDurableObjectStorageWire
import DatabaseTypes
import StorageKit

/// Typed client capability used by the StorageKit facade to call a Durable Object storage endpoint.
public protocol CloudflareDurableObjectStorageClient: Sendable {
    func readRelation(_ plan: RelationPlan, in partition: StoragePartitionIdentity,
                      version: Int64) async throws -> [[RelationPlan.Value]]

    var callExecution: CloudflareDurableObjectCallExecution { get }

    func read(_ request: StorageWireReadRequest) async throws -> StorageWireReadResponse

    func readBatch(
        _ request: StorageWireReadBatchRequest
    ) async throws -> StorageWireReadBatchResponse

    func range(_ request: StorageWireRangeRequest) async throws -> StorageWireRangeResponse

    func commit(_ request: StorageWireCommitRequest) async throws -> StorageWireCommitResponse

    func readiness(_ request: StorageWireReadinessRequest) async throws
        -> StorageWireReadinessResponse

    func rangeSize(
        _ request: StorageWireRangeSizeRequest
    ) async throws -> StorageWireRangeSizeResponse

    func rangeSplitPoints(
        _ request: StorageWireRangeSplitPointsRequest
    ) async throws -> StorageWireRangeSplitPointsResponse
}

extension CloudflareDurableObjectStorageClient {
    public func readRelation(_ plan: RelationPlan, in partition: StoragePartitionIdentity,
                             version: Int64) async throws -> [[RelationPlan.Value]] {
        throw RelationPlan.Failure.unsupported
    }

    public func readBatch(
        _ request: StorageWireReadBatchRequest
    ) async throws -> StorageWireReadBatchResponse {
        var values: [ByteString?] = []
        values.reserveCapacity(request.keys.count)
        var version = request.expectedReadVersion ?? 0
        for key in request.keys {
            let reply = try await read(
                StorageWireReadRequest(
                    partitionIdentity: request.partitionIdentity,
                    key: key,
                    snapshot: request.snapshot,
                    expectedReadVersion: request.expectedReadVersion
                )
            )
            values.append(reply.value)
            version = reply.currentCommitVersion
        }
        return StorageWireReadBatchResponse(values: values, currentCommitVersion: version)
    }
}
