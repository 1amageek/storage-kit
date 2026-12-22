import CloudflareDurableObjectStorageWire
import DatabaseTypes
import StorageKit

/// Typed StorageKit client backed by the fixed Cloudflare Durable Object StorageKit Wire.
public struct CloudflareDurableObjectStorageWireClient: CloudflareDurableObjectStorageClient {
    public let transport: any CloudflareDurableObjectStorageTransport

    public var callExecution: CloudflareDurableObjectCallExecution {
        transport.callExecution
    }

    public init(transport: any CloudflareDurableObjectStorageTransport) {
        self.transport = transport
    }

    public func read(
        _ request: StorageWireReadRequest
    ) async throws -> StorageWireReadResponse {
        let response = try await send(.read(request), operation: .read)
        guard case .read(let readResponse) = response else {
            throw unexpectedResponse(operation: .read)
        }
        return readResponse
    }

    public func readBatch(
        _ request: StorageWireReadBatchRequest
    ) async throws -> StorageWireReadBatchResponse {
        let response = try await send(.readBatch(request), operation: .read)
        guard case .readBatch(let batchResponse) = response else {
            throw unexpectedResponse(operation: .read)
        }
        return batchResponse
    }

    public func range(
        _ request: StorageWireRangeRequest
    ) async throws -> StorageWireRangeResponse {
        let response = try await send(.range(request), operation: .rangeRead)
        guard case .range(let rangeResponse) = response else {
            throw unexpectedResponse(operation: .rangeRead)
        }
        return rangeResponse
    }

    public func commit(
        _ request: StorageWireCommitRequest
    ) async throws -> StorageWireCommitResponse {
        let response = try await send(.commit(request), operation: .commit)
        guard case .commit(let commitResponse) = response else {
            throw unexpectedResponse(operation: .commit)
        }
        return commitResponse
    }

    public func readiness(
        _ request: StorageWireReadinessRequest
    ) async throws -> StorageWireReadinessResponse {
        let response = try await send(.readiness(request), operation: .initialize)
        guard case .readiness(let readinessResponse) = response else {
            throw unexpectedResponse(operation: .initialize)
        }
        return readinessResponse
    }

    public func rangeSize(
        _ request: StorageWireRangeSizeRequest
    ) async throws -> StorageWireRangeSizeResponse {
        let response = try await send(.rangeSize(request), operation: .rangeRead)
        guard case .rangeSize(let sizeResponse) = response else {
            throw unexpectedResponse(operation: .rangeRead)
        }
        return sizeResponse
    }

    public func rangeSplitPoints(
        _ request: StorageWireRangeSplitPointsRequest
    ) async throws -> StorageWireRangeSplitPointsResponse {
        let response = try await send(
            .rangeSplitPoints(request),
            operation: .rangeRead
        )
        guard case .rangeSplitPoints(let splitResponse) = response else {
            throw unexpectedResponse(operation: .rangeRead)
        }
        return splitResponse
    }

    private func send(
        _ request: StorageWireRequest,
        operation: StorageOperation
    ) async throws -> StorageWireResponse {
        let requestBytes: ByteString
        do {
            requestBytes = try StorageWire.encode(request)
        } catch {
            throw StorageError(
                code: .invalidOperation,
                operation: operation,
                backend: .cloudflareDurableObject,
                message: "Cloudflare Durable Object StorageKit Wire failed",
                underlyingDescription: underlyingStorageErrorDescription(error)
            )
        }

        let responseBytes: ByteString
        do {
            responseBytes = try await transport.send(requestBytes)
        } catch .cancelled {
            throw CancellationError()
        } catch .storage(let error) {
            throw transportError(error, operation: operation)
        } catch .rejected(let stage) {
            throw transportFailureError(
                stage: stage,
                operation: operation
            )
        }

        do {
            let response = try StorageWire.decodeResponse(responseBytes)
            if case .failure(let status, let message) = response {
                throw storageError(status: status, message: message, operation: operation)
            }
            guard
                Self.matches(
                    response,
                    requestOperation: request.operation
                )
            else {
                throw responseDecodeError(
                    unexpectedResponse(operation: operation),
                    operation: operation
                )
            }
            return response
        } catch let error as StorageError {
            throw error
        } catch let error as StorageWireProtocolError {
            throw responseDecodeError(
                storageError(from: error, operation: operation, code: .dataCorruption),
                operation: operation
            )
        } catch {
            throw responseDecodeError(
                StorageError(
                    code: .dataCorruption,
                    operation: operation,
                    backend: .cloudflareDurableObject,
                    message: "Cloudflare Durable Object StorageKit Wire failed",
                    underlyingDescription: underlyingStorageErrorDescription(error)
                ),
                operation: operation
            )
        }
    }

    private func transportError(
        _ error: StorageError,
        operation: StorageOperation
    ) -> StorageError {
        guard operation == .commit, error.code == .connectionFailure else {
            return error
        }
        return StorageError(
            code: .commitUnknownResult,
            operation: .commit,
            backend: .cloudflareDurableObject,
            message: "Cloudflare Durable Object commit result is unknown",
            underlyingDescription: error.description
        )
    }

    private func transportFailureError(
        stage: CloudflareDurableObjectStorageTransportFailureStage,
        operation: StorageOperation
    ) -> StorageError {
        let code: StorageError.Code
        switch stage {
        case .localValidation:
            code = .invalidOperation
        case .unavailable:
            code = .resourceUnavailable
        case .afterDispatch:
            code = .connectionFailure
        }
        return transportError(
            StorageError(
                code: code,
                operation: operation,
                backend: .cloudflareDurableObject,
                message: "Cloudflare Durable Object storage transport failed"
            ),
            operation: operation
        )
    }

    private func responseDecodeError(
        _ error: StorageError,
        operation: StorageOperation
    ) -> StorageError {
        guard operation == .commit else {
            return error
        }
        return StorageError(
            code: .commitUnknownResult,
            operation: .commit,
            backend: .cloudflareDurableObject,
            message: "Cloudflare Durable Object commit response could not be decoded",
            underlyingDescription: error.description
        )
    }

    private func storageError(
        status: StorageWireFailureStatus,
        message: String,
        operation: StorageOperation
    ) -> StorageError {
        let code: StorageError.Code
        switch status {
        case .transactionConflict:
            code = .transactionConflict
        case .invalidOperation:
            code = .invalidOperation
        case .backendFailure:
            code = .backendFailure
        case .resourceUnavailable:
            code = .resourceUnavailable
        case .backendContractViolation:
            code = .backendContractViolation
        }
        return StorageError(
            code: code,
            operation: operation,
            backend: .cloudflareDurableObject,
            message: message
        )
    }

    private func storageError(
        from error: StorageWireProtocolError,
        operation: StorageOperation,
        code: StorageError.Code
    ) -> StorageError {
        StorageError(
            code: code,
            operation: operation,
            backend: .cloudflareDurableObject,
            message: "Cloudflare Durable Object StorageKit Wire failed",
            underlyingDescription: underlyingStorageErrorDescription(error)
        )
    }

    private func unexpectedResponse(operation: StorageOperation) -> StorageError {
        StorageError(
            code: .dataCorruption,
            operation: operation,
            backend: .cloudflareDurableObject,
            message: "Cloudflare Durable Object returned a response for a different operation"
        )
    }

    private static func matches(
        _ response: StorageWireResponse,
        requestOperation: StorageWireOperation
    ) -> Bool {
        switch (response, requestOperation) {
        case (.readiness, .readiness),
            (.read, .read),
            (.range, .range),
            (.commit, .commit),
            (.rangeSize, .rangeSize),
            (.rangeSplitPoints, .rangeSplitPoints),
            (.readBatch, .readBatch):
            return true
        case (.failure, _):
            return false
        default:
            return false
        }
    }
}

extension CloudflareDurableObjectStorageWireClient {
    public func readRelation(_ plan: RelationPlan, in partition: StoragePartitionIdentity,
                             version: Int64) async throws -> [[RelationPlan.Value]] {
        guard !plan.isMutation, version >= 0, transport.callExecution == .synchronous else {
            throw RelationPlan.Failure.unsupported
        }
        let statements = try plan.compile(postgres: false, covered: true)
        guard statements.count == 1, let statement = statements.first, statement.maximum <= 4096,
              statement.arguments.count <= 100, statement.text.utf8.count <= 81920 else {
            throw RelationPlan.Failure.invalid
        }
        var writer = StorageWireWriter()
        writer.writeUInt32(0x31515253)
        try writer.writeString(partition.durableObjectName)
        writer.writeInt64(version)
        try writer.writeString(statement.text)
        writer.writeUInt32(UInt32(statement.maximum))
        writer.writeUInt32(UInt32(statement.arguments.count))
        for argument in statement.arguments {
            switch argument {
            case .integer(let value): writer.writeUInt8(1); writer.writeInt64(value)
            case .text(let value): writer.writeUInt8(2); try writer.writeString(value)
            case .real(let value): writer.writeUInt8(3); writer.writeUInt64(value.bitPattern)
            case .null: throw RelationPlan.Failure.invalid
            }
        }
        let response = try await transport.send(ByteString(writer.bytes))
        var reader = StorageWireReader(response)
        guard try reader.readUInt32() == 0x31515253, try reader.readInt64() == version else {
            throw RelationPlan.Failure.corrupt
        }
        let count = try reader.readUInt32()
        guard count <= statement.maximum else { throw RelationPlan.Failure.excessRows }
        var result = [[RelationPlan.Value]]()
        for _ in 0..<count {
            var row = [RelationPlan.Value]()
            for column in statement.columns {
                let tag = try reader.readUInt8()
                switch (column, tag) {
                case (.integer, 1), (.optionalInteger, 1): row.append(.integer(try reader.readInt64()))
                case (.text, 2): row.append(.text(try reader.readString()))
                case (.real, 3), (.optionalReal, 3):
                    let number = Double(bitPattern: try reader.readUInt64())
                    guard number.isFinite else { throw RelationPlan.Failure.corrupt }
                    row.append(.real(number))
                case (.real, 1), (.optionalReal, 1):
                    row.append(.real(Double(try reader.readInt64())))
                case (.optionalReal, 0), (.optionalInteger, 0): row.append(.null)
                default: throw RelationPlan.Failure.corrupt
                }
            }
            result.append(row)
        }
        guard reader.remainingCount == 0 else { throw RelationPlan.Failure.corrupt }
        return result
    }
}
