import DatabaseTypes

public struct StorageWireReadBatchRequest: Sendable, Hashable {
    public static let maximumKeyCount = 256

    public let partitionIdentity: StoragePartitionIdentity
    public let keys: [ByteString]
    public let snapshot: Bool
    public let expectedReadVersion: Int64?

    public init(
        partitionIdentity: StoragePartitionIdentity,
        keys: [ByteString],
        snapshot: Bool,
        expectedReadVersion: Int64? = nil
    ) {
        self.partitionIdentity = partitionIdentity
        self.keys = keys
        self.snapshot = snapshot
        self.expectedReadVersion = expectedReadVersion
    }

    func encode(into writer: inout StorageWireWriter) throws(StorageWireProtocolError) {
        try partitionIdentity.encode(into: &writer)
        guard keys.count <= Self.maximumKeyCount else {
            throw .wire(.collectionCountExceedsLimit(count: keys.count, maximum: Self.maximumKeyCount))
        }
        writer.writeUInt32(UInt32(keys.count))
        for key in keys {
            try StorageWireProtocolError.writeBytes(
                key,
                maximum: StorageWireLimits.cloudflareDurableObject.maxKeyBytes,
                into: &writer
            )
        }
        writer.writeBool(snapshot)
        try StorageWireReadRequest.writeOptionalVersion(expectedReadVersion, into: &writer)
    }

    init(from reader: inout StorageWireReader) throws(StorageWireProtocolError) {
        self.partitionIdentity = try StoragePartitionIdentity(from: &reader)
        let count = try StorageWireProtocolError.readCount(
            from: &reader,
            maximum: Self.maximumKeyCount
        )
        var decoded: [ByteString] = []
        decoded.reserveCapacity(count)
        for _ in 0..<count {
            decoded.append(
                try StorageWireProtocolError.readBytes(
                    from: &reader,
                    maximum: StorageWireLimits.cloudflareDurableObject.maxKeyBytes
                )
            )
        }
        self.keys = decoded
        self.snapshot = try StorageWireProtocolError.readBool(from: &reader)
        self.expectedReadVersion = try StorageWireReadRequest.readOptionalVersion(from: &reader)
    }
}

public struct StorageWireReadBatchResponse: Sendable, Hashable {
    public let values: [ByteString?]
    public let currentCommitVersion: Int64

    public init(values: [ByteString?], currentCommitVersion: Int64) {
        self.values = values
        self.currentCommitVersion = currentCommitVersion
    }

    func encode(into writer: inout StorageWireWriter) throws(StorageWireProtocolError) {
        guard values.count <= StorageWireReadBatchRequest.maximumKeyCount else {
            throw .wire(.collectionCountExceedsLimit(count: values.count, maximum: StorageWireReadBatchRequest.maximumKeyCount))
        }
        writer.writeUInt32(UInt32(values.count))
        for value in values {
            if let value {
                writer.writeBool(true)
                try StorageWireProtocolError.writeBytes(
                    value,
                    maximum: StorageWireLimits.cloudflareDurableObject.maxValueBytes,
                    into: &writer
                )
            } else {
                writer.writeBool(false)
            }
        }
        guard currentCommitVersion >= 0 else {
            throw .invalidVersion(currentCommitVersion)
        }
        writer.writeInt64(currentCommitVersion)
    }

    init(from reader: inout StorageWireReader) throws(StorageWireProtocolError) {
        let count = try StorageWireProtocolError.readCount(
            from: &reader,
            maximum: StorageWireReadBatchRequest.maximumKeyCount
        )
        var decoded: [ByteString?] = []
        decoded.reserveCapacity(count)
        for _ in 0..<count {
            let hasValue = try StorageWireProtocolError.readBool(from: &reader)
            if hasValue {
                decoded.append(
                    try StorageWireProtocolError.readBytes(
                        from: &reader,
                        maximum: StorageWireLimits.cloudflareDurableObject.maxValueBytes
                    )
                )
            } else {
                decoded.append(nil)
            }
        }
        let version = try StorageWireProtocolError.readInt64(from: &reader)
        guard version >= 0 else {
            throw .invalidVersion(version)
        }
        self.values = decoded
        self.currentCommitVersion = version
    }
}
