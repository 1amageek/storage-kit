#if os(WASI)
@_extern(wasm, module: "catalog", name: "query")
private func requestRows(_ offset: UInt32, _ count: UInt32) -> Int32

@_extern(wasm, module: "catalog", name: "input")
private func copyRows(_ offset: UInt32, _ count: UInt32) -> Int32

extension ReadRequest {
    /// Borrows the request for one synchronous call and returns an owned response.
    public func response() throws -> [UInt8] {
        let count = bytes.withUnsafeBufferPointer {
            requestRows(UInt32(UInt(bitPattern: $0.baseAddress)), UInt32($0.count))
        }
        guard count > 0, count <= 2097152 else { throw Failure.excess }
        var reply = [UInt8](repeating: 0, count: Int(count))
        let copied = reply.withUnsafeMutableBufferPointer {
            copyRows(UInt32(UInt(bitPattern: $0.baseAddress)), UInt32($0.count))
        }
        guard copied == count else { throw Failure.incomplete }
        return reply
    }
}
#endif
