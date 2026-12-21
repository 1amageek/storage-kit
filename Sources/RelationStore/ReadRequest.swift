/// A single compiler-generated read sent over the synchronous storage lease.
public struct ReadRequest {
    /// Rejections at the host boundary.
    public enum Failure: Error { case invalid, excess, incomplete }
    let bytes: [UInt8]

    /// Encodes a statement and its unambiguous text bindings once.
    public init(_ statement: String, arguments: [String]) throws {
        guard statement.hasPrefix("SELECT "), !statement.utf8.contains(0),
              statement.utf8.count <= 81920, arguments.count <= 100
        else { throw Failure.invalid }
        var size = statement.utf8.count
        for argument in arguments {
            guard !argument.utf8.contains(0) else { throw Failure.invalid }
            guard argument.utf8.count < 2097152 - size else { throw Failure.excess }
            size += 1 + argument.utf8.count
        }
        var payload = [UInt8]()
        payload.reserveCapacity(size)
        payload.append(contentsOf: statement.utf8)
        for argument in arguments {
            payload.append(0)
            payload.append(contentsOf: argument.utf8)
        }
        bytes = payload
    }
}
