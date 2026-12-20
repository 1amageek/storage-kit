import Foundation

/// An immutable value may be projected under a later logical key. The
/// framework owns the transformation and must prove the projected bytes.
public struct KeyProjection: Sendable {
    public struct Window: Sendable {
        let first, end, shift, width: Int
        public init(first: Int, end: Int, shift: Int, width: Int) {
            self.first = first
            self.end = end
            self.shift = shift
            self.width = width
        }
    }
    let compose: @Sendable (Data) throws -> Data
    let width: Int
    let windows: [Window]
    public let descriptor: Data
    public let restore: @Sendable (Data) throws -> Data
    public init(descriptor: Data, windows: [Window], width: Int, compose: @escaping @Sendable (Data) throws -> Data, restore: @escaping @Sendable (Data) throws -> Data) {
        self.windows = windows
        self.width = width
        self.compose = compose
        self.descriptor = descriptor
        self.restore = restore
    }
}
