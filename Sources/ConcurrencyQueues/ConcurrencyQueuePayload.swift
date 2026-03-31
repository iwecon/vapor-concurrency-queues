import Vapor

public protocol ConcurrencyQueuePayload: Codable, Sendable {
    var id: String { get }
    var requestID: String { get }
}
