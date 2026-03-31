import Vapor

public struct ConcurrencyQueueContext: Sendable {
    
    public let app: Application
    public let logger: Logger
    public let queue: ConcurrencyQueue
    
}
