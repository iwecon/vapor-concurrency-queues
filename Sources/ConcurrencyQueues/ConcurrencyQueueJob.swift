import Vapor

public protocol ConcurrencyQueueJob: Sendable {
    associatedtype Payload: ConcurrencyQueuePayload
    
    func prepare(_ context: ConcurrencyQueueContext, _ payload: Payload) async
    func dequeue(_ context: ConcurrencyQueueContext, _ payload: Payload) async throws
    func error(_ context: ConcurrencyQueueContext, _ payload: Payload, _ error: any Error) async
    func final(_ context: ConcurrencyQueueContext, _ payload: Payload) async
}

extension ConcurrencyQueueJob {
    
    public func prepare(_ context: ConcurrencyQueueContext, _ payload: Payload) async {
        let pending = await context.queue.pendingCount()
        context.logger.info("+ PENDING: \(pending)")
    }
    
    public func error(_ context: ConcurrencyQueueContext, _ payload: Payload, _ error: any Error) async {
        context.logger.error("Job \(Self.self) [ID: \(payload.id)] failed: \(String(reflecting: error))")
    }
    
    public func final(_ context: ConcurrencyQueueContext, _ payload: Payload) async {
        let pending = await context.queue.pendingCount()
        context.logger.info("- LEFT: \(pending)")
    }
}
