import Testing
import Vapor
@testable import ConcurrencyQueues

struct TestPayload: ConcurrencyQueuePayload {
    let id: String
    let requestID: String
    let value: Int
}

struct TestJob: ConcurrencyQueueJob {
    typealias Payload = TestPayload
    
    let tracker: JobTracker
    
    func dequeue(_ context: ConcurrencyQueueContext, _ payload: Payload) async throws {
        await tracker.recordEntry(id: payload.id)
        try await Task.sleep(for: .milliseconds(50)) // simulated dur
        await tracker.recordExit(id: payload.id)
    }
}

actor JobTracker {
    var entries: [String: Int] = [:]
    var exitCount: Int = 0
    
    func recordEntry(id: String) {
        entries[id, default: 0] += 1
    }
    
    func recordExit(id: String) {
        exitCount += 1
    }
}
