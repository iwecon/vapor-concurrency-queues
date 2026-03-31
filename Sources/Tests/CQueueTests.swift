import Vapor
import Testing
@testable import ConcurrencyQueues

@Suite("ConcurrencyQueue Tests")
struct ConcurrencyQueueTests {
    
    /// init a `app`, `cqueue` and `tracker`
    func withTestContext(
        max: Int = 1,
        test: (Application, ConcurrencyQueue, JobTracker) async throws -> Void
    ) async throws {
        let app = try await Application.make(.testing)
        let tracker = JobTracker()
        let queue = ConcurrencyQueue(app: app, maxConcurrency: max)
        app.cqueues.addJob([TestJob(tracker: tracker)])
        
        do {
            try await test(app, queue, tracker)
        } catch {
            try await app.asyncShutdown()
            throw error
        }
        
        try await app.asyncShutdown()
    }
    
    @Test("Test basic dispatch")
    func testBasicDispatch() async throws {
        try await withTestContext(max: 1) { app, queue, tracker in
            let payload = TestPayload(id: "1", requestID: "req-1", value: 100)
            
            await queue.dispatch(TestJob.self, payload: payload)
            
            try await Task.sleep(for: .milliseconds(200))
            
            let count = await tracker.exitCount
            #expect(count == 1)
        }
    }
    
    @Test("Test collapse dispatch")
    func testJobCollapsing() async throws {
        try await withTestContext(max: 1) { app, queue, tracker in
            let id = "collapse-test"
            
            await queue.dispatch(TestJob.self, payload: .init(id: id, requestID: "1", value: 1))
            await queue.dispatch(TestJob.self, payload: .init(id: id, requestID: "2", value: 2))
            await queue.dispatch(TestJob.self, payload: .init(id: id, requestID: "3", value: 3))
            
            try await Task.sleep(for: .milliseconds(500))
            
            let entryCount = await tracker.entries[id]
            // first execution runs immediately;
            // the subsequent two are collapsed into a single final execution—resulting in a total of 2 executions
            #expect(entryCount == 2)
        }
    }
    
    @Test("Test queue overflow (1024 limit)")
    func testQueueOverflow() async throws {
        try await withTestContext(max: 1) { app, queue, tracker in
            let limit = 1024
            
            var results: [Bool] = []
            for i in 0...limit {
                let success = await queue.dispatch(
                    TestJob.self,
                    payload: .init(id: "job-\(i)", requestID: "req-\(i)", value: i)
                )
                results.append(success)
            }
            
            let successCount = results.filter { $0 == true }.count
            let failCount = results.filter { $0 == false }.count
            
            #expect(successCount == 1025, "The first 1025 jobs should be accepted")
            #expect(failCount == 0)
            
            let overflowResult = await queue.dispatch(
                TestJob.self,
                payload: .init(id: "overflow-job", requestID: "req-over", value: -1)
            )
            
            #expect(overflowResult == false, "The 1026th job should be rejected due to overflow")
            
            try await Task.sleep(for: .milliseconds(500))
            
            let overflowEntry = await tracker.entries["overflow-job"]
            #expect(overflowEntry == nil, "Rejected job should never be executed")
        }
    }
}
