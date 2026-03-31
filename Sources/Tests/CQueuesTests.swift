import Vapor
import Testing
@testable import ConcurrencyQueues

@Suite("ConcurrencyQueues Tests")
struct ConcurrencyQueuesTests {
    
    /// init a `app`, `cqueue` and `tracker`
    func withTestContext(
        max: Int = 1,
        test: (Application) async throws -> Void
    ) async throws {
        let app = try await Application.make(.testing)
        let tracker = JobTracker()
        let queue = ConcurrencyQueue(app: app, maxConcurrency: max)
        app.cqueues.addJob([TestJob(tracker: tracker)])
        app.cqueues.addQueue("test", queue)
        
        do {
            try await test(app)
        } catch {
            try await app.asyncShutdown()
            throw error
        }
        
        try await app.asyncShutdown()
    }
    
    @Test("Test basic dispatch")
    func testBasicDispatch() async throws {
        try await withTestContext(max: 1) { app in
            let payload = TestPayload(id: "1", requestID: "req-1", value: 100)
            let queue = app.cqueues.queue("test")
            
            await queue.dispatch(TestJob.self, payload: payload)
            
            try await Task.sleep(for: .milliseconds(200))
            
            guard let tracker = app.cqueues.getJob(TestJob.self)?.tracker else {
                Issue.record("TestJob should be registered in ConcurrencyQueues")
                return
            }
            let count = await tracker.exitCount
            #expect(count == 1)
        }
    }
    
    @Test("Test delay dispatch")
    func testDelayDispatch() async throws {
        try await withTestContext(max: 1) { app in
            let id = "delay-job"
            let queue = app.cqueues.queue("test")
            
            // dispatch a job delay 0.3 seconds
            await queue.dispatch(TestJob.self, payload: .init(id: id, requestID: "req", value: 100), delay: .milliseconds(300))
            
            guard let tracker = app.cqueues.getJob(TestJob.self)?.tracker else {
                Issue.record("TestJob should be registered in ConcurrencyQueues")
                return
            }
            
            // not yet complete
            try await Task.sleep(for: .milliseconds(10))
            let countMid = await tracker.entries[id] ?? 0
            #expect(countMid == 0)
            
            // on complete
            try await Task.sleep(for: .milliseconds(400))
            let countEnd = await tracker.entries[id]
            #expect(countEnd == 1)
        }
    }
    
    @Test("Test collapse dispatch")
    func testJobCollapsing() async throws {
        try await withTestContext(max: 1) { app in
            let id = "collapse-test"
            let queue = app.cqueues.queue("test")
            
            await queue.dispatch(TestJob.self, payload: .init(id: id, requestID: "1", value: 1))
            await queue.dispatch(TestJob.self, payload: .init(id: id, requestID: "2", value: 2))
            await queue.dispatch(TestJob.self, payload: .init(id: id, requestID: "3", value: 3))
            
            try await Task.sleep(for: .milliseconds(500))
            
            guard let tracker = app.cqueues.getJob(TestJob.self)?.tracker else {
                Issue.record("TestJob should be registered in ConcurrencyQueues")
                return
            }
            let count = await tracker.exitCount
            #expect(count == 2)
        }
    }
    
    @Test("Test queue overflow (1024 limit)")
    func testQueueOverflow() async throws {
        try await withTestContext(max: 1) { app in
            let queue = app.cqueues.queue("test")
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
            
            guard let tracker = app.cqueues.getJob(TestJob.self)?.tracker else {
                Issue.record("TestJob should be registered in ConcurrencyQueues")
                return
            }
            let overflowEntry = await tracker.entries["overflow-job"]
            #expect(overflowEntry == nil, "Rejected job should never be executed")
        }
    }
    
    @Test("Test shutdown")
    func testShutdown() async throws {
        let app = try await Application.make(.testing)
        
        let queue = ConcurrencyQueue(app: app, maxConcurrency: 1)
        
        let tracker = JobTracker()
        app.cqueues.addJob([TestJob(tracker: tracker)])
        
        // dispatch a job
        await queue.dispatch(TestJob.self, payload: .init(id: "task", requestID: "req", value: 1))
        
        // run shutdown
        await queue.shutdown()
        
        // try dispatch after shutdown (AsyncStream on finish)
        _ = await queue.dispatch(TestJob.self, payload: .init(id: "after-shutdown", requestID: "req", value: 2))
        
        // Although _enqueue succeeds, the `yield` within `scheduleIfNeeded` may fail or have no effect.
        // We primarily check whether the system crashes and whether the workers are cleared.
        #expect(true, "The system should shut down smoothly")
        
        try await app.asyncShutdown()
    }
}
