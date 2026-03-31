import Vapor
import NIOConcurrencyHelpers

public struct ConcurrencyQueues: Sendable {
    public let app: Application
    
    struct Lifecycle: LifecycleHandler {
        let box: NIOLockedValueBox<Box>
        
        func shutdownAsync(_ application: Application) async {
            let queues = box.withLockedValue { $0.queues.values }
            
            for queue in queues {
                await queue.shutdown()
            }
        }
    }
    
    init(app: Application) {
        self.app = app
        app.lifecycle.use(Lifecycle(box: self._box))
    }
    
    struct Box {
        var jobs: [String: any ConcurrencyQueueJob] = [:]
        var queues: [String: ConcurrencyQueue] = [:]
    }
    
    private let _box: NIOLockedValueBox<Box> = .init(Box())
    
    public func getJob<J>(_ jobType: J.Type) -> J? where J: ConcurrencyQueueJob {
        _box.withLockedValue { box in
            let key = String(reflecting: jobType)
            return box.jobs[key] as? J
        }
    }
    
    public func queue(_ name: String, or newMaxConcurrency: Int = 1) -> ConcurrencyQueue {
        _box.withLockedValue { box in
            if let queue = box.queues[name] {
                return queue
            }
            let new = ConcurrencyQueue(app: self.app, maxConcurrency: newMaxConcurrency)
            box.queues[name] = new
            return new
        }
    }
    
    public func addQueue(_ name: String, _ cqueue: ConcurrencyQueue) {
        _box.withLockedValue { box in
            box.queues[name] = cqueue
        }
    }
    
    public func addJob(_ jobs: [any ConcurrencyQueueJob]) {
        _box.withLockedValue { box in
            for job in jobs {
                let key = String(reflecting: type(of: job))
                box.jobs[key] = job
            }
        }
    }
}
