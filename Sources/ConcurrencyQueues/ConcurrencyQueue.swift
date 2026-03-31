import Vapor

public actor ConcurrencyQueue {
    
    public typealias Context = ConcurrencyQueueContext
    
    struct JobEnvelope: Sendable {
        let id: String
        let logger: Logger
        let run: @Sendable (Application) async -> Void
    }
    
    private let app: Application
    private let logger: Logger
    
    private let stream: AsyncStream<JobEnvelope>
    private let continuation: AsyncStream<JobEnvelope>.Continuation
    
    private var workers: [Task<Void, Never>] = []
    private var processingIDs: Set<String> = []
    
    /// pending queues, collapse
    private var pendingPayloads: [String: JobEnvelope] = [:]
    
    // MARK: - Init
    public init(app: Application, maxConcurrency: Int) {
        self.app = app
        var logger = app.logger
        logger[metadataKey: "queue"] = .string("cqueue")
        self.logger = logger
        
        let (stream, continuation) = AsyncStream<JobEnvelope>.makeStream(
            bufferingPolicy: .bufferingNewest(1024)
        )
        self.stream = stream
        self.continuation = continuation
        
        // start worker
        let mainWorker = Task { [stream, app, maxConcurrency] in
            await withTaskGroup(of: Void.self) { group in
                var activeTasks = 0
                
                for await envelope in stream {
                    if activeTasks >= maxConcurrency {
                        await group.next()
                        activeTasks -= 1
                    }
                    
                    group.addTask {
                        await envelope.run(app)
                    }
                    activeTasks += 1
                }
                await group.waitForAll()
            }
        }
        self.workers.append(mainWorker)
    }
    
    // MARK: - Dispatch
    @discardableResult
    private func _enqueue<J: ConcurrencyQueueJob>(
        _ jobType: J.Type,
        payload: J.Payload
    ) -> JobEnvelope? {
        var logger = self.logger
        logger[metadataKey: "request-id"] = .string(payload.requestID)
        
        let totalLoad = pendingCount()
        guard totalLoad <= 1024 else {
            logger.warning("[REJECTING] queue overflow", metadata: ["load": "\(totalLoad)"])
            return nil
        }
        
        guard let job = app.cqueues.getJob(jobType) else {
            logger.error("Job <\(jobType)> unregistered")
            return nil
        }
        
        let envelope = makeEnvelope(job: job, payload: payload, logger: logger)
        pendingPayloads[payload.id] = envelope
        return envelope
    }
    
    @discardableResult
    public func dispatch<J: ConcurrencyQueueJob>(_ jobType: J.Type, payload: J.Payload) -> Bool {
        guard _enqueue(jobType, payload: payload) != nil else { return false }
        scheduleIfNeeded(payload.id)
        return true
    }
    
    public func dispatch<J: ConcurrencyQueueJob>(_ jobType: J.Type, payload: J.Payload, delay: Duration? = nil) {
        guard _enqueue(jobType, payload: payload) != nil else { return }
        
        let id = payload.id
        Task { [id] in
            if let delay { try? await Task.sleep(for: delay) }
            self.scheduleIfNeeded(id)
        }
    }
    
    // MARK: - Schedule
    private func scheduleIfNeeded(_ id: String) {
        guard !processingIDs.contains(id) else { return }
        
        guard let envelope = pendingPayloads.removeValue(forKey: id) else { return }
        
        processingIDs.insert(id)
        
        let yieldResult = continuation.yield(envelope)
        
        if case .dropped = yieldResult {
            processingIDs.remove(id)
            envelope.logger.error("[DROPPED] buffer full")
        }
    }
    
    // MARK: - Envelope
    private func makeEnvelope<J: ConcurrencyQueueJob>(
        job: J,
        payload: J.Payload,
        logger: Logger
    ) -> JobEnvelope {
        let id = payload.id
        
        return JobEnvelope(id: id, logger: logger) { [weak self] _ in
            guard let self else { return }
            
            await self.execute(job: job, payload: payload, logger: logger)
            
            await self.onJobCompleted(id: id, job: job, payload: payload, logger: logger)
        }
    }
    
    private func execute<J: ConcurrencyQueueJob>(job: J, payload: J.Payload, logger: Logger) async {
        let context = Context(app: self.app, logger: logger, queue: self)
        await job.prepare(context, payload)
        do {
            try await job.dequeue(context, payload)
        } catch is CancellationError {
            logger.trace("Job \(payload.id) cancelled during shutdown")
        } catch {
            await job.error(context, payload, error)
        }
    }
    
    private func onJobCompleted<J: ConcurrencyQueueJob>(id: String, job: J, payload: J.Payload, logger: Logger) async {
        processingIDs.remove(id)
        
        let context = Context(app: self.app, logger: logger, queue: self)
        await job.final(context, payload)
        
        if pendingPayloads[id] != nil {
            scheduleIfNeeded(id)
        }
    }
    
    // MARK: - API
    
    public func shutdown() {
        continuation.finish()
        workers.forEach { $0.cancel() }
        workers.removeAll()
    }
    
    public func pendingCount() -> Int {
        processingIDs.count + pendingPayloads.count
    }
    
    public func inQueue(id: String) -> Bool {
        processingIDs.contains(id) || pendingPayloads[id] != nil
    }
}
