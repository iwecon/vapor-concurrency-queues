# ConcurrencyQueue

A high-performance, **Actor-based** task queue for **Vapor 4+**, designed to handle concurrent jobs with built-in **State Folding (Collapsing)** and **Backpressure** protection.

## 🚀 Features

-   **Actor-isolated**: Thread-safe state management using Swift's modern concurrency model.
-   **State Folding (Collapsing)**: Automatically merges pending tasks with the same ID, ensuring only the latest state is processed (Last-Write-Wins).
-   **Concurrency Control**: Configurable `maxConcurrency` per queue to prevent resource exhaustion.
-   **Backpressure Guard**: Automatically rejects new tasks when the total load (Processing + Pending) exceeds the safety threshold (default: 1024).
-   **Contextual Logging**: Automatically injects `request-id` into logs throughout the job lifecycle.
-   **Vapor Lifecycle Integration**: Gracefully stops background workers when the application shuts down.

## 📦 Installation

Add this package to your `Package.swift` dependencies:

```swift
.package(url: "https://github.com/iwecon/vapor-concurrency-queues.git", from: "1.0.0")
```

# 🛠 Usage

##### 1. Define your Job and Payload

Jobs must conform to ConcurrencyQueueJob. The Payload requires an id for tracking and a requestID for logging.

```swift
struct UpdateUserPayload: Codable {
    let id: String         // Unique identifier for state folding
    let requestID: String  // Trace ID for logging
    let username: String
}

struct UpdateUserJob: ConcurrencyQueueJob {
    typealias Payload = UpdateUserPayload

    func dequeue(_ context: ConcurrencyQueueContext, _ payload: UpdateUserPayload) async throws {
        context.logger.info("Updating user \(payload.id) to \(payload.username)")
        // Implement your logic (e.g., Database updates)
    }
}
```

##### 2. Configuration

Register your jobs and initialize queues in configure.swift:

```swift
public func configure(_ app: Application) throws {
    // 1. Register Job Definitions
    app.cqueues.addJob([UpdateUserJob()])

    // 2. Initialize a named queue with specific concurrency (e.g., 2 workers)
    _ = app.cqueues.queue("user-updates", or: 2)
}
```


##### 3. Dispatching Tasks

Dispatch tasks from your Controllers or Route Handlers:

```swift
func update(req: Request) async throws -> HTTPStatus {
    let payload = UpdateUserPayload(id: "user_123", requestID: req.id, username: "new_name")
    
    // Immediate dispatch
    await req.application.cqueues.queue("user-updates").dispatch(
        UpdateUserJob.self, 
        payload: payload
    )

    // Dispatch with a delay
    await req.application.cqueues.queue("user-updates").dispatch(
        UpdateUserJob.self, 
        payload: payload, 
        delay: .seconds(10)
    )

    return .accepted
}
```


# 🔄 Design: State Folding (Collapsing)

ConcurrencyQueue is optimized for high-frequency updates to the same resource.

Execution: If a job with ID X is currently running, any new dispatch for ID X is placed in a pendingPayloads slot.

Folding: If 10 more updates for ID X arrive while the first is still running, they will overwrite each other. Only the latest payload is preserved.

Rescheduling: As soon as the running job finishes, the queue checks for a pending payload for ID X and automatically schedules the latest one.

This ensures your system stays consistent without performing redundant intermediate work.


# 🛑 Backpressure & Safety

To prevent OOM (Out of Memory) issues, the queue enforces a 1024 task limit (Processing + Pending).

dispatch returns false if the queue is full.

Overflows are logged with a warning level including the current load metadata.

# 🧹 Shutdown

The system integrates with Vapor's LifecycleHandler. When the application shuts down:

The AsyncStream is finished (no longer accepts new yields).

Active background workers are cancelled immediately to allow the process to exit quickly.

CancellationError is handled internally to avoid polluting logs during exit.

# ⚖️ License

MIT License. See [LICENSE](https://opensource.org/license/mit) for details.
