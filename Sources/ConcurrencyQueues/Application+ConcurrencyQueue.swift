import Vapor

extension Application {
    
    struct CQueuesKey: StorageKey {
        typealias Value = ConcurrencyQueues
    }
    
    public var cqueues: ConcurrencyQueues {
        get {
            if let existing = self.storage[CQueuesKey.self] {
                return existing
            }
            let new = ConcurrencyQueues(app: self)
            self.storage[CQueuesKey.self] = new
            return new
        }
        set { self.storage[CQueuesKey.self] = newValue }
    }
}

