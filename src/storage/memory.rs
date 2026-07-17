use std::collections::VecDeque;
use std::sync::Mutex;

use super::Storage;
use crate::event::BaseEvent;

/// Default storage: a capacity-capped in-memory queue. When full, the oldest
/// events are evicted so recent ones survive (matching the Go SDK).
pub struct InMemoryStorage {
    queue: Mutex<VecDeque<BaseEvent>>,
    capacity: usize,
}

impl InMemoryStorage {
    pub fn new(capacity: usize) -> Self {
        Self {
            queue: Mutex::new(VecDeque::new()),
            capacity,
        }
    }
}

impl Storage for InMemoryStorage {
    fn push(&self, event: BaseEvent) {
        let mut queue = self.queue.lock().expect("amplitude storage lock poisoned");
        if queue.len() >= self.capacity {
            queue.pop_front();
            tracing::warn!(
                "amplitude storage full ({}), evicting oldest event",
                self.capacity
            );
        }
        queue.push_back(event);
    }

    fn pull(&self, max: usize) -> Vec<BaseEvent> {
        let mut queue = self.queue.lock().expect("amplitude storage lock poisoned");
        let count = max.min(queue.len());
        queue.drain(..count).collect()
    }

    fn len(&self) -> usize {
        self.queue
            .lock()
            .expect("amplitude storage lock poisoned")
            .len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn event(name: &str) -> BaseEvent {
        BaseEvent::new(name)
    }

    #[test]
    fn pull_returns_oldest_first_and_removes() {
        let storage = InMemoryStorage::new(10);
        storage.push(event("first"));
        storage.push(event("second"));
        storage.push(event("third"));

        let pulled = storage.pull(2);
        assert_eq!(pulled[0].event_type, "first");
        assert_eq!(pulled[1].event_type, "second");
        assert_eq!(storage.len(), 1);
    }

    #[test]
    fn evicts_oldest_when_full() {
        let storage = InMemoryStorage::new(2);
        storage.push(event("first"));
        storage.push(event("second"));
        storage.push(event("third"));

        let pulled = storage.pull(10);
        assert_eq!(pulled.len(), 2);
        assert_eq!(pulled[0].event_type, "second");
        assert_eq!(pulled[1].event_type, "third");
    }
}
