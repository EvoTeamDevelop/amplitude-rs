#[cfg(feature = "client")]
mod file;
mod memory;

#[cfg(feature = "client")]
pub use file::FileStorage;
pub use memory::InMemoryStorage;

use crate::event::BaseEvent;

/// Queue of pending events shared between `track` callers and the flusher.
pub trait Storage: Send + Sync {
    fn push(&self, event: BaseEvent);

    /// Removes and returns up to `max` events, oldest first.
    fn pull(&self, max: usize) -> Vec<BaseEvent>;

    fn len(&self) -> usize;

    fn is_empty(&self) -> bool {
        self.len() == 0
    }
}
