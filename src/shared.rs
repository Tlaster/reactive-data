//! Coalesce in-flight reads, without binding to a task runtime.
use std::{
    collections::HashMap,
    fmt,
    hash::Hash,
    sync::{Arc, Condvar, Mutex, Weak},
};
enum State<T> {
    Pending,
    Completed(Arc<T>),
    Cancelled,
}
struct Slot<T> {
    value: Mutex<State<T>>,
    ready: Condvar,
}
/// One interest in an existing read.
pub struct Read<T>(Arc<Slot<T>>);
/// Completion capability. Dropping it wakes remaining waiters.
pub struct Producer<T>(Weak<Slot<T>>);
/// Per-owner table of only currently requested reads.
pub struct SharedReads<K, T>(Mutex<HashMap<K, Weak<Slot<T>>>>);
impl<K, T> Default for SharedReads<K, T> {
    fn default() -> Self {
        Self(Mutex::default())
    }
}
impl<K, T> fmt::Debug for SharedReads<K, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SharedReads").finish_non_exhaustive()
    }
}
impl<T> fmt::Debug for Read<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Read").finish_non_exhaustive()
    }
}
impl<T> fmt::Debug for Producer<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Producer").finish_non_exhaustive()
    }
}
impl<K: Eq + Hash, T> SharedReads<K, T> {
    /// Joins a running read or grants the first caller the producer.
    #[must_use]
    pub fn join(&self, key: K) -> (Read<T>, Option<Producer<T>>) {
        let mut slots = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(slot) = slots.get(&key).and_then(Weak::upgrade)
            && matches!(
                *slot
                    .value
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner),
                State::Pending
            )
        {
            return (Read(slot), None);
        }
        slots.retain(|_, slot| slot.strong_count() > 0);
        let slot = Arc::new(Slot {
            value: Mutex::new(State::Pending),
            ready: Condvar::new(),
        });
        slots.insert(key, Arc::downgrade(&slot));
        let producer = Producer(Arc::downgrade(&slot));
        (Read(slot), Some(producer))
    }
}
impl<T> Producer<T> {
    /// Whether any reader still wants this result.
    #[must_use]
    pub fn cancelled(&self) -> bool {
        self.0.strong_count() == 0
    }
    /// Publishes once to all remaining readers.
    pub fn finish(mut self, value: T) {
        if let Some(slot) = self.0.upgrade() {
            *slot
                .value
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner) =
                State::Completed(Arc::new(value));
            slot.ready.notify_all();
        }
        self.0 = Weak::new();
    }
}
impl<T> Drop for Producer<T> {
    fn drop(&mut self) {
        if let Some(slot) = self.0.upgrade() {
            *slot
                .value
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = State::Cancelled;
            slot.ready.notify_all();
        }
    }
}
impl<T> Read<T> {
    /// Waits for the producer, returning no result if it was abandoned.
    #[must_use]
    pub fn wait(&self) -> Option<Arc<T>> {
        let mut state = self
            .0
            .value
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        loop {
            match &*state {
                State::Pending => {
                    state = self
                        .0
                        .ready
                        .wait(state)
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                }
                State::Completed(v) => return Some(Arc::clone(v)),
                State::Cancelled => return None,
            }
        }
    }
}
