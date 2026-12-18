//! Latest immutable values with independent, equality-based conflation.
use crate::{Interests, Registration};
use std::{
    fmt,
    sync::{Arc, Condvar, Mutex, MutexGuard, mpsc::RecvTimeoutError},
    task::{Poll, Wake, Waker},
    time::{Duration, Instant},
};

struct State<T> {
    value: Arc<T>,
    closed: bool,
}

struct Shared<T> {
    state: Mutex<State<T>>,
    changed: Condvar,
    waiters: Interests<Waker>,
}

impl<T> Shared<T> {
    fn lock(&self) -> MutexGuard<'_, State<T>> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn notify(&self) {
        self.changed.notify_all();
        for waker in self.waiters.active() {
            waker.wake_by_ref();
        }
    }
}

/// Read-only current state. Clones share the value, never the reader position.
pub struct StateFlow<T> {
    shared: Arc<Shared<T>>,
    registration: Option<Arc<Registration>>,
}

impl<T> Clone for StateFlow<T> {
    fn clone(&self) -> Self {
        Self {
            shared: Arc::clone(&self.shared),
            registration: self.registration.clone(),
        }
    }
}

impl<T> fmt::Debug for StateFlow<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StateFlow").finish_non_exhaustive()
    }
}

struct Signal(std::sync::mpsc::SyncSender<()>);
impl Wake for Signal {
    fn wake(self: Arc<Self>) {
        let _ = self.0.try_send(());
    }
}

impl<T> StateFlow<T> {
    /// Signals a blocking worker on registration, publication and closure.
    /// Use a single-slot channel shared by all of the worker's subscriptions.
    /// After a signal, read each subscription to obtain the latest values.
    /// Dropping the registration stops future signals.
    pub fn wake_on(&self, sender: std::sync::mpsc::SyncSender<()>) -> Registration {
        let signal = Waker::from(Arc::new(Signal(sender)));
        let registration = self.shared.waiters.register(signal.clone());
        signal.wake();
        registration
    }

    /// Attaches a producer's interest to the read side. The last flow or
    /// reader releases it, independently of the writer's lifetime.
    #[must_use]
    pub fn track(mut self, registration: Registration) -> Self {
        self.registration = Some(Arc::new(registration));
        self
    }

    /// Returns the latest value without consuming any notification.
    #[must_use]
    pub fn value(&self) -> Arc<T> {
        Arc::clone(&self.shared.lock().value)
    }

    /// Waits until the supplied interaction target is replaced or the flow closes.
    ///
    /// Returns false on closure. Unlike an ordinary subscription this observes
    /// reference replacement even after intervening changes cancel out by value.
    /// Dropping the future releases its registration without consuming anything.
    pub async fn wait_for_replacement(&self, shown: &Arc<T>) -> bool
    where
        T: Send + Sync,
    {
        let mut registration = None;
        std::future::poll_fn(|cx| {
            drop(registration.replace(self.shared.waiters.register(cx.waker().clone())));
            let state = self.shared.lock();
            if state.closed {
                Poll::Ready(false)
            } else if Arc::ptr_eq(shown, &state.value) {
                Poll::Pending
            } else {
                Poll::Ready(true)
            }
        })
        .await
    }

    /// Starts an independent reader whose first read returns the then-current value.
    pub fn subscribe(&self) -> Subscription<T> {
        Subscription {
            flow: self.clone(),
            last: None,
            cancelled: false,
        }
    }
}

/// The publishing end of a state flow. Dropping it closes the flow.
///
/// Published data must remain immutable through shared references. Readers
/// may skip intermediate states. Use ordered notifications for events.
#[derive(Debug)]
pub struct MutableStateFlow<T> {
    flow: StateFlow<T>,
}

impl<T> MutableStateFlow<T> {
    /// Publishes the initial value.
    #[must_use]
    pub fn new(value: T) -> Self {
        Self {
            flow: StateFlow {
                registration: None,
                shared: Arc::new(Shared {
                    state: Mutex::new(State {
                        value: Arc::new(value),
                        closed: false,
                    }),
                    changed: Condvar::new(),
                    waiters: Interests::default(),
                }),
            },
        }
    }

    /// Borrows the read side. A clone can outlive this writer.
    #[must_use]
    pub fn as_state_flow(&self) -> &StateFlow<T> {
        &self.flow
    }

    /// Retires the current reference after a change of access, even if the
    /// visible value stayed equal. Ordinary subscriptions still deduplicate.
    /// A concurrent publication already replaces the target and wins.
    pub fn renew_target(&self)
    where
        T: Clone,
    {
        self.retarget(|old| Arc::new(old.clone()));
    }

    /// Rotate the interactive object even when its display contents are equal.
    /// Keeps the exact supplied reference. A concurrent publication wins.
    pub fn retarget(&self, update: impl FnOnce(&T) -> Arc<T>) {
        self.retarget_with((), update);
    }

    // Release the caller's load guard before waking arbitrary executors.
    pub(crate) fn retarget_with(
        &self,
        guard: impl Sized,
        update: impl FnOnce(&T) -> Arc<T>,
    ) -> bool {
        let shared = &self.flow.shared;
        let prior = self.flow.value();
        let next = update(&prior);
        if Arc::ptr_eq(&next, &prior) {
            return false;
        }
        let mut state = shared.lock();
        if state.closed || !Arc::ptr_eq(&prior, &state.value) {
            return false;
        }
        state.value = next;
        drop(state);
        drop(guard);
        shared.notify();
        true
    }

    /// Ends delivery with a safe terminal value, replacing any buffered data
    /// in the same critical section. Readers may drain that value once.
    pub fn finish(&self, value: T) {
        let shared = &self.flow.shared;
        let mut state = shared.lock();
        if !state.closed {
            state.closed = true;
            let old = std::mem::replace(&mut state.value, Arc::new(value));
            drop(state);
            drop(old);
            shared.notify();
        }
    }

    pub(crate) fn closed(&self) -> bool {
        self.flow.shared.lock().closed
    }

    /// Wakes all readers. They may still drain the final unseen value once.
    pub fn close(&self) {
        let shared = &self.flow.shared;
        let mut state = shared.lock();
        if !state.closed {
            state.closed = true;
            drop(state);
            shared.notify();
        }
    }
}

impl<T> Drop for MutableStateFlow<T> {
    fn drop(&mut self) {
        self.close();
    }
}

impl<T: PartialEq> MutableStateFlow<T> {
    /// Replaces a different value unless closed. Equality runs outside the lock.
    pub fn set(&self, value: T) -> bool {
        self.publish(Arc::new(value))
    }

    /// Shares a value from another observation without copying its contents.
    pub fn publish(&self, next: Arc<T>) -> bool {
        self.replace(next, ())
    }

    // Wake arbitrary executors only after the load identity and value agree.
    pub(crate) fn install<G>(&self, value: T, guard: MutexGuard<'_, G>) {
        self.replace(Arc::new(value), guard);
    }

    fn replace(&self, next: Arc<T>, guard: impl Sized) -> bool {
        let shared = &self.flow.shared;
        loop {
            let prior = self.flow.value();
            if Arc::ptr_eq(&prior, &next) || prior == next {
                return false;
            }
            let mut state = shared.lock();
            if state.closed {
                return false;
            }
            if !Arc::ptr_eq(&prior, &state.value) {
                continue;
            }
            state.value = next;
            drop(state);
            drop(guard);
            shared.notify();
            return true;
        }
    }
}

/// A single reader. Dropping or cancelling it releases only its own interest.
#[must_use]
pub struct Subscription<T> {
    flow: StateFlow<T>,
    last: Option<Arc<T>>,
    cancelled: bool,
}

impl<T> fmt::Debug for Subscription<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Subscription")
            .field("cancelled", &self.cancelled)
            .finish_non_exhaustive()
    }
}

impl<T> Subscription<T> {
    /// Stops delivery and unregisters without waiting for another write.
    pub fn cancel(&mut self) {
        self.cancelled = true;
        self.flow.registration = None;
        self.last = None;
    }
}

impl<T: PartialEq> Subscription<T> {
    /// Checks for an unconsumed value without advancing this reader. A change
    /// followed by a return to the last delivered value no longer counts.
    #[must_use]
    pub fn has_changed(&self) -> bool {
        !self.cancelled && self.different(&self.flow.value())
    }

    fn different(&self, next: &Arc<T>) -> bool {
        self.last
            .as_ref()
            .is_none_or(|last| !Arc::ptr_eq(last, next) && last != next)
    }

    /// Takes the latest different value, if available, without blocking.
    pub fn try_next(&mut self) -> Option<Arc<T>> {
        if self.cancelled {
            return None;
        }
        let next = self.flow.value();
        if self
            .last
            .as_ref()
            .is_some_and(|last| Arc::ptr_eq(last, &next))
        {
            return None;
        }
        let different = self.last.as_ref() != Some(&next);
        self.last = Some(Arc::clone(&next));
        different.then_some(next)
    }

    /// Waits asynchronously for the latest different value, or closure.
    ///
    /// Dropping a pending future unregisters its waker without consuming a value.
    pub async fn next(&mut self) -> Option<Arc<T>>
    where
        T: Send + Sync,
    {
        let value = self.pending_value().await?;
        self.last = Some(Arc::clone(&value));
        Some(value)
    }

    /// Waits without consuming a value. Returns false once drained or cancelled.
    /// Frame-driven consumers call `try_next` at display time. The value may
    /// have returned to the previous one by then, requiring no redraw.
    pub async fn wait_for_change(&self) -> bool
    where
        T: Send + Sync,
    {
        self.pending_value().await.is_some()
    }

    async fn pending_value(&self) -> Option<Arc<T>>
    where
        T: Send + Sync,
    {
        if self.cancelled {
            return None;
        }
        let shared = &self.flow.shared;
        let mut registration = None;
        std::future::poll_fn(|cx| {
            // Register before checking to cover a concurrent final write.
            drop(registration.replace(shared.waiters.register(cx.waker().clone())));
            let (next, closed) = {
                let state = shared.lock();
                (Arc::clone(&state.value), state.closed)
            };
            if self.different(&next) {
                return Poll::Ready(Some(next));
            }
            if closed {
                return Poll::Ready(None);
            }
            Poll::Pending
        })
        .await
    }

    /// Waits for a different value on a blocking consumer thread.
    ///
    /// # Errors
    ///
    /// Returns `Timeout` if the deadline expires or `Disconnected` once
    /// cancelled or drained. A published empty value is still a success.
    pub fn wait(&mut self, timeout: Duration) -> Result<Arc<T>, RecvTimeoutError> {
        let start = Instant::now();
        loop {
            if let Some(next) = self.try_next() {
                return Ok(next);
            }
            if self.cancelled {
                return Err(RecvTimeoutError::Disconnected);
            }
            let shared = &self.flow.shared;
            let state = shared.lock();
            // A writer may have raced the equality check, including a final
            // write immediately before close. Never sleep over that value.
            if self
                .last
                .as_ref()
                .is_none_or(|last| !Arc::ptr_eq(last, &state.value))
            {
                continue;
            }
            if state.closed {
                return Err(RecvTimeoutError::Disconnected);
            }
            let remaining = timeout.saturating_sub(start.elapsed());
            if remaining.is_zero() {
                return Err(RecvTimeoutError::Timeout);
            }
            drop(
                shared
                    .changed
                    .wait_timeout(state, remaining.min(Duration::from_secs(60)))
                    .unwrap_or_else(std::sync::PoisonError::into_inner),
            );
        }
    }
}
