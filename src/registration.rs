//! Scope a publisher's registrations to the actual lifetime of its readers.
use std::{
    fmt,
    sync::{Arc, Mutex},
};

/// A collection of active interests. Dropping the guard removes its entry immediately.
pub struct Interests<T>(Arc<Mutex<Vec<Arc<T>>>>);
impl<T> Default for Interests<T> {
    fn default() -> Self {
        Self(Arc::default())
    }
}
impl<T> fmt::Debug for Interests<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Interests").finish_non_exhaustive()
    }
}
impl<T> Interests<T> {
    /// Captures current registrations for use outside the registry lock.
    #[must_use]
    pub fn active(&self) -> Vec<Arc<T>> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }
}
impl<T: Send + Sync + 'static> Interests<T> {
    /// Registers one interest. Holding the guard does not keep the publisher alive.
    pub fn register(&self, value: T) -> Registration {
        let value = Arc::new(value);
        let entry = Arc::downgrade(&value);
        let owner = Arc::downgrade(&self.0);
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(value);
        Registration(Some(Box::new(move || {
            if let Some(list) = owner.upgrade() {
                let mut entries = list
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                if let Some(i) = entries
                    .iter()
                    .position(|v| std::ptr::eq(Arc::as_ptr(v), entry.as_ptr()))
                {
                    let removed = entries.swap_remove(i);
                    drop(entries);
                    drop(removed);
                }
            }
        })))
    }
}
/// Releases a single registration even if the publisher never sends another update.
#[must_use]
pub struct Registration(Option<Box<dyn FnOnce() + Send + Sync>>);
impl fmt::Debug for Registration {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Registration").finish_non_exhaustive()
    }
}
impl Drop for Registration {
    fn drop(&mut self) {
        if let Some(release) = self.0.take() {
            release();
        }
    }
}

use std::{
    sync::mpsc::{Receiver, RecvTimeoutError, SyncSender, TryRecvError, sync_channel},
    time::Duration,
};

type Signal = Arc<Mutex<Option<SyncSender<()>>>>;

#[derive(Debug)]
struct Wake(Signal);
impl Wake {
    fn signal(&self) {
        if let Some(sender) = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .as_ref()
        {
            let _ = sender.try_send(());
        }
    }
}
impl Drop for Wake {
    fn drop(&mut self) {
        self.signal();
    }
}

/// A registered queue writer. Use [`Interests::notify`] for delivery.
#[derive(Debug)]
pub struct NotificationSender<T> {
    // Fields drop in declaration order. Wake only after disconnection is visible.
    sender: SyncSender<T>,
    wake: Wake,
}

/// A bounded queue of ordered invalidations. A disconnected reader must resynchronize.
#[derive(Debug)]
pub struct Notifications<T> {
    receiver: Receiver<T>,
    signal: Signal,
    _interest: Registration,
}
impl<T> Notifications<T> {
    /// Wakes a shared listener on registration, delivery and disconnection.
    ///
    /// Use a single-slot channel. The listener drains the underlying queues
    /// after each wakeup. Signals may coalesce and carry no delivery evidence.
    pub fn wake_on(&mut self, sender: SyncSender<()>) {
        let mut signal = self
            .signal
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let _ = sender.try_send(());
        *signal = Some(sender);
    }

    /// Reads an invalidation without blocking.
    ///
    /// # Errors
    ///
    /// Reports an empty or disconnected queue.
    pub fn try_recv(&self) -> Result<T, TryRecvError> {
        self.receiver.try_recv()
    }

    /// Waits up to the supplied deadline for another invalidation.
    ///
    /// # Errors
    ///
    /// Reports a timeout or disconnection.
    pub fn recv_timeout(&self, timeout: Duration) -> Result<T, RecvTimeoutError> {
        self.receiver.recv_timeout(timeout)
    }
}
impl<T: Clone + Send + 'static> Interests<NotificationSender<T>> {
    /// Creates an independently removable queue.
    #[must_use]
    pub fn listen(&self, capacity: usize) -> Notifications<T> {
        let (tx, receiver) = sync_channel(capacity);
        let signal = Signal::default();
        let writer = NotificationSender {
            sender: tx,
            wake: Wake(Arc::clone(&signal)),
        };
        Notifications {
            receiver,
            signal,
            _interest: self.register(writer),
        }
    }
    /// Disconnects slow readers instead of skipping individual invalidations.
    pub fn notify(&self, change: &T) {
        for tx in self.active() {
            if tx.sender.try_send(change.clone()).is_ok() {
                tx.wake.signal();
            } else {
                self.0
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .retain(|t| !Arc::ptr_eq(t, &tx));
            }
        }
    }
    /// Ends delivery to every current subscriber.
    pub fn disconnect(&self) {
        let subscriptions = std::mem::take(
            &mut *self
                .0
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        );
        drop(subscriptions);
    }
}
