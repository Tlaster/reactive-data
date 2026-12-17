//! Distinguish absent records, stale data and failed loads.
use crate::{MutableStateFlow, StateFlow};
use std::sync::{Arc, Mutex};

/// Result of looking up one record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Value<T> {
    /// No usable observation.
    Unloaded,
    /// Confirmed missing.
    Absent,
    /// Cached observation.
    Present(Arc<T>),
}
/// Reliability of the most recent read.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub enum Freshness {
    /// Confirmed for the requested scope.
    Current,
    /// Refresh needed.
    Stale,
}
/// Information for rendering and retrying one observation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CacheState<T> {
    /// Authorized data, if available.
    pub data: Value<T>,
    /// Whether a read is in flight.
    pub loading: bool,
    /// Whether the last attempt failed.
    pub failed: bool,
    /// Whether a refresh is needed.
    pub freshness: Freshness,
}
impl<T> Default for CacheState<T> {
    fn default() -> Self {
        Self {
            data: Value::Unloaded,
            loading: false,
            failed: false,
            freshness: Freshness::Stale,
        }
    }
}
/// An opaque read generation, valid only on its originating handle.
#[derive(Debug)]
pub struct Load(pub(crate) Arc<()>);
/// A single observable cache entry.
#[derive(Debug)]
pub struct CacheData<T> {
    token: Mutex<Option<Arc<()>>>,
    data: MutableStateFlow<CacheState<T>>,
}
impl<T> Default for CacheData<T> {
    fn default() -> Self {
        Self::new()
    }
}
impl<T> CacheData<T> {
    /// Starts unloaded.
    #[must_use]
    pub fn new() -> Self {
        Self {
            token: Mutex::new(None),
            data: MutableStateFlow::new(CacheState::default()),
        }
    }
    /// Clears the authorized result and ends all current observations.
    pub fn close(&self) {
        self.data.finish(CacheState::default());
    }
    /// Borrows this handle's read-only flow.
    #[must_use]
    pub fn state(&self) -> &StateFlow<CacheState<T>> {
        self.data.as_state_flow()
    }
}
impl<T: Clone + PartialEq> CacheData<T> {
    /// Publishes an already committed observation and supersedes in-flight reads.
    pub fn replace(&self, value: Option<T>) {
        self.install(value, Freshness::Current);
    }
    /// Restores a local value with no proof of current source freshness.
    pub fn restore(&self, value: Option<T>) {
        self.install(value, Freshness::Stale);
    }
    fn install(&self, value: Option<T>, freshness: Freshness) {
        let mut guard = self
            .token
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *guard = None;
        self.data.install(
            CacheState {
                data: value.map_or(Value::Absent, |v| Value::Present(Arc::new(v))),
                freshness,
                loading: false,
                failed: false,
            },
            guard,
        );
    }
    /// Starts a read and supersedes any earlier one.
    #[must_use]
    pub fn begin(&self) -> Load {
        let token = Arc::new(());
        let mut guard = self
            .token
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *guard = Some(Arc::clone(&token));
        let mut next = (*self.state().value()).clone();
        next.loading = true;
        next.failed = false;
        self.data.install(next, guard);
        Load(token)
    }
    fn finish(&self, token: &Load, value: Option<Value<T>>) -> bool {
        let mut guard = self
            .token
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if self.data.closed()
            || guard
                .as_ref()
                .is_none_or(|active| !Arc::ptr_eq(active, &token.0))
        {
            return false;
        }
        *guard = None;
        let mut next = (*self.state().value()).clone();
        next.loading = false;
        next.failed = value.is_none();
        if let Some(new) = value {
            next.data = new;
            next.freshness = Freshness::Current;
        } else {
            next.freshness = Freshness::Stale;
        }
        self.data.install(next, guard);
        true
    }
    /// Accepts the current response, including confirmed absence.
    pub fn complete(&self, token: &Load, value: Option<T>) -> bool {
        self.finish(
            token,
            Some(value.map_or(Value::Absent, |v| Value::Present(Arc::new(v)))),
        )
    }
    /// Retains authorized stale data after a failed read.
    pub fn fail(&self, token: &Load) -> bool {
        self.finish(token, None)
    }
    /// Invalidates outstanding reads and removes the cached value.
    pub fn clear(&self) {
        let mut guard = self
            .token
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *guard = None;
        self.data.install(CacheState::default(), guard);
    }
}
