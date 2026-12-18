//! Immutable presentation values and independent load ownership.
use crate::{Load, MutableStateFlow, Rows, StateFlow};
use std::sync::{Arc, Mutex, MutexGuard, Weak};

/// Limited, page-bound interaction. Checking authorization does not load rows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PageIntent {
    /// Authorize a new transfer of this fixed page.
    Read,
    /// Retain delivered cells in the same grant without permission to read or load.
    Retain,
    /// Indicate an actual row appearance.
    Access(usize),
    /// Retry only one failed edge.
    Retry(Edge),
}

/// Weak destination for a page. Implementations must check the original page.
pub trait PagingReceiver<T>: Send + Sync {
    /// Check the grant and accept work for this exact publication only.
    fn dispatch(&self, page: &PagingState<T>, intent: PageIntent) -> bool;
}

/// Status of one read. Exhaustion is a separate fact about its edge.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Status {
    /// No committed coverage.
    Unloaded,
    /// No pending work.
    Ready,
    /// Awaiting data.
    Loading,
    /// The requested data is unavailable.
    Failed,
}
/// The side of an existing ordered list to extend.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Edge {
    /// Load preceding rows.
    Prepend,
    /// Load following rows.
    Append,
}
// The outer allocation identifies one query. Only reprojecting preserves
// the inner display identity. Neither keeps the application receiver alive.
#[derive(Debug)]
struct Route<T> {
    owner: Weak<dyn PagingReceiver<T>>,
    display: Arc<()>,
}

impl<T> Route<T> {
    fn new(owner: Weak<dyn PagingReceiver<T>>) -> Arc<Self> {
        Arc::new(Self {
            owner,
            display: Arc::new(()),
        })
    }
}

/// An immutable loaded list and its three independent load states.
#[derive(Debug, Clone)]
pub struct PagingState<T> {
    route: Option<Arc<Route<T>>>,
    rows: Arc<Rows<T>>,
    /// Whether preceding rows may exist.
    pub before: bool,
    /// Whether following rows may exist.
    pub after: bool,
    /// Initial load or refresh.
    pub status: Status,
    /// Loading state at the beginning.
    pub prepend: Status,
    /// Loading state at the end.
    pub append: Status,
}
impl<T: PartialEq> PartialEq for PagingState<T> {
    fn eq(&self, other: &Self) -> bool {
        self.before == other.before
            && self.after == other.after
            && self.status == other.status
            && self.prepend == other.prepend
            && self.append == other.append
            && self.rows == other.rows
    }
}
impl<T: Eq> Eq for PagingState<T> {}
impl<T> Default for PagingState<T> {
    fn default() -> Self {
        Self {
            route: None,
            rows: Arc::default(),
            before: false,
            after: false,
            status: Status::Unloaded,
            prepend: Status::Ready,
            append: Status::Ready,
        }
    }
}
impl<T> PagingState<T> {
    /// Bind an empty page to its owner before the first load.
    #[must_use]
    pub fn empty_for(owner: Weak<dyn PagingReceiver<T>>) -> Self {
        Self {
            route: Some(Route::new(owner)),
            ..Self::default()
        }
    }
    /// Changes only the refresh status.
    #[must_use]
    pub fn with_status(&self, status: Status) -> Self {
        Self {
            route: self.route.clone(),
            rows: Arc::clone(&self.rows),
            before: self.before,
            after: self.after,
            status,
            prepend: self.prepend,
            append: self.append,
        }
    }
    /// All loaded rows in display order.
    #[must_use]
    pub fn rows(&self) -> &Rows<T> {
        &self.rows
    }
    /// Total loaded count, independent of the source batch size.
    #[must_use]
    pub fn item_count(&self) -> usize {
        self.rows.len()
    }
    /// Check whether both immutable views use the same query and read grant.
    ///
    /// This identity alone never authorizes a transfer.
    #[must_use]
    pub fn shares_scope(&self, prior: &Self) -> bool {
        matches!((&self.route,&prior.route),(Some(a),Some(b)) if Arc::ptr_eq(a,b))
    }
    /// Checks whether two bound pages belong to the same display.
    ///
    /// This permits comparing previously displayed cells only after checking
    /// the current grant. It cannot authorize reading or acting on either page.
    /// A [reprojection](PagingItems::reproject) preserves this relation.
    #[must_use]
    pub fn shares_display(&self, prior: &Self) -> bool {
        matches!((&self.route, &prior.route), (Some(a), Some(b)) if Arc::ptr_eq(&a.display, &b.display))
    }
    /// Submit a hint or check a transfer without reading a newer page.
    #[must_use]
    pub fn send(&self, intent: PageIntent) -> bool {
        self.route
            .as_ref()
            .and_then(|route| route.owner.upgrade())
            .is_some_and(|port| port.dispatch(self, intent))
    }
    /// Pure access. No source request is triggered.
    #[must_use]
    pub fn peek(&self, index: usize) -> Option<&T> {
        self.rows.get(index)
    }
    /// Chooses a loadable edge within the prefetch distance.
    #[must_use]
    pub fn demand(&self, index: usize, distance: usize) -> Option<Edge> {
        let end = self.item_count().checked_sub(1)?.checked_sub(index)?;
        let left = self.before && self.prepend == Status::Ready && index <= distance;
        let right = self.after && self.append == Status::Ready && end <= distance;
        if left && (!right || index < end) {
            Some(Edge::Prepend)
        } else if right {
            Some(Edge::Append)
        } else {
            None
        }
    }
    fn set(&mut self, edge: Edge, status: Status) {
        match edge {
            Edge::Prepend => self.prepend = status,
            Edge::Append => self.append = status,
        }
    }
}

#[derive(Debug, Default)]
struct Requests {
    refresh: Option<Arc<()>>,
    prepend: Option<Arc<()>>,
    append: Option<Arc<()>>,
}
impl Requests {
    fn slot(&mut self, edge: Edge) -> &mut Option<Arc<()>> {
        match edge {
            Edge::Prepend => &mut self.prepend,
            Edge::Append => &mut self.append,
        }
    }
    fn consume_edge(&mut self, load: &Load) -> Option<Edge> {
        for (edge, slot) in [
            (Edge::Prepend, &mut self.prepend),
            (Edge::Append, &mut self.append),
        ] {
            if slot.as_ref().is_some_and(|id| Arc::ptr_eq(id, &load.0)) {
                *slot = None;
                return Some(edge);
            }
        }
        None
    }
}
/// Owns the loaded result of one active query.
#[derive(Debug)]
pub struct PagingItems<T> {
    current: MutableStateFlow<PagingState<T>>,
    requests: Mutex<Requests>,
}
impl<T> Default for PagingItems<T> {
    fn default() -> Self {
        Self::new()
    }
}
impl<T> PagingItems<T> {
    /// Starts without coverage.
    #[must_use]
    pub fn new() -> Self {
        Self {
            current: MutableStateFlow::new(PagingState::default()),
            requests: Mutex::default(),
        }
    }
    fn lock(&self) -> MutexGuard<'_, Requests> {
        self.requests
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
    /// Bind at construction, before publishing to the first consumer.
    pub fn connect(&self, owner: Weak<dyn PagingReceiver<T>>) {
        self.current.retarget_with(self.lock(), |old| {
            Arc::new(PagingState {
                route: Some(Route::new(owner)),
                ..old.with_status(old.status)
            })
        });
    }
    /// Retire the old page without cloning any rows.
    pub fn retire(&self) {
        self.current.retarget_with(self.lock(), |old| {
            Arc::new(PagingState {
                route: old
                    .route
                    .as_ref()
                    .map(|r| Route::new(Weak::clone(&r.owner))),
                ..old.with_status(old.status)
            })
        });
    }
    /// Installs a new query while preserving the current display.
    ///
    /// Use this for a presentation change within one authorized display, such
    /// as expanding a group. Verify the target and grant before calling.
    /// Retire the display with [`Self::retire`] when the grant or owner changes.
    ///
    /// Outstanding loads become stale. Bound pages receive a fresh query
    /// identity even for equal rows. Ordinary subscriptions conflate equal
    /// values. Use [`StateFlow::wait_for_replacement`] for interactive targets.
    /// Returns false if the publisher has closed.
    pub fn reproject(
        &self,
        rows: impl Into<Rows<T>>,
        before: bool,
        after: bool,
        status: Status,
    ) -> bool {
        let rows = Arc::new(rows.into());
        let mut requests = self.lock();
        *requests = Requests::default();
        self.current.retarget_with(requests, |old| {
            Arc::new(PagingState {
                route: old.route.as_ref().map(|route| {
                    Arc::new(Route {
                        owner: Weak::clone(&route.owner),
                        display: Arc::clone(&route.display),
                    })
                }),
                rows,
                before,
                after,
                status,
                ..PagingState::default()
            })
        })
    }
    /// Clears the authorized result and closes all observations.
    pub fn close(&self) {
        self.current.finish(PagingState::default());
    }
    /// Borrows the read-only flow.
    #[must_use]
    pub fn state(&self) -> &StateFlow<PagingState<T>> {
        self.current.as_state_flow()
    }
}
impl<T: PartialEq> PagingItems<T> {
    /// Starts a refresh. A newer refresh supersedes its predecessor.
    #[must_use]
    pub fn begin(&self) -> Load {
        let mut requests = self.lock();
        let id = Arc::new(());
        requests.refresh = Some(Arc::clone(&id));
        self.current
            .install(self.state().value().with_status(Status::Loading), requests);
        Load(id)
    }
    /// Starts a directional load or explicit retry. Coalesces duplicate work.
    #[must_use]
    pub fn begin_edge(&self, edge: Edge) -> Option<Load> {
        let mut requests = self.lock();
        let value = self.state().value();
        let available = match edge {
            Edge::Prepend => value.before,
            Edge::Append => value.after,
        };
        if self.current.closed() || !available || requests.slot(edge).is_some() {
            return None;
        }
        let id = Arc::new(());
        *requests.slot(edge) = Some(Arc::clone(&id));
        let mut next = value.with_status(value.status);
        next.set(edge, Status::Loading);
        self.current.install(next, requests);
        Some(Load(id))
    }
    /// Extends only the matching edge using the latest published content.
    pub fn extend(&self, load: &Load, rows: impl Into<Rows<T>>, more: bool) -> bool {
        let mut requests = self.lock();
        if self.current.closed() {
            return false;
        }
        let Some(edge) = requests.consume_edge(load) else {
            return false;
        };
        let current = self.state().value();
        let mut next = current.with_status(current.status);
        let rows = rows.into();
        next.rows = Arc::new(match edge {
            Edge::Prepend => {
                next.before = more;
                rows.joined(current.rows())
            }
            Edge::Append => {
                next.after = more;
                current.rows().joined(&rows)
            }
        });
        next.set(edge, Status::Ready);
        self.current.install(next, requests);
        true
    }
    /// Replaces the result of a matching refresh and retires its old edges.
    pub fn complete(&self, load: &Load, rows: Vec<T>, before: bool, after: bool) -> bool {
        self.publish(Some(load), rows.into(), before, after, Status::Ready)
    }
    /// Publishes current rows without completing or canceling a load.
    pub fn update(&self, rows: impl Into<Rows<T>>, before: bool, after: bool) -> bool {
        let guard = self.lock();
        if self.current.closed() {
            return false;
        }
        let current = self.state().value();
        let next = PagingState {
            rows: Arc::new(rows.into()),
            before,
            after,
            ..current.with_status(current.status)
        };
        self.current.install(next, guard);
        true
    }
    /// Completes a matching read after the observed rows are installed.
    pub fn finish(&self, load: &Load) -> bool {
        self.end(load, Status::Ready)
    }
    /// Fails just the requested direction, retaining the rows.
    pub fn fail(&self, load: &Load) -> bool {
        self.end(load, Status::Failed)
    }
    fn end(&self, load: &Load, status: Status) -> bool {
        let mut requests = self.lock();
        if self.current.closed() {
            return false;
        }
        let current = self.state().value();
        let mut next = current.with_status(current.status);
        if let Some(edge) = requests.consume_edge(load) {
            next.set(edge, status);
        } else if requests
            .refresh
            .as_ref()
            .is_some_and(|id| Arc::ptr_eq(id, &load.0))
        {
            requests.refresh = None;
            next.status = status;
        } else {
            return false;
        }
        self.current.install(next, requests);
        true
    }
    /// Installs a new query result, superseding outstanding loads.
    pub fn replace(&self, rows: Vec<T>, before: bool, after: bool) -> bool {
        self.install(rows, before, after, Status::Ready)
    }
    /// Installs a new observation with an explicit refresh status.
    pub fn install(
        &self,
        rows: impl Into<Rows<T>>,
        before: bool,
        after: bool,
        status: Status,
    ) -> bool {
        self.publish(None, rows.into(), before, after, status)
    }
    fn publish(
        &self,
        load: Option<&Load>,
        rows: Rows<T>,
        before: bool,
        after: bool,
        status: Status,
    ) -> bool {
        let mut requests = self.lock();
        if self.current.closed()
            || load.is_some_and(|l| {
                requests
                    .refresh
                    .as_ref()
                    .is_none_or(|id| !Arc::ptr_eq(id, &l.0))
            })
        {
            return false;
        }
        *requests = Requests::default();
        self.current.install(
            PagingState {
                route: self.state().value().route.clone(),
                rows: Arc::new(rows),
                before,
                after,
                status,
                ..PagingState::default()
            },
            requests,
        );
        true
    }
}
