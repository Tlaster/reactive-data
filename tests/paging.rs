//! Loaded lists and shared reads.
use reactive_data::{PagingItems, SharedReads};

#[test]
fn only_the_current_window_can_publish_and_a_failed_refresh_retains_rows() {
    let state = PagingItems::new();
    let first = state.begin();
    let latest = state.begin();
    assert!(!state.complete(&first, vec![1], false, false));
    assert!(state.complete(&latest, vec![1, 2], false, true));
    let before = state.state().value();
    state.replace(vec![1, 2, 3], false, false);
    state.replace(vec![1, 5, 3], true, false);
    assert_eq!(before.rows().iter().copied().collect::<Vec<_>>(), [1, 2]);
    assert_eq!(before.peek(2), None);
    assert!(state.replace(vec![1, 2, 3, 4], true, false));
    assert_eq!(state.state().value().item_count(), 4);
    state.replace(vec![1, 5, 3], true, false);
    assert_eq!(
        state
            .state()
            .value()
            .rows()
            .iter()
            .copied()
            .collect::<Vec<_>>(),
        [1, 5, 3]
    );
    let request = state.begin();
    state.fail(&request);
    assert_eq!(state.state().value().status, reactive_data::Status::Failed);
    assert_eq!(
        state
            .state()
            .value()
            .rows()
            .iter()
            .copied()
            .collect::<Vec<_>>(),
        [1, 5, 3]
    );
}

#[test]
fn cancellation_releases_only_one_interest_and_never_reuses_a_finished_read() {
    let pool = SharedReads::<u64, u32>::default();
    let (one, owner) = pool.join(7);
    let owner = owner.expect("leader");
    let (two, other) = pool.join(7);
    assert!(other.is_none());
    drop(one);
    assert!(!owner.cancelled());
    owner.finish(42);
    assert_eq!(*two.wait().expect("result"), 42);
    let (third, owner) = pool.join(7);
    drop(third);
    assert!(owner.expect("fresh").cancelled());
}

#[test]
fn replaced_load_and_skipped_page_do_not_republish_equal_states() {
    let items = PagingItems::new();
    items.replace(vec!["A"], false, false);
    let mut reader = items.state().subscribe();
    let held = reader.try_next().expect("initial");
    items.replace(vec!["B"], false, false);
    items.replace(vec!["A"], false, false);
    assert!(reader.try_next().is_none());
    let old = items.begin();
    reader.try_next().expect("loading");
    let last = items.begin();
    assert!(reader.try_next().is_none());
    assert!(!items.complete(&old, vec!["old"], false, false));
    assert!(items.complete(&last, vec!["C"], false, false));
    assert_eq!(
        reader
            .try_next()
            .expect("latest")
            .rows()
            .iter()
            .copied()
            .collect::<Vec<_>>(),
        ["C"]
    );
    assert_eq!(held.rows().iter().copied().collect::<Vec<_>>(), ["A"]);
}

#[test]
fn coverage_and_boundaries_are_observable_even_without_a_row_change() {
    use reactive_data::Status;
    let items = PagingItems::<u8>::new();
    let mut reader = items.state().subscribe();
    assert_eq!(
        reader.try_next().expect("no coverage").status,
        Status::Unloaded
    );
    assert!(items.replace(Vec::new(), false, false));
    assert_eq!(reader.try_next().expect("empty").status, Status::Ready);
    assert!(items.replace(vec![4], false, false));
    let rows = reader.try_next().expect("row");
    assert_eq!(rows.peek(0), Some(&4));
    assert!(items.replace(vec![4], false, true));
    let more = reader.try_next().expect("new boundary");
    assert!(more.after);
    let pending = items.begin();
    let loading = reader.try_next().expect("loading");
    assert!(std::ptr::eq(more.rows(), loading.rows()));
    items.close();
    assert!(!items.complete(&pending, vec![8], true, false));
    assert_eq!(
        reader.try_next().expect("withdrawn").status,
        Status::Unloaded
    );
    assert_eq!(
        reader.wait(std::time::Duration::ZERO),
        Err(std::sync::mpsc::RecvTimeoutError::Disconnected)
    );
    assert_eq!(rows.rows().iter().copied().collect::<Vec<_>>(), [4]);
}

#[test]
fn row_updates_preserve_the_pending_load_and_failure() {
    use reactive_data::Status;
    let page = PagingItems::new();
    assert!(page.replace(vec![1], false, false));
    let old = page.state().value();
    let retired = page.begin();
    let current = page.begin();
    assert!(page.update(vec![2], true, false));
    assert_eq!(old.rows().iter().copied().collect::<Vec<_>>(), [1]);
    assert_eq!(page.state().value().status, Status::Loading);
    assert!(!page.finish(&retired));

    assert!(page.finish(&current));
    assert_eq!(
        page.state()
            .value()
            .rows()
            .iter()
            .copied()
            .collect::<Vec<_>>(),
        [2]
    );
    assert_eq!(page.state().value().status, Status::Ready);
    assert!(!page.finish(&current));
    assert!(page.fail(&page.begin()));
    assert!(page.update(vec![3], false, true));
    assert_eq!(page.state().value().status, Status::Failed);
    page.close();
    assert!(!page.update(vec![4], false, false));
}
#[test]
fn both_directions_share_prior_rows_and_reject_stale_loads() {
    use reactive_data::{Edge, Status};
    let items = PagingItems::new();
    assert!(items.replace(vec![2, 3], true, true));
    let old = items.state().value();
    let left = items.begin_edge(Edge::Prepend).expect("before");
    assert!(items.begin_edge(Edge::Prepend).is_none());
    let right = items.begin_edge(Edge::Append).expect("after");
    assert!(items.extend(&right, vec![4, 5], false));
    assert!(!items.extend(&right, vec![6], true));
    assert_eq!(items.state().value().prepend, Status::Loading);
    assert!(items.extend(&left, vec![0, 1], true));
    let new = items.state().value();
    assert_eq!(
        new.rows().iter().copied().collect::<Vec<_>>(),
        [0, 1, 2, 3, 4, 5]
    );
    assert!(std::ptr::eq(
        &raw const old.rows()[0],
        &raw const new.rows()[2]
    ));
    assert_eq!(old.item_count(), 2);
    assert!(items.begin_edge(Edge::Append).is_none());
    let pending = items.begin_edge(Edge::Prepend).expect("older");
    assert!(items.fail(&pending));
    assert_eq!(items.state().value().prepend, Status::Failed);
    assert_eq!(items.state().value().item_count(), 6);
    let retry = items.begin_edge(Edge::Prepend).expect("retry");
    assert!(items.replace(vec![9], false, false));
    assert!(!items.extend(&retry, vec![1], false));
    assert_eq!(items.state().value().peek(0), Some(&9));
}

#[test]
fn changed_tail_keeps_history_and_two_readers_on_their_own_values() {
    use reactive_data::{Edge, Rows};
    let items = PagingItems::new();
    let mut a = items.state().subscribe();
    let mut b = items.state().subscribe();
    let history = Rows::from(vec![1, 2]);
    items.install(
        history.joined(&Rows::from(vec![3, 4])),
        true,
        true,
        reactive_data::Status::Ready,
    );
    let old = a.try_next().expect("old");
    assert_eq!(old.demand(1, 0), None);
    assert_eq!(old.demand(4, 1), None);
    assert_eq!(old.demand(0, 0), Some(Edge::Prepend));
    assert_eq!(old.demand(3, 0), Some(Edge::Append));
    let revised = old.rows().replacing(3, 5).expect("tail");
    assert!(revised.replacing(4, 6).is_none());
    assert_eq!(revised, Rows::from(vec![1, 2, 3, 5]));
    items.update(revised, true, true);
    let new = b.try_next().expect("latest");
    assert_eq!(old.peek(3), Some(&4));
    assert_eq!(new.peek(3), Some(&5));
    assert!(std::ptr::eq(
        &raw const new.rows()[0],
        &raw const old.rows()[0]
    ));
}

#[test]
fn structural_edits_survive_reblocking_and_skip_shared_payloads() {
    use reactive_data::Rows;
    let original = Rows::from((1..=10_240).collect::<Vec<usize>>());
    let both = Rows::from(vec![0])
        .joined(&original)
        .joined(&vec![10_241].into());
    let calls = std::cell::Cell::new(0);
    let edits = both.key_edits(&original, |k| {
        calls.set(calls.get() + 1);
        *k
    });
    assert_eq!(edits, [(0..0, 0..1), (10_240..10_240, 10_241..10_242)]);
    assert!(calls.get() < 20);
    let mut reordered = original.iter().copied().collect::<Vec<_>>();
    reordered.swap(500, 10_000);
    let moved = Rows::from(reordered);
    assert_eq!(
        moved.key_edits(&original, |v| *v),
        [(500..10_001, 500..10_001)]
    );
    let folded = Rows::from((1..=500).chain(10_001..=10_240).collect::<Vec<_>>());
    assert_eq!(
        folded.key_edits(&original, |v| *v),
        [(500..10_000, 500..500)]
    );
    assert_eq!(original.partition_point(|v| *v <= 8_000), 8_000);
    for (from, to) in [
        (vec![], vec![1, 2]),
        (vec![1], vec![]),
        (vec![1, 2, 3], vec![1, 3]),
        (vec![1, 2, 3], vec![1, 2, 3]),
        (vec![1, 2], vec![2, 1]),
        (vec![1, 2, 3], vec![3, 4]),
        (vec![1, 3], vec![1, 2, 3]),
        (vec![3], vec![1, 2, 3]),
        (vec![1, 2], vec![1, 2, 3]),
    ] {
        let old = Rows::from(from.clone());
        let new = Rows::from(to.iter().take(1).copied().collect::<Vec<_>>())
            .joined(&to.iter().skip(1).copied().collect::<Vec<_>>().into());
        let mut applied = from;
        for (removed, added) in new.key_edits(&old, |v| *v).into_iter().rev() {
            applied.splice(removed, to[added].iter().copied());
        }
        assert_eq!(applied, to);
    }
    let old = Rows::from(vec![(1, 0), (2, 0)]);
    let next = old.replacing(0, (1, 9)).expect("existing item");
    assert_eq!(next.key_edits(&old, |v| v.0), Vec::new());
    assert_eq!(old[0], (1, 0));
}

#[test]
fn a_reprojection_replaces_equivalent_targets_without_reviving_old_work() {
    use reactive_data::{Edge, PageIntent, PagingReceiver, PagingState, Status};
    use std::sync::Arc;

    struct Owner;
    impl PagingReceiver<u32> for Owner {
        fn dispatch(&self, _: &PagingState<u32>, intent: PageIntent) -> bool {
            matches!(intent, PageIntent::Read)
        }
    }
    let reader: Arc<dyn PagingReceiver<u32>> = Arc::new(Owner);
    let items = PagingItems::new();
    items.connect(Arc::downgrade(&reader));
    items.replace(vec![2], true, true);
    let mut values = items.state().subscribe();
    let initial = values.try_next().expect("first result");
    let left = items.begin_edge(Edge::Prepend).expect("left edge");
    let right = items.begin_edge(Edge::Append).expect("right edge");
    let refresh = items.begin();
    assert!(items.reproject(vec![2], true, true, Status::Ready));
    let equivalent = items.state().value();
    assert!(values.try_next().is_none());
    assert!(!initial.shares_scope(&equivalent));
    assert!(initial.shares_display(&equivalent));
    assert!(!items.extend(&left, vec![1], false));
    assert!(!items.fail(&right));
    assert!(!items.complete(&refresh, vec![0], false, false));
    assert!(equivalent.send(PageIntent::Read));

    items.update(vec![3], false, false);
    assert!(items.state().value().shares_scope(&equivalent));
    assert!(items.reproject(vec![2], true, true, Status::Ready));
    let restored = items.state().value();
    assert!(initial.shares_display(&restored));
    assert!(!initial.shares_scope(&restored));
    assert!(!equivalent.shares_scope(&restored));
    assert_eq!(initial.peek(0), Some(&2));

    let other = PagingItems::new();
    other.connect(Arc::downgrade(&reader));
    assert!(!other.state().value().shares_display(&restored));
    items.retire();
    assert!(!items.state().value().shares_display(&restored));
    items.close();
    assert!(!items.reproject(vec![4], false, false, Status::Ready));
    assert!(items.state().value().rows().is_empty());
}
