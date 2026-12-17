//! Public subscription and cache contracts.
use reactive_data::{CacheData, Freshness, MutableStateFlow, Value};
use std::{sync::Arc, time::Duration};

#[test]
fn initial_read_conflation_and_cancellation_are_independent() {
    let observable = MutableStateFlow::new(1);
    let mut slow = observable.as_state_flow().subscribe();
    assert!(slow.has_changed());
    let mut fast = observable.as_state_flow().subscribe();
    assert_eq!(*fast.try_next().expect("initial"), 1);
    assert!(!observable.set(1));
    assert!(fast.try_next().is_none());
    assert!(observable.set(2));
    assert_eq!(*fast.try_next().expect("changed"), 2);
    observable.set(3);
    assert_eq!(*slow.try_next().expect("latest"), 3);
    observable.set(1);
    assert!(slow.has_changed());
    observable.set(3);
    assert!(!slow.has_changed());
    slow.cancel();
    observable.set(4);
    assert!(!slow.has_changed());
    assert_eq!(
        slow.wait(Duration::ZERO),
        Err(std::sync::mpsc::RecvTimeoutError::Disconnected)
    );
    assert_eq!(*fast.wait(Duration::ZERO).expect("independent"), 4);
}

#[test]
fn absent_stale_failed_and_revoked_are_distinct() {
    let cache = CacheData::<u64>::new();
    assert_eq!(cache.state().value().data, Value::Unloaded);
    let old = cache.begin();
    let latest = cache.begin();
    assert!(!cache.complete(&old, Some(3)));
    assert!(cache.complete(&latest, None));
    assert_eq!(cache.state().value().data, Value::Absent);
    assert!(cache.complete(&cache.begin(), Some(8)));
    assert!(cache.fail(&cache.begin()));
    let state = cache.state().value();
    assert_eq!(state.data, Value::Present(Arc::new(8)));
    assert!(state.failed);
    assert_eq!(state.freshness, Freshness::Stale);
    let old = cache.begin();
    cache.clear();
    assert!(!cache.complete(&old, Some(4)));
    assert_eq!(cache.state().value().data, Value::Unloaded);
}

#[test]
fn a_concurrent_publisher_cannot_lose_the_latest_value_at_subscription() {
    let feed = Arc::new(MutableStateFlow::new(0));
    let sender = Arc::clone(&feed);
    let owner = std::thread::spawn(move || {
        for i in 1..=8 {
            sender.set(i);
        }
    });
    let mut cursor = feed.as_state_flow().subscribe();
    owner.join().expect("publisher");
    assert_eq!(*cursor.wait(Duration::MAX).expect("current"), 8);
}

#[test]
fn idle_readers_unregister_on_cancel_or_drop_without_waiting_for_a_write() {
    let readers = reactive_data::Interests::default();
    let value = MutableStateFlow::new(1);
    let mut first = value
        .as_state_flow()
        .clone()
        .track(readers.register(1))
        .subscribe();
    let second = value
        .as_state_flow()
        .clone()
        .track(readers.register(2))
        .subscribe();
    first.cancel();
    first.cancel();
    assert_eq!(*readers.active()[0], 2);
    assert!(first.try_next().is_none());
    drop(second);
    assert_eq!(readers.active().len(), 0);
}

#[test]
fn bounded_notifications_retire_even_when_the_producer_is_idle() {
    let channels = reactive_data::Interests::default();
    let slow = channels.listen(1);
    let next = channels.listen(2);
    channels.notify(&1);
    channels.notify(&2);
    assert_eq!(channels.active().len(), 1);
    assert_eq!(slow.try_recv(), Ok(1));
    assert_eq!(
        slow.try_recv(),
        Err(std::sync::mpsc::TryRecvError::Disconnected)
    );
    drop(next);
    assert_eq!(channels.active().len(), 0);
}

#[test]
fn a_round_trip_is_invisible_only_to_the_reader_that_skipped_it() {
    let source = MutableStateFlow::new("A");
    let mut fast = source.as_state_flow().subscribe();
    let mut slow = source.as_state_flow().subscribe();
    assert_eq!(*fast.try_next().expect("initial"), "A");
    assert_eq!(*slow.try_next().expect("initial"), "A");
    source.set("B");
    assert_eq!(*fast.try_next().expect("intermediate"), "B");
    source.set("A");
    assert!(slow.try_next().is_none());
    assert_eq!(*fast.try_next().expect("return"), "A");
    source.set("C");
    assert_eq!(*slow.try_next().expect("next"), "C");
}

#[test]
fn closing_the_writer_drains_the_last_unseen_value_and_ends_idle_waits() {
    use std::sync::mpsc::RecvTimeoutError::{Disconnected, Timeout};
    let source = MutableStateFlow::new(0);
    let state = source.as_state_flow();
    let mut reader = state.subscribe();
    assert_eq!(*reader.wait(Duration::ZERO).expect("initial"), 0);
    assert_eq!(reader.wait(Duration::ZERO), Err(Timeout));
    source.set(4);
    assert_eq!(*state.value(), 4);
    source.close();
    source.close();
    assert!(!source.set(7));
    assert_eq!(*reader.wait(Duration::ZERO).expect("final"), 4);
    assert_eq!(reader.wait(Duration::ZERO), Err(Disconnected));
}

#[test]
fn cancelled_wait_does_not_consume_and_an_idle_close_wakes_the_next_wait() {
    use std::{
        pin::pin,
        sync::atomic::{AtomicUsize, Ordering},
        task::{Context, Poll, Wake, Waker},
    };
    struct Counter(AtomicUsize);
    impl Wake for Counter {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }
    let count = Arc::new(Counter(AtomicUsize::new(0)));
    let waker = Waker::from(Arc::clone(&count));
    let mut cx = Context::from_waker(&waker);
    let source = MutableStateFlow::new(1);
    let mut sub = source.as_state_flow().subscribe();
    assert_eq!(
        pin!(sub.next()).as_mut().poll(&mut cx),
        Poll::Ready(Some(Arc::new(1)))
    );
    let mut cancelled = Box::pin(sub.next());
    assert!(cancelled.as_mut().poll(&mut cx).is_pending());
    drop(cancelled);
    source.set(2);
    assert_eq!(count.0.load(Ordering::Relaxed), 0);
    assert_eq!(*sub.try_next().expect("unconsumed"), 2);
    let mut pending = pin!(sub.next());
    assert!(pending.as_mut().poll(&mut cx).is_pending());
    drop(source);
    assert_eq!(count.0.load(Ordering::Relaxed), 1);
    assert_eq!(pending.as_mut().poll(&mut cx), Poll::Ready(None));
}

#[test]
fn a_query_stays_registered_until_its_last_independent_reader_leaves() {
    let readers = reactive_data::Interests::default();
    let source = MutableStateFlow::new(1);
    let state = source.as_state_flow().clone().track(readers.register(5));
    let mut a = state.subscribe();
    let mut b = state.subscribe();
    drop(state);
    a.cancel();
    assert_eq!(readers.active().len(), 1);
    source.set(3);
    assert_eq!(*b.try_next().expect("second window"), 3);
    b.cancel();
    assert_eq!(readers.active().len(), 0);
}

#[test]
fn a_wake_does_not_consume_the_value_before_the_consumer_is_ready() {
    use std::{
        pin::pin,
        task::{Context, Poll, Waker},
    };
    let mut cx = Context::from_waker(Waker::noop());
    let source = MutableStateFlow::new("A");
    let mut reader = source.as_state_flow().subscribe();
    reader.try_next().expect("initial");
    let mut wake = Box::pin(reader.wait_for_change());
    assert!(wake.as_mut().poll(&mut cx).is_pending());
    source.set("B");
    assert_eq!(wake.as_mut().poll(&mut cx), Poll::Ready(true));
    drop(wake);
    source.set("A");
    assert!(reader.try_next().is_none());
    source.set("C");
    source.set("D");
    assert_eq!(*reader.try_next().expect("latest frame"), "D");
    source.close();
    assert_eq!(
        pin!(reader.wait_for_change()).as_mut().poll(&mut cx),
        Poll::Ready(false)
    );
}

#[test]
fn a_waker_can_replace_the_same_cache_after_the_load_is_retired() {
    use std::{
        pin::pin,
        sync::atomic::{AtomicBool, Ordering},
        task::{Context, Poll, Wake, Waker},
    };
    struct Update {
        cache: Arc<CacheData<u32>>,
        sent: AtomicBool,
    }
    impl Wake for Update {
        fn wake(self: Arc<Self>) {
            if !self.sent.swap(true, Ordering::Relaxed) {
                self.cache.replace(Some(9));
            }
        }
    }
    let cache = Arc::new(CacheData::new());
    let load = cache.begin();
    let mut sub = cache.state().subscribe();
    assert!(sub.try_next().expect("first read").loading);
    let waker = Waker::from(Arc::new(Update {
        cache: Arc::clone(&cache),
        sent: AtomicBool::new(false),
    }));
    let mut cx = Context::from_waker(&waker);
    let mut next = pin!(sub.next());
    assert!(next.as_mut().poll(&mut cx).is_pending());
    assert!(cache.complete(&load, Some(7)));
    let Poll::Ready(Some(latest)) = next.as_mut().poll(&mut cx) else {
        panic!("missed the update")
    };
    assert_eq!(latest.data, Value::Present(Arc::new(9)));
    let pending = cache.begin();
    cache.close();
    assert!(!cache.complete(&pending, Some(10)));
    assert_eq!(cache.state().value().data, Value::Unloaded);
    assert_eq!(latest.data, Value::Present(Arc::new(9)));
}

#[test]
fn a_shared_wakeup_covers_queued_changes_overflow_and_idle_disconnect() {
    use std::sync::mpsc::{TryRecvError, sync_channel};
    let a = reactive_data::Interests::default();
    let b = reactive_data::Interests::default();
    let mut one = a.listen(2);
    let mut two = b.listen(1);
    let (wake, wait) = sync_channel(1);
    a.notify(&1);
    one.wake_on(wake.clone());
    two.wake_on(wake);
    assert_eq!(wait.try_recv(), Ok(()));
    assert_eq!(one.try_recv(), Ok(1));
    b.notify(&2);
    assert_eq!(wait.try_recv(), Ok(()));
    b.notify(&3);
    assert_eq!(wait.try_recv(), Ok(()));
    assert_eq!(two.try_recv(), Ok(2));
    assert_eq!(two.try_recv(), Err(TryRecvError::Disconnected));
    drop(a);
    assert_eq!(wait.try_recv(), Ok(()));
    assert_eq!(one.try_recv(), Err(TryRecvError::Disconnected));
}

#[test]
fn shared_worker_signals_are_bounded_and_detach_independently() {
    use std::sync::mpsc;
    let (wake, events) = mpsc::sync_channel(1);
    let first = MutableStateFlow::new(0);
    let second = MutableStateFlow::new(1);
    let interest = first.as_state_flow().wake_on(wake.clone());
    let _other = second.as_state_flow().wake_on(wake);
    events.try_recv().expect("registration");
    first.set(1);
    first.set(2);
    events.try_recv().expect("latest");
    assert_eq!(events.try_recv(), Err(mpsc::TryRecvError::Empty));
    drop(interest);
    first.set(3);
    assert_eq!(events.try_recv(), Err(mpsc::TryRecvError::Empty));
    second.close();
    events.try_recv().expect("close");
}

#[test]
fn reference_wait_survives_value_conflation_and_ends_on_close() {
    use std::{
        pin::pin,
        task::{Context, Poll, Waker},
    };
    let writer = MutableStateFlow::new(2);
    let flow = writer.as_state_flow();
    let first = flow.value();
    let cx = &mut Context::from_waker(Waker::noop());
    let mut changed = pin!(flow.wait_for_replacement(&first));
    assert!(changed.as_mut().poll(cx).is_pending());
    writer.set(3);
    writer.set(2);
    assert_eq!(changed.as_mut().poll(cx), Poll::Ready(true));
    let latest = flow.value();
    let mut ordinary = flow.subscribe();
    assert_eq!(ordinary.try_next().as_ref(), Some(&latest));
    let mut renewal = pin!(flow.wait_for_replacement(&latest));
    assert!(renewal.as_mut().poll(cx).is_pending());
    writer.renew_target();
    assert_eq!(renewal.as_mut().poll(cx), Poll::Ready(true));
    assert!(ordinary.try_next().is_none());
    let supplied = Arc::new(2);
    writer.retarget(|_| Arc::clone(&supplied));
    let final_target = flow.value();
    assert!(Arc::ptr_eq(&supplied, &final_target));
    assert!(ordinary.try_next().is_none());
    writer.retarget(|_| {
        writer.set(3);
        Arc::new(4)
    });
    assert_eq!(*flow.value(), 3);
    let final_target = flow.value();
    let mut done = pin!(flow.wait_for_replacement(&final_target));
    assert!(done.as_mut().poll(cx).is_pending());
    writer.close();
    assert_eq!(done.as_mut().poll(cx), Poll::Ready(false));
}
