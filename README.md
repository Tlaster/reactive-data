# Reactive Data

Observable state, caching, bidirectional paging, and shared reads for Rust.

A log viewer can load history while new entries arrive. Two windows can read
the same list at different speeds. Each keeps its own snapshot, and switching
queries invalidates outstanding loads. Your application schedules I/O and
chooses how to render the results.

The crate uses only the Rust standard library. It requires Rust 1.100 or later.

```sh
cargo add reactive-data
```

[API documentation](https://docs.rs/reactive-data) · [Source](https://github.com/Tlaster/reactive-data) · [Crates.io](https://crates.io/crates/reactive-data)

## Observe the latest state

Keep the `MutableStateFlow` with the writer. Pass a read-only `StateFlow` to
each consumer. A subscription first reads the current value, then compares
each new value with the last one that reader received.

```rust
use reactive_data::MutableStateFlow;

let progress = MutableStateFlow::new(0);
let mut fast = progress.as_state_flow().subscribe();
let mut slow = progress.as_state_flow().subscribe();
assert_eq!(*fast.try_next().expect("initial"), 0);
assert_eq!(*slow.try_next().expect("initial"), 0);

progress.set(1);
assert_eq!(*fast.try_next().expect("next"), 1);
progress.set(0);
assert_eq!(*fast.try_next().expect("reset"), 0);
assert!(slow.try_next().is_none());
```

- Use `next().await` for an async reader or `wait(timeout)` on a blocking thread.
- For a frame-driven UI, await `wait_for_change()` and call `try_next()` at
  draw time. Cancelling the pending wait leaves the value unread.
- `close()` and dropping the writer let readers drain the last unseen value.
  `finish(value)` replaces the current value and closes in one step.
  Readers retain any snapshots they already hold.
- Keep published data immutable through shared references. The crate shares
  snapshots through `Arc`. Interior mutability in your types can break
  equality-based change detection.

## Cache a single record

`CacheData` distinguishes an unloaded entry, a confirmed absence and a
present value. A failed refresh keeps the previous value available.

```rust
use reactive_data::{CacheData, Freshness, Value};

let cache = CacheData::new();
cache.restore(Some(42));
let earlier = cache.begin();
let latest = cache.begin();
assert!(!cache.complete(&earlier, Some(11)));
assert!(cache.fail(&latest));

let snapshot = cache.state().value();
assert_eq!(snapshot.freshness, Freshness::Stale);
assert!(matches!(&snapshot.data, Value::Present(n) if **n == 42));
```

## Load both ends of a list

`PagingItems` tracks refresh, prepend and append independently. Pass the
opaque `Load` from a request back when its result arrives. `update` preserves
in-flight work. `replace` starts a new result set and retires old requests.

```rust
use reactive_data::{Edge, PagingItems};

let entries = PagingItems::new();
entries.replace(vec![2, 3], true, true);
let previous = entries.state().value();
let older = entries.begin_edge(Edge::Prepend).expect("history");
let newer = entries.begin_edge(Edge::Append).expect("tail");

assert!(entries.extend(&newer, vec![4], false));
assert!(entries.extend(&older, vec![1], true));
let current = entries.state().value();
assert_eq!(current.item_count(), 4);
assert_eq!(current.peek(0), Some(&1));
assert_eq!(previous.peek(0), Some(&2));

let pending = entries.begin_edge(Edge::Prepend).expect("more history");
entries.replace(vec![90], false, false);
assert!(!entries.extend(&pending, vec![0], false));
```

`peek` reads a fixed snapshot without starting a load. Use `demand` to check
whether a visible index is near a loadable edge. The application owns cursors,
retries, and any permission checks in a `PagingReceiver`.

### Change the query within a display

For a bound list, call `reproject` with the verified new result when a group
expands or collapses within the same display and grant. It cancels the old
loads and replaces the interaction target even when the rows compare equal.
Use `shares_display` to compare already displayed cells and `shares_scope`
to check query identity. The receiver must still authorize each request
against the current page. Retire the old display when the grant changes.

Value subscribers skip equivalent results. Interactive readers can observe
the new target with `wait_for_replacement`. An unbound page shares neither
identity with any other page.

### Compare immutable batches

`Rows` shares unchanged data blocks. `key_edits` compares **unique stable
keys** across snapshots. Apply edits in reverse order. Check the contents
of retained rows separately when a value can change under the same key.

```rust
use reactive_data::Rows;

let old = Rows::from(vec![2, 3]);
let new = Rows::from(vec![1]).joined(&old).joined(&Rows::from(vec![4]));
let edits = new.key_edits(&old, |id| *id);
assert_eq!(edits, [(0..0, 0..1), (2..2, 3..4)]);
```

## Share an in-flight read

The first caller gets a `Producer`. Other callers joining the same key
while work is pending share the result. `Read::wait` blocks the calling
thread. Dropping the producer wakes waiters with `None`.

```rust
use reactive_data::SharedReads;

let requests = SharedReads::default();
let (first, producer) = requests.join("settings");
let (second, other) = requests.join("settings");
assert!(other.is_none());
producer.expect("first caller").finish(42);
assert_eq!(*first.wait().expect("first result"), 42);
assert_eq!(*second.wait().expect("second result"), 42);
```

## Deliver ordered notifications

Use a bounded queue for ordered invalidations. A full queue disconnects that
reader. After draining it, subscribe again and refresh from the source.

```rust
use reactive_data::Interests;
use std::sync::mpsc::TryRecvError;

let changes = Interests::default();
let reader = changes.listen(1);
changes.notify(&1);
changes.notify(&2);
assert_eq!(reader.try_recv(), Ok(1));
assert_eq!(reader.try_recv(), Err(TryRecvError::Disconnected));
```

## Development

Run `cargo test --locked` for the public API tests and these examples.
CI also checks formatting, Clippy, documentation, packaging and Miri.

### Publishing a release

Update the version in `Cargo.toml`, run `cargo check` to refresh `Cargo.lock`,
and commit both files to `main`. Choose one way to release the new version.

- Run [Release](https://github.com/Tlaster/reactive-data/actions/workflows/release.yml)
  on `main`. The default dry run checks authentication and packaging. Clear
  `dry_run` to publish and create the matching Git tag.
- Push a tag named `v<version>` at a commit on `main`. The version must match
  `Cargo.toml`. Pushing the tag starts a real release.

Both paths run the full CI suite first. The `crates-io` environment uses
[trusted publishing](https://crates.io/docs/trusted-publishing) to obtain a
short-lived token. After the upload succeeds, the workflow creates a GitHub
release with generated notes. If only that step fails, rerun the failed job.

## License

MIT
