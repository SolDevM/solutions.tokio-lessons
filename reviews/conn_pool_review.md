# Review: `src/conn_pool.rs` — Connection Pool (Assignment 7)

**Verdict:** Correct and safe for the assignment — compiles clean, all 3 tests pass, and the
semaphore/mutex/guard core is sound. A handful of grading-rule deviations and one
design/performance concern (deferred return via `tokio::spawn` in `Drop`) are worth fixing.

**Tooling results**

| Check | Result |
|---|---|
| `cargo check --bin conn_pool` | ✅ clean (0 warnings) |
| `cargo test --bin conn_pool` | ✅ 3/3 pass, but **5.00s** wall time (see finding 7) |
| `cargo clippy --bin conn_pool` | ⚠️ 1 warning (`needless_borrow`, line 160) |

---

## Grading-rule compliance

| Requirement | Status | Notes |
|---|---|---|
| `Connection` with `id: u32` + async `query` | ⚠️ mostly | `id` is private (line 83), not `pub`. Works because tests are a child module, but see finding 4. |
| `fn new(size: u32) -> Pool` (sync) | ❌ deviation | `new` is `async fn new(poolsz: usize)` (line 104). See finding 1. |
| `async fn get(&self) -> PoolGuard` | ✅ | Correct signature; uses an owned semaphore permit. |
| Guard returns connection on drop | ✅ | Via `Drop` + `tokio::spawn`. |
| Guard implements `Deref` | ✅ | `Deref<Target = Connection>` (line 156). |
| Uses `tokio::sync::Mutex` + `Semaphore` | ✅ | Both used correctly. |
| `main` demo: pool of 3, 10 tasks, show ≤3 concurrent | ✅ | Tracks `max_active_queries` (line 212). |
| Tests: capacity, blocking, reuse | ✅ | All present and correct (line 216–284). |
| No deadlocks, no panics | ✅ (with notes) | No deadlocks; `unwrap`s are justified by invariants (finding 3), but `Deref` has a latent `expect` panic. |

---

## Correctness findings

### 1. `new` is `async` and takes `usize` — violates the required interface
`src/conn_pool.rs:104`

```rust
async fn new(poolsz: usize) -> ConnectionPool
```

The spec is explicit: `fn new(size: u32) -> Pool` — a **synchronous** constructor taking `u32`.
The comment even calls out that `new` only needs to be async *if the connections were real DB
connections*; these are simulated (`Connection::new` is infallible and synchronous).

The `async` buys nothing: it forces every caller to `.await`, and it wraps the unshared list in a
`tokio::Mutex::lock` (lines 106–111) that is unnecessary because nothing else can observe the pool
before it is returned. This is both an interface mismatch (grading) and a small idiom/perf issue.

**Fix — make it synchronous:**

```rust
fn new(size: u32) -> ConnectionPool {
    let mut conns = VecDeque::with_capacity(size as usize);
    for i in 0..size {
        conns.push_back(Connection::new(i));
    }
    ConnectionPool {
        connections: Arc::new(Mutex::new(conns)),
        wait_obj: Arc::new(Semaphore::new(size as usize)),
    }
}
```

Then `main` and tests drop the `.await` on `new`. (If you keep the `tokio::Mutex`, you can still
build the `VecDeque` synchronously and pass it to `Mutex::new` — no lock needed.)

### 2. Returning connections via `tokio::spawn` in `Drop` is correct-but-deferred
`src/conn_pool.rs:125–132`

```rust
fn release_conn(&self, conn: Connection, permit: OwnedSemaphorePermit) {
    let pool = self.connections.clone();
    tokio::spawn(async move {
        let mut pool_locked = pool.lock().await;
        pool_locked.push_back(conn);
        drop(permit);
    });
}
```

Two things to note:

- **Ordering is correct.** The connection is `push_back`-ed *before* `drop(permit)`, which
  preserves the invariant `queue_len == available_permits`. This is exactly why the
  `pop_front().unwrap()` in `get()` (line 121) is safe: a waiter woken by the permit always finds
  a connection. Do not "fix" this by releasing the permit first — that would introduce a race.
- **The return is deferred by one task-scheduling hop.** The guard's `drop` is synchronous and can't
  await, so the author hands the work to a spawned task (one of the two options the hints suggest).
  Consequences:
  - A waiter is not woken until the spawned task is polled, adding latency to every checkout.
  - If the runtime is dropped while `release_conn` tasks are pending, those connections and permits
    are dropped **without ever being returned**. In `main` this is harmless (the program is ending),
    but it is a real hazard if this pool were embedded in a long-lived service or a test runtime that
    shuts down early.

**Preferred fix** (also suggested by the hint): use a non-async mutex for the connection list so
`Drop` can return the connection synchronously and drop the permit inline — no spawn, no latency, no
shutdown loss:

```rust
use std::sync::Mutex; // or parking_lot::Mutex

struct ConnectionPool {
    connections: Arc<std::sync::Mutex<VecDeque<Connection>>>,
    wait_obj: Arc<Semaphore>,
}

impl Drop for PoolGuard<'_> {
    fn drop(&mut self) {
        let conn = self.connection.take().unwrap();
        let permit = self.permit.take().unwrap();
        self.pool.connections.lock().unwrap().push_back(conn);
        drop(permit); // permit released synchronously, wakes a waiter immediately
    }
}
```

The connection list is held only for a push/pop under a non-async lock, so a `std::sync::Mutex` is
fine and idiomatic here; `tokio::Mutex` is only needed when the critical section contains an `.await`.

### 3. `unwrap()`/`expect()` panics are justified — but note the one latent panic
`src/conn_pool.rs:119–121, 160`

- `acquire_owned().await.unwrap()` — `Semaphore` is never closed, so this can only error if someone
  calls `close()` (nobody does). Safe.
- `pop_front().unwrap()` — safe by the invariant described in finding 2.
- `self.connection.take().unwrap()` in `Drop` — always `Some`; the only code that `take`s it is
  `Drop` itself. Safe.

The remaining `expect("Connection taken")` in `Deref` (line 160) is a *defensive* panic that can't be
hit in normal flow, but it's the only line that could panic in a way the grading rule ("no panics")
might frown at. If you want to be strict, `Deref` could return `self.connection.as_ref().unwrap()` —
but since the guard always holds a `Some` until `Drop` runs (and `Deref` can't run during `Drop`), this
is cosmetic.

---

## Idiomatic Rust findings

### 4. `id` should be `pub`
`src/conn_pool.rs:83` — `struct Connection { id: u32 }`. The spec says "Has an `id: u32` field". For a
binary where callers are `main` and a child test module this compiles, but the field is not part of any
public API. Making it `pub id: u32` matches the spec and lets external code read which connection it
got (the demo is meant to "print which connection each task got").

### 5. Clippy: `needless_borrow`
`src/conn_pool.rs:160`

```rust
&self.connection.as_ref().expect("Connection taken")
// ^ remove the &
```

`as_ref()` already returns `&Connection`, so the explicit `&` is redundant. Drop it to clear the
warning.

### 6. Use `AtomicUsize::fetch_max` instead of the CAS loop
`src/conn_pool.rs:180–188` — the compare-exchange loop is correct, but verbose:

```rust
counter_max.fetch_max(val, Ordering::Relaxed);
```

replaces the whole `while`/`compare_exchange` block (stable since Rust 1.45). Also note
`counter.fetch_add(1, Ordering::Relaxed)` returns the *old* value; you could capture that and add 1
instead of doing a second `load` (line 180), but for a demo the extra load is fine.

### 7. `db_query` takes `ConnectionPool` by value
`src/conn_pool.rs:172–176` — `task_pool: ConnectionPool` moves the already-cloned handle. Taking
`&ConnectionPool` (and passing `pool.clone()` only if you need ownership) is slightly clearer, but this
is a style nit since `ConnectionPool` is just two `Arc`s.

### 8. Cosmetic nits
- `src/conn_pool.rs:78` — `use tokio::time::{sleep};` — single-item braces are unnecessary: `use tokio::time::sleep;`.
- `src/conn_pool.rs:104` — `poolsz` is an unusual spelling; prefer `size`.
- The struct is named `ConnectionPool` where the spec says `Pool` — harmless, but the name mismatch
  shows up in the test import (`use crate::ConnectionPool`).

---

## Performance findings

### 9. The "blocks when exhausted" test costs 5 seconds
`src/conn_pool.rs:237–259` — the test proves "blocks" by wrapping `get()` in a `timeout(Duration::from_secs(5))`
and asserting it elapses. That is correct (a premature `Ok` would fail `expect_err`), but it burns the
full 5s every run — the whole suite takes **5.00s** because of this one test. A 200–500ms timeout is
plenty for a semaphore that should block indefinitely, and keeps CI snappy.

### 10. (Tied to finding 2) Per-checkout task spawn
Each guard drop allocates and schedules a `tokio::spawn` task. Under load (10 tasks here, thousands in a
real pool) that is measurable overhead. The synchronous-return variant in finding 2 removes it entirely.

---

## What's done well

- **Correct semaphore + owned-permit choice.** `acquire_owned` (not `acquire`) is exactly right: the
  `OwnedSemaphorePermit` is `Send` and can live inside the guard and be moved across task boundaries.
- **Guard pattern is clean.** `Option<Connection>` + `Option<OwnedSemaphorePermit>` with `take()` in
  `Drop` is the canonical way to move values out of a guard.
- **No deadlocks.** Only one mutex, held only for a push/pop, never across an `.await` in a way that
  inverts lock order.
- **Correct push-before-permit ordering** in release, which makes the `pop_front().unwrap()` genuinely
  safe (see finding 2).
- **Tests cover all three required behaviors** (capacity without blocking, blocking when exhausted,
  reuse), and the reuse test is robust to scheduling order because it only asserts "some id appears
  more than once".

## Suggested priority

1. Make `new` synchronous with `u32`/`size` (finding 1) — grading-rule match.
2. Switch the connection list to a non-async mutex and return synchronously in `Drop` (finding 2) —
   removes the spawn, the latency, and the shutdown-loss hazard.
3. `pub id` (finding 4) and the clippy fix (finding 5) — trivial.
4. Shorten the blocking-test timeout (finding 9) — faster suite.
5. `fetch_max` and cosmetic nits (findings 6–8) — polish.
