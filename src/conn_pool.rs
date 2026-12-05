// Assignment 7: Connection Pool
//
// Objective: Implement a simple async connection pool that manages a fixed set
// of reusable connections, with callers waiting when none are available.
//
// Scenario: You're building a database connection pool. Connections are
// expensive to create, so you want to reuse them. Multiple tasks need
// connections concurrently, but the pool has a fixed size.
//
// Requirements:
//
//  1. Define a Connection struct that simulates a database connection:
//     - Has an id: u32 field
//     - Has an async fn query(&self, sql: &str) -> String method that simulates
//       work (sleep 50-200ms, return a result string)
//  2. Implement a Pool struct with:
//     - fn new(size: u32) -> Pool — creates the pool with size
//       pre-created connections
//       * Note: If the connections were *real* database connections, new would
//         need to be async.
//     - async fn get(&self) -> PoolGuard — checks out a connection. If none are
//       available, waits until one is returned
//     - When the PoolGuard is dropped, the connection is automatically returned
//       to the pool
//  3. PoolGuard behavior:
//     - Wraps a connection and a reference back to the pool
//     - Implements Deref so you can call guard.query(...) directly
//     - On drop, returns the connection to the pool
//  4. Use these Tokio primitives:
//     - tokio::sync::Mutex to protect the pool's internal connection list
//     - tokio::sync::Semaphore to limit concurrent checkouts and wake waiters
//       (or Notify — your choice)
//  5. Write a main that demonstrates:
//     - Create a pool of size 3
//     - Spawn 10 tasks that each check out a connection, run a query, and return it
//     - Print which connection each task got and when
//     - Show that at most 3 tasks hold connections at any time
//  6. Write tests:
//     - Pool returns connections up to its capacity without blocking
//     - A task blocks when the pool is exhausted, and proceeds once a
//       connection is returned
//     - Connections are reused (same IDs appear multiple times)
//
// Hints:
//
//  - Semaphore is ideal here: initialize with size permits. get() acquires a
//    permit, pops a connection. PoolGuard::drop pushes the connection back and
//    releases the permit.
//  - For returning the connection on drop, PoolGuard needs an
//    Option<Connection> (so you can .take() it in Drop) and an Arc reference to
//    the pool internals.
//  - Drop is synchronous — you can't .await inside it. Use a non-async Mutex
//    (like std::sync::Mutex or parking_lot::Mutex) for the connection list, or
//    use tokio::spawn to return the connection asynchronously.
//  - Deref<Target = Connection> makes the guard ergonomic to use.
//
// Grading criteria:
//
//  - Pool correctly limits concurrent access to N connections
//  - Callers block (not error) when pool is exhausted
//  - Connections are returned and reused
//  - Guard pattern with Deref and Drop is implemented
//  - Tests verify the above behaviors
//  - No deadlocks, no panics
//
// Why this matters: Connection pools are everywhere — databases, HTTP clients,
// gRPC channels. Understanding the async primitives behind them (semaphore +
// mutex + guard pattern) is fundamental to building production Rust services.
//
// This is the toughest assignment yet — the Drop + async interaction is tricky.
// Take your time!

use std::sync::{Arc, atomic::AtomicUsize, atomic::Ordering};
use std::ops::Deref;
use std::collections::VecDeque;
use rand::random_range;
use std::time::Duration;
use tokio::time::{sleep};
use tokio::task::JoinSet;
use tokio::sync::{Semaphore, OwnedSemaphorePermit, Mutex};

struct Connection {
    id: u32
}

impl Connection {
    fn new(id: u32) -> Connection {
        Connection{id}
    }

    pub async fn query(&self, sql: &str) -> String {
        sleep(Duration::from_millis(random_range(50..200))).await;
        format!("{} Handled query: {sql}", self.id)
    }
}

#[derive(Clone)]
struct ConnectionPool {
    connections: Arc<Mutex<VecDeque<Connection>>>,
    wait_obj: Arc<Semaphore>,
}

impl ConnectionPool {
    async fn new(poolsz: usize) -> ConnectionPool {
        let pool = Arc::new(Mutex::new(VecDeque::new()));
        {
            let mut pool_locked = pool.lock().await;
            for i in 0..poolsz {
                pool_locked.push_back(Connection::new(i as u32));
            }
        }
        ConnectionPool{
            connections: pool,
            wait_obj: Arc::new(Semaphore::new(poolsz)),
        }
    }

    async fn get(&self) -> PoolGuard<'_> {
        let permit = self.wait_obj.clone().acquire_owned().await.unwrap();
        let mut pool = self.connections.lock().await;
        let conn = pool.pop_front().unwrap();
        PoolGuard::new(conn, self, permit)
    }

    // This method is called from PoolGuard::drop(), so it cannot be async.
    // As a workaround, it uses a thread to release the connection and semaphore
    // permit back to the pool.
    fn release_conn(&self, conn: Connection, permit: OwnedSemaphorePermit) {
        let pool = self.connections.clone();
        tokio::spawn(async move {
            let mut pool_locked = pool.lock().await;
            pool_locked.push_back(conn);
            drop(permit);
        });
    }
}


struct PoolGuard<'a> {
    connection: Option<Connection>,
    permit: Option<OwnedSemaphorePermit>,
    pool: &'a ConnectionPool,
}

impl<'a> PoolGuard<'a> {
    fn new(
        connection: Connection,
        pool: &'a ConnectionPool,
        permit: OwnedSemaphorePermit,
    ) -> Self {
        PoolGuard{
            connection: Some(connection),
            pool,
            permit: Some(permit),
        }
    }
}

impl<'a> Deref for PoolGuard<'a> {
    type Target = Connection;

    fn deref(&self) -> &Self::Target {
        self.connection.as_ref().expect("Connection taken")
    }
}

impl<'a> Drop for PoolGuard<'a> {
    fn drop(&mut self) {
        let conn = self.connection.take().unwrap();
        let permit = self.permit.take().unwrap();
        self.pool.release_conn(conn, permit);
    }
}

async fn db_query(
    task_pool: ConnectionPool,
    counter: Arc<AtomicUsize>,
    counter_max: Arc<AtomicUsize>,
) {
    let conn = task_pool.get().await;
    counter.fetch_add(1, Ordering::Relaxed);

    let val = counter.load(Ordering::Relaxed);
    let mut max_val = counter_max.load(Ordering::Relaxed);
    while val > max_val {
        match counter_max.compare_exchange(
            max_val, val, Ordering::Relaxed, Ordering::Relaxed) {
            Ok(_) => { break }
            Err(new_max) => { max_val = new_max; }
        }
    }

    let res = conn.query("test query").await;
    println!("query result: {res}, val: {val}");

    counter.fetch_sub(1, Ordering::Relaxed);
}

#[tokio::main]
async fn main() {
    let pool = ConnectionPool::new(3).await;
    let active_queries = Arc::new(AtomicUsize::new(0));
    let max_active_queries = Arc::new(AtomicUsize::new(0));
    let mut client_set = JoinSet::new();

    for _ in 0..10 {
        let task_pool = pool.clone();
        let counter = Arc::clone(&active_queries);
        let counter_max = Arc::clone(&max_active_queries);
        client_set.spawn(db_query(task_pool, counter, counter_max));
    }

    client_set.join_all().await;

    println!("max counter: {}", max_active_queries.load(Ordering::Relaxed));
}

#[cfg(test)]
mod test {
    use crate::{ /* Connection, PoolGuard, */ ConnectionPool };
    use std::time::Duration;
    use tokio::time::timeout;
    use std::collections::HashMap;

    #[tokio::test]
    async fn test_pool_serves_at_least_max_conns() {
        let timeout_res = timeout(
            Duration::from_secs(5),
            async {
                let pool = ConnectionPool::new(3).await;
                let _conn1 = pool.get().await;
                let _conn2 = pool.get().await;
                let _conn3 = pool.get().await;
            },
        ).await;
        timeout_res.expect("Acquiring a connection within limit must not time out");
    }

    #[tokio::test]
    async fn test_pool_blocks_excess_conn_request() {
        let pool = ConnectionPool::new(1).await;
        let conn1 = pool.get().await;

        let test_pool_1 = pool.clone();
        let timeout_res = timeout(
            Duration::from_secs(5),
            async {
                let _conn = test_pool_1.get().await;
            },
        ).await;
        timeout_res.expect_err("Getting conn from exhausted pool must time out");

        drop(conn1);

        let test_pool_2 = pool.clone();
        let timeout_res = timeout(
            Duration::from_secs(5),
            async {
                let _conn = test_pool_2.get().await;
            },
        ).await;
        timeout_res.expect("Getting conn from a replineshed pool must not time out");
    }

    #[tokio::test]
    async fn test_conns_are_reused() {
        let pool = ConnectionPool::new(3).await;
        let mut conn_id_counts = HashMap::<u32, u32>::new();
        for _ in 0..6 {
            let conn = pool.get().await;

            let conn_id = conn.id;
            match conn_id_counts.get_mut(&conn_id) {
                None => { conn_id_counts.insert(conn_id, 1); },
                Some(v) => { *v += 1; },
            }
        }

        let mut is_conn_reused = false;
        for (_k, v) in conn_id_counts.iter() {
            if *v > 1 {
                is_conn_reused = true;
            }
        }
        assert!(is_conn_reused, "At least one connection must be reused");
    }
}
