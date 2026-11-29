// Assignment 2: Rate-Limited Task Queue
//
// Objective: Process a batch of work items concurrently, but never exceed N
// tasks running at the same time.
//
// Requirements:
//
//  1. Define ~20 simulated work items (each sleeps for a random 100–500ms and
//     returns a result, e.g. format!("Task {id} completed"))
//  2. Process all items concurrently, but at most N tasks may run
//     simultaneously
//     - use a const MAX_CONCURRENT: usize = 5
//  3. Use tokio::sync::Semaphore to enforce the limit
//  4. For each task, print:
//     - When it starts (with its task ID)
//     - When it finishes (with its task ID and how long it took)
//  5. Print total elapsed time at the end
//  6. Bonus: When a task starts, also print how many tasks are currently
//     in-flight (hint: MAX_CONCURRENT - semaphore.available_permits())
//
// Why this matters: In Assignment 1 you fired off all requests at once. In real
// systems - API rate limits, database connection pools, file descriptor limits
// - you need bounded concurrency. Semaphore is the standard async primitive for
// this.
//
// Hints:
//
//  - Arc<Semaphore> to share across spawned tasks
//  - let permit = semaphore.acquire().await.unwrap() — the slot is held until
//    permit is dropped
//  - Add rand to your Cargo.toml for random sleep durations
//  - tokio::time::sleep for the simulated work
//
// Grading criteria:
//
//  - You can observe from the output that at most 5 tasks are running at once
//  - Semaphore is used correctly (acquire before work, release via drop after)
//  - Errors are handled, not unwrapped carelessly
//  - Clean, readable code
use rand::random_range;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::Semaphore;
use tokio::sync::mpsc;

const MAX_CONCURRENT: usize = 5;
const NUM_TASKS: usize = 20;
const MIN_SLEEP_MS: u64 = 100;
const MAX_SLEEP_MS: u64 = 500;

#[tokio::main]
async fn main() {
    let sem = Arc::new(Semaphore::new(MAX_CONCURRENT));
    let (tx, mut rx) = mpsc::channel::<usize>(NUM_TASKS);
    println!("Available permits at start: {}", sem.available_permits());

    let start = Instant::now();
    for id in 0..NUM_TASKS {
        let task_tx = tx.clone();
        let task_sem = sem.clone();
        tokio::spawn(async move {
            match task_sem.acquire().await {
                Ok(permit) => {
                    let in_flight = MAX_CONCURRENT - task_sem.available_permits();
                    println!("Task {id}: in_flight: {in_flight}");
                    work_item(id, task_tx).await;
                    drop(permit);
                },
                Err(e) => {
                    println!("Failed to spawn task {id}, err: {e}");
                }
            }
        });
    }

    drop(tx);
    while let Some(completed_id) = rx.recv().await {
        let in_flight = MAX_CONCURRENT - sem.available_permits();
        println!("Task {completed_id} completed, in_flight: {in_flight}");
    }
    println!("Total time taken: {:?}", start.elapsed());
}

async fn work_item(id: usize, tx_chan: mpsc::Sender<usize>) {
    let sleep_for = Duration::from_millis(random_range(MIN_SLEEP_MS..MAX_SLEEP_MS));
    let start = Instant::now();
    tokio::time::sleep(sleep_for).await;
    println!("Task {id} completed after {:?}", start.elapsed());
    if let Err(e) = tx_chan.send(id).await {
        println!("Task {id}: failed to report completion to dispatcher, err: {e}");
    };
}
