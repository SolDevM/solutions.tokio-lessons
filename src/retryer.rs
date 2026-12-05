// Assignment 6: Async Retry with Exponential Backoff
//
// Objective: Write a generic, reusable async retry utility and test it with
// #[tokio::test].
//
// Requirements:
//
//  1. Implement a retry function with this signature (or similar):
//     async fn retry<F, Fut, T, E>(
//         f: F,
//         max_retries: u32,
//     ) -> Result<T, E>
//     where
//         F: Fn() -> Fut,
//         Fut: Future<Output = Result<T, E>>,
//         E: std::fmt::Display,
//  2. Behavior:
//     - Call f() up to max_retries + 1 times (1 initial attempt + N retries)
//     - If f() returns Ok, return immediately
//     - If f() returns Err, wait before retrying using exponential backoff:
//       base_delay * 2^attempt (e.g., 100ms, 200ms, 400ms, 800ms...)
//     - Add jitter: randomize each delay by ±25% to avoid thundering herd
//     - Log each retry: "Retry {attempt}/{max_retries}: {error}, waiting
//       {delay}ms"
//     - If all retries are exhausted, return the last error
//  3. Write tests using #[tokio::test]:
//     - Test 1: A function that always succeeds -> returns Ok on first try, no
//       retries
//     - Test 2: A function that fails twice then succeeds -> returns Ok after 2
//       retries
//     - Test 3: A function that always fails -> returns Err after exhausting
//       all retries
//     - Test 4: Verify the number of attempts matches expectations (use an
//       AtomicU32 counter)
//     - Bonus Test 5: Verify that the total elapsed time is roughly consistent
//       with exponential backoff (not instant, not linear)
//
// Hints:
//
//  - The Fn() -> Fut bound means the closure can be called multiple times
//    (unlike FnOnce)
//  - For tests that need mutable state across calls (fail N times then
//    succeed), use Arc<AtomicU32> as a call counter
//  - tokio::time::sleep(Duration::from_millis(delay)) for the backoff wait
//  - Jitter: delay * rand::random_range(0.75..=1.25) or similar
//  - tokio::time::pause() can be used in tests to make time-based tests instant
//    (advanced, optional)
//    - tokio::time::pause() requires the "test-util" feature flag.
//  - Keep the retry function in a module — this is a utility you'd actually
//    reuse
//
// Grading criteria:
//
//  - Generic over any async Fn() -> Future<Output = Result<T, E>>
//  - Exponential backoff with jitter implemented correctly
//  - All 4+ tests pass
//  - Tests actually verify behavior (not just "it compiles")
//  - Clean separation between the retry utility and the tests
//
// Why this matters: Every production system that talks to external services
// needs retry logic. Writing it as a generic utility teaches you async
// closures, higher-rank trait bounds, and async testing — all at once.

use retryer::retry;
use std::sync::atomic::Ordering::Relaxed;
use std::sync::{Arc, atomic::AtomicU32};

const BASE_DELAY_MS: u32 = 50;

mod retryer {
    use rand::random_range;
    use std::time::Duration;
    use tokio::time::sleep;

    fn calc_backoff(retry_count: u32) -> Duration {
        let jitter = random_range(75u32..=125u32);
        Duration::from_millis(((jitter * crate::BASE_DELAY_MS * (2_u32.pow(retry_count)))/100) as u64)
    }

    pub async fn retry<F, Fut, T, E>(f: F, max_retries: u32) -> Result<T, E>
    where
        F: Fn() -> Fut,
        Fut: Future<Output = Result<T, E>>,
        E: std::fmt::Display,
    {
        let mut retry_count = 0;
        loop {
            match f().await {
                Ok(result) => break Ok(result),
                Err(e) => {
                    retry_count += 1;
                    if retry_count > max_retries {
                        break Err(e);
                    }
                    let backoff_time = calc_backoff(retry_count);
                    println!("Retry {retry_count}/{max_retries}: {e}, backoff: {:?}", backoff_time);
                    sleep(backoff_time).await
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::retryer::retry;

    use std::sync::{
        Arc,
        atomic::{AtomicU32, Ordering::Relaxed},
    };
    use tokio::time::{ Duration, Instant };

    async fn test_function(
        c: &AtomicU32,
        expected: u32,
    ) -> Result<u32, u32> {
        let count = c.load(Relaxed);
        if count == expected {
            Ok(count)
        } else {
            c.fetch_add(1, Relaxed);
            Err(count)
        }
    }

    #[tokio::test]
    async fn succeed_first_try() {
        let count = Arc::new(AtomicU32::new(0));
        let result = retry(|| test_function(&count, 0), 10).await;
        assert_eq!(result, Ok(0));
    }

    #[tokio::test]
    async fn succeed_third_try() {
        let count = Arc::new(AtomicU32::new(0));
        let result = retry(|| test_function(&count, 2), 3).await;
        assert_eq!(result, Ok(2));
    }

    #[tokio::test]
    async fn fails() {
        let count = Arc::new(AtomicU32::new(0));
        let result = retry(|| test_function(&count, 3), 2).await;
        assert_eq!(result, Err(2));
    }

    #[tokio::test]
    async fn exponential_backoff() {
        let mut min_bound = Duration::ZERO;
        let mut max_bound = Duration::ZERO;
        for c in 1..=5 {
            let start = Instant::now();

            let count = Arc::new(AtomicU32::new(0));
            let result = retry(|| test_function(&count, c), 6).await;
            assert_eq!(result, Ok(c));

            let duration = start.elapsed();

            min_bound += Duration::from_millis(((75 * crate::BASE_DELAY_MS * (2_u32.pow(c)))/100) as u64);
            max_bound += Duration::from_millis(((125 * crate::BASE_DELAY_MS * (2_u32.pow(c)))/100) as u64);
            assert_eq!((duration > min_bound), true);
            assert_eq!((duration < max_bound), true);
        }
    }
}

async fn example(c: &AtomicU32, e: u32) -> Result<String, String> {
    let current = c.load(Relaxed);
    if current == e {
        Ok(format!("Count is {}!", current))
    } else {
        c.fetch_add(1, Relaxed);
        Err(format!("Count is {}!", current))
    }
}

#[tokio::main]
async fn main() {
    let count = Arc::new(AtomicU32::new(0));
    let result = retry(|| example(&count, 5), 10).await;
    println!("Example successful on sixth attempt -> {:?}", result);
}
