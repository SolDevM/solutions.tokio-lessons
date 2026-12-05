// Assignment 5: Producer-Consumer Pipeline
//
// Objective: Build a multi-stage async data pipeline where data flows through
// distinct stages connected by channels, with backpressure.
//
// Scenario: You're building a log processing pipeline:
//
//  1. Producer — generates raw log entries
//  2. Workers — parse and transform each log entry
//  3. Collector — aggregates and summarizes results
//
// Requirements:
//
//  1. Producer stage: Generate 100 simulated log entries (e.g.,
//     "2026-03-21T12:00:00 INFO User logged in", "2026-03-21T12:00:01 ERROR
//     Database timeout", etc.). Mix of INFO, WARN, and ERROR levels. Send them
//     into a bounded mpsc channel (capacity 10).
//  2. Worker stage: Spawn 3 worker tasks that read from the producer channel
//     concurrently. Each worker should:
//     - Parse the log level (INFO/WARN/ERROR) from the entry
//     - Simulate processing time with a short sleep (50–150ms)
//     - Send a processed result (a struct with level, message, worker_id) into
//       a second bounded mpsc channel
//  3. Collector stage: A single task that receives all processed results and
//     produces a final summary:
//     - Count of logs per level (INFO: X, WARN: Y, ERROR: Z)
//     - Which worker processed the most entries
//     - Total processing time
//  4. Use bounded channels (capacity 10) between each stage — this creates
//     natural backpressure (the producer slows down if workers are busy,
//     workers slow down if the collector is busy)
//  5. Print the final summary at the end
//
// Key concepts to practice:
//
//  - Multi-producer patterns (3 workers sending to 1 collector)
//  - Bounded channels for backpressure
//  - Clean shutdown via channel closure (drop all senders → receiver returns
//    None)
//  - Coordinating multiple pipeline stages
//
// Hints:
//
//  - The producer channel needs a multi-consumer pattern — but mpsc is
//    multi-producer, single-consumer. For sharing one receiver among 3 workers,
//    wrap it in Arc<Mutex<Receiver<T>>> or use an async-channel crate which
//    supports multi-consumer. Alternatively, the producer can round-robin
//    distribute to 3 separate channels.
//  - Drop all tx clones when done to signal downstream stages to shut down
//  - The collector can use a HashMap to aggregate counts
//
// Grading criteria:
//
//  - Three distinct pipeline stages, connected by channels
//  - Bounded channels providing backpressure
//  - Multiple workers processing concurrently
//  - Clean shutdown via channel closure (no cancellation tokens needed here)
//  - Correct final summary

use chrono::{DateTime, Local};
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{
    sync::Mutex,
    sync::mpsc::{Receiver, Sender, channel},
    task::{JoinHandle},
};

const LOG_ENTRIES: usize = 100;
const CHANNEL_CAPACITY: usize = 10;
const NUM_WORKERS: u8 = 3;

// Simulated event level
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
enum LogLevel {
    Info,
    Warn,
    Error,
}

// Simulated event
struct Event {
    level: LogLevel,
    timestamp: DateTime<Local>,
    event: String,
}

// Processed event
struct Job {
    _timestamp: DateTime<Local>,
    level: LogLevel,
    worker: u8,
    _message: String,
}

struct Producer {
    chan_tx: Option<Sender<Event>>,
    lvl_msg_counter: [u32; 3],
}

impl Producer {
    fn new() -> (Producer, Receiver<Event>) {
        let (tx, rx) = channel::<Event>(CHANNEL_CAPACITY);
        (
            Producer {
                chan_tx: Some(tx),
                lvl_msg_counter: [0u32; 3],
            },
            rx
        )
    }

    async fn run(&mut self) {
        match self.chan_tx.take() {
            None => { eprintln!("Producer is closed"); },
            Some(ev_chan) => {
                for i in 0..LOG_ENTRIES {
                    let ev = Producer::make_log_ev();
                    let lvl = ev.level;
                    if let Err(e) = ev_chan.send(ev).await {
                        eprintln!("Producer failed to send msg# {i}, err:{e}");
                        continue;
                    }
                    self.lvl_msg_counter[lvl as usize] += 1;
                }
                drop(ev_chan);
            }
        }
    }
    fn make_log_ev() -> Event {
        let level = match rand::random_range(0..=2) {
            0 => { LogLevel::Info },
            1 => { LogLevel::Warn},
            2 => { LogLevel::Error},
            _ => { LogLevel::Error}
        };
        Event {
            level,
            timestamp: Local::now(),
            event: String::from("message# {i}"),
        }
    }
}

struct Processor {
    in_chan: Arc<Mutex<Receiver<Event>>>,
    proc_chan: Option<Sender<Job>>,
}

impl Processor {
    fn new(input: Receiver<Event>) -> (Processor, Receiver<Job>) {
        let (tx, rx) = channel::<Job>(CHANNEL_CAPACITY);
        (
            Processor{
                in_chan: Arc::new(Mutex::new(input)),
                proc_chan: Some(tx),
            },
            rx
        )
    }

    async fn run(&mut self) {
        match self.proc_chan.take() {
            None => { eprintln!("Processor stage is closed"); },
            Some(job_chan) => {
                self.run_workers(job_chan.clone()).await;
                // drop(job_chan);
            }
        }
    }

    async fn run_workers(&mut self, job_tx_chan: Sender<Job>) {
        for i in 0u8..NUM_WORKERS {
            let ev_chan = Arc::clone(&self.in_chan);
            let worker_job_chan = job_tx_chan.clone();
            tokio::spawn(async move {
                Processor::run_one_worker(i, ev_chan, worker_job_chan).await;
            });
        }
    }

    async fn run_one_worker(
        worker_id: u8,
        ev_chan: Arc<Mutex<Receiver<Event>>>,
        out_chan: Sender<Job>,
    ) {
        loop {
            let mut locked_chan = ev_chan.lock().await;
            match locked_chan.recv().await {
                None => { break; } // Sender channel is closed and no pending events.
                Some(ev) => {
                    if let Err(e) = out_chan.send(Job {
                        _timestamp: ev.timestamp,
                        level: ev.level,
                        worker: worker_id,
                        _message: ev.event.clone(),
                    }).await {
                        eprintln!("[Worker# {}: failed to send job {}, err: {}",
                            worker_id,  ev.event, e);
                    }
                }
            };
            if worker_id == 0 {
                tokio::time::sleep(Duration::from_millis(rand::random_range(50..150))).await;
            }
        };
        drop(out_chan);
    }
}

struct Collector {
    in_chan: Option<Receiver<Job>>,
    runner: Option<JoinHandle<()>>,
}

impl Collector {
    fn new(jobs_chan: Receiver<Job>) -> Collector {
        Collector{ in_chan: Some(jobs_chan), runner: None}
    }

    async fn run(&mut self) {
        match self.in_chan.take() {
            None => { eprintln!("Collected is closed"); },
            Some(job_chan) => { 
                self.runner = Some(Collector::collect(job_chan).await);
            },
        }
    }

    async fn collect(mut in_chan: Receiver<Job>) -> JoinHandle<()> {
        tokio::spawn(async move {
            let mut lvl_metrics = [0u32; 3];
            let mut worker_metrics = [0u32; NUM_WORKERS as usize];
            let start_time = Instant::now();
            while let Some(job) = in_chan.recv().await {
                let lvl_idx = job.level as usize;
                if lvl_idx >= lvl_metrics.len() {
                    eprintln!("Collector lvl_metrics cannot hold job level {lvl_idx}");
                    continue;
                }
                let worker_idx = job.worker as usize;
                if worker_idx >= worker_metrics.len() {
                    eprintln!("Collector worker_metrics cannot hold worker idx {worker_idx}");
                    continue;
                }
                lvl_metrics[lvl_idx] += 1;
                worker_metrics[worker_idx] += 1;
            }
            let mut busiest_worker = 0;
            for i in 1..worker_metrics.len() {
                if worker_metrics[i] > worker_metrics[busiest_worker] {
                    busiest_worker = i;
                }
            }

            println!("Collected all jobs after {:?}, busiest_worker: {} {:?}, 
                metrics: (INFO: {}, WARN: {}, ERROR: {})",
                start_time.elapsed(), busiest_worker, worker_metrics,
                lvl_metrics[LogLevel::Info as usize],
                lvl_metrics[LogLevel::Warn as usize],
                lvl_metrics[LogLevel::Error as usize]);
        })
    }

    async fn shutdown(&mut self) {
        if let Some(handle) = self.runner.take() {
            let _ = handle.await;
        }
    }
}

#[tokio::main]
async fn main() {
    let (mut producer, prod_out) = Producer::new();
    let (mut processor, proc_out) = Processor::new(prod_out);
    let mut collector = Collector::new(proc_out);

    collector.run().await;
    processor.run().await;
    producer.run().await;

    collector.shutdown().await;
}
