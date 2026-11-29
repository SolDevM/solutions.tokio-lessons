// Assignment 1: Concurrent Web Fetcher
//
// Objective: Build a CLI tool that fetches multiple URLs concurrently and
// reports results.
//
// Requirements:
//
//  1. Accept a hardcoded list of at least 5 URLs (or take them from
//     command-line args - your choice)
//  2. Fetch all URLs concurrently using tokio::spawn and reqwest
//  3. For each URL, print:
//      - The URL
//      - The HTTP status code (or the error if the request failed)
//      - How long that individual request took
//  4. After all requests complete, print the total elapsed time
//  5. Handle errors gracefully — a single failed URL should not crash the
//     program
//
// Hints:
//
//  - You'll need to add tokio (with full features) and reqwest to your
//    Cargo.toml
//  - std::time::Instant is fine for timing
//  - Think about what type JoinHandle returns and how to collect results
//
// Grading criteria:
//
//  - All URLs fetched concurrently (not sequentially!)
//  - Errors are handled, not unwrap()'d
//  - Clean, idiomatic code
use std::time::{Duration, Instant};
use tokio::sync::mpsc;
use clap::Parser;

#[derive(clap::Parser, Debug)]
#[command(version, about = "Concurrent web-url fetcher")]
struct Args {
    #[arg(long, short)]
    urls: Vec<String>
}

#[derive(Debug)]
struct FetchResult {
    url: String,
    time_taken: Duration,
    result: Result<reqwest::StatusCode, reqwest::Error>,
}

#[tokio::main]
async fn main () {
    let args = Args::parse();
    if args.urls.is_empty() {
        println!("No urls provided, exiting...");
        return;
    }
    println!("args: {:?}", args.urls);

    let len_args = args.urls.len();
    let (tx, mut rx) = mpsc::channel::<FetchResult>(len_args);
    for url in args.urls {
        let thd_tx = tx.clone();
        tokio::spawn(async move {
            fetch(url, thd_tx).await;
        });
    }

    // Drop the sender copy to signal the receiver.

    for _ in 0..len_args {
        if let Some(fetch_res) = rx.recv().await {
            println!("url: {}, time taken: {:?}, res: {:?}",
                fetch_res.url, fetch_res.time_taken, fetch_res.result);
        }
    }
}

async fn fetch(url: String, sender: mpsc::Sender<FetchResult>) {
    let start = Instant::now();
    let response = reqwest::get(&url).await.
        map_or_else(
            |err| Err(err),
            |rsp| Ok(rsp.status())
        );
    let _ = sender.send(FetchResult {
        url,
        time_taken: start.elapsed(),
        result: response,
    }).await;
}
