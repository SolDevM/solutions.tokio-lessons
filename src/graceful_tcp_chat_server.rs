// Assignment 4: Graceful Shutdown Orchestrator
//
// Objective: Extend your chat server (or build fresh) with proper graceful
// shutdown - stop accepting new connections, drain in-flight work, and exit
// cleanly.
//
// Requirements:
//
//  1. Start with your chat server from Assignment 3 (copy it to
//     assignment-4.rs)
//  2. When the user presses Ctrl+C, the server should:
//     - Stop accepting new connections (exit the accept loop)
//     - Broadcast a shutdown message to all connected clients: "Server is
//       shutting down..."
//     - Wait for all connected clients to disconnect (or for their tasks to
//       finish), but with a timeout of 5 seconds — if clients haven't
//       disconnected by then, force-close
//  3. Print "Server shut down gracefully." on exit
//  4. Use:
//     - tokio::signal::ctrl_c() to detect Ctrl+C
//     - tokio::select! in the accept loop to race between accepting and the
//       shutdown signal
//     - tokio::time::timeout to enforce the 5-second drain deadline
//     - A tokio_util::sync::CancellationToken or a broadcast channel to notify
//       client tasks they should wrap up
//
// Hints:
//
//  - The accept loop becomes: select! { conn = listener.accept() => { ... }, _
//    = signal::ctrl_c() => { break; } }
//  - You'll need a way to track active client tasks — collect JoinHandles, or
//    use a JoinSet
//  - tokio::time::timeout(Duration::from_secs(5), drain_all_tasks).await — if
//    it returns Err(_), the timeout elapsed
//  - CancellationToken from tokio-util is the cleanest pattern: create one,
//    clone it to each client task, and call .cancel() on shutdown. Each client
//    checks .cancelled() in their select!
//  - Add tokio-util to your Cargo.toml if using CancellationToken
//
// Grading criteria:
//
// - Ctrl+C triggers a clean shutdown, not an abrupt kill
// - Clients are notified of the shutdown
// - Server waits for clients (up to the timeout) before exiting
// - No panics, no orphaned tasks
// - Code clearly separates the shutdown logic from the normal operation
use std::time::Duration;
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    select, signal,
    sync::broadcast::{Receiver, Sender, channel},
    task::JoinSet,
    time::timeout,
};
use tokio_util::sync::CancellationToken;

const IP_ADDRESS: &str = "127.0.0.1";
const PORT: u16 = 8080;
const CAPACITY: usize = 100;
const TIMEOUT_DURATION_SEC: u64 = 5;

#[derive(Clone)]
struct Message {
    sender: String,
    content: String,
}

#[tokio::main]
async fn main() {
    match Server::new().await {
        Ok(mut svr) => svr.start().await,
        Err(e) => eprintln!("Failed to start server, err: {e}"),
    };
}

struct Server {
    listener_sock: TcpListener,
    broadcast_tx: Sender<Message>,
    user_name_counter: u32,
    clients: JoinSet<()>,
    cancel_token: CancellationToken,
}

impl Server {
    async fn new() -> Result<Server, Box<dyn std::error::Error>> {
        let addr_str = format!("{IP_ADDRESS}:{PORT}");
        let listener_sock = TcpListener::bind(addr_str).await?;
        let (broadcast_tx, _rx) = channel::<Message>(CAPACITY);
        Ok(Server{
            listener_sock,
            broadcast_tx,
            user_name_counter: 0,
            clients: JoinSet::new(),
            cancel_token: CancellationToken::new(),
        })
    }

    async fn start(&mut self) {
        loop {
            tokio::select! {
                conn_res = self.listener_sock.accept() => {
                    match conn_res {
                        Ok((conn, _addr)) => {
                            self.user_name_counter += 1;
                            let username = format!("User{}", self.user_name_counter);
                            self.spawn_client_conn(username, self.broadcast_tx.clone(), conn).await;
                        },
                        Err(err) => { eprintln!("Failed to accept a client conn, err: {err}"); },
                    }
                }
                sig_res = signal::ctrl_c() => {
                    match sig_res {
                        Ok(res) => { println!("Server received signal {:?}", res); break; }
                        Err(e) => { eprintln!("Failed to receive signal, err: {e}"); },
                    }
                }
            }
        }
        self.shutdown().await;
    }

    async fn shutdown(&mut self) {
        // Broadcast a server-shutdown to the clients.
        if let Err(e) = self.broadcast_tx.send(Message{
            sender: String::from("Server"),
            content: String::from("The server is shutting down"),
        }) {
            eprintln!("Server failed to broadcast shutdown message, err: {e}");
        }

        // Run a timed wait for the client-connection threads to exit.
        let wait_all = async { while self.clients.join_next().await.is_some() {} };
        if timeout(Duration::from_secs(TIMEOUT_DURATION_SEC), wait_all).await.is_err() {
            self.clients.abort_all();
        }
    }

    async fn spawn_client_conn(
        &mut self,
        username: String,
        broadcast_tx: Sender<Message>,
        mut conn: TcpStream
    ) {
        let task_cancel_token = self.cancel_token.clone();
        self.clients.spawn(async move {
            let mut rx = broadcast_tx.subscribe();
            let (conn_rx, mut conn_tx) = conn.split();
            let conn_reader = BufReader::new(conn_rx);
            let mut from_conn = conn_reader.lines();

            let content_msg = format!("{} has joined the chat\n", &username);
            let msg = Message{
                sender: username.clone(),
                content: content_msg
            };
            if let Err(e) = broadcast_tx.send(msg) {
                eprintln!("{} failed to broadcast msg, err: {e}", &username);
            }

            let mut handle_chan_recv =
                async |recv_res: Result<Message, tokio::sync::broadcast::error::RecvError>| {
                    match recv_res {
                        Ok(msg) => {
                            //  if msg.sender != username
                            {
                                let msg_str = format!("{}: {}", msg.sender, msg.content);
                                if let Err(e) = conn_tx.write_all(msg_str.as_bytes()).await {
                                    eprintln!("{} conn-tx failed for msg {}, err: {e}",
                                        &username, msg_str);
                                }
                            }
                        },
                        Err(e) => { eprintln!("{}: broadcast-rx err: {e}", &username); },
                    }
                };

            loop {
                select! {
                    _ = task_cancel_token.cancelled() => {
                        break;
                    }
                    res = rx.recv() => { handle_chan_recv(res).await ; }
                    line = from_conn.next_line() => {
                        match line {
                            Ok(None) => {
                                let msg = Message{
                                    sender: username.clone(),
                                    content: format!("{} has left the chat\n", &username),
                                };
                                if let Err(e) = broadcast_tx.send(msg) {
                                    eprintln!("{} failed to broadcast close msg, err: {e}", &username);
                                }
                                break;
                            },
                            Ok(Some(msg)) => {
                                let msg = Message{
                                    sender: username.clone(),
                                    content: format!("{msg}\n"), 
                                };
                                if let Err(e) = broadcast_tx.send(msg) {
                                    eprintln!("{} failed to broadcast msg, err: {e}", &username);
                                }
                            },
                            Err(e) => { eprintln!("{} failed to receive from client conn, err: {e}", &username); },
                        }
                    }
                }
            };
        });
    }
}
