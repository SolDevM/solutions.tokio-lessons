// Assignment 3: Chat Server with Channels
//
// Objective: Build a TCP chat server where multiple clients connect and
// messages are broadcast to all connected clients.
//
// Requirements:
//
//  1. Listen on 127.0.0.1:8080 using tokio::net::TcpListener
//  2. When a client connects, assign them a name (e.g., User1, User2, etc.)
//  3. Broadcast a join message to all other clients: "User3 has joined the
//     chat"
//  4. When a client sends a message, broadcast it to all other connected
//     clients (not back to the sender) in the format: "User3: hello everyone"
//  5. When a client disconnects, broadcast a leave message: "User3 has left the
//     chat"
//  6. Use tokio::sync::broadcast channel for message distribution
//  7. Handle errors gracefully — one client disconnecting should never crash
//     the server or affect other clients
//
// How to test it:
//
//  - Run your server with cargo run --bin hw3
//  - Open 2-3 terminals and connect with: telnet 127.0.0.1 8080 (or ncat, or
//    Test-NetConnection + a simple TCP client)
//  - Type messages in one terminal and see them appear in the others
//
// Hints:
//
//  - TcpListener::accept() in a loop to accept new connections
//  - tokio::spawn a new task per client
//  - tokio::io::AsyncBufReadExt gives you lines() on a BufReader for reading
//    line-by-line
//  - tokio::io::AsyncWriteExt gives you write_all() for sending
//  - TcpStream can be split into a reader and writer with
//    tcp_stream.into_split()
//  - broadcast::channel(capacity) — each receiver gets all messages sent after
//    it subscribes
//  - Use tokio::select! to simultaneously wait for: (a) a new line from the
//    client, and (b) a new broadcast message to send to the client
//
// Grading criteria:
//
//  - Multiple clients can connect and chat simultaneously
//  - Messages go to all other clients, not back to sender
//  - Join/leave notifications work
//  - One client disconnecting doesn't crash anything
//  - select! is used to handle reading and writing concurrently per client
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    select,
    sync::broadcast::{Receiver, Sender, channel},
};

const IP_ADDRESS: &str = "127.0.0.1";
const PORT: u16 = 8080;
const CAPACITY: usize = 100;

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
        })
    }

    async fn start(&mut self) {
        loop {
            match self.listener_sock.accept().await {
                Ok((conn, _addr)) => {
                    self.user_name_counter += 1;
                    let username = format!("User{}", self.user_name_counter);
                    Server::spawn_client_conn(username, self.broadcast_tx.clone(), conn).await;
                },
                Err(err) => {
                    eprintln!("Failed to accept a client conn, err: {err}");
                }
            }
        }
    }

    async fn spawn_client_conn(username: String, broadcast_tx: Sender<Message>, mut conn: TcpStream) {
        tokio::spawn(async move {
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

            let mut handle_chan_recv = async |recv_res: Result<Message, tokio::sync::broadcast::error::RecvError>| {
                match recv_res {
                    Ok(msg) => {
                       //  if msg.sender != username
                        {
                            let msg_str = format!("{}: {}", msg.sender, msg.content);
                            if let Err(e) = conn_tx.write_all(msg_str.as_bytes()).await {
                                eprintln!("{} conn-tx failed for msg {}, err: {e}", &username, msg_str);
                            }
                        }
                    },
                    Err(e) => { eprintln!("{}: broadcast-rx err: {e}", &username); },
                }
            };

            loop {
                select! {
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
