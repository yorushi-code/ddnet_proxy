use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::Result;
use clap::Parser;
use tokio::net::UdpSocket;
use tokio::sync::Mutex;
use tokio::task::JoinHandle;
use tracing::{debug, info, warn};

#[derive(Parser, Debug)]
#[command(name = "ddnet-proxy", about = "Transparent UDP proxy for DDNet: client <-> proxy <-> server")]
struct Args {
    /// Address the proxy listens on for incoming client packets
    #[arg(short, long, default_value = "0.0.0.0:8303")]
    listen: SocketAddr,

    /// Address of the real DDNet server to forward traffic to
    #[arg(short, long)]
    server: SocketAddr,

    /// Seconds of inactivity before a client session is dropped
    #[arg(short, long, default_value_t = 60)]
    timeout: u64,

    /// Log a hex dump of every packet's payload (in addition to size/direction)
    #[arg(long)]
    log_payload: bool,
}

struct Session {
    socket: Arc<UdpSocket>,
    last_active: Arc<Mutex<Instant>>,
    reader_task: JoinHandle<()>,
}

const MAX_PACKET: usize = 2048;

#[tokio::main]
async fn main() -> Result<()> {
    let filter = std::env::var("RUST_LOG").unwrap_or_else(|_| "ddnet_proxy=info".to_string());
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::new(filter))
        .init();

    let args = Args::parse();

    let listen_socket = Arc::new(UdpSocket::bind(args.listen).await?);
    info!(listen = %args.listen, server = %args.server, "ddnet-proxy started");

    let sessions: Arc<Mutex<HashMap<SocketAddr, Session>>> = Arc::new(Mutex::new(HashMap::new()));

    spawn_reaper(sessions.clone(), Duration::from_secs(args.timeout));

    let mut buf = vec![0u8; MAX_PACKET];
    loop {
        let (len, client_addr) = match listen_socket.recv_from(&mut buf).await {
            Ok(v) => v,
            Err(e) => {
                warn!(error = %e, "failed to receive from listen socket");
                continue;
            }
        };
        let payload = &buf[..len];

        let server_socket = get_or_create_session(
            &sessions,
            client_addr,
            args.server,
            listen_socket.clone(),
            args.log_payload,
        )
        .await?;

        log_packet("client -> server", client_addr, args.server, payload, args.log_payload);

        if let Err(e) = server_socket.send(payload).await {
            warn!(error = %e, client = %client_addr, "failed to forward packet to server");
        }
    }
}

async fn get_or_create_session(
    sessions: &Arc<Mutex<HashMap<SocketAddr, Session>>>,
    client_addr: SocketAddr,
    server_addr: SocketAddr,
    listen_socket: Arc<UdpSocket>,
    log_payload: bool,
) -> Result<Arc<UdpSocket>> {
    let mut sessions_guard = sessions.lock().await;

    if let Some(session) = sessions_guard.get(&client_addr) {
        *session.last_active.lock().await = Instant::now();
        return Ok(session.socket.clone());
    }

    let server_socket = Arc::new(UdpSocket::bind("0.0.0.0:0").await?);
    server_socket.connect(server_addr).await?;
    info!(client = %client_addr, "new client session");

    let last_active = Arc::new(Mutex::new(Instant::now()));
    let reader_task = spawn_session_reader(
        server_socket.clone(),
        listen_socket,
        client_addr,
        server_addr,
        log_payload,
    );

    sessions_guard.insert(
        client_addr,
        Session {
            socket: server_socket.clone(),
            last_active,
            reader_task,
        },
    );

    Ok(server_socket)
}

fn spawn_session_reader(
    server_socket: Arc<UdpSocket>,
    listen_socket: Arc<UdpSocket>,
    client_addr: SocketAddr,
    server_addr: SocketAddr,
    log_payload: bool,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut buf = vec![0u8; MAX_PACKET];
        loop {
            match server_socket.recv(&mut buf).await {
                Ok(len) => {
                    let payload = &buf[..len];
                    log_packet("server -> client", server_addr, client_addr, payload, log_payload);
                    if let Err(e) = listen_socket.send_to(payload, client_addr).await {
                        warn!(error = %e, client = %client_addr, "failed to forward packet to client");
                    }
                }
                Err(e) => {
                    debug!(error = %e, client = %client_addr, "session socket closed");
                    break;
                }
            }
        }
    })
}

fn spawn_reaper(sessions: Arc<Mutex<HashMap<SocketAddr, Session>>>, timeout: Duration) {
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(5).min(timeout));
        loop {
            interval.tick().await;
            let mut sessions_guard = sessions.lock().await;
            let mut expired = Vec::new();
            for (addr, session) in sessions_guard.iter() {
                if session.last_active.lock().await.elapsed() > timeout {
                    expired.push(*addr);
                }
            }
            for addr in expired {
                if let Some(session) = sessions_guard.remove(&addr) {
                    session.reader_task.abort();
                    info!(client = %addr, "session expired, removed");
                }
            }
        }
    });
}

fn log_packet(direction: &str, from: SocketAddr, to: SocketAddr, payload: &[u8], log_payload: bool) {
    if log_payload {
        debug!(direction, %from, %to, len = payload.len(), payload = %hex_dump(payload), "packet");
    } else {
        debug!(direction, %from, %to, len = payload.len(), "packet");
    }
}

fn hex_dump(data: &[u8]) -> String {
    data.iter().map(|b| format!("{:02x}", b)).collect::<Vec<_>>().join(" ")
}
