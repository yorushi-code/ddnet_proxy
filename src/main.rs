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

    /// Maximum number of concurrent client sessions (bounds socket/fd usage)
    #[arg(short = 'm', long, default_value_t = 4096)]
    max_sessions: usize,

    /// Log a hex dump of every packet's payload (in addition to size/direction)
    #[arg(long)]
    log_payload: bool,
}

// One socket per client, connected to the server, rather than a single
// shared socket: UDP has no session concept, so this is what lets a server
// reply be routed back to the right client without parsing DDNet packets.
struct Session {
    socket: Arc<UdpSocket>,
    last_active: Arc<Mutex<Instant>>,
    reader_task: JoinHandle<()>,
}

// DDNet/Teeworlds packets stay well under the standard UDP MTU (~1400
// bytes of payload); 2048 leaves headroom without over-allocating per read.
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
        // Log and keep serving other clients rather than bubbling this up:
        // a transient recv error on the shared listen socket must not take
        // every connected player down with it.
        let (len, client_addr) = match listen_socket.recv_from(&mut buf).await {
            Ok(v) => v,
            Err(e) => {
                warn!(error = %e, "failed to receive from listen socket");
                continue;
            }
        };
        let payload = &buf[..len];

        let server_socket = match get_or_create_session(
            &sessions,
            client_addr,
            args.server,
            listen_socket.clone(),
            args.max_sessions,
            args.log_payload,
        )
        .await
        {
            Some(s) => s,
            None => continue,
        };

        log_packet("client -> server", client_addr, args.server, payload, args.log_payload);

        // Unlike recv() failing in the session reader, a failed send here
        // doesn't prove the server is gone (it's more often a transient
        // local buffer issue) — so this only logs and does not tear down
        // the session the way a dead reader task does.
        if let Err(e) = server_socket.send(payload).await {
            warn!(error = %e, client = %client_addr, "failed to forward packet to server");
        }
    }
}

/// Returns `None` (and logs why) instead of propagating errors: a single
/// client's socket/resource failure must never take the whole proxy down.
async fn get_or_create_session(
    sessions: &Arc<Mutex<HashMap<SocketAddr, Session>>>,
    client_addr: SocketAddr,
    server_addr: SocketAddr,
    listen_socket: Arc<UdpSocket>,
    max_sessions: usize,
    log_payload: bool,
) -> Option<Arc<UdpSocket>> {
    // Scoped so the map lock is held only for the lookup/cap-check, not for
    // the bind()/connect() below: those are syscalls behind an await point,
    // and holding the lock across them would stall the reaper and every
    // other client for however long that takes.
    {
        let sessions_guard = sessions.lock().await;
        if let Some(session) = sessions_guard.get(&client_addr) {
            *session.last_active.lock().await = Instant::now();
            return Some(session.socket.clone());
        }
        // UDP source addresses are trivially spoofable, so nothing stops
        // an attacker from forcing unbounded session creation with fake
        // client addresses; cap it instead of exhausting fds/ports.
        if sessions_guard.len() >= max_sessions {
            warn!(client = %client_addr, max_sessions, "session limit reached, dropping new client");
            return None;
        }
    }

    let server_socket = match UdpSocket::bind("0.0.0.0:0").await {
        Ok(s) => s,
        Err(e) => {
            warn!(error = %e, client = %client_addr, "failed to bind session socket");
            return None;
        }
    };
    if let Err(e) = server_socket.connect(server_addr).await {
        warn!(error = %e, client = %client_addr, "failed to connect session socket to server");
        return None;
    }
    let server_socket = Arc::new(server_socket);

    let last_active = Arc::new(Mutex::new(Instant::now()));
    let reader_task = spawn_session_reader(
        server_socket.clone(),
        listen_socket,
        sessions.clone(),
        client_addr,
        server_addr,
        log_payload,
    );

    let mut sessions_guard = sessions.lock().await;
    if let Some(existing) = sessions_guard.get(&client_addr) {
        // Lost a race with another insert while the lock was released above.
        reader_task.abort();
        return Some(existing.socket.clone());
    }
    info!(client = %client_addr, "new client session");
    sessions_guard.insert(
        client_addr,
        Session {
            socket: server_socket.clone(),
            last_active,
            reader_task,
        },
    );

    Some(server_socket)
}

fn spawn_session_reader(
    server_socket: Arc<UdpSocket>,
    listen_socket: Arc<UdpSocket>,
    sessions: Arc<Mutex<HashMap<SocketAddr, Session>>>,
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
                    debug!(error = %e, client = %client_addr, "session socket closed, removing session");
                    break;
                }
            }
        }

        // The reader owning this socket died (e.g. ICMP port-unreachable);
        // don't leave a blackholed session sitting in the table until the
        // idle reaper eventually notices.
        let mut sessions_guard = sessions.lock().await;
        if let Some(session) = sessions_guard.get(&client_addr) {
            if Arc::ptr_eq(&session.socket, &server_socket) {
                sessions_guard.remove(&client_addr);
                info!(client = %client_addr, "session removed after read error");
            }
        }
    })
}

fn spawn_reaper(sessions: Arc<Mutex<HashMap<SocketAddr, Session>>>, timeout: Duration) {
    tokio::spawn(async move {
        // Sweep more often than `timeout` so expiry is never off by a full
        // period, but no tighter than 5s — a session table isn't large
        // enough to need finer-grained polling, and this is a busy-loop cost
        // paid for the lifetime of the process.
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
