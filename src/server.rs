//! TCP server and per-connection handling.
//!
//! Concurrency model: one Tokio task per client connection (network I/O is
//! fully concurrent), while command *execution* is serialised through a
//! single async mutex guarding the store + AOF writer — the same isolation
//! model real Redis uses, which makes multi-key commands atomic and keeps
//! AOF append order identical to execution order. Pub/sub delivery happens
//! outside that lock via the broadcast hub.

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{broadcast, Mutex};

use crate::commands::{allowed_when_subscribed, execute};
use crate::persistence::{load_aof, rewrite_aof, AofWriter, FsyncPolicy};
use crate::pubsub::PubSubHub;
use crate::resp::{Parser, RespValue};
use crate::store::{glob_match, Store};

#[derive(Debug, Clone)]
pub struct ServerConfig {
    pub bind: String,
    pub port: u16,
    pub dir: PathBuf,
    pub append_filename: String,
    pub append_only: bool,
    pub fsync: FsyncPolicy,
}

impl Default for ServerConfig {
    fn default() -> Self {
        ServerConfig {
            bind: "127.0.0.1".to_string(),
            port: 6379,
            dir: PathBuf::from("."),
            append_filename: "appendonly.aof".to_string(),
            append_only: true,
            fsync: FsyncPolicy::EverySec,
        }
    }
}

struct Inner {
    store: Store,
    aof: Option<AofWriter>,
}

pub struct ServerState {
    inner: Mutex<Inner>,
    hub: Arc<PubSubHub>,
    aof_path: PathBuf,
    next_conn_id: AtomicU64,
}

impl ServerState {
    pub async fn new(config: &ServerConfig) -> std::io::Result<Arc<Self>> {
        tokio::fs::create_dir_all(&config.dir).await?;
        let aof_path = config.dir.join(&config.append_filename);
        let mut store = Store::new();
        if config.append_only {
            let applied = load_aof(&aof_path, &mut store).await?;
            if applied > 0 {
                eprintln!("Loaded {applied} AOF entries");
            }
            store.last_save_secs = crate::store::now_secs();
        }
        let aof = if config.append_only {
            Some(AofWriter::open(&aof_path, config.fsync).await?)
        } else {
            None
        };
        Ok(Arc::new(ServerState {
            inner: Mutex::new(Inner { store, aof }),
            hub: Arc::new(PubSubHub::new()),
            aof_path,
            next_conn_id: AtomicU64::new(1),
        }))
    }

    fn next_id(&self) -> u64 {
        self.next_conn_id.fetch_add(1, Ordering::Relaxed)
    }

    /// Rewrite the AOF under the lock so no writes are lost mid-rewrite.
    async fn rewrite_locked(&self) -> std::io::Result<()> {
        let mut inner = self.inner.lock().await;
        let result = rewrite_aof(&self.aof_path, &mut inner.store).await;
        if result.is_ok() {
            if let Some(aof) = inner.aof.as_mut() {
                let _ = aof.reopen().await;
            }
        }
        result
    }
}

/// Bind, load persistence, spawn the expiry sweeper and start accepting.
/// Returns the bound address and the accept-loop task handle. Used by
/// `main` and by the integration tests (with an ephemeral port).
pub async fn start(
    config: ServerConfig,
) -> std::io::Result<(SocketAddr, Arc<ServerState>, tokio::task::JoinHandle<()>)> {
    let listener = TcpListener::bind((config.bind.as_str(), config.port)).await?;
    let addr = listener.local_addr()?;
    let state = ServerState::new(&config).await?;

    // Periodic sweeper so untouched expired keys don't linger (DBSIZE,
    // KEYS and friends also purge lazily on access).
    let sweeper_state = Arc::clone(&state);
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_millis(200)).await;
            let mut inner = sweeper_state.inner.lock().await;
            inner.store.purge_expired();
        }
    });

    let accept_state = Arc::clone(&state);
    let handle = tokio::spawn(async move {
        loop {
            match listener.accept().await {
                Ok((stream, _)) => {
                    let conn_state = Arc::clone(&accept_state);
                    tokio::spawn(async move {
                        let _ = handle_connection(stream, conn_state).await;
                    });
                }
                Err(e) => {
                    eprintln!("accept error: {e}");
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            }
        }
    });
    Ok((addr, state, handle))
}

async fn handle_connection(stream: TcpStream, state: Arc<ServerState>) -> std::io::Result<()> {
    // Replies are small and latency-sensitive; Nagle + delayed ACK would
    // otherwise stall pipelined exchanges by tens of milliseconds.
    let _ = stream.set_nodelay(true);
    let conn_id = state.next_id();
    let mut pubsub_rx = state.hub.register(conn_id);
    let (mut reader, mut writer) = tokio::io::split(stream);
    let mut parser = Parser::new();
    let mut read_buf = vec![0u8; 16 * 1024];
    let mut pending_write: Vec<u8> = Vec::new();

    let result: std::io::Result<()> = async {
        loop {
            // Flush queued replies (pub/sub frames collected while busy).
            if !pending_write.is_empty() {
                writer.write_all(&pending_write).await?;
                pending_write.clear();
            }

            let subscribed = state.hub.is_subscribed(conn_id);
            tokio::select! {
                biased;
                // Pub/sub frames only matter while subscribed; polling
                // otherwise would just churn the broadcast buffer.
                msg = pubsub_rx.recv(), if subscribed => {
                    match msg {
                        Ok(msg) => {
                            let subs = state.hub.subscriptions(conn_id);
                            let mut frames: Vec<RespValue> = Vec::new();
                            if subs.channels.contains(&msg.channel) {
                                frames.push(message_frame(&msg.channel, &msg.message));
                            }
                            let mut patterns: Vec<&Vec<u8>> = subs.patterns.iter().collect();
                            patterns.sort();
                            for pattern in patterns {
                                if glob_match(pattern, &msg.channel) {
                                    frames.push(RespValue::array(vec![
                                        RespValue::bulk_str("pmessage"),
                                        RespValue::bulk(pattern.clone()),
                                        RespValue::bulk(msg.channel.clone()),
                                        RespValue::bulk(msg.message.clone()),
                                    ]));
                                }
                            }
                            for frame in frames {
                                frame.encode(&mut pending_write);
                            }
                        }
                        Err(broadcast::error::RecvError::Lagged(_)) => {
                            // Slow consumer: missed messages are dropped,
                            // mirroring Redis' pub/sub best-effort delivery.
                        }
                        Err(broadcast::error::RecvError::Closed) => {
                            return Ok(());
                        }
                    }
                }
                chunk = reader.read(&mut read_buf) => {
                    let n = chunk?;
                    if n == 0 {
                        return Ok(());
                    }
                    parser.feed(&read_buf[..n]);
                    // Drain every complete command (pipelining-friendly),
                    // accumulating replies into ONE write for the batch.
                    let mut batch: Vec<u8> = Vec::new();
                    loop {
                        let args = match parser.next_command() {
                            Ok(Some(args)) => args,
                            Ok(None) => break,
                            Err(e) => {
                                RespValue::error(e).encode(&mut batch);
                                writer.write_all(&batch).await?;
                                return Ok(());
                            }
                        };
                        if args.is_empty() {
                            continue;
                        }
                        let cmd_name =
                            String::from_utf8_lossy(&args[0]).to_ascii_lowercase();
                        let is_subscribed = state.hub.is_subscribed(conn_id);
                        if is_subscribed && !allowed_when_subscribed(&cmd_name) {
                            RespValue::error(format!(
                                "ERR Can't execute '{cmd_name}': only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / RESET are allowed in this context"
                            ))
                            .encode(&mut batch);
                            continue;
                        }
                        let outcome = run_command(&state, conn_id, &args, &cmd_name).await;
                        let close = outcome.close;
                        outcome.reply.encode(&mut batch);
                        for extra in &outcome.extra_replies {
                            extra.encode(&mut batch);
                        }
                        if close {
                            writer.write_all(&batch).await?;
                            let _ = writer.flush().await;
                            return Ok(());
                        }
                    }
                    if !batch.is_empty() {
                        writer.write_all(&batch).await?;
                    }
                }
            }
        }
    }
    .await;

    state.hub.unregister(conn_id);
    result
}

fn message_frame(channel: &[u8], message: &[u8]) -> RespValue {
    RespValue::array(vec![
        RespValue::bulk_str("message"),
        RespValue::bulk(channel.to_vec()),
        RespValue::bulk(message.to_vec()),
    ])
}

/// Execute a command under the state lock, handling the file-I/O commands
/// (SAVE/BGSAVE) that dispatch deliberately leaves to the server layer.
async fn run_command(
    state: &Arc<ServerState>,
    conn_id: u64,
    args: &[Vec<u8>],
    cmd_name: &str,
) -> crate::commands::ExecOutcome {
    match cmd_name {
        "save" => match state.rewrite_locked().await {
            Ok(()) => crate::commands::ExecOutcome::reply(RespValue::simple("OK")),
            Err(e) => crate::commands::ExecOutcome::reply(RespValue::error(format!("ERR {e}"))),
        },
        "bgsave" => {
            let bg_state = Arc::clone(state);
            tokio::spawn(async move {
                // Rewriting under the state lock: correct (no writes can
                // slip between snapshot and rename) and fast enough for a
                // mini server; the reply has already been sent.
                let _ = bg_state.rewrite_locked().await;
            });
            crate::commands::ExecOutcome::reply(RespValue::simple("Background saving started"))
        }
        _ => {
            let mut inner = state.inner.lock().await;
            let outcome = execute(&mut inner.store, args, Some(&state.hub), Some(conn_id));
            if let Some(propagate) = &outcome.propagate {
                if let Some(aof) = inner.aof.as_mut() {
                    if let Err(e) = aof.append(propagate).await {
                        eprintln!("AOF append failed: {e}");
                    }
                }
            }
            outcome
        }
    }
}

/// Path a config would use for its AOF file (handy for tests/tools).
pub fn aof_path_for(config: &ServerConfig) -> PathBuf {
    Path::new(&config.dir).join(&config.append_filename)
}
