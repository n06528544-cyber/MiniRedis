//! Throughput benchmark for MiniRedis.
//!
//! Without `--addr` it starts an in-process server on an ephemeral port
//! (no persistence), then hammers it with N concurrent clients. With
//! `--addr` it benchmarks an already-running server instead.
//!
//! Usage:
//!   cargo run --release --example bench -- [--clients 8] [--ops 5000]
//!       [--pipeline 16] [--addr 127.0.0.1:6379]
//!
//! Each "op" is one command (SET, GET or INCRBY in rotation); `--pipeline`
//! batches that many commands per write.

use std::net::SocketAddr;
use std::time::{Duration, Instant};

use miniredis::persistence::FsyncPolicy;
use miniredis::resp::{Parser, RespValue};
use miniredis::server::{self, ServerConfig};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::timeout;

struct BenchClient {
    stream: TcpStream,
    parser: Parser,
}

impl BenchClient {
    async fn connect(addr: SocketAddr) -> Self {
        BenchClient {
            stream: TcpStream::connect(addr).await.unwrap(),
            parser: Parser::new(),
        }
    }

    async fn read_reply(&mut self) {
        let mut buf = [0u8; 16384];
        loop {
            if let Some(v) = self.parser.next_value().unwrap() {
                assert!(
                    !matches!(v, RespValue::Error(_)),
                    "unexpected error reply: {v:?}"
                );
                return;
            }
            let n = timeout(Duration::from_secs(10), self.stream.read(&mut buf))
                .await
                .expect("bench client timed out")
                .unwrap();
            assert!(n > 0, "server closed the connection");
            self.parser.feed(&buf[..n]);
        }
    }
}

fn encode_cmd(out: &mut Vec<u8>, args: &[&[u8]]) {
    let value = RespValue::Array(Some(
        args.iter()
            .map(|a| RespValue::BulkString(Some(a.to_vec())))
            .collect(),
    ));
    value.encode(out);
}

async fn run_client(addr: SocketAddr, id: usize, ops: usize, pipeline: usize) {
    let mut client = BenchClient::connect(addr).await;
    let key = format!("bench:key:{id}");
    let counter = format!("bench:counter:{id}");
    let mut done = 0usize;
    while done < ops {
        let batch = pipeline.min(ops - done);
        let mut out = Vec::with_capacity(batch * 32);
        for i in 0..batch {
            match (done + i) % 3 {
                0 => encode_cmd(&mut out, &[b"SET", key.as_bytes(), b"value"]),
                1 => encode_cmd(&mut out, &[b"GET", key.as_bytes()]),
                _ => encode_cmd(&mut out, &[b"INCRBY", counter.as_bytes(), b"1"]),
            }
        }
        client.stream.write_all(&out).await.unwrap();
        for _ in 0..batch {
            client.read_reply().await;
        }
        done += batch;
    }
}

fn arg_value(args: &[String], flag: &str) -> Option<String> {
    args.windows(2).find(|w| w[0] == flag).map(|w| w[1].clone())
}

#[tokio::main(flavor = "multi_thread")]
async fn main() {
    let args: Vec<String> = std::env::args().collect();
    let clients: usize = arg_value(&args, "--clients")
        .and_then(|v| v.parse().ok())
        .unwrap_or(8);
    let ops: usize = arg_value(&args, "--ops")
        .and_then(|v| v.parse().ok())
        .unwrap_or(5000);
    let pipeline: usize = arg_value(&args, "--pipeline")
        .and_then(|v| v.parse().ok())
        .unwrap_or(1)
        .max(1);

    let (addr, _handle) = match arg_value(&args, "--addr") {
        Some(text) => {
            let addr: SocketAddr = text.parse().expect("--addr must be HOST:PORT");
            (addr, None)
        }
        None => {
            let cfg = ServerConfig {
                bind: "127.0.0.1".to_string(),
                port: 0,
                dir: std::env::temp_dir().join("miniredis-bench"),
                append_filename: "bench.aof".to_string(),
                append_only: false,
                fsync: FsyncPolicy::No,
            };
            let (addr, _state, handle) = server::start(cfg).await.unwrap();
            (addr, Some(handle))
        }
    };

    println!("Benchmarking {addr} with {clients} clients x {ops} ops (pipeline={pipeline}) ...");
    let start = Instant::now();
    let mut handles = Vec::new();
    for id in 0..clients {
        handles.push(tokio::spawn(run_client(addr, id, ops, pipeline)));
    }
    for h in handles {
        h.await.unwrap();
    }
    let elapsed = start.elapsed();
    let total = (clients * ops) as f64;
    println!(
        "{total:.0} commands in {:.2}s = {:.0} ops/sec ({:.0} ops/sec/client)",
        elapsed.as_secs_f64(),
        total / elapsed.as_secs_f64(),
        total / elapsed.as_secs_f64() / clients as f64,
    );
    drop(_handle);
}
