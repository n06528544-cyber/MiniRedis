//! End-to-end tests: a real MiniRedis server on an ephemeral port, driven
//! by a small raw-RESP client over TCP (no external Redis client needed).

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use miniredis::persistence::FsyncPolicy;
use miniredis::resp::{Parser, RespValue};
use miniredis::server::{self, ServerConfig};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::{sleep, timeout};

static DIR_COUNTER: AtomicUsize = AtomicUsize::new(0);

fn temp_dir(label: &str) -> PathBuf {
    let n = DIR_COUNTER.fetch_add(1, Ordering::Relaxed);
    let dir =
        std::env::temp_dir().join(format!("miniredis-test-{}-{n}-{label}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

async fn start_in(dir: &Path, append_only: bool) -> (SocketAddr, tokio::task::JoinHandle<()>) {
    let cfg = ServerConfig {
        bind: "127.0.0.1".to_string(),
        port: 0,
        dir: dir.to_path_buf(),
        append_filename: "appendonly.aof".to_string(),
        append_only,
        fsync: FsyncPolicy::No,
    };
    let (addr, _state, handle) = server::start(cfg).await.unwrap();
    (addr, handle)
}

struct Client {
    stream: TcpStream,
    parser: Parser,
}

impl Client {
    async fn connect(addr: SocketAddr) -> Client {
        let stream = TcpStream::connect(addr).await.unwrap();
        Client {
            stream,
            parser: Parser::new(),
        }
    }

    async fn read_reply(&mut self) -> RespValue {
        let mut buf = [0u8; 8192];
        loop {
            if let Some(v) = self.parser.next_value().unwrap() {
                return v;
            }
            let n = timeout(Duration::from_secs(5), self.stream.read(&mut buf))
                .await
                .expect("timed out waiting for a reply")
                .unwrap();
            assert!(n > 0, "server closed the connection");
            self.parser.feed(&buf[..n]);
        }
    }

    async fn send_args(&mut self, args: &[Vec<u8>]) {
        let value = RespValue::Array(Some(
            args.iter()
                .map(|a| RespValue::BulkString(Some(a.clone())))
                .collect(),
        ));
        self.stream.write_all(&value.to_bytes()).await.unwrap();
    }

    async fn cmd(&mut self, args: &[&str]) -> RespValue {
        let owned: Vec<Vec<u8>> = args.iter().map(|a| a.as_bytes().to_vec()).collect();
        self.send_args(&owned).await;
        self.read_reply().await
    }

    async fn raw(&mut self, bytes: &[u8]) {
        self.stream.write_all(bytes).await.unwrap();
    }
}

fn bulk(v: &RespValue) -> Option<Vec<u8>> {
    match v {
        RespValue::BulkString(Some(bytes)) => Some(bytes.clone()),
        _ => None,
    }
}

fn text(v: &RespValue) -> Option<String> {
    bulk(v).map(|b| String::from_utf8_lossy(&b).into_owned())
}

fn err_text(v: &RespValue) -> String {
    match v {
        RespValue::Error(bytes) => String::from_utf8_lossy(bytes).into_owned(),
        other => panic!("expected an error reply, got {other:?}"),
    }
}

fn int(v: &RespValue) -> i64 {
    match v {
        RespValue::Integer(n) => *n,
        other => panic!("expected an integer reply, got {other:?}"),
    }
}

fn arr(v: &RespValue) -> &Vec<RespValue> {
    match v {
        RespValue::Array(Some(items)) => items,
        other => panic!("expected an array reply, got {other:?}"),
    }
}

#[tokio::test]
async fn ping_echo_and_string_lifecycle() {
    let dir = temp_dir("basic");
    let (addr, _h) = start_in(&dir, false).await;
    let mut c = Client::connect(addr).await;

    assert_eq!(c.cmd(&["PING"]).await, RespValue::simple("PONG"));
    assert_eq!(
        text(&c.cmd(&["PING", "hello"]).await).as_deref(),
        Some("hello")
    );
    assert_eq!(text(&c.cmd(&["ECHO", "hi"]).await).as_deref(), Some("hi"));

    assert_eq!(c.cmd(&["SET", "k", "v"]).await, RespValue::simple("OK"));
    assert_eq!(text(&c.cmd(&["GET", "k"]).await).as_deref(), Some("v"));
    assert_eq!(bulk(&c.cmd(&["GET", "missing"]).await), None);
    assert_eq!(int(&c.cmd(&["EXISTS", "k", "missing", "k"]).await), 2);
    assert_eq!(int(&c.cmd(&["DEL", "k", "missing"]).await), 1);
    assert_eq!(bulk(&c.cmd(&["GET", "k"]).await), None);

    assert_eq!(
        c.cmd(&["MSET", "a", "1", "b", "2"]).await,
        RespValue::simple("OK")
    );
    let got = c.cmd(&["MGET", "a", "b", "zz"]).await;
    assert_eq!(arr(&got).len(), 3);
    assert_eq!(text(&arr(&got)[0]).as_deref(), Some("1"));
    assert_eq!(bulk(&arr(&got)[2]), None);

    assert_eq!(
        err_text(&c.cmd(&["GET"]).await),
        "ERR wrong number of arguments for 'get' command"
    );
    assert!(err_text(&c.cmd(&["NOSUCHCMD", "x"]).await).contains("unknown command"));
}

#[tokio::test]
async fn set_options_nx_xx_get_and_keepttl() {
    let dir = temp_dir("setopts");
    let (addr, _h) = start_in(&dir, false).await;
    let mut c = Client::connect(addr).await;

    assert_eq!(
        c.cmd(&["SET", "k", "v1", "NX"]).await,
        RespValue::simple("OK")
    );
    assert_eq!(bulk(&c.cmd(&["SET", "k", "v2", "NX"]).await), None);
    assert_eq!(text(&c.cmd(&["GET", "k"]).await).as_deref(), Some("v1"));

    // GET returns the old value, even when NX blocks the write.
    assert_eq!(
        text(&c.cmd(&["SET", "k", "v2", "NX", "GET"]).await).as_deref(),
        Some("v1")
    );
    assert_eq!(
        text(&c.cmd(&["SET", "k", "v2", "GET"]).await).as_deref(),
        Some("v1")
    );
    assert_eq!(text(&c.cmd(&["GET", "k"]).await).as_deref(), Some("v2"));

    assert_eq!(bulk(&c.cmd(&["SET", "absent", "x", "XX"]).await), None);
    assert_eq!(
        c.cmd(&["SET", "k", "v3", "XX"]).await,
        RespValue::simple("OK")
    );

    // KEEPTTL preserves the deadline; a plain SET clears it.
    c.cmd(&["SET", "ttlkey", "1", "PX", "60000"]).await;
    c.cmd(&["SET", "ttlkey", "2", "KEEPTTL"]).await;
    let pttl = int(&c.cmd(&["PTTL", "ttlkey"]).await);
    assert!(pttl > 0 && pttl <= 60000, "pttl={pttl}");
    c.cmd(&["SET", "ttlkey", "3"]).await;
    assert_eq!(int(&c.cmd(&["PTTL", "ttlkey"]).await), -1);

    // SET ... GET against a hash is a type error.
    c.cmd(&["HSET", "h", "f", "v"]).await;
    let e = c.cmd(&["SET", "h", "x", "GET"]).await;
    assert!(err_text(&e).starts_with("WRONGTYPE"));
    // ...but plain SET overwrites any type.
    assert_eq!(
        c.cmd(&["SET", "h", "now-a-string"]).await,
        RespValue::simple("OK")
    );
    assert_eq!(c.cmd(&["TYPE", "h"]).await, RespValue::simple("string"));
}

#[tokio::test]
async fn expiry_semantics() {
    let dir = temp_dir("expiry");
    let (addr, _h) = start_in(&dir, false).await;
    let mut c = Client::connect(addr).await;

    c.cmd(&["SET", "temp", "x", "PX", "50"]).await;
    assert_eq!(text(&c.cmd(&["GET", "temp"]).await).as_deref(), Some("x"));
    sleep(Duration::from_millis(120)).await;
    assert_eq!(bulk(&c.cmd(&["GET", "temp"]).await), None);
    assert_eq!(int(&c.cmd(&["TTL", "temp"]).await), -2);

    // Absolute expiry in the past: write succeeds, key is gone.
    c.cmd(&["SET", "gone", "old"]).await;
    c.cmd(&["SET", "gone", "new", "EXAT", "1"]).await;
    assert_eq!(bulk(&c.cmd(&["GET", "gone"]).await), None);

    // EXPIRE condition flags.
    c.cmd(&["SET", "a", "1"]).await;
    assert_eq!(int(&c.cmd(&["EXPIRE", "a", "100", "NX"]).await), 1);
    assert_eq!(int(&c.cmd(&["EXPIRE", "a", "5", "NX"]).await), 0);
    let ttl = int(&c.cmd(&["TTL", "a"]).await);
    assert!((1..=100).contains(&ttl), "ttl={ttl}");
    assert_eq!(int(&c.cmd(&["PERSIST", "a"]).await), 1);
    assert_eq!(int(&c.cmd(&["PERSIST", "a"]).await), 0);
    assert_eq!(int(&c.cmd(&["PTTL", "a"]).await), -1);

    // GETEX/GETDEL.
    c.cmd(&["SET", "gx", "1"]).await;
    assert_eq!(
        text(&c.cmd(&["GETEX", "gx", "EX", "100"]).await).as_deref(),
        Some("1")
    );
    assert!(int(&c.cmd(&["TTL", "gx"]).await) > 0);
    assert_eq!(text(&c.cmd(&["GETDEL", "gx"]).await).as_deref(), Some("1"));
    assert_eq!(bulk(&c.cmd(&["GET", "gx"]).await), None);

    // Relative expiry <= 0 is rejected for SET ... EX.
    let e = c.cmd(&["SET", "bad", "x", "EX", "0"]).await;
    assert!(err_text(&e).contains("invalid expire time"));
}

#[tokio::test]
async fn integer_and_float_commands() {
    let dir = temp_dir("numbers");
    let (addr, _h) = start_in(&dir, false).await;
    let mut c = Client::connect(addr).await;

    assert_eq!(int(&c.cmd(&["INCR", "n"]).await), 1);
    assert_eq!(int(&c.cmd(&["INCRBY", "n", "41"]).await), 42);
    assert_eq!(int(&c.cmd(&["DECRBY", "n", "2"]).await), 40);
    assert_eq!(int(&c.cmd(&["DECR", "n"]).await), 39);

    c.cmd(&["SET", "word", "abc"]).await;
    assert!(err_text(&c.cmd(&["INCR", "word"]).await).contains("not an integer"));
    c.cmd(&["SET", "big", "9223372036854775807"]).await;
    assert!(err_text(&c.cmd(&["INCR", "big"]).await).contains("overflow"));

    assert_eq!(
        text(&c.cmd(&["INCRBYFLOAT", "f", "1.5"]).await).as_deref(),
        Some("1.5")
    );
    assert_eq!(
        text(&c.cmd(&["INCRBYFLOAT", "f", "0.25"]).await).as_deref(),
        Some("1.75")
    );
    assert_eq!(
        text(&c.cmd(&["INCRBYFLOAT", "f", "-1.75"]).await).as_deref(),
        Some("0")
    );

    // INCR preserves TTL.
    c.cmd(&["SET", "tk", "10", "EX", "100"]).await;
    c.cmd(&["INCR", "tk"]).await;
    assert!(int(&c.cmd(&["TTL", "tk"]).await) > 0);
    assert_eq!(int(&c.cmd(&["STRLEN", "tk"]).await), 2);
}

#[tokio::test]
async fn hashes_and_lists() {
    let dir = temp_dir("collections");
    let (addr, _h) = start_in(&dir, false).await;
    let mut c = Client::connect(addr).await;

    assert_eq!(int(&c.cmd(&["HSET", "h", "a", "1", "b", "2"]).await), 2);
    assert_eq!(int(&c.cmd(&["HSET", "h", "a", "9"]).await), 0);
    assert_eq!(
        text(&c.cmd(&["HGET", "h", "a"]).await).as_deref(),
        Some("9")
    );
    assert_eq!(int(&c.cmd(&["HLEN", "h"]).await), 2);
    assert_eq!(int(&c.cmd(&["HINCRBY", "h", "b", "10"]).await), 12);
    let all = c.cmd(&["HGETALL", "h"]).await;
    assert_eq!(arr(&all).len(), 4);
    assert_eq!(int(&c.cmd(&["HDEL", "h", "a", "nope"]).await), 1);
    assert_eq!(int(&c.cmd(&["HEXISTS", "h", "a"]).await), 0);

    c.cmd(&["LPUSH", "l", "b"]).await;
    c.cmd(&["LPUSH", "l", "a"]).await;
    c.cmd(&["RPUSH", "l", "c", "d"]).await;
    let range = c.cmd(&["LRANGE", "l", "0", "-1"]).await;
    let vals: Vec<String> = arr(&range).iter().map(|v| text(v).unwrap()).collect();
    assert_eq!(vals, vec!["a", "b", "c", "d"]);
    assert_eq!(
        text(&c.cmd(&["LINDEX", "l", "-1"]).await).as_deref(),
        Some("d")
    );
    assert_eq!(text(&c.cmd(&["LPOP", "l"]).await).as_deref(), Some("a"));
    let popped = c.cmd(&["RPOP", "l", "2"]).await;
    let vals: Vec<String> = arr(&popped).iter().map(|v| text(v).unwrap()).collect();
    assert_eq!(vals, vec!["d", "c"]);
    assert_eq!(int(&c.cmd(&["LLEN", "l"]).await), 1);
    c.cmd(&["LSET", "l", "0", "z"]).await;
    assert!(err_text(&c.cmd(&["LSET", "l", "5", "z"]).await).contains("out of range"));

    // Wrong-type errors across families.
    c.cmd(&["SET", "s", "x"]).await;
    assert!(err_text(&c.cmd(&["HGET", "s", "f"]).await).starts_with("WRONGTYPE"));
    assert!(err_text(&c.cmd(&["LPUSH", "s", "x"]).await).starts_with("WRONGTYPE"));
    assert!(err_text(&c.cmd(&["GET", "h"]).await).starts_with("WRONGTYPE"));

    // Empty collections disappear.
    c.cmd(&["LPOP", "l"]).await;
    assert_eq!(c.cmd(&["TYPE", "l"]).await, RespValue::simple("none"));
}

#[tokio::test]
async fn pubsub_channels_patterns_and_mode_rules() {
    let dir = temp_dir("pubsub");
    let (addr, _h) = start_in(&dir, false).await;
    let mut sub = Client::connect(addr).await;
    let mut pubc = Client::connect(addr).await;

    let confirm = sub.cmd(&["SUBSCRIBE", "chan1"]).await;
    assert_eq!(arr(&confirm)[0], RespValue::bulk_str("subscribe"));
    assert_eq!(int(&arr(&confirm)[2]), 1);
    let confirm = sub.cmd(&["PSUBSCRIBE", "news.*"]).await;
    assert_eq!(arr(&confirm)[0], RespValue::bulk_str("psubscribe"));
    assert_eq!(int(&arr(&confirm)[2]), 2);

    assert_eq!(int(&pubc.cmd(&["PUBLISH", "chan1", "hello"]).await), 1);
    let msg = sub.read_reply().await;
    let parts: Vec<String> = arr(&msg).iter().map(|v| text(v).unwrap()).collect();
    assert_eq!(parts, vec!["message", "chan1", "hello"]);

    assert_eq!(int(&pubc.cmd(&["PUBLISH", "news.tech", "story"]).await), 1);
    let msg = sub.read_reply().await;
    let parts: Vec<String> = arr(&msg).iter().map(|v| text(v).unwrap()).collect();
    assert_eq!(parts, vec!["pmessage", "news.*", "news.tech", "story"]);

    assert_eq!(int(&pubc.cmd(&["PUBLISH", "nobody", "x"]).await), 0);
    let numsub = pubc.cmd(&["PUBSUB", "NUMSUB", "chan1"]).await;
    assert_eq!(int(&arr(&numsub)[1]), 1);
    assert_eq!(int(&pubc.cmd(&["PUBSUB", "NUMPAT"]).await), 1);
    let channels = pubc.cmd(&["PUBSUB", "CHANNELS"]).await;
    assert_eq!(arr(&channels).len(), 1);

    // Non-pub/sub commands are refused while subscribed.
    let e = sub.cmd(&["GET", "k"]).await;
    assert!(err_text(&e).contains("only (P|S)SUBSCRIBE"));
    // PING is allowed and answers with a pong frame.
    let pong = sub.cmd(&["PING", "yo"]).await;
    assert_eq!(text(&arr(&pong)[0]).as_deref(), Some("pong"));

    sub.cmd(&["UNSUBSCRIBE", "chan1"]).await;
    sub.cmd(&["PUNSUBSCRIBE"]).await;
    assert_eq!(int(&pubc.cmd(&["PUBLISH", "chan1", "bye"]).await), 0);
    assert_eq!(
        pubc.cmd(&["SET", "after", "ok"]).await,
        RespValue::simple("OK")
    );
    assert_eq!(
        text(&sub.cmd(&["GET", "after"]).await).as_deref(),
        Some("ok")
    );
}

#[tokio::test]
async fn persistence_survives_restart_and_bgsave() {
    let dir = temp_dir("persist");
    let (addr, h1) = start_in(&dir, true).await;
    {
        let mut c = Client::connect(addr).await;
        c.cmd(&["SET", "persist-a", "alpha"]).await;
        c.cmd(&["HSET", "persist-h", "f1", "v1"]).await;
        c.cmd(&["RPUSH", "persist-l", "e1", "e2"]).await;
        c.cmd(&["SET", "persist-exp", "soon", "PX", "60000"]).await;
        c.cmd(&["INCR", "persist-n"]).await;
        c.cmd(&["SET", "will-expire", "x", "PX", "30"]).await;
        // Synchronous snapshot rewrite.
        assert_eq!(c.cmd(&["SAVE"]).await, RespValue::simple("OK"));
        let bg = c.cmd(&["BGSAVE"]).await;
        assert_eq!(bg, RespValue::simple("Background saving started"));
        // Wait for the background rewrite to update LASTSAVE (or settle).
        let before = int(&c.cmd(&["LASTSAVE"]).await);
        let _ = before;
        sleep(Duration::from_millis(300)).await;
    }
    h1.abort();
    sleep(Duration::from_millis(50)).await;

    // A short-lived key written after SAVE/BGSAVE must not outlive its TTL.
    let (addr2, _h2) = start_in(&dir, true).await;
    let mut c = Client::connect(addr2).await;
    assert_eq!(
        text(&c.cmd(&["GET", "persist-a"]).await).as_deref(),
        Some("alpha")
    );
    assert_eq!(
        text(&c.cmd(&["HGET", "persist-h", "f1"]).await).as_deref(),
        Some("v1")
    );
    let list = c.cmd(&["LRANGE", "persist-l", "0", "-1"]).await;
    assert_eq!(arr(&list).len(), 2);
    assert_eq!(
        text(&c.cmd(&["GET", "persist-n"]).await).as_deref(),
        Some("1")
    );
    let pttl = int(&c.cmd(&["PTTL", "persist-exp"]).await);
    assert!(pttl > 0 && pttl <= 60000, "pttl={pttl}");
    sleep(Duration::from_millis(60)).await;
    assert_eq!(bulk(&c.cmd(&["GET", "will-expire"]).await), None);
}

#[tokio::test]
async fn inline_commands_pipelining_and_partial_frames() {
    let dir = temp_dir("framing");
    let (addr, _h) = start_in(&dir, false).await;
    let mut c = Client::connect(addr).await;

    // Inline (telnet-style) commands.
    c.raw(b"PING\r\n").await;
    assert_eq!(c.read_reply().await, RespValue::simple("PONG"));
    c.raw(b"SET greeting \"hello world\"\r\n").await;
    assert_eq!(c.read_reply().await, RespValue::simple("OK"));
    assert_eq!(
        text(&c.cmd(&["GET", "greeting"]).await).as_deref(),
        Some("hello world")
    );

    // Pipelining: two commands in a single write.
    c.raw(b"*1\r\n$4\r\nPING\r\n*1\r\n$4\r\nPING\r\n").await;
    assert_eq!(c.read_reply().await, RespValue::simple("PONG"));
    assert_eq!(c.read_reply().await, RespValue::simple("PONG"));

    // A command split across writes must be reassembled.
    c.raw(b"*3\r\n$3\r\nSET\r\n$5\r\nsplit").await;
    sleep(Duration::from_millis(30)).await;
    c.raw(b"\r\n$5\r\nvalue\r\n").await;
    assert_eq!(c.read_reply().await, RespValue::simple("OK"));
    assert_eq!(
        text(&c.cmd(&["GET", "split"]).await).as_deref(),
        Some("value")
    );
}

#[tokio::test]
async fn keys_scan_flush_and_info() {
    let dir = temp_dir("keys");
    let (addr, _h) = start_in(&dir, false).await;
    let mut c = Client::connect(addr).await;

    for k in ["user:1", "user:2", "admin:1"] {
        c.cmd(&["SET", k, "v"]).await;
    }
    let keys = c.cmd(&["KEYS", "user:*"]).await;
    let vals: Vec<String> = arr(&keys).iter().map(|v| text(v).unwrap()).collect();
    assert_eq!(vals, vec!["user:1", "user:2"]);

    // Walk SCAN until the cursor returns to 0.
    let mut seen: Vec<String> = Vec::new();
    let mut cursor = "0".to_string();
    loop {
        let page = c.cmd(&["SCAN", &cursor, "COUNT", "2"]).await;
        cursor = text(&arr(&page)[0]).unwrap();
        for item in arr(&arr(&page)[1]) {
            seen.push(text(item).unwrap());
        }
        if cursor == "0" {
            break;
        }
    }
    seen.sort();
    assert_eq!(seen, vec!["admin:1", "user:1", "user:2"]);

    let info = c.cmd(&["INFO"]).await;
    let info_text = text(&info).unwrap();
    assert!(info_text.contains("redis_version:"));
    assert!(info_text.contains("db0:keys=3"));

    assert_eq!(c.cmd(&["FLUSHALL"]).await, RespValue::simple("OK"));
    assert_eq!(int(&c.cmd(&["DBSIZE"]).await), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_clients_increment_atomically() {
    let dir = temp_dir("concurrent");
    let (addr, _h) = start_in(&dir, false).await;

    let mut handles = Vec::new();
    for _ in 0..8 {
        handles.push(tokio::spawn(async move {
            let mut c = Client::connect(addr).await;
            for _ in 0..50 {
                let reply = c.cmd(&["INCR", "counter"]).await;
                assert!(matches!(reply, RespValue::Integer(_)));
            }
        }));
    }
    for h in handles {
        h.await.unwrap();
    }
    let mut c = Client::connect(addr).await;
    assert_eq!(
        text(&c.cmd(&["GET", "counter"]).await).as_deref(),
        Some("400")
    );
}
