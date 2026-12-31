# MiniRedis

A Redis-compatible key-value server built from scratch in Rust — concurrent
clients over TCP, the RESP wire protocol, key expiry, append-only-file
persistence that survives restarts (and `kill -9`), and pub/sub messaging.

```
$ cargo run --release -- --port 6379 --dir ./data
MiniRedis ready. Listening on 127.0.0.1:6379 (dir: ./data)

$ redis-cli SET greeting "hello world"
OK
$ redis-cli GET greeting
"hello world"
$ redis-cli PEXPIRE greeting 60000
(integer) 1
```

## Features

- **RESP2 protocol** — incremental parser handling commands split across
  packets, pipelining (many commands per write), inline/telnet commands,
  binary-safe bulk strings, and protocol-error handling.
- **Concurrency** — one Tokio task per connection; commands execute under a
  single state lock (the same isolation model as real Redis), so multi-key
  commands are atomic while network I/O stays fully concurrent.
- **Data types** — strings, hashes and lists with the usual command sets.
- **Expiry** — lazy expiry on access plus a periodic sweeper; `SET`
  options (`EX/PX/EXAT/PXAT/NX/XX/GET/KEEPTTL`), `EXPIRE` condition flags
  (`NX/XX/GT/LT`), `GETEX`, `GETDEL`, `TTL/PTTL/PERSIST`.
- **Persistence (AOF)** — every mutation is appended to an append-only
  file in normalised form (relative timeouts become absolute deadlines),
  so replay after a restart reconstructs the exact dataset. `SAVE` /
  `BGSAVE` rewrite the file as a compact snapshot (`SET`/`HSET`/`RPUSH` +
  `PEXPIREAT`) via write-to-temp + fsync + atomic rename.
- **Pub/sub** — `SUBSCRIBE`/`PSUBSCRIBE` with pattern matching, `PUBLISH`
  receiver counting, `PUBSUB CHANNELS/NUMSUB/NUMPAT`, and Redis's
  subscribed-mode command restrictions.
- **Server commands** — `INFO`, `TIME`, `ROLE`, `LASTSAVE`, `COMMAND`,
  `CONFIG GET`, `SCAN`, `OBJECT`, `MEMORY USAGE`, … so real `redis-cli`
  works against it (RESP2).

## Quick start

```bash
cargo build --release
./target/release/miniredis --port 6379 --dir ./data
```

Then talk to it with `redis-cli`, any Redis client library, `nc`, or a
raw socket (it speaks plain RESP):

```bash
printf 'SET hello world\r\nGET hello\r\n' | nc 127.0.0.1 6379
```

## Configuration

Flags (a Redis-style `key value` config file may be passed positionally;
flags override it):

| Flag | Default | Meaning |
| --- | --- | --- |
| `--port N` | `6379` | TCP port |
| `--bind ADDR` | `127.0.0.1` | listen address |
| `--dir PATH` | `.` | directory holding the AOF |
| `--appendonly yes\|no` | `yes` | enable AOF persistence |
| `--appendfsync POL` | `everysec` | `always` \| `everysec` \| `no` |
| `--appendfilename NAME` | `appendonly.aof` | AOF file name |

Writes always reach the OS immediately (so a process crash loses nothing
that was acknowledged); the fsync policy governs survival of OS/power
failure, exactly like Redis's `appendfsync`.

## Commands

**Strings:** `SET` (with `EX/PX/EXAT/PXAT/NX/XX/GET/KEEPTTL`), `GET`,
`GETSET`, `GETDEL`, `GETEX`, `MSET`, `MGET`, `SETNX`, `SETEX`, `PSETEX`,
`APPEND`, `STRLEN`, `INCR`, `INCRBY`, `DECR`, `DECRBY`, `INCRBYFLOAT`

**Hashes:** `HSET`, `HSETNX`, `HMSET`, `HGET`, `HMGET`, `HDEL`, `HEXISTS`,
`HGETALL`, `HLEN`, `HKEYS`, `HVALS`, `HINCRBY`, `HINCRBYFLOAT`, `HSTRLEN`

**Lists:** `LPUSH`, `RPUSH`, `LPUSHX`, `RPUSHX`, `LPOP`, `RPOP`, `LRANGE`,
`LLEN`, `LINDEX`, `LSET`, `LINSERT`, `LREM`, `LTRIM`

**Generic:** `DEL`, `UNLINK`, `EXISTS`, `TYPE`, `KEYS`, `SCAN`, `RENAME`,
`RENAMENX`, `EXPIRE`, `PEXPIRE`, `EXPIREAT`, `PEXPIREAT`, `TTL`, `PTTL`,
`PERSIST`, `TOUCH`, `RANDOMKEY`, `DBSIZE`, `FLUSHALL`, `FLUSHDB`

**Pub/sub:** `SUBSCRIBE`, `UNSUBSCRIBE`, `PSUBSCRIBE`, `PUNSUBSCRIBE`,
`PUBLISH`, `PUBSUB`

**Connection/server:** `PING`, `ECHO`, `QUIT`, `RESET`, `SELECT` (db 0
only), `AUTH` (reports no password configured), `HELLO`, `INFO`, `TIME`,
`ROLE`, `LASTSAVE`, `SAVE`, `BGSAVE`, `COMMAND`, `CLIENT`, `CONFIG`,
`OBJECT`, `MEMORY`

## Persistence: how it works

1. On each mutating command, the server appends the *normalised* command
   to `appendonly.aof` before replying: `SET k v EX 10` becomes
   `SET k v PXAT <unix-ms>`, `GETDEL` becomes `DEL`, a conditional `SET`
   that succeeded becomes an unconditional `SET`, and so on.
2. On startup the file is replayed through the normal command path.
   Keys whose (absolute) deadline passed while the server was down are
   simply expired on load. A torn final record from a crash mid-write
   stops replay cleanly without losing earlier data.
3. `BGSAVE` rewrites the AOF from a snapshot of the live dataset into a
   temp file, fsyncs it, and atomically renames it over the old AOF
   (all under the state lock, so no acknowledged write can be lost).

Try it:

```bash
redis-cli SET durable yes
kill -9 %1                      # not even a graceful shutdown
./target/release/miniredis --dir ./data
redis-cli GET durable           # -> "yes"
```

## Pub/sub example

```bash
# terminal 1
redis-cli SUBSCRIBE alerts

# terminal 2
redis-cli PUBLISH alerts "disk almost full"
# terminal 1:  message alerts "disk almost full"
```

## Architecture

```
                ┌─────────────┐   one task per conn   ┌──────────────────┐
   TCP client ─▶│  server.rs  │ ────────────────────▶ │ commands.rs      │
                │ resp parser │   RESP / inline cmds  │ dispatch + AOF   │
                └─────────────┘                       │ normalisation    │
                       ▲                              └────────┬─────────┘
                       │ pub/sub frames                        │ lock
                ┌──────┴──────┐                        ┌────────▼─────────┐
                │  pubsub.rs  │  broadcast channel     │ store.rs + AOF   │
                │  (hub)      │                        │ (persistence.rs) │
                └─────────────┘                        └──────────────────┘
```

- `src/resp.rs` — RESP2 value type, encoder, incremental parser, inline
  command splitter (quotes/escapes).
- `src/store.rs` — `HashMap<key, Entry>` with lazy + swept expiry and
  glob matching (`* ? [..] \escape`).
- `src/commands.rs` — every command, its arity/type checking, Redis-style
  error messages, reply values, and AOF propagation commands.
- `src/pubsub.rs` — broadcast hub + subscription registry (backs
  `PUBSUB NUMSUB` etc.).
- `src/persistence.rs` — AOF append, replay, and snapshot rewriting.
- `src/server.rs` — accept loop, per-connection `select!` over reads and
  pub/sub delivery, subscribed-mode rules, `SAVE`/`BGSAVE` handling.

## Testing & benchmarking

```bash
cargo test            # unit tests (RESP parser, glob, expiry) +
                      # end-to-end TCP tests (commands, pub/sub,
                      # persistence across restart, concurrency)
cargo run --release --example bench
cargo run --release --example bench -- --clients 8 --ops 5000 --pipeline 32
cargo run --release --example bench -- --addr 127.0.0.1:6379   # external server
```

Example output from the development sandbox (in-process server, loopback,
mixed SET/GET/INCRBY):

```
8000 commands in 0.08s  = ~98,000 ops/sec   (request-reply, 4 clients)
40000 commands in 0.09s = ~420,000 ops/sec  (pipelined x32, 8 clients)
```

CI (`.github/workflows/ci.yml`) runs `cargo fmt --check`,
`cargo clippy --all-targets -- -D warnings`, the test suite, and a release
build on every push/PR.

## Limitations

Deliberate scope cuts for a from-scratch implementation:

- Single database (`SELECT` only accepts 0); no keyspace notifications,
  replication, clustering, ACLs/auth, TLS, or blocking commands
  (`BLPOP` etc.).
- RESP2 only (`HELLO` advertises proto 2), strings/hashes/lists only
  (no sets, sorted sets, streams, …).
- `SCAN` pages over a freshly sorted key list per call, and a few
  introspection commands (`CLIENT`, `CONFIG`) are permissive stubs.
- `Cargo.lock` is not committed; builds resolve `tokio = "1"` by semver.

## License

MIT — see [LICENSE](LICENSE).
