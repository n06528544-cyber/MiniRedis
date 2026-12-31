//! MiniRedis: a concurrent, Redis-compatible key-value server.
//!
//! Modules:
//! - [`resp`] — RESP2 wire encoding/decoding (incremental parser, inline
//!   commands, pipelining).
//! - [`store`] — in-memory data with lazy + swept expiry.
//! - [`commands`] — command dispatch; returns normalised AOF mutations.
//! - [`pubsub`] — channel/pattern subscription hub over a broadcast channel.
//! - [`persistence`] — append-only file: replay on startup, rewrite on
//!   `BGSAVE`/`SAVE`.
//! - [`server`] — Tokio TCP server, one task per connection.

pub mod commands;
pub mod persistence;
pub mod pubsub;
pub mod resp;
pub mod server;
pub mod store;
