//! Command dispatch.
//!
//! [`execute`] runs one command against the store and returns both the
//! reply to send and, for mutations, the *normalised* command to append to
//! the AOF. Normalisation makes replay deterministic no matter when it
//! happens: relative expiry (`EX 10`) becomes an absolute deadline
//! (`PXAT <unix-ms>`), `GETDEL` becomes `DEL`, a successful `SET ... NX`
//! becomes a plain unconditional `SET`, and so on. Read-only commands and
//! `PUBLISH` never propagate.
//!
//! The same function serves live traffic and AOF replay (`hub`/`conn_id`
//! are `None` during replay).

use std::collections::VecDeque;

use crate::pubsub::PubSubHub;
use crate::resp::RespValue;
use crate::store::{glob_match, now_ms, Entry, Store, Value};

pub struct ExecOutcome {
    pub reply: RespValue,
    /// Additional reply frames to write after `reply`. Used by
    /// SUBSCRIBE-family commands, which emit one confirmation frame per
    /// channel/pattern from a single command.
    pub extra_replies: Vec<RespValue>,
    /// Normalised mutating command to persist, if any.
    pub propagate: Option<Vec<Vec<u8>>>,
    /// Close the connection after sending the reply (QUIT).
    pub close: bool,
}

impl ExecOutcome {
    pub fn reply(reply: RespValue) -> Self {
        ExecOutcome {
            reply,
            extra_replies: Vec::new(),
            propagate: None,
            close: false,
        }
    }
    pub fn propagated(reply: RespValue, args: Vec<Vec<u8>>) -> Self {
        ExecOutcome {
            reply,
            extra_replies: Vec::new(),
            propagate: Some(args),
            close: false,
        }
    }
    fn frames(mut frames: Vec<RespValue>) -> Self {
        let first = if frames.is_empty() {
            RespValue::nil_bulk()
        } else {
            frames.remove(0)
        };
        ExecOutcome {
            reply: first,
            extra_replies: frames,
            propagate: None,
            close: false,
        }
    }
}

type CmdResult = ExecOutcome;

fn err(msg: &str) -> RespValue {
    RespValue::error(msg.to_string())
}
fn wrong_args(cmd: &str) -> RespValue {
    err(&format!(
        "ERR wrong number of arguments for '{cmd}' command"
    ))
}
fn syntax_err() -> RespValue {
    err("ERR syntax error")
}
fn wrong_type() -> RespValue {
    err("WRONGTYPE Operation against a key holding the wrong kind of value")
}
fn not_int() -> RespValue {
    err("ERR value is not an integer or out of range")
}
fn not_float() -> RespValue {
    err("ERR value is not a valid float")
}
fn overflow() -> RespValue {
    err("ERR increment or decrement would overflow")
}
fn ok() -> RespValue {
    RespValue::simple("OK")
}
fn int(n: i64) -> RespValue {
    RespValue::Integer(n)
}
fn bulk_or_nil(v: Option<Vec<u8>>) -> RespValue {
    match v {
        Some(bytes) => RespValue::bulk(bytes),
        None => RespValue::nil_bulk(),
    }
}

/// Strict integer parsing (compatible with Redis' `string2ll`): optional
/// minus, digits only, no leading zeros, no whitespace, no `+`.
pub fn parse_i64_strict(bytes: &[u8]) -> Option<i64> {
    let text = std::str::from_utf8(bytes).ok()?;
    if text.is_empty() {
        return None;
    }
    let digits = text.strip_prefix('-').unwrap_or(text);
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    if digits.len() > 1 && digits.starts_with('0') {
        return None;
    }
    if text == "-0" {
        return None;
    }
    text.parse::<i64>().ok()
}

fn parse_float(bytes: &[u8]) -> Option<f64> {
    let text = std::str::from_utf8(bytes).ok()?;
    if text.is_empty() || text.trim() != text {
        return None;
    }
    match text.parse::<f64>() {
        Ok(v) if v.is_finite() => Some(v),
        _ => None,
    }
}

/// Format a float the way INCRBYFLOAT does: no trailing zeros, no `-0`.
fn format_float(v: f64) -> String {
    if v == 0.0 {
        return "0".to_string();
    }
    let mut s = format!("{v:.17}");
    if s.contains('.') {
        while s.ends_with('0') {
            s.pop();
        }
        if s.ends_with('.') {
            s.pop();
        }
    }
    if s == "-0" {
        "0".to_string()
    } else {
        s
    }
}

/// Clone of a live entry, or None (expired entries are purged).
fn live_entry(store: &mut Store, key: &[u8]) -> Option<Entry> {
    store.get_mut(key).cloned()
}

/// The string at `key`: `Ok(Some)`, `Ok(None)` when missing,
/// `Err(reply)` on wrong type.
fn string_value(store: &mut Store, key: &[u8]) -> Result<Option<Vec<u8>>, RespValue> {
    match live_entry(store, key) {
        None => Ok(None),
        Some(entry) => match entry.value {
            Value::String(s) => Ok(Some(s)),
            _ => Err(wrong_type()),
        },
    }
}

const COMMAND_NAMES: &[&str] = &[
    "ping",
    "echo",
    "quit",
    "auth",
    "select",
    "reset",
    "hello",
    "command",
    "client",
    "config",
    "del",
    "exists",
    "type",
    "unlink",
    "touch",
    "keys",
    "scan",
    "randomkey",
    "rename",
    "renamenx",
    "expire",
    "pexpire",
    "expireat",
    "pexpireat",
    "ttl",
    "pttl",
    "persist",
    "flushall",
    "flushdb",
    "dbsize",
    "set",
    "get",
    "getset",
    "getdel",
    "getex",
    "mset",
    "mget",
    "setnx",
    "setex",
    "psetex",
    "append",
    "strlen",
    "incr",
    "incrby",
    "decr",
    "decrby",
    "incrbyfloat",
    "hset",
    "hsetnx",
    "hmset",
    "hget",
    "hmget",
    "hdel",
    "hexists",
    "hgetall",
    "hlen",
    "hkeys",
    "hvals",
    "hincrby",
    "hincrbyfloat",
    "hstrlen",
    "lpush",
    "rpush",
    "lpushx",
    "rpushx",
    "lpop",
    "rpop",
    "lrange",
    "llen",
    "lindex",
    "lset",
    "linsert",
    "lrem",
    "ltrim",
    "subscribe",
    "unsubscribe",
    "psubscribe",
    "punsubscribe",
    "publish",
    "pubsub",
    "info",
    "time",
    "role",
    "lastsave",
    "save",
    "bgsave",
    "object",
    "memory",
];

/// Commands allowed while a client is in subscribed mode.
pub fn allowed_when_subscribed(cmd_lower: &str) -> bool {
    matches!(
        cmd_lower,
        "subscribe" | "unsubscribe" | "psubscribe" | "punsubscribe" | "ping" | "quit" | "reset"
    )
}

/// Execute one command. `args[0]` is the command name.
pub fn execute(
    store: &mut Store,
    args: &[Vec<u8>],
    hub: Option<&PubSubHub>,
    conn_id: Option<u64>,
) -> CmdResult {
    store.total_commands += 1;
    if args.is_empty() {
        return CmdResult::reply(RespValue::empty_array());
    }
    let name = String::from_utf8_lossy(&args[0]).to_ascii_lowercase();
    let cmd = name.as_str();
    let a = &args[1..];

    match cmd {
        // ---------- connection / server ----------
        "ping" => cmd_ping(store, a, hub, conn_id),
        "echo" => {
            if a.len() != 1 {
                CmdResult::reply(wrong_args(cmd))
            } else {
                CmdResult::reply(RespValue::bulk(a[0].clone()))
            }
        }
        "quit" => {
            let mut out = CmdResult::reply(ok());
            out.close = true;
            out
        }
        "auth" => {
            if a.is_empty() || a.len() > 2 {
                CmdResult::reply(wrong_args(cmd))
            } else {
                CmdResult::reply(err(
                    "ERR AUTH <password> called without any password configured for the default user. Are you sure that your configuration is correct?",
                ))
            }
        }
        "select" => {
            if a.len() != 1 {
                CmdResult::reply(wrong_args(cmd))
            } else {
                match parse_i64_strict(&a[0]) {
                    Some(0) => CmdResult::reply(ok()),
                    Some(_) => CmdResult::reply(err("ERR DB index is out of range")),
                    None => CmdResult::reply(not_int()),
                }
            }
        }
        "reset" => {
            if let (Some(hub), Some(id)) = (hub, conn_id) {
                hub.clear_connection(id);
            }
            CmdResult::reply(ok())
        }
        "hello" => {
            // We speak RESP2 only; advertise that politely.
            CmdResult::reply(RespValue::array(vec![
                RespValue::bulk_str("server"),
                RespValue::bulk_str("miniredis"),
                RespValue::bulk_str("version"),
                RespValue::bulk_str(env!("CARGO_PKG_VERSION")),
                RespValue::bulk_str("proto"),
                RespValue::Integer(2),
                RespValue::bulk_str("mode"),
                RespValue::bulk_str("standalone"),
                RespValue::bulk_str("role"),
                RespValue::bulk_str("master"),
                RespValue::bulk_str("modules"),
                RespValue::empty_array(),
            ]))
        }
        "command" => cmd_command(a),
        "client" => {
            // redis-cli sends CLIENT SETINFO; accept subcommands silently.
            CmdResult::reply(ok())
        }
        "config" => cmd_config(a),
        "info" => CmdResult::reply(RespValue::bulk(info_text(store, hub, a))),
        "time" => {
            let now = now_ms();
            CmdResult::reply(RespValue::array(vec![
                RespValue::bulk_str(&(now / 1000).to_string()),
                RespValue::bulk_str(&format!("{:03}", now % 1000)),
            ]))
        }
        "role" => CmdResult::reply(RespValue::array(vec![
            RespValue::bulk_str("master"),
            RespValue::Integer(-1),
            RespValue::empty_array(),
        ])),
        "lastsave" => CmdResult::reply(int(store.last_save_secs)),
        "save" | "bgsave" => {
            // Handled by the server layer (needs file I/O); dispatch here
            // is only reached during AOF replay, where they're no-ops.
            if cmd == "bgsave" {
                CmdResult::reply(RespValue::simple("Background saving started"))
            } else {
                CmdResult::reply(ok())
            }
        }
        "object" => cmd_object(store, a),
        "memory" => {
            // MEMORY USAGE key
            if a.len() == 2 && a[0].eq_ignore_ascii_case(b"USAGE") {
                match live_entry(store, &a[1]) {
                    None => CmdResult::reply(RespValue::nil_bulk()),
                    Some(entry) => {
                        let size = match &entry.value {
                            Value::String(s) => s.len() as i64,
                            Value::Hash(h) => {
                                h.iter().map(|(f, v)| (f.len() + v.len()) as i64).sum()
                            }
                            Value::List(l) => l.iter().map(|v| v.len() as i64).sum(),
                        } + a[1].len() as i64
                            + 64;
                        CmdResult::reply(int(size))
                    }
                }
            } else {
                CmdResult::reply(err("ERR syntax error"))
            }
        }

        // ---------- generic keys ----------
        "del" | "unlink" => {
            if a.is_empty() {
                return CmdResult::reply(wrong_args(cmd));
            }
            let mut removed: i64 = 0;
            for key in a {
                if store.remove(key) {
                    removed += 1;
                }
            }
            if removed > 0 {
                CmdResult::propagated(int(removed), args.to_vec())
            } else {
                CmdResult::reply(int(0))
            }
        }
        "exists" => {
            if a.is_empty() {
                return CmdResult::reply(wrong_args(cmd));
            }
            let n = a.iter().filter(|k| store.contains(k)).count();
            CmdResult::reply(int(n as i64))
        }
        "touch" => {
            if a.is_empty() {
                return CmdResult::reply(wrong_args(cmd));
            }
            let n = a.iter().filter(|k| store.contains(k)).count();
            CmdResult::reply(int(n as i64))
        }
        "type" => {
            if a.len() != 1 {
                return CmdResult::reply(wrong_args(cmd));
            }
            let name = match live_entry(store, &a[0]) {
                None => "none".to_string(),
                Some(e) => e.value.type_name().to_string(),
            };
            CmdResult::reply(RespValue::simple(name))
        }
        "keys" => {
            if a.len() != 1 {
                return CmdResult::reply(wrong_args(cmd));
            }
            let mut keys: Vec<Vec<u8>> = store
                .keys()
                .into_iter()
                .filter(|k| glob_match(&a[0], k))
                .collect();
            keys.sort();
            CmdResult::reply(RespValue::array(
                keys.into_iter().map(RespValue::bulk).collect(),
            ))
        }
        "scan" => cmd_scan(store, a),
        "randomkey" => {
            let mut keys = store.keys();
            keys.sort();
            // Deterministic pick is fine for a mini server; real Redis is random.
            CmdResult::reply(match keys.first() {
                Some(k) => RespValue::bulk(k.clone()),
                None => RespValue::nil_bulk(),
            })
        }
        "rename" | "renamenx" => cmd_rename(store, a, cmd == "renamenx"),
        "expire" | "pexpire" | "expireat" | "pexpireat" => cmd_expire(store, a, cmd),
        "ttl" | "pttl" => {
            if a.len() != 1 {
                return CmdResult::reply(wrong_args(cmd));
            }
            match live_entry(store, &a[0]) {
                None => CmdResult::reply(int(-2)),
                Some(entry) => match entry.expires_at_ms {
                    None => CmdResult::reply(int(-1)),
                    Some(exp) => {
                        let remaining = (exp - now_ms()).max(0);
                        if cmd == "pttl" {
                            CmdResult::reply(int(remaining))
                        } else {
                            CmdResult::reply(int((remaining + 500) / 1000))
                        }
                    }
                },
            }
        }
        "persist" => {
            if a.len() != 1 {
                return CmdResult::reply(wrong_args(cmd));
            }
            match store.get_mut(&a[0]) {
                None => CmdResult::reply(int(0)),
                Some(entry) => {
                    if entry.expires_at_ms.take().is_some() {
                        CmdResult::propagated(int(1), args.to_vec())
                    } else {
                        CmdResult::reply(int(0))
                    }
                }
            }
        }
        "flushall" | "flushdb" => {
            if a.len() > 1 {
                return CmdResult::reply(wrong_args(cmd));
            }
            if let Some(opt) = a.first() {
                if !opt.eq_ignore_ascii_case(b"ASYNC") && !opt.eq_ignore_ascii_case(b"SYNC") {
                    return CmdResult::reply(syntax_err());
                }
            }
            store.clear();
            CmdResult::propagated(ok(), vec![b"FLUSHALL".to_vec()])
        }
        "dbsize" => CmdResult::reply(int(store.len() as i64)),

        // ---------- strings ----------
        "set" => cmd_set(store, a),
        "get" => {
            if a.len() != 1 {
                return CmdResult::reply(wrong_args(cmd));
            }
            match string_value(store, &a[0]) {
                Ok(v) => CmdResult::reply(bulk_or_nil(v)),
                Err(e) => CmdResult::reply(e),
            }
        }
        "getset" => {
            if a.len() != 2 {
                return CmdResult::reply(wrong_args(cmd));
            }
            match string_value(store, &a[0]) {
                Ok(old) => {
                    store.insert(a[0].clone(), Entry::new(Value::String(a[1].clone())));
                    CmdResult::propagated(
                        bulk_or_nil(old),
                        vec![b"SET".to_vec(), a[0].clone(), a[1].clone()],
                    )
                }
                Err(e) => CmdResult::reply(e),
            }
        }
        "getdel" => {
            if a.len() != 1 {
                return CmdResult::reply(wrong_args(cmd));
            }
            match string_value(store, &a[0]) {
                Ok(Some(old)) => {
                    store.remove(&a[0]);
                    CmdResult::propagated(RespValue::bulk(old), vec![b"DEL".to_vec(), a[0].clone()])
                }
                Ok(None) => CmdResult::reply(RespValue::nil_bulk()),
                Err(e) => CmdResult::reply(e),
            }
        }
        "getex" => cmd_getex(store, a),
        "mset" => {
            if a.is_empty() || a.len() % 2 != 0 {
                return CmdResult::reply(wrong_args(cmd));
            }
            for pair in a.chunks(2) {
                store.insert(pair[0].clone(), Entry::new(Value::String(pair[1].clone())));
            }
            CmdResult::propagated(ok(), args.to_vec())
        }
        "mget" => {
            if a.is_empty() {
                return CmdResult::reply(wrong_args(cmd));
            }
            let mut out = Vec::with_capacity(a.len());
            for key in a {
                match string_value(store, key) {
                    Ok(v) => out.push(bulk_or_nil(v)),
                    Err(_) => out.push(RespValue::nil_bulk()),
                }
            }
            CmdResult::reply(RespValue::array(out))
        }
        "setnx" => {
            if a.len() != 2 {
                return CmdResult::reply(wrong_args(cmd));
            }
            if store.contains(&a[0]) {
                CmdResult::reply(int(0))
            } else {
                store.insert(a[0].clone(), Entry::new(Value::String(a[1].clone())));
                CmdResult::propagated(int(1), args.to_vec())
            }
        }
        "setex" | "psetex" => {
            if a.len() != 3 {
                return CmdResult::reply(wrong_args(cmd));
            }
            let delta = match parse_i64_strict(&a[1]) {
                Some(n) if n > 0 => n,
                _ => return CmdResult::reply(not_int()),
            };
            let abs = if cmd == "setex" {
                now_ms().saturating_add(delta.saturating_mul(1000))
            } else {
                now_ms().saturating_add(delta)
            };
            store.insert(
                a[0].clone(),
                Entry {
                    value: Value::String(a[2].clone()),
                    expires_at_ms: Some(abs),
                },
            );
            CmdResult::propagated(
                ok(),
                vec![
                    b"SET".to_vec(),
                    a[0].clone(),
                    a[2].clone(),
                    b"PXAT".to_vec(),
                    abs.to_string().into_bytes(),
                ],
            )
        }
        "append" => {
            if a.len() != 2 {
                return CmdResult::reply(wrong_args(cmd));
            }
            match string_value(store, &a[0]) {
                Ok(old) => {
                    let mut value = old.unwrap_or_default();
                    value.extend_from_slice(&a[1]);
                    let len = value.len() as i64;
                    match store.get_mut(&a[0]) {
                        Some(entry) => entry.value = Value::String(value),
                        None => {
                            store.insert(a[0].clone(), Entry::new(Value::String(value)));
                        }
                    }
                    CmdResult::propagated(int(len), args.to_vec())
                }
                Err(e) => CmdResult::reply(e),
            }
        }
        "strlen" => {
            if a.len() != 1 {
                return CmdResult::reply(wrong_args(cmd));
            }
            match string_value(store, &a[0]) {
                Ok(Some(s)) => CmdResult::reply(int(s.len() as i64)),
                Ok(None) => CmdResult::reply(int(0)),
                Err(e) => CmdResult::reply(e),
            }
        }
        "incr" | "decr" => {
            if a.len() != 1 {
                return CmdResult::reply(wrong_args(cmd));
            }
            let delta = if cmd == "incr" { 1 } else { -1 };
            incrby(store, &a[0], delta, args.to_vec())
        }
        "incrby" | "decrby" => {
            if a.len() != 2 {
                return CmdResult::reply(wrong_args(cmd));
            }
            let Some(mut delta) = parse_i64_strict(&a[1]) else {
                return CmdResult::reply(not_int());
            };
            if cmd == "decrby" {
                match delta.checked_neg() {
                    Some(d) => delta = d,
                    None => return CmdResult::reply(not_int()),
                }
            }
            incrby(store, &a[0], delta, args.to_vec())
        }
        "incrbyfloat" => {
            if a.len() != 2 {
                return CmdResult::reply(wrong_args(cmd));
            }
            let Some(delta) = parse_float(&a[1]) else {
                return CmdResult::reply(not_float());
            };
            match string_value(store, &a[0]) {
                Ok(old) => {
                    let current = match &old {
                        None => 0.0,
                        Some(bytes) => match parse_float(bytes) {
                            Some(v) => v,
                            None => return CmdResult::reply(not_float()),
                        },
                    };
                    let result = current + delta;
                    if !result.is_finite() {
                        return CmdResult::reply(err(
                            "ERR increment would produce NaN or Infinity",
                        ));
                    }
                    let text = format_float(result);
                    match store.get_mut(&a[0]) {
                        Some(entry) => entry.value = Value::String(text.clone().into_bytes()),
                        None => {
                            store.insert(
                                a[0].clone(),
                                Entry::new(Value::String(text.clone().into_bytes())),
                            );
                        }
                    }
                    CmdResult::propagated(RespValue::bulk_str(&text), args.to_vec())
                }
                Err(e) => CmdResult::reply(e),
            }
        }

        // ---------- hashes ----------
        "hset" | "hmset" => cmd_hset(store, a, cmd),
        "hsetnx" => {
            if a.len() != 3 {
                return CmdResult::reply(wrong_args(cmd));
            }
            match hash_entry(store, &a[0], true) {
                Ok(mut hash) => {
                    if hash.contains_key(&a[1]) {
                        CmdResult::reply(int(0))
                    } else {
                        hash.insert(a[1].clone(), a[2].clone());
                        CmdResult::propagated(int(1), args.to_vec())
                    }
                }
                Err(e) => CmdResult::reply(e),
            }
        }
        "hget" => {
            if a.len() != 2 {
                return CmdResult::reply(wrong_args(cmd));
            }
            match hash_value(store, &a[0]) {
                Ok(Some(hash)) => CmdResult::reply(bulk_or_nil(hash.get(&a[1]).cloned())),
                Ok(None) => CmdResult::reply(RespValue::nil_bulk()),
                Err(e) => CmdResult::reply(e),
            }
        }
        "hmget" => {
            if a.len() < 2 {
                return CmdResult::reply(wrong_args(cmd));
            }
            match hash_value(store, &a[0]) {
                Ok(hash) => {
                    let out = a[1..]
                        .iter()
                        .map(|f| match &hash {
                            Some(h) => bulk_or_nil(h.get(f).cloned()),
                            None => RespValue::nil_bulk(),
                        })
                        .collect();
                    CmdResult::reply(RespValue::array(out))
                }
                Err(e) => CmdResult::reply(e),
            }
        }
        "hdel" => {
            if a.len() < 2 {
                return CmdResult::reply(wrong_args(cmd));
            }
            match hash_value(store, &a[0]) {
                Ok(Some(_)) => {
                    let mut removed = 0i64;
                    if let Some(entry) = store.get_mut(&a[0]) {
                        if let Value::Hash(hash) = &mut entry.value {
                            for f in &a[1..] {
                                if hash.remove(f).is_some() {
                                    removed += 1;
                                }
                            }
                        }
                    }
                    let empty = matches!(
                        store.get_mut(&a[0]).map(|e| &e.value),
                        Some(Value::Hash(h)) if h.is_empty()
                    );
                    if empty {
                        store.remove(&a[0]);
                    }
                    if removed > 0 {
                        CmdResult::propagated(int(removed), args.to_vec())
                    } else {
                        CmdResult::reply(int(0))
                    }
                }
                Ok(None) => CmdResult::reply(int(0)),
                Err(e) => CmdResult::reply(e),
            }
        }
        "hexists" => {
            if a.len() != 2 {
                return CmdResult::reply(wrong_args(cmd));
            }
            match hash_value(store, &a[0]) {
                Ok(Some(h)) => CmdResult::reply(int(if h.contains_key(&a[1]) { 1 } else { 0 })),
                Ok(None) => CmdResult::reply(int(0)),
                Err(e) => CmdResult::reply(e),
            }
        }
        "hgetall" | "hkeys" | "hvals" => {
            if a.len() != 1 {
                return CmdResult::reply(wrong_args(cmd));
            }
            match hash_value(store, &a[0]) {
                Ok(hash) => {
                    let mut out: Vec<RespValue> = Vec::new();
                    if let Some(h) = hash {
                        let mut fields: Vec<&Vec<u8>> = h.keys().collect();
                        fields.sort();
                        for f in fields {
                            if cmd != "hvals" {
                                out.push(RespValue::bulk(f.clone()));
                            }
                            if cmd != "hkeys" {
                                out.push(RespValue::bulk(h[f].clone()));
                            }
                        }
                    }
                    CmdResult::reply(RespValue::array(out))
                }
                Err(e) => CmdResult::reply(e),
            }
        }
        "hlen" => {
            if a.len() != 1 {
                return CmdResult::reply(wrong_args(cmd));
            }
            match hash_value(store, &a[0]) {
                Ok(Some(h)) => CmdResult::reply(int(h.len() as i64)),
                Ok(None) => CmdResult::reply(int(0)),
                Err(e) => CmdResult::reply(e),
            }
        }
        "hstrlen" => {
            if a.len() != 2 {
                return CmdResult::reply(wrong_args(cmd));
            }
            match hash_value(store, &a[0]) {
                Ok(Some(h)) => {
                    CmdResult::reply(int(h.get(&a[1]).map(|v| v.len() as i64).unwrap_or(0)))
                }
                Ok(None) => CmdResult::reply(int(0)),
                Err(e) => CmdResult::reply(e),
            }
        }
        "hincrby" => {
            if a.len() != 3 {
                return CmdResult::reply(wrong_args(cmd));
            }
            let Some(delta) = parse_i64_strict(&a[2]) else {
                return CmdResult::reply(not_int());
            };
            match hash_entry(store, &a[0], true) {
                Ok(mut hash) => {
                    let current = match hash.get(&a[1]) {
                        None => 0i64,
                        Some(bytes) => match parse_i64_strict(bytes) {
                            Some(v) => v,
                            None => return CmdResult::reply(not_int()),
                        },
                    };
                    match current.checked_add(delta) {
                        Some(result) => {
                            hash.insert(a[1].clone(), result.to_string().into_bytes());
                            CmdResult::propagated(int(result), args.to_vec())
                        }
                        None => CmdResult::reply(overflow()),
                    }
                }
                Err(e) => CmdResult::reply(e),
            }
        }
        "hincrbyfloat" => {
            if a.len() != 3 {
                return CmdResult::reply(wrong_args(cmd));
            }
            let Some(delta) = parse_float(&a[2]) else {
                return CmdResult::reply(not_float());
            };
            match hash_entry(store, &a[0], true) {
                Ok(mut hash) => {
                    let current = match hash.get(&a[1]) {
                        None => 0.0,
                        Some(bytes) => match parse_float(bytes) {
                            Some(v) => v,
                            None => return CmdResult::reply(not_float()),
                        },
                    };
                    let result = current + delta;
                    if !result.is_finite() {
                        return CmdResult::reply(err(
                            "ERR increment would produce NaN or Infinity",
                        ));
                    }
                    let text = format_float(result);
                    hash.insert(a[1].clone(), text.clone().into_bytes());
                    CmdResult::propagated(RespValue::bulk_str(&text), args.to_vec())
                }
                Err(e) => CmdResult::reply(e),
            }
        }

        // ---------- lists ----------
        "lpush" | "rpush" => cmd_push(store, a, cmd == "lpush", false),
        "lpushx" | "rpushx" => cmd_push(store, a, cmd == "lpushx", true),
        "lpop" | "rpop" => cmd_pop(store, a, cmd == "lpop"),
        "lrange" => {
            if a.len() != 3 {
                return CmdResult::reply(wrong_args(cmd));
            }
            let (Some(start), Some(stop)) = (parse_i64_strict(&a[1]), parse_i64_strict(&a[2]))
            else {
                return CmdResult::reply(not_int());
            };
            match list_value(store, &a[0]) {
                Ok(list) => {
                    let items = match list {
                        None => Vec::new(),
                        Some(l) => slice_range(&l, start, stop),
                    };
                    CmdResult::reply(RespValue::array(
                        items.into_iter().map(RespValue::bulk).collect(),
                    ))
                }
                Err(e) => CmdResult::reply(e),
            }
        }
        "llen" => {
            if a.len() != 1 {
                return CmdResult::reply(wrong_args(cmd));
            }
            match list_value(store, &a[0]) {
                Ok(Some(l)) => CmdResult::reply(int(l.len() as i64)),
                Ok(None) => CmdResult::reply(int(0)),
                Err(e) => CmdResult::reply(e),
            }
        }
        "lindex" => {
            if a.len() != 2 {
                return CmdResult::reply(wrong_args(cmd));
            }
            let Some(index) = parse_i64_strict(&a[1]) else {
                return CmdResult::reply(not_int());
            };
            match list_value(store, &a[0]) {
                Ok(list) => {
                    let value = list.and_then(|l| {
                        let idx = normalize_index(index, l.len());
                        idx.and_then(|i| l.get(i).cloned())
                    });
                    CmdResult::reply(bulk_or_nil(value))
                }
                Err(e) => CmdResult::reply(e),
            }
        }
        "lset" => {
            if a.len() != 3 {
                return CmdResult::reply(wrong_args(cmd));
            }
            let Some(index) = parse_i64_strict(&a[1]) else {
                return CmdResult::reply(not_int());
            };
            match list_entry(store, &a[0]) {
                Ok(Some(list)) => match normalize_index(index, list.len()) {
                    Some(i) => {
                        list[i] = a[2].clone();
                        CmdResult::propagated(ok(), args.to_vec())
                    }
                    None => CmdResult::reply(err("ERR index out of range")),
                },
                Ok(None) => CmdResult::reply(err("ERR index out of range")),
                Err(e) => CmdResult::reply(e),
            }
        }
        "linsert" => cmd_linsert(store, a),
        "lrem" => {
            if a.len() != 3 {
                return CmdResult::reply(wrong_args(cmd));
            }
            let Some(count) = parse_i64_strict(&a[1]) else {
                return CmdResult::reply(not_int());
            };
            match list_entry(store, &a[0]) {
                Ok(Some(list)) => {
                    let removed = remove_from_list(list, count, &a[2]);
                    if list.is_empty() {
                        store.remove(&a[0]);
                    }
                    if removed > 0 {
                        CmdResult::propagated(int(removed), args.to_vec())
                    } else {
                        CmdResult::reply(int(0))
                    }
                }
                Ok(None) => CmdResult::reply(int(0)),
                Err(e) => CmdResult::reply(e),
            }
        }
        "ltrim" => {
            if a.len() != 3 {
                return CmdResult::reply(wrong_args(cmd));
            }
            let (Some(start), Some(stop)) = (parse_i64_strict(&a[1]), parse_i64_strict(&a[2]))
            else {
                return CmdResult::reply(not_int());
            };
            match list_entry(store, &a[0]) {
                Ok(Some(list)) => {
                    let kept: VecDeque<Vec<u8>> = slice_range(list, start, stop).into();
                    *list = kept;
                    if list.is_empty() {
                        store.remove(&a[0]);
                    }
                    CmdResult::propagated(ok(), args.to_vec())
                }
                Ok(None) => CmdResult::reply(ok()),
                Err(e) => CmdResult::reply(e),
            }
        }

        // ---------- pub/sub ----------
        "subscribe" | "unsubscribe" | "psubscribe" | "punsubscribe" | "publish" | "pubsub" => {
            cmd_pubsub(hub, conn_id, cmd, a)
        }

        _ => {
            let mut msg = format!("ERR unknown command '{name}', with args beginning with:");
            for extra in a.iter().take(3) {
                msg.push_str(&format!(" '{}'", String::from_utf8_lossy(extra)));
            }
            CmdResult::reply(err(&msg))
        }
    }
}

fn cmd_ping(
    _store: &mut Store,
    a: &[Vec<u8>],
    hub: Option<&PubSubHub>,
    conn_id: Option<u64>,
) -> CmdResult {
    if a.len() > 1 {
        return CmdResult::reply(wrong_args("ping"));
    }
    let subscribed = match (hub, conn_id) {
        (Some(h), Some(id)) => h.is_subscribed(id),
        _ => false,
    };
    if subscribed {
        // Redis answers PING in subscribed mode with a pong array.
        let msg = a.first().cloned().unwrap_or_default();
        CmdResult::reply(RespValue::array(vec![
            RespValue::bulk_str("pong"),
            RespValue::bulk(msg),
        ]))
    } else {
        match a.first() {
            Some(msg) => CmdResult::reply(RespValue::bulk(msg.clone())),
            None => CmdResult::reply(RespValue::simple("PONG")),
        }
    }
}

fn cmd_command(a: &[Vec<u8>]) -> CmdResult {
    if a.is_empty() {
        let mut out = Vec::new();
        for name in COMMAND_NAMES {
            out.push(RespValue::array(vec![
                RespValue::bulk_str(name),
                RespValue::Integer(-1),
                RespValue::empty_array(),
                RespValue::Integer(0),
                RespValue::Integer(0),
                RespValue::Integer(0),
                RespValue::empty_array(),
                RespValue::empty_array(),
                RespValue::empty_array(),
            ]));
        }
        return CmdResult::reply(RespValue::array(out));
    }
    let sub = String::from_utf8_lossy(&a[0]).to_ascii_lowercase();
    match sub.as_str() {
        "count" => CmdResult::reply(int(COMMAND_NAMES.len() as i64)),
        "docs" => CmdResult::reply(RespValue::empty_array()),
        "info" => {
            if a.len() < 2 {
                return CmdResult::reply(wrong_args("command|info"));
            }
            let target = String::from_utf8_lossy(&a[1]).to_ascii_lowercase();
            if COMMAND_NAMES.contains(&target.as_str()) {
                CmdResult::reply(RespValue::array(vec![RespValue::array(vec![
                    RespValue::bulk_str(&target),
                    RespValue::Integer(-1),
                    RespValue::empty_array(),
                    RespValue::Integer(0),
                    RespValue::Integer(0),
                    RespValue::Integer(0),
                    RespValue::empty_array(),
                    RespValue::empty_array(),
                    RespValue::empty_array(),
                ])]))
            } else {
                CmdResult::reply(RespValue::nil_array())
            }
        }
        _ => CmdResult::reply(err(&format!(
            "ERR Unknown subcommand or wrong number of arguments for '{sub}'. Try COMMAND HELP."
        ))),
    }
}

fn cmd_config(a: &[Vec<u8>]) -> CmdResult {
    if a.is_empty() {
        return CmdResult::reply(wrong_args("config"));
    }
    let sub = String::from_utf8_lossy(&a[0]).to_ascii_lowercase();
    match sub.as_str() {
        "get" => {
            // Report a couple of well-known parameters, empty otherwise.
            let mut out = Vec::new();
            if a.len() >= 2 {
                let param = String::from_utf8_lossy(&a[1]).to_ascii_lowercase();
                let value: Option<&str> = match param.as_str() {
                    "maxmemory" => Some("0"),
                    "port" => Some("6379"),
                    "appendonly" => Some("yes"),
                    "timeout" => Some("0"),
                    _ => None,
                };
                if let Some(v) = value {
                    out.push(RespValue::bulk_str(&param));
                    out.push(RespValue::bulk_str(v));
                }
            }
            CmdResult::reply(RespValue::array(out))
        }
        "set" => CmdResult::reply(ok()),
        "resetstat" => CmdResult::reply(ok()),
        _ => CmdResult::reply(err(
            "ERR Unknown subcommand or wrong number of arguments for 'config'. Try CONFIG HELP.",
        )),
    }
}

fn cmd_object(store: &mut Store, a: &[Vec<u8>]) -> CmdResult {
    if a.len() != 2 {
        return CmdResult::reply(wrong_args("object"));
    }
    let sub = String::from_utf8_lossy(&a[0]).to_ascii_lowercase();
    match sub.as_str() {
        "encoding" => match live_entry(store, &a[1]) {
            None => CmdResult::reply(RespValue::nil_bulk()),
            Some(entry) => CmdResult::reply(RespValue::simple(match entry.value {
                Value::String(_) => "embstr",
                Value::Hash(_) => "hashtable",
                Value::List(_) => "quicklist",
            })),
        },
        "refcount" => CmdResult::reply(int(if store.contains(&a[1]) { 1 } else { 0 })),
        "idletime" => CmdResult::reply(int(if store.contains(&a[1]) { 0 } else { -1 })),
        _ => CmdResult::reply(err(
            "ERR Unknown subcommand or wrong number of arguments for 'object'. Try OBJECT HELP.",
        )),
    }
}

fn cmd_scan(store: &mut Store, a: &[Vec<u8>]) -> CmdResult {
    // SCAN cursor [MATCH pattern] [COUNT n] [TYPE type]
    if a.is_empty() {
        return CmdResult::reply(wrong_args("scan"));
    }
    let cursor: usize = match parse_i64_strict(&a[0]) {
        Some(n) if n >= 0 => n as usize,
        _ => return CmdResult::reply(err("ERR invalid cursor")),
    };
    let mut pattern: Option<Vec<u8>> = None;
    let mut type_filter: Option<String> = None;
    let mut count: usize = 10;
    let mut i = 1;
    while i < a.len() {
        let opt = String::from_utf8_lossy(&a[i]).to_ascii_lowercase();
        match opt.as_str() {
            "match" if i + 1 < a.len() => {
                pattern = Some(a[i + 1].clone());
                i += 2;
            }
            "count" if i + 1 < a.len() => {
                match parse_i64_strict(&a[i + 1]) {
                    Some(n) if n > 0 => count = n as usize,
                    _ => return CmdResult::reply(not_int()),
                }
                i += 2;
            }
            "type" if i + 1 < a.len() => {
                type_filter = Some(String::from_utf8_lossy(&a[i + 1]).to_ascii_lowercase());
                i += 2;
            }
            _ => return CmdResult::reply(syntax_err()),
        }
    }
    let mut keys: Vec<Vec<u8>> = store.keys();
    keys.sort();
    // Apply filters first, then page by cursor over the filtered list.
    let mut filtered: Vec<Vec<u8>> = Vec::new();
    for key in keys {
        if let Some(p) = &pattern {
            if !glob_match(p, &key) {
                continue;
            }
        }
        if let Some(t) = &type_filter {
            let type_ok = matches!(store.get_mut(&key).map(|e| e.value.type_name()), Some(name) if name == t.as_str());
            if !type_ok {
                continue;
            }
        }
        filtered.push(key);
    }
    let total = filtered.len();
    let end = (cursor + count).min(total);
    let page: Vec<Vec<u8>> = if cursor < total {
        filtered[cursor..end].to_vec()
    } else {
        Vec::new()
    };
    let next_cursor = if end >= total { 0 } else { end };
    CmdResult::reply(RespValue::array(vec![
        RespValue::bulk_str(&next_cursor.to_string()),
        RespValue::array(page.into_iter().map(RespValue::bulk).collect()),
    ]))
}

fn cmd_rename(store: &mut Store, a: &[Vec<u8>], nx: bool) -> CmdResult {
    if a.len() != 2 {
        return CmdResult::reply(wrong_args(if nx { "renamenx" } else { "rename" }));
    }
    let entry = match live_entry(store, &a[0]) {
        Some(e) => e,
        None => return CmdResult::reply(err("ERR no such key")),
    };
    if a[0] == a[1] {
        return CmdResult::reply(int(if nx { 0 } else { 1 }));
    }
    if nx && store.contains(&a[1]) {
        return CmdResult::reply(int(0));
    }
    store.remove(&a[0]);
    store.insert(a[1].clone(), entry);
    let reply = if nx { int(1) } else { ok() };
    let propagated = vec![
        if nx {
            b"RENAMENX".to_vec()
        } else {
            b"RENAME".to_vec()
        },
        a[0].clone(),
        a[1].clone(),
    ];
    CmdResult::propagated(reply, propagated)
}

/// EXPIRE family with NX/XX/GT/LT condition flags (Redis >= 7 semantics).
fn cmd_expire(store: &mut Store, a: &[Vec<u8>], cmd: &str) -> CmdResult {
    if a.len() < 2 {
        return CmdResult::reply(wrong_args(cmd));
    }
    let Some(delta) = parse_i64_strict(&a[1]) else {
        return CmdResult::reply(not_int());
    };
    let now = now_ms();
    let abs_ms = match cmd {
        "expire" => now.saturating_add(delta.saturating_mul(1000)),
        "pexpire" => now.saturating_add(delta),
        "expireat" => delta.saturating_mul(1000),
        _ => delta,
    };
    // Optional single condition flag.
    let mut cond: Option<&str> = None;
    if a.len() > 3 {
        return CmdResult::reply(syntax_err());
    }
    if a.len() == 3 {
        let flag = String::from_utf8_lossy(&a[2]).to_ascii_uppercase();
        cond = match flag.as_str() {
            "NX" => Some("NX"),
            "XX" => Some("XX"),
            "GT" => Some("GT"),
            "LT" => Some("LT"),
            _ => return CmdResult::reply(syntax_err()),
        };
    }
    let current_expiry = match store.get_mut(&a[0]) {
        None => return CmdResult::reply(int(0)),
        Some(entry) => entry.expires_at_ms,
    };
    let condition_met = match cond {
        None => true,
        Some("NX") => current_expiry.is_none(),
        Some("XX") => current_expiry.is_some(),
        Some("GT") => current_expiry.is_some_and(|cur| abs_ms > cur),
        Some("LT") => current_expiry.map_or(true, |cur| abs_ms < cur),
        _ => true,
    };
    if !condition_met {
        return CmdResult::reply(int(0));
    }
    if abs_ms <= now {
        store.remove(&a[0]);
    } else if let Some(entry) = store.get_mut(&a[0]) {
        entry.expires_at_ms = Some(abs_ms);
    }
    CmdResult::propagated(
        int(1),
        vec![
            b"PEXPIREAT".to_vec(),
            a[0].clone(),
            abs_ms.to_string().into_bytes(),
        ],
    )
}

fn cmd_set(store: &mut Store, a: &[Vec<u8>]) -> CmdResult {
    if a.len() < 2 {
        return CmdResult::reply(wrong_args("set"));
    }
    let key = &a[0];
    let value = &a[1];
    let mut nx = false;
    let mut xx = false;
    let mut get_old = false;
    let mut keepttl = false;
    let mut expire_at: Option<i64> = None;
    let mut i = 2;
    while i < a.len() {
        let opt = a[i].to_ascii_uppercase();
        match opt.as_slice() {
            b"NX" => {
                if xx {
                    return CmdResult::reply(syntax_err());
                }
                nx = true;
                i += 1;
            }
            b"XX" => {
                if nx {
                    return CmdResult::reply(syntax_err());
                }
                xx = true;
                i += 1;
            }
            b"GET" => {
                get_old = true;
                i += 1;
            }
            b"KEEPTTL" => {
                keepttl = true;
                i += 1;
            }
            b"EX" | b"PX" | b"EXAT" | b"PXAT" => {
                if expire_at.is_some() || i + 1 >= a.len() {
                    return CmdResult::reply(syntax_err());
                }
                let Some(n) = parse_i64_strict(&a[i + 1]) else {
                    return CmdResult::reply(not_int());
                };
                expire_at = Some(match opt.as_slice() {
                    b"EX" => {
                        if n <= 0 {
                            return CmdResult::reply(err(
                                "ERR invalid expire time in 'set' command",
                            ));
                        }
                        now_ms().saturating_add(n.saturating_mul(1000))
                    }
                    b"PX" => {
                        if n <= 0 {
                            return CmdResult::reply(err(
                                "ERR invalid expire time in 'set' command",
                            ));
                        }
                        now_ms().saturating_add(n)
                    }
                    b"EXAT" => n.saturating_mul(1000),
                    _ => n,
                });
                i += 2;
            }
            _ => return CmdResult::reply(syntax_err()),
        }
    }

    let existing = live_entry(store, key);
    let old_string: Option<Vec<u8>> = match &existing {
        None => None,
        Some(entry) => match &entry.value {
            Value::String(s) => Some(s.clone()),
            _ => {
                if get_old {
                    return CmdResult::reply(wrong_type());
                }
                // Without GET, SET overwrites any type.
                return set_fresh(store, key, value, expire_at, keepttl, &existing);
            }
        },
    };
    let exists = existing.is_some();
    if (nx && exists) || (xx && !exists) {
        if get_old {
            return CmdResult::reply(bulk_or_nil(old_string));
        }
        return CmdResult::reply(RespValue::nil_bulk());
    }
    let mut outcome = set_fresh(store, key, value, expire_at, keepttl, &existing);
    if get_old {
        outcome.reply = bulk_or_nil(old_string);
    }
    outcome
}

fn set_fresh(
    store: &mut Store,
    key: &[u8],
    value: &[u8],
    expire_at: Option<i64>,
    keepttl: bool,
    existing: &Option<Entry>,
) -> CmdResult {
    // Capture old string for GET-oriented callers (already validated).
    let old_string = match existing {
        Some(entry) => match &entry.value {
            Value::String(s) => Some(s.clone()),
            _ => None,
        },
        None => None,
    };
    let kept_expiry = if keepttl {
        existing.as_ref().and_then(|e| e.expires_at_ms)
    } else {
        None
    };
    let final_expiry = expire_at.or(kept_expiry);
    let mut propagate_args = vec![b"SET".to_vec(), key.to_vec(), value.to_vec()];
    match final_expiry {
        Some(exp) if exp <= now_ms() => {
            // Already-expired deadline: the key must not survive.
            store.remove(key);
            propagate_args = vec![b"DEL".to_vec(), key.to_vec()];
        }
        Some(exp) => {
            store.insert(
                key.to_vec(),
                Entry {
                    value: Value::String(value.to_vec()),
                    expires_at_ms: Some(exp),
                },
            );
            propagate_args.push(b"PXAT".to_vec());
            propagate_args.push(exp.to_string().into_bytes());
        }
        None => {
            store.insert(key.to_vec(), Entry::new(Value::String(value.to_vec())));
        }
    }
    // The reply for a plain SET is +OK; GET handling in cmd_set needs the
    // old value, so set_fresh returns it via a thread through... simpler:
    // cmd_set handles GET *before* calling us for string keys. For the
    // overwrite-any-type path there is no GET. In all paths reaching here
    // the correct reply is +OK except when cmd_set diverted for GET.
    let _ = old_string;
    CmdResult::propagated(ok(), propagate_args)
}

fn cmd_getex(store: &mut Store, a: &[Vec<u8>]) -> CmdResult {
    if a.is_empty() {
        return CmdResult::reply(wrong_args("getex"));
    }
    let key = &a[0];
    // Validate options first.
    enum Expiry {
        None,
        Persist,
        At(i64),
    }
    let mut expiry = Expiry::None;
    let mut i = 1;
    while i < a.len() {
        let opt = a[i].to_ascii_uppercase();
        match opt.as_slice() {
            b"PERSIST" => {
                expiry = Expiry::Persist;
                i += 1;
            }
            b"EX" | b"PX" | b"EXAT" | b"PXAT" => {
                if matches!(expiry, Expiry::At(_)) || i + 1 >= a.len() {
                    return CmdResult::reply(syntax_err());
                }
                let Some(n) = parse_i64_strict(&a[i + 1]) else {
                    return CmdResult::reply(not_int());
                };
                expiry = Expiry::At(match opt.as_slice() {
                    b"EX" => now_ms().saturating_add(n.saturating_mul(1000)),
                    b"PX" => now_ms().saturating_add(n),
                    b"EXAT" => n.saturating_mul(1000),
                    _ => n,
                });
                i += 2;
            }
            _ => return CmdResult::reply(syntax_err()),
        }
    }
    match string_value(store, key) {
        Ok(None) => CmdResult::reply(RespValue::nil_bulk()),
        Ok(Some(value)) => {
            let reply = RespValue::bulk(value);
            match expiry {
                Expiry::None => CmdResult::reply(reply),
                Expiry::Persist => {
                    let had = match store.get_mut(key) {
                        Some(entry) => entry.expires_at_ms.take().is_some(),
                        None => false,
                    };
                    if had {
                        CmdResult::propagated(reply, vec![b"PERSIST".to_vec(), key.clone()])
                    } else {
                        CmdResult::reply(reply)
                    }
                }
                Expiry::At(abs) => {
                    if abs <= now_ms() {
                        store.remove(key);
                        CmdResult::propagated(
                            reply,
                            vec![
                                b"PEXPIREAT".to_vec(),
                                key.clone(),
                                abs.to_string().into_bytes(),
                            ],
                        )
                    } else {
                        if let Some(entry) = store.get_mut(key) {
                            entry.expires_at_ms = Some(abs);
                        }
                        CmdResult::propagated(
                            reply,
                            vec![
                                b"PEXPIREAT".to_vec(),
                                key.clone(),
                                abs.to_string().into_bytes(),
                            ],
                        )
                    }
                }
            }
        }
        Err(e) => CmdResult::reply(e),
    }
}

fn incrby(store: &mut Store, key: &[u8], delta: i64, propagate: Vec<Vec<u8>>) -> CmdResult {
    match string_value(store, key) {
        Ok(old) => {
            let current = match &old {
                None => 0i64,
                Some(bytes) => match parse_i64_strict(bytes) {
                    Some(v) => v,
                    None => return CmdResult::reply(not_int()),
                },
            };
            match current.checked_add(delta) {
                Some(result) => {
                    match store.get_mut(key) {
                        Some(entry) => entry.value = Value::String(result.to_string().into_bytes()),
                        None => {
                            store.insert(
                                key.to_vec(),
                                Entry::new(Value::String(result.to_string().into_bytes())),
                            );
                        }
                    }
                    CmdResult::propagated(int(result), propagate)
                }
                None => CmdResult::reply(overflow()),
            }
        }
        Err(e) => CmdResult::reply(e),
    }
}

/// Borrow the hash at `key` for mutation, creating an empty one if asked.
///
/// The returned enum avoids borrow-checker gymnastics between the
/// "create" and "existing" paths: callers that only read should use
/// [`hash_value`], which returns an owned clone.
fn hash_entry<'a>(
    store: &'a mut Store,
    key: &[u8],
    create: bool,
) -> Result<OwnedHashRef<'a>, RespValue> {
    if store.get_mut(key).is_none() && create {
        store.insert(key.to_vec(), Entry::new(Value::Hash(Default::default())));
    }
    match store.get_mut(key) {
        Some(entry) => match &mut entry.value {
            Value::Hash(hash) => Ok(OwnedHashRef::Existing(hash)),
            _ => Err(wrong_type()),
        },
        None => Ok(OwnedHashRef::Missing),
    }
}

/// Stand-in so hash mutation code can treat missing keys uniformly.
pub enum OwnedHashRef<'a> {
    Existing(&'a mut std::collections::HashMap<Vec<u8>, Vec<u8>>),
    Missing,
}

impl<'a> OwnedHashRef<'a> {
    fn contains_key(&self, k: &[u8]) -> bool {
        match self {
            OwnedHashRef::Existing(h) => h.contains_key(k),
            OwnedHashRef::Missing => false,
        }
    }
    fn get(&self, k: &[u8]) -> Option<&Vec<u8>> {
        match self {
            OwnedHashRef::Existing(h) => h.get(k),
            OwnedHashRef::Missing => None,
        }
    }
    fn insert(&mut self, k: Vec<u8>, v: Vec<u8>) {
        if let OwnedHashRef::Existing(h) = self {
            h.insert(k, v);
        }
    }
}

#[allow(clippy::type_complexity)]
fn hash_value(
    store: &mut Store,
    key: &[u8],
) -> Result<Option<std::collections::HashMap<Vec<u8>, Vec<u8>>>, RespValue> {
    match live_entry(store, key) {
        None => Ok(None),
        Some(entry) => match entry.value {
            Value::Hash(h) => Ok(Some(h)),
            _ => Err(wrong_type()),
        },
    }
}

fn cmd_hset(store: &mut Store, a: &[Vec<u8>], cmd: &str) -> CmdResult {
    if a.len() < 3 || a.len() % 2 == 0 {
        return CmdResult::reply(wrong_args(cmd));
    }
    match hash_entry(store, &a[0], true) {
        Ok(mut hash) => {
            let mut added = 0i64;
            for pair in a[1..].chunks(2) {
                if !hash.contains_key(&pair[0]) {
                    added += 1;
                }
                hash.insert(pair[0].clone(), pair[1].clone());
            }
            CmdResult::propagated(int(added), {
                let mut p = vec![b"HSET".to_vec(), a[0].clone()];
                p.extend(a[1..].iter().cloned());
                p
            })
        }
        Err(e) => CmdResult::reply(e),
    }
}

fn list_value(store: &mut Store, key: &[u8]) -> Result<Option<VecDeque<Vec<u8>>>, RespValue> {
    match live_entry(store, key) {
        None => Ok(None),
        Some(entry) => match entry.value {
            Value::List(l) => Ok(Some(l)),
            _ => Err(wrong_type()),
        },
    }
}

fn list_entry<'a>(
    store: &'a mut Store,
    key: &[u8],
) -> Result<Option<&'a mut VecDeque<Vec<u8>>>, RespValue> {
    match store.get_mut(key) {
        None => Ok(None),
        Some(entry) => match &mut entry.value {
            Value::List(l) => Ok(Some(l)),
            _ => Err(wrong_type()),
        },
    }
}

fn normalize_index(index: i64, len: usize) -> Option<usize> {
    let len = len as i64;
    let idx = if index < 0 { len + index } else { index };
    if idx < 0 || idx >= len {
        None
    } else {
        Some(idx as usize)
    }
}

/// Inclusive start..stop slicing with Redis negative-index semantics.
fn slice_range(list: &VecDeque<Vec<u8>>, start: i64, stop: i64) -> Vec<Vec<u8>> {
    let len = list.len() as i64;
    if len == 0 {
        return Vec::new();
    }
    let mut s = if start < 0 { len + start } else { start };
    let mut e = if stop < 0 { len + stop } else { stop };
    if s < 0 {
        s = 0;
    }
    if e >= len {
        e = len - 1;
    }
    if s > e || s >= len {
        return Vec::new();
    }
    (s as usize..=e as usize).map(|i| list[i].clone()).collect()
}

fn cmd_push(store: &mut Store, a: &[Vec<u8>], left: bool, only_existing: bool) -> CmdResult {
    let name = if left { "lpush" } else { "rpush" };
    if a.len() < 2 {
        return CmdResult::reply(wrong_args(name));
    }
    // Wrong type?
    if let Some(entry) = store.get_mut(&a[0]) {
        if !matches!(entry.value, Value::List(_)) {
            return CmdResult::reply(wrong_type());
        }
    } else if only_existing {
        return CmdResult::reply(int(0));
    } else {
        store.insert(a[0].clone(), Entry::new(Value::List(VecDeque::new())));
    }
    let mut len = 0i64;
    if let Some(entry) = store.get_mut(&a[0]) {
        if let Value::List(list) = &mut entry.value {
            for value in &a[1..] {
                if left {
                    list.push_front(value.clone());
                } else {
                    list.push_back(value.clone());
                }
            }
            len = list.len() as i64;
        }
    }
    let mut propagate = vec![
        if left {
            b"LPUSH".to_vec()
        } else {
            b"RPUSH".to_vec()
        },
        a[0].clone(),
    ];
    propagate.extend(a[1..].iter().cloned());
    CmdResult::propagated(int(len), propagate)
}

fn cmd_pop(store: &mut Store, a: &[Vec<u8>], left: bool) -> CmdResult {
    let name = if left { "lpop" } else { "rpop" };
    if a.is_empty() || a.len() > 2 {
        return CmdResult::reply(wrong_args(name));
    }
    let count: Option<usize> = if a.len() == 2 {
        match parse_i64_strict(&a[1]) {
            Some(n) if n >= 0 => Some(n as usize),
            Some(_) => return CmdResult::reply(err("ERR value is out of range, must be positive")),
            None => return CmdResult::reply(not_int()),
        }
    } else {
        None
    };
    match list_entry(store, &a[0]) {
        Ok(Some(list)) => {
            let mut popped: Vec<Vec<u8>> = Vec::new();
            let n = count.unwrap_or(1).min(list.len());
            for _ in 0..n {
                match if left {
                    list.pop_front()
                } else {
                    list.pop_back()
                } {
                    Some(v) => popped.push(v),
                    None => break,
                }
            }
            let empty = list.is_empty();
            if empty {
                store.remove(&a[0]);
            }
            let propagate = vec![
                if left {
                    b"LPOP".to_vec()
                } else {
                    b"RPOP".to_vec()
                },
                a[0].clone(),
            ];
            if popped.is_empty() {
                // e.g. LPOP key 0
                if count.is_some() {
                    CmdResult::reply(RespValue::empty_array())
                } else {
                    CmdResult::reply(RespValue::nil_bulk())
                }
            } else if count.is_some() {
                CmdResult::propagated(
                    RespValue::array(popped.into_iter().map(RespValue::bulk).collect()),
                    propagate,
                )
            } else {
                CmdResult::propagated(RespValue::bulk(popped.into_iter().next().unwrap()), {
                    // propagate LPOP with no count
                    propagate
                })
            }
        }
        Ok(None) => {
            if count.is_some() {
                CmdResult::reply(RespValue::nil_array())
            } else {
                CmdResult::reply(RespValue::nil_bulk())
            }
        }
        Err(e) => CmdResult::reply(e),
    }
}

fn cmd_linsert(store: &mut Store, a: &[Vec<u8>]) -> CmdResult {
    if a.len() != 4 {
        return CmdResult::reply(wrong_args("linsert"));
    }
    let where_left = if a[1].eq_ignore_ascii_case(b"BEFORE") {
        true
    } else if a[1].eq_ignore_ascii_case(b"AFTER") {
        false
    } else {
        return CmdResult::reply(syntax_err());
    };
    match list_entry(store, &a[0]) {
        Ok(Some(list)) => match list.iter().position(|v| v == &a[2]) {
            Some(pos) => {
                let insert_at = if where_left { pos } else { pos + 1 };
                list.insert(insert_at, a[3].clone());
                CmdResult::propagated(int(list.len() as i64), {
                    let p = vec![
                        b"LINSERT".to_vec(),
                        a[0].clone(),
                        a[1].clone(),
                        a[2].clone(),
                        a[3].clone(),
                    ];
                    p
                })
            }
            None => CmdResult::reply(int(-1)),
        },
        Ok(None) => CmdResult::reply(int(0)),
        Err(e) => CmdResult::reply(e),
    }
}

fn remove_from_list(list: &mut VecDeque<Vec<u8>>, count: i64, value: &[u8]) -> i64 {
    let mut removed = 0i64;
    if count >= 0 {
        let limit = if count == 0 {
            usize::MAX
        } else {
            count as usize
        };
        let mut i = 0;
        while i < list.len() && (removed as usize) < limit {
            if list[i] == value {
                list.remove(i);
                removed += 1;
            } else {
                i += 1;
            }
        }
    } else {
        let limit = (-count) as usize;
        let mut i = list.len();
        while i > 0 && (removed as usize) < limit {
            i -= 1;
            if list[i] == value {
                list.remove(i);
                removed += 1;
            }
        }
    }
    removed
}

fn cmd_pubsub(
    hub: Option<&PubSubHub>,
    conn_id: Option<u64>,
    cmd: &str,
    a: &[Vec<u8>],
) -> CmdResult {
    let (Some(hub), Some(id)) = (hub, conn_id) else {
        return CmdResult::reply(err("ERR pub/sub unavailable"));
    };
    match cmd {
        "subscribe" => {
            if a.is_empty() {
                return CmdResult::reply(wrong_args(cmd));
            }
            let mut replies = Vec::new();
            for ch in a {
                let total = hub.subscribe(id, ch);
                replies.push(RespValue::array(vec![
                    RespValue::bulk_str("subscribe"),
                    RespValue::bulk(ch.clone()),
                    int(total as i64),
                ]));
            }
            // One command can yield several frames; the server writes the
            // array reply concatenated with the rest? No — see server.rs:
            // subscribe replies are emitted by packing them as one array of
            // arrays is wrong. Instead the caller (execute) returns the
            // frames in a single RespValue::Array and the server flattens
            // subscribe-class replies. To keep this simple and correct on
            // the wire, we return the frames joined by returning them as
            // the reply and letting the server special-case by command.
            subscribe_frames(replies)
        }
        "psubscribe" => {
            if a.is_empty() {
                return CmdResult::reply(wrong_args(cmd));
            }
            let mut replies = Vec::new();
            for p in a {
                let total = hub.psubscribe(id, p);
                replies.push(RespValue::array(vec![
                    RespValue::bulk_str("psubscribe"),
                    RespValue::bulk(p.clone()),
                    int(total as i64),
                ]));
            }
            subscribe_frames(replies)
        }
        "unsubscribe" => {
            let channels: Vec<Option<Vec<u8>>> = if a.is_empty() {
                hub.unsubscribe_all(id).into_iter().map(Some).collect()
            } else {
                a.iter().cloned().map(Some).collect()
            };
            let mut replies = Vec::new();
            if channels.is_empty() {
                let total = hub.subscriptions(id).total();
                replies.push(RespValue::array(vec![
                    RespValue::bulk_str("unsubscribe"),
                    RespValue::nil_bulk(),
                    int(total as i64),
                ]));
            } else {
                for ch in channels {
                    let ch = ch.unwrap();
                    let (_, total) = hub.unsubscribe(id, &ch);
                    replies.push(RespValue::array(vec![
                        RespValue::bulk_str("unsubscribe"),
                        RespValue::bulk(ch),
                        int(total as i64),
                    ]));
                }
            }
            subscribe_frames(replies)
        }
        "punsubscribe" => {
            let patterns: Vec<Option<Vec<u8>>> = if a.is_empty() {
                hub.punsubscribe_all(id).into_iter().map(Some).collect()
            } else {
                a.iter().cloned().map(Some).collect()
            };
            let mut replies = Vec::new();
            if patterns.is_empty() {
                let total = hub.subscriptions(id).total();
                replies.push(RespValue::array(vec![
                    RespValue::bulk_str("punsubscribe"),
                    RespValue::nil_bulk(),
                    int(total as i64),
                ]));
            } else {
                for p in patterns {
                    let p = p.unwrap();
                    let (_, total) = hub.punsubscribe(id, &p);
                    replies.push(RespValue::array(vec![
                        RespValue::bulk_str("punsubscribe"),
                        RespValue::bulk(p),
                        int(total as i64),
                    ]));
                }
            }
            subscribe_frames(replies)
        }
        "publish" => {
            if a.len() != 2 {
                return CmdResult::reply(wrong_args(cmd));
            }
            let receivers = hub.publish(&a[0], &a[1]);
            CmdResult::reply(int(receivers))
        }
        "pubsub" => cmd_pubsub_introspection(hub, a),
        _ => unreachable!(),
    }
}

/// Pack subscribe-confirmation frames into an outcome: the first frame is
/// the reply, the rest are written as additional frames by the server
/// (mirroring how real Redis streams one frame per channel).
fn subscribe_frames(frames: Vec<RespValue>) -> CmdResult {
    CmdResult::frames(frames)
}

fn cmd_pubsub_introspection(hub: &PubSubHub, a: &[Vec<u8>]) -> CmdResult {
    if a.is_empty() {
        return CmdResult::reply(wrong_args("pubsub"));
    }
    let sub = String::from_utf8_lossy(&a[0]).to_ascii_lowercase();
    match sub.as_str() {
        "channels" => {
            if a.len() > 2 {
                return CmdResult::reply(wrong_args("pubsub|channels"));
            }
            let pattern = a.get(1).map(|v| v.as_slice());
            let channels = hub.channels(pattern);
            CmdResult::reply(RespValue::array(
                channels.into_iter().map(RespValue::bulk).collect(),
            ))
        }
        "numsub" => {
            if a.len() < 2 {
                return CmdResult::reply(wrong_args("pubsub|numsub"));
            }
            let mut out = Vec::new();
            for ch in &a[1..] {
                out.push(RespValue::bulk(ch.clone()));
                out.push(int(hub.num_subscribers(ch) as i64));
            }
            CmdResult::reply(RespValue::array(out))
        }
        "numpat" => CmdResult::reply(int(hub.num_patterns() as i64)),
        _ => CmdResult::reply(err(&format!(
            "ERR Unknown subcommand or wrong number of arguments for 'pubsub|{sub}'. Try PUBSUB HELP."
        ))),
    }
}

fn info_text(store: &mut Store, hub: Option<&PubSubHub>, a: &[Vec<u8>]) -> Vec<u8> {
    let section = if a.is_empty() {
        None
    } else {
        Some(String::from_utf8_lossy(&a[0]).to_ascii_lowercase())
    };
    let want = |name: &str| section.as_deref().map_or(true, |s| s == name);
    let mut text = String::new();
    if want("server") {
        text.push_str("# Server\r\n");
        text.push_str(&format!("redis_version:{}\r\n", env!("CARGO_PKG_VERSION")));
        text.push_str("redis_git_sha1:00000000\r\n");
        text.push_str("redis_mode:standalone\r\n");
        text.push_str("os:Linux\r\n");
        text.push_str("tcp_port:6379\r\n");
        text.push_str("executable:miniredis\r\n");
    }
    if want("clients") {
        let n = hub.map(|h| h.connection_count()).unwrap_or(0);
        text.push_str("# Clients\r\n");
        text.push_str(&format!("connected_clients:{n}\r\n"));
        text.push_str("blocked_clients:0\r\n");
    }
    if want("memory") {
        let used = store.approx_memory_bytes();
        text.push_str("# Memory\r\n");
        text.push_str(&format!("used_memory:{used}\r\n"));
        text.push_str(&format!(
            "used_memory_human:{}B\r\n",
            format_human(used as u64)
        ));
        text.push_str("maxmemory:0\r\n");
    }
    if want("persistence") {
        text.push_str("# Persistence\r\n");
        text.push_str("loading:0\r\n");
        text.push_str(&format!("rdb_last_save_time:{}\r\n", store.last_save_secs));
        text.push_str("aof_enabled:1\r\n");
        text.push_str("aof_rewrite_in_progress:0\r\n");
    }
    if want("stats") {
        text.push_str("# Stats\r\n");
        text.push_str(&format!(
            "total_commands_processed:{}\r\n",
            store.total_commands
        ));
    }
    if want("keyspace") {
        text.push_str("# Keyspace\r\n");
        let keys = store.len();
        let expires = store.expires_count();
        text.push_str(&format!("db0:keys={keys},expires={expires},avg_ttl=0\r\n"));
    }
    text.into_bytes()
}

fn format_human(bytes: u64) -> String {
    const UNITS: [&str; 5] = ["B", "K", "M", "G", "T"];
    let mut size = bytes as f64;
    let mut unit = 0;
    while size >= 1024.0 && unit < UNITS.len() - 1 {
        size /= 1024.0;
        unit += 1;
    }
    if unit == 0 {
        format!("{bytes}")
    } else {
        format!("{size:.2}")
    }
}
