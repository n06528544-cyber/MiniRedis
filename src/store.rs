//! In-memory data store: keys mapped to typed values with optional expiry.
//!
//! Expiry is *lazy*: an expired key is removed the first time it is touched
//! after its deadline (plus a periodic sweeper in the server that purges
//! untouched keys). Deadlines are absolute Unix timestamps in milliseconds
//! so they survive restarts through the AOF unchanged.

use std::collections::{HashMap, VecDeque};
use std::time::{SystemTime, UNIX_EPOCH};

/// Current time as milliseconds since the Unix epoch.
pub fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

/// Current time as seconds since the Unix epoch.
pub fn now_secs() -> i64 {
    now_ms() / 1000
}

/// A stored value. MiniRedis supports the three most common Redis types.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Value {
    String(Vec<u8>),
    Hash(HashMap<Vec<u8>, Vec<u8>>),
    List(VecDeque<Vec<u8>>),
}

impl Value {
    pub fn type_name(&self) -> &'static str {
        match self {
            Value::String(_) => "string",
            Value::Hash(_) => "hash",
            Value::List(_) => "list",
        }
    }
}

#[derive(Debug, Clone)]
pub struct Entry {
    pub value: Value,
    /// Absolute expiry in Unix milliseconds, if any.
    pub expires_at_ms: Option<i64>,
}

impl Entry {
    pub fn new(value: Value) -> Self {
        Entry {
            value,
            expires_at_ms: None,
        }
    }

    pub fn is_expired(&self, now: i64) -> bool {
        matches!(self.expires_at_ms, Some(t) if t <= now)
    }
}

/// The key-value store itself. All access happens under a lock held by the
/// server, mirroring real Redis's single-threaded command execution while
/// network I/O stays fully concurrent.
#[derive(Debug, Default, Clone)]
pub struct Store {
    data: HashMap<Vec<u8>, Entry>,
    /// Unix seconds of the last successful snapshot (BGSAVE/SAVE/startup).
    pub last_save_secs: i64,
    /// Total commands executed (for INFO).
    pub total_commands: u64,
}

impl Store {
    pub fn new() -> Self {
        Store {
            data: HashMap::new(),
            last_save_secs: now_secs(),
            total_commands: 0,
        }
    }

    /// Remove `key` if it exists and is expired. Returns true if removed.
    fn expire_if_stale(&mut self, key: &[u8]) -> bool {
        let now = now_ms();
        match self.data.get(key) {
            Some(entry) if entry.is_expired(now) => {
                self.data.remove(key);
                true
            }
            _ => false,
        }
    }

    /// Look up a live entry (expired entries are purged on the way).
    pub fn get_mut(&mut self, key: &[u8]) -> Option<&mut Entry> {
        if self.expire_if_stale(key) {
            return None;
        }
        self.data.get_mut(key)
    }

    pub fn contains(&mut self, key: &[u8]) -> bool {
        self.get_mut(key).is_some()
    }

    pub fn insert(&mut self, key: Vec<u8>, entry: Entry) {
        self.data.insert(key, entry);
    }

    /// Remove a live key. Returns true if something was removed.
    pub fn remove(&mut self, key: &[u8]) -> bool {
        if self.expire_if_stale(key) {
            return false;
        }
        self.data.remove(key).is_some()
    }

    /// Remove every key, expired or not.
    pub fn clear(&mut self) {
        self.data.clear();
    }

    pub fn is_empty(&mut self) -> bool {
        self.len() == 0
    }

    /// Number of live keys.
    pub fn len(&mut self) -> usize {
        self.purge_expired();
        self.data.len()
    }

    /// Number of live keys that have an expiry set.
    pub fn expires_count(&mut self) -> usize {
        self.purge_expired();
        self.data
            .values()
            .filter(|e| e.expires_at_ms.is_some())
            .count()
    }

    /// Drop all expired keys. Returns how many were removed.
    pub fn purge_expired(&mut self) -> usize {
        let now = now_ms();
        let before = self.data.len();
        self.data.retain(|_, entry| !entry.is_expired(now));
        before - self.data.len()
    }

    /// All live keys (order unspecified).
    pub fn keys(&mut self) -> Vec<Vec<u8>> {
        self.purge_expired();
        self.data.keys().cloned().collect()
    }

    /// A snapshot of every live entry, for AOF rewriting.
    pub fn snapshot_entries(&mut self) -> Vec<(Vec<u8>, Entry)> {
        self.purge_expired();
        self.data
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect()
    }

    /// Approximate memory used by keys+values (for INFO).
    pub fn approx_memory_bytes(&mut self) -> usize {
        self.purge_expired();
        self.data
            .iter()
            .map(|(k, e)| {
                let vlen = match &e.value {
                    Value::String(s) => s.len(),
                    Value::Hash(h) => h.iter().map(|(f, v)| f.len() + v.len()).sum(),
                    Value::List(l) => l.iter().map(|v| v.len()).sum(),
                };
                k.len() + vlen + 48
            })
            .sum()
    }
}

/// Match `text` against a Redis-style glob pattern supporting `*`, `?`,
/// character classes (`[abc]`, `[a-z]`, `[^abc]`) and `\` escaping.
pub fn glob_match(pattern: &[u8], text: &[u8]) -> bool {
    glob_match_at(pattern, 0, text, 0)
}

fn glob_match_at(pat: &[u8], mut pi: usize, text: &[u8], mut ti: usize) -> bool {
    while pi < pat.len() {
        match pat[pi] {
            b'*' => {
                // Collapse consecutive stars.
                while pi + 1 < pat.len() && pat[pi + 1] == b'*' {
                    pi += 1;
                }
                if pi + 1 == pat.len() {
                    return true;
                }
                for skip in ti..=text.len() {
                    if glob_match_at(pat, pi + 1, text, skip) {
                        return true;
                    }
                }
                return false;
            }
            b'?' => {
                if ti >= text.len() {
                    return false;
                }
                pi += 1;
                ti += 1;
            }
            b'\\' => {
                if pi + 1 >= pat.len() || ti >= text.len() || pat[pi + 1] != text[ti] {
                    return false;
                }
                pi += 2;
                ti += 1;
            }
            b'[' => {
                if ti >= text.len() {
                    return false;
                }
                let (matched, consumed) = match_class(pat, pi, text[ti]);
                if !matched {
                    return false;
                }
                pi += consumed;
                ti += 1;
            }
            c => {
                if ti >= text.len() || text[ti] != c {
                    return false;
                }
                pi += 1;
                ti += 1;
            }
        }
    }
    ti == text.len()
}

/// Match a single byte against a `[...]` class starting at `pat[start]`.
/// Returns `(matched, bytes_consumed_including_brackets)`.
fn match_class(pat: &[u8], start: usize, ch: u8) -> (bool, usize) {
    let mut i = start + 1;
    let negate = i < pat.len() && (pat[i] == b'^' || pat[i] == b'!');
    if negate {
        i += 1;
    }
    let mut matched = false;
    let mut first = true;
    while i < pat.len() && (pat[i] != b']' || first) {
        first = false;
        if pat[i] == b'\\' && i + 1 < pat.len() {
            if pat[i + 1] == ch {
                matched = true;
            }
            i += 2;
            continue;
        }
        if i + 2 < pat.len() && pat[i + 1] == b'-' && pat[i + 2] != b']' {
            if pat[i] <= ch && ch <= pat[i + 2] {
                matched = true;
            }
            i += 3;
            continue;
        }
        if pat[i] == ch {
            matched = true;
        }
        i += 1;
    }
    let consumed = if i < pat.len() {
        i + 1 - start
    } else {
        i - start
    };
    (matched ^ negate, consumed)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lazy_expiry_hides_stale_keys() {
        let mut store = Store::new();
        store.insert(
            b"k".to_vec(),
            Entry {
                value: Value::String(b"v".to_vec()),
                expires_at_ms: Some(now_ms() - 1),
            },
        );
        assert!(store.get_mut(b"k").is_none());
        assert_eq!(store.len(), 0);
    }

    #[test]
    fn glob_patterns() {
        assert!(glob_match(b"*", b"anything"));
        assert!(glob_match(b"user:*", b"user:42"));
        assert!(!glob_match(b"user:*", b"admin:42"));
        assert!(glob_match(b"h?llo", b"hello"));
        assert!(!glob_match(b"h?llo", b"hllo"));
        assert!(glob_match(b"key[0-9]", b"key7"));
        assert!(!glob_match(b"key[0-9]", b"keyx"));
        assert!(glob_match(b"key[^0-9]", b"keyx"));
        assert!(glob_match(b"literal\\*", b"literal*"));
        assert!(!glob_match(b"literal\\*", b"literalX"));
        assert!(glob_match(b"*.news", b"sports.news"));
        assert!(!glob_match(b"*.news", b"sports.weather"));
    }
}
