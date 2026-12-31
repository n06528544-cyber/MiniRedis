//! Append-only file (AOF) persistence.
//!
//! Every mutating command is appended to the AOF as a RESP array *in its
//! normalised form* (relative expiries become absolute `PXAT` deadlines,
//! `GETDEL` becomes `DEL`, and so on — see `commands.rs`). Restarting the
//! server replays the file through the normal command path, rebuilding the
//! exact in-memory state, including keys whose expiry is still in the
//! future and dropping keys that expired while the server was down.
//!
//! `BGSAVE` rewrites the AOF: a compact snapshot of the live dataset is
//! written to a temporary file, fsynced, and atomically renamed over the
//! old AOF.

use std::path::{Path, PathBuf};
use std::time::Instant;

use tokio::fs::{File, OpenOptions};
use tokio::io::AsyncWriteExt;

use crate::commands;
use crate::resp::{Parser, RespValue};
use crate::store::{Entry, Store, Value};

/// How often appended commands are fsynced to disk.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FsyncPolicy {
    /// fsync after every write. Safest, slowest.
    Always,
    /// fsync at most once per second (the default).
    EverySec,
    /// Leave flushing to the operating system.
    No,
}

impl FsyncPolicy {
    pub fn parse(s: &str) -> Option<Self> {
        match s.to_ascii_lowercase().as_str() {
            "always" => Some(FsyncPolicy::Always),
            "everysec" => Some(FsyncPolicy::EverySec),
            "no" => Some(FsyncPolicy::No),
            _ => None,
        }
    }
}

/// Appends normalised mutation commands to the AOF file.
pub struct AofWriter {
    file: Option<File>,
    pub path: PathBuf,
    policy: FsyncPolicy,
    last_sync: Instant,
}

impl AofWriter {
    pub async fn open(path: &Path, policy: FsyncPolicy) -> std::io::Result<Self> {
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .await?;
        Ok(AofWriter {
            file: Some(file),
            path: path.to_path_buf(),
            policy,
            last_sync: Instant::now(),
        })
    }

    /// Append one normalised command (an argument list) to the AOF.
    pub async fn append(&mut self, args: &[Vec<u8>]) -> std::io::Result<()> {
        let Some(file) = self.file.as_mut() else {
            return Ok(());
        };
        let value = RespValue::Array(Some(
            args.iter()
                .map(|a| RespValue::BulkString(Some(a.clone())))
                .collect(),
        ));
        // Writes go straight to the OS (unbuffered): an acknowledged
        // command survives a process crash under every policy. The policy
        // only governs fsync, i.e. survival of an OS/power failure.
        file.write_all(&value.to_bytes()).await?;
        match self.policy {
            FsyncPolicy::Always => file.sync_all().await?,
            FsyncPolicy::EverySec => {
                if self.last_sync.elapsed().as_secs() >= 1 {
                    file.sync_all().await?;
                    self.last_sync = Instant::now();
                }
            }
            FsyncPolicy::No => {}
        }
        Ok(())
    }

    pub async fn sync_now(&mut self) {
        if let Some(file) = self.file.as_mut() {
            let _ = file.sync_all().await;
            self.last_sync = Instant::now();
        }
    }

    /// Replace the writer's handle after the file was rewritten in place
    /// (the old handle points at the renamed-away inode).
    pub async fn reopen(&mut self) -> std::io::Result<()> {
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.path)
            .await?;
        self.file = Some(file);
        Ok(())
    }
}

/// Replay an AOF file into `store`. Returns the number of commands applied.
///
/// A torn final record (crash mid-write) stops the replay gracefully:
/// everything before it is intact.
pub async fn load_aof(path: &Path, store: &mut Store) -> std::io::Result<usize> {
    if !path.exists() {
        return Ok(0);
    }
    let data = tokio::fs::read(path).await?;
    let mut parser = Parser::new();
    parser.feed(&data);
    let mut applied = 0usize;
    loop {
        match parser.next_command() {
            Ok(Some(args)) => {
                if args.is_empty() {
                    continue;
                }
                commands::execute(store, &args, None, None);
                applied += 1;
            }
            Ok(None) => break,
            Err(_) => break, // torn tail: stop replay here
        }
    }
    Ok(applied)
}

/// Build the RESP command(s) that recreate one live entry in a snapshot.
fn snapshot_commands(key: &[u8], entry: &Entry, out: &mut Vec<u8>) {
    let mut push = |args: Vec<Vec<u8>>| {
        let value = RespValue::Array(Some(
            args.into_iter()
                .map(|a| RespValue::BulkString(Some(a)))
                .collect(),
        ));
        value.encode(out);
    };
    match &entry.value {
        Value::String(s) => {
            push(vec![b"SET".to_vec(), key.to_vec(), s.clone()]);
        }
        Value::Hash(hash) => {
            if !hash.is_empty() {
                let mut args = vec![b"HSET".to_vec(), key.to_vec()];
                let mut fields: Vec<&Vec<u8>> = hash.keys().collect();
                fields.sort();
                for f in fields {
                    args.push(f.clone());
                    args.push(hash[f].clone());
                }
                push(args);
            }
        }
        Value::List(list) => {
            if !list.is_empty() {
                let mut args = vec![b"RPUSH".to_vec(), key.to_vec()];
                args.extend(list.iter().cloned());
                push(args);
            }
        }
    }
    if let Some(exp) = entry.expires_at_ms {
        push(vec![
            b"PEXPIREAT".to_vec(),
            key.to_vec(),
            exp.to_string().into_bytes(),
        ]);
    }
}

/// Rewrite the AOF at `path` as a compact snapshot of `store`, atomically
/// replacing the old file. Callers must hold the store lock for the whole
/// rewrite so no writes are lost between snapshot and rename.
pub async fn rewrite_aof(path: &Path, store: &mut Store) -> std::io::Result<()> {
    let mut tmp_name = path
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_else(|| "appendonly.aof".to_string());
    tmp_name.push_str(".tmp");
    let tmp_path = path.with_file_name(tmp_name);

    let mut buf: Vec<u8> = Vec::new();
    for (key, entry) in store.snapshot_entries() {
        snapshot_commands(&key, &entry, &mut buf);
    }

    let mut file = File::create(&tmp_path).await?;
    file.write_all(&buf).await?;
    file.sync_all().await?;
    drop(file);

    tokio::fs::rename(&tmp_path, path).await?;
    // fsync the directory so the rename itself is durable.
    if let Some(dir) = path.parent() {
        if let Ok(d) = File::open(dir).await {
            let _ = d.sync_all().await;
        }
    }
    store.last_save_secs = crate::store::now_secs();
    Ok(())
}
