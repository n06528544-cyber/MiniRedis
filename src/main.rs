//! MiniRedis binary entry point.
//!
//! Usage: `miniredis [--port 6379] [--bind 127.0.0.1] [--dir PATH]
//!             [--appendonly yes|no] [--appendfsync always|everysec|no]
//!             [--appendfilename NAME] [config-file]`
//!
//! A Redis-style config file (one `key value` per line) may be given as a
//! positional argument; command-line flags override it.

use std::path::PathBuf;
use std::process::ExitCode;

use miniredis::persistence::FsyncPolicy;
use miniredis::server::{self, ServerConfig};

const USAGE: &str = "\
MiniRedis - a concurrent key-value store speaking RESP

Usage: miniredis [OPTIONS] [CONFIG_FILE]

Options:
  --port N               Port to listen on (default 6379)
  --bind ADDR            Address to bind (default 127.0.0.1)
  --dir PATH             Working directory for persistence (default .)
  --appendonly yes|no    Enable AOF persistence (default yes)
  --appendfsync POLICY   always | everysec | no (default everysec)
  --appendfilename NAME  AOF file name (default appendonly.aof)
  -h, --help             Show this help
";

fn set_from_pair(cfg: &mut ServerConfig, key: &str, value: &str) -> Result<(), String> {
    match key {
        "port" => {
            cfg.port = value
                .parse()
                .map_err(|_| format!("invalid port: {value}"))?;
        }
        "bind" => cfg.bind = value.to_string(),
        "dir" => cfg.dir = PathBuf::from(value),
        "appendfilename" | "dbfilename" if key == "appendfilename" => {
            cfg.append_filename = value.to_string();
        }
        "appendonly" => {
            cfg.append_only = matches!(value, "yes" | "true" | "1");
            if !matches!(value, "yes" | "no" | "true" | "false" | "1" | "0") {
                return Err(format!("invalid appendonly value: {value}"));
            }
        }
        "appendfsync" => {
            cfg.fsync =
                FsyncPolicy::parse(value).ok_or_else(|| format!("invalid appendfsync: {value}"))?;
        }
        // Tolerate common Redis config keys we don't act on.
        "protected-mode" | "daemonize" | "supervised" | "save" | "maxmemory" | "timeout"
        | "tcp-keepalive" | "loglevel" | "databases" | "dbfilename" => {}
        _ => return Err(format!("unknown config key: {key}")),
    }
    Ok(())
}

fn apply_config_file(cfg: &mut ServerConfig, path: &str) -> Result<(), String> {
    let text = std::fs::read_to_string(path).map_err(|e| format!("{path}: {e}"))?;
    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let mut parts = line.splitn(2, char::is_whitespace);
        let key = parts.next().unwrap_or("");
        let value = parts.next().map(str::trim).unwrap_or("");
        if key == "save" {
            continue; // RDB snapshot intervals: AOF is our mechanism.
        }
        set_from_pair(cfg, key, value)?;
    }
    Ok(())
}

fn next_value(
    argv: &[String],
    i: &mut usize,
    inline_value: &Option<String>,
    flag: &str,
) -> Result<String, String> {
    match inline_value {
        Some(v) => Ok(v.clone()),
        None => {
            *i += 1;
            argv.get(*i)
                .cloned()
                .ok_or_else(|| format!("missing value for {flag}"))
        }
    }
}

fn parse_args() -> Result<ServerConfig, String> {
    let mut cfg = ServerConfig::default();
    let argv: Vec<String> = std::env::args().skip(1).collect();
    let mut i = 0;
    while i < argv.len() {
        let arg = &argv[i];
        let (flag, inline_value) = match arg.split_once('=') {
            Some((f, v)) if f.starts_with("--") => (f.to_string(), Some(v.to_string())),
            _ => (arg.clone(), None),
        };
        macro_rules! take {
            ($key:expr) => {{
                let value = next_value(&argv, &mut i, &inline_value, &flag)?;
                set_from_pair(&mut cfg, $key, &value)?
            }};
        }
        match flag.as_str() {
            "-h" | "--help" => {
                print!("{USAGE}");
                std::process::exit(0);
            }
            "--port" => take!("port"),
            "--bind" => take!("bind"),
            "--dir" => take!("dir"),
            "--appendonly" => {
                let bare = inline_value.is_none()
                    && argv
                        .get(i + 1)
                        .map_or(true, |v| v.starts_with("--") || v.starts_with('-'));
                if bare {
                    cfg.append_only = true;
                } else {
                    take!("appendonly");
                }
            }
            "--appendfsync" => take!("appendfsync"),
            "--appendfilename" => take!("appendfilename"),
            "--dbfilename" => take!("dbfilename"),
            other if other.starts_with('-') => {
                return Err(format!(
                    "unknown option: {other}
{USAGE}"
                ));
            }
            file => apply_config_file(&mut cfg, file)?,
        }
        i += 1;
    }
    Ok(cfg)
}

#[tokio::main(flavor = "multi_thread")]
async fn main() -> ExitCode {
    let cfg = match parse_args() {
        Ok(cfg) => cfg,
        Err(e) => {
            eprintln!("{e}");
            return ExitCode::from(2);
        }
    };
    let (addr, _state, handle) = match server::start(cfg.clone()).await {
        Ok(v) => v,
        Err(e) => {
            eprintln!("failed to start: {e}");
            return ExitCode::from(1);
        }
    };
    println!(
        "MiniRedis ready. Listening on {addr} (dir: {})",
        cfg.dir.display()
    );
    match handle.await {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("server task ended: {e}");
            ExitCode::FAILURE
        }
    }
}
