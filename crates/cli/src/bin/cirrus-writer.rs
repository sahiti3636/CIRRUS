//! `cirrus-writer`: the single active writer (CLAUDE.md §4.3–§4.4,
//! docs/design.md §4, §6). Opening takes over the database: it bumps
//! `writer_epoch`, fences the WAL and replays it, so any earlier writer
//! (another `cirrus-writer` still running, say) is fenced off.
//!
//! ```text
//! cirrus-writer --store local:PATH | s3:BUCKET [--root PREFIX] [--flush]
//!               [--create-bucket] [--group-commit-ms N] [--exec "CMD; CMD; …"]
//! ```
//! Commands, from `--exec` (separated by `;`) or one per line on stdin:
//! - `put KEY VALUE` (the value is the rest of the line), `del KEY`;
//! - `get KEY` (prints the value, or `(absent)`);
//! - `scan [START [END]]` (prints `key<TAB>value` lines).
//!
//! Each write is acknowledged (its WAL object is in the store) before the
//! next command runs. `--flush` writes the memtable to an SST and commits
//! it before exiting, so replicas (`cirrus-reader`) can see the data; without
//! it the data is durable in the WAL and the next writer replays it.
//! `--create-bucket` creates an `s3:` bucket first if it doesn't exist (for
//! a fresh MinIO). Output uses `escape_ascii`. Exits 1 on an error (including being fenced
//! by a newer writer), 64 on bad usage.

// Binaries do real I/O and use real time (CLAUDE.md §5 exemption table).
#![allow(clippy::disallowed_methods, clippy::disallowed_types)]

use std::io::{BufRead, Write};
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use cirrus_cli::{create_bucket, open_store, parse_flags, real_env};
use cirrus_engine::wal::WalOptions;
use cirrus_engine::{Db, DbOptions, MemtableFlush};

const USAGE: &str = "usage: cirrus-writer --store local:PATH|s3:BUCKET [--root PREFIX] [--flush] \
[--create-bucket] [--group-commit-ms N] [--exec \"put K V; del K; get K; scan [START [END]]\"]";

#[derive(Debug, PartialEq, Eq)]
enum Cmd {
    Put(String, String),
    Del(String),
    Get(String),
    Scan(String, Option<String>),
}

fn parse_cmd(line: &str) -> Result<Option<Cmd>, String> {
    let line = line.trim();
    if line.is_empty() || line.starts_with('#') {
        return Ok(None);
    }
    let (verb, rest) = line.split_once(char::is_whitespace).unwrap_or((line, ""));
    let rest = rest.trim();
    let one = |what: &str| -> Result<String, String> {
        if rest.is_empty() || rest.contains(char::is_whitespace) {
            Err(format!("{what} needs exactly one key: {line:?}"))
        } else {
            Ok(rest.to_owned())
        }
    };
    Ok(Some(match verb {
        "put" => {
            let (k, v) = rest
                .split_once(char::is_whitespace)
                .ok_or(format!("put needs a key and a value: {line:?}"))?;
            Cmd::Put(k.to_owned(), v.trim_start().to_owned())
        }
        "del" | "delete" => Cmd::Del(one("del")?),
        "get" => Cmd::Get(one("get")?),
        "scan" => {
            let mut w = rest.split_whitespace();
            let start = w.next().unwrap_or("").to_owned();
            let end = w.next().map(str::to_owned);
            if w.next().is_some() {
                return Err(format!("scan takes at most START and END: {line:?}"));
            }
            Cmd::Scan(start, end)
        }
        other => return Err(format!("unknown command {other:?}")),
    }))
}

struct Config {
    store: String,
    root: String,
    flush: bool,
    create_bucket: bool,
    group_commit: Duration,
    cmds: Vec<Cmd>,
}

fn config(args: impl IntoIterator<Item = String>, stdin: impl BufRead) -> Result<Config, String> {
    let mut f = parse_flags(args, &["flush", "create-bucket"])?;
    let store = f.remove("store").ok_or("--store is required")?;
    let root = f.remove("root").unwrap_or_else(|| "db/".to_owned());
    let flush = f.remove("flush").is_some();
    let create_bucket = f.remove("create-bucket").is_some();
    let ms: u64 = match f.remove("group-commit-ms") {
        Some(v) => v
            .parse()
            .map_err(|_| format!("--group-commit-ms: bad number {v:?}"))?,
        None => 10,
    };
    let mut cmds = Vec::new();
    match f.remove("exec") {
        Some(e) => {
            for part in e.split(';') {
                cmds.extend(parse_cmd(part)?);
            }
        }
        None => {
            for line in stdin.lines() {
                cmds.extend(parse_cmd(&line.map_err(|e| format!("stdin: {e}"))?)?);
            }
        }
    }
    if let Some(k) = f.keys().next() {
        return Err(format!("unknown flag --{k}"));
    }
    Ok(Config {
        store,
        root,
        flush,
        create_bucket,
        group_commit: Duration::from_millis(ms.max(1)),
        cmds,
    })
}

async fn run(cfg: Config) -> Result<(), String> {
    if cfg.create_bucket {
        create_bucket(&cfg.store).await?;
    }
    let store = open_store(&cfg.store)?;
    let env = real_env(store).map_err(|e| format!("rng: {e}"))?;
    let opts = DbOptions {
        root: cfg.root.clone(),
        wal: WalOptions {
            flush_interval: cfg.group_commit,
            ..WalOptions::default()
        },
        ..DbOptions::default()
    };
    let (db, rec) = Db::open(env, opts)
        .await
        .map_err(|e| format!("open: {e}"))?;
    eprintln!(
        "cirrus-writer: writer epoch {}, manifest {}, fenced WAL at {}, replayed {} records",
        rec.writer_epoch, rec.manifest_version, rec.fence_id, rec.replayed_records
    );
    let db = Arc::new(db);
    let gc = db.clone();
    let group_commit = tokio::spawn(async move { gc.wal().run_group_commit().await });
    let mut out = std::io::stdout().lock();
    let esc = |b: &[u8]| b.escape_ascii().to_string();
    let result = async {
        for cmd in &cfg.cmds {
            match cmd {
                Cmd::Put(k, v) => db.put(k.clone(), v.clone()).await,
                Cmd::Del(k) => db.delete(k.clone()).await,
                Cmd::Get(k) => db.get(k.as_bytes()).await.map(|v| {
                    let _ = writeln!(out, "{}", v.map_or("(absent)".to_owned(), |v| esc(&v)));
                }),
                Cmd::Scan(s, e) => db
                    .scan(s.as_bytes(), e.as_deref().map(str::as_bytes))
                    .await
                    .map(|rows| {
                        for (k, v) in rows {
                            let _ = writeln!(out, "{}\t{}", esc(&k), esc(&v));
                        }
                    }),
            }
            .map_err(|e| format!("{cmd:?}: {e}"))?;
        }
        if cfg.flush {
            loop {
                match db
                    .flush_memtable()
                    .await
                    .map_err(|e| format!("flush: {e}"))?
                {
                    MemtableFlush::Nothing => break,
                    MemtableFlush::Committed {
                        manifest_version, ..
                    } => {
                        eprintln!("cirrus-writer: flushed, manifest {manifest_version}");
                    }
                    MemtableFlush::AlreadyRunning => {
                        tokio::time::sleep(Duration::from_millis(10)).await
                    }
                }
            }
        }
        Ok(())
    }
    .await;
    group_commit.abort();
    result
}

fn main() -> ExitCode {
    let cfg = match config(std::env::args().skip(1), std::io::stdin().lock()) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("cirrus-writer: {e}\n{USAGE}");
            return ExitCode::from(64);
        }
    };
    let rt = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(e) => {
            eprintln!("cirrus-writer: tokio runtime: {e}");
            return ExitCode::from(1);
        }
    };
    match rt.block_on(run(cfg)) {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("cirrus-writer: {e}");
            ExitCode::from(1)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn commands_parse() {
        assert_eq!(
            parse_cmd("put k hello world").unwrap(),
            Some(Cmd::Put("k".into(), "hello world".into()))
        );
        assert_eq!(parse_cmd("del k").unwrap(), Some(Cmd::Del("k".into())));
        assert_eq!(parse_cmd("get k").unwrap(), Some(Cmd::Get("k".into())));
        assert_eq!(
            parse_cmd("scan").unwrap(),
            Some(Cmd::Scan(String::new(), None))
        );
        assert_eq!(
            parse_cmd("scan a z").unwrap(),
            Some(Cmd::Scan("a".into(), Some("z".into())))
        );
        assert_eq!(parse_cmd("  # comment").unwrap(), None);
        assert!(parse_cmd("put k").is_err());
        assert!(parse_cmd("get a b").is_err());
        assert!(parse_cmd("frob k").is_err());
    }

    #[test]
    fn exec_splits_on_semicolons_and_flags_are_checked() {
        let a = |v: &[&str]| v.iter().map(|s| (*s).to_owned()).collect::<Vec<_>>();
        let c = config(
            a(&["--store", "local:/x", "--exec", "put a 1; get a"]),
            &b""[..],
        )
        .unwrap();
        assert_eq!(c.cmds.len(), 2);
        assert_eq!(c.root, "db/");
        let c = config(a(&["--store", "local:/x"]), &b"put a 1\nscan\n"[..]).unwrap();
        assert_eq!(c.cmds.len(), 2);
        assert!(
            config(a(&["--exec", "get a"]), &b""[..]).is_err(),
            "--store required"
        );
        assert!(config(a(&["--store", "local:/x", "--bogus", "1"]), &b""[..]).is_err());
    }
}
