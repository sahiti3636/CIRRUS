//! `cirrus-reader`: a read replica process (CLAUDE.md §4.7,
//! docs/design.md §9). It reads only SSTs referenced by the newest
//! manifest and never writes to the store. All read logic lives in
//! `cirrus_engine::replica` and is deterministic; this binary only supplies
//! the real store, clock and timers.
//!
//! ```text
//! cirrus-reader --store local:PATH | s3:BUCKET [--root PREFIX]
//!               (--get KEY | --scan [--start KEY] [--end KEY] | --follow [--poll-ms N])
//! ```
//! - `--get KEY`: print the value and exit 0; exit 1 if the key is absent.
//! - `--scan`: print one `key<TAB>value` line per entry with
//!   `start <= key < end` (both optional).
//! - `--follow`: poll the manifest every `--poll-ms` (default 1000) forever,
//!   printing `manifest N` each time the replica advances. Refresh errors go
//!   to stderr and are not fatal: the replica keeps serving what it holds.
//!
//! Keys and values are printed with `escape_ascii`, so binary data, tabs and
//! newlines can't break the line format. Exits 1 on a store error, 64 on bad
//! usage.

// Binaries do real I/O and use real time (CLAUDE.md §5 exemption table).
#![allow(clippy::disallowed_methods, clippy::disallowed_types)]

use std::io::Write;
use std::ops::ControlFlow;
use std::process::ExitCode;
use std::time::Duration;

use cirrus_cli::{open_store, parse_flags, real_env};
use cirrus_engine::{Refresh, Replica, ReplicaOptions};

const USAGE: &str = "usage: cirrus-reader --store local:PATH|s3:BUCKET [--root PREFIX] \
(--get KEY | --scan [--start KEY] [--end KEY] | --follow [--poll-ms N])";

#[derive(Debug, PartialEq, Eq)]
enum Mode {
    Get(String),
    Scan { start: String, end: Option<String> },
    Follow,
}

#[derive(Debug)]
struct Config {
    store: String,
    opts: ReplicaOptions,
    mode: Mode,
}

/// Why `run` failed: decides the exit code.
enum Failure {
    /// `--get` of an absent key: exit 1, no message.
    NotFound,
    Error(String),
}

impl From<String> for Failure {
    fn from(e: String) -> Self {
        Failure::Error(e)
    }
}

fn config(args: impl IntoIterator<Item = String>) -> Result<Config, String> {
    let flags = parse_flags(args, &["scan", "follow"])?;
    let known = [
        "store", "root", "get", "scan", "start", "end", "follow", "poll-ms",
    ];
    if let Some(bad) = flags.keys().find(|k| !known.contains(&k.as_str())) {
        return Err(format!("unknown flag --{bad}"));
    }
    let store = flags.get("store").ok_or("--store is required")?.clone();
    let modes = ["get", "scan", "follow"]
        .iter()
        .filter(|m| flags.contains_key(**m))
        .count();
    if modes != 1 {
        return Err("exactly one of --get, --scan, --follow is required".to_owned());
    }
    let mode = if let Some(k) = flags.get("get") {
        Mode::Get(k.clone())
    } else if flags.contains_key("scan") {
        Mode::Scan {
            start: flags.get("start").cloned().unwrap_or_default(),
            end: flags.get("end").cloned(),
        }
    } else {
        Mode::Follow
    };
    if !matches!(mode, Mode::Scan { .. })
        && (flags.contains_key("start") || flags.contains_key("end"))
    {
        return Err("--start and --end need --scan".to_owned());
    }
    if mode != Mode::Follow && flags.contains_key("poll-ms") {
        return Err("--poll-ms needs --follow".to_owned());
    }
    let mut opts = ReplicaOptions {
        root: flags.get("root").cloned().unwrap_or_default(),
        ..Default::default()
    };
    if let Some(v) = flags.get("poll-ms") {
        let ms: u64 = v
            .parse()
            .map_err(|_| format!("--poll-ms: not a number: {v:?}"))?;
        opts.manifest_poll_interval = Duration::from_millis(ms);
    }
    Ok(Config { store, opts, mode })
}

fn out(line: std::fmt::Arguments<'_>) -> Result<(), String> {
    let mut o = std::io::stdout().lock();
    o.write_fmt(line)
        .and_then(|()| o.write_all(b"\n"))
        .and_then(|()| o.flush())
        .map_err(|e| format!("stdout: {e}"))
}

async fn run(cfg: Config) -> Result<(), Failure> {
    let store = open_store(&cfg.store)?;
    let env = real_env(store).map_err(|e| format!("randomness: {e}"))?;
    let r = Replica::open(env, cfg.opts)
        .await
        .map_err(|e| format!("open: {e}"))?;
    match cfg.mode {
        Mode::Get(k) => match r.get(k.as_bytes()).await.map_err(|e| e.to_string())? {
            Some(v) => Ok(out(format_args!("{}", v.escape_ascii()))?),
            None => Err(Failure::NotFound),
        },
        Mode::Scan { start, end } => {
            let rows = r
                .scan(start.as_bytes(), end.as_deref().map(str::as_bytes))
                .await
                .map_err(|e| e.to_string())?;
            for (k, v) in rows {
                out(format_args!("{}\t{}", k.escape_ascii(), v.escape_ascii()))?;
            }
            Ok(())
        }
        Mode::Follow => {
            out(format_args!("manifest {}", r.version()))?;
            let mut failed = None;
            r.follow(|res| {
                let printed = match res {
                    Ok(Refresh::Advanced { to, .. }) => out(format_args!("manifest {to}")),
                    Ok(Refresh::Unchanged { .. }) => Ok(()),
                    Ok(Refresh::Stale { held, seen }) => {
                        eprintln!("cirrus-reader: store showed manifest {seen}, holding {held}");
                        Ok(())
                    }
                    Err(e) => {
                        eprintln!("cirrus-reader: refresh failed: {e}; still serving");
                        Ok(())
                    }
                };
                // Stop only when stdout is gone (e.g. the pipe was closed).
                match printed {
                    Ok(()) => ControlFlow::Continue(()),
                    Err(e) => {
                        failed = Some(e);
                        ControlFlow::Break(())
                    }
                }
            })
            .await;
            Err(Failure::Error(
                failed.unwrap_or_else(|| "follow stopped".to_owned()),
            ))
        }
    }
}

fn main() -> ExitCode {
    let cfg = match config(std::env::args().skip(1)) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("cirrus-reader: {e}\n{USAGE}");
            return ExitCode::from(64);
        }
    };
    let rt = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(e) => {
            eprintln!("cirrus-reader: tokio runtime: {e}");
            return ExitCode::from(1);
        }
    };
    match rt.block_on(run(cfg)) {
        Ok(()) => ExitCode::SUCCESS,
        Err(Failure::NotFound) => ExitCode::from(1),
        Err(Failure::Error(e)) => {
            eprintln!("cirrus-reader: {e}");
            ExitCode::from(1)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cfg(a: &[&str]) -> Result<Config, String> {
        config(a.iter().map(|s| (*s).to_owned()))
    }

    #[test]
    fn modes_parse_and_conflicts_are_rejected() {
        let c = cfg(&["--store", "local:/x", "--get", "k"]).expect("get");
        assert_eq!(c.mode, Mode::Get("k".to_owned()));
        let c = cfg(&["--store", "local:/x", "--scan", "--end", "m"]).expect("scan");
        assert_eq!(
            c.mode,
            Mode::Scan {
                start: String::new(),
                end: Some("m".to_owned())
            }
        );
        let c = cfg(&[
            "--store",
            "s3:b",
            "--root",
            "db/",
            "--follow",
            "--poll-ms",
            "20",
        ])
        .expect("follow");
        assert_eq!(c.mode, Mode::Follow);
        assert_eq!(c.opts.root, "db/");
        assert_eq!(c.opts.manifest_poll_interval, Duration::from_millis(20));
        assert_eq!(
            cfg(&["--store", "s3:b", "--follow"])
                .expect("default poll")
                .opts
                .manifest_poll_interval,
            Duration::from_secs(1)
        );
        for bad in [
            &["--get", "k"][..],
            &["--store", "s3:b"],
            &["--store", "s3:b", "--get", "k", "--scan"],
            &["--store", "s3:b", "--get", "k", "--start", "a"],
            &["--store", "s3:b", "--scan", "--poll-ms", "5"],
            &["--store", "s3:b", "--follow", "--poll-ms", "x"],
            &["--store", "s3:b", "--follow", "--bogus", "1"],
        ] {
            assert!(cfg(bad).is_err(), "{bad:?}");
        }
    }
}
