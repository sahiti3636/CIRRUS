//! End to end: the `cirrus-writer` binary on a real directory (`LocalFs`),
//! then `cirrus-compactor` and `cirrus-reader` against the same database:
//! the README's "how to run", with `local:` in place of MinIO.

// cirrus-cli is unrestricted (CLAUDE.md §5): this test uses a real temp dir
// and spawns the binaries.
#![allow(clippy::disallowed_methods, clippy::disallowed_types)]

use std::io::Write;
use std::path::PathBuf;
use std::process::{Command, Output, Stdio};

struct TempDir(PathBuf);
impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn temp_dir(name: &str) -> TempDir {
    let d = std::env::temp_dir().join(format!("cirrus-cli-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).expect("temp dir");
    TempDir(d)
}

fn store(dir: &TempDir) -> String {
    format!("local:{}", dir.0.display())
}

fn run(bin: &str, args: &[&str], stdin: Option<&str>) -> Output {
    let mut child = Command::new(bin)
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn");
    let input = stdin.unwrap_or("").to_owned();
    child
        .stdin
        .take()
        .expect("stdin")
        .write_all(input.as_bytes())
        .expect("write stdin");
    child.wait_with_output().expect("wait")
}

fn stdout(o: &Output) -> String {
    assert!(
        o.status.success(),
        "exit {:?}, stderr: {}",
        o.status,
        String::from_utf8_lossy(&o.stderr)
    );
    String::from_utf8(o.stdout.clone()).expect("utf-8")
}

const WRITER: &str = env!("CARGO_BIN_EXE_cirrus-writer");
const READER: &str = env!("CARGO_BIN_EXE_cirrus-reader");
const COMPACTOR: &str = env!("CARGO_BIN_EXE_cirrus-compactor");

#[test]
fn writes_survive_a_restart_and_reach_replicas_after_a_flush() {
    let dir = temp_dir("writer");
    let s = store(&dir);
    let base = ["--store", s.as_str(), "--root", "db/"];

    // First writer: acknowledged writes, read back on the writer itself.
    let mut args = base.to_vec();
    args.extend([
        "--exec",
        "put a 1; put b 2; del a; put c 3; get a; get b; scan",
    ]);
    let out = stdout(&run(WRITER, &args, None));
    assert_eq!(out, "(absent)\n2\nb\t2\nc\t3\n");

    // Not flushed: a replica reads only SSTs (CLAUDE.md §4.7), so it sees
    // nothing yet.
    let mut args = base.to_vec();
    args.push("--scan");
    assert_eq!(stdout(&run(READER, &args, None)), "");

    // Second writer, commands from stdin: fences the first, replays its WAL,
    // then flushes the memtable to an SST.
    let mut args = base.to_vec();
    args.push("--flush");
    let out = stdout(&run(WRITER, &args, Some("put d 4\nget c\n")));
    assert_eq!(out, "3\n");

    let mut args = base.to_vec();
    args.push("--once");
    stdout(&run(COMPACTOR, &args, None));

    let mut args = base.to_vec();
    args.push("--scan");
    assert_eq!(stdout(&run(READER, &args, None)), "b\t2\nc\t3\nd\t4\n");
    let mut args = base.to_vec();
    args.extend(["--get", "a"]);
    let o = run(READER, &args, None);
    // Deleted before the flush: absent, which `--get` reports as exit 1.
    assert_eq!(o.status.code(), Some(1), "{o:?}");
    assert!(o.stdout.is_empty());
}

#[test]
fn bad_commands_are_a_usage_error() {
    let dir = temp_dir("writer-usage");
    let s = store(&dir);
    let o = run(
        WRITER,
        &["--store", s.as_str(), "--exec", "frobnicate x"],
        None,
    );
    assert_eq!(o.status.code(), Some(64), "{o:?}");
}
