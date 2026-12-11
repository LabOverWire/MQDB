// Copyright 2025-2026 LabOverWire. All rights reserved.
// SPDX-License-Identifier: AGPL-3.0-only

#![cfg(feature = "cluster")]

mod common;

use std::ffi::OsStr;
use std::path::Path;
use std::process::{Child, Command, Output, Stdio};
use std::time::{Duration, Instant};

use common::free_port_block;
use tempfile::TempDir;

const STAND_IN_TEST: &str = "stand_in_node_sleeps_when_spawned_as_one";
const STAND_IN_VARIABLE: &str = "DEV_CLEAN_STAND_IN";

#[test]
#[ignore = "spawned by the other tests as a stand-in node"]
fn stand_in_node_sleeps_when_spawned_as_one() {
    if std::env::var_os(STAND_IN_VARIABLE).is_some() {
        std::thread::sleep(Duration::from_secs(60));
    }
}

struct StandIn(Child);

impl Drop for StandIn {
    fn drop(&mut self) {
        if let Err(e) = self.0.kill().and_then(|()| self.0.wait().map(drop)) {
            tracing::warn!(pid = self.0.id(), error = %e, "stop the stand-in");
        }
    }
}

impl StandIn {
    fn is_running(&mut self) -> bool {
        self.0.try_wait().expect("poll the stand-in").is_none()
    }
}

struct StartedAgent(Option<u32>);

impl Drop for StartedAgent {
    fn drop(&mut self) {
        if let Some(pid) = self.0
            && let Err(e) = Command::new("kill")
                .args(["-KILL", &pid.to_string()])
                .status()
        {
            tracing::warn!(pid, error = %e, "stop the bench agent");
        }
    }
}

fn started_pid(stdout: &str) -> Option<u32> {
    stdout
        .lines()
        .find_map(|line| line.strip_prefix("Agent started with PID: "))
        .and_then(|pid| pid.trim().parse().ok())
}

fn listed_by_ps(needle: &str) -> bool {
    Command::new("ps")
        .args(["-ww", "-ax", "-o", "command="])
        .output()
        .is_ok_and(|output| String::from_utf8_lossy(&output.stdout).contains(needle))
}

fn wait_until_listed(marker: &Path) {
    let needle = format!("--node-name {}", marker.display());
    let deadline = Instant::now() + Duration::from_secs(10);
    while !listed_by_ps(&needle) {
        assert!(Instant::now() < deadline, "the stand-in never showed up");
        std::thread::sleep(Duration::from_millis(50));
    }
}

fn stand_in<I, S>(marker: &Path, mode: &str, args: I, setup: impl FnOnce(&mut Command)) -> StandIn
where
    I: IntoIterator<Item = S>,
    S: AsRef<OsStr>,
{
    let mut command = Command::new(std::env::current_exe().expect("own test binary"));
    command
        .args(["--exact", "--ignored", STAND_IN_TEST, "--", mode, "start"])
        .args(["--bind", "127.0.0.1:1", "--node-name"])
        .arg(marker)
        .args(args)
        .env_clear()
        .env(STAND_IN_VARIABLE, "1")
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    setup(&mut command);
    let stand_in = StandIn(command.spawn().expect("spawn the stand-in node"));
    wait_until_listed(marker);
    stand_in
}

fn agent_with_environment(marker: &Path, variable: &str, value: &Path) -> StandIn {
    stand_in(marker, "agent", [] as [&str; 0], |command| {
        command.env(variable, value);
    })
}

fn agent_with_args<I, S>(marker: &Path, args: I) -> StandIn
where
    I: IntoIterator<Item = S>,
    S: AsRef<OsStr>,
{
    stand_in(marker, "agent", args, |_| ())
}

fn agent_with_db(marker: &Path, db: &Path) -> StandIn {
    agent_with_args(marker, [OsStr::new("--db"), db.as_os_str()])
}

fn mqdb(args: &[&str]) -> Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_mqdb"));
    for (name, _) in std::env::vars_os() {
        if name.to_string_lossy().starts_with("MQDB_") {
            command.env_remove(name);
        }
    }
    command
        .args(args)
        .env_remove("CARGO_TARGET_DIR")
        .output()
        .expect("run mqdb")
}

fn text(output: &Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    )
}

fn utf8(path: &Path) -> &str {
    path.to_str().expect("utf-8 path")
}

fn clean(prefix: &Path) -> Output {
    mqdb(&["dev", "clean", "--db-prefix", utf8(prefix)])
}

fn assert_clean_refused(prefix: &Path, kept: &Path) {
    let output = clean(prefix);
    let output_text = text(&output);
    assert!(!output.status.success(), "{output_text}");
    assert!(output_text.contains("still use"), "{output_text}");
    assert!(
        kept.exists(),
        "dev clean removed a path a live node uses: {output_text}"
    );
}

#[test]
fn clean_keeps_a_node_dir_given_only_through_mqdb_db() {
    let root = TempDir::new().expect("temp dir");
    let node_dir = root.path().join("env-1");
    std::fs::create_dir_all(&node_dir).expect("node dir");
    let mut agent = agent_with_environment(&root.path().join("marker"), "MQDB_DB", &node_dir);

    assert_clean_refused(&root.path().join("env"), &node_dir);
    assert!(agent.is_running());
}

#[test]
fn clean_keeps_a_node_dir_whose_mqdb_db_holds_spaces_and_assignments() {
    let root = TempDir::new().expect("temp dir");
    let node_dir = root.path().join("sp ace MQDB_X=1-1");
    std::fs::create_dir_all(&node_dir).expect("node dir");
    let mut agent = agent_with_environment(&root.path().join("marker"), "MQDB_DB", &node_dir);

    assert_clean_refused(&root.path().join("sp ace MQDB_X=1"), &node_dir);
    assert!(agent.is_running());
}

#[test]
fn clean_keeps_a_passwd_file_given_only_through_mqdb_passwd_file() {
    let root = TempDir::new().expect("temp dir");
    let passwd = root.path().join("pw-passwd");
    std::fs::write(&passwd, "admin:x\n").expect("passwd");
    let mut agent =
        agent_with_environment(&root.path().join("marker"), "MQDB_PASSWD_FILE", &passwd);

    assert_clean_refused(&root.path().join("pw"), &passwd);
    assert!(agent.is_running());
}

#[test]
fn clean_keeps_a_node_dir_given_as_db_equals() {
    let root = TempDir::new().expect("temp dir");
    let node_dir = root.path().join("eq --bind x-1");
    std::fs::create_dir_all(&node_dir).expect("node dir");
    let mut agent = agent_with_args(
        &root.path().join("marker"),
        [format!("--db={}", node_dir.display())],
    );

    assert_clean_refused(&root.path().join("eq --bind x"), &node_dir);
    assert!(agent.is_running());
}

#[test]
fn clean_keeps_a_relative_db_resolved_against_the_node_working_directory() {
    let root = TempDir::new().expect("temp dir");
    let node_dir = root.path().join("rel-1");
    std::fs::create_dir_all(&node_dir).expect("node dir");
    let mut agent = stand_in(
        &root.path().join("marker"),
        "cluster",
        ["--db", "rel-1"],
        |command| {
            command.current_dir(root.path());
        },
    );

    assert_clean_refused(&root.path().join("rel"), &node_dir);
    assert!(agent.is_running());
}

#[test]
fn clean_keeps_a_dir_that_holds_a_live_db() {
    let root = TempDir::new().expect("temp dir");
    let node_dir = root.path().join("nested-1");
    let db = node_dir.join("sub");
    std::fs::create_dir_all(&db).expect("nested db");
    let mut agent = agent_with_db(&root.path().join("marker"), &db);

    assert_clean_refused(&root.path().join("nested"), &node_dir);
    assert!(db.is_dir());
    assert!(agent.is_running());
}

#[test]
fn clean_keeps_a_dir_inside_a_live_db() {
    let root = TempDir::new().expect("temp dir");
    let db = root.path().join("outer");
    let node_dir = db.join("c-1");
    std::fs::create_dir_all(&node_dir).expect("node dir inside the db");
    let mut agent = agent_with_db(&root.path().join("marker"), &db);

    assert_clean_refused(&db.join("c"), &node_dir);
    assert!(agent.is_running());
}

#[test]
fn clean_removes_dirs_that_no_live_node_uses() {
    let root = TempDir::new().expect("temp dir");
    let used = root.path().join("used-1");
    let free = [root.path().join("free-1"), root.path().join("free-2")];
    for dir in free.iter().chain([&used]) {
        std::fs::create_dir_all(dir).expect("dir");
    }
    let mut escaped = agent_with_environment(
        &root.path().join("marker-escaped"),
        "MQDB_DB",
        &root.path().join("gone\\M-x?\ny-1"),
    );
    let mut user = agent_with_db(&root.path().join("marker-used"), &used);

    let output = clean(&root.path().join("free"));
    let output_text = text(&output);
    assert!(output.status.success(), "{output_text}");
    assert!(free.iter().all(|dir| !dir.exists()), "{output_text}");
    assert!(used.is_dir());
    assert!(escaped.is_running());
    assert!(user.is_running());
}

#[test]
fn kill_stops_a_node_under_a_prefix_that_looks_like_a_ps_escape() {
    let root = TempDir::new().expect("temp dir");
    let prefix = root.path().join("M-k\\x");
    let node_dir = root.path().join("M-k\\x-1");
    std::fs::create_dir_all(&node_dir).expect("node dir");
    let mut node = stand_in(
        &root.path().join("marker"),
        "cluster",
        [
            OsStr::new("--db"),
            node_dir.as_os_str(),
            OsStr::new("--node-id"),
            OsStr::new("1"),
        ],
        |_| (),
    );
    std::fs::write(node_dir.join("mqdb.pid"), node.0.id().to_string()).expect("pid file");

    let output = mqdb(&["dev", "kill", "--db-prefix", utf8(&prefix)]);
    let output_text = text(&output);
    assert!(output.status.success(), "{output_text}");
    assert!(output_text.contains("stopped"), "{output_text}");
    assert!(!node_dir.join("mqdb.pid").exists(), "{output_text}");
    assert!(!node.is_running(), "{output_text}");
}

#[test]
fn start_cluster_refuses_a_node_dir_given_only_through_mqdb_db() {
    let root = TempDir::new().expect("temp dir");
    let node_dir = root.path().join("s-1");
    std::fs::create_dir_all(&node_dir).expect("node dir");
    std::fs::write(node_dir.join("mqdb.log"), "other run's log").expect("log");
    let mut agent = agent_with_environment(&root.path().join("marker"), "MQDB_DB", &node_dir);
    let block = free_port_block(1);
    let base_port = block.port.to_string();

    let output = mqdb(&[
        "dev",
        "start-cluster",
        "--nodes",
        "1",
        "--base-port",
        &base_port,
        "--no-quic",
        "--db-prefix",
        utf8(&root.path().join("s")),
    ]);
    let output_text = text(&output);
    assert!(!output.status.success(), "{output_text}");
    assert!(output_text.contains("still use"), "{output_text}");
    assert!(!output_text.contains("Starting node"), "{output_text}");
    assert_eq!(
        std::fs::read_to_string(node_dir.join("mqdb.log")).expect("log"),
        "other run's log"
    );
    assert!(agent.is_running());
}

#[test]
fn bench_refuses_a_db_given_only_through_mqdb_db() {
    let root = TempDir::new().expect("temp dir");
    let db = root.path().join("bench");
    std::fs::create_dir_all(&db).expect("db dir");
    std::fs::write(db.join("mqdb.log"), "other run's log").expect("log");
    let mut agent = agent_with_environment(&root.path().join("marker"), "MQDB_DB", &db);
    let block = free_port_block(1);
    let port = block.port.to_string();

    let output = mqdb(&[
        "dev",
        "bench",
        "--db",
        utf8(&db),
        "--port",
        &port,
        "db",
        "--operations",
        "1",
    ]);
    let started = StartedAgent(started_pid(&String::from_utf8_lossy(&output.stdout)));
    let output_text = text(&output);
    assert!(
        started.0.is_none(),
        "dev bench started an agent: {output_text}"
    );
    assert!(!output.status.success(), "{output_text}");
    assert!(
        output_text.contains("another mqdb process uses --db"),
        "{output_text}"
    );
    assert_eq!(
        std::fs::read_to_string(db.join("mqdb.log")).expect("log"),
        "other run's log"
    );
    assert!(agent.is_running());
}
