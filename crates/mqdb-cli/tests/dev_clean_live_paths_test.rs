// Copyright 2025-2026 LabOverWire. All rights reserved.
// SPDX-License-Identifier: AGPL-3.0-only

#![cfg(feature = "cluster")]

mod common;

use std::path::Path;
use std::process::{Child, Command, Output};
use std::time::{Duration, Instant};

use common::free_port_block;
use tempfile::TempDir;

struct StandIn(Child);

impl Drop for StandIn {
    fn drop(&mut self) {
        if let Err(e) = self.0.kill().and_then(|()| self.0.wait().map(drop)) {
            tracing::warn!(pid = self.0.id(), error = %e, "stop the stand-in");
        }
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

impl StandIn {
    fn is_running(&mut self) -> bool {
        self.0.try_wait().expect("poll the stand-in").is_none()
    }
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

fn agent_with_environment(marker: &Path, variable: &str, value: &Path) -> StandIn {
    let stand_in = StandIn(
        Command::new("python3")
            .args(["-c", "import time; time.sleep(60)", "agent", "start"])
            .args(["--bind", "127.0.0.1:1", "--node-name"])
            .arg(marker)
            .env_clear()
            .env(variable, value)
            .spawn()
            .expect("spawn the stand-in agent"),
    );
    wait_until_listed(marker);
    stand_in
}

fn agent_with_db(marker: &Path, db: &Path) -> StandIn {
    let stand_in = StandIn(
        Command::new("python3")
            .args(["-c", "import time; time.sleep(60)", "agent", "start"])
            .args(["--bind", "127.0.0.1:1", "--node-name"])
            .arg(marker)
            .arg("--db")
            .arg(db)
            .env_clear()
            .spawn()
            .expect("spawn the stand-in agent"),
    );
    wait_until_listed(marker);
    stand_in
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

fn clean(prefix: &Path) -> Output {
    mqdb(&[
        "dev",
        "clean",
        "--db-prefix",
        prefix.to_str().expect("utf-8 path"),
    ])
}

fn assert_clean_refused(prefix: &Path, kept: &Path) {
    let output = clean(prefix);
    let output_text = text(&output);
    assert!(!output.status.success(), "{output_text}");
    assert!(output_text.contains("still use"), "{output_text}");
    assert!(kept.exists(), "dev clean removed {}", kept.display());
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
        root.path().join("s").to_str().expect("utf-8 path"),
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
        db.to_str().expect("utf-8 path"),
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
