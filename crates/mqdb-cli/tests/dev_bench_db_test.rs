#![cfg(feature = "cluster")]

mod common;

use common::free_port_block;
use std::path::Path;
use std::process::{Command, Output};
use tempfile::TempDir;

const ADMIN: [&str; 4] = ["--user", "admin", "--pass", "admin"];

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

fn mqdb() -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_mqdb"));
    for (name, _) in std::env::vars_os() {
        if name.to_string_lossy().starts_with("MQDB_") {
            command.env_remove(name);
        }
    }
    command
}

struct BenchRun {
    output: Output,
    text: String,
}

impl BenchRun {
    fn started_pid(&self) -> Option<u32> {
        String::from_utf8_lossy(&self.output.stdout)
            .lines()
            .find_map(|line| line.strip_prefix("Agent started with PID: "))
            .and_then(|pid| pid.trim().parse().ok())
    }

    fn count(&self, label: &str) -> Option<u64> {
        self.text
            .lines()
            .find_map(|line| line.split_once(label))
            .and_then(|(_, rest)| rest.split_whitespace().next())
            .and_then(|count| count.parse().ok())
    }
}

fn bench_db(db: &Path, port: u16, op_args: &[&str]) -> BenchRun {
    let output = mqdb()
        .args(["dev", "bench", "--db"])
        .arg(db)
        .args(["--port", &port.to_string(), "db"])
        .args(op_args)
        .output()
        .expect("run mqdb dev bench db");
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    BenchRun { output, text }
}

fn assert_all_succeeded(run: &BenchRun, operations: u64) {
    assert!(
        run.output.status.success(),
        "dev bench must succeed: {}",
        run.text
    );
    assert_eq!(run.count("Completed:"), Some(operations), "{}", run.text);
    assert_eq!(run.count("Errors:"), Some(0), "{}", run.text);
}

fn records_in_bench_entity(port: u16) -> usize {
    let output = mqdb()
        .args([
            "list",
            "dev_bench_entity",
            "--broker",
            &format!("127.0.0.1:{port}"),
            "--timeout",
            "5",
        ])
        .args(ADMIN)
        .output()
        .expect("run mqdb list");
    assert!(
        output.status.success(),
        "mqdb list must succeed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let listed: serde_json::Value =
        serde_json::from_slice(&output.stdout).expect("mqdb list prints json");
    listed
        .as_array()
        .or_else(|| listed.get("data").and_then(serde_json::Value::as_array))
        .map_or(0, Vec::len)
}

#[test]
fn dev_bench_db_insert_creates_every_record() {
    let block = free_port_block(1);
    let dir = TempDir::new().expect("temp dir");
    let db = dir.path().join("bench");

    let run = bench_db(
        &db,
        block.port,
        &["--op", "insert", "--operations", "6", "--concurrency", "4"],
    );
    let agent = StartedAgent(run.started_pid());

    assert_all_succeeded(&run, 6);
    assert_eq!(records_in_bench_entity(block.port), 6, "{}", run.text);
    drop(agent);
}

#[test]
fn dev_bench_db_reads_updates_and_deletes_records_that_exist() {
    let block = free_port_block(1);
    let dir = TempDir::new().expect("temp dir");
    let db = dir.path().join("bench");

    let first = bench_db(
        &db,
        block.port,
        &["--op", "get", "--operations", "6", "--concurrency", "2"],
    );
    let agent = StartedAgent(first.started_pid());
    assert_all_succeeded(&first, 6);

    for op in ["update", "delete", "list", "mixed"] {
        let run = bench_db(
            &db,
            block.port,
            &["--op", op, "--operations", "10", "--concurrency", "2"],
        );
        assert_all_succeeded(&run, 10);
    }
    drop(agent);
}

#[test]
fn dev_bench_db_refuses_an_unknown_op_before_starting_an_agent() {
    let block = free_port_block(1);
    let dir = TempDir::new().expect("temp dir");
    let db = dir.path().join("bench");

    let run = bench_db(&db, block.port, &["--op", "bogus", "--operations", "2"]);
    let agent = StartedAgent(run.started_pid());

    assert!(agent.0.is_none(), "no agent may start: {}", run.text);
    assert!(!run.output.status.success(), "must refuse: {}", run.text);
    assert!(run.text.contains("invalid value 'bogus'"), "{}", run.text);
}

#[test]
fn dev_bench_db_refuses_zero_operations_before_starting_an_agent() {
    let block = free_port_block(1);
    let dir = TempDir::new().expect("temp dir");
    let db = dir.path().join("bench");

    let run = bench_db(&db, block.port, &["--op", "insert", "--operations", "0"]);
    let agent = StartedAgent(run.started_pid());

    assert!(agent.0.is_none(), "no agent may start: {}", run.text);
    assert!(!run.output.status.success(), "must refuse: {}", run.text);
    assert!(run.text.contains("invalid value '0'"), "{}", run.text);
}

#[test]
fn dev_bench_db_refuses_a_profile_only_op_before_starting_an_agent() {
    let block = free_port_block(1);
    let dir = TempDir::new().expect("temp dir");
    let db = dir.path().join("bench");

    let run = bench_db(
        &db,
        block.port,
        &["--op", "changefeed", "--operations", "2"],
    );
    let agent = StartedAgent(run.started_pid());

    assert!(agent.0.is_none(), "no agent may start: {}", run.text);
    assert!(!run.output.status.success(), "must refuse: {}", run.text);
    assert!(
        run.text
            .contains("dev bench db does not run --op changefeed"),
        "{}",
        run.text
    );
}

#[test]
fn dev_bench_db_takes_an_op_in_any_case() {
    let block = free_port_block(1);
    let dir = TempDir::new().expect("temp dir");
    let db = dir.path().join("bench");

    let run = bench_db(
        &db,
        block.port,
        &["--op", "LIST", "--operations", "2", "--concurrency", "1"],
    );
    let agent = StartedAgent(run.started_pid());

    assert!(
        agent.0.is_some(),
        "dev bench must start its agent: {}",
        run.text
    );
    assert_all_succeeded(&run, 2);
}

#[test]
fn dev_bench_pubsub_refuses_a_short_size_before_starting_an_agent() {
    let block = free_port_block(1);
    let dir = TempDir::new().expect("temp dir");
    let output = mqdb()
        .args(["dev", "bench", "--db"])
        .arg(dir.path().join("bench"))
        .args(["--port", &block.port.to_string(), "pubsub", "--size", "4"])
        .output()
        .expect("run mqdb dev bench pubsub");
    let run = BenchRun {
        text: format!(
            "{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        ),
        output,
    };
    let agent = StartedAgent(run.started_pid());

    assert!(agent.0.is_none(), "no agent may start: {}", run.text);
    assert!(!run.output.status.success(), "must refuse: {}", run.text);
    assert!(
        run.text.contains("--size must be at least 8 bytes, got 4"),
        "{}",
        run.text
    );
}

#[test]
fn dev_bench_db_fails_when_no_operation_succeeds() {
    let block = free_port_block(1);
    let dir = TempDir::new().expect("temp dir");
    let db = dir.path().join("bench");

    let warmup = bench_db(
        &db,
        block.port,
        &["--op", "list", "--operations", "1", "--concurrency", "1"],
    );
    let agent = StartedAgent(warmup.started_pid());
    assert!(warmup.output.status.success(), "{}", warmup.text);

    let schema = dir.path().join("schema.json");
    std::fs::write(
        &schema,
        r#"{"missing": {"type": "string", "required": true}}"#,
    )
    .expect("write schema");
    let set = mqdb()
        .args(["schema", "set", "dev_bench_entity", "--file"])
        .arg(&schema)
        .args(["--broker", &format!("127.0.0.1:{}", block.port)])
        .args(ADMIN)
        .output()
        .expect("run mqdb schema set");
    assert!(
        set.status.success(),
        "schema set must succeed: {}",
        String::from_utf8_lossy(&set.stderr)
    );

    let run = bench_db(
        &db,
        block.port,
        &["--op", "insert", "--operations", "2", "--concurrency", "2"],
    );

    assert!(!run.output.status.success(), "must fail: {}", run.text);
    assert!(
        run.text
            .contains("no insert operation succeeded (2 errors)"),
        "{}",
        run.text
    );
    drop(agent);
}
