// Copyright 2025-2026 LabOverWire. All rights reserved.
// SPDX-License-Identifier: AGPL-3.0-only

#[path = "../../mqdb-agent/tests/running_agent/mod.rs"]
mod running_agent;

use mqdb_agent::{Database, MqdbAgent};
use running_agent::RunningAgent;
use serde_json::Value;
use tempfile::TempDir;
use tokio::process::Command;

const REJECT_EVERY_CREATE: &str = r#"{"missing": {"type": "string", "required": true}}"#;
const REJECT_EVERY_UNIQUE_CREATE: &str = r#"{"bench_unique_field": {"type": "string"}, "missing": {"type": "string", "required": true}}"#;
const REJECT_EVERY_CHILD: &str =
    r#"{"parent_id": {"type": "string"}, "missing": {"type": "string", "required": true}}"#;

async fn start_agent() -> RunningAgent {
    let dir = TempDir::new().expect("agent database dir");
    let db = Database::open(dir.path())
        .await
        .expect("open agent database");
    RunningAgent::start(MqdbAgent::new(db).with_anonymous(true), dir).await
}

async fn run_mqdb(args: &[&str]) -> (bool, String, String) {
    let output = Command::new(env!("CARGO_BIN_EXE_mqdb"))
        .args(args)
        .output()
        .await
        .expect("failed to execute mqdb");
    (
        output.status.success(),
        String::from_utf8_lossy(&output.stdout).to_string(),
        String::from_utf8_lossy(&output.stderr).to_string(),
    )
}

async fn run_bench(port: u16, args: &[&str]) -> (bool, String, String) {
    let broker = format!("127.0.0.1:{port}");
    let mut command = vec!["bench", "db", "--broker", broker.as_str()];
    command.extend_from_slice(args);
    run_mqdb(&command).await
}

fn bench_json(stdout: &str, stderr: &str) -> Value {
    let start = stdout.find("\n{").map_or(0, |newline| newline + 1);
    serde_json::from_str(stdout[start..].trim())
        .unwrap_or_else(|e| panic!("bench JSON parse failed: {e}\n{stdout}\n{stderr}"))
}

async fn set_schema(port: u16, entity: &str, schema: &str) -> TempDir {
    let dir = TempDir::new().expect("schema dir");
    let path = dir.path().join("schema.json");
    std::fs::write(&path, schema).expect("write schema");
    let (set, out, err) = run_mqdb(&[
        "schema",
        "set",
        entity,
        "--file",
        path.to_str().expect("utf-8 schema path"),
        "--broker",
        &format!("127.0.0.1:{port}"),
    ])
    .await;
    assert!(set, "schema set should succeed: {out}{err}");
    dir
}

#[tokio::test]
async fn async_run_with_every_write_rejected_fails_with_the_first_error() {
    let agent = start_agent().await;
    let schema = set_schema(agent.port, "rej_async", REJECT_EVERY_CREATE).await;

    let (success, stdout, stderr) = run_bench(
        agent.port,
        &[
            "--entity",
            "rej_async",
            "--op",
            "insert",
            "--async",
            "--duration",
            "1",
            "--format",
            "json",
        ],
    )
    .await;

    assert!(
        !success,
        "an async run with no success must fail: {stdout}{stderr}"
    );
    let result = bench_json(&stdout, &stderr);
    assert_eq!(result["successful"], 0, "{stdout}");
    assert!(result["errors"].as_u64() > Some(0), "{stdout}");
    assert!(
        result["first_error"]
            .as_str()
            .is_some_and(|e| e.contains("schema validation failed")),
        "{stdout}"
    );
    assert!(
        stderr.contains("no async insert operation succeeded"),
        "{stdout}{stderr}"
    );

    drop(schema);
    agent.stop().await;
}

#[tokio::test]
async fn async_reads_fail_when_seeding_stores_nothing() {
    let agent = start_agent().await;
    let schema = set_schema(agent.port, "rej_async", REJECT_EVERY_CREATE).await;

    let (success, stdout, stderr) = run_bench(
        agent.port,
        &[
            "--entity",
            "rej_async",
            "--op",
            "get",
            "--async",
            "--duration",
            "1",
        ],
    )
    .await;
    assert!(
        !success,
        "async reads over an empty seed must fail: {stdout}{stderr}"
    );
    assert!(
        stderr
            .contains("seeding stored none of the 1000 records, so --op get has nothing to act on"),
        "{stdout}{stderr}"
    );

    drop(schema);
    agent.stop().await;
}

#[tokio::test]
async fn unique_counts_only_unique_violations_as_conflicts() {
    let agent = start_agent().await;
    let schema = set_schema(agent.port, "rej_unique", REJECT_EVERY_UNIQUE_CREATE).await;
    let unique_args = [
        "--op",
        "unique",
        "--attempts-per-client",
        "3",
        "--concurrency",
        "2",
        "--format",
        "json",
    ];

    let mut rejected = vec!["--entity", "rej_unique"];
    rejected.extend_from_slice(&unique_args);
    let (success, stdout, stderr) = run_bench(agent.port, &rejected).await;
    assert!(
        !success,
        "a unique run with no success must fail: {stdout}{stderr}"
    );
    let result = bench_json(&stdout, &stderr);
    assert_eq!(result["successes_total"], 0, "{stdout}");
    assert_eq!(result["conflicts_total"], 0, "{stdout}");
    assert_eq!(result["errors_total"], 6, "{stdout}");
    assert!(
        result["first_error"]
            .as_str()
            .is_some_and(|e| e.contains("schema validation failed")),
        "{stdout}"
    );

    let mut contested = vec!["--entity", "contested"];
    contested.extend_from_slice(&unique_args);
    let (success, stdout, stderr) = run_bench(agent.port, &contested).await;
    assert!(success, "one create wins the contest: {stdout}{stderr}");
    let result = bench_json(&stdout, &stderr);
    assert_eq!(result["successes_total"], 1, "{stdout}");
    assert_eq!(result["conflicts_total"], 5, "{stdout}");
    assert_eq!(result["errors_total"], 0, "{stdout}");

    drop(schema);
    agent.stop().await;
}

#[tokio::test]
async fn unique_fails_when_the_constraint_is_refused() {
    let agent = start_agent().await;
    let broker = format!("127.0.0.1:{}", agent.port);
    for _ in 0..2 {
        let (created, out, err) = run_mqdb(&[
            "create",
            "dup_unique",
            "-d",
            r#"{"bench_unique_field":"taken"}"#,
            "--broker",
            &broker,
        ])
        .await;
        assert!(created, "seed duplicate: {out}{err}");
    }

    let (success, stdout, stderr) = run_bench(
        agent.port,
        &[
            "--entity",
            "dup_unique",
            "--op",
            "unique",
            "--attempts-per-client",
            "2",
        ],
    )
    .await;

    assert!(
        !success,
        "a refused constraint must fail the run: {stdout}{stderr}"
    );
    assert!(
        stderr.contains("add the constraint on dup_unique: 400"),
        "{stdout}{stderr}"
    );

    agent.stop().await;
}

#[tokio::test]
async fn changefeed_counts_rejected_writes_as_errors() {
    let agent = start_agent().await;
    let schema = set_schema(agent.port, "rej_cf", REJECT_EVERY_CREATE).await;

    let (success, stdout, stderr) = run_bench(
        agent.port,
        &[
            "--entity",
            "rej_cf",
            "--op",
            "changefeed",
            "--write-rate",
            "5",
            "--duration",
            "1",
            "--format",
            "json",
        ],
    )
    .await;

    assert!(
        !success,
        "a changefeed run with no write stored must fail: {stdout}{stderr}"
    );
    let result = bench_json(&stdout, &stderr);
    assert_eq!(result["writes_ok"], 0, "{stdout}");
    assert_eq!(result["write_errors"], 5, "{stdout}");
    assert_eq!(result["events_missing"], 0, "{stdout}");
    assert!(
        result["first_error"]
            .as_str()
            .is_some_and(|e| e.contains("schema validation failed")),
        "{stdout}"
    );
    assert!(
        stderr.contains("no changefeed write succeeded (5 errors, 0 unanswered)"),
        "{stdout}{stderr}"
    );

    drop(schema);
    agent.stop().await;
}

#[tokio::test]
async fn cascade_fails_on_a_refused_constraint_or_setup_write() {
    let agent = start_agent().await;
    let no_parent_field = set_schema(agent.port, "nofk_child", REJECT_EVERY_CREATE).await;
    let rejects_children = set_schema(agent.port, "rejcc_child", REJECT_EVERY_CHILD).await;

    let (success, stdout, stderr) = run_bench(
        agent.port,
        &[
            "--entity",
            "nofk",
            "--op",
            "cascade",
            "--children",
            "2",
            "--runs",
            "1",
        ],
    )
    .await;
    assert!(
        !success,
        "a refused foreign key must fail the run: {stdout}{stderr}"
    );
    assert!(
        stderr.contains("add the constraint on nofk_child: 400"),
        "{stdout}{stderr}"
    );

    let (success, stdout, stderr) = run_bench(
        agent.port,
        &[
            "--entity",
            "rejcc",
            "--op",
            "cascade",
            "--children",
            "2",
            "--runs",
            "1",
        ],
    )
    .await;
    assert!(
        !success,
        "a rejected setup create must fail the run: {stdout}{stderr}"
    );
    assert!(
        stderr.contains("setup create on rejcc_child: 400 schema validation failed"),
        "{stdout}{stderr}"
    );

    drop(no_parent_field);
    drop(rejects_children);
    agent.stop().await;
}

#[tokio::test]
async fn extended_modes_refuse_cleanup() {
    let agent = start_agent().await;

    for (mode, args) in [
        (
            "--async",
            ["--op", "insert", "--async", "--duration", "1"].as_slice(),
        ),
        (
            "--op unique",
            ["--op", "unique", "--attempts-per-client", "1"].as_slice(),
        ),
        (
            "--op changefeed",
            ["--op", "changefeed", "--write-rate", "1", "--duration", "1"].as_slice(),
        ),
        (
            "--op cascade",
            ["--op", "cascade", "--children", "1", "--runs", "1"].as_slice(),
        ),
    ] {
        let mut command = vec!["--entity", "cleanup_refused", "--cleanup"];
        command.extend_from_slice(args);
        let (success, stdout, stderr) = run_bench(agent.port, &command).await;
        assert!(!success, "{mode} must refuse --cleanup: {stdout}{stderr}");
        assert!(
            stderr.contains(&format!("--cleanup is not supported by {mode}")),
            "{stdout}{stderr}"
        );
    }

    agent.stop().await;
}

#[tokio::test]
async fn cascade_refuses_runs_without_children() {
    let agent = start_agent().await;

    let (success, stdout, stderr) = run_bench(
        agent.port,
        &[
            "--entity",
            "no_children",
            "--op",
            "cascade",
            "--children",
            "0",
            "--runs",
            "1",
        ],
    )
    .await;
    assert!(!success, "--children 0 must be refused: {stdout}{stderr}");
    assert!(
        stderr.contains("--children must be at least 1"),
        "{stdout}{stderr}"
    );

    agent.stop().await;
}

#[tokio::test]
async fn async_and_changefeed_pass_when_writes_are_stored() {
    let agent = start_agent().await;

    let (success, stdout, stderr) = run_bench(
        agent.port,
        &[
            "--entity",
            "ok_async",
            "--op",
            "insert",
            "--async",
            "--duration",
            "1",
            "--format",
            "json",
        ],
    )
    .await;
    assert!(success, "{stdout}{stderr}");
    let result = bench_json(&stdout, &stderr);
    assert!(result["successful"].as_u64() > Some(0), "{stdout}");
    assert_eq!(result["errors"], 0, "{stdout}");
    assert_eq!(result["first_error"], Value::Null, "{stdout}");

    let (success, stdout, stderr) = run_bench(
        agent.port,
        &[
            "--entity",
            "ok_cf",
            "--op",
            "changefeed",
            "--write-rate",
            "5",
            "--duration",
            "1",
            "--format",
            "json",
        ],
    )
    .await;
    assert!(success, "{stdout}{stderr}");
    let result = bench_json(&stdout, &stderr);
    assert_eq!(result["writes_ok"], 5, "{stdout}");
    assert_eq!(result["write_errors"], 0, "{stdout}");
    assert_eq!(result["events_received"], 5, "{stdout}");

    agent.stop().await;
}

#[tokio::test]
async fn cascade_receives_every_child_delete_event() {
    let agent = start_agent().await;

    let (success, stdout, stderr) = run_bench(
        agent.port,
        &[
            "--entity",
            "ok_cc",
            "--op",
            "cascade",
            "--children",
            "2",
            "--runs",
            "1",
            "--format",
            "json",
        ],
    )
    .await;
    assert!(success, "{stdout}{stderr}");
    let result = bench_json(&stdout, &stderr);
    assert_eq!(result["expected_events"], 2, "{stdout}");
    assert_eq!(result["events_received"], 2, "{stdout}");
    assert_eq!(result["events_missing"], 0, "{stdout}");

    agent.stop().await;
}
