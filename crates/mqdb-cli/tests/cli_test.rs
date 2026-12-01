// Copyright 2027 LabOverWire. All rights reserved.
// SPDX-License-Identifier: AGPL-3.0-only

#[path = "../../mqdb-agent/tests/running_agent/mod.rs"]
mod running_agent;

use mqdb_agent::{Database, MqdbAgent};
use running_agent::RunningAgent;
use serde_json::Value;
use std::time::{Duration, Instant};
use tempfile::TempDir;
use tokio::process::Command;

async fn open_db() -> (TempDir, Database) {
    let dir = TempDir::new().expect("agent database dir");
    let db = Database::open(dir.path())
        .await
        .expect("open agent database");
    (dir, db)
}

async fn start_agent_background() -> RunningAgent {
    let (dir, db) = open_db().await;
    RunningAgent::start(MqdbAgent::new(db).with_anonymous(true), dir).await
}

async fn start_agent_with_ownership(passwd: &std::path::Path) -> RunningAgent {
    let (dir, db) = open_db().await;
    let ownership = mqdb_core::types::OwnershipConfig::parse("diagrams=userId")
        .expect("valid ownership config");
    let agent = MqdbAgent::new(db)
        .with_password_file(passwd.to_path_buf())
        .with_ownership_config(ownership);
    RunningAgent::start(agent, dir).await
}

fn mqdb_bin() -> String {
    env!("CARGO_BIN_EXE_mqdb").to_string()
}

async fn run_mqdb(args: &[&str]) -> (bool, String, String) {
    let output = Command::new(mqdb_bin())
        .args(args)
        .output()
        .await
        .expect("failed to execute mqdb");

    let stdout = String::from_utf8_lossy(&output.stdout).to_string();
    let stderr = String::from_utf8_lossy(&output.stderr).to_string();

    (output.status.success(), stdout, stderr)
}

fn parse_json(stdout: &str, stderr: &str) -> Value {
    serde_json::from_str(stdout.trim()).unwrap_or_else(|e| {
        panic!(
            "JSON parse failed: {e}\nstdout ({} bytes): {stdout:?}\nstderr ({} bytes): {stderr:?}",
            stdout.len(),
            stderr.len(),
        )
    })
}

#[tokio::test]
async fn test_cli_share_lifecycle() {
    let pw_dir = TempDir::new().expect("password file dir");
    let pw_path = pw_dir.path().join("passwd");
    let pw_str = pw_path.to_str().expect("utf-8 password file path");
    for (user, pass) in [("alice", "alice"), ("bob", "bob")] {
        let (added, out, err) = run_mqdb(&["passwd", user, "-b", pass, "-f", pw_str]).await;
        assert!(added, "passwd {user} should succeed: {out}{err}");
    }
    let agent = start_agent_with_ownership(&pw_path).await;
    let broker = format!("127.0.0.1:{}", agent.port);

    let (created, create_out, create_err) = run_mqdb(&[
        "create",
        "diagrams",
        "-d",
        r#"{"userId":"alice","title":"D1"}"#,
        "--broker",
        &broker,
        "--user",
        "alice",
        "--pass",
        "alice",
        "--format",
        "json",
    ])
    .await;
    assert!(created, "create should succeed: {create_out}{create_err}");
    let id = parse_json(&create_out, &create_err)["data"]["id"]
        .as_str()
        .expect("created id")
        .to_string();

    let (before, _, _) = run_mqdb(&[
        "read", "diagrams", &id, "--broker", &broker, "--user", "bob", "--pass", "bob", "--format",
        "json",
    ])
    .await;
    assert!(!before, "bob must not read before a grant");

    let (shared_ok, share_out, share_err) = run_mqdb(&[
        "share",
        "diagrams",
        &id,
        "bob",
        "--permission",
        "view",
        "--broker",
        &broker,
        "--user",
        "alice",
        "--pass",
        "alice",
        "--format",
        "json",
    ])
    .await;
    assert!(shared_ok, "share should succeed: {share_out}{share_err}");
    assert_eq!(parse_json(&share_out, &share_err)["status"], "ok");

    let (after, read_out, _) = run_mqdb(&[
        "read", "diagrams", &id, "--broker", &broker, "--user", "bob", "--pass", "bob", "--format",
        "json",
    ])
    .await;
    assert!(after, "bob must read after a view grant");
    assert_eq!(parse_json(&read_out, "")["data"]["title"], "D1");

    let (_, shares_out, _) = run_mqdb(&[
        "shares", "diagrams", &id, "--broker", &broker, "--user", "alice", "--pass", "alice",
        "--format", "json",
    ])
    .await;
    let grants = parse_json(&shares_out, "")["data"]
        .as_array()
        .cloned()
        .unwrap_or_default();
    assert_eq!(grants.len(), 1, "one grant listed: {shares_out}");
    assert_eq!(grants[0]["grantee"], "bob");
    assert_eq!(grants[0]["permission"], "view");

    let (_, shared_list_out, _) = run_mqdb(&[
        "shared", "diagrams", "--broker", &broker, "--user", "bob", "--pass", "bob", "--format",
        "json",
    ])
    .await;
    let resources = parse_json(&shared_list_out, "")["data"]
        .as_array()
        .cloned()
        .unwrap_or_default();
    assert_eq!(
        resources.len(),
        1,
        "bob sees one shared resource: {shared_list_out}"
    );
    assert_eq!(
        resources[0]["title"], "D1",
        "shared returns the hydrated resource, not the grant row"
    );

    let (revoked, _, _) = run_mqdb(&[
        "unshare", "diagrams", &id, "bob", "--broker", &broker, "--user", "alice", "--pass",
        "alice", "--format", "json",
    ])
    .await;
    assert!(revoked, "unshare should succeed");

    let (after_revoke, _, _) = run_mqdb(&[
        "read", "diagrams", &id, "--broker", &broker, "--user", "bob", "--pass", "bob", "--format",
        "json",
    ])
    .await;
    assert!(!after_revoke, "bob must not read after revoke");

    agent.stop().await;
}

#[tokio::test]
async fn test_cli_create_and_read() {
    let agent = start_agent_background().await;
    let port = agent.port;

    let (success, stdout, stderr) = run_mqdb(&[
        "create",
        "users",
        "-d",
        r#"{"name":"Alice","email":"alice@example.com"}"#,
        "--broker",
        &format!("127.0.0.1:{port}"),
        "--format",
        "json",
    ])
    .await;

    assert!(
        success,
        "create should succeed: stderr={stderr}, stdout={stdout}"
    );

    let created = parse_json(&stdout, &stderr);
    let id = created
        .get("data")
        .and_then(|d| d.get("id"))
        .and_then(|v| v.as_str())
        .expect("should have data.id");

    let (success, stdout, stderr) = run_mqdb(&[
        "read",
        "users",
        id,
        "--broker",
        &format!("127.0.0.1:{port}"),
        "--format",
        "json",
    ])
    .await;

    assert!(success, "read should succeed");

    let read = parse_json(&stdout, &stderr);
    let data = read.get("data").expect("should have data");
    assert_eq!(data.get("name").and_then(|v| v.as_str()), Some("Alice"));

    agent.stop().await;
}

#[tokio::test]
async fn test_cli_list() {
    let agent = start_agent_background().await;
    let port = agent.port;

    for i in 1..=3 {
        let data = format!(r#"{{"name":"User{i}","status":"active"}}"#);
        let (success, _, stderr) = run_mqdb(&[
            "create",
            "users",
            "-d",
            &data,
            "--broker",
            &format!("127.0.0.1:{port}"),
        ])
        .await;
        assert!(success, "create should succeed: {stderr}");
    }

    let (success, stdout, stderr) = run_mqdb(&[
        "list",
        "users",
        "--broker",
        &format!("127.0.0.1:{port}"),
        "--format",
        "json",
    ])
    .await;

    assert!(success, "list should succeed");

    let list = parse_json(&stdout, &stderr);
    let data = list.get("data").expect("should have data");
    let items = data.as_array().expect("data should be array");
    assert_eq!(items.len(), 3);

    agent.stop().await;
}

#[tokio::test]
async fn test_cli_update_and_delete() {
    let agent = start_agent_background().await;
    let port = agent.port;

    let (success, stdout, stderr) = run_mqdb(&[
        "create",
        "users",
        "-d",
        r#"{"name":"Bob"}"#,
        "--broker",
        &format!("127.0.0.1:{port}"),
        "--format",
        "json",
    ])
    .await;
    assert!(success, "create should succeed");

    let created = parse_json(&stdout, &stderr);
    let id = created
        .get("data")
        .and_then(|d| d.get("id"))
        .and_then(|v| v.as_str())
        .expect("should have data.id");

    let (success, stdout, stderr) = run_mqdb(&[
        "update",
        "users",
        id,
        "-d",
        r#"{"name":"Bob Smith"}"#,
        "--broker",
        &format!("127.0.0.1:{port}"),
        "--format",
        "json",
    ])
    .await;
    assert!(success, "update should succeed");

    let updated = parse_json(&stdout, &stderr);
    let data = updated.get("data").expect("should have data");
    assert_eq!(data.get("name").and_then(|v| v.as_str()), Some("Bob Smith"));

    let (success, _, _) = run_mqdb(&[
        "delete",
        "users",
        id,
        "--broker",
        &format!("127.0.0.1:{port}"),
    ])
    .await;
    assert!(success, "delete should succeed");

    let (found, stdout, stderr) = run_mqdb(&[
        "read",
        "users",
        id,
        "--broker",
        &format!("127.0.0.1:{port}"),
        "--format",
        "json",
    ])
    .await;
    assert!(!found, "read after delete should fail");
    let response = parse_json(&stdout, &stderr);
    assert_eq!(
        response.get("status").and_then(|v| v.as_str()),
        Some("error"),
        "read after delete should return error status"
    );

    agent.stop().await;
}

#[tokio::test]
async fn test_cli_connect_timeout_against_silent_listener() {
    use std::net::TcpListener;
    use std::sync::mpsc;

    let listener = TcpListener::bind("127.0.0.1:0").expect("bind silent listener");
    let port = listener
        .local_addr()
        .expect("silent listener address")
        .port();

    let silent_hold = Duration::from_secs(30);
    let (accepted_tx, accepted_rx) = mpsc::channel();
    std::thread::spawn(move || {
        if let Ok((stream, _)) = listener.accept() {
            accepted_tx
                .send(Instant::now())
                .expect("the test waits for the accept time");
            std::thread::sleep(silent_hold);
            drop(stream);
        }
    });
    let min_wall = Duration::from_secs(1);
    let max_wall = Duration::from_secs(4);

    let (success, stdout, stderr) = run_mqdb(&[
        "list",
        "users",
        "--broker",
        &format!("127.0.0.1:{port}"),
        "--user",
        "x",
        "--pass",
        "y",
        "--timeout",
        "2",
    ])
    .await;
    let elapsed = accepted_rx
        .recv_timeout(Duration::from_secs(5))
        .unwrap_or_else(|err| {
            panic!(
                "the CLI must connect to the silent listener ({err}): stdout={stdout}, \
                 stderr={stderr}"
            )
        })
        .elapsed();

    assert!(
        !success,
        "command must fail when broker never sends CONNACK: stdout={stdout}, stderr={stderr}",
    );
    let combined = format!("{stdout}{stderr}");
    assert!(
        combined.contains("timed out"),
        "error message must mention timeout: stdout={stdout}, stderr={stderr}",
    );
    assert!(
        elapsed >= min_wall,
        "the 2s connect timeout must not abort within {min_wall:?} of the connection being \
         accepted; {elapsed:?} means --timeout fired early",
    );
    assert!(
        elapsed < max_wall,
        "the 2s connect timeout must abort within {max_wall:?} of the connection being \
         accepted (far below the {silent_hold:?} silent hold); {elapsed:?} means --timeout \
         was ignored or regressed",
    );
}

#[tokio::test]
async fn test_cli_bench_db() {
    let agent = start_agent_background().await;
    let port = agent.port;

    let (success, stdout, stderr) = run_mqdb(&[
        "bench",
        "db",
        "--operations",
        "10",
        "--broker",
        &format!("127.0.0.1:{port}"),
    ])
    .await;

    assert!(
        success,
        "bench db should succeed: stdout={stdout}, stderr={stderr}"
    );
    assert!(
        stdout.contains("ops/s") || stdout.contains("operations"),
        "output should contain benchmark stats"
    );

    agent.stop().await;
}

async fn run_bench_db(port: u16, args: &[&str]) -> (bool, String, String) {
    let broker = format!("127.0.0.1:{port}");
    let mut command = vec!["bench", "db", "--broker", broker.as_str()];
    command.extend_from_slice(args);
    run_mqdb(&command).await
}

fn bench_json(stdout: &str, stderr: &str) -> Value {
    let start = stdout.find("\n{").map_or(0, |newline| newline + 1);
    parse_json(&stdout[start..], stderr)
}

async fn reject_every_insert(port: u16, entity: &str) -> TempDir {
    let dir = TempDir::new().expect("schema dir");
    let schema = dir.path().join("schema.json");
    std::fs::write(
        &schema,
        r#"{"missing": {"type": "string", "required": true}}"#,
    )
    .expect("write schema");
    let (set, out, err) = run_mqdb(&[
        "schema",
        "set",
        entity,
        "--file",
        schema.to_str().expect("utf-8 schema path"),
        "--broker",
        &format!("127.0.0.1:{port}"),
    ])
    .await;
    assert!(set, "schema set should succeed: {out}{err}");
    dir
}

#[tokio::test]
async fn test_cli_bench_db_refuses_reads_without_records() {
    let agent = start_agent_background().await;

    for op in ["get", "update", "delete"] {
        let (success, stdout, stderr) = run_bench_db(
            agent.port,
            &[
                "--entity",
                "never_created",
                "--op",
                op,
                "--operations",
                "5",
                "--format",
                "json",
            ],
        )
        .await;
        assert!(!success, "bench db --op {op} must refuse: {stdout}{stderr}");
        assert!(
            stderr.contains(&format!("--op {op} needs existing records; pass --seed N")),
            "{stdout}{stderr}"
        );
    }

    agent.stop().await;
}

#[tokio::test]
async fn test_cli_bench_db_counts_rejected_inserts_as_errors() {
    let agent = start_agent_background().await;
    let schema = reject_every_insert(agent.port, "rejects").await;

    let (success, stdout, stderr) = run_bench_db(
        agent.port,
        &[
            "--entity",
            "rejects",
            "--op",
            "insert",
            "--operations",
            "4",
            "--format",
            "json",
        ],
    )
    .await;

    assert!(
        !success,
        "a run with no success must fail: {stdout}{stderr}"
    );
    let result = bench_json(&stdout, &stderr);
    assert_eq!(result["inserts"], 0, "{stdout}");
    assert_eq!(result["errors"], 4, "{stdout}");
    assert!(
        stderr.contains("no insert operation succeeded (4 errors)"),
        "{stdout}{stderr}"
    );

    drop(schema);
    agent.stop().await;
}

#[tokio::test]
async fn test_cli_bench_db_counts_error_replies_next_to_successes() {
    let agent = start_agent_background().await;
    let schema = reject_every_insert(agent.port, "rejects").await;

    let (success, stdout, stderr) = run_bench_db(
        agent.port,
        &[
            "--entity",
            "rejects",
            "--op",
            "mixed",
            "--operations",
            "10",
            "--format",
            "json",
        ],
    )
    .await;

    assert!(
        success,
        "lists succeed, so the run must pass: {stdout}{stderr}"
    );
    let result = bench_json(&stdout, &stderr);
    assert_eq!(result["lists"], 2, "{stdout}");
    assert_eq!(result["total_ops"], 2, "{stdout}");
    assert_eq!(result["errors"], 8, "{stdout}");

    drop(schema);
    agent.stop().await;
}

#[tokio::test]
async fn test_cli_bench_db_refuses_reads_when_seeding_stores_nothing() {
    let agent = start_agent_background().await;
    let schema = reject_every_insert(agent.port, "rejects").await;

    let (success, stdout, stderr) = run_bench_db(
        agent.port,
        &[
            "--entity",
            "rejects",
            "--op",
            "get",
            "--seed",
            "3",
            "--operations",
            "2",
        ],
    )
    .await;

    assert!(
        !success,
        "reads with nothing seeded must fail: {stdout}{stderr}"
    );
    assert!(
        stderr.contains("seeding stored none of the 3 records"),
        "{stdout}{stderr}"
    );

    drop(schema);
    agent.stop().await;
}

#[tokio::test]
async fn test_cli_bench_db_counts_deletes_past_the_seeded_records_as_errors() {
    let agent = start_agent_background().await;

    let (success, stdout, stderr) = run_bench_db(
        agent.port,
        &[
            "--entity",
            "deletable",
            "--op",
            "delete",
            "--seed",
            "2",
            "--operations",
            "4",
            "--format",
            "json",
        ],
    )
    .await;

    assert!(success, "two deletes succeed: {stdout}{stderr}");
    let result = bench_json(&stdout, &stderr);
    assert_eq!(result["deletes"], 2, "{stdout}");
    assert_eq!(result["errors"], 2, "{stdout}");
    assert_eq!(
        result["first_error"], "no stored record to delete",
        "{stdout}"
    );

    agent.stop().await;
}

#[tokio::test]
async fn test_cli_bench_db_does_not_time_the_warmup() {
    let agent = start_agent_background().await;

    let launched = Instant::now();
    let (success, stdout, stderr) = run_bench_db(
        agent.port,
        &[
            "--entity",
            "warmed",
            "--op",
            "list",
            "--operations",
            "10",
            "--warmup",
            "1000",
            "--format",
            "json",
        ],
    )
    .await;
    let wall = launched.elapsed().as_secs_f64();

    assert!(success, "{stdout}{stderr}");
    let result = bench_json(&stdout, &stderr);
    assert_eq!(result["lists"], 10, "{stdout}");
    assert_eq!(result["errors"], 0, "{stdout}");
    let measured = result["duration_secs"].as_f64().expect("duration_secs");
    assert!(
        measured * 4.0 < wall,
        "10 timed lists took {measured}s of a {wall}s run, so the 1000 warmup lists were timed: {stdout}"
    );

    agent.stop().await;
}

#[tokio::test]
async fn test_cli_bench_db_mixed_clients_do_not_delete_each_others_records() {
    let agent = start_agent_background().await;

    let (success, stdout, stderr) = run_bench_db(
        agent.port,
        &[
            "--entity",
            "contended",
            "--op",
            "mixed",
            "--operations",
            "4000",
            "--concurrency",
            "16",
            "--seed",
            "20",
            "--no-latency",
            "--format",
            "json",
        ],
    )
    .await;

    assert!(success, "{stdout}{stderr}");
    let result = bench_json(&stdout, &stderr);
    assert_eq!(result["errors"], 0, "{stdout}");
    assert_eq!(result["total_ops"], 4000, "{stdout}");

    agent.stop().await;
}

#[tokio::test]
async fn test_cli_bench_db_warmup_deletes_leave_the_seeded_records() {
    let agent = start_agent_background().await;

    let (success, stdout, stderr) = run_bench_db(
        agent.port,
        &[
            "--entity",
            "warm_deletes",
            "--op",
            "delete",
            "--seed",
            "4",
            "--warmup",
            "6",
            "--operations",
            "8",
            "--concurrency",
            "3",
            "--format",
            "json",
        ],
    )
    .await;

    assert!(success, "{stdout}{stderr}");
    let result = bench_json(&stdout, &stderr);
    assert_eq!(result["deletes"], 4, "{stdout}");
    assert_eq!(result["errors"], 4, "{stdout}");

    agent.stop().await;
}

#[tokio::test]
async fn test_cli_bench_db_cleanup_deletes_every_created_record() {
    let agent = start_agent_background().await;

    let (success, stdout, stderr) = run_bench_db(
        agent.port,
        &[
            "--entity",
            "cleaned",
            "--op",
            "insert",
            "--operations",
            "300",
            "--concurrency",
            "4",
            "--cleanup",
            "--format",
            "json",
        ],
    )
    .await;
    assert!(success, "{stdout}{stderr}");

    let (listed, list_out, list_err) = run_mqdb(&[
        "list",
        "cleaned",
        "--limit",
        "1000",
        "--broker",
        &format!("127.0.0.1:{}", agent.port),
        "--format",
        "json",
    ])
    .await;
    assert!(listed, "{list_out}{list_err}");
    let remaining = parse_json(&list_out, &list_err);
    assert_eq!(
        remaining["data"].as_array().map(Vec::len),
        Some(0),
        "{list_out}"
    );
    assert!(
        stdout.contains("Cleanup deleted 300 of 300 records."),
        "{stdout}{stderr}"
    );

    agent.stop().await;
}
