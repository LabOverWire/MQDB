#![cfg(feature = "cluster")]

mod common;

use common::free_port_block;
use std::process::{Command, Output};
use tempfile::TempDir;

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

fn list_as(port: u16, credentials: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_mqdb"))
        .args([
            "list",
            "bench_probe",
            "--broker",
            &format!("127.0.0.1:{port}"),
            "--timeout",
            "5",
        ])
        .args(credentials)
        .output()
        .expect("run mqdb list")
}

#[test]
fn dev_bench_starts_an_authenticated_agent_and_benchmarks_it() {
    let block = free_port_block(1);
    let port = block.port;
    let dir = TempDir::new().expect("temp dir");
    let db = dir.path().join("bench");

    let output = Command::new(env!("CARGO_BIN_EXE_mqdb"))
        .args(["dev", "bench", "--db"])
        .arg(&db)
        .args(["--port", &port.to_string()])
        .args([
            "pubsub",
            "--publishers",
            "1",
            "--subscribers",
            "1",
            "--duration",
            "1",
        ])
        .env_remove("MQDB_USER")
        .env_remove("MQDB_PASS")
        .output()
        .expect("run mqdb dev bench");
    let stdout = String::from_utf8_lossy(&output.stdout);
    let agent = StartedAgent(started_pid(&stdout));
    let text = format!("{stdout}{}", String::from_utf8_lossy(&output.stderr));

    assert!(
        agent.0.is_some(),
        "dev bench must start its own agent: {text}"
    );
    assert!(output.status.success(), "dev bench must succeed: {text}");

    let anonymous = list_as(port, &[]);
    assert!(
        !anonymous.status.success(),
        "the bench agent must refuse anonymous clients: {}",
        String::from_utf8_lossy(&anonymous.stdout)
    );
    let admin = list_as(port, &["--user", "admin", "--pass", "admin"]);
    assert!(
        admin.status.success(),
        "the bench agent must accept the dev credentials: {}",
        String::from_utf8_lossy(&admin.stderr)
    );
}
