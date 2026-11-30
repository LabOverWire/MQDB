#![cfg(feature = "cluster")]

mod common;

use common::free_port_block;
use std::path::Path;
use std::process::{Child, Command, Output};
use std::time::{Duration, Instant};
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
        .env_remove("MQDB_USER")
        .env_remove("MQDB_PASS")
        .env_remove("MQDB_BROKER")
        .output()
        .expect("run mqdb list")
}

fn run_bench(db: &Path, port: u16) -> (Output, StartedAgent, String) {
    let output = Command::new(env!("CARGO_BIN_EXE_mqdb"))
        .args(["dev", "bench", "--db"])
        .arg(db)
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
        .output()
        .expect("run mqdb dev bench");
    let stdout = String::from_utf8_lossy(&output.stdout);
    let agent = StartedAgent(started_pid(&stdout));
    let text = format!("{stdout}{}", String::from_utf8_lossy(&output.stderr));
    (output, agent, text)
}

const DEV_PASSWD: &str = "admin:$argon2id$v=19$m=19456,t=2,p=1$c2FsdA$aGFzaA\n";

#[test]
fn dev_bench_starts_an_authenticated_agent_and_benchmarks_it() {
    let block = free_port_block(1);
    let port = block.port;
    let dir = TempDir::new().expect("temp dir");
    let db = dir.path().join("bench");

    let (output, agent, text) = run_bench(&db, port);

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

#[test]
fn dev_bench_keeps_a_passwd_file_with_other_users() {
    let block = free_port_block(1);
    let port = block.port;
    let dir = TempDir::new().expect("temp dir");
    let db = dir.path().join("bench");
    let passwd = dir.path().join("bench-passwd");
    let users = format!("{DEV_PASSWD}bob:$argon2id$v=19$m=19456,t=2,p=1$c2FsdA$aGFzaA\n");
    std::fs::write(&passwd, &users).expect("write passwd");

    let (output, agent, text) = run_bench(&db, port);

    assert!(
        agent.0.is_none(),
        "dev bench must not start an agent: {text}"
    );
    assert!(!output.status.success(), "dev bench must refuse: {text}");
    assert!(text.contains("holds users other than admin"), "{text}");
    assert_eq!(
        std::fs::read_to_string(&passwd).expect("read passwd"),
        users,
        "the passwd file must be left as it was"
    );
}

struct StandIn(Child);

impl Drop for StandIn {
    fn drop(&mut self) {
        if let Err(e) = self.0.kill().and_then(|()| self.0.wait().map(drop)) {
            tracing::warn!(pid = self.0.id(), error = %e, "stop the stand-in");
        }
    }
}

fn listed_by_ps(needle: &str) -> bool {
    Command::new("ps")
        .args(["-ww", "-ax", "-o", "command="])
        .output()
        .is_ok_and(|output| String::from_utf8_lossy(&output.stdout).contains(needle))
}

#[test]
fn dev_bench_keeps_a_passwd_file_another_agent_uses() {
    let block = free_port_block(1);
    let port = block.port;
    let dir = TempDir::new().expect("temp dir");
    let db = dir.path().join("bench");
    let passwd = dir.path().join("bench-passwd");
    std::fs::write(&passwd, DEV_PASSWD).expect("write passwd");
    let other_db = dir.path().join("other");
    std::fs::create_dir_all(&other_db).expect("other db");
    let stand_in = StandIn(
        Command::new("python3")
            .args([
                "-c",
                "import time; time.sleep(60)",
                "agent",
                "start",
                "--db",
            ])
            .arg(&other_db)
            .arg("--passwd")
            .arg(&passwd)
            .spawn()
            .expect("spawn the stand-in agent"),
    );
    let needle = format!("--passwd {}", passwd.display());
    let deadline = Instant::now() + Duration::from_secs(10);
    while !listed_by_ps(&needle) {
        assert!(Instant::now() < deadline, "the stand-in never showed up");
        std::thread::sleep(Duration::from_millis(50));
    }

    let (output, agent, text) = run_bench(&db, port);
    drop(stand_in);

    assert!(
        agent.0.is_none(),
        "dev bench must not start an agent: {text}"
    );
    assert!(!output.status.success(), "dev bench must refuse: {text}");
    assert!(text.contains("another mqdb process uses"), "{text}");
    assert_eq!(
        std::fs::read_to_string(&passwd).expect("read passwd"),
        DEV_PASSWD,
        "the passwd file must be left as it was"
    );
}

#[test]
fn dev_profile_keeps_a_passwd_file_with_other_users() {
    let block = free_port_block(1);
    let port = block.port;
    let dir = TempDir::new().expect("temp dir");
    let bin = dir.path().join("bin");
    std::fs::create_dir_all(&bin).expect("shim bin dir");
    let cargo = bin.join("cargo");
    std::fs::write(&cargo, "#!/bin/sh\nexit 1\n").expect("write cargo stand-in");
    std::fs::set_permissions(&cargo, std::os::unix::fs::PermissionsExt::from_mode(0o755))
        .expect("make cargo stand-in executable");
    let db = dir.path().join("profile");
    let passwd = dir.path().join("profile-passwd");
    let users = format!("{DEV_PASSWD}bob:$argon2id$v=19$m=19456,t=2,p=1$c2FsdA$aGFzaA\n");
    std::fs::write(&passwd, &users).expect("write passwd");

    let output = Command::new(env!("CARGO_BIN_EXE_mqdb"))
        .args(["dev", "profile", "--tool", "sample", "--output"])
        .arg(dir.path().join("out"))
        .arg("--db")
        .arg(&db)
        .args(["--port", &port.to_string(), "db"])
        .current_dir(dir.path())
        .env(
            "PATH",
            format!(
                "{}:{}",
                bin.display(),
                std::env::var("PATH").unwrap_or_default()
            ),
        )
        .output()
        .expect("run mqdb dev profile");
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );

    assert!(!output.status.success(), "dev profile must refuse: {text}");
    assert!(text.contains("holds users other than admin"), "{text}");
    assert_eq!(
        std::fs::read_to_string(&passwd).expect("read passwd"),
        users,
        "the passwd file must be left as it was"
    );
}
