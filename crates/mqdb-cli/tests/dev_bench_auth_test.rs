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

fn mqdb() -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_mqdb"));
    for (name, _) in std::env::vars_os() {
        if name.to_string_lossy().starts_with("MQDB_") {
            command.env_remove(name);
        }
    }
    command
}

fn passwd_line(user: &str, pass: &str) -> String {
    let output = mqdb()
        .args(["passwd", user, "-b", pass])
        .output()
        .expect("run mqdb passwd");
    assert!(output.status.success(), "mqdb passwd must succeed");
    String::from_utf8_lossy(&output.stdout).into_owned()
}

fn list_as(port: u16, credentials: &[&str]) -> Output {
    mqdb()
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

fn run_bench(
    db: &Path,
    port: u16,
    mut command: Command,
    baseline: Option<&Path>,
) -> (Output, StartedAgent, String) {
    command
        .args(["dev", "bench", "--db"])
        .arg(db)
        .args(["--port", &port.to_string()]);
    if let Some(baseline) = baseline {
        command.arg("--baseline").arg(baseline);
    }
    let output = command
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

fn assert_refused_and_kept(passwd: &Path, contents: &str, port: u16) {
    let db = passwd.with_file_name("bench");
    let (output, agent, text) = run_bench(&db, port, mqdb(), None);

    assert!(
        agent.0.is_none(),
        "dev bench must not start an agent: {text}"
    );
    assert!(!output.status.success(), "dev bench must refuse: {text}");
    assert!(text.contains("is not a dev passwd file"), "{text}");
    assert_eq!(
        std::fs::read_to_string(passwd).expect("read passwd"),
        contents,
        "the passwd file must be left as it was"
    );
}

fn is_running(pid: u32) -> bool {
    Command::new("kill")
        .args(["-0", &pid.to_string()])
        .stderr(std::process::Stdio::null())
        .status()
        .is_ok_and(|status| status.success())
}

#[test]
fn dev_bench_starts_an_authenticated_agent_and_benchmarks_it() {
    let block = free_port_block(1);
    let port = block.port;
    let dir = TempDir::new().expect("temp dir");
    let db = dir.path().join("bench");

    let (output, agent, text) = run_bench(&db, port, mqdb(), None);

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
fn dev_bench_ignores_the_callers_agent_auth_env() {
    let block = free_port_block(1);
    let port = block.port;
    let dir = TempDir::new().expect("temp dir");
    let db = dir.path().join("bench");
    let mut command = mqdb();
    command.env("MQDB_PASSWD", passwd_line("bob", "bob"));

    let (output, agent, text) = run_bench(&db, port, command, None);

    assert!(
        agent.0.is_some(),
        "dev bench must start its own agent: {text}"
    );
    assert!(output.status.success(), "dev bench must succeed: {text}");
}

#[test]
fn a_failing_dev_bench_stops_the_agent_it_started() {
    let block = free_port_block(1);
    let port = block.port;
    let dir = TempDir::new().expect("temp dir");
    let db = dir.path().join("bench");
    let baseline = dir.path().join("missing.json");

    let (output, mut agent, text) = run_bench(&db, port, mqdb(), Some(&baseline));

    let pid = agent.0.expect("dev bench must start its own agent");
    assert!(!output.status.success(), "dev bench must fail: {text}");
    let deadline = Instant::now() + Duration::from_secs(10);
    while is_running(pid) {
        assert!(
            Instant::now() < deadline,
            "the agent dev bench started must be stopped: {text}"
        );
        std::thread::sleep(Duration::from_millis(100));
    }
    agent.0 = None;
}

#[test]
fn dev_bench_keeps_a_passwd_file_with_other_users() {
    let block = free_port_block(1);
    let dir = TempDir::new().expect("temp dir");
    let passwd = dir.path().join("bench-passwd");
    let users = format!(
        "{}{}",
        passwd_line("admin", "admin"),
        passwd_line("bob", "bob")
    );
    std::fs::write(&passwd, &users).expect("write passwd");

    assert_refused_and_kept(&passwd, &users, block.port);
}

#[test]
fn dev_bench_keeps_an_admin_passwd_with_a_chosen_password() {
    let block = free_port_block(1);
    let dir = TempDir::new().expect("temp dir");
    let passwd = dir.path().join("bench-passwd");
    let users = passwd_line("admin", "mysecret");
    std::fs::write(&passwd, &users).expect("write passwd");

    assert_refused_and_kept(&passwd, &users, block.port);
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
    let dev_passwd = passwd_line("admin", "admin");
    std::fs::write(&passwd, &dev_passwd).expect("write passwd");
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

    let (output, agent, text) = run_bench(&db, port, mqdb(), None);
    drop(stand_in);

    assert!(
        agent.0.is_none(),
        "dev bench must not start an agent: {text}"
    );
    assert!(!output.status.success(), "dev bench must refuse: {text}");
    assert!(text.contains("another mqdb process uses"), "{text}");
    assert_eq!(
        std::fs::read_to_string(&passwd).expect("read passwd"),
        dev_passwd,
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
    let users = format!(
        "{}{}",
        passwd_line("admin", "admin"),
        passwd_line("bob", "bob")
    );
    std::fs::write(&passwd, &users).expect("write passwd");

    let output = mqdb()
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
    assert!(text.contains("is not a dev passwd file"), "{text}");
    assert_eq!(
        std::fs::read_to_string(&passwd).expect("read passwd"),
        users,
        "the passwd file must be left as it was"
    );
}

fn write_stand_in(path: &Path, body: &str) {
    std::fs::write(path, format!("#!/bin/sh\n{body}\n")).expect("write stand-in");
    std::fs::set_permissions(path, std::os::unix::fs::PermissionsExt::from_mode(0o755))
        .expect("make stand-in executable");
}

fn env_seen_by_profiled_agent(tool: &str) -> (String, String) {
    let block = free_port_block(1);
    let dir = TempDir::new().expect("temp dir");
    let bin = dir.path().join("bin");
    std::fs::create_dir_all(&bin).expect("stand-in bin dir");
    let profiling = dir.path().join("target/profiling");
    std::fs::create_dir_all(&profiling).expect("profiling dir");
    let recorded = dir.path().join("agent-env");
    let record = format!("env > '{}'", recorded.display());
    write_stand_in(
        &bin.join("cargo"),
        &format!("[ \"$1\" = flamegraph ] && {record}\nexit 0"),
    );
    write_stand_in(&bin.join("samply"), &format!("{record}\nexit 0"));
    write_stand_in(&bin.join("sample"), "exit 0");
    write_stand_in(
        &profiling.join("mqdb"),
        &format!(
            "[ \"$1\" = agent ] && {record} && exec sleep 30 </dev/null >/dev/null 2>&1\nexit 0"
        ),
    );

    let output = mqdb()
        .args([
            "dev",
            "profile",
            "--tool",
            tool,
            "--duration",
            "1",
            "--output",
        ])
        .arg(dir.path().join("out"))
        .arg("--db")
        .arg(dir.path().join("db"))
        .args(["--port", &block.port.to_string(), "db"])
        .current_dir(dir.path())
        .env_remove("CARGO_TARGET_DIR")
        .env(
            "PATH",
            format!(
                "{}:{}",
                bin.display(),
                std::env::var("PATH").unwrap_or_default()
            ),
        )
        .env("MQDB_OWNERSHIP", "notes=owner")
        .env("MQDB_WS_BIND", "127.0.0.1:32599")
        .env("MQDB_PASSWD", "bob:hash")
        .output()
        .expect("run mqdb dev profile");
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let env = std::fs::read_to_string(&recorded).unwrap_or_default();
    (env, text)
}

fn assert_no_caller_mqdb_env(tool: &str) {
    let (env, text) = env_seen_by_profiled_agent(tool);
    assert!(
        env.contains("PATH="),
        "the {tool} agent spawn never ran: {text}"
    );
    let leaked: Vec<&str> = env
        .lines()
        .filter(|line| line.starts_with("MQDB_"))
        .collect();
    assert!(
        leaked.is_empty(),
        "the {tool} agent spawn inherited {leaked:?}: {text}"
    );
}

#[test]
fn dev_profile_with_sample_drops_the_callers_mqdb_env() {
    assert_no_caller_mqdb_env("sample");
}

#[test]
fn dev_profile_with_samply_drops_the_callers_mqdb_env() {
    assert_no_caller_mqdb_env("samply");
}

#[test]
fn dev_profile_with_flamegraph_drops_the_callers_mqdb_env() {
    assert_no_caller_mqdb_env("flamegraph");
}
