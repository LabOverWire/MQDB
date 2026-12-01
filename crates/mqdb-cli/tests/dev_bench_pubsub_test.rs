#![cfg(feature = "cluster")]

mod common;

use common::free_port_block;
use std::io::{Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::process::{Child, Command};
use std::time::Duration;
use tempfile::TempDir;

const CONNECT_DELAY: Duration = Duration::from_secs(2);

struct Agent(Child);

impl Drop for Agent {
    fn drop(&mut self) {
        if let Err(e) = self.0.kill().and_then(|()| self.0.wait().map(drop)) {
            tracing::warn!(pid = self.0.id(), error = %e, "stop the bench agent");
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

fn start_agent(dir: &TempDir, port: u16) -> Agent {
    let passwd = dir.path().join("passwd");
    let line = mqdb()
        .args(["passwd", "admin", "-b", "admin"])
        .output()
        .expect("run mqdb passwd");
    assert!(line.status.success(), "mqdb passwd must succeed");
    std::fs::write(&passwd, &line.stdout).expect("write passwd");
    let log = std::fs::File::create(dir.path().join("agent.log")).expect("agent log");
    Agent(
        mqdb()
            .args(["agent", "start", "--db"])
            .arg(dir.path().join("db"))
            .args(["--bind", &format!("127.0.0.1:{port}"), "--passwd"])
            .arg(&passwd)
            .args(["--admin-users", "admin"])
            .stdout(log.try_clone().expect("clone agent log"))
            .stderr(log)
            .spawn()
            .expect("spawn the agent"),
    )
}

fn pipe(mut from: TcpStream, mut to: TcpStream) {
    let mut buffer = [0u8; 16 * 1024];
    while let Ok(read) = from.read(&mut buffer) {
        if read == 0 || to.write_all(&buffer[..read]).is_err() {
            break;
        }
    }
    if let Err(e) = to.shutdown(Shutdown::Write) {
        tracing::debug!(error = %e, "close the proxied stream");
    }
}

fn forward_after_delay(client: TcpStream, upstream_port: u16) {
    std::thread::sleep(CONNECT_DELAY);
    let Ok(upstream) = TcpStream::connect(("127.0.0.1", upstream_port)) else {
        return;
    };
    let (Ok(client_reader), Ok(upstream_reader)) = (client.try_clone(), upstream.try_clone())
    else {
        return;
    };
    std::thread::spawn(move || pipe(client_reader, upstream));
    pipe(upstream_reader, client);
}

fn start_slow_proxy(port: u16, upstream_port: u16) {
    let listener = TcpListener::bind(("127.0.0.1", port)).expect("bind the slow proxy");
    std::thread::spawn(move || {
        for client in listener.incoming().flatten() {
            std::thread::spawn(move || forward_after_delay(client, upstream_port));
        }
    });
}

#[test]
fn a_connect_slower_than_the_duration_still_publishes() {
    let block = free_port_block(2);
    let agent_port = block.port;
    let proxy_port = block.port + 1;
    let dir = TempDir::new().expect("temp dir");
    let agent = start_agent(&dir, agent_port);
    start_slow_proxy(proxy_port, agent_port);

    let output = mqdb()
        .args(["dev", "bench", "--db"])
        .arg(dir.path().join("unused"))
        .args(["--port", &proxy_port.to_string()])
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
    drop(agent);
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );

    assert!(
        !text.contains("Agent started with PID"),
        "dev bench must use the proxied agent: {text}"
    );
    assert!(output.status.success(), "dev bench must succeed: {text}");
    let completed = text
        .lines()
        .find_map(|line| line.split_once("Completed:"))
        .and_then(|(_, rest)| rest.split_whitespace().next())
        .and_then(|count| count.parse::<u64>().ok());
    assert!(
        completed.is_some_and(|count| count > 0),
        "messages must be published: {text}"
    );
}

#[test]
fn a_run_without_publishers_is_refused_before_an_agent_starts() {
    let dir = TempDir::new().expect("temp dir");
    let output = mqdb()
        .args(["dev", "bench", "--db"])
        .arg(dir.path().join("bench"))
        .args(["pubsub", "--publishers", "0"])
        .output()
        .expect("run mqdb dev bench");
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(!output.status.success(), "{text}");
    assert!(text.contains("--publishers"), "{text}");
    assert!(!text.contains("Agent started"), "{text}");
}
