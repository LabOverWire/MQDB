#![cfg(feature = "cluster")]

mod common;

use common::free_port_block;
use std::net::{Ipv4Addr, SocketAddr, TcpStream};
use std::process::{Child, Command};
use std::time::{Duration, Instant};
use tempfile::TempDir;

struct Guard(Child);

impl Drop for Guard {
    fn drop(&mut self) {
        if let Ok(None) = self.0.try_wait()
            && let Err(e) = self.0.kill().and_then(|()| self.0.wait().map(drop))
        {
            tracing::warn!(pid = self.0.id(), error = %e, "stop the stand-in");
        }
    }
}

#[test]
fn a_leftover_suite_node_is_reported_as_in_use_not_as_a_busy_port() {
    let block = free_port_block(1);
    let port = block.port;
    let dir = TempDir::new().expect("temp dir");
    let prefix = dir.path().join("e2e");
    let node_dir = dir.path().join(format!("e2e-own-{port}-1"));
    std::fs::create_dir_all(&node_dir).expect("node dir");
    let code = format!(
        "import socket,time; s=socket.socket(); s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1); s.bind((\"127.0.0.1\", {port})); s.listen(); time.sleep(60)"
    );
    let node = Guard(
        Command::new("python3")
            .args(["-c", &code, "cluster", "start", "--db"])
            .arg(&node_dir)
            .spawn()
            .expect("spawn the stand-in node"),
    );
    let local = SocketAddr::from((Ipv4Addr::LOCALHOST, port));
    let deadline = Instant::now() + Duration::from_secs(10);
    while TcpStream::connect_timeout(&local, Duration::from_millis(200)).is_err() {
        assert!(
            Instant::now() < deadline,
            "the stand-in never listened on {port}"
        );
        std::thread::sleep(Duration::from_millis(50));
    }

    let output = Command::new(env!("CARGO_BIN_EXE_mqdb"))
        .args([
            "dev",
            "test",
            "--ownership",
            "--nodes",
            "1",
            "--base-port",
            &port.to_string(),
            "--db-prefix",
            &prefix.display().to_string(),
        ])
        .env_remove("MQDB_LICENSE")
        .env_remove("MQDB_LICENSE_FILE")
        .output()
        .expect("run mqdb dev test");
    drop(node);
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );

    assert!(
        text.contains("mqdb nodes still use"),
        "a running node of this suite's prefix must be named, not reported as a busy port: {text}"
    );
}
