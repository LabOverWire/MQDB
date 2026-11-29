#![cfg(feature = "cluster")]

use std::net::{Ipv4Addr, SocketAddr, TcpStream};
use std::process::{Child, Command};
use std::time::{Duration, Instant};
use tempfile::TempDir;

const PORT: u16 = 32094;

struct Guard(Child);

impl Drop for Guard {
    fn drop(&mut self) {
        if let Ok(None) = self.0.try_wait() {
            self.0.kill().expect("kill the stand-in");
            self.0.wait().expect("reap the stand-in");
        }
    }
}

#[test]
fn a_leftover_suite_node_is_reported_as_in_use_not_as_a_busy_port() {
    let dir = TempDir::new().expect("temp dir");
    let prefix = dir.path().join("e2e");
    let node_dir = dir.path().join(format!("e2e-own-{PORT}-1"));
    std::fs::create_dir_all(&node_dir).expect("node dir");
    let code = format!(
        "import socket,time; s=socket.socket(); s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1); s.bind((\"127.0.0.1\", {PORT})); s.listen(); time.sleep(60)"
    );
    let node = Guard(
        Command::new("python3")
            .args(["-c", &code, "cluster", "start", "--db"])
            .arg(&node_dir)
            .spawn()
            .expect("spawn the stand-in node"),
    );
    let local = SocketAddr::from((Ipv4Addr::LOCALHOST, PORT));
    let deadline = Instant::now() + Duration::from_secs(10);
    while TcpStream::connect_timeout(&local, Duration::from_millis(200)).is_err() {
        assert!(
            Instant::now() < deadline,
            "the stand-in never listened on {PORT}"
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
            &PORT.to_string(),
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
