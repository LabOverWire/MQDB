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
        if let Ok(None) = self.0.try_wait() {
            let deadline = Instant::now() + Duration::from_secs(10);
            while Instant::now() < deadline && matches!(self.0.try_wait(), Ok(None)) {
                std::thread::sleep(Duration::from_millis(100));
            }
            if let Ok(None) = self.0.try_wait()
                && let Err(e) = self.0.kill().and_then(|()| self.0.wait().map(drop))
            {
                tracing::warn!(pid = self.0.id(), error = %e, "stop the stand-in");
            }
        }
    }
}

#[test]
fn start_cluster_clean_waits_for_a_stopping_node_before_refusing_its_port() {
    let block = free_port_block(1);
    let port = block.port;
    let dir = TempDir::new().expect("temp dir");
    let prefix = dir.path().join("e2e");
    let node_dir = prefix.with_file_name("e2e-1");
    std::fs::create_dir_all(&node_dir).expect("node dir");
    let listener = format!(
        "python3 -c 'import socket,time; s=socket.socket(); s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1); s.bind((\"127.0.0.1\", {port})); s.listen(); time.sleep(30)' & L=$!; trap 'sleep 3; kill $L; wait $L; exit 0' TERM; touch \"$4/trap-set\"; while :; do sleep 1; done"
    );
    let node = Guard(
        Command::new("sh")
            .args(["-c", &listener, "stand-in", "cluster", "start", "--db"])
            .arg(&node_dir)
            .spawn()
            .expect("spawn the stand-in node"),
    );
    std::fs::write(node_dir.join("mqdb.pid"), node.0.id().to_string()).expect("pid file");
    let local = SocketAddr::from((Ipv4Addr::LOCALHOST, port));
    let deadline = Instant::now() + Duration::from_secs(10);
    while !(node_dir.join("trap-set").exists()
        && TcpStream::connect_timeout(&local, Duration::from_millis(200)).is_ok())
    {
        assert!(
            Instant::now() < deadline,
            "the stand-in never listened on {port}"
        );
        std::thread::sleep(Duration::from_millis(50));
    }
    let term = Command::new("kill")
        .arg(node.0.id().to_string())
        .status()
        .expect("run kill");
    assert!(term.success());

    let output = Command::new(env!("CARGO_BIN_EXE_mqdb"))
        .args([
            "dev",
            "start-cluster",
            "--nodes",
            "1",
            "--clean",
            "--base-port",
            &port.to_string(),
            "--no-quic",
            "--db-prefix",
            &prefix.display().to_string(),
        ])
        .env_remove("MQDB_LICENSE")
        .env_remove("MQDB_LICENSE_FILE")
        .output()
        .expect("run mqdb");
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    drop(node);
    let kill = Command::new(env!("CARGO_BIN_EXE_mqdb"))
        .args(["dev", "kill", "--db-prefix", &prefix.display().to_string()])
        .output()
        .expect("run mqdb dev kill");
    assert!(
        kill.status.success(),
        "{}",
        String::from_utf8_lossy(&kill.stderr)
    );

    assert!(
        !stderr.contains("already in use"),
        "--clean must wait for the stopping node before probing its port: {stdout} {stderr}"
    );
    assert!(stdout.contains("Waiting up to"), "{stdout} {stderr}");
}
