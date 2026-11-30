// Copyright 2025-2026 LabOverWire. All rights reserved.
// SPDX-License-Identifier: AGPL-3.0-only

use std::net::{Ipv4Addr, SocketAddr, TcpStream};
use std::path::Path;
use std::process::Command;
use std::time::Duration;

use mqtt5::client::MqttClient;
use mqtt5::types::{PublishOptions, PublishProperties};

use crate::cli_types::ConnectionArgs;
use crate::commands::dev::{
    DEV_ADMIN_PASS, DEV_ADMIN_USER, ensure_dev_passwd, refuse_passwd_in_use,
};
use crate::common::connect_with_timeout;

pub(super) fn broker_listening(port: u16) -> bool {
    let local = SocketAddr::from((Ipv4Addr::LOCALHOST, port));
    TcpStream::connect_timeout(&local, Duration::from_millis(300)).is_ok()
}

fn passwd_prefix(db: &str) -> &str {
    match db.trim_end_matches(std::path::is_separator) {
        "" => db,
        trimmed => trimmed,
    }
}

fn is_dev_passwd(contents: &str) -> bool {
    let mut entries = contents
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty() && !line.starts_with('#'));
    match (entries.next(), entries.next()) {
        (Some(entry), None) => entry.split_once(':').is_some_and(|(user, hash)| {
            user.trim() == DEV_ADMIN_USER
                && mqtt5::broker::auth::PasswordAuthProvider::verify_password(
                    DEV_ADMIN_PASS,
                    hash.trim(),
                )
        }),
        _ => false,
    }
}

fn refuse_foreign_passwd(path: &Path) -> Result<(), String> {
    match std::fs::read_to_string(path) {
        Ok(contents) if !is_dev_passwd(&contents) => Err(format!(
            "{} is not a dev passwd file holding only {DEV_ADMIN_USER}/{DEV_ADMIN_PASS}; pass a different --db",
            path.display()
        )),
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => {
            Err(format!("read {}: {e}", path.display()))
        }
        Ok(_) | Err(_) => Ok(()),
    }
}

pub(super) fn bench_passwd(db: &str) -> Result<String, Box<dyn std::error::Error>> {
    let prefix = passwd_prefix(db);
    let planned = std::path::PathBuf::from(format!("{prefix}-passwd"));
    refuse_passwd_in_use(&planned)?;
    refuse_foreign_passwd(&planned)?;
    let exe = std::env::current_exe()?;
    let path = ensure_dev_passwd(&exe, prefix)?;
    path.into_os_string()
        .into_string()
        .map_err(|path| format!("passwd path {} is not valid UTF-8", path.display()).into())
}

pub(super) fn bench_credentials() -> [String; 4] {
    [
        "--user".to_string(),
        DEV_ADMIN_USER.to_string(),
        "--pass".to_string(),
        DEV_ADMIN_PASS.to_string(),
    ]
}

pub(super) fn agent_args(db: &str, port: u16, passwd: &str) -> [String; 10] {
    [
        "agent".to_string(),
        "start".to_string(),
        "--db".to_string(),
        db.to_string(),
        "--bind".to_string(),
        format!("127.0.0.1:{port}"),
        "--passwd".to_string(),
        passwd.to_string(),
        "--admin-users".to_string(),
        DEV_ADMIN_USER.to_string(),
    ]
}

fn mqdb_env_names(
    vars: impl IntoIterator<Item = (std::ffi::OsString, std::ffi::OsString)>,
) -> Vec<std::ffi::OsString> {
    vars.into_iter()
        .map(|(name, _)| name)
        .filter(|name| name.to_string_lossy().starts_with("MQDB_"))
        .collect()
}

pub(super) fn without_mqdb_env(command: &mut Command) -> &mut Command {
    for name in mqdb_env_names(std::env::vars_os()) {
        command.env_remove(name);
    }
    command
}

pub(super) fn start_agent_for_bench(
    exe: &std::path::Path,
    db: &str,
    port: u16,
) -> Result<std::process::Child, Box<dyn std::error::Error>> {
    let passwd = bench_passwd(db)?;
    std::fs::create_dir_all(db)?;
    let log_file = std::fs::File::create(format!("{db}/mqdb.log"))?;

    let agent = without_mqdb_env(Command::new(exe).args(agent_args(db, port, &passwd)))
        .stdout(log_file.try_clone()?)
        .stderr(log_file)
        .spawn()?;

    Ok(agent)
}

struct ProcessEntry {
    pid: u32,
    ppid: u32,
    executable: String,
}

fn process_table() -> Result<Vec<ProcessEntry>, String> {
    let output = Command::new("ps")
        .args(["-ww", "-ax", "-o", "pid=,ppid=,ucomm="])
        .output()
        .map_err(|e| format!("run ps: {e}"))?;
    if !output.status.success() {
        return Err(format!(
            "ps -ax: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        ));
    }
    Ok(String::from_utf8_lossy(&output.stdout)
        .lines()
        .filter_map(|line| {
            let (pid, rest) = line.trim_start().split_once(char::is_whitespace)?;
            let (ppid, executable) = rest.trim_start().split_once(char::is_whitespace)?;
            Some(ProcessEntry {
                pid: pid.parse().ok()?,
                ppid: ppid.parse().ok()?,
                executable: executable.trim().to_string(),
            })
        })
        .collect())
}

fn is_mqdb_binary(executable: &str) -> bool {
    Path::new(executable)
        .file_name()
        .is_some_and(|name| name == "mqdb")
}

fn descendants_of(table: &[ProcessEntry], root: u32) -> Vec<&ProcessEntry> {
    let mut frontier = vec![root];
    let mut found = Vec::new();
    while let Some(parent) = frontier.pop() {
        for entry in table.iter().filter(|entry| entry.ppid == parent) {
            frontier.push(entry.pid);
            found.push(entry);
        }
    }
    found
}

fn mqdb_processes_below(table: &[ProcessEntry], root: u32) -> Vec<u32> {
    descendants_of(table, root)
        .into_iter()
        .filter(|entry| is_mqdb_binary(&entry.executable))
        .map(|entry| entry.pid)
        .collect()
}

fn is_running(pid: u32) -> bool {
    Command::new("ps")
        .args(["-p", &pid.to_string(), "-o", "stat="])
        .output()
        .map_or(true, |output| {
            let state = String::from_utf8_lossy(&output.stdout);
            let state = state.trim();
            !state.is_empty() && !state.starts_with('Z')
        })
}

pub(super) fn wait_until_gone(pids: &[u32], timeout: Duration) -> Vec<u32> {
    let start = std::time::Instant::now();
    loop {
        let running: Vec<u32> = pids
            .iter()
            .copied()
            .filter(|&pid| is_running(pid))
            .collect();
        if running.is_empty() || start.elapsed() > timeout {
            return running;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
}

fn send(signal: &str, pid: u32) -> Result<(), String> {
    let status = Command::new("kill")
        .args([signal, &pid.to_string()])
        .stderr(std::process::Stdio::null())
        .status()
        .map_err(|e| format!("run kill: {e}"))?;
    if status.success() || !is_running(pid) {
        Ok(())
    } else {
        Err(format!("kill {signal} {pid}: {status}"))
    }
}

fn send_each(signal: &str, pids: &[u32]) -> Result<(), String> {
    let failures: Vec<String> = pids
        .iter()
        .filter_map(|&pid| send(signal, pid).err())
        .collect();
    if failures.is_empty() {
        Ok(())
    } else {
        Err(failures.join("; "))
    }
}

pub(super) fn mqdb_agents_below(root: u32) -> Result<Vec<u32>, String> {
    Ok(mqdb_processes_below(&process_table()?, root))
}

pub(super) fn only_mqdb_binaries(pids: &[u32]) -> Result<Vec<u32>, String> {
    let table = process_table()?;
    Ok(pids
        .iter()
        .copied()
        .filter(|pid| {
            table
                .iter()
                .any(|entry| entry.pid == *pid && is_mqdb_binary(&entry.executable))
        })
        .collect())
}

pub(super) fn signal_pids(signal: &str, pids: &[u32]) -> Result<(), String> {
    send_each(signal, pids)
}

pub(super) fn kill_processes_below(root: u32) -> Result<(), String> {
    let table = process_table()?;
    let below: Vec<u32> = descendants_of(&table, root)
        .into_iter()
        .map(|entry| entry.pid)
        .collect();
    send_each("-KILL", &below)
}

async fn disconnect_probe(client: &MqttClient) {
    if let Err(e) = client.disconnect().await {
        tracing::debug!(error = %e, "readiness probe disconnect failed");
    }
}

pub(super) async fn wait_for_broker_ready(
    conn: &ConnectionArgs,
    timeout_secs: u64,
) -> Result<(), Box<dyn std::error::Error>> {
    use std::time::Instant;

    let start = Instant::now();
    let timeout = Duration::from_secs(timeout_secs);

    print!("Waiting for broker...");
    std::io::Write::flush(&mut std::io::stdout())?;

    loop {
        if start.elapsed() > timeout {
            println!(" timeout!");
            return Err(format!("Broker not ready after {timeout_secs}s").into());
        }

        let client_id = format!("bench-ready-{}", uuid::Uuid::new_v4());
        let client = MqttClient::new(&client_id);
        let connected = connect_with_timeout(&client, &client_id, conn)
            .await
            .is_ok();

        if connected {
            let response_topic = format!("bench-ready/{}", uuid::Uuid::new_v4());
            let (payload_tx, payload_rx) = flume::bounded::<Vec<u8>>(1);

            let sub_ok = client
                .subscribe(&response_topic, move |msg| {
                    if let Err(e) = payload_tx.try_send(msg.payload.clone()) {
                        tracing::trace!(error = %e, "drop extra health response");
                    }
                })
                .await
                .is_ok();

            if sub_ok {
                let opts = PublishOptions {
                    properties: PublishProperties {
                        response_topic: Some(response_topic.clone()),
                        ..Default::default()
                    },
                    ..Default::default()
                };

                if let Err(e) = client
                    .publish_with_options("$DB/_health", b"{}".to_vec(), opts)
                    .await
                {
                    tracing::debug!(error = %e, "health request publish failed");
                }

                if let Ok(Ok(payload)) =
                    tokio::time::timeout(Duration::from_secs(2), payload_rx.recv_async()).await
                    && let Ok(json) = serde_json::from_slice::<serde_json::Value>(&payload)
                    && json
                        .get("data")
                        .and_then(|d| d.get("ready"))
                        .and_then(serde_json::Value::as_bool)
                        .unwrap_or(false)
                {
                    disconnect_probe(&client).await;
                    println!(" ready!");
                    return Ok(());
                }
            }
            disconnect_probe(&client).await;
        }

        print!(".");
        std::io::Write::flush(&mut std::io::stdout())?;
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

pub(super) fn chrono_timestamp() -> String {
    use std::time::{SystemTime, UNIX_EPOCH};
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_secs());
    format!("{now}")
}

#[derive(Default)]
pub(super) struct BenchMetrics {
    pub(super) messages_sent: std::sync::atomic::AtomicU64,
    pub(super) messages_received: std::sync::atomic::AtomicU64,
    pub(super) latencies_ns: std::sync::Mutex<Vec<u64>>,
    pub(super) errors: std::sync::atomic::AtomicU64,
    first_error: std::sync::Mutex<Option<String>>,
}

impl BenchMetrics {
    pub(super) fn record_error(&self, error: String) {
        self.errors
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        if let Ok(mut first) = self.first_error.lock() {
            first.get_or_insert(error);
        }
    }

    pub(super) fn first_error(&self) -> Option<String> {
        self.first_error.lock().ok().and_then(|first| first.clone())
    }

    pub(super) fn record_latency(&self, ns: u64) {
        if let Ok(mut latencies) = self.latencies_ns.lock() {
            latencies.push(ns);
        }
    }

    pub(super) fn calculate_percentile(&self, percent: usize) -> u64 {
        self.latencies_ns.lock().map_or(0, |mut latencies| {
            latencies.sort_unstable();
            let idx = latencies.len() * percent / 100;
            latencies
                .get(idx.min(latencies.len().saturating_sub(1)))
                .copied()
                .unwrap_or(0)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::{
        BenchMetrics, ProcessEntry, is_dev_passwd, mqdb_env_names, mqdb_processes_below,
        passwd_prefix,
    };

    #[test]
    fn metrics_count_every_error_and_keep_the_first() {
        let metrics = BenchMetrics::default();
        assert_eq!(metrics.first_error(), None);
        metrics.record_error("first".to_string());
        metrics.record_error("second".to_string());
        assert_eq!(metrics.first_error().as_deref(), Some("first"));
        assert_eq!(metrics.errors.load(std::sync::atomic::Ordering::Relaxed), 2);
    }

    #[test]
    fn spawned_agents_drop_every_mqdb_setting_of_the_caller() {
        let caller = [
            ("MQDB_PASSWD", "bob:hash"),
            ("MQDB_WS_BIND", "127.0.0.1:32812"),
            ("MQDB_OWNERSHIP", "notes=owner"),
            ("MQDB_MEMORY_BACKEND", "true"),
            ("RUST_LOG", "debug"),
            ("PATH", "/usr/bin"),
        ]
        .map(|(name, value)| (name.into(), value.into()));
        assert_eq!(
            mqdb_env_names(caller),
            [
                "MQDB_PASSWD",
                "MQDB_WS_BIND",
                "MQDB_OWNERSHIP",
                "MQDB_MEMORY_BACKEND"
            ]
            .map(std::ffi::OsString::from)
        );
    }

    #[test]
    fn the_bench_passwd_sits_beside_the_db_even_with_a_trailing_slash() {
        assert_eq!(passwd_prefix("/tmp/bench"), "/tmp/bench");
        assert_eq!(passwd_prefix("/tmp/bench/"), "/tmp/bench");
        assert_eq!(passwd_prefix("/tmp/bench//"), "/tmp/bench");
        assert_eq!(passwd_prefix("/"), "/");
    }

    fn passwd_entry(user: &str, pass: &str) -> String {
        let hash =
            mqtt5::broker::auth::PasswordAuthProvider::hash_password(pass).expect("hash password");
        format!("{user}:{hash}\n")
    }

    #[test]
    fn only_a_passwd_file_holding_just_admin_admin_counts_as_a_dev_passwd() {
        let dev = passwd_entry("admin", "admin");
        assert!(is_dev_passwd(&dev));
        assert!(is_dev_passwd(&format!("# dev\n{dev}\n")));
        assert!(!is_dev_passwd(&passwd_entry("admin", "mysecret")));
        assert!(!is_dev_passwd(&format!(
            "{dev}{}",
            passwd_entry("bob", "bob")
        )));
        assert!(!is_dev_passwd(&format!("{dev}{dev}")));
        assert!(!is_dev_passwd(&passwd_entry("bob", "admin")));
        assert!(!is_dev_passwd(
            "admin:salt=abc,iterations=4096,stored_key=x,server_key=y\n"
        ));
        assert!(!is_dev_passwd(""));
        assert!(!is_dev_passwd("not a passwd line\n"));
    }

    fn entry(pid: u32, ppid: u32, executable: &str) -> ProcessEntry {
        ProcessEntry {
            pid,
            ppid,
            executable: executable.to_string(),
        }
    }

    #[test]
    fn only_mqdb_binaries_below_the_profiler_are_found() {
        let table = [
            entry(10, 1, "/Users/me/.cargo/bin/samply"),
            entry(11, 10, "/repos/My Disk/target/profiling/mqdb"),
            entry(12, 10, "/x/mqdb-helper"),
            entry(20, 1, "/Users/me/.cargo/bin/cargo"),
            entry(21, 20, "/Users/me/.cargo/bin/cargo-flamegraph"),
            entry(22, 21, "/usr/bin/xctrace"),
            entry(23, 22, "/repos/My Disk/target/profiling/mqdb"),
            entry(30, 1, "/y/target/release/mqdb"),
            entry(40, 1, "perf"),
            entry(41, 40, "mqdb"),
        ];
        assert_eq!(mqdb_processes_below(&table, 10), [11]);
        assert_eq!(mqdb_processes_below(&table, 20), [23]);
        assert_eq!(mqdb_processes_below(&table, 40), [41]);
        assert!(mqdb_processes_below(&table, 30).is_empty());
        assert!(mqdb_processes_below(&table, 99).is_empty());
    }
}
