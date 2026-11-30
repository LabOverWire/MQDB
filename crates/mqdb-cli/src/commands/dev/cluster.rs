// Copyright 2025-2026 LabOverWire. All rights reserved.
// SPDX-License-Identifier: AGPL-3.0-only

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, TcpStream, ToSocketAddrs, UdpSocket};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{Duration, Instant};

use super::helpers::{
    NODE_PID_FILE, StartedNode, absolute_prefix, cmd_dev_clean, refuse_if_in_use,
    stop_started_nodes,
};

pub(crate) const DEV_ADMIN_USER: &str = "admin";
pub(crate) const DEV_ADMIN_PASS: &str = "admin";

pub(crate) fn ensure_dev_passwd(
    exe: &Path,
    db_prefix: &str,
) -> Result<PathBuf, Box<dyn std::error::Error>> {
    let path = format!("{db_prefix}-passwd");
    if let Some(parent) = Path::new(&path).parent() {
        std::fs::create_dir_all(parent)
            .map_err(|e| format!("create --db-prefix directory {}: {e}", parent.display()))?;
    }
    match std::fs::remove_file(&path) {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => {
            return Err(format!("remove stale {path}: {e}").into());
        }
        Ok(()) | Err(_) => {}
    }
    let output = Command::new(exe)
        .args(["passwd", DEV_ADMIN_USER, "-b", DEV_ADMIN_PASS, "-f", &path])
        .output()?;
    if !output.status.success() {
        return Err(format!(
            "failed to create dev passwd file: {}",
            String::from_utf8_lossy(&output.stderr)
        )
        .into());
    }
    Ok(PathBuf::from(path))
}

pub(crate) const TRANSPORT_PORT_OFFSET: u8 = 50;
const NODE_READY_TIMEOUT: Duration = Duration::from_secs(30);

fn port_in_use(ip: IpAddr, port: u16) -> bool {
    let addr = SocketAddr::new(ip, port);
    TcpStream::connect_timeout(&addr, Duration::from_millis(300)).is_ok()
        || matches!(UdpSocket::bind(addr), Err(e) if e.kind() == std::io::ErrorKind::AddrInUse)
}

fn busy_ports(ip: IpAddr, ports: &[u16]) -> Vec<u16> {
    ports
        .iter()
        .flat_map(|&port| {
            std::iter::once(port).chain(port.checked_add(u16::from(TRANSPORT_PORT_OFFSET)))
        })
        .filter(|&port| port_in_use(ip, port))
        .collect()
}

fn refuse_busy_node_ports(ip: IpAddr, base_port: u16, nodes: u8) -> Result<(), String> {
    UdpSocket::bind((ip, 0))
        .map_err(|e| format!("--bind-host {ip} cannot be bound on this machine: {e}"))?;
    let busy: Vec<String> = (1..=nodes)
        .flat_map(|node_id| {
            busy_ports(ip, &[node_port(base_port, node_id)])
                .into_iter()
                .map(move |port| format!("node {node_id} port {port}"))
        })
        .collect();
    if busy.is_empty() {
        Ok(())
    } else {
        Err(format!(
            "already in use: {}; stop what holds them or pick another --base-port",
            busy.join(", ")
        ))
    }
}

fn probe_addr(bind_host: &str, port: u16) -> Result<SocketAddr, String> {
    let addr = (bind_host, port)
        .to_socket_addrs()
        .map_err(|e| format!("--bind-host {bind_host}: {e}"))?
        .next()
        .ok_or_else(|| format!("--bind-host {bind_host} resolves to no address"))?;
    Ok(match addr.ip() {
        IpAddr::V4(ip) if ip.is_unspecified() => SocketAddr::from((Ipv4Addr::LOCALHOST, port)),
        IpAddr::V6(ip) if ip.is_unspecified() => SocketAddr::from((Ipv6Addr::LOCALHOST, port)),
        IpAddr::V4(_) | IpAddr::V6(_) => addr,
    })
}

fn exit_report(node: &mut StartedNode) -> Option<String> {
    match node.exit_status() {
        Ok(Some(status)) => Some(format!(
            "node {} exited ({status}); see {}",
            node.node_id,
            node.dir.join("mqdb.log").display()
        )),
        Ok(None) => None,
        Err(e) => Some(e),
    }
}

pub(crate) fn exited_node(nodes: &mut [StartedNode]) -> Option<String> {
    nodes.iter_mut().find_map(exit_report)
}

fn wait_until_listening(
    node: &mut StartedNode,
    addr: SocketAddr,
    timeout: Duration,
) -> Result<(), String> {
    let start = Instant::now();
    loop {
        if let Some(exited) = exit_report(node) {
            return Err(exited);
        }
        if TcpStream::connect_timeout(&addr, Duration::from_millis(200)).is_ok() {
            return Ok(());
        }
        if start.elapsed() >= timeout {
            return Err(format!(
                "node {} did not accept connections on {addr} within {timeout:?}; see {}",
                node.node_id,
                node.dir.join("mqdb.log").display()
            ));
        }
        std::thread::sleep(Duration::from_millis(100));
    }
}

pub(crate) fn check_port_block(base_port: u16, nodes: u8) -> Result<(), String> {
    if nodes == 0 || nodes > TRANSPORT_PORT_OFFSET {
        return Err(format!(
            "--nodes must be between 1 and {TRANSPORT_PORT_OFFSET}, got {nodes}"
        ));
    }
    let last_port = u32::from(base_port) + u32::from(TRANSPORT_PORT_OFFSET) + u32::from(nodes) - 1;
    if last_port > u32::from(u16::MAX) {
        return Err(format!(
            "--base-port {base_port} with {nodes} nodes needs ports up to {last_port}, past {}",
            u16::MAX
        ));
    }
    Ok(())
}

fn node_port(base_port: u16, node_id: u8) -> u16 {
    base_port + u16::from(node_id) - 1
}

fn node_bind_args(base_port: u16, node_id: u8, bind_host: &str) -> [String; 4] {
    [
        "--bind".to_string(),
        format!("{bind_host}:{}", node_port(base_port, node_id)),
        "--cluster-port-offset".to_string(),
        TRANSPORT_PORT_OFFSET.to_string(),
    ]
}

fn node_peers(base_port: u16, nodes: u8, node_id: u8, topology: &str) -> Option<String> {
    let is_peer = |n: u8| match topology {
        "full" => n != node_id,
        "upper" => n > node_id,
        _ => n < node_id,
    };
    let peers = (1..=nodes)
        .filter(|&n| is_peer(n))
        .map(|n| format!("{n}@127.0.0.1:{}", node_port(base_port, n)))
        .fold(String::new(), |list, peer| {
            if list.is_empty() {
                peer
            } else {
                format!("{list},{peer}")
            }
        });
    (!peers.is_empty()).then_some(peers)
}

pub(crate) enum BridgeDirection {
    TopologyDefault,
    Out,
    Both,
}

pub(crate) struct StartClusterOptions {
    pub(crate) nodes: u8,
    pub(crate) clean: bool,
    pub(crate) quic_cert: PathBuf,
    pub(crate) quic_key: PathBuf,
    pub(crate) quic_ca: PathBuf,
    pub(crate) no_quic: bool,
    pub(crate) db_prefix: String,
    pub(crate) base_port: u16,
    pub(crate) bind_host: String,
    pub(crate) topology: Option<String>,
    pub(crate) bridge: BridgeDirection,
    pub(crate) passwd: Option<PathBuf>,
    pub(crate) ownership: Option<String>,
    pub(crate) presence: bool,
    pub(crate) license: Option<PathBuf>,
}

impl StartClusterOptions {
    fn topology_name(&self) -> &str {
        self.topology
            .as_deref()
            .unwrap_or(if self.no_quic { "partial" } else { "full" })
    }

    fn bridge_out(&self) -> bool {
        match self.bridge {
            BridgeDirection::Out => true,
            BridgeDirection::Both => false,
            BridgeDirection::TopologyDefault => self.topology_name() == "full",
        }
    }
}

fn utf8_path<'a>(path: &'a Path, what: &str) -> Result<&'a str, String> {
    path.to_str()
        .ok_or_else(|| format!("{what} path {} is not valid UTF-8", path.display()))
}

fn node_command(
    exe: &Path,
    options: &StartClusterOptions,
    node_id: u8,
    db_path: &str,
    passwd: &str,
) -> Result<Command, Box<dyn std::error::Error>> {
    let mut cmd = Command::new(exe);
    cmd.args([
        "cluster",
        "start",
        "--node-id",
        &node_id.to_string(),
        "--db",
        db_path,
        "--admin-users",
        DEV_ADMIN_USER,
        "--passwd",
        passwd,
    ]);
    if let Some(ownership_spec) = &options.ownership {
        cmd.args(["--ownership", ownership_spec]);
    }
    if options.presence {
        cmd.arg("--presence");
    }
    if let Some(license) = &options.license {
        cmd.args(["--license", utf8_path(license, "license")?]);
    }
    cmd.args(node_bind_args(
        options.base_port,
        node_id,
        &options.bind_host,
    ));
    if let Some(peers) = node_peers(
        options.base_port,
        options.nodes,
        node_id,
        options.topology_name(),
    ) {
        cmd.args(["--peers", &peers]);
    }
    if options.bridge_out() {
        cmd.arg("--bridge-out");
    }
    if !options.no_quic && options.quic_cert.exists() && options.quic_key.exists() {
        cmd.args([
            "--quic-cert",
            utf8_path(&options.quic_cert, "--quic-cert")?,
            "--quic-key",
            utf8_path(&options.quic_key, "--quic-key")?,
        ]);
        if options.quic_ca.exists() {
            cmd.args(["--quic-ca", utf8_path(&options.quic_ca, "--quic-ca")?]);
        }
        #[cfg(feature = "dev-insecure")]
        cmd.arg("--quic-insecure");
    }
    let rust_log = std::env::var("RUST_LOG").unwrap_or_else(|_| "info".to_string());
    cmd.env("RUST_LOG", &rust_log);
    Ok(cmd)
}

pub(crate) fn cmd_dev_start_cluster(
    options: &StartClusterOptions,
) -> Result<Vec<StartedNode>, Box<dyn std::error::Error>> {
    let nodes = options.nodes;
    check_port_block(options.base_port, nodes)?;
    let probe_ip = probe_addr(&options.bind_host, options.base_port)?.ip();
    let db_prefix = absolute_prefix(&options.db_prefix)?;

    if options.clean {
        println!("Cleaning existing databases...");
        cmd_dev_clean(&db_prefix)?;
    } else {
        let generated_passwd = PathBuf::from(format!("{db_prefix}-passwd"));
        refuse_if_in_use(
            &db_prefix,
            options
                .passwd
                .is_none()
                .then_some(generated_passwd.as_path()),
        )?;
    }
    refuse_busy_node_ports(probe_ip, options.base_port, nodes)?;

    let exe = std::env::current_exe()?;
    let passwd_path = match &options.passwd {
        Some(path) => path.clone(),
        None => ensure_dev_passwd(&exe, &db_prefix)?,
    };
    let passwd = utf8_path(&passwd_path, "passwd")?;

    println!(
        "Using {} mesh topology (bind: {})",
        options.topology_name(),
        options.bind_host
    );

    let mut started: Vec<StartedNode> = Vec::with_capacity(usize::from(nodes));
    for node_id in 1..=nodes {
        let addr = SocketAddr::new(probe_ip, node_port(options.base_port, node_id));
        let mut node = match start_node(&exe, options, &db_prefix, node_id, passwd) {
            Ok(node) => node,
            Err(e) => return Err(stop_after_failure(&mut started, e)),
        };
        let ready = wait_until_listening(&mut node, addr, NODE_READY_TIMEOUT);
        started.push(node);
        if let Err(e) = ready {
            return Err(stop_after_failure(&mut started, e.into()));
        }
        std::thread::sleep(Duration::from_millis(500));
    }
    if let Some(exited) = exited_node(&mut started) {
        return Err(stop_after_failure(&mut started, exited.into()));
    }

    println!("\nCluster started with {nodes} nodes");
    println!("Use 'mqdb dev ps' to check status");
    println!("Use 'mqdb dev kill --db-prefix {db_prefix}' to stop");

    Ok(started)
}

fn stop_after_failure(
    started: &mut [StartedNode],
    failure: Box<dyn std::error::Error>,
) -> Box<dyn std::error::Error> {
    match stop_started_nodes(started) {
        Ok(()) => failure,
        Err(stop) => format!("{failure}; could not stop the nodes already started: {stop}").into(),
    }
}

fn remove_pid_file(pid_path: &str) -> String {
    match std::fs::remove_file(pid_path) {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => {
            format!("; remove {pid_path}: {e}")
        }
        Ok(()) | Err(_) => String::new(),
    }
}

fn start_node(
    exe: &Path,
    options: &StartClusterOptions,
    db_prefix: &str,
    node_id: u8,
    passwd: &str,
) -> Result<StartedNode, Box<dyn std::error::Error>> {
    let port = node_port(options.base_port, node_id);
    let db_path = format!("{db_prefix}-{node_id}");
    let mut cmd = node_command(exe, options, node_id, &db_path, passwd)?;

    std::fs::create_dir_all(&db_path)?;
    let pid_path = format!("{db_path}/{NODE_PID_FILE}");
    let mut pid_file = std::fs::File::create(&pid_path)
        .map_err(|e| format!("record node {node_id} in {pid_path}: {e}"))?;
    let log_path = format!("{db_path}/mqdb.log");
    let log_file = match std::fs::File::create(&log_path).and_then(|log| {
        let clone = log.try_clone()?;
        Ok((log, clone))
    }) {
        Ok(files) => files,
        Err(e) => {
            drop(pid_file);
            let removed = remove_pid_file(&pid_path);
            return Err(format!("open {log_path}: {e}{removed}").into());
        }
    };
    cmd.stdout(log_file.1);
    cmd.stderr(log_file.0);

    let transport_mode = if options.no_quic { " (TCP)" } else { " (QUIC)" };
    println!("Starting node {node_id} on port {port}{transport_mode}...");

    let mut child = match cmd.spawn() {
        Ok(child) => child,
        Err(e) => {
            drop(pid_file);
            let removed = remove_pid_file(&pid_path);
            return Err(format!("start node {node_id}: {e}{removed}").into());
        }
    };
    if let Err(e) = std::io::Write::write_all(&mut pid_file, child.id().to_string().as_bytes()) {
        drop(pid_file);
        let stopped = child.kill().and_then(|()| child.wait());
        let removed = remove_pid_file(&pid_path);
        return Err(match stopped {
            Ok(_) => format!("record node {node_id} in {pid_path}: {e}; stopped it{removed}"),
            Err(stop) => format!(
                "record node {node_id} in {pid_path}: {e}; could not stop pid {}: {stop}{removed}",
                child.id()
            ),
        }
        .into());
    }
    Ok(StartedNode {
        node_id,
        child,
        dir: PathBuf::from(db_path),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_node_and_peer_port_follows_the_base_port() {
        assert_eq!(
            node_bind_args(32000, 2, "127.0.0.1"),
            ["--bind", "127.0.0.1:32001", "--cluster-port-offset", "50"]
        );
        assert_eq!(
            node_bind_args(32000, 1, "0.0.0.0"),
            ["--bind", "0.0.0.0:32000", "--cluster-port-offset", "50"]
        );
        assert_eq!(
            node_peers(32000, 3, 2, "full").as_deref(),
            Some("1@127.0.0.1:32000,3@127.0.0.1:32002")
        );
        assert_eq!(
            node_peers(32000, 3, 1, "upper").as_deref(),
            Some("2@127.0.0.1:32001,3@127.0.0.1:32002")
        );
        assert_eq!(
            node_peers(32000, 3, 3, "partial").as_deref(),
            Some("1@127.0.0.1:32000,2@127.0.0.1:32001")
        );
        assert_eq!(node_peers(32000, 3, 1, "partial"), None);
        assert_eq!(node_peers(32000, 3, 3, "upper"), None);
    }

    #[test]
    fn no_accepted_cluster_size_puts_a_node_on_a_transport_port() {
        let ports = |node_id: u8| {
            let [_, bind, _, offset] = node_bind_args(32000, node_id, "127.0.0.1");
            let bind_port: u16 = bind
                .rsplit_once(':')
                .and_then(|(_, port)| port.parse().ok())
                .expect("bind port");
            let offset: u16 = offset.parse().expect("offset");
            (bind_port, bind_port + offset)
        };
        for nodes in (1..=u8::MAX).filter(|&nodes| check_port_block(32000, nodes).is_ok()) {
            for added in 1..=nodes {
                for existing in 1..=nodes {
                    assert_ne!(
                        ports(added).0,
                        ports(existing).1,
                        "with {nodes} nodes, node {added} binds node {existing}'s transport port"
                    );
                }
            }
        }
    }

    fn stand_in(node_id: u8, script: &str, dir: &Path) -> StartedNode {
        StartedNode {
            node_id,
            child: Command::new("sh")
                .args(["-c", script])
                .spawn()
                .expect("spawn a stand-in node"),
            dir: dir.to_path_buf(),
        }
    }

    fn unlistened_addr() -> SocketAddr {
        SocketAddr::from((Ipv4Addr::LOCALHOST, 1))
    }

    fn reap(node: &mut StartedNode) {
        node.child.kill().expect("kill the stand-in");
        node.child.wait().expect("reap the stand-in");
    }

    #[test]
    fn a_node_that_exits_before_listening_is_named() {
        let root = tempfile::TempDir::new().expect("temp dir");
        let mut node = stand_in(2, "exit 3", root.path());
        let outcome = wait_until_listening(&mut node, unlistened_addr(), Duration::from_secs(10));
        let error = outcome.expect_err("an exited node is not ready");
        assert!(error.starts_with("node 2 exited"), "{error}");
        assert!(error.contains("mqdb.log"), "{error}");
    }

    #[test]
    fn a_node_that_never_listens_times_out_by_name() {
        let root = tempfile::TempDir::new().expect("temp dir");
        let mut node = stand_in(3, "sleep 30", root.path());
        let outcome =
            wait_until_listening(&mut node, unlistened_addr(), Duration::from_millis(300));
        reap(&mut node);
        let error = outcome.expect_err("a silent node is not ready");
        assert!(
            error.starts_with("node 3 did not accept connections"),
            "{error}"
        );
    }

    #[test]
    fn a_running_node_whose_port_accepts_is_ready() {
        let root = tempfile::TempDir::new().expect("temp dir");
        let listener =
            std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).expect("bind listener");
        let addr = listener.local_addr().expect("local addr");
        let mut node = stand_in(1, "sleep 30", root.path());
        let outcome = wait_until_listening(&mut node, addr, Duration::from_secs(10));
        reap(&mut node);
        assert_eq!(outcome, Ok(()));
    }

    #[test]
    fn an_exited_node_among_running_ones_is_found() {
        let root = tempfile::TempDir::new().expect("temp dir");
        let mut nodes = [
            stand_in(1, "sleep 30", root.path()),
            stand_in(2, "exit 0", root.path()),
        ];
        nodes[1].child.wait().expect("wait for node 2");
        let exited = exited_node(&mut nodes);
        reap(&mut nodes[0]);
        assert!(
            exited
                .as_deref()
                .is_some_and(|e| e.starts_with("node 2 exited")),
            "{exited:?}"
        );
    }

    #[test]
    fn a_held_node_port_is_refused_before_any_node_starts() {
        let listener =
            std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).expect("bind listener");
        let port = listener.local_addr().expect("local addr").port();
        let error = refuse_busy_node_ports(Ipv4Addr::LOCALHOST.into(), port - 1, 2)
            .expect_err("node 2's port is held");
        assert!(error.contains(&format!("node 2 port {port}")), "{error}");
        assert!(!error.contains(&format!("node 1 port {port}")), "{error}");
    }

    #[test]
    fn a_port_whose_transport_port_would_overflow_is_probed_without_panicking() {
        let busy = busy_ports(Ipv4Addr::LOCALHOST.into(), &[65500]);
        assert!(busy.iter().all(|&port| port == 65500), "{busy:?}");
    }

    #[test]
    fn a_bind_host_that_is_not_a_local_address_is_named_not_reported_busy() {
        let error = refuse_busy_node_ports("192.0.2.1".parse().expect("test-net ip"), 34600, 1)
            .expect_err("a non-local bind host is refused");
        assert!(
            error.starts_with("--bind-host 192.0.2.1 cannot be bound"),
            "{error}"
        );
    }

    #[test]
    fn a_node_that_cannot_be_spawned_leaves_no_pid_file() {
        let root = tempfile::TempDir::new().expect("temp dir");
        let prefix = root.path().join("e2e").display().to_string();
        let options = StartClusterOptions {
            nodes: 1,
            clean: false,
            quic_cert: PathBuf::new(),
            quic_key: PathBuf::new(),
            quic_ca: PathBuf::new(),
            no_quic: true,
            db_prefix: prefix.clone(),
            base_port: 34600,
            bind_host: "127.0.0.1".to_string(),
            topology: None,
            bridge: BridgeDirection::TopologyDefault,
            passwd: None,
            ownership: None,
            presence: false,
            license: None,
        };
        let error = start_node(
            &root.path().join("missing-mqdb"),
            &options,
            &prefix,
            1,
            "users.txt",
        )
        .err()
        .expect("a missing binary cannot be spawned")
        .to_string();
        assert!(
            error.starts_with("start node 1:"),
            "the spawn error names node 1"
        );
        assert!(
            !Path::new(&format!("{prefix}-1/{NODE_PID_FILE}")).exists(),
            "a node that was never spawned leaves no pid file"
        );
    }

    #[test]
    fn a_port_held_on_the_probed_bind_address_is_refused() {
        let held = std::net::TcpListener::bind((Ipv6Addr::LOCALHOST, 0)).expect("bind [::1]");
        let port = held.local_addr().expect("held address").port();
        let probe = probe_addr("::1", port).expect("probe address");
        let error = refuse_busy_node_ports(probe.ip(), port, 1).expect_err("[::1] port is held");
        assert!(error.contains(&format!("node 1 port {port}")), "{error}");
    }

    #[test]
    fn an_unspecified_bind_host_is_probed_on_loopback() {
        assert_eq!(
            probe_addr("0.0.0.0", 34600),
            Ok(SocketAddr::from((Ipv4Addr::LOCALHOST, 34600)))
        );
        assert_eq!(
            probe_addr("::", 34600),
            Ok(SocketAddr::from((Ipv6Addr::LOCALHOST, 34600)))
        );
        assert_eq!(
            probe_addr("127.0.0.1", 34600),
            Ok(SocketAddr::from((Ipv4Addr::LOCALHOST, 34600)))
        );
    }

    #[test]
    fn the_dev_passwd_file_gets_its_missing_prefix_directory() {
        let root = tempfile::TempDir::new().expect("temp dir");
        let writer = root.path().join("passwd-writer");
        std::fs::write(&writer, "#!/bin/sh\n: > \"$6\"\n").expect("write stand-in");
        std::fs::set_permissions(&writer, std::os::unix::fs::PermissionsExt::from_mode(0o755))
            .expect("make stand-in executable");
        let prefix = root.path().join("missing").join("node");
        let prefix = prefix.to_str().expect("utf-8 prefix");
        let passwd = ensure_dev_passwd(&writer, prefix).expect("passwd file created");
        assert_eq!(passwd, PathBuf::from(format!("{prefix}-passwd")));
        assert!(passwd.is_file());
    }

    #[test]
    fn a_listening_port_is_reported_busy() {
        let listener =
            std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).expect("bind listener");
        let port = listener.local_addr().expect("local addr").port();
        assert!(port_in_use(Ipv4Addr::LOCALHOST.into(), port));
        drop(listener);
    }

    #[test]
    fn a_bound_udp_port_is_reported_busy() {
        let socket = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).expect("bind udp");
        let port = socket.local_addr().expect("local addr").port();
        assert!(port_in_use(Ipv4Addr::LOCALHOST.into(), port));
        drop(socket);
    }

    #[test]
    fn the_port_block_must_fit_below_65536() {
        assert!(check_port_block(65485, 1).is_ok());
        assert!(check_port_block(65485, 2).is_err());
        assert!(check_port_block(32000, 50).is_ok());
        assert!(check_port_block(32000, 51).is_err());
        assert!(check_port_block(32000, 0).is_err());
    }
}
