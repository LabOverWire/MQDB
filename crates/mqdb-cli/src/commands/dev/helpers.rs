// Copyright 2025-2026 LabOverWire. All rights reserved.
// SPDX-License-Identifier: AGPL-3.0-only

use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus};
use std::time::{Duration, Instant};

pub(crate) const NODE_PID_FILE: &str = "mqdb.pid";
const NODE_STOP_TIMEOUT: Duration = Duration::from_secs(10);

pub(crate) fn cmd_dev_ps() -> Result<(), Box<dyn std::error::Error>> {
    let output = Command::new("pgrep").args(["-fl", "mqdb"]).output()?;

    let stdout = String::from_utf8_lossy(&output.stdout);
    if stdout.is_empty() {
        println!("No MQDB processes running");
        return Ok(());
    }

    println!("{:<8} {:<10} DETAILS", "PID", "TYPE");
    println!("{}", "-".repeat(60));

    for line in stdout.lines() {
        let parts: Vec<&str> = line.splitn(2, ' ').collect();
        if parts.len() < 2 {
            continue;
        }
        let pid = parts[0];
        let cmd = parts[1];

        let proc_type = if cmd.contains("cluster start") {
            "cluster"
        } else if cmd.contains("agent start") {
            "agent"
        } else {
            "other"
        };

        let details = if let Some(node_pos) = cmd.find("--node-id") {
            let rest = &cmd[node_pos + 10..];
            let node_id: String = rest.chars().take_while(char::is_ascii_digit).collect();
            if let Some(bind_pos) = cmd.find("--bind") {
                let bind_rest = &cmd[bind_pos + 7..];
                let bind: String = bind_rest
                    .chars()
                    .take_while(|c| !c.is_whitespace())
                    .collect();
                format!("node={node_id} bind={bind}")
            } else {
                format!("node={node_id}")
            }
        } else if let Some(bind_pos) = cmd.find("--bind") {
            let bind_rest = &cmd[bind_pos + 7..];
            let bind: String = bind_rest
                .chars()
                .take_while(|c| !c.is_whitespace())
                .collect();
            format!("bind={bind}")
        } else {
            String::new()
        };

        println!("{pid:<8} {proc_type:<10} {details}");
    }

    Ok(())
}

const PATH_OPTIONS: [(&str, &str); 14] = [
    ("--db", "MQDB_DB"),
    ("--passwd", "MQDB_PASSWD_FILE"),
    ("--acl", "MQDB_ACL_FILE"),
    ("--scram-file", "MQDB_SCRAM_FILE"),
    ("--jwt-key", "MQDB_JWT_KEY_FILE"),
    ("--federated-jwt-config", "MQDB_FEDERATED_JWT_CONFIG_FILE"),
    ("--cert-auth-file", "MQDB_CERT_AUTH_FILE"),
    ("--oauth-client-secret", "MQDB_OAUTH_CLIENT_SECRET_FILE"),
    ("--identity-key-file", "MQDB_IDENTITY_KEY_FILE"),
    ("--quic-cert", "MQDB_QUIC_CERT_FILE"),
    ("--quic-key", "MQDB_QUIC_KEY_FILE"),
    ("--quic-ca", "MQDB_QUIC_CA_FILE"),
    ("--passphrase-file", "MQDB_PASSPHRASE_FILE"),
    ("--license", "MQDB_LICENSE_FILE"),
];

enum Environment {
    Separated(String),
    Spaced(String),
    Unreadable,
}

fn environment_values<'a>(environment: &'a Environment, variable: &str) -> Vec<&'a str> {
    match environment {
        Environment::Separated(entries) => entries
            .split('\0')
            .filter_map(|entry| entry.strip_prefix(variable)?.strip_prefix('='))
            .filter(|value| !value.is_empty())
            .take(1)
            .collect(),
        Environment::Spaced(text) => spaced_values(text, variable),
        Environment::Unreadable => Vec::new(),
    }
}

fn spaced_values<'a>(text: &'a str, variable: &str) -> Vec<&'a str> {
    let assignment = format!("{variable}=");
    text.match_indices(&assignment)
        .filter(|&(at, _)| at == 0 || text[..at].ends_with(' '))
        .flat_map(|(at, _)| value_cuts(&text[at + assignment.len()..]))
        .collect()
}

fn value_cuts(rest: &str) -> Vec<&str> {
    rest.char_indices()
        .filter(|&(at, c)| c == ' ' && starts_variable(&rest[at + 1..]))
        .map(|(at, _)| &rest[..at])
        .chain(std::iter::once(rest.trim_end()))
        .filter(|value| !value.is_empty())
        .collect()
}

fn starts_variable(text: &str) -> bool {
    let name_len = text
        .find(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
        .unwrap_or(text.len());
    name_len > 0
        && !text.starts_with(|c: char| c.is_ascii_digit())
        && text[name_len..].starts_with('=')
}

fn ps_environment_text(command: &str, with_environment: &str) -> Option<String> {
    Some(
        with_environment
            .trim()
            .strip_prefix(command.trim_end())?
            .trim_start_matches(' ')
            .to_string(),
    )
}

fn ps_command(pid: u32, with_environment: bool) -> Option<String> {
    let pid = pid.to_string();
    let args = ["-ww", "-o", "command=", "-p", &pid];
    let mut ps = utf8_ps();
    if with_environment {
        ps.arg("-E");
    }
    let output = ps.args(args).output().ok()?;
    Some(String::from_utf8_lossy(&output.stdout).into_owned())
}

fn utf8_ps() -> Command {
    let mut ps = Command::new("ps");
    ps.env("LC_ALL", "en_US.UTF-8");
    ps
}

fn ps_environment(pid: u32) -> Option<String> {
    let with_environment = ps_command(pid, true)?;
    let command = ps_command(pid, false).filter(|command| !command.trim().is_empty())?;
    ps_environment_text(&command, &with_environment)
}

const ENVIRONMENT_READS: usize = 3;

fn process_environment(process: &ListedProcess, own_uid: Option<&str>) -> Environment {
    if Path::new("/proc/self/environ").exists() {
        return std::fs::read(format!("/proc/{}/environ", process.pid))
            .map_or(Environment::Unreadable, |bytes| {
                Environment::Separated(String::from_utf8_lossy(&bytes).into_owned())
            });
    }
    if own_uid != Some(process.uid) {
        return Environment::Unreadable;
    }
    (0..ENVIRONMENT_READS)
        .find_map(|_| ps_environment(process.pid))
        .map_or(Environment::Unreadable, Environment::Spaced)
}

fn locate_option(
    process: &LiveProcess,
    command: &str,
    environment: &Environment,
    (flag, variable): (&str, &str),
) -> Option<PathLocation> {
    if let Some(location) = locate_flag(process, command, flag) {
        return Some(location);
    }
    match environment {
        Environment::Unreadable if process_exists(process.pid) => Some(PathLocation::Unresolved),
        Environment::Unreadable => None,
        Environment::Separated(_) | Environment::Spaced(_) => {
            let values = environment_values(environment, variable);
            (!values.is_empty()).then(|| locate_candidates(process, &values))
        }
    }
}

fn flag_values<'a>(command: &'a str, flag: &str) -> Option<Vec<&'a str>> {
    let (_, rest) = command
        .split_once(&format!(" {flag}="))
        .or_else(|| command.split_once(&format!(" {flag} ")))?;
    let mut values: Vec<&str> = rest
        .match_indices(" --")
        .map(|(cut, _)| rest[..cut].trim())
        .collect();
    values.push(rest.trim());
    Some(values)
}

fn locate_flag(process: &LiveProcess, command: &str, flag: &str) -> Option<PathLocation> {
    Some(locate_candidates(process, &flag_values(command, flag)?))
}

fn shows_escapes(value: &str) -> bool {
    value.contains('\\') || value.contains("M-") || value.contains('?')
}

fn locate_candidates(process: &LiveProcess, values: &[&str]) -> PathLocation {
    let located: Vec<PathLocation> = values
        .iter()
        .map(|value| match process.locate(value) {
            PathLocation::Gone if shows_escapes(value) => PathLocation::Unresolved,
            location => location,
        })
        .collect();
    if located
        .iter()
        .any(|location| matches!(location, PathLocation::Unresolved))
    {
        return PathLocation::Unresolved;
    }
    let dirs: Vec<PathBuf> = located
        .into_iter()
        .flat_map(|location| match location {
            PathLocation::Dirs(dirs) => dirs,
            PathLocation::Gone | PathLocation::Unresolved => Vec::new(),
        })
        .collect();
    if dirs.is_empty() {
        PathLocation::Gone
    } else {
        PathLocation::Dirs(dirs)
    }
}

struct LiveProcess {
    pid: u32,
    cwd: std::cell::OnceCell<Option<PathBuf>>,
}

impl LiveProcess {
    fn new(pid: u32) -> Self {
        Self {
            pid,
            cwd: std::cell::OnceCell::new(),
        }
    }

    fn locate(&self, path: &str) -> PathLocation {
        let path = Path::new(path);
        let full = if path.is_absolute() {
            Some(path.to_path_buf())
        } else {
            self.cwd
                .get_or_init(|| process_cwd(self.pid))
                .as_ref()
                .map(|cwd| cwd.join(path))
        };
        match full {
            Some(full) => std::fs::canonicalize(full)
                .map_or(PathLocation::Gone, |dir| PathLocation::Dirs(vec![dir])),
            None if process_exists(self.pid) => PathLocation::Unresolved,
            None => PathLocation::Gone,
        }
    }
}

fn is_node_command(command: &str) -> bool {
    let padded = format!(" {command} ");
    padded.contains(" cluster start ") || padded.contains(" agent start ")
}

enum PathLocation {
    Dirs(Vec<PathBuf>),
    Gone,
    Unresolved,
}

struct NodeProcess {
    pid: u32,
    paths: [Option<PathLocation>; PATH_OPTIONS.len()],
}

impl NodeProcess {
    fn db(&self) -> Option<&PathLocation> {
        self.paths.first().and_then(Option::as_ref)
    }

    fn locations(&self) -> impl Iterator<Item = &PathLocation> {
        self.paths.iter().flatten()
    }
}

struct ListedProcess<'a> {
    pid: u32,
    uid: &'a str,
    state: &'a str,
    command: &'a str,
}

fn listed_process(line: &str) -> Option<ListedProcess<'_>> {
    let (pid, rest) = line.trim_start().split_once(char::is_whitespace)?;
    let (uid, rest) = rest.trim_start().split_once(char::is_whitespace)?;
    let (state, command) = rest.trim_start().split_once(char::is_whitespace)?;
    Some(ListedProcess {
        pid: pid.parse().ok()?,
        uid,
        state,
        command: command.trim_start(),
    })
}

fn process_cwd(pid: u32) -> Option<PathBuf> {
    if Path::new("/proc/self/cwd").exists() {
        return std::fs::read_link(format!("/proc/{pid}/cwd")).ok();
    }
    let output = Command::new("lsof")
        .args(["-a", "-p", &pid.to_string(), "-d", "cwd", "-Fn"])
        .output()
        .ok()?;
    String::from_utf8_lossy(&output.stdout)
        .lines()
        .find_map(|line| line.strip_prefix('n'))
        .map(PathBuf::from)
}

fn is_zombie(state: &str) -> bool {
    state.starts_with('Z')
}

fn process_exists(pid: u32) -> bool {
    Command::new("ps")
        .args(["-p", &pid.to_string(), "-o", "stat="])
        .output()
        .is_ok_and(|output| {
            let state = String::from_utf8_lossy(&output.stdout);
            let state = state.trim();
            !state.is_empty() && !is_zombie(state)
        })
}

fn node_processes() -> Result<Vec<NodeProcess>, String> {
    let output = utf8_ps()
        .args(["-ww", "-ax", "-o", "pid=,uid=,stat=,command="])
        .output()
        .map_err(|e| format!("run ps: {e}"))?;
    if !output.status.success() {
        return Err(format!(
            "ps -ax: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        ));
    }
    let table = String::from_utf8_lossy(&output.stdout);
    let listed: Vec<ListedProcess> = table.lines().filter_map(listed_process).collect();
    let own_pid = std::process::id();
    let own_uid = listed
        .iter()
        .find(|process| process.pid == own_pid)
        .map(|process| process.uid);
    Ok(listed
        .iter()
        .filter(|process| !is_zombie(process.state) && is_node_command(process.command))
        .map(|process| {
            let environment = process_environment(process, own_uid);
            let live = LiveProcess::new(process.pid);
            NodeProcess {
                pid: process.pid,
                paths: PATH_OPTIONS
                    .map(|option| locate_option(&live, process.command, &environment, option)),
            }
        })
        .collect())
}

enum NodeState {
    Running,
    Stopped,
}

fn node_state(processes: &[NodeProcess], pid: u32, node_dir: &Path) -> Result<NodeState, String> {
    match processes
        .iter()
        .find(|process| process.pid == pid)
        .and_then(NodeProcess::db)
    {
        Some(PathLocation::Unresolved) => Err(format!(
            "pid {pid} runs an mqdb node whose --db cannot be resolved ({UNRESOLVED_CAUSES})"
        )),
        Some(PathLocation::Dirs(dbs))
            if std::fs::canonicalize(node_dir).is_ok_and(|dir| dbs.contains(&dir)) =>
        {
            Ok(NodeState::Running)
        }
        Some(PathLocation::Dirs(_) | PathLocation::Gone) | None => Ok(NodeState::Stopped),
    }
}

const UNRESOLVED_CAUSES: &str =
    "a relative path whose working directory cannot be read, or an environment that cannot be read";

fn overlaps(used: &Path, path: &Path) -> bool {
    used.starts_with(path) || path.starts_with(used)
}

fn used_paths(processes: &[NodeProcess], paths: &[PathBuf]) -> Result<Vec<PathBuf>, String> {
    let unresolved: Vec<String> = processes
        .iter()
        .filter(|process| {
            process
                .locations()
                .any(|location| matches!(location, PathLocation::Unresolved))
        })
        .map(|process| process.pid.to_string())
        .collect();
    if !unresolved.is_empty() {
        return Err(format!(
            "cannot tell which paths mqdb pids {} use ({UNRESOLVED_CAUSES}); refusing",
            unresolved.join(", ")
        ));
    }
    let live: Vec<&PathBuf> = processes
        .iter()
        .flat_map(NodeProcess::locations)
        .flat_map(|location| match location {
            PathLocation::Dirs(paths) => paths.as_slice(),
            PathLocation::Gone | PathLocation::Unresolved => &[],
        })
        .collect();
    Ok(paths
        .iter()
        .filter(|path| {
            std::fs::canonicalize(path)
                .is_ok_and(|path| live.iter().any(|used| overlaps(used, &path)))
        })
        .cloned()
        .collect())
}

fn paths_in_use(paths: &[PathBuf]) -> Result<Vec<PathBuf>, String> {
    used_paths(&node_processes()?, paths)
}

pub(crate) fn pids_using_db(db: &str) -> Result<Vec<u32>, String> {
    let Ok(dir) = std::fs::canonicalize(db) else {
        return Ok(Vec::new());
    };
    Ok(node_processes()?
        .into_iter()
        .filter(
            |process| matches!(process.db(), Some(PathLocation::Dirs(used)) if used.contains(&dir)),
        )
        .map(|process| process.pid)
        .collect())
}

pub(crate) fn refuse_db_in_use(db: &str) -> Result<(), String> {
    let dir = PathBuf::from(db);
    if paths_in_use(std::slice::from_ref(&dir))?.is_empty() {
        Ok(())
    } else {
        Err(format!(
            "another mqdb process uses --db {db}; pass a different --db"
        ))
    }
}

pub(crate) fn refuse_passwd_in_use(passwd: &Path) -> Result<(), String> {
    if paths_in_use(&[passwd.to_path_buf()])?.is_empty() {
        Ok(())
    } else {
        Err(format!(
            "another mqdb process uses {}; pass a different --db",
            passwd.display()
        ))
    }
}

fn listed(dirs: &[PathBuf]) -> String {
    dirs.iter()
        .map(|dir| dir.display().to_string())
        .collect::<Vec<_>>()
        .join(", ")
}

pub(crate) fn refuse_if_in_use(
    db_prefix: &str,
    replaced_passwd: Option<&Path>,
) -> Result<(), Box<dyn std::error::Error>> {
    let paths: Vec<PathBuf> = node_dirs(db_prefix)?
        .into_iter()
        .map(|(_, dir)| dir)
        .chain(replaced_passwd.map(Path::to_path_buf))
        .collect();
    let in_use = paths_in_use(&paths)?;
    if in_use.is_empty() {
        Ok(())
    } else {
        Err(format!(
            "mqdb nodes still use {}; stop them with 'mqdb dev kill --db-prefix {db_prefix}'",
            listed(&in_use)
        )
        .into())
    }
}

fn wait_until_unused(paths: &[PathBuf], db_prefix: &str) -> Result<(), Box<dyn std::error::Error>> {
    let start = Instant::now();
    let mut announced = false;
    loop {
        let in_use = paths_in_use(paths)?;
        if in_use.is_empty() {
            return Ok(());
        }
        if start.elapsed() > NODE_STOP_TIMEOUT {
            return Err(format!(
                "mqdb nodes still use {}; stop them with 'mqdb dev kill --db-prefix {db_prefix}'",
                listed(&in_use)
            )
            .into());
        }
        if !announced {
            println!(
                "Waiting up to {NODE_STOP_TIMEOUT:?} for the mqdb nodes using {} to exit...",
                listed(&in_use)
            );
            announced = true;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
}

fn signal(pid: u32) -> Result<(), String> {
    let output = Command::new("kill")
        .arg(pid.to_string())
        .output()
        .map_err(|e| format!("run kill: {e}"))?;
    if output.status.success() {
        Ok(())
    } else {
        Err(format!(
            "kill {pid}: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        ))
    }
}

pub(crate) fn absolute_prefix(db_prefix: &str) -> Result<String, Box<dyn std::error::Error>> {
    let path: PathBuf = std::path::absolute(db_prefix)?.components().collect();
    Ok(path
        .to_str()
        .ok_or("--db-prefix is not valid UTF-8")?
        .to_string())
}

fn prefix_entries(db_prefix: &str) -> Result<Vec<(String, PathBuf)>, Box<dyn std::error::Error>> {
    let name_prefix = Path::new(db_prefix)
        .file_name()
        .and_then(std::ffi::OsStr::to_str)
        .map(|name| format!("{name}-"))
        .ok_or("--db-prefix must end in a file name")?;
    let pattern = format!("{}-*", glob::Pattern::escape(db_prefix));
    let mut entries: Vec<(String, PathBuf)> = glob::glob(&pattern)?
        .filter_map(Result::ok)
        .filter_map(|path| {
            let rest = path
                .file_name()?
                .to_str()?
                .strip_prefix(&name_prefix)?
                .to_string();
            Some((rest, path))
        })
        .collect();
    entries.sort();
    Ok(entries)
}

fn node_dirs(db_prefix: &str) -> Result<Vec<(u16, PathBuf)>, Box<dyn std::error::Error>> {
    let mut dirs: Vec<(u16, PathBuf)> = prefix_entries(db_prefix)?
        .into_iter()
        .filter(|(_, path)| path.is_dir())
        .filter_map(|(rest, path)| Some((rest.parse().ok()?, path)))
        .collect();
    dirs.sort_unstable_by_key(|(node_id, _)| *node_id);
    Ok(dirs)
}

struct RecordedNode {
    node_id: u16,
    dir: PathBuf,
    pid_file: PathBuf,
}

fn recorded_nodes(db_prefix: &str) -> Result<Vec<RecordedNode>, Box<dyn std::error::Error>> {
    Ok(node_dirs(db_prefix)?
        .into_iter()
        .map(|(node_id, dir)| RecordedNode {
            node_id,
            pid_file: dir.join(NODE_PID_FILE),
            dir,
        })
        .filter(|node| node.pid_file.exists())
        .collect())
}

fn read_pid(pid_file: &Path) -> Result<u32, String> {
    std::fs::read_to_string(pid_file)
        .map_err(|e| format!("{}: {e}", pid_file.display()))?
        .trim()
        .parse()
        .map_err(|e| format!("{}: {e}", pid_file.display()))
}

fn forget_node(node: &RecordedNode, pid: u32, state: &str) -> Result<(), String> {
    println!("Node {} (pid {pid}) {state}", node.node_id);
    std::fs::remove_file(&node.pid_file).map_err(|e| format!("{}: {e}", node.pid_file.display()))
}

pub(crate) struct StartedNode {
    pub(crate) node_id: u8,
    pub(crate) child: Child,
    pub(crate) dir: PathBuf,
}

impl StartedNode {
    fn forget(&self) -> Result<(), String> {
        let pid_file = self.dir.join(NODE_PID_FILE);
        match read_pid(&pid_file) {
            Ok(recorded) if recorded == self.child.id() => {
                std::fs::remove_file(&pid_file).map_err(|e| format!("{}: {e}", pid_file.display()))
            }
            Ok(_) | Err(_) => Ok(()),
        }
    }

    pub(crate) fn exit_status(&mut self) -> Result<Option<ExitStatus>, String> {
        self.child
            .try_wait()
            .map_err(|e| format!("node {}: {e}", self.node_id))
    }

    fn exited(&mut self) -> Result<bool, String> {
        self.exit_status().map(|status| status.is_some())
    }
}

pub(crate) fn stop_started_nodes(nodes: &mut [StartedNode]) -> Result<(), String> {
    let mut failures = Vec::new();
    for node in nodes.iter_mut() {
        if matches!(node.exited(), Ok(false))
            && let Err(e) = signal(node.child.id())
        {
            failures.push(format!("node {}: {e}", node.node_id));
        }
    }

    let start = Instant::now();
    while start.elapsed() <= NODE_STOP_TIMEOUT
        && nodes
            .iter_mut()
            .any(|node| matches!(node.exited(), Ok(false)))
    {
        std::thread::sleep(Duration::from_millis(100));
    }

    for node in nodes.iter_mut() {
        let pid = node.child.id();
        let stopped = match node.exited() {
            Ok(true) => {
                println!("Node {} (pid {pid}) stopped", node.node_id);
                true
            }
            Ok(false) => match node.child.kill().and_then(|()| node.child.wait()) {
                Ok(_) => {
                    failures.push(format!(
                        "node {} (pid {pid}) did not stop within {NODE_STOP_TIMEOUT:?}; killed it",
                        node.node_id
                    ));
                    true
                }
                Err(e) => {
                    failures.push(format!(
                        "node {} (pid {pid}) did not stop within {NODE_STOP_TIMEOUT:?} and could not be killed: {e}",
                        node.node_id
                    ));
                    false
                }
            },
            Err(e) => {
                failures.push(e);
                false
            }
        };
        if stopped && let Err(e) = node.forget() {
            failures.push(e);
        }
    }

    if failures.is_empty() {
        Ok(())
    } else {
        Err(failures.join("; "))
    }
}

fn kill_cluster(db_prefix: &str, node: Option<u16>) -> Result<(), Box<dyn std::error::Error>> {
    let prefix = absolute_prefix(db_prefix)?;
    let recorded = recorded_nodes(&prefix)?;
    let targets: Vec<RecordedNode> = match node {
        Some(wanted) => {
            let selected: Vec<RecordedNode> = recorded
                .into_iter()
                .filter(|recorded| recorded.node_id == wanted)
                .collect();
            if selected.is_empty() {
                return Err(
                    format!("node {wanted} has no pid file under --db-prefix {prefix}").into(),
                );
            }
            selected
        }
        None => recorded,
    };
    if targets.is_empty() {
        println!("No nodes started with --db-prefix {prefix}");
        return Ok(());
    }

    let processes = node_processes()?;
    let mut failures = Vec::new();
    let mut signalled = Vec::new();
    for target in targets {
        let pid = match read_pid(&target.pid_file) {
            Ok(pid) => pid,
            Err(e) => {
                failures.push(format!("node {}: {e}", target.node_id));
                continue;
            }
        };
        match node_state(&processes, pid, &target.dir) {
            Ok(NodeState::Running) => match signal(pid) {
                Ok(()) => signalled.push((target, pid)),
                Err(e) => match node_processes()
                    .and_then(|processes| node_state(&processes, pid, &target.dir))
                {
                    Ok(NodeState::Stopped) => {
                        if let Err(e) = forget_node(&target, pid, "stopped") {
                            failures.push(e);
                        }
                    }
                    Ok(NodeState::Running) | Err(_) => {
                        failures.push(format!("node {}: {e}", target.node_id));
                    }
                },
            },
            Ok(NodeState::Stopped) => {
                if let Err(e) = forget_node(&target, pid, "is not running; removed its pid file") {
                    failures.push(e);
                }
            }
            Err(e) => failures.push(format!("node {}: {e}", target.node_id)),
        }
    }

    let start = Instant::now();
    while !signalled.is_empty() && start.elapsed() <= NODE_STOP_TIMEOUT {
        let processes = match node_processes() {
            Ok(processes) => processes,
            Err(e) => {
                failures.push(e);
                break;
            }
        };
        let mut waiting = Vec::new();
        for (target, pid) in signalled {
            match node_state(&processes, pid, &target.dir) {
                Ok(NodeState::Running) => waiting.push((target, pid)),
                Ok(NodeState::Stopped) => {
                    if let Err(e) = forget_node(&target, pid, "stopped") {
                        failures.push(e);
                    }
                }
                Err(e) => failures.push(format!("node {}: {e}", target.node_id)),
            }
        }
        signalled = waiting;
        if !signalled.is_empty() {
            std::thread::sleep(Duration::from_millis(100));
        }
    }
    for (target, pid) in signalled {
        failures.push(format!(
            "node {} (pid {pid}) did not stop within {NODE_STOP_TIMEOUT:?}",
            target.node_id
        ));
    }

    if failures.is_empty() {
        Ok(())
    } else {
        Err(failures.join("; ").into())
    }
}

fn legacy_node_pattern(node_id: u16) -> String {
    format!("mqdb cluster.*--node-id {node_id}( |$)")
}

fn pkill(pattern: &str) -> Result<(), String> {
    let status = Command::new("pkill")
        .args(["-f", pattern])
        .status()
        .map_err(|e| format!("run pkill: {e}"))?;
    match status.code() {
        Some(0 | 1) => Ok(()),
        _ => Err(format!("pkill -f '{pattern}' failed: {status}")),
    }
}

pub(crate) fn cmd_dev_kill(
    all: bool,
    node: Option<u16>,
    agent: bool,
    db_prefix: Option<&str>,
) -> Result<(), Box<dyn std::error::Error>> {
    match (db_prefix, agent, node, all) {
        (Some(prefix), _, _, _) => return kill_cluster(prefix, node),
        (None, true, _, _) => {
            println!("Killing MQDB agent...");
            pkill("mqdb agent")?;
        }
        (None, false, Some(node_id), _) => {
            println!("Killing MQDB cluster node {node_id}...");
            pkill(&legacy_node_pattern(node_id))?;
        }
        (None, false, None, true) => {
            println!("Killing all MQDB processes...");
            pkill("mqdb cluster")?;
            pkill("mqdb agent")?;
        }
        (None, false, None, false) => {
            println!("Killing all MQDB cluster nodes...");
            pkill("mqdb cluster")?;
        }
    }
    println!("Done");
    Ok(())
}

const DEV_TEST_SUITE_DIRS: [&str; 3] = ["own", "share", "presence"];
const DEV_TEST_SUITE_PASSWDS: [&str; 3] = ["ownership", "sharing", "presence"];

fn is_dev_test_prefix(db_prefix: &str) -> bool {
    let prefix = Path::new(db_prefix);
    let same_parent = prefix
        .parent()
        .and_then(|parent| std::fs::canonicalize(parent).ok())
        .is_some_and(|parent| std::fs::canonicalize("/tmp").is_ok_and(|tmp| parent == tmp));
    same_parent && prefix.file_name().is_some_and(|name| name == "mqdb-test")
}

fn is_dev_entry(rest: &str, is_dir: bool, with_dev_test_leftovers: bool) -> bool {
    match (rest.rsplit_once('-'), is_dir) {
        (None, true) => rest.parse::<u16>().is_ok(),
        (None, false) => rest == "passwd",
        (Some((suite, node_id)), true) => {
            with_dev_test_leftovers
                && DEV_TEST_SUITE_DIRS.contains(&suite)
                && node_id.parse::<u16>().is_ok()
        }
        (Some((suite, tail)), false) => {
            with_dev_test_leftovers && DEV_TEST_SUITE_PASSWDS.contains(&suite) && tail == "passwd"
        }
    }
}

fn clean_targets(db_prefix: &str) -> Result<Vec<PathBuf>, Box<dyn std::error::Error>> {
    let with_dev_test_leftovers = is_dev_test_prefix(db_prefix);
    Ok(prefix_entries(db_prefix)?
        .into_iter()
        .filter(|(rest, path)| {
            (path.is_dir() || path.is_file())
                && is_dev_entry(rest, path.is_dir(), with_dev_test_leftovers)
        })
        .map(|(_, path)| path)
        .collect())
}

pub(crate) fn cmd_dev_clean(db_prefix: &str) -> Result<(), Box<dyn std::error::Error>> {
    let prefix = absolute_prefix(db_prefix)?;
    let entries = clean_targets(&prefix)?;
    wait_until_unused(&entries, &prefix)?;

    if entries.is_empty() {
        println!("No databases under --db-prefix {prefix}");
        return Ok(());
    }

    println!("Cleaning {} database(s):", entries.len());
    for entry in &entries {
        println!("  Removing: {}", entry.display());
        if entry.is_dir() {
            std::fs::remove_dir_all(entry)?;
        } else {
            std::fs::remove_file(entry)?;
        }
    }
    println!("Done");
    Ok(())
}

pub(crate) fn cmd_dev_logs(
    node: Option<u16>,
    pattern: Option<&str>,
    follow: bool,
    last: usize,
    db_prefix: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    let prefix = absolute_prefix(db_prefix)?;
    let log_files: Vec<(u16, PathBuf)> = node_dirs(&prefix)?
        .into_iter()
        .filter(|(node_id, _)| node.is_none_or(|wanted| wanted == *node_id))
        .map(|(node_id, dir)| (node_id, dir.join("mqdb.log")))
        .filter(|(_, log_file)| log_file.is_file())
        .collect();

    if log_files.is_empty() {
        match node {
            Some(node_id) => eprintln!("Log file not found: {prefix}-{node_id}/mqdb.log"),
            None => println!("No log files found under --db-prefix {prefix}"),
        }
        return Ok(());
    }

    if follow {
        for (node_id, log_file) in &log_files {
            println!("=== Node {node_id} ({}) ===", log_file.display());
        }
        let mut cmd = Command::new("tail");
        cmd.args(["-f", "-n", &last.to_string()]);
        cmd.args(log_files.iter().map(|(_, log_file)| log_file));
        if let Some(pat) = pattern {
            let mut tail = cmd.stdout(std::process::Stdio::piped()).spawn()?;
            let tail_output = tail.stdout.take().ok_or("tail has no stdout")?;
            let grep = Command::new("grep")
                .args(["--line-buffered", "-F", "-e", pat])
                .stdin(tail_output)
                .status();
            if tail.try_wait()?.is_none() {
                tail.kill()?;
            }
            tail.wait()?;
            let grep = grep?;
            if grep.code().is_some_and(|code| code > 1) {
                return Err(format!("grep for '{pat}' failed: {grep}").into());
            }
        } else {
            cmd.status()?;
        }
        return Ok(());
    }

    for (node_id, log_file) in &log_files {
        println!("=== Node {node_id} ({}) ===", log_file.display());
        let content = std::fs::read_to_string(log_file)?;
        let lines: Vec<&str> = content.lines().collect();
        let start = lines.len().saturating_sub(last);

        for line in &lines[start..] {
            if let Some(pat) = pattern {
                if line.contains(pat) {
                    println!("{line}");
                }
            } else {
                println!("{line}");
            }
        }
        println!();
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{
        Environment, LiveProcess, NodeProcess, NodeState, PATH_OPTIONS, PathLocation,
        environment_values, flag_values, is_dev_entry, is_dev_test_prefix, is_node_command,
        legacy_node_pattern, locate_option, node_state, ps_environment_text, used_paths,
    };
    use std::path::{Path, PathBuf};
    use std::process::{Child, Command};

    struct Sleeper(Child);

    impl Drop for Sleeper {
        fn drop(&mut self) {
            if let Err(e) = self.0.kill().and_then(|()| self.0.wait()) {
                tracing::warn!(pid = self.0.id(), error = %e, "stop the stand-in");
            }
        }
    }

    const LICENSE: usize = PATH_OPTIONS.len() - 1;

    fn node(pid: u32, located: [(usize, PathLocation); 1]) -> NodeProcess {
        let mut paths: [Option<PathLocation>; PATH_OPTIONS.len()] = std::array::from_fn(|_| None);
        for (option, location) in located {
            paths[option] = Some(location);
        }
        NodeProcess { pid, paths }
    }

    fn canonical(path: &Path) -> PathLocation {
        PathLocation::Dirs(vec![std::fs::canonicalize(path).expect("canonical path")])
    }

    fn sleeper(node_id: &str) -> Sleeper {
        Sleeper(
            Command::new("sh")
                .args([
                    "-c",
                    "while :; do sleep 1; done",
                    "stand-in",
                    "mqdb",
                    "cluster",
                    "start",
                    "--node-id",
                    node_id,
                    "--db",
                    "/nonexistent",
                ])
                .spawn()
                .expect("spawn a stand-in node"),
        )
    }

    #[test]
    fn a_started_node_is_stopped_through_its_own_child_handle() {
        let root = tempfile::TempDir::new().expect("temp dir");
        let dir = root.path().join("odd --dir").join("t-own-40000-1");
        std::fs::create_dir_all(&dir).expect("node dir");
        let child = Command::new("sh")
            .args([
                "-c",
                "while :; do sleep 1; done",
                "stand-in",
                "mqdb",
                "cluster",
                "start",
            ])
            .args(["--node-id", "1", "--db"])
            .arg(&dir)
            .spawn()
            .expect("spawn a stand-in node");
        std::fs::write(dir.join(super::NODE_PID_FILE), child.id().to_string()).expect("pid file");
        let mut nodes = [super::StartedNode {
            node_id: 1,
            child,
            dir: dir.clone(),
        }];
        let stopped = super::stop_started_nodes(&mut nodes);
        let still_running = nodes[0].child.try_wait().expect("poll").is_none();
        if still_running && let Err(e) = nodes[0].child.kill().and_then(|()| nodes[0].child.wait())
        {
            tracing::warn!(error = %e, "stop the stand-in");
        }
        assert_eq!(stopped, Ok(()));
        assert!(!still_running, "the stand-in was still running");
        assert!(!dir.join(super::NODE_PID_FILE).exists());
    }

    #[test]
    fn the_legacy_node_pattern_matches_only_that_node_id() {
        let node_1 = sleeper("1");
        let node_10 = sleeper("10");
        let output = Command::new("pgrep")
            .args(["-f", &legacy_node_pattern(1)])
            .output()
            .expect("run pgrep");
        let pids: Vec<String> = String::from_utf8_lossy(&output.stdout)
            .lines()
            .map(str::to_string)
            .collect();
        assert!(pids.contains(&node_1.0.id().to_string()), "{pids:?}");
        assert!(!pids.contains(&node_10.0.id().to_string()), "{pids:?}");
    }

    #[test]
    fn clean_keeps_entries_that_dev_does_not_create() {
        assert!(is_dev_entry("1", true, false));
        assert!(is_dev_entry("passwd", false, false));
        assert!(!is_dev_entry("own-2", true, false));
        assert!(!is_dev_entry("presence-passwd", false, false));
        assert!(is_dev_entry("own-2", true, true));
        assert!(is_dev_entry("share-1", true, true));
        assert!(is_dev_entry("presence-3", true, true));
        assert!(is_dev_entry("ownership-passwd", false, true));
        assert!(is_dev_entry("sharing-passwd", false, true));
        assert!(is_dev_entry("presence-passwd", false, true));
        assert!(!is_dev_entry("own-33601-2", true, true));
        assert!(!is_dev_entry("share-33601-passwd", false, true));
        assert!(!is_dev_entry("x-1", true, true));
        assert!(!is_dev_entry("x-passwd", false, true));
        assert!(!is_dev_entry("passwd", true, true));
        assert!(!is_dev_entry("1", false, true));
        assert!(!is_dev_entry("own-1x", true, true));
        assert!(!is_dev_entry("notes.txt", false, true));
    }

    #[test]
    fn only_the_default_prefix_owns_the_dev_test_leftovers() {
        assert!(is_dev_test_prefix("/tmp/mqdb-test"));
        assert!(!is_dev_test_prefix("/tmp/mqdb-test2"));
        assert!(!is_dev_test_prefix("/tmp/foo"));
        assert!(!is_dev_test_prefix("/tmp/sub/mqdb-test"));
    }

    #[test]
    fn a_node_matches_only_its_own_db_dir() {
        let root = tempfile::TempDir::new().expect("temp dir");
        let node_1 = root.path().join("e2e-1");
        let node_10 = root.path().join("e2e-10");
        std::fs::create_dir_all(&node_1).expect("create node 1 dir");
        std::fs::create_dir_all(&node_10).expect("create node 10 dir");
        let processes = [
            node(1, [(0, canonical(&node_1))]),
            node(2, [(0, PathLocation::Unresolved)]),
            node(4, [(LICENSE, canonical(&node_1))]),
        ];
        assert!(matches!(
            node_state(&processes, 1, &node_1),
            Ok(NodeState::Running)
        ));
        assert!(matches!(
            node_state(&processes, 1, &node_10),
            Ok(NodeState::Stopped)
        ));
        assert!(matches!(
            node_state(&processes, 3, &node_1),
            Ok(NodeState::Stopped)
        ));
        assert!(node_state(&processes, 2, &node_1).is_err());
        assert!(matches!(
            node_state(&processes, 4, &node_1),
            Ok(NodeState::Stopped)
        ));
    }

    #[test]
    fn the_db_argument_is_read_in_both_forms() {
        assert_eq!(
            flag_values("mqdb cluster start --db /a/e2e-1 --bind x", "--db")
                .and_then(|values| values.first().copied()),
            Some("/a/e2e-1")
        );
        assert_eq!(
            flag_values("mqdb cluster start --db=/a/e2e-1 --bind x", "--db")
                .and_then(|values| values.first().copied()),
            Some("/a/e2e-1")
        );
        assert_eq!(
            flag_values("mqdb agent start --db rel", "--db"),
            Some(vec!["rel"])
        );
        assert_eq!(flag_values("mqdb cluster start --bind x", "--db"), None);
        assert_eq!(
            flag_values("mqdb cluster start --db-prefix x", "--db"),
            None
        );
        assert!(is_node_command("mqdb agent start --db x"));
        assert!(is_node_command("mqdb cluster start --db x"));
        assert!(!is_node_command("mqdb dev clean --db-prefix x"));
    }

    #[test]
    fn a_path_is_in_use_when_a_live_path_is_it_below_it_or_above_it() {
        let root = tempfile::TempDir::new().expect("temp dir");
        let nested = root.path().join("n-1");
        let outer = root.path().join("outer");
        let sibling = root.path().join("n-10");
        let license = root.path().join("l-1").join("license.key");
        for dir in [nested.join("sub"), outer.join("c-1"), sibling.clone()] {
            std::fs::create_dir_all(dir).expect("create dir");
        }
        std::fs::create_dir_all(root.path().join("l-1")).expect("create license dir");
        std::fs::write(&license, "key").expect("write license");
        let processes = [
            node(1, [(0, canonical(&nested.join("sub")))]),
            node(2, [(0, canonical(&outer))]),
            node(3, [(LICENSE, canonical(&license))]),
        ];
        let asked: Vec<PathBuf> = vec![
            nested.clone(),
            outer.join("c-1"),
            sibling,
            root.path().join("l-1"),
            license.clone(),
        ];
        assert_eq!(
            used_paths(&processes, &asked),
            Ok(vec![
                nested,
                outer.join("c-1"),
                root.path().join("l-1"),
                license
            ])
        );
    }

    #[test]
    fn an_unresolved_path_of_any_option_refuses() {
        let processes = [node(1, [(LICENSE, PathLocation::Unresolved)])];
        let refused = used_paths(&processes, &[PathBuf::from("/nonexistent")]);
        assert!(
            refused
                .as_ref()
                .is_err_and(|e| e.contains("cannot tell which paths mqdb pids 1 use")),
            "{refused:?}"
        );
    }

    #[test]
    fn an_option_missing_from_the_command_line_is_read_from_the_environment() {
        let root = tempfile::TempDir::new().expect("temp dir");
        let from_env = root.path().join("env-1");
        let from_argv = root.path().join("argv-1");
        std::fs::create_dir_all(&from_env).expect("env dir");
        std::fs::create_dir_all(&from_argv).expect("argv dir");
        let environment = Environment::Separated(format!(
            "HOME=/x\0MQDB_DB={}\0MQDB_PASSWD_FILE=",
            from_env.display()
        ));
        let live = LiveProcess::new(std::process::id());
        let bare = "mqdb agent start --bind 127.0.0.1:1";
        assert!(matches!(
            locate_option(&live, bare, &environment, PATH_OPTIONS[0]),
            Some(PathLocation::Dirs(dirs)) if dirs == [std::fs::canonicalize(&from_env).expect("canonical")]
        ));
        assert!(locate_option(&live, bare, &environment, PATH_OPTIONS[1]).is_none());
        let with_db = format!("{bare} --db {}", from_argv.display());
        assert!(matches!(
            locate_option(&live, &with_db, &environment, PATH_OPTIONS[0]),
            Some(PathLocation::Dirs(dirs)) if dirs == [std::fs::canonicalize(&from_argv).expect("canonical")]
        ));
        assert!(matches!(
            locate_option(&live, bare, &Environment::Unreadable, PATH_OPTIONS[0]),
            Some(PathLocation::Unresolved)
        ));
        assert!(matches!(
            locate_option(&live, &with_db, &Environment::Unreadable, PATH_OPTIONS[0]),
            Some(PathLocation::Dirs(_))
        ));
    }

    #[test]
    fn the_environment_ps_prints_after_the_command_is_kept_as_text() {
        let command = "./loop mqdb agent start --bind x y";
        assert_eq!(
            ps_environment_text(command, &format!("{command} MQDB_DB=/tmp/a b X_1=1=2\n")),
            Some("MQDB_DB=/tmp/a b X_1=1=2".to_string())
        );
        assert_eq!(
            ps_environment_text(command, &format!("{command}\n")),
            Some(String::new())
        );
        assert_eq!(ps_environment_text(command, "./other\n"), None);
    }

    #[test]
    fn a_spaced_environment_yields_every_split_of_a_value() {
        let spaced = Environment::Spaced("HOME=/h MQDB_DB=/tmp/x y=z PATH=/bin".to_string());
        assert_eq!(
            environment_values(&spaced, "MQDB_DB"),
            ["/tmp/x", "/tmp/x y=z", "/tmp/x y=z PATH=/bin"]
        );
        let plain = Environment::Spaced("MQDB_DB=/tmp/a b A=1".to_string());
        assert_eq!(
            environment_values(&plain, "MQDB_DB"),
            ["/tmp/a b", "/tmp/a b A=1"]
        );
        let embedded = Environment::Spaced("XMQDB_DB=/no".to_string());
        assert!(environment_values(&embedded, "MQDB_DB").is_empty());
        let hidden = Environment::Spaced("NOTE=see MQDB_DB=/no MQDB_DB=/db A=1".to_string());
        assert_eq!(
            environment_values(&hidden, "MQDB_DB"),
            [
                "/no",
                "/no MQDB_DB=/db",
                "/no MQDB_DB=/db A=1",
                "/db",
                "/db A=1"
            ]
        );
        let separated = Environment::Separated("A=1\0MQDB_DB=/tmp/x y=z\0B=2".to_string());
        assert_eq!(environment_values(&separated, "MQDB_DB"), ["/tmp/x y=z"]);
    }

    #[test]
    fn every_existing_split_of_an_environment_value_is_a_path() {
        let root = tempfile::TempDir::new().expect("temp dir");
        let spaced_dir = root.path().join("x y=z");
        std::fs::create_dir_all(&spaced_dir).expect("spaced dir");
        let environment = Environment::Spaced(format!(
            "HOME=/h MQDB_DB={} PATH=/bin",
            spaced_dir.display()
        ));
        let live = LiveProcess::new(std::process::id());
        let canonical = std::fs::canonicalize(&spaced_dir).expect("canonical");
        assert!(matches!(
            locate_option(&live, "mqdb agent start", &environment, PATH_OPTIONS[0]),
            Some(PathLocation::Dirs(dirs)) if dirs == [canonical.clone()]
        ));
        let decoy = Environment::Spaced(format!(
            "NOTE=see MQDB_DB=/nonexistent MQDB_DB={} PATH=/bin",
            spaced_dir.display()
        ));
        assert!(matches!(
            locate_option(&live, "mqdb agent start", &decoy, PATH_OPTIONS[0]),
            Some(PathLocation::Dirs(dirs)) if dirs == [canonical.clone()]
        ));
        let real = root.path().join("b-1");
        std::fs::create_dir_all(&real).expect("real dir");
        let longer = root.path().join("aaaaaaaaaaaaaaaa-1");
        std::fs::create_dir_all(&longer).expect("decoy dir");
        let longer_decoy = Environment::Spaced(format!(
            "NOTE=x MQDB_DB={} MQDB_DB={}",
            longer.display(),
            real.display()
        ));
        let real = std::fs::canonicalize(&real).expect("canonical");
        assert!(matches!(
            locate_option(&live, "mqdb agent start", &longer_decoy, PATH_OPTIONS[0]),
            Some(PathLocation::Dirs(dirs)) if dirs.contains(&real)
        ));
    }

    #[test]
    fn a_missing_path_that_ps_escaped_is_unresolved() {
        let live = LiveProcess::new(std::process::id());
        for escaped in [
            "MQDB_DB=/tmp/nl\\012x-1",
            "MQDB_DB=/tmp/M-CM-)-1",
            "MQDB_DB=/tmp/?-1",
        ] {
            let environment = Environment::Spaced(escaped.to_string());
            assert!(
                matches!(
                    locate_option(&live, "mqdb agent start", &environment, PATH_OPTIONS[0]),
                    Some(PathLocation::Unresolved)
                ),
                "{escaped}"
            );
        }
        let plain = Environment::Spaced("MQDB_DB=/tmp/no-such-dir-1".to_string());
        assert!(matches!(
            locate_option(&live, "mqdb agent start", &plain, PATH_OPTIONS[0]),
            Some(PathLocation::Gone)
        ));
    }
}
