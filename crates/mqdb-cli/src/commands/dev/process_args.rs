// Copyright 2025-2026 LabOverWire. All rights reserved.
// SPDX-License-Identifier: AGPL-3.0-only

use std::path::PathBuf;

#[derive(Debug, PartialEq, Eq)]
pub(super) struct ProcessArgs {
    args: Vec<Vec<u8>>,
    environment: Vec<Vec<u8>>,
}

impl ProcessArgs {
    pub(super) fn is_node(&self) -> bool {
        self.args
            .windows(2)
            .any(|pair| pair[1] == b"start" && (pair[0] == b"agent" || pair[0] == b"cluster"))
    }

    pub(super) fn flag_value(&self, flag: &str) -> Option<&[u8]> {
        let flag = flag.as_bytes();
        self.args.iter().enumerate().find_map(|(at, arg)| {
            if arg == flag {
                self.args.get(at + 1).map(Vec::as_slice)
            } else {
                arg.strip_prefix(flag)?.strip_prefix(b"=")
            }
        })
    }

    pub(super) fn environment_value(&self, variable: &str) -> Option<&[u8]> {
        self.environment
            .iter()
            .find_map(|entry| entry.strip_prefix(variable.as_bytes())?.strip_prefix(b"="))
            .filter(|value| !value.is_empty())
    }
}

#[cfg(test)]
impl ProcessArgs {
    pub(super) fn of(args: &[&str], environment: &[&str]) -> Self {
        Self {
            args: args.iter().map(|arg| arg.as_bytes().to_vec()).collect(),
            environment: environment
                .iter()
                .map(|entry| entry.as_bytes().to_vec())
                .collect(),
        }
    }
}

#[cfg(unix)]
pub(super) fn path_from(bytes: &[u8]) -> PathBuf {
    PathBuf::from(<std::ffi::OsStr as std::os::unix::ffi::OsStrExt>::from_bytes(bytes))
}

#[cfg(not(unix))]
pub(super) fn path_from(bytes: &[u8]) -> PathBuf {
    PathBuf::from(String::from_utf8_lossy(bytes).into_owned())
}

#[cfg(any(target_os = "linux", test))]
fn nul_fields(bytes: &[u8]) -> Vec<Vec<u8>> {
    let body = bytes.strip_suffix(b"\0").unwrap_or(bytes);
    if body.is_empty() {
        Vec::new()
    } else {
        body.split(|byte| *byte == 0).map(<[u8]>::to_vec).collect()
    }
}

#[cfg(any(target_os = "linux", test))]
fn from_proc(cmdline: &[u8], environ: &[u8]) -> ProcessArgs {
    ProcessArgs {
        args: nul_fields(cmdline),
        environment: nul_fields(environ)
            .into_iter()
            .filter(|entry| !entry.is_empty())
            .collect(),
    }
}

#[cfg(any(target_os = "macos", test))]
const EXEC_PATH_ALIGNMENT: usize = 8;

#[cfg(any(target_os = "macos", test))]
fn from_procargs2(buffer: &[u8]) -> Option<ProcessArgs> {
    let (argc, rest) = buffer.split_first_chunk::<4>()?;
    let argc = usize::try_from(i32::from_ne_bytes(*argc)).ok()?;
    let exec_path_end = rest.iter().position(|byte| *byte == 0)?;
    let strings_start = (exec_path_end + 1).next_multiple_of(EXEC_PATH_ALIGNMENT);
    let padding = rest.get(exec_path_end..strings_start)?;
    if padding.iter().any(|byte| *byte != 0) {
        return None;
    }
    let strings = &rest[strings_start..];
    let mut fields = strings.split(|byte| *byte == 0);
    let args: Vec<Vec<u8>> = fields.by_ref().take(argc).map(<[u8]>::to_vec).collect();
    let environment = fields
        .filter(|entry| !entry.is_empty())
        .map(<[u8]>::to_vec)
        .collect();
    (args.len() == argc).then_some(ProcessArgs { args, environment })
}

#[cfg(target_os = "linux")]
pub(super) fn read_process_args(pid: u32) -> Option<ProcessArgs> {
    let cmdline = std::fs::read(format!("/proc/{pid}/cmdline")).ok()?;
    let environ = std::fs::read(format!("/proc/{pid}/environ")).ok()?;
    Some(from_proc(&cmdline, &environ))
}

#[cfg(target_os = "macos")]
fn sysctl(name: &mut [libc::c_int], buffer: &mut [u8]) -> Option<usize> {
    let levels = libc::c_uint::try_from(name.len()).ok()?;
    let mut size = buffer.len();
    let status = unsafe {
        libc::sysctl(
            name.as_mut_ptr(),
            levels,
            buffer.as_mut_ptr().cast(),
            &raw mut size,
            std::ptr::null_mut(),
            0,
        )
    };
    (status == 0).then_some(size)
}

#[cfg(target_os = "macos")]
pub(super) fn read_process_args(pid: u32) -> Option<ProcessArgs> {
    let mut argmax = [0; size_of::<libc::c_int>()];
    sysctl(&mut [libc::CTL_KERN, libc::KERN_ARGMAX], &mut argmax)?;
    let mut buffer = vec![0; usize::try_from(libc::c_int::from_ne_bytes(argmax)).ok()?];
    let pid = libc::c_int::try_from(pid).ok()?;
    let size = sysctl(
        &mut [libc::CTL_KERN, libc::KERN_PROCARGS2, pid],
        &mut buffer,
    )?;
    from_procargs2(buffer.get(..size)?)
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
pub(super) fn read_process_args(pid: u32) -> Option<ProcessArgs> {
    tracing::debug!(pid, "process arguments cannot be read on this platform");
    None
}

#[cfg(target_os = "linux")]
pub(super) fn process_cwd(pid: u32) -> Option<PathBuf> {
    std::fs::read_link(format!("/proc/{pid}/cwd")).ok()
}

#[cfg(not(target_os = "linux"))]
pub(super) fn process_cwd(pid: u32) -> Option<PathBuf> {
    let output = std::process::Command::new("lsof")
        .args(["-a", "-p", &pid.to_string(), "-d", "cwd", "-Fn"])
        .output()
        .ok()?;
    String::from_utf8_lossy(&output.stdout)
        .lines()
        .find_map(|line| line.strip_prefix('n'))
        .map(PathBuf::from)
}

#[cfg(test)]
mod tests {
    use super::{ProcessArgs, from_proc, from_procargs2};

    fn fields(items: &[&[u8]]) -> Vec<Vec<u8>> {
        items.iter().map(|item| item.to_vec()).collect()
    }

    fn procargs2(argc: i32, body: &[u8]) -> Vec<u8> {
        argc.to_ne_bytes().iter().chain(body).copied().collect()
    }

    #[test]
    fn proc_files_split_on_nul_and_keep_spaces_and_empty_args() {
        let parsed = from_proc(
            b"mqdb\0agent\0start\0--db\0/tmp/a b\0\0--bind\0x\0",
            b"HOME=/h\0MQDB_DB=/tmp/c d MQDB_X=1\0",
        );
        assert_eq!(
            parsed,
            ProcessArgs {
                args: fields(&[
                    b"mqdb",
                    b"agent",
                    b"start",
                    b"--db",
                    b"/tmp/a b",
                    b"",
                    b"--bind",
                    b"x"
                ]),
                environment: fields(&[b"HOME=/h", b"MQDB_DB=/tmp/c d MQDB_X=1"]),
            }
        );
        assert_eq!(parsed.flag_value("--db"), Some(&b"/tmp/a b"[..]));
        assert_eq!(
            parsed.environment_value("MQDB_DB"),
            Some(&b"/tmp/c d MQDB_X=1"[..])
        );
        assert_eq!(parsed.environment_value("MQDB_X"), None);
        assert!(parsed.is_node());
    }

    #[test]
    fn empty_proc_files_have_no_args_and_no_environment() {
        let parsed = from_proc(b"", b"");
        assert_eq!(
            parsed,
            ProcessArgs {
                args: Vec::new(),
                environment: Vec::new(),
            }
        );
        assert!(!parsed.is_node());
    }

    #[test]
    fn procargs2_skips_the_exec_path_and_its_padding() {
        let buffer = procargs2(
            4,
            b"/usr/local/bin/mqdb\0\0\0\0\0mqdb\0cluster\0start\0--db=/x\\M-y\0MQDB_DB=/env\0EMPTY=\0\0executable_path=/usr/local/bin/mqdb\0",
        );
        let parsed = from_procargs2(&buffer).expect("parsed");
        assert_eq!(
            parsed,
            ProcessArgs {
                args: fields(&[b"mqdb", b"cluster", b"start", b"--db=/x\\M-y"]),
                environment: fields(&[
                    b"MQDB_DB=/env",
                    b"EMPTY=",
                    b"executable_path=/usr/local/bin/mqdb"
                ]),
            }
        );
        assert_eq!(parsed.flag_value("--db"), Some(&b"/x\\M-y"[..]));
        assert_eq!(parsed.environment_value("EMPTY"), None);
        assert!(parsed.is_node());
    }

    #[test]
    fn procargs2_keeps_an_empty_first_arg_out_of_the_padding() {
        let parsed = from_procargs2(&procargs2(
            3,
            b"/x/sleeper\0\0\0\0\0\0\0agent\0start\0MQDB_DB=/live\0HOME=/h\0",
        ))
        .expect("parsed");
        assert_eq!(
            parsed,
            ProcessArgs {
                args: fields(&[b"", b"agent", b"start"]),
                environment: fields(&[b"MQDB_DB=/live", b"HOME=/h"]),
            }
        );
        assert_eq!(parsed.environment_value("MQDB_DB"), Some(&b"/live"[..]));
        assert!(parsed.is_node());
    }

    #[test]
    fn procargs2_reads_variables_after_an_empty_environment_entry() {
        let parsed = from_procargs2(&procargs2(
            3,
            b"/bin/mqd\0\0\0\0\0\0\0\0mqdb\0agent\0start\0\0MQDB_DB=/live\0\0\0executable_path=/bin/mqd\0",
        ))
        .expect("parsed");
        assert_eq!(parsed.environment_value("MQDB_DB"), Some(&b"/live"[..]));
    }

    #[test]
    fn procargs2_without_environment_has_none() {
        let parsed = from_procargs2(&procargs2(2, b"/bin/sh\0sh\0-c\0")).expect("parsed");
        assert_eq!(parsed.args, fields(&[b"sh", b"-c"]));
        assert!(parsed.environment.is_empty());
    }

    #[test]
    fn a_truncated_or_malformed_procargs2_is_rejected() {
        assert_eq!(from_procargs2(b"\x01\0"), None);
        assert_eq!(from_procargs2(&procargs2(3, b"/bin/sh\0sh\0-c")), None);
        assert_eq!(from_procargs2(&procargs2(1, b"/bin/s\0x\0")), None);
        assert_eq!(from_procargs2(&procargs2(1, b"/bin/sh")), None);
        assert_eq!(from_procargs2(&procargs2(-1, b"/bin/sh\0sh\0")), None);
    }

    #[test]
    fn a_flag_is_read_in_both_forms_and_not_from_a_longer_flag() {
        let parsed = from_proc(b"mqdb\0agent\0start\0--db-prefix\0/p\0--db\0", b"");
        assert_eq!(parsed.flag_value("--db"), None);
        let parsed = from_proc(b"mqdb\0agent\0start\0--db=\0--passwd\0/pw\0", b"");
        assert_eq!(parsed.flag_value("--db"), Some(&b""[..]));
        assert_eq!(parsed.flag_value("--passwd"), Some(&b"/pw"[..]));
        let parsed = from_proc(b"x\0agent start\0", b"");
        assert!(!parsed.is_node());
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[test]
    fn this_process_reads_its_own_args_and_environment() {
        let parsed = super::read_process_args(std::process::id()).expect("own args");
        let own: Vec<Vec<u8>> = std::env::args_os()
            .map(|arg| arg.into_encoded_bytes())
            .collect();
        assert_eq!(parsed.args, own);
        assert!(std::env::var_os("PATH").is_none() || parsed.environment_value("PATH").is_some());
    }
}
