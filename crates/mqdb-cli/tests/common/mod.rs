// Copyright 2027 LabOverWire. All rights reserved.
// SPDX-License-Identifier: AGPL-3.0-only

use std::fs::File;
use std::net::{Ipv4Addr, TcpListener, UdpSocket};
use std::path::Path;

const TRANSPORT_PORT_OFFSET: u16 = 50;

const BLOCK_SIZE: u16 = 2 * TRANSPORT_PORT_OFFSET;
const FIRST_BLOCK_PORT: u16 = 20000;
const BLOCK_COUNT: u16 = 120;

pub struct PortBlock {
    pub port: u16,
    lock: File,
}

impl Drop for PortBlock {
    fn drop(&mut self) {
        if let Err(e) = self.lock.unlock() {
            tracing::warn!(port = self.port, error = %e, "release the port block lock");
        }
    }
}

fn lock_block(dir: &Path, port: u16) -> Option<File> {
    let file = File::create(dir.join(format!("{port}.lock"))).ok()?;
    file.try_lock().ok()?;
    Some(file)
}

fn port_is_free(port: u16) -> bool {
    TcpListener::bind((Ipv4Addr::LOCALHOST, port)).is_ok()
        && UdpSocket::bind((Ipv4Addr::LOCALHOST, port)).is_ok()
}

fn block_is_free(port: u16, nodes: u16) -> bool {
    (port..port + nodes)
        .chain(port + TRANSPORT_PORT_OFFSET..port + TRANSPORT_PORT_OFFSET + nodes)
        .all(port_is_free)
}

pub fn free_port_block(nodes: u16) -> PortBlock {
    assert!(
        (1..=TRANSPORT_PORT_OFFSET).contains(&nodes),
        "a port block holds 1 to {TRANSPORT_PORT_OFFSET} nodes, asked for {nodes}"
    );
    let dir = std::env::temp_dir().join("mqdb-test-port-blocks");
    std::fs::create_dir_all(&dir).expect("port block lock dir");
    let seed = std::time::UNIX_EPOCH
        .elapsed()
        .map_or(0, |elapsed| elapsed.subsec_nanos())
        ^ std::process::id();
    let first = u16::try_from(seed % u32::from(BLOCK_COUNT)).expect("block index fits u16");
    (0..BLOCK_COUNT)
        .map(|step| FIRST_BLOCK_PORT + (first + step) % BLOCK_COUNT * BLOCK_SIZE)
        .find_map(|port| {
            let lock = lock_block(&dir, port)?;
            block_is_free(port, nodes).then_some(PortBlock { port, lock })
        })
        .expect("a free port block")
}
