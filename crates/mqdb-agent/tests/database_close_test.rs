// Copyright 2025-2026 LabOverWire. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

use mqdb_agent::Database;
use std::time::Duration;
use tempfile::TempDir;

#[tokio::test]
async fn close_returns_while_the_ttl_sweep_is_enabled() {
    let tmp = TempDir::new().unwrap();
    let db = Database::open(tmp.path()).await.unwrap();

    tokio::time::timeout(Duration::from_secs(10), db.close())
        .await
        .expect("close waits for the TTL sweep, which must stop on shutdown");
}
