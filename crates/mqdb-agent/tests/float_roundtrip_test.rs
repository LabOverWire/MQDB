// Copyright 2025-2026 LabOverWire. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

use mqdb_agent::Database;
use mqdb_core::types::ScopeConfig;
use serde_json::json;
use tempfile::TempDir;

const VALUES: [f64; 4] = [
    1.263_462_896_392_154_9e-11,
    12.384_298_900_000_001,
    51_913.503_000_000_004,
    -0.402_220_190_000_000_03,
];

#[tokio::test]
async fn a_stored_float_reads_back_with_the_same_bits() {
    let tmp = TempDir::new().unwrap();
    let db = Database::open_without_background_tasks(tmp.path())
        .await
        .unwrap();

    for (i, value) in VALUES.iter().enumerate() {
        let id = format!("r{i}");
        db.create(
            "items".into(),
            json!({ "id": id, "tag": value }),
            None,
            None,
            None,
            &ScopeConfig::default(),
        )
        .await
        .unwrap();

        let read = db.read("items".into(), id, vec![], None).await.unwrap();
        let read_bits = read["tag"].as_f64().unwrap().to_bits();

        assert_eq!(
            format!("{read_bits:x}"),
            format!("{:x}", value.to_bits()),
            "{value:e}"
        );
    }
}
