// Copyright 2025-2026 LabOverWire. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

use mqdb_agent::Database;
use mqdb_core::types::ScopeConfig;
use serde_json::json;
use tempfile::TempDir;

const VALUES: [f64; 4] = [
    1.263_462_896_392_154_9e-11,
    0.1,
    -2.225_073_858_507_201e-308,
    9_007_199_254_740_993.0,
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
