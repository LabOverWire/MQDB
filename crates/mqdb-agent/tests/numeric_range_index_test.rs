// Copyright 2025-2026 LabOverWire. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

use mqdb_agent::Database;
use mqdb_core::types::{Filter, FilterOp, ScopeConfig};
use serde_json::{Value, json};
use tempfile::TempDir;

const TAGS: &str = r#"[1, 0.5, -0.0, -0, 0, 2, 2.5, -1, -1.5, 5e-324, -5e-324,
    9007199254740993, 9223372036854775807, 9223372036854775808, 18446744073709551615,
    4607182418800017408, 1e300, -1e300, "a", true, null]"#;

const BOUNDS: &str = "[0, 0.0, -0.0, 1, 1.0, 0.5, -2, 2, 2.5, 5e-324,
    9007199254740992, 9223372036854775807, 9223372036854775808, 1e300]";

async fn listed(tags: &[Value], filters: &[Vec<Filter>], indexed: bool) -> Vec<Vec<String>> {
    let tmp = TempDir::new().unwrap();
    let db = Database::open_without_background_tasks(tmp.path())
        .await
        .unwrap();
    if indexed {
        db.add_index("items".into(), vec!["tag".into()])
            .await
            .unwrap();
    }
    for (i, tag) in tags.iter().enumerate() {
        db.create(
            "items".into(),
            json!({ "id": format!("r{i}"), "tag": tag }),
            None,
            None,
            None,
            &ScopeConfig::default(),
        )
        .await
        .unwrap();
    }
    let mut lists = Vec::new();
    for query in filters {
        let rows = db
            .list("items".into(), query.clone(), vec![], None, vec![], None)
            .await
            .unwrap();
        let mut ids: Vec<String> = rows
            .iter()
            .filter_map(|r| r["id"].as_str().map(String::from))
            .collect();
        ids.sort();
        lists.push(ids);
    }
    lists
}

fn tag(op: FilterOp, bound: &Value) -> Filter {
    Filter::new("tag".into(), op, bound.clone())
}

#[tokio::test]
async fn float_value_with_integer_bounds() {
    let tags = [json!(1), json!(0.5)];
    let filters = [vec![
        tag(FilterOp::Gt, &json!(-2)),
        tag(FilterOp::Lte, &json!(2)),
    ]];
    assert_eq!(
        listed(&tags, &filters, true).await,
        vec![vec!["r0".to_string(), "r1".to_string()]]
    );
}

#[tokio::test]
async fn integer_value_with_float_bounds() {
    let tags = [json!(1), json!(0.5)];
    let filters = [vec![
        tag(FilterOp::Gt, &json!(0.25)),
        tag(FilterOp::Lt, &json!(1.5)),
    ]];
    assert_eq!(
        listed(&tags, &filters, true).await,
        vec![vec!["r0".to_string(), "r1".to_string()]]
    );
}

#[tokio::test]
async fn indexed_numeric_ranges_match_the_unindexed_list() {
    let tags: Vec<Value> = serde_json::from_str(TAGS).unwrap();
    let bounds: Vec<Value> = serde_json::from_str(BOUNDS).unwrap();
    let mut filters = Vec::new();
    for low in &bounds {
        for op in [FilterOp::Gt, FilterOp::Gte, FilterOp::Lt, FilterOp::Lte] {
            filters.push(vec![tag(op, low)]);
        }
        for high in &bounds {
            filters.push(vec![tag(FilterOp::Gte, low), tag(FilterOp::Lt, high)]);
            filters.push(vec![tag(FilterOp::Gt, low), tag(FilterOp::Lte, high)]);
        }
    }
    let indexed = listed(&tags, &filters, true).await;
    let unindexed = listed(&tags, &filters, false).await;
    for ((query, with_index), without_index) in filters.iter().zip(&indexed).zip(&unindexed) {
        assert_eq!(with_index, without_index, "{query:?}");
    }
}
