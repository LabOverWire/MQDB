// Copyright 2025-2026 LabOverWire. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

use mqdb_agent::Database;
use mqdb_agent::database::CallerContext;
use mqdb_core::types::{Filter, FilterOp, ScopeConfig};
use serde_json::{Value, json};
use tempfile::TempDir;

async fn restored(tmp: &TempDir, unique: &[&str], records: &[Value]) -> Database {
    let backup = tmp.path().join("records.jsonl");
    let lines: Vec<String> = records
        .iter()
        .map(|data| json!({ "_entity": "items", "_data": data }).to_string())
        .collect();
    std::fs::write(&backup, lines.join("\n")).unwrap();

    let db = Database::open_without_background_tasks(tmp.path().join("db"))
        .await
        .unwrap();
    db.add_index("items".into(), vec!["tag".into()])
        .await
        .unwrap();
    for field in unique {
        db.add_unique_constraint("items".into(), vec![(*field).into()])
            .await
            .unwrap();
    }
    db.restore_logical(&backup).await.unwrap();
    db
}

async fn ids_tagged(db: &Database, tag: &str) -> Vec<String> {
    let rows = db
        .list(
            "items".into(),
            vec![Filter::new("tag".into(), FilterOp::Eq, json!(tag))],
            vec![],
            None,
            vec![],
            None,
        )
        .await
        .unwrap();
    let mut ids: Vec<String> = rows
        .iter()
        .filter_map(|row| row["id"].as_str().map(String::from))
        .collect();
    ids.sort();
    ids
}

#[tokio::test]
async fn indexed_list_returns_each_restored_id_with_a_slash_once() {
    let tmp = TempDir::new().unwrap();
    let db = restored(
        &tmp,
        &[],
        &[
            json!({ "id": "a/b", "tag": "x" }),
            json!({ "id": "b", "tag": "x" }),
            json!({ "id": "c", "tag": "x" }),
        ],
    )
    .await;

    assert_eq!(ids_tagged(&db, "x").await, vec!["a/b", "b", "c"]);
}

#[tokio::test]
async fn indexed_list_keeps_a_slash_id_when_its_last_segment_has_another_tag() {
    let tmp = TempDir::new().unwrap();
    let db = restored(
        &tmp,
        &[],
        &[
            json!({ "id": "a/b", "tag": "x" }),
            json!({ "id": "b", "tag": "x2" }),
            json!({ "id": "c", "tag": "x" }),
        ],
    )
    .await;

    assert_eq!(ids_tagged(&db, "x").await, vec!["a/b", "c"]);
    assert_eq!(ids_tagged(&db, "x2").await, vec!["b"]);
}

#[tokio::test]
async fn update_cannot_take_a_unique_value_held_by_an_id_with_a_slash() {
    let tmp = TempDir::new().unwrap();
    let db = restored(
        &tmp,
        &["code"],
        &[
            json!({ "id": "a/b", "tag": "t", "code": "v" }),
            json!({ "id": "b", "tag": "t", "code": "w" }),
        ],
    )
    .await;

    let result = db
        .update(
            "items".into(),
            "b".into(),
            json!({ "code": "v" }),
            None,
            &CallerContext {
                sender: None,
                client_id: None,
                scope_config: &ScopeConfig::default(),
            },
        )
        .await;

    assert!(result.is_err(), "b took the value held by a/b: {result:?}");
}

#[tokio::test]
async fn create_accepts_a_unique_value_that_prefixes_a_held_value() {
    let tmp = TempDir::new().unwrap();
    let db = restored(
        &tmp,
        &["code"],
        &[json!({ "id": "a", "tag": "t", "code": "ab" })],
    )
    .await;

    let result = db
        .create(
            "items".into(),
            json!({ "id": "b", "tag": "t", "code": "a" }),
            None,
            None,
            None,
            &ScopeConfig::default(),
        )
        .await;

    assert!(
        result.is_ok(),
        "code a was refused because a holds ab: {result:?}"
    );
}

async fn with_nested_index(tmp: &TempDir) -> Database {
    let db = Database::open_without_background_tasks(tmp.path().join("db"))
        .await
        .unwrap();
    db.add_index("items".into(), vec!["f/x".into()])
        .await
        .unwrap();
    db.add_unique_constraint("items".into(), vec!["f".into()])
        .await
        .unwrap();
    db.create(
        "items".into(),
        json!({ "id": "b", "f/x": "v", "f": "other" }),
        None,
        None,
        None,
        &ScopeConfig::default(),
    )
    .await
    .unwrap();
    db
}

#[tokio::test]
async fn unique_check_ignores_a_key_of_a_field_nested_under_the_unique_field() {
    let tmp = TempDir::new().unwrap();
    let db = with_nested_index(&tmp).await;

    let result = db
        .create(
            "items".into(),
            json!({ "id": "c", "f": "x/v" }),
            None,
            None,
            None,
            &ScopeConfig::default(),
        )
        .await;

    assert!(
        result.is_ok(),
        "f = x/v was refused because b indexes f/x = v: {result:?}"
    );
}

#[tokio::test]
async fn indexed_list_skips_a_key_of_a_field_nested_under_the_filtered_field() {
    let tmp = TempDir::new().unwrap();
    let db = with_nested_index(&tmp).await;

    let rows = db
        .list(
            "items".into(),
            vec![Filter::new("f".into(), FilterOp::Eq, json!("x/v"))],
            vec![],
            None,
            vec![],
            None,
        )
        .await
        .unwrap();

    assert!(rows.is_empty(), "b was listed for f = x/v: {rows:?}");
}
