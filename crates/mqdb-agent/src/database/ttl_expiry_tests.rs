// Copyright 2025-2026 LabOverWire. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

use super::Database;
use mqdb_core::events::{ChangeEvent, Operation};
use mqdb_core::protocol::{build_request, parse_db_topic};
use mqdb_core::types::{OwnershipConfig, ScopeConfig};
use mqdb_core::{OnDeleteAction, Response};
use serde_json::{Value, json};
use std::sync::Arc;
use tempfile::TempDir;

fn ownership() -> OwnershipConfig {
    OwnershipConfig::parse("docs=userId").unwrap()
}

fn after_expiry() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs()
        + 100
}

async fn open_with(foreign_keys: &[(&str, OnDeleteAction)]) -> (TempDir, Database) {
    let tmp = TempDir::new().unwrap();
    let db = Database::open_without_background_tasks(tmp.path())
        .await
        .unwrap();
    for (field, on_delete) in foreign_keys {
        db.add_foreign_key(
            "docs".into(),
            (*field).into(),
            "docs".into(),
            "id".into(),
            on_delete.clone(),
        )
        .await
        .unwrap();
    }
    (tmp, db)
}

async fn publish(db: &Database, topic: &str, payload: &Value, sender: &str) -> Response {
    let op = parse_db_topic(topic).unwrap();
    let request = build_request(op, &serde_json::to_vec(payload).unwrap()).unwrap();
    db.execute_with_sender(
        request,
        Some(sender),
        None,
        &ownership(),
        &ScopeConfig::default(),
        None,
    )
    .await
}

fn answer(response: &Response) -> Value {
    match response {
        Response::Ok { .. } => json!("ok"),
        Response::Error { code, .. } => json!(code),
    }
}

fn data(response: Response) -> Value {
    match response {
        Response::Ok { data } => data,
        Response::Error { code, message } => panic!("{code}: {message}"),
    }
}

async fn create(db: &Database, record: Value) {
    data(publish(db, "$DB/docs/create", &record, "alice").await);
}

async fn read(db: &Database, id: &str, sender: &str) -> Response {
    publish(db, &format!("$DB/docs/{id}"), &json!({}), sender).await
}

async fn share_with_bob(db: &Database, id: &str) {
    data(
        publish(
            db,
            &format!("$DB/docs/{id}/share"),
            &json!({"grantee": "bob", "permission": "view", "cascade": false}),
            "alice",
        )
        .await,
    );
    assert_eq!(answer(&read(db, id, "bob").await), json!("ok"));
}

async fn grants_and_bob_read_after_recreate(db: &Database, id: &str) -> (usize, Value) {
    create(db, json!({"id": id, "title": "recreated"})).await;
    let grants = data(publish(db, &format!("$DB/docs/{id}/shares"), &json!({}), "alice").await);
    let bob_read = read(db, id, "bob").await;
    (grants.as_array().map_or(0, Vec::len), answer(&bob_read))
}

fn docs_events(rx: &mut tokio::sync::broadcast::Receiver<ChangeEvent>) -> Vec<ChangeEvent> {
    let mut events = Vec::new();
    while let Ok(event) = rx.try_recv() {
        if event.entity == "docs" {
            events.push(event);
        }
    }
    events
}

#[tokio::test]
async fn an_expired_record_loses_its_grants() {
    let (_tmp, db) = open_with(&[]).await;
    create(&db, json!({"id": "g1", "title": "T", "ttl_secs": 1})).await;
    share_with_bob(&db, "g1").await;

    assert_eq!(db.ttl_cleanup_pass(after_expiry()).await, 1);

    assert_eq!(answer(&read(&db, "g1", "alice").await), json!(404));
    assert_eq!(
        grants_and_bob_read_after_recreate(&db, "g1").await,
        (0, json!(403))
    );
}

#[tokio::test]
async fn the_expiry_event_reaches_the_grantees_whose_grants_it_clears() {
    let (_tmp, db) = open_with(&[]).await;
    db.set_expiry_ownership(Arc::new(ownership()));
    create(&db, json!({"id": "g1", "title": "T", "ttl_secs": 1})).await;
    share_with_bob(&db, "g1").await;
    let mut rx = db.event_receiver();

    assert_eq!(db.ttl_cleanup_pass(after_expiry()).await, 1);

    let events: Vec<(String, Option<Vec<String>>)> = docs_events(&mut rx)
        .into_iter()
        .map(|event| (event.id, event.recipients))
        .collect();
    assert_eq!(
        events,
        [(
            "g1".to_string(),
            Some(vec!["alice".to_string(), "bob".to_string()])
        )]
    );
}

#[tokio::test]
async fn an_expired_parent_removes_its_cascade_children_and_their_grants() {
    let (_tmp, db) = open_with(&[("parent_id", OnDeleteAction::Cascade)]).await;
    create(&db, json!({"id": "p", "ttl_secs": 1})).await;
    create(&db, json!({"id": "c", "parent_id": "p"})).await;
    create(&db, json!({"id": "gc", "parent_id": "c"})).await;
    share_with_bob(&db, "c").await;
    let mut rx = db.event_receiver();

    assert_eq!(db.ttl_cleanup_pass(after_expiry()).await, 1);

    let mut events: Vec<(String, Operation)> = docs_events(&mut rx)
        .into_iter()
        .map(|event| (event.id, event.operation))
        .collect();
    events.sort_by(|a, b| a.0.cmp(&b.0));
    assert_eq!(
        events,
        [
            ("c".to_string(), Operation::Delete),
            ("gc".to_string(), Operation::Delete),
            ("p".to_string(), Operation::Delete),
        ]
    );
    for id in ["p", "c", "gc"] {
        assert_eq!(answer(&read(&db, id, "alice").await), json!(404), "{id}");
    }
    assert_eq!(
        grants_and_bob_read_after_recreate(&db, "c").await,
        (0, json!(403))
    );
}

#[tokio::test]
async fn an_expired_parent_sets_null_on_its_set_null_children() {
    let (_tmp, db) = open_with(&[("parent_id", OnDeleteAction::SetNull)]).await;
    create(&db, json!({"id": "p", "ttl_secs": 1})).await;
    create(&db, json!({"id": "c", "parent_id": "p"})).await;

    assert_eq!(db.ttl_cleanup_pass(after_expiry()).await, 1);

    assert_eq!(answer(&read(&db, "p", "alice").await), json!(404));
    let child = data(read(&db, "c", "alice").await);
    assert_eq!(
        (child["parent_id"].clone(), child["_version"].clone()),
        (Value::Null, json!(2))
    );
}

#[tokio::test]
async fn an_expired_parent_stays_while_a_restricting_child_references_it() {
    let (_tmp, db) = open_with(&[("parent_id", OnDeleteAction::Restrict)]).await;
    create(&db, json!({"id": "p", "ttl_secs": 1})).await;
    create(&db, json!({"id": "c", "parent_id": "p"})).await;

    assert_eq!(db.ttl_cleanup_pass(after_expiry()).await, 0);
    assert_eq!(answer(&read(&db, "p", "alice").await), json!("ok"));

    data(publish(&db, "$DB/docs/c/delete", &json!({}), "alice").await);
    assert_eq!(db.ttl_cleanup_pass(after_expiry()).await, 1);
    assert_eq!(answer(&read(&db, "p", "alice").await), json!(404));
}

#[tokio::test]
async fn the_expiry_event_uses_the_configured_event_scope() {
    let (_tmp, db) = open_with(&[]).await;
    db.set_expiry_scope(Arc::new(ScopeConfig::parse("lists=list_id").unwrap()));
    create(&db, json!({"id": "a", "list_id": "L1", "ttl_secs": 1})).await;
    let mut rx = db.event_receiver();
    assert_eq!(db.ttl_cleanup_pass(after_expiry()).await, 1);
    let scopes: Vec<(String, Option<(String, String)>)> = docs_events(&mut rx)
        .into_iter()
        .map(|event| (event.id, event.scope))
        .collect();
    assert_eq!(
        scopes,
        [(
            "a".to_string(),
            Some(("lists".to_string(), "L1".to_string()))
        )]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn records_expired_before_open_wait_for_the_first_interval() {
    let tmp = TempDir::new().unwrap();
    {
        let db = Database::open_without_background_tasks(tmp.path())
            .await
            .unwrap();
        create(&db, json!({"id": "p", "ttl_secs": 1})).await;
        db.close().await;
    }
    tokio::time::sleep(std::time::Duration::from_millis(2100)).await;
    let config = mqdb_core::config::DatabaseConfig::new(tmp.path().to_path_buf())
        .with_ttl_cleanup_interval(Some(3600));
    let db = Database::open_with_config(config).await.unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    let mut rx = db.event_receiver();
    assert_eq!(db.ttl_cleanup_pass(after_expiry()).await, 1);
    let deleted: Vec<String> = docs_events(&mut rx)
        .into_iter()
        .map(|event| event.id)
        .collect();
    assert_eq!(deleted, ["p".to_string()]);
}
