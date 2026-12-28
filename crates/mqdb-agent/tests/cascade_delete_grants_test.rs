// Copyright 2025-2026 LabOverWire. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

use mqdb_agent::Database;
use mqdb_core::protocol::{build_request, parse_db_topic};
use mqdb_core::types::{OwnershipConfig, ScopeConfig};
use mqdb_core::{OnDeleteAction, Response};
use serde_json::{Value, json};
use tempfile::TempDir;

fn ownership() -> OwnershipConfig {
    OwnershipConfig::parse("docs=userId,notes=userId").unwrap()
}

async fn open_with_cascades() -> (TempDir, Database) {
    let tmp = TempDir::new().unwrap();
    let db = Database::open_without_background_tasks(tmp.path())
        .await
        .unwrap();
    db.add_foreign_key(
        "docs".into(),
        "parent_id".into(),
        "docs".into(),
        "id".into(),
        OnDeleteAction::Cascade,
    )
    .await
    .unwrap();
    db.add_foreign_key(
        "notes".into(),
        "doc_id".into(),
        "docs".into(),
        "id".into(),
        OnDeleteAction::Cascade,
    )
    .await
    .unwrap();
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

async fn create(db: &Database, entity: &str, record: Value) {
    data(publish(db, &format!("$DB/{entity}/create"), &record, "alice").await);
}

async fn share_with_bob(db: &Database, entity: &str, id: &str) {
    data(
        publish(
            db,
            &format!("$DB/{entity}/{id}/share"),
            &json!({"grantee": "bob", "permission": "view", "cascade": false}),
            "alice",
        )
        .await,
    );
}

async fn after_recreate(db: &Database, entity: &str, id: &str) -> (usize, Value) {
    create(db, entity, json!({"id": id, "title": "recreated"})).await;
    let grants = data(
        publish(
            db,
            &format!("$DB/{entity}/{id}/shares"),
            &json!({}),
            "alice",
        )
        .await,
    );
    let bob_read = publish(db, &format!("$DB/{entity}/{id}"), &json!({}), "bob").await;
    (grants.as_array().map_or(0, Vec::len), answer(&bob_read))
}

#[tokio::test]
async fn records_removed_by_a_cascade_lose_their_grants() {
    let (_tmp, db) = open_with_cascades().await;
    create(&db, "docs", json!({"id": "root", "title": "root"})).await;
    create(&db, "docs", json!({"id": "child", "parent_id": "root"})).await;
    create(
        &db,
        "docs",
        json!({"id": "grandchild", "parent_id": "child"}),
    )
    .await;
    create(&db, "notes", json!({"id": "note", "doc_id": "child"})).await;
    for (entity, id) in [("docs", "child"), ("docs", "grandchild"), ("notes", "note")] {
        share_with_bob(&db, entity, id).await;
        let bob_read = publish(&db, &format!("$DB/{entity}/{id}"), &json!({}), "bob").await;
        assert_eq!(answer(&bob_read), json!("ok"), "{entity}/{id} shared");
    }

    data(publish(&db, "$DB/docs/root/delete", &json!({}), "alice").await);

    let mut outcomes = Vec::new();
    for (entity, id) in [("docs", "child"), ("docs", "grandchild"), ("notes", "note")] {
        let gone = publish(&db, &format!("$DB/{entity}/{id}"), &json!({}), "alice").await;
        assert_eq!(
            answer(&gone),
            json!(404),
            "{entity}/{id} removed by cascade"
        );
        outcomes.push((id, after_recreate(&db, entity, id).await));
    }
    assert_eq!(
        outcomes,
        [
            ("child", (0, json!(403))),
            ("grandchild", (0, json!(403))),
            ("note", (0, json!(403))),
        ]
    );
}
