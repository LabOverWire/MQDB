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

async fn open_with(foreign_keys: &[(&str, &str, OnDeleteAction)]) -> (TempDir, Database) {
    let tmp = TempDir::new().unwrap();
    let db = Database::open_without_background_tasks(tmp.path())
        .await
        .unwrap();
    for (entity, field, on_delete) in foreign_keys {
        db.add_foreign_key(
            (*entity).into(),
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

async fn open_with_cascades() -> (TempDir, Database) {
    open_with(&[
        ("docs", "parent_id", OnDeleteAction::Cascade),
        ("notes", "doc_id", OnDeleteAction::Cascade),
    ])
    .await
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

async fn deleting_the_root_removes_a_child_held_by_cascade_and_set_null(
    foreign_keys: &[(&str, &str, OnDeleteAction)],
) -> Vec<(&'static str, Value, (usize, Value))> {
    let (_tmp, db) = open_with(foreign_keys).await;
    create(&db, "docs", json!({"id": "root"})).await;
    create(
        &db,
        "docs",
        json!({"id": "child", "parent_id": "root", "ref_id": "root"}),
    )
    .await;
    create(
        &db,
        "docs",
        json!({"id": "grandchild", "parent_id": "child", "ref_id": "child"}),
    )
    .await;
    share_with_bob(&db, "docs", "child").await;
    share_with_bob(&db, "docs", "grandchild").await;

    data(publish(&db, "$DB/docs/root/delete", &json!({}), "alice").await);

    let mut outcomes = Vec::new();
    for id in ["child", "grandchild"] {
        let read = publish(&db, &format!("$DB/docs/{id}"), &json!({}), "alice").await;
        let gone = answer(&read);
        if gone == json!("ok") {
            outcomes.push((id, data(read), (0, json!("not recreated"))));
            continue;
        }
        outcomes.push((id, gone, after_recreate(&db, "docs", id).await));
    }
    outcomes
}

fn removed_and_unreadable() -> Vec<(&'static str, Value, (usize, Value))> {
    vec![
        ("child", json!(404), (0, json!(403))),
        ("grandchild", json!(404), (0, json!(403))),
    ]
}

#[tokio::test]
async fn cascade_wins_over_set_null_when_the_cascade_was_added_first() {
    assert_eq!(
        deleting_the_root_removes_a_child_held_by_cascade_and_set_null(&[
            ("docs", "parent_id", OnDeleteAction::Cascade),
            ("docs", "ref_id", OnDeleteAction::SetNull),
        ])
        .await,
        removed_and_unreadable()
    );
}

#[tokio::test]
async fn cascade_wins_over_set_null_when_the_set_null_was_added_first() {
    assert_eq!(
        deleting_the_root_removes_a_child_held_by_cascade_and_set_null(&[
            ("docs", "ref_id", OnDeleteAction::SetNull),
            ("docs", "parent_id", OnDeleteAction::Cascade),
        ])
        .await,
        removed_and_unreadable()
    );
}

#[tokio::test]
async fn a_record_referencing_itself_through_set_null_stays_deleted() {
    let (_tmp, db) = open_with(&[("docs", "ref_id", OnDeleteAction::SetNull)]).await;
    create(&db, "docs", json!({"id": "loop"})).await;
    data(
        publish(
            &db,
            "$DB/docs/loop/update",
            &json!({"ref_id": "loop"}),
            "alice",
        )
        .await,
    );
    share_with_bob(&db, "docs", "loop").await;

    data(publish(&db, "$DB/docs/loop/delete", &json!({}), "alice").await);

    let read = publish(&db, "$DB/docs/loop", &json!({}), "alice").await;
    assert_eq!(answer(&read), json!(404));
    assert_eq!(after_recreate(&db, "docs", "loop").await, (0, json!(403)));
}
