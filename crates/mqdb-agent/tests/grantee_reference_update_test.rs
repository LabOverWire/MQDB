// Copyright 2025-2026 LabOverWire. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

use mqdb_agent::Database;
use mqdb_core::constraint::OnDeleteAction;
use mqdb_core::protocol::{build_request, parse_db_topic};
use mqdb_core::types::{OwnershipConfig, ScopeConfig};
use mqdb_core::{Request, Response};
use serde_json::{Value, json};
use std::collections::HashSet;
use tempfile::TempDir;

const PARENT_REFUSAL: &str = "the reference field 'parent_id' cannot be changed by a grantee";
const LINK_REFUSAL: &str = "the reference field 'link_id' cannot be changed by a grantee";

fn ownership() -> OwnershipConfig {
    OwnershipConfig::parse("diagrams=userId")
        .unwrap()
        .with_admin_users(HashSet::from(["root".to_string()]))
}

async fn open() -> (TempDir, Database) {
    let tmp = TempDir::new().unwrap();
    let db = Database::open_without_background_tasks(tmp.path())
        .await
        .unwrap();
    db.add_relationship("diagrams".into(), "parent".into(), "diagrams".into())
        .await;
    (tmp, db)
}

async fn seed(db: &Database, record: Value) {
    let created = db
        .execute(Request::Create {
            entity: "diagrams".into(),
            data: record,
        })
        .await;
    assert!(matches!(created, Response::Ok { .. }), "{created:?}");
}

async fn seed_records(db: &Database) {
    seed(
        db,
        json!({"id": "priv", "userId": "alice", "title": "private"}),
    )
    .await;
    seed(
        db,
        json!({"id": "other", "userId": "alice", "title": "other"}),
    )
    .await;
    seed(
        db,
        json!({"id": "a", "userId": "alice", "title": "a", "parent_id": "other"}),
    )
    .await;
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

async fn update(db: &Database, id: &str, payload: Value, sender: &str) -> Response {
    publish(db, &format!("$DB/diagrams/{id}/update"), &payload, sender).await
}

async fn share(db: &Database, id: &str, permission: &str, cascade: bool) {
    let answer = publish(
        db,
        &format!("$DB/diagrams/{id}/share"),
        &json!({"grantee": "carol", "permission": permission, "cascade": cascade}),
        "alice",
    )
    .await;
    assert!(matches!(answer, Response::Ok { .. }), "{answer:?}");
}

async fn stored(db: &Database, id: &str) -> Value {
    db.read("diagrams".into(), id.into(), vec![], None)
        .await
        .unwrap()
}

fn assert_refused(answer: &Response, expected: &str) {
    match answer {
        Response::Error { code, message } => {
            assert_eq!(*code, 403);
            assert_eq!(message, expected);
        }
        Response::Ok { data } => panic!("update answered ok: {data}"),
    }
}

fn assert_ok(answer: &Response) {
    assert!(matches!(answer, Response::Ok { .. }), "{answer:?}");
}

#[tokio::test]
async fn a_grantee_cannot_change_a_reference_field_and_nothing_is_applied() {
    let (_tmp, db) = open().await;
    seed_records(&db).await;
    share(&db, "a", "edit", false).await;
    let before = stored(&db, "a").await;
    let mut events = db.event_receiver();

    for payload in [
        json!({"parent_id": "priv"}),
        json!({"parent_id": "priv", "title": "moved"}),
        json!({"parent_id": null}),
        json!({"parent_id": 1}),
    ] {
        let answer = update(&db, "a", payload, "carol").await;
        assert_refused(&answer, PARENT_REFUSAL);
    }

    assert_eq!(stored(&db, "a").await, before);
    assert!(
        events.try_recv().is_err(),
        "a refused update emitted an event"
    );
}

#[tokio::test]
async fn a_grantee_cannot_add_a_reference_field_the_record_lacks() {
    let (_tmp, db) = open().await;
    seed_records(&db).await;
    share(&db, "other", "edit", false).await;

    let answer = update(&db, "other", json!({"parent_id": "priv"}), "carol").await;
    assert_refused(&answer, PARENT_REFUSAL);
    assert!(stored(&db, "other").await.get("parent_id").is_none());
}

#[tokio::test]
async fn a_grantee_may_send_the_stored_value_and_change_other_fields() {
    let (_tmp, db) = open().await;
    seed_records(&db).await;
    share(&db, "a", "edit", false).await;

    let same = update(
        &db,
        "a",
        json!({"parent_id": "other", "title": "edited"}),
        "carol",
    )
    .await;
    assert_ok(&same);
    let plain = update(&db, "a", json!({"title": "again"}), "carol").await;
    assert_ok(&plain);

    let record = stored(&db, "a").await;
    assert_eq!(record["parent_id"], "other");
    assert_eq!(record["title"], "again");
    assert_eq!(record["_version"], 3);
}

#[tokio::test]
async fn the_owner_and_an_admin_can_change_a_reference_field() {
    let (_tmp, db) = open().await;
    seed_records(&db).await;
    share(&db, "a", "edit", false).await;

    let from_owner = update(&db, "a", json!({"parent_id": "priv"}), "alice").await;
    assert_ok(&from_owner);
    assert_eq!(stored(&db, "a").await["parent_id"], "priv");

    let from_admin = update(&db, "a", json!({"parent_id": null}), "root").await;
    assert_ok(&from_admin);
    assert_eq!(stored(&db, "a").await["parent_id"], Value::Null);
}

#[tokio::test]
async fn a_foreign_key_to_the_same_entity_is_frozen_for_a_grantee() {
    let (_tmp, db) = open().await;
    db.add_foreign_key(
        "diagrams".into(),
        "link_id".into(),
        "diagrams".into(),
        "id".into(),
        OnDeleteAction::SetNull,
    )
    .await
    .unwrap();
    seed_records(&db).await;
    share(&db, "a", "edit", false).await;

    let answer = update(&db, "a", json!({"link_id": "priv"}), "carol").await;
    assert_refused(&answer, LINK_REFUSAL);
    let from_owner = update(&db, "a", json!({"link_id": "priv"}), "alice").await;
    assert_ok(&from_owner);
}

#[tokio::test]
async fn an_editor_cannot_steer_the_owners_cascade_onto_a_private_record() {
    let (_tmp, db) = open().await;
    seed_records(&db).await;
    share(&db, "a", "edit", false).await;

    let steer = update(&db, "a", json!({"parent_id": "priv"}), "carol").await;
    share(&db, "a", "view", true).await;

    let read = publish(&db, "$DB/diagrams/priv", &json!({}), "carol").await;
    match read {
        Response::Error { code, .. } => assert_eq!(code, 403),
        Response::Ok { data } => panic!("carol read priv: {data}"),
    }
    assert_refused(&steer, PARENT_REFUSAL);
}
