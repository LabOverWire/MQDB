// Copyright 2025-2026 LabOverWire. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

use mqdb_agent::Database;
use mqdb_core::protocol::{build_request, parse_db_topic};
use mqdb_core::types::{OwnershipConfig, ScopeConfig};
use mqdb_core::{Request, Response};
use serde_json::{Value, json};
use std::collections::HashSet;
use tempfile::TempDir;

const REFUSAL: &str = "the derived parent field 'diagramId' cannot be changed";

fn ownership() -> OwnershipConfig {
    OwnershipConfig::parse("diagrams=userId")
        .unwrap()
        .with_derivations("nodes=diagramId>diagrams")
        .unwrap()
        .with_admin_users(HashSet::from(["root".to_string()]))
}

async fn open() -> (TempDir, Database) {
    let tmp = TempDir::new().unwrap();
    let db = Database::open_without_background_tasks(tmp.path())
        .await
        .unwrap();
    (tmp, db)
}

async fn seed(db: &Database, entity: &str, record: Value) {
    let created = db
        .execute(Request::Create {
            entity: entity.into(),
            data: record,
        })
        .await;
    assert!(matches!(created, Response::Ok { .. }), "{created:?}");
}

async fn seed_two_diagrams_and_a_node(db: &Database) {
    seed(db, "diagrams", json!({"id": "d1", "userId": "alice"})).await;
    seed(db, "diagrams", json!({"id": "d2", "userId": "alice"})).await;
    seed(db, "diagrams", json!({"id": "d3", "userId": "bob"})).await;
    seed(
        db,
        "nodes",
        json!({"id": "n1", "diagramId": "d1", "title": "a"}),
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
    publish(db, &format!("$DB/nodes/{id}/update"), &payload, sender).await
}

async fn grant(db: &Database, id: &str, grantor: &str, grantee: &str, permission: &str) {
    let answer = publish(
        db,
        &format!("$DB/diagrams/{id}/share"),
        &json!({"grantee": grantee, "permission": permission}),
        grantor,
    )
    .await;
    assert!(matches!(answer, Response::Ok { .. }), "{answer:?}");
}

async fn stored(db: &Database, id: &str) -> Value {
    db.read("nodes".into(), id.into(), vec![], None)
        .await
        .unwrap()
}

fn assert_refused(answer: &Response) {
    match answer {
        Response::Error { code, message } => {
            assert_eq!(*code, 403);
            assert_eq!(message, REFUSAL);
        }
        Response::Ok { data } => panic!("update answered ok: {data}"),
    }
}

fn assert_code(answer: &Response, expected: u16, text: &str) {
    match answer {
        Response::Error { code, message } => {
            assert_eq!(*code, expected, "{message}");
            assert!(message.contains(text), "{message}");
        }
        Response::Ok { data } => panic!("update answered ok: {data}"),
    }
}

fn changing_payloads() -> [Value; 6] {
    [
        json!({"diagramId": "d2"}),
        json!({"diagramId": "d2", "title": "moved"}),
        json!({"diagramId": "d3", "title": "moved"}),
        json!({"diagramId": null}),
        json!({"diagramId": 1}),
        json!({"diagramId": "missing"}),
    ]
}

#[tokio::test]
async fn owner_and_editor_are_refused_and_nothing_is_applied() {
    let (_tmp, db) = open().await;
    seed_two_diagrams_and_a_node(&db).await;
    grant(&db, "d1", "alice", "carol", "edit").await;
    grant(&db, "d2", "alice", "carol", "edit").await;
    let before = stored(&db, "n1").await;
    let mut events = db.event_receiver();

    for sender in ["alice", "carol"] {
        for payload in changing_payloads() {
            let answer = update(&db, "n1", payload, sender).await;
            assert_refused(&answer);
        }
    }

    assert_eq!(stored(&db, "n1").await, before);
    assert!(
        events.try_recv().is_err(),
        "a refused update emitted an event"
    );
}

#[tokio::test]
async fn a_value_equal_to_the_current_parent_is_allowed() {
    let (_tmp, db) = open().await;
    seed_two_diagrams_and_a_node(&db).await;
    grant(&db, "d1", "alice", "carol", "edit").await;

    let from_owner = update(
        &db,
        "n1",
        json!({"diagramId": "d1", "title": "from owner"}),
        "alice",
    )
    .await;
    assert!(matches!(from_owner, Response::Ok { .. }), "{from_owner:?}");
    let from_editor = update(
        &db,
        "n1",
        json!({"diagramId": "d1", "title": "from editor"}),
        "carol",
    )
    .await;
    assert!(
        matches!(from_editor, Response::Ok { .. }),
        "{from_editor:?}"
    );

    let record = stored(&db, "n1").await;
    assert_eq!(record["diagramId"], "d1");
    assert_eq!(record["title"], "from editor");
    assert_eq!(record["_version"], 3);
}

#[tokio::test]
async fn updates_without_the_field_still_work() {
    let (_tmp, db) = open().await;
    seed_two_diagrams_and_a_node(&db).await;
    grant(&db, "d1", "alice", "carol", "edit").await;

    for sender in ["alice", "carol"] {
        let answer = update(&db, "n1", json!({"title": sender}), sender).await;
        assert!(matches!(answer, Response::Ok { .. }), "{answer:?}");
    }
    assert_eq!(stored(&db, "n1").await["_version"], 3);
}

#[tokio::test]
async fn others_get_the_same_answers_as_before_whatever_the_parent_value() {
    let (_tmp, db) = open().await;
    seed_two_diagrams_and_a_node(&db).await;
    grant(&db, "d1", "alice", "dave", "view").await;
    let before = stored(&db, "n1").await;

    for parent in ["d1", "d2", "d3"] {
        for sender in ["bob", "dave"] {
            let answer = update(&db, "n1", json!({"diagramId": parent}), sender).await;
            assert_code(&answer, 403, "forbidden");
        }
    }
    let missing = update(&db, "missing", json!({"diagramId": "d1"}), "alice").await;
    assert_code(&missing, 404, "not found");
    assert_eq!(stored(&db, "n1").await, before);
}

#[tokio::test]
async fn an_admin_keeps_moving_a_child() {
    let (_tmp, db) = open().await;
    seed_two_diagrams_and_a_node(&db).await;

    let answer = update(&db, "n1", json!({"diagramId": "d3"}), "root").await;
    assert!(matches!(answer, Response::Ok { .. }), "{answer:?}");
    assert_eq!(stored(&db, "n1").await["diagramId"], "d3");

    let old_owner = update(&db, "n1", json!({"title": "alice again"}), "alice").await;
    assert_code(&old_owner, 403, "forbidden");
    let new_owner = update(&db, "n1", json!({"title": "bob now"}), "bob").await;
    assert!(matches!(new_owner, Response::Ok { .. }), "{new_owner:?}");
}

#[tokio::test]
async fn a_stored_non_string_parent_compares_as_json() {
    let (_tmp, db) = open().await;
    seed(&db, "diagrams", json!({"id": "7", "userId": "alice"})).await;
    seed(&db, "nodes", json!({"id": "n1", "diagramId": "7"})).await;

    let same = update(
        &db,
        "n1",
        json!({"diagramId": "7", "title": "same"}),
        "alice",
    )
    .await;
    assert!(matches!(same, Response::Ok { .. }), "{same:?}");
    assert_refused(&update(&db, "n1", json!({"diagramId": 7}), "alice").await);
    assert_eq!(stored(&db, "n1").await["diagramId"], "7");
}

#[tokio::test]
async fn the_refusal_comes_before_a_stale_expected_version() {
    let (_tmp, db) = open().await;
    seed_two_diagrams_and_a_node(&db).await;
    let answer = update(
        &db,
        "n1",
        json!({"diagramId": "d2", "_expected_version": 9}),
        "alice",
    )
    .await;
    assert_refused(&answer);

    let equal_parent = update(
        &db,
        "n1",
        json!({"diagramId": "d1", "_expected_version": 9}),
        "alice",
    )
    .await;
    assert_code(&equal_parent, 412, "expected _version");
}
