// Copyright 2025-2026 LabOverWire. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

use mqdb_agent::Database;
use mqdb_core::protocol::{build_request, parse_db_topic};
use mqdb_core::types::{OwnershipConfig, ScopeConfig};
use mqdb_core::{Request, Response};
use serde_json::{Value, json};
use std::collections::HashSet;
use tempfile::TempDir;

fn ownership() -> OwnershipConfig {
    OwnershipConfig::parse("diagrams=userId")
        .unwrap()
        .with_derivations(
            "nodes=diagramId>diagrams,ports=nodeId>nodes,pins=portId>ports,notes=topicId>topics,topics=boardId>boards",
        )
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

async fn read(db: &Database, entity: &str, id: &str, sender: &str) -> Response {
    publish(db, &format!("$DB/{entity}/{id}"), &json!({}), sender).await
}

async fn update(db: &Database, entity: &str, id: &str, sender: &str) -> Response {
    publish(
        db,
        &format!("$DB/{entity}/{id}/update"),
        &json!({"label": format!("by {sender}")}),
        sender,
    )
    .await
}

async fn delete(db: &Database, entity: &str, id: &str, sender: &str) -> Response {
    publish(db, &format!("$DB/{entity}/{id}/delete"), &json!({}), sender).await
}

async fn create(db: &Database, entity: &str, record: Value, sender: &str) -> Response {
    publish(db, &format!("$DB/{entity}/create"), &record, sender).await
}

async fn list_ids(db: &Database, entity: &str, sender: &str) -> Vec<String> {
    let answer = db
        .execute_with_sender(
            Request::List {
                entity: entity.into(),
                filters: vec![],
                sort: vec![],
                pagination: None,
                includes: vec![],
                projection: None,
            },
            Some(sender),
            None,
            &ownership(),
            &ScopeConfig::default(),
            None,
        )
        .await;
    let Response::Ok { data } = answer else {
        panic!("list refused: {answer:?}");
    };
    let mut ids: Vec<String> = data
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row["id"].as_str().unwrap().to_string())
        .collect();
    ids.sort();
    ids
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

fn assert_ok(answer: &Response) {
    assert!(matches!(answer, Response::Ok { .. }), "{answer:?}");
}

fn assert_code(answer: &Response, expected: u16) {
    match answer {
        Response::Error { code, message } => assert_eq!(*code, expected, "{message}"),
        Response::Ok { data } => panic!("expected {expected}, answered ok: {data}"),
    }
}

async fn alice_chain(db: &Database) {
    assert_ok(&create(db, "diagrams", json!({"id": "d1"}), "alice").await);
    assert_ok(&create(db, "nodes", json!({"id": "n1", "diagramId": "d1"}), "alice").await);
    assert_ok(&create(db, "ports", json!({"id": "p1", "nodeId": "n1"}), "alice").await);
}

#[tokio::test]
async fn a_stranger_is_refused_every_operation_on_a_grandchild() {
    let (_tmp, db) = open().await;
    alice_chain(&db).await;

    assert_code(&read(&db, "ports", "p1", "mallory").await, 403);
    assert_eq!(
        list_ids(&db, "ports", "mallory").await,
        Vec::<String>::new()
    );
    assert_code(&update(&db, "ports", "p1", "mallory").await, 403);
    assert_code(&delete(&db, "ports", "p1", "mallory").await, 403);
    assert_code(
        &create(&db, "ports", json!({"id": "p2", "nodeId": "n1"}), "mallory").await,
        403,
    );
    assert_ok(&read(&db, "ports", "p1", "alice").await);
}

#[tokio::test]
async fn the_owner_at_the_top_of_the_chain_is_allowed() {
    let (_tmp, db) = open().await;
    alice_chain(&db).await;

    assert_ok(&read(&db, "ports", "p1", "alice").await);
    assert_eq!(list_ids(&db, "ports", "alice").await, vec!["p1"]);
    assert_ok(&update(&db, "ports", "p1", "alice").await);
    assert_ok(&create(&db, "ports", json!({"id": "p2", "nodeId": "n1"}), "alice").await);
    assert_ok(&delete(&db, "ports", "p2", "alice").await);
    assert_ok(&read(&db, "ports", "p1", "root").await);
}

#[tokio::test]
async fn an_edit_grantee_on_the_top_record_may_change_a_grandchild() {
    let (_tmp, db) = open().await;
    alice_chain(&db).await;
    grant(&db, "d1", "alice", "bob", "edit").await;

    assert_ok(&read(&db, "ports", "p1", "bob").await);
    assert_eq!(list_ids(&db, "ports", "bob").await, vec!["p1"]);
    assert_ok(&update(&db, "ports", "p1", "bob").await);
    assert_ok(&create(&db, "ports", json!({"id": "p2", "nodeId": "n1"}), "bob").await);
    assert_ok(&delete(&db, "ports", "p2", "bob").await);
}

#[tokio::test]
async fn a_view_grantee_on_the_top_record_may_read_but_not_change_a_grandchild() {
    let (_tmp, db) = open().await;
    alice_chain(&db).await;
    grant(&db, "d1", "alice", "carol", "view").await;

    assert_ok(&read(&db, "ports", "p1", "carol").await);
    assert_eq!(list_ids(&db, "ports", "carol").await, vec!["p1"]);
    assert_code(&update(&db, "ports", "p1", "carol").await, 403);
    assert_code(&delete(&db, "ports", "p1", "carol").await, 403);
    assert_code(
        &create(&db, "ports", json!({"id": "p2", "nodeId": "n1"}), "carol").await,
        403,
    );
}

#[tokio::test]
async fn a_three_level_chain_is_decided_by_the_top_record() {
    let (_tmp, db) = open().await;
    alice_chain(&db).await;
    assert_ok(&create(&db, "pins", json!({"id": "x1", "portId": "p1"}), "alice").await);
    grant(&db, "d1", "alice", "carol", "view").await;

    assert_code(&read(&db, "pins", "x1", "mallory").await, 403);
    assert_eq!(list_ids(&db, "pins", "mallory").await, Vec::<String>::new());
    assert_code(&update(&db, "pins", "x1", "mallory").await, 403);
    assert_code(&delete(&db, "pins", "x1", "mallory").await, 403);
    assert_code(
        &create(&db, "pins", json!({"id": "x2", "portId": "p1"}), "mallory").await,
        403,
    );

    assert_ok(&read(&db, "pins", "x1", "carol").await);
    assert_eq!(list_ids(&db, "pins", "carol").await, vec!["x1"]);
    assert_code(&update(&db, "pins", "x1", "carol").await, 403);

    assert_ok(&update(&db, "pins", "x1", "alice").await);
    assert_eq!(list_ids(&db, "pins", "alice").await, vec!["x1"]);
}

#[tokio::test]
async fn a_list_returns_only_the_grandchildren_the_sender_can_read() {
    let (_tmp, db) = open().await;
    alice_chain(&db).await;
    assert_ok(&create(&db, "diagrams", json!({"id": "d2"}), "bob").await);
    assert_ok(&create(&db, "nodes", json!({"id": "n2", "diagramId": "d2"}), "bob").await);
    assert_ok(&create(&db, "ports", json!({"id": "p2", "nodeId": "n2"}), "bob").await);
    assert_ok(&create(&db, "ports", json!({"id": "p3", "nodeId": "n2"}), "bob").await);

    assert_eq!(list_ids(&db, "ports", "alice").await, vec!["p1"]);
    assert_eq!(list_ids(&db, "ports", "bob").await, vec!["p2", "p3"]);
    assert_eq!(list_ids(&db, "ports", "root").await, vec!["p1", "p2", "p3"]);
}

#[tokio::test]
async fn a_missing_intermediate_record_answers_as_a_missing_parent() {
    let (_tmp, db) = open().await;
    alice_chain(&db).await;
    seed(&db, "ports", json!({"id": "orphan", "nodeId": "ghost"})).await;
    seed(&db, "nodes", json!({"id": "loose"})).await;
    seed(&db, "ports", json!({"id": "dangling", "nodeId": "loose"})).await;

    assert_code(&read(&db, "ports", "orphan", "alice").await, 404);
    assert_code(&update(&db, "ports", "orphan", "alice").await, 404);
    assert_code(&delete(&db, "ports", "orphan", "alice").await, 404);
    assert_code(
        &create(
            &db,
            "ports",
            json!({"id": "p9", "nodeId": "ghost"}),
            "alice",
        )
        .await,
        404,
    );
    assert_code(&read(&db, "diagrams", "ghost", "alice").await, 404);

    assert_code(&read(&db, "ports", "dangling", "alice").await, 404);
    assert_code(&update(&db, "ports", "dangling", "alice").await, 404);
    assert_code(
        &create(
            &db,
            "ports",
            json!({"id": "p8", "nodeId": "loose"}),
            "alice",
        )
        .await,
        404,
    );
    assert_code(&read(&db, "nodes", "loose", "alice").await, 400);
    for sender in ["alice", "mallory"] {
        match read(&db, "ports", "dangling", sender).await {
            Response::Error { code, message } => {
                assert_eq!(code, 404, "{message}");
                assert!(!message.contains("loose"), "{message}");
            }
            Response::Ok { data } => panic!("expected 404, answered ok: {data}"),
        }
    }

    assert_eq!(list_ids(&db, "ports", "alice").await, vec!["p1"]);
}

#[tokio::test]
async fn a_chain_ending_at_an_unowned_entity_stays_unrestricted() {
    let (_tmp, db) = open().await;
    seed(&db, "boards", json!({"id": "b1"})).await;
    seed(&db, "topics", json!({"id": "t1", "boardId": "b1"})).await;
    seed(&db, "notes", json!({"id": "m1", "topicId": "t1"})).await;

    assert_ok(&read(&db, "notes", "m1", "mallory").await);
    assert_ok(&update(&db, "notes", "m1", "mallory").await);
    assert_eq!(list_ids(&db, "notes", "mallory").await, vec!["m1"]);
}

#[tokio::test]
async fn a_derivation_cycle_is_refused_when_the_config_is_parsed() {
    let refused = OwnershipConfig::parse("diagrams=userId")
        .unwrap()
        .with_derivations("a=x>b,b=y>a");
    assert!(refused.is_err_and(|e| e.contains("cycle")));
    assert!(
        OwnershipConfig::default()
            .with_derivations("folders=parentId>folders")
            .is_err()
    );
}

#[tokio::test]
async fn grandchild_events_reach_the_owner_and_grantees_of_the_top_record() {
    let (_tmp, db) = open().await;
    alice_chain(&db).await;
    grant(&db, "d1", "alice", "bob", "view").await;

    let recipients = db
        .event_recipients(
            &ownership(),
            "ports",
            "p1",
            Some(&json!({"id": "p1", "nodeId": "n1"})),
            Some("alice"),
        )
        .await
        .unwrap();
    assert_eq!(
        recipients,
        Some(vec!["alice".to_string(), "bob".to_string()])
    );
}
