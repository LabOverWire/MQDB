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
        .with_admin_users(HashSet::from(["root".to_string()]))
}

async fn fresh() -> (TempDir, Database) {
    let tmp = TempDir::new().unwrap();
    let db = Database::open_without_background_tasks(tmp.path())
        .await
        .unwrap();
    db.add_relationship("diagrams".into(), "parent".into(), "diagrams".into())
        .await;
    (tmp, db)
}

async fn req(db: &Database, topic: &str, payload: Value, sender: &str) -> Response {
    let op = parse_db_topic(topic).unwrap();
    let request = build_request(op, payload.to_string().as_bytes()).unwrap();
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

async fn reads(db: &Database, id: &str, reader: &str) -> bool {
    matches!(
        req(db, &format!("$DB/diagrams/{id}"), json!({}), reader).await,
        Response::Ok { .. }
    )
}

async fn seed(db: &Database, record: Value) {
    db.execute(Request::Create {
        entity: "diagrams".into(),
        data: record,
    })
    .await;
}

async fn legacy_grant(db: &Database, resource: &str, grantee: &str, granted_by: &str) {
    db.create(
        "_shares".to_string(),
        json!({
            "resource_entity": "diagrams",
            "resource_id": resource,
            "grantee": grantee,
            "grantee_key": grantee,
            "grantee_email": Value::Null,
            "permission": "edit",
            "granted_by": granted_by,
        }),
        None,
        None,
        None,
        &ScopeConfig::default(),
    )
    .await
    .unwrap();
}

async fn cascade_unshare(db: &Database, id: &str, grantee: &str, sharer: &str) {
    let response = req(
        db,
        &format!("$DB/diagrams/{id}/unshare"),
        json!({"grantee": grantee, "cascade": true}),
        sharer,
    )
    .await;
    assert!(
        matches!(response, Response::Ok { .. }),
        "unshare refused: {response:?}"
    );
}

#[tokio::test]
async fn cascade_unshare_clears_the_sharers_legacy_grant_on_another_owners_record() {
    let (_tmp, db) = fresh().await;
    seed(
        &db,
        json!({"id": "bob-d", "userId": "bob", "title": "bob-secret"}),
    )
    .await;
    seed(
        &db,
        json!({"id": "alice-d", "userId": "alice", "parent_id": "bob-d"}),
    )
    .await;
    legacy_grant(&db, "alice-d", "carol", "alice").await;
    legacy_grant(&db, "bob-d", "carol", "alice").await;
    assert!(reads(&db, "bob-d", "carol").await);

    cascade_unshare(&db, "alice-d", "carol", "alice").await;

    assert!(!reads(&db, "alice-d", "carol").await);
    assert!(!reads(&db, "bob-d", "carol").await);
}

#[tokio::test]
async fn cascade_unshare_keeps_the_owners_own_grant_on_their_record() {
    let (_tmp, db) = fresh().await;
    seed(&db, json!({"id": "bob-d", "userId": "bob"})).await;
    seed(
        &db,
        json!({"id": "alice-d", "userId": "alice", "parent_id": "bob-d"}),
    )
    .await;
    legacy_grant(&db, "alice-d", "carol", "alice").await;
    legacy_grant(&db, "bob-d", "carol", "bob").await;

    cascade_unshare(&db, "alice-d", "carol", "alice").await;

    assert!(!reads(&db, "alice-d", "carol").await);
    assert!(reads(&db, "bob-d", "carol").await);
}

#[tokio::test]
async fn cascade_unshare_reaches_legacy_grants_past_another_owners_record() {
    let (_tmp, db) = fresh().await;
    seed(&db, json!({"id": "dave-d", "userId": "dave"})).await;
    seed(
        &db,
        json!({"id": "bob-d", "userId": "bob", "parent_id": "dave-d"}),
    )
    .await;
    seed(
        &db,
        json!({"id": "alice-d", "userId": "alice", "parent_id": "bob-d"}),
    )
    .await;
    legacy_grant(&db, "alice-d", "carol", "alice").await;
    legacy_grant(&db, "bob-d", "carol", "alice").await;
    legacy_grant(&db, "dave-d", "carol", "alice").await;

    cascade_unshare(&db, "alice-d", "carol", "alice").await;

    assert!(!reads(&db, "bob-d", "carol").await);
    assert!(!reads(&db, "dave-d", "carol").await);
}

async fn cascade_share(db: &Database, id: &str, grantee: &str, permission: &str, sharer: &str) {
    let response = req(
        db,
        &format!("$DB/diagrams/{id}/share"),
        json!({"grantee": grantee, "permission": permission, "cascade": true}),
        sharer,
    )
    .await;
    assert!(
        matches!(response, Response::Ok { .. }),
        "share refused: {response:?}"
    );
}

#[tokio::test]
async fn an_owners_cascade_share_survives_the_other_sharers_unshare_at_its_own_level() {
    let (_tmp, db) = fresh().await;
    seed(&db, json!({"id": "bob-d", "userId": "bob"})).await;
    seed(
        &db,
        json!({"id": "bob-root", "userId": "bob", "parent_id": "bob-d"}),
    )
    .await;
    seed(
        &db,
        json!({"id": "alice-d", "userId": "alice", "parent_id": "bob-d"}),
    )
    .await;
    legacy_grant(&db, "alice-d", "carol", "alice").await;
    legacy_grant(&db, "bob-d", "carol", "alice").await;

    cascade_share(&db, "bob-root", "carol", "view", "bob").await;
    cascade_unshare(&db, "alice-d", "carol", "alice").await;

    assert!(reads(&db, "bob-d", "carol").await);
    let update = req(
        &db,
        "$DB/diagrams/bob-d/update",
        json!({"title": "edited"}),
        "carol",
    )
    .await;
    assert!(
        matches!(update, Response::Error { .. }),
        "bob shared view, yet carol kept the legacy edit: {update:?}"
    );
}

#[tokio::test]
async fn cascade_unshare_leaves_the_sharers_own_record_past_another_owners_record_alone() {
    let (_tmp, db) = fresh().await;
    seed(&db, json!({"id": "alice-d2", "userId": "alice"})).await;
    seed(
        &db,
        json!({"id": "bob-d", "userId": "bob", "parent_id": "alice-d2"}),
    )
    .await;
    seed(
        &db,
        json!({"id": "alice-d", "userId": "alice", "parent_id": "bob-d"}),
    )
    .await;
    legacy_grant(&db, "alice-d2", "carol", "dave").await;
    cascade_share(&db, "alice-d", "carol", "view", "alice").await;
    assert!(reads(&db, "alice-d2", "carol").await);

    cascade_unshare(&db, "alice-d", "carol", "alice").await;

    assert!(!reads(&db, "alice-d", "carol").await);
    assert!(reads(&db, "alice-d2", "carol").await);
}

#[tokio::test]
async fn another_owner_cannot_point_the_sharers_unshare_at_an_unrelated_record() {
    let (_tmp, db) = fresh().await;
    seed(&db, json!({"id": "alice-secret", "userId": "alice"})).await;
    seed(&db, json!({"id": "bob-d", "userId": "bob"})).await;
    seed(
        &db,
        json!({"id": "alice-root", "userId": "alice", "parent_id": "bob-d"}),
    )
    .await;
    let direct = req(
        &db,
        "$DB/diagrams/alice-secret/share",
        json!({"grantee": "carol", "permission": "view", "cascade": false}),
        "alice",
    )
    .await;
    assert!(matches!(direct, Response::Ok { .. }), "{direct:?}");
    cascade_share(&db, "alice-root", "carol", "view", "alice").await;
    let repoint = req(
        &db,
        "$DB/diagrams/bob-d/update",
        json!({"parent_id": "alice-secret"}),
        "bob",
    )
    .await;
    assert!(matches!(repoint, Response::Ok { .. }), "{repoint:?}");

    cascade_unshare(&db, "alice-root", "carol", "alice").await;

    assert!(!reads(&db, "alice-root", "carol").await);
    assert!(reads(&db, "alice-secret", "carol").await);
}

#[tokio::test]
async fn cascade_unshare_reaches_every_record_the_share_reached_past_a_wide_foreign_tree() {
    let (_tmp, db) = fresh().await;
    db.add_relationship("diagrams".into(), "next".into(), "diagrams".into())
        .await;
    let bob_records = 600;
    for i in 1..=bob_records {
        let mut record = json!({"id": format!("b{i}"), "userId": "bob"});
        if 2 * i <= bob_records {
            record["next_id"] = json!(format!("b{}", 2 * i));
        }
        if 2 * i < bob_records {
            record["parent_id"] = json!(format!("b{}", 2 * i + 1));
        }
        seed(&db, record).await;
    }
    let chain = 30;
    for i in 0..chain {
        let mut record = json!({"id": format!("a{i}"), "userId": "alice"});
        if i + 1 < chain {
            record["next_id"] = json!(format!("a{}", i + 1));
        }
        if i == 0 {
            record["parent_id"] = json!("b1");
        }
        seed(&db, record).await;
    }
    cascade_share(&db, "a0", "carol", "view", "alice").await;
    assert!(reads(&db, &format!("a{}", chain - 1), "carol").await);

    cascade_unshare(&db, "a0", "carol", "alice").await;

    let mut still_readable = Vec::new();
    for i in 0..chain {
        if reads(&db, &format!("a{i}"), "carol").await {
            still_readable.push(format!("a{i}"));
        }
    }
    assert!(
        still_readable.is_empty(),
        "carol still reads {still_readable:?}"
    );
}

#[tokio::test]
async fn cascade_unshare_clears_the_sharers_grant_on_a_missing_record_past_another_owners_record() {
    let (_tmp, db) = fresh().await;
    seed(
        &db,
        json!({"id": "bob-d", "userId": "bob", "parent_id": "gone-d"}),
    )
    .await;
    seed(
        &db,
        json!({"id": "alice-d", "userId": "alice", "parent_id": "bob-d"}),
    )
    .await;
    legacy_grant(&db, "alice-d", "carol", "alice").await;
    legacy_grant(&db, "gone-d", "carol", "alice").await;

    cascade_unshare(&db, "alice-d", "carol", "alice").await;

    let left: Vec<Value> = db
        .list("_shares".into(), vec![], vec![], None, vec![], None)
        .await
        .unwrap()
        .into_iter()
        .filter(|grant| grant["resource_id"] == "gone-d")
        .collect();
    assert!(left.is_empty(), "grant on gone-d left behind: {left:?}");
}

#[tokio::test]
async fn shared_lists_a_record_once_when_two_sharers_granted_it() {
    let (_tmp, db) = fresh().await;
    seed(&db, json!({"id": "kid", "userId": "alice"})).await;
    seed(
        &db,
        json!({"id": "top", "userId": "alice", "parent_id": "kid"}),
    )
    .await;
    legacy_grant(&db, "kid", "carol", "alice").await;
    cascade_share(&db, "top", "carol", "view", "root").await;

    let shared = req(&db, "$DB/diagrams/shared", json!({}), "carol").await;
    let Response::Ok { data } = shared else {
        panic!("shared refused: {shared:?}");
    };
    let kid_listed = data
        .as_array()
        .unwrap()
        .iter()
        .filter(|record| record["id"] == "kid")
        .count();
    assert_eq!(kid_listed, 1, "shared: {data}");
}
