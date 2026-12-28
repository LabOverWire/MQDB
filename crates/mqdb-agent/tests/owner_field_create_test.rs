// Copyright 2025-2026 LabOverWire. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

use mqdb_agent::Database;
use mqdb_core::protocol::{build_request, parse_db_topic};
use mqdb_core::transport::VaultConstraintData;
use mqdb_core::types::{OwnershipConfig, ScopeConfig};
use mqdb_core::{Request, Response};
use serde_json::{Value, json};
use std::collections::HashSet;
use tempfile::TempDir;

const REFUSAL: &str = "the ownership field 'userId' must match the sender";
const NOT_AN_OBJECT: &str = "validation error: create payload must be a JSON object";

fn ownership() -> OwnershipConfig {
    OwnershipConfig::parse("docs=userId")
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

async fn publish(db: &Database, topic: &str, payload: &Value, sender: &str) -> Response {
    publish_raw(db, topic, &serde_json::to_vec(payload).unwrap(), sender).await
}

async fn publish_raw(db: &Database, topic: &str, payload: &[u8], sender: &str) -> Response {
    let op = parse_db_topic(topic).unwrap();
    let request = build_request(op, payload).unwrap();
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

async fn create(db: &Database, entity: &str, payload: &Value, sender: &str) -> Response {
    publish(db, &format!("$DB/{entity}/create"), payload, sender).await
}

async fn stored(db: &Database, id: &str) -> Option<Value> {
    db.read("docs".into(), id.into(), vec![], None).await.ok()
}

fn ok_data(answer: Response) -> Value {
    match answer {
        Response::Ok { data } => data,
        Response::Error { code, message } => panic!("create refused with {code}: {message}"),
    }
}

#[tokio::test]
async fn a_create_without_the_owner_field_gets_the_sender() {
    let (_tmp, db) = open().await;

    let data = ok_data(create(&db, "docs", &json!({"id": "d1", "title": "mine"}), "alice").await);
    assert_eq!(data["userId"], "alice");
    assert_eq!(stored(&db, "d1").await.unwrap()["userId"], "alice");

    let read = publish(&db, "$DB/docs/d1", &json!({}), "alice").await;
    assert_eq!(ok_data(read)["title"], "mine");
    let listed = ok_data(publish(&db, "$DB/docs/list", &json!({}), "alice").await);
    assert_eq!(listed.as_array().unwrap().len(), 1);
}

#[tokio::test]
async fn a_create_with_another_owner_is_refused_and_nothing_is_stored() {
    let (_tmp, db) = open().await;
    let mut events = db.event_receiver();

    for (index, owner) in [
        json!("bob"),
        json!("00000000-0000-0000-0000-000000000000"),
        json!("ALICE"),
        json!(""),
        Value::Null,
        json!(7),
        json!(["alice"]),
    ]
    .into_iter()
    .enumerate()
    {
        let id = format!("d{index}");
        let answer = create(
            &db,
            "docs",
            &json!({"id": id, "userId": owner, "title": "spoof"}),
            "alice",
        )
        .await;
        match answer {
            Response::Error { code, message } => {
                assert_eq!(code, 403, "{owner}");
                assert_eq!(message, REFUSAL, "{owner}");
            }
            Response::Ok { data } => panic!("create with owner {owner} answered ok: {data}"),
        }
        assert!(stored(&db, &id).await.is_none(), "{owner}");
    }

    assert!(
        events.try_recv().is_err(),
        "a refused create emitted an event"
    );
    let listed = ok_data(publish(&db, "$DB/docs/list", &json!({}), "bob").await);
    assert_eq!(listed, json!([]));
}

#[tokio::test]
async fn a_create_with_the_sender_as_owner_is_accepted() {
    let (_tmp, db) = open().await;

    let data = ok_data(
        create(
            &db,
            "docs",
            &json!({"id": "d1", "userId": "alice", "title": "mine"}),
            "alice",
        )
        .await,
    );
    assert_eq!(data["userId"], "alice");
    assert_eq!(stored(&db, "d1").await.unwrap()["title"], "mine");
}

#[tokio::test]
async fn an_admin_keeps_setting_any_owner_or_none() {
    let (_tmp, db) = open().await;

    let for_bob = ok_data(create(&db, "docs", &json!({"id": "d1", "userId": "bob"}), "root").await);
    assert_eq!(for_bob["userId"], "bob");
    let ownerless = ok_data(create(&db, "docs", &json!({"id": "d2"}), "root").await);
    assert!(ownerless.get("userId").is_none(), "{ownerless}");
    assert!(stored(&db, "d2").await.unwrap().get("userId").is_none());
}

#[tokio::test]
async fn an_entity_without_ownership_is_unchanged() {
    let (_tmp, db) = open().await;

    let data = ok_data(create(&db, "notes", &json!({"id": "n1", "userId": "bob"}), "alice").await);
    assert_eq!(data["userId"], "bob");
    let data = ok_data(create(&db, "notes", &json!({"id": "n2"}), "alice").await);
    assert!(data.get("userId").is_none(), "{data}");
}

#[tokio::test]
async fn the_sender_also_reaches_the_vault_constraint_data() {
    let (_tmp, db) = open().await;
    db.add_not_null("docs".into(), "userId".into())
        .await
        .unwrap();

    let answer = db
        .execute_with_sender(
            Request::Create {
                entity: "docs".into(),
                data: json!({"id": "d1", "title": "ciphertext"}),
            },
            Some("alice"),
            None,
            &ownership(),
            &ScopeConfig::default(),
            Some(VaultConstraintData::Create(
                json!({"id": "d1", "title": "plain"}),
            )),
        )
        .await;
    assert_eq!(ok_data(answer)["userId"], "alice");
    assert_eq!(stored(&db, "d1").await.unwrap()["userId"], "alice");
}

#[tokio::test]
async fn a_create_payload_that_is_not_an_object_is_refused() {
    let (_tmp, db) = open().await;
    let mut events = db.event_receiver();

    for payload in [&b"[1,2]"[..], b"\"text\"", b"5", b"", b"null"] {
        let shown = String::from_utf8_lossy(payload);
        match publish_raw(&db, "$DB/docs/create", payload, "alice").await {
            Response::Error { code, message } => {
                assert_eq!(code, 400, "{shown}: {message}");
                assert_eq!(message, NOT_AN_OBJECT, "{shown}");
            }
            Response::Ok { data } => panic!("create of {shown} answered ok: {data}"),
        }
    }

    assert!(
        events.try_recv().is_err(),
        "a refused create emitted an event"
    );
    let listed = ok_data(publish(&db, "$DB/docs/list", &json!({}), "root").await);
    assert_eq!(listed, json!([]));
}
