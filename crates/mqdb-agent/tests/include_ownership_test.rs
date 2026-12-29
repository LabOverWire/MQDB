// Copyright 2025-2026 LabOverWire. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

use mqdb_agent::Database;
use mqdb_core::protocol::{build_request, parse_db_topic};
use mqdb_core::types::{OwnershipConfig, SHARES_ENTITY, ScopeConfig};
use mqdb_core::{Request, Response};
use serde_json::{Value, json};
use std::collections::HashSet;
use tempfile::TempDir;

fn ownership() -> OwnershipConfig {
    OwnershipConfig::parse("projects=ownerId")
        .unwrap()
        .with_derivations("milestones=projectId>projects")
        .unwrap()
        .with_admin_users(HashSet::from(["root".to_string()]))
}

async fn open(dir: &TempDir) -> Database {
    let db = Database::open_without_background_tasks(dir.path())
        .await
        .unwrap();
    db.add_relationship("tasks".into(), "project".into(), "projects".into())
        .await;
    db.add_relationship("tasks".into(), "milestone".into(), "milestones".into())
        .await;
    db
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

async fn seed_world(db: &Database) {
    seed(db, "projects", json!({"id": "alices", "ownerId": "alice"})).await;
    seed(db, "projects", json!({"id": "bobs", "ownerId": "bob"})).await;
    seed(
        db,
        "milestones",
        json!({"id": "alice-m", "projectId": "alices"}),
    )
    .await;
    seed(
        db,
        "milestones",
        json!({"id": "bob-m", "projectId": "bobs"}),
    )
    .await;
    seed(
        db,
        "tasks",
        json!({"id": "t-alice", "project_id": "alices", "milestone_id": "alice-m"}),
    )
    .await;
    seed(
        db,
        "tasks",
        json!({"id": "t-bob", "project_id": "bobs", "milestone_id": "bob-m"}),
    )
    .await;
    seed(
        db,
        "tasks",
        json!({"id": "t-missing", "project_id": "gone", "milestone_id": "gone-m"}),
    )
    .await;
}

fn includes() -> Vec<String> {
    vec!["project".into(), "milestone".into(), "grant".into()]
}

async fn read_as(db: &Database, sender: Option<&str>, id: &str) -> Value {
    let answer = db
        .execute_with_sender(
            Request::Read {
                entity: "tasks".into(),
                id: id.into(),
                includes: includes(),
                projection: None,
            },
            sender,
            None,
            &ownership(),
            &ScopeConfig::default(),
            None,
        )
        .await;
    let Response::Ok { data } = answer else {
        panic!("read refused: {answer:?}");
    };
    data
}

async fn list_as(db: &Database, sender: Option<&str>) -> Vec<Value> {
    let answer = db
        .execute_with_sender(
            Request::List {
                entity: "tasks".into(),
                filters: vec![],
                sort: vec![],
                pagination: None,
                includes: includes(),
                projection: None,
            },
            sender,
            None,
            &ownership(),
            &ScopeConfig::default(),
            None,
        )
        .await;
    let Response::Ok { data } = answer else {
        panic!("list refused: {answer:?}");
    };
    data.as_array().unwrap().clone()
}

async fn share_project(db: &Database, id: &str, grantor: &str, grantee: &str) {
    let op = parse_db_topic(&format!("$DB/projects/{id}/share")).unwrap();
    let payload = json!({"grantee": grantee, "permission": "view"});
    let request = build_request(op, &serde_json::to_vec(&payload).unwrap()).unwrap();
    let answer = db
        .execute_with_sender(
            request,
            Some(grantor),
            None,
            &ownership(),
            &ScopeConfig::default(),
            None,
        )
        .await;
    assert!(matches!(answer, Response::Ok { .. }), "{answer:?}");
}

fn related_ids(task: &Value) -> (Option<&str>, Option<&str>) {
    (
        task.get("project").map(|p| p["id"].as_str().unwrap()),
        task.get("milestone").map(|m| m["id"].as_str().unwrap()),
    )
}

fn by_id<'a>(rows: &'a [Value], id: &str) -> &'a Value {
    rows.iter().find(|row| row["id"] == id).unwrap()
}

#[tokio::test]
async fn read_includes_related_records_the_caller_owns() {
    let dir = TempDir::new().unwrap();
    let db = open(&dir).await;
    seed_world(&db).await;

    let task = read_as(&db, Some("alice"), "t-alice").await;
    assert_eq!(related_ids(&task), (Some("alices"), Some("alice-m")));
}

#[tokio::test]
async fn read_leaves_out_related_records_the_caller_cannot_read() {
    let dir = TempDir::new().unwrap();
    let db = open(&dir).await;
    seed_world(&db).await;

    let task = read_as(&db, Some("bob"), "t-alice").await;
    assert_eq!(related_ids(&task), (None, None));
    assert_eq!(task["project_id"], "alices");
    assert_eq!(task["milestone_id"], "alice-m");

    let stranger = read_as(&db, Some("mallory"), "t-bob").await;
    assert_eq!(related_ids(&stranger), (None, None));
}

#[tokio::test]
async fn hidden_related_record_looks_like_a_missing_one() {
    let dir = TempDir::new().unwrap();
    let db = open(&dir).await;
    seed_world(&db).await;

    let hidden = read_as(&db, Some("bob"), "t-alice").await;
    let missing = read_as(&db, Some("bob"), "t-missing").await;
    let keys = |task: &Value| -> Vec<String> {
        let mut keys: Vec<String> = task.as_object().unwrap().keys().cloned().collect();
        keys.sort();
        keys
    };
    assert_eq!(keys(&hidden), keys(&missing));
}

#[tokio::test]
async fn read_includes_related_records_shared_with_the_caller() {
    let dir = TempDir::new().unwrap();
    let db = open(&dir).await;
    seed_world(&db).await;

    share_project(&db, "alices", "alice", "bob").await;
    let task = read_as(&db, Some("bob"), "t-alice").await;
    assert_eq!(related_ids(&task), (Some("alices"), Some("alice-m")));
}

#[tokio::test]
async fn list_includes_only_related_records_the_caller_may_read() {
    let dir = TempDir::new().unwrap();
    let db = open(&dir).await;
    seed_world(&db).await;

    let rows = list_as(&db, Some("bob")).await;
    assert_eq!(rows.len(), 3);
    assert_eq!(
        related_ids(by_id(&rows, "t-bob")),
        (Some("bobs"), Some("bob-m"))
    );
    assert_eq!(related_ids(by_id(&rows, "t-alice")), (None, None));
    assert_eq!(related_ids(by_id(&rows, "t-missing")), (None, None));

    share_project(&db, "alices", "alice", "bob").await;
    let rows = list_as(&db, Some("bob")).await;
    assert_eq!(
        related_ids(by_id(&rows, "t-alice")),
        (Some("alices"), Some("alice-m"))
    );
}

#[tokio::test]
async fn admins_and_callers_without_a_sender_see_every_related_record() {
    let dir = TempDir::new().unwrap();
    let db = open(&dir).await;
    seed_world(&db).await;

    for sender in [Some("root"), None] {
        let task = read_as(&db, sender, "t-alice").await;
        assert_eq!(related_ids(&task), (Some("alices"), Some("alice-m")));
        let rows = list_as(&db, sender).await;
        assert_eq!(
            related_ids(by_id(&rows, "t-alice")),
            (Some("alices"), Some("alice-m"))
        );
        assert_eq!(
            related_ids(by_id(&rows, "t-bob")),
            (Some("bobs"), Some("bob-m"))
        );
    }
}

async fn read_grant_include(db: &Database, sender: Option<&str>) -> Value {
    let answer = db
        .execute_with_sender(
            Request::Read {
                entity: "tasks".into(),
                id: "t-grant".into(),
                includes: vec!["grant".into()],
                projection: None,
            },
            sender,
            None,
            &ownership(),
            &ScopeConfig::default(),
            None,
        )
        .await;
    let Response::Ok { data } = answer else {
        panic!("read refused: {answer:?}");
    };
    data
}

#[tokio::test]
async fn includes_follow_the_entity_refusals_of_a_direct_read() {
    let dir = TempDir::new().unwrap();
    let db = open(&dir).await;
    seed_world(&db).await;
    db.add_relationship("tasks".into(), "grant".into(), SHARES_ENTITY.into())
        .await;
    share_project(&db, "alices", "alice", "bob").await;
    let grants = db
        .list(SHARES_ENTITY.into(), vec![], vec![], None, vec![], None)
        .await
        .unwrap();
    let grant_id = grants[0]["id"].as_str().unwrap().to_string();
    seed(&db, "tasks", json!({"id": "t-grant", "grant_id": grant_id})).await;

    for sender in [
        Some("alice"),
        Some("bob"),
        Some("mallory"),
        Some("root"),
        None,
    ] {
        let direct = db
            .execute_with_sender(
                Request::Read {
                    entity: SHARES_ENTITY.into(),
                    id: grant_id.clone(),
                    includes: vec![],
                    projection: None,
                },
                sender,
                None,
                &ownership(),
                &ScopeConfig::default(),
                None,
            )
            .await;
        assert!(matches!(direct, Response::Error { .. }), "{direct:?}");

        let task = read_grant_include(&db, sender).await;
        assert!(task.get("grant").is_none(), "{sender:?}: {task}");
        assert_eq!(task["grant_id"], grant_id.as_str());

        let rows = list_as(&db, sender).await;
        assert!(by_id(&rows, "t-grant").get("grant").is_none(), "{sender:?}");
    }

    let unchecked = db
        .read("tasks".into(), "t-grant".into(), vec!["grant".into()], None)
        .await
        .unwrap();
    assert_eq!(unchecked["grant"]["id"], grant_id.as_str());
}
