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

async fn db_with_alice_diagram() -> (TempDir, Database) {
    let tmp = TempDir::new().unwrap();
    let db = Database::open_without_background_tasks(tmp.path())
        .await
        .unwrap();
    db.execute(Request::Create {
        entity: "diagrams".into(),
        data: json!({"id": "owned-by-alice", "userId": "alice"}),
    })
    .await;
    (tmp, db)
}

async fn share(db: &Database, id: &str, payload: &Value, sender: Option<&str>) -> Value {
    let op = parse_db_topic(&format!("$DB/diagrams/{id}/share")).unwrap();
    let request = build_request(op, payload.to_string().as_bytes()).unwrap();
    let response = db
        .execute_with_sender(
            request,
            sender,
            None,
            &ownership(),
            &ScopeConfig::default(),
            None,
        )
        .await;
    match response {
        Response::Ok { .. } => json!("ok"),
        Response::Error { code, .. } => json!(code),
    }
}

async fn answers(id: &str, payload: &Value) -> Vec<(Option<&'static str>, Value)> {
    let (tmp, db) = db_with_alice_diagram().await;
    let mut answers = Vec::new();
    for sender in [Some("alice"), Some("bob"), Some("root"), None] {
        answers.push((sender, share(&db, id, payload, sender).await));
    }
    drop(db);
    drop(tmp);
    answers
}

#[tokio::test]
async fn share_of_a_missing_record_with_an_empty_grantee_answers_404_for_every_sender() {
    let payload = json!({"grantee": "", "permission": "view"});
    assert_eq!(
        answers("never-created", &payload).await,
        [
            (Some("alice"), json!(404)),
            (Some("bob"), json!(404)),
            (Some("root"), json!(404)),
            (None, json!(404)),
        ]
    );
}

#[tokio::test]
async fn share_of_a_missing_record_with_an_invalid_permission_answers_404_for_every_sender() {
    let payload = json!({"grantee": "carol", "permission": "own"});
    assert_eq!(
        answers("never-created", &payload).await,
        [
            (Some("alice"), json!(404)),
            (Some("bob"), json!(404)),
            (Some("root"), json!(404)),
            (None, json!(404)),
        ]
    );
}

#[tokio::test]
async fn share_of_an_existing_record_with_an_empty_grantee_still_answers_400_after_the_owner_check()
{
    let payload = json!({"grantee": "", "permission": "view"});
    assert_eq!(
        answers("owned-by-alice", &payload).await,
        [
            (Some("alice"), json!(400)),
            (Some("bob"), json!(403)),
            (Some("root"), json!(400)),
            (None, json!(400)),
        ]
    );
}
