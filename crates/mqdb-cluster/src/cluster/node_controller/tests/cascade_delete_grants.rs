// Copyright 2025-2026 LabOverWire. All rights reserved.
// SPDX-License-Identifier: AGPL-3.0-only

use super::*;
use crate::cluster::db::{ClusterConstraint, OnDeleteAction, data_partition};
use crate::cluster::db_handler::{DbPublishResult, DbRequestHandler, MqttRequestContext};
use crate::cluster::protocol::{JsonDbOp, JsonDbRequest};
use crate::cluster::{CascadePendingEntry, CascadeRemoteOp};
use mqdb_core::types::{OwnershipConfig, SHARES_ENTITY};
use serde_json::{Value, json};
use std::collections::HashMap;

fn node(id: u16) -> NodeId {
    NodeId::validated(id).unwrap()
}

fn ownership() -> Arc<OwnershipConfig> {
    Arc::new(OwnershipConfig::new(HashMap::from([
        ("docs".to_string(), "userId".to_string()),
        ("notes".to_string(), "userId".to_string()),
    ])))
}

async fn primary_with_cascades() -> NodeController<MockTransport> {
    let mut ctrl = create_test_controller(node(1), MockTransport::new(node(1)));
    make_all_primary(&mut ctrl, node(1));
    ctrl.set_ownership(ownership());
    for (entity, name, field) in [
        ("docs", "docs_parent_fk", "parent_id"),
        ("notes", "notes_doc_fk", "doc_id"),
    ] {
        let fk = ClusterConstraint::foreign_key(
            entity,
            name,
            field,
            "docs",
            "id",
            OnDeleteAction::Cascade,
        )
        .unwrap();
        ctrl.constraint_add(&fk).await.unwrap();
    }
    ctrl
}

async fn local(
    ctrl: &mut NodeController<MockTransport>,
    topic: &str,
    payload: &Value,
    sender: &str,
) -> Value {
    let result = DbRequestHandler::new(node(1))
        .with_ownership(ownership())
        .handle_publish(
            ctrl,
            topic,
            &serde_json::to_vec(payload).unwrap(),
            &MqttRequestContext {
                response_topic: Some("resp/local"),
                correlation_data: None,
                sender: Some(sender),
                client_id: None,
            },
        )
        .await;
    let DbPublishResult::Response(response) = result else {
        panic!("{topic} was not answered on the primary");
    };
    serde_json::from_slice(&response.payload).unwrap()
}

fn answer(response: &Value) -> Value {
    if response["status"] == "ok" {
        json!("ok")
    } else {
        response["code"].clone()
    }
}

async fn create(ctrl: &mut NodeController<MockTransport>, entity: &str, id: &str, extra: Value) {
    let mut record = json!({"id": id, "title": id});
    if let (Some(fields), Some(more)) = (record.as_object_mut(), extra.as_object()) {
        fields.extend(more.clone());
    }
    let created = local(ctrl, &format!("$DB/{entity}/create"), &record, "alice").await;
    assert_eq!(
        answer(&created),
        json!("ok"),
        "create {entity}/{id}: {created}"
    );
}

async fn share_with_bob(ctrl: &mut NodeController<MockTransport>, entity: &str, id: &str) {
    let shared = local(
        ctrl,
        &format!("$DB/{entity}/{id}/share"),
        &json!({"grantee": "bob", "permission": "view", "cascade": false}),
        "alice",
    )
    .await;
    assert_eq!(
        answer(&shared),
        json!("ok"),
        "share {entity}/{id}: {shared}"
    );
    let read = local(ctrl, &format!("$DB/{entity}/{id}"), &json!({}), "bob").await;
    assert_eq!(answer(&read), json!("ok"), "bob reads shared {entity}/{id}");
}

fn grants_on(ctrl: &NodeController<MockTransport>, entity: &str, id: &str) -> usize {
    ctrl.db_list(SHARES_ENTITY)
        .into_iter()
        .filter(|record| {
            serde_json::from_slice::<Value>(&record.data)
                .is_ok_and(|grant| grant["resource_entity"] == entity && grant["resource_id"] == id)
        })
        .count()
}

async fn after_recreate(
    ctrl: &mut NodeController<MockTransport>,
    entity: &str,
    id: &str,
) -> (usize, Value) {
    let gone = local(ctrl, &format!("$DB/{entity}/{id}"), &json!({}), "alice").await;
    assert_eq!(answer(&gone), json!(404), "{entity}/{id} removed: {gone}");
    create(ctrl, entity, id, json!({})).await;
    let read = local(ctrl, &format!("$DB/{entity}/{id}"), &json!({}), "bob").await;
    (grants_on(ctrl, entity, id), answer(&read))
}

#[tokio::test]
async fn records_removed_by_a_local_cascade_lose_their_grants() {
    let mut ctrl = primary_with_cascades().await;
    create(&mut ctrl, "docs", "root", json!({})).await;
    create(&mut ctrl, "docs", "child", json!({"parent_id": "root"})).await;
    create(&mut ctrl, "notes", "note", json!({"doc_id": "root"})).await;
    share_with_bob(&mut ctrl, "docs", "child").await;
    share_with_bob(&mut ctrl, "notes", "note").await;

    let deleted = local(&mut ctrl, "$DB/docs/root/delete", &json!({}), "alice").await;
    assert_eq!(answer(&deleted), json!("ok"), "{deleted}");

    let outcomes = [
        ("child", after_recreate(&mut ctrl, "docs", "child").await),
        ("note", after_recreate(&mut ctrl, "notes", "note").await),
    ];
    assert_eq!(
        outcomes,
        [("child", (0, json!(403))), ("note", (0, json!(403)))]
    );
}

#[tokio::test]
async fn a_replayed_cascade_delete_removes_the_grants() {
    let mut ctrl = primary_with_cascades().await;
    create(&mut ctrl, "notes", "note", json!({})).await;
    share_with_bob(&mut ctrl, "notes", "note").await;

    ctrl.replay_cascade_entries(&[CascadePendingEntry {
        operation_id: "op-1".to_string(),
        operations: vec![CascadeRemoteOp::Delete {
            entity: "notes".to_string(),
            id: "note".to_string(),
            sender: Some("alice".to_string()),
        }],
    }])
    .await;

    assert_eq!(
        after_recreate(&mut ctrl, "notes", "note").await,
        (0, json!(403))
    );
}

#[tokio::test]
async fn a_cascade_delete_forwarded_to_the_childs_primary_removes_the_grants() {
    let mut ctrl = primary_with_cascades().await;
    create(&mut ctrl, "notes", "note", json!({})).await;
    share_with_bob(&mut ctrl, "notes", "note").await;

    let request = JsonDbRequest {
        request_id: 7,
        op: JsonDbOp::Delete,
        entity: "notes".to_string(),
        id: Some("note".to_string()),
        payload: Vec::new(),
        response_topic: "_mqdb/cascade_ack/2/7".to_string(),
        correlation_data: None,
        sender: Some("alice".to_string()),
        client_id: None,
        requested_owner: None,
    };
    ctrl.handle_json_db_request(node(2), data_partition("notes", "note"), &request)
        .await;

    assert_eq!(
        after_recreate(&mut ctrl, "notes", "note").await,
        (0, json!(403))
    );
}
