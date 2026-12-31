// Copyright 2025-2026 LabOverWire. All rights reserved.
// SPDX-License-Identifier: AGPL-3.0-only

use super::*;
use crate::cluster::db::OnDeleteAction;
use crate::cluster::db_handler::{DbPublishResult, DbRequestHandler, MqttRequestContext};
use crate::cluster::node_controller::fk::FkReverseLookupResult;
use serde_json::{Value, json};

const LEGACY_FIELD_MAP: &[u8] = br#"{"title":{"type":"string"},"author_id":{"type":"string"}}"#;

fn node(id: u16) -> NodeId {
    NodeId::validated(id).unwrap()
}

async fn docs_with_stored_schema(stored: &[u8]) -> NodeController<MockTransport> {
    let mut ctrl = create_test_controller(node(1), MockTransport::new(node(1)));
    make_all_primary(&mut ctrl, node(1));
    let existing = serde_json::to_vec(&json!({"title": "a"})).unwrap();
    ctrl.db_create("docs", "d1", &existing, 1000).await.unwrap();
    ctrl.schema_register("docs", stored).await.unwrap();
    ctrl
}

async fn reply(ctrl: &mut NodeController<MockTransport>, topic: &str, payload: &Value) -> Value {
    let result = DbRequestHandler::new(node(1))
        .handle_publish(
            ctrl,
            topic,
            &serde_json::to_vec(payload).unwrap(),
            &MqttRequestContext {
                response_topic: Some("resp/schema"),
                correlation_data: None,
                sender: None,
                client_id: None,
            },
        )
        .await;
    let DbPublishResult::Response(response) = result else {
        panic!("{topic} was not answered");
    };
    serde_json::from_slice(&response.payload).unwrap()
}

fn stored_title(ctrl: &NodeController<MockTransport>, id: &str) -> Option<Value> {
    let record = ctrl.db_get("docs", id)?;
    let data: Value = serde_json::from_slice(&record.data).unwrap();
    Some(data["title"].clone())
}

fn set_null_reply() -> FkReverseLookupResult {
    FkReverseLookupResult {
        constraint_name: "docs_author_fk".to_string(),
        source_entity: "docs".to_string(),
        source_field: "author_id".to_string(),
        on_delete: OnDeleteAction::SetNull,
        referencing_ids: vec!["d1".to_string()],
        cross_owned_ids: Vec::new(),
        target_id: "u1".to_string(),
    }
}

#[tokio::test]
async fn a_legacy_field_map_schema_is_enforced_on_create_and_update() {
    let mut ctrl = docs_with_stored_schema(LEGACY_FIELD_MAP).await;

    let create = reply(
        &mut ctrl,
        "$DB/docs/create",
        &json!({"id": "c1", "title": 42}),
    )
    .await;
    let update = reply(&mut ctrl, "$DB/docs/d1/update", &json!({"title": 42})).await;

    assert_eq!(
        (
            create["code"].clone(),
            create["message"].clone(),
            stored_title(&ctrl, "c1"),
            update["code"].clone(),
            stored_title(&ctrl, "d1"),
        ),
        (
            json!(400),
            json!("schema validation failed: docs.title - expected type String, got number"),
            None,
            json!(400),
            Some(json!("a")),
        ),
        "{create} {update}"
    );
}

#[tokio::test]
async fn a_legacy_field_map_schema_checks_filter_projection_and_set_null_fields() {
    let mut ctrl = docs_with_stored_schema(LEGACY_FIELD_MAP).await;

    let list = reply(
        &mut ctrl,
        "$DB/docs/list",
        &json!({"filters": [{"field": "absent", "op": "eq", "value": "x"}]}),
    )
    .await;
    let read = reply(&mut ctrl, "$DB/docs/d1", &json!({"projection": ["absent"]})).await;
    let set_null = ctrl.prepare_fk_side_effects(&[set_null_reply()]).is_err();

    assert_eq!(
        (list["code"].clone(), read["code"].clone(), set_null),
        (json!(400), json!(400), true),
        "{list} {read}"
    );
}

const UNREADABLE: &str = "stored schema for 'docs' cannot be read (invalid type: string \"string\", expected struct FieldDefinition); set the schema again";

fn code_and_message(reply: &Value) -> (Value, Value) {
    (reply["code"].clone(), reply["message"].clone())
}

fn planned_refusal(ctrl: &NodeController<MockTransport>, lookup: FkReverseLookupResult) -> Value {
    let origin = crate::cluster::node_controller::db_ops::EventOrigin::new(None, None);
    match ctrl.plan_fk_delete(
        "users",
        "u1",
        &[lookup],
        origin,
        crate::cluster::node_controller::db_ops::DeleteRequester::Client,
    ) {
        Ok(_) => json!("planned"),
        Err(payload) => serde_json::from_slice(&payload).unwrap(),
    }
}

#[tokio::test]
async fn an_unreadable_stored_schema_refuses_schema_checked_operations() {
    let mut ctrl = docs_with_stored_schema(br#"{"title":"string"}"#).await;

    let create = reply(
        &mut ctrl,
        "$DB/docs/create",
        &json!({"id": "c1", "title": 42}),
    )
    .await;
    let update = reply(&mut ctrl, "$DB/docs/d1/update", &json!({"title": 42})).await;
    let list = reply(
        &mut ctrl,
        "$DB/docs/list",
        &json!({"filters": [{"field": "title", "op": "eq", "value": "x"}]}),
    )
    .await;
    let read = reply(&mut ctrl, "$DB/docs/d1", &json!({"projection": ["title"]})).await;
    let set_null = planned_refusal(&ctrl, set_null_reply());
    let cross_owned_cascade = planned_refusal(
        &ctrl,
        FkReverseLookupResult {
            on_delete: OnDeleteAction::Cascade,
            referencing_ids: Vec::new(),
            cross_owned_ids: vec!["d1".to_string()],
            ..set_null_reply()
        },
    );

    let refused = (json!(500), json!(UNREADABLE));
    assert_eq!(
        [
            code_and_message(&create),
            code_and_message(&update),
            code_and_message(&list),
            code_and_message(&read),
            code_and_message(&set_null),
            code_and_message(&cross_owned_cascade),
        ],
        [
            refused.clone(),
            refused.clone(),
            refused.clone(),
            refused.clone(),
            refused.clone(),
            refused,
        ]
    );
    assert_eq!(
        (stored_title(&ctrl, "c1"), stored_title(&ctrl, "d1")),
        (None, Some(json!("a")))
    );
}

#[tokio::test]
async fn deleting_a_referenced_parent_answers_500_when_the_child_schema_is_unreadable() {
    let mut ctrl = create_test_controller(node(1), MockTransport::new(node(1)));
    make_all_primary(&mut ctrl, node(1));
    ctrl.constraint_add(
        &crate::cluster::db::ClusterConstraint::foreign_key(
            "docs",
            "docs_author_fk",
            "author_id",
            "users",
            "id",
            OnDeleteAction::SetNull,
        )
        .unwrap(),
    )
    .await
    .unwrap();
    let user = serde_json::to_vec(&json!({"name": "u"})).unwrap();
    ctrl.db_create("users", "u1", &user, 1000).await.unwrap();
    let doc = serde_json::to_vec(&json!({"title": "a", "author_id": "u1"})).unwrap();
    ctrl.db_create("docs", "d1", &doc, 1000).await.unwrap();
    ctrl.schema_register("docs", br#"{"title":"string"}"#)
        .await
        .unwrap();

    let delete = reply(&mut ctrl, "$DB/users/u1/delete", &json!({})).await;

    assert_eq!(
        (
            code_and_message(&delete),
            ctrl.db_get("users", "u1").is_some()
        ),
        ((json!(500), json!(UNREADABLE)), true),
        "{delete}"
    );
}

async fn docs_primary_with_unreadable_note_schema() -> NodeController<MockTransport> {
    let mut ctrl = create_test_controller(node(1), MockTransport::new(node(1)));
    make_all_primary(&mut ctrl, node(1));
    ctrl.constraint_add(
        &crate::cluster::db::ClusterConstraint::foreign_key(
            "notes",
            "notes_doc_fk",
            "doc_id",
            "docs",
            "id",
            OnDeleteAction::SetNull,
        )
        .unwrap(),
    )
    .await
    .unwrap();
    let doc = serde_json::to_vec(&json!({"title": "a"})).unwrap();
    ctrl.db_create("docs", "d1", &doc, 1000).await.unwrap();
    let note = serde_json::to_vec(&json!({"title": "n", "doc_id": "d1"})).unwrap();
    ctrl.db_create("notes", "n1", &note, 1000).await.unwrap();
    ctrl.schema_register("notes", br#"{"title":"string"}"#)
        .await
        .unwrap();
    ctrl
}

async fn remote_cascade_delete(receiver: &mut NodeController<MockTransport>) -> (bool, Value) {
    let partition = crate::cluster::db::data_partition("docs", "d1");
    let mut origin = create_test_controller(node(2), MockTransport::new(node(2)));
    let mut map = PartitionMap::default();
    map.set(
        partition,
        crate::cluster::PartitionAssignment::new(node(1), vec![], Epoch::new(1)),
    );
    origin.update_partition_map(map);
    let acked = origin
        .send_cascade_request(
            partition,
            crate::cluster::protocol::JsonDbOp::Delete,
            "docs",
            "d1",
            &[],
            crate::cluster::node_controller::db_ops::EventOrigin::new(None, None),
        )
        .await
        .unwrap();
    let request = origin
        .transport()
        .sent_messages()
        .into_iter()
        .find_map(|(_, message)| match message {
            ClusterMessage::JsonDbRequest { request, .. } => Some(request),
            _ => None,
        })
        .unwrap();
    let already_sent = receiver.transport().sent_messages().len();
    receiver
        .handle_json_db_request(node(2), partition, &request)
        .await;
    let reply = receiver
        .transport()
        .sent_messages()
        .into_iter()
        .skip(already_sent)
        .find_map(|(to, message)| match message {
            ClusterMessage::JsonDbResponse(response) if to == node(2) => Some(response),
            _ => None,
        })
        .unwrap();
    origin.handle_json_db_response(&reply).await;
    let answer: Value = serde_json::from_slice(&reply.payload).unwrap();
    (acked.await.unwrap(), answer["code"].clone())
}

fn note_doc_id(ctrl: &NodeController<MockTransport>) -> Value {
    let record = ctrl.db_get("notes", "n1").unwrap();
    serde_json::from_slice::<Value>(&record.data).unwrap()["doc_id"].clone()
}

#[tokio::test]
async fn a_remote_cascade_delete_over_an_unreadable_schema_stays_pending_until_the_schema_is_set() {
    let mut receiver = docs_primary_with_unreadable_note_schema().await;

    let refused = remote_cascade_delete(&mut receiver).await;
    let held = (
        receiver.db_get("docs", "d1").is_some(),
        note_doc_id(&receiver),
    );
    receiver
        .schema_update("notes", br#"{"title":{"type":"string"}}"#)
        .await
        .unwrap();
    let retried = remote_cascade_delete(&mut receiver).await;

    assert_eq!(
        (
            refused,
            held,
            retried.0,
            receiver.db_get("docs", "d1").is_some(),
            note_doc_id(&receiver),
        ),
        (
            (false, json!(503)),
            (true, json!("d1")),
            true,
            false,
            Value::Null,
        )
    );
}

#[tokio::test]
async fn a_client_delete_over_an_unreadable_schema_still_answers_500() {
    let mut receiver = docs_primary_with_unreadable_note_schema().await;

    let delete = reply(&mut receiver, "$DB/docs/d1/delete", &json!({})).await;

    assert_eq!(
        (
            code_and_message(&delete),
            receiver.db_get("docs", "d1").is_some()
        ),
        (
            (
                json!(500),
                json!(
                    "stored schema for 'notes' cannot be read (invalid type: string \"string\", expected struct FieldDefinition); set the schema again"
                )
            ),
            true
        )
    );
}
