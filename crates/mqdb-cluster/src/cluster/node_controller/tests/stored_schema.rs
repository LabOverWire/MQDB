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
    let set_null = ctrl.prepare_fk_side_effects(&[set_null_reply()]).is_err();

    assert_eq!(
        (
            create["code"].clone(),
            stored_title(&ctrl, "c1"),
            update["code"].clone(),
            stored_title(&ctrl, "d1"),
            list["code"].clone(),
            set_null,
        ),
        (
            json!(500),
            None,
            json!(500),
            Some(json!("a")),
            json!(500),
            true
        ),
        "{create} {update} {list}"
    );
    assert_eq!(
        create["message"],
        json!(
            "stored schema for 'docs' cannot be read (invalid type: string \"string\", expected struct FieldDefinition); set the schema again"
        )
    );
}
