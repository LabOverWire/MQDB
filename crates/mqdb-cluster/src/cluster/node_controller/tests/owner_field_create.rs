// Copyright 2025-2026 LabOverWire. All rights reserved.
// SPDX-License-Identifier: AGPL-3.0-only

use super::*;
use crate::cluster::db::data_partition;
use crate::cluster::db_handler::{DbPublishResult, DbRequestHandler, MqttRequestContext};
use crate::cluster::protocol::{JsonDbOp, JsonDbRequest};
use mqdb_core::types::OwnershipConfig;
use serde_json::{Value, json};
use std::collections::{HashMap, HashSet};

const REFUSAL: &str = "the ownership field 'userId' must match the sender";

fn node(id: u16) -> NodeId {
    NodeId::validated(id).unwrap()
}

fn ownership() -> Arc<OwnershipConfig> {
    let fields = HashMap::from([("docs".to_string(), "userId".to_string())]);
    let admins = HashSet::from(["root".to_string()]);
    Arc::new(OwnershipConfig::new(fields).with_admin_users(admins))
}

async fn publish(
    ctrl: &mut NodeController<MockTransport>,
    topic: &str,
    payload: &Value,
    sender: &str,
) -> DbPublishResult {
    DbRequestHandler::new(ctrl.node_id())
        .with_ownership(ownership())
        .handle_publish(
            ctrl,
            topic,
            &serde_json::to_vec(payload).unwrap(),
            &MqttRequestContext {
                response_topic: Some("resp/client"),
                correlation_data: None,
                sender: Some(sender),
                client_id: None,
            },
        )
        .await
}

fn primary() -> NodeController<MockTransport> {
    let mut ctrl = create_test_controller(node(1), MockTransport::new(node(1)));
    make_all_primary(&mut ctrl, node(1));
    ctrl.set_ownership(ownership());
    ctrl
}

fn receiver_of_another_primary() -> NodeController<MockTransport> {
    let mut ctrl = create_test_controller(node(2), MockTransport::new(node(2)));
    let mut map = PartitionMap::new();
    for partition_id in 0..NUM_PARTITIONS {
        if let Some(partition) = PartitionId::new(partition_id) {
            map.set(
                partition,
                crate::cluster::PartitionAssignment {
                    primary: Some(node(1)),
                    replicas: vec![],
                    epoch: Epoch::new(1),
                    primary_since: Epoch::new(1),
                },
            );
        }
    }
    ctrl.update_partition_map(map);
    ctrl.set_ownership(ownership());
    ctrl
}

async fn create_on_primary(
    primary: &mut NodeController<MockTransport>,
    payload: &Value,
    sender: &str,
) -> Value {
    let DbPublishResult::Response(response) =
        publish(primary, "$DB/docs/create", payload, sender).await
    else {
        panic!("the create was not answered on the primary");
    };
    serde_json::from_slice(&response.payload).unwrap()
}

async fn answer_forwarded(
    primary: &mut NodeController<MockTransport>,
    request: &JsonDbRequest,
) -> Value {
    let already = primary.transport().sent_messages().len();
    let fields: Value = serde_json::from_slice(&request.payload).unwrap();
    let id = fields["id"].as_str().unwrap();
    primary
        .handle_json_db_request(node(2), data_partition("docs", id), request)
        .await;
    primary
        .transport()
        .sent_messages()
        .into_iter()
        .skip(already)
        .find_map(|(to, message)| match message {
            ClusterMessage::JsonDbResponse(response) if to == node(2) => {
                Some(serde_json::from_slice(&response.payload).unwrap())
            }
            _ => None,
        })
        .expect("the forwarded create was not answered")
}

async fn create_via_receiver(
    primary: &mut NodeController<MockTransport>,
    payload: &Value,
    sender: &str,
) -> Value {
    let mut receiver = receiver_of_another_primary();
    if let DbPublishResult::Response(response) =
        publish(&mut receiver, "$DB/docs/create", payload, sender).await
    {
        return serde_json::from_slice(&response.payload).unwrap();
    }
    let sent = receiver.transport().sent_messages();
    let (to, message) = sent.last().unwrap().clone();
    assert_eq!(to, node(1));
    let ClusterMessage::JsonDbRequest { request, .. } = message else {
        panic!("the receiver did not forward: {message:?}");
    };
    let request = JsonDbRequest::from_bytes(&request.to_bytes().unwrap()).unwrap();
    answer_forwarded(primary, &request).await
}

async fn create_forwarded_unchecked(
    primary: &mut NodeController<MockTransport>,
    payload: &Value,
    sender: &str,
) -> Value {
    let request = JsonDbRequest {
        request_id: 1,
        op: JsonDbOp::Create,
        entity: "docs".to_string(),
        id: None,
        payload: serde_json::to_vec(payload).unwrap(),
        response_topic: "resp/client".to_string(),
        correlation_data: None,
        sender: Some(sender.to_string()),
        client_id: None,
        requested_owner: None,
    };
    answer_forwarded(primary, &request).await
}

fn with_id(payload: &Value, id: &str) -> Value {
    let mut payload = payload.clone();
    payload["id"] = json!(id);
    payload
}

async fn answers_on_every_path(
    primary: &mut NodeController<MockTransport>,
    payload: &Value,
    sender: &str,
    id_prefix: &str,
) -> [(String, Value); 3] {
    let ids = [
        format!("{id_prefix}-local"),
        format!("{id_prefix}-forwarded"),
        format!("{id_prefix}-unchecked"),
    ];
    let local = create_on_primary(primary, &with_id(payload, &ids[0]), sender).await;
    let forwarded = create_via_receiver(primary, &with_id(payload, &ids[1]), sender).await;
    let unchecked = create_forwarded_unchecked(primary, &with_id(payload, &ids[2]), sender).await;
    let [local_id, forwarded_id, unchecked_id] = ids;
    [
        (local_id, local),
        (forwarded_id, forwarded),
        (unchecked_id, unchecked),
    ]
}

fn stored(ctrl: &NodeController<MockTransport>, id: &str) -> Option<Value> {
    ctrl.db_get("docs", id)
        .map(|record| serde_json::from_slice(&record.data).unwrap())
}

fn events(ctrl: &NodeController<MockTransport>) -> usize {
    ctrl.transport().queued_publishes().len()
}

#[tokio::test]
async fn a_create_without_the_owner_field_gets_the_sender_on_every_path() {
    let mut primary = primary();

    for (id, answer) in
        answers_on_every_path(&mut primary, &json!({"title": "mine"}), "alice", "d").await
    {
        assert_eq!(answer["status"], "ok", "{id}: {answer}");
        assert_eq!(answer["data"]["userId"], "alice", "{id}: {answer}");
        assert_eq!(stored(&primary, &id).unwrap()["userId"], "alice", "{id}");
    }
}

#[tokio::test]
async fn a_create_with_another_owner_is_refused_on_every_path_and_nothing_is_stored() {
    let mut primary = primary();
    let events_before = events(&primary);

    for (index, owner) in [
        json!("bob"),
        json!("00000000-0000-0000-0000-000000000000"),
        json!("ALICE"),
        Value::Null,
        json!(7),
        json!(["alice"]),
    ]
    .into_iter()
    .enumerate()
    {
        let payload = json!({"userId": owner, "title": "spoof"});
        for (id, answer) in
            answers_on_every_path(&mut primary, &payload, "alice", &format!("d{index}")).await
        {
            assert_eq!(answer["code"], 403, "{id} {owner}: {answer}");
            assert_eq!(answer["message"], REFUSAL, "{id} {owner}: {answer}");
            assert!(stored(&primary, &id).is_none(), "{id} {owner}");
        }
    }
    assert_eq!(events(&primary), events_before);
}

#[tokio::test]
async fn a_create_with_the_sender_as_owner_is_accepted_on_every_path() {
    let mut primary = primary();

    let payload = json!({"userId": "alice", "title": "mine"});
    for (id, answer) in answers_on_every_path(&mut primary, &payload, "alice", "d").await {
        assert_eq!(answer["status"], "ok", "{id}: {answer}");
        assert_eq!(stored(&primary, &id).unwrap()["userId"], "alice", "{id}");
    }
}

#[tokio::test]
async fn an_admin_keeps_setting_any_owner_or_none_on_every_path() {
    let mut primary = primary();

    for (id, answer) in
        answers_on_every_path(&mut primary, &json!({"userId": "bob"}), "root", "for-bob").await
    {
        assert_eq!(answer["status"], "ok", "{id}: {answer}");
        assert_eq!(stored(&primary, &id).unwrap()["userId"], "bob", "{id}");
    }
    for (id, answer) in
        answers_on_every_path(&mut primary, &json!({"title": "x"}), "root", "ownerless").await
    {
        assert_eq!(answer["status"], "ok", "{id}: {answer}");
        assert!(
            stored(&primary, &id).unwrap().get("userId").is_none(),
            "{id}"
        );
    }
}

#[tokio::test]
async fn the_receiving_node_checks_the_owner_before_it_forwards() {
    let mut receiver = receiver_of_another_primary();

    let spoofed = json!({"id": "d1", "userId": "bob"});
    let DbPublishResult::Response(response) =
        publish(&mut receiver, "$DB/docs/create", &spoofed, "alice").await
    else {
        panic!("the receiver forwarded a create naming another owner");
    };
    let answer: Value = serde_json::from_slice(&response.payload).unwrap();
    assert_eq!(answer["code"], 403, "{answer}");
    assert_eq!(answer["message"], REFUSAL, "{answer}");
    assert!(receiver.transport().sent_messages().is_empty());

    publish(
        &mut receiver,
        "$DB/docs/create",
        &json!({"id": "d2"}),
        "alice",
    )
    .await;
    let sent = receiver.transport().sent_messages();
    let (_, message) = sent.last().unwrap().clone();
    let ClusterMessage::JsonDbRequest { request, .. } = message else {
        panic!("the receiver did not forward: {message:?}");
    };
    let fields: Value = serde_json::from_slice(&request.payload).unwrap();
    assert_eq!(fields["userId"], "alice", "{fields}");
}
