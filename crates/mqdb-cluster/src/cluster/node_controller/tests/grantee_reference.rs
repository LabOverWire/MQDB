// Copyright 2025-2026 LabOverWire. All rights reserved.
// SPDX-License-Identifier: AGPL-3.0-only

use super::*;
use crate::cluster::db::{ClusterConstraint, OnDeleteAction, data_partition};
use crate::cluster::db_handler::{DbPublishResult, DbRequestHandler, MqttRequestContext};
use crate::cluster::protocol::JsonDbRequest;
use mqdb_core::types::OwnershipConfig;
use serde_json::{Value, json};
use std::collections::{HashMap, HashSet};

const REFUSAL: &str = "the reference field 'parent_id' cannot be changed by a grantee";

fn node(id: u16) -> NodeId {
    NodeId::validated(id).unwrap()
}

fn ownership() -> Arc<OwnershipConfig> {
    let fields = HashMap::from([("diagrams".to_string(), "userId".to_string())]);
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

async fn local(
    ctrl: &mut NodeController<MockTransport>,
    topic: &str,
    payload: &Value,
    sender: &str,
) -> Value {
    let DbPublishResult::Response(response) = publish(ctrl, topic, payload, sender).await else {
        panic!("{topic} was not answered on the primary");
    };
    serde_json::from_slice(&response.payload).unwrap()
}

fn same_partition_ids() -> (String, String, String) {
    let a = "steer-a".to_string();
    let target = data_partition("diagrams", &a);
    let mut found = (0..100_000)
        .map(|n| format!("rec-{n}"))
        .filter(|candidate| data_partition("diagrams", candidate) == target);
    let private = found.next().unwrap();
    let other = found.next().unwrap();
    (a, private, other)
}

struct Fixture {
    primary: NodeController<MockTransport>,
    a: String,
    private: String,
    other: String,
}

async fn fixture() -> Fixture {
    let mut primary = create_test_controller(node(1), MockTransport::new(node(1)));
    make_all_primary(&mut primary, node(1));
    primary.set_ownership(ownership());
    let fk = ClusterConstraint::foreign_key(
        "diagrams",
        "diagrams_parent_fk",
        "parent_id",
        "diagrams",
        "id",
        OnDeleteAction::SetNull,
    )
    .unwrap();
    primary.constraint_add(&fk).await.unwrap();
    let (a, private, other) = same_partition_ids();
    for (id, record) in [
        (&private, json!({"userId": "alice", "title": "private"})),
        (&other, json!({"userId": "alice", "title": "other"})),
        (
            &a,
            json!({"userId": "alice", "title": "a", "parent_id": other}),
        ),
    ] {
        let bytes = serde_json::to_vec(&record).unwrap();
        primary
            .db_create("diagrams", id, &bytes, 1000)
            .await
            .unwrap();
    }
    let granted = local(
        &mut primary,
        &format!("$DB/diagrams/{a}/share"),
        &json!({"grantee": "carol", "permission": "edit"}),
        "alice",
    )
    .await;
    assert_eq!(granted["status"], "ok", "{granted}");
    Fixture {
        primary,
        a,
        private,
        other,
    }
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

async fn update_via_receiver(
    primary: &mut NodeController<MockTransport>,
    id: &str,
    payload: &Value,
    sender: &str,
) -> Value {
    let mut receiver = receiver_of_another_primary();
    publish(
        &mut receiver,
        &format!("$DB/diagrams/{id}/update"),
        payload,
        sender,
    )
    .await;
    let sent = receiver.transport().sent_messages();
    let (to, message) = sent.last().unwrap().clone();
    assert_eq!(to, node(1));
    let ClusterMessage::JsonDbRequest { request, .. } = message else {
        panic!("the receiver did not forward: {message:?}");
    };
    let request = JsonDbRequest::from_bytes(&request.to_bytes().unwrap()).unwrap();
    let already = primary.transport().sent_messages().len();
    primary
        .handle_json_db_request(node(2), data_partition("diagrams", id), &request)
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
        .expect("the forwarded update was not answered")
}

async fn answers_on_both_paths(
    primary: &mut NodeController<MockTransport>,
    id: &str,
    payload: &Value,
    sender: &str,
) -> [Value; 2] {
    [
        local(
            primary,
            &format!("$DB/diagrams/{id}/update"),
            payload,
            sender,
        )
        .await,
        update_via_receiver(primary, id, payload, sender).await,
    ]
}

fn stored(ctrl: &NodeController<MockTransport>, id: &str) -> Value {
    serde_json::from_slice(&ctrl.db_get("diagrams", id).unwrap().data).unwrap()
}

fn events(ctrl: &NodeController<MockTransport>) -> usize {
    ctrl.transport().queued_publishes().len()
}

#[tokio::test]
async fn a_grantee_cannot_change_a_reference_field_on_either_path() {
    let Fixture {
        mut primary,
        a,
        private,
        ..
    } = fixture().await;
    let before = stored(&primary, &a);
    let events_before = events(&primary);

    for payload in [
        json!({"parent_id": private}),
        json!({"parent_id": private, "title": "moved"}),
        json!({"parent_id": null}),
        json!({"parent_id": 1}),
    ] {
        for answer in answers_on_both_paths(&mut primary, &a, &payload, "carol").await {
            assert_eq!(answer["code"], 403, "{payload}: {answer}");
            assert_eq!(answer["message"], REFUSAL, "{payload}: {answer}");
        }
    }

    assert_eq!(stored(&primary, &a), before);
    assert_eq!(events(&primary), events_before);
}

#[tokio::test]
async fn a_grantee_may_send_the_stored_value_on_either_path() {
    let Fixture {
        mut primary,
        a,
        other,
        ..
    } = fixture().await;

    let payload = json!({"parent_id": other, "title": "edited"});
    for answer in answers_on_both_paths(&mut primary, &a, &payload, "carol").await {
        assert_eq!(answer["status"], "ok", "{answer}");
        assert_eq!(answer["data"]["parent_id"], json!(other));
    }
    assert_eq!(stored(&primary, &a)["title"], "edited");
}

#[tokio::test]
async fn the_owner_and_an_admin_can_change_a_reference_field_on_either_path() {
    let Fixture {
        mut primary,
        a,
        private,
        other,
    } = fixture().await;

    let to_private = json!({"parent_id": private});
    for sender in ["alice", "root"] {
        let answer = local(
            &mut primary,
            &format!("$DB/diagrams/{a}/update"),
            &json!({"parent_id": other}),
            sender,
        )
        .await;
        assert_eq!(answer["status"], "ok", "{sender}: {answer}");
        let answer = update_via_receiver(&mut primary, &a, &to_private, sender).await;
        assert_eq!(answer["status"], "ok", "{sender}: {answer}");
        assert_eq!(stored(&primary, &a)["parent_id"], json!(private));
    }
}

#[tokio::test]
async fn an_editor_cannot_steer_the_owners_cascade_onto_a_private_record() {
    let Fixture {
        mut primary,
        a,
        private,
        ..
    } = fixture().await;

    let steer = local(
        &mut primary,
        &format!("$DB/diagrams/{a}/update"),
        &json!({"parent_id": private}),
        "carol",
    )
    .await;
    let reshare = local(
        &mut primary,
        &format!("$DB/diagrams/{a}/share"),
        &json!({"grantee": "carol", "permission": "view", "cascade": true}),
        "alice",
    )
    .await;
    assert_eq!(reshare["status"], "ok", "{reshare}");
    let read = local(
        &mut primary,
        &format!("$DB/diagrams/{private}"),
        &json!({}),
        "carol",
    )
    .await;
    assert_eq!(read["code"], 403, "carol read the private record: {read}");
    assert_eq!(steer["message"], REFUSAL, "{steer}");
}
