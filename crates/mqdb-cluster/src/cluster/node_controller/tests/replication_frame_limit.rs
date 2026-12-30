// Copyright 2025-2026 LabOverWire. All rights reserved.
// SPDX-License-Identifier: AGPL-3.0-only

use super::*;
use crate::cluster::protocol::{JsonDbOp, JsonDbRequest};
use crate::cluster::quic_transport::MAX_MESSAGE_SIZE;
use crate::cluster::{PartitionAssignment, PartitionMap, entity};
use serde_json::{Value, json};

const ENTITY: &str = "docs";
const ID: &str = "big";
const RESPONSE_TOPIC: &str = "resp/client";

fn node(id: u16) -> NodeId {
    NodeId::validated(id).unwrap()
}

fn primary_with_replica() -> (NodeController<MockTransport>, PartitionId) {
    let partition = crate::cluster::db::data_partition(ENTITY, ID);
    let mut ctrl = create_test_controller(node(1), MockTransport::new(node(1)));
    ctrl.become_primary(partition, Epoch::new(1));
    let mut map = PartitionMap::default();
    map.set(
        partition,
        PartitionAssignment::new(node(1), vec![node(2)], Epoch::new(1)),
    );
    ctrl.update_partition_map(map);
    (ctrl, partition)
}

fn record_of(bytes: usize) -> Vec<u8> {
    serde_json::to_vec(&json!({"pad": "x".repeat(bytes)})).unwrap()
}

fn create_payload_of(bytes: usize) -> Vec<u8> {
    serde_json::to_vec(&json!({"id": ID, "pad": "x".repeat(bytes)})).unwrap()
}

fn short(reply: &Value) -> String {
    reply.to_string().chars().take(200).collect()
}

fn replicated_frame_sizes(ctrl: &NodeController<MockTransport>) -> Vec<usize> {
    ctrl.transport
        .sent_messages()
        .into_iter()
        .filter_map(|(_, message)| match message {
            ClusterMessage::Write(write) if write.entity == entity::DB_DATA => {
                write.to_bytes().map(|bytes| bytes.len())
            }
            _ => None,
        })
        .collect()
}

async fn json_create(
    ctrl: &mut NodeController<MockTransport>,
    partition: PartitionId,
    payload: Vec<u8>,
) -> Value {
    let request = JsonDbRequest {
        request_id: 3,
        op: JsonDbOp::Create,
        entity: ENTITY.to_string(),
        id: Some(ID.to_string()),
        payload,
        response_topic: RESPONSE_TOPIC.to_string(),
        correlation_data: None,
        sender: None,
        client_id: None,
        requested_owner: None,
    };
    ctrl.handle_json_db_request(node(2), partition, &request)
        .await;
    ctrl.transport
        .sent_messages()
        .into_iter()
        .find_map(|(_, message)| match message {
            ClusterMessage::JsonDbResponse(response) => {
                Some(serde_json::from_slice(&response.payload).unwrap())
            }
            _ => None,
        })
        .unwrap_or(Value::Null)
}

#[tokio::test]
async fn an_update_too_large_to_replicate_is_refused_and_not_stored() {
    let (mut ctrl, _) = primary_with_replica();
    ctrl.db_create(ENTITY, ID, &record_of(16), 1000)
        .await
        .unwrap();

    let result = ctrl
        .db_update(ENTITY, ID, &record_of(11 * 1024 * 1024), 2000)
        .await;

    let stored: Value = serde_json::from_slice(&ctrl.db_get(ENTITY, ID).unwrap().data).unwrap();
    assert!(result.is_err(), "an 11 MiB record was accepted");
    assert_eq!(stored["pad"].as_str().map(str::len), Some(16));
    assert!(
        replicated_frame_sizes(&ctrl)
            .iter()
            .all(|size| *size <= MAX_MESSAGE_SIZE)
    );
}

#[tokio::test]
async fn a_create_whose_change_event_pushes_the_write_past_the_frame_limit_gets_413() {
    let (mut ctrl, partition) = primary_with_replica();

    let reply = json_create(&mut ctrl, partition, create_payload_of(6 * 1024 * 1024)).await;

    assert_eq!(reply["code"], json!(413), "{}", short(&reply));
    assert!(ctrl.db_get(ENTITY, ID).is_none());
    assert!(replicated_frame_sizes(&ctrl).is_empty());
}

#[tokio::test]
async fn a_create_whose_write_fits_the_frame_is_stored_and_replicated() {
    let (mut ctrl, partition) = primary_with_replica();

    let reply = json_create(&mut ctrl, partition, create_payload_of(4 * 1024 * 1024)).await;

    assert_eq!(reply["status"], json!("ok"), "{}", short(&reply));
    assert!(ctrl.db_get(ENTITY, ID).is_some());
    let sizes = replicated_frame_sizes(&ctrl);
    assert_eq!(sizes.len(), 1);
    assert!(sizes[0] <= MAX_MESSAGE_SIZE);
}

#[test]
fn the_replication_frame_size_matches_the_encoded_write_with_its_event() {
    let event = crate::cluster::protocol::ChangeEventRecord {
        topic: "$DB/docs/events/created".to_string(),
        payload: record_of(64),
        user_properties: vec![("origin".to_string(), "node-1".to_string())],
        order_key: "docs/big".to_string(),
    };
    let write = ReplicationWrite::new(
        PartitionId::ZERO,
        crate::cluster::protocol::Operation::Insert,
        Epoch::new(1),
        7,
        entity::DB_DATA.to_string(),
        "_db_data/p0/docs/big".to_string(),
        record_of(32),
    );

    let computed = NodeController::<MockTransport>::replication_frame_size(&write, Some(&event));

    let encoded = write.with_event(Some(event)).to_bytes().unwrap().len();
    assert_eq!(
        computed,
        crate::cluster::quic_transport::MESSAGE_HEADER_SIZE + encoded
    );
}
