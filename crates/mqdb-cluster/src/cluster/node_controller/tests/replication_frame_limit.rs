// Copyright 2025-2026 LabOverWire. All rights reserved.
// SPDX-License-Identifier: AGPL-3.0-only

use super::*;
use crate::cluster::protocol::{CatchupResponse, ChangeEventRecord, JsonDbOp, JsonDbRequest};
use crate::cluster::quic_transport::{MAX_MESSAGE_SIZE, MESSAGE_HEADER_SIZE};
use crate::cluster::test_support::put_record;
use crate::cluster::{PartitionAssignment, PartitionMap, entity};
use mqdb_core::events::ChangeEvent;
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

fn replicated_writes(ctrl: &NodeController<MockTransport>) -> Vec<ReplicationWrite> {
    ctrl.transport
        .sent_messages()
        .into_iter()
        .filter_map(|(_, message)| match message {
            ClusterMessage::Write(write) if write.entity == entity::DB_DATA => Some(write),
            _ => None,
        })
        .collect()
}

fn frame_of(write: &ReplicationWrite) -> usize {
    MESSAGE_HEADER_SIZE + write.to_bytes().map_or(usize::MAX, |bytes| bytes.len())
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
        replicated_writes(&ctrl)
            .iter()
            .all(|write| frame_of(write) <= MAX_MESSAGE_SIZE)
    );
}

#[tokio::test]
async fn a_json_create_too_large_to_replicate_gets_413_and_is_not_stored() {
    let (mut ctrl, partition) = primary_with_replica();

    let reply = json_create(
        &mut ctrl,
        partition,
        create_payload_of(10 * 1024 * 1024 + 1024),
    )
    .await;

    assert_eq!(reply["code"], json!(413), "{}", short(&reply));
    assert!(ctrl.db_get(ENTITY, ID).is_none());
    assert!(replicated_writes(&ctrl).is_empty());
}

#[tokio::test]
async fn a_create_too_large_to_carry_its_change_event_carries_it_without_the_record_data() {
    let (mut ctrl, partition) = primary_with_replica();

    let reply = json_create(&mut ctrl, partition, create_payload_of(6 * 1024 * 1024)).await;

    assert_eq!(reply["status"], json!("ok"), "{}", short(&reply));
    assert!(ctrl.db_get(ENTITY, ID).is_some());
    let writes = replicated_writes(&ctrl);
    assert_eq!(writes.len(), 1);
    assert!(frame_of(&writes[0]) <= MAX_MESSAGE_SIZE);
    let event: Value = serde_json::from_slice(&writes[0].event.as_ref().unwrap().payload).unwrap();
    assert_eq!(
        (
            event["operation"].clone(),
            event["id"].clone(),
            event["data"].clone()
        ),
        (json!("Create"), json!(ID), Value::Null)
    );
}

#[tokio::test]
async fn a_create_that_fits_with_its_change_event_carries_it_to_the_replica() {
    let (mut ctrl, partition) = primary_with_replica();

    let reply = json_create(&mut ctrl, partition, create_payload_of(4 * 1024 * 1024)).await;

    assert_eq!(reply["status"], json!("ok"), "{}", short(&reply));
    let writes = replicated_writes(&ctrl);
    assert_eq!(writes.len(), 1);
    assert!(writes[0].event.is_some());
    assert!(frame_of(&writes[0]) <= MAX_MESSAGE_SIZE);
}

#[test]
fn the_replication_frame_size_is_the_catchup_frame_of_the_write_with_its_event() {
    let event = ChangeEventRecord {
        topic: "$DB/docs/events/big".to_string(),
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

    let catchup = CatchupResponse::create(
        PartitionId::ZERO,
        node(1),
        vec![write.with_event(Some(event))],
    )
    .to_bytes()
    .unwrap()
    .len();
    assert_eq!(computed, MESSAGE_HEADER_SIZE + catchup);
}

#[tokio::test]
async fn a_write_accepted_at_the_frame_limit_is_served_by_catchup() {
    let (mut ctrl, partition) = primary_with_replica();
    let base_len = 1024;
    let (_, probe) = ctrl
        .db_create_prepare(ENTITY, ID, &vec![b'x'; base_len], 1000)
        .unwrap();
    let probe_frame = NodeController::<MockTransport>::replication_frame_size(&probe, None);
    let data = vec![b'x'; base_len + (MAX_MESSAGE_SIZE - probe_frame)];
    ctrl.db_create(ENTITY, ID, &data, 1000).await.unwrap();
    ctrl.transport.take_sent();

    ctrl.handle_catchup_request(node(2), partition, 1, u64::MAX)
        .await;

    let catchup_frames: Vec<usize> = ctrl
        .transport
        .take_sent()
        .into_iter()
        .filter_map(|(_, message)| match message {
            ClusterMessage::CatchupResponse(response) if !response.writes.is_empty() => response
                .to_bytes()
                .map(|bytes| MESSAGE_HEADER_SIZE + bytes.len()),
            _ => None,
        })
        .collect();
    assert_eq!(catchup_frames, [MAX_MESSAGE_SIZE]);
}

#[tokio::test]
async fn a_write_forwarded_without_its_event_is_not_refused_for_the_event() {
    let partition = crate::cluster::db::data_partition(ENTITY, ID);
    let mut ctrl = create_test_controller(node(1), MockTransport::new(node(1)));
    let mut map = PartitionMap::default();
    map.set(
        partition,
        PartitionAssignment::new(node(2), vec![], Epoch::new(1)),
    );
    ctrl.update_partition_map(map);
    let six_mib = record_of(6 * 1024 * 1024);
    let write = ReplicationWrite::new(
        partition,
        crate::cluster::protocol::Operation::Insert,
        Epoch::new(1),
        0,
        entity::DB_DATA.to_string(),
        format!("_db_data/{ENTITY}/{ID}"),
        six_mib.clone(),
    );
    let event = ChangeEventRecord {
        topic: format!("$DB/{ENTITY}/events/{ID}"),
        payload: serde_json::to_vec(&ChangeEvent::create(
            ENTITY.to_string(),
            ID.to_string(),
            serde_json::from_slice(&six_mib).unwrap(),
        ))
        .unwrap(),
        user_properties: vec![],
        order_key: format!("{ENTITY}/{ID}"),
    };

    let result = ctrl
        .write_or_forward_with_event(write, Some(event), &[])
        .await;

    let forwarded: Vec<usize> = ctrl
        .transport
        .take_sent()
        .into_iter()
        .filter_map(|(_, message)| match message {
            ClusterMessage::WriteRequest(write) => Some(frame_of(&write)),
            _ => None,
        })
        .collect();
    assert!(result.is_ok(), "{result:?}");
    assert_eq!(forwarded.len(), 1);
    assert!(forwarded[0] <= MAX_MESSAGE_SIZE);
}

#[tokio::test]
async fn a_create_too_large_to_forward_to_the_primary_gets_413() {
    let partition = crate::cluster::db::data_partition(ENTITY, ID);
    let mut ctrl = create_test_controller(node(1), MockTransport::new(node(1)));
    let mut map = PartitionMap::default();
    map.set(
        partition,
        PartitionAssignment::new(node(2), vec![node(1)], Epoch::new(1)),
    );
    ctrl.update_partition_map(map);
    let handler = crate::cluster::db_handler::DbRequestHandler::new(node(1));
    let context = crate::cluster::db_handler::MqttRequestContext {
        response_topic: Some(RESPONSE_TOPIC),
        correlation_data: None,
        sender: None,
        client_id: None,
    };

    let crate::cluster::db_handler::DbPublishResult::Response(response) = handler
        .handle_publish(
            &mut ctrl,
            &format!("$DB/{ENTITY}/create"),
            &create_payload_of(10 * 1024 * 1024),
            &context,
        )
        .await
    else {
        panic!("the create got no immediate reply");
    };

    let reply: Value = serde_json::from_slice(&response.payload).unwrap();
    assert_eq!(reply["code"], json!(413), "{}", short(&reply));
}

#[tokio::test]
async fn a_delete_event_for_a_record_stored_over_the_frame_limit_is_sent_without_the_record() {
    let (mut ctrl, _) = primary_with_replica();
    let stored_before_the_limit = record_of(10 * 1024 * 1024 + 512 * 1024);
    put_record(
        &ctrl.stores.db_data,
        ENTITY,
        ID,
        &stored_before_the_limit,
        1000,
    );
    let (_, write) = ctrl.db_delete_prepare(ENTITY, ID).unwrap();
    let event = ChangeEvent::delete(
        ENTITY.to_string(),
        ID.to_string(),
        serde_json::from_slice(&stored_before_the_limit).unwrap(),
    );

    let committed = ctrl.db_commit(write, &event).await;

    assert_eq!(committed, Ok(()));
    assert!(ctrl.db_get(ENTITY, ID).is_none());
    let writes = replicated_writes(&ctrl);
    assert_eq!(writes.len(), 1);
    let replicated_event: Value =
        serde_json::from_slice(&writes[0].event.as_ref().unwrap().payload).unwrap();
    assert_eq!(
        (
            replicated_event["operation"].clone(),
            replicated_event["data"].clone()
        ),
        (json!("Delete"), Value::Null)
    );
}
