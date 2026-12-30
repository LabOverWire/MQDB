// Copyright 2025-2026 LabOverWire. All rights reserved.
// SPDX-License-Identifier: AGPL-3.0-only

use super::*;
use crate::cluster::db::{ClusterConstraint, data_partition};
use crate::cluster::node_controller::unique_scan::{
    PRIMARY_ONLY_LIST, UniqueScan, UniqueScanFailure, UniqueScanResult,
};
use mqdb_core::types::MAX_LIST_RESULTS;
use serde_json::{Value, json};

fn node(id: u16) -> NodeId {
    NodeId::validated(id).unwrap()
}

fn single_node_controller() -> NodeController<MockTransport> {
    let mut ctrl = create_test_controller(node(1), MockTransport::new(node(1)));
    setup_all_partitions_primary(&mut ctrl, node(1));
    ctrl.seed_unique_voters(std::iter::once(node(1)).collect());
    ctrl
}

fn controller_with_peer_primary_of(partition: PartitionId) -> NodeController<MockTransport> {
    let mut ctrl = single_node_controller();
    let mut map = ctrl.partition_map.clone();
    map.set(
        partition,
        crate::cluster::PartitionAssignment {
            primary: Some(node(2)),
            replicas: vec![node(1)],
            epoch: Epoch::new(2),
            primary_since: Epoch::new(2),
        },
    );
    ctrl.update_partition_map(map);
    ctrl.step_down(partition);
    ctrl.heartbeat.receive_heartbeat(
        node(2),
        &crate::cluster::protocol::Heartbeat::create(node(2), 0),
        0,
    );
    ctrl
}

fn sent_scan_topic(ctrl: &NodeController<MockTransport>) -> (u64, String) {
    ctrl.transport()
        .take_sent()
        .into_iter()
        .find_map(|(to, message)| match message {
            ClusterMessage::JsonDbRequest { request, .. }
                if to == node(2)
                    && request.op == JsonDbOp::List
                    && request.payload == PRIMARY_ONLY_LIST =>
            {
                Some((request.request_id, request.response_topic))
            }
            _ => None,
        })
        .unwrap_or_else(|| panic!("no primary-only list request was sent to node 2"))
}

fn primary_reply(items: &[(&str, Value)], partitions: &[PartitionId]) -> Vec<u8> {
    let data: Vec<Value> = items
        .iter()
        .map(|(id, data)| json!({"id": id, "data": data}))
        .collect();
    let partitions: Vec<u16> = partitions.iter().map(|p| p.get()).collect();
    serde_json::to_vec(&json!({"status": "ok", "data": data, "primary_partitions": partitions}))
        .unwrap()
}

async fn deliver(
    ctrl: &mut NodeController<MockTransport>,
    request_id: u64,
    topic: String,
    payload: Vec<u8>,
) {
    ctrl.handle_filtered_message(InboundMessage {
        from: node(2),
        message: ClusterMessage::JsonDbResponse(JsonDbResponse::new(
            request_id, payload, topic, None,
        )),
        received_at: 0,
    })
    .await;
}

async fn scan_with_peer_reply(
    entity: &str,
    field: &str,
    peer_partition: PartitionId,
    local: &[(&str, &[u8])],
    peer_payload: Vec<u8>,
) -> UniqueScanResult {
    let mut ctrl = controller_with_peer_primary_of(peer_partition);
    for (id, data) in local {
        put_record(&ctrl.stores.db_data, entity, id, data, 1);
    }
    let UniqueScan { mut result, .. } = ctrl.start_unique_scan(entity, field).await;
    if let Ok(early) = result.try_recv() {
        panic!("the scan finished before node 2 answered: {early:?}");
    }
    let (request_id, topic) = sent_scan_topic(&ctrl);
    deliver(&mut ctrl, request_id, topic, peer_payload).await;
    result
        .try_recv()
        .unwrap_or_else(|error| panic!("the scan did not finish: {error}"))
}

#[tokio::test]
async fn a_stale_copy_of_a_deleted_record_does_not_refuse_the_add() {
    let stale = data_partition("stale", "s10");
    let result = scan_with_peer_reply(
        "stale",
        "v",
        stale,
        &[("s10", br#"{"v":"v10"}"#), ("t10", br#"{"v":"v10"}"#)],
        primary_reply(&[], &[stale]),
    )
    .await;
    assert_eq!(result, Ok(None));
}

#[tokio::test]
async fn a_primary_only_list_leaves_out_partitions_the_node_is_not_primary_of() {
    let stale = data_partition("stale", "s10");
    let live = data_partition("stale", "t10");
    let ctrl = controller_with_peer_primary_of(stale);
    put_record(&ctrl.stores.db_data, "stale", "s10", br#"{"v":"v10"}"#, 1);
    put_record(&ctrl.stores.db_data, "stale", "t10", br#"{"v":"v10"}"#, 1);

    let reply: Value =
        serde_json::from_slice(&ctrl.handle_json_list_local("stale", PRIMARY_ONLY_LIST)).unwrap();
    let ids: Vec<&str> = reply["data"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|item| item["id"].as_str())
        .collect();
    assert_eq!(ids, vec!["t10"]);
    let partitions: Vec<u64> = reply["primary_partitions"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(Value::as_u64)
        .collect();
    assert!(partitions.contains(&u64::from(live.get())));
    assert!(!partitions.contains(&u64::from(stale.get())));
    assert_eq!(partitions.len(), usize::from(NUM_PARTITIONS) - 1);
}

#[tokio::test]
async fn a_duplicate_held_by_two_primaries_is_refused() {
    let peer = data_partition("items", "b");
    let result = scan_with_peer_reply(
        "items",
        "code",
        peer,
        &[("a", br#"{"code":"dup"}"#)],
        primary_reply(&[("b", json!({"code": "dup"}))], &[peer]),
    )
    .await;
    assert_eq!(result, Ok(Some(json!("dup"))));
}

#[tokio::test]
async fn a_record_reported_by_two_primaries_during_a_handoff_counts_once() {
    let peer = data_partition("items", "b");
    let result = scan_with_peer_reply(
        "items",
        "code",
        peer,
        &[("a", br#"{"code":"x"}"#)],
        primary_reply(
            &[("a", json!({"code": "x"})), ("b", json!({"code": "y"}))],
            &[peer],
        ),
    )
    .await;
    assert_eq!(result, Ok(None));
}

#[tokio::test]
async fn a_unique_scan_fails_closed_when_no_node_answers_as_primary_of_a_partition() {
    let peer = data_partition("items", "b");
    let result = scan_with_peer_reply(
        "items",
        "code",
        peer,
        &[("a", br#"{"code":"x"}"#)],
        primary_reply(&[], &[]),
    )
    .await;
    assert_eq!(result, Err(UniqueScanFailure::Unanswered(peer)));
}

#[tokio::test]
async fn a_reply_that_is_not_a_primary_only_list_is_not_taken_as_a_scan_answer() {
    let peer = data_partition("items", "b");
    let mut ctrl = controller_with_peer_primary_of(peer);
    put_record(&ctrl.stores.db_data, "items", "a", br#"{"code":"x"}"#, 1);
    let UniqueScan { mut result, .. } = ctrl.start_unique_scan("items", "code").await;
    let (scan_request_id, scan_topic) = sent_scan_topic(&ctrl);

    let handler = crate::cluster::db_handler::DbRequestHandler::new(node(1));
    handler
        .handle_publish(
            &mut ctrl,
            "$DB/items/b",
            b"",
            &crate::cluster::db_handler::MqttRequestContext {
                response_topic: Some(&scan_topic),
                correlation_data: None,
                sender: Some("reader"),
                client_id: Some("reader-client"),
            },
        )
        .await;
    let forwarded = ctrl
        .transport()
        .take_sent()
        .into_iter()
        .find_map(|(to, message)| match message {
            ClusterMessage::JsonDbRequest { request, .. } if to == node(2) => Some(request),
            _ => None,
        })
        .unwrap_or_else(|| panic!("the read was not forwarded to node 2"));

    let mut primary = create_test_controller(node(2), MockTransport::new(node(2)));
    setup_all_partitions_primary(&mut primary, node(2));
    put_record(&primary.stores.db_data, "items", "b", br#"{"code":"y"}"#, 1);
    primary
        .handle_json_db_request(node(1), peer, &forwarded)
        .await;
    let read_reply = primary
        .transport()
        .take_sent()
        .into_iter()
        .find_map(|(to, message)| match message {
            ClusterMessage::JsonDbResponse(response) if to == node(1) => Some(response),
            _ => None,
        })
        .unwrap_or_else(|| panic!("node 2 sent no read reply"));
    deliver(
        &mut ctrl,
        read_reply.request_id,
        read_reply.response_topic,
        read_reply.payload,
    )
    .await;

    assert_eq!(
        result.try_recv(),
        Err(oneshot::error::TryRecvError::Empty),
        "the read reply was taken as a scan answer"
    );
    assert!(
        !ctrl
            .transport()
            .response_correlations()
            .iter()
            .any(|(topic, _)| *topic == scan_topic),
        "a reply on a unique scan topic was published on the local broker"
    );

    deliver(
        &mut ctrl,
        scan_request_id,
        scan_topic,
        primary_reply(&[("b", json!({"code": "y"}))], &[peer]),
    )
    .await;
    assert_eq!(result.try_recv(), Ok(Ok(None)));
}

#[tokio::test]
async fn an_error_reply_leaves_the_scan_waiting_for_an_answer() {
    let peer = data_partition("items", "b");
    let mut ctrl = controller_with_peer_primary_of(peer);
    let UniqueScan { mut result, .. } = ctrl.start_unique_scan("items", "code").await;
    let (request_id, topic) = sent_scan_topic(&ctrl);

    deliver(
        &mut ctrl,
        request_id,
        topic.clone(),
        NodeController::<MockTransport>::json_error(413, "response too large"),
    )
    .await;
    assert_eq!(
        result.try_recv(),
        Err(oneshot::error::TryRecvError::Empty),
        "an error reply ended the scan"
    );

    deliver(&mut ctrl, request_id, topic, primary_reply(&[], &[peer])).await;
    assert_eq!(result.try_recv(), Ok(Ok(None)));
}

#[tokio::test]
async fn a_unique_scan_fails_closed_when_a_node_may_have_truncated_its_list() {
    let peer = data_partition("items", "b");
    let ids: Vec<String> = (0..MAX_LIST_RESULTS).map(|i| format!("r{i}")).collect();
    let items: Vec<(&str, Value)> = ids
        .iter()
        .enumerate()
        .map(|(i, id)| (id.as_str(), json!({"code": i})))
        .collect();
    let result =
        scan_with_peer_reply("items", "code", peer, &[], primary_reply(&items, &[peer])).await;
    assert_eq!(result, Err(UniqueScanFailure::TooManyRecords));
}

#[tokio::test]
async fn a_single_node_scan_answers_from_local_records() {
    let mut ctrl = single_node_controller();
    put_record(&ctrl.stores.db_data, "items", "a", br#"{"code":"dup"}"#, 1);
    put_record(&ctrl.stores.db_data, "items", "b", br#"{"code":"dup"}"#, 1);
    let UniqueScan { mut result, .. } = ctrl.start_unique_scan("items", "code").await;
    assert_eq!(result.try_recv(), Ok(Ok(Some(json!("dup")))));
    assert!(ctrl.transport().take_sent().is_empty());
}

#[tokio::test]
async fn an_abandoned_scan_is_dropped_and_ignores_a_late_reply() {
    let peer = data_partition("items", "b");
    let mut ctrl = controller_with_peer_primary_of(peer);
    let UniqueScan { id, mut result } = ctrl.start_unique_scan("items", "code").await;
    let (request_id, topic) = sent_scan_topic(&ctrl);
    assert_eq!(ctrl.unique_scans.pending.len(), 1);

    ctrl.abandon_unique_scan(id);
    assert!(ctrl.unique_scans.pending.is_empty());
    assert_eq!(result.try_recv(), Err(oneshot::error::TryRecvError::Closed));

    deliver(
        &mut ctrl,
        request_id,
        topic.clone(),
        primary_reply(&[], &[peer]),
    )
    .await;
    assert!(ctrl.unique_scans.pending.is_empty());
    assert!(
        !ctrl
            .transport()
            .response_correlations()
            .iter()
            .any(|(published, _)| *published == topic),
        "a late scan reply was published on the local broker"
    );
}

#[tokio::test]
async fn a_late_scan_reply_leaves_a_pending_vault_decrypt_with_the_same_id() {
    let peer = data_partition("items", "b");
    let mut ctrl = controller_with_peer_primary_of(peer);
    let UniqueScan { id, .. } = ctrl.start_unique_scan("items", "code").await;
    let (request_id, topic) = sent_scan_topic(&ctrl);
    ctrl.abandon_unique_scan(id);
    ctrl.pending_vault_decrypts.insert(
        request_id,
        crate::cluster::node_controller::PendingVaultDecrypt {
            entity: "items".to_string(),
            sender: "alice".to_string(),
            op: "read".to_string(),
            created_at_ms: 0,
        },
    );

    deliver(&mut ctrl, request_id, topic, primary_reply(&[], &[peer])).await;
    assert!(
        ctrl.pending_vault_decrypts.contains_key(&request_id),
        "a late scan reply took another request's pending vault decrypt"
    );
}

#[tokio::test]
async fn adding_a_unique_constraint_schedules_claims_for_stored_values() {
    let mut ctrl = single_node_controller();
    put_record(&ctrl.stores.db_data, "items", "a", br#"{"code":"x"}"#, 1);
    assert!(!ctrl.stores().take_unique_constraint_added());

    ctrl.constraint_add(&ClusterConstraint::unique("items", "uniq_code", "code").unwrap())
        .await
        .unwrap();
    assert!(
        ctrl.stores().take_unique_constraint_added(),
        "adding the constraint did not ask for an immediate claim reconcile"
    );
    assert!(!ctrl.stores().take_unique_constraint_added());

    ctrl.reconcile_unique_claims().await;
    let reused = ctrl
        .start_unique_constraint_check(
            "items",
            "b",
            &json!({"code": "x"}),
            data_partition("items", "b"),
            "req-b",
            2,
        )
        .await;
    assert!(
        reused.is_err(),
        "a create reused a value stored before the constraint was added"
    );
}
