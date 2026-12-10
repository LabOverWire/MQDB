// Copyright 2025-2026 LabOverWire. All rights reserved.
// SPDX-License-Identifier: AGPL-3.0-only

use super::*;
use crate::cluster::db::{ClusterConstraint, data_partition};
use crate::cluster::node_controller::unique_scan::{UniqueScanFailure, UniqueScanResult};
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

fn controller_with_peer() -> NodeController<MockTransport> {
    let mut ctrl = create_test_controller(node(1), MockTransport::new(node(1)));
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
                if to == node(2) && request.op == JsonDbOp::List =>
            {
                Some((request.request_id, request.response_topic))
            }
            _ => None,
        })
        .unwrap_or_else(|| panic!("no list request was sent to node 2"))
}

fn list_reply(items: &[(&str, Value)]) -> Vec<u8> {
    let data: Vec<Value> = items
        .iter()
        .map(|(id, data)| json!({"id": id, "data": data}))
        .collect();
    serde_json::to_vec(&json!({"status": "ok", "data": data})).unwrap()
}

async fn scan_with_peer_reply(local: &[(&str, &[u8])], peer_payload: Vec<u8>) -> UniqueScanResult {
    let mut ctrl = controller_with_peer();
    for (id, data) in local {
        put_record(&ctrl.stores.db_data, "items", id, data, 1);
    }
    let mut scan = ctrl.start_unique_scan("items", "code").await;
    assert!(
        matches!(scan.try_recv(), Err(oneshot::error::TryRecvError::Empty)),
        "the scan finished before node 2 answered"
    );
    let (request_id, topic) = sent_scan_topic(&ctrl);
    ctrl.handle_filtered_message(InboundMessage {
        from: node(2),
        message: ClusterMessage::JsonDbResponse(JsonDbResponse::new(
            request_id,
            peer_payload,
            topic,
            None,
        )),
        received_at: 0,
    })
    .await;
    scan.try_recv()
        .unwrap_or_else(|error| panic!("the scan did not finish: {error}"))
}

#[tokio::test]
async fn a_unique_scan_finds_a_duplicate_held_on_another_node() {
    let result = scan_with_peer_reply(
        &[("a", br#"{"code":"dup"}"#)],
        list_reply(&[("b", json!({"code": "dup"}))]),
    )
    .await;
    assert_eq!(result, Ok(Some(json!("dup"))));
}

#[tokio::test]
async fn a_unique_scan_counts_copies_of_one_record_once() {
    let result = scan_with_peer_reply(
        &[("a", br#"{"code":"x"}"#)],
        list_reply(&[("a", json!({"code": "x"})), ("b", json!({"code": "y"}))]),
    )
    .await;
    assert_eq!(result, Ok(None));
}

#[tokio::test]
async fn a_stale_copy_does_not_hide_a_duplicate() {
    let result = scan_with_peer_reply(
        &[("a", br#"{"code":"y"}"#)],
        list_reply(&[("a", json!({"code": "x"})), ("b", json!({"code": "y"}))]),
    )
    .await;
    assert_eq!(result, Ok(Some(json!("y"))));
}

#[tokio::test]
async fn a_unique_scan_fails_closed_when_a_node_refuses() {
    let refusal = NodeController::<MockTransport>::json_error(413, "response too large");
    let result = scan_with_peer_reply(&[("a", br#"{"code":"x"}"#)], refusal.clone()).await;
    assert_eq!(result, Err(UniqueScanFailure::Refused(refusal)));
}

#[tokio::test]
async fn a_unique_scan_fails_closed_when_a_node_may_have_truncated_its_list() {
    let ids: Vec<String> = (0..MAX_LIST_RESULTS).map(|i| format!("r{i}")).collect();
    let items: Vec<(&str, Value)> = ids
        .iter()
        .enumerate()
        .map(|(i, id)| (id.as_str(), json!({"code": i})))
        .collect();
    let result = scan_with_peer_reply(&[], list_reply(&items)).await;
    assert_eq!(result, Err(UniqueScanFailure::TooManyRecords));
}

#[tokio::test]
async fn a_single_node_scan_answers_from_local_records() {
    let mut ctrl = single_node_controller();
    put_record(&ctrl.stores.db_data, "items", "a", br#"{"code":"dup"}"#, 1);
    put_record(&ctrl.stores.db_data, "items", "b", br#"{"code":"dup"}"#, 1);
    let mut scan = ctrl.start_unique_scan("items", "code").await;
    assert_eq!(scan.try_recv(), Ok(Ok(Some(json!("dup")))));
    assert!(ctrl.transport().take_sent().is_empty());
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
