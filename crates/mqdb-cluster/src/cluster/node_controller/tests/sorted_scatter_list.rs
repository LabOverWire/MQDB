// Copyright 2025-2026 LabOverWire. All rights reserved.
// SPDX-License-Identifier: AGPL-3.0-only

use super::*;
use crate::cluster::protocol::{JsonDbOp, JsonDbRequest, JsonDbResponse};
use crate::cluster::test_support::put_record;
use mqdb_core::types::MAX_LIST_RESULTS;
use mqdb_core::{Pagination, SortDirection, SortOrder};
use serde_json::{Value, json};

const RESPONSE_TOPIC: &str = "resp/client";
const TOP_VALUE: u64 = 999_999;

fn node(id: u16) -> NodeId {
    NodeId::validated(id).unwrap()
}

fn parse(payload: &[u8]) -> Value {
    serde_json::from_slice(payload).unwrap()
}

fn sorted_top_payload() -> Vec<u8> {
    serde_json::to_vec(&json!({
        "sort": [{"field": "n", "direction": "desc"}],
        "limit": 1
    }))
    .unwrap()
}

fn fill_rows(ctrl: &NodeController<MockTransport>, count: usize) {
    for index in 0..count {
        let data = serde_json::to_vec(&json!({"n": index})).unwrap();
        put_record(
            &ctrl.stores.db_data,
            "rows",
            &format!("r{index:06}"),
            &data,
            1000,
        );
    }
}

fn give_top_value_to_a_row_the_storage_order_cut_drops(ctrl: &NodeController<MockTransport>) {
    let listed: Vec<String> = (0..=MAX_LIST_RESULTS)
        .map(|index| format!("r{index:06}"))
        .collect();
    let kept_in_storage_order: std::collections::HashSet<String> = ctrl
        .db_list("rows")
        .iter()
        .take(MAX_LIST_RESULTS)
        .map(|entity| entity.id_str().to_string())
        .collect();
    let dropped = listed
        .into_iter()
        .find(|id| !kept_in_storage_order.contains(id))
        .unwrap();
    let data = serde_json::to_vec(&json!({"n": TOP_VALUE})).unwrap();
    put_record(&ctrl.stores.db_data, "rows", &dropped, &data, 1000);
}

fn add_peer(ctrl: &mut NodeController<MockTransport>, peer: u16) {
    ctrl.heartbeat.receive_heartbeat(
        node(peer),
        &crate::cluster::protocol::Heartbeat::create(node(peer), 0),
        0,
    );
}

async fn start_sorted_top_query(ctrl: &mut NodeController<MockTransport>) -> u64 {
    assert!(
        ctrl.start_scatter_list_query(ScatterListQuery {
            entity: "rows".to_string(),
            payload: sorted_top_payload(),
            client_response_topic: RESPONSE_TOPIC.to_string(),
            correlation_data: None,
            filters: Vec::new(),
            sorts: vec![SortOrder::new("n".to_string(), SortDirection::Desc)],
            projection: None,
            pagination: Some(Pagination::new(1, 0)),
            sender: None,
        })
        .await
    );
    *ctrl.pending_scatter_requests.keys().next().unwrap()
}

async fn answer_for_peer(ctrl: &mut NodeController<MockTransport>, request_id: u64, part: Value) {
    ctrl.handle_json_db_response(&JsonDbResponse::new(
        request_id,
        serde_json::to_vec(&json!({"status": "ok", "data": part})).unwrap(),
        format!("_mqdb/scatter/1/{request_id}"),
        None,
    ))
    .await;
}

fn client_rows(ctrl: &NodeController<MockTransport>) -> Vec<Value> {
    ctrl.transport()
        .queued_publishes()
        .into_iter()
        .filter_map(|publish| match publish {
            QueuedPublish::Plain(topic, payload, _) if topic == RESPONSE_TOPIC => {
                Some(parse(&payload))
            }
            _ => None,
        })
        .flat_map(|reply| reply["data"].as_array().cloned().unwrap_or_default())
        .collect()
}

#[tokio::test]
async fn a_sorted_scatter_list_keeps_the_top_local_row_past_the_list_cap() {
    let mut ctrl = create_test_controller(node(1), MockTransport::new(node(1)));
    fill_rows(&ctrl, MAX_LIST_RESULTS + 1);
    give_top_value_to_a_row_the_storage_order_cut_drops(&ctrl);
    add_peer(&mut ctrl, 2);
    let request_id = start_sorted_top_query(&mut ctrl).await;

    answer_for_peer(&mut ctrl, request_id, json!([])).await;

    let top: Vec<Value> = client_rows(&ctrl)
        .into_iter()
        .map(|row| row["n"].clone())
        .collect();
    assert_eq!(top, [json!(TOP_VALUE)]);
}

#[tokio::test]
async fn a_peer_part_of_a_sorted_scatter_list_carries_its_top_row_past_the_list_cap() {
    let mut ctrl = create_test_controller(node(2), MockTransport::new(node(2)));
    fill_rows(&ctrl, MAX_LIST_RESULTS + 1);
    give_top_value_to_a_row_the_storage_order_cut_drops(&ctrl);
    let request = JsonDbRequest {
        request_id: 11,
        op: JsonDbOp::List,
        entity: "rows".to_string(),
        id: None,
        payload: sorted_top_payload(),
        response_topic: "_mqdb/scatter/1/11".to_string(),
        correlation_data: None,
        sender: None,
        client_id: None,
        requested_owner: None,
    };

    ctrl.handle_json_db_request(node(1), PartitionId::ZERO, &request)
        .await;

    let part_values: Vec<Value> = ctrl
        .transport()
        .take_sent()
        .into_iter()
        .filter_map(|(to, message)| match message {
            ClusterMessage::JsonDbResponse(response) if to == node(1) => {
                Some(parse(&response.payload))
            }
            _ => None,
        })
        .flat_map(|reply| reply["data"].as_array().cloned().unwrap_or_default())
        .map(|item| item["data"]["n"].clone())
        .collect();
    assert!(
        part_values.contains(&json!(TOP_VALUE)),
        "{} rows, top missing",
        part_values.len()
    );
}

#[tokio::test]
async fn a_sorted_scatter_list_keeps_a_peer_top_row_when_the_local_part_fills_the_cap() {
    let mut ctrl = create_test_controller(node(1), MockTransport::new(node(1)));
    fill_rows(&ctrl, MAX_LIST_RESULTS);
    add_peer(&mut ctrl, 2);
    let request_id = start_sorted_top_query(&mut ctrl).await;

    answer_for_peer(
        &mut ctrl,
        request_id,
        json!([{"id": "remote-top", "data": {"id": "remote-top", "n": TOP_VALUE}}]),
    )
    .await;

    let top: Vec<Value> = client_rows(&ctrl)
        .into_iter()
        .map(|row| row["id"].clone())
        .collect();
    assert_eq!(top, [json!("remote-top")]);
}

#[tokio::test]
async fn a_sorted_scatter_list_dedups_replica_copies_before_keeping_the_top_rows() {
    let mut ctrl = create_test_controller(node(1), MockTransport::new(node(1)));
    for (id, n) in [("a", 3), ("b", 2), ("c", 1)] {
        let data = serde_json::to_vec(&json!({"n": n})).unwrap();
        put_record(&ctrl.stores.db_data, "rows", id, &data, 1000);
    }
    add_peer(&mut ctrl, 2);
    assert!(
        ctrl.start_scatter_list_query(ScatterListQuery {
            entity: "rows".to_string(),
            payload: serde_json::to_vec(&json!({
                "sort": [{"field": "n", "direction": "desc"}],
                "limit": 2
            }))
            .unwrap(),
            client_response_topic: RESPONSE_TOPIC.to_string(),
            correlation_data: None,
            filters: Vec::new(),
            sorts: vec![SortOrder::new("n".to_string(), SortDirection::Desc)],
            projection: None,
            pagination: Some(Pagination::new(2, 0)),
            sender: None,
        })
        .await
    );
    let request_id = *ctrl.pending_scatter_requests.keys().next().unwrap();

    answer_for_peer(
        &mut ctrl,
        request_id,
        json!([
            {"id": "a", "data": {"id": "a", "n": 3}},
            {"id": "b", "data": {"id": "b", "n": 2}}
        ]),
    )
    .await;

    let ids: Vec<Value> = client_rows(&ctrl)
        .into_iter()
        .map(|row| row["id"].clone())
        .collect();
    assert_eq!(ids, [json!("a"), json!("b")]);
}

#[tokio::test]
async fn a_timed_out_sorted_scatter_list_answers_its_partial_rows_sorted_and_paged() {
    let mut ctrl = create_test_controller(node(1), MockTransport::new(node(1)));
    for (id, n) in [("a", 1), ("c", 2)] {
        let data = serde_json::to_vec(&json!({"n": n})).unwrap();
        put_record(&ctrl.stores.db_data, "rows", id, &data, 1000);
    }
    add_peer(&mut ctrl, 2);
    add_peer(&mut ctrl, 3);
    assert!(
        ctrl.start_scatter_list_query(ScatterListQuery {
            entity: "rows".to_string(),
            payload: serde_json::to_vec(&json!({
                "sort": [{"field": "n", "direction": "desc"}],
                "limit": 2
            }))
            .unwrap(),
            client_response_topic: RESPONSE_TOPIC.to_string(),
            correlation_data: None,
            filters: Vec::new(),
            sorts: vec![SortOrder::new("n".to_string(), SortDirection::Desc)],
            projection: None,
            pagination: Some(Pagination::new(2, 0)),
            sender: None,
        })
        .await
    );
    let request_id = *ctrl.pending_scatter_requests.keys().next().unwrap();
    answer_for_peer(
        &mut ctrl,
        request_id,
        json!([{"id": "b", "data": {"id": "b", "n": 3}}]),
    )
    .await;

    let output = ctrl.tick(ctrl.current_time + 60_000);

    let ids: Vec<Value> = output
        .local_publishes
        .iter()
        .filter(|(topic, _, _)| topic == RESPONSE_TOPIC)
        .flat_map(|(_, payload, _)| {
            parse(payload)["data"]
                .as_array()
                .cloned()
                .unwrap_or_default()
        })
        .map(|row| row["id"].clone())
        .collect();
    assert_eq!(ids, [json!("b"), json!("c")]);
}
