// Copyright 2025-2026 LabOverWire. All rights reserved.
// SPDX-License-Identifier: AGPL-3.0-only

use super::*;
use crate::cluster::retained_store::{RetainedMessage, RetainedStore};

fn node(id: u16) -> NodeId {
    NodeId::validated(id).unwrap()
}

fn controller_with_two_remote_primaries() -> NodeController<MockTransport> {
    let mut ctrl = create_test_controller(node(1), MockTransport::new(node(1)));
    let mut map = crate::cluster::PartitionMap::default();
    for partition in PartitionId::all() {
        let primary = if partition.get() % 2 == 0 {
            node(2)
        } else {
            node(3)
        };
        map.set(
            partition,
            crate::cluster::PartitionAssignment {
                primary: Some(primary),
                replicas: vec![node(1)],
                epoch: Epoch::new(1),
                primary_since: Epoch::new(1),
            },
        );
    }
    ctrl.update_partition_map(map);
    ctrl
}

fn sent_queries(ctrl: &NodeController<MockTransport>) -> Vec<(PartitionId, u64)> {
    ctrl.transport()
        .take_sent()
        .into_iter()
        .filter_map(|(_, message)| match message {
            ClusterMessage::QueryRequest { partition, request } => {
                Some((partition, request.query_id))
            }
            _ => None,
        })
        .collect()
}

fn answer(ctrl: &mut NodeController<MockTransport>, partition: PartitionId, query_id: u64) {
    let message = RetainedMessage::create("sensors/a", 1, b"x", 1);
    let response = QueryResponse::ok(
        query_id,
        partition,
        RetainedStore::serialize(&message),
        false,
        None,
    );
    ctrl.handle_query_response_received(&response);
}

#[tokio::test]
async fn one_subscribe_with_many_wildcard_filters_gets_every_remote_answer() {
    let mut ctrl = controller_with_two_remote_primaries();
    let filters = 2049;

    let mut receivers = Vec::new();
    for index in 0..filters {
        receivers.extend(
            ctrl.start_async_retained_wildcard_query(&format!("sensors/{index}/#"))
                .await,
        );
    }
    let sent = sent_queries(&ctrl);
    assert_eq!(sent.len(), filters * 2);

    for (partition, query_id) in sent {
        answer(&mut ctrl, partition, query_id);
    }

    let closed = receivers
        .iter_mut()
        .map(|rx| rx.try_recv())
        .filter(Result::is_err)
        .count();
    assert_eq!(closed, 0, "{closed} lookups of one SUBSCRIBE got no answer");
}

#[tokio::test]
async fn a_receiver_awaited_past_five_seconds_still_gets_its_answer() {
    let mut ctrl = controller_with_two_remote_primaries();

    let mut receivers = ctrl.start_async_retained_wildcard_query("sensors/#").await;
    assert_eq!(receivers.len(), 2);
    let sent = sent_queries(&ctrl);
    assert_eq!(sent.len(), 2);

    tokio::time::sleep(std::time::Duration::from_millis(5_200)).await;
    let other = ctrl.start_async_retained_query("alerts/a").await;
    assert!(other.is_some());
    answer(&mut ctrl, sent[1].0, sent[1].1);

    assert_eq!(receivers[1].try_recv().map(|m| m.len()), Ok(1));
}
