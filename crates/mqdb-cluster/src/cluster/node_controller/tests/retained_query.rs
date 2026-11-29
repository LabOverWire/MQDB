// Copyright 2025-2026 LabOverWire. All rights reserved.
// SPDX-License-Identifier: AGPL-3.0-only

use super::*;
use crate::cluster::query_coordinator::ScatterQueryParams;
use crate::cluster::retained_store::{RetainedMessage, RetainedStore};
use tokio::sync::oneshot::error::TryRecvError;

type RetainedReceiver = oneshot::Receiver<Vec<RetainedMessage>>;

fn node(id: u16) -> NodeId {
    NodeId::validated(id).unwrap()
}

fn controller_with_remote_primaries() -> NodeController<MockTransport> {
    let mut ctrl = create_test_controller(node(1), MockTransport::new(node(1)));
    let mut map = crate::cluster::PartitionMap::default();
    for partition in PartitionId::all() {
        map.set(
            partition,
            crate::cluster::PartitionAssignment {
                primary: Some(node(2)),
                replicas: vec![node(1)],
                epoch: Epoch::new(1),
                primary_since: Epoch::new(1),
            },
        );
    }
    ctrl.update_partition_map(map);
    ctrl
}

fn sent_retained_query_ids(ctrl: &NodeController<MockTransport>) -> Vec<(PartitionId, u64)> {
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

fn answer(
    ctrl: &mut NodeController<MockTransport>,
    partition: PartitionId,
    query_id: u64,
    topic: &str,
) {
    let message = RetainedMessage::create(topic, 1, topic.as_bytes(), 1);
    let response = QueryResponse::ok(
        query_id,
        partition,
        RetainedStore::serialize(&message),
        false,
        None,
    );
    ctrl.handle_query_response_received(&response);
}

fn received_topics(rx: &mut RetainedReceiver) -> Result<Vec<String>, TryRecvError> {
    rx.try_recv().map(|messages| {
        messages
            .iter()
            .map(|message| message.topic_str().to_string())
            .collect()
    })
}

#[tokio::test]
async fn two_exact_lookups_in_one_tick_each_get_their_own_result() {
    let mut ctrl = controller_with_remote_primaries();

    let mut first = ctrl.start_async_retained_query("sensors/a").await.unwrap();
    let mut second = ctrl.start_async_retained_query("sensors/b").await.unwrap();
    let sent = sent_retained_query_ids(&ctrl);
    assert_eq!(sent.len(), 2);
    assert_ne!(sent[0].1, sent[1].1);

    answer(&mut ctrl, sent[0].0, sent[0].1, "sensors/a");
    answer(&mut ctrl, sent[1].0, sent[1].1, "sensors/b");

    assert_eq!(
        received_topics(&mut first),
        Ok(vec!["sensors/a".to_string()])
    );
    assert_eq!(
        received_topics(&mut second),
        Ok(vec!["sensors/b".to_string()])
    );
    assert!(ctrl.pending_retained_queries.is_empty());
}

#[tokio::test]
async fn an_exact_lookup_after_a_wildcard_lookup_does_not_reuse_its_id() {
    let mut ctrl = controller_with_remote_primaries();

    let mut wildcard = ctrl.start_async_retained_wildcard_query("sensors/#").await;
    assert_eq!(wildcard.len(), 1);
    let mut exact = ctrl.start_async_retained_query("sensors/b").await.unwrap();
    let sent = sent_retained_query_ids(&ctrl);
    assert_eq!(sent.len(), 2);
    assert_ne!(sent[0].1, sent[1].1);

    answer(&mut ctrl, sent[0].0, sent[0].1, "sensors/a");
    answer(&mut ctrl, sent[1].0, sent[1].1, "sensors/b");

    assert_eq!(
        received_topics(&mut wildcard[0]),
        Ok(vec!["sensors/a".to_string()])
    );
    assert_eq!(
        received_topics(&mut exact),
        Ok(vec!["sensors/b".to_string()])
    );
}

#[tokio::test]
async fn a_retained_lookup_id_never_matches_a_query_coordinator_id() {
    let mut ctrl = controller_with_remote_primaries();
    ctrl.tick(1);

    let (coordinator_id, _) = ctrl.query_coordinator_mut().start_query(
        &ScatterQueryParams {
            entity: "item",
            filter: None,
            limit: 10,
            cursor: None,
            timeout_ms: Some(5000),
        },
        vec![PartitionId::new(0).unwrap()],
        1,
    );
    let mut exact = ctrl.start_async_retained_query("sensors/a").await.unwrap();
    let sent = sent_retained_query_ids(&ctrl);
    assert_eq!(sent.len(), 1);
    assert_ne!(sent[0].1, coordinator_id);

    answer(
        &mut ctrl,
        PartitionId::new(0).unwrap(),
        coordinator_id,
        "other",
    );

    assert_eq!(received_topics(&mut exact), Err(TryRecvError::Empty));
    assert!(!ctrl.query_coordinator().has_pending(coordinator_id));
}

#[tokio::test]
async fn an_unanswered_lookup_is_dropped_after_the_caller_timeout() {
    let mut ctrl = controller_with_remote_primaries();
    let started_ms = NodeController::<MockTransport>::current_time_ms();

    let mut exact = ctrl.start_async_retained_query("sensors/a").await.unwrap();
    ctrl.sweep_retained_queries(started_ms);
    assert_eq!(ctrl.pending_retained_queries.len(), 1);

    ctrl.sweep_retained_queries(started_ms + u64::from(RETAINED_QUERY_TIMEOUT_MS) + 1_000);

    assert!(ctrl.pending_retained_queries.is_empty());
    assert_eq!(received_topics(&mut exact), Err(TryRecvError::Closed));
}

#[tokio::test]
async fn a_lookup_whose_caller_stopped_waiting_is_dropped() {
    let mut ctrl = controller_with_remote_primaries();
    let started_ms = NodeController::<MockTransport>::current_time_ms();

    let abandoned = ctrl.start_async_retained_wildcard_query("sensors/#").await;
    let mut waiting = ctrl.start_async_retained_wildcard_query("alerts/#").await;
    assert_eq!(ctrl.pending_retained_queries.len(), 2);
    drop(abandoned);
    ctrl.sweep_retained_queries(started_ms);

    assert_eq!(ctrl.pending_retained_queries.len(), 1);
    assert_eq!(received_topics(&mut waiting[0]), Err(TryRecvError::Empty));
}

#[tokio::test]
async fn pending_lookups_never_exceed_the_cap_and_the_oldest_is_evicted() {
    let mut ctrl = controller_with_remote_primaries();

    let mut receivers = Vec::new();
    for _ in 0..MAX_PENDING_RETAINED_QUERIES + 3 {
        receivers.extend(ctrl.start_async_retained_wildcard_query("sensors/#").await);
        assert!(ctrl.pending_retained_queries.len() <= MAX_PENDING_RETAINED_QUERIES);
        ctrl.transport().take_sent();
    }

    assert_eq!(
        ctrl.pending_retained_queries.len(),
        MAX_PENDING_RETAINED_QUERIES
    );
    for evicted in &mut receivers[..3] {
        assert_eq!(received_topics(evicted), Err(TryRecvError::Closed));
    }
    for kept in &mut receivers[3..] {
        assert_eq!(received_topics(kept), Err(TryRecvError::Empty));
    }
}
