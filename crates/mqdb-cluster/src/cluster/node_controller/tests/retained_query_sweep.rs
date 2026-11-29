use super::*;
use crate::cluster::retained_store::{RetainedMessage, RetainedStore};
use tokio::sync::oneshot::error::TryRecvError;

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

fn sent_queries(ctrl: &NodeController<MockTransport>) -> Vec<(NodeId, PartitionId, u64)> {
    ctrl.transport()
        .take_sent()
        .into_iter()
        .filter_map(|(to, message)| match message {
            ClusterMessage::QueryRequest { partition, request } => {
                Some((to, partition, request.query_id))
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

#[tokio::test]
async fn a_receiver_still_awaited_survives_a_sweep_and_gets_its_answer() {
    let mut ctrl = controller_with_two_remote_primaries();

    let mut receivers = ctrl.start_async_retained_wildcard_query("sensors/#").await;
    assert_eq!(receivers.len(), 2);
    let sent = sent_queries(&ctrl);
    assert_eq!(sent.len(), 2);

    ctrl.sweep_retained_queries();
    answer(&mut ctrl, sent[1].1, sent[1].2, "sensors/b");

    assert_eq!(
        receivers[1].try_recv().map(|m| m.len()),
        Ok(1),
        "collect_pending_retained waits up to 5 s per receiver sequentially, so receiver 2 is still awaited here"
    );
}

#[tokio::test]
async fn starting_a_lookup_sweeps_abandoned_entries() {
    let mut ctrl = controller_with_two_remote_primaries();

    let abandoned = ctrl.start_async_retained_wildcard_query("sensors/#").await;
    assert_eq!(ctrl.pending_retained_queries.len(), 2);
    drop(abandoned);

    let mut kept = ctrl.start_async_retained_query("alerts/a").await.unwrap();

    assert_eq!(ctrl.pending_retained_queries.len(), 1);
    assert_eq!(kept.try_recv().map(|m| m.len()), Err(TryRecvError::Empty));
}
