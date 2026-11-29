// Copyright 2025-2026 LabOverWire. All rights reserved.
// SPDX-License-Identifier: AGPL-3.0-only

use super::*;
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
