// Copyright 2025-2026 LabOverWire. All rights reserved.
// SPDX-License-Identifier: AGPL-3.0-only

use super::*;
use crate::cluster::db::data_partition;
use crate::cluster::{PartitionAssignment, PartitionMap};

const ENTITY: &str = "item";
const ID: &str = "refused";

fn node(id: u16) -> NodeId {
    NodeId::validated(id).unwrap()
}

async fn deliver(from: &NodeController<MockTransport>, to: &mut NodeController<MockTransport>) {
    for (target, message) in from.transport.take_sent() {
        if target == to.node_id {
            to.transport.inject_message(from.node_id, message);
        }
    }
    to.process_messages().await;
}

#[tokio::test]
async fn a_not_replica_refusal_completes_the_write_it_refuses() {
    let partition = data_partition(ENTITY, ID);
    let mut map = PartitionMap::default();
    map.set(
        partition,
        PartitionAssignment::new(node(1), vec![node(2)], Epoch::new(1)),
    );
    let mut primary = create_test_controller(node(1), MockTransport::new(node(1)));
    primary.become_primary(partition, Epoch::new(1));
    primary.apply_raft_partition_map(map).await;
    let mut absent = create_test_controller(node(2), MockTransport::new(node(2)));

    let (_, write) = primary
        .stores()
        .db_create_write(ENTITY, ID, br#"{"n":1}"#, 1000)
        .unwrap();
    primary.replicate_write(write, &[node(2)], 1).await.unwrap();
    let pending_before = primary.pending_write_count();
    deliver(&primary, &mut absent).await;
    deliver(&absent, &mut primary).await;

    assert_eq!(
        (pending_before, primary.pending_write_count()),
        (1, 0),
        "pending before the refusal, pending after it"
    );
}
