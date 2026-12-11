// Copyright 2025-2026 LabOverWire. All rights reserved.
// SPDX-License-Identifier: AGPL-3.0-only

use super::*;
use crate::cluster::TopicSubscriptionBroadcast;

fn node(id: u16) -> NodeId {
    NodeId::validated(id).unwrap()
}

async fn receive_subscribe(ctrl: &mut NodeController<MockTransport>, client_id: &str, qos: u8) {
    ctrl.transport.inject_message(
        node(1),
        ClusterMessage::TopicSubscriptionBroadcast(TopicSubscriptionBroadcast::subscribe(
            "sensors/temp",
            client_id,
            session_partition(client_id),
            qos,
        )),
    );
    ctrl.process_messages().await;
}

#[tokio::test]
async fn a_broadcast_resubscribe_with_a_new_qos_updates_the_peer_index() {
    let mut peer = create_test_controller(node(2), MockTransport::new(node(2)));

    receive_subscribe(&mut peer, "remote-client", 0).await;
    receive_subscribe(&mut peer, "remote-client", 1).await;

    assert_eq!(
        peer.stores.topics.get_client_topics("remote-client"),
        [("sensors/temp".to_string(), 1)]
    );
}
