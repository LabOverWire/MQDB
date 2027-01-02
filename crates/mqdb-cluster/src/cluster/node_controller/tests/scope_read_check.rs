// Copyright 2025-2026 LabOverWire. All rights reserved.
// SPDX-License-Identifier: AGPL-3.0-only

use super::store_failure::controller_where;
use super::*;
use crate::cluster::data_partition;
use crate::cluster_agent::scope_access::ClusterScopeReader;
use mqdb_agent::topic_protection::ScopeReader;
use mqdb_core::types::OwnershipConfig;
use serde_json::{Value, json};
use tokio::sync::RwLock;

fn node(id: u16) -> NodeId {
    NodeId::validated(id).unwrap()
}

fn ownership() -> OwnershipConfig {
    OwnershipConfig::parse("lists=ownerId")
        .unwrap()
        .with_admin_users(std::collections::HashSet::from(["root".to_string()]))
}

async fn primary_with_list(node_id: NodeId) -> NodeController<MockTransport> {
    let mut ctrl = create_test_controller(node_id, MockTransport::new(node_id));
    make_all_primary(&mut ctrl, node_id);
    ctrl.set_ownership(Arc::new(ownership()));
    let list = serde_json::to_vec(&json!({"ownerId": "alice", "name": "L"})).unwrap();
    ctrl.db_create("lists", "L1", &list, 1000).await.unwrap();
    let reply = ctrl
        .handle_share_local(
            "lists",
            "L1",
            &serde_json::to_vec(&json!({"grantee": "carol", "permission": "view"})).unwrap(),
            Some("alice"),
        )
        .await;
    let reply: Value = serde_json::from_slice(&reply).unwrap();
    assert_eq!(reply["status"], "ok", "{reply}");
    ctrl
}

fn subscriber_node_with_remote_list() -> NodeController<MockTransport> {
    let remote = data_partition("lists", "L1");
    let mut ctrl = controller_where(
        None,
        |partition| {
            if partition == remote {
                node(2)
            } else {
                node(1)
            }
        },
        &[],
    );
    ctrl.set_ownership(Arc::new(ownership()));
    ctrl
}

async fn relay_one_request(
    subscriber: &RwLock<NodeController<MockTransport>>,
    primary: &mut NodeController<MockTransport>,
    user: &str,
) {
    let (partition, request) = loop {
        let sent = subscriber.read().await.transport.take_sent();
        if let Some((_, ClusterMessage::JsonDbRequest { partition, request })) =
            sent.into_iter().next()
        {
            break (partition, request);
        }
        tokio::task::yield_now().await;
    };
    assert_eq!(request.sender.as_deref(), Some(user));
    primary
        .handle_json_db_request(node(1), partition, &request)
        .await;
    for (_, message) in primary.transport.take_sent() {
        if let ClusterMessage::JsonDbResponse(response) = message {
            subscriber
                .write()
                .await
                .handle_json_db_response(&response)
                .await;
        }
    }
}

async fn remote_check(user: &str) -> bool {
    let subscriber = Arc::new(RwLock::new(subscriber_node_with_remote_list()));
    let mut primary = primary_with_list(node(2)).await;
    let reader = ClusterScopeReader::new(Arc::clone(&subscriber));
    let rules = ownership();
    let (allowed, ()) = tokio::join!(
        reader.may_read("lists", "L1", user, &rules),
        relay_one_request(&subscriber, &mut primary, user)
    );
    allowed
}

#[tokio::test]
async fn a_scope_record_on_this_node_is_checked_locally() {
    let ctrl = Arc::new(RwLock::new(primary_with_list(node(1)).await));
    let reader = ClusterScopeReader::new(Arc::clone(&ctrl));
    let rules = ownership();

    assert!(reader.may_read("lists", "L1", "alice", &rules).await);
    assert!(reader.may_read("lists", "L1", "carol", &rules).await);
    assert!(reader.may_read("lists", "L1", "root", &rules).await);
    assert!(!reader.may_read("lists", "L1", "bob", &rules).await);
    assert!(!reader.may_read("lists", "missing", "bob", &rules).await);
}

#[tokio::test]
async fn a_stranger_is_refused_by_the_remote_primary() {
    assert!(!remote_check("bob").await);
}

#[tokio::test]
async fn the_owner_and_a_grantee_are_allowed_by_the_remote_primary() {
    assert!(remote_check("alice").await);
    assert!(remote_check("carol").await);
}

#[tokio::test]
async fn an_unsent_remote_check_is_refused() {
    let subscriber = Arc::new(RwLock::new(subscriber_node_with_remote_list()));
    subscriber
        .read()
        .await
        .transport
        .refuse_sends
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let reader = ClusterScopeReader::new(Arc::clone(&subscriber));

    assert!(!reader.may_read("lists", "L1", "alice", &ownership()).await);
}
