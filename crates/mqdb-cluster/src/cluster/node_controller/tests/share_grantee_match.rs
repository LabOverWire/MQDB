// Copyright 2025-2026 LabOverWire. All rights reserved.
// SPDX-License-Identifier: AGPL-3.0-only

use super::*;
use mqdb_core::types::{AccessLevel, OwnershipConfig};
use serde_json::{Value, json};

fn node(id: u16) -> NodeId {
    NodeId::validated(id).unwrap()
}

async fn request(
    ctrl: &mut NodeController<MockTransport>,
    unshare: bool,
    payload: &Value,
) -> Value {
    let body = serde_json::to_vec(payload).unwrap();
    let reply = if unshare {
        ctrl.handle_unshare_local("diagrams", "d1", &body, Some("alice"))
            .await
    } else {
        ctrl.handle_share_local("diagrams", "d1", &body, Some("alice"))
            .await
    };
    serde_json::from_slice(&reply).unwrap()
}

async fn shared_diagram() -> NodeController<MockTransport> {
    let mut ctrl = create_test_controller(node(1), MockTransport::new(node(1)));
    make_all_primary(&mut ctrl, node(1));
    ctrl.set_ownership(Arc::new(OwnershipConfig::parse("diagrams=userId").unwrap()));
    let diagram = serde_json::to_vec(&json!({"userId": "alice", "title": "D"})).unwrap();
    ctrl.db_create("diagrams", "d1", &diagram, 1000)
        .await
        .unwrap();
    let grant = json!({"grantee": "bob", "grantee_key": "bob-key", "permission": "edit"});
    let reply = request(&mut ctrl, false, &grant).await;
    assert_eq!(reply["status"], "ok", "{reply}");
    assert_eq!(
        ctrl.cluster_share_level("diagrams", "d1", "bob"),
        Some(AccessLevel::Edit)
    );
    ctrl
}

#[tokio::test]
async fn s4_share_downgrade_keyed_on_the_grantee_lowers_the_level() {
    let mut ctrl = shared_diagram().await;

    let reply = request(
        &mut ctrl,
        false,
        &json!({"grantee": "bob", "permission": "view"}),
    )
    .await;

    assert_eq!(reply["data"]["permission"], "view", "{reply}");
    assert_eq!(
        ctrl.cluster_share_level("diagrams", "d1", "bob"),
        Some(AccessLevel::View),
        "after the owner set bob to view, bob must not still hold edit"
    );
}

#[tokio::test]
async fn s4_unshare_keyed_on_the_grantee_revokes_access() {
    let mut ctrl = shared_diagram().await;

    let reply = request(&mut ctrl, true, &json!({"grantee": "bob"})).await;

    assert_eq!(reply["data"]["status"], "unshared", "{reply}");
    assert_eq!(
        ctrl.cluster_share_level("diagrams", "d1", "bob"),
        None,
        "after the owner unshared bob, bob must have no access"
    );
}
