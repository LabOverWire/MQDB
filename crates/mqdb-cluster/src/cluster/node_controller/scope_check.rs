// Copyright 2025-2026 LabOverWire. All rights reserved.
// SPDX-License-Identifier: AGPL-3.0-only

use super::{ClusterMessage, ClusterTransport, JsonDbOp, JsonDbRequest, NodeController};
use crate::cluster::data_partition;
use mqdb_core::types::AccessLevel;
use serde_json::Value;
use tokio::sync::oneshot;

pub(crate) enum ScopeReadCheck {
    Decided(bool),
    Remote(oneshot::Receiver<bool>),
}

pub(crate) fn scope_check_prefix(node_id: u16) -> String {
    format!("_mqdb/scope_check/{node_id}/")
}

pub(crate) fn reply_allows_read(payload: &[u8]) -> bool {
    serde_json::from_slice::<Value>(payload)
        .ok()
        .and_then(|parsed| {
            parsed
                .get("status")
                .and_then(Value::as_str)
                .map(String::from)
        })
        .as_deref()
        == Some("ok")
}

impl<T: ClusterTransport> NodeController<T> {
    pub(crate) async fn start_scope_read_check(
        &self,
        entity: &str,
        id: &str,
        owner_field: &str,
        user: &str,
    ) -> ScopeReadCheck {
        let partition = data_partition(entity, id);
        if self.waits_for_primary_data(partition) {
            return ScopeReadCheck::Decided(false);
        }
        let map_primary = self.partition_map.primary(partition);
        if self.holds_primary_role(partition) && map_primary == Some(self.node_id) {
            return ScopeReadCheck::Decided(
                self.check_local_share_access(
                    entity,
                    id,
                    owner_field,
                    Some(user),
                    AccessLevel::View,
                )
                .is_none(),
            );
        }
        let Some(primary) = map_primary.filter(|primary| *primary != self.node_id) else {
            return ScopeReadCheck::Decided(false);
        };
        let request_id = self.pending_constraints.allocate_request_id();
        let (tx, rx) = oneshot::channel();
        self.pending_constraints.insert_scope_check(request_id, tx);
        let request = JsonDbRequest {
            request_id,
            op: JsonDbOp::Read,
            entity: entity.to_string(),
            id: Some(id.to_string()),
            payload: b"{}".to_vec(),
            response_topic: format!("{}{request_id}", scope_check_prefix(self.node_id.get())),
            correlation_data: None,
            sender: Some(user.to_string()),
            client_id: None,
            requested_owner: None,
        };
        if let Err(e) = self
            .transport
            .send(
                primary,
                ClusterMessage::JsonDbRequest { partition, request },
            )
            .await
        {
            tracing::debug!(error = %e, entity, id, "scope read check not sent");
            self.pending_constraints
                .resolve_scope_check(request_id, false);
        }
        ScopeReadCheck::Remote(rx)
    }
}
