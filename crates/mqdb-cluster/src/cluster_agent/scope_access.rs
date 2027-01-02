// Copyright 2025-2026 LabOverWire. All rights reserved.
// SPDX-License-Identifier: AGPL-3.0-only

use crate::cluster::ClusterTransport;
use crate::cluster::NodeController;
use crate::cluster::node_controller::scope_check::ScopeReadCheck;
use mqdb_agent::topic_protection::ScopeReader;
use mqdb_core::types::{OwnershipConfig, OwnershipDecision};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::RwLock;

const SCOPE_CHECK_TIMEOUT: Duration = Duration::from_secs(5);

pub(crate) struct ClusterScopeReader<T: ClusterTransport> {
    controller: Arc<RwLock<NodeController<T>>>,
}

impl<T: ClusterTransport> ClusterScopeReader<T> {
    pub(crate) fn new(controller: Arc<RwLock<NodeController<T>>>) -> Self {
        Self { controller }
    }
}

impl<T: ClusterTransport + 'static> ScopeReader for ClusterScopeReader<T> {
    fn may_read<'a>(
        &'a self,
        entity: &'a str,
        id: &'a str,
        user: &'a str,
        ownership: &'a OwnershipConfig,
    ) -> Pin<Box<dyn Future<Output = bool> + Send + 'a>> {
        Box::pin(async move {
            let owner_field = match ownership.evaluate(entity, Some(user)) {
                OwnershipDecision::Allowed => return true,
                OwnershipDecision::Derive { .. } => return false,
                OwnershipDecision::Check { owner_field, .. } => owner_field,
            };
            let check = self
                .controller
                .read()
                .await
                .start_scope_read_check(entity, id, owner_field, user)
                .await;
            match check {
                ScopeReadCheck::Decided(allowed) => allowed,
                ScopeReadCheck::Remote(reply) => {
                    matches!(
                        tokio::time::timeout(SCOPE_CHECK_TIMEOUT, reply).await,
                        Ok(Ok(true))
                    )
                }
            }
        })
    }
}
