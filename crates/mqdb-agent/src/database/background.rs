// Copyright 2025-2026 LabOverWire. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

use super::crud::DeleteExpectation;
use super::{CallerContext, Database};
use crate::consumer_group::ConsumerGroup;
use crate::outbox_processor::OutboxProcessor;
use mqdb_core::entity::Entity;
use serde_json::Value;
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::{RwLock, watch};
use tokio::task::JoinHandle;

impl Database {
    pub(super) fn spawn_background_tasks(&self) -> Vec<JoinHandle<()>> {
        let mut handles = Vec::new();

        if !self.config.spawn_background_tasks {
            return handles;
        }

        let shutdown_rx = self.shutdown_tx.subscribe();

        if self.config.outbox.enabled {
            handles.push(self.spawn_outbox_processor(&shutdown_rx));
        }

        if let Some(interval_secs) = self.config.ttl_cleanup_interval_secs {
            let db = self.clone();
            let shutdown_rx = shutdown_rx.clone();
            handles.push(tokio::spawn(async move {
                db.ttl_cleanup_task(interval_secs, shutdown_rx).await;
            }));
        }

        if self.config.shared_subscription.consumer_timeout_ms > 0 {
            handles.push(Self::spawn_consumer_timeout_cleanup(
                &self.consumer_groups,
                self.config.shared_subscription.consumer_timeout_ms,
                &shutdown_rx,
            ));
        }

        handles
    }

    fn spawn_outbox_processor(&self, shutdown_rx: &watch::Receiver<bool>) -> JoinHandle<()> {
        let pending_count = self.outbox.pending_count().unwrap_or(0);
        if pending_count > 0 {
            tracing::info!(
                pending = pending_count,
                "found pending outbox entries, starting processor"
            );
        }

        let mut processor = OutboxProcessor::new(
            Arc::clone(&self.outbox),
            Arc::clone(&self.dispatcher),
            self.config.outbox.clone(),
            shutdown_rx.clone(),
        );
        tokio::spawn(async move {
            processor.run().await;
        })
    }

    async fn ttl_cleanup_task(&self, interval_secs: u64, mut shutdown_rx: watch::Receiver<bool>) {
        let period = tokio::time::Duration::from_secs(interval_secs);
        let mut interval = tokio::time::interval_at(tokio::time::Instant::now() + period, period);

        loop {
            tokio::select! {
                _ = interval.tick() => {}
                _ = shutdown_rx.changed() => {
                    tracing::debug!("TTL cleanup task shutting down");
                    break;
                }
            }

            let now = match std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH) {
                Ok(duration) => duration.as_secs(),
                Err(e) => {
                    tracing::warn!("TTL cleanup: failed to get system time: {e}");
                    continue;
                }
            };

            self.ttl_cleanup_pass(now).await;
        }
    }

    pub(super) async fn ttl_cleanup_pass(&self, now: u64) -> usize {
        let Ok(items) = self.storage.prefix_scan(b"data/") else {
            return 0;
        };

        let mut expired = Vec::new();
        for (key, value) in items {
            let Ok(key_str) = std::str::from_utf8(&key) else {
                continue;
            };
            let parts: Vec<&str> = key_str.splitn(3, '/').collect();
            if parts.len() != 3 {
                continue;
            }
            let Ok(entity) =
                Entity::deserialize(parts[1].to_string(), parts[2].to_string(), &value)
            else {
                continue;
            };
            if let Some(expires_at) = entity.data.get("_expires_at").and_then(Value::as_u64)
                && expires_at <= now
            {
                expired.push((value, entity));
            }
        }

        let expired_count = expired.len();
        let mut reaped = 0usize;
        for (value, entity) in expired {
            if self.reap_expired(&value, &entity).await {
                reaped += 1;
            }
        }

        if expired_count > 0 {
            tracing::debug!(reaped, expired = expired_count, "TTL cleanup processed");
        }
        reaped
    }

    pub(super) async fn reap_expired(&self, stored: &[u8], entity: &Entity) -> bool {
        let ownership = Arc::clone(&self.expiry_ownership.borrow());
        let scope_config = Arc::clone(&self.expiry_scope.borrow());
        let caller = CallerContext {
            sender: None,
            client_id: None,
            scope_config: &scope_config,
        };
        match self
            .delete_expecting(
                &entity.name,
                &entity.id,
                &caller,
                &ownership,
                Some(DeleteExpectation::Stored(stored)),
            )
            .await
        {
            Ok(cascade_deleted) => {
                let removed = std::iter::once((entity.name.clone(), entity.id.clone()))
                    .chain(cascade_deleted);
                for (removed_entity, removed_id) in removed {
                    self.clear_resource_grants(&removed_entity, &removed_id, None, &ownership)
                        .await;
                }
                true
            }
            Err(e) => {
                tracing::debug!(
                    entity = %entity.name,
                    id = %entity.id,
                    err = %e,
                    "TTL cleanup: expired row not removed"
                );
                false
            }
        }
    }

    fn spawn_consumer_timeout_cleanup(
        consumer_groups: &Arc<RwLock<HashMap<String, ConsumerGroup>>>,
        timeout_ms: u64,
        shutdown_rx: &watch::Receiver<bool>,
    ) -> JoinHandle<()> {
        let consumer_groups_clone = Arc::clone(consumer_groups);
        let mut shutdown_rx_clone = shutdown_rx.clone();

        tokio::spawn(async move {
            let mut interval =
                tokio::time::interval(std::time::Duration::from_millis(timeout_ms / 2));
            loop {
                tokio::select! {
                    _ = interval.tick() => {
                        let mut groups = consumer_groups_clone.write().await;
                        for (name, group) in groups.iter_mut() {
                            let stale = group.remove_stale_members(timeout_ms);
                            if !stale.is_empty() {
                                tracing::info!(
                                    group = %name,
                                    removed = ?stale,
                                    "removed stale consumers"
                                );
                            }
                        }
                    }
                    _ = shutdown_rx_clone.changed() => {
                        tracing::debug!("heartbeat cleanup task shutting down");
                        break;
                    }
                }
            }
        })
    }
}
