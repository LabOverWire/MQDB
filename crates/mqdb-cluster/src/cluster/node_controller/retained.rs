// Copyright 2025-2026 LabOverWire. All rights reserved.
// SPDX-License-Identifier: AGPL-3.0-only

use super::super::PartitionId;
use super::super::entity;
use super::super::protocol::{QueryRequest, QueryResponse, ReplicationWrite};
use super::super::retained_store::RetainedMessage;
use super::super::transport::{ClusterMessage, ClusterTransport};
use super::{MAX_PENDING_RETAINED_QUERIES, NodeController, RETAINED_QUERY_TIMEOUT_MS};
use bebytes::BeBytes;
use tokio::sync::oneshot;

pub(crate) struct PendingRetainedQuery {
    sender: oneshot::Sender<Vec<RetainedMessage>>,
    deadline_ms: u64,
}

impl<T: ClusterTransport> NodeController<T> {
    fn register_retained_query(&mut self) -> (u64, oneshot::Receiver<Vec<RetainedMessage>>) {
        let query_id = self.next_retained_query_id;
        self.next_retained_query_id += 1;
        if self.pending_retained_queries.len() >= MAX_PENDING_RETAINED_QUERIES
            && let Some((evicted_id, _)) = self.pending_retained_queries.pop_first()
        {
            tracing::warn!(
                query_id = evicted_id,
                "evicted oldest pending retained query"
            );
        }
        let (sender, receiver) = oneshot::channel();
        let deadline_ms = Self::current_time_ms() + u64::from(RETAINED_QUERY_TIMEOUT_MS);
        self.pending_retained_queries.insert(
            query_id,
            PendingRetainedQuery {
                sender,
                deadline_ms,
            },
        );
        (query_id, receiver)
    }

    pub fn sweep_retained_queries(&mut self, now_ms: u64) {
        self.pending_retained_queries
            .retain(|_, query| query.deadline_ms > now_ms && !query.sender.is_closed());
    }

    #[must_use]
    pub fn query_local_retained_exact(&self, topic: &str) -> Option<RetainedMessage> {
        self.stores.retained.get(topic)
    }

    #[must_use]
    pub fn query_local_retained_pattern(&self, pattern: &str) -> Vec<RetainedMessage> {
        self.stores.retained.query_matching_pattern(pattern)
    }

    #[must_use]
    pub fn is_partition_primary(&self, partition: PartitionId) -> bool {
        self.partition_map.primary(partition) == Some(self.node_id)
    }

    pub async fn start_async_retained_query(
        &mut self,
        topic: &str,
    ) -> Option<oneshot::Receiver<Vec<RetainedMessage>>> {
        let partition = super::topic_partition(topic);
        let primary = self.partition_map.primary(partition)?;

        if primary == self.node_id {
            return None;
        }

        self.sweep_retained_queries(Self::current_time_ms());
        let (query_id, rx) = self.register_retained_query();
        let request = QueryRequest::new(
            query_id,
            RETAINED_QUERY_TIMEOUT_MS,
            entity::RETAINED.to_string(),
            Some(format!("topic={topic}")),
            10,
            None,
        );

        let msg = ClusterMessage::QueryRequest { partition, request };
        if self.transport.send(primary, msg).await.is_err() {
            self.pending_retained_queries.remove(&query_id);
            return None;
        }

        tracing::debug!(
            topic,
            ?partition,
            ?primary,
            query_id,
            "started async retained query"
        );

        Some(rx)
    }

    pub async fn start_async_retained_wildcard_query(
        &mut self,
        pattern: &str,
    ) -> Vec<oneshot::Receiver<Vec<RetainedMessage>>> {
        let mut receivers = Vec::new();
        let filter = format!("pattern={pattern}");
        let mut queried_nodes = std::collections::HashSet::new();
        self.sweep_retained_queries(Self::current_time_ms());

        for partition in PartitionId::all() {
            let Some(primary) = self.partition_map.primary(partition) else {
                continue;
            };
            if primary == self.node_id || !queried_nodes.insert(primary) {
                continue;
            }

            let (query_id, rx) = self.register_retained_query();
            let request = QueryRequest::new(
                query_id,
                RETAINED_QUERY_TIMEOUT_MS,
                entity::RETAINED.to_string(),
                Some(filter.clone()),
                10000,
                None,
            );

            let msg = ClusterMessage::QueryRequest { partition, request };
            if self.transport.send(primary, msg).await.is_err() {
                self.pending_retained_queries.remove(&query_id);
                continue;
            }

            receivers.push(rx);
        }

        tracing::debug!(
            pattern,
            remote_queries = receivers.len(),
            "started async retained wildcard query"
        );

        receivers
    }

    pub fn complete_retained_query(&mut self, query_id: u64, results: Vec<RetainedMessage>) {
        if let Some(query) = self.pending_retained_queries.remove(&query_id)
            && query.sender.send(results).is_err()
        {
            tracing::debug!(query_id, "retained query answered after its caller gave up");
        }
    }

    pub(crate) fn parse_retained_query_response(response: &QueryResponse) -> Vec<RetainedMessage> {
        if !response.status.is_ok() || response.results.is_empty() {
            return Vec::new();
        }

        let mut messages = Vec::new();
        let mut offset = 0;
        while offset < response.results.len() {
            match RetainedMessage::try_from_be_bytes(&response.results[offset..]) {
                Ok((msg, consumed)) => {
                    messages.push(msg);
                    offset += consumed;
                }
                Err(_) => break,
            }
        }
        messages
    }

    pub async fn sync_retained_to_broker(&self, write: &ReplicationWrite) {
        if write.entity != entity::RETAINED {
            return;
        }
        tracing::debug!(topic = %write.id, "refreshing retained message in local broker");
        self.transport
            .queue_retained_refresh(write.id.clone())
            .await;
    }
}
