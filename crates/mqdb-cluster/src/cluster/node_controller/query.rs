// Copyright 2025-2026 LabOverWire. All rights reserved.
// SPDX-License-Identifier: AGPL-3.0-only

use super::protocol::{
    BatchReadRequest, BatchReadResponse, JsonDbOp, JsonDbRequest, QueryRequest, QueryResponse,
    QueryStatus,
};
use super::query_coordinator::QueryCoordinator;
use super::{
    ClusterMessage, ClusterTransport, NodeController, NodeId, PartitionId, PendingScatterRequest,
    ScatterListQuery,
};
use mqdb_core::types::MAX_LIST_RESULTS;

impl<T: ClusterTransport> NodeController<T> {
    pub fn query_coordinator(&self) -> &QueryCoordinator {
        &self.query_coordinator
    }

    pub fn query_coordinator_mut(&mut self) -> &mut QueryCoordinator {
        &mut self.query_coordinator
    }

    pub fn handle_query_request(
        &self,
        partition: PartitionId,
        request: &QueryRequest,
    ) -> QueryResponse {
        if self.partition_map.primary(partition) != Some(self.node_id) {
            return QueryResponse::error(request.query_id, partition, QueryStatus::NotPrimary);
        }

        let results = self.stores.query_entity(
            &request.entity,
            request.filter.as_deref(),
            request.limit,
            request.cursor.as_deref(),
        );

        match results {
            Ok((data, has_more, cursor)) => {
                QueryResponse::ok(request.query_id, partition, data, has_more, cursor)
            }
            Err(_) => QueryResponse::error(request.query_id, partition, QueryStatus::Error),
        }
    }

    pub fn handle_batch_read_request(&self, request: &BatchReadRequest) -> BatchReadResponse {
        let results = request
            .ids
            .iter()
            .map(|id| {
                let data = self.stores.get_entity(&request.entity, id);
                (id.clone(), data)
            })
            .collect();

        BatchReadResponse::new(request.request_id, request.partition, results)
    }

    pub fn check_query_complete(&mut self, query_id: u64) -> bool {
        !self.query_coordinator.has_pending(query_id)
    }

    pub fn check_query_timeouts(&mut self, now: u64) -> Vec<super::query_coordinator::QueryResult> {
        self.query_coordinator.check_timeouts(now)
    }

    pub async fn start_scatter_list_query(&mut self, query: ScatterListQuery) -> bool {
        let alive_nodes = self.heartbeat.alive_nodes();
        let remote_nodes: Vec<NodeId> = alive_nodes
            .into_iter()
            .filter(|&n| n != self.node_id)
            .collect();

        if remote_nodes.is_empty() {
            return false;
        }

        let request_id = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |elapsed| {
                u64::try_from(elapsed.as_nanos()).unwrap_or(u64::MAX)
            });

        let entity = query.entity.as_str();
        let vault_eligible = mqdb_vault::transform::is_vault_eligible(entity, &self.ownership);
        let scatter_payload: &[u8] = if vault_eligible { b"" } else { &query.payload };

        let local_results = self.handle_json_list_local(entity, scatter_payload);
        let local_items: Vec<serde_json::Value> =
            if let Ok(parsed) = serde_json::from_slice::<serde_json::Value>(&local_results) {
                parsed
                    .get("data")
                    .and_then(|d| d.as_array())
                    .cloned()
                    .unwrap_or_default()
            } else {
                Vec::new()
            };

        let pending = PendingScatterRequest {
            expected_count: remote_nodes.len(),
            received: local_items,
            client_response_topic: query.client_response_topic,
            correlation_data: query.correlation_data,
            created_at_ms: self.current_time,
            filters: query.filters,
            sorts: query.sorts,
            projection: query.projection,
            pagination: query.pagination,
            entity: entity.to_string(),
            vault_sender: query.sender,
            #[cfg(feature = "http-api")]
            continuation: None,
        };
        self.pending_scatter_requests.insert(request_id, pending);

        let scatter_response_topic = format!("_mqdb/scatter/{}/{request_id}", self.node_id.get());

        for &target_node in &remote_nodes {
            let request = JsonDbRequest {
                request_id,
                op: JsonDbOp::List,
                entity: entity.to_string(),
                id: None,
                payload: scatter_payload.to_vec(),
                response_topic: scatter_response_topic.clone(),
                correlation_data: None,
                sender: None,
                client_id: None,
                requested_owner: None,
            };

            let msg = ClusterMessage::JsonDbRequest {
                partition: PartitionId::ZERO,
                request,
            };

            if let Err(e) = self.transport.send(target_node, msg).await {
                tracing::warn!(?target_node, ?e, "failed to send scatter LIST request");
            }
        }

        tracing::debug!(
            request_id,
            entity,
            remote_count = remote_nodes.len(),
            "started scatter LIST query"
        );

        true
    }

    pub async fn handle_scatter_list_response(
        &mut self,
        request_id: u64,
        mut items: Vec<serde_json::Value>,
    ) {
        let Some(pending) = self.pending_scatter_requests.get_mut(&request_id) else {
            tracing::debug!(request_id, "scatter response for unknown request");
            return;
        };

        let sorted_capacity =
            if mqdb_vault::transform::is_vault_eligible(&pending.entity, &self.ownership) {
                None
            } else {
                Self::sorted_list_capacity(&pending.sorts, pending.pagination.as_ref())
            };
        match sorted_capacity {
            Some(capacity) => {
                let mut merged = std::mem::take(&mut pending.received);
                merged.extend(items);
                pending.received =
                    Self::keep_sorted_top(Self::dedup_list_items(merged), &pending.sorts, capacity);
            }
            None => {
                items.truncate(MAX_LIST_RESULTS);
                let remaining_capacity = MAX_LIST_RESULTS.saturating_sub(pending.received.len());
                pending
                    .received
                    .extend(items.into_iter().take(remaining_capacity));
            }
        }
        pending.expected_count = pending.expected_count.saturating_sub(1);

        if pending.expected_count == 0
            && let Some(completed) = self.pending_scatter_requests.remove(&request_id)
        {
            #[cfg(feature = "http-api")]
            if let Some(cont) = completed.continuation {
                self.complete_share_resolution(completed.received, cont)
                    .await;
                return;
            }
            let mut deduped = Self::dedup_list_items(completed.received);
            if let Some(ref vault_sender) = completed.vault_sender
                && mqdb_vault::transform::is_vault_eligible(&completed.entity, &self.ownership)
                && let Some(key_bytes) = self.vault_key_store.get(vault_sender)
                && let Some(crypto) = mqdb_vault::VaultCrypto::from_key_bytes(&key_bytes)
            {
                let skip = mqdb_vault::transform::build_vault_skip_fields(
                    &completed.entity,
                    &self.ownership,
                );
                for item in &mut deduped {
                    if let Some(id) = item.get("id").and_then(|v| v.as_str()).map(String::from)
                        && let Some(data) = item.get_mut("data")
                    {
                        mqdb_vault::transform::vault_decrypt_fields(
                            &crypto,
                            &completed.entity,
                            &id,
                            data,
                            &skip,
                        );
                    }
                }
            }

            let rows = Self::finish_list_rows(
                deduped,
                &completed.filters,
                &completed.sorts,
                completed.pagination.as_ref(),
            );

            let projected = Self::apply_list_projection(rows, completed.projection.as_deref());
            let flattened = crate::cluster::db_handler::helpers::flatten_list_items(projected);

            let result = serde_json::json!({
                "status": "ok",
                "data": flattened
            });
            let payload = serde_json::to_vec(&result).unwrap_or_default();

            self.transport
                .queue_local_response(
                    completed.client_response_topic,
                    payload,
                    0,
                    completed.correlation_data,
                )
                .await;
        }
    }

    pub(super) async fn fail_scatter_list_request(&mut self, request_id: u64, refusal: Vec<u8>) {
        let Some(pending) = self.pending_scatter_requests.remove(&request_id) else {
            tracing::debug!(request_id, "scatter refusal for unknown request");
            return;
        };
        tracing::warn!(
            request_id,
            entity = %pending.entity,
            "a node refused its part of a scatter LIST, answering with its refusal"
        );
        #[cfg(feature = "http-api")]
        if let Some(cont) = pending.continuation {
            self.transport
                .queue_local_response(cont.response_topic, refusal, 0, cont.correlation_data)
                .await;
            return;
        }
        self.transport
            .queue_local_response(
                pending.client_response_topic,
                refusal,
                0,
                pending.correlation_data,
            )
            .await;
    }

    pub(crate) fn sorted_list_capacity(
        sorts: &[mqdb_core::SortOrder],
        pagination: Option<&mqdb_core::Pagination>,
    ) -> Option<usize> {
        if sorts.is_empty() {
            return None;
        }
        let requested_end =
            pagination.map_or(usize::MAX, |page| page.offset.saturating_add(page.limit));
        Some(requested_end.min(MAX_LIST_RESULTS))
    }

    pub(crate) fn keep_sorted_top(
        mut items: Vec<serde_json::Value>,
        sorts: &[mqdb_core::SortOrder],
        capacity: usize,
    ) -> Vec<serde_json::Value> {
        Self::sort_list_items(&mut items, sorts);
        items.truncate(capacity);
        items
    }

    pub(crate) fn dedup_list_items(items: Vec<serde_json::Value>) -> Vec<serde_json::Value> {
        let mut seen_ids = std::collections::HashSet::new();
        items
            .into_iter()
            .filter(
                |item| match item.get("id").and_then(serde_json::Value::as_str) {
                    Some(id) => seen_ids.insert(id.to_string()),
                    None => true,
                },
            )
            .collect()
    }

    pub(crate) fn finish_list_rows(
        items: Vec<serde_json::Value>,
        filters: &[mqdb_core::Filter],
        sorts: &[mqdb_core::SortOrder],
        pagination: Option<&mqdb_core::Pagination>,
    ) -> Vec<serde_json::Value> {
        let mut rows: Vec<serde_json::Value> = items
            .into_iter()
            .filter(|item| {
                item.get("data")
                    .is_some_and(|data| Self::matches_filters(data, filters))
            })
            .collect();
        Self::sort_list_items(&mut rows, sorts);
        let mut paged: Vec<serde_json::Value> = match pagination {
            Some(page) => rows
                .into_iter()
                .skip(page.offset)
                .take(page.limit)
                .collect(),
            None => rows,
        };
        paged.truncate(MAX_LIST_RESULTS);
        paged
    }

    pub(crate) fn apply_list_projection(
        items: Vec<serde_json::Value>,
        projection: Option<&[String]>,
    ) -> Vec<serde_json::Value> {
        let Some(fields) = projection else {
            return items;
        };
        items
            .into_iter()
            .map(|mut item| {
                if let Some(data) = item.get("data").cloned()
                    && let Some(obj) = item.as_object_mut()
                {
                    obj.insert(
                        "data".to_string(),
                        mqdb_core::types::project_fields(data, fields),
                    );
                }
                item
            })
            .collect()
    }

    pub(crate) fn with_record_id(mut data: serde_json::Value, id: &str) -> serde_json::Value {
        if let serde_json::Value::Object(fields) = &mut data {
            fields.insert("id".to_string(), serde_json::Value::String(id.to_string()));
        }
        data
    }

    pub(crate) fn sort_list_items(
        results: &mut [serde_json::Value],
        sorts: &[mqdb_core::SortOrder],
    ) {
        if sorts.is_empty() {
            return;
        }

        results.sort_by(|a, b| {
            let a_data = a.get("data");
            let b_data = b.get("data");

            for order in sorts {
                let a_val = a_data.and_then(|d| d.get(&order.field));
                let b_val = b_data.and_then(|d| d.get(&order.field));

                let cmp = match (a_val, b_val) {
                    (Some(av), Some(bv)) => Self::compare_json_values(av, bv),
                    (Some(_), None) => std::cmp::Ordering::Greater,
                    (None, Some(_)) => std::cmp::Ordering::Less,
                    (None, None) => std::cmp::Ordering::Equal,
                };

                let cmp = match order.direction {
                    mqdb_core::SortDirection::Asc => cmp,
                    mqdb_core::SortDirection::Desc => cmp.reverse(),
                };

                if cmp != std::cmp::Ordering::Equal {
                    return cmp;
                }
            }
            std::cmp::Ordering::Equal
        });
    }

    fn compare_json_values(a: &serde_json::Value, b: &serde_json::Value) -> std::cmp::Ordering {
        use serde_json::Value;
        match (a, b) {
            (Value::Number(a_num), Value::Number(b_num)) => {
                let a_f64 = a_num.as_f64().unwrap_or(0.0);
                let b_f64 = b_num.as_f64().unwrap_or(0.0);
                a_f64
                    .partial_cmp(&b_f64)
                    .unwrap_or(std::cmp::Ordering::Equal)
            }
            (Value::String(a_str), Value::String(b_str)) => a_str.cmp(b_str),
            (Value::Bool(a_bool), Value::Bool(b_bool)) => a_bool.cmp(b_bool),
            _ => std::cmp::Ordering::Equal,
        }
    }
}
