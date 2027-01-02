// Copyright 2025-2026 LabOverWire. All rights reserved.
// SPDX-License-Identifier: AGPL-3.0-only

use super::{
    ClusterMessage, ClusterTransport, Epoch, FkCheckContinuation, FkDeleteContinuation, JsonDbOp,
    JsonDbRequest, JsonDbResponse, NodeController, NodeId, PartitionId, PendingFkDeleteWork,
    PendingFkWork, PendingUniqueWork, ReplicationError, ReplicationWrite, UniqueCheckContinuation,
    UniqueReservationParams, entity,
};
use crate::cluster::protocol::ChangeEventRecord;
use crate::cluster::protocol::{ForwardTarget, ForwardedPublish};
use crate::cluster::replication::{ReplicaRole, ReplicaState};
use crate::cluster::store_manager::outbox::{
    CascadeOutboxPayload, CascadePendingEntry, CascadeRemoteOp,
};
use crate::cluster::transport::TransportError;
use crate::cluster::{PublishRouter, RoutedPublish};
use mqdb_agent::response_limit::{fit_write_reply, too_large_response};
use mqdb_core::events::ChangeEvent;
use mqdb_core::types::{
    AccessLevel, MAX_LIST_RESULTS, OwnershipDecision, claim_owner_on_create, owner_change_refusal,
};
use serde_json::Value;
use tokio::sync::oneshot;

use crate::cluster::db_handler::helpers::{
    delete_expected_version, json_write_failure, parse_projection, update_fields,
    update_payload_error, validate_projection_against_schema,
};

const CASCADE_ACK_TIMEOUT_SECS: u64 = 5;

const TTL_REAP_MAX_PER_PASS: usize = 1024;

fn unresolved_cascade_ack() -> oneshot::Receiver<bool> {
    let (tx, rx) = oneshot::channel();
    let _ = tx.send(false);
    rx
}

pub(crate) fn spawn_cascade_ack_waiter(
    outbox: Option<crate::cluster::store_manager::outbox::ClusterOutbox>,
    operation_id: String,
    receivers: Vec<oneshot::Receiver<bool>>,
    mark_on_empty: bool,
) {
    if receivers.is_empty() {
        if mark_on_empty {
            if let Some(ob) = outbox {
                let _ = ob.mark_cascade_delivered(&operation_id);
            }
        } else {
            tracing::debug!(
                operation_id,
                "cascade has no ack receivers, leaving for retry"
            );
        }
        return;
    }
    tokio::spawn(async move {
        let timeout = tokio::time::Duration::from_secs(CASCADE_ACK_TIMEOUT_SECS);
        let mut all_ok = true;
        for rx in receivers {
            if !matches!(tokio::time::timeout(timeout, rx).await, Ok(Ok(true))) {
                all_ok = false;
                break;
            }
        }
        if all_ok {
            if let Some(ob) = outbox {
                let _ = ob.mark_cascade_delivered(&operation_id);
            }
        } else {
            tracing::warn!(operation_id, "cascade ack timeout, leaving entry for retry");
        }
    });
}

fn change_event_user_properties(event: &ChangeEvent) -> Vec<(String, String)> {
    event
        .client_id
        .as_ref()
        .map(|cid| vec![("x-origin-client-id".to_string(), cid.clone())])
        .unwrap_or_default()
}

fn without_fk_expected(op: JsonDbOp, payload: &[u8]) -> Vec<u8> {
    match serde_json::from_slice::<Value>(payload) {
        Ok(fields @ Value::Object(_))
            if matches!(op, JsonDbOp::Create | JsonDbOp::Update)
                && fields.get(mqdb_core::protocol::FK_EXPECTED_FIELD).is_some() =>
        {
            serde_json::to_vec(&mqdb_core::protocol::without_internal_fields(fields))
                .unwrap_or_else(|_| payload.to_vec())
        }
        _ => payload.to_vec(),
    }
}

pub(crate) struct ForwardedJsonRequest<'a> {
    pub(crate) op: JsonDbOp,
    pub(crate) entity: &'a str,
    pub(crate) id: Option<&'a str>,
    pub(crate) payload: &'a [u8],
    pub(crate) response_topic: &'a str,
    pub(crate) correlation_data: Option<&'a [u8]>,
    pub(crate) origin: EventOrigin<'a>,
    pub(crate) requested_owner: Option<Value>,
}

#[derive(Debug)]
pub(crate) enum FkPlanRefusal {
    TypedSetNull(String),
    Unreadable(super::db::UnreadableSchema),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DeleteRequester {
    Client,
    Cascade,
}

impl DeleteRequester {
    pub(crate) fn of_response_topic(response_topic: &str) -> Self {
        if response_topic.starts_with("_mqdb/cascade_ack/") {
            Self::Cascade
        } else {
            Self::Client
        }
    }
}

impl FkPlanRefusal {
    fn code(&self, requester: DeleteRequester) -> u16 {
        match (self, requester) {
            (Self::TypedSetNull(_), _) => 409,
            (Self::Unreadable(_), DeleteRequester::Cascade) => 503,
            (Self::Unreadable(_), DeleteRequester::Client) => super::db::UnreadableSchema::CODE,
        }
    }
}

impl std::fmt::Display for FkPlanRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::TypedSetNull(message) => f.write_str(message),
            Self::Unreadable(e) => e.fmt(f),
        }
    }
}

#[derive(Default)]
pub(crate) struct FkDeletePlan {
    effects: Vec<CascadeSideEffect>,
    remote_ops: Vec<CascadeRemoteOp>,
    cascade: Option<CascadeOutboxPayload>,
}

#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct EventOrigin<'a> {
    pub(crate) sender: Option<&'a str>,
    pub(crate) client_id: Option<&'a str>,
}

impl<'a> EventOrigin<'a> {
    pub(crate) fn new(sender: Option<&'a str>, client_id: Option<&'a str>) -> Self {
        Self { sender, client_id }
    }

    fn of(request: &'a JsonDbRequest) -> Self {
        Self::new(request.sender.as_deref(), request.client_id.as_deref())
    }
}

pub(crate) fn change_event_record(event: &ChangeEvent) -> Option<ChangeEventRecord> {
    let topic = event.event_topic(0);
    if !mqdb_core::events::is_publishable_topic(&topic) {
        tracing::debug!(
            entity = %event.entity,
            id = ?event.id,
            "change event not published: the id is not a valid topic level"
        );
        return None;
    }
    Some(ChangeEventRecord {
        topic,
        payload: serde_json::to_vec(event).unwrap_or_default(),
        user_properties: change_event_user_properties(event),
        order_key: format!("{}/{}", event.entity, event.id),
    })
}

pub(crate) enum ForwardRefusal {
    Unavailable,
    TooLarge { frame_size: usize },
}

impl ForwardRefusal {
    pub(crate) fn reply(&self) -> Vec<u8> {
        match self {
            Self::Unavailable => crate::cluster::db_handler::DbRequestHandler::json_error(
                503,
                "partition not local and forwarding failed",
            ),
            Self::TooLarge { frame_size } => {
                crate::cluster::db_handler::DbRequestHandler::json_error(
                    413,
                    &format!(
                        "request too large to forward: it needs {frame_size} bytes, over the {} byte cluster frame limit",
                        crate::cluster::quic_transport::MAX_MESSAGE_SIZE
                    ),
                )
            }
        }
    }
}

pub(crate) enum CascadeSideEffect {
    LocalDelete {
        entity: String,
        id: String,
    },
    LocalSetNull {
        entity: String,
        id: String,
        updated_data: Vec<u8>,
    },
    RemoteDelete {
        entity: String,
        id: String,
    },
    RemoteSetNull {
        entity: String,
        id: String,
        field: String,
        expected_value: String,
    },
}

fn unique_field_diffs(
    unique_fields: &[String],
    old_data: &Value,
    new_data: &Value,
) -> (Value, Value) {
    let mut new_diff = serde_json::Map::new();
    let mut old_diff = serde_json::Map::new();
    for field in unique_fields {
        let old_val = old_data.get(field);
        let new_val = new_data.get(field);
        if old_val != new_val {
            if let Some(nv) = new_val {
                new_diff.insert(field.clone(), nv.clone());
            }
            if let Some(ov) = old_val {
                old_diff.insert(field.clone(), ov.clone());
            }
        }
    }
    (Value::Object(new_diff), Value::Object(old_diff))
}

impl<T: ClusterTransport> NodeController<T> {
    pub(crate) fn compute_unique_field_diffs(
        &self,
        entity: &str,
        old_data: &Value,
        new_data: &Value,
    ) -> (Value, Value) {
        let unique_fields = self.stores.constraint_get_unique_fields(entity);
        unique_field_diffs(&unique_fields, old_data, new_data)
    }

    pub fn db_create_prepare(
        &self,
        entity_type: &str,
        id: &str,
        data: &[u8],
        timestamp_ms: u64,
    ) -> Result<(super::db::DbEntity, ReplicationWrite), super::db::DbDataStoreError> {
        self.require_primary_role(entity_type, id)?;
        self.stores
            .db_create_write(entity_type, id, data, timestamp_ms)
    }

    pub(crate) fn create_precondition(
        &self,
        entity_type: &str,
        id: &str,
    ) -> Result<(), super::db::DbDataStoreError> {
        self.require_primary_role(entity_type, id)?;
        if self.stores.db_data.contains(entity_type, id) {
            return Err(super::db::DbDataStoreError::AlreadyExists);
        }
        Ok(())
    }

    fn require_primary_role(
        &self,
        entity_type: &str,
        id: &str,
    ) -> Result<(), super::db::DbDataStoreError> {
        if self.holds_primary_role(super::db::data_partition(entity_type, id)) {
            Ok(())
        } else {
            Err(super::db::DbDataStoreError::NotPrimary)
        }
    }

    pub(crate) fn holds_primary_role(&self, partition: PartitionId) -> bool {
        self.role(partition) == ReplicaRole::Primary
    }

    pub(crate) fn waits_for_primary_data(&self, partition: PartitionId) -> bool {
        self.partition_map.primary(partition) == Some(self.node_id)
            && self.role(partition) == ReplicaRole::AwaitingSnapshot
    }

    pub(crate) fn waits_for_any_primary_data(&self) -> bool {
        PartitionId::all().any(|partition| self.waits_for_primary_data(partition))
    }

    pub(crate) fn partitions_ready(&self) -> u16 {
        let ready = PartitionId::all().filter(|partition| {
            self.partition_map.primary(*partition).is_some()
                && !self.waits_for_primary_data(*partition)
        });
        u16::try_from(ready.count()).unwrap_or(u16::MAX)
    }

    pub async fn db_create(
        &mut self,
        entity_type: &str,
        id: &str,
        data: &[u8],
        timestamp_ms: u64,
    ) -> Result<super::db::DbEntity, super::db::DbDataStoreError> {
        let (db_entity, write) = self.db_create_prepare(entity_type, id, data, timestamp_ms)?;
        self.commit_write(write, None, &[]).await?;
        Ok(db_entity)
    }

    pub fn db_update_prepare(
        &self,
        entity_type: &str,
        id: &str,
        data: &[u8],
        timestamp_ms: u64,
    ) -> Result<(super::db::DbEntity, ReplicationWrite), super::db::DbDataStoreError> {
        self.require_primary_role(entity_type, id)?;
        self.stores
            .db_update_write(entity_type, id, data, timestamp_ms)
    }

    pub async fn db_update(
        &mut self,
        entity_type: &str,
        id: &str,
        data: &[u8],
        timestamp_ms: u64,
    ) -> Result<super::db::DbEntity, super::db::DbDataStoreError> {
        let (db_entity, write) = self.db_update_prepare(entity_type, id, data, timestamp_ms)?;
        self.commit_write(write, None, &[]).await?;
        Ok(db_entity)
    }

    pub fn db_delete_prepare(
        &self,
        entity_type: &str,
        id: &str,
    ) -> Result<(super::db::DbEntity, ReplicationWrite), super::db::DbDataStoreError> {
        self.require_primary_role(entity_type, id)?;
        self.stores.db_delete_write(entity_type, id)
    }

    pub async fn db_delete(
        &mut self,
        entity_type: &str,
        id: &str,
    ) -> Result<super::db::DbEntity, super::db::DbDataStoreError> {
        let (db_entity, write) = self.db_delete_prepare(entity_type, id)?;
        self.commit_write(write, None, &[]).await?;
        Ok(db_entity)
    }

    async fn commit_write(
        &mut self,
        write: ReplicationWrite,
        event: Option<ChangeEventRecord>,
        extra_outbox: &[(Vec<u8>, Vec<u8>)],
    ) -> Result<(), super::db::DbDataStoreError> {
        self.write_or_forward_with_event(write, event, extra_outbox)
            .await
            .map_err(|error| match error {
                ReplicationError::NotPrimary => super::db::DbDataStoreError::NotPrimary,
                ReplicationError::TooManyPending
                | ReplicationError::QuorumFailed
                | ReplicationError::Timeout
                | ReplicationError::StoreFailed => super::db::DbDataStoreError::StoreFailed,
                ReplicationError::TooLarge { frame_size } => {
                    super::db::DbDataStoreError::TooLarge { frame_size }
                }
            })
    }

    pub async fn db_commit(
        &mut self,
        write: ReplicationWrite,
        event: &ChangeEvent,
    ) -> Result<(), super::db::DbDataStoreError> {
        self.commit_write(write, change_event_record(event), &[])
            .await
    }

    pub(crate) async fn commit_delete_with_change_event(
        &mut self,
        write: ReplicationWrite,
        event: &ChangeEvent,
        data: &Value,
        cascade: Option<&CascadeOutboxPayload>,
    ) -> Result<(), super::db::DbDataStoreError> {
        match cascade {
            Some(cascade) => self.db_commit_with_cascade(write, event, cascade).await?,
            None => self.db_commit(write, event).await?,
        }
        self.release_unique_for_deleted_record(&event.entity, &event.id, data)
            .await;
        if self.ownership.owner_field(&event.entity).is_some()
            && let Err(e) = self
                .clear_all_resource_grants(&event.entity, &event.id)
                .await
        {
            tracing::warn!(entity = %event.entity, id = %event.id, %e, "grants of a deleted resource not removed");
        }
        Ok(())
    }

    pub(crate) async fn db_commit_with_cascade(
        &mut self,
        write: ReplicationWrite,
        event: &ChangeEvent,
        cascade: &CascadeOutboxPayload,
    ) -> Result<(), super::db::DbDataStoreError> {
        self.commit_write(
            write,
            change_event_record(event),
            &[(cascade.key.clone(), cascade.value.clone())],
        )
        .await
    }

    pub(crate) async fn db_create_with_event(
        &mut self,
        entity_type: &str,
        id: &str,
        data_bytes: &[u8],
        data: Value,
        now_ms: u64,
        origin: EventOrigin<'_>,
    ) -> Result<super::db::DbEntity, super::db::DbDataStoreError> {
        let (db_entity, write) = self.db_create_prepare(entity_type, id, data_bytes, now_ms)?;
        let event = self.change_event(
            ChangeEvent::create(
                entity_type.to_string(),
                db_entity.id_str().to_string(),
                data,
            ),
            origin,
        );
        self.db_commit(write, &event).await?;
        Ok(db_entity)
    }

    pub(crate) async fn db_update_with_event(
        &mut self,
        entity_type: &str,
        id: &str,
        data_bytes: &[u8],
        data: Value,
        now_ms: u64,
        origin: EventOrigin<'_>,
    ) -> Result<super::db::DbEntity, super::db::DbDataStoreError> {
        let (db_entity, write) = self.db_update_prepare(entity_type, id, data_bytes, now_ms)?;
        let event = self.change_event(
            ChangeEvent::update(
                entity_type.to_string(),
                db_entity.id_str().to_string(),
                data,
            ),
            origin,
        );
        self.db_commit(write, &event).await?;
        Ok(db_entity)
    }

    #[must_use]
    pub fn db_get(&self, entity_type: &str, id: &str) -> Option<super::db::DbEntity> {
        self.stores.db_get(entity_type, id)
    }

    pub(crate) fn current_record(&self, entity_type: &str, id: &str) -> Option<Value> {
        self.db_get(entity_type, id).map(|existing| {
            serde_json::from_slice(&existing.data).unwrap_or(Value::Object(serde_json::Map::new()))
        })
    }

    pub(crate) fn rebased_update(
        &self,
        entity_type: &str,
        id: &str,
        update: &super::PendingUpdate,
    ) -> Result<Value, Vec<u8>> {
        update
            .apply_to(self.current_record(entity_type, id))
            .map_err(|refusal| Self::json_error(refusal.code(), &refusal.message(entity_type, id)))
    }

    #[must_use]
    pub fn db_list(&self, entity_type: &str) -> Vec<super::db::DbEntity> {
        self.stores.db_list(entity_type)
    }

    #[must_use]
    pub fn db_list_primary_only(&self, entity_type: &str) -> Vec<super::db::DbEntity> {
        self.stores
            .db_list(entity_type)
            .into_iter()
            .filter(|e| self.is_primary_for_partition(e.partition()))
            .collect()
    }

    pub async fn schema_register(
        &mut self,
        entity: &str,
        schema_data: &[u8],
    ) -> Result<super::db::ClusterSchema, super::db::SchemaStoreError> {
        let schema = self
            .stores
            .db_schema
            .prepare_register(entity, schema_data)?;
        let write = ReplicationWrite::new(
            PartitionId::ZERO,
            super::protocol::Operation::Insert,
            Epoch::ZERO,
            0,
            entity::DB_SCHEMA.to_string(),
            entity.to_string(),
            super::db::SchemaStore::serialize(&schema),
        );
        self.broadcast_write(&write)
            .await
            .map_err(|_| super::db::SchemaStoreError::StoreFailed)?;
        Ok(schema)
    }

    pub async fn schema_update(
        &mut self,
        entity: &str,
        schema_data: &[u8],
    ) -> Result<super::db::ClusterSchema, super::db::SchemaStoreError> {
        let schema = self.stores.db_schema.prepare_update(entity, schema_data)?;
        let write = ReplicationWrite::new(
            PartitionId::ZERO,
            super::protocol::Operation::Update,
            Epoch::ZERO,
            0,
            entity::DB_SCHEMA.to_string(),
            entity.to_string(),
            super::db::SchemaStore::serialize(&schema),
        );
        self.broadcast_write(&write)
            .await
            .map_err(|_| super::db::SchemaStoreError::StoreFailed)?;
        Ok(schema)
    }

    #[must_use]
    pub fn schema_get(&self, entity: &str) -> Option<super::db::ClusterSchema> {
        self.stores.schema_get(entity)
    }

    #[must_use]
    pub fn schema_list(&self) -> Vec<super::db::ClusterSchema> {
        self.stores.schema_list()
    }

    #[must_use]
    pub fn schema_is_valid_for_write(&self, entity: &str) -> bool {
        self.stores.schema_is_valid_for_write(entity)
    }

    pub async fn constraint_add(
        &mut self,
        constraint: &super::db::ClusterConstraint,
    ) -> Result<(), super::db::ConstraintStoreError> {
        let write = self.stores.constraint_add_replicated(constraint)?;
        self.broadcast_write(&write)
            .await
            .map_err(|_| super::db::ConstraintStoreError::StoreFailed)
    }

    pub async fn constraint_remove(
        &mut self,
        entity: &str,
        name: &str,
    ) -> Result<(), super::db::ConstraintStoreError> {
        let write = self.stores.constraint_remove_replicated(entity, name)?;
        self.broadcast_write(&write)
            .await
            .map_err(|_| super::db::ConstraintStoreError::StoreFailed)
    }

    #[must_use]
    pub fn constraint_list(&self, entity: &str) -> Vec<super::db::ClusterConstraint> {
        self.stores.constraint_list(entity)
    }

    #[must_use]
    pub fn constraint_list_all(&self) -> Vec<super::db::ClusterConstraint> {
        self.stores.constraint_list_all()
    }

    #[must_use]
    pub fn constraint_get_unique_fields(&self, entity: &str) -> Vec<String> {
        self.stores.constraint_get_unique_fields(entity)
    }

    async fn reply_to_json_db_request(
        &self,
        from: NodeId,
        request: &JsonDbRequest,
        payload: Vec<u8>,
    ) {
        let response = JsonDbResponse::new(
            request.request_id,
            payload,
            request.response_topic.clone(),
            request.correlation_data.clone(),
        );
        self.send_json_db_reply(from, response).await;
    }

    pub(crate) async fn handle_json_db_request(
        &mut self,
        from: NodeId,
        partition: PartitionId,
        request: &JsonDbRequest,
    ) -> Option<super::PendingConstraintWork> {
        let internal_shares_scatter =
            request.op == JsonDbOp::List && request.response_topic.starts_with("_mqdb/scatter/");
        if request.entity == mqdb_core::types::SHARES_ENTITY
            && !internal_shares_scatter
            && matches!(
                request.op,
                JsonDbOp::Create
                    | JsonDbOp::Read
                    | JsonDbOp::Update
                    | JsonDbOp::Delete
                    | JsonDbOp::List
            )
        {
            self.reply_to_json_db_request(
                from,
                request,
                Self::json_error(403, "direct access to shares is not permitted"),
            )
            .await;
            return None;
        }

        if let Some(err) = Self::forwarded_payload_error(request) {
            self.reply_to_json_db_request(from, request, err).await;
            return None;
        }

        if matches!(
            request.op,
            JsonDbOp::Create | JsonDbOp::Update | JsonDbOp::Delete
        ) && !self.holds_primary_role(partition)
        {
            self.reply_to_json_db_request(
                from,
                request,
                json_write_failure(super::db::DbDataStoreError::NotPrimary),
            )
            .await;
            return None;
        }

        if let Some(err) = self.check_forwarded_ownership(request) {
            self.reply_to_json_db_request(from, request, err).await;
            return None;
        }

        let (response_payload, pending) = match request.op {
            JsonDbOp::Read => {
                let id = request.id.as_deref().unwrap_or("");
                (
                    self.handle_json_read_local(&request.entity, id, &request.payload),
                    None,
                )
            }
            JsonDbOp::Update => {
                let id = request.id.as_deref().unwrap_or("");
                self.handle_json_update_local(&request.entity, id, &request.payload, request, from)
                    .await
            }
            JsonDbOp::Delete => {
                let id = request.id.as_deref().unwrap_or("");
                self.handle_json_delete_local(&request.entity, id, request, from)
                    .await
            }
            JsonDbOp::Create => {
                self.handle_json_create_local(
                    partition,
                    &request.entity,
                    &request.payload,
                    request,
                    from,
                )
                .await
            }
            JsonDbOp::List => (
                self.handle_json_list_local(&request.entity, &request.payload),
                None,
            ),
            JsonDbOp::Share => {
                let id = request.id.as_deref().unwrap_or("");
                (
                    self.handle_share_local(
                        &request.entity,
                        id,
                        &request.payload,
                        request.sender.as_deref(),
                    )
                    .await,
                    None,
                )
            }
            JsonDbOp::Unshare => {
                let id = request.id.as_deref().unwrap_or("");
                (
                    self.handle_unshare_local(
                        &request.entity,
                        id,
                        &request.payload,
                        request.sender.as_deref(),
                    )
                    .await,
                    None,
                )
            }
            JsonDbOp::Shares => {
                let id = request.id.as_deref().unwrap_or("");
                (
                    self.handle_shares_local(&request.entity, id, request.sender.as_deref()),
                    None,
                )
            }
            JsonDbOp::Shared => (
                Self::json_error(500, "shared is resolved on the client node"),
                None,
            ),
        };

        if let Some(pending) = pending {
            return Some(pending);
        }

        if !request.response_topic.is_empty() {
            let reply = |payload| {
                ClusterMessage::JsonDbResponse(JsonDbResponse::new(
                    request.request_id,
                    payload,
                    request.response_topic.clone(),
                    request.correlation_data.clone(),
                ))
            };
            let response_payload = match request.op {
                JsonDbOp::Create
                | JsonDbOp::Update
                | JsonDbOp::Delete
                | JsonDbOp::Share
                | JsonDbOp::Unshare => fit_write_reply(
                    response_payload,
                    &request.response_topic,
                    request.correlation_data.as_deref(),
                ),
                JsonDbOp::Read | JsonDbOp::List | JsonDbOp::Shares | JsonDbOp::Shared => {
                    response_payload
                }
            };
            if let Err(TransportError::MessageTooLarge { size, max }) =
                self.transport.send(from, reply(response_payload)).await
            {
                tracing::warn!(to = from.get(), size, max, "reply too large for one frame");
                let _ = self
                    .transport
                    .send(from, reply(too_large_response(size, max)))
                    .await;
            }
        }

        None
    }

    pub(crate) async fn handle_json_db_response(&mut self, response: &JsonDbResponse) {
        let scatter_prefix = format!("_mqdb/scatter/{}/", self.node_id.get());
        let cascade_prefix = format!("_mqdb/cascade_ack/{}/", self.node_id.get());

        tracing::debug!(
            response_topic = %response.response_topic,
            scatter_prefix = %scatter_prefix,
            pending_count = self.pending_scatter_requests.len(),
            "received JsonDbResponse"
        );

        if let Some(request_id_str) = response.response_topic.strip_prefix(&scatter_prefix)
            && let Ok(request_id) = request_id_str.parse::<u64>()
        {
            tracing::debug!(request_id, "matched scatter response");
            let items: Option<Vec<serde_json::Value>> =
                serde_json::from_slice::<serde_json::Value>(&response.payload)
                    .ok()
                    .and_then(|parsed| parsed.get("data").and_then(|d| d.as_array()).cloned());
            match items {
                Some(items) => self.handle_scatter_list_response(request_id, items).await,
                None => {
                    self.fail_scatter_list_request(request_id, response.payload.clone())
                        .await;
                }
            }
            return;
        }

        if let Some(request_id_str) = response
            .response_topic
            .strip_prefix(&super::scope_check::scope_check_prefix(self.node_id.get()))
            && let Ok(request_id) = request_id_str.parse::<u64>()
        {
            self.pending_constraints.resolve_scope_check(
                request_id,
                super::scope_check::reply_allows_read(&response.payload),
            );
            return;
        }

        if let Some(request_id_str) = response.response_topic.strip_prefix(&cascade_prefix)
            && let Ok(request_id) = request_id_str.parse::<u64>()
        {
            let refused = serde_json::from_slice::<Value>(&response.payload)
                .ok()
                .and_then(|parsed| parsed.get("code").and_then(Value::as_u64))
                == Some(503);
            tracing::debug!(request_id, refused, "matched cascade ack response");
            self.pending_constraints
                .resolve_cascade_ack(request_id, !refused);
            return;
        }

        let payload =
            if let Some(pending) = self.pending_vault_decrypts.remove(&response.request_id) {
                self.vault_decrypt_forwarded_response(
                    response.payload.clone(),
                    &pending.entity,
                    &pending.op,
                    &pending.sender,
                )
            } else {
                response.payload.clone()
            };

        self.transport
            .queue_local_response(
                response.response_topic.clone(),
                payload,
                0,
                response.correlation_data.clone(),
            )
            .await;
    }

    fn vault_decrypt_forwarded_response(
        &self,
        payload: Vec<u8>,
        entity: &str,
        op: &str,
        sender: &str,
    ) -> Vec<u8> {
        let Some(key_bytes) = self.vault_key_store.get(sender) else {
            return payload;
        };
        let Some(crypto) = mqdb_vault::VaultCrypto::from_key_bytes(&key_bytes) else {
            return payload;
        };
        let skip = mqdb_vault::transform::build_vault_skip_fields(entity, &self.ownership);
        let Ok(mut parsed) = serde_json::from_slice::<serde_json::Value>(&payload) else {
            return payload;
        };

        match op {
            "create" | "read" | "update" => {
                if let Some(data) = parsed.get_mut("data") {
                    let id = data.get("id").and_then(|v| v.as_str()).map(String::from);
                    if let Some(id) = id {
                        mqdb_vault::transform::vault_decrypt_fields(
                            &crypto, entity, &id, data, &skip,
                        );
                    }
                }
            }
            _ => {}
        }
        serde_json::to_vec(&parsed).unwrap_or(payload)
    }

    fn forwarded_payload_error(request: &JsonDbRequest) -> Option<Vec<u8>> {
        let message = match request.op {
            JsonDbOp::Update => update_payload_error(&request.payload),
            JsonDbOp::Delete => delete_expected_version(&request.payload).err(),
            _ => None,
        }?;
        Some(Self::json_error(400, &message))
    }

    fn check_forwarded_ownership(&self, request: &JsonDbRequest) -> Option<Vec<u8>> {
        let OwnershipDecision::Check {
            owner_field,
            sender: uid,
        } = self
            .ownership
            .evaluate(&request.entity, request.sender.as_deref())
        else {
            return None;
        };
        let id = request.id.as_deref()?;
        if !matches!(
            request.op,
            JsonDbOp::Read | JsonDbOp::Update | JsonDbOp::Delete
        ) {
            return None;
        }
        let Some(existing) = self.stores.db_get(&request.entity, id) else {
            return Some(Self::json_error(
                404,
                &format!("entity not found: {} id={id}", request.entity),
            ));
        };
        let Ok(data) = serde_json::from_slice::<serde_json::Value>(&existing.data) else {
            return Some(Self::json_error(403, "permission denied"));
        };
        let is_owner = data.get(owner_field).and_then(serde_json::Value::as_str) == Some(uid);
        if !is_owner {
            let required = match request.op {
                JsonDbOp::Read => AccessLevel::View,
                JsonDbOp::Update => AccessLevel::Edit,
                _ => return Some(Self::json_error(403, "permission denied")),
            };
            if !self
                .cluster_share_level(&request.entity, id, uid)
                .is_some_and(|granted| granted >= required)
            {
                return Some(Self::json_error(403, "permission denied"));
            }
        }
        if request.op != JsonDbOp::Update {
            return None;
        }
        request
            .requested_owner
            .as_ref()
            .and_then(|requested| Self::owner_change_refused(&data, owner_field, requested))
            .or_else(|| {
                self.refuse_owner_change_in_payload(
                    &request.entity,
                    id,
                    owner_field,
                    &request.payload,
                )
            })
    }

    fn owner_change_refused(
        stored: &Value,
        owner_field: &str,
        requested: &Value,
    ) -> Option<Vec<u8>> {
        owner_change_refusal(stored, owner_field, requested)
            .map(|message| Self::json_error(403, &message))
    }

    pub(crate) fn refuse_owner_change_in_payload(
        &self,
        entity: &str,
        id: &str,
        owner_field: &str,
        payload: &[u8],
    ) -> Option<Vec<u8>> {
        let fields = serde_json::from_slice::<Value>(payload).ok()?;
        let requested = fields.get(owner_field)?;
        let record = self.stores.db_get(entity, id)?;
        let stored = serde_json::from_slice::<Value>(&record.data).unwrap_or(Value::Null);
        Self::owner_change_refused(&stored, owner_field, requested)
    }

    fn handle_json_read_local(&self, entity: &str, id: &str, payload: &[u8]) -> Vec<u8> {
        let projection = parse_projection(payload);

        match self.stores.db_get(entity, id) {
            Some(db_entity) => {
                if let Some(ref fields) = projection
                    && let Some(cluster_schema) = self.stores.schema_get(entity)
                    && let Some((code, message)) =
                        validate_projection_against_schema(&cluster_schema, fields)
                {
                    return Self::json_error(code, &message);
                }
                let data_json: serde_json::Value =
                    serde_json::from_slice(&db_entity.data).unwrap_or(serde_json::Value::Null);
                let data_json = if let Some(ref fields) = projection {
                    mqdb_core::types::project_fields(data_json, fields)
                } else {
                    data_json
                };
                crate::cluster::db_handler::helpers::json_ok_with_id(db_entity.id_str(), &data_json)
            }
            None => Self::json_error(404, &format!("entity not found: {entity} id={id}")),
        }
    }

    async fn handle_json_update_local(
        &mut self,
        entity: &str,
        id: &str,
        payload: &[u8],
        request: &JsonDbRequest,
        from: NodeId,
    ) -> (Vec<u8>, Option<super::PendingConstraintWork>) {
        let mut data = match update_fields(payload) {
            Ok(v) => v,
            Err(message) => return (Self::json_error(400, &message), None),
        };

        let fk_expected = data
            .as_object_mut()
            .and_then(|obj| obj.remove(mqdb_core::protocol::FK_EXPECTED_FIELD))
            .filter(|_| request.response_topic.starts_with("_mqdb/cascade_ack/"))
            .and_then(|v| v.as_str().map(String::from));

        let expected_version = match mqdb_core::protocol::take_expected_version(&mut data) {
            Ok(v) => v,
            Err(e) => return (Self::json_error(400, &e.to_string()), None),
        };

        let Some(old_data) = self.current_record(entity, id) else {
            return (
                Self::json_error(404, &format!("entity not found: {entity} id={id}")),
                None,
            );
        };

        let update = super::PendingUpdate::new(id, &old_data, data, expected_version);
        let merged_data = match update.apply_to(Some(old_data.clone())) {
            Ok(merged) => merged,
            Err(refusal) => {
                return (
                    Self::json_error(refusal.code(), &refusal.message(entity, id)),
                    None,
                );
            }
        };

        if let Some(ref expected) = fk_expected
            && let Some((field, value)) = expected.split_once('=')
        {
            let current_fk = old_data
                .get(field)
                .and_then(super::fk::extract_fk_string_value);
            if current_fk.as_deref() != Some(value) {
                tracing::debug!(
                    entity,
                    id,
                    field,
                    expected = value,
                    actual = ?current_fk,
                    "skipping set-null: FK field was updated since cascade"
                );
                return (
                    crate::cluster::db_handler::helpers::json_ok_with_id(id, &old_data),
                    None,
                );
            }
        }

        let now_ms = Self::current_time_ms();
        let request_id = uuid::Uuid::new_v4().to_string();
        let partition = super::super::db::data_partition(entity, id);

        let fk_result = match self.start_fk_existence_check(entity, &merged_data).await {
            Ok(r) => r,
            Err(msg) => return (Self::json_error(409, &msg), None),
        };

        if !fk_result.pending_remote.is_empty() {
            let (new_diff, old_diff) =
                self.compute_unique_field_diffs(entity, &old_data, &merged_data);
            return (
                Vec::new(),
                Some(super::PendingConstraintWork::Fk(PendingFkWork {
                    pending_checks: fk_result.pending_remote,
                    continuation: FkCheckContinuation::UpdateFromNodeController {
                        from,
                        response_request_id: request.request_id,
                        entity: entity.to_string(),
                        id: id.to_string(),
                        update,
                        partition,
                        request_id,
                        new_diff,
                        old_diff,
                        sender: request.sender.clone(),
                        client_id: request.client_id.clone(),
                        response_topic: request.response_topic.clone(),
                        correlation_data: request.correlation_data.clone(),
                    },
                })),
            );
        }

        let (new_diff, old_diff) = self.compute_unique_field_diffs(entity, &old_data, &merged_data);
        let has_unique_changes = new_diff.as_object().is_some_and(|m| !m.is_empty());

        if has_unique_changes {
            match self
                .start_unique_constraint_check(
                    entity,
                    id,
                    &new_diff,
                    partition,
                    &request_id,
                    now_ms,
                )
                .await
            {
                Err(failure) => {
                    return (
                        Self::json_error(failure.http_code(), &failure.message()),
                        None,
                    );
                }
                Ok(phase1) => {
                    if !phase1.pending_remote.is_empty() || !phase1.pending_quorum.is_empty() {
                        return (
                            Vec::new(),
                            Some(super::PendingConstraintWork::Unique(PendingUniqueWork {
                                phase1,
                                continuation: UniqueCheckContinuation::UpdateFromNodeController {
                                    from,
                                    response_request_id: request.request_id,
                                    entity: entity.to_string(),
                                    id: id.to_string(),
                                    update,
                                    partition,
                                    request_id,
                                    now_ms,
                                    new_diff,
                                    old_diff,
                                    sender: request.sender.clone(),
                                    client_id: request.client_id.clone(),
                                    response_topic: request.response_topic.clone(),
                                    correlation_data: request.correlation_data.clone(),
                                },
                            })),
                        );
                    }
                }
            }
        }

        let data_bytes = serde_json::to_vec(&merged_data).unwrap_or_default();

        let result = match self
            .db_update_with_event(
                entity,
                id,
                &data_bytes,
                merged_data.clone(),
                now_ms,
                EventOrigin::of(request),
            )
            .await
        {
            Ok(db_entity) => {
                if has_unique_changes {
                    self.commit_unique_constraints(entity, &new_diff, &request_id)
                        .await;
                    self.release_unique_constraints(entity, id, &old_diff, partition, id, now_ms)
                        .await;
                }
                crate::cluster::db_handler::helpers::json_ok_with_id(
                    db_entity.id_str(),
                    &merged_data,
                )
            }
            Err(error) => {
                if has_unique_changes {
                    self.release_unique_constraints(
                        entity,
                        id,
                        &new_diff,
                        partition,
                        &request_id,
                        now_ms,
                    )
                    .await;
                }
                crate::cluster::db_handler::helpers::json_record_write_failure(entity, id, error)
            }
        };

        (result, None)
    }

    async fn handle_json_delete_local(
        &mut self,
        entity: &str,
        id: &str,
        request: &JsonDbRequest,
        from: NodeId,
    ) -> (Vec<u8>, Option<super::PendingConstraintWork>) {
        let expected_version = match delete_expected_version(&request.payload) {
            Ok(v) => v,
            Err(msg) => return (Self::json_error(400, &msg), None),
        };
        if let Err(refusal) = self.delete_precondition(entity, id, expected_version) {
            return (refusal, None);
        }

        let (local_results, pending_remote) = match self
            .start_fk_reverse_lookup(entity, id, request.sender.as_deref())
            .await
        {
            Ok(pair) => pair,
            Err(msg) => return (Self::json_error(409, &msg), None),
        };

        if !pending_remote.is_empty() {
            return (
                Vec::new(),
                Some(super::PendingConstraintWork::FkDelete(
                    PendingFkDeleteWork {
                        local_results,
                        pending_lookups: pending_remote,
                        continuation: FkDeleteContinuation::DeleteFromNodeController {
                            from,
                            response_request_id: request.request_id,
                            entity: entity.to_string(),
                            id: id.to_string(),
                            expected_version,
                            sender: request.sender.clone(),
                            client_id: request.client_id.clone(),
                            response_topic: request.response_topic.clone(),
                            correlation_data: request.correlation_data.clone(),
                        },
                    },
                )),
            );
        }

        let all_results = match self.collect_local_cascade(
            entity,
            id,
            local_results,
            request.sender.as_deref(),
        ) {
            Ok(results) => results,
            Err(msg) => return (Self::json_error(409, &msg), None),
        };
        let origin = EventOrigin::of(request);
        let requester = DeleteRequester::of_response_topic(&request.response_topic);
        let plan = match self.plan_fk_delete(entity, id, &all_results, origin, requester) {
            Ok(plan) => plan,
            Err(payload) => return (payload, None),
        };
        (
            self.execute_json_delete(entity, id, &plan, origin).await,
            None,
        )
    }

    async fn execute_json_delete(
        &mut self,
        entity: &str,
        id: &str,
        plan: &FkDeletePlan,
        origin: EventOrigin<'_>,
    ) -> Vec<u8> {
        match self
            .delete_record_replicated(entity, id, plan, origin)
            .await
        {
            Ok(()) => {
                let result = serde_json::json!({
                    "status": "ok",
                    "data": {"id": id, "deleted": true}
                });
                serde_json::to_vec(&result).unwrap_or_default()
            }
            Err(super::db::DbDataStoreError::NotFound) => {
                Self::json_error(404, &format!("entity not found: {entity} id={id}"))
            }
            Err(error) => json_write_failure(error),
        }
    }

    pub(crate) async fn delete_record_replicated(
        &mut self,
        entity: &str,
        id: &str,
        plan: &FkDeletePlan,
        origin: EventOrigin<'_>,
    ) -> Result<(), super::db::DbDataStoreError> {
        let (db_entity, write) = self.db_delete_prepare(entity, id)?;
        let data: Value = serde_json::from_slice(&db_entity.data).unwrap_or(Value::Null);
        let event = self.change_event(
            ChangeEvent::delete(entity.to_string(), id.to_string(), data.clone()),
            origin,
        );
        self.commit_delete_with_change_event(write, &event, &data, plan.cascade.as_ref())
            .await?;
        let ack_receivers = self.run_fk_delete_plan(plan, origin).await;
        if let Some(cas) = plan.cascade.as_ref() {
            spawn_cascade_ack_waiter(
                self.stores.cluster_outbox().cloned(),
                cas.operation_id.clone(),
                ack_receivers,
                true,
            );
        }
        Ok(())
    }

    pub(crate) async fn reap_expired_ttl(&mut self, now_secs: u64) -> usize {
        let expired: Vec<(String, String)> = self
            .stores
            .db_data
            .scan_expired_ttl(now_secs)
            .into_iter()
            .filter(|(entity, id)| {
                self.holds_primary_role(crate::cluster::db::data_partition(entity, id))
            })
            .take(TTL_REAP_MAX_PER_PASS)
            .collect();
        let mut reaped = 0usize;
        for (entity, id) in expired {
            if self
                .delete_record_replicated(
                    &entity,
                    &id,
                    &FkDeletePlan::default(),
                    EventOrigin::default(),
                )
                .await
                .is_ok()
            {
                reaped += 1;
            }
        }
        reaped
    }

    pub(crate) fn plan_fk_delete(
        &self,
        entity: &str,
        id: &str,
        results: &[super::fk::FkReverseLookupResult],
        origin: EventOrigin<'_>,
        requester: DeleteRequester,
    ) -> Result<FkDeletePlan, Vec<u8>> {
        self.require_primary_role(entity, id)
            .map_err(json_write_failure)?;
        let effects = self
            .prepare_fk_side_effects(results)
            .map_err(|refusal| Self::json_error(refusal.code(requester), &refusal.to_string()))?;
        let remote_ops: Vec<CascadeRemoteOp> = effects
            .iter()
            .filter_map(|effect| match effect {
                CascadeSideEffect::RemoteDelete { entity, id } => Some(CascadeRemoteOp::Delete {
                    entity: entity.clone(),
                    id: id.clone(),
                    sender: origin.sender.map(String::from),
                }),
                CascadeSideEffect::RemoteSetNull {
                    entity,
                    id,
                    field,
                    expected_value,
                } => Some(CascadeRemoteOp::SetNull {
                    entity: entity.clone(),
                    id: id.clone(),
                    field: field.clone(),
                    expected_value: expected_value.clone(),
                }),
                CascadeSideEffect::LocalDelete { .. } | CascadeSideEffect::LocalSetNull { .. } => {
                    None
                }
            })
            .collect();
        let cascade = (!remote_ops.is_empty())
            .then(|| CascadeOutboxPayload::new(uuid::Uuid::new_v4().to_string(), &remote_ops));
        Ok(FkDeletePlan {
            effects,
            remote_ops,
            cascade,
        })
    }

    pub(crate) fn prepare_fk_side_effects(
        &self,
        results: &[super::fk::FkReverseLookupResult],
    ) -> Result<Vec<CascadeSideEffect>, FkPlanRefusal> {
        use crate::cluster::db::{OnDeleteAction, data_partition};
        let mut effects = Vec::new();
        for r in results {
            match r.on_delete {
                OnDeleteAction::Restrict => {}
                OnDeleteAction::Cascade => {
                    for child_id in &r.referencing_ids {
                        if self.holds_primary_role(data_partition(&r.source_entity, child_id)) {
                            effects.push(CascadeSideEffect::LocalDelete {
                                entity: r.source_entity.clone(),
                                id: child_id.clone(),
                            });
                        } else {
                            effects.push(CascadeSideEffect::RemoteDelete {
                                entity: r.source_entity.clone(),
                                id: child_id.clone(),
                            });
                        }
                    }
                    if !r.cross_owned_ids.is_empty() {
                        self.reject_typed_set_null(&r.source_entity, &r.source_field)?;
                    }
                    for cross_id in &r.cross_owned_ids {
                        self.push_set_null_effect(&mut effects, r, cross_id);
                    }
                }
                OnDeleteAction::SetNull => {
                    if !r.referencing_ids.is_empty() {
                        self.reject_typed_set_null(&r.source_entity, &r.source_field)?;
                    }
                    for child_id in &r.referencing_ids {
                        self.push_set_null_effect(&mut effects, r, child_id);
                    }
                }
            }
        }
        Ok(effects)
    }

    fn reject_typed_set_null(&self, entity: &str, field: &str) -> Result<(), FkPlanRefusal> {
        let Some(cluster_schema) = self.schema_get(entity) else {
            return Ok(());
        };
        let schema = cluster_schema.parsed().map_err(FkPlanRefusal::Unreadable)?;
        if let Some(field_def) = schema.fields.get(field)
            && field_def.field_type != mqdb_core::schema::FieldType::Null
        {
            return Err(FkPlanRefusal::TypedSetNull(format!(
                "on_delete=set_null would write null into typed field '{field}' of '{entity}'; delete blocked"
            )));
        }
        Ok(())
    }

    fn push_set_null_effect(
        &self,
        effects: &mut Vec<CascadeSideEffect>,
        r: &super::fk::FkReverseLookupResult,
        child_id: &str,
    ) {
        use crate::cluster::db::data_partition;
        if self.holds_primary_role(data_partition(&r.source_entity, child_id)) {
            let Some(existing) = self.db_get(&r.source_entity, child_id) else {
                return;
            };
            let Ok(mut data) = serde_json::from_slice::<serde_json::Value>(&existing.data) else {
                return;
            };
            if let Some(obj) = data.as_object_mut() {
                obj.insert(r.source_field.clone(), serde_json::Value::Null);
                let v = obj
                    .get("_version")
                    .and_then(serde_json::Value::as_u64)
                    .unwrap_or(0);
                obj.insert(
                    "_version".to_string(),
                    serde_json::Value::Number((v + 1).into()),
                );
            }
            let updated_data = serde_json::to_vec(&data).unwrap_or_default();
            effects.push(CascadeSideEffect::LocalSetNull {
                entity: r.source_entity.clone(),
                id: child_id.to_string(),
                updated_data,
            });
        } else {
            effects.push(CascadeSideEffect::RemoteSetNull {
                entity: r.source_entity.clone(),
                id: child_id.to_string(),
                field: r.source_field.clone(),
                expected_value: r.target_id.clone(),
            });
        }
    }

    async fn run_fk_delete_plan(
        &mut self,
        plan: &FkDeletePlan,
        origin: EventOrigin<'_>,
    ) -> Vec<oneshot::Receiver<bool>> {
        let now_ms = Self::current_time_ms();
        for effect in &plan.effects {
            match effect {
                CascadeSideEffect::LocalDelete { entity, id } => {
                    self.run_local_cascade_delete(entity, id, origin).await;
                }
                CascadeSideEffect::LocalSetNull {
                    entity,
                    id,
                    updated_data,
                } => {
                    self.run_local_cascade_set_null(entity, id, updated_data, now_ms, origin)
                        .await;
                }
                CascadeSideEffect::RemoteDelete { .. }
                | CascadeSideEffect::RemoteSetNull { .. } => {}
            }
        }
        let mut ack_receivers = Vec::with_capacity(plan.remote_ops.len());
        for op in &plan.remote_ops {
            if let Some(rx) = self.dispatch_cascade_op(op, now_ms, origin).await {
                ack_receivers.push(rx);
            }
        }
        ack_receivers
    }

    async fn run_local_cascade_delete(&mut self, entity: &str, id: &str, origin: EventOrigin<'_>) {
        let Ok((db_entity, write)) = self.db_delete_prepare(entity, id) else {
            return;
        };
        let data: Value = serde_json::from_slice(&db_entity.data).unwrap_or(Value::Null);
        let event = self.change_event(
            ChangeEvent::delete(entity.to_string(), id.to_string(), data.clone()),
            origin,
        );
        if let Err(e) = self
            .commit_delete_with_change_event(write, &event, &data, None)
            .await
        {
            tracing::warn!(%entity, %id, %e, "cascade delete not committed");
        }
    }

    async fn run_local_cascade_set_null(
        &mut self,
        entity: &str,
        id: &str,
        updated_data: &[u8],
        now_ms: u64,
        origin: EventOrigin<'_>,
    ) {
        let data_json: Value = serde_json::from_slice(updated_data).unwrap_or(Value::Null);
        match self
            .db_update_with_event(entity, id, updated_data, data_json, now_ms, origin)
            .await
        {
            Ok(_) | Err(super::db::DbDataStoreError::NotFound) => {}
            Err(e) => {
                tracing::warn!(%entity, %id, %e, "cascade set-null not committed");
            }
        }
    }

    async fn dispatch_cascade_op(
        &mut self,
        op: &CascadeRemoteOp,
        now_ms: u64,
        origin: EventOrigin<'_>,
    ) -> Option<oneshot::Receiver<bool>> {
        match op {
            CascadeRemoteOp::Delete { entity, id, .. } => {
                let partition = super::db::data_partition(entity, id);
                if self.holds_primary_role(partition) {
                    (!self.execute_local_cascade_delete(entity, id, origin).await)
                        .then(unresolved_cascade_ack)
                } else {
                    Some(
                        self.send_cascade_request(
                            partition,
                            JsonDbOp::Delete,
                            entity,
                            id,
                            &[],
                            origin,
                        )
                        .await
                        .unwrap_or_else(unresolved_cascade_ack),
                    )
                }
            }
            CascadeRemoteOp::SetNull {
                entity,
                id,
                field,
                expected_value,
            } => {
                let partition = super::db::data_partition(entity, id);
                if self.holds_primary_role(partition) {
                    (!self
                        .execute_local_cascade_set_null(
                            entity,
                            id,
                            field,
                            expected_value,
                            now_ms,
                            origin,
                        )
                        .await)
                        .then(unresolved_cascade_ack)
                } else {
                    Some(
                        self.send_cascade_set_null_request(
                            partition,
                            entity,
                            id,
                            field,
                            expected_value,
                            origin.client_id,
                        )
                        .await
                        .unwrap_or_else(unresolved_cascade_ack),
                    )
                }
            }
        }
    }

    pub(crate) async fn replay_cascade_entries(&mut self, entries: &[CascadePendingEntry]) {
        let now_ms = Self::current_time_ms();
        for cascade in entries {
            let mut ack_receivers = Vec::with_capacity(cascade.operations.len());
            for op in &cascade.operations {
                let origin = match op {
                    CascadeRemoteOp::Delete { sender, .. } => {
                        EventOrigin::new(sender.as_deref(), None)
                    }
                    CascadeRemoteOp::SetNull { .. } => EventOrigin::default(),
                };
                if let Some(rx) = self.dispatch_cascade_op(op, now_ms, origin).await {
                    ack_receivers.push(rx);
                }
            }
            spawn_cascade_ack_waiter(
                self.stores.cluster_outbox().cloned(),
                cascade.operation_id.clone(),
                ack_receivers,
                true,
            );
        }
    }

    pub(crate) async fn send_cascade_request(
        &self,
        partition: PartitionId,
        op: JsonDbOp,
        entity: &str,
        id: &str,
        payload: &[u8],
        origin: EventOrigin<'_>,
    ) -> Option<oneshot::Receiver<bool>> {
        let Some(primary) = self.partition_map.primary(partition) else {
            tracing::debug!(
                partition = partition.get(),
                entity,
                id,
                "cascade request skipped: no primary for partition"
            );
            return None;
        };
        if primary == self.node_id {
            tracing::debug!(
                partition = partition.get(),
                entity,
                id,
                "cascade request skipped: primary is self"
            );
            return None;
        }
        let request_id = self.pending_constraints.allocate_request_id();
        let (tx, rx) = oneshot::channel();
        self.pending_constraints.insert_cascade_ack(request_id, tx);

        let response_topic = format!("_mqdb/cascade_ack/{}/{request_id}", self.node_id.get());
        let request = JsonDbRequest {
            request_id,
            op,
            entity: entity.to_string(),
            id: Some(id.to_string()),
            payload: payload.to_vec(),
            response_topic,
            correlation_data: None,
            sender: origin.sender.map(String::from),
            client_id: origin.client_id.map(String::from),
            requested_owner: None,
        };
        let _ = self
            .transport
            .send(
                primary,
                ClusterMessage::JsonDbRequest { partition, request },
            )
            .await;
        Some(rx)
    }

    pub(crate) async fn send_cascade_set_null_request(
        &self,
        partition: PartitionId,
        entity: &str,
        id: &str,
        field: &str,
        expected_value: &str,
        client_id: Option<&str>,
    ) -> Option<oneshot::Receiver<bool>> {
        let Some(primary) = self.partition_map.primary(partition) else {
            tracing::debug!(
                partition = partition.get(),
                entity,
                id,
                "cascade set-null skipped: no primary for partition"
            );
            return None;
        };
        if primary == self.node_id {
            tracing::debug!(
                partition = partition.get(),
                entity,
                id,
                "cascade set-null skipped: primary is self"
            );
            return None;
        }
        let request_id = self.pending_constraints.allocate_request_id();
        let (tx, rx) = oneshot::channel();
        self.pending_constraints.insert_cascade_ack(request_id, tx);

        let response_topic = format!("_mqdb/cascade_ack/{}/{request_id}", self.node_id.get());
        let payload = serde_json::json!({
            field: serde_json::Value::Null,
            mqdb_core::protocol::FK_EXPECTED_FIELD: format!("{field}={expected_value}"),
        });
        let bytes = serde_json::to_vec(&payload).unwrap_or_default();
        let request = JsonDbRequest {
            request_id,
            op: JsonDbOp::Update,
            entity: entity.to_string(),
            id: Some(id.to_string()),
            payload: bytes,
            response_topic,
            correlation_data: None,
            sender: None,
            client_id: client_id.map(String::from),
            requested_owner: None,
        };
        let _ = self
            .transport
            .send(
                primary,
                ClusterMessage::JsonDbRequest { partition, request },
            )
            .await;
        Some(rx)
    }

    pub(crate) fn change_event(&self, event: ChangeEvent, origin: EventOrigin<'_>) -> ChangeEvent {
        let scope = if event.entity == self.scope_config.scope_entity() {
            Some((event.entity.clone(), event.id.clone()))
        } else {
            event
                .data
                .as_ref()
                .and_then(|data| self.scope_config.resolve_scope(&event.entity, data))
        };
        event
            .with_sender(origin.sender.map(str::to_string))
            .with_client_id(origin.client_id.map(str::to_string))
            .with_scope(scope)
    }

    pub(crate) async fn deliver_change_event(&self, publish: RoutedPublish) {
        let wildcards = self.stores.wildcards.match_topic(&publish.topic);
        let targets =
            PublishRouter::new(&self.stores.topics).route_targets(&publish.topic, &wildcards);
        let target_count = targets.len();
        let remote_nodes = self.remote_targets(
            targets
                .into_iter()
                .map(|target| ForwardTarget::new(target.client_id, target.qos)),
        );
        tracing::debug!(
            topic = %publish.topic,
            target_count,
            remote_node_count = remote_nodes.len(),
            "delivering change event"
        );
        for (target_node, targets) in remote_nodes {
            let forwarded = ForwardedPublish::new(
                self.node_id,
                publish.topic.clone(),
                publish.qos,
                false,
                publish.payload.clone(),
                targets,
            )
            .with_user_properties(publish.user_properties.clone())
            .with_order_key(publish.order_key.clone());
            if let Err(e) = self
                .transport
                .send(target_node, ClusterMessage::ForwardedPublish(forwarded))
                .await
            {
                tracing::warn!(
                    target = target_node.get(),
                    topic = %publish.topic,
                    error = %e,
                    "failed to forward change event"
                );
            }
        }
        self.transport.queue_routed_publish(publish).await;
    }

    pub(crate) async fn execute_local_cascade_set_null(
        &mut self,
        entity: &str,
        id: &str,
        field: &str,
        expected_value: &str,
        now_ms: u64,
        origin: EventOrigin<'_>,
    ) -> bool {
        let Some(existing) = self.stores.db_get(entity, id) else {
            return true;
        };
        let Ok(mut record) = serde_json::from_slice::<Value>(&existing.data) else {
            return true;
        };
        let Some(obj) = record.as_object_mut() else {
            return true;
        };
        let current = obj.get(field).and_then(|v| {
            if v.is_string() {
                v.as_str().map(String::from)
            } else {
                Some(v.to_string())
            }
        });
        if current.as_deref() != Some(expected_value) {
            return true;
        }
        obj.insert(field.to_string(), Value::Null);
        let updated_bytes = serde_json::to_vec(&record).unwrap_or_default();
        match self
            .db_update_with_event(entity, id, &updated_bytes, record, now_ms, origin)
            .await
        {
            Ok(_) => true,
            Err(super::db::DbDataStoreError::NotFound) => true,
            Err(_) => false,
        }
    }

    pub(crate) async fn execute_local_cascade_delete(
        &mut self,
        entity: &str,
        id: &str,
        origin: EventOrigin<'_>,
    ) -> bool {
        match self.db_delete_prepare(entity, id) {
            Ok((db_entity, write)) => {
                let data: Value = serde_json::from_slice(&db_entity.data).unwrap_or(Value::Null);
                let event = self.change_event(
                    ChangeEvent::delete(entity.to_string(), id.to_string(), data.clone()),
                    origin,
                );
                self.commit_delete_with_change_event(write, &event, &data, None)
                    .await
                    .is_ok()
            }
            Err(super::db::DbDataStoreError::NotFound) => true,
            Err(_) => false,
        }
    }

    async fn handle_json_create_local(
        &mut self,
        partition: PartitionId,
        entity: &str,
        payload: &[u8],
        request: &JsonDbRequest,
        from: NodeId,
    ) -> (Vec<u8>, Option<super::PendingConstraintWork>) {
        let parsed: serde_json::Value = match serde_json::from_slice(payload) {
            Ok(v) => v,
            Err(_) => return (Self::json_error(400, "invalid JSON payload"), None),
        };
        let parsed = match self.ownership.evaluate(entity, request.sender.as_deref()) {
            OwnershipDecision::Check {
                owner_field,
                sender: uid,
            } => match claim_owner_on_create(parsed, owner_field, uid) {
                Ok(claimed) => claimed,
                Err(refusal) => {
                    return (
                        Self::json_error(refusal.code().as_u16(), &refusal.message()),
                        None,
                    );
                }
            },
            _ => parsed,
        };

        if let Some(message) = super::db::refused_create_message(entity, &parsed) {
            return (Self::json_error(400, &message), None);
        }

        let mut data =
            match mqdb_core::ttl::resolve_ttl_expiry(parsed, std::time::SystemTime::now()) {
                Ok(v) => v,
                Err(e) => {
                    tracing::error!(error = %e, "internal error in client request");
                    return (Self::json_error(500, "internal error"), None);
                }
            };

        if let serde_json::Value::Object(ref mut obj) = data {
            obj.remove("_version");
            obj.remove(mqdb_core::protocol::FK_EXPECTED_FIELD);
            obj.insert("_version".to_string(), serde_json::Value::Number(1.into()));
        }

        let id = if let Some(client_id) = data.get("id").and_then(serde_json::Value::as_str) {
            client_id.to_string()
        } else {
            crate::cluster::db::generate_id_for_partition(entity, partition)
        };
        if let Some(obj) = data.as_object_mut() {
            obj.insert("id".to_string(), serde_json::Value::String(id.clone()));
        }
        if let Err(error) = self.create_precondition(entity, &id) {
            return (
                crate::cluster::db_handler::helpers::json_record_write_failure(entity, &id, error),
                None,
            );
        }
        let request_id = uuid::Uuid::new_v4().to_string();
        let now_ms = Self::current_time_ms();

        let fk_result = match self.start_fk_existence_check(entity, &data).await {
            Ok(r) => r,
            Err(msg) => return (Self::json_error(409, &msg), None),
        };

        if !fk_result.pending_remote.is_empty() {
            return (
                Vec::new(),
                Some(super::PendingConstraintWork::Fk(PendingFkWork {
                    pending_checks: fk_result.pending_remote,
                    continuation: FkCheckContinuation::CreateFromNodeController {
                        from,
                        response_request_id: request.request_id,
                        entity: entity.to_string(),
                        id,
                        data,
                        partition,
                        request_id,
                        sender: request.sender.clone(),
                        client_id: request.client_id.clone(),
                        response_topic: request.response_topic.clone(),
                        correlation_data: request.correlation_data.clone(),
                    },
                })),
            );
        }

        if let Some(failure) = self.oversized_unique_value(entity, &data) {
            return (
                Self::json_error(failure.http_code(), &failure.message()),
                None,
            );
        }

        let unique_fields = self.stores.constraint_get_unique_fields(entity);
        let mut local_reserved: Vec<(String, Vec<u8>)> = Vec::new();
        let mut pending_remote_reserves = Vec::new();
        let mut pending_quorum: Vec<(String, tokio::sync::oneshot::Receiver<bool>)> = Vec::new();

        for field in &unique_fields {
            let value = match data.get(field) {
                Some(v) => serde_json::to_vec(v).unwrap_or_default(),
                None => continue,
            };

            let params = UniqueReservationParams {
                entity,
                field,
                value: &value,
                id: &id,
                request_id: &request_id,
                partition,
                now_ms,
            };

            let unique_part =
                super::db::unique_partition(params.entity, params.field, params.value);
            let primary = self.partition_map.primary(unique_part);

            let failure = if primary == Some(self.node_id) {
                self.reserve_unique_local(&params, &mut local_reserved, &mut pending_quorum)
                    .await
            } else if let Some(target_node) = primary {
                let reserve_params = super::db::UniqueReserveParams {
                    entity: params.entity,
                    field: params.field,
                    value: params.value,
                    record_id: params.id,
                    request_id: params.request_id,
                    data_partition: params.partition,
                    ttl_ms: 30_000,
                };
                match self
                    .send_unique_reserve_request_async(target_node, &reserve_params)
                    .await
                {
                    Ok(rx) => {
                        pending_remote_reserves.push(super::PendingUniqueReserve {
                            field: field.clone(),
                            value,
                            target_node,
                            receiver: rx,
                        });
                        None
                    }
                    Err(_) => Some(super::ReserveFailure::NotDurable(field.clone())),
                }
            } else {
                Some(super::ReserveFailure::NotDurable(field.clone()))
            };

            if let Some(failure) = failure {
                self.release_all_reservations(entity, &request_id, &local_reserved)
                    .await;
                for pending in pending_remote_reserves {
                    self.send_unique_release_fire_and_forget(
                        pending.target_node,
                        entity,
                        &pending.field,
                        &pending.value,
                        &request_id,
                        None,
                    )
                    .await;
                }
                return (
                    Self::json_error(failure.http_code(), &failure.message()),
                    None,
                );
            }
        }

        if !pending_remote_reserves.is_empty() || !pending_quorum.is_empty() {
            let data_bytes = serde_json::to_vec(&data).unwrap_or_default();
            return (
                Vec::new(),
                Some(super::PendingConstraintWork::Unique(PendingUniqueWork {
                    phase1: super::UniqueCheckPhase1Result {
                        local_reserved,
                        pending_remote: pending_remote_reserves,
                        pending_quorum,
                    },
                    continuation: UniqueCheckContinuation::CreateFromNodeController {
                        from,
                        response_request_id: request.request_id,
                        entity: entity.to_string(),
                        id,
                        data,
                        data_bytes,
                        request_id,
                        now_ms,
                        sender: request.sender.clone(),
                        client_id: request.client_id.clone(),
                        response_topic: request.response_topic.clone(),
                        correlation_data: request.correlation_data.clone(),
                    },
                })),
            );
        }

        let data_bytes = serde_json::to_vec(&data).unwrap_or_default();

        let result = match self
            .db_create_with_event(
                entity,
                &id,
                &data_bytes,
                data.clone(),
                now_ms,
                EventOrigin::of(request),
            )
            .await
        {
            Ok(db_entity) => {
                self.commit_all_reservations(entity, &request_id, &local_reserved)
                    .await;
                crate::cluster::db_handler::helpers::json_ok_with_id(db_entity.id_str(), &data)
            }
            Err(error) => {
                self.release_all_reservations(entity, &request_id, &local_reserved)
                    .await;
                crate::cluster::db_handler::helpers::json_record_write_failure(entity, &id, error)
            }
        };

        (result, None)
    }

    async fn reserve_unique_local(
        &mut self,
        params: &UniqueReservationParams<'_>,
        local_reserved: &mut Vec<(String, Vec<u8>)>,
        pending_quorum: &mut Vec<(String, tokio::sync::oneshot::Receiver<bool>)>,
    ) -> Option<super::ReserveFailure> {
        let unique_part = super::db::unique_partition(params.entity, params.field, params.value);
        if !self.unique_partition_sealed(unique_part) {
            tracing::warn!(
                field = params.field,
                partition = unique_part.get(),
                "unique partition not sealed at the current epoch; failing reserve closed"
            );
            return Some(super::ReserveFailure::NotDurable(params.field.to_owned()));
        }

        let reserve_params = super::db::UniqueReserveParams {
            entity: params.entity,
            field: params.field,
            value: params.value,
            record_id: params.id,
            request_id: params.request_id,
            data_partition: params.partition,
            ttl_ms: 30_000,
        };
        let (result, write) = self
            .stores
            .unique_reserve_replicated(&reserve_params, params.now_ms);

        match result {
            super::db::ReserveResult::Reserved => {
                if let Some(w) = write {
                    self.sync_unique_write();
                    let rx = self.replicate_unique_reserve(w).await;
                    pending_quorum.push((params.field.to_owned(), rx));
                }
                local_reserved.push((params.field.to_owned(), params.value.to_vec()));
                None
            }
            super::db::ReserveResult::AlreadyReservedBySameRequest => {
                local_reserved.push((params.field.to_owned(), params.value.to_vec()));
                None
            }
            super::db::ReserveResult::Conflict => {
                Some(super::ReserveFailure::Conflict(params.field.to_owned()))
            }
            super::db::ReserveResult::Unencodable => {
                Some(super::ReserveFailure::TooLarge(params.field.to_owned()))
            }
        }
    }

    async fn release_all_reservations(
        &mut self,
        entity: &str,
        request_id: &str,
        local_reserved: &[(String, Vec<u8>)],
    ) {
        for (f, v) in local_reserved {
            if let Some(w) = self
                .stores
                .unique_release_replicated(entity, f, v, request_id)
            {
                self.write_or_forward(w).await;
            }
        }
    }

    async fn commit_all_reservations(
        &mut self,
        entity: &str,
        request_id: &str,
        local_reserved: &[(String, Vec<u8>)],
    ) {
        for (field, value) in local_reserved {
            if let Ok((_, w)) = self
                .stores
                .unique_commit_replicated(entity, field, value, request_id)
            {
                self.write_or_forward(w).await;
            }
        }
    }

    pub(super) async fn send_json_db_reply(&self, from: NodeId, response: JsonDbResponse) {
        if response.response_topic.is_empty() {
            return;
        }
        let JsonDbResponse {
            request_id,
            payload,
            response_topic,
            correlation_data,
        } = response;
        let payload = fit_write_reply(payload, &response_topic, correlation_data.as_deref());
        let reply = |payload| {
            ClusterMessage::JsonDbResponse(JsonDbResponse::new(
                request_id,
                payload,
                response_topic.clone(),
                correlation_data.clone(),
            ))
        };
        if let Err(TransportError::MessageTooLarge { size, max }) =
            self.transport.send(from, reply(payload)).await
        {
            tracing::warn!(to = from.get(), size, max, "reply too large for one frame");
            let _ = self
                .transport
                .send(from, reply(too_large_response(size, max)))
                .await;
        }
    }

    pub(crate) async fn complete_pending_fk_work(
        &mut self,
        fk_ok: bool,
        fk_error: Option<String>,
        continuation: FkCheckContinuation,
    ) -> super::FkThenUniqueOutcome {
        if !fk_ok {
            let msg = fk_error.unwrap_or_else(|| "FK constraint violation".to_string());
            let payload = Self::json_error(409, &msg);
            let (FkCheckContinuation::CreateFromNodeController {
                from,
                response_request_id,
                response_topic,
                correlation_data,
                ..
            }
            | FkCheckContinuation::UpdateFromNodeController {
                from,
                response_request_id,
                response_topic,
                correlation_data,
                ..
            }) = continuation
            else {
                return super::FkThenUniqueOutcome::Done;
            };
            self.send_json_db_reply(
                from,
                JsonDbResponse::new(
                    response_request_id,
                    payload,
                    response_topic,
                    correlation_data,
                ),
            )
            .await;
            return super::FkThenUniqueOutcome::Done;
        }

        match continuation {
            FkCheckContinuation::CreateFromNodeController {
                from,
                response_request_id,
                entity,
                id,
                data,
                partition,
                request_id,
                sender,
                client_id,
                response_topic,
                correlation_data,
            } => {
                let now_ms = Self::current_time_ms();
                let data_bytes = serde_json::to_vec(&data).unwrap_or_default();
                let phase1 = match self
                    .start_unique_constraint_check(
                        &entity,
                        &id,
                        &data,
                        partition,
                        &request_id,
                        now_ms,
                    )
                    .await
                {
                    Ok(p) => p,
                    Err(failure) => {
                        let payload = Self::json_error(failure.http_code(), &failure.message());
                        self.send_json_db_reply(
                            from,
                            JsonDbResponse::new(
                                response_request_id,
                                payload,
                                response_topic,
                                correlation_data,
                            ),
                        )
                        .await;
                        return super::FkThenUniqueOutcome::Done;
                    }
                };
                super::FkThenUniqueOutcome::NeedUnique(Box::new(super::PendingUniqueWork {
                    phase1,
                    continuation: super::UniqueCheckContinuation::CreateFromNodeController {
                        from,
                        response_request_id,
                        entity,
                        id,
                        data,
                        data_bytes,
                        request_id,
                        now_ms,
                        sender,
                        client_id,
                        response_topic,
                        correlation_data,
                    },
                }))
            }
            FkCheckContinuation::UpdateFromNodeController {
                from,
                response_request_id,
                entity,
                id,
                update,
                partition,
                request_id,
                new_diff,
                old_diff,
                sender,
                client_id,
                response_topic,
                correlation_data,
            } => {
                let now_ms = Self::current_time_ms();
                let phase1 = match self
                    .start_unique_constraint_check(
                        &entity,
                        &id,
                        &new_diff,
                        partition,
                        &request_id,
                        now_ms,
                    )
                    .await
                {
                    Ok(p) => p,
                    Err(failure) => {
                        let payload = Self::json_error(failure.http_code(), &failure.message());
                        self.send_json_db_reply(
                            from,
                            JsonDbResponse::new(
                                response_request_id,
                                payload,
                                response_topic,
                                correlation_data,
                            ),
                        )
                        .await;
                        return super::FkThenUniqueOutcome::Done;
                    }
                };
                super::FkThenUniqueOutcome::NeedUnique(Box::new(super::PendingUniqueWork {
                    phase1,
                    continuation: super::UniqueCheckContinuation::UpdateFromNodeController {
                        from,
                        response_request_id,
                        entity,
                        id,
                        update,
                        partition,
                        request_id,
                        now_ms,
                        new_diff,
                        old_diff,
                        sender,
                        client_id,
                        response_topic,
                        correlation_data,
                    },
                }))
            }
            FkCheckContinuation::CreateFromDbHandler { .. }
            | FkCheckContinuation::UpdateFromDbHandler { .. } => {
                tracing::error!(
                    "complete_pending_fk_work received misrouted continuation (expected *FromNodeController)"
                );
                super::FkThenUniqueOutcome::Done
            }
        }
    }

    pub(crate) fn delete_precondition(
        &self,
        entity: &str,
        id: &str,
        expected_version: Option<u64>,
    ) -> Result<(), Vec<u8>> {
        let Some(existing) = self.db_get(entity, id) else {
            return Err(Self::json_error(
                404,
                &format!("entity not found: {entity} id={id}"),
            ));
        };
        let Some(expected) = expected_version else {
            return Ok(());
        };
        let current = serde_json::from_slice::<Value>(&existing.data)
            .ok()
            .and_then(|d| d.get("_version").and_then(Value::as_u64))
            .unwrap_or(0);
        if current == expected {
            Ok(())
        } else {
            Err(Self::json_error(
                412,
                &format!("{entity}/{id}: expected _version {expected}, found {current}"),
            ))
        }
    }

    pub(crate) async fn complete_pending_fk_delete_work(
        &mut self,
        restrict_error: Option<String>,
        side_effects: Vec<super::fk::FkReverseLookupResult>,
        continuation: FkDeleteContinuation,
    ) {
        let (entity, id) = continuation.entity_id();
        let refusal = self
            .delete_precondition(entity, id, continuation.expected_version())
            .err()
            .or_else(|| restrict_error.map(|msg| Self::json_error(409, &msg)));
        if let Some(payload) = refusal {
            let FkDeleteContinuation::DeleteFromNodeController {
                from,
                response_request_id,
                response_topic,
                correlation_data,
                ..
            } = continuation
            else {
                return;
            };
            self.send_json_db_reply(
                from,
                JsonDbResponse::new(
                    response_request_id,
                    payload,
                    response_topic,
                    correlation_data,
                ),
            )
            .await;
            return;
        }

        let FkDeleteContinuation::DeleteFromNodeController {
            from,
            response_request_id,
            entity,
            id,
            sender,
            client_id,
            response_topic,
            correlation_data,
            ..
        } = continuation
        else {
            return;
        };
        let origin = EventOrigin::new(sender.as_deref(), client_id.as_deref());

        let requester = DeleteRequester::of_response_topic(&response_topic);
        let plan = match self.plan_fk_delete(&entity, &id, &side_effects, origin, requester) {
            Ok(plan) => plan,
            Err(payload) => {
                self.send_json_db_reply(
                    from,
                    JsonDbResponse::new(
                        response_request_id,
                        payload,
                        response_topic,
                        correlation_data,
                    ),
                )
                .await;
                return;
            }
        };
        let response_payload = self.execute_json_delete(&entity, &id, &plan, origin).await;
        self.send_json_db_reply(
            from,
            JsonDbResponse::new(
                response_request_id,
                response_payload,
                response_topic,
                correlation_data,
            ),
        )
        .await;
    }

    pub(crate) fn handle_json_list_local(&self, entity: &str, payload: &[u8]) -> Vec<u8> {
        let payload_value: Option<serde_json::Value> = if payload.is_empty() {
            None
        } else {
            serde_json::from_slice(payload).ok()
        };
        let filters: Vec<mqdb_core::Filter> = payload_value
            .as_ref()
            .and_then(|d| d.get("filters"))
            .and_then(|v| serde_json::from_value(v.clone()).ok())
            .unwrap_or_default();
        let hydrate_entity = payload_value
            .as_ref()
            .and_then(|d| d.get("hydrate_entity"))
            .and_then(serde_json::Value::as_str);
        let primary_only = payload_value
            .as_ref()
            .and_then(|d| d.get("primary_only"))
            .and_then(serde_json::Value::as_bool)
            .unwrap_or(false);

        let entities = self.db_list(entity);
        let mut items: Vec<serde_json::Value> = entities
            .iter()
            .filter(|e| {
                !primary_only
                    || self.holds_primary_role(super::db::data_partition(entity, e.id_str()))
            })
            .filter_map(|e| {
                let data = Self::with_record_id(serde_json::from_slice(&e.data).ok()?, e.id_str());
                if !Self::matches_filters(&data, &filters) {
                    return None;
                }
                match hydrate_entity {
                    Some(resource_entity) => {
                        let resource_id = data
                            .get("resource_id")
                            .and_then(serde_json::Value::as_str)?;
                        let resource = self.db_get(resource_entity, resource_id)?;
                        let resource_data = Self::with_record_id(
                            serde_json::from_slice(&resource.data).ok()?,
                            resource_id,
                        );
                        Some(serde_json::json!({
                            "id": resource_id,
                            "data": resource_data
                        }))
                    }
                    None => Some(serde_json::json!({
                        "id": e.id_str(),
                        "data": data
                    })),
                }
            })
            .collect();
        items.truncate(MAX_LIST_RESULTS);

        let result = if primary_only {
            let primary_partitions: Vec<u16> = PartitionId::all()
                .filter(|partition| self.holds_primary_role(*partition))
                .map(PartitionId::get)
                .collect();
            serde_json::json!({
                "status": "ok",
                "data": items,
                "primary_partitions": primary_partitions
            })
        } else {
            serde_json::json!({
                "status": "ok",
                "data": items
            })
        };
        serde_json::to_vec(&result).unwrap_or_default()
    }

    pub(crate) fn matches_filters(
        entity: &serde_json::Value,
        filters: &[mqdb_core::Filter],
    ) -> bool {
        for filter in filters {
            if let Some(field_value) = entity.get(&filter.field) {
                if !filter.matches(field_value) {
                    return false;
                }
            } else {
                return false;
            }
        }
        true
    }

    pub(crate) fn json_error(code: u16, message: &str) -> Vec<u8> {
        let result = serde_json::json!({
            "status": "error",
            "code": code,
            "message": message
        });
        serde_json::to_vec(&result).unwrap_or_default()
    }

    pub(crate) fn current_time_ms() -> u64 {
        u64::try_from(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |d| d.as_millis()),
        )
        .unwrap_or(u64::MAX)
    }

    pub(crate) async fn forward_json_db_request(
        &mut self,
        partition: PartitionId,
        forwarded: ForwardedJsonRequest<'_>,
    ) -> Result<(), ForwardRefusal> {
        let ForwardedJsonRequest {
            op,
            entity,
            id,
            payload,
            response_topic,
            correlation_data,
            origin,
            requested_owner,
        } = forwarded;
        let start = std::time::Instant::now();
        let node_id = self.node_id.get();

        let Some(primary) = self.partition_map.primary(partition) else {
            tracing::warn!(
                node = node_id,
                partition = partition.get(),
                "forward_failed_no_primary"
            );
            return Err(ForwardRefusal::Unavailable);
        };

        if primary == self.node_id {
            let replica_role = self.replicas.get(&partition.get()).map(ReplicaState::role);
            tracing::warn!(
                node = node_id,
                partition = partition.get(),
                primary_from_map = primary.get(),
                replica_role = ?replica_role,
                "forward_failed_primary_is_self"
            );
            return Err(ForwardRefusal::Unavailable);
        }

        let request_id = self.pending_constraints.allocate_request_id();

        let request = JsonDbRequest {
            request_id,
            op,
            entity: entity.to_string(),
            id: id.map(String::from),
            payload: without_fk_expected(op, payload),
            response_topic: response_topic.to_string(),
            correlation_data: correlation_data.map(<[u8]>::to_vec),
            sender: origin.sender.map(String::from),
            client_id: origin.client_id.map(String::from),
            requested_owner,
        };
        if !request.fits_wire() {
            tracing::warn!(
                node = node_id,
                partition = partition.get(),
                entity,
                "forward_failed_request_too_long"
            );
            return Err(ForwardRefusal::Unavailable);
        }

        if let Some(sender_id) = origin.sender
            && !response_topic.is_empty()
            && mqdb_vault::transform::is_vault_eligible(entity, &self.ownership)
            && self.vault_key_store.get(sender_id).is_some()
        {
            let op_str = match op {
                JsonDbOp::Create => Some("create"),
                JsonDbOp::Read => Some("read"),
                JsonDbOp::Update => Some("update"),
                JsonDbOp::Delete => Some("delete"),
                JsonDbOp::List
                | JsonDbOp::Share
                | JsonDbOp::Unshare
                | JsonDbOp::Shares
                | JsonDbOp::Shared => None,
            };
            if let Some(op_str) = op_str {
                self.pending_vault_decrypts.insert(
                    request_id,
                    super::PendingVaultDecrypt {
                        entity: entity.to_string(),
                        sender: sender_id.to_string(),
                        op: op_str.to_string(),
                        created_at_ms: Self::current_time_ms(),
                    },
                );
            }
        }

        let msg = ClusterMessage::JsonDbRequest { partition, request };
        if let Err(e) = self.transport.send(primary, msg).await {
            self.pending_vault_decrypts.remove(&request_id);
            tracing::warn!(
                node = node_id,
                partition = partition.get(),
                primary = primary.get(),
                elapsed_us = start.elapsed().as_micros(),
                ?e,
                "forward_json_request_failed"
            );
            return Err(match e {
                TransportError::MessageTooLarge { size, .. } => {
                    ForwardRefusal::TooLarge { frame_size: size }
                }
                _ => ForwardRefusal::Unavailable,
            });
        }

        tracing::info!(
            node = node_id,
            partition = partition.get(),
            primary = primary.get(),
            elapsed_us = start.elapsed().as_micros(),
            ?op,
            entity,
            "forward_json_request_sent"
        );
        Ok(())
    }

    #[cfg(test)]
    pub async fn handle_json_update_local_for_test(
        &mut self,
        entity: &str,
        id: &str,
        payload: &[u8],
    ) -> Vec<u8> {
        let request = JsonDbRequest {
            request_id: 0,
            op: JsonDbOp::Update,
            entity: entity.to_string(),
            id: Some(id.to_string()),
            payload: payload.to_vec(),
            response_topic: format!("_mqdb/cascade_ack/{}/0", self.node_id.get()),
            correlation_data: None,
            sender: None,
            client_id: None,
            requested_owner: None,
        };
        let (result, pending) = self
            .handle_json_update_local(entity, id, payload, &request, self.node_id)
            .await;
        assert!(
            pending.is_none(),
            "this update waits on a check; drive it through handle_json_db_request"
        );
        result
    }
}
