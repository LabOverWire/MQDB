// Copyright 2025-2026 LabOverWire. All rights reserved.
// SPDX-License-Identifier: AGPL-3.0-only

use super::super::PartitionId;
use super::super::db::{self, UnreadableSchema, data_partition};
use super::super::db_topic::DbTopicOperation;
#[cfg(feature = "http-api")]
use super::super::node_controller::ShareResolveContinuation;
use super::super::node_controller::db_ops::{
    DeleteRequester, EventOrigin, FkDeletePlan, ForwardedJsonRequest,
};
use super::super::node_controller::{
    FkCheckContinuation, FkDeleteContinuation, NodeController, PendingFkDeleteWork, PendingFkWork,
    PendingUniqueWork, PendingUpdate, RemoteReserveResult, UniqueCheckContinuation,
};
use super::super::protocol::JsonDbOp;
use super::super::transport::ClusterTransport;
use super::DbRequestHandler;
use super::helpers::{self, parse_projection};
use mqdb_core::types::{
    AccessLevel, MAX_FILTERS, MAX_LIST_RESULTS, MAX_SORT_FIELDS, OwnershipDecision, SHARES_ENTITY,
    claim_owner_on_create,
};
use serde_json::{Value, json};

pub(super) enum JsonOpResult {
    Response(Vec<u8>),
    NoResponse,
    PendingUniqueCheck(Box<PendingUniqueWork>),
    PendingFkCheck(Box<PendingFkWork>),
    PendingFkDelete(Box<PendingFkDeleteWork>),
}

#[cfg(feature = "http-api")]
enum ShareResolution {
    Rewrite(Vec<u8>),
    Suspended,
    Refused(Vec<u8>),
}

struct JsonOpContext<'a> {
    entity: &'a str,
    id: Option<&'a str>,
    partition: PartitionId,
    sender: Option<&'a str>,
    client_id: Option<&'a str>,
    response_topic: &'a str,
    correlation_data: Option<&'a [u8]>,
}

struct PendingUpdateWrite {
    update: PendingUpdate,
    merged_data: Value,
    new_diff: Value,
    old_diff: Value,
    request_id: String,
}

struct UniqueDiffs<'a> {
    has_changes: bool,
    new_diff: &'a Value,
    old_diff: &'a Value,
}

impl DbRequestHandler {
    fn validate_against_schema<T: ClusterTransport>(
        controller: &NodeController<T>,
        entity: &str,
        data: &Value,
    ) -> Option<Vec<u8>> {
        let schema = match controller.stores().schema_get(entity)?.parsed() {
            Ok(schema) => schema,
            Err(unreadable) => {
                return Some(Self::json_error(
                    UnreadableSchema::CODE,
                    &unreadable.to_string(),
                ));
            }
        };
        if let Err(e) = schema.validate(data) {
            return Some(Self::json_error(400, &e.to_string()));
        }
        None
    }

    fn validate_filter_fields<T: ClusterTransport>(
        controller: &NodeController<T>,
        entity: &str,
        filters: &[mqdb_core::Filter],
    ) -> Option<Vec<u8>> {
        let schema = match controller.stores().schema_get(entity)?.parsed() {
            Ok(schema) => schema,
            Err(unreadable) => {
                return Some(Self::json_error(
                    UnreadableSchema::CODE,
                    &unreadable.to_string(),
                ));
            }
        };
        for filter in filters {
            if filter.field != "id" && !schema.fields.contains_key(&filter.field) {
                return Some(Self::json_error(
                    400,
                    &format!(
                        "schema violation for '{entity}': filter field '{}' does not exist in schema",
                        filter.field
                    ),
                ));
            }
        }
        None
    }

    fn validate_projection_fields<T: ClusterTransport>(
        controller: &NodeController<T>,
        entity: &str,
        fields: &[String],
    ) -> Option<Vec<u8>> {
        let cluster_schema = controller.stores().schema_get(entity)?;
        helpers::validate_projection_against_schema(&cluster_schema, fields)
            .map(|(code, message)| Self::json_error(code, &message))
    }

    pub(super) async fn handle_json_operation<T: ClusterTransport>(
        &self,
        controller: &mut NodeController<T>,
        operation: &DbTopicOperation,
        payload: &[u8],
        mqtt_ctx: &super::MqttRequestContext<'_>,
    ) -> JsonOpResult {
        let response_topic = mqtt_ctx.response_topic.unwrap_or("");
        let correlation_data = mqtt_ctx.correlation_data;
        let sender = mqtt_ctx.sender;

        match operation {
            DbTopicOperation::JsonCreate { entity }
            | DbTopicOperation::JsonRead { entity, .. }
            | DbTopicOperation::JsonUpdate { entity, .. }
            | DbTopicOperation::JsonDelete { entity, .. }
            | DbTopicOperation::JsonList { entity }
                if entity == SHARES_ENTITY =>
            {
                return JsonOpResult::Response(Self::json_error(
                    403,
                    "direct access to shares is not permitted",
                ));
            }
            _ => {}
        }

        match operation {
            DbTopicOperation::JsonCreate { entity } => {
                let result = self
                    .handle_json_create(controller, entity, payload, mqtt_ctx)
                    .await;
                match result {
                    JsonOpResult::Response(payload) => JsonOpResult::Response(
                        self.vault_decrypt_response_payload(payload, entity, "create", sender),
                    ),
                    other => other,
                }
            }
            DbTopicOperation::JsonRead { entity, id } => {
                if controller.waits_for_primary_data(data_partition(entity, id)) {
                    return JsonOpResult::Response(Self::partition_not_ready());
                }
                if let OwnershipDecision::Check { owner_field, .. } =
                    self.ownership.evaluate(entity, sender)
                {
                    let partition = data_partition(entity, id);
                    if controller.is_primary_for_partition(partition) {
                        if let Some(err) = controller.check_local_share_access(
                            entity,
                            id,
                            owner_field,
                            sender,
                            AccessLevel::View,
                        ) {
                            return JsonOpResult::Response(err);
                        }
                    } else {
                        let forwarded = controller
                            .forward_json_db_request(
                                partition,
                                ForwardedJsonRequest {
                                    op: JsonDbOp::Read,
                                    entity,
                                    id: Some(id),
                                    payload,
                                    response_topic,
                                    correlation_data,
                                    origin: EventOrigin::new(sender, mqtt_ctx.client_id),
                                    requested_owner: None,
                                },
                            )
                            .await;
                        return match forwarded {
                            Ok(()) => JsonOpResult::NoResponse,
                            Err(refusal) => JsonOpResult::Response(refusal.reply()),
                        };
                    }
                }
                self.handle_json_read(controller, entity, id, payload, mqtt_ctx)
                    .await
            }
            DbTopicOperation::JsonUpdate { entity, id } => {
                if let Some(message) = helpers::update_payload_error(payload) {
                    return JsonOpResult::Response(Self::json_error(400, &message));
                }
                let partition = data_partition(entity, id);
                if let Some(err) = Self::refuse_until_primary_role(controller, partition) {
                    return JsonOpResult::Response(err);
                }
                let checked_owner = match self.ownership.evaluate(entity, sender) {
                    OwnershipDecision::Check {
                        owner_field,
                        sender: uid,
                    } => Some((owner_field, uid)),
                    _ => None,
                };
                if !controller.is_primary_for_partition(partition) {
                    let moved_owner = checked_owner
                        .and_then(|(field, _)| Self::take_field_from_payload(payload, field));
                    let (fields, requested_owner) = match moved_owner {
                        Some((fields, requested)) => (Some(fields), Some(requested)),
                        None => (None, None),
                    };
                    let forward_payload = self.vault_encrypt_update_delta(
                        entity,
                        id,
                        fields.as_deref().unwrap_or(payload),
                        sender,
                    );
                    let forwarded = controller
                        .forward_json_db_request(
                            partition,
                            ForwardedJsonRequest {
                                op: JsonDbOp::Update,
                                entity,
                                id: Some(id),
                                payload: &forward_payload,
                                response_topic,
                                correlation_data,
                                origin: EventOrigin::new(sender, mqtt_ctx.client_id),
                                requested_owner,
                            },
                        )
                        .await;
                    return match forwarded {
                        Ok(()) => JsonOpResult::NoResponse,
                        Err(refusal) => JsonOpResult::Response(refusal.reply()),
                    };
                }
                if let Some((owner_field, uid)) = checked_owner {
                    if let Some(err) = controller.check_local_share_access(
                        entity,
                        id,
                        owner_field,
                        sender,
                        AccessLevel::Edit,
                    ) {
                        return JsonOpResult::Response(err);
                    }
                    if let Some(err) = controller
                        .refuse_owner_change_in_payload(entity, id, owner_field, payload)
                        .or_else(|| {
                            controller.refuse_grantee_reference_change(
                                entity,
                                id,
                                owner_field,
                                uid,
                                payload,
                            )
                        })
                    {
                        return JsonOpResult::Response(err);
                    }
                }
                let result = self
                    .handle_json_update(controller, entity, id, payload, mqtt_ctx)
                    .await;
                match result {
                    JsonOpResult::Response(payload) => JsonOpResult::Response(
                        self.vault_decrypt_response_payload(payload, entity, "update", sender),
                    ),
                    other => other,
                }
            }
            DbTopicOperation::JsonDelete { entity, id } => {
                let expected_version = match helpers::delete_expected_version(payload) {
                    Ok(v) => v,
                    Err(msg) => return JsonOpResult::Response(Self::json_error(400, &msg)),
                };
                let partition = data_partition(entity, id);
                if let Some(err) = Self::refuse_until_primary_role(controller, partition) {
                    return JsonOpResult::Response(err);
                }
                if let OwnershipDecision::Check {
                    owner_field,
                    sender: uid,
                } = self.ownership.evaluate(entity, sender)
                    && let Some(err) =
                        Self::check_cluster_ownership(controller, entity, id, owner_field, uid)
                {
                    return JsonOpResult::Response(err);
                }
                if !controller.is_primary_for_partition(partition) {
                    let forwarded = controller
                        .forward_json_db_request(
                            partition,
                            ForwardedJsonRequest {
                                op: JsonDbOp::Delete,
                                entity,
                                id: Some(id),
                                payload,
                                response_topic,
                                correlation_data,
                                origin: EventOrigin::new(sender, mqtt_ctx.client_id),
                                requested_owner: None,
                            },
                        )
                        .await;
                    return match forwarded {
                        Ok(()) => JsonOpResult::NoResponse,
                        Err(refusal) => JsonOpResult::Response(refusal.reply()),
                    };
                }
                self.handle_json_delete(controller, entity, id, expected_version, mqtt_ctx)
                    .await
            }
            DbTopicOperation::JsonList { entity } => {
                match self
                    .handle_json_list(
                        controller,
                        entity,
                        payload,
                        response_topic,
                        mqtt_ctx.correlation_data,
                        sender,
                    )
                    .await
                {
                    Some(payload) => JsonOpResult::Response(payload),
                    None => JsonOpResult::NoResponse,
                }
            }
            DbTopicOperation::JsonShare { entity, id } => {
                self.route_share_op(controller, JsonDbOp::Share, entity, id, payload, mqtt_ctx)
                    .await
            }
            DbTopicOperation::JsonUnshare { entity, id } => {
                self.route_share_op(controller, JsonDbOp::Unshare, entity, id, payload, mqtt_ctx)
                    .await
            }
            DbTopicOperation::JsonShares { entity, id } => {
                self.route_share_op(controller, JsonDbOp::Shares, entity, id, payload, mqtt_ctx)
                    .await
            }
            DbTopicOperation::JsonShared { entity } => {
                let Some(uid) = sender else {
                    return JsonOpResult::Response(Self::json_error(
                        403,
                        "authentication required",
                    ));
                };
                let filters = vec![
                    mqdb_core::Filter::new(
                        "resource_entity".to_string(),
                        mqdb_core::FilterOp::Eq,
                        Value::String(entity.clone()),
                    ),
                    mqdb_core::Filter::new(
                        "grantee".to_string(),
                        mqdb_core::FilterOp::Eq,
                        Value::String(uid.to_string()),
                    ),
                ];
                let shared_payload =
                    serde_json::to_vec(&json!({ "filters": filters, "hydrate_entity": entity }))
                        .unwrap_or_default();
                match self
                    .handle_json_list(
                        controller,
                        SHARES_ENTITY,
                        &shared_payload,
                        response_topic,
                        mqtt_ctx.correlation_data,
                        sender,
                    )
                    .await
                {
                    Some(p) => JsonOpResult::Response(p),
                    None => JsonOpResult::NoResponse,
                }
            }
            _ => JsonOpResult::NoResponse,
        }
    }

    async fn route_share_op<T: ClusterTransport>(
        &self,
        controller: &mut NodeController<T>,
        op: JsonDbOp,
        entity: &str,
        id: &str,
        payload: &[u8],
        mqtt_ctx: &super::MqttRequestContext<'_>,
    ) -> JsonOpResult {
        let response_topic = mqtt_ctx.response_topic.unwrap_or("");
        let sender = mqtt_ctx.sender;

        #[cfg(feature = "http-api")]
        let resolved_payload: Option<Vec<u8>> = match op {
            JsonDbOp::Share | JsonDbOp::Unshare => {
                match self
                    .resolve_share_identity(controller, op, entity, id, payload, mqtt_ctx)
                    .await
                {
                    Some(ShareResolution::Suspended) => return JsonOpResult::NoResponse,
                    Some(ShareResolution::Refused(err)) => return JsonOpResult::Response(err),
                    Some(ShareResolution::Rewrite(p)) => Some(p),
                    None => None,
                }
            }
            _ => None,
        };
        #[cfg(feature = "http-api")]
        let payload: &[u8] = resolved_payload.as_deref().unwrap_or(payload);

        let partition = data_partition(entity, id);
        if controller.is_primary_for_partition(partition) {
            let out = match op {
                JsonDbOp::Share => {
                    controller
                        .handle_share_local(entity, id, payload, sender)
                        .await
                }
                JsonDbOp::Unshare => {
                    controller
                        .handle_unshare_local(entity, id, payload, sender)
                        .await
                }
                JsonDbOp::Shares => controller.handle_shares_local(entity, id, sender),
                _ => Self::json_error(500, "not a share op"),
            };
            return JsonOpResult::Response(out);
        }
        let forwarded = controller
            .forward_json_db_request(
                partition,
                ForwardedJsonRequest {
                    op,
                    entity,
                    id: Some(id),
                    payload,
                    response_topic,
                    correlation_data: mqtt_ctx.correlation_data,
                    origin: EventOrigin::new(sender, mqtt_ctx.client_id),
                    requested_owner: None,
                },
            )
            .await;
        match forwarded {
            Ok(()) => JsonOpResult::NoResponse,
            Err(refusal) => JsonOpResult::Response(refusal.reply()),
        }
    }

    #[cfg(feature = "http-api")]
    async fn resolve_share_identity<T: ClusterTransport>(
        &self,
        controller: &mut NodeController<T>,
        op: JsonDbOp,
        entity: &str,
        id: &str,
        payload: &[u8],
        mqtt_ctx: &super::MqttRequestContext<'_>,
    ) -> Option<ShareResolution> {
        let response_topic = mqtt_ctx.response_topic.unwrap_or("");
        let correlation_data = mqtt_ctx.correlation_data;
        let sender = mqtt_ctx.sender;
        let crypto = controller.identity_crypto()?.clone();
        let value: Value = serde_json::from_slice(payload).ok()?;
        let raw = value
            .get("grantee")
            .and_then(Value::as_str)?
            .trim()
            .to_string();
        if raw.is_empty() {
            return None;
        }
        let email = raw.to_lowercase();

        match op {
            JsonDbOp::Unshare => {
                let grantee_key = crypto.blind_index(SHARES_ENTITY, &email);
                controller.invalidate_share_resolutions(entity, id, &grantee_key, sender);
                let mut rewritten = value;
                rewritten["grantee"] = json!(grantee_key);
                Some(ShareResolution::Rewrite(
                    serde_json::to_vec(&rewritten).ok()?,
                ))
            }
            JsonDbOp::Share => {
                let grantee_key = crypto.blind_index(SHARES_ENTITY, &email);
                let grantee_email = match controller.encrypt_grantee_email(&crypto, &email) {
                    Ok(ciphertext) => ciphertext,
                    Err(e) => {
                        tracing::warn!(error = %e, "share grantee email not encrypted");
                        return Some(ShareResolution::Refused(Self::json_error(
                            500,
                            "failed to encrypt grantee",
                        )));
                    }
                };
                let email_hash = crypto.blind_index(crate::cluster::entity::IDENTITY_LINKS, &raw);
                let local = controller.local_identity_canonical(&email_hash);
                if local.is_some() || !controller.has_remote_nodes() {
                    let mut rewritten = value;
                    rewritten["grantee_key"] = json!(grantee_key);
                    rewritten["grantee_email"] = json!(grantee_email);
                    rewritten["grantee"] = json!(local);
                    Some(ShareResolution::Rewrite(
                        serde_json::to_vec(&rewritten).ok()?,
                    ))
                } else {
                    let permission = value
                        .get("permission")
                        .and_then(Value::as_str)
                        .unwrap_or("view")
                        .to_string();
                    let cascade = value
                        .get("cascade")
                        .and_then(Value::as_bool)
                        .unwrap_or(false);
                    let cont = ShareResolveContinuation {
                        email_hash,
                        entity: entity.to_string(),
                        id: id.to_string(),
                        grantee_key,
                        grantee_email,
                        permission,
                        cascade,
                        granted_by: sender.unwrap_or("").to_string(),
                        response_topic: response_topic.to_string(),
                        correlation_data: correlation_data.map(<[u8]>::to_vec),
                        invalidated: false,
                    };
                    controller.begin_identity_scatter(cont).await;
                    Some(ShareResolution::Suspended)
                }
            }
            _ => None,
        }
    }

    fn take_field_from_payload(payload: &[u8], field: &str) -> Option<(Vec<u8>, Value)> {
        let mut data: Value = serde_json::from_slice(payload).ok()?;
        let taken = data.as_object_mut()?.remove(field)?;
        Some((serde_json::to_vec(&data).ok()?, taken))
    }

    fn refuse_until_primary_role<T: ClusterTransport>(
        controller: &NodeController<T>,
        partition: PartitionId,
    ) -> Option<Vec<u8>> {
        (controller.is_primary_for_partition(partition)
            && !controller.holds_primary_role(partition))
        .then(|| helpers::json_write_failure(db::DbDataStoreError::NotPrimary))
    }

    fn check_cluster_ownership<T: ClusterTransport>(
        controller: &mut NodeController<T>,
        entity: &str,
        id: &str,
        owner_field: &str,
        sender: &str,
    ) -> Option<Vec<u8>> {
        let Some(existing) = controller.db_get(entity, id) else {
            return controller
                .holds_primary_role(data_partition(entity, id))
                .then(|| Self::json_error(404, &format!("entity not found: {entity} id={id}")));
        };
        let Ok(data) = serde_json::from_slice::<Value>(&existing.data) else {
            return Some(Self::json_error(403, "permission denied"));
        };
        let owner_value = data.get(owner_field).and_then(Value::as_str);
        if owner_value != Some(sender) {
            return Some(Self::json_error(403, "permission denied"));
        }
        None
    }

    async fn handle_json_create<T: ClusterTransport>(
        &self,
        controller: &mut NodeController<T>,
        entity: &str,
        payload: &[u8],
        mqtt_ctx: &super::MqttRequestContext<'_>,
    ) -> JsonOpResult {
        let response_topic = mqtt_ctx.response_topic.unwrap_or("");
        let correlation_data = mqtt_ctx.correlation_data;
        let sender = mqtt_ctx.sender;
        let client_id = mqtt_ctx.client_id;

        let parsed: Value = match serde_json::from_slice(payload) {
            Ok(v) => v,
            Err(_) => return JsonOpResult::Response(Self::json_error(400, "invalid JSON payload")),
        };

        let mut data =
            match mqdb_core::ttl::resolve_ttl_expiry(parsed, std::time::SystemTime::now()) {
                Ok(v) => v,
                Err(e) => {
                    tracing::error!(error = %e, "internal error in client request");
                    return JsonOpResult::Response(Self::json_error(500, "internal error"));
                }
            };

        if let Value::Object(ref mut obj) = data {
            obj.remove("_version");
            obj.insert("_version".to_string(), Value::Number(1.into()));
        }

        if let OwnershipDecision::Check {
            owner_field,
            sender: uid,
        } = self.ownership.evaluate(entity, sender)
        {
            data = match claim_owner_on_create(data, owner_field, uid) {
                Ok(claimed) => claimed,
                Err(refusal) => {
                    return JsonOpResult::Response(Self::json_error(
                        refusal.code().as_u16(),
                        &refusal.message(),
                    ));
                }
            };
        }

        if let Some(err) = Self::reject_refused_create(entity, &data) {
            return JsonOpResult::Response(err);
        }

        let (partition, id) = if let Some(client_id) = data.get("id").and_then(Value::as_str) {
            (data_partition(entity, client_id), client_id.to_string())
        } else {
            let p = controller.pick_partition_for_create();
            (p, crate::cluster::db::generate_id_for_partition(entity, p))
        };

        let vault_crypto = self.resolve_vault_crypto(entity, sender);
        if let Some(obj) = data.as_object_mut() {
            obj.insert("id".to_string(), Value::String(id.clone()));
        }

        if let Some(err) = Self::validate_against_schema(controller, entity, &data) {
            return JsonOpResult::Response(err);
        }

        if !controller.is_primary_for_partition(partition) {
            let forward_data =
                self.vault_encrypt_if_needed(vault_crypto.as_ref(), entity, &id, data);
            let encrypted_payload = serde_json::to_vec(&forward_data).unwrap_or_default();
            return match self
                .try_forward_create(controller, partition, entity, &encrypted_payload, mqtt_ctx)
                .await
            {
                Some(payload) => JsonOpResult::Response(payload),
                None => JsonOpResult::NoResponse,
            };
        }

        let ctx = JsonOpContext {
            entity,
            id: Some(&id),
            partition,
            sender,
            client_id,
            response_topic,
            correlation_data,
        };
        self.execute_local_create(controller, &ctx, data, vault_crypto.as_ref())
            .await
    }

    async fn try_forward_create<T: ClusterTransport>(
        &self,
        controller: &mut NodeController<T>,
        partition: PartitionId,
        entity: &str,
        payload: &[u8],
        mqtt_ctx: &super::MqttRequestContext<'_>,
    ) -> Option<Vec<u8>> {
        let forwarded = controller
            .forward_json_db_request(
                partition,
                ForwardedJsonRequest {
                    op: JsonDbOp::Create,
                    entity,
                    id: None,
                    payload,
                    response_topic: mqtt_ctx.response_topic.unwrap_or(""),
                    correlation_data: mqtt_ctx.correlation_data,
                    origin: EventOrigin::new(mqtt_ctx.sender, mqtt_ctx.client_id),
                    requested_owner: None,
                },
            )
            .await;
        match forwarded {
            Ok(()) => {
                tracing::debug!(partition = partition.get(), "json_create_forwarded");
                None
            }
            Err(refusal) => Some(refusal.reply()),
        }
    }

    async fn execute_local_create<T: ClusterTransport>(
        &self,
        controller: &mut NodeController<T>,
        ctx: &JsonOpContext<'_>,
        mut data: Value,
        vault_crypto: Option<&mqdb_vault::VaultCrypto>,
    ) -> JsonOpResult {
        let entity = ctx.entity;
        let id = ctx.id.unwrap_or("");
        let partition = ctx.partition;
        let sender = ctx.sender;
        let client_id = ctx.client_id;
        let response_topic = ctx.response_topic;
        let correlation_data = ctx.correlation_data;

        if let Err(error) = controller.create_precondition(entity, id) {
            return JsonOpResult::Response(helpers::json_record_write_failure(entity, id, error));
        }
        if let Some(obj) = data.as_object_mut() {
            obj.remove(mqdb_core::protocol::FK_EXPECTED_FIELD);
        }
        let request_id = uuid::Uuid::new_v4().to_string();

        let fk_result = match controller.start_fk_existence_check(entity, &data).await {
            Ok(r) => r,
            Err(msg) => return JsonOpResult::Response(Self::json_error(409, &msg)),
        };

        if !fk_result.pending_remote.is_empty() {
            return JsonOpResult::PendingFkCheck(Box::new(PendingFkWork {
                pending_checks: fk_result.pending_remote,
                continuation: FkCheckContinuation::CreateFromDbHandler {
                    entity: entity.to_string(),
                    id: id.to_string(),
                    data,
                    partition,
                    request_id,
                    sender: sender.map(str::to_string),
                    client_id: client_id.map(str::to_string),
                    response_topic: response_topic.to_string(),
                    correlation_data: correlation_data.map(<[u8]>::to_vec),
                },
            }));
        }

        self.reserve_unique_then_create(controller, ctx, data, vault_crypto, request_id)
            .await
    }

    async fn reserve_unique_then_create<T: ClusterTransport>(
        &self,
        controller: &mut NodeController<T>,
        ctx: &JsonOpContext<'_>,
        data: Value,
        vault_crypto: Option<&mqdb_vault::VaultCrypto>,
        request_id: String,
    ) -> JsonOpResult {
        let now_ms = Self::current_time_ms();
        let entity = ctx.entity;
        let id = ctx.id.unwrap_or("");
        let partition = ctx.partition;
        let sender = ctx.sender;
        let client_id = ctx.client_id;
        let response_topic = ctx.response_topic;
        let correlation_data = ctx.correlation_data;

        let phase1 = match controller
            .start_unique_constraint_check(entity, id, &data, partition, &request_id, now_ms)
            .await
        {
            Ok(p) => p,
            Err(failure) => {
                return JsonOpResult::Response(Self::json_error(
                    failure.http_code(),
                    &failure.message(),
                ));
            }
        };

        let constraint_data = data.clone();
        let data = self.vault_encrypt_if_needed(vault_crypto, entity, id, data);

        if !phase1.pending_remote.is_empty() || !phase1.pending_quorum.is_empty() {
            return JsonOpResult::PendingUniqueCheck(Box::new(PendingUniqueWork {
                phase1,
                continuation: UniqueCheckContinuation::CreateFromDbHandler {
                    entity: entity.to_string(),
                    id: id.to_string(),
                    data,
                    constraint_data,
                    request_id,
                    now_ms,
                    sender: sender.map(str::to_string),
                    client_id: client_id.map(str::to_string),
                    response_topic: response_topic.to_string(),
                    correlation_data: correlation_data.map(<[u8]>::to_vec),
                },
            }));
        }

        Self::complete_create(
            controller,
            ctx,
            &data,
            &constraint_data,
            &request_id,
            now_ms,
        )
        .await
    }

    async fn complete_create<T: ClusterTransport>(
        controller: &mut NodeController<T>,
        ctx: &JsonOpContext<'_>,
        data: &Value,
        constraint_data: &Value,
        request_id: &str,
        now_ms: u64,
    ) -> JsonOpResult {
        let entity = ctx.entity;
        let id = ctx.id.unwrap_or("");
        let partition = ctx.partition;
        let sender = ctx.sender;
        let client_id = ctx.client_id;

        let data_bytes = serde_json::to_vec(data).unwrap_or_default();

        JsonOpResult::Response(
            match controller
                .db_create_with_event(
                    entity,
                    id,
                    &data_bytes,
                    data.clone(),
                    now_ms,
                    EventOrigin::new(sender, client_id),
                )
                .await
            {
                Ok(db_entity) => {
                    controller
                        .commit_unique_constraints(entity, constraint_data, request_id)
                        .await;
                    helpers::json_ok_with_id(db_entity.id_str(), data)
                }
                Err(error) => {
                    controller
                        .release_unique_constraints(
                            entity,
                            id,
                            constraint_data,
                            partition,
                            request_id,
                            now_ms,
                        )
                        .await;
                    helpers::json_record_write_failure(entity, id, error)
                }
            },
        )
    }

    async fn handle_json_read<T: ClusterTransport>(
        &self,
        controller: &mut NodeController<T>,
        entity: &str,
        id: &str,
        payload: &[u8],
        mqtt_ctx: &super::MqttRequestContext<'_>,
    ) -> JsonOpResult {
        let response_topic = mqtt_ctx.response_topic.unwrap_or("");
        let correlation_data = mqtt_ctx.correlation_data;
        let sender = mqtt_ctx.sender;
        let start = std::time::Instant::now();
        let partition = data_partition(entity, id);
        let can_serve = controller.can_serve_reads(partition);
        let node_id = controller.node_id().get();

        tracing::info!(
            node = node_id,
            partition = partition.get(),
            can_serve,
            entity,
            "json_read_start"
        );

        if !can_serve {
            let forwarded = controller
                .forward_json_db_request(
                    partition,
                    ForwardedJsonRequest {
                        op: JsonDbOp::Read,
                        entity,
                        id: Some(id),
                        payload,
                        response_topic,
                        correlation_data,
                        origin: EventOrigin::new(sender, mqtt_ctx.client_id),
                        requested_owner: None,
                    },
                )
                .await;
            return match forwarded {
                Ok(()) => {
                    tracing::info!(
                        node = node_id,
                        partition = partition.get(),
                        elapsed_us = crate::cluster::node_controller::elapsed_micros(start),
                        forwarded = true,
                        "json_read_forwarded"
                    );
                    JsonOpResult::NoResponse
                }
                Err(refusal) => {
                    tracing::warn!(
                        node = node_id,
                        partition = partition.get(),
                        elapsed_us = crate::cluster::node_controller::elapsed_micros(start),
                        "json_read_forward_failed"
                    );
                    JsonOpResult::Response(refusal.reply())
                }
            };
        }

        let projection = parse_projection(payload);

        let result = match controller.db_get(entity, id) {
            Some(db_entity) => {
                if let Some(ref fields) = projection
                    && let Some(err) = Self::validate_projection_fields(controller, entity, fields)
                {
                    return JsonOpResult::Response(err);
                }
                let mut data: Value =
                    serde_json::from_slice(&db_entity.data).unwrap_or(Value::Null);
                if let Some(crypto) = self.resolve_vault_crypto(entity, sender) {
                    let skip =
                        mqdb_vault::transform::build_vault_skip_fields(entity, &self.ownership);
                    mqdb_vault::transform::vault_decrypt_fields(
                        &crypto, entity, id, &mut data, &skip,
                    );
                }
                let data = if let Some(ref fields) = projection {
                    mqdb_core::types::project_fields(data, fields)
                } else {
                    data
                };
                helpers::json_ok_with_id(db_entity.id_str(), &data)
            }
            None => Self::json_error(404, &format!("entity not found: {entity} id={id}")),
        };

        tracing::info!(
            node = node_id,
            partition = partition.get(),
            elapsed_us = crate::cluster::node_controller::elapsed_micros(start),
            forwarded = false,
            "json_read_complete"
        );

        JsonOpResult::Response(result)
    }

    async fn handle_json_update<T: ClusterTransport>(
        &self,
        controller: &mut NodeController<T>,
        entity: &str,
        id: &str,
        payload: &[u8],
        mqtt_ctx: &super::MqttRequestContext<'_>,
    ) -> JsonOpResult {
        let updates = match helpers::update_fields(payload) {
            Ok(v) => v,
            Err(message) => return JsonOpResult::Response(Self::json_error(400, &message)),
        };

        let ctx = JsonOpContext {
            entity,
            id: Some(id),
            partition: data_partition(entity, id),
            sender: mqtt_ctx.sender,
            client_id: mqtt_ctx.client_id,
            response_topic: mqtt_ctx.response_topic.unwrap_or(""),
            correlation_data: mqtt_ctx.correlation_data,
        };
        self.execute_local_update(controller, &ctx, updates).await
    }

    async fn execute_local_update<T: ClusterTransport>(
        &self,
        controller: &mut NodeController<T>,
        ctx: &JsonOpContext<'_>,
        mut updates: Value,
    ) -> JsonOpResult {
        let entity = ctx.entity;
        let id = ctx.id.unwrap_or("");
        let sender = ctx.sender;
        let client_id = ctx.client_id;
        let response_topic = ctx.response_topic;
        let correlation_data = ctx.correlation_data;

        if let Some(obj) = updates.as_object_mut() {
            obj.remove(mqdb_core::protocol::FK_EXPECTED_FIELD);
        }
        let expected_version = match mqdb_core::protocol::take_expected_version(&mut updates) {
            Ok(v) => v,
            Err(e) => return JsonOpResult::Response(Self::json_error(400, &e.to_string())),
        };
        let vault_crypto = self.resolve_vault_crypto(entity, sender);
        let Some(old_data) = self.read_for_update(controller, entity, id, vault_crypto.as_ref())
        else {
            return JsonOpResult::Response(Self::json_error(
                404,
                &format!("entity not found: {entity} id={id}"),
            ));
        };
        let update = PendingUpdate::new(id, &old_data, updates, expected_version);
        let merged_data = match update.apply_to(Some(old_data.clone())) {
            Ok(merged) => merged,
            Err(refusal) => {
                return JsonOpResult::Response(Self::json_error(
                    refusal.code(),
                    &refusal.message(entity, id),
                ));
            }
        };

        if let Some(err) = Self::validate_against_schema(controller, entity, &merged_data) {
            return JsonOpResult::Response(err);
        }

        let request_id = uuid::Uuid::new_v4().to_string();
        let partition = ctx.partition;

        let fk_result = match controller
            .start_fk_existence_check(entity, &merged_data)
            .await
        {
            Ok(r) => r,
            Err(msg) => return JsonOpResult::Response(Self::json_error(409, &msg)),
        };

        let (new_diff, old_diff) =
            controller.compute_unique_field_diffs(entity, &old_data, &merged_data);

        let merged_data =
            self.vault_encrypt_if_needed(vault_crypto.as_ref(), entity, id, merged_data);

        if !fk_result.pending_remote.is_empty() {
            return JsonOpResult::PendingFkCheck(Box::new(PendingFkWork {
                pending_checks: fk_result.pending_remote,
                continuation: FkCheckContinuation::UpdateFromDbHandler {
                    entity: entity.to_string(),
                    id: id.to_string(),
                    update,
                    partition,
                    request_id,
                    new_diff,
                    old_diff,
                    sender: sender.map(str::to_string),
                    client_id: client_id.map(str::to_string),
                    response_topic: response_topic.to_string(),
                    correlation_data: correlation_data.map(<[u8]>::to_vec),
                },
            }));
        }

        Self::reserve_unique_then_update(
            controller,
            ctx,
            PendingUpdateWrite {
                update,
                merged_data,
                new_diff,
                old_diff,
                request_id,
            },
        )
        .await
    }

    async fn reserve_unique_then_update<T: ClusterTransport>(
        controller: &mut NodeController<T>,
        ctx: &JsonOpContext<'_>,
        write: PendingUpdateWrite,
    ) -> JsonOpResult {
        let PendingUpdateWrite {
            update,
            merged_data,
            new_diff,
            old_diff,
            request_id,
        } = write;
        let now_ms = Self::current_time_ms();
        let entity = ctx.entity;
        let id = ctx.id.unwrap_or("");
        let partition = ctx.partition;
        let sender = ctx.sender;
        let client_id = ctx.client_id;
        let response_topic = ctx.response_topic;
        let correlation_data = ctx.correlation_data;
        let has_unique_changes = new_diff.as_object().is_some_and(|m| !m.is_empty());

        if has_unique_changes {
            let phase1 = match controller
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
                Ok(p) => p,
                Err(failure) => {
                    return JsonOpResult::Response(Self::json_error(
                        failure.http_code(),
                        &failure.message(),
                    ));
                }
            };

            if !phase1.pending_remote.is_empty() || !phase1.pending_quorum.is_empty() {
                return JsonOpResult::PendingUniqueCheck(Box::new(PendingUniqueWork {
                    phase1,
                    continuation: UniqueCheckContinuation::UpdateFromDbHandler {
                        entity: entity.to_string(),
                        id: id.to_string(),
                        update,
                        partition,
                        request_id,
                        now_ms,
                        new_diff,
                        old_diff,
                        sender: sender.map(str::to_string),
                        client_id: client_id.map(str::to_string),
                        response_topic: response_topic.to_string(),
                        correlation_data: correlation_data.map(<[u8]>::to_vec),
                    },
                }));
            }
        }

        let unique_diffs = UniqueDiffs {
            has_changes: has_unique_changes,
            new_diff: &new_diff,
            old_diff: &old_diff,
        };
        Self::complete_update(
            controller,
            ctx,
            &merged_data,
            &request_id,
            now_ms,
            &unique_diffs,
        )
        .await
    }

    async fn complete_update<T: ClusterTransport>(
        controller: &mut NodeController<T>,
        ctx: &JsonOpContext<'_>,
        merged_data: &Value,
        request_id: &str,
        now_ms: u64,
        unique_diffs: &UniqueDiffs<'_>,
    ) -> JsonOpResult {
        let entity = ctx.entity;
        let id = ctx.id.unwrap_or("");
        let partition = ctx.partition;
        let sender = ctx.sender;
        let client_id = ctx.client_id;
        let has_unique_changes = unique_diffs.has_changes;
        let new_diff = unique_diffs.new_diff;
        let old_diff = unique_diffs.old_diff;

        let data_bytes = serde_json::to_vec(merged_data).unwrap_or_default();

        JsonOpResult::Response(
            match controller
                .db_update_with_event(
                    entity,
                    id,
                    &data_bytes,
                    merged_data.clone(),
                    now_ms,
                    EventOrigin::new(sender, client_id),
                )
                .await
            {
                Ok(db_entity) => {
                    if has_unique_changes {
                        controller
                            .commit_unique_constraints(entity, new_diff, request_id)
                            .await;
                        controller
                            .release_unique_constraints(entity, id, old_diff, partition, id, now_ms)
                            .await;
                    }
                    helpers::json_ok_with_id(db_entity.id_str(), merged_data)
                }
                Err(error) => {
                    if has_unique_changes {
                        controller
                            .release_unique_constraints(
                                entity, id, new_diff, partition, request_id, now_ms,
                            )
                            .await;
                    }
                    helpers::json_record_write_failure(entity, id, error)
                }
            },
        )
    }

    async fn handle_json_delete<T: ClusterTransport>(
        &self,
        controller: &mut NodeController<T>,
        entity: &str,
        id: &str,
        expected_version: Option<u64>,
        mqtt_ctx: &super::MqttRequestContext<'_>,
    ) -> JsonOpResult {
        let sender = mqtt_ctx.sender;
        let client_id = mqtt_ctx.client_id;
        let response_topic = mqtt_ctx.response_topic.unwrap_or("");
        let correlation_data = mqtt_ctx.correlation_data;

        if let Err(refusal) = controller.delete_precondition(entity, id, expected_version) {
            return JsonOpResult::Response(refusal);
        }

        let (local_results, pending_remote) =
            match controller.start_fk_reverse_lookup(entity, id, sender).await {
                Ok(pair) => pair,
                Err(msg) => return JsonOpResult::Response(Self::json_error(409, &msg)),
            };

        if !pending_remote.is_empty() {
            return JsonOpResult::PendingFkDelete(Box::new(PendingFkDeleteWork {
                local_results,
                pending_lookups: pending_remote,
                continuation: FkDeleteContinuation::DeleteFromDbHandler {
                    entity: entity.to_string(),
                    id: id.to_string(),
                    expected_version,
                    sender: sender.map(str::to_string),
                    client_id: client_id.map(str::to_string),
                    response_topic: response_topic.to_string(),
                    correlation_data: correlation_data.map(<[u8]>::to_vec),
                },
            }));
        }

        let all_results = match controller.collect_local_cascade(entity, id, local_results, sender)
        {
            Ok(results) => results,
            Err(msg) => return JsonOpResult::Response(Self::json_error(409, &msg)),
        };
        let plan = match controller.plan_fk_delete(
            entity,
            id,
            &all_results,
            EventOrigin::new(sender, client_id),
            DeleteRequester::Client,
        ) {
            Ok(plan) => plan,
            Err(payload) => return JsonOpResult::Response(payload),
        };
        let ctx = JsonOpContext {
            entity,
            id: Some(id),
            partition: data_partition(entity, id),
            sender,
            client_id,
            response_topic,
            correlation_data,
        };
        JsonOpResult::Response(Self::execute_delete(controller, &ctx, &plan).await)
    }

    async fn execute_delete<T: ClusterTransport>(
        controller: &mut NodeController<T>,
        ctx: &JsonOpContext<'_>,
        plan: &FkDeletePlan,
    ) -> Vec<u8> {
        let entity = ctx.entity;
        let id = ctx.id.unwrap_or("");
        let sender = ctx.sender;
        let client_id = ctx.client_id;

        match controller
            .delete_record_replicated(entity, id, plan, EventOrigin::new(sender, client_id))
            .await
        {
            Ok(()) => {
                let result = json!({
                    "status": "ok",
                    "data": {"id": id, "deleted": true}
                });
                serde_json::to_vec(&result).unwrap_or_default()
            }
            Err(error) => helpers::json_record_write_failure(entity, id, error),
        }
    }

    async fn handle_json_list<T: ClusterTransport>(
        &self,
        controller: &mut NodeController<T>,
        entity: &str,
        payload: &[u8],
        response_topic: &str,
        correlation_data: Option<&[u8]>,
        sender: Option<&str>,
    ) -> Option<Vec<u8>> {
        let parsed_data: Option<Value> = if payload.is_empty() {
            None
        } else {
            serde_json::from_slice::<Value>(payload).ok()
        };

        let mut filters: Vec<mqdb_core::Filter> = parsed_data
            .as_ref()
            .and_then(|d| d.get("filters"))
            .and_then(|v| serde_json::from_value(v.clone()).ok())
            .unwrap_or_default();

        let hydrate_entity = parsed_data
            .as_ref()
            .and_then(|d| d.get("hydrate_entity"))
            .and_then(Value::as_str);

        if filters.len() > MAX_FILTERS {
            return Some(Self::json_error(
                400,
                &format!(
                    "validation error: too many filters: {} exceeds maximum of {MAX_FILTERS}",
                    filters.len()
                ),
            ));
        }

        let sorts: Vec<mqdb_core::SortOrder> = parsed_data
            .as_ref()
            .and_then(|d| d.get("sort"))
            .and_then(|v| serde_json::from_value(v.clone()).ok())
            .unwrap_or_default();

        if sorts.len() > MAX_SORT_FIELDS {
            return Some(Self::json_error(
                400,
                &format!(
                    "validation error: too many sort fields: {} exceeds maximum of {MAX_SORT_FIELDS}",
                    sorts.len()
                ),
            ));
        }

        let pagination: Option<mqdb_core::Pagination> = parsed_data.as_ref().and_then(|d| {
            d.get("pagination")
                .and_then(|v| serde_json::from_value(v.clone()).ok())
                .or_else(|| {
                    let limit = d
                        .get("limit")
                        .and_then(Value::as_u64)
                        .and_then(|v| usize::try_from(v).ok());
                    let offset = d
                        .get("offset")
                        .and_then(Value::as_u64)
                        .and_then(|v| usize::try_from(v).ok());
                    match (limit, offset) {
                        (Some(l), Some(o)) => Some(mqdb_core::Pagination::new(l, o)),
                        (Some(l), None) => Some(mqdb_core::Pagination::new(l, 0)),
                        (None, Some(o)) => Some(mqdb_core::Pagination::new(usize::MAX, o)),
                        (None, None) => None,
                    }
                })
        });

        if !filters.is_empty()
            && let Some(err) = Self::validate_filter_fields(controller, entity, &filters)
        {
            return Some(err);
        }

        let ownership_check = self.ownership.evaluate(entity, sender);
        if let OwnershipDecision::Check {
            owner_field,
            sender: uid,
        } = &ownership_check
        {
            filters.push(mqdb_core::Filter::new(
                (*owner_field).to_string(),
                mqdb_core::FilterOp::Eq,
                Value::String((*uid).to_string()),
            ));
        }

        let scatter_payload = if matches!(ownership_check, OwnershipDecision::Check { .. }) {
            let mut data: Value = if payload.is_empty() {
                json!({})
            } else {
                serde_json::from_slice(payload).unwrap_or(json!({}))
            };
            data["filters"] = serde_json::to_value(&filters).unwrap_or(json!([]));
            serde_json::to_vec(&data).unwrap_or_default()
        } else {
            payload.to_vec()
        };

        let projection = parse_projection(payload);

        if let Some(ref fields) = projection
            && let Some(err) = Self::validate_projection_fields(controller, entity, fields)
        {
            return Some(err);
        }

        let has_remote_nodes = !controller.alive_nodes().is_empty();

        if has_remote_nodes {
            let started = controller
                .start_scatter_list_query(
                    entity,
                    &scatter_payload,
                    response_topic.to_string(),
                    correlation_data.map(<[u8]>::to_vec),
                    if hydrate_entity.is_some() {
                        Vec::new()
                    } else {
                        filters.clone()
                    },
                    sorts.clone(),
                    projection.clone(),
                    pagination.clone(),
                    sender,
                )
                .await;

            if started {
                return None;
            }
        }

        let vault_crypto = self.resolve_vault_crypto(entity, sender);
        let vault_skip = vault_crypto
            .as_ref()
            .map(|_| mqdb_vault::transform::build_vault_skip_fields(entity, &self.ownership));

        let entities = controller.db_list(entity);
        let mut items: Vec<Value> = entities
            .iter()
            .filter_map(|e| {
                let mut data: Value = serde_json::from_slice(&e.data).ok()?;
                if let (Some(crypto), Some(skip)) = (&vault_crypto, &vault_skip) {
                    mqdb_vault::transform::vault_decrypt_fields(
                        crypto,
                        entity,
                        e.id_str(),
                        &mut data,
                        skip,
                    );
                }
                let data = NodeController::<T>::with_record_id(data, e.id_str());
                if !filters.is_empty() && !NodeController::<T>::matches_filters(&data, &filters) {
                    return None;
                }
                let (item_id, item_data) = match hydrate_entity {
                    Some(resource_entity) => {
                        let resource_id = data.get("resource_id").and_then(Value::as_str)?;
                        let resource = controller.db_get(resource_entity, resource_id)?;
                        let resource_data = NodeController::<T>::with_record_id(
                            serde_json::from_slice(&resource.data).ok()?,
                            resource_id,
                        );
                        (resource_id.to_string(), resource_data)
                    }
                    None => (e.id_str().to_string(), data),
                };
                Some(json!({
                    "id": item_id,
                    "data": item_data
                }))
            })
            .collect();
        NodeController::<T>::sort_list_items(&mut items, &sorts);
        if let Some(ref pagination) = pagination {
            items = items
                .into_iter()
                .skip(pagination.offset)
                .take(pagination.limit)
                .collect();
        }
        items.truncate(MAX_LIST_RESULTS);
        let projected = NodeController::<T>::apply_list_projection(items, projection.as_deref());
        let flattened = helpers::flatten_list_items(projected);

        let result = json!({
            "status": "ok",
            "data": flattened
        });

        Some(serde_json::to_vec(&result).unwrap_or_default())
    }

    pub async fn complete_pending_unique_check<T: ClusterTransport>(
        &self,
        controller: &mut NodeController<T>,
        local_reserved: Vec<(String, Vec<u8>)>,
        remote_results: RemoteReserveResult,
        continuation: UniqueCheckContinuation,
    ) -> Option<super::super::db_handler::DbPublishResponse> {
        match continuation {
            UniqueCheckContinuation::CreateFromDbHandler {
                entity,
                id,
                data,
                constraint_data,
                request_id,
                now_ms,
                sender,
                client_id,
                response_topic,
                correlation_data,
            } => {
                let vault_sender = sender.clone();
                let response_payload = match remote_results {
                    Err((failure, confirmed)) => {
                        controller
                            .release_unique_check_reservations(
                                &entity,
                                &request_id,
                                &local_reserved,
                                &confirmed,
                            )
                            .await;
                        Self::json_error(failure.http_code(), &failure.message())
                    }
                    Ok(confirmed_remotes) => {
                        let data_bytes = serde_json::to_vec(&data).unwrap_or_default();
                        match controller
                            .db_create_with_event(
                                &entity,
                                &id,
                                &data_bytes,
                                data.clone(),
                                now_ms,
                                EventOrigin::new(sender.as_deref(), client_id.as_deref()),
                            )
                            .await
                        {
                            Ok(db_entity) => {
                                controller
                                    .commit_unique_constraints(
                                        &entity,
                                        &constraint_data,
                                        &request_id,
                                    )
                                    .await;
                                helpers::json_ok_with_id(db_entity.id_str(), &data)
                            }
                            Err(error) => {
                                controller
                                    .release_unique_check_reservations(
                                        &entity,
                                        &request_id,
                                        &local_reserved,
                                        &confirmed_remotes,
                                    )
                                    .await;
                                helpers::json_record_write_failure(&entity, &id, error)
                            }
                        }
                    }
                };
                let response_payload = self.vault_decrypt_response_payload(
                    response_payload,
                    &entity,
                    "create",
                    vault_sender.as_deref(),
                );
                Some(super::DbPublishResponse {
                    topic: response_topic,
                    payload: response_payload,
                    correlation_data,
                })
            }
            UniqueCheckContinuation::UpdateFromDbHandler {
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
            } => {
                let vault_sender = sender.clone();
                let response_payload = match remote_results.map(|confirmed| {
                    let merged =
                        self.rebased_update(controller, &entity, &id, sender.as_deref(), &update);
                    (confirmed, merged)
                }) {
                    Err((failure, confirmed)) => {
                        controller
                            .release_unique_check_reservations(
                                &entity,
                                &request_id,
                                &local_reserved,
                                &confirmed,
                            )
                            .await;
                        Self::json_error(failure.http_code(), &failure.message())
                    }
                    Ok((confirmed_remotes, Err(refusal))) => {
                        controller
                            .release_unique_check_reservations(
                                &entity,
                                &request_id,
                                &local_reserved,
                                &confirmed_remotes,
                            )
                            .await;
                        refusal
                    }
                    Ok((confirmed_remotes, Ok(merged_data))) => {
                        let data_bytes = serde_json::to_vec(&merged_data).unwrap_or_default();
                        match controller
                            .db_update_with_event(
                                &entity,
                                &id,
                                &data_bytes,
                                merged_data.clone(),
                                now_ms,
                                EventOrigin::new(sender.as_deref(), client_id.as_deref()),
                            )
                            .await
                        {
                            Ok(db_entity) => {
                                controller
                                    .commit_unique_constraints(&entity, &new_diff, &request_id)
                                    .await;
                                controller
                                    .release_unique_constraints(
                                        &entity, &id, &old_diff, partition, &id, now_ms,
                                    )
                                    .await;
                                helpers::json_ok_with_id(db_entity.id_str(), &merged_data)
                            }
                            Err(error) => {
                                controller
                                    .release_unique_check_reservations(
                                        &entity,
                                        &request_id,
                                        &local_reserved,
                                        &confirmed_remotes,
                                    )
                                    .await;
                                helpers::json_record_write_failure(&entity, &id, error)
                            }
                        }
                    }
                };
                let response_payload = self.vault_decrypt_response_payload(
                    response_payload,
                    &entity,
                    "update",
                    vault_sender.as_deref(),
                );
                Some(super::DbPublishResponse {
                    topic: response_topic,
                    payload: response_payload,
                    correlation_data,
                })
            }
            _ => {
                tracing::error!(
                    "complete_pending_unique_check received misrouted continuation (expected *FromDbHandler)"
                );
                None
            }
        }
    }

    pub async fn complete_pending_fk_delete<T: ClusterTransport>(
        &self,
        controller: &mut NodeController<T>,
        restrict_error: Option<String>,
        side_effects: Vec<crate::cluster::node_controller::fk::FkReverseLookupResult>,
        continuation: FkDeleteContinuation,
    ) -> Option<super::super::db_handler::DbPublishResponse> {
        let (entity, id) = continuation.entity_id();
        let refusal = controller
            .delete_precondition(entity, id, continuation.expected_version())
            .err()
            .or_else(|| restrict_error.map(|msg| Self::json_error(409, &msg)));
        if let Some(payload) = refusal {
            return match continuation {
                FkDeleteContinuation::DeleteFromDbHandler {
                    response_topic,
                    correlation_data,
                    ..
                } => Some(super::DbPublishResponse {
                    topic: response_topic,
                    payload,
                    correlation_data,
                }),
                FkDeleteContinuation::DeleteFromNodeController { .. } => None,
            };
        }

        match continuation {
            FkDeleteContinuation::DeleteFromDbHandler {
                entity,
                id,
                sender,
                client_id,
                response_topic,
                correlation_data,
                ..
            } => {
                let plan = match controller.plan_fk_delete(
                    &entity,
                    &id,
                    &side_effects,
                    EventOrigin::new(sender.as_deref(), client_id.as_deref()),
                    DeleteRequester::Client,
                ) {
                    Ok(plan) => plan,
                    Err(payload) => {
                        return Some(super::DbPublishResponse {
                            topic: response_topic,
                            payload,
                            correlation_data,
                        });
                    }
                };
                let ctx = JsonOpContext {
                    entity: &entity,
                    id: Some(&id),
                    partition: data_partition(&entity, &id),
                    sender: sender.as_deref(),
                    client_id: client_id.as_deref(),
                    response_topic: &response_topic,
                    correlation_data: correlation_data.as_deref(),
                };
                let payload = Self::execute_delete(controller, &ctx, &plan).await;
                Some(super::DbPublishResponse {
                    topic: response_topic,
                    payload,
                    correlation_data,
                })
            }
            FkDeleteContinuation::DeleteFromNodeController { .. } => None,
        }
    }

    pub async fn complete_pending_fk_check<T: ClusterTransport>(
        &self,
        controller: &mut NodeController<T>,
        fk_ok: bool,
        fk_error: Option<String>,
        continuation: FkCheckContinuation,
    ) -> super::FkCheckCompletion {
        use super::FkCheckCompletion;

        if !fk_ok {
            let msg = fk_error.unwrap_or_else(|| "FK constraint violation".to_string());
            let payload = Self::json_error(409, &msg);
            return match continuation {
                FkCheckContinuation::CreateFromDbHandler {
                    response_topic,
                    correlation_data,
                    ..
                }
                | FkCheckContinuation::UpdateFromDbHandler {
                    response_topic,
                    correlation_data,
                    ..
                } => FkCheckCompletion::Done(Some(super::DbPublishResponse {
                    topic: response_topic,
                    payload,
                    correlation_data,
                })),
                _ => FkCheckCompletion::Done(None),
            };
        }

        match continuation {
            FkCheckContinuation::CreateFromDbHandler {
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
                let crypto = self.resolve_vault_crypto(&entity, sender.as_deref());
                let ctx = JsonOpContext {
                    entity: &entity,
                    id: Some(&id),
                    partition,
                    sender: sender.as_deref(),
                    client_id: client_id.as_deref(),
                    response_topic: &response_topic,
                    correlation_data: correlation_data.as_deref(),
                };
                let result = self
                    .reserve_unique_then_create(controller, &ctx, data, crypto.as_ref(), request_id)
                    .await;
                match result {
                    JsonOpResult::Response(payload) => {
                        let payload = self.vault_decrypt_response_payload(
                            payload,
                            &entity,
                            "create",
                            sender.as_deref(),
                        );
                        FkCheckCompletion::Done(Some(super::DbPublishResponse {
                            topic: response_topic,
                            payload,
                            correlation_data,
                        }))
                    }
                    JsonOpResult::PendingUniqueCheck(pending) => {
                        FkCheckCompletion::NeedUniqueCheck(pending)
                    }
                    JsonOpResult::PendingFkCheck(_)
                    | JsonOpResult::PendingFkDelete(_)
                    | JsonOpResult::NoResponse => FkCheckCompletion::Done(None),
                }
            }
            FkCheckContinuation::UpdateFromDbHandler {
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
                let ctx = JsonOpContext {
                    entity: &entity,
                    id: Some(&id),
                    partition,
                    sender: sender.as_deref(),
                    client_id: client_id.as_deref(),
                    response_topic: &response_topic,
                    correlation_data: correlation_data.as_deref(),
                };
                let result =
                    match self.rebased_update(controller, &entity, &id, sender.as_deref(), &update)
                    {
                        Ok(merged_data) => {
                            Self::reserve_unique_then_update(
                                controller,
                                &ctx,
                                PendingUpdateWrite {
                                    update,
                                    merged_data,
                                    new_diff,
                                    old_diff,
                                    request_id,
                                },
                            )
                            .await
                        }
                        Err(refusal) => JsonOpResult::Response(refusal),
                    };
                match result {
                    JsonOpResult::Response(payload) => {
                        let payload = self.vault_decrypt_response_payload(
                            payload,
                            &entity,
                            "update",
                            sender.as_deref(),
                        );
                        FkCheckCompletion::Done(Some(super::DbPublishResponse {
                            topic: response_topic,
                            payload,
                            correlation_data,
                        }))
                    }
                    JsonOpResult::PendingUniqueCheck(pending) => {
                        FkCheckCompletion::NeedUniqueCheck(pending)
                    }
                    JsonOpResult::PendingFkCheck(_)
                    | JsonOpResult::PendingFkDelete(_)
                    | JsonOpResult::NoResponse => FkCheckCompletion::Done(None),
                }
            }
            _ => {
                tracing::error!(
                    "complete_pending_fk_check received misrouted continuation (expected *FromDbHandler)"
                );
                FkCheckCompletion::Done(None)
            }
        }
    }

    fn read_for_update<T: ClusterTransport>(
        &self,
        controller: &NodeController<T>,
        entity: &str,
        id: &str,
        vault_crypto: Option<&mqdb_vault::VaultCrypto>,
    ) -> Option<Value> {
        let mut record = controller.current_record(entity, id)?;
        if let Some(crypto) = vault_crypto {
            let skip = mqdb_vault::transform::build_vault_skip_fields(entity, &self.ownership);
            mqdb_vault::transform::vault_decrypt_fields(crypto, entity, id, &mut record, &skip);
        }
        Some(record)
    }

    fn rebased_update<T: ClusterTransport>(
        &self,
        controller: &NodeController<T>,
        entity: &str,
        id: &str,
        sender: Option<&str>,
        update: &PendingUpdate,
    ) -> Result<Value, Vec<u8>> {
        let vault_crypto = self.resolve_vault_crypto(entity, sender);
        let current = self.read_for_update(controller, entity, id, vault_crypto.as_ref());
        let merged = update
            .apply_to(current)
            .map_err(|refusal| Self::json_error(refusal.code(), &refusal.message(entity, id)))?;
        if let Some(err) = Self::validate_against_schema(controller, entity, &merged) {
            return Err(err);
        }
        Ok(self.vault_encrypt_if_needed(vault_crypto.as_ref(), entity, id, merged))
    }

    fn vault_encrypt_update_delta(
        &self,
        entity: &str,
        id: &str,
        payload: &[u8],
        sender: Option<&str>,
    ) -> Vec<u8> {
        let Some(crypto) = self.resolve_vault_crypto(entity, sender) else {
            return payload.to_vec();
        };
        let Ok(mut delta) = serde_json::from_slice::<Value>(payload) else {
            return payload.to_vec();
        };
        let skip = mqdb_vault::transform::build_vault_skip_fields(entity, &self.ownership);
        mqdb_vault::transform::vault_encrypt_fields(&crypto, entity, id, &mut delta, &skip);
        serde_json::to_vec(&delta).unwrap_or_else(|_| payload.to_vec())
    }
}
