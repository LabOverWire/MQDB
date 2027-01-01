// Copyright 2025-2026 LabOverWire. All rights reserved.
// SPDX-License-Identifier: AGPL-3.0-only

use super::unique_constraint_add::{AdminReply, PendingUniqueAdd, publish_admin_reply};
use super::{AdminRequest, ClusteredAgent};
use crate::cluster::{NUM_PARTITIONS, NodeId, PartitionId};
use mqdb_agent::auth_config::AuthProviders;
use mqdb_agent::database::is_valid_backup_name;
use mqdb_agent::response_limit::ReplyKind;
use mqdb_core::protocol::{AdminOperation, parse_admin_topic};
use mqdb_core::transport::{ErrorCode, Response};
use mqtt5::broker::{AclRule, Permission};
use serde_json::{Value, json};
use tokio::sync::oneshot;
use tracing::warn;

impl ClusteredAgent {
    pub(super) async fn handle_admin_request(
        &self,
        client: &mqtt5::client::MqttClient,
        req: AdminRequest,
    ) {
        let Some(response_topic) = req.response_topic else {
            warn!(topic = %req.topic, "admin request without response topic");
            return;
        };
        if let Some(authorizer) = self.publish_authorizer.get()
            && !authorizer
                .authorize_publish(
                    req.client_id.as_deref().unwrap_or_default(),
                    req.sender.as_deref(),
                    &response_topic,
                )
                .await
        {
            warn!(
                topic = %req.topic,
                response_topic,
                client_id = req.client_id,
                "admin request refused: the sender may not publish to its response topic"
            );
            return;
        }

        let kind = parse_admin_topic(&req.topic).map_or(ReplyKind::Read, |op| ReplyKind::from(&op));
        let response = if req.topic == "$DB/_health" {
            self.build_health_response().await
        } else if req.topic == "$SYS/mqdb/cluster/status" {
            self.build_status_response().await
        } else if req.topic == "$SYS/mqdb/cluster/rebalance" {
            self.handle_rebalance_request().await
        } else if matches!(
            parse_admin_topic(&req.topic),
            Some(
                AdminOperation::Subscribe
                    | AdminOperation::Heartbeat { .. }
                    | AdminOperation::Unsubscribe { .. }
            )
        ) {
            Response::error(
                ErrorCode::Forbidden,
                "subscription endpoints not supported in cluster mode",
            )
        } else if let Some(entity) = req.topic.strip_prefix("$DB/_admin/schema/") {
            if let Some(entity) = entity.strip_suffix("/set") {
                self.handle_schema_set(entity, &req.payload).await
            } else if let Some(entity) = entity.strip_suffix("/get") {
                self.handle_schema_get(entity).await
            } else {
                Response::error(ErrorCode::BadRequest, "invalid schema operation")
            }
        } else if req.topic == "$DB/_admin/catalog" {
            self.handle_catalog().await
        } else if let Some(rest) = req.topic.strip_prefix("$DB/_admin/index/") {
            if rest.ends_with("/add") {
                Response::error(
                    ErrorCode::Forbidden,
                    "index management is only supported in agent mode",
                )
            } else {
                Response::error(ErrorCode::BadRequest, "invalid index operation")
            }
        } else if let Some(rest) = req.topic.strip_prefix("$DB/_admin/constraint/") {
            match self.handle_constraint_request(rest, &req.payload).await {
                AdminReply::Ready(response) => response,
                AdminReply::AfterScan(pending) => {
                    let client = client.clone();
                    let correlation_data = req.correlation_data;
                    tokio::spawn(async move {
                        let response = pending.finish().await;
                        publish_admin_reply(
                            &client,
                            &response_topic,
                            correlation_data,
                            kind,
                            &response,
                        )
                        .await;
                    });
                    return;
                }
            }
        } else if req.topic == "$DB/_admin/backup" {
            self.handle_backup_create(&req.payload)
        } else if req.topic == "$DB/_admin/backup/list" {
            self.handle_backup_list()
        } else if req.topic == "$DB/_admin/restore" {
            Response::error(
                ErrorCode::BadRequest,
                "restore is not supported in cluster mode",
            )
        } else if req.topic == "$DB/_admin/consumer-groups" {
            Self::handle_consumer_group_list()
        } else if let Some(name) = req.topic.strip_prefix("$DB/_admin/consumer-groups/") {
            Self::handle_consumer_group_show(name)
        } else if req.topic.starts_with("$DB/_auth/") {
            Response::error(
                ErrorCode::Forbidden,
                "auth endpoints not supported in cluster mode",
            )
        } else if req.topic.starts_with("$DB/_vault/") {
            Response::error(
                ErrorCode::Forbidden,
                "vault admin not supported in cluster mode",
            )
        } else if let Some(rest) = req.topic.strip_prefix("$DB/_admin/") {
            self.handle_user_acl_request(rest, &req.payload, &req.topic)
                .await
        } else {
            Response::error(
                ErrorCode::BadRequest,
                format!("unknown admin command: {}", req.topic),
            )
        };

        publish_admin_reply(
            client,
            &response_topic,
            req.correlation_data,
            kind,
            &response,
        )
        .await;
    }

    async fn handle_constraint_request(&self, rest: &str, payload: &[u8]) -> AdminReply {
        if let Some(entity) = rest.strip_suffix("/add") {
            self.handle_constraint_add(entity, payload).await
        } else if let Some(entity) = rest.strip_suffix("/list") {
            AdminReply::Ready(self.handle_constraint_list(entity).await)
        } else if let Some(entity) = rest.strip_suffix("/remove") {
            AdminReply::Ready(self.handle_constraint_remove(entity, payload).await)
        } else {
            AdminReply::Ready(Response::error(
                ErrorCode::BadRequest,
                "invalid constraint operation",
            ))
        }
    }

    async fn handle_user_acl_request(
        &self,
        rest: &str,
        raw_payload: &[u8],
        topic: &str,
    ) -> Response {
        let payload: Value = if raw_payload.is_empty() {
            Value::Null
        } else {
            serde_json::from_slice(raw_payload).unwrap_or(Value::Null)
        };
        match rest {
            "users/add" => handle_user_add(self.auth_providers.as_deref(), &payload),
            "users/delete" => handle_user_delete(self.auth_providers.as_deref(), &payload),
            "users/list" => handle_user_list(self.auth_providers.as_deref()),
            "acl/rules/add" => handle_acl_rule_add(self.auth_providers.as_deref(), &payload).await,
            "acl/rules/remove" => {
                handle_acl_rule_remove(self.auth_providers.as_deref(), &payload).await
            }
            "acl/rules/list" => {
                handle_acl_rule_list(self.auth_providers.as_deref(), &payload).await
            }
            "acl/roles/add" => handle_acl_role_add(self.auth_providers.as_deref(), &payload).await,
            "acl/roles/delete" => {
                handle_acl_role_delete(self.auth_providers.as_deref(), &payload).await
            }
            "acl/roles/list" => handle_acl_role_list(self.auth_providers.as_deref()).await,
            "acl/assignments/assign" => {
                handle_acl_assignment_assign(self.auth_providers.as_deref(), &payload).await
            }
            "acl/assignments/unassign" => {
                handle_acl_assignment_unassign(self.auth_providers.as_deref(), &payload).await
            }
            "acl/assignments/list" => {
                handle_acl_assignment_list(self.auth_providers.as_deref(), &payload).await
            }
            _ => Response::error(
                ErrorCode::BadRequest,
                format!("unknown admin command: {topic}"),
            ),
        }
    }

    async fn handle_catalog(&self) -> Response {
        let ctrl = self.controller.read().await;

        let mut entity_set: std::collections::HashSet<String> = std::collections::HashSet::new();
        for schema in ctrl.schema_list() {
            let name = schema.entity_str().to_string();
            if !name.starts_with('_') {
                entity_set.insert(name);
            }
        }
        for constraint in ctrl.constraint_list_all() {
            let name = constraint.entity_str().to_string();
            if !name.starts_with('_') {
                entity_set.insert(name);
            }
        }
        for name in ctrl.stores().db_data.entity_names() {
            entity_set.insert(name);
        }

        let mut entity_names: Vec<String> = entity_set.into_iter().collect();
        entity_names.sort();

        let entities: Vec<serde_json::Value> = entity_names
            .iter()
            .map(|name| self.build_catalog_entry(&ctrl, name))
            .collect();

        let raft_status = self.rx_raft_status.borrow().clone();
        Response::ok(json!({
            "entities": entities,
            "server": {
                "mode": "cluster",
                "node_id": self.node_id.get(),
                "is_leader": raft_status.is_leader,
            }
        }))
    }

    fn build_catalog_entry(
        &self,
        ctrl: &crate::cluster::NodeController<super::ClusterTransportKind>,
        name: &str,
    ) -> serde_json::Value {
        let record_count = ctrl.stores().db_data.entity_record_count(name);

        let schema_info = ctrl.schema_get(name).map(|s| {
            let data: serde_json::Value =
                serde_json::from_slice(&s.data).unwrap_or(serde_json::Value::Null);
            json!({
                "entity": s.entity_str(),
                "version": s.schema_version,
                "schema": data
            })
        });

        let constraints = ctrl.constraint_list(name);
        let constraint_data: Vec<serde_json::Value> = constraints
            .iter()
            .map(cluster_constraint_to_api_value)
            .collect();

        let ownership_info = self
            .ownership
            .owner_field(name)
            .map(|field| json!({"field": field}));
        let scope_info = if self.scope_config.is_empty() {
            None
        } else {
            Some(json!({
                "entity": self.scope_config.scope_entity(),
                "field": self.scope_config.scope_field()
            }))
        };

        json!({
            "name": name,
            "record_count": record_count,
            "schema": schema_info,
            "constraints": constraint_data,
            "ownership": ownership_info,
            "scope": scope_info,
            "vault_eligible": mqdb_vault::transform::is_vault_eligible(name, &self.ownership),
        })
    }

    async fn build_status_response(&self) -> Response {
        let ctrl = self.controller.read().await;
        let raft_status = self.rx_raft_status.borrow().clone();

        let alive_nodes: Vec<u16> = ctrl.alive_nodes().iter().map(|n| n.get()).collect();
        let members = ctrl.known_members();
        let unlinked_nodes: Vec<u16> = ctrl
            .unlinked_from(&members)
            .await
            .iter()
            .map(|n| n.get())
            .collect();
        let known_members: Vec<u16> = members.iter().map(|n| n.get()).collect();

        let mut partitions = Vec::new();
        for partition in PartitionId::all() {
            let assignment = ctrl.partition_map().get(partition);
            let replicas: Vec<_> = assignment
                .replicas
                .iter()
                .copied()
                .map(NodeId::get)
                .collect();
            partitions.push(json!({
                "id": partition.get(),
                "primary": assignment.primary.map(NodeId::get),
                "replicas": replicas,
                "epoch": assignment.epoch.get()
            }));
        }

        let stores = ctrl.stores();
        Response::ok(json!({
            "node_id": self.node_id.get(),
            "node_name": self.node_name,
            "is_raft_leader": raft_status.is_leader,
            "raft_term": raft_status.current_term,
            "raft_log_len": raft_status.log_len,
            "raft_commit_index": raft_status.commit_index,
            "raft_last_applied": raft_status.last_applied,
            "raft_last_log_index": raft_status.last_log_index,
            "store_subscriptions": stores.subscriptions.len(),
            "store_topics": stores.topics.len(),
            "store_client_locations": stores.client_locations.len(),
            "store_db_data": stores.db_data.len(),
            "alive_nodes": alive_nodes,
            "known_members": known_members,
            "unlinked_nodes": unlinked_nodes,
            "partition_count": NUM_PARTITIONS,
            "partitions": partitions
        }))
    }

    async fn handle_rebalance_request(&self) -> Response {
        let raft_status = self.rx_raft_status.borrow().clone();

        if !raft_status.is_leader {
            return Response::error(ErrorCode::Forbidden, "not the Raft leader");
        }

        let (tx, rx) = oneshot::channel();
        if self
            .tx_raft_admin
            .send(crate::cluster::RaftAdminCommand::ForceRebalance(tx))
            .is_err()
        {
            return Response::error(ErrorCode::Internal, "raft task not available");
        }

        match rx.await {
            Ok(proposals) => Response::ok(json!({
                "proposed_changes": proposals
            })),
            Err(_) => Response::error(ErrorCode::Internal, "failed to get rebalance response"),
        }
    }

    async fn handle_schema_set(&self, entity: &str, payload: &[u8]) -> Response {
        let fields = if payload.is_empty() {
            Ok(Value::Null)
        } else {
            serde_json::from_slice(payload)
        };
        let schema = match fields
            .and_then(|fields| mqdb_core::schema::Schema::from_field_map(entity, fields))
        {
            Ok(schema) => schema,
            Err(parse_error) => {
                return Response::error(ErrorCode::BadRequest, parse_error.to_string());
            }
        };
        let schema_bytes = match serde_json::to_vec(&schema) {
            Ok(bytes) => bytes,
            Err(encode_error) => {
                return Response::error(ErrorCode::Internal, encode_error.to_string());
            }
        };
        let mut ctrl = self.controller.write().await;

        let (stored, message) = if ctrl.schema_get(entity).is_some() {
            (
                ctrl.schema_update(entity, &schema_bytes).await,
                "schema updated",
            )
        } else {
            (
                ctrl.schema_register(entity, &schema_bytes).await,
                "schema set",
            )
        };
        match stored {
            Ok(_) => Response::ok(json!({"message": message})),
            Err(too_large @ crate::cluster::db::SchemaStoreError::TooLarge) => {
                Response::error(ErrorCode::PayloadTooLarge, too_large.to_string())
            }
            Err(store_error) => Response::error(ErrorCode::Internal, store_error.to_string()),
        }
    }

    async fn handle_schema_get(&self, entity: &str) -> Response {
        let ctrl = self.controller.read().await;
        match ctrl.schema_get(entity) {
            Some(schema) => {
                let data: serde_json::Value =
                    serde_json::from_slice(&schema.data).unwrap_or(serde_json::Value::Null);
                Response::ok(json!({
                    "entity": entity,
                    "version": schema.schema_version,
                    "schema": data
                }))
            }
            None => Response::error(
                ErrorCode::NotFound,
                format!("no schema for entity: {entity}"),
            ),
        }
    }

    async fn stored_schema(
        &self,
        entity: &str,
    ) -> Option<Result<mqdb_core::schema::Schema, Response>> {
        let cluster_schema = self.controller.read().await.schema_get(entity)?;
        Some(
            cluster_schema
                .parsed()
                .map_err(|unreadable| Response::error(ErrorCode::Internal, unreadable.to_string())),
        )
    }

    async fn missing_schema_field(
        &self,
        entity: &str,
        field: &str,
        context: &str,
    ) -> Option<Response> {
        let schema = match self.stored_schema(entity).await? {
            Ok(schema) => schema,
            Err(refusal) => return Some(refusal),
        };
        if field == "id" || schema.fields.contains_key(field) {
            return None;
        }
        Some(Response::error(
            ErrorCode::BadRequest,
            mqdb_core::Error::SchemaViolation {
                entity: entity.to_string(),
                field: field.to_string(),
                reason: format!("{context} field does not exist in schema"),
            }
            .to_string(),
        ))
    }

    async fn foreign_key_schema_conflict(
        &self,
        entity: &str,
        field: &str,
        target_entity: &str,
        target_field: &str,
        on_delete: crate::cluster::db::OnDeleteAction,
    ) -> Option<Response> {
        if let Some(refusal) = self
            .missing_schema_field(entity, field, "foreign key")
            .await
        {
            return Some(refusal);
        }
        if let Some(refusal) = self
            .missing_schema_field(target_entity, target_field, "foreign key")
            .await
        {
            return Some(refusal);
        }
        if on_delete == crate::cluster::db::OnDeleteAction::SetNull {
            return self.set_null_schema_conflict(entity, field).await;
        }
        None
    }

    async fn set_null_schema_conflict(&self, entity: &str, field: &str) -> Option<Response> {
        let schema = match self.stored_schema(entity).await? {
            Ok(schema) => schema,
            Err(refusal) => return Some(refusal),
        };
        let field_def = schema.fields.get(field)?;
        if field_def.field_type == mqdb_core::schema::FieldType::Null {
            return None;
        }
        Some(Response::error(
            ErrorCode::BadRequest,
            mqdb_core::Error::SchemaViolation {
                entity: entity.to_string(),
                field: field.to_string(),
                reason: format!(
                    "on_delete=set_null requires a nullable (null-typed) field; '{field}' is typed {:?}",
                    field_def.field_type
                ),
            }
            .to_string(),
        ))
    }

    async fn constraint_exists(&self, entity: &str, name: &str) -> bool {
        self.controller
            .read()
            .await
            .constraint_list(entity)
            .iter()
            .any(|constraint| constraint.name_str() == name)
    }

    pub(super) fn constraint_too_large() -> Response {
        Response::error(
            ErrorCode::BadRequest,
            crate::cluster::db::ConstraintStoreError::TooLarge.to_string(),
        )
    }

    pub(super) fn constraint_add_response(
        result: Result<(), crate::cluster::db::ConstraintStoreError>,
        message: &str,
    ) -> Response {
        match result {
            Ok(()) => Response::ok(json!({ "message": message })),
            Err(crate::cluster::db::ConstraintStoreError::AlreadyExists) => {
                Response::error(ErrorCode::Conflict, "constraint already exists")
            }
            Err(crate::cluster::db::ConstraintStoreError::TooLarge) => Self::constraint_too_large(),
            Err(e) => Response::error(ErrorCode::Internal, e.to_string()),
        }
    }

    async fn handle_constraint_add(&self, entity: &str, payload: &[u8]) -> AdminReply {
        let constraint_def: serde_json::Value = match serde_json::from_slice(payload) {
            Ok(v) => v,
            Err(e) => {
                return AdminReply::Ready(Response::error(ErrorCode::BadRequest, e.to_string()));
            }
        };

        let constraint_type = constraint_def
            .get("type")
            .and_then(|v| v.as_str())
            .unwrap_or("unique");
        let name = constraint_def
            .get("name")
            .and_then(|v| v.as_str())
            .unwrap_or("");
        let fields_arr = constraint_def.get("fields").and_then(|v| v.as_array());

        if let Some(arr) = &fields_arr
            && arr.len() > 1
        {
            return AdminReply::Ready(Response::error(
                ErrorCode::BadRequest,
                "multi-field constraints are not yet supported",
            ));
        }

        let field = fields_arr
            .and_then(|arr| arr.first())
            .and_then(|v| v.as_str())
            .or_else(|| constraint_def.get("field").and_then(|v| v.as_str()))
            .unwrap_or("");

        if name.is_empty() || field.is_empty() {
            return AdminReply::Ready(Response::error(
                ErrorCode::BadRequest,
                "constraint requires 'name' and 'fields' parameters",
            ));
        }

        match constraint_type {
            "unique" => self.start_unique_constraint_add(entity, name, field).await,
            "fk" | "foreign_key" => AdminReply::Ready(
                self.add_foreign_key_constraint(entity, name, field, &constraint_def)
                    .await,
            ),
            _ => AdminReply::Ready(Response::error(
                ErrorCode::BadRequest,
                format!("unsupported constraint type: {constraint_type}"),
            )),
        }
    }

    async fn start_unique_constraint_add(
        &self,
        entity: &str,
        name: &str,
        field: &str,
    ) -> AdminReply {
        let Some(constraint) = crate::cluster::db::ClusterConstraint::unique(entity, name, field)
        else {
            return AdminReply::Ready(Self::constraint_too_large());
        };
        if self.constraint_exists(entity, name).await {
            return AdminReply::Ready(Response::error(
                ErrorCode::Conflict,
                "constraint already exists",
            ));
        }
        if let Some(refusal) = self.missing_schema_field(entity, field, "index").await {
            return AdminReply::Ready(refusal);
        }
        let scan = self
            .controller
            .write()
            .await
            .start_unique_scan(entity, field)
            .await;
        AdminReply::AfterScan(PendingUniqueAdd::new(
            std::sync::Arc::clone(&self.controller),
            constraint,
            scan,
        ))
    }

    async fn add_foreign_key_constraint(
        &self,
        entity: &str,
        name: &str,
        field: &str,
        constraint_def: &Value,
    ) -> Response {
        let target_entity = constraint_def
            .get("target_entity")
            .and_then(|v| v.as_str())
            .unwrap_or("");
        let target_field = constraint_def
            .get("target_field")
            .and_then(|v| v.as_str())
            .unwrap_or("");
        let on_delete_str = constraint_def
            .get("on_delete")
            .and_then(|v| v.as_str())
            .unwrap_or("restrict");

        if target_entity.is_empty() || target_field.is_empty() {
            return Response::error(
                ErrorCode::BadRequest,
                "FK constraint requires 'target_entity' and 'target_field' parameters",
            );
        }

        let Some(on_delete) = crate::cluster::db::OnDeleteAction::parse(on_delete_str) else {
            return Response::error(
                ErrorCode::BadRequest,
                format!("invalid on_delete value: {on_delete_str}"),
            );
        };

        if let Some(refusal) = self
            .foreign_key_schema_conflict(entity, field, target_entity, target_field, on_delete)
            .await
        {
            return refusal;
        }

        let Some(constraint) = crate::cluster::db::ClusterConstraint::foreign_key(
            entity,
            name,
            field,
            target_entity,
            target_field,
            on_delete,
        ) else {
            return Self::constraint_too_large();
        };
        let mut ctrl = self.controller.write().await;
        Self::constraint_add_response(
            ctrl.constraint_add(&constraint).await,
            "FK constraint added",
        )
    }

    async fn handle_constraint_remove(&self, entity: &str, payload: &[u8]) -> Response {
        let remove_def: serde_json::Value = match serde_json::from_slice(payload) {
            Ok(v) => v,
            Err(e) => return Response::error(ErrorCode::BadRequest, e.to_string()),
        };

        let Some(name) = remove_def.get("name").and_then(|v| v.as_str()) else {
            return Response::error(
                ErrorCode::BadRequest,
                "constraint removal requires 'name' parameter",
            );
        };

        let mut ctrl = self.controller.write().await;
        match ctrl.constraint_remove(entity, name).await {
            Ok(()) => Response::ok(json!({"message": "constraint removed"})),
            Err(crate::cluster::db::ConstraintStoreError::NotFound) => {
                Response::error(ErrorCode::NotFound, "constraint not found")
            }
            Err(e) => Response::error(ErrorCode::Internal, e.to_string()),
        }
    }

    async fn handle_constraint_list(&self, entity: &str) -> Response {
        let ctrl = self.controller.read().await;
        let constraints = ctrl.constraint_list(entity);
        let data: Vec<serde_json::Value> = constraints
            .iter()
            .map(cluster_constraint_to_api_value)
            .collect();
        Response::ok(json!(data))
    }

    fn handle_backup_create(&self, payload: &[u8]) -> Response {
        let name = serde_json::from_slice::<serde_json::Value>(payload)
            .ok()
            .and_then(|v| v.get("name").and_then(|n| n.as_str()).map(String::from))
            .unwrap_or_else(|| "backup".to_string());

        if !is_valid_backup_name(&name) {
            return Response::error(
                ErrorCode::BadRequest,
                "invalid backup name: must be alphanumeric, underscore, or hyphen only",
            );
        }

        let backup_dir = self.db_path.join("backups").join(&name);
        let stores_dir = self.db_path.join("stores");

        if backup_dir.exists() {
            return Response::error(
                ErrorCode::BadRequest,
                format!("backup already exists: {name}"),
            );
        }

        if !stores_dir.exists() {
            return Response::error(ErrorCode::Internal, "no stores directory to backup");
        }

        match copy_dir_recursive(&stores_dir, &backup_dir) {
            Ok(()) => Response::ok(json!({
                "message": "backup created",
                "name": name,
                "path": backup_dir.display().to_string()
            })),
            Err(e) => Response::error(ErrorCode::Internal, format!("backup failed: {e}")),
        }
    }

    fn handle_backup_list(&self) -> Response {
        let backup_dir = self.db_path.join("backups");
        if !backup_dir.exists() {
            return Response::ok(json!([]));
        }

        match std::fs::read_dir(&backup_dir) {
            Ok(entries) => {
                let mut backups = Vec::new();
                for entry in entries {
                    match entry {
                        Ok(entry) if entry.path().is_dir() => {
                            if let Ok(name) = entry.file_name().into_string() {
                                backups.push(name);
                            }
                        }
                        Ok(_) => {}
                        Err(e) => {
                            return Response::error(
                                ErrorCode::Internal,
                                format!("failed to list backups: {e}"),
                            );
                        }
                    }
                }
                Response::ok(json!(backups))
            }
            Err(e) => Response::error(ErrorCode::Internal, format!("failed to list backups: {e}")),
        }
    }

    fn handle_consumer_group_list() -> Response {
        Response::ok(json!([]))
    }

    fn handle_consumer_group_show(name: &str) -> Response {
        Response::error(
            ErrorCode::NotFound,
            format!("consumer group not found: {name}"),
        )
    }

    async fn build_health_response(&self) -> Response {
        let ctrl = self.controller.read().await;
        let raft_status = self.rx_raft_status.borrow().clone();

        let is_leader = raft_status.is_leader;
        let leader_exists = is_leader || raft_status.leader_id.is_some();
        let alive_nodes: Vec<u16> = ctrl.alive_nodes().iter().map(|n| n.get()).collect();

        let partitions_ready = ctrl.partitions_ready();

        let ready = leader_exists && partitions_ready == NUM_PARTITIONS;
        let health_status = if partitions_ready == NUM_PARTITIONS && leader_exists {
            "healthy"
        } else if partitions_ready > 0 && leader_exists {
            "degraded"
        } else {
            "unhealthy"
        };

        Response::ok(json!({
            "health_status": health_status,
            "ready": ready,
            "mode": "cluster",
            "details": {
                "node_id": self.node_id.get(),
                "is_leader": is_leader,
                "raft_term": raft_status.current_term,
                "partitions_ready": partitions_ready,
                "partitions_total": NUM_PARTITIONS,
                "alive_nodes": alive_nodes
            }
        }))
    }
}

fn cluster_constraint_to_api_value(c: &crate::cluster::db::ClusterConstraint) -> serde_json::Value {
    if c.is_foreign_key() {
        json!({
            "name": c.name_str(),
            "type": "fk",
            "field": c.field_str(),
            "target_entity": c.target_entity_str(),
            "target_field": c.target_field_str(),
            "on_delete": c.on_delete_action().as_str()
        })
    } else {
        json!({
            "name": c.name_str(),
            "type": "unique",
            "fields": [c.field_str()]
        })
    }
}

fn copy_dir_recursive(src: &std::path::Path, dst: &std::path::Path) -> std::io::Result<()> {
    std::fs::create_dir_all(dst)?;
    for entry in std::fs::read_dir(src)? {
        let entry = entry?;
        let src_path = entry.path();
        let dst_path = dst.join(entry.file_name());
        if src_path.is_dir() {
            copy_dir_recursive(&src_path, &dst_path)?;
        } else {
            std::fs::copy(&src_path, &dst_path)?;
        }
    }
    Ok(())
}

fn no_auth_response() -> Response {
    Response::error(ErrorCode::Forbidden, "authentication not configured")
}

fn parse_permission(s: &str) -> Option<Permission> {
    match s {
        "read" | "subscribe" => Some(Permission::Read),
        "write" | "publish" => Some(Permission::Write),
        "readwrite" | "rw" | "all" => Some(Permission::ReadWrite),
        "deny" | "none" => Some(Permission::Deny),
        _ => None,
    }
}

fn permission_str(p: Permission) -> &'static str {
    match p {
        Permission::Read => "read",
        Permission::Write => "write",
        Permission::ReadWrite => "readwrite",
        Permission::Deny => "deny",
    }
}

fn handle_user_add(auth: Option<&AuthProviders>, payload: &Value) -> Response {
    let Some(auth) = auth else {
        return no_auth_response();
    };
    let Some(username) = payload.get("username").and_then(|v| v.as_str()) else {
        return Response::error(ErrorCode::BadRequest, "missing field: username");
    };
    let Some(password) = payload.get("password").and_then(|v| v.as_str()) else {
        return Response::error(ErrorCode::BadRequest, "missing field: password");
    };
    if auth.password_provider().has_user(username) {
        return Response::error(ErrorCode::Conflict, "user already exists");
    }
    match auth
        .password_provider()
        .add_user(username.to_string(), password)
    {
        Ok(()) => Response::ok(json!({"message": "user added"})),
        Err(e) => Response::error(ErrorCode::Internal, e.to_string()),
    }
}

fn handle_user_delete(auth: Option<&AuthProviders>, payload: &Value) -> Response {
    let Some(auth) = auth else {
        return no_auth_response();
    };
    let Some(username) = payload.get("username").and_then(|v| v.as_str()) else {
        return Response::error(ErrorCode::BadRequest, "missing field: username");
    };
    if !auth.password_provider().remove_user(username) {
        return Response::error(ErrorCode::NotFound, "user not found");
    }
    Response::ok(json!({"message": "user deleted"}))
}

fn handle_user_list(auth: Option<&AuthProviders>) -> Response {
    let Some(auth) = auth else {
        return no_auth_response();
    };
    let users = auth.password_provider().list_users();
    Response::ok(json!(users))
}

async fn handle_acl_rule_add(auth: Option<&AuthProviders>, payload: &Value) -> Response {
    let Some(auth) = auth else {
        return no_auth_response();
    };
    let Some(user) = payload.get("user").and_then(|v| v.as_str()) else {
        return Response::error(ErrorCode::BadRequest, "missing field: user");
    };
    let Some(topic) = payload.get("topic").and_then(|v| v.as_str()) else {
        return Response::error(ErrorCode::BadRequest, "missing field: topic");
    };
    let Some(access_str) = payload.get("access").and_then(|v| v.as_str()) else {
        return Response::error(ErrorCode::BadRequest, "missing field: access");
    };
    let Some(permission) = parse_permission(access_str) else {
        return Response::error(
            ErrorCode::BadRequest,
            format!("invalid access value: {access_str}"),
        );
    };
    let rule = AclRule::new(user.to_string(), topic.to_string(), permission);
    auth.acl_manager().await.add_rule(rule).await;
    Response::ok(json!({"message": "rule added"}))
}

async fn handle_acl_rule_remove(auth: Option<&AuthProviders>, payload: &Value) -> Response {
    let Some(auth) = auth else {
        return no_auth_response();
    };
    let Some(user) = payload.get("user").and_then(|v| v.as_str()) else {
        return Response::error(ErrorCode::BadRequest, "missing field: user");
    };
    let Some(topic) = payload.get("topic").and_then(|v| v.as_str()) else {
        return Response::error(ErrorCode::BadRequest, "missing field: topic");
    };
    auth.acl_manager().await.remove_rule(user, topic).await;
    Response::ok(json!({"message": "rule removed"}))
}

async fn handle_acl_rule_list(auth: Option<&AuthProviders>, payload: &Value) -> Response {
    let Some(auth) = auth else {
        return no_auth_response();
    };
    let user_filter = payload.get("user").and_then(|v| v.as_str());
    let acl = auth.acl_manager().await;
    let rules = if let Some(user) = user_filter {
        acl.list_user_rules(user).await
    } else {
        acl.list_rules().await
    };
    let data: Vec<Value> = rules
        .iter()
        .map(|r| {
            json!({
                "user": r.username,
                "topic": r.topic_pattern,
                "access": permission_str(r.permission)
            })
        })
        .collect();
    Response::ok(json!(data))
}

async fn handle_acl_role_add(auth: Option<&AuthProviders>, payload: &Value) -> Response {
    let Some(auth) = auth else {
        return no_auth_response();
    };
    let Some(role_name) = payload.get("role").and_then(|v| v.as_str()) else {
        return Response::error(ErrorCode::BadRequest, "missing field: role");
    };
    let rule_values = match payload.get("rules") {
        None => &[][..],
        Some(Value::Array(rules)) => rules.as_slice(),
        Some(_) => {
            return Response::error(ErrorCode::BadRequest, "rules must be an array");
        }
    };
    let mut rules = Vec::new();
    for rule_val in rule_values {
        let topic = rule_val.get("topic").and_then(|v| v.as_str());
        let permission = rule_val
            .get("access")
            .and_then(|v| v.as_str())
            .and_then(parse_permission);
        let (Some(topic), Some(permission)) = (topic, permission) else {
            return Response::error(
                ErrorCode::BadRequest,
                format!(
                    "invalid rule: {rule_val}: needs a topic and an access of read, write, readwrite or deny"
                ),
            );
        };
        rules.push((topic, permission));
    }
    let acl = auth.acl_manager().await;
    acl.add_role(role_name.to_string()).await;
    for (topic, permission) in rules {
        if let Err(e) = acl
            .add_role_rule(role_name, topic.to_string(), permission)
            .await
        {
            return Response::error(ErrorCode::Internal, e.to_string());
        }
    }
    Response::ok(json!({"message": "role added"}))
}

async fn handle_acl_role_delete(auth: Option<&AuthProviders>, payload: &Value) -> Response {
    let Some(auth) = auth else {
        return no_auth_response();
    };
    let Some(role_name) = payload.get("role").and_then(|v| v.as_str()) else {
        return Response::error(ErrorCode::BadRequest, "missing field: role");
    };
    if !auth.acl_manager().await.remove_role(role_name).await {
        return Response::error(ErrorCode::NotFound, "role not found");
    }
    Response::ok(json!({"message": "role deleted"}))
}

async fn handle_acl_role_list(auth: Option<&AuthProviders>) -> Response {
    let Some(auth) = auth else {
        return no_auth_response();
    };
    let acl = auth.acl_manager().await;
    let role_names = acl.list_roles().await;
    let mut roles = serde_json::Map::new();
    for name in &role_names {
        if let Some(role) = acl.get_role(name).await {
            let role_entries: Vec<Value> = role
                .rules
                .iter()
                .map(|r| {
                    json!({
                        "topic": r.topic_pattern,
                        "access": permission_str(r.permission)
                    })
                })
                .collect();
            roles.insert(name.clone(), json!(role_entries));
        }
    }
    Response::ok(json!(roles))
}

async fn handle_acl_assignment_assign(auth: Option<&AuthProviders>, payload: &Value) -> Response {
    let Some(auth) = auth else {
        return no_auth_response();
    };
    let Some(user) = payload.get("user").and_then(|v| v.as_str()) else {
        return Response::error(ErrorCode::BadRequest, "missing field: user");
    };
    let Some(role) = payload.get("role").and_then(|v| v.as_str()) else {
        return Response::error(ErrorCode::BadRequest, "missing field: role");
    };
    match auth.acl_manager().await.assign_role(user, role).await {
        Ok(()) => Response::ok(json!({"message": "role assigned"})),
        Err(e) => Response::error(ErrorCode::BadRequest, e.to_string()),
    }
}

async fn handle_acl_assignment_unassign(auth: Option<&AuthProviders>, payload: &Value) -> Response {
    let Some(auth) = auth else {
        return no_auth_response();
    };
    let Some(user) = payload.get("user").and_then(|v| v.as_str()) else {
        return Response::error(ErrorCode::BadRequest, "missing field: user");
    };
    let Some(role) = payload.get("role").and_then(|v| v.as_str()) else {
        return Response::error(ErrorCode::BadRequest, "missing field: role");
    };
    if !auth.acl_manager().await.unassign_role(user, role).await {
        return Response::error(ErrorCode::NotFound, "assignment not found");
    }
    Response::ok(json!({"message": "role unassigned"}))
}

async fn handle_acl_assignment_list(auth: Option<&AuthProviders>, payload: &Value) -> Response {
    let Some(auth) = auth else {
        return no_auth_response();
    };
    let Some(user) = payload.get("user").and_then(|v| v.as_str()) else {
        return Response::error(ErrorCode::BadRequest, "missing field: user");
    };
    let roles = auth.acl_manager().await.get_user_roles(user).await;
    Response::ok(json!(roles))
}

#[cfg(test)]
mod tests {
    use super::super::broker::subscribe_admin_topics;
    use super::super::unique_constraint_add::AdminReply;
    use super::super::{AdminRequest, ClusterConfig, ClusteredAgent};
    use super::AuthProviders;
    use serde_json::{Value, json};
    use std::sync::Arc;
    use std::time::Duration;

    async fn start_broker() -> String {
        let storage = mqtt5::broker::config::StorageConfig {
            backend: mqtt5::broker::config::StorageBackend::Memory,
            ..Default::default()
        };
        let config = mqtt5::broker::BrokerConfig::default()
            .with_bind_address(std::net::SocketAddr::from(([127, 0, 0, 1], 0)))
            .with_storage(storage);
        let mut broker = mqtt5::broker::MqttBroker::with_config(config)
            .await
            .unwrap();
        let port = broker.local_addr().unwrap().port();
        let mut ready = broker.ready_receiver();
        tokio::spawn(async move { broker.run().await });
        ready.changed().await.unwrap();
        format!("127.0.0.1:{port}")
    }

    fn single_node_agent(data_dir: &std::path::Path) -> ClusteredAgent {
        let agent =
            ClusteredAgent::new(ClusterConfig::new(1, data_dir.to_path_buf(), vec![])).unwrap();
        let mut ctrl = agent.controller.try_write().unwrap();
        for partition in crate::cluster::PartitionId::all() {
            ctrl.become_primary(partition, crate::cluster::Epoch::new(1));
        }
        drop(ctrl);
        agent
    }

    struct AdminHarness {
        agent: ClusteredAgent,
        admin_client: mqtt5::MqttClient,
        requests: flume::Receiver<AdminRequest>,
        requester: mqtt5::MqttClient,
        replies: flume::Receiver<Vec<u8>>,
    }

    impl AdminHarness {
        async fn stop(self) {
            tokio::task::spawn_blocking(move || drop(self))
                .await
                .unwrap();
        }

        async fn start(data_dir: &std::path::Path) -> Self {
            let address = start_broker().await;
            let agent = single_node_agent(data_dir);
            let admin_client = mqtt5::MqttClient::new("mqdb-admin-1");
            admin_client.connect(&address).await.unwrap();
            let (tx, requests) = flume::bounded(4);
            subscribe_admin_topics(&admin_client, &tx).await.unwrap();
            let requester = mqtt5::MqttClient::new("requester");
            requester.connect(&address).await.unwrap();
            let (reply_tx, replies) = flume::bounded(4);
            requester
                .subscribe("resp/t", move |message| {
                    if reply_tx.try_send(message.payload.clone()).is_err() {
                        tracing::debug!("reply channel is full");
                    }
                })
                .await
                .unwrap();
            Self {
                agent,
                admin_client,
                requests,
                requester,
                replies,
            }
        }

        async fn request(&self, topic: &str) -> Value {
            self.request_with(topic, b"{}".to_vec()).await
        }

        async fn request_with(&self, topic: &str, payload: Vec<u8>) -> Value {
            let options = mqtt5::PublishOptions {
                qos: mqtt5::QoS::AtLeastOnce,
                properties: mqtt5::types::PublishProperties {
                    response_topic: Some("resp/t".to_string()),
                    ..Default::default()
                },
                ..Default::default()
            };
            self.requester
                .publish_with_options(topic, payload, options)
                .await
                .unwrap();
            let request = tokio::time::timeout(Duration::from_secs(5), self.requests.recv_async())
                .await
                .unwrap_or_else(|_| panic!("the cluster admin client never received {topic}"))
                .unwrap();
            self.agent
                .handle_admin_request(&self.admin_client, request)
                .await;
            let reply = tokio::time::timeout(Duration::from_secs(5), self.replies.recv_async())
                .await
                .unwrap_or_else(|_| panic!("no reply to {topic}"))
                .unwrap();
            serde_json::from_slice(&reply).unwrap()
        }
    }

    async fn start_protected_broker(
        protection: std::sync::Arc<mqdb_agent::topic_protection::TopicProtectionAuthProvider>,
    ) -> String {
        let storage = mqtt5::broker::config::StorageConfig {
            backend: mqtt5::broker::config::StorageBackend::Memory,
            ..Default::default()
        };
        let config = mqtt5::broker::BrokerConfig::default()
            .with_bind_address(std::net::SocketAddr::from(([127, 0, 0, 1], 0)))
            .with_storage(storage);
        let mut broker = mqtt5::broker::MqttBroker::with_config(config)
            .await
            .unwrap()
            .with_auth_provider(protection);
        let port = broker.local_addr().unwrap().port();
        let mut ready = broker.ready_receiver();
        tokio::spawn(async move { broker.run().await });
        ready.changed().await.unwrap();
        format!("127.0.0.1:{port}")
    }

    struct OwnReplyTopicOnly;

    impl mqtt5::broker::auth::AuthProvider for OwnReplyTopicOnly {
        fn authenticate<'a>(
            &'a self,
            _: &'a mqtt5::packet::connect::ConnectPacket,
            _: std::net::SocketAddr,
        ) -> std::pin::Pin<
            Box<
                dyn std::future::Future<Output = mqtt5::Result<mqtt5::broker::auth::AuthResult>>
                    + Send
                    + 'a,
            >,
        > {
            Box::pin(async move { Ok(mqtt5::broker::auth::AuthResult::success()) })
        }

        fn authorize_publish<'a>(
            &'a self,
            _: &str,
            user_id: Option<&'a str>,
            topic: &'a str,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = bool> + Send + 'a>> {
            Box::pin(async move {
                topic == "$DB/_health"
                    || user_id.is_some_and(|user| {
                        topic
                            .strip_prefix("resp/")
                            .and_then(|rest| rest.split('/').next())
                            == Some(user)
                    })
            })
        }

        fn authorize_subscribe<'a>(
            &'a self,
            _: &str,
            _: Option<&'a str>,
            _: &'a str,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = bool> + Send + 'a>> {
            Box::pin(async move { true })
        }
    }

    fn replying_on(response_topic: &str) -> mqtt5::PublishOptions {
        mqtt5::PublishOptions {
            qos: mqtt5::QoS::AtLeastOnce,
            properties: mqtt5::types::PublishProperties {
                response_topic: Some(response_topic.to_string()),
                ..Default::default()
            },
            ..Default::default()
        }
    }

    struct ProtectedAdmin {
        agent: ClusteredAgent,
        address: String,
        admin_client: mqtt5::MqttClient,
        requests: flume::Receiver<AdminRequest>,
    }

    async fn connected_as(address: &str, client_id: String, user: &str) -> mqtt5::MqttClient {
        let client = mqtt5::MqttClient::new(client_id.clone());
        client
            .connect_with_options(
                address,
                mqtt5::types::ConnectOptions::new(client_id).with_credentials(user, "pw"),
            )
            .await
            .unwrap();
        client
    }

    async fn topics_answered_for_a_health_request(
        admin: &ProtectedAdmin,
        response_topic: &str,
        user: &str,
    ) -> Vec<String> {
        let address = admin.address.as_str();
        let watcher = connected_as(address, format!("watcher-{user}"), "alice").await;
        let (seen_tx, seen) = flume::unbounded::<String>();
        watcher
            .subscribe(response_topic, move |message| {
                if seen_tx.send(message.topic.clone()).is_err() {
                    tracing::debug!("watcher channel is closed");
                }
            })
            .await
            .unwrap();
        let requester = connected_as(address, format!("requester-{user}"), user).await;
        requester
            .publish_with_options("$DB/_health", b"{}".to_vec(), replying_on(response_topic))
            .await
            .unwrap();
        let request = tokio::time::timeout(Duration::from_secs(5), admin.requests.recv_async())
            .await
            .unwrap()
            .unwrap();
        admin
            .agent
            .handle_admin_request(&admin.admin_client, request)
            .await;
        tokio::time::sleep(Duration::from_millis(500)).await;
        seen.try_iter().collect()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn an_admin_reply_is_not_published_where_the_sender_may_not_publish() {
        let protection = std::sync::Arc::new(
            mqdb_agent::topic_protection::TopicProtectionAuthProvider::new(
                std::sync::Arc::new(OwnReplyTopicOnly),
                std::collections::HashSet::new(),
            )
            .with_internal_service_username(Some("svc".to_string())),
        );
        let address = start_protected_broker(std::sync::Arc::clone(&protection)).await;
        let data_dir = tempfile::tempdir().unwrap();
        let agent = single_node_agent(data_dir.path());
        assert!(agent.publish_authorizer.set(protection).is_ok());
        let admin_client = mqtt5::MqttClient::new("mqdb-admin-1");
        admin_client
            .connect_with_options(
                &address,
                mqtt5::types::ConnectOptions::new("mqdb-admin-1").with_credentials("svc", "pw"),
            )
            .await
            .unwrap();
        let (tx, requests) = flume::bounded(4);
        subscribe_admin_topics(&admin_client, &tx).await.unwrap();
        let admin = ProtectedAdmin {
            agent,
            address,
            admin_client,
            requests,
        };

        let refused = topics_answered_for_a_health_request(&admin, "resp/alice/t", "bob").await;
        let answered = topics_answered_for_a_health_request(&admin, "resp/alice/t", "alice").await;

        assert_eq!(
            (refused, answered),
            (Vec::<String>::new(), vec!["resp/alice/t".to_string()])
        );
        tokio::task::spawn_blocking(move || drop(admin))
            .await
            .unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn the_broker_a_node_builds_refuses_a_request_replying_where_the_sender_may_not_publish()
    {
        let data_dir = tempfile::tempdir().unwrap();
        let config = ClusterConfig::new(1, data_dir.path().to_path_buf(), vec![])
            .with_bind_address(std::net::SocketAddr::from(([127, 0, 0, 1], 0)));
        let agent = ClusteredAgent::new(config).unwrap();
        {
            let mut ctrl = agent.controller.write().await;
            for partition in crate::cluster::PartitionId::all() {
                ctrl.become_primary(partition, crate::cluster::Epoch::new(1));
            }
        }
        let (broker_config, auth) = agent
            .configure_broker_with_event_handler(&[], false)
            .await
            .unwrap();
        let (mut broker, _) = agent
            .build_broker(
                broker_config,
                auth.needs_composite,
                auth.service_username.as_ref(),
                auth.service_password.as_ref(),
                &auth.admin_users,
            )
            .await
            .unwrap();
        let address = format!("127.0.0.1:{}", broker.local_addr().unwrap().port());
        let mut ready = broker.ready_receiver();
        tokio::spawn(async move { broker.run().await });
        ready.changed().await.unwrap();

        let client = mqtt5::MqttClient::new("client-1");
        client.connect(&address).await.unwrap();
        for (id, response_topic) in [("x1", "$DB/_presence/bob"), ("x2", "resp/t")] {
            let record = serde_json::to_vec(&serde_json::json!({"id": id})).unwrap();
            client
                .publish_with_options("$DB/item/create", record, replying_on(response_topic))
                .await
                .unwrap();
        }

        let created = {
            let ctrl = agent.controller.read().await;
            ["x1", "x2"].map(|id| ctrl.db_get("item", id).is_some())
        };
        assert_eq!(created, [false, true]);
        tokio::task::spawn_blocking(move || drop(agent))
            .await
            .unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn subscription_requests_are_refused_with_a_reply_in_cluster_mode() {
        let data_dir = tempfile::tempdir().unwrap();
        let harness = AdminHarness::start(data_dir.path()).await;
        for topic in [
            "$DB/_sub/subscribe",
            "$DB/_sub/abc/heartbeat",
            "$DB/_sub/abc/unsubscribe",
        ] {
            let reply = harness.request(topic).await;
            assert_eq!(reply["status"], "error", "{topic}: {reply}");
            assert_eq!(reply["code"], 403, "{topic}: {reply}");
            assert_eq!(
                reply["message"], "subscription endpoints not supported in cluster mode",
                "{topic}: {reply}"
            );
        }
        harness.stop().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_unique_constraint_add_over_mqtt_is_answered_after_the_record_check() {
        let data_dir = tempfile::tempdir().unwrap();
        let harness = AdminHarness::start(data_dir.path()).await;
        {
            let ctrl = harness.agent.controller.read().await;
            let records = &ctrl.stores().db_data;
            crate::cluster::test_support::put_record(
                records,
                "items",
                "a",
                br#"{"code":"dup"}"#,
                1,
            );
            crate::cluster::test_support::put_record(
                records,
                "items",
                "b",
                br#"{"code":"dup"}"#,
                1,
            );
        }
        let reply = harness
            .request_with(
                "$DB/_admin/constraint/items/add",
                br#"{"type":"unique","name":"uniq_code","fields":["code"]}"#.to_vec(),
            )
            .await;
        assert_eq!(reply["code"], 400, "{reply}");
        assert_eq!(
            reply["message"], "unique constraint violation: items.code value 'dup' already exists",
            "{reply}"
        );
        harness.stop().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_admin_topic_ending_in_status_is_not_answered_with_the_cluster_status() {
        let data_dir = tempfile::tempdir().unwrap();
        let harness = AdminHarness::start(data_dir.path()).await;
        let reply = harness.request("$DB/_admin/consumer-groups/status").await;
        assert_eq!(reply["code"], 404, "{reply}");
        assert_eq!(
            reply["message"], "consumer group not found: status",
            "{reply}"
        );
        harness.stop().await;
    }

    #[tokio::test]
    async fn a_role_with_a_malformed_rule_is_refused_and_not_created() {
        let auth = AuthProviders::new(
            Arc::new(mqtt5::broker::auth::ComprehensiveAuthProvider::new()),
            None,
        );
        let response = super::handle_acl_role_add(
            Some(&auth),
            &json!({"role": "editors", "rules": [{"topic": "a/#", "access": "sometimes"}]}),
        )
        .await;
        assert!(matches!(
            response,
            mqdb_core::transport::Response::Error { code: 400, .. }
        ));
        let not_an_array =
            super::handle_acl_role_add(Some(&auth), &json!({"role": "editors", "rules": "a/#"}))
                .await;
        assert!(matches!(
            not_an_array,
            mqdb_core::transport::Response::Error { code: 400, .. }
        ));
        assert!(auth.acl_manager().await.get_role("editors").await.is_none());
    }

    #[tokio::test]
    async fn runtime_acl_rules_apply_to_federated_jwt_clients() {
        use mqdb_agent::auth_config::{AuthAssemblyConfig, assemble_auth_providers};
        use mqtt5::broker::auth::AllowAllAuthProvider;
        use mqtt5::broker::config::{
            AuthMethod, FederatedJwtConfig, JwtAlgorithm, JwtIssuerConfig, JwtKeySource,
        };

        let dir = tempfile::TempDir::new().expect("temp dir");
        let acl_path = dir.path().join("acl");
        std::fs::write(
            &acl_path,
            "user idp:bob topic sensors/# permission readwrite\n",
        )
        .expect("write acl file");
        let key_path = dir.path().join("hs256.key");
        std::fs::write(&key_path, "federated-test-secret").expect("write key file");
        let federated = FederatedJwtConfig {
            issuers: vec![
                JwtIssuerConfig::new(
                    "idp",
                    "https://idp.test",
                    JwtKeySource::StaticFile {
                        algorithm: JwtAlgorithm::HS256,
                        path: key_path,
                    },
                )
                .with_issuer_prefix("idp"),
            ],
            clock_skew_secs: 60,
        };
        let service_username = "mqdb-internal-test".to_string();
        let service_password = "service-password".to_string();
        let assembled = assemble_auth_providers(
            Arc::new(AllowAllAuthProvider),
            &AuthAssemblyConfig {
                auth_method: AuthMethod::JwtFederated,
                needs_composite: true,
                password_file: None,
                acl_file: Some(&acl_path),
                federated_jwt_config: Some(&federated),
                service_username: Some(&service_username),
                service_password: Some(&service_password),
            },
        )
        .await
        .expect("assemble auth providers");
        let provider = assembled.provider.expect("composite provider");
        let providers = assembled.providers.expect("admin auth providers");

        assert!(
            !provider
                .authorize_publish("c1", Some("idp:bob"), "logs/x")
                .await
        );
        let response = super::handle_acl_rule_add(
            Some(&providers),
            &json!({"user": "idp:bob", "topic": "logs/#", "access": "readwrite"}),
        )
        .await;
        assert!(
            matches!(response, mqdb_core::transport::Response::Ok { .. }),
            "{response:?}"
        );
        assert!(
            provider
                .authorize_publish("c1", Some("idp:bob"), "logs/x")
                .await,
            "a rule added at runtime must apply to federated clients"
        );
        assert!(
            provider
                .authorize_publish("c1", Some("idp:bob"), "sensors/t1")
                .await
        );
    }

    #[test]
    fn deleting_an_unknown_user_answers_404() {
        let auth = AuthProviders::new(
            Arc::new(mqtt5::broker::auth::ComprehensiveAuthProvider::new()),
            None,
        );
        let response = super::handle_user_delete(Some(&auth), &json!({"username": "ghost"}));
        assert!(matches!(
            response,
            mqdb_core::transport::Response::Error { code: 404, .. }
        ));
    }

    struct ConstraintHarness {
        agent: ClusteredAgent,
    }

    impl ConstraintHarness {
        fn start(data_dir: &std::path::Path) -> Self {
            Self {
                agent: single_node_agent(data_dir),
            }
        }

        async fn set_schema(&self, entity: &str, fields: &Value) {
            let reply = self
                .agent
                .handle_schema_set(entity, &serde_json::to_vec(fields).unwrap())
                .await;
            assert!(
                matches!(reply, mqdb_core::transport::Response::Ok { .. }),
                "{reply:?}"
            );
        }

        async fn add(&self, entity: &str, constraint: &Value) -> mqdb_core::transport::Response {
            match self
                .agent
                .handle_constraint_add(entity, &serde_json::to_vec(constraint).unwrap())
                .await
            {
                AdminReply::Ready(response) => response,
                AdminReply::AfterScan(pending) => pending.finish().await,
            }
        }

        async fn names(&self, entity: &str) -> Vec<String> {
            self.agent
                .controller
                .read()
                .await
                .constraint_list(entity)
                .iter()
                .map(|c| c.name_str().to_string())
                .collect()
        }

        async fn stop(self) {
            tokio::task::spawn_blocking(move || drop(self))
                .await
                .unwrap();
        }
    }

    fn assert_refused(reply: &mqdb_core::transport::Response, message: &str) {
        match reply {
            mqdb_core::transport::Response::Error { code, message: got } => {
                assert_eq!(*code, 400, "{got}");
                assert_eq!(got, message);
            }
            mqdb_core::transport::Response::Ok { data } => {
                panic!("expected a 400 refusal, got ok: {data}")
            }
        }
    }

    fn assert_ok(reply: &mqdb_core::transport::Response) {
        assert!(
            matches!(reply, mqdb_core::transport::Response::Ok { .. }),
            "{reply:?}"
        );
    }

    fn foreign_key(name: &str, field: &str, target: &str, target_field: &str) -> Value {
        json!({
            "type": "foreign_key",
            "name": name,
            "field": field,
            "target_entity": target,
            "target_field": target_field,
        })
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_cli_format_schema_is_stored_in_the_struct_form_the_checks_read() {
        let data_dir = tempfile::tempdir().unwrap();
        let harness = ConstraintHarness::start(data_dir.path());
        harness
            .set_schema(
                "docs",
                &json!({"title": {"type": "string", "required": true}, "status": {"type": "string", "default": "draft"}}),
            )
            .await;
        harness
            .set_schema("docs", &json!({"title": {"type": "number"}}))
            .await;

        let stored = harness.agent.controller.read().await.schema_get("docs");
        let schema: mqdb_core::schema::Schema = serde_json::from_slice(
            &stored
                .map(|cluster_schema| cluster_schema.data)
                .unwrap_or_default(),
        )
        .unwrap();
        let expected = mqdb_core::schema::Schema::new("docs").add_field(
            mqdb_core::schema::FieldDefinition::new("title", mqdb_core::schema::FieldType::Number),
        );
        assert_eq!(
            (schema.entity, schema.fields),
            (expected.entity, expected.fields)
        );
        harness.stop().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_schema_payload_agent_mode_refuses_is_refused_and_not_stored() {
        let data_dir = tempfile::tempdir().unwrap();
        let harness = ConstraintHarness::start(data_dir.path());
        let cases = [
            (
                json!({"title": "string"}),
                "invalid type: string \"string\", expected struct FieldDefinition",
            ),
            (
                json!({"entity": "docs", "fields": {"title": {"field_type": "String"}}}),
                "invalid type: string \"docs\", expected struct FieldDefinition",
            ),
            (
                json!({"title": {"type": "text"}}),
                "unknown variant `text`, expected one of `String`, `string`, `Number`, `number`, `Boolean`, `boolean`, `Array`, `array`, `Object`, `object`, `Null`, `null`",
            ),
            (json!([1]), "invalid type: sequence, expected a map"),
        ];
        for (payload, message) in cases {
            let reply = harness
                .agent
                .handle_schema_set("docs", &serde_json::to_vec(&payload).unwrap())
                .await;
            assert_refused(&reply, message);
        }
        let empty = harness.agent.handle_schema_set("docs", b"").await;
        assert_refused(&empty, "invalid type: null, expected a map");
        assert!(
            harness
                .agent
                .controller
                .read()
                .await
                .schema_get("docs")
                .is_none()
        );
        harness.stop().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_schema_whose_entity_name_cannot_be_stored_is_refused_with_413() {
        let data_dir = tempfile::tempdir().unwrap();
        let harness = ConstraintHarness::start(data_dir.path());
        let entity = "e".repeat(usize::from(u16::MAX) + 1);
        let reply = harness
            .agent
            .handle_schema_set(&entity, br#"{"title":{"type":"string"}}"#)
            .await;
        match reply {
            mqdb_core::transport::Response::Error { code, message } => assert_eq!(
                (code, message.as_str()),
                (413, "the schema or its entity name is too large to store")
            ),
            mqdb_core::transport::Response::Ok { data } => {
                panic!("expected a 413 refusal, got ok: {data}")
            }
        }
        assert!(
            harness
                .agent
                .controller
                .read()
                .await
                .schema_get(&entity)
                .is_none()
        );
        harness.stop().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn constraint_adds_over_an_unreadable_stored_schema_answer_500() {
        let data_dir = tempfile::tempdir().unwrap();
        let harness = ConstraintHarness::start(data_dir.path());
        harness
            .agent
            .controller
            .write()
            .await
            .schema_register("docs", br#"{"title":"string"}"#)
            .await
            .unwrap();
        let unique = harness
            .add(
                "docs",
                &json!({"type": "unique", "name": "uniq_title", "fields": ["title"]}),
            )
            .await;
        let fk_source = harness
            .add("docs", &foreign_key("docs_fk", "title", "users", "id"))
            .await;
        let fk_target = harness
            .add("posts", &foreign_key("posts_fk", "doc_id", "docs", "id"))
            .await;
        let unreadable = "stored schema for 'docs' cannot be read (invalid type: string \"string\", expected struct FieldDefinition); set the schema again";
        let refusal = |reply: mqdb_core::transport::Response| match reply {
            mqdb_core::transport::Response::Error { code, message } => (code, message),
            mqdb_core::transport::Response::Ok { data } => (200, data.to_string()),
        };
        assert_eq!(
            [refusal(unique), refusal(fk_source), refusal(fk_target)],
            [
                (500, unreadable.to_string()),
                (500, unreadable.to_string()),
                (500, unreadable.to_string()),
            ]
        );
        assert!(harness.names("docs").await.is_empty());
        assert!(harness.names("posts").await.is_empty());
        harness.stop().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_unique_constraint_over_stored_duplicates_is_refused_like_agent_mode() {
        let data_dir = tempfile::tempdir().unwrap();
        let harness = ConstraintHarness::start(data_dir.path());
        {
            let ctrl = harness.agent.controller.read().await;
            let records = &ctrl.stores().db_data;
            crate::cluster::test_support::put_record(
                records,
                "items",
                "a",
                br#"{"code":"dup"}"#,
                1,
            );
            crate::cluster::test_support::put_record(
                records,
                "items",
                "b",
                br#"{"code":"dup"}"#,
                1,
            );
            crate::cluster::test_support::put_record(
                records,
                "items",
                "c",
                br#"{"code":"one"}"#,
                1,
            );
        }
        let unique_code = json!({"type": "unique", "name": "uniq_code", "fields": ["code"]});

        let refused = harness.add("items", &unique_code).await;
        assert_refused(
            &refused,
            "unique constraint violation: items.code value 'dup' already exists",
        );
        assert!(harness.names("items").await.is_empty());

        crate::cluster::test_support::remove_record(
            &harness.agent.controller.read().await.stores().db_data,
            "items",
            "b",
        );
        assert_ok(&harness.add("items", &unique_code).await);
        assert_eq!(harness.names("items").await, vec!["uniq_code".to_string()]);
        harness.stop().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_unique_constraint_on_a_field_missing_from_the_schema_is_refused_with_400() {
        let data_dir = tempfile::tempdir().unwrap();
        let harness = ConstraintHarness::start(data_dir.path());
        harness
            .set_schema("items", &json!({"code": {"field_type": "String"}}))
            .await;

        let refused = harness
            .add(
                "items",
                &json!({"type": "unique", "name": "uniq_absent", "fields": ["absent"]}),
            )
            .await;
        assert_refused(
            &refused,
            "schema validation failed: items.absent - index field does not exist in schema",
        );

        let accepted = harness
            .add(
                "items",
                &json!({"type": "unique", "name": "uniq_code", "fields": ["code"]}),
            )
            .await;
        assert_ok(&accepted);
        assert_eq!(harness.names("items").await, vec!["uniq_code".to_string()]);
        harness.stop().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_existing_unique_constraint_is_reported_before_a_missing_field() {
        let data_dir = tempfile::tempdir().unwrap();
        let harness = ConstraintHarness::start(data_dir.path());
        let unique = json!({"type": "unique", "name": "uniq_absent", "fields": ["absent"]});
        assert_ok(&harness.add("items", &unique).await);
        harness
            .set_schema("items", &json!({"code": {"field_type": "String"}}))
            .await;

        match harness.add("items", &unique).await {
            mqdb_core::transport::Response::Error { code, message } => {
                assert_eq!(code, 409, "{message}");
                assert_eq!(message, "constraint already exists");
            }
            mqdb_core::transport::Response::Ok { data } => {
                panic!("expected a 409 conflict, got ok: {data}")
            }
        }
        harness.stop().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_set_null_foreign_key_on_a_typed_field_is_refused_as_a_schema_violation() {
        let data_dir = tempfile::tempdir().unwrap();
        let harness = ConstraintHarness::start(data_dir.path());
        harness
            .set_schema("authors", &json!({"handle": {"field_type": "String"}}))
            .await;
        harness
            .set_schema("posts", &json!({"author_id": {"field_type": "String"}}))
            .await;

        let mut fk = foreign_key("fk_author", "author_id", "authors", "id");
        fk["on_delete"] = json!("set_null");
        let refused = harness.add("posts", &fk).await;
        assert_refused(
            &refused,
            "schema validation failed: posts.author_id - on_delete=set_null requires a nullable (null-typed) field; 'author_id' is typed String",
        );
        harness.stop().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_foreign_key_on_a_field_missing_from_either_schema_is_refused_with_400() {
        let data_dir = tempfile::tempdir().unwrap();
        let harness = ConstraintHarness::start(data_dir.path());
        harness
            .set_schema("posts", &json!({"author_id": {"field_type": "String"}}))
            .await;
        harness
            .set_schema("authors", &json!({"handle": {"field_type": "String"}}))
            .await;

        let missing_source = harness
            .add(
                "posts",
                &foreign_key("fk_absent", "absent", "authors", "id"),
            )
            .await;
        assert_refused(
            &missing_source,
            "schema validation failed: posts.absent - foreign key field does not exist in schema",
        );

        let missing_target = harness
            .add(
                "posts",
                &foreign_key("fk_target", "author_id", "authors", "absent"),
            )
            .await;
        assert_refused(
            &missing_target,
            "schema validation failed: authors.absent - foreign key field does not exist in schema",
        );

        let by_id = harness
            .add("posts", &foreign_key("fk_id", "author_id", "authors", "id"))
            .await;
        assert_ok(&by_id);
        let by_handle = harness
            .add(
                "posts",
                &foreign_key("fk_handle", "author_id", "authors", "handle"),
            )
            .await;
        assert_ok(&by_handle);

        let mut names = harness.names("posts").await;
        names.sort();
        assert_eq!(names, vec!["fk_handle".to_string(), "fk_id".to_string()]);
        harness.stop().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn constraints_on_entities_without_a_schema_are_accepted_on_any_field() {
        let data_dir = tempfile::tempdir().unwrap();
        let harness = ConstraintHarness::start(data_dir.path());

        let unique = harness
            .add(
                "items",
                &json!({"type": "unique", "name": "uniq_any", "fields": ["anything"]}),
            )
            .await;
        assert_ok(&unique);
        let fk = harness
            .add(
                "posts",
                &foreign_key("fk_any", "anything", "authors", "other"),
            )
            .await;
        assert_ok(&fk);

        assert_eq!(harness.names("items").await, vec!["uniq_any".to_string()]);
        assert_eq!(harness.names("posts").await, vec!["fk_any".to_string()]);
        harness.stop().await;
    }

    #[test]
    fn a_constraint_the_node_cannot_store_answers_500() {
        let response = super::ClusteredAgent::constraint_add_response(
            Err(crate::cluster::db::ConstraintStoreError::StoreFailed),
            "x",
        );
        assert!(matches!(
            response,
            mqdb_core::transport::Response::Error { code: 500, .. }
        ));
    }
}
