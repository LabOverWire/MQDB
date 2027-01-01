// Copyright 2025-2026 LabOverWire. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

use super::Database;
use super::query::RowScope;
use mqdb_core::constraint::StagedGuards;
use mqdb_core::entity::Entity;
use mqdb_core::error::{Error, Result};
use mqdb_core::events::ChangeEvent;
use mqdb_core::keys;
use mqdb_core::ttl::resolve_ttl_expiry;
use mqdb_core::types::ScopeConfig;
use mqdb_core::{Filter, FilterOp};
use serde_json::Value;
use std::collections::{HashMap, HashSet};

use mqdb_core::types::{
    AccessLevel, OwnershipConfig, OwnershipDecision, OwningAncestor, SHARES_ENTITY,
    derived_parent_change_refusal, owner_change_refusal,
};

const MAX_WRITE_ATTEMPTS: u32 = 32;

fn map_create_conflict(err: Error, entity: &Entity, guards: StagedGuards) -> Error {
    match err {
        Error::AbsentPreconditionViolated(ref key) if *key == entity.key() => {
            Error::AlreadyExists {
                entity: entity.name.clone(),
                id: entity.id.clone(),
            }
        }
        other => guards.conflict(other),
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ExistingRecord {
    Refuse,
    Replace,
}

pub struct DerivedAccess<'a> {
    pub child_entity: &'a str,
    pub child_id: &'a str,
    pub parent_entity: &'a str,
    pub fk_field: &'a str,
    pub sender: &'a str,
    pub required: AccessLevel,
}

pub(crate) fn refuses_direct_access(entity_name: &str) -> bool {
    entity_name == SHARES_ENTITY
}

pub(crate) struct ReadAccess<'a> {
    pub(crate) sender: Option<&'a str>,
    pub(crate) ownership: &'a OwnershipConfig,
}

pub(crate) struct VisibleChildren<'a> {
    fk_field: &'a str,
    sender: &'a str,
    ancestor: Option<OwningAncestor<'a>>,
    shared_ancestors: HashSet<String>,
    decided: HashMap<String, bool>,
}

impl VisibleChildren<'_> {
    pub(super) fn admits(&mut self, db: &Database, row: &Value) -> Result<bool> {
        let Some(parent_id) = row.get(self.fk_field).and_then(Value::as_str) else {
            return Ok(false);
        };
        let Some(ancestor) = &self.ancestor else {
            return Ok(true);
        };
        if let Some(visible) = self.decided.get(parent_id) {
            return Ok(*visible);
        }
        let decision = db.ancestor_id(ancestor, parent_id).and_then(|ancestor_id| {
            db.is_owner(
                ancestor.entity,
                &ancestor_id,
                ancestor.owner_field,
                self.sender,
            )
            .map(|owned| owned || self.shared_ancestors.contains(&ancestor_id))
        });
        let visible = match decision {
            Ok(visible) => visible,
            Err(Error::NotFound { .. } | Error::Validation(_)) => false,
            Err(e) => return Err(e),
        };
        self.decided.insert(parent_id.to_string(), visible);
        Ok(visible)
    }
}

fn slash_entity_name_refusal(entity_name: &str) -> Option<Error> {
    entity_name.contains('/').then(|| {
        Error::Validation(format!(
            "entity name '{entity_name}' contains '/', which cannot appear in a stored key"
        ))
    })
}

#[derive(Clone, Copy)]
pub(super) enum DeleteExpectation<'a> {
    Version(u64),
    Stored(&'a [u8]),
}

pub struct CallerContext<'a> {
    pub sender: Option<&'a str>,
    pub client_id: Option<&'a str>,
    pub scope_config: &'a ScopeConfig,
}

#[derive(Clone, Copy)]
pub enum FrozenField<'a> {
    Owner(&'a str),
    DerivedParent(&'a str),
}

impl FrozenField<'_> {
    fn refusal(self, stored: &Value, fields: &Value) -> Option<Error> {
        match self {
            FrozenField::Owner(field) => fields
                .get(field)
                .and_then(|requested| owner_change_refusal(stored, field, requested))
                .map(Error::OwnerChangeRefused),
            FrozenField::DerivedParent(field) => fields
                .get(field)
                .and_then(|requested| derived_parent_change_refusal(stored, field, requested))
                .map(Error::DerivedParentChangeRefused),
        }
    }
}

#[derive(Clone, Copy, Default)]
pub struct UpdatePrecondition<'a> {
    pub expected_version: Option<u64>,
    pub frozen_field: Option<FrozenField<'a>>,
}

impl Database {
    #[tracing::instrument(skip(self, data, constraint_data, scope_config), fields(entity = %entity_name))]
    pub async fn create(
        &self,
        entity_name: String,
        mut data: Value,
        constraint_data: Option<Value>,
        sender: Option<&str>,
        client_id: Option<&str>,
        scope_config: &ScopeConfig,
    ) -> Result<Value> {
        if let Some(refusal) = slash_entity_name_refusal(&entity_name) {
            return Err(refusal);
        }
        let schema_registry = self.schema_registry.read().await;
        schema_registry.apply_defaults(&entity_name, &mut data)?;
        if let Some(message) = mqdb_core::protocol::reserved_record_id_message(&data) {
            return Err(Error::Validation(message));
        }
        drop(schema_registry);

        let caller = CallerContext {
            sender,
            client_id,
            scope_config,
        };
        self.insert_new_record(
            entity_name,
            data,
            constraint_data,
            &caller,
            ExistingRecord::Refuse,
        )
        .await
    }

    #[tracing::instrument(name = "create", skip(self, data), fields(entity = %entity_name))]
    pub(super) async fn restore_record(
        &self,
        entity_name: String,
        mut data: Value,
    ) -> Result<Value> {
        if let Some(refusal) = slash_entity_name_refusal(&entity_name) {
            return Err(refusal);
        }
        self.schema_registry
            .read()
            .await
            .apply_defaults(&entity_name, &mut data)?;

        let scope_config = ScopeConfig::default();
        let caller = CallerContext {
            sender: None,
            client_id: None,
            scope_config: &scope_config,
        };
        self.insert_new_record(entity_name, data, None, &caller, ExistingRecord::Replace)
            .await
    }

    async fn indexed_fields(&self, entity_name: &str) -> Vec<String> {
        self.index_manager
            .read()
            .await
            .get_indexed_fields(entity_name)
            .cloned()
            .unwrap_or_default()
    }

    async fn insert_new_record(
        &self,
        entity_name: String,
        mut data: Value,
        constraint_data: Option<Value>,
        caller: &CallerContext<'_>,
        on_existing: ExistingRecord,
    ) -> Result<Value> {
        let id = if let Some(client_id) = data.get("id").and_then(Value::as_str) {
            client_id.to_string()
        } else {
            let generated = Self::generate_id(&entity_name);
            if let Value::Object(ref mut obj) = data {
                obj.insert("id".to_string(), Value::String(generated.clone()));
            }
            generated
        };

        let mut data = resolve_ttl_expiry(data, std::time::SystemTime::now())?;

        if let Value::Object(ref mut obj) = data {
            obj.remove("_version");
            obj.insert("_version".to_string(), Value::Number(1.into()));
        }

        let schema_registry = self.schema_registry.read().await;
        schema_registry.validate_entity(&entity_name, &data)?;
        drop(schema_registry);

        let entity = Entity::new(entity_name.clone(), id.clone(), data.clone());

        let constraint_entity = if let Some(mut cd) = constraint_data {
            let schema_registry = self.schema_registry.read().await;
            schema_registry.apply_defaults(&entity_name, &mut cd)?;
            drop(schema_registry);
            if let Value::Object(ref mut obj) = cd {
                if !obj.contains_key("id") {
                    obj.insert("id".to_string(), Value::String(id.clone()));
                }
                obj.remove("_version");
                obj.insert("_version".to_string(), Value::Number(1.into()));
            }
            Entity::new(entity_name.clone(), id, cd)
        } else {
            entity.clone()
        };

        let mut batch = self.storage.batch();
        if on_existing == ExistingRecord::Refuse {
            batch.expect_absent(entity.key());
        }

        let indexed_fields = self.indexed_fields(&entity_name).await;
        let constraint_manager = self.constraint_manager.read().await;
        let guards = constraint_manager.validate_create(
            &constraint_entity,
            &indexed_fields,
            &mut batch,
            &self.storage,
        )?;

        batch.insert(entity.key(), entity.serialize()?);

        let index_manager = self.index_manager.read().await;
        index_manager.update_indexes(&mut batch, &constraint_entity, None);

        self.register_entity_name(&entity_name).await;

        let scope = caller.scope_config.resolve_scope(&entity_name, &data);
        let event = ChangeEvent::create(entity_name, entity.id.clone(), data.clone())
            .with_sender(caller.sender.map(String::from))
            .with_client_id(caller.client_id.map(String::from))
            .with_scope(scope);
        let operation_id = uuid::Uuid::new_v4().to_string();
        self.outbox.enqueue_event(&mut batch, &operation_id, &event);

        batch
            .commit()
            .map_err(|err| map_create_conflict(err, &entity, guards))?;
        drop(constraint_manager);

        self.dispatcher.dispatch(event).await?;
        self.outbox.mark_delivered(&operation_id)?;

        Ok(entity.to_json())
    }

    #[tracing::instrument(skip(self, includes, projection), fields(entity = %entity_name, id = %id))]
    pub async fn read(
        &self,
        entity_name: String,
        id: String,
        includes: Vec<String>,
        projection: Option<Vec<String>>,
    ) -> Result<Value> {
        self.read_as(entity_name, id, includes, projection, None)
            .await
    }

    pub(crate) async fn read_as(
        &self,
        entity_name: String,
        id: String,
        includes: Vec<String>,
        projection: Option<Vec<String>>,
        access: Option<&ReadAccess<'_>>,
    ) -> Result<Value> {
        let mut result = self
            .stored_record(&entity_name, &id)?
            .ok_or_else(|| Error::NotFound {
                entity: entity_name.clone(),
                id: id.clone(),
            })?;

        if !includes.is_empty() {
            self.load_includes(&mut result, &entity_name, &includes, access)
                .await?;
        }

        let result = if let Some(ref fields) = projection {
            let schema_registry = self.schema_registry.read().await;
            let field_refs: Vec<&str> = fields.iter().map(String::as_str).collect();
            schema_registry.validate_fields_exist(&entity_name, &field_refs, "projection")?;
            drop(schema_registry);
            mqdb_core::types::project_fields(result, fields)
        } else {
            result
        };

        Ok(result)
    }

    #[tracing::instrument(skip(self, fields, update_constraint_data, caller), fields(entity = %entity_name, id = %id))]
    pub async fn update(
        &self,
        entity_name: String,
        id: String,
        fields: Value,
        update_constraint_data: Option<(Value, Value)>,
        caller: &CallerContext<'_>,
    ) -> Result<Value> {
        self.update_with_expected(
            entity_name,
            id,
            fields,
            update_constraint_data,
            None,
            caller,
        )
        .await
    }

    pub async fn update_with_expected(
        &self,
        entity_name: String,
        id: String,
        fields: Value,
        update_constraint_data: Option<(Value, Value)>,
        expected_version: Option<u64>,
        caller: &CallerContext<'_>,
    ) -> Result<Value> {
        self.update_with_precondition(
            entity_name,
            id,
            fields,
            update_constraint_data,
            UpdatePrecondition {
                expected_version,
                frozen_field: None,
            },
            caller,
        )
        .await
    }

    pub async fn update_with_precondition(
        &self,
        entity_name: String,
        id: String,
        fields: Value,
        update_constraint_data: Option<(Value, Value)>,
        precondition: UpdatePrecondition<'_>,
        caller: &CallerContext<'_>,
    ) -> Result<Value> {
        let retryable = update_constraint_data.is_none();
        let mut attempt = 1;
        loop {
            let result = self
                .try_update_once(
                    &entity_name,
                    &id,
                    fields.clone(),
                    update_constraint_data.clone(),
                    precondition,
                    caller,
                )
                .await;
            match result {
                Err(Error::Conflict(_)) if retryable && attempt < MAX_WRITE_ATTEMPTS => {
                    attempt += 1;
                }
                other => return other,
            }
        }
    }

    async fn try_update_once(
        &self,
        entity_name: &str,
        id: &str,
        fields: Value,
        update_constraint_data: Option<(Value, Value)>,
        precondition: UpdatePrecondition<'_>,
        caller: &CallerContext<'_>,
    ) -> Result<Value> {
        let key = keys::encode_data_key(entity_name, id);
        let existing_data = self.storage.get(&key)?.ok_or_else(|| Error::NotFound {
            entity: entity_name.to_string(),
            id: id.to_string(),
        })?;

        let existing_entity =
            Entity::deserialize(entity_name.to_string(), id.to_string(), &existing_data)?;
        if let Some(refusal) = precondition
            .frozen_field
            .and_then(|frozen| frozen.refusal(&existing_entity.data, &fields))
        {
            return Err(refusal);
        }
        let mut updated_data = existing_entity.data.clone();

        if let (Value::Object(existing), Value::Object(updates)) = (&mut updated_data, fields) {
            for (field, value) in updates.into_iter().filter(|(field, _)| field != "id") {
                existing.insert(field, value);
            }
            if let Some(stored_id) = existing.get_mut("id") {
                *stored_id = Value::String(id.to_string());
            }
        }

        let existing_version = existing_entity
            .data
            .get("_version")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        if let Some(expected) = precondition.expected_version
            && existing_version != expected
        {
            return Err(Error::PreconditionFailed(format!(
                "{entity_name}/{id}: expected _version {expected}, found {existing_version}"
            )));
        }
        if let Value::Object(ref mut obj) = updated_data {
            obj.insert(
                "_version".to_string(),
                Value::Number((existing_version + 1).into()),
            );
        }

        let schema_registry = self.schema_registry.read().await;
        schema_registry.validate_entity(entity_name, &updated_data)?;
        drop(schema_registry);

        let updated_entity = Entity::new(entity_name.to_string(), id.to_string(), updated_data);

        let (constraint_new, constraint_old) =
            if let Some((mut plaintext_merged, plaintext_existing)) = update_constraint_data {
                if let Value::Object(ref mut obj) = plaintext_merged {
                    obj.remove("_version");
                    obj.insert(
                        "_version".to_string(),
                        Value::Number((existing_version + 1).into()),
                    );
                }
                (
                    Entity::new(entity_name.to_string(), id.to_string(), plaintext_merged),
                    Entity::new(entity_name.to_string(), id.to_string(), plaintext_existing),
                )
            } else {
                (updated_entity.clone(), existing_entity.clone())
            };

        let mut batch = self.storage.batch();

        let indexed_fields = self.indexed_fields(entity_name).await;
        let constraint_manager = self.constraint_manager.read().await;
        let guards = constraint_manager.validate_update(
            &constraint_new,
            &constraint_old,
            &indexed_fields,
            &mut batch,
            &self.storage,
        )?;

        batch.expect_value(key, existing_data);
        batch.insert(updated_entity.key(), updated_entity.serialize()?);

        let index_manager = self.index_manager.read().await;
        index_manager.update_indexes(&mut batch, &constraint_new, Some(&constraint_old));
        drop(index_manager);

        let scope = caller
            .scope_config
            .resolve_scope(entity_name, &updated_entity.data);
        let event = ChangeEvent::update(
            entity_name.to_string(),
            updated_entity.id.clone(),
            updated_entity.data.clone(),
        )
        .with_sender(caller.sender.map(String::from))
        .with_client_id(caller.client_id.map(String::from))
        .with_scope(scope);
        let operation_id = uuid::Uuid::new_v4().to_string();
        self.outbox.enqueue_event(&mut batch, &operation_id, &event);

        batch.commit().map_err(|err| guards.conflict(err))?;
        drop(constraint_manager);

        self.dispatcher.dispatch(event).await?;
        self.outbox.mark_delivered(&operation_id)?;

        Ok(updated_entity.to_json())
    }

    #[tracing::instrument(skip(self, scope_config, ownership), fields(entity = %entity_name, id = %id))]
    pub async fn delete(
        &self,
        entity_name: String,
        id: String,
        sender: Option<&str>,
        client_id: Option<&str>,
        scope_config: &ScopeConfig,
        ownership: &OwnershipConfig,
    ) -> Result<()> {
        let caller = CallerContext {
            sender,
            client_id,
            scope_config,
        };
        self.delete_with_expected(entity_name, id, &caller, ownership, None)
            .await
            .map(drop)
    }

    pub async fn delete_with_expected(
        &self,
        entity_name: String,
        id: String,
        caller: &CallerContext<'_>,
        ownership: &OwnershipConfig,
        expected_version: Option<u64>,
    ) -> Result<Vec<(String, String)>> {
        self.delete_expecting(
            &entity_name,
            &id,
            caller,
            ownership,
            expected_version.map(DeleteExpectation::Version),
        )
        .await
    }

    pub(super) async fn delete_expecting(
        &self,
        entity_name: &str,
        id: &str,
        caller: &CallerContext<'_>,
        ownership: &OwnershipConfig,
        expected: Option<DeleteExpectation<'_>>,
    ) -> Result<Vec<(String, String)>> {
        let mut attempt = 1;
        loop {
            let result = self
                .try_delete_once(entity_name, id, caller, ownership, expected)
                .await;
            match result {
                Err(Error::Conflict(_)) if attempt < MAX_WRITE_ATTEMPTS => {
                    attempt += 1;
                }
                other => return other,
            }
        }
    }

    async fn try_delete_once(
        &self,
        entity_name: &str,
        id: &str,
        caller: &CallerContext<'_>,
        ownership: &OwnershipConfig,
        expected: Option<DeleteExpectation<'_>>,
    ) -> Result<Vec<(String, String)>> {
        use mqdb_core::constraint::{DeleteOperation, OwnershipContext};

        let sender = caller.sender;
        let client_id = caller.client_id;
        let scope_config = caller.scope_config;

        let key = keys::encode_data_key(entity_name, id);
        let existing_data = self.storage.get(&key)?.ok_or_else(|| Error::NotFound {
            entity: entity_name.to_string(),
            id: id.to_string(),
        })?;

        let existing_entity =
            Entity::deserialize(entity_name.to_string(), id.to_string(), &existing_data)?;

        match expected {
            Some(DeleteExpectation::Version(expected)) => {
                let existing_version = existing_entity
                    .data
                    .get("_version")
                    .and_then(Value::as_u64)
                    .unwrap_or(0);
                if existing_version != expected {
                    return Err(Error::PreconditionFailed(format!(
                        "{entity_name}/{id}: expected _version {expected}, found {existing_version}"
                    )));
                }
            }
            Some(DeleteExpectation::Stored(stored)) if stored != existing_data.as_slice() => {
                return Err(Error::PreconditionFailed(format!(
                    "{entity_name}/{id}: changed since it was read"
                )));
            }
            Some(DeleteExpectation::Stored(_)) | None => {}
        }

        let ownership_ctx = sender
            .filter(|_| !ownership.is_empty())
            .map(|s| OwnershipContext {
                sender: s,
                ownership,
            });

        let constraint_manager = self.constraint_manager.read().await;
        let delete_ops = {
            let schema_registry = self.schema_registry.read().await;
            constraint_manager.validate_delete(
                &existing_entity,
                &self.storage,
                ownership_ctx.as_ref(),
                &schema_registry,
            )?
        };

        let mut batch = self.storage.batch();

        batch.expect_value(key.clone(), existing_data);
        batch.remove(key);

        let index_manager = self.index_manager.read().await;
        index_manager.remove_indexes(&mut batch, &existing_entity);
        drop(index_manager);

        constraint_manager.release_unique_guards(&existing_entity, &mut batch)?;

        let mut deleted_entities: Vec<(String, String, Value)> = Vec::new();
        let mut set_null_entities: Vec<(String, String, Value)> = Vec::new();

        for operation in &delete_ops {
            match operation {
                DeleteOperation::Cascade(cascade_op) => {
                    let cascade_key = keys::encode_data_key(&cascade_op.entity, &cascade_op.id);
                    if let Some(cascade_data) = self.storage.get(&cascade_key)? {
                        let cascade_entity = Entity::deserialize(
                            cascade_op.entity.clone(),
                            cascade_op.id.clone(),
                            &cascade_data,
                        )?;

                        batch.remove(cascade_key);

                        let index_manager = self.index_manager.read().await;
                        index_manager.remove_indexes(&mut batch, &cascade_entity);
                        drop(index_manager);

                        constraint_manager.release_unique_guards(&cascade_entity, &mut batch)?;

                        deleted_entities.push((
                            cascade_op.entity.clone(),
                            cascade_op.id.clone(),
                            cascade_entity.data,
                        ));
                    }
                }
                DeleteOperation::SetNull(set_null_op) => {
                    let entity_key = keys::encode_data_key(&set_null_op.entity, &set_null_op.id);
                    if let Some(entity_data) = self.storage.get(&entity_key)? {
                        let mut entity = Entity::deserialize(
                            set_null_op.entity.clone(),
                            set_null_op.id.clone(),
                            &entity_data,
                        )?;

                        let old_entity = entity.clone();

                        constraint_manager.release_unique_guards_on_field(
                            &old_entity,
                            &set_null_op.field,
                            &mut batch,
                        )?;

                        if let Some(obj) = entity.data.as_object_mut() {
                            obj.insert(set_null_op.field.clone(), serde_json::Value::Null);
                            let v = obj
                                .get("_version")
                                .and_then(serde_json::Value::as_u64)
                                .unwrap_or(0);
                            obj.insert(
                                "_version".to_string(),
                                serde_json::Value::Number((v + 1).into()),
                            );
                        }

                        batch.insert(entity_key, entity.serialize()?);

                        let index_manager = self.index_manager.read().await;
                        index_manager.update_indexes(&mut batch, &entity, Some(&old_entity));
                        drop(index_manager);

                        set_null_entities.push((
                            set_null_op.entity.clone(),
                            set_null_op.id.clone(),
                            entity.data,
                        ));
                    }
                }
            }
        }

        let cascade_deleted: Vec<(String, String)> = deleted_entities
            .iter()
            .map(|(cascade_entity, cascade_id, _)| (cascade_entity.clone(), cascade_id.clone()))
            .collect();

        let primary_scope = scope_config.resolve_scope(entity_name, &existing_entity.data);
        let mut events = vec![
            ChangeEvent::delete(
                entity_name.to_string(),
                id.to_string(),
                existing_entity.data,
            )
            .with_sender(sender.map(String::from))
            .with_client_id(client_id.map(String::from))
            .with_scope(primary_scope),
        ];
        for (cascade_entity, cascade_id, cascade_data) in deleted_entities {
            let cascade_scope = scope_config.resolve_scope(&cascade_entity, &cascade_data);
            events.push(
                ChangeEvent::delete(cascade_entity, cascade_id, cascade_data)
                    .with_sender(sender.map(String::from))
                    .with_client_id(client_id.map(String::from))
                    .with_scope(cascade_scope),
            );
        }
        for (sn_entity, sn_id, sn_data) in set_null_entities {
            let sn_scope = scope_config.resolve_scope(&sn_entity, &sn_data);
            events.push(
                ChangeEvent::update(sn_entity, sn_id, sn_data)
                    .with_sender(sender.map(String::from))
                    .with_client_id(client_id.map(String::from))
                    .with_scope(sn_scope),
            );
        }

        for event in &mut events {
            match self
                .event_recipients(
                    ownership,
                    &event.entity,
                    &event.id,
                    event.data.as_ref(),
                    sender,
                )
                .await
            {
                Ok(Some(recipients)) => event.recipients = Some(recipients),
                Ok(None) => {}
                Err(err) => {
                    tracing::warn!(
                        entity = %event.entity,
                        id = %event.id,
                        error = %err,
                        "failed to precompute event recipients on delete"
                    );
                }
            }
        }

        let operation_id = uuid::Uuid::new_v4().to_string();
        self.outbox
            .enqueue_events(&mut batch, &operation_id, &events);

        batch.commit()?;
        drop(constraint_manager);

        for event in events {
            self.dispatcher.dispatch(event).await?;
        }
        self.outbox.mark_delivered(&operation_id)?;

        Ok(cascade_deleted)
    }

    pub fn is_owner(
        &self,
        entity_name: &str,
        id: &str,
        owner_field: &str,
        sender: &str,
    ) -> Result<bool> {
        let key = keys::encode_data_key(entity_name, id);
        let existing_data = self.storage.get(&key)?.ok_or_else(|| Error::NotFound {
            entity: entity_name.to_string(),
            id: id.to_string(),
        })?;
        let entity = Entity::deserialize(entity_name.to_string(), id.to_string(), &existing_data)?;
        let owner_value = entity.data.get(owner_field).and_then(|v| v.as_str());
        Ok(owner_value == Some(sender))
    }

    pub fn check_ownership(
        &self,
        entity_name: &str,
        id: &str,
        owner_field: &str,
        sender: &str,
    ) -> Result<()> {
        if self.is_owner(entity_name, id, owner_field, sender)? {
            Ok(())
        } else {
            Err(Error::Forbidden("permission denied".to_string()))
        }
    }

    pub(crate) async fn share_level(
        &self,
        entity_name: &str,
        id: &str,
        sender: &str,
    ) -> Result<Option<AccessLevel>> {
        let mut filters = Self::grantee_filters(entity_name, sender);
        filters.push(Filter::new(
            "resource_id".to_string(),
            FilterOp::Eq,
            Value::String(id.to_string()),
        ));
        let records = self
            .list_core(
                SHARES_ENTITY.to_string(),
                filters,
                vec![],
                None,
                vec![],
                None,
            )
            .await?;
        Ok(records.iter().filter_map(Self::granted_level).max())
    }

    fn grantee_filters(entity_name: &str, sender: &str) -> Vec<Filter> {
        vec![
            Filter::new(
                "resource_entity".to_string(),
                FilterOp::Eq,
                Value::String(entity_name.to_string()),
            ),
            Filter::new(
                "grantee".to_string(),
                FilterOp::Eq,
                Value::String(sender.to_string()),
            ),
        ]
    }

    fn granted_level(record: &Value) -> Option<AccessLevel> {
        record
            .get("permission")
            .and_then(Value::as_str)
            .and_then(AccessLevel::parse)
    }

    fn shared_resources(&self, entity_name: &str, sender: &str) -> Result<HashSet<String>> {
        let records = self.scan_filtered_entities(
            SHARES_ENTITY,
            &Self::grantee_filters(entity_name, sender),
            usize::MAX,
            &mut RowScope::All,
        )?;
        Ok(records
            .iter()
            .filter(|record| Self::granted_level(record).is_some())
            .filter_map(|record| record.get("resource_id").and_then(Value::as_str))
            .map(String::from)
            .collect())
    }

    pub(crate) fn visible_children<'a>(
        &self,
        parent_entity: &'a str,
        fk_field: &'a str,
        sender: &'a str,
        ownership: &'a OwnershipConfig,
    ) -> Result<VisibleChildren<'a>> {
        let ancestor = ownership.owning_ancestor(parent_entity);
        let shared_ancestors = match &ancestor {
            Some(ancestor) => self.shared_resources(ancestor.entity, sender)?,
            None => HashSet::new(),
        };
        Ok(VisibleChildren {
            fk_field,
            sender,
            ancestor,
            shared_ancestors,
            decided: HashMap::new(),
        })
    }

    pub async fn check_access(
        &self,
        entity_name: &str,
        id: &str,
        owner_field: &str,
        sender: &str,
        required: AccessLevel,
    ) -> Result<()> {
        if self.is_owner(entity_name, id, owner_field, sender)? {
            return Ok(());
        }
        match self.share_level(entity_name, id, sender).await? {
            Some(level) if level >= required => Ok(()),
            _ => Err(Error::Forbidden("permission denied".to_string())),
        }
    }

    fn parent_ref(&self, child_entity: &str, child_id: &str, fk_field: &str) -> Result<String> {
        let key = keys::encode_data_key(child_entity, child_id);
        let data = self.storage.get(&key)?.ok_or_else(|| Error::NotFound {
            entity: child_entity.to_string(),
            id: child_id.to_string(),
        })?;
        let entity = Entity::deserialize(child_entity.to_string(), child_id.to_string(), &data)?;
        entity
            .data
            .get(fk_field)
            .and_then(Value::as_str)
            .map(String::from)
            .ok_or_else(|| {
                Error::Validation(format!(
                    "child '{child_entity}/{child_id}' is missing parent reference '{fk_field}'"
                ))
            })
    }

    async fn check_parent_access(
        &self,
        parent_entity: &str,
        parent_id: &str,
        sender: &str,
        required: AccessLevel,
        ownership: &OwnershipConfig,
    ) -> Result<()> {
        match ownership.owning_ancestor(parent_entity) {
            Some(ancestor) => {
                let ancestor_id = self.ancestor_id(&ancestor, parent_id)?;
                self.check_access(
                    ancestor.entity,
                    &ancestor_id,
                    ancestor.owner_field,
                    sender,
                    required,
                )
                .await
            }
            None => Ok(()),
        }
    }

    pub(crate) fn ancestor_id(
        &self,
        ancestor: &OwningAncestor<'_>,
        parent_id: &str,
    ) -> Result<String> {
        ancestor
            .via
            .iter()
            .try_fold(parent_id.to_string(), |id, (entity, fk_field)| {
                self.parent_ref(entity, &id, fk_field)
                    .map_err(|error| match error {
                        Error::Validation(_) => Error::NotFound {
                            entity: (*entity).to_string(),
                            id,
                        },
                        other => other,
                    })
            })
    }

    pub async fn check_derived_access(
        &self,
        access: &DerivedAccess<'_>,
        ownership: &OwnershipConfig,
    ) -> Result<()> {
        let parent_id = self.parent_ref(access.child_entity, access.child_id, access.fk_field)?;
        self.check_parent_access(
            access.parent_entity,
            &parent_id,
            access.sender,
            access.required,
            ownership,
        )
        .await
    }

    pub async fn check_read_access(
        &self,
        entity: &str,
        id: &str,
        sender: Option<&str>,
        ownership: &OwnershipConfig,
    ) -> Result<()> {
        match ownership.evaluate(entity, sender) {
            OwnershipDecision::Check {
                owner_field,
                sender: uid,
            } => {
                self.check_access(entity, id, owner_field, uid, AccessLevel::View)
                    .await
            }
            OwnershipDecision::Derive {
                parent_entity,
                fk_field,
                sender: uid,
            } => {
                self.check_derived_access(
                    &DerivedAccess {
                        child_entity: entity,
                        child_id: id,
                        parent_entity,
                        fk_field,
                        sender: uid,
                        required: AccessLevel::View,
                    },
                    ownership,
                )
                .await
            }
            OwnershipDecision::Allowed => Ok(()),
        }
    }

    pub(super) fn stored_record(&self, entity_name: &str, id: &str) -> Result<Option<Value>> {
        self.storage
            .get(&keys::encode_data_key(entity_name, id))?
            .map(|data| {
                Entity::deserialize(entity_name.to_string(), id.to_string(), &data)
                    .map(|entity| entity.to_json())
            })
            .transpose()
    }

    pub(super) async fn readable_record(
        &self,
        entity_name: &str,
        id: &str,
        access: Option<&ReadAccess<'_>>,
    ) -> Result<Option<Value>> {
        let Some(access) = access else {
            return self.stored_record(entity_name, id);
        };
        if refuses_direct_access(entity_name) {
            return Ok(None);
        }
        match self
            .check_read_access(entity_name, id, access.sender, access.ownership)
            .await
        {
            Ok(()) => self.stored_record(entity_name, id),
            Err(Error::Forbidden(_) | Error::NotFound { .. } | Error::Validation(_)) => Ok(None),
            Err(e) => Err(e),
        }
    }

    pub async fn check_derived_create(
        &self,
        data: &Value,
        parent_entity: &str,
        fk_field: &str,
        sender: &str,
        ownership: &OwnershipConfig,
    ) -> Result<()> {
        let parent_id = data
            .get(fk_field)
            .and_then(Value::as_str)
            .ok_or_else(|| Error::Validation(format!("missing parent reference '{fk_field}'")))?;
        self.check_parent_access(
            parent_entity,
            parent_id,
            sender,
            AccessLevel::Edit,
            ownership,
        )
        .await
    }

    pub(super) fn generate_id(entity_name: &str) -> String {
        use std::sync::atomic::{AtomicU16, Ordering};
        static COUNTER: AtomicU16 = AtomicU16::new(0);

        let idx = COUNTER.fetch_add(1, Ordering::Relaxed) % mqdb_core::partition::NUM_PARTITIONS;
        let partition = mqdb_core::partition::PartitionId::new(idx)
            .unwrap_or(mqdb_core::partition::PartitionId::ZERO);
        mqdb_core::partition::generate_id_for_partition(entity_name, partition)
    }
}

#[cfg(test)]
mod concurrency_tests {
    use super::{CallerContext, Database};
    use mqdb_core::keys;
    use mqdb_core::types::{OwnershipConfig, ScopeConfig};
    use serde_json::{Value, json};
    use std::sync::Arc;
    use tempfile::TempDir;

    async fn test_db() -> (TempDir, Arc<Database>) {
        let tmp = TempDir::new().unwrap();
        let db = Database::open_without_background_tasks(tmp.path())
            .await
            .unwrap();
        (tmp, Arc::new(db))
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_schema_change_queued_during_create_cannot_assign_the_reserved_id() {
        use mqdb_core::schema::{FieldDefinition, FieldType, Schema};

        let (tmp, db) = test_db().await;
        let held = db.schema_registry.write().await;

        let creator = {
            let db = Arc::clone(&db);
            tokio::spawn(async move {
                db.create(
                    "raced".to_string(),
                    json!({"v": 1}),
                    None,
                    None,
                    None,
                    &ScopeConfig::default(),
                )
                .await
            })
        };
        tokio::task::yield_now().await;

        let schema_change = {
            let db = Arc::clone(&db);
            tokio::spawn(async move {
                db.schema_registry
                    .write()
                    .await
                    .add_schema(Schema::new("raced").add_field(
                        FieldDefinition::new("id", FieldType::String).with_default(json!("events")),
                    ));
            })
        };
        tokio::task::yield_now().await;

        drop(held);
        schema_change.await.unwrap();
        let created = creator.await.unwrap().unwrap();

        assert_ne!(created["id"], "events", "{created}");
        assert!(
            db.read("raced".to_string(), "events".to_string(), vec![], None)
                .await
                .is_err()
        );
        drop(tmp);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 8)]
    async fn concurrent_unique_create_never_oversells() {
        use tokio::sync::Barrier;

        const ROUNDS: usize = 200;
        const WRITERS: usize = 8;

        let (tmp, db) = test_db().await;
        db.add_unique_constraint("hold".to_string(), vec!["seat_id".to_string()])
            .await
            .unwrap();

        for round in 0..ROUNDS {
            let seat = format!("SEAT{round}");
            let barrier = Arc::new(Barrier::new(WRITERS));
            let mut handles = Vec::with_capacity(WRITERS);

            for writer in 0..WRITERS {
                let db = Arc::clone(&db);
                let barrier = Arc::clone(&barrier);
                let seat = seat.clone();
                handles.push(tokio::spawn(async move {
                    let scope = ScopeConfig::default();
                    let hold_id = format!("h{round}_{writer}");
                    barrier.wait().await;
                    db.create(
                        "hold".to_string(),
                        json!({ "id": hold_id, "seat_id": seat }),
                        None,
                        None,
                        None,
                        &scope,
                    )
                    .await
                }));
            }

            let mut winners = 0usize;
            for handle in handles {
                if handle.await.unwrap().is_ok() {
                    winners += 1;
                }
            }

            let seat_bytes = keys::encode_value_for_index(&json!(seat)).unwrap();
            let mut prefix = keys::encode_index_prefix("hold", "seat_id", Some(&seat_bytes));
            prefix.push(keys::SEPARATOR);
            let committed = db.storage.prefix_scan(&prefix).unwrap().len();
            assert_eq!(
                winners, 1,
                "round {round}: {winners} winners on one seat (oversell)"
            );
            assert_eq!(
                committed, 1,
                "round {round}: {committed} index rows for {seat}"
            );
        }
        drop(tmp);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 8)]
    async fn concurrent_unique_update_never_double_claims() {
        use tokio::sync::Barrier;

        const ROUNDS: usize = 200;

        let (tmp, db) = test_db().await;
        db.add_unique_constraint("hold".to_string(), vec!["seat_id".to_string()])
            .await
            .unwrap();
        let scope = ScopeConfig::default();

        for round in 0..ROUNDS {
            for r in 0..2 {
                db.create(
                    "hold".to_string(),
                    json!({ "id": format!("h{round}_{r}"), "seat_id": format!("INIT{round}_{r}") }),
                    None,
                    None,
                    None,
                    &scope,
                )
                .await
                .unwrap();
            }

            let target = format!("SEAT{round}");
            let barrier = Arc::new(Barrier::new(2));
            let mut handles = Vec::with_capacity(2);
            for r in 0..2 {
                let db = Arc::clone(&db);
                let barrier = Arc::clone(&barrier);
                let target = target.clone();
                handles.push(tokio::spawn(async move {
                    let scope = ScopeConfig::default();
                    let caller = CallerContext {
                        sender: None,
                        client_id: None,
                        scope_config: &scope,
                    };
                    barrier.wait().await;
                    db.update(
                        "hold".to_string(),
                        format!("h{round}_{r}"),
                        json!({ "seat_id": target }),
                        None,
                        &caller,
                    )
                    .await
                }));
            }

            let mut winners = 0usize;
            for handle in handles {
                if handle.await.unwrap().is_ok() {
                    winners += 1;
                }
            }

            let seat_bytes = keys::encode_value_for_index(&json!(target)).unwrap();
            let mut prefix = keys::encode_index_prefix("hold", "seat_id", Some(&seat_bytes));
            prefix.push(keys::SEPARATOR);
            let committed = db.storage.prefix_scan(&prefix).unwrap().len();
            assert_eq!(
                winners, 1,
                "round {round}: {winners} updates claimed the same value (double-claim)"
            );
            assert_eq!(
                committed, 1,
                "round {round}: {committed} records hold {target}"
            );
        }
        drop(tmp);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn delete_releases_unique_guard() {
        let (tmp, db) = test_db().await;
        db.add_unique_constraint("hold".to_string(), vec!["seat_id".to_string()])
            .await
            .unwrap();
        let scope = ScopeConfig::default();

        db.create(
            "hold".to_string(),
            json!({ "id": "a", "seat_id": "S1" }),
            None,
            None,
            None,
            &scope,
        )
        .await
        .unwrap();

        let dup = db
            .create(
                "hold".to_string(),
                json!({ "id": "b", "seat_id": "S1" }),
                None,
                None,
                None,
                &scope,
            )
            .await;
        assert!(dup.is_err(), "duplicate unique value must be rejected");

        let ownership = OwnershipConfig::default();
        db.delete(
            "hold".to_string(),
            "a".to_string(),
            None,
            None,
            &scope,
            &ownership,
        )
        .await
        .unwrap();

        db.create(
            "hold".to_string(),
            json!({ "id": "c", "seat_id": "S1" }),
            None,
            None,
            None,
            &scope,
        )
        .await
        .expect("value must be reusable after the owner is deleted");
        drop(tmp);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn ttl_sweep_releases_unique_guard_and_reclaims_seat() {
        let (tmp, db) = test_db().await;
        db.add_unique_constraint("hold".to_string(), vec!["seat_id".to_string()])
            .await
            .unwrap();
        let scope = ScopeConfig::default();

        db.create(
            "hold".to_string(),
            json!({ "id": "a", "seat_id": "S1", "ttl_secs": 1 }),
            None,
            None,
            None,
            &scope,
        )
        .await
        .unwrap();

        assert!(
            db.create(
                "hold".to_string(),
                json!({ "id": "b", "seat_id": "S1" }),
                None,
                None,
                None,
                &scope,
            )
            .await
            .is_err(),
            "the live hold must block a duplicate claim"
        );

        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs()
            + 100;
        assert_eq!(db.ttl_cleanup_pass(now).await, 1);

        db.create(
            "hold".to_string(),
            json!({ "id": "c", "seat_id": "S1" }),
            None,
            None,
            None,
            &scope,
        )
        .await
        .expect("seat must be reclaimable after the TTL sweep reaps the expired hold");
        drop(tmp);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn expired_record_refuses_a_create_until_the_sweep_removes_it() {
        let (tmp, db) = test_db().await;
        let scope = ScopeConfig::default();
        let record = json!({ "id": "a", "ttl_secs": 1 });
        let create = |data: Value| db.create("hold".to_string(), data, None, None, None, &scope);

        create(record.clone()).await.unwrap();
        let after_expiry = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs()
            + 100;

        assert!(
            db.read("hold".to_string(), "a".to_string(), vec![], None)
                .await
                .is_ok(),
            "an expired record stays readable until it is swept"
        );
        assert!(matches!(
            create(record.clone()).await,
            Err(mqdb_core::error::Error::AlreadyExists { .. })
        ));

        assert_eq!(db.ttl_cleanup_pass(after_expiry).await, 1);
        create(record)
            .await
            .expect("the id is free once the sweep removed the record");
        drop(tmp);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn ttl_sweep_reaps_an_expired_id_with_a_slash() {
        let (tmp, db) = test_db().await;
        db.restore_record("hold".to_string(), json!({ "id": "a/b", "ttl_secs": 1 }))
            .await
            .unwrap();
        let after_expiry = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs()
            + 100;

        assert_eq!(db.ttl_cleanup_pass(after_expiry).await, 1);
        assert!(
            db.storage
                .get(&keys::encode_data_key("hold", "a/b"))
                .unwrap()
                .is_none()
        );
        drop(tmp);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn create_with_huge_ttl_secs_never_expires() {
        let (tmp_dir, db) = test_db().await;
        let scope = ScopeConfig::default();

        let created = db
            .create(
                "hold".to_string(),
                json!({ "id": "a", "ttl_secs": u64::MAX }),
                None,
                None,
                None,
                &scope,
            )
            .await
            .unwrap();
        assert_eq!(created["_expires_at"].as_u64(), Some(u64::MAX));

        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs();
        assert_eq!(db.ttl_cleanup_pass(now + 1).await, 0);
        drop(tmp_dir);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn ttl_reap_skips_row_renewed_after_scan() {
        let (tmp, db) = test_db().await;
        db.add_unique_constraint("hold".to_string(), vec!["seat_id".to_string()])
            .await
            .unwrap();
        let scope = ScopeConfig::default();

        db.create(
            "hold".to_string(),
            json!({ "id": "a", "seat_id": "S1", "ttl_secs": 1 }),
            None,
            None,
            None,
            &scope,
        )
        .await
        .unwrap();

        let stale_value = db
            .storage
            .get(&keys::encode_data_key("hold", "a"))
            .unwrap()
            .unwrap();
        let stale_entity =
            mqdb_core::entity::Entity::deserialize("hold".into(), "a".into(), &stale_value)
                .unwrap();

        let caller = CallerContext {
            sender: None,
            client_id: None,
            scope_config: &scope,
        };
        db.update(
            "hold".to_string(),
            "a".to_string(),
            json!({ "note": "renewed" }),
            None,
            &caller,
        )
        .await
        .unwrap();

        assert!(
            !db.reap_expired(&stale_value, &stale_entity).await,
            "a row renewed after the scan must not be reaped"
        );

        assert!(
            db.create(
                "hold".to_string(),
                json!({ "id": "b", "seat_id": "S1" }),
                None,
                None,
                None,
                &scope,
            )
            .await
            .is_err(),
            "the renewed hold must still hold the seat"
        );
        drop(tmp);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn update_and_delete_with_expected_version_are_terminal_cas() {
        let (tmp, db) = test_db().await;
        let scope = ScopeConfig::default();
        let caller = CallerContext {
            sender: None,
            client_id: None,
            scope_config: &scope,
        };

        db.create(
            "doc".to_string(),
            json!({ "id": "d", "n": 0 }),
            None,
            None,
            None,
            &scope,
        )
        .await
        .unwrap();

        let stale = db
            .update_with_expected(
                "doc".to_string(),
                "d".to_string(),
                json!({ "n": 1 }),
                None,
                Some(99),
                &caller,
            )
            .await;
        assert!(
            matches!(stale, Err(mqdb_core::error::Error::PreconditionFailed(_))),
            "a wrong expected version must be a terminal precondition failure, got {stale:?}"
        );

        let ok = db
            .update_with_expected(
                "doc".to_string(),
                "d".to_string(),
                json!({ "n": 1 }),
                None,
                Some(1),
                &caller,
            )
            .await
            .expect("matching expected version must succeed");
        assert_eq!(ok["_version"].as_u64(), Some(2));

        let stale2 = db
            .update_with_expected(
                "doc".to_string(),
                "d".to_string(),
                json!({ "n": 2 }),
                None,
                Some(1),
                &caller,
            )
            .await;
        assert!(
            matches!(stale2, Err(mqdb_core::error::Error::PreconditionFailed(_))),
            "the version bumped, so the old expected version is now stale"
        );

        let ownership = OwnershipConfig::default();
        let caller = CallerContext {
            sender: None,
            client_id: None,
            scope_config: &scope,
        };
        let del_stale = db
            .delete_with_expected(
                "doc".to_string(),
                "d".to_string(),
                &caller,
                &ownership,
                Some(1),
            )
            .await;
        assert!(
            matches!(
                del_stale,
                Err(mqdb_core::error::Error::PreconditionFailed(_))
            ),
            "delete with a wrong expected version must be rejected, got {del_stale:?}"
        );
        db.delete_with_expected(
            "doc".to_string(),
            "d".to_string(),
            &caller,
            &ownership,
            Some(2),
        )
        .await
        .expect("delete with the matching version must succeed");
        drop(tmp);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn add_unique_constraint_rejects_existing_duplicates() {
        let (tmp, db) = test_db().await;
        let scope = ScopeConfig::default();

        for id in ["a", "b"] {
            db.create(
                "hold".to_string(),
                json!({ "id": id, "seat_id": "S1" }),
                None,
                None,
                None,
                &scope,
            )
            .await
            .unwrap();
        }

        let res = db
            .add_unique_constraint("hold".to_string(), vec!["seat_id".to_string()])
            .await;
        assert!(
            res.is_err(),
            "adding a unique constraint over existing duplicates must fail"
        );
        drop(tmp);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_updates_to_distinct_fields_all_converge() {
        const WRITERS: usize = 16;
        let (tmp, db) = test_db().await;
        let scope = ScopeConfig::default();
        db.create(
            "counter".to_string(),
            json!({ "id": "c1" }),
            None,
            None,
            None,
            &scope,
        )
        .await
        .unwrap();

        let mut handles = Vec::with_capacity(WRITERS);
        for i in 0..WRITERS {
            let db = Arc::clone(&db);
            handles.push(tokio::spawn(async move {
                let scope = ScopeConfig::default();
                let caller = CallerContext {
                    sender: None,
                    client_id: None,
                    scope_config: &scope,
                };
                let mut patch = serde_json::Map::new();
                patch.insert(format!("f{i}"), json!(i));
                db.update(
                    "counter".to_string(),
                    "c1".to_string(),
                    Value::Object(patch),
                    None,
                    &caller,
                )
                .await
            }));
        }

        for handle in handles {
            let result = handle.await.unwrap();
            assert!(
                result.is_ok(),
                "concurrent update returned error: {:?}",
                result.err()
            );
        }

        let doc = db
            .read("counter".to_string(), "c1".to_string(), vec![], None)
            .await
            .unwrap();
        for i in 0..WRITERS {
            assert_eq!(
                doc.get(format!("f{i}")).and_then(Value::as_u64),
                Some(i as u64),
                "field f{i} was lost across concurrent updates"
            );
        }
        drop(tmp);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_delete_and_update_leave_no_stale_index() {
        const ROUNDS: usize = 200;
        let (tmp, db) = test_db().await;
        let scope = ScopeConfig::default();
        db.add_index("item".to_string(), vec!["tag".to_string()])
            .await
            .unwrap();

        for round in 0..ROUNDS {
            let id = format!("i{round}");
            db.create(
                "item".to_string(),
                json!({ "id": id, "tag": "a" }),
                None,
                None,
                None,
                &scope,
            )
            .await
            .unwrap();

            let updater = {
                let db = Arc::clone(&db);
                let id = id.clone();
                tokio::spawn(async move {
                    let scope = ScopeConfig::default();
                    let caller = CallerContext {
                        sender: None,
                        client_id: None,
                        scope_config: &scope,
                    };
                    let _ = db
                        .update("item".to_string(), id, json!({ "tag": "b" }), None, &caller)
                        .await;
                })
            };
            let deleter = {
                let db = Arc::clone(&db);
                let id = id.clone();
                tokio::spawn(async move {
                    let scope = ScopeConfig::default();
                    let ownership = OwnershipConfig::default();
                    let _ = db
                        .delete("item".to_string(), id, None, None, &scope, &ownership)
                        .await;
                })
            };
            updater.await.unwrap();
            deleter.await.unwrap();

            let prefix = keys::encode_index_prefix("item", "tag", None);
            for (index_key, _) in db.storage.prefix_scan(&prefix).unwrap() {
                let indexed_id = index_key
                    .rsplit(|&b| b == keys::SEPARATOR)
                    .next()
                    .and_then(|seg| std::str::from_utf8(seg).ok())
                    .unwrap();
                let data_key = keys::encode_data_key("item", indexed_id);
                assert!(
                    db.storage.get(&data_key).unwrap().is_some(),
                    "stale index entry for item/{indexed_id} after round {round}"
                );
            }
        }
        drop(tmp);
    }

    #[tokio::test]
    async fn update_with_another_id_keeps_the_key_as_the_stored_id() {
        use mqdb_core::entity::Entity;
        use mqdb_core::{Request, Response};

        let (tmp, db) = test_db().await;
        let created = db
            .execute(Request::Create {
                entity: "rows".to_string(),
                data: json!({ "id": "a", "n": 1 }),
            })
            .await;
        assert!(created.is_ok(), "{created:?}");

        let updated = db
            .execute(Request::Update {
                entity: "rows".to_string(),
                id: "a".to_string(),
                fields: json!({ "id": "zzz", "n": 2 }),
                expected_version: None,
            })
            .await;
        let Response::Ok { data } = updated else {
            panic!("update refused: {updated:?}");
        };
        assert_eq!(data["id"], "a", "{data}");

        let raw = db
            .storage
            .get(&keys::encode_data_key("rows", "a"))
            .unwrap()
            .unwrap();
        let stored = Entity::deserialize("rows".to_string(), "a".to_string(), &raw).unwrap();
        assert_eq!(stored.data, json!({ "id": "a", "n": 2, "_version": 2 }));
        drop(tmp);
    }

    #[tokio::test]
    async fn update_rewrites_a_stale_stored_id_to_the_key() {
        use mqdb_core::entity::Entity;
        use mqdb_core::{Request, Response};

        let (tmp, db) = test_db().await;
        let legacy = Entity::new(
            "rows".to_string(),
            "a".to_string(),
            json!({ "id": "zzz", "n": 1, "_version": 1 }),
        );
        db.storage
            .insert(&legacy.key(), &legacy.serialize().unwrap())
            .unwrap();

        for fields in [json!({ "n": 2 }), json!({ "id": "a", "n": 3 })] {
            let updated = db
                .execute(Request::Update {
                    entity: "rows".to_string(),
                    id: "a".to_string(),
                    fields,
                    expected_version: None,
                })
                .await;
            let Response::Ok { data } = updated else {
                panic!("update refused: {updated:?}");
            };
            assert_eq!(data["id"], "a", "{data}");
        }

        let raw = db
            .storage
            .get(&keys::encode_data_key("rows", "a"))
            .unwrap()
            .unwrap();
        let stored = Entity::deserialize("rows".to_string(), "a".to_string(), &raw).unwrap();
        assert_eq!(stored.data, json!({ "id": "a", "n": 3, "_version": 3 }));
        drop(tmp);
    }

    #[tokio::test]
    async fn update_with_an_id_field_adds_no_id_to_a_record_without_one() {
        use mqdb_core::entity::Entity;
        use mqdb_core::{Request, Response};

        let (tmp, db) = test_db().await;
        let record = Entity::new(
            "rows".to_string(),
            "a".to_string(),
            json!({ "n": 1, "_version": 1 }),
        );
        db.storage
            .insert(&record.key(), &record.serialize().unwrap())
            .unwrap();

        let updated = db
            .execute(Request::Update {
                entity: "rows".to_string(),
                id: "a".to_string(),
                fields: json!({ "id": "zzz", "n": 2 }),
                expected_version: None,
            })
            .await;
        let Response::Ok { data } = updated else {
            panic!("update refused: {updated:?}");
        };
        assert_eq!(data["id"], "a", "{data}");

        let raw = db
            .storage
            .get(&keys::encode_data_key("rows", "a"))
            .unwrap()
            .unwrap();
        let stored = Entity::deserialize("rows".to_string(), "a".to_string(), &raw).unwrap();
        assert_eq!(stored.data, json!({ "n": 2, "_version": 2 }));
        drop(tmp);
    }
}
