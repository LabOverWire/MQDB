// Copyright 2025-2026 LabOverWire. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

use crate::entity::Entity;
use crate::error::{Error, Result};
use crate::index::IndexManager;
use crate::keys;
use crate::storage::{BatchWriter, Storage};
use crate::types::OwnershipConfig;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{HashMap, HashSet};

const COMPOSITE_GUARDS_MARKER: &str = "composite_unique_guards";

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum OnDeleteAction {
    Restrict,
    Cascade,
    SetNull,
}

fn name_part(part: &str) -> String {
    part.replace('%', "%25").replace('_', "%5F")
}

fn unique_name(entity: &str, fields: &[String]) -> String {
    let fields: Vec<String> = fields.iter().map(|f| name_part(f)).collect();
    format!("{}_{}_unique", name_part(entity), fields.join("_"))
}

fn foreign_key_name(source_entity: &str, source_field: &str, target_entity: &str) -> String {
    format!(
        "{}_{}_{}_fk",
        name_part(source_entity),
        name_part(source_field),
        name_part(target_entity)
    )
}

fn not_null_name(entity: &str, field: &str) -> String {
    format!("{}_{}_notnull", name_part(entity), name_part(field))
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UniqueConstraint {
    pub entity: String,
    pub fields: Vec<String>,
    pub name: String,
}

impl UniqueConstraint {
    pub fn new(entity: impl Into<String>, fields: Vec<String>) -> Self {
        let entity = entity.into();
        let name = unique_name(&entity, &fields);
        Self {
            entity,
            fields,
            name,
        }
    }

    /// # Errors
    /// Returns an error if a value cannot be index-encoded.
    pub fn encoded_values(&self, entity: &Entity) -> Result<Option<Vec<Vec<u8>>>> {
        let values = self
            .fields
            .iter()
            .map(|field| {
                entity
                    .get_field(field)
                    .map(keys::encode_value_exact)
                    .transpose()
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(values.into_iter().collect())
    }

    #[must_use]
    pub fn guard_key_for(&self, values: &[Vec<u8>]) -> Vec<u8> {
        match (self.fields.as_slice(), values) {
            ([field], [value]) => keys::encode_unique_guard_key(&self.entity, field, value),
            _ => keys::encode_composite_unique_guard_key(&self.entity, &self.fields, values),
        }
    }

    /// # Errors
    /// Returns an error if a value cannot be index-encoded.
    pub fn guard_key(&self, entity: &Entity) -> Result<Option<Vec<u8>>> {
        Ok(self
            .encoded_values(entity)?
            .map(|values| self.guard_key_for(&values)))
    }

    #[must_use]
    pub fn violation(&self, values: &[Vec<u8>]) -> Error {
        unique_violation(&self.entity, &self.fields, values)
    }
}

fn unique_violation(entity: &str, fields: &[String], values: &[Vec<u8>]) -> Error {
    let shown: Vec<String> = values
        .iter()
        .map(|value| String::from_utf8_lossy(value).to_string())
        .collect();
    Error::UniqueViolation {
        entity: entity.to_string(),
        field: fields.join(", "),
        value: shown.join(", "),
    }
}

struct StagedGuard {
    key: Vec<u8>,
    violation: Error,
}

#[derive(Default)]
pub struct StagedGuards {
    guards: Vec<StagedGuard>,
}

impl StagedGuards {
    fn stage(
        &mut self,
        batch: &mut BatchWriter,
        constraint: &UniqueConstraint,
        values: &[Vec<u8>],
        holder: &str,
    ) {
        let key = constraint.guard_key_for(values);
        batch.expect_absent(key.clone());
        batch.insert(key.clone(), holder.as_bytes().to_vec());
        self.guards.push(StagedGuard {
            key,
            violation: constraint.violation(values),
        });
    }

    #[must_use]
    pub fn conflict(self, err: Error) -> Error {
        let Error::AbsentPreconditionViolated(ref key) = err else {
            return err;
        };
        self.guards
            .into_iter()
            .find(|guard| guard.key == *key)
            .map_or(err, |guard| guard.violation)
    }
}

struct LegacyGuards {
    keys: Vec<Vec<u8>>,
    values_by_id: HashMap<String, Vec<u8>>,
    ambiguous: HashSet<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ForeignKeyConstraint {
    pub source_entity: String,
    pub source_field: String,
    pub target_entity: String,
    pub target_field: String,
    pub on_delete: OnDeleteAction,
    pub name: String,
}

impl ForeignKeyConstraint {
    pub fn new(
        source_entity: impl Into<String>,
        source_field: impl Into<String>,
        target_entity: impl Into<String>,
        target_field: impl Into<String>,
        on_delete: OnDeleteAction,
    ) -> Self {
        let source_entity = source_entity.into();
        let source_field = source_field.into();
        let target_entity = target_entity.into();
        let target_field = target_field.into();
        let name = foreign_key_name(&source_entity, &source_field, &target_entity);
        Self {
            source_entity,
            source_field,
            target_entity,
            target_field,
            on_delete,
            name,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NotNullConstraint {
    pub entity: String,
    pub field: String,
    pub name: String,
}

impl NotNullConstraint {
    pub fn new(entity: impl Into<String>, field: impl Into<String>) -> Self {
        let entity = entity.into();
        let field = field.into();
        let name = not_null_name(&entity, &field);
        Self {
            entity,
            field,
            name,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum Constraint {
    Unique(UniqueConstraint),
    ForeignKey(ForeignKeyConstraint),
    NotNull(NotNullConstraint),
}

impl Constraint {
    #[must_use]
    pub fn name(&self) -> &str {
        match self {
            Constraint::Unique(c) => &c.name,
            Constraint::ForeignKey(c) => &c.name,
            Constraint::NotNull(c) => &c.name,
        }
    }

    #[must_use]
    pub fn with_derived_name(self) -> Self {
        match self {
            Constraint::Unique(c) => Constraint::Unique(UniqueConstraint::new(c.entity, c.fields)),
            Constraint::ForeignKey(c) => Constraint::ForeignKey(ForeignKeyConstraint::new(
                c.source_entity,
                c.source_field,
                c.target_entity,
                c.target_field,
                c.on_delete,
            )),
            Constraint::NotNull(c) => {
                Constraint::NotNull(NotNullConstraint::new(c.entity, c.field))
            }
        }
    }

    #[must_use]
    pub fn entity(&self) -> &str {
        match self {
            Constraint::Unique(c) => &c.entity,
            Constraint::ForeignKey(c) => &c.source_entity,
            Constraint::NotNull(c) => &c.entity,
        }
    }

    #[must_use]
    fn constraint_type(&self) -> &str {
        match self {
            Constraint::Unique(_) => "unique",
            Constraint::ForeignKey(_) => "fk",
            Constraint::NotNull(_) => "notnull",
        }
    }

    #[must_use]
    pub fn to_api_value(&self) -> Value {
        match self {
            Constraint::Unique(c) => json!({
                "name": c.name,
                "type": "unique",
                "fields": c.fields,
            }),
            Constraint::ForeignKey(c) => json!({
                "name": c.name,
                "type": "fk",
                "field": c.source_field,
                "target_entity": c.target_entity,
                "target_field": c.target_field,
                "on_delete": match c.on_delete {
                    OnDeleteAction::Restrict => "restrict",
                    OnDeleteAction::Cascade => "cascade",
                    OnDeleteAction::SetNull => "set_null",
                }
            }),
            Constraint::NotNull(c) => json!({
                "name": c.name,
                "type": "notnull",
                "field": c.field,
            }),
        }
    }
}

pub struct CascadeOperation {
    pub entity: String,
    pub id: String,
}

pub struct SetNullOperation {
    pub entity: String,
    pub id: String,
    pub field: String,
}

pub enum DeleteOperation {
    Cascade(CascadeOperation),
    SetNull(SetNullOperation),
}

pub struct OwnershipContext<'a> {
    pub sender: &'a str,
    pub ownership: &'a OwnershipConfig,
}

struct CrossOwnedRef {
    entity: String,
    id: String,
    field: String,
    owner: String,
}

enum CascadeChild {
    Skip,
    Missing,
    Recurse(Entity),
}

pub struct ConstraintManager {
    constraints: HashMap<String, Vec<Constraint>>,
}

impl ConstraintManager {
    #[must_use]
    pub fn new() -> Self {
        Self {
            constraints: HashMap::new(),
        }
    }

    pub fn add_constraint(&mut self, constraint: Constraint) {
        let entity = constraint.entity().to_string();
        self.constraints.entry(entity).or_default().push(constraint);
    }

    #[must_use]
    pub fn get_constraints(&self, entity: &str) -> &[Constraint] {
        self.constraints.get(entity).map_or(&[], Vec::as_slice)
    }

    /// # Errors
    /// Returns an error if any constraint is violated.
    pub fn validate_create(
        &self,
        entity: &Entity,
        indexed_fields: &[String],
        batch: &mut BatchWriter,
        storage: &Storage,
    ) -> Result<StagedGuards> {
        let mut staged = StagedGuards::default();
        for constraint in self.get_constraints(&entity.name) {
            match constraint {
                Constraint::NotNull(c) => Self::validate_not_null(entity, c)?,
                Constraint::Unique(c) => {
                    Self::validate_unique(entity, c, indexed_fields, storage)?;
                    if let Some(values) = c.encoded_values(entity)? {
                        staged.stage(batch, c, &values, &entity.id);
                    }
                }
                Constraint::ForeignKey(c) => Self::validate_foreign_key(entity, c, storage)?,
            }
        }
        Ok(staged)
    }

    /// # Errors
    /// Returns an error if any constraint is violated.
    pub fn validate_update(
        &self,
        entity: &Entity,
        old_entity: &Entity,
        indexed_fields: &[String],
        batch: &mut BatchWriter,
        storage: &Storage,
    ) -> Result<StagedGuards> {
        let mut staged = StagedGuards::default();
        for constraint in self.get_constraints(&entity.name) {
            match constraint {
                Constraint::NotNull(c) => Self::validate_not_null(entity, c)?,
                Constraint::Unique(c) => {
                    Self::validate_unique(entity, c, indexed_fields, storage)?;
                    Self::stage_unique_guards_update(entity, old_entity, c, batch, &mut staged)?;
                }
                Constraint::ForeignKey(c) => Self::validate_foreign_key(entity, c, storage)?,
            }
        }
        Ok(staged)
    }

    fn stage_unique_guards_update(
        entity: &Entity,
        old_entity: &Entity,
        constraint: &UniqueConstraint,
        batch: &mut BatchWriter,
        staged: &mut StagedGuards,
    ) -> Result<()> {
        let new_values = constraint.encoded_values(entity)?;
        let old_values = constraint.encoded_values(old_entity)?;
        if new_values == old_values {
            return Ok(());
        }
        if let Some(values) = new_values {
            staged.stage(batch, constraint, &values, &entity.id);
        }
        if let Some(values) = old_values {
            batch.remove(constraint.guard_key_for(&values));
        }
        Ok(())
    }

    fn unique_constraints<'a>(
        &'a self,
        entity: &str,
    ) -> impl Iterator<Item = &'a UniqueConstraint> + use<'a> {
        self.get_constraints(entity)
            .iter()
            .filter_map(|constraint| match constraint {
                Constraint::Unique(c) => Some(c),
                _ => None,
            })
    }

    /// # Errors
    /// Returns an error if a value fails index encoding.
    pub fn release_unique_guards(&self, entity: &Entity, batch: &mut BatchWriter) -> Result<()> {
        for constraint in self.unique_constraints(&entity.name) {
            if let Some(guard) = constraint.guard_key(entity)? {
                batch.remove(guard);
            }
        }
        Ok(())
    }

    /// # Errors
    /// Returns an error if a value fails index encoding.
    pub fn release_unique_guards_on_field(
        &self,
        entity: &Entity,
        field: &str,
        batch: &mut BatchWriter,
    ) -> Result<()> {
        for constraint in self.unique_constraints(&entity.name) {
            if constraint.fields.iter().any(|f| f == field)
                && let Some(guard) = constraint.guard_key(entity)?
            {
                batch.remove(guard);
            }
        }
        Ok(())
    }

    /// # Errors
    /// Returns an error if reading or writing storage fails.
    pub fn migrate_composite_unique_guards(&self, storage: &Storage) -> Result<()> {
        let marker = keys::encode_meta_key(COMPOSITE_GUARDS_MARKER);
        if storage.get(&marker)?.is_some() {
            return Ok(());
        }
        let mut batch = storage.batch();
        for entity in self.constraints.keys() {
            self.migrate_entity_guards(storage, entity, &mut batch)?;
        }
        batch.insert(marker, b"1".to_vec());
        batch.commit()
    }

    fn migrate_entity_guards(
        &self,
        storage: &Storage,
        entity: &str,
        batch: &mut BatchWriter,
    ) -> Result<()> {
        let constrained: HashSet<&str> = self
            .unique_constraints(entity)
            .flat_map(|c| c.fields.iter().map(String::as_str))
            .collect();
        let single: HashSet<&str> = self
            .unique_constraints(entity)
            .filter_map(|c| match c.fields.as_slice() {
                [field] => Some(field.as_str()),
                _ => None,
            })
            .collect();
        let single_prefixes = Self::guard_prefixes(entity, single.iter());
        for constraint in self
            .unique_constraints(entity)
            .filter(|c| c.fields.len() > 1)
        {
            let legacy = constraint
                .fields
                .iter()
                .map(|field| Self::legacy_guards(storage, entity, field, &constrained))
                .collect::<Result<Vec<_>>>()?;
            Self::stage_tuple_guards(constraint, &legacy, batch);
            for (field, guards) in constraint.fields.iter().zip(&legacy) {
                if single.contains(field.as_str()) {
                    continue;
                }
                for key in &guards.keys {
                    if !single_prefixes.iter().any(|prefix| key.starts_with(prefix)) {
                        batch.remove(key.clone());
                    }
                }
            }
        }
        Ok(())
    }

    fn legacy_guards(
        storage: &Storage,
        entity: &str,
        field: &str,
        constrained: &HashSet<&str>,
    ) -> Result<LegacyGuards> {
        let prefix = keys::encode_unique_guard_key(entity, field, &[]);
        let others = Self::guard_prefixes(entity, constrained.iter().filter(|f| **f != field));
        let mut guards = LegacyGuards {
            keys: Vec::new(),
            values_by_id: HashMap::new(),
            ambiguous: HashSet::new(),
        };
        for (key, holder) in storage.prefix_scan(&prefix)? {
            if let (Some(value), Ok(id)) = (key.get(prefix.len()..), String::from_utf8(holder)) {
                let shared = others.iter().any(|other| key.starts_with(other));
                if shared || guards.values_by_id.contains_key(&id) {
                    guards.ambiguous.insert(id.clone());
                }
                guards.values_by_id.insert(id, value.to_vec());
            }
            guards.keys.push(key);
        }
        Ok(guards)
    }

    fn guard_prefixes<'f>(entity: &str, fields: impl Iterator<Item = &'f &'f str>) -> Vec<Vec<u8>> {
        fields
            .map(|field| keys::encode_unique_guard_key(entity, field, &[]))
            .collect()
    }

    fn stage_tuple_guards(
        constraint: &UniqueConstraint,
        legacy: &[LegacyGuards],
        batch: &mut BatchWriter,
    ) {
        let Some(first) = legacy.first() else {
            return;
        };
        for id in first.values_by_id.keys() {
            if legacy.iter().any(|guards| guards.ambiguous.contains(id)) {
                continue;
            }
            let values: Option<Vec<Vec<u8>>> = legacy
                .iter()
                .map(|guards| guards.values_by_id.get(id).cloned())
                .collect();
            if let Some(values) = values {
                batch.insert(constraint.guard_key_for(&values), id.as_bytes().to_vec());
            }
        }
    }

    /// # Errors
    /// Returns an error if a foreign key constraint prevents deletion.
    pub fn validate_delete(
        &self,
        entity: &Entity,
        storage: &Storage,
        ownership_ctx: Option<&OwnershipContext<'_>>,
        schema_registry: &crate::schema::SchemaRegistry,
    ) -> Result<Vec<DeleteOperation>> {
        use std::collections::HashSet;
        let mut all_operations = Vec::new();
        let mut visited = HashSet::new();
        let mut cross_owned = Vec::new();
        self.collect_delete_operations(
            entity,
            storage,
            &mut all_operations,
            &mut visited,
            &mut cross_owned,
            ownership_ctx,
        )?;

        self.classify_cross_owned_danglers(
            entity,
            &cross_owned,
            &mut all_operations,
            ownership_ctx,
        )?;

        all_operations.retain(|operation| match operation {
            DeleteOperation::SetNull(op) => !visited.contains(&format!("{}/{}", op.entity, op.id)),
            DeleteOperation::Cascade(_) => true,
        });

        for operation in &all_operations {
            if let DeleteOperation::SetNull(op) = operation
                && Self::set_null_violates_schema(schema_registry, &op.entity, &op.field)
            {
                return Err(Error::SchemaViolation {
                    entity: op.entity.clone(),
                    field: op.field.clone(),
                    reason: format!(
                        "on_delete=set_null would write null into typed field '{}'; delete blocked",
                        op.field
                    ),
                });
            }
        }

        Ok(all_operations)
    }

    fn set_null_violates_schema(
        schema_registry: &crate::schema::SchemaRegistry,
        entity: &str,
        field: &str,
    ) -> bool {
        schema_registry
            .get_schema(entity)
            .and_then(|schema| schema.fields.get(field))
            .is_some_and(|field_def| field_def.field_type != crate::schema::FieldType::Null)
    }

    fn collect_delete_operations(
        &self,
        entity: &Entity,
        storage: &Storage,
        all_operations: &mut Vec<DeleteOperation>,
        visited: &mut std::collections::HashSet<String>,
        cross_owned: &mut Vec<CrossOwnedRef>,
        ownership_ctx: Option<&OwnershipContext<'_>>,
    ) -> Result<()> {
        let entity_key = format!("{}/{}", entity.name, entity.id);
        if visited.contains(&entity_key) {
            return Ok(());
        }
        visited.insert(entity_key);

        let all_constraints: Vec<&Constraint> = self.constraints.values().flatten().collect();

        for constraint in all_constraints {
            if let Constraint::ForeignKey(fk) = constraint
                && fk.target_entity == entity.name
            {
                match fk.on_delete {
                    OnDeleteAction::Restrict => {
                        let referencing = Self::find_referencing_entities(
                            storage,
                            &fk.source_entity,
                            &fk.source_field,
                            &entity.id,
                        )?;
                        if !referencing.is_empty() {
                            return Err(Error::ForeignKeyRestrict {
                                entity: entity.name.clone(),
                                id: entity.id.clone(),
                                referencing_entity: fk.source_entity.clone(),
                            });
                        }
                    }
                    OnDeleteAction::Cascade => {
                        let referencing = Self::find_referencing_entities(
                            storage,
                            &fk.source_entity,
                            &fk.source_field,
                            &entity.id,
                        )?;
                        for id in referencing {
                            match Self::classify_cascade_child(
                                storage,
                                &fk.source_entity,
                                &fk.source_field,
                                &id,
                                ownership_ctx,
                                cross_owned,
                            )? {
                                CascadeChild::Skip => continue,
                                CascadeChild::Missing => {}
                                CascadeChild::Recurse(child_entity) => {
                                    self.collect_delete_operations(
                                        &child_entity,
                                        storage,
                                        all_operations,
                                        visited,
                                        cross_owned,
                                        ownership_ctx,
                                    )?;
                                }
                            }
                            all_operations.push(DeleteOperation::Cascade(CascadeOperation {
                                entity: fk.source_entity.clone(),
                                id,
                            }));
                        }
                    }
                    OnDeleteAction::SetNull => {
                        let referencing = Self::find_referencing_entities(
                            storage,
                            &fk.source_entity,
                            &fk.source_field,
                            &entity.id,
                        )?;
                        for id in referencing {
                            all_operations.push(DeleteOperation::SetNull(SetNullOperation {
                                entity: fk.source_entity.clone(),
                                id,
                                field: fk.source_field.clone(),
                            }));
                        }
                    }
                }
            }
        }

        Ok(())
    }

    fn classify_cascade_child(
        storage: &Storage,
        source_entity: &str,
        source_field: &str,
        ref_id: &str,
        ownership_ctx: Option<&OwnershipContext<'_>>,
        cross_owned: &mut Vec<CrossOwnedRef>,
    ) -> Result<CascadeChild> {
        let key = keys::encode_data_key(source_entity, ref_id);
        let Some(data) = storage.get(&key)? else {
            return Ok(CascadeChild::Missing);
        };
        let entity = Entity::deserialize(source_entity.to_string(), ref_id.to_string(), &data)?;

        let Some(ctx) = ownership_ctx else {
            return Ok(CascadeChild::Recurse(entity));
        };
        if ctx.ownership.is_admin(ctx.sender) {
            return Ok(CascadeChild::Recurse(entity));
        }
        let Some(owner_field) = ctx.ownership.owner_field(source_entity) else {
            return Ok(CascadeChild::Recurse(entity));
        };

        let owner = entity
            .data
            .get(owner_field)
            .and_then(|v| v.as_str())
            .unwrap_or("");

        if owner == ctx.sender {
            return Ok(CascadeChild::Recurse(entity));
        }

        cross_owned.push(CrossOwnedRef {
            entity: source_entity.to_string(),
            id: ref_id.to_string(),
            field: source_field.to_string(),
            owner: owner.to_string(),
        });
        Ok(CascadeChild::Skip)
    }

    fn classify_cross_owned_danglers(
        &self,
        root_entity: &Entity,
        cross_owned: &[CrossOwnedRef],
        all_operations: &mut Vec<DeleteOperation>,
        ownership_ctx: Option<&OwnershipContext<'_>>,
    ) -> Result<()> {
        if ownership_ctx.is_none() || cross_owned.is_empty() {
            return Ok(());
        }

        for co in cross_owned {
            if self.has_not_null_constraint(&co.entity, &co.field) {
                return Err(Error::CascadeBlocked(Box::new(
                    crate::error::CascadeBlockedInfo {
                        entity: root_entity.name.clone(),
                        id: root_entity.id.clone(),
                        blocked_entity: co.entity.clone(),
                        blocked_id: co.id.clone(),
                        blocked_field: co.field.clone(),
                        blocked_owner: co.owner.clone(),
                    },
                )));
            }

            all_operations.push(DeleteOperation::SetNull(SetNullOperation {
                entity: co.entity.clone(),
                id: co.id.clone(),
                field: co.field.clone(),
            }));
        }

        Ok(())
    }

    fn has_not_null_constraint(&self, entity: &str, field: &str) -> bool {
        let Some(constraints) = self.constraints.get(entity) else {
            return false;
        };
        constraints
            .iter()
            .any(|c| matches!(c, Constraint::NotNull(nn) if nn.field == field))
    }

    fn validate_not_null(entity: &Entity, constraint: &NotNullConstraint) -> Result<()> {
        match entity.get_field(&constraint.field) {
            Some(value) if !value.is_null() => Ok(()),
            _ => Err(Error::NotNullViolation {
                entity: entity.name.clone(),
                field: constraint.field.clone(),
            }),
        }
    }

    fn validate_unique(
        entity: &Entity,
        constraint: &UniqueConstraint,
        indexed_fields: &[String],
        storage: &Storage,
    ) -> Result<()> {
        let Some(values) = constraint.encoded_values(entity)? else {
            return Ok(());
        };
        let mut holders: Option<Vec<String>> = None;
        for field in &constraint.fields {
            let Some(value) = entity.get_field(field) else {
                return Ok(());
            };
            let ids = IndexManager::ids_with_exact_value(
                storage,
                &entity.name,
                field,
                value,
                indexed_fields,
            )?;
            let matching: Vec<String> = match holders {
                None => ids,
                Some(previous) => previous.into_iter().filter(|id| ids.contains(id)).collect(),
            };
            holders = Some(matching);
        }
        if holders
            .unwrap_or_default()
            .iter()
            .any(|holder| holder != &entity.id)
        {
            return Err(constraint.violation(&values));
        }
        Ok(())
    }

    fn validate_foreign_key(
        entity: &Entity,
        constraint: &ForeignKeyConstraint,
        storage: &Storage,
    ) -> Result<()> {
        if let Some(fk_value) = entity.get_field(&constraint.source_field)
            && !fk_value.is_null()
        {
            let target_id = fk_value.as_str().ok_or(Error::InvalidForeignKey)?;

            let target_key = keys::encode_data_key(&constraint.target_entity, target_id);

            if storage.get(&target_key)?.is_none() {
                return Err(Error::ForeignKeyViolation {
                    entity: entity.name.clone(),
                    field: constraint.source_field.clone(),
                    target_entity: constraint.target_entity.clone(),
                    target_id: target_id.to_string(),
                });
            }
        }

        Ok(())
    }

    fn find_referencing_entities(
        storage: &Storage,
        source_entity: &str,
        source_field: &str,
        target_id: &str,
    ) -> Result<Vec<String>> {
        use crate::entity::Entity;

        let prefix = keys::encode_data_key(source_entity, "");
        let items = storage.prefix_scan(&prefix)?;

        let mut referencing_ids = Vec::new();

        for (key, value) in items {
            if let Ok((_, id)) = keys::decode_data_key(&key)
                && let Ok(entity) =
                    Entity::deserialize(source_entity.to_string(), id.clone(), &value)
                && let Some(fk_value) = entity.get_field(source_field)
                && let Some(fk_str) = fk_value.as_str()
                && fk_str == target_id
            {
                referencing_ids.push(id);
            }
        }

        Ok(referencing_ids)
    }

    /// # Errors
    /// Returns an error if serialization fails.
    pub fn persist_constraint(
        &self,
        batch: &mut BatchWriter,
        constraint: &Constraint,
    ) -> Result<()> {
        let key = keys::encode_constraint_key(
            constraint.constraint_type(),
            constraint.entity(),
            constraint.name(),
        );
        let value = serde_json::to_vec(constraint)?;
        batch.insert(key, value);
        Ok(())
    }

    /// # Errors
    /// Returns an error if reading, deserializing or renaming constraints fails.
    pub fn load_constraints(&mut self, storage: &Storage) -> Result<()> {
        let prefix = b"meta/constraint/";
        let mut legacy = Vec::new();
        for (key, value) in storage.prefix_scan(prefix)? {
            let stored: Constraint = serde_json::from_slice(&value)?;
            let constraint = stored.clone().with_derived_name();
            if constraint.name() == stored.name() {
                self.add_constraint(constraint);
            } else {
                legacy.push((key, constraint));
            }
        }

        let (legacy_keys, renamed): (Vec<_>, Vec<_>) = legacy.into_iter().unzip();
        let mut renames = storage.batch();
        for key in legacy_keys {
            renames.remove(key);
        }
        for constraint in renamed {
            let already_loaded = self
                .get_constraints(constraint.entity())
                .iter()
                .any(|loaded| loaded.name() == constraint.name());
            if !already_loaded {
                self.persist_constraint(&mut renames, &constraint)?;
                self.add_constraint(constraint);
            }
        }
        renames.commit()
    }

    #[must_use]
    pub fn entity_names(&self) -> Vec<String> {
        self.constraints.keys().cloned().collect()
    }

    #[must_use]
    pub fn all_constraints(&self) -> &HashMap<String, Vec<Constraint>> {
        &self.constraints
    }

    pub fn remove_constraint(&mut self, batch: &mut BatchWriter, entity: &str, name: &str) {
        if let Some(constraints) = self.constraints.get_mut(entity)
            && let Some(pos) = constraints.iter().position(|c| c.name() == name)
        {
            let constraint = constraints.remove(pos);
            let key = keys::encode_constraint_key(
                constraint.constraint_type(),
                constraint.entity(),
                constraint.name(),
            );
            batch.remove(key);
        }
    }
}

impl Default for ConstraintManager {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn unique_items(records: &[(&str, &str)]) -> Storage {
        let storage = Storage::memory();
        let mut indexes = IndexManager::new();
        indexes.add_index(crate::index::IndexDefinition::new(
            "items".into(),
            vec!["code".into()],
        ));
        for (id, code) in records {
            let entity = Entity::new("items".into(), (*id).into(), json!({ "code": code }));
            let mut batch = storage.batch();
            batch.insert(entity.key(), entity.serialize().unwrap());
            indexes.update_indexes(&mut batch, &entity, None);
            batch.commit().unwrap();
        }
        storage
    }

    fn check_unique(storage: &Storage, id: &str, code: &str) -> Result<()> {
        let constraint = UniqueConstraint::new("items", vec!["code".to_string()]);
        let entity = Entity::new("items".into(), id.into(), json!({ "code": code }));
        ConstraintManager::validate_unique(&entity, &constraint, &["code".to_string()], storage)
    }

    #[test]
    fn unique_check_ignores_a_key_of_a_field_nested_under_the_unique_field() {
        let storage = Storage::memory();
        let fields = vec!["f".to_string(), "f/x".to_string()];
        let mut indexes = IndexManager::new();
        indexes.add_index(crate::index::IndexDefinition::new(
            "items".into(),
            fields.clone(),
        ));
        let holder = Entity::new(
            "items".into(),
            "b".into(),
            json!({ "f/x": "v", "f": "other" }),
        );
        let mut batch = storage.batch();
        batch.insert(holder.key(), holder.serialize().unwrap());
        indexes.update_indexes(&mut batch, &holder, None);
        batch.commit().unwrap();
        let mut manager = ConstraintManager::new();
        manager.add_constraint(Constraint::Unique(UniqueConstraint::new(
            "items",
            vec!["f".to_string()],
        )));

        let taken = Entity::new("items".into(), "c".into(), json!({ "f": "other" }));
        let free = Entity::new("items".into(), "c".into(), json!({ "f": "x/v" }));

        assert!(matches!(
            manager.validate_create(&taken, &fields, &mut storage.batch(), &storage),
            Err(Error::UniqueViolation { .. })
        ));
        assert!(
            manager
                .validate_create(&free, &fields, &mut storage.batch(), &storage)
                .is_ok()
        );
    }

    #[test]
    fn unique_check_sees_a_holder_whose_id_has_a_slash() {
        let storage = unique_items(&[("a/b", "v"), ("b", "w")]);
        assert!(matches!(
            check_unique(&storage, "b", "v"),
            Err(Error::UniqueViolation { .. })
        ));
        assert!(check_unique(&storage, "a/b", "v").is_ok());
    }

    #[test]
    fn unique_check_ignores_values_that_only_share_a_prefix() {
        let storage = unique_items(&[("a", "ab")]);
        assert!(check_unique(&storage, "b", "a").is_ok());
    }

    #[test]
    fn unique_check_ignores_a_holder_of_a_longer_value_with_a_slash() {
        let storage = unique_items(&[("z", "x/y")]);
        assert!(check_unique(&storage, "q", "x").is_ok());
        assert!(matches!(
            check_unique(&storage, "q", "x/y"),
            Err(Error::UniqueViolation { .. })
        ));
    }

    #[test]
    fn test_constraint_creation() {
        let unique = UniqueConstraint::new("users", vec!["email".to_string()]);
        assert_eq!(unique.entity, "users");
        assert_eq!(unique.fields, vec!["email"]);
        assert_eq!(unique.name, "users_email_unique");

        let fk =
            ForeignKeyConstraint::new("posts", "author_id", "users", "id", OnDeleteAction::Cascade);
        assert_eq!(fk.source_entity, "posts");
        assert_eq!(fk.source_field, "author_id");
        assert_eq!(fk.target_entity, "users");
        assert_eq!(fk.on_delete, OnDeleteAction::Cascade);

        let not_null = NotNullConstraint::new("users", "email");
        assert_eq!(not_null.entity, "users");
        assert_eq!(not_null.field, "email");
    }

    #[test]
    fn distinct_constraints_get_distinct_names() {
        let single = UniqueConstraint::new("items", vec!["a_b".into()]);
        let pair = UniqueConstraint::new("items", vec!["a".into(), "b".into()]);
        assert_ne!(single.name, pair.name);

        let fk_one = ForeignKeyConstraint::new("items", "x_y", "z", "id", OnDeleteAction::Restrict);
        let fk_two = ForeignKeyConstraint::new("items", "x", "y_z", "id", OnDeleteAction::Restrict);
        assert_ne!(fk_one.name, fk_two.name);

        let not_null_one = NotNullConstraint::new("a_b", "c");
        let not_null_two = NotNullConstraint::new("a", "b_c");
        assert_ne!(not_null_one.name, not_null_two.name);
    }

    #[test]
    fn test_constraint_manager() {
        let mut manager = ConstraintManager::new();

        let constraint =
            Constraint::Unique(UniqueConstraint::new("users", vec!["email".to_string()]));
        manager.add_constraint(constraint);

        let constraints = manager.get_constraints("users");
        assert_eq!(constraints.len(), 1);
    }
}
