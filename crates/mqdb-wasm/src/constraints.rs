// Copyright 2025-2026 LabOverWire. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

use super::{
    ChangeEvent, ForeignKeyEntry, JsValue, OnDeleteAction, Relationship, WasmDatabase, wasm_bindgen,
};
use crate::query::index_candidates;
use crate::types::WasmBatch;
use mqdb_core::keys::{
    WASM_INDEX_PREFIX, encode_constraint_key, encode_index_definition_key, encode_value_exact,
};
use mqdb_core::query::index_field_prefix;

pub(crate) const CONSTRAINT_PREFIX: &str = "meta/constraint/";

fn key_segment(text: &str) -> String {
    text.replace('%', "%25").replace('/', "%2F")
}

fn name_part(text: &str) -> String {
    if text.is_empty() {
        "%".to_string()
    } else {
        key_segment(text).replace('_', "%5F")
    }
}

fn joined_name(parts: &[&str]) -> String {
    parts
        .iter()
        .map(|part| name_part(part))
        .collect::<Vec<_>>()
        .join("_")
}

fn parse_on_delete(on_delete: &str) -> OnDeleteAction {
    match on_delete {
        "cascade" => OnDeleteAction::Cascade,
        "set_null" => OnDeleteAction::SetNull,
        _ => OnDeleteAction::Restrict,
    }
}

fn on_delete_name(on_delete: &OnDeleteAction) -> &'static str {
    match on_delete {
        OnDeleteAction::Restrict => "restrict",
        OnDeleteAction::Cascade => "cascade",
        OnDeleteAction::SetNull => "set_null",
    }
}

fn text_field<'v>(data: &'v serde_json::Value, name: &str) -> Option<&'v str> {
    data.get(name).and_then(serde_json::Value::as_str)
}

pub(crate) enum KeyPlacement {
    Movable,
    Pinned,
}

fn legacy_entity<'k>(entity_and_name: &'k str, legacy_name: &str) -> Option<&'k str> {
    entity_and_name
        .strip_suffix(legacy_name)
        .and_then(|rest| rest.strip_suffix('/'))
}

pub(crate) enum StoredConstraint {
    Unique { entity: String, fields: Vec<String> },
    NotNull { entity: String, field: String },
    ForeignKey(ForeignKeyEntry),
}

impl StoredConstraint {
    pub(crate) fn key(&self) -> Vec<u8> {
        match self {
            Self::Unique { entity, fields } => {
                let parts: Vec<&str> = fields.iter().map(String::as_str).collect();
                encode_constraint_key("unique", &key_segment(entity), &joined_name(&parts))
            }
            Self::NotNull { entity, field } => {
                encode_constraint_key("not_null", &key_segment(entity), field)
            }
            Self::ForeignKey(fk) => encode_constraint_key(
                "foreign_key",
                &key_segment(&fk.source_entity),
                &joined_name(&[
                    &fk.source_field,
                    &fk.target_entity,
                    &fk.target_field,
                    on_delete_name(&fk.on_delete),
                ]),
            ),
        }
    }

    pub(crate) fn to_bytes(&self) -> Result<Vec<u8>, JsValue> {
        let value = match self {
            Self::Unique { entity, fields } => {
                serde_json::json!({"entity": entity, "fields": fields})
            }
            Self::NotNull { entity, field } => {
                serde_json::json!({"entity": entity, "field": field})
            }
            Self::ForeignKey(fk) => serde_json::json!({
                "source_entity": fk.source_entity,
                "source_field": fk.source_field,
                "target_entity": fk.target_entity,
                "target_field": fk.target_field,
                "on_delete": on_delete_name(&fk.on_delete)
            }),
        };
        serde_json::to_vec(&value)
            .map_err(|error| JsValue::from_str(&format!("serialization error: {error}")))
    }

    pub(crate) fn from_stored(
        key: &[u8],
        value: &[u8],
    ) -> Result<Option<(Self, KeyPlacement)>, JsValue> {
        let key_str = std::str::from_utf8(key)
            .map_err(|error| JsValue::from_str(&format!("invalid key: {error}")))?;
        let rest = key_str
            .strip_prefix(CONSTRAINT_PREFIX)
            .ok_or_else(|| JsValue::from_str("invalid constraint key"))?;
        let parts: Vec<&str> = rest.splitn(3, '/').collect();
        let [constraint_type, key_entity, key_name] = parts[..] else {
            return Ok(None);
        };
        if !matches!(constraint_type, "unique" | "not_null" | "foreign_key") {
            return Ok(None);
        }
        let data: serde_json::Value = serde_json::from_slice(value)
            .map_err(|error| JsValue::from_str(&format!("invalid constraint: {error}")))?;
        let entity_and_name = rest.split_once('/').map_or("", |(_, tail)| tail);
        let placed = |legacy_name: &str| match text_field(&data, "entity") {
            Some(entity) => (entity.to_string(), KeyPlacement::Movable),
            None => match legacy_entity(entity_and_name, legacy_name) {
                Some(entity) => (entity.to_string(), KeyPlacement::Movable),
                None => (key_entity.to_string(), KeyPlacement::Pinned),
            },
        };

        Ok(match constraint_type {
            "unique" => data
                .get("fields")
                .and_then(serde_json::Value::as_array)
                .map(|fields| {
                    let fields: Vec<String> = fields
                        .iter()
                        .filter_map(|field| field.as_str().map(String::from))
                        .collect();
                    let (entity, placement) = placed(&fields.join("_"));
                    (Self::Unique { entity, fields }, placement)
                }),
            "not_null" => text_field(&data, "field").map(|field| {
                let (entity, placement) = placed(field);
                (
                    Self::NotNull {
                        entity,
                        field: field.to_string(),
                    },
                    placement,
                )
            }),
            _ => Some((
                Self::ForeignKey(ForeignKeyEntry {
                    source_entity: text_field(&data, "source_entity")
                        .unwrap_or(key_entity)
                        .to_string(),
                    source_field: text_field(&data, "source_field")
                        .unwrap_or(key_name)
                        .to_string(),
                    target_entity: text_field(&data, "target_entity").unwrap_or("").to_string(),
                    target_field: text_field(&data, "target_field")
                        .unwrap_or("id")
                        .to_string(),
                    on_delete: parse_on_delete(text_field(&data, "on_delete").unwrap_or("")),
                }),
                KeyPlacement::Movable,
            )),
        })
    }

    pub(crate) fn apply(self, inner: &mut crate::types::DatabaseInner) {
        match self {
            Self::Unique { entity, fields } => inner
                .unique_constraints
                .entry(entity)
                .or_default()
                .push(fields),
            Self::NotNull { entity, field } => inner
                .not_null_constraints
                .entry(entity)
                .or_default()
                .push(field),
            Self::ForeignKey(fk) => inner.foreign_keys.push(fk),
        }
    }
}

fn reject_incompatible_set_null(
    inner: &crate::types::DatabaseInner,
    source_entity: &str,
    source_field: &str,
) -> Result<(), JsValue> {
    if inner
        .schemas
        .get(source_entity)
        .is_some_and(|schema| schema.fields.contains_key(source_field))
    {
        return Err(JsValue::from_str(&format!(
            "on_delete=set_null requires a nullable field; '{source_field}' is declared in the '{source_entity}' schema"
        )));
    }
    if inner
        .not_null_constraints
        .get(source_entity)
        .is_some_and(|fields| fields.iter().any(|f| f == source_field))
    {
        return Err(JsValue::from_str(&format!(
            "cannot set on_delete=set_null on {source_entity}.{source_field}: a not-null constraint exists on the field"
        )));
    }
    Ok(())
}

#[wasm_bindgen(js_class = "Database")]
impl WasmDatabase {
    /// Adds a unique constraint on the specified fields.
    ///
    /// # Errors
    /// This function does not currently return errors but the signature allows for future validation.
    #[wasm_bindgen(js_name = "addUniqueConstraint")]
    pub fn add_unique_constraint(
        &self,
        entity: String,
        fields: Vec<String>,
    ) -> Result<(), JsValue> {
        let mut inner = self.borrow_inner_mut()?;

        inner
            .indexes
            .entry(entity.clone())
            .or_default()
            .push(fields.clone());

        inner
            .unique_constraints
            .entry(entity)
            .or_default()
            .push(fields);

        Ok(())
    }

    /// Adds a NOT NULL constraint on the specified field.
    ///
    /// # Errors
    /// This function does not currently return errors but the signature allows for future validation.
    #[wasm_bindgen(js_name = "addNotNull")]
    pub fn add_not_null(&self, entity: String, field: String) -> Result<(), JsValue> {
        let mut inner = self.borrow_inner_mut()?;
        if inner.foreign_keys.iter().any(|fk| {
            fk.source_entity == entity
                && fk.source_field == field
                && fk.on_delete == OnDeleteAction::SetNull
        }) {
            return Err(JsValue::from_str(&format!(
                "cannot add not-null constraint on {entity}.{field}: a set-null foreign key exists on the field"
            )));
        }
        inner
            .not_null_constraints
            .entry(entity)
            .or_default()
            .push(field);
        Ok(())
    }

    /// Adds a foreign key constraint.
    ///
    /// # Errors
    /// This function does not currently return errors but the signature allows for future validation.
    #[wasm_bindgen(js_name = "addForeignKey")]
    pub fn add_foreign_key(
        &self,
        source_entity: String,
        source_field: String,
        target_entity: String,
        target_field: String,
        on_delete: &str,
    ) -> Result<(), JsValue> {
        let on_delete = parse_on_delete(on_delete);

        let mut inner = self.borrow_inner_mut()?;
        if on_delete == OnDeleteAction::SetNull {
            reject_incompatible_set_null(&inner, &source_entity, &source_field)?;
        }
        inner.foreign_keys.push(ForeignKeyEntry {
            source_entity,
            source_field,
            target_entity,
            target_field,
            on_delete,
        });
        Ok(())
    }

    /// Adds a unique constraint and persists to storage.
    ///
    /// # Errors
    /// Returns an error if storage fails.
    #[wasm_bindgen(js_name = "addUniqueConstraintAsync")]
    pub async fn add_unique_constraint_async(
        &self,
        entity: String,
        fields: Vec<String>,
    ) -> Result<(), JsValue> {
        {
            let mut inner = self.borrow_inner_mut()?;
            inner
                .indexes
                .entry(entity.clone())
                .or_default()
                .push(fields.clone());
            inner
                .unique_constraints
                .entry(entity.clone())
                .or_default()
                .push(fields.clone());
        }

        if !self.storage.is_memory() {
            self.persist_constraint(&StoredConstraint::Unique {
                entity: entity.clone(),
                fields,
            })
            .await?;
            self.persist_index_definitions(&entity).await?;
        }

        Ok(())
    }

    /// Adds a NOT NULL constraint and persists to storage.
    ///
    /// # Errors
    /// Returns an error if storage fails.
    #[wasm_bindgen(js_name = "addNotNullAsync")]
    pub async fn add_not_null_async(&self, entity: String, field: String) -> Result<(), JsValue> {
        {
            let mut inner = self.borrow_inner_mut()?;
            if inner.foreign_keys.iter().any(|fk| {
                fk.source_entity == entity
                    && fk.source_field == field
                    && fk.on_delete == OnDeleteAction::SetNull
            }) {
                return Err(JsValue::from_str(&format!(
                    "cannot add not-null constraint on {entity}.{field}: a set-null foreign key exists on the field"
                )));
            }
            inner
                .not_null_constraints
                .entry(entity.clone())
                .or_default()
                .push(field.clone());
        }

        if !self.storage.is_memory() {
            self.persist_constraint(&StoredConstraint::NotNull { entity, field })
                .await?;
        }

        Ok(())
    }

    /// Adds a foreign key constraint and persists to storage.
    ///
    /// # Errors
    /// Returns an error if storage fails.
    #[wasm_bindgen(js_name = "addForeignKeyAsync")]
    pub async fn add_foreign_key_async(
        &self,
        source_entity: String,
        source_field: String,
        target_entity: String,
        target_field: String,
        on_delete: &str,
    ) -> Result<(), JsValue> {
        let fk = ForeignKeyEntry {
            source_entity,
            source_field,
            target_entity,
            target_field,
            on_delete: parse_on_delete(on_delete),
        };

        {
            let mut inner = self.borrow_inner_mut()?;
            if fk.on_delete == OnDeleteAction::SetNull {
                reject_incompatible_set_null(&inner, &fk.source_entity, &fk.source_field)?;
            }
            inner.foreign_keys.push(fk.clone());
        }

        if !self.storage.is_memory() {
            self.persist_constraint(&StoredConstraint::ForeignKey(fk))
                .await?;
        }

        Ok(())
    }

    /// Adds an index on the specified fields and backfills from existing records (async).
    ///
    /// # Errors
    /// Returns an error if the storage operation fails during backfill.
    #[wasm_bindgen(js_name = "addIndexAsync")]
    pub async fn add_index_async(
        &self,
        entity: String,
        fields: Vec<String>,
    ) -> Result<(), JsValue> {
        {
            let mut inner = self.borrow_inner_mut()?;
            inner
                .indexes
                .entry(entity.clone())
                .or_default()
                .push(fields.clone());
        }

        if !self.storage.is_memory() {
            self.persist_index_definitions(&entity).await?;
        }

        let prefix = format!("data/{entity}/");
        let items = self.storage.prefix_scan(prefix.as_bytes()).await?;
        for (key, value) in items {
            let id = Self::extract_id_from_data_key(&key);
            let Some(id) = id else { continue };
            let parsed: serde_json::Value = serde_json::from_slice(&value)
                .map_err(|e| JsValue::from_str(&format!("deserialization error: {e}")))?;
            if let Some(index_key) = Self::build_index_key(&entity, &id, &fields, &parsed)? {
                self.storage.insert(&index_key, &[]).await?;
            }
        }
        Ok(())
    }

    /// Adds a relationship definition and persists to storage.
    ///
    /// # Errors
    /// Returns an error if storage fails.
    #[wasm_bindgen(js_name = "addRelationshipAsync")]
    pub async fn add_relationship_async(
        &self,
        source_entity: String,
        field: String,
        target_entity: String,
    ) -> Result<(), JsValue> {
        let field_suffix = format!("{field}_id");

        {
            let mut inner = self.borrow_inner_mut()?;
            inner
                .relationships
                .entry(source_entity.clone())
                .or_default()
                .push(Relationship {
                    field: field.clone(),
                    target_entity: target_entity.clone(),
                    field_suffix: field_suffix.clone(),
                });
        }

        if !self.storage.is_memory() {
            let key = format!("meta/relationship/{source_entity}/{field}");
            let bytes = serde_json::to_vec(&serde_json::json!({
                "target_entity": target_entity,
                "field_suffix": field_suffix
            }))
            .map_err(|e| JsValue::from_str(&format!("serialization error: {e}")))?;
            self.storage.insert(key.as_bytes(), &bytes).await?;
        }

        Ok(())
    }

    /// Adds an index on the specified fields and backfills from existing records (sync, memory only).
    ///
    /// # Errors
    /// Returns an error if the backend is not memory-based or backfill fails.
    #[wasm_bindgen(js_name = "addIndex")]
    pub fn add_index(&self, entity: String, fields: Vec<String>) -> Result<(), JsValue> {
        let prefix = format!("data/{entity}/");
        let items = self.storage.prefix_scan_sync(prefix.as_bytes())?;
        for (key, value) in items {
            let id = Self::extract_id_from_data_key(&key);
            let Some(id) = id else { continue };
            let parsed: serde_json::Value = serde_json::from_slice(&value)
                .map_err(|e| JsValue::from_str(&format!("deserialization error: {e}")))?;
            if let Some(index_key) = Self::build_index_key(&entity, &id, &fields, &parsed)? {
                self.storage.insert_sync(&index_key, &[])?;
            }
        }
        self.borrow_inner_mut()?
            .indexes
            .entry(entity)
            .or_default()
            .push(fields);
        Ok(())
    }

    /// Adds a relationship definition for eager loading.
    ///
    /// # Errors
    /// This function does not currently return errors but the signature allows for future validation.
    #[wasm_bindgen(js_name = "addRelationship")]
    pub fn add_relationship(
        &self,
        source_entity: String,
        field: String,
        target_entity: String,
    ) -> Result<(), JsValue> {
        let field_suffix = format!("{field}_id");
        let mut inner = self.borrow_inner_mut()?;
        inner
            .relationships
            .entry(source_entity)
            .or_default()
            .push(Relationship {
                field,
                target_entity,
                field_suffix,
            });
        Ok(())
    }

    #[must_use]
    #[wasm_bindgen(js_name = "listRelationships")]
    pub fn list_relationships(&self, entity: &str) -> JsValue {
        let inner = match self.borrow_inner() {
            Ok(inner) => inner,
            Err(e) => return e,
        };
        let relationships: Vec<serde_json::Value> = inner
            .relationships
            .get(entity)
            .map(|rels| {
                rels.iter()
                    .map(|r| {
                        serde_json::json!({
                            "field": r.field,
                            "target_entity": r.target_entity,
                            "field_suffix": r.field_suffix
                        })
                    })
                    .collect()
            })
            .unwrap_or_default();

        let json_str = serde_json::to_string(&relationships).unwrap_or_else(|_| "[]".to_string());
        js_sys::JSON::parse(&json_str).unwrap_or(JsValue::NULL)
    }

    #[must_use]
    #[wasm_bindgen(js_name = "listConstraints")]
    pub fn list_constraints(&self, entity: &str) -> JsValue {
        let inner = match self.borrow_inner() {
            Ok(inner) => inner,
            Err(e) => return e,
        };
        let mut constraints = Vec::new();

        if let Some(uniques) = inner.unique_constraints.get(entity) {
            for fields in uniques {
                constraints.push(serde_json::json!({
                    "type": "unique",
                    "fields": fields
                }));
            }
        }

        if let Some(not_nulls) = inner.not_null_constraints.get(entity) {
            for field in not_nulls {
                constraints.push(serde_json::json!({
                    "type": "not_null",
                    "field": field
                }));
            }
        }

        for fk in &inner.foreign_keys {
            if fk.source_entity.as_str() == entity {
                constraints.push(serde_json::json!({
                    "type": "foreign_key",
                    "field": fk.source_field,
                    "target_entity": fk.target_entity,
                    "target_field": fk.target_field,
                    "on_delete": format!("{:?}", fk.on_delete).to_lowercase()
                }));
            }
        }

        let json_str = serde_json::to_string(&constraints).unwrap_or_else(|_| "[]".to_string());
        js_sys::JSON::parse(&json_str).unwrap_or(JsValue::NULL)
    }
}

impl WasmDatabase {
    pub(crate) fn validate_not_null_async(
        &self,
        entity: &str,
        value: &serde_json::Value,
    ) -> Result<(), JsValue> {
        let inner = self.borrow_inner()?;
        if let Some(fields) = inner.not_null_constraints.get(entity) {
            for field in fields {
                let field_value = value.get(field);
                if field_value.is_none() || field_value == Some(&serde_json::Value::Null) {
                    return Err(JsValue::from_str(&format!(
                        "not null constraint violation: {entity}.{field}"
                    )));
                }
            }
        }
        Ok(())
    }

    pub(crate) async fn validate_unique_async(
        &self,
        entity: &str,
        value: &serde_json::Value,
        current_id: Option<&str>,
    ) -> Result<(), JsValue> {
        let constraints: Option<Vec<Vec<String>>> = {
            let inner = self.borrow_inner()?;
            inner.unique_constraints.get(entity).cloned()
        };

        if let Some(constraints) = constraints {
            for constraint_fields in constraints {
                if constraint_fields.iter().any(|f| {
                    value.get(f).is_none() || value.get(f) == Some(&serde_json::Value::Null)
                }) {
                    continue;
                }

                let index_prefix =
                    Self::build_unique_index_prefix(entity, &constraint_fields, value)?;
                let field_prefix =
                    index_field_prefix(WASM_INDEX_PREFIX, entity, &constraint_fields);
                let encoded = Self::unique_value(&index_prefix, &field_prefix)?;
                let verify_each = self.has_nested_index(entity, &constraint_fields)?;
                let numeric = constraint_fields
                    .iter()
                    .any(|f| value.get(f).is_some_and(serde_json::Value::is_number));
                let matches = self.storage.prefix_scan(&index_prefix).await?;

                for candidate in
                    index_candidates(&matches, &field_prefix, Some(encoded), verify_each)
                {
                    if Some(candidate.id()) == current_id {
                        continue;
                    }
                    if candidate.needs_record() || numeric {
                        let data = self.storage.get(&candidate.data_key(entity)).await?;
                        let Some(record) = candidate.record(entity, &constraint_fields, data)?
                        else {
                            continue;
                        };
                        if !Self::holds_exact_values(&record, value, &constraint_fields) {
                            continue;
                        }
                    }
                    return Err(JsValue::from_str(&format!(
                        "unique constraint violation: {entity}.{}",
                        constraint_fields.join(", ")
                    )));
                }
            }
        }
        Ok(())
    }

    pub(crate) async fn validate_foreign_keys_async(
        &self,
        entity: &str,
        value: &serde_json::Value,
    ) -> Result<(), JsValue> {
        let fks: Vec<ForeignKeyEntry> = {
            let inner = self.borrow_inner()?;
            inner.foreign_keys.clone()
        };

        for fk in &fks {
            if fk.source_entity != entity {
                continue;
            }

            let field_value = value.get(&fk.source_field);
            if field_value.is_none() || field_value == Some(&serde_json::Value::Null) {
                continue;
            }

            let target_id = field_value
                .and_then(|v| v.as_str())
                .ok_or_else(|| JsValue::from_str("foreign key must be a string"))?;

            let target_key = format!("data/{}/{}", fk.target_entity, target_id);
            if self.storage.get(target_key.as_bytes()).await?.is_none() {
                return Err(JsValue::from_str(&format!(
                    "foreign key violation: {entity}.{} references non-existent {}/{}",
                    fk.source_field, fk.target_entity, target_id
                )));
            }
        }
        Ok(())
    }

    pub(crate) async fn check_foreign_key_constraints_async(
        &self,
        entity: &str,
        id: &str,
    ) -> Result<Vec<(String, String)>, JsValue> {
        let (fks, schemas) = {
            let inner = self.borrow_inner()?;
            (inner.foreign_keys.clone(), inner.schemas.clone())
        };

        let mut cascade_deletes = Vec::new();

        for fk in &fks {
            if fk.target_entity != entity {
                continue;
            }

            let prefix = format!("data/{}/", fk.source_entity);
            let items = self.storage.prefix_scan(prefix.as_bytes()).await?;

            for (_, data) in items {
                let value: serde_json::Value =
                    serde_json::from_slice(&data).map_err(|e| JsValue::from_str(&e.to_string()))?;

                if value.get(&fk.source_field).and_then(|v| v.as_str()) == Some(id) {
                    match fk.on_delete {
                        OnDeleteAction::Restrict => {
                            return Err(JsValue::from_str(&format!(
                                "foreign key restrict: cannot delete {entity}/{id} - referenced by {}",
                                fk.source_entity
                            )));
                        }
                        OnDeleteAction::Cascade => {
                            if let Some(source_id) = value.get("id").and_then(|v| v.as_str()) {
                                cascade_deletes
                                    .push((fk.source_entity.clone(), source_id.to_string()));
                            }
                        }
                        OnDeleteAction::SetNull => {
                            if schemas
                                .get(&fk.source_entity)
                                .is_some_and(|s| s.fields.contains_key(&fk.source_field))
                            {
                                return Err(JsValue::from_str(&format!(
                                    "on_delete=set_null would write null into typed field '{}' of '{}'; delete blocked",
                                    fk.source_field, fk.source_entity
                                )));
                            }
                            if let Some(source_id) = value.get("id").and_then(|v| v.as_str()) {
                                let data_key = format!("data/{}/{}", fk.source_entity, source_id);
                                let existing_raw = self
                                    .storage
                                    .get_raw(data_key.as_bytes())
                                    .await?
                                    .ok_or_else(|| {
                                        JsValue::from_str("set_null: record disappeared")
                                    })?;

                                let mut updated = value.clone();
                                let old_version = updated
                                    .get("_version")
                                    .and_then(serde_json::Value::as_u64)
                                    .unwrap_or(0);
                                if let Some(obj) = updated.as_object_mut() {
                                    obj.insert(fk.source_field.clone(), serde_json::Value::Null);
                                    obj.insert(
                                        "_version".to_string(),
                                        serde_json::Value::Number((old_version + 1).into()),
                                    );
                                }

                                let serialized = serde_json::to_vec(&updated)
                                    .map_err(|e| JsValue::from_str(&e.to_string()))?;
                                let stored = self
                                    .storage
                                    .encrypt_if_needed(data_key.as_bytes(), &serialized)
                                    .await?;

                                let mut batch = self.storage.batch();
                                batch.expect_value(data_key.as_bytes().to_vec(), existing_raw);
                                batch.insert(data_key.as_bytes().to_vec(), stored);
                                self.update_indexes_batch(
                                    &mut batch,
                                    &fk.source_entity,
                                    source_id,
                                    &updated,
                                    Some(&value),
                                )?;
                                batch.commit().await?;

                                let event = ChangeEvent::update(
                                    fk.source_entity.clone(),
                                    source_id.to_string(),
                                    updated,
                                );
                                self.dispatch_event(&event);
                            }
                        }
                    }
                }
            }
        }

        Ok(cascade_deletes)
    }

    pub(crate) fn validate_unique_sync(
        &self,
        entity: &str,
        value: &serde_json::Value,
        current_id: Option<&str>,
    ) -> Result<(), JsValue> {
        match self.unique_conflict_sync(entity, value, current_id)? {
            Some(fields) => Err(JsValue::from_str(&format!(
                "unique constraint violation: {entity}.{}",
                fields.join(", ")
            ))),
            None => Ok(()),
        }
    }

    pub(crate) fn unique_conflict_sync(
        &self,
        entity: &str,
        value: &serde_json::Value,
        current_id: Option<&str>,
    ) -> Result<Option<Vec<String>>, JsValue> {
        let constraints: Option<Vec<Vec<String>>> = {
            let inner = self.borrow_inner()?;
            inner.unique_constraints.get(entity).cloned()
        };

        if let Some(constraints) = constraints {
            for constraint_fields in constraints {
                if constraint_fields.iter().any(|f| {
                    value.get(f).is_none() || value.get(f) == Some(&serde_json::Value::Null)
                }) {
                    continue;
                }

                let index_prefix =
                    Self::build_unique_index_prefix(entity, &constraint_fields, value)?;
                let field_prefix =
                    index_field_prefix(WASM_INDEX_PREFIX, entity, &constraint_fields);
                let encoded = Self::unique_value(&index_prefix, &field_prefix)?;
                let verify_each = self.has_nested_index(entity, &constraint_fields)?;
                let numeric = constraint_fields
                    .iter()
                    .any(|f| value.get(f).is_some_and(serde_json::Value::is_number));
                let matches = self.storage.prefix_scan_sync(&index_prefix)?;

                for candidate in
                    index_candidates(&matches, &field_prefix, Some(encoded), verify_each)
                {
                    if Some(candidate.id()) == current_id {
                        continue;
                    }
                    if candidate.needs_record() || numeric {
                        let data = self.storage.get_sync(&candidate.data_key(entity))?;
                        let Some(record) = candidate.record(entity, &constraint_fields, data)?
                        else {
                            continue;
                        };
                        if !Self::holds_exact_values(&record, value, &constraint_fields) {
                            continue;
                        }
                    }
                    return Ok(Some(constraint_fields));
                }
            }
        }
        Ok(None)
    }

    pub(crate) fn validate_foreign_keys_sync(
        &self,
        entity: &str,
        value: &serde_json::Value,
    ) -> Result<(), JsValue> {
        let fks: Vec<ForeignKeyEntry> = {
            let inner = self.borrow_inner()?;
            inner.foreign_keys.clone()
        };

        for fk in &fks {
            if fk.source_entity != entity {
                continue;
            }

            let field_value = value.get(&fk.source_field);
            if field_value.is_none() || field_value == Some(&serde_json::Value::Null) {
                continue;
            }

            let target_id = field_value
                .and_then(|v| v.as_str())
                .ok_or_else(|| JsValue::from_str("foreign key must be a string"))?;

            let target_key = format!("data/{}/{}", fk.target_entity, target_id);
            if self.storage.get_sync(target_key.as_bytes())?.is_none() {
                return Err(JsValue::from_str(&format!(
                    "foreign key violation: {entity}.{} references non-existent {}/{}",
                    fk.source_field, fk.target_entity, target_id
                )));
            }
        }
        Ok(())
    }

    pub(crate) fn check_foreign_key_constraints_sync(
        &self,
        entity: &str,
        id: &str,
    ) -> Result<Vec<(String, String)>, JsValue> {
        let (fks, schemas) = {
            let inner = self.borrow_inner()?;
            (inner.foreign_keys.clone(), inner.schemas.clone())
        };

        let mut cascade_deletes = Vec::new();

        for fk in &fks {
            if fk.target_entity != entity {
                continue;
            }

            let prefix = format!("data/{}/", fk.source_entity);
            let items = self.storage.prefix_scan_sync(prefix.as_bytes())?;

            for (_, data) in items {
                let value: serde_json::Value =
                    serde_json::from_slice(&data).map_err(|e| JsValue::from_str(&e.to_string()))?;

                if value.get(&fk.source_field).and_then(|v| v.as_str()) == Some(id) {
                    match fk.on_delete {
                        OnDeleteAction::Restrict => {
                            return Err(JsValue::from_str(&format!(
                                "foreign key restrict: cannot delete {entity}/{id} - referenced by {}",
                                fk.source_entity
                            )));
                        }
                        OnDeleteAction::Cascade => {
                            if let Some(source_id) = value.get("id").and_then(|v| v.as_str()) {
                                cascade_deletes
                                    .push((fk.source_entity.clone(), source_id.to_string()));
                            }
                        }
                        OnDeleteAction::SetNull => {
                            if schemas
                                .get(&fk.source_entity)
                                .is_some_and(|s| s.fields.contains_key(&fk.source_field))
                            {
                                return Err(JsValue::from_str(&format!(
                                    "on_delete=set_null would write null into typed field '{}' of '{}'; delete blocked",
                                    fk.source_field, fk.source_entity
                                )));
                            }
                            if let Some(source_id) = value.get("id").and_then(|v| v.as_str()) {
                                let data_key = format!("data/{}/{}", fk.source_entity, source_id);
                                let existing_raw =
                                    self.storage.get_raw_sync(data_key.as_bytes())?.ok_or_else(
                                        || JsValue::from_str("set_null: record disappeared"),
                                    )?;

                                let mut updated = value.clone();
                                let old_version = updated
                                    .get("_version")
                                    .and_then(serde_json::Value::as_u64)
                                    .unwrap_or(0);
                                if let Some(obj) = updated.as_object_mut() {
                                    obj.insert(fk.source_field.clone(), serde_json::Value::Null);
                                    obj.insert(
                                        "_version".to_string(),
                                        serde_json::Value::Number((old_version + 1).into()),
                                    );
                                }

                                let serialized = serde_json::to_vec(&updated)
                                    .map_err(|e| JsValue::from_str(&e.to_string()))?;

                                let mut batch = self.storage.batch();
                                batch.expect_value(data_key.as_bytes().to_vec(), existing_raw);
                                batch.insert(data_key.as_bytes().to_vec(), serialized);
                                self.update_indexes_batch(
                                    &mut batch,
                                    &fk.source_entity,
                                    source_id,
                                    &updated,
                                    Some(&value),
                                )?;
                                batch.commit_sync()?;

                                let event = ChangeEvent::update(
                                    fk.source_entity.clone(),
                                    source_id.to_string(),
                                    updated,
                                );
                                self.dispatch_event(&event);
                            }
                        }
                    }
                }
            }
        }

        Ok(cascade_deletes)
    }

    pub(crate) fn update_indexes_batch(
        &self,
        batch: &mut WasmBatch,
        entity: &str,
        id: &str,
        value: &serde_json::Value,
        old_value: Option<&serde_json::Value>,
    ) -> Result<(), JsValue> {
        if let Some(old) = old_value {
            self.remove_indexes_batch(batch, entity, id, old)?;
        }

        let index_defs: Option<Vec<Vec<String>>> = {
            let inner = self.borrow_inner()?;
            inner.indexes.get(entity).cloned()
        };

        if let Some(index_defs) = index_defs {
            for fields in index_defs {
                if let Some(key) = Self::build_index_key(entity, id, &fields, value)? {
                    batch.insert(key, vec![]);
                }
            }
        }

        Ok(())
    }

    pub(crate) fn remove_indexes_batch(
        &self,
        batch: &mut WasmBatch,
        entity: &str,
        id: &str,
        value: &serde_json::Value,
    ) -> Result<(), JsValue> {
        let index_defs: Option<Vec<Vec<String>>> = {
            let inner = self.borrow_inner()?;
            inner.indexes.get(entity).cloned()
        };

        if let Some(index_defs) = index_defs {
            for fields in index_defs {
                if let Some(key) = Self::build_index_key(entity, id, &fields, value)? {
                    batch.remove(key);
                }
            }
        }

        Ok(())
    }

    pub(crate) async fn persist_constraint(
        &self,
        constraint: &StoredConstraint,
    ) -> Result<(), JsValue> {
        self.storage
            .insert(&constraint.key(), &constraint.to_bytes()?)
            .await
    }

    pub(crate) async fn persist_index_definitions(&self, entity: &str) -> Result<(), JsValue> {
        let all_indexes: Vec<Vec<String>> = {
            let inner = self.borrow_inner()?;
            inner.indexes.get(entity).cloned().unwrap_or_default()
        };
        let key = encode_index_definition_key(entity);
        let bytes = serde_json::to_vec(&all_indexes)
            .map_err(|e| JsValue::from_str(&format!("serialization error: {e}")))?;
        self.storage.insert(&key, &bytes).await
    }

    fn build_unique_index_prefix(
        entity: &str,
        fields: &[String],
        value: &serde_json::Value,
    ) -> Result<Vec<u8>, JsValue> {
        mqdb_core::query::build_unique_index_prefix(entity, fields, value, WASM_INDEX_PREFIX)
            .map_err(|e| JsValue::from_str(&e.to_string()))?
            .ok_or_else(|| JsValue::from_str("missing field for unique check"))
    }

    fn holds_exact_values(
        record: &serde_json::Value,
        value: &serde_json::Value,
        fields: &[String],
    ) -> bool {
        fields.iter().all(|f| {
            let exact = |v: Option<&serde_json::Value>| v.map(encode_value_exact);
            match (exact(record.get(f)), exact(value.get(f))) {
                (Some(Ok(stored)), Some(Ok(wanted))) => stored == wanted,
                _ => false,
            }
        })
    }

    fn unique_value<'p>(index_prefix: &'p [u8], field_prefix: &[u8]) -> Result<&'p [u8], JsValue> {
        index_prefix
            .strip_prefix(field_prefix)
            .and_then(|rest| rest.strip_suffix(b"/"))
            .ok_or_else(|| JsValue::from_str("invalid unique index prefix"))
    }

    fn extract_id_from_data_key(key: &[u8]) -> Option<String> {
        mqdb_core::query::extract_id_from_data_key(key)
    }

    fn build_index_key(
        entity: &str,
        id: &str,
        fields: &[String],
        value: &serde_json::Value,
    ) -> Result<Option<Vec<u8>>, JsValue> {
        mqdb_core::query::build_index_key(entity, id, fields, value, WASM_INDEX_PREFIX)
            .map_err(|e| JsValue::from_str(&e.to_string()))
    }
}

#[cfg(test)]
mod exact_value_tests {
    use super::WasmDatabase;
    use serde_json::{Value, json};

    #[test]
    fn exact_values_tell_numbers_that_share_an_index_key_apart() {
        let fields = ["tag".to_string()];
        let holds = |stored: &str, wanted: &str| {
            let stored: Value = serde_json::from_str(stored).unwrap();
            let wanted: Value = serde_json::from_str(wanted).unwrap();
            WasmDatabase::holds_exact_values(
                &json!({ "tag": stored }),
                &json!({ "tag": wanted }),
                &fields,
            )
        };
        assert!(holds("9007199254740993", "9007199254740993"));
        assert!(!holds("9007199254740992", "9007199254740993"));
        assert!(holds("1", "1"));
        assert!(!holds("1", "1.0"));
        assert!(!holds("0", "-0.0"));
        assert!(holds("\"a\"", "\"a\""));
    }
}

#[cfg(test)]
mod persistence_tests {
    use super::{ForeignKeyEntry, OnDeleteAction, StoredConstraint, WasmDatabase};
    use serde_json::json;
    use std::rc::Rc;

    fn ready<T>(future: impl std::future::Future<Output = T>) -> T {
        let mut context = std::task::Context::from_waker(std::task::Waker::noop());
        match std::future::Future::poll(std::pin::pin!(future), &mut context) {
            std::task::Poll::Ready(value) => value,
            std::task::Poll::Pending => panic!("memory storage future is pending"),
        }
    }

    fn reopen(db: &WasmDatabase) -> WasmDatabase {
        let fresh = WasmDatabase::new();
        let reopened = WasmDatabase {
            storage: Rc::clone(&db.storage),
            inner: Rc::clone(&fresh.inner),
        };
        ready(reopened.load_constraints()).unwrap();
        reopened
    }

    fn persist(db: &WasmDatabase, constraint: &StoredConstraint) {
        ready(db.persist_constraint(constraint)).unwrap();
    }

    fn store_raw(db: &WasmDatabase, key: &str, value: &serde_json::Value) {
        let mut batch = db.storage.batch();
        batch.insert(key.as_bytes().to_vec(), serde_json::to_vec(value).unwrap());
        batch.commit_sync().unwrap();
    }

    fn unique(entity: &str, fields: &[&str]) -> StoredConstraint {
        StoredConstraint::Unique {
            entity: entity.to_string(),
            fields: fields.iter().map(ToString::to_string).collect(),
        }
    }

    fn foreign_key(
        target_entity: &str,
        target_field: &str,
        on_delete: OnDeleteAction,
    ) -> ForeignKeyEntry {
        ForeignKeyEntry {
            source_entity: "posts".to_string(),
            source_field: "author".to_string(),
            target_entity: target_entity.to_string(),
            target_field: target_field.to_string(),
            on_delete,
        }
    }

    fn sorted_uniques(db: &WasmDatabase, entity: &str) -> Vec<Vec<String>> {
        let mut uniques = db
            .borrow_inner()
            .unwrap()
            .unique_constraints
            .get(entity)
            .cloned()
            .unwrap_or_default();
        uniques.sort();
        uniques
    }

    fn sorted_foreign_keys(db: &WasmDatabase) -> Vec<String> {
        let mut fks: Vec<String> = db
            .borrow_inner()
            .unwrap()
            .foreign_keys
            .iter()
            .map(|fk| {
                format!(
                    "{}.{}->{}.{}:{:?}",
                    fk.source_entity,
                    fk.source_field,
                    fk.target_entity,
                    fk.target_field,
                    fk.on_delete
                )
            })
            .collect();
        fks.sort();
        fks
    }

    fn constraint_key_count(db: &WasmDatabase) -> usize {
        ready(db.storage.prefix_scan(b"meta/constraint/"))
            .unwrap()
            .len()
    }

    #[test]
    fn distinct_unique_constraints_all_come_back_after_reopen() {
        let db = WasmDatabase::new();
        persist(&db, &unique("items", &["a_b"]));
        persist(&db, &unique("items", &["a", "b"]));
        persist(&db, &unique("items", &["a%5Fb"]));
        persist(&db, &unique("items", &[""]));
        persist(&db, &unique("items", &[]));
        persist(&db, &unique("items", &["a", "b"]));
        persist(&db, &unique("a/b", &["c"]));
        persist(&db, &unique("a", &["b/c"]));

        let reopened = reopen(&db);
        let strings = |fields: &[&str]| fields.iter().map(ToString::to_string).collect::<Vec<_>>();
        assert_eq!(
            sorted_uniques(&reopened, "items"),
            vec![
                strings(&[]),
                strings(&[""]),
                strings(&["a", "b"]),
                strings(&["a%5Fb"]),
                strings(&["a_b"]),
            ]
        );
        assert_eq!(sorted_uniques(&reopened, "a/b"), vec![strings(&["c"])]);
        assert_eq!(sorted_uniques(&reopened, "a"), vec![strings(&["b/c"])]);
    }

    #[test]
    fn distinct_foreign_keys_on_one_field_all_come_back_after_reopen() {
        let db = WasmDatabase::new();
        let fks = [
            foreign_key("users", "id", OnDeleteAction::Restrict),
            foreign_key("admins", "id", OnDeleteAction::Restrict),
            foreign_key("users", "email", OnDeleteAction::Restrict),
            foreign_key("users", "id", OnDeleteAction::Cascade),
            foreign_key("users_id", "", OnDeleteAction::Restrict),
            foreign_key("users", "id", OnDeleteAction::Restrict),
        ];
        for fk in fks {
            persist(&db, &StoredConstraint::ForeignKey(fk));
        }

        assert_eq!(
            sorted_foreign_keys(&reopen(&db)),
            vec![
                "posts.author->admins.id:Restrict",
                "posts.author->users.email:Restrict",
                "posts.author->users.id:Cascade",
                "posts.author->users.id:Restrict",
                "posts.author->users_id.:Restrict",
            ]
        );
    }

    #[test]
    fn not_null_constraints_on_entities_with_slashes_come_back_after_reopen() {
        let db = WasmDatabase::new();
        let not_null = |entity: &str, field: &str| StoredConstraint::NotNull {
            entity: entity.to_string(),
            field: field.to_string(),
        };
        persist(&db, &not_null("a/b", "c"));
        persist(&db, &not_null("a", "b/c"));

        let reopened = reopen(&db);
        let inner = reopened.borrow_inner().unwrap();
        assert_eq!(
            inner.not_null_constraints.get("a/b"),
            Some(&vec!["c".to_string()])
        );
        assert_eq!(
            inner.not_null_constraints.get("a"),
            Some(&vec!["b/c".to_string()])
        );
    }

    #[test]
    fn constraints_under_legacy_keys_load_and_stop_shadowing_new_ones() {
        let db = WasmDatabase::new();
        store_raw(
            &db,
            "meta/constraint/unique/items/a_b",
            &json!({"fields": ["a_b"]}),
        );
        store_raw(
            &db,
            "meta/constraint/not_null/items/name",
            &json!({"field": "name"}),
        );
        store_raw(
            &db,
            "meta/constraint/foreign_key/posts/author",
            &json!({
                "source_entity": "posts",
                "source_field": "author",
                "target_entity": "users",
                "target_field": "id",
                "on_delete": "cascade"
            }),
        );
        store_raw(
            &db,
            "meta/constraint/foreign_key/posts/author_users_id_cascade",
            &json!({
                "source_entity": "posts",
                "source_field": "author_users_id_cascade",
                "target_entity": "tags",
                "target_field": "id",
                "on_delete": "restrict"
            }),
        );

        let upgraded = reopen(&db);
        assert_eq!(
            sorted_uniques(&upgraded, "items"),
            vec![vec!["a_b".to_string()]]
        );
        assert_eq!(
            sorted_foreign_keys(&upgraded),
            vec![
                "posts.author->users.id:Cascade",
                "posts.author_users_id_cascade->tags.id:Restrict",
            ]
        );
        assert_eq!(
            sorted_foreign_keys(&reopen(&upgraded)),
            sorted_foreign_keys(&upgraded)
        );

        persist(&upgraded, &unique("items", &["a", "b"]));
        persist(&upgraded, &unique("items", &["a_b"]));
        persist(
            &upgraded,
            &StoredConstraint::ForeignKey(foreign_key("users", "id", OnDeleteAction::Cascade)),
        );
        persist(
            &upgraded,
            &StoredConstraint::ForeignKey(foreign_key("admins", "id", OnDeleteAction::Restrict)),
        );

        let reopened = reopen(&upgraded);
        assert_eq!(
            sorted_uniques(&reopened, "items"),
            vec![
                vec!["a".to_string(), "b".to_string()],
                vec!["a_b".to_string()]
            ]
        );
        assert_eq!(
            sorted_foreign_keys(&reopened),
            vec![
                "posts.author->admins.id:Restrict",
                "posts.author->users.id:Cascade",
                "posts.author_users_id_cascade->tags.id:Restrict",
            ]
        );
        assert_eq!(
            reopened
                .borrow_inner()
                .unwrap()
                .not_null_constraints
                .get("items"),
            Some(&vec!["name".to_string()])
        );
        assert_eq!(constraint_key_count(&reopened), 6);
    }

    fn constraint_keys(db: &WasmDatabase) -> Vec<String> {
        ready(db.storage.prefix_scan(b"meta/constraint/"))
            .unwrap()
            .into_iter()
            .map(|(key, _)| String::from_utf8(key).unwrap())
            .collect()
    }

    #[test]
    fn legacy_unique_on_slashed_entity_keeps_its_entity() {
        let db = WasmDatabase::new();
        store_raw(
            &db,
            "meta/constraint/unique/a/b/c",
            &json!({"fields": ["c"]}),
        );

        let reopened = reopen(&db);
        assert_eq!(
            sorted_uniques(&reopened, "a/b"),
            vec![vec!["c".to_string()]]
        );
        assert!(sorted_uniques(&reopened, "a").is_empty());
        assert_eq!(
            constraint_keys(&reopened),
            vec!["meta/constraint/unique/a%2Fb/c"]
        );
        assert_eq!(
            sorted_uniques(&reopen(&reopened), "a/b"),
            vec![vec!["c".to_string()]]
        );
    }

    #[test]
    fn legacy_not_null_on_slashed_entity_keeps_its_entity() {
        let db = WasmDatabase::new();
        store_raw(
            &db,
            "meta/constraint/not_null/a/b/c",
            &json!({"field": "c"}),
        );

        let reopened = reopen(&db);
        let inner = reopened.borrow_inner().unwrap();
        assert_eq!(
            inner.not_null_constraints.get("a/b"),
            Some(&vec!["c".to_string()])
        );
        assert!(!inner.not_null_constraints.contains_key("a"));
        assert_eq!(
            constraint_keys(&reopened),
            vec!["meta/constraint/not_null/a%2Fb/c"]
        );
    }

    #[test]
    fn a_legacy_key_that_does_not_end_with_its_fields_stays_where_it_is() {
        let db = WasmDatabase::new();
        store_raw(
            &db,
            "meta/constraint/unique/x/y/z",
            &json!({"fields": ["q"]}),
        );
        store_raw(&db, "meta/constraint/not_null/x/y", &json!({"field": "q"}));

        let reopened = reopen(&db);
        assert_eq!(sorted_uniques(&reopened, "x"), vec![vec!["q".to_string()]]);
        assert_eq!(
            reopened
                .borrow_inner()
                .unwrap()
                .not_null_constraints
                .get("x"),
            Some(&vec!["q".to_string()])
        );
        assert_eq!(
            constraint_keys(&reopened),
            vec![
                "meta/constraint/not_null/x/y",
                "meta/constraint/unique/x/y/z",
            ]
        );
    }

    #[test]
    fn a_legacy_constraint_whose_new_key_is_pinned_stays_at_its_old_key() {
        let db = WasmDatabase::new();
        store_raw(
            &db,
            "meta/constraint/unique/e/a%5Fb",
            &json!({"fields": ["zz"]}),
        );
        store_raw(
            &db,
            "meta/constraint/unique/e/a_b",
            &json!({"fields": ["a_b"]}),
        );
        store_raw(
            &db,
            "meta/constraint/not_null/k%2Fj/f",
            &json!({"field": "zz"}),
        );
        store_raw(
            &db,
            "meta/constraint/not_null/k/j/f",
            &json!({"field": "f"}),
        );
        let keys = vec![
            "meta/constraint/not_null/k%2Fj/f",
            "meta/constraint/not_null/k/j/f",
            "meta/constraint/unique/e/a%5Fb",
            "meta/constraint/unique/e/a_b",
        ];

        let mut reopened = reopen(&db);
        for _ in 0..3 {
            assert_eq!(
                sorted_uniques(&reopened, "e"),
                vec![vec!["a_b".to_string()], vec!["zz".to_string()]]
            );
            {
                let inner = reopened.borrow_inner().unwrap();
                assert_eq!(
                    inner.not_null_constraints.get("k%2Fj"),
                    Some(&vec!["zz".to_string()])
                );
                assert_eq!(
                    inner.not_null_constraints.get("k/j"),
                    Some(&vec!["f".to_string()])
                );
            }
            assert_eq!(constraint_keys(&reopened), keys);
            reopened = reopen(&reopened);
        }
    }

    #[test]
    fn a_constraint_under_a_legacy_and_a_current_key_loads_once() {
        let db = WasmDatabase::new();
        let fk = json!({
            "source_entity": "posts",
            "source_field": "author",
            "target_entity": "users",
            "target_field": "id",
            "on_delete": "restrict"
        });
        store_raw(&db, "meta/constraint/foreign_key/posts/author", &fk);
        store_raw(
            &db,
            "meta/constraint/foreign_key/posts/author_users_id_restrict",
            &fk,
        );

        let reopened = reopen(&db);
        assert_eq!(
            sorted_foreign_keys(&reopened),
            vec!["posts.author->users.id:Restrict"]
        );
        assert_eq!(constraint_key_count(&reopened), 1);
        assert_eq!(sorted_foreign_keys(&reopen(&reopened)).len(), 1);
    }
}
