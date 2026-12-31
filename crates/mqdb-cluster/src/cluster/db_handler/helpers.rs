// Copyright 2025-2026 LabOverWire. All rights reserved.
// SPDX-License-Identifier: AGPL-3.0-only

use super::DbRequestHandler;
use crate::cluster::db::{ClusterSchema, DbDataStoreError, UnreadableSchema};
use serde_json::{Value, json};

impl DbRequestHandler {
    pub(super) fn partition_not_ready() -> Vec<u8> {
        Self::json_error(503, "partition is not ready on this node")
    }

    pub(crate) fn json_error(code: u16, message: &str) -> Vec<u8> {
        let result = json!({
            "status": "error",
            "code": code,
            "message": message
        });
        serde_json::to_vec(&result).unwrap_or_default()
    }

    pub(super) fn reject_refused_create(entity: &str, data: &Value) -> Option<Vec<u8>> {
        crate::cluster::db::refused_create_message(entity, data)
            .map(|message| Self::json_error(400, &message))
    }

    pub(super) fn current_time_ms() -> u64 {
        u64::try_from(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |d| d.as_millis()),
        )
        .unwrap_or(u64::MAX)
    }
}

pub(crate) fn delete_expected_version(payload: &[u8]) -> Result<Option<u64>, String> {
    if payload.is_empty() {
        return Ok(None);
    }
    let mut value: Value =
        serde_json::from_slice(payload).map_err(|e| format!("invalid JSON payload: {e}"))?;
    mqdb_core::protocol::take_expected_version(&mut value).map_err(|e| e.to_string())
}

pub(crate) fn update_fields(payload: &[u8]) -> Result<Value, String> {
    if payload.is_empty() {
        return Ok(Value::Null);
    }
    serde_json::from_slice(payload).map_err(|_| "invalid JSON payload".to_string())
}

pub(crate) fn update_payload_error(payload: &[u8]) -> Option<String> {
    let mut value = match update_fields(payload) {
        Ok(value) => value,
        Err(message) => return Some(message),
    };
    mqdb_core::protocol::take_expected_version(&mut value)
        .err()
        .map(|e| e.to_string())
}

pub(crate) fn json_write_failure(error: DbDataStoreError) -> Vec<u8> {
    match error {
        DbDataStoreError::NotPrimary => DbRequestHandler::json_error(503, &error.to_string()),
        DbDataStoreError::TooLarge { .. } => DbRequestHandler::json_error(413, &error.to_string()),
        _ => DbRequestHandler::json_error(500, "internal error"),
    }
}

pub(crate) fn json_record_write_failure(
    entity: &str,
    id: &str,
    error: DbDataStoreError,
) -> Vec<u8> {
    match error {
        DbDataStoreError::AlreadyExists => {
            DbRequestHandler::json_error(409, "entity already exists")
        }
        DbDataStoreError::NotFound => {
            DbRequestHandler::json_error(404, &format!("entity not found: {entity} id={id}"))
        }
        error => json_write_failure(error),
    }
}

pub(crate) fn json_ok_with_id(id: &str, data: &Value) -> Vec<u8> {
    let mut merged = data.clone();
    if let Value::Object(ref mut obj) = merged {
        obj.insert("id".to_string(), Value::String(id.to_string()));
    }
    let result = json!({"status": "ok", "data": merged});
    serde_json::to_vec(&result).unwrap_or_default()
}

pub(crate) fn flatten_list_items(items: Vec<Value>) -> Vec<Value> {
    items
        .into_iter()
        .map(|item| {
            if let Value::Object(mut obj) = item {
                if let (Some(id), Some(Value::Object(mut data_obj))) =
                    (obj.remove("id"), obj.remove("data"))
                {
                    data_obj.insert("id".to_string(), id);
                    return Value::Object(data_obj);
                }
                return Value::Object(obj);
            }
            item
        })
        .collect()
}

pub(crate) fn validate_projection_against_schema(
    cluster_schema: &ClusterSchema,
    fields: &[String],
) -> Option<(u16, String)> {
    let schema = match cluster_schema.parsed() {
        Ok(schema) => schema,
        Err(unreadable) => return Some((UnreadableSchema::CODE, unreadable.to_string())),
    };
    let entity = &schema.entity;
    fields
        .iter()
        .find(|field| *field != "id" && !schema.fields.contains_key(*field))
        .map(|field| {
            (
                400,
                format!(
                    "schema violation for '{entity}': projection field '{field}' does not exist in schema",
                ),
            )
        })
}

pub(crate) fn parse_projection(payload: &[u8]) -> Option<Vec<String>> {
    if payload.is_empty() {
        return None;
    }
    let parsed: Value = serde_json::from_slice(payload).ok()?;
    let arr = parsed.get("projection")?.as_array()?;
    let fields: Vec<String> = arr
        .iter()
        .filter_map(|v| v.as_str().map(String::from))
        .collect();
    if fields.is_empty() {
        None
    } else {
        Some(fields)
    }
}
