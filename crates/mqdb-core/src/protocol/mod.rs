// Copyright 2025-2026 LabOverWire. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

use std::fmt;

use crate::transport::Request;
use crate::types::{Filter, Pagination, SortOrder};
use serde_json::Value;

#[derive(Debug, thiserror::Error)]
pub enum ProtocolError {
    #[error("missing required ID for {0} operation")]
    MissingId(DbOp),
    #[error("invalid JSON payload: {0}")]
    InvalidPayload(#[from] serde_json::Error),
    #[error("payload too large ({0} bytes, max {MAX_PAYLOAD_SIZE})")]
    PayloadTooLarge(usize),
    #[error("invalid _expected_version (must be a non-negative integer): {0}")]
    InvalidExpectedVersion(String),
    #[error("the payload must carry the stored record id as the string field \"id\"")]
    MissingRecordId,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DbOp {
    Create,
    Read,
    Update,
    Delete,
    List,
    Share,
    Unshare,
    Shares,
    Shared,
}

impl fmt::Display for DbOp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Create => f.write_str("create"),
            Self::Read => f.write_str("read"),
            Self::Update => f.write_str("update"),
            Self::Delete => f.write_str("delete"),
            Self::List => f.write_str("list"),
            Self::Share => f.write_str("share"),
            Self::Unshare => f.write_str("unshare"),
            Self::Shares => f.write_str("shares"),
            Self::Shared => f.write_str("shared"),
        }
    }
}

#[derive(Debug, Clone)]
pub struct DbOperation {
    pub entity: String,
    pub operation: DbOp,
    pub id: Option<String>,
}

#[derive(Debug, Clone)]
pub enum AdminOperation {
    SchemaSet { entity: String },
    SchemaGet { entity: String },
    ConstraintAdd { entity: String },
    ConstraintList { entity: String },
    Backup,
    Restore,
    BackupList,
    Subscribe,
    Heartbeat { sub_id: String },
    Unsubscribe { sub_id: String },
    ConsumerGroupList,
    ConsumerGroupShow { name: String },
    Health,
    UserAdd,
    UserDelete,
    UserList,
    AclRuleAdd,
    AclRuleRemove,
    AclRuleList,
    AclRoleAdd,
    AclRoleDelete,
    AclRoleList,
    AclAssignmentAssign,
    AclAssignmentUnassign,
    AclAssignmentList,
    IndexAdd { entity: String },
    RecordDelete { entity: String },
    Catalog,
    VaultEnable,
    VaultUnlock,
    VaultLock,
    VaultDisable,
    VaultChange,
    VaultStatus,
    PasswordChange,
    PasswordResetStart,
    PasswordResetSubmit,
}

pub const MAX_ENTITY_NAME_LEN: usize = 128;
pub const MAX_RECORD_ID_LEN: usize = 512;
pub const RESERVED_RECORD_ID: &str = "events";
pub const INTERNAL_REPLY_PREFIX: &str = "$DB/_reply/";
const MAX_PAYLOAD_SIZE: usize = 4 * 1024 * 1024;

fn is_valid_entity_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= MAX_ENTITY_NAME_LEN
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

pub const COLLECTION_OPERATIONS: [&str; 3] = ["create", "list", "shared"];

fn record_id_topic_level_refusal(id: &str) -> Option<String> {
    if id.is_empty() {
        return Some("id is empty, so no topic can address it".to_string());
    }
    if id.len() > MAX_RECORD_ID_LEN {
        return Some(format!(
            "id is {} bytes, the limit is {MAX_RECORD_ID_LEN}",
            id.len()
        ));
    }
    id.chars()
        .find(|c| matches!(c, '/' | '+' | '#' | '\0'))
        .map(|c| format!("id contains {c:?}, which cannot appear in a topic level"))
}

fn is_valid_record_id(id: &str) -> bool {
    record_id_topic_level_refusal(id).is_none()
}

type ListOptions = (
    Vec<Filter>,
    Vec<SortOrder>,
    Option<Pagination>,
    Vec<String>,
    Option<Vec<String>>,
);

#[must_use]
pub fn parse_admin_topic(topic: &str) -> Option<AdminOperation> {
    if topic == "$DB/_health" {
        return Some(AdminOperation::Health);
    }

    if let Some(rest) = topic.strip_prefix("$DB/_sub/") {
        let parts: Vec<&str> = rest.split('/').collect();
        return match parts.as_slice() {
            ["subscribe"] => Some(AdminOperation::Subscribe),
            [id, "heartbeat"] => Some(AdminOperation::Heartbeat {
                sub_id: (*id).to_string(),
            }),
            [id, "unsubscribe"] => Some(AdminOperation::Unsubscribe {
                sub_id: (*id).to_string(),
            }),
            _ => None,
        };
    }

    if let Some(rest) = topic.strip_prefix("$DB/_vault/") {
        return match rest {
            "enable" => Some(AdminOperation::VaultEnable),
            "unlock" => Some(AdminOperation::VaultUnlock),
            "lock" => Some(AdminOperation::VaultLock),
            "disable" => Some(AdminOperation::VaultDisable),
            "change" => Some(AdminOperation::VaultChange),
            "status" => Some(AdminOperation::VaultStatus),
            _ => None,
        };
    }

    if let Some(rest) = topic.strip_prefix("$DB/_auth/") {
        return match rest {
            "password/change" => Some(AdminOperation::PasswordChange),
            "password/reset/start" => Some(AdminOperation::PasswordResetStart),
            "password/reset/submit" => Some(AdminOperation::PasswordResetSubmit),
            _ => None,
        };
    }

    let parts: Vec<&str> = topic.strip_prefix("$DB/_admin/")?.split('/').collect();

    match parts.as_slice() {
        ["schema", entity, "set"] if is_valid_entity_name(entity) => {
            Some(AdminOperation::SchemaSet {
                entity: (*entity).to_string(),
            })
        }
        ["schema", entity, "get"] if is_valid_entity_name(entity) => {
            Some(AdminOperation::SchemaGet {
                entity: (*entity).to_string(),
            })
        }
        ["constraint", entity, "add"] if is_valid_entity_name(entity) => {
            Some(AdminOperation::ConstraintAdd {
                entity: (*entity).to_string(),
            })
        }
        ["constraint", entity, "list"] if is_valid_entity_name(entity) => {
            Some(AdminOperation::ConstraintList {
                entity: (*entity).to_string(),
            })
        }
        ["index", entity, "add"] if is_valid_entity_name(entity) => {
            Some(AdminOperation::IndexAdd {
                entity: (*entity).to_string(),
            })
        }
        ["record", entity, "delete"] if is_valid_entity_name(entity) => {
            Some(AdminOperation::RecordDelete {
                entity: (*entity).to_string(),
            })
        }
        ["backup"] => Some(AdminOperation::Backup),
        ["backup", "list"] => Some(AdminOperation::BackupList),
        ["restore"] => Some(AdminOperation::Restore),
        ["consumer-groups"] => Some(AdminOperation::ConsumerGroupList),
        ["consumer-groups", name] => Some(AdminOperation::ConsumerGroupShow {
            name: (*name).to_string(),
        }),
        ["users", "add"] => Some(AdminOperation::UserAdd),
        ["users", "delete"] => Some(AdminOperation::UserDelete),
        ["users", "list"] => Some(AdminOperation::UserList),
        ["acl", "rules", "add"] => Some(AdminOperation::AclRuleAdd),
        ["acl", "rules", "remove"] => Some(AdminOperation::AclRuleRemove),
        ["acl", "rules", "list"] => Some(AdminOperation::AclRuleList),
        ["acl", "roles", "add"] => Some(AdminOperation::AclRoleAdd),
        ["acl", "roles", "delete"] => Some(AdminOperation::AclRoleDelete),
        ["acl", "roles", "list"] => Some(AdminOperation::AclRoleList),
        ["acl", "assignments", "assign"] => Some(AdminOperation::AclAssignmentAssign),
        ["acl", "assignments", "unassign"] => Some(AdminOperation::AclAssignmentUnassign),
        ["acl", "assignments", "list"] => Some(AdminOperation::AclAssignmentList),
        ["catalog"] => Some(AdminOperation::Catalog),
        _ => None,
    }
}

#[must_use]
pub fn parse_db_topic(topic: &str) -> Option<DbOperation> {
    let parts: Vec<&str> = topic.strip_prefix("$DB/")?.split('/').collect();

    match parts.as_slice() {
        [entity, "create"] if is_valid_entity_name(entity) => Some(DbOperation {
            entity: (*entity).to_string(),
            operation: DbOp::Create,
            id: None,
        }),
        [entity, "list"] if is_valid_entity_name(entity) => Some(DbOperation {
            entity: (*entity).to_string(),
            operation: DbOp::List,
            id: None,
        }),
        [entity, "shared"] if is_valid_entity_name(entity) => Some(DbOperation {
            entity: (*entity).to_string(),
            operation: DbOp::Shared,
            id: None,
        }),
        [entity, id, "share"] if is_valid_entity_name(entity) && is_valid_record_id(id) => {
            Some(DbOperation {
                entity: (*entity).to_string(),
                operation: DbOp::Share,
                id: Some((*id).to_string()),
            })
        }
        [entity, id, "unshare"] if is_valid_entity_name(entity) && is_valid_record_id(id) => {
            Some(DbOperation {
                entity: (*entity).to_string(),
                operation: DbOp::Unshare,
                id: Some((*id).to_string()),
            })
        }
        [entity, id, "shares"] if is_valid_entity_name(entity) && is_valid_record_id(id) => {
            Some(DbOperation {
                entity: (*entity).to_string(),
                operation: DbOp::Shares,
                id: Some((*id).to_string()),
            })
        }
        [entity, id] if is_valid_entity_name(entity) && is_valid_record_id(id) => {
            Some(DbOperation {
                entity: (*entity).to_string(),
                operation: DbOp::Read,
                id: Some((*id).to_string()),
            })
        }
        [entity, id, "update"] if is_valid_entity_name(entity) && is_valid_record_id(id) => {
            Some(DbOperation {
                entity: (*entity).to_string(),
                operation: DbOp::Update,
                id: Some((*id).to_string()),
            })
        }
        [entity, id, "delete"] if is_valid_entity_name(entity) && is_valid_record_id(id) => {
            Some(DbOperation {
                entity: (*entity).to_string(),
                operation: DbOp::Delete,
                id: Some((*id).to_string()),
            })
        }
        _ => None,
    }
}

/// # Errors
/// Returns an error if the payload is too large, is not JSON, or has no string `id` field.
pub fn record_delete_id(payload: &[u8]) -> Result<String, ProtocolError> {
    if payload.len() > MAX_PAYLOAD_SIZE {
        return Err(ProtocolError::PayloadTooLarge(payload.len()));
    }
    if payload.is_empty() {
        return Err(ProtocolError::MissingRecordId);
    }
    match serde_json::from_slice::<Value>(payload)? {
        Value::Object(mut fields) => match fields.remove("id") {
            Some(Value::String(id)) => Ok(id),
            _ => Err(ProtocolError::MissingRecordId),
        },
        _ => Err(ProtocolError::MissingRecordId),
    }
}

#[must_use]
pub fn reserved_record_id_message(data: &Value) -> Option<String> {
    let id = data.get("id")?.as_str()?;
    if let Some(message) = record_id_topic_level_refusal(id) {
        return Some(message);
    }
    if id == RESERVED_RECORD_ID {
        return Some(format!(
            "id '{RESERVED_RECORD_ID}' is reserved: $DB/{{entity}}/{RESERVED_RECORD_ID} is the change event namespace"
        ));
    }
    COLLECTION_OPERATIONS
        .contains(&id)
        .then(|| format!("id '{id}' is reserved: $DB/{{entity}}/{id} is the {id} operation topic"))
}

/// Remove and return the reserved `_expected_version` compare-and-set precondition from a
/// request payload, so it is never merged into the record as a data field.
///
/// # Errors
/// Returns [`ProtocolError::InvalidExpectedVersion`] if the field is present but is not a
/// non-negative integer — a malformed precondition must fail loudly, not silently disable
/// the compare-and-set. A missing field or an explicit `null` yields `Ok(None)`.
pub fn take_expected_version(data: &mut Value) -> Result<Option<u64>, ProtocolError> {
    let Value::Object(obj) = data else {
        return Ok(None);
    };
    match obj.remove("_expected_version") {
        None | Some(Value::Null) => Ok(None),
        Some(v) => v
            .as_u64()
            .map(Some)
            .ok_or_else(|| ProtocolError::InvalidExpectedVersion(v.to_string())),
    }
}

pub const FK_EXPECTED_FIELD: &str = "__mqdb_fk_expected";

#[must_use]
pub fn without_internal_fields(mut data: Value) -> Value {
    if let Value::Object(obj) = &mut data {
        obj.remove(FK_EXPECTED_FIELD);
    }
    data
}

/// Builds a database request from an operation descriptor and payload.
///
/// # Errors
/// Returns an error if JSON deserialization fails, a required ID is missing, or the
/// `_expected_version` precondition is malformed.
pub fn build_request(op: DbOperation, payload: &[u8]) -> Result<Request, ProtocolError> {
    if payload.len() > MAX_PAYLOAD_SIZE {
        return Err(ProtocolError::PayloadTooLarge(payload.len()));
    }
    let data: Value = if payload.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(payload)?
    };

    match op.operation {
        DbOp::Create => Ok(Request::Create {
            entity: op.entity,
            data: without_internal_fields(data),
        }),
        DbOp::Read => {
            let id = op.id.ok_or(ProtocolError::MissingId(DbOp::Read))?;
            let (includes, projection) = extract_read_options(&data);
            Ok(Request::Read {
                entity: op.entity,
                id,
                includes,
                projection,
            })
        }
        DbOp::Update => {
            let id = op.id.ok_or(ProtocolError::MissingId(DbOp::Update))?;
            let mut fields = without_internal_fields(data);
            let expected_version = take_expected_version(&mut fields)?;
            Ok(Request::Update {
                entity: op.entity,
                id,
                fields,
                expected_version,
            })
        }
        DbOp::Delete => {
            let id = op.id.ok_or(ProtocolError::MissingId(DbOp::Delete))?;
            let mut data = data;
            let expected_version = take_expected_version(&mut data)?;
            Ok(Request::Delete {
                entity: op.entity,
                id,
                expected_version,
            })
        }
        DbOp::List => {
            let (filters, sort, pagination, includes, projection) = extract_list_options(&data);
            Ok(Request::List {
                entity: op.entity,
                filters,
                sort,
                pagination,
                includes,
                projection,
            })
        }
        DbOp::Share => {
            let id = op.id.ok_or(ProtocolError::MissingId(DbOp::Share))?;
            let grantee = data
                .get("grantee")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string();
            let permission = data
                .get("permission")
                .and_then(Value::as_str)
                .unwrap_or("view")
                .to_string();
            let cascade = data.get("cascade").and_then(Value::as_bool).unwrap_or(true);
            Ok(Request::Share {
                entity: op.entity,
                id,
                grantee,
                grantee_key: None,
                grantee_email: None,
                permission,
                cascade,
            })
        }
        DbOp::Unshare => {
            let id = op.id.ok_or(ProtocolError::MissingId(DbOp::Unshare))?;
            let grantee = data
                .get("grantee")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string();
            let cascade = data.get("cascade").and_then(Value::as_bool).unwrap_or(true);
            Ok(Request::Unshare {
                entity: op.entity,
                id,
                grantee,
                grantee_key: None,
                cascade,
            })
        }
        DbOp::Shares => {
            let id = op.id.ok_or(ProtocolError::MissingId(DbOp::Shares))?;
            Ok(Request::Shares {
                entity: op.entity,
                id,
            })
        }
        DbOp::Shared => Ok(Request::Shared { entity: op.entity }),
    }
}

fn extract_read_options(data: &Value) -> (Vec<String>, Option<Vec<String>>) {
    let includes = data
        .get("includes")
        .and_then(|v| v.as_array())
        .map(|arr| {
            arr.iter()
                .filter_map(|v| v.as_str().map(String::from))
                .collect()
        })
        .unwrap_or_default();

    let projection = data
        .get("projection")
        .and_then(|v| v.as_array())
        .map(|arr| {
            arr.iter()
                .filter_map(|v| v.as_str().map(String::from))
                .collect()
        });

    (includes, projection)
}

#[must_use]
pub fn list_pagination(data: &Value) -> Option<Pagination> {
    data.get("pagination")
        .and_then(|value| serde_json::from_value(value.clone()).ok())
        .or_else(|| {
            let limit = data
                .get("limit")
                .and_then(Value::as_u64)
                .map(|value| usize::try_from(value).unwrap_or(usize::MAX));
            let offset = data
                .get("offset")
                .and_then(Value::as_u64)
                .map(|value| usize::try_from(value).unwrap_or(usize::MAX));
            match (limit, offset) {
                (Some(limit), Some(offset)) => Some(Pagination::new(limit, offset)),
                (Some(limit), None) => Some(Pagination::new(limit, 0)),
                (None, Some(offset)) => Some(Pagination::new(usize::MAX, offset)),
                (None, None) => None,
            }
        })
}

fn extract_list_options(data: &Value) -> ListOptions {
    let filters: Vec<Filter> = data
        .get("filters")
        .and_then(|v| serde_json::from_value(v.clone()).ok())
        .unwrap_or_default();

    let sort: Vec<SortOrder> = data
        .get("sort")
        .and_then(|v| serde_json::from_value(v.clone()).ok())
        .unwrap_or_default();

    let pagination = list_pagination(data);

    let includes = data
        .get("includes")
        .and_then(|v| v.as_array())
        .map(|arr| {
            arr.iter()
                .filter_map(|v| v.as_str().map(String::from))
                .collect()
        })
        .unwrap_or_default();

    let projection = data
        .get("projection")
        .and_then(|v| v.as_array())
        .map(|arr| {
            arr.iter()
                .filter_map(|v| v.as_str().map(String::from))
                .collect()
        });

    (filters, sort, pagination, includes, projection)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn build_request_drops_the_internal_fk_expected_field() {
        let op = |operation, id: Option<&str>| DbOperation {
            entity: "docs".to_string(),
            id: id.map(String::from),
            operation,
        };
        let payload = br#"{"title":"t","__mqdb_fk_expected":"title=nope"}"#;
        let Request::Create { data, .. } = build_request(op(DbOp::Create, None), payload).unwrap()
        else {
            panic!("create");
        };
        let Request::Update { fields, .. } =
            build_request(op(DbOp::Update, Some("d1")), payload).unwrap()
        else {
            panic!("update");
        };
        assert_eq!(
            (data, fields),
            (
                serde_json::json!({"title": "t"}),
                serde_json::json!({"title": "t"})
            )
        );
    }

    #[test]
    fn take_expected_version_extracts_and_strips() {
        let mut data = serde_json::json!({"n": 1, "_expected_version": 7});
        let got = take_expected_version(&mut data).unwrap();
        assert_eq!(got, Some(7));
        assert!(data.get("_expected_version").is_none());
        assert_eq!(data.get("n").and_then(Value::as_u64), Some(1));
    }

    #[test]
    fn take_expected_version_absent_or_null_is_none() {
        let mut absent = serde_json::json!({"n": 1});
        assert_eq!(take_expected_version(&mut absent).unwrap(), None);
        let mut null = serde_json::json!({"_expected_version": null});
        assert_eq!(take_expected_version(&mut null).unwrap(), None);
    }

    #[test]
    fn take_expected_version_rejects_malformed() {
        for bad in [
            serde_json::json!({"_expected_version": "7"}),
            serde_json::json!({"_expected_version": 7.5}),
            serde_json::json!({"_expected_version": -1}),
            serde_json::json!({"_expected_version": true}),
        ] {
            let mut data = bad.clone();
            let err = take_expected_version(&mut data);
            assert!(
                matches!(err, Err(ProtocolError::InvalidExpectedVersion(_))),
                "a present-but-non-integer precondition must error, not silently skip: {bad:?}"
            );
            assert!(
                data.get("_expected_version").is_none(),
                "the field is still stripped even on rejection"
            );
        }
    }

    #[test]
    fn build_request_delete_rejects_malformed_expected_version() {
        let op = parse_db_topic("$DB/users/123/delete").unwrap();
        let payload = serde_json::to_vec(&serde_json::json!({"_expected_version": "5"})).unwrap();
        let err = build_request(op, &payload);
        assert!(matches!(err, Err(ProtocolError::InvalidExpectedVersion(_))));
    }

    #[test]
    fn test_parse_db_topic_create() {
        let op = parse_db_topic("$DB/users/create").unwrap();
        assert_eq!(op.entity, "users");
        assert_eq!(op.operation, DbOp::Create);
        assert!(op.id.is_none());
    }

    #[test]
    fn test_parse_db_topic_read() {
        let op = parse_db_topic("$DB/users/123").unwrap();
        assert_eq!(op.entity, "users");
        assert_eq!(op.operation, DbOp::Read);
        assert_eq!(op.id, Some("123".to_string()));
    }

    #[test]
    fn test_parse_db_topic_update() {
        let op = parse_db_topic("$DB/users/123/update").unwrap();
        assert_eq!(op.entity, "users");
        assert_eq!(op.operation, DbOp::Update);
        assert_eq!(op.id, Some("123".to_string()));
    }

    #[test]
    fn test_parse_db_topic_delete() {
        let op = parse_db_topic("$DB/users/123/delete").unwrap();
        assert_eq!(op.entity, "users");
        assert_eq!(op.operation, DbOp::Delete);
        assert_eq!(op.id, Some("123".to_string()));
    }

    #[test]
    fn test_parse_db_topic_list() {
        let op = parse_db_topic("$DB/users/list").unwrap();
        assert_eq!(op.entity, "users");
        assert_eq!(op.operation, DbOp::List);
        assert!(op.id.is_none());
    }

    #[test]
    fn test_parse_db_topic_invalid() {
        assert!(parse_db_topic("invalid/topic").is_none());
        assert!(parse_db_topic("$DB").is_none());
        assert!(parse_db_topic("$DB/").is_none());
    }

    #[test]
    fn test_parse_db_topic_share_family() {
        let grant_op = parse_db_topic("$DB/diagrams/abc/share").unwrap();
        assert_eq!(grant_op.entity, "diagrams");
        assert_eq!(grant_op.operation, DbOp::Share);
        assert_eq!(grant_op.id, Some("abc".to_string()));

        let revoke_op = parse_db_topic("$DB/diagrams/abc/unshare").unwrap();
        assert_eq!(revoke_op.operation, DbOp::Unshare);

        let list_grants_op = parse_db_topic("$DB/diagrams/abc/shares").unwrap();
        assert_eq!(list_grants_op.operation, DbOp::Shares);
        assert_eq!(list_grants_op.id, Some("abc".to_string()));

        let discovery_op = parse_db_topic("$DB/diagrams/shared").unwrap();
        assert_eq!(discovery_op.operation, DbOp::Shared);
        assert!(discovery_op.id.is_none());
    }

    #[test]
    fn test_build_share_request() {
        let op = DbOperation {
            entity: "diagrams".to_string(),
            operation: DbOp::Share,
            id: Some("abc".to_string()),
        };
        let payload = br#"{"grantee":"bob","permission":"edit"}"#;
        match build_request(op, payload).unwrap() {
            Request::Share {
                entity,
                id,
                grantee,
                permission,
                cascade,
                ..
            } => {
                assert_eq!(entity, "diagrams");
                assert_eq!(id, "abc");
                assert_eq!(grantee, "bob");
                assert_eq!(permission, "edit");
                assert!(cascade, "cascade defaults to true");
            }
            other => panic!("expected Share, got {other:?}"),
        }
    }

    #[test]
    fn test_build_create_request() {
        let op = DbOperation {
            entity: "users".to_string(),
            operation: DbOp::Create,
            id: None,
        };
        let payload = br#"{"name": "Alice"}"#;
        let request = build_request(op, payload).unwrap();

        match request {
            Request::Create { entity, data } => {
                assert_eq!(entity, "users");
                assert_eq!(data["name"], "Alice");
            }
            _ => panic!("expected Create request"),
        }
    }

    #[test]
    fn test_build_read_request() {
        let op = DbOperation {
            entity: "users".to_string(),
            operation: DbOp::Read,
            id: Some("123".to_string()),
        };
        let payload = br#"{"projection": ["name", "email"]}"#;
        let request = build_request(op, payload).unwrap();

        match request {
            Request::Read {
                entity,
                id,
                projection,
                ..
            } => {
                assert_eq!(entity, "users");
                assert_eq!(id, "123");
                assert_eq!(
                    projection,
                    Some(vec!["name".to_string(), "email".to_string()])
                );
            }
            _ => panic!("expected Read request"),
        }
    }

    #[test]
    fn test_build_list_request() {
        let op = DbOperation {
            entity: "users".to_string(),
            operation: DbOp::List,
            id: None,
        };
        let payload = br#"{"filters": [{"field": "age", "op": "gt", "value": 18}]}"#;
        let request = build_request(op, payload).unwrap();

        match request {
            Request::List {
                entity, filters, ..
            } => {
                assert_eq!(entity, "users");
                assert_eq!(filters.len(), 1);
                assert_eq!(filters[0].field, "age");
            }
            _ => panic!("expected List request"),
        }
    }

    #[test]
    fn test_read_without_id_fails() {
        let op = DbOperation {
            entity: "users".to_string(),
            operation: DbOp::Read,
            id: None,
        };
        let result = build_request(op, &[]);
        assert!(result.is_err());
    }

    #[test]
    fn test_parse_admin_topic_health() {
        let op = parse_admin_topic("$DB/_health").unwrap();
        assert!(matches!(op, AdminOperation::Health));
    }

    #[test]
    fn admin_record_delete_topic_names_a_valid_entity() {
        assert!(matches!(
            parse_admin_topic("$DB/_admin/record/notes/delete"),
            Some(AdminOperation::RecordDelete { entity }) if entity == "notes"
        ));
        assert!(matches!(
            parse_admin_topic("$DB/_admin/record/events/delete"),
            Some(AdminOperation::RecordDelete { entity }) if entity == "events"
        ));
        for topic in [
            "$DB/_admin/record/has space/delete",
            "$DB/_admin/record//delete",
            "$DB/_admin/record/notes",
            "$DB/_admin/record/notes/update",
            "$DB/_admin/record/notes/a/delete",
        ] {
            assert!(parse_admin_topic(topic).is_none(), "{topic}");
        }
    }

    #[test]
    fn record_delete_id_takes_any_string_id_from_the_payload() {
        for id in ["", "a/b", "a+b", "a#b", "a\0b", "events", "plain"] {
            let payload = serde_json::to_vec(&serde_json::json!({ "id": id, "x": 1 })).unwrap();
            assert_eq!(record_delete_id(&payload).unwrap(), id);
        }
        for payload in [
            b"".as_slice(),
            b"{}",
            b"[]",
            b"\"a\"",
            b"{\"id\":null}",
            b"{\"id\":5}",
        ] {
            assert!(
                matches!(
                    record_delete_id(payload),
                    Err(ProtocolError::MissingRecordId)
                ),
                "{}",
                String::from_utf8_lossy(payload)
            );
        }
        assert!(matches!(
            record_delete_id(b"{"),
            Err(ProtocolError::InvalidPayload(_))
        ));
    }

    #[test]
    fn test_parse_admin_topic_catalog() {
        let op = parse_admin_topic("$DB/_admin/catalog").unwrap();
        assert!(matches!(op, AdminOperation::Catalog));
    }

    #[test]
    fn test_parse_vault_topics() {
        assert!(matches!(
            parse_admin_topic("$DB/_vault/enable"),
            Some(AdminOperation::VaultEnable)
        ));
        assert!(matches!(
            parse_admin_topic("$DB/_vault/unlock"),
            Some(AdminOperation::VaultUnlock)
        ));
        assert!(matches!(
            parse_admin_topic("$DB/_vault/lock"),
            Some(AdminOperation::VaultLock)
        ));
        assert!(matches!(
            parse_admin_topic("$DB/_vault/disable"),
            Some(AdminOperation::VaultDisable)
        ));
        assert!(matches!(
            parse_admin_topic("$DB/_vault/change"),
            Some(AdminOperation::VaultChange)
        ));
        assert!(matches!(
            parse_admin_topic("$DB/_vault/status"),
            Some(AdminOperation::VaultStatus)
        ));
        assert!(parse_admin_topic("$DB/_vault/unknown").is_none());
    }

    #[test]
    fn test_parse_auth_topics() {
        assert!(matches!(
            parse_admin_topic("$DB/_auth/password/change"),
            Some(AdminOperation::PasswordChange)
        ));
        assert!(matches!(
            parse_admin_topic("$DB/_auth/password/reset/start"),
            Some(AdminOperation::PasswordResetStart)
        ));
        assert!(matches!(
            parse_admin_topic("$DB/_auth/password/reset/submit"),
            Some(AdminOperation::PasswordResetSubmit)
        ));
        assert!(parse_admin_topic("$DB/_auth/unknown").is_none());
        assert!(parse_admin_topic("$DB/_auth/password/reset/other").is_none());
    }

    #[test]
    fn entity_name_validation() {
        assert!(parse_db_topic("$DB/users/create").is_some());
        assert!(parse_db_topic("$DB/my-entity/create").is_some());
        assert!(parse_db_topic("$DB/my_entity/create").is_some());
        assert!(parse_db_topic("$DB/Entity123/create").is_some());
        assert!(parse_db_topic("$DB//create").is_none());
        assert!(parse_db_topic("$DB/has space/create").is_none());
        assert!(parse_db_topic("$DB/has.dot/create").is_none());
        assert!(parse_db_topic(&format!("$DB/{}/create", "a".repeat(129))).is_none());
        assert!(parse_db_topic(&format!("$DB/{}/create", "a".repeat(128))).is_some());
    }

    #[test]
    fn record_id_validation() {
        assert!(parse_db_topic("$DB/users/valid-id").is_some());
        assert!(parse_db_topic("$DB/users/abc123").is_some());
        assert!(parse_db_topic("$DB/users/+").is_none());
        assert!(parse_db_topic("$DB/users/#").is_none());
        let long_id = "x".repeat(513);
        assert!(parse_db_topic(&format!("$DB/users/{long_id}")).is_none());
        let ok_id = "x".repeat(512);
        assert!(parse_db_topic(&format!("$DB/users/{ok_id}")).is_some());
    }

    #[test]
    fn reserved_record_id_message_names_each_unaddressable_id() {
        for (id, reason) in [
            ("", "empty"),
            ("a/b", "'/'"),
            ("a+b", "'+'"),
            ("a#b", "'#'"),
            ("a\0b", "'\\0'"),
            ("create", "create operation"),
            ("list", "list operation"),
            ("shared", "shared operation"),
            ("events", "change event namespace"),
        ] {
            let message = reserved_record_id_message(&serde_json::json!({ "id": id }))
                .unwrap_or_else(|| panic!("id {id:?} must be refused"));
            assert!(message.contains(reason), "{id:?}: {message}");
        }
        let too_long = "x".repeat(MAX_RECORD_ID_LEN + 1);
        assert!(reserved_record_id_message(&serde_json::json!({ "id": too_long })).is_some());

        for id in [
            "ok", "update", "delete", "share", "unshare", "shares", "Create", "events-1",
        ] {
            assert_eq!(
                reserved_record_id_message(&serde_json::json!({ "id": id })),
                None,
                "{id:?}"
            );
        }
        assert_eq!(
            reserved_record_id_message(&serde_json::json!({ "v": 1 })),
            None
        );
    }

    #[test]
    fn admin_entity_name_validation() {
        assert!(parse_admin_topic("$DB/_admin/schema/users/set").is_some());
        assert!(parse_admin_topic("$DB/_admin/schema/has space/set").is_none());
        assert!(parse_admin_topic("$DB/_admin/constraint/has.dot/add").is_none());
        assert!(parse_admin_topic(&format!("$DB/_admin/index/{}/add", "a".repeat(129))).is_none());
    }

    #[test]
    fn payload_too_large_rejected() {
        let op = DbOperation {
            entity: "users".to_string(),
            operation: DbOp::Create,
            id: None,
        };
        let big_payload = vec![b'{'; MAX_PAYLOAD_SIZE + 1];
        let result = build_request(op, &big_payload);
        assert!(matches!(result, Err(ProtocolError::PayloadTooLarge(_))));
    }

    #[test]
    fn test_extract_list_options_with_eq_filter() {
        let payload = serde_json::json!({
            "filters": [{"field": "email", "op": "eq", "value": "alice@example.com"}]
        });
        let (filters, sort, pagination, includes, projection) = extract_list_options(&payload);
        assert_eq!(filters.len(), 1);
        assert_eq!(filters[0].field, "email");
        assert!(matches!(filters[0].op, crate::FilterOp::Eq));
        assert_eq!(filters[0].value, serde_json::json!("alice@example.com"));
        assert!(sort.is_empty());
        assert!(pagination.is_none());
        assert!(includes.is_empty());
        assert!(projection.is_none());
    }
}
