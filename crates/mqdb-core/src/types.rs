// Copyright 2025-2026 LabOverWire. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

use crate::transport::ErrorCode;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{HashMap, HashSet};

pub const MAX_LIST_RESULTS: usize = 10_000;
pub const MAX_FILTERS: usize = 16;
pub const MAX_SORT_FIELDS: usize = 4;

#[derive(Debug, Clone, Default)]
pub struct ScopeConfig {
    scope_entity: String,
    scope_field: String,
}

impl ScopeConfig {
    #[must_use]
    pub fn new(scope_entity: String, scope_field: String) -> Self {
        Self {
            scope_entity,
            scope_field,
        }
    }

    /// # Errors
    /// Returns an error if the spec is not in `entity=field` format.
    pub fn parse(spec: &str) -> Result<Self, String> {
        let spec = spec.trim();
        if spec.is_empty() {
            return Ok(Self::default());
        }
        let parts: Vec<&str> = spec.splitn(2, '=').collect();
        if parts.len() != 2 {
            return Err(format!(
                "invalid event-scope spec '{spec}': expected entity=field"
            ));
        }
        Ok(Self {
            scope_entity: parts[0].to_string(),
            scope_field: parts[1].to_string(),
        })
    }

    #[must_use]
    pub fn scope_entity(&self) -> &str {
        &self.scope_entity
    }

    #[must_use]
    pub fn scope_field(&self) -> &str {
        &self.scope_field
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.scope_entity.is_empty()
    }

    #[must_use]
    pub fn resolve_scope(&self, entity_name: &str, data: &Value) -> Option<(String, String)> {
        if self.is_empty() {
            return None;
        }
        if entity_name == self.scope_entity {
            let id = data.get("id").and_then(Value::as_str)?;
            return Some((self.scope_entity.clone(), id.to_string()));
        }
        let scope_value = data.get(&self.scope_field).and_then(Value::as_str)?;
        Some((self.scope_entity.clone(), scope_value.to_string()))
    }
}

#[derive(Debug, Clone, Default)]
pub struct OwnershipConfig {
    pub entity_owner_fields: HashMap<String, String>,
    admin_users: HashSet<String>,
    derivations: HashMap<String, (String, String)>,
}

impl OwnershipConfig {
    #[must_use]
    pub fn new(entity_owner_fields: HashMap<String, String>) -> Self {
        Self {
            entity_owner_fields,
            admin_users: HashSet::new(),
            derivations: HashMap::new(),
        }
    }

    /// # Errors
    /// Returns an error if any pair in the spec string is not in `entity=field` format.
    pub fn parse(spec: &str) -> Result<Self, String> {
        let mut fields = HashMap::new();
        for pair in spec.split(',') {
            let pair = pair.trim();
            if pair.is_empty() {
                continue;
            }
            let parts: Vec<&str> = pair.splitn(2, '=').collect();
            if parts.len() != 2 {
                return Err(format!(
                    "invalid ownership spec '{pair}': expected entity=field"
                ));
            }
            fields.insert(parts[0].to_string(), parts[1].to_string());
        }
        Ok(Self {
            entity_owner_fields: fields,
            admin_users: HashSet::new(),
            derivations: HashMap::new(),
        })
    }

    /// Parse a child-entity derivation spec and attach it. Format:
    /// `child=fk_field>parent_entity` pairs, comma-separated
    /// (e.g. `nodes=diagramId>diagrams,edges=diagramId>diagrams`). A child entity
    /// with a derivation inherits its access from the referenced parent record.
    ///
    /// # Errors
    /// Returns an error if any pair is not in `child=field>parent` format, or if the
    /// derivations form a cycle.
    pub fn with_derivations(mut self, spec: &str) -> Result<Self, String> {
        for pair in spec.split(',') {
            let pair = pair.trim();
            if pair.is_empty() {
                continue;
            }
            let (child, rest) = pair.split_once('=').ok_or_else(|| {
                format!("invalid derivation spec '{pair}': expected child=field>parent")
            })?;
            let (field, parent) = rest.split_once('>').ok_or_else(|| {
                format!("invalid derivation spec '{pair}': expected child=field>parent")
            })?;
            if child.is_empty() || field.is_empty() || parent.is_empty() {
                return Err(format!("invalid derivation spec '{pair}': empty component"));
            }
            self.derivations
                .insert(child.to_string(), (field.to_string(), parent.to_string()));
        }
        match self.derivation_cycle() {
            Some(entity) => Err(format!(
                "invalid derivation spec: the derivation of '{entity}' leads back into a cycle"
            )),
            None => Ok(self),
        }
    }

    fn derivation_cycle(&self) -> Option<&str> {
        self.derivations.keys().map(String::as_str).find(|start| {
            std::iter::successors(Some(*start), |entity| {
                self.derivation(entity).map(|(_, parent)| parent)
            })
            .nth(self.derivations.len() + 1)
            .is_some()
        })
    }

    #[must_use]
    pub fn owning_ancestor<'a>(&'a self, entity: &'a str) -> Option<OwningAncestor<'a>> {
        let mut via = Vec::with_capacity(self.derivations.len());
        let mut current = entity;
        for _ in 0..=self.derivations.len() {
            if let Some(owner_field) = self.owner_field(current) {
                return Some(OwningAncestor {
                    via,
                    entity: current,
                    owner_field,
                });
            }
            let (fk_field, parent) = self.derivation(current)?;
            via.push((current, fk_field));
            current = parent;
        }
        None
    }

    /// The `(fk_field, parent_entity)` a child entity derives its access from.
    #[must_use]
    pub fn derivation(&self, entity: &str) -> Option<(&str, &str)> {
        self.derivations
            .get(entity)
            .map(|(field, parent)| (field.as_str(), parent.as_str()))
    }

    #[must_use]
    pub fn with_admin_users(mut self, users: HashSet<String>) -> Self {
        self.admin_users = users;
        self
    }

    pub fn add_admin_user(&mut self, user: String) {
        self.admin_users.insert(user);
    }

    #[must_use]
    pub fn owner_field(&self, entity: &str) -> Option<&str> {
        self.entity_owner_fields.get(entity).map(String::as_str)
    }

    #[must_use]
    pub fn controls_access_to(&self, entity: &str) -> bool {
        self.owner_field(entity).is_some() || self.derivation(entity).is_some()
    }

    #[must_use]
    pub fn is_admin(&self, user: &str) -> bool {
        self.admin_users.contains(user)
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.entity_owner_fields.is_empty()
    }

    #[must_use]
    pub fn evaluate<'a, 'b>(
        &'a self,
        entity: &str,
        sender: Option<&'b str>,
    ) -> OwnershipDecision<'a, 'b> {
        let Some(uid) = sender else {
            return OwnershipDecision::Allowed;
        };
        if self.is_admin(uid) {
            return OwnershipDecision::Allowed;
        }
        if let Some(field) = self.owner_field(entity) {
            return OwnershipDecision::Check {
                owner_field: field,
                sender: uid,
            };
        }
        match self.derivation(entity) {
            Some((fk_field, parent_entity)) => OwnershipDecision::Derive {
                parent_entity,
                fk_field,
                sender: uid,
            },
            None => OwnershipDecision::Allowed,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OwningAncestor<'a> {
    pub via: Vec<(&'a str, &'a str)>,
    pub entity: &'a str,
    pub owner_field: &'a str,
}

pub enum OwnershipDecision<'a, 'b> {
    Allowed,
    Check {
        owner_field: &'a str,
        sender: &'b str,
    },
    Derive {
        parent_entity: &'a str,
        fk_field: &'a str,
        sender: &'b str,
    },
}

#[must_use]
pub fn owner_change_refusal(
    stored: &Value,
    owner_field: &str,
    requested: &Value,
) -> Option<String> {
    (stored.get(owner_field) != Some(requested))
        .then(|| format!("the ownership field '{owner_field}' cannot be changed"))
}

#[must_use]
pub fn derived_parent_change_refusal(
    stored: &Value,
    fk_field: &str,
    requested: &Value,
) -> Option<String> {
    (stored.get(fk_field) != Some(requested))
        .then(|| format!("the derived parent field '{fk_field}' cannot be changed"))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CreateOwnerRefusal {
    NotAnObject,
    OtherOwner { owner_field: String },
}

impl CreateOwnerRefusal {
    #[must_use]
    pub fn code(&self) -> ErrorCode {
        match self {
            CreateOwnerRefusal::NotAnObject => ErrorCode::BadRequest,
            CreateOwnerRefusal::OtherOwner { .. } => ErrorCode::Forbidden,
        }
    }

    #[must_use]
    pub fn message(&self) -> String {
        match self {
            CreateOwnerRefusal::NotAnObject => {
                "validation error: create payload must be a JSON object".to_string()
            }
            CreateOwnerRefusal::OtherOwner { owner_field } => {
                format!("the ownership field '{owner_field}' must match the sender")
            }
        }
    }
}

/// # Errors
/// Refuses a payload that is not a JSON object, and one whose owner is not the sender.
pub fn claim_owner_on_create(
    data: Value,
    owner_field: &str,
    sender: &str,
) -> Result<Value, CreateOwnerRefusal> {
    let Value::Object(mut fields) = data else {
        return Err(CreateOwnerRefusal::NotAnObject);
    };
    match fields.get(owner_field) {
        None => {
            fields.insert(owner_field.to_string(), Value::String(sender.to_string()));
            Ok(Value::Object(fields))
        }
        Some(Value::String(owner)) if owner == sender => Ok(Value::Object(fields)),
        Some(_) => Err(CreateOwnerRefusal::OtherOwner {
            owner_field: owner_field.to_string(),
        }),
    }
}

pub const SHARES_ENTITY: &str = "_shares";

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum AccessLevel {
    View,
    Edit,
}

impl AccessLevel {
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            AccessLevel::View => "view",
            AccessLevel::Edit => "edit",
        }
    }

    #[must_use]
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "view" => Some(AccessLevel::View),
            "edit" => Some(AccessLevel::Edit),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SortDirection {
    Asc,
    Desc,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SortOrder {
    pub field: String,
    pub direction: SortDirection,
}

impl SortOrder {
    #[allow(clippy::must_use_candidate)]
    pub fn new(field: String, direction: SortDirection) -> Self {
        Self { field, direction }
    }

    #[must_use]
    pub fn asc(field: String) -> Self {
        Self::new(field, SortDirection::Asc)
    }

    #[must_use]
    pub fn desc(field: String) -> Self {
        Self::new(field, SortDirection::Desc)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Pagination {
    pub limit: usize,
    pub offset: usize,
}

impl Pagination {
    #[allow(clippy::must_use_candidate)]
    pub fn new(limit: usize, offset: usize) -> Self {
        Self { limit, offset }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FilterOp {
    Eq,
    Neq,
    Lt,
    Lte,
    Gt,
    Gte,
    In,
    Like,
    IsNull,
    IsNotNull,
}

impl FilterOp {
    #[must_use]
    pub fn from_js_op(op: &str) -> Option<Self> {
        match op {
            "" | "eq" | "=" => Some(Self::Eq),
            "ne" | "neq" | "<>" => Some(Self::Neq),
            "gt" | ">" => Some(Self::Gt),
            "gte" | ">=" => Some(Self::Gte),
            "lt" | "<" => Some(Self::Lt),
            "lte" | "<=" => Some(Self::Lte),
            "in" => Some(Self::In),
            "glob" | "like" | "~" => Some(Self::Like),
            "null" | "?" | "is_null" => Some(Self::IsNull),
            "not_null" | "!?" | "is_not_null" => Some(Self::IsNotNull),
            _ => None,
        }
    }

    #[must_use]
    pub fn is_equality(&self) -> bool {
        matches!(self, Self::Eq)
    }

    #[must_use]
    pub fn is_range(&self) -> bool {
        matches!(self, Self::Gt | Self::Gte | Self::Lt | Self::Lte)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Filter {
    pub field: String,
    pub op: FilterOp,
    pub value: Value,
}

impl Filter {
    #[allow(clippy::must_use_candidate)]
    pub fn new(field: String, op: FilterOp, value: Value) -> Self {
        Self { field, op, value }
    }

    #[must_use]
    pub fn matches(&self, field_value: &Value) -> bool {
        match self.op {
            FilterOp::Eq => field_value == &self.value,
            FilterOp::Neq => field_value != &self.value,
            FilterOp::Lt => {
                Self::compare_values(field_value, &self.value) == Some(std::cmp::Ordering::Less)
            }
            FilterOp::Lte => matches!(
                Self::compare_values(field_value, &self.value),
                Some(std::cmp::Ordering::Less | std::cmp::Ordering::Equal)
            ),
            FilterOp::Gt => {
                Self::compare_values(field_value, &self.value) == Some(std::cmp::Ordering::Greater)
            }
            FilterOp::Gte => matches!(
                Self::compare_values(field_value, &self.value),
                Some(std::cmp::Ordering::Greater | std::cmp::Ordering::Equal)
            ),
            FilterOp::In => {
                if let Value::Array(values) = &self.value {
                    values.contains(field_value)
                } else {
                    false
                }
            }
            FilterOp::Like => {
                if let (Value::String(field_str), Value::String(pattern)) =
                    (field_value, &self.value)
                {
                    Self::glob_match(field_str, pattern)
                } else {
                    false
                }
            }
            FilterOp::IsNull => field_value.is_null(),
            FilterOp::IsNotNull => !field_value.is_null(),
        }
    }

    #[must_use]
    pub fn matches_document(&self, document: &Value) -> bool {
        match self.op {
            FilterOp::IsNull => {
                let fv = document.get(&self.field);
                fv.is_none() || fv == Some(&Value::Null)
            }
            FilterOp::IsNotNull => {
                let fv = document.get(&self.field);
                fv.is_some() && fv != Some(&Value::Null)
            }
            _ => {
                if let Some(fv) = document.get(&self.field) {
                    self.matches(fv)
                } else {
                    false
                }
            }
        }
    }

    fn compare_values(a: &Value, b: &Value) -> Option<std::cmp::Ordering> {
        match (a, b) {
            (Value::Number(a), Value::Number(b)) => {
                let a_f64 = a.as_f64()?;
                let b_f64 = b.as_f64()?;
                a_f64.partial_cmp(&b_f64)
            }
            (Value::String(a), Value::String(b)) => Some(a.cmp(b)),
            _ => None,
        }
    }

    #[must_use]
    pub fn glob_match(text: &str, pattern: &str) -> bool {
        if pattern == "*" {
            return true;
        }

        let parts: Vec<&str> = pattern.split('*').collect();

        if parts.len() == 1 {
            return text == pattern;
        }

        let non_empty_parts: Vec<&str> = parts.iter().filter(|p| !p.is_empty()).copied().collect();

        if non_empty_parts.is_empty() {
            return true;
        }

        let starts_with_wildcard = pattern.starts_with('*');
        let ends_with_wildcard = pattern.ends_with('*');

        let mut text_pos = 0;

        for (idx, part) in non_empty_parts.iter().enumerate() {
            let is_first = idx == 0;
            let is_last = idx == non_empty_parts.len() - 1;

            if is_first && !starts_with_wildcard {
                if !text.starts_with(part) {
                    return false;
                }
                text_pos = part.len();
            } else if is_last && !ends_with_wildcard {
                return text[text_pos..].ends_with(part);
            } else if let Some(pos) = text[text_pos..].find(part) {
                text_pos += pos + part.len();
            } else {
                return false;
            }
        }

        true
    }
}

#[must_use]
pub fn project_fields(entity: Value, fields: &[String]) -> Value {
    if let Value::Object(obj) = entity {
        let mut projected = serde_json::Map::new();

        if let Some(id) = obj.get("id") {
            projected.insert("id".to_string(), id.clone());
        }

        for field in fields {
            if field != "id"
                && let Some(value) = obj.get(field)
            {
                projected.insert(field.clone(), value.clone());
            }
        }
        Value::Object(projected)
    } else {
        entity
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn owner_change_refusal_compares_the_stored_field_as_json() {
        let refused = |stored: Value, requested: Value| {
            owner_change_refusal(&stored, "owner", &requested).is_some()
        };
        assert!(!refused(json!({"owner": "alice"}), json!("alice")));
        assert!(refused(json!({"owner": "alice"}), json!("bob")));
        assert!(refused(json!({"owner": "alice"}), json!("ALICE")));
        assert!(refused(json!({"owner": "alice"}), Value::Null));
        assert!(refused(json!({"owner": "7"}), json!(7)));
        assert!(!refused(json!({"owner": 7}), json!(7)));
        assert!(refused(json!({"title": "x"}), json!("alice")));
        assert!(refused(json!({"title": "x"}), Value::Null));
        assert!(!refused(json!({"owner": null}), Value::Null));
        assert!(refused(Value::Null, json!("alice")));
        assert_eq!(
            owner_change_refusal(&json!({"owner": "alice"}), "owner", &json!("bob")).as_deref(),
            Some("the ownership field 'owner' cannot be changed")
        );
    }

    #[test]
    fn derived_parent_change_refusal_compares_the_stored_field_as_json() {
        let refused = |stored: Value, requested: Value| {
            derived_parent_change_refusal(&stored, "diagramId", &requested).is_some()
        };
        assert!(!refused(json!({"diagramId": "d1"}), json!("d1")));
        assert!(refused(json!({"diagramId": "d1"}), json!("d2")));
        assert!(refused(json!({"diagramId": "d1"}), Value::Null));
        assert!(refused(json!({"diagramId": "7"}), json!(7)));
        assert!(!refused(json!({"diagramId": 7}), json!(7)));
        assert!(refused(json!({"title": "x"}), json!("d1")));
        assert!(!refused(json!({"diagramId": null}), Value::Null));
        assert_eq!(
            derived_parent_change_refusal(&json!({"diagramId": "d1"}), "diagramId", &json!("d2"))
                .as_deref(),
            Some("the derived parent field 'diagramId' cannot be changed")
        );
    }

    #[test]
    fn derivation_cycles_are_refused() {
        let derive = |spec: &str| OwnershipConfig::default().with_derivations(spec);
        assert!(derive("a=x>b,b=y>a").is_err());
        assert!(derive("a=x>a").is_err());
        assert!(derive("a=x>b,b=y>c,c=z>b").is_err());
        assert!(derive("ports=nodeId>nodes,nodes=diagramId>diagrams").is_ok());
        assert!(derive("a=x>c,b=y>c").is_ok());
        let chained = derive("a=x>b").and_then(|config| config.with_derivations("b=y>a"));
        assert!(chained.is_err());
        assert!(
            derive("a=x>b,b=y>a")
                .err()
                .is_some_and(|e| e.contains("cycle"))
        );
    }

    #[test]
    fn owning_ancestor_follows_the_chain_to_the_first_owned_entity() {
        let config = OwnershipConfig::parse("diagrams=userId,nodes=creator")
            .and_then(|config| {
                config.with_derivations(
                    "ports=nodeId>nodes,nodes=diagramId>diagrams,pins=portId>ports,tags=itemId>plain",
                )
            })
            .expect("valid config");
        assert_eq!(
            config.owning_ancestor("pins"),
            Some(OwningAncestor {
                via: vec![("pins", "portId"), ("ports", "nodeId")],
                entity: "nodes",
                owner_field: "creator",
            })
        );
        assert_eq!(
            config.owning_ancestor("diagrams"),
            Some(OwningAncestor {
                via: vec![],
                entity: "diagrams",
                owner_field: "userId",
            })
        );
        assert_eq!(config.owning_ancestor("tags"), None);
        assert_eq!(config.owning_ancestor("plain"), None);
    }

    #[test]
    fn test_filter_neq_deserialization() {
        let filter_json = json!({"field": "category", "op": "neq", "value": "furniture"});
        let filter: Filter = serde_json::from_value(filter_json).expect("should deserialize");
        assert_eq!(filter.field, "category");
        assert_eq!(filter.op, FilterOp::Neq);
        assert_eq!(filter.value, json!("furniture"));
    }

    #[test]
    fn test_filter_neq_matches() {
        let filter = Filter::new("category".to_string(), FilterOp::Neq, json!("furniture"));
        assert!(filter.matches(&json!("electronics")));
        assert!(!filter.matches(&json!("furniture")));
    }
}
