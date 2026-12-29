// Copyright 2025-2026 LabOverWire. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

use super::Database;
use super::crud::{ReadAccess, VisibleChildren};
use mqdb_core::entity::Entity;
use mqdb_core::error::{Error, Result};
use mqdb_core::index::IndexManager;
use mqdb_core::keys;
use mqdb_core::query::{RangeBound, compare_by_sort};
use mqdb_core::types::{
    Filter, FilterOp, MAX_FILTERS, MAX_SORT_FIELDS, OwnershipConfig, Pagination, SortOrder,
};
use serde_json::Value;
use std::cmp::Ordering;
use std::collections::BinaryHeap;
use std::future::Future;
use std::pin::Pin;

type RangeBounds = (String, Option<RangeBound>, Option<RangeBound>);

struct RankedRow<'a> {
    sort: &'a [SortOrder],
    scan_position: usize,
    row: Value,
}

impl Ord for RankedRow<'_> {
    fn cmp(&self, other: &Self) -> Ordering {
        compare_by_sort(&self.row, &other.row, self.sort)
            .then(self.scan_position.cmp(&other.scan_position))
    }
}

impl PartialOrd for RankedRow<'_> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for RankedRow<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for RankedRow<'_> {}

enum RowSink<'a> {
    First {
        limit: usize,
        rows: Vec<Value>,
    },
    Best {
        sort: &'a [SortOrder],
        capacity: usize,
        scanned: usize,
        kept: BinaryHeap<RankedRow<'a>>,
    },
}

impl<'a> RowSink<'a> {
    fn best(sort: &'a [SortOrder], capacity: usize) -> Self {
        Self::Best {
            sort,
            capacity,
            scanned: 0,
            kept: BinaryHeap::new(),
        }
    }

    fn is_full(&self) -> bool {
        match self {
            Self::First { limit, rows } => rows.len() >= *limit,
            Self::Best { capacity, .. } => *capacity == 0,
        }
    }

    fn offer(&mut self, row: Value) {
        match self {
            Self::First { rows, .. } => rows.push(row),
            Self::Best {
                sort,
                capacity,
                scanned,
                kept,
            } => {
                let candidate = RankedRow {
                    sort,
                    scan_position: *scanned,
                    row,
                };
                *scanned += 1;
                if kept.len() < *capacity {
                    kept.push(candidate);
                } else if let Some(mut worst) = kept.peek_mut()
                    && candidate < *worst
                {
                    *worst = candidate;
                }
            }
        }
    }

    fn into_rows(self) -> Vec<Value> {
        match self {
            Self::First { rows, .. } => rows,
            Self::Best { kept, .. } => kept
                .into_sorted_vec()
                .into_iter()
                .map(|ranked| ranked.row)
                .collect(),
        }
    }
}

pub(crate) struct ListQuery {
    pub(crate) entity: String,
    pub(crate) filters: Vec<Filter>,
    pub(crate) sort: Vec<SortOrder>,
    pub(crate) pagination: Option<Pagination>,
    pub(crate) includes: Vec<String>,
    pub(crate) projection: Option<Vec<String>>,
}

pub(crate) enum RowScope<'a> {
    All,
    VisibleChildren(VisibleChildren<'a>),
}

impl RowScope<'_> {
    fn is_all(&self) -> bool {
        matches!(self, Self::All)
    }

    fn admits(&mut self, db: &Database, row: &Value) -> Result<bool> {
        match self {
            Self::All => Ok(true),
            Self::VisibleChildren(children) => children.admits(db, row),
        }
    }
}

impl Database {
    /// # Errors
    /// Returns an error if scanning, filtering, or deserialization fails.
    #[tracing::instrument(skip(self, filters, sort, pagination, includes, projection), fields(entity = %entity_name))]
    pub async fn list(
        &self,
        entity_name: String,
        filters: Vec<Filter>,
        sort: Vec<SortOrder>,
        pagination: Option<Pagination>,
        includes: Vec<String>,
        projection: Option<Vec<String>>,
    ) -> Result<Vec<Value>> {
        self.validate_list_fields(&entity_name, &filters, &sort, projection.as_deref())
            .await?;

        self.list_core(entity_name, filters, sort, pagination, includes, projection)
            .await
    }

    /// # Errors
    /// Returns an error if any filter, sort, or projection field does not exist in the schema.
    pub(crate) async fn validate_list_fields(
        &self,
        entity_name: &str,
        filters: &[Filter],
        sort: &[SortOrder],
        projection: Option<&[String]>,
    ) -> Result<()> {
        let schema_registry = self.schema_registry.read().await;
        if !filters.is_empty() {
            let fields: Vec<&str> = filters.iter().map(|f| f.field.as_str()).collect();
            schema_registry.validate_fields_exist(entity_name, &fields, "filter")?;
        }
        if !sort.is_empty() {
            let fields: Vec<&str> = sort.iter().map(|s| s.field.as_str()).collect();
            schema_registry.validate_fields_exist(entity_name, &fields, "sort")?;
        }
        if let Some(fields) = projection {
            let field_refs: Vec<&str> = fields.iter().map(String::as_str).collect();
            schema_registry.validate_fields_exist(entity_name, &field_refs, "projection")?;
        }
        Ok(())
    }

    /// # Errors
    /// Returns an error if scanning, filtering, or deserialization fails.
    pub(crate) async fn list_core(
        &self,
        entity_name: String,
        filters: Vec<Filter>,
        sort: Vec<SortOrder>,
        pagination: Option<Pagination>,
        includes: Vec<String>,
        projection: Option<Vec<String>>,
    ) -> Result<Vec<Value>> {
        let ownership = OwnershipConfig::default();
        let access = ReadAccess {
            sender: None,
            ownership: &ownership,
        };
        self.list_scoped(
            ListQuery {
                entity: entity_name,
                filters,
                sort,
                pagination,
                includes,
                projection,
            },
            RowScope::All,
            &access,
        )
        .await
    }

    /// # Errors
    /// Returns an error if scanning, filtering, or deserialization fails.
    pub(crate) async fn list_scoped(
        &self,
        query: ListQuery,
        mut scope: RowScope<'_>,
        access: &ReadAccess<'_>,
    ) -> Result<Vec<Value>> {
        let ListQuery {
            entity: entity_name,
            filters,
            sort,
            pagination,
            includes,
            projection,
        } = query;
        if filters.len() > MAX_FILTERS {
            return Err(Error::Validation(format!(
                "too many filters: {} exceeds maximum of {MAX_FILTERS}",
                filters.len()
            )));
        }
        if sort.len() > MAX_SORT_FIELDS {
            return Err(Error::Validation(format!(
                "too many sort fields: {} exceeds maximum of {MAX_SORT_FIELDS}",
                sort.len()
            )));
        }

        let mut paginated = if filters.is_empty() && sort.is_empty() {
            self.list_with_early_pagination(&entity_name, pagination.as_ref(), &mut scope)?
        } else {
            let sink = self.list_sink(&sort, pagination.as_ref(), filters.is_empty());
            let results = if filters.is_empty() {
                self.collect_rows(&entity_name, &[], sink, &mut scope)?
            } else {
                self.list_with_filters(&entity_name, &filters, sink, &mut scope)
                    .await?
            };
            self.apply_pagination(&results, pagination.as_ref())
        };

        if !includes.is_empty() {
            for entity in &mut paginated {
                self.load_includes(entity, &entity_name, &includes, access)
                    .await?;
            }
        }

        Ok(if let Some(ref fields) = projection {
            paginated
                .into_iter()
                .map(|e| mqdb_core::types::project_fields(e, fields))
                .collect()
        } else {
            paginated
        })
    }

    fn list_with_early_pagination(
        &self,
        entity_name: &str,
        pagination: Option<&Pagination>,
        scope: &mut RowScope<'_>,
    ) -> Result<Vec<Value>> {
        let requested_limit = pagination.map_or(usize::MAX, |p| p.limit);
        let limit = self
            .config
            .max_list_results
            .map_or(requested_limit, |max| requested_limit.min(max));
        let offset = pagination.map_or(0, |p| p.offset);
        let prefix = format!("data/{entity_name}/");
        let batch_size = if scope.is_all() {
            offset.saturating_add(limit).min(1000)
        } else {
            1000
        };

        let mut results = Vec::new();
        let mut after_key: Option<Vec<u8>> = None;
        let mut skipped = 0;

        loop {
            let items = self.storage.prefix_scan_batch(
                prefix.as_bytes(),
                batch_size,
                after_key.as_deref(),
            )?;
            if items.is_empty() {
                break;
            }
            for (key, value) in &items {
                if !scope.is_all()
                    && !scope.admits(self, &Self::row_json(entity_name, key, value)?)?
                {
                    continue;
                }
                if skipped < offset {
                    skipped += 1;
                    continue;
                }
                if results.len() >= limit {
                    return Ok(results);
                }
                results.push(Self::row_json(entity_name, key, value)?);
            }
            if items.len() < batch_size {
                break;
            }
            after_key = items.last().map(|(k, _)| k.clone());
        }
        Ok(results)
    }

    fn list_sink<'s>(
        &self,
        sort: &'s [SortOrder],
        pagination: Option<&Pagination>,
        unfiltered: bool,
    ) -> RowSink<'s> {
        let list_cap = self.config.max_list_results.unwrap_or(usize::MAX);
        if sort.is_empty() {
            return RowSink::First {
                limit: list_cap,
                rows: Vec::new(),
            };
        }
        let scan_cap = if unfiltered {
            list_cap.min(self.config.max_sort_buffer)
        } else {
            list_cap
        };
        let requested_end = pagination.map_or(usize::MAX, |p| p.offset.saturating_add(p.limit));
        RowSink::best(sort, requested_end.min(scan_cap))
    }

    fn row_json(entity_name: &str, key: &[u8], value: &[u8]) -> Result<Value> {
        let (_, id) = keys::decode_data_key(key)?;
        let entity = Entity::deserialize(entity_name.to_string(), id, value)?;
        Ok(entity.to_json())
    }

    async fn list_with_filters(
        &self,
        entity_name: &str,
        filters: &[Filter],
        sink: RowSink<'_>,
        scope: &mut RowScope<'_>,
    ) -> Result<Vec<Value>> {
        let index_manager = self.index_manager.read().await;

        for filter in filters {
            if filter.op == FilterOp::Eq
                && index_manager.is_field_indexed(entity_name, &filter.field)
            {
                let value_bytes = keys::encode_value_for_index(&filter.value)?;
                let ids = index_manager.lookup_by_field(
                    &self.storage,
                    entity_name,
                    &filter.field,
                    &value_bytes,
                )?;
                return if ids.is_empty() {
                    Ok(vec![])
                } else {
                    self.list_from_index_ids(
                        entity_name,
                        &ids,
                        filters,
                        sink,
                        scope,
                        &index_manager,
                    )
                    .await
                };
            }
        }

        if let Some((field, lower, upper)) =
            Self::collect_range_bounds(filters, |f| index_manager.is_field_indexed(entity_name, f))?
        {
            let ids = index_manager.lookup_by_range(
                &self.storage,
                entity_name,
                &field,
                lower.as_ref().map(|(v, inc)| (v.as_slice(), *inc)),
                upper.as_ref().map(|(v, inc)| (v.as_slice(), *inc)),
            )?;
            if !ids.is_empty() {
                return self
                    .list_from_index_ids(entity_name, &ids, filters, sink, scope, &index_manager)
                    .await;
            }
        }

        self.collect_rows(entity_name, filters, sink, scope)
    }

    fn collect_range_bounds(
        filters: &[Filter],
        is_indexed: impl Fn(&str) -> bool,
    ) -> Result<Option<RangeBounds>> {
        let range_field = filters
            .iter()
            .find(|f| f.op.is_range() && is_indexed(&f.field))
            .map(|f| f.field.clone());

        let Some(field) = range_field else {
            return Ok(None);
        };

        let (lower, upper, _) = mqdb_core::query::collect_range_bounds(filters, &field)?;

        Ok(Some((field, lower, upper)))
    }

    async fn list_from_index_ids(
        &self,
        entity_name: &str,
        ids: &[String],
        filters: &[Filter],
        mut sink: RowSink<'_>,
        scope: &mut RowScope<'_>,
        index_manager: &IndexManager,
    ) -> Result<Vec<Value>> {
        let indexed_fields = index_manager
            .get_indexed_fields(entity_name)
            .map_or(&[][..], Vec::as_slice);
        for id in ids {
            if sink.is_full() {
                break;
            }
            match self
                .read(entity_name.to_string(), id.clone(), vec![], None)
                .await
            {
                Ok(entity_data) => {
                    if Self::matches_filters(&entity_data, filters)
                        && scope.admits(self, &entity_data)?
                    {
                        sink.offer(entity_data);
                    }
                }
                Err(Error::NotFound { .. }) => {
                    match self.purge_stale_index_entries(entity_name, id, indexed_fields) {
                        Ok(0) => tracing::debug!(
                            entity = entity_name,
                            id = %id,
                            "stale index entry resolved by concurrent re-create",
                        ),
                        Ok(removed) => tracing::info!(
                            entity = entity_name,
                            id = %id,
                            removed,
                            "self-healed stale index entries pointing to deleted row",
                        ),
                        Err(err) => tracing::warn!(
                            entity = entity_name,
                            id = %id,
                            error = %err,
                            "failed to purge stale index entries",
                        ),
                    }
                }
                Err(e) => return Err(e),
            }
        }
        Ok(sink.into_rows())
    }

    fn purge_stale_index_entries(
        &self,
        entity_name: &str,
        id: &str,
        indexed_fields: &[String],
    ) -> Result<usize> {
        let data_key = keys::encode_data_key(entity_name, id);
        if self.storage.get(&data_key)?.is_some() {
            return Ok(0);
        }

        let mut entity_index_prefix =
            Vec::with_capacity(keys::INDEX_PREFIX.len() + 1 + entity_name.len() + 1);
        entity_index_prefix.extend_from_slice(keys::INDEX_PREFIX);
        entity_index_prefix.push(keys::SEPARATOR);
        entity_index_prefix.extend_from_slice(entity_name.as_bytes());
        entity_index_prefix.push(keys::SEPARATOR);

        let mut id_suffix = Vec::with_capacity(1 + id.len());
        id_suffix.push(keys::SEPARATOR);
        id_suffix.extend_from_slice(id.as_bytes());

        let candidate_keys = self.storage.prefix_scan_keys(&entity_index_prefix)?;
        let mut batch = self.storage.batch();
        let mut removed = 0usize;
        for key in candidate_keys {
            if key.ends_with(&id_suffix)
                && self.index_key_is_stale(
                    entity_name,
                    &key,
                    &key[entity_index_prefix.len()..],
                    indexed_fields,
                )?
            {
                batch.remove(key);
                removed += 1;
            }
        }
        if removed > 0 {
            batch.commit()?;
        }
        Ok(removed)
    }

    fn index_key_is_stale(
        &self,
        entity_name: &str,
        key: &[u8],
        key_rest: &[u8],
        indexed_fields: &[String],
    ) -> Result<bool> {
        let mut attributed = false;
        for field in indexed_fields {
            let Some(value_and_id) = key_rest
                .strip_prefix(field.as_bytes())
                .and_then(|rest| rest.strip_prefix(&[keys::SEPARATOR]))
            else {
                continue;
            };
            attributed = true;
            for (at, _) in value_and_id
                .iter()
                .enumerate()
                .filter(|(_, byte)| **byte == keys::SEPARATOR)
            {
                if let Ok(candidate) = std::str::from_utf8(&value_and_id[at + 1..])
                    && IndexManager::record_holds_key(
                        &self.storage,
                        entity_name,
                        field,
                        candidate,
                        key,
                    )?
                {
                    return Ok(false);
                }
            }
        }
        Ok(attributed)
    }

    /// # Errors
    /// Returns an error if cursor initialization or field validation fails.
    pub async fn cursor(
        &self,
        entity_name: String,
        filters: Vec<Filter>,
        sort: Vec<SortOrder>,
    ) -> Result<crate::cursor::Cursor> {
        {
            let schema_registry = self.schema_registry.read().await;
            if !filters.is_empty() {
                let fields: Vec<&str> = filters.iter().map(|f| f.field.as_str()).collect();
                schema_registry.validate_fields_exist(&entity_name, &fields, "filter")?;
            }
            if !sort.is_empty() {
                let fields: Vec<&str> = sort.iter().map(|s| s.field.as_str()).collect();
                schema_registry.validate_fields_exist(&entity_name, &fields, "sort")?;
            }
        }
        crate::cursor::Cursor::new(
            entity_name,
            &self.storage,
            filters,
            sort,
            self.config.max_cursor_buffer,
            self.config.max_sort_buffer,
        )
    }

    pub(super) fn scan_filtered_entities(
        &self,
        entity_name: &str,
        filters: &[Filter],
        max_results: usize,
        scope: &mut RowScope<'_>,
    ) -> Result<Vec<Value>> {
        let sink = RowSink::First {
            limit: max_results,
            rows: Vec::new(),
        };
        self.collect_rows(entity_name, filters, sink, scope)
    }

    fn collect_rows(
        &self,
        entity_name: &str,
        filters: &[Filter],
        mut sink: RowSink<'_>,
        scope: &mut RowScope<'_>,
    ) -> Result<Vec<Value>> {
        let prefix = format!("data/{entity_name}/");
        let items = self.storage.prefix_scan(prefix.as_bytes())?;
        for (key, value) in items {
            if sink.is_full() {
                break;
            }
            let (_, id) = keys::decode_data_key(&key)?;
            let entity = Entity::deserialize(entity_name.to_string(), id, &value)?;
            let entity_data = entity.to_json();
            if Self::matches_filters(&entity_data, filters) && scope.admits(self, &entity_data)? {
                sink.offer(entity_data);
            }
        }
        Ok(sink.into_rows())
    }

    fn apply_pagination(&self, results: &[Value], pagination: Option<&Pagination>) -> Vec<Value> {
        let offset = pagination.map_or(0, |p| p.offset);
        let limit = pagination.map_or(usize::MAX, |p| p.limit);
        let requested_end = offset.saturating_add(limit).min(results.len());

        let final_end = if let Some(max) = self.config.max_list_results {
            if requested_end > max {
                tracing::warn!(
                    "list operation would exceed max_list_results limit of {}, truncating",
                    max
                );
                max.min(results.len())
            } else {
                requested_end
            }
        } else {
            requested_end
        };

        results
            .get(offset..final_end)
            .map_or_else(Vec::new, <[Value]>::to_vec)
    }

    pub(super) fn matches_filters(entity: &Value, filters: &[Filter]) -> bool {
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

    pub(super) fn load_includes<'a>(
        &'a self,
        entity: &'a mut Value,
        entity_name: &'a str,
        includes: &'a [String],
        access: &'a ReadAccess<'a>,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + 'a + Send>> {
        Box::pin(async move {
            let registry = self.relationship_registry.read().await;

            for include_field in includes {
                if let Some(rel) = registry.get(entity_name, include_field)
                    && let Some(related_id) = entity.get(&rel.field_suffix).and_then(Value::as_str)
                {
                    let related_id = related_id.to_string();
                    match self
                        .readable_record(&rel.target_entity, &related_id, access)
                        .await?
                    {
                        Some(related_entity) => {
                            if let Value::Object(obj) = entity {
                                obj.insert(rel.field.clone(), related_entity);
                            }
                        }
                        None => {
                            tracing::debug!(
                                "related entity not included: {}/{related_id}",
                                rel.target_entity
                            );
                        }
                    }
                }
            }

            Ok(())
        })
    }
}

#[cfg(test)]
mod stale_index_tests {
    use super::Database;
    use mqdb_core::keys;
    use mqdb_core::types::{Filter, FilterOp, ScopeConfig};
    use serde_json::json;
    use tempfile::TempDir;

    async fn test_db() -> (TempDir, Database) {
        let tmp = TempDir::new().unwrap();
        let db = Database::open_without_background_tasks(tmp.path())
            .await
            .unwrap();
        (tmp, db)
    }

    #[tokio::test]
    async fn second_add_index_keeps_first_field_indexed() {
        let (tmp, db) = test_db().await;
        db.add_index("users".to_string(), vec!["email".to_string()])
            .await
            .unwrap();
        db.add_index("users".to_string(), vec!["username".to_string()])
            .await
            .unwrap();

        db.create(
            "users".to_string(),
            json!({ "id": "u1", "email": "a@x.com", "username": "alice" }),
            None,
            None,
            None,
            &ScopeConfig::default(),
        )
        .await
        .unwrap();

        let email_value = keys::encode_value_for_index(&json!("a@x.com")).unwrap();
        let email_key = keys::encode_index_key("users", "email", &email_value, "u1");
        assert!(
            db.storage.get(&email_key).unwrap().is_some(),
            "first indexed field must remain indexed after a second add_index"
        );

        let username_value = keys::encode_value_for_index(&json!("alice")).unwrap();
        let username_key = keys::encode_index_key("users", "username", &username_value, "u1");
        assert!(
            db.storage.get(&username_key).unwrap().is_some(),
            "second indexed field must be indexed"
        );
        drop(tmp);
    }

    #[tokio::test]
    async fn list_purges_stale_index_entry_for_missing_row() {
        let (tmp, db) = test_db().await;
        db.add_index("users".to_string(), vec!["email".to_string()])
            .await
            .unwrap();

        let scope = ScopeConfig::default();
        db.create(
            "users".to_string(),
            json!({ "id": "real", "email": "real@x.com" }),
            None,
            None,
            None,
            &scope,
        )
        .await
        .unwrap();

        let ghost_value = keys::encode_value_for_index(&json!("ghost@x.com")).unwrap();
        let ghost_key = keys::encode_index_key("users", "email", &ghost_value, "ghost");
        let mut batch = db.storage.batch();
        batch.insert(ghost_key.clone(), Vec::new());
        batch.commit().unwrap();

        assert!(
            db.storage.get(&ghost_key).unwrap().is_some(),
            "ghost index entry should exist before list",
        );

        let results = db
            .list(
                "users".to_string(),
                vec![Filter {
                    field: "email".to_string(),
                    op: FilterOp::Eq,
                    value: json!("ghost@x.com"),
                }],
                vec![],
                None,
                vec![],
                None,
            )
            .await
            .unwrap();
        assert!(results.is_empty(), "stale index must not return rows");

        assert!(
            db.storage.get(&ghost_key).unwrap().is_none(),
            "ghost index entry must be purged by self-heal",
        );

        let real_value = keys::encode_value_for_index(&json!("real@x.com")).unwrap();
        let real_key = keys::encode_index_key("users", "email", &real_value, "real");
        assert!(
            db.storage.get(&real_key).unwrap().is_some(),
            "live index entry must survive self-heal",
        );
        drop(tmp);
    }

    #[tokio::test]
    async fn purge_keeps_the_index_entry_of_a_live_id_ending_in_the_purged_id() {
        let (tmp, db) = test_db().await;
        db.add_index("items".to_string(), vec!["tag".to_string()])
            .await
            .unwrap();
        db.restore_record("items".to_string(), json!({ "id": "a/b", "tag": "x" }))
            .await
            .unwrap();

        let live_value = keys::encode_value_for_index(&json!("x")).unwrap();
        let live_key = keys::encode_index_key("items", "tag", &live_value, "a/b");
        let stale_value = keys::encode_value_for_index(&json!("y")).unwrap();
        let stale_key = keys::encode_index_key("items", "tag", &stale_value, "b");
        let mut batch = db.storage.batch();
        batch.insert(stale_key.clone(), Vec::new());
        batch.commit().unwrap();

        assert_eq!(
            db.purge_stale_index_entries("items", "b", &["tag".to_string()])
                .unwrap(),
            1
        );
        assert!(db.storage.get(&stale_key).unwrap().is_none());
        assert!(
            db.storage.get(&live_key).unwrap().is_some(),
            "the entry of a/b must survive a purge of b"
        );
        drop(tmp);
    }

    #[tokio::test]
    async fn list_purge_keeps_the_live_entry_of_an_indexed_field_with_a_slash() {
        let (tmp, db) = test_db().await;
        db.add_index("items".to_string(), vec!["tag".to_string()])
            .await
            .unwrap();
        db.add_index("items".to_string(), vec!["f/g".to_string()])
            .await
            .unwrap();
        db.restore_record("items".to_string(), json!({ "id": "a/b", "f/g": "v" }))
            .await
            .unwrap();

        let live_value = keys::encode_value_for_index(&json!("v")).unwrap();
        let live_key = keys::encode_index_key("items", "f/g", &live_value, "a/b");
        let stale_value = keys::encode_value_for_index(&json!("x")).unwrap();
        let stale_key = keys::encode_index_key("items", "tag", &stale_value, "b");
        let mut batch = db.storage.batch();
        batch.insert(stale_key.clone(), Vec::new());
        batch.commit().unwrap();

        let rows = db
            .list(
                "items".to_string(),
                vec![Filter {
                    field: "tag".to_string(),
                    op: FilterOp::Eq,
                    value: json!("x"),
                }],
                vec![],
                None,
                vec![],
                None,
            )
            .await
            .unwrap();
        assert!(rows.is_empty());
        assert!(db.storage.get(&stale_key).unwrap().is_none());
        assert!(
            db.storage.get(&live_key).unwrap().is_some(),
            "the f/g entry of a/b must survive a purge of b"
        );
        drop(tmp);
    }

    #[tokio::test]
    async fn purge_removes_a_stale_entry_whose_tail_names_a_record_holding_another_value() {
        let (tmp, db) = test_db().await;
        db.add_index("items".to_string(), vec!["tag".to_string()])
            .await
            .unwrap();
        db.restore_record("items".to_string(), json!({ "id": "y/b", "tag": "q" }))
            .await
            .unwrap();

        let stale_value = keys::encode_value_for_index(&json!("x/y")).unwrap();
        let stale_key = keys::encode_index_key("items", "tag", &stale_value, "b");
        let mut batch = db.storage.batch();
        batch.insert(stale_key.clone(), Vec::new());
        batch.commit().unwrap();

        assert_eq!(
            db.purge_stale_index_entries("items", "b", &["tag".to_string()])
                .unwrap(),
            1
        );
        assert!(db.storage.get(&stale_key).unwrap().is_none());
        let live_value = keys::encode_value_for_index(&json!("q")).unwrap();
        let live_key = keys::encode_index_key("items", "tag", &live_value, "y/b");
        assert!(db.storage.get(&live_key).unwrap().is_some());
        drop(tmp);
    }

    #[tokio::test]
    async fn list_heals_a_stale_unique_entry_whose_tail_names_a_live_id() {
        let (tmp, db) = test_db().await;
        db.add_index("items".to_string(), vec!["tag".to_string()])
            .await
            .unwrap();
        db.add_unique_constraint("items".to_string(), vec!["tag".to_string()])
            .await
            .unwrap();
        db.restore_record("items".to_string(), json!({ "id": "x/b", "tag": "q" }))
            .await
            .unwrap();

        let stale_value = keys::encode_value_for_index(&json!("x")).unwrap();
        let stale_key = keys::encode_index_key("items", "tag", &stale_value, "b");
        let mut batch = db.storage.batch();
        batch.insert(stale_key.clone(), Vec::new());
        batch.commit().unwrap();

        let rows = db
            .list(
                "items".to_string(),
                vec![Filter {
                    field: "tag".to_string(),
                    op: FilterOp::Eq,
                    value: json!("x"),
                }],
                vec![],
                None,
                vec![],
                None,
            )
            .await
            .unwrap();
        assert!(rows.is_empty());
        assert!(
            db.storage.get(&stale_key).unwrap().is_none(),
            "the stale entry of b must be purged although x/b is a live id"
        );

        db.create(
            "items".to_string(),
            json!({ "id": "c", "tag": "x" }),
            None,
            None,
            None,
            &ScopeConfig::default(),
        )
        .await
        .expect("tag x is free once the stale entry is purged");
        drop(tmp);
    }

    #[tokio::test]
    async fn purge_skips_when_row_was_recreated_before_heal() {
        let (tmp, db) = test_db().await;
        db.add_index("users".to_string(), vec!["email".to_string()])
            .await
            .unwrap();

        let scope = ScopeConfig::default();
        db.create(
            "users".to_string(),
            json!({ "id": "ghost", "email": "ghost@x.com" }),
            None,
            None,
            None,
            &scope,
        )
        .await
        .unwrap();

        let stray_value = keys::encode_value_for_index(&json!("stray@x.com")).unwrap();
        let stray_key = keys::encode_index_key("users", "email", &stray_value, "ghost");
        let mut batch = db.storage.batch();
        batch.insert(stray_key.clone(), Vec::new());
        batch.commit().unwrap();

        let removed = db
            .purge_stale_index_entries("users", "ghost", &["email".to_string()])
            .unwrap();
        assert_eq!(removed, 0, "must not purge when data row still exists");
        assert!(
            db.storage.get(&stray_key).unwrap().is_some(),
            "stray entry must remain when row exists (race-safe)",
        );
        drop(tmp);
    }
}

#[cfg(test)]
mod numeric_index_migration_tests {
    use super::Database;
    use mqdb_core::keys;
    use mqdb_core::types::{Filter, FilterOp, ScopeConfig};
    use serde_json::{Value, json};
    use tempfile::TempDir;

    async fn ids(db: &Database, filters: Vec<Filter>) -> Vec<String> {
        let rows = db
            .list("items".into(), filters, vec![], None, vec![], None)
            .await
            .unwrap();
        let mut ids: Vec<String> = rows
            .iter()
            .filter_map(|r| r["id"].as_str().map(String::from))
            .collect();
        ids.sort();
        ids
    }

    #[tokio::test]
    async fn opening_a_database_with_legacy_numeric_keys_rewrites_them() {
        let tmp = TempDir::new().unwrap();
        let tags: Vec<Value> = serde_json::from_str("[1, 0.5, -0.0, 3, \"x\", 1.5]").unwrap();
        {
            let db = Database::open_without_background_tasks(tmp.path())
                .await
                .unwrap();
            db.add_index("items".into(), vec!["tag".into()])
                .await
                .unwrap();
            let mut batch = db.storage.batch();
            for (i, tag) in tags.iter().enumerate() {
                let id = format!("r{i}");
                db.create(
                    "items".into(),
                    json!({ "id": id, "tag": tag }),
                    None,
                    None,
                    None,
                    &ScopeConfig::default(),
                )
                .await
                .unwrap();
                let current = keys::encode_value_for_index(tag).unwrap();
                let legacy = keys::encode_value_exact(tag).unwrap();
                batch.remove(keys::encode_index_key("items", "tag", &current, &id));
                batch.insert(
                    keys::encode_index_key("items", "tag", &legacy, &id),
                    Vec::new(),
                );
            }
            batch.remove(keys::encode_meta_key(keys::INDEX_KEY_FORMAT_NAME));
            batch.commit().unwrap();
            assert_eq!(
                ids(
                    &db,
                    vec![
                        Filter::new("tag".into(), FilterOp::Gte, json!(0.75)),
                        Filter::new("tag".into(), FilterOp::Lte, json!(2)),
                    ],
                )
                .await,
                vec!["r5"]
            );
        }

        let db = Database::open_without_background_tasks(tmp.path())
            .await
            .unwrap();
        let filters = || {
            vec![
                Filter::new("tag".into(), FilterOp::Gte, json!(-0.0)),
                Filter::new("tag".into(), FilterOp::Lt, json!(3.5)),
            ]
        };
        assert_eq!(
            ids(&db, filters()).await,
            vec!["r0", "r1", "r2", "r3", "r5"]
        );
        assert_eq!(
            ids(
                &db,
                vec![
                    Filter::new("tag".into(), FilterOp::Gte, json!(0.75)),
                    Filter::new("tag".into(), FilterOp::Lte, json!(2)),
                ],
            )
            .await,
            vec!["r0", "r5"]
        );
    }

    #[tokio::test]
    async fn a_lower_index_key_format_reruns_the_numeric_key_migration_on_open() {
        let tmp = TempDir::new().unwrap();
        {
            let db = Database::open_without_background_tasks(tmp.path())
                .await
                .unwrap();
            db.add_index("items".into(), vec!["tag".into()])
                .await
                .unwrap();
            for (id, tag) in [("r0", json!(1)), ("r2", json!(6))] {
                db.create(
                    "items".into(),
                    json!({ "id": id, "tag": tag }),
                    None,
                    None,
                    None,
                    &ScopeConfig::default(),
                )
                .await
                .unwrap();
            }
            let updated = mqdb_core::entity::Entity::new(
                "items".into(),
                "r0".into(),
                json!({ "id": "r0", "tag": 7 }),
            );
            let mut batch = db.storage.batch();
            batch.remove(keys::encode_index_key(
                "items",
                "tag",
                &keys::encode_value_for_index(&json!(1)).unwrap(),
                "r0",
            ));
            batch.insert(updated.key(), updated.serialize().unwrap());
            batch.insert(
                keys::encode_index_key(
                    "items",
                    "tag",
                    &keys::encode_value_exact(&json!(7)).unwrap(),
                    "r0",
                ),
                Vec::new(),
            );
            batch.insert(
                keys::encode_meta_key(keys::INDEX_KEY_FORMAT_NAME),
                b"0".to_vec(),
            );
            batch.commit().unwrap();
        }

        let db = Database::open_without_background_tasks(tmp.path())
            .await
            .unwrap();
        assert_eq!(
            ids(&db, vec![Filter::new("tag".into(), FilterOp::Gt, json!(5))]).await,
            vec!["r0", "r2"]
        );
    }

    #[tokio::test]
    async fn legacy_keys_of_an_index_never_persisted_return_each_record_once() {
        let tmp = TempDir::new().unwrap();
        {
            let db = Database::open_without_background_tasks(tmp.path())
                .await
                .unwrap();
            for (id, tag) in [("r0", json!(7)), ("r1", json!(2))] {
                db.create(
                    "items".into(),
                    json!({ "id": id, "tag": tag }),
                    None,
                    None,
                    None,
                    &ScopeConfig::default(),
                )
                .await
                .unwrap();
            }
            let mut batch = db.storage.batch();
            for (id, tag) in [("r0", json!(7)), ("r1", json!(2))] {
                batch.insert(
                    keys::encode_index_key(
                        "items",
                        "tag",
                        &keys::encode_value_exact(&tag).unwrap(),
                        id,
                    ),
                    Vec::new(),
                );
            }
            batch.remove(keys::encode_meta_key(keys::INDEX_KEY_FORMAT_NAME));
            batch.commit().unwrap();
        }
        let db = Database::open_without_background_tasks(tmp.path())
            .await
            .unwrap();
        db.add_index("items".into(), vec!["tag".into()])
            .await
            .unwrap();
        assert_eq!(
            ids(&db, vec![Filter::new("tag".into(), FilterOp::Gt, json!(0))]).await,
            vec!["r0", "r1"]
        );
    }
}
