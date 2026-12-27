// Copyright 2025-2026 LabOverWire. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

use super::{
    CountOptions, FilterJs, JsValue, ListOptions, SortOrderJs, WasmDatabase, wasm_bindgen,
};
use mqdb_core::keys::{WASM_INDEX_PREFIX, encode_value_for_index};
use mqdb_core::query::{
    IndexKeyIds, RangeBound, build_index_key, build_range_keys, collect_range_bounds,
    index_field_prefix, index_key_ids, index_value_in_range, nests_under, upper_bound_ranges,
};
use mqdb_core::{Filter, FilterOp};
use std::collections::HashSet;

const MAX_FILTERS: usize = mqdb_core::types::MAX_FILTERS;
const MAX_SORT_FIELDS: usize = mqdb_core::types::MAX_SORT_FIELDS;
const MAX_LIST_RESULTS: usize = mqdb_core::types::MAX_LIST_RESULTS;

pub(crate) struct IndexCandidate<'k> {
    key: &'k [u8],
    id: String,
    verify: bool,
}

impl IndexCandidate<'_> {
    pub(crate) fn data_key(&self, entity: &str) -> Vec<u8> {
        mqdb_core::keys::encode_data_key(entity, &self.id)
    }

    pub(crate) fn id(&self) -> &str {
        &self.id
    }

    pub(crate) fn needs_record(&self) -> bool {
        self.verify
    }

    fn holds(&self, entity: &str, fields: &[String], record: &serde_json::Value) -> bool {
        !self.verify
            || build_index_key(entity, &self.id, fields, record, WASM_INDEX_PREFIX)
                .ok()
                .flatten()
                .is_some_and(|key| key == self.key)
    }

    pub(crate) fn record(
        &self,
        entity: &str,
        fields: &[String],
        data: Option<Vec<u8>>,
    ) -> Result<Option<serde_json::Value>, JsValue> {
        let Some(data) = data else {
            return Ok(None);
        };
        let parsed: serde_json::Value = serde_json::from_slice(&data)
            .map_err(|e| JsValue::from_str(&format!("deserialization error: {e}")))?;
        Ok(self.holds(entity, fields, &parsed).then_some(parsed))
    }
}

pub(crate) fn index_candidates<'k>(
    entries: &'k [(Vec<u8>, Vec<u8>)],
    field_prefix: &[u8],
    value: Option<&[u8]>,
    verify_each: bool,
) -> Vec<IndexCandidate<'k>> {
    entries
        .iter()
        .flat_map(|(key, _)| match index_key_ids(key, field_prefix, value) {
            Some(IndexKeyIds::Exact(id)) => vec![IndexCandidate {
                key,
                id,
                verify: verify_each,
            }],
            Some(IndexKeyIds::Ambiguous(ids)) => ids
                .into_iter()
                .map(|id| IndexCandidate {
                    key,
                    id,
                    verify: true,
                })
                .collect(),
            None => Vec::new(),
        })
        .collect()
}

type ScanResult = Option<(Vec<serde_json::Value>, Vec<FilterJs>)>;

struct RangePlan {
    field: [String; 1],
    lower: Option<RangeBound>,
    upper: Option<RangeBound>,
    numeric_bounds: Vec<Filter>,
    consumed: Vec<usize>,
}

impl RangePlan {
    fn new(field: String, filters: &[FilterJs]) -> Result<Self, JsValue> {
        let core_filters: Vec<Filter> = filters.iter().map(FilterJs::to_core_filter).collect();
        let (lower, upper, consumed) = collect_range_bounds(&core_filters, &field)
            .map_err(|e| JsValue::from_str(&e.to_string()))?;
        let bound = |ops: [FilterOp; 2]| {
            consumed
                .iter()
                .rev()
                .filter_map(|i| core_filters.get(*i))
                .find(|filter| ops.contains(&filter.op))
                .cloned()
        };
        let bounds: Vec<Filter> = [
            bound([FilterOp::Gt, FilterOp::Gte]),
            bound([FilterOp::Lt, FilterOp::Lte]),
        ]
        .into_iter()
        .flatten()
        .collect();
        let numeric_bounds = if bounds.iter().all(|filter| filter.value.is_number()) {
            bounds
        } else {
            Vec::new()
        };
        Ok(Self {
            field: [field],
            lower,
            upper,
            numeric_bounds,
            consumed,
        })
    }

    fn lower(&self) -> Option<(&[u8], bool)> {
        self.lower.as_ref().map(|(v, inc)| (v.as_slice(), *inc))
    }

    fn upper(&self) -> Option<(&[u8], bool)> {
        self.upper.as_ref().map(|(v, inc)| (v.as_slice(), *inc))
    }

    fn scans(&self, entity: &str) -> Vec<(Vec<u8>, Vec<u8>)> {
        let field = &self.field[0];
        std::iter::once(build_range_keys(
            entity,
            field,
            self.lower(),
            self.upper(),
            WASM_INDEX_PREFIX,
        ))
        .chain(upper_bound_ranges(
            entity,
            field,
            self.lower(),
            self.upper(),
            WASM_INDEX_PREFIX,
        ))
        .collect()
    }

    fn admits_key(&self, candidate: &IndexCandidate<'_>, field_prefix: &[u8]) -> bool {
        index_value_in_range(
            candidate.key,
            field_prefix,
            &candidate.id,
            self.lower(),
            self.upper(),
        )
    }

    fn admits_record(&self, record: &serde_json::Value) -> bool {
        self.numeric_bounds
            .iter()
            .all(|bound| bound.matches_document(record))
    }

    fn remaining(&self, filters: &[FilterJs]) -> Vec<FilterJs> {
        filters
            .iter()
            .enumerate()
            .filter(|(i, _)| !self.consumed.contains(i))
            .map(|(_, f)| f.clone())
            .collect()
    }
}

#[wasm_bindgen(js_class = "Database")]
impl WasmDatabase {
    /// Lists records from an entity with optional filtering, sorting, and pagination.
    ///
    /// # Errors
    /// Returns an error if options are invalid or the storage operation fails.
    pub async fn list(&self, entity: String, options: JsValue) -> Result<JsValue, JsValue> {
        let opts: ListOptions = if options.is_null() || options.is_undefined() {
            ListOptions::default()
        } else {
            serde_wasm_bindgen::from_value(options)
                .map_err(|e| JsValue::from_str(&format!("invalid options: {e}")))?
        };
        Self::validate_query_limits(&opts.filters, &opts.sort)?;
        self.validate_query_fields(
            &entity,
            &opts.filters,
            &opts.sort,
            opts.projection.as_deref(),
        )?;

        let mut results = if let Some((records, remaining)) =
            self.try_index_scans_async(&entity, &opts.filters).await?
        {
            Self::apply_remaining_filters(records, &remaining)
        } else {
            self.full_scan_async(&entity, &opts.filters).await?
        };

        if !opts.sort.is_empty() {
            Self::sort_results(&mut results, &opts.sort);
        }

        if let Some(pagination) = &opts.pagination {
            let offset = pagination.offset;
            let limit = pagination.limit;
            results = results.into_iter().skip(offset).take(limit).collect();
        }
        results.truncate(MAX_LIST_RESULTS);

        if let Some(ref includes) = opts.includes {
            for result in &mut results {
                self.load_includes_async(&entity, result, includes, 0)
                    .await?;
            }
        }

        if let Some(ref projection) = opts.projection {
            results = results
                .into_iter()
                .map(|v| Self::project_fields(v, projection))
                .collect();
        }

        let json_str = serde_json::to_string(&results)
            .map_err(|e| JsValue::from_str(&format!("serialization error: {e}")))?;
        js_sys::JSON::parse(&json_str)
            .map_err(|e| JsValue::from_str(&format!("JSON parse error: {e:?}")))
    }

    /// # Errors
    /// Returns an error if options are invalid or the backend is not memory-based.
    #[wasm_bindgen(js_name = "listSync")]
    pub fn list_sync(&self, entity: &str, options: JsValue) -> Result<JsValue, JsValue> {
        let opts: ListOptions = if options.is_null() || options.is_undefined() {
            ListOptions::default()
        } else {
            serde_wasm_bindgen::from_value(options)
                .map_err(|e| JsValue::from_str(&format!("invalid options: {e}")))?
        };
        Self::validate_query_limits(&opts.filters, &opts.sort)?;
        self.validate_query_fields(
            entity,
            &opts.filters,
            &opts.sort,
            opts.projection.as_deref(),
        )?;

        let mut results =
            if let Some((records, remaining)) = self.try_index_scans_sync(entity, &opts.filters)? {
                Self::apply_remaining_filters(records, &remaining)
            } else {
                self.full_scan_sync(entity, &opts.filters)?
            };

        if !opts.sort.is_empty() {
            Self::sort_results(&mut results, &opts.sort);
        }

        if let Some(pagination) = &opts.pagination {
            let offset = pagination.offset;
            let limit = pagination.limit;
            results = results.into_iter().skip(offset).take(limit).collect();
        }
        results.truncate(MAX_LIST_RESULTS);

        if let Some(ref projection) = opts.projection {
            results = results
                .into_iter()
                .map(|v| Self::project_fields(v, projection))
                .collect();
        }

        let json_str = serde_json::to_string(&results)
            .map_err(|e| JsValue::from_str(&format!("serialization error: {e}")))?;
        js_sys::JSON::parse(&json_str)
            .map_err(|e| JsValue::from_str(&format!("JSON parse error: {e:?}")))
    }

    /// Counts records matching optional filters, using indexes when available.
    ///
    /// # Errors
    /// Returns an error if options are invalid or the storage operation fails.
    pub async fn count(&self, entity: String, options: JsValue) -> Result<usize, JsValue> {
        let opts: CountOptions = if options.is_null() || options.is_undefined() {
            CountOptions::default()
        } else {
            serde_wasm_bindgen::from_value(options)
                .map_err(|e| JsValue::from_str(&format!("invalid options: {e}")))?
        };
        Self::validate_query_limits(&opts.filters, &[])?;
        self.validate_query_fields(&entity, &opts.filters, &[], None)?;

        if opts.filters.is_empty() {
            let prefix = format!("data/{entity}/");
            let items = self.storage.prefix_scan(prefix.as_bytes()).await?;
            return Ok(items.len());
        }

        if let Some((records, remaining)) =
            self.try_index_scans_async(&entity, &opts.filters).await?
        {
            if remaining.is_empty() {
                return Ok(records.len());
            }
            return Ok(Self::apply_remaining_filters(records, &remaining).len());
        }

        let core_filters: Vec<_> = opts.filters.iter().map(FilterJs::to_core_filter).collect();
        let prefix = format!("data/{entity}/");
        let items = self.storage.prefix_scan(prefix.as_bytes()).await?;
        let mut count = 0usize;
        for (_, value) in items {
            let parsed: serde_json::Value = serde_json::from_slice(&value)
                .map_err(|e| JsValue::from_str(&format!("deserialization error: {e}")))?;
            if mqdb_core::query::matches_all_filters(&parsed, &core_filters) {
                count += 1;
            }
        }
        Ok(count)
    }

    /// # Errors
    /// Returns an error if options are invalid or the backend is not memory-based.
    #[wasm_bindgen(js_name = "countSync")]
    pub fn count_sync(&self, entity: &str, options: JsValue) -> Result<usize, JsValue> {
        let opts: CountOptions = if options.is_null() || options.is_undefined() {
            CountOptions::default()
        } else {
            serde_wasm_bindgen::from_value(options)
                .map_err(|e| JsValue::from_str(&format!("invalid options: {e}")))?
        };
        Self::validate_query_limits(&opts.filters, &[])?;
        self.validate_query_fields(entity, &opts.filters, &[], None)?;

        if opts.filters.is_empty() {
            let prefix = format!("data/{entity}/");
            let items = self.storage.prefix_scan_sync(prefix.as_bytes())?;
            return Ok(items.len());
        }

        if let Some((records, remaining)) = self.try_index_scans_sync(entity, &opts.filters)? {
            if remaining.is_empty() {
                return Ok(records.len());
            }
            return Ok(Self::apply_remaining_filters(records, &remaining).len());
        }

        let core_filters: Vec<_> = opts.filters.iter().map(FilterJs::to_core_filter).collect();
        let prefix = format!("data/{entity}/");
        let items = self.storage.prefix_scan_sync(prefix.as_bytes())?;
        let mut count = 0usize;
        for (_, value) in items {
            let parsed: serde_json::Value = serde_json::from_slice(&value)
                .map_err(|e| JsValue::from_str(&format!("deserialization error: {e}")))?;
            if mqdb_core::query::matches_all_filters(&parsed, &core_filters) {
                count += 1;
            }
        }
        Ok(count)
    }
}

impl WasmDatabase {
    fn is_equality_op(op: &str) -> bool {
        mqdb_core::FilterOp::from_js_op(op).is_some_and(|o| o.is_equality())
    }

    fn is_range_op(op: &str) -> bool {
        mqdb_core::FilterOp::from_js_op(op).is_some_and(|o| o.is_range())
    }

    pub(crate) fn apply_remaining_filters(
        records: Vec<serde_json::Value>,
        remaining: &[FilterJs],
    ) -> Vec<serde_json::Value> {
        let core_filters: Vec<_> = remaining.iter().map(FilterJs::to_core_filter).collect();
        records
            .into_iter()
            .filter(|r| mqdb_core::query::matches_all_filters(r, &core_filters))
            .collect()
    }

    pub(crate) async fn full_scan_async(
        &self,
        entity: &str,
        filters: &[FilterJs],
    ) -> Result<Vec<serde_json::Value>, JsValue> {
        let core_filters: Vec<_> = filters.iter().map(FilterJs::to_core_filter).collect();
        let prefix = format!("data/{entity}/");
        let items = self.storage.prefix_scan(prefix.as_bytes()).await?;
        let mut filtered = Vec::new();
        for (_, value) in items {
            let parsed: serde_json::Value = serde_json::from_slice(&value)
                .map_err(|e| JsValue::from_str(&format!("deserialization error: {e}")))?;
            if mqdb_core::query::matches_all_filters(&parsed, &core_filters) {
                filtered.push(parsed);
            }
        }
        Ok(filtered)
    }

    fn full_scan_sync(
        &self,
        entity: &str,
        filters: &[FilterJs],
    ) -> Result<Vec<serde_json::Value>, JsValue> {
        let core_filters: Vec<_> = filters.iter().map(FilterJs::to_core_filter).collect();
        let prefix = format!("data/{entity}/");
        let items = self.storage.prefix_scan_sync(prefix.as_bytes())?;
        let mut filtered = Vec::new();
        for (_, value) in items {
            let parsed: serde_json::Value = serde_json::from_slice(&value)
                .map_err(|e| JsValue::from_str(&format!("deserialization error: {e}")))?;
            if mqdb_core::query::matches_all_filters(&parsed, &core_filters) {
                filtered.push(parsed);
            }
        }
        Ok(filtered)
    }

    pub(crate) async fn try_index_scans_async(
        &self,
        entity: &str,
        filters: &[FilterJs],
    ) -> Result<ScanResult, JsValue> {
        if let Some(result) = self.equality_scan_async(entity, filters).await? {
            return Ok(Some(result));
        }
        if let Some(result) = self.range_scan_async(entity, filters).await? {
            return Ok(Some(result));
        }
        Ok(None)
    }

    pub(crate) fn try_index_scans_sync(
        &self,
        entity: &str,
        filters: &[FilterJs],
    ) -> Result<ScanResult, JsValue> {
        if let Some(result) = self.equality_scan_sync(entity, filters)? {
            return Ok(Some(result));
        }
        if let Some(result) = self.range_scan_sync(entity, filters)? {
            return Ok(Some(result));
        }
        Ok(None)
    }

    pub(crate) fn has_nested_index(
        &self,
        entity: &str,
        fields: &[String],
    ) -> Result<bool, JsValue> {
        let inner = self.borrow_inner()?;
        let name = fields.join("_");
        Ok(inner.indexes.get(entity).is_some_and(|index_defs| {
            index_defs.iter().any(|other| {
                let other = other.join("_");
                nests_under(&name, &other) || nests_under(&other, &name)
            })
        }))
    }

    fn find_equality_index<'a>(
        &self,
        entity: &str,
        filters: &'a [FilterJs],
    ) -> Result<Option<(usize, &'a FilterJs)>, JsValue> {
        let inner = self.borrow_inner()?;
        let Some(index_defs) = inner.indexes.get(entity) else {
            return Ok(None);
        };

        for (i, filter) in filters.iter().enumerate() {
            if !Self::is_equality_op(&filter.op) {
                continue;
            }
            let target = vec![filter.field.clone()];
            if index_defs.contains(&target) {
                return Ok(Some((i, filter)));
            }
        }
        Ok(None)
    }

    fn find_range_field(
        &self,
        entity: &str,
        filters: &[FilterJs],
    ) -> Result<Option<String>, JsValue> {
        let inner = self.borrow_inner()?;
        let Some(index_defs) = inner.indexes.get(entity) else {
            return Ok(None);
        };

        for filter in filters {
            if !Self::is_range_op(&filter.op) {
                continue;
            }
            let target = vec![filter.field.clone()];
            if index_defs.contains(&target) {
                return Ok(Some(filter.field.clone()));
            }
        }
        Ok(None)
    }

    async fn equality_scan_async(
        &self,
        entity: &str,
        filters: &[FilterJs],
    ) -> Result<ScanResult, JsValue> {
        let matched = self.find_equality_index(entity, filters)?;
        let Some((matched_idx, matched_filter)) = matched else {
            return Ok(None);
        };

        let encoded_value = encode_value_for_index(&matched_filter.value)
            .map_err(|e| JsValue::from_str(&e.to_string()))?;
        let field = [matched_filter.field.clone()];
        let field_prefix = index_field_prefix(WASM_INDEX_PREFIX, entity, &field);
        let mut index_prefix = field_prefix.clone();
        index_prefix.extend_from_slice(&encoded_value);
        index_prefix.push(b'/');

        let verify_each = self.has_nested_index(entity, &field)?;
        let index_entries = self.storage.prefix_scan(&index_prefix).await?;
        let mut records = Vec::with_capacity(index_entries.len());
        for candidate in index_candidates(
            &index_entries,
            &field_prefix,
            Some(&encoded_value),
            verify_each,
        ) {
            let data = self.storage.get(&candidate.data_key(entity)).await?;
            if let Some(record) = candidate.record(entity, &field, data)? {
                records.push(record);
            }
        }

        let remaining: Vec<FilterJs> = filters
            .iter()
            .enumerate()
            .filter(|(i, _)| *i != matched_idx || matched_filter.value.is_number())
            .map(|(_, f)| f.clone())
            .collect();

        Ok(Some((records, remaining)))
    }

    fn equality_scan_sync(
        &self,
        entity: &str,
        filters: &[FilterJs],
    ) -> Result<ScanResult, JsValue> {
        let matched = self.find_equality_index(entity, filters)?;
        let Some((matched_idx, matched_filter)) = matched else {
            return Ok(None);
        };

        let encoded_value = encode_value_for_index(&matched_filter.value)
            .map_err(|e| JsValue::from_str(&e.to_string()))?;
        let field = [matched_filter.field.clone()];
        let field_prefix = index_field_prefix(WASM_INDEX_PREFIX, entity, &field);
        let mut index_prefix = field_prefix.clone();
        index_prefix.extend_from_slice(&encoded_value);
        index_prefix.push(b'/');

        let verify_each = self.has_nested_index(entity, &field)?;
        let index_entries = self.storage.prefix_scan_sync(&index_prefix)?;
        let mut records = Vec::with_capacity(index_entries.len());
        for candidate in index_candidates(
            &index_entries,
            &field_prefix,
            Some(&encoded_value),
            verify_each,
        ) {
            let data = self.storage.get_sync(&candidate.data_key(entity))?;
            if let Some(record) = candidate.record(entity, &field, data)? {
                records.push(record);
            }
        }

        let remaining: Vec<FilterJs> = filters
            .iter()
            .enumerate()
            .filter(|(i, _)| *i != matched_idx || matched_filter.value.is_number())
            .map(|(_, f)| f.clone())
            .collect();

        Ok(Some((records, remaining)))
    }

    async fn range_scan_async(
        &self,
        entity: &str,
        filters: &[FilterJs],
    ) -> Result<ScanResult, JsValue> {
        let Some(field) = self.find_range_field(entity, filters)? else {
            return Ok(None);
        };
        let plan = RangePlan::new(field, filters)?;
        let mut index_entries = Vec::new();
        for (from, to) in plan.scans(entity) {
            index_entries.extend(self.storage.range_scan(&from, &to).await?);
        }
        index_entries.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        index_entries.dedup_by(|a, b| a.0 == b.0);
        let field_prefix = index_field_prefix(WASM_INDEX_PREFIX, entity, &plan.field);
        let verify_each = self.has_nested_index(entity, &plan.field)?;
        let mut records = Vec::with_capacity(index_entries.len());
        let mut admitted = HashSet::new();
        for candidate in index_candidates(&index_entries, &field_prefix, None, verify_each)
            .into_iter()
            .filter(|candidate| plan.admits_key(candidate, &field_prefix))
        {
            let data = self.storage.get(&candidate.data_key(entity)).await?;
            if let Some(record) = candidate.record(entity, &plan.field, data)?
                && plan.admits_record(&record)
                && admitted.insert(candidate.id().to_owned())
            {
                records.push(record);
            }
        }
        Ok(Some((records, plan.remaining(filters))))
    }

    fn range_scan_sync(&self, entity: &str, filters: &[FilterJs]) -> Result<ScanResult, JsValue> {
        let Some(field) = self.find_range_field(entity, filters)? else {
            return Ok(None);
        };
        let plan = RangePlan::new(field, filters)?;
        let mut index_entries = Vec::new();
        for (from, to) in plan.scans(entity) {
            index_entries.extend(self.storage.range_scan_sync(&from, &to)?);
        }
        index_entries.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        index_entries.dedup_by(|a, b| a.0 == b.0);
        let field_prefix = index_field_prefix(WASM_INDEX_PREFIX, entity, &plan.field);
        let verify_each = self.has_nested_index(entity, &plan.field)?;
        let mut records = Vec::with_capacity(index_entries.len());
        let mut admitted = HashSet::new();
        for candidate in index_candidates(&index_entries, &field_prefix, None, verify_each)
            .into_iter()
            .filter(|candidate| plan.admits_key(candidate, &field_prefix))
        {
            let data = self.storage.get_sync(&candidate.data_key(entity))?;
            if let Some(record) = candidate.record(entity, &plan.field, data)?
                && plan.admits_record(&record)
                && admitted.insert(candidate.id().to_owned())
            {
                records.push(record);
            }
        }
        Ok(Some((records, plan.remaining(filters))))
    }

    pub(crate) fn sort_results(results: &mut [serde_json::Value], sort: &[SortOrderJs]) {
        let core_sort: Vec<mqdb_core::SortOrder> = sort
            .iter()
            .map(|s| {
                if s.direction == "desc" {
                    mqdb_core::SortOrder::desc(s.field.clone())
                } else {
                    mqdb_core::SortOrder::asc(s.field.clone())
                }
            })
            .collect();
        mqdb_core::query::sort_results(results, &core_sort);
    }

    pub(crate) fn validate_query_fields(
        &self,
        entity: &str,
        filters: &[FilterJs],
        sort: &[SortOrderJs],
        projection: Option<&[String]>,
    ) -> Result<(), JsValue> {
        let inner = self.borrow_inner()?;
        let Some(schema) = inner.schemas.get(entity) else {
            return Ok(());
        };

        for filter in filters {
            if filter.field != "id" && !schema.fields.contains_key(&filter.field) {
                return Err(JsValue::from_str(&format!(
                    "unknown field in filter: '{}'",
                    filter.field
                )));
            }
        }
        for s in sort {
            if s.field != "id" && !schema.fields.contains_key(&s.field) {
                return Err(JsValue::from_str(&format!(
                    "unknown field in sort: '{}'",
                    s.field
                )));
            }
        }
        if let Some(fields) = projection {
            for f in fields {
                if f != "id" && !schema.fields.contains_key(f) {
                    return Err(JsValue::from_str(&format!(
                        "unknown field in projection: '{f}'"
                    )));
                }
            }
        }
        Ok(())
    }

    pub(crate) fn validate_query_limits(
        filters: &[FilterJs],
        sort: &[SortOrderJs],
    ) -> Result<(), JsValue> {
        if filters.len() > MAX_FILTERS {
            return Err(JsValue::from_str(&format!(
                "too many filters: {} (max {MAX_FILTERS})",
                filters.len()
            )));
        }
        if sort.len() > MAX_SORT_FIELDS {
            return Err(JsValue::from_str(&format!(
                "too many sort fields: {} (max {MAX_SORT_FIELDS})",
                sort.len()
            )));
        }
        Ok(())
    }

    pub(crate) fn project_fields(value: serde_json::Value, fields: &[String]) -> serde_json::Value {
        if let serde_json::Value::Object(obj) = value {
            let mut projected = serde_json::Map::new();

            if let Some(id) = obj.get("id") {
                projected.insert("id".to_string(), id.clone());
            }

            for field in fields {
                if field != "id"
                    && let Some(v) = obj.get(field)
                {
                    projected.insert(field.clone(), v.clone());
                }
            }

            serde_json::Value::Object(projected)
        } else {
            value
        }
    }
}

#[cfg(test)]
mod nested_index_tests {
    use super::{FilterJs, WasmDatabase};
    use serde_json::json;

    fn store(db: &WasmDatabase, id: &str, value: &serde_json::Value) {
        let mut batch = db.storage.batch();
        batch.insert(
            format!("data/items/{id}").into_bytes(),
            serde_json::to_vec(value).unwrap(),
        );
        db.update_indexes_batch(&mut batch, "items", id, value, None)
            .unwrap();
        batch.commit_sync().unwrap();
    }

    fn with_nested_index() -> WasmDatabase {
        let db = WasmDatabase::new();
        db.add_unique_constraint("items".into(), vec!["f".into()])
            .unwrap();
        db.add_unique_constraint("items".into(), vec!["f/x".into()])
            .unwrap();
        store(&db, "b", &json!({ "id": "b", "f/x": "v", "f": "other" }));
        db
    }

    #[test]
    fn equality_scan_skips_a_key_of_a_field_nested_under_it() {
        let db = with_nested_index();
        store(&db, "c", &json!({ "id": "c", "f": "x/v" }));
        let filter = FilterJs {
            field: "f".into(),
            op: "eq".into(),
            value: json!("x/v"),
        };

        let (records, _) = db
            .try_index_scans_sync("items", &[filter])
            .unwrap()
            .unwrap();

        let ids: Vec<&str> = records.iter().filter_map(|r| r["id"].as_str()).collect();
        assert_eq!(ids, vec!["c"]);
    }

    #[test]
    fn unique_check_ignores_a_key_of_a_field_nested_under_it() {
        let db = with_nested_index();

        assert!(
            db.validate_unique_sync("items", &json!({ "id": "c", "f": "x/v" }), None)
                .is_ok()
        );
    }
}

#[cfg(test)]
mod range_index_tests {
    use super::{FilterJs, WasmDatabase};
    use serde_json::json;

    const TAGS: [&str; 6] = ["x", "x2", "x-1", "x/y", "x y", "y"];

    fn tagged() -> WasmDatabase {
        let db = WasmDatabase::new();
        db.add_index("items".into(), vec!["tag".into()]).unwrap();
        for (i, tag) in TAGS.iter().enumerate() {
            let id = format!("r{i}");
            let value = json!({ "id": id, "tag": tag });
            let mut batch = db.storage.batch();
            batch.insert(
                format!("data/items/{id}").into_bytes(),
                serde_json::to_vec(&value).unwrap(),
            );
            db.update_indexes_batch(&mut batch, "items", &id, &value, None)
                .unwrap();
            batch.commit_sync().unwrap();
        }
        db
    }

    fn listed_tags(db: &WasmDatabase, filters: &[(&str, &str)]) -> Vec<String> {
        let filters: Vec<FilterJs> = filters
            .iter()
            .map(|(op, bound)| FilterJs {
                field: "tag".into(),
                op: (*op).into(),
                value: json!(bound),
            })
            .collect();
        let (records, remaining) = db.try_index_scans_sync("items", &filters).unwrap().unwrap();
        let mut tags: Vec<String> = WasmDatabase::apply_remaining_filters(records, &remaining)
            .iter()
            .filter_map(|r| r["tag"].as_str().map(String::from))
            .collect();
        tags.sort_unstable();
        tags
    }

    fn tags_where(keep: impl Fn(&str) -> bool) -> Vec<String> {
        let mut tags: Vec<String> = TAGS
            .iter()
            .filter(|tag| keep(tag))
            .map(|tag| (*tag).to_string())
            .collect();
        tags.sort_unstable();
        tags
    }

    #[test]
    fn range_scan_keeps_values_that_continue_the_bound() {
        let db = tagged();
        for bound in ["x", "x-1", "x/y", "x y", "x2", "y"] {
            assert_eq!(
                listed_tags(&db, &[("gt", bound)]),
                tags_where(|tag| tag > bound),
                "tag > {bound:?}"
            );
            assert_eq!(
                listed_tags(&db, &[("gte", bound)]),
                tags_where(|tag| tag >= bound),
                "tag >= {bound:?}"
            );
            assert_eq!(
                listed_tags(&db, &[("lt", bound)]),
                tags_where(|tag| tag < bound),
                "tag < {bound:?}"
            );
            assert_eq!(
                listed_tags(&db, &[("lte", bound)]),
                tags_where(|tag| tag <= bound),
                "tag <= {bound:?}"
            );
        }
    }

    #[test]
    fn range_scan_lists_each_record_once_when_upper_bound_cuts_overlap() {
        let db = tagged();
        assert_eq!(
            listed_tags(&db, &[("lte", "x/y z")]),
            tags_where(|tag| tag <= "x/y z")
        );
    }

    #[test]
    fn range_scan_with_disjoint_bounds_is_empty() {
        let db = tagged();
        assert!(listed_tags(&db, &[("gt", "y"), ("lt", "x")]).is_empty());
    }
}

#[cfg(test)]
mod numeric_range_index_tests {
    use super::{FilterJs, WasmDatabase};
    use serde_json::{Value, json};

    const TAGS: &str = r#"[1, 0.5, -0.0, -0, 0, 2, 2.5, -1, -1.5, 5e-324, -5e-324,
        9007199254740993, 9223372036854775807, 9223372036854775808, 18446744073709551615,
        4607182418800017408, 1e300, -1e300, "a", true, null]"#;

    const BOUNDS: &str = "[0, 0.0, -0.0, 1, 1.0, 0.5, -2, 2, 2.5, 5e-324,
        9007199254740992, 9223372036854775807, 9223372036854775808, 1e300]";

    fn tagged(tags: &[Value]) -> WasmDatabase {
        let db = WasmDatabase::new();
        db.add_index("items".into(), vec!["tag".into()]).unwrap();
        for (i, tag) in tags.iter().enumerate() {
            let id = format!("r{i}");
            let value = json!({ "id": id, "tag": tag });
            let mut batch = db.storage.batch();
            batch.insert(
                format!("data/items/{id}").into_bytes(),
                serde_json::to_vec(&value).unwrap(),
            );
            db.update_indexes_batch(&mut batch, "items", &id, &value, None)
                .unwrap();
            batch.commit_sync().unwrap();
        }
        db
    }

    fn sorted_ids(rows: &[Value]) -> Vec<String> {
        let mut ids: Vec<String> = rows
            .iter()
            .filter_map(|r| r["id"].as_str().map(String::from))
            .collect();
        ids.sort_unstable();
        ids
    }

    fn indexed_and_scanned(
        db: &WasmDatabase,
        bounds: &[(&str, &Value)],
    ) -> (Vec<String>, Vec<String>) {
        let filters: Vec<FilterJs> = bounds
            .iter()
            .map(|(op, bound)| FilterJs {
                field: "tag".into(),
                op: (*op).into(),
                value: (*bound).clone(),
            })
            .collect();
        let (records, remaining) = db.try_index_scans_sync("items", &filters).unwrap().unwrap();
        (
            sorted_ids(&WasmDatabase::apply_remaining_filters(records, &remaining)),
            sorted_ids(&db.full_scan_sync("items", &filters).unwrap()),
        )
    }

    #[test]
    fn float_value_with_integer_bounds() {
        let db = tagged(&[json!(0.5), json!(1)]);
        let (indexed, scanned) =
            indexed_and_scanned(&db, &[("gt", &json!(-2)), ("lte", &json!(2))]);
        assert_eq!(indexed, vec!["r0", "r1"]);
        assert_eq!(indexed, scanned);
    }

    #[test]
    fn float_value_below_an_integer_lower_bound_is_left_out() {
        let db = tagged(&[json!(0.5), json!(6)]);
        let (indexed, scanned) = indexed_and_scanned(&db, &[("gt", &json!(5))]);
        assert_eq!(indexed, vec!["r1"]);
        assert_eq!(indexed, scanned);
    }

    #[test]
    fn indexed_equality_on_numbers_matches_the_full_scan() {
        let tags: Vec<Value> =
            serde_json::from_str("[1, 1.0, 0, -0.0, 9007199254740992, 9007199254740993]").unwrap();
        let db = tagged(&tags);
        for bound in &tags {
            let (indexed, scanned) = indexed_and_scanned(&db, &[("eq", bound)]);
            assert_eq!(indexed, scanned, "tag eq {bound}");
        }
    }

    #[test]
    fn unique_large_integers_that_share_a_float_do_not_conflict() {
        let db = WasmDatabase::new();
        db.add_unique_constraint("items".into(), vec!["tag".into()])
            .unwrap();
        let tags: Vec<Value> =
            serde_json::from_str("[9007199254740992, 9007199254740993, 1, 1.0]").unwrap();
        for (i, tag) in tags.iter().enumerate() {
            let id = format!("r{i}");
            let value = json!({ "id": id, "tag": tag });
            assert!(
                db.validate_unique_sync("items", &value, None).is_ok(),
                "{tag}"
            );
            let mut batch = db.storage.batch();
            batch.insert(
                format!("data/items/{id}").into_bytes(),
                serde_json::to_vec(&value).unwrap(),
            );
            db.update_indexes_batch(&mut batch, "items", &id, &value, None)
                .unwrap();
            batch.commit_sync().unwrap();
        }
    }

    fn ready<T>(future: impl std::future::Future<Output = T>) -> T {
        let mut context = std::task::Context::from_waker(std::task::Waker::noop());
        match std::future::Future::poll(std::pin::pin!(future), &mut context) {
            std::task::Poll::Ready(value) => value,
            std::task::Poll::Pending => panic!("memory storage future is pending"),
        }
    }

    #[test]
    fn opening_with_legacy_numeric_keys_rewrites_them() {
        let tags: Vec<Value> = serde_json::from_str("[1, 0.5, -0.0, 1.5]").unwrap();
        let db = WasmDatabase::new();
        db.add_index("items".into(), vec!["tag".into()]).unwrap();
        let fields = ["tag".to_string()];
        for (i, tag) in tags.iter().enumerate() {
            let id = format!("r{i}");
            let value = json!({ "id": id, "tag": tag });
            let legacy = mqdb_core::query::build_exact_index_key(
                "items",
                &id,
                &fields,
                &value,
                mqdb_core::keys::WASM_INDEX_PREFIX,
            )
            .unwrap()
            .unwrap();
            let mut batch = db.storage.batch();
            batch.insert(
                format!("data/items/{id}").into_bytes(),
                serde_json::to_vec(&value).unwrap(),
            );
            batch.insert(legacy, Vec::new());
            batch.commit_sync().unwrap();
        }
        let ranged =
            |db: &WasmDatabase| indexed_and_scanned(db, &[("gte", &json!(0)), ("lte", &json!(1))]);
        let (before, scanned) = ranged(&db);
        assert_ne!(before, scanned);

        ready(db.migrate_numeric_index_keys()).unwrap();
        let (after, scanned) = ranged(&db);
        assert_eq!(after, vec!["r0", "r1", "r2"]);
        assert_eq!(after, scanned);
    }

    fn store_legacy(db: &WasmDatabase, fields: &[String], records: &[Value]) {
        let mut batch = db.storage.batch();
        for value in records {
            let id = value["id"].as_str().unwrap();
            let legacy = mqdb_core::query::build_exact_index_key(
                "items",
                id,
                fields,
                value,
                mqdb_core::keys::WASM_INDEX_PREFIX,
            )
            .unwrap()
            .unwrap();
            batch.insert(
                format!("data/items/{id}").into_bytes(),
                serde_json::to_vec(value).unwrap(),
            );
            batch.insert(legacy, Vec::new());
        }
        batch.commit_sync().unwrap();
    }

    #[test]
    fn a_unique_constraint_registered_after_open_sees_migrated_numeric_keys() {
        let db = WasmDatabase::new();
        let fields = vec!["code".to_string()];
        store_legacy(&db, &fields, &[json!({ "id": "r0", "code": 5 })]);

        ready(db.migrate_numeric_index_keys()).unwrap();
        db.add_unique_constraint("items".into(), fields.clone())
            .unwrap();

        let duplicate = json!({ "id": "r1", "code": 5 });
        assert_eq!(
            db.unique_conflict_sync("items", &duplicate, None).ok(),
            Some(Some(fields))
        );
        let filters = [FilterJs {
            field: "code".into(),
            op: "gte".into(),
            value: json!(5),
        }];
        let (records, remaining) = db.try_index_scans_sync("items", &filters).unwrap().unwrap();
        assert_eq!(
            sorted_ids(&WasmDatabase::apply_remaining_filters(records, &remaining)),
            vec!["r0"]
        );
    }

    #[test]
    fn the_numeric_key_migration_spans_pages_records_its_format_and_reruns_harmlessly() {
        let db = WasmDatabase::new();
        let fields = vec!["tag".to_string()];
        let records: Vec<Value> = (0..2500)
            .map(|i| json!({ "id": format!("r{i:04}"), "tag": i }))
            .collect();
        store_legacy(&db, &fields, &records);
        db.borrow_inner_mut()
            .unwrap()
            .indexes
            .insert("items".into(), vec![fields.clone()]);
        let current_keys = |db: &WasmDatabase| {
            records
                .iter()
                .filter(|value| {
                    let id = value["id"].as_str().unwrap();
                    let prefix = mqdb_core::keys::WASM_INDEX_PREFIX;
                    let current =
                        mqdb_core::query::build_index_key("items", id, &fields, value, prefix)
                            .unwrap()
                            .unwrap();
                    db.storage.get_sync(&current).unwrap().is_some()
                })
                .count()
        };
        let in_range = |db: &WasmDatabase| {
            let (indexed, scanned) =
                indexed_and_scanned(db, &[("gte", &json!(0)), ("lte", &json!(2499))]);
            assert_eq!(indexed, scanned);
            indexed.len()
        };
        let index_keys =
            |db: &WasmDatabase| db.storage.prefix_scan_sync(b"index/items/").unwrap().len();
        let marker = mqdb_core::keys::encode_meta_key(mqdb_core::keys::INDEX_KEY_FORMAT_NAME);

        ready(db.migrate_numeric_index_keys()).unwrap();
        assert_eq!(current_keys(&db), 2500);
        assert_eq!(in_range(&db), 2500);
        assert_eq!(index_keys(&db), 2500);
        assert_eq!(
            db.storage.get_sync(&marker).unwrap(),
            Some(mqdb_core::keys::encode_index_key_format())
        );

        let mut crashed = db.storage.batch();
        crashed.remove(marker.clone());
        for value in records.iter().skip(1200) {
            let id = value["id"].as_str().unwrap();
            let prefix = mqdb_core::keys::WASM_INDEX_PREFIX;
            let current =
                mqdb_core::query::build_index_key("items", id, &fields, value, prefix).unwrap();
            let legacy =
                mqdb_core::query::build_exact_index_key("items", id, &fields, value, prefix)
                    .unwrap();
            crashed.remove(current.unwrap());
            crashed.insert(legacy.unwrap(), Vec::new());
        }
        crashed.commit_sync().unwrap();
        assert_eq!(current_keys(&db), 1200);

        ready(db.migrate_numeric_index_keys()).unwrap();
        assert_eq!(current_keys(&db), 2500);
        assert_eq!(in_range(&db), 2500);
        assert_eq!(index_keys(&db), 2500);
    }

    #[test]
    fn indexed_numeric_ranges_match_the_full_scan() {
        let tags: Vec<Value> = serde_json::from_str(TAGS).unwrap();
        let bounds: Vec<Value> = serde_json::from_str(BOUNDS).unwrap();
        let db = tagged(&tags);
        for low in &bounds {
            for op in ["gt", "gte", "lt", "lte"] {
                let (indexed, scanned) = indexed_and_scanned(&db, &[(op, low)]);
                assert_eq!(indexed, scanned, "tag {op} {low}");
            }
            for high in &bounds {
                for (low_op, high_op) in [("gte", "lt"), ("gt", "lte")] {
                    let (indexed, scanned) =
                        indexed_and_scanned(&db, &[(low_op, low), (high_op, high)]);
                    assert_eq!(indexed, scanned, "tag {low_op} {low} and {high_op} {high}");
                }
            }
        }
    }

    #[test]
    fn a_record_with_a_legacy_and_a_current_key_is_returned_once() {
        let records = [
            json!({ "id": "r0", "tag": 7 }),
            json!({ "id": "r1", "tag": 2 }),
        ];
        let db = tagged(&[json!(7), json!(2)]);
        store_legacy(&db, &["tag".to_string()], &records);
        let (indexed, scanned) = indexed_and_scanned(&db, &[("gt", &json!(0))]);
        assert_eq!(indexed, vec!["r0", "r1"]);
        assert_eq!(indexed, scanned);
    }
}
