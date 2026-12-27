// Copyright 2025-2026 LabOverWire. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

use crate::entity::Entity;
use crate::error::Result;
use crate::keys;
use crate::query::{
    IndexKeyIds, build_range_keys, index_key_ids, index_value_in_range, nests_under,
    upper_bound_ranges,
};
use crate::storage::{BatchWriter, Storage};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};

#[derive(Clone, Serialize, Deserialize)]
pub struct IndexDefinition {
    pub entity: String,
    pub fields: Vec<String>,
}

impl IndexDefinition {
    #[must_use]
    pub fn new(entity: String, fields: Vec<String>) -> Self {
        Self { entity, fields }
    }
}

pub struct IndexManager {
    indexes: HashMap<String, IndexDefinition>,
}

impl IndexManager {
    #[must_use]
    pub fn new() -> Self {
        Self {
            indexes: HashMap::new(),
        }
    }

    /// Register indexed fields for an entity, **merging** into any existing
    /// definition rather than replacing it. An entity's index definition is the
    /// union of every field ever indexed on it (index entries are stored per
    /// field), so registering a second index/unique field must not de-register
    /// the first.
    pub fn add_index(&mut self, definition: IndexDefinition) {
        match self.indexes.get_mut(&definition.entity) {
            Some(existing) => {
                for field in definition.fields {
                    if !existing.fields.contains(&field) {
                        existing.fields.push(field);
                    }
                }
            }
            None => {
                self.indexes.insert(definition.entity.clone(), definition);
            }
        }
    }

    #[must_use]
    pub fn get_indexed_fields(&self, entity: &str) -> Option<&Vec<String>> {
        self.indexes.get(entity).map(|idx| &idx.fields)
    }

    #[must_use]
    pub fn definition_snapshot(&self, entity: &str) -> Option<IndexDefinition> {
        self.indexes.get(entity).cloned()
    }

    pub fn restore_definition(&mut self, entity: &str, previous: Option<IndexDefinition>) {
        match previous {
            Some(def) => {
                self.indexes.insert(entity.to_string(), def);
            }
            None => {
                self.indexes.remove(entity);
            }
        }
    }

    pub fn update_indexes(
        &self,
        batch: &mut BatchWriter,
        entity: &Entity,
        old_entity: Option<&Entity>,
    ) {
        if let Some(fields) = self.get_indexed_fields(&entity.name) {
            if let Some(old) = old_entity {
                Self::remove_index_entries(batch, old, fields);
            }
            Self::add_index_entries(batch, entity, fields);
        }
    }

    pub fn remove_indexes(&self, batch: &mut BatchWriter, entity: &Entity) {
        if let Some(fields) = self.get_indexed_fields(&entity.name) {
            Self::remove_index_entries(batch, entity, fields);
        }
    }

    fn add_index_entries(batch: &mut BatchWriter, entity: &Entity, fields: &[String]) {
        let index_values = entity.extract_index_values(fields);

        for (field, value) in index_values {
            let key = keys::encode_index_key(&entity.name, &field, &value, &entity.id);
            batch.insert(key, Vec::new());
        }
    }

    fn remove_index_entries(batch: &mut BatchWriter, entity: &Entity, fields: &[String]) {
        let index_values = entity.extract_index_values(fields);

        for (field, value) in index_values {
            let key = keys::encode_index_key(&entity.name, &field, &value, &entity.id);
            batch.remove(key);
        }
    }

    /// # Errors
    /// Returns an error if the storage prefix scan fails.
    pub fn lookup_by_field(
        &self,
        storage: &crate::storage::Storage,
        entity: &str,
        field: &str,
        value: &[u8],
    ) -> Result<Vec<String>> {
        let indexed_fields = self
            .get_indexed_fields(entity)
            .map_or(&[][..], Vec::as_slice);
        Self::ids_for_value(storage, entity, field, value, indexed_fields)
    }

    /// # Errors
    /// Returns an error if the storage scan or a record read fails.
    pub fn ids_for_value(
        storage: &Storage,
        entity: &str,
        field: &str,
        value: &[u8],
        indexed_fields: &[String],
    ) -> Result<Vec<String>> {
        let field_prefix = Self::field_prefix(entity, field);
        let mut prefix = field_prefix.clone();
        prefix.extend_from_slice(value);
        prefix.push(keys::SEPARATOR);
        let items = storage.prefix_scan(&prefix)?;
        Self::resolve_ids(
            storage,
            entity,
            field,
            |key| index_key_ids(key, &field_prefix, Some(value)),
            Self::has_nested_field(field, indexed_fields),
            &items,
        )
    }

    /// # Errors
    /// Returns an error if the value cannot be encoded, or a storage scan or record read fails.
    pub fn ids_with_exact_value(
        storage: &Storage,
        entity: &str,
        field: &str,
        value: &serde_json::Value,
        indexed_fields: &[String],
    ) -> Result<Vec<String>> {
        let indexed = keys::encode_value_for_index(value)?;
        let ids = Self::ids_for_value(storage, entity, field, &indexed, indexed_fields)?;
        if !value.is_number() {
            return Ok(ids);
        }
        let exact = keys::encode_value_exact(value)?;
        let mut holders = Vec::with_capacity(ids.len());
        for id in ids {
            let Some(data) = storage.get(&keys::encode_data_key(entity, &id))? else {
                continue;
            };
            let record = Entity::deserialize(entity.to_string(), id.clone(), &data)?;
            if record.get_field(field).is_some_and(|stored| {
                keys::encode_value_exact(stored).ok().as_ref() == Some(&exact)
            }) {
                holders.push(id);
            }
        }
        Ok(holders)
    }

    fn has_nested_field(field: &str, indexed_fields: &[String]) -> bool {
        indexed_fields
            .iter()
            .any(|other| nests_under(field, other) || nests_under(other, field))
    }

    #[must_use]
    pub fn is_field_indexed(&self, entity: &str, field: &str) -> bool {
        self.indexes
            .get(entity)
            .is_some_and(|idx| idx.fields.iter().any(|f| f == field))
    }

    /// # Errors
    /// Returns an error if serialization fails.
    pub fn persist_index(batch: &mut BatchWriter, definition: &IndexDefinition) -> Result<()> {
        let key = keys::encode_index_definition_key(&definition.entity);
        let value = serde_json::to_vec(definition)?;
        batch.insert(key, value);
        Ok(())
    }

    /// Compute the merged index definition for `entity` — the union of its
    /// currently registered fields and `new_fields` — **without** mutating
    /// in-memory state.
    #[must_use]
    pub fn merged_definition(&self, entity: &str, new_fields: Vec<String>) -> IndexDefinition {
        let mut fields = self
            .indexes
            .get(entity)
            .map(|d| d.fields.clone())
            .unwrap_or_default();
        for field in new_fields {
            if !fields.contains(&field) {
                fields.push(field);
            }
        }
        IndexDefinition::new(entity.to_string(), fields)
    }

    /// # Errors
    /// Returns an error if the stored index key format is invalid, or reading or writing storage fails.
    pub fn migrate_numeric_index_keys(&self, storage: &Storage) -> Result<()> {
        let marker = keys::encode_meta_key(keys::INDEX_KEY_FORMAT_NAME);
        if keys::decode_index_key_format(storage.get(&marker)?.as_deref())?
            >= keys::INDEX_KEY_FORMAT
        {
            return Ok(());
        }
        for definition in self.indexes.values() {
            Self::rewrite_numeric_keys(storage, definition)?;
        }
        storage.sync()?;
        let mut batch = storage.batch();
        batch.insert(marker, keys::encode_index_key_format());
        batch.commit()
    }

    fn rewrite_numeric_keys(storage: &Storage, definition: &IndexDefinition) -> Result<()> {
        let prefix = keys::encode_data_key(&definition.entity, "");
        let mut after: Option<Vec<u8>> = None;
        loop {
            let page = storage.prefix_scan_batch(
                &prefix,
                keys::INDEX_KEY_MIGRATION_PAGE,
                after.as_deref(),
            )?;
            let Some((last, _)) = page.last() else {
                return Ok(());
            };
            let next = last.clone();
            let mut batch = storage.batch();
            for (key, data) in page {
                let (_, id) = keys::decode_data_key(&key)?;
                let Ok(record) = Entity::deserialize(definition.entity.clone(), id, &data) else {
                    continue;
                };
                for (legacy, current) in Self::numeric_key_rewrites(&record, &definition.fields)? {
                    batch.remove(legacy);
                    batch.insert(current, Vec::new());
                }
            }
            batch.commit()?;
            after = Some(next);
        }
    }

    fn numeric_key_rewrites(record: &Entity, fields: &[String]) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        let mut rewrites = Vec::new();
        for field in fields {
            let Some(value) = record.get_field(field).filter(|value| value.is_number()) else {
                continue;
            };
            let legacy = keys::encode_value_exact(value)?;
            let current = keys::encode_value_for_index(value)?;
            if legacy != current {
                rewrites.push((
                    keys::encode_index_key(&record.name, field, &legacy, &record.id),
                    keys::encode_index_key(&record.name, field, &current, &record.id),
                ));
            }
        }
        Ok(rewrites)
    }

    /// # Errors
    /// Returns an error if reading or deserializing index definitions fails.
    pub fn load_indexes(&mut self, storage: &Storage) -> Result<()> {
        let prefix = b"meta/index/";
        let items = storage.prefix_scan(prefix)?;

        for (_, value) in items {
            let definition: IndexDefinition = serde_json::from_slice(&value)?;
            self.indexes.insert(definition.entity.clone(), definition);
        }

        Ok(())
    }

    /// # Errors
    /// Returns an error if the storage range scan fails.
    pub fn lookup_by_range(
        &self,
        storage: &crate::storage::Storage,
        entity: &str,
        field: &str,
        lower: Option<(&[u8], bool)>,
        upper: Option<(&[u8], bool)>,
    ) -> Result<Vec<String>> {
        let (start, end) = build_range_keys(entity, field, lower, upper, keys::INDEX_PREFIX);
        let mut items = storage.range_scan(&start, &end)?;
        for (from, to) in upper_bound_ranges(entity, field, lower, upper, keys::INDEX_PREFIX) {
            items.extend(storage.range_scan(&from, &to)?);
        }
        items.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        items.dedup_by(|a, b| a.0 == b.0);
        let indexed_fields = self
            .get_indexed_fields(entity)
            .map_or(&[][..], Vec::as_slice);
        let field_prefix = Self::field_prefix(entity, field);
        let in_range =
            |key: &[u8], id: &str| index_value_in_range(key, &field_prefix, id, lower, upper);
        Self::resolve_ids(
            storage,
            entity,
            field,
            |key| match index_key_ids(key, &field_prefix, None)? {
                IndexKeyIds::Exact(id) => in_range(key, &id).then_some(IndexKeyIds::Exact(id)),
                IndexKeyIds::Ambiguous(ids) => Some(IndexKeyIds::Ambiguous(
                    ids.into_iter().filter(|id| in_range(key, id)).collect(),
                )),
            },
            Self::has_nested_field(field, indexed_fields),
            &items,
        )
    }

    fn field_prefix(entity: &str, field: &str) -> Vec<u8> {
        let mut prefix = keys::encode_index_prefix(entity, field, None);
        prefix.push(keys::SEPARATOR);
        prefix
    }

    fn resolve_ids(
        storage: &Storage,
        entity: &str,
        field: &str,
        decode: impl Fn(&[u8]) -> Option<IndexKeyIds>,
        verify_each: bool,
        items: &[(Vec<u8>, Vec<u8>)],
    ) -> Result<Vec<String>> {
        let mut ids = Vec::new();
        let mut seen = HashSet::new();
        for (key, _) in items {
            let (candidates, verify) = match decode(key) {
                Some(IndexKeyIds::Exact(id)) => (vec![id], verify_each),
                Some(IndexKeyIds::Ambiguous(candidates)) => (candidates, true),
                None => continue,
            };
            for id in candidates {
                if seen.contains(&id) {
                    continue;
                }
                if !verify || Self::record_holds_key(storage, entity, field, &id, key)? {
                    seen.insert(id.clone());
                    ids.push(id);
                }
            }
        }
        Ok(ids)
    }

    /// # Errors
    /// Returns an error if the record read or its deserialization fails.
    pub fn record_holds_key(
        storage: &Storage,
        entity: &str,
        field: &str,
        id: &str,
        key: &[u8],
    ) -> Result<bool> {
        let Some(data) = storage.get(&keys::encode_data_key(entity, id))? else {
            return Ok(false);
        };
        let record = Entity::deserialize(entity.to_string(), id.to_string(), &data)?;
        Ok(record
            .extract_index_values(&[field.to_string()])
            .iter()
            .any(|(indexed, value)| keys::encode_index_key(entity, indexed, value, id) == key))
    }
}

impl Default for IndexManager {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::Storage;
    use serde_json::json;

    #[test]
    fn test_index_definition() {
        let idx = IndexDefinition::new("users".into(), vec!["email".into(), "status".into()]);
        assert_eq!(idx.entity, "users");
        assert_eq!(idx.fields.len(), 2);
    }

    #[test]
    fn test_extract_index_values() {
        let entity = Entity::new(
            "users".into(),
            "123".into(),
            json!({
                "email": "test@example.com",
                "status": "active"
            }),
        );

        let values = entity.extract_index_values(&["email".into(), "status".into()]);
        assert_eq!(values.len(), 2);
    }

    #[test]
    fn is_field_indexed_returns_true_for_indexed_field() {
        let mut mgr = IndexManager::new();
        mgr.add_index(IndexDefinition::new(
            "users".into(),
            vec!["age".into(), "name".into()],
        ));
        assert!(mgr.is_field_indexed("users", "age"));
        assert!(mgr.is_field_indexed("users", "name"));
        assert!(!mgr.is_field_indexed("users", "email"));
        assert!(!mgr.is_field_indexed("posts", "age"));
    }

    #[test]
    fn add_index_merges_fields_instead_of_replacing() {
        let mut mgr = IndexManager::new();
        mgr.add_index(IndexDefinition::new("users".into(), vec!["email".into()]));
        mgr.add_index(IndexDefinition::new(
            "users".into(),
            vec!["username".into()],
        ));

        assert!(
            mgr.is_field_indexed("users", "email"),
            "first field must survive"
        );
        assert!(
            mgr.is_field_indexed("users", "username"),
            "second field must be added"
        );
        assert_eq!(
            mgr.get_indexed_fields("users").unwrap(),
            &vec!["email".to_string(), "username".to_string()]
        );

        // idempotent: re-adding an existing field does not duplicate it
        mgr.add_index(IndexDefinition::new("users".into(), vec!["email".into()]));
        assert_eq!(mgr.get_indexed_fields("users").unwrap().len(), 2);
    }

    #[test]
    fn merged_definition_unions_without_mutating() {
        let mut mgr = IndexManager::new();
        mgr.add_index(IndexDefinition::new("users".into(), vec!["email".into()]));

        let merged = mgr.merged_definition("users", vec!["username".into()]);
        assert_eq!(
            merged.fields,
            vec!["email".to_string(), "username".to_string()]
        );
        // must NOT mutate in-memory state (persist/commit happens first)
        assert_eq!(
            mgr.get_indexed_fields("users").unwrap(),
            &vec!["email".to_string()]
        );
        // dedups against existing fields
        assert_eq!(
            mgr.merged_definition("users", vec!["email".into()]).fields,
            vec!["email".to_string()]
        );
    }

    #[test]
    fn persist_merged_then_reload_has_all_fields() {
        // Mirrors the agent's safe order: compute merged -> persist -> commit -> apply.
        let storage = Storage::memory();
        let mut mgr = IndexManager::new();

        let d1 = mgr.merged_definition("users", vec!["email".into()]);
        let mut b1 = storage.batch();
        IndexManager::persist_index(&mut b1, &d1).unwrap();
        b1.commit().unwrap();
        mgr.add_index(d1);

        let d2 = mgr.merged_definition("users", vec!["username".into()]);
        let mut b2 = storage.batch();
        IndexManager::persist_index(&mut b2, &d2).unwrap();
        b2.commit().unwrap();
        mgr.add_index(d2);

        let mut loaded = IndexManager::new();
        loaded.load_indexes(&storage).unwrap();
        assert_eq!(
            loaded.get_indexed_fields("users").unwrap(),
            &vec!["email".to_string(), "username".to_string()],
            "restart must reload every indexed field, not just the last"
        );
    }

    fn store_tagged(records: &[(&str, serde_json::Value)]) -> (Storage, IndexManager) {
        let storage = Storage::memory();
        let mut mgr = IndexManager::new();
        mgr.add_index(IndexDefinition::new("items".into(), vec!["tag".into()]));
        for (id, tag) in records {
            let entity = Entity::new("items".into(), (*id).into(), json!({ "tag": tag }));
            let mut batch = storage.batch();
            batch.insert(entity.key(), entity.serialize().unwrap());
            mgr.update_indexes(&mut batch, &entity, None);
            batch.commit().unwrap();
        }
        (storage, mgr)
    }

    fn sorted(mut ids: Vec<String>) -> Vec<String> {
        ids.sort();
        ids
    }

    #[test]
    fn field_lookup_keeps_a_slash_in_the_id() {
        let (storage, mgr) =
            store_tagged(&[("a/b", json!("x")), ("b", json!("x")), ("c", json!("x"))]);
        let ids = mgr.lookup_by_field(&storage, "items", "tag", b"x").unwrap();
        assert_eq!(sorted(ids), vec!["a/b", "b", "c"]);
    }

    #[test]
    fn field_lookup_skips_values_that_only_share_a_prefix() {
        let (storage, mgr) =
            store_tagged(&[("a/b", json!("x")), ("b", json!("x2")), ("c", json!("x"))]);
        let ids = mgr.lookup_by_field(&storage, "items", "tag", b"x").unwrap();
        assert_eq!(sorted(ids), vec!["a/b", "c"]);
    }

    #[test]
    fn field_lookup_tells_a_slash_in_the_value_from_a_slash_in_the_id() {
        let (storage, mgr) =
            store_tagged(&[("z", json!("x/y")), ("y/z", json!("x")), ("w", json!("x"))]);
        assert_eq!(
            sorted(mgr.lookup_by_field(&storage, "items", "tag", b"x").unwrap()),
            vec!["w", "y/z"]
        );
        assert_eq!(
            mgr.lookup_by_field(&storage, "items", "tag", b"x/y")
                .unwrap(),
            vec!["z"]
        );
    }

    struct CountingBackend {
        inner: crate::storage::MemoryBackend,
        gets: std::sync::atomic::AtomicUsize,
        scans: std::sync::atomic::AtomicUsize,
        scanned_keys: std::sync::atomic::AtomicUsize,
    }

    impl CountingBackend {
        fn counted(
            &self,
            items: Result<Vec<(Vec<u8>, Vec<u8>)>>,
        ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
            let items = items?;
            self.scans.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            self.scanned_keys
                .fetch_add(items.len(), std::sync::atomic::Ordering::SeqCst);
            Ok(items)
        }

        fn reset(&self) {
            for counter in [&self.gets, &self.scans, &self.scanned_keys] {
                counter.store(0, std::sync::atomic::Ordering::SeqCst);
            }
        }
    }

    fn counting_storage() -> (std::sync::Arc<CountingBackend>, Storage) {
        let backend = std::sync::Arc::new(CountingBackend {
            inner: crate::storage::MemoryBackend::new(),
            gets: std::sync::atomic::AtomicUsize::new(0),
            scans: std::sync::atomic::AtomicUsize::new(0),
            scanned_keys: std::sync::atomic::AtomicUsize::new(0),
        });
        let storage = Storage::with_backend(backend.clone());
        (backend, storage)
    }

    fn store_tags_in(storage: &Storage, records: &[(String, serde_json::Value)]) -> IndexManager {
        let mut mgr = IndexManager::new();
        mgr.add_index(IndexDefinition::new("items".into(), vec!["tag".into()]));
        for (id, tag) in records {
            let entity = Entity::new("items".into(), id.clone(), json!({ "tag": tag }));
            let mut batch = storage.batch();
            batch.insert(entity.key(), entity.serialize().unwrap());
            mgr.update_indexes(&mut batch, &entity, None);
            batch.commit().unwrap();
        }
        mgr
    }

    impl crate::storage::StorageBackend for CountingBackend {
        fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
            self.gets.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            self.inner.get(key)
        }
        fn insert(&self, key: &[u8], value: &[u8]) -> Result<()> {
            self.inner.insert(key, value)
        }
        fn remove(&self, key: &[u8]) -> Result<()> {
            self.inner.remove(key)
        }
        fn prefix_scan(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
            self.counted(self.inner.prefix_scan(prefix))
        }
        fn prefix_count(&self, prefix: &[u8]) -> Result<usize> {
            self.inner.prefix_count(prefix)
        }
        fn prefix_scan_keys(&self, prefix: &[u8]) -> Result<Vec<Vec<u8>>> {
            self.inner.prefix_scan_keys(prefix)
        }
        fn prefix_scan_batch(
            &self,
            prefix: &[u8],
            batch_size: usize,
            after_key: Option<&[u8]>,
        ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
            self.inner.prefix_scan_batch(prefix, batch_size, after_key)
        }
        fn range_scan(&self, start: &[u8], end: &[u8]) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
            self.counted(self.inner.range_scan(start, end))
        }
        fn batch(&self) -> Box<dyn crate::storage::BatchOperations> {
            self.inner.batch()
        }
        fn flush(&self) -> Result<()> {
            self.inner.flush()
        }
    }

    #[test]
    fn field_lookup_reads_no_record_for_a_slashed_value_with_a_plain_id() {
        let (backend, storage) = counting_storage();
        let mut mgr = IndexManager::new();
        mgr.add_index(IndexDefinition::new("items".into(), vec!["mime".into()]));
        for id in ["r1", "r2", "r3/s"] {
            let entity = Entity::new("items".into(), id.into(), json!({ "mime": "text/plain" }));
            let mut batch = storage.batch();
            batch.insert(entity.key(), entity.serialize().unwrap());
            mgr.update_indexes(&mut batch, &entity, None);
            batch.commit().unwrap();
        }
        let value = keys::encode_value_for_index(&json!("text/plain")).unwrap();
        backend.gets.store(0, std::sync::atomic::Ordering::SeqCst);

        let ids = mgr
            .lookup_by_field(&storage, "items", "mime", &value)
            .unwrap();

        assert_eq!(sorted(ids), vec!["r1", "r2", "r3/s"]);
        assert_eq!(
            backend.gets.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "only the id with a slash needs its record read"
        );
    }

    #[test]
    fn field_lookup_skips_a_key_of_a_field_nested_under_it() {
        let storage = Storage::memory();
        let mut mgr = IndexManager::new();
        mgr.add_index(IndexDefinition::new(
            "items".into(),
            vec!["f".into(), "f/x".into()],
        ));
        for (id, data) in [
            ("b", json!({ "f/x": "v", "f": "other" })),
            ("c", json!({ "f": "x/v" })),
        ] {
            let entity = Entity::new("items".into(), id.into(), data);
            let mut batch = storage.batch();
            batch.insert(entity.key(), entity.serialize().unwrap());
            mgr.update_indexes(&mut batch, &entity, None);
            batch.commit().unwrap();
        }
        let value = keys::encode_value_for_index(&json!("x/v")).unwrap();

        let ids = mgr.lookup_by_field(&storage, "items", "f", &value).unwrap();

        assert_eq!(ids, vec!["c"]);
    }

    #[test]
    fn field_lookup_skips_a_key_of_the_field_it_nests_under() {
        let storage = Storage::memory();
        let mut mgr = IndexManager::new();
        mgr.add_index(IndexDefinition::new(
            "items".into(),
            vec!["f".into(), "f/x".into()],
        ));
        for (id, data) in [("b", json!({ "f": "x/v" })), ("c", json!({ "f/x": "v" }))] {
            let entity = Entity::new("items".into(), id.into(), data);
            let mut batch = storage.batch();
            batch.insert(entity.key(), entity.serialize().unwrap());
            mgr.update_indexes(&mut batch, &entity, None);
            batch.commit().unwrap();
        }
        let value = keys::encode_value_for_index(&json!("v")).unwrap();

        let ids = mgr
            .lookup_by_field(&storage, "items", "f/x", &value)
            .unwrap();

        assert_eq!(ids, vec!["c"]);
    }

    #[test]
    fn numeric_range_lookup_finds_integers_and_floats_from_any_bound() {
        let (storage, mgr) = store_tagged(&[
            ("r0", json!(1)),
            ("r1", json!(0.5)),
            ("r2", json!(3)),
            ("r3", json!(-0.0)),
        ]);
        let range = |lower: serde_json::Value, upper: serde_json::Value| {
            let lower = keys::encode_value_for_index(&lower).unwrap();
            let upper = keys::encode_value_for_index(&upper).unwrap();
            sorted(
                mgr.lookup_by_range(
                    &storage,
                    "items",
                    "tag",
                    Some((&lower, true)),
                    Some((&upper, true)),
                )
                .unwrap(),
            )
        };
        assert_eq!(range(json!(0), json!(2)), vec!["r0", "r1", "r3"]);
        assert_eq!(range(json!(0.25), json!(1.0)), vec!["r0", "r1"]);
        assert_eq!(range(json!(-0.0), json!(0)), vec!["r3"]);
    }

    fn store_legacy_tags(storage: &Storage, records: &[(&str, serde_json::Value)]) -> IndexManager {
        let mut mgr = IndexManager::new();
        mgr.add_index(IndexDefinition::new("items".into(), vec!["tag".into()]));
        for (id, tag) in records {
            let entity = Entity::new("items".into(), (*id).into(), json!({ "tag": tag }));
            let legacy = keys::encode_value_exact(tag).unwrap();
            let mut batch = storage.batch();
            batch.insert(entity.key(), entity.serialize().unwrap());
            batch.insert(
                keys::encode_index_key("items", "tag", &legacy, id),
                Vec::new(),
            );
            batch.commit().unwrap();
        }
        mgr
    }

    #[test]
    fn numeric_index_migration_rewrites_legacy_keys_once() {
        let storage = Storage::memory();
        let mgr = store_legacy_tags(
            &storage,
            &[
                ("r0", json!(1)),
                ("r1", json!(0.5)),
                ("r2", json!("x")),
                ("r3", json!(-0.0)),
            ],
        );
        let in_range = |lower: serde_json::Value, upper: serde_json::Value| {
            let lower = keys::encode_value_for_index(&lower).unwrap();
            let upper = keys::encode_value_for_index(&upper).unwrap();
            sorted(
                mgr.lookup_by_range(
                    &storage,
                    "items",
                    "tag",
                    Some((&lower, true)),
                    Some((&upper, true)),
                )
                .unwrap(),
            )
        };
        assert!(in_range(json!(0.75), json!(2)).is_empty());
        assert!(in_range(json!(0), json!(0)).is_empty());

        mgr.migrate_numeric_index_keys(&storage).unwrap();
        assert_eq!(in_range(json!(0.75), json!(2)), vec!["r0"]);
        assert_eq!(in_range(json!(0), json!(0)), vec!["r3"]);
        let index_keys = storage.prefix_scan(b"idx/items/tag/").unwrap().len();
        assert_eq!(index_keys, 4);

        let legacy = keys::encode_value_exact(&json!(5)).unwrap();
        let entity = Entity::new("items".into(), "r4".into(), json!({ "tag": 5 }));
        let mut batch = storage.batch();
        batch.insert(entity.key(), entity.serialize().unwrap());
        batch.insert(
            keys::encode_index_key("items", "tag", &legacy, "r4"),
            Vec::new(),
        );
        batch.commit().unwrap();
        mgr.migrate_numeric_index_keys(&storage).unwrap();
        assert!(
            storage
                .get(&keys::encode_index_key("items", "tag", &legacy, "r4"))
                .unwrap()
                .is_some(),
            "the migration runs once"
        );
    }

    #[test]
    fn numeric_index_migration_spans_pages_and_a_rerun_after_a_crash_is_harmless() {
        let storage = Storage::memory();
        let records: Vec<(String, serde_json::Value)> =
            (0..2500).map(|i| (format!("r{i:04}"), json!(i))).collect();
        let borrowed: Vec<(&str, serde_json::Value)> = records
            .iter()
            .map(|(id, tag)| (id.as_str(), tag.clone()))
            .collect();
        let mgr = store_legacy_tags(&storage, &borrowed);
        let marker = keys::encode_meta_key(keys::INDEX_KEY_FORMAT_NAME);
        let current_keys = || {
            records
                .iter()
                .filter(|(id, tag)| {
                    let current = keys::encode_value_for_index(tag).unwrap();
                    storage
                        .get(&keys::encode_index_key("items", "tag", &current, id))
                        .unwrap()
                        .is_some()
                })
                .count()
        };

        mgr.migrate_numeric_index_keys(&storage).unwrap();
        assert_eq!(current_keys(), 2500);
        assert_eq!(
            storage.get(&marker).unwrap(),
            Some(keys::encode_index_key_format())
        );

        let mut crashed = storage.batch();
        crashed.remove(marker.clone());
        for (id, tag) in records.iter().skip(1200) {
            let current = keys::encode_value_for_index(tag).unwrap();
            let legacy = keys::encode_value_exact(tag).unwrap();
            crashed.remove(keys::encode_index_key("items", "tag", &current, id));
            crashed.insert(
                keys::encode_index_key("items", "tag", &legacy, id),
                Vec::new(),
            );
        }
        crashed.commit().unwrap();
        assert_eq!(current_keys(), 1200);

        mgr.migrate_numeric_index_keys(&storage).unwrap();
        assert_eq!(current_keys(), 2500);
        assert_eq!(storage.prefix_scan(b"idx/items/tag/").unwrap().len(), 2500);
    }

    #[test]
    fn a_stored_index_key_format_below_the_current_one_reruns_the_migration() {
        let storage = Storage::memory();
        let mgr = store_legacy_tags(&storage, &[("r0", json!(7))]);
        let marker = keys::encode_meta_key(keys::INDEX_KEY_FORMAT_NAME);
        let mut batch = storage.batch();
        batch.insert(marker.clone(), b"0".to_vec());
        batch.commit().unwrap();

        mgr.migrate_numeric_index_keys(&storage).unwrap();

        let current = keys::encode_value_for_index(&json!(7)).unwrap();
        assert!(
            storage
                .get(&keys::encode_index_key("items", "tag", &current, "r0"))
                .unwrap()
                .is_some()
        );
        assert_eq!(
            storage.get(&marker).unwrap(),
            Some(keys::encode_index_key_format())
        );
    }

    #[test]
    fn a_stored_index_key_format_above_the_current_one_is_left_alone() {
        let storage = Storage::memory();
        let mgr = store_legacy_tags(&storage, &[("r0", json!(7))]);
        let marker = keys::encode_meta_key(keys::INDEX_KEY_FORMAT_NAME);
        let newer = (keys::INDEX_KEY_FORMAT + 1).to_string().into_bytes();
        let mut batch = storage.batch();
        batch.insert(marker.clone(), newer.clone());
        batch.commit().unwrap();

        mgr.migrate_numeric_index_keys(&storage).unwrap();

        let legacy = keys::encode_value_exact(&json!(7)).unwrap();
        assert!(
            storage
                .get(&keys::encode_index_key("items", "tag", &legacy, "r0"))
                .unwrap()
                .is_some()
        );
        assert_eq!(storage.get(&marker).unwrap(), Some(newer));
    }

    #[test]
    fn exact_value_lookup_tells_large_integers_and_floats_apart() {
        let (storage, mgr) = store_tagged(&[
            ("r0", json!(9_007_199_254_740_992_i64)),
            ("r1", json!(9_007_199_254_740_993_i64)),
            ("r2", json!(1)),
            ("r3", json!(1.0)),
        ]);
        let fields = mgr.get_indexed_fields("items").unwrap().clone();
        let holders = |value: serde_json::Value| {
            sorted(
                IndexManager::ids_with_exact_value(&storage, "items", "tag", &value, &fields)
                    .unwrap(),
            )
        };
        assert_eq!(holders(json!(9_007_199_254_740_993_i64)), vec!["r1"]);
        assert_eq!(holders(json!(9_007_199_254_740_992_i64)), vec!["r0"]);
        assert_eq!(holders(json!(1)), vec!["r2"]);
        assert_eq!(holders(json!(1.0)), vec!["r3"]);
    }

    #[test]
    fn range_lookup_keeps_a_slash_in_the_id() {
        let (storage, mgr) =
            store_tagged(&[("a/b", json!(47)), ("b", json!(48)), ("c/d/e", json!(5))]);
        let lower = keys::encode_value_for_index(&json!(0)).unwrap();
        let ids = mgr
            .lookup_by_range(&storage, "items", "tag", Some((&lower, true)), None)
            .unwrap();
        assert_eq!(sorted(ids), vec!["a/b", "b", "c/d/e"]);
    }

    const RANGE_TAGS: [(&str, &str); 9] = [
        ("r1", "w"),
        ("y/z", "w"),
        ("r2", "x"),
        ("z1", "x"),
        ("a/b", "x-1"),
        ("r4", "x y"),
        ("r5", "x/y"),
        ("r6", "x2"),
        ("r7", "y"),
    ];

    const RANGE_BOUNDS: [&str; 7] = ["x", "x-1", "x y", "x/y", "x2", "y", "w"];

    fn range_tagged() -> (Storage, IndexManager) {
        let records: Vec<(&str, serde_json::Value)> = RANGE_TAGS
            .iter()
            .map(|(id, tag)| (*id, json!(tag)))
            .collect();
        store_tagged(&records)
    }

    fn tagged_ids_where(keep: impl Fn(&str) -> bool) -> Vec<String> {
        sorted(
            RANGE_TAGS
                .iter()
                .filter(|(_, tag)| keep(tag))
                .map(|(id, _)| (*id).to_string())
                .collect(),
        )
    }

    fn tag_range_ids(
        storage: &Storage,
        mgr: &IndexManager,
        lower: Option<(&str, bool)>,
        upper: Option<(&str, bool)>,
    ) -> Vec<String> {
        sorted(
            mgr.lookup_by_range(
                storage,
                "items",
                "tag",
                lower.map(|(bound, inclusive)| (bound.as_bytes(), inclusive)),
                upper.map(|(bound, inclusive)| (bound.as_bytes(), inclusive)),
            )
            .unwrap(),
        )
    }

    #[test]
    fn range_lookup_keeps_values_that_continue_a_lower_string_bound() {
        let (storage, mgr) = range_tagged();
        for bound in RANGE_BOUNDS {
            assert_eq!(
                tag_range_ids(&storage, &mgr, Some((bound, true)), None),
                tagged_ids_where(|tag| tag >= bound),
                "tag >= {bound:?}"
            );
            assert_eq!(
                tag_range_ids(&storage, &mgr, Some((bound, false)), None),
                tagged_ids_where(|tag| tag > bound),
                "tag > {bound:?}"
            );
        }
    }

    #[test]
    fn range_lookup_keeps_values_that_an_upper_string_bound_continues() {
        let (storage, mgr) = range_tagged();
        for bound in RANGE_BOUNDS {
            assert_eq!(
                tag_range_ids(&storage, &mgr, None, Some((bound, true))),
                tagged_ids_where(|tag| tag <= bound),
                "tag <= {bound:?}"
            );
            assert_eq!(
                tag_range_ids(&storage, &mgr, None, Some((bound, false))),
                tagged_ids_where(|tag| tag < bound),
                "tag < {bound:?}"
            );
        }
    }

    #[test]
    fn range_lookup_with_both_string_bounds_returns_only_values_between_them() {
        let (storage, mgr) = range_tagged();
        for lower in RANGE_BOUNDS {
            for upper in RANGE_BOUNDS {
                assert_eq!(
                    tag_range_ids(&storage, &mgr, Some((lower, false)), Some((upper, true))),
                    tagged_ids_where(|tag| tag > lower && tag <= upper),
                    "{lower:?} < tag <= {upper:?}"
                );
                assert_eq!(
                    tag_range_ids(&storage, &mgr, Some((lower, true)), Some((upper, false))),
                    tagged_ids_where(|tag| tag >= lower && tag < upper),
                    "{lower:?} <= tag < {upper:?}"
                );
            }
        }
    }

    #[test]
    fn range_lookup_skips_other_fields_that_extend_the_field_name() {
        let storage = Storage::memory();
        let mut mgr = IndexManager::new();
        mgr.add_index(IndexDefinition::new(
            "items".into(),
            vec!["tag".into(), "tagline".into()],
        ));
        for (id, data) in [
            ("a", json!({ "tag": "m" })),
            ("b", json!({ "tagline": "m" })),
        ] {
            let entity = Entity::new("items".into(), id.into(), data);
            let mut batch = storage.batch();
            batch.insert(entity.key(), entity.serialize().unwrap());
            mgr.update_indexes(&mut batch, &entity, None);
            batch.commit().unwrap();
        }

        assert_eq!(
            tag_range_ids(&storage, &mgr, Some(("a", true)), None),
            vec!["a"]
        );
        assert_eq!(tag_range_ids(&storage, &mgr, None, None), vec!["a"]);
    }

    #[test]
    fn range_lookup_lists_a_value_once_when_upper_bound_cuts_overlap() {
        let (storage, mgr) = store_tagged(&[("r1", json!("x/y"))]);
        assert_eq!(
            tag_range_ids(&storage, &mgr, None, Some(("x/y z", true))),
            vec!["r1"]
        );

        let (storage, mgr) = store_tagged(&[("r1", json!("/a")), ("a1", json!("/a"))]);
        assert_eq!(
            tag_range_ids(&storage, &mgr, None, Some(("/a/b", true))),
            vec!["a1", "r1"]
        );
    }

    fn scans_and_keys(backend: &CountingBackend) -> (usize, usize) {
        (
            backend.scans.load(std::sync::atomic::Ordering::SeqCst),
            backend
                .scanned_keys
                .load(std::sync::atomic::Ordering::SeqCst),
        )
    }

    #[test]
    fn range_lookup_skips_upper_bound_cuts_below_the_lower_bound() {
        let (backend, storage) = counting_storage();
        let records: Vec<(String, serde_json::Value)> = (0..50)
            .map(|i| (format!("r{i}"), json!(format!("x/{i:02}"))))
            .collect();
        let mgr = store_tags_in(&storage, &records);
        backend.reset();

        let ids = tag_range_ids(&storage, &mgr, Some(("x/10", true)), Some(("x/12", true)));

        assert_eq!(ids, vec!["r10", "r11", "r12"]);
        assert_eq!(
            scans_and_keys(&backend).1,
            3,
            "the cut x is below the lower bound x/10 and needs no scan"
        );
    }

    #[test]
    fn range_lookup_scans_a_bounded_number_of_ranges_for_a_long_upper_bound() {
        let (backend, storage) = counting_storage();
        let records: Vec<(String, serde_json::Value)> = ["", " ", "   ", " !", "!", "a", " /x"]
            .iter()
            .enumerate()
            .map(|(i, tag)| (format!("r{i}"), json!(tag)))
            .collect();
        let mgr = store_tags_in(&storage, &records);
        let bound = " ".repeat(10_000);
        backend.reset();

        let ids = tag_range_ids(&storage, &mgr, None, Some((&bound, true)));

        assert_eq!(ids, vec!["r0", "r1", "r2"]);
        let (scans, keys) = scans_and_keys(&backend);
        assert!(scans <= 9, "{scans} storage scans for a 10000 byte bound");
        assert!(keys <= records.len(), "{keys} keys read");
    }

    #[test]
    fn range_lookup_reads_only_matching_values_past_the_eighth_cut() {
        let (backend, storage) = counting_storage();
        let mut records: Vec<(String, serde_json::Value)> = (0..1000)
            .map(|i| (format!("z{i}"), json!(format!("my-zebra-{i}"))))
            .collect();
        records.push(("a".into(), json!("my-a")));
        let mgr = store_tags_in(&storage, &records);
        backend.reset();

        let ids = tag_range_ids(&storage, &mgr, None, Some(("my-a-b-c-d-e-f-g-h-i", true)));

        assert_eq!(ids, vec!["a"]);
        let (scans, keys) = scans_and_keys(&backend);
        assert!(scans <= 9, "{scans} storage scans");
        assert_eq!(keys, 1, "{keys} index keys read to return one record");
    }

    #[test]
    fn range_lookup_returns_the_value_at_the_eighth_cut() {
        let (backend, storage) = counting_storage();
        let records = vec![
            ("r1".to_string(), json!("a b c d e f g h")),
            ("r2".to_string(), json!("a b c d e f g h j")),
        ];
        let mgr = store_tags_in(&storage, &records);
        backend.reset();

        let ids = tag_range_ids(&storage, &mgr, None, Some(("a b c d e f g h i", true)));

        assert_eq!(ids, vec!["r1"]);
        assert!(scans_and_keys(&backend).0 <= 9);
    }

    #[test]
    fn range_lookup_reads_only_values_below_a_numeric_upper_bound() {
        let (backend, storage) = counting_storage();
        let records: Vec<(String, serde_json::Value)> =
            (0..100).map(|i| (format!("n{i}"), json!(i))).collect();
        let mgr = store_tags_in(&storage, &records);
        let upper = keys::encode_value_for_index(&json!(30)).unwrap();
        backend.reset();

        let ids = mgr
            .lookup_by_range(&storage, "items", "tag", None, Some((&upper, false)))
            .unwrap();

        assert_eq!(ids.len(), 30);
        let (scans, keys) = scans_and_keys(&backend);
        assert!(scans <= 9, "{scans} storage scans");
        assert!(keys <= 32, "{keys} keys read for 30 values below the bound");
    }

    fn setup_indexed_entities(ages: &[i64]) -> (Storage, IndexManager) {
        let storage = Storage::memory();
        let mut mgr = IndexManager::new();
        mgr.add_index(IndexDefinition::new("users".into(), vec!["age".into()]));

        for (i, &age) in ages.iter().enumerate() {
            let id = format!("u{i}");
            let entity = Entity::new("users".into(), id, json!({"age": age}));
            let mut batch = storage.batch();
            mgr.update_indexes(&mut batch, &entity, None);
            batch.commit().unwrap();
        }

        (storage, mgr)
    }

    #[test]
    fn range_lookup_returns_ids_in_range() {
        let (storage, mgr) = setup_indexed_entities(&[10, 20, 30, 40, 50]);

        let lower = keys::encode_value_for_index(&json!(20)).unwrap();
        let upper = keys::encode_value_for_index(&json!(40)).unwrap();
        let ids = mgr
            .lookup_by_range(
                &storage,
                "users",
                "age",
                Some((&lower, true)),
                Some((&upper, true)),
            )
            .unwrap();

        assert_eq!(ids.len(), 3);
        assert!(ids.contains(&"u1".to_string()));
        assert!(ids.contains(&"u2".to_string()));
        assert!(ids.contains(&"u3".to_string()));
    }

    #[test]
    fn range_lookup_exclusive_bounds() {
        let (storage, mgr) = setup_indexed_entities(&[10, 20, 30, 40, 50]);

        let lower = keys::encode_value_for_index(&json!(20)).unwrap();
        let upper = keys::encode_value_for_index(&json!(40)).unwrap();
        let ids = mgr
            .lookup_by_range(
                &storage,
                "users",
                "age",
                Some((&lower, false)),
                Some((&upper, false)),
            )
            .unwrap();

        assert_eq!(ids.len(), 1);
        assert!(ids.contains(&"u2".to_string()));
    }

    #[test]
    fn range_lookup_open_ended_lower() {
        let (storage, mgr) = setup_indexed_entities(&[10, 20, 30, 40, 50]);

        let upper = keys::encode_value_for_index(&json!(30)).unwrap();
        let ids = mgr
            .lookup_by_range(&storage, "users", "age", None, Some((&upper, false)))
            .unwrap();

        assert_eq!(ids.len(), 2);
        assert!(ids.contains(&"u0".to_string()));
        assert!(ids.contains(&"u1".to_string()));
    }

    #[test]
    fn range_lookup_open_ended_upper() {
        let (storage, mgr) = setup_indexed_entities(&[10, 20, 30, 40, 50]);

        let lower = keys::encode_value_for_index(&json!(30)).unwrap();
        let ids = mgr
            .lookup_by_range(&storage, "users", "age", Some((&lower, true)), None)
            .unwrap();

        assert_eq!(ids.len(), 3);
        assert!(ids.contains(&"u2".to_string()));
        assert!(ids.contains(&"u3".to_string()));
        assert!(ids.contains(&"u4".to_string()));
    }

    #[test]
    fn range_lookup_string_field() {
        let storage = Storage::memory();
        let mut mgr = IndexManager::new();
        mgr.add_index(IndexDefinition::new("users".into(), vec!["name".into()]));

        let names = ["alice", "bob", "carol", "dave", "eve"];
        for (i, name) in names.iter().enumerate() {
            let id = format!("u{i}");
            let entity = Entity::new("users".into(), id, json!({"name": name}));
            let mut batch = storage.batch();
            mgr.update_indexes(&mut batch, &entity, None);
            batch.commit().unwrap();
        }

        let lower = keys::encode_value_for_index(&json!("bob")).unwrap();
        let upper = keys::encode_value_for_index(&json!("dave")).unwrap();
        let ids = mgr
            .lookup_by_range(
                &storage,
                "users",
                "name",
                Some((&lower, true)),
                Some((&upper, true)),
            )
            .unwrap();

        assert_eq!(ids.len(), 3);
        assert!(ids.contains(&"u1".to_string()));
        assert!(ids.contains(&"u2".to_string()));
        assert!(ids.contains(&"u3".to_string()));
    }

    #[test]
    fn range_lookup_negative_numbers() {
        let (storage, mgr) = setup_indexed_entities(&[-20, -10, 0, 10, 20]);

        let lower = keys::encode_value_for_index(&json!(-10)).unwrap();
        let upper = keys::encode_value_for_index(&json!(10)).unwrap();
        let ids = mgr
            .lookup_by_range(
                &storage,
                "users",
                "age",
                Some((&lower, true)),
                Some((&upper, true)),
            )
            .unwrap();

        assert_eq!(ids.len(), 3);
        assert!(ids.contains(&"u1".to_string()));
        assert!(ids.contains(&"u2".to_string()));
        assert!(ids.contains(&"u3".to_string()));
    }

    #[test]
    fn persist_and_load_indexes_round_trip() {
        let storage = Storage::memory();
        let mut mgr = IndexManager::new();
        mgr.add_index(IndexDefinition::new(
            "users".into(),
            vec!["email".into(), "status".into()],
        ));
        mgr.add_index(IndexDefinition::new("posts".into(), vec!["title".into()]));

        for def in mgr.indexes.values() {
            let mut batch = storage.batch();
            IndexManager::persist_index(&mut batch, def).unwrap();
            batch.commit().unwrap();
        }

        let mut loaded = IndexManager::new();
        loaded.load_indexes(&storage).unwrap();

        assert_eq!(
            loaded.get_indexed_fields("users").unwrap(),
            &vec!["email".to_string(), "status".to_string()]
        );
        assert_eq!(
            loaded.get_indexed_fields("posts").unwrap(),
            &vec!["title".to_string()]
        );
        assert!(loaded.get_indexed_fields("nonexistent").is_none());
    }
}
