// Copyright 2025-2026 LabOverWire. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

mod constraints;
mod crud;
mod crypto;
mod cursor;
mod execute;
mod indexeddb;
mod migration;
mod query;
mod schema;
mod subscriptions;
mod types;

#[cfg(test)]
mod tests;

pub use cursor::WasmCursor;
pub use indexeddb::{IndexedDbBackend, IndexedDbBatch};

use constraints::{KeyPlacement, StoredConstraint};
use indexeddb::IndexedDbBackend as IdbBackend;
use mqdb_core::storage::{AsyncStorageBackend, Storage};
use mqdb_core::{
    AdminOperation, ChangeEvent, FieldDefinition, FieldType, Filter, OnDeleteAction, Operation,
    Pagination, Request, Schema, SortDirection, SortOrder, build_request, match_pattern,
    parse_admin_topic, parse_db_topic,
};
use serde::{Deserialize, Serialize};
use std::cell::{Ref, RefCell, RefMut};
use std::collections::{HashMap, HashSet, VecDeque};
use std::rc::Rc;
use std::sync::Arc;
use types::{
    CountOptions, CursorOptions, DatabaseInner, FieldDefJs, FilterJs, ForeignKeyEntry, ListOptions,
    PaginationJs, Relationship, SchemaDefinition, SortOrderJs, StorageKind, SubscriptionEntry,
    SubscriptionMode, deserialize_js, serialize_event, serialize_js,
};
use wasm_bindgen::prelude::*;

#[wasm_bindgen(start)]
pub fn init() {
    console_error_panic_hook::set_once();
}

#[wasm_bindgen(js_name = "Database")]
pub struct WasmDatabase {
    storage: Rc<StorageKind>,
    inner: Rc<RefCell<DatabaseInner>>,
}

#[wasm_bindgen(js_class = "Database")]
impl WasmDatabase {
    #[wasm_bindgen(constructor)]
    #[must_use]
    pub fn new() -> WasmDatabase {
        let storage = Arc::new(Storage::memory());
        Self::with_storage(StorageKind::memory(storage))
    }

    #[allow(clippy::missing_errors_doc)]
    #[wasm_bindgen(js_name = "openPersistent")]
    pub async fn open_persistent(db_name: &str) -> Result<WasmDatabase, JsValue> {
        let backend = IdbBackend::open(db_name)
            .await
            .map_err(|e| JsValue::from_str(&e.to_string()))?;
        let db = Self::with_storage(StorageKind::indexed_db(backend));
        db.load_metadata_async().await?;
        Ok(db)
    }

    #[allow(clippy::missing_errors_doc)]
    #[wasm_bindgen(js_name = "openEncrypted")]
    pub async fn open_encrypted(db_name: &str, passphrase: &str) -> Result<WasmDatabase, JsValue> {
        use crypto::{CHECK_KEY, CHECK_PLAINTEXT, CryptoHandle, SALT_KEY, generate_salt};
        use mqdb_core::storage::AsyncStorageBackend;

        let backend = IdbBackend::open(db_name)
            .await
            .map_err(|e| JsValue::from_str(&e.to_string()))?;

        let existing_salt = backend
            .get(SALT_KEY)
            .await
            .map_err(|e| JsValue::from_str(&e.to_string()))?;

        let salt = if let Some(s) = existing_salt {
            s
        } else {
            let new_salt = generate_salt().map_err(|e| JsValue::from_str(&e.to_string()))?;
            backend
                .insert(SALT_KEY, &new_salt)
                .await
                .map_err(|e| JsValue::from_str(&e.to_string()))?;
            new_salt.to_vec()
        };

        let handle = CryptoHandle::derive_from_passphrase(passphrase, &salt)
            .await
            .map_err(|e| JsValue::from_str(&e.to_string()))?;

        let existing_check = backend
            .get(CHECK_KEY)
            .await
            .map_err(|e| JsValue::from_str(&e.to_string()))?;

        if let Some(encrypted_check) = existing_check {
            handle
                .decrypt(CHECK_KEY, &encrypted_check)
                .await
                .map_err(|_| JsValue::from_str("invalid passphrase"))?;
        } else {
            let encrypted = handle
                .encrypt(CHECK_KEY, CHECK_PLAINTEXT)
                .await
                .map_err(|e| JsValue::from_str(&e.to_string()))?;
            backend
                .insert(CHECK_KEY, &encrypted)
                .await
                .map_err(|e| JsValue::from_str(&e.to_string()))?;
        }

        let db = Self::with_storage(StorageKind::encrypted_indexed_db(backend, handle));
        db.load_metadata_async().await?;
        Ok(db)
    }
}

impl WasmDatabase {
    async fn load_metadata_async(&self) -> Result<(), JsValue> {
        self.load_schemas().await?;
        self.load_constraints().await?;
        self.load_indexes().await?;
        self.migrate_numeric_index_keys().await?;
        self.load_relationships().await?;
        self.recover_id_counters().await?;
        Ok(())
    }

    async fn load_schemas(&self) -> Result<(), JsValue> {
        let prefix = b"meta/schema/";
        let items = self.storage.prefix_scan(prefix).await?;
        let mut inner = self.borrow_inner_mut()?;
        for (key, value) in items {
            let key_str = std::str::from_utf8(&key)
                .map_err(|e| JsValue::from_str(&format!("invalid key: {e}")))?;
            let entity = key_str
                .strip_prefix("meta/schema/")
                .ok_or_else(|| JsValue::from_str("invalid schema key"))?;
            let schema: Schema = serde_json::from_slice(&value)
                .map_err(|e| JsValue::from_str(&format!("invalid schema data: {e}")))?;
            inner.schemas.insert(entity.to_string(), schema);
        }
        Ok(())
    }

    async fn load_constraints(&self) -> Result<(), JsValue> {
        let items = self
            .storage
            .prefix_scan(constraints::CONSTRAINT_PREFIX.as_bytes())
            .await?;
        let mut stored = Vec::new();
        let mut pinned = HashSet::new();
        for (key, value) in items {
            match StoredConstraint::from_stored(&key, &value)? {
                Some((constraint, KeyPlacement::Movable)) => stored.push((key, constraint)),
                Some((constraint, KeyPlacement::Pinned)) => {
                    pinned.insert(key.clone());
                    stored.push((key, constraint));
                }
                None => {}
            }
        }

        let mut seen: HashSet<Vec<u8>> = stored
            .iter()
            .filter(|(key, constraint)| *key == constraint.key())
            .map(|(key, _)| key.clone())
            .collect();
        let mut loaded = Vec::with_capacity(stored.len());
        let mut legacy_keys = Vec::new();
        let mut rekeyed = Vec::new();
        for (key, constraint) in stored {
            let current = constraint.key();
            if key == current || pinned.contains(&key) || pinned.contains(&current) {
                loaded.push(constraint);
                continue;
            }
            legacy_keys.push(key);
            if seen.insert(current.clone()) {
                let value = self
                    .storage
                    .encrypt_if_needed(&current, &constraint.to_bytes()?)
                    .await?;
                rekeyed.push((current, value));
                loaded.push(constraint);
            }
        }

        if !legacy_keys.is_empty() {
            let mut batch = self.storage.batch();
            for key in legacy_keys {
                batch.remove(key);
            }
            for (key, value) in rekeyed {
                batch.insert(key, value);
            }
            batch.commit().await?;
        }

        let mut inner = self.borrow_inner_mut()?;
        for constraint in loaded {
            constraint.apply(&mut inner);
        }
        Ok(())
    }

    async fn load_indexes(&self) -> Result<(), JsValue> {
        let prefix = b"meta/index/";
        let items = self.storage.prefix_scan(prefix).await?;
        let mut inner = self.borrow_inner_mut()?;
        for (key, value) in items {
            let key_str = std::str::from_utf8(&key)
                .map_err(|e| JsValue::from_str(&format!("invalid key: {e}")))?;
            let entity = key_str
                .strip_prefix("meta/index/")
                .ok_or_else(|| JsValue::from_str("invalid index key"))?;
            let index_defs: Vec<Vec<String>> = serde_json::from_slice(&value)
                .map_err(|e| JsValue::from_str(&format!("invalid index data: {e}")))?;
            inner.indexes.insert(entity.to_string(), index_defs);
        }
        Ok(())
    }

    async fn migrate_numeric_index_keys(&self) -> Result<(), JsValue> {
        use mqdb_core::keys;
        let marker = keys::encode_meta_key(keys::INDEX_KEY_FORMAT_NAME);
        let stored = self.storage.get(&marker).await?;
        let format = keys::decode_index_key_format(stored.as_deref())
            .map_err(|e| JsValue::from_str(&e.to_string()))?;
        if format >= keys::INDEX_KEY_FORMAT {
            return Ok(());
        }
        let prefix = format!("{}/", keys::WASM_INDEX_PREFIX);
        let index_keys = self.storage.prefix_scan_keys(prefix.as_bytes()).await?;
        for page in index_keys.chunks(keys::INDEX_KEY_MIGRATION_PAGE) {
            let mut batch = self.storage.batch();
            for key in page {
                let mut current = false;
                let mut rewrites = Vec::new();
                for (entity, id) in migration::record_candidates(key) {
                    let data_key = keys::encode_data_key(&entity, &id);
                    let Some(data) = self.storage.get(&data_key).await? else {
                        continue;
                    };
                    let Ok(record) = serde_json::from_slice::<serde_json::Value>(&data) else {
                        continue;
                    };
                    let reading = migration::read_key(key, &entity, &id, &record);
                    current |= reading.current;
                    rewrites.extend(reading.rewrites);
                }
                if rewrites.is_empty() {
                    continue;
                }
                if !current {
                    batch.remove(key.clone());
                }
                for rewritten in rewrites {
                    batch.insert(rewritten, Vec::new());
                }
            }
            batch.commit().await?;
        }
        self.storage
            .insert(&marker, &keys::encode_index_key_format())
            .await
    }

    async fn load_relationships(&self) -> Result<(), JsValue> {
        let prefix = b"meta/relationship/";
        let items = self.storage.prefix_scan(prefix).await?;
        let mut inner = self.borrow_inner_mut()?;
        for (key, value) in items {
            let key_str = std::str::from_utf8(&key)
                .map_err(|e| JsValue::from_str(&format!("invalid key: {e}")))?;
            let rest = key_str
                .strip_prefix("meta/relationship/")
                .ok_or_else(|| JsValue::from_str("invalid relationship key"))?;

            let parts: Vec<&str> = rest.splitn(2, '/').collect();
            if parts.len() < 2 {
                continue;
            }

            let source_entity = parts[0];
            let field = parts[1];
            let data: serde_json::Value = serde_json::from_slice(&value)
                .map_err(|e| JsValue::from_str(&format!("invalid relationship: {e}")))?;

            let target_entity = data
                .get("target_entity")
                .and_then(|v| v.as_str())
                .unwrap_or("");
            let default_suffix = format!("{field}_id");
            let field_suffix = data
                .get("field_suffix")
                .and_then(|v| v.as_str())
                .unwrap_or(&default_suffix);

            inner
                .relationships
                .entry(source_entity.to_string())
                .or_default()
                .push(Relationship {
                    field: field.to_string(),
                    target_entity: target_entity.to_string(),
                    field_suffix: field_suffix.to_string(),
                });
        }
        Ok(())
    }

    async fn recover_id_counters(&self) -> Result<(), JsValue> {
        let prefix = b"data/";
        let items = self.storage.prefix_scan(prefix).await?;
        let mut max_ids: HashMap<String, u64> = HashMap::new();

        for (key, _) in items {
            let Ok(key_str) = std::str::from_utf8(&key) else {
                continue;
            };
            let Some(rest) = key_str.strip_prefix("data/") else {
                continue;
            };
            let Some(slash_pos) = rest.find('/') else {
                continue;
            };
            let entity = &rest[..slash_pos];
            let id_str = &rest[slash_pos + 1..];
            if let Ok(id_num) = id_str.parse::<u64>() {
                let current_max = max_ids.entry(entity.to_string()).or_insert(0);
                if id_num > *current_max {
                    *current_max = id_num;
                }
            }
        }

        let mut inner = self.borrow_inner_mut()?;
        for (entity, max_id) in max_ids {
            inner.id_counters.insert(entity, max_id);
        }
        Ok(())
    }
}

impl WasmDatabase {
    fn with_storage(storage: StorageKind) -> Self {
        Self {
            storage: Rc::new(storage),
            inner: Rc::new(RefCell::new(DatabaseInner {
                schemas: HashMap::new(),
                subscriptions: HashMap::new(),
                unique_constraints: HashMap::new(),
                not_null_constraints: HashMap::new(),
                foreign_keys: Vec::new(),
                indexes: HashMap::new(),
                id_counters: HashMap::new(),
                round_robin_counters: HashMap::new(),
                relationships: HashMap::new(),
            })),
        }
    }
}

impl WasmDatabase {
    pub(crate) fn borrow_inner(&self) -> Result<Ref<'_, DatabaseInner>, JsValue> {
        self.inner
            .try_borrow()
            .map_err(|_| JsValue::from_str("database is busy (concurrent access)"))
    }

    pub(crate) fn borrow_inner_mut(&self) -> Result<RefMut<'_, DatabaseInner>, JsValue> {
        self.inner
            .try_borrow_mut()
            .map_err(|_| JsValue::from_str("database is busy (concurrent mutable access)"))
    }
}

impl Default for WasmDatabase {
    fn default() -> Self {
        Self::new()
    }
}
