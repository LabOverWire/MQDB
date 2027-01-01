// Copyright 2025-2026 LabOverWire. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

mod background;
mod backup;
mod crud;
mod query;
mod schema_ops;
mod sharing;
mod subscriptions;
#[cfg(test)]
mod ttl_expiry_tests;

pub(crate) use backup::BACKUPS_DIR;
pub use backup::is_valid_backup_name;
pub use crud::{
    CallerContext, DerivedAccess, FrozenField, GranteeFrozenReferences, UpdatePrecondition,
};
pub(crate) use crud::{ReadAccess, refuses_direct_access};
pub(crate) use query::{ListQuery, RowScope};
pub use sharing::{GranteeIdentity, ShareActor};

use crate::consumer_group::ConsumerGroup;
use crate::dispatcher::EventDispatcher;
use crate::subscription_registry::SubscriptionRegistry;
use mqdb_core::config::DatabaseConfig;
use mqdb_core::constraint::ConstraintManager;
use mqdb_core::index::IndexManager;
use mqdb_core::outbox::Outbox;
use mqdb_core::relationship::RelationshipRegistry;
use mqdb_core::schema::SchemaRegistry;
use mqdb_core::storage::Storage;
use mqdb_core::types::{OwnershipConfig, ScopeConfig};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use tokio::sync::{Mutex, RwLock, watch};
use tokio::task::JoinHandle;

const ENTITY_NAMES_KEY: &[u8] = b"meta/entity_names";

#[derive(Debug, Clone)]
pub struct SubscriptionResult {
    pub id: String,
    pub assigned_partitions: Option<Vec<u8>>,
}

#[derive(Clone)]
pub struct Database {
    storage: Arc<Storage>,
    registry: Arc<SubscriptionRegistry>,
    dispatcher: Arc<EventDispatcher>,
    outbox: Arc<Outbox>,
    index_manager: Arc<RwLock<IndexManager>>,
    index_admin_lock: Arc<Mutex<()>>,
    relationship_registry: Arc<RwLock<RelationshipRegistry>>,
    schema_registry: Arc<RwLock<SchemaRegistry>>,
    constraint_manager: Arc<RwLock<ConstraintManager>>,
    consumer_groups: Arc<RwLock<HashMap<String, ConsumerGroup>>>,
    entity_names: Arc<RwLock<HashSet<String>>>,
    config: Arc<DatabaseConfig>,
    shutdown_tx: watch::Sender<bool>,
    expiry_ownership: watch::Sender<Arc<OwnershipConfig>>,
    expiry_scope: watch::Sender<Arc<ScopeConfig>>,
    background_handles: Arc<std::sync::Mutex<Vec<JoinHandle<()>>>>,
}

impl Database {
    pub async fn open<P: AsRef<std::path::Path>>(path: P) -> mqdb_core::error::Result<Self> {
        let config = DatabaseConfig::new(path.as_ref().to_path_buf());
        Self::open_with_config(config).await
    }

    pub async fn open_without_background_tasks<P: AsRef<std::path::Path>>(
        path: P,
    ) -> mqdb_core::error::Result<Self> {
        let config = DatabaseConfig::new(path.as_ref().to_path_buf()).without_background_tasks();
        Self::open_with_config(config).await
    }

    pub async fn open_with_config(config: DatabaseConfig) -> mqdb_core::error::Result<Self> {
        backup::refuse_unfinished_restore(&config.path)?;
        let storage = if let Some(ref passphrase) = config.passphrase {
            Arc::new(Storage::open_encrypted(
                &config.path,
                passphrase,
                config.durability,
            )?)
        } else {
            Arc::new(Storage::open(&config.path, config.durability)?)
        };
        Self::init_with_storage(storage, config).await
    }

    pub async fn open_with_backend(
        backend: Arc<dyn mqdb_core::storage::StorageBackend>,
        config: DatabaseConfig,
    ) -> mqdb_core::error::Result<Self> {
        let storage = Arc::new(Storage::with_backend(backend));
        Self::init_with_storage(storage, config).await
    }

    async fn init_with_storage(
        storage: Arc<Storage>,
        config: DatabaseConfig,
    ) -> mqdb_core::error::Result<Self> {
        let registry = Arc::new(SubscriptionRegistry::new(Arc::clone(&storage)));
        let consumer_groups = Arc::new(RwLock::new(HashMap::new()));
        let dispatcher = Arc::new(EventDispatcher::new(
            Arc::clone(&registry),
            config.event_channel_capacity,
            Arc::clone(&consumer_groups),
            config.shared_subscription.num_partitions,
        ));
        let outbox = Arc::new(Outbox::new(Arc::clone(&storage)));
        let mut index_manager = IndexManager::new();
        index_manager.load_indexes(&storage)?;
        index_manager.migrate_numeric_index_keys(&storage)?;
        let index_manager = Arc::new(RwLock::new(index_manager));
        let relationship_registry = Arc::new(RwLock::new(RelationshipRegistry::new()));

        let mut schema_registry = SchemaRegistry::new();
        schema_registry.load_schemas(&storage)?;
        let schema_registry = Arc::new(RwLock::new(schema_registry));

        let mut constraint_manager = ConstraintManager::new();
        constraint_manager.load_constraints(&storage)?;
        constraint_manager.migrate_composite_unique_guards(&storage)?;
        let constraint_manager = Arc::new(RwLock::new(constraint_manager));

        let mut entity_names: HashSet<String> = HashSet::new();
        for name in schema_registry.read().await.entity_names() {
            entity_names.insert(name);
        }
        for name in constraint_manager.read().await.entity_names() {
            entity_names.insert(name);
        }
        let persisted = storage
            .get(ENTITY_NAMES_KEY)?
            .and_then(|bytes| serde_json::from_slice::<HashSet<String>>(&bytes).ok());
        if let Some(names) = persisted {
            entity_names.extend(names);
        } else {
            for key in storage.prefix_scan_keys(b"data/")? {
                if let Ok((entity, _)) = mqdb_core::keys::decode_data_key(&key)
                    && !entity.starts_with('_')
                {
                    entity_names.insert(entity);
                }
            }
            storage.insert(ENTITY_NAMES_KEY, &serde_json::to_vec(&entity_names)?)?;
        }
        let entity_names = Arc::new(RwLock::new(entity_names));

        registry.load().await?;

        let db = Self {
            storage,
            registry,
            dispatcher,
            outbox,
            index_manager,
            index_admin_lock: Arc::new(Mutex::new(())),
            relationship_registry,
            schema_registry,
            constraint_manager,
            consumer_groups,
            entity_names,
            config: Arc::new(config),
            shutdown_tx: watch::Sender::new(false),
            expiry_ownership: watch::Sender::new(Arc::new(OwnershipConfig::default())),
            expiry_scope: watch::Sender::new(Arc::new(ScopeConfig::default())),
            background_handles: Arc::new(std::sync::Mutex::new(Vec::new())),
        };
        let handles = db.spawn_background_tasks();
        db.background_handles
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .extend(handles);
        Ok(db)
    }

    pub(crate) fn set_expiry_ownership(&self, ownership: Arc<OwnershipConfig>) {
        self.expiry_ownership.send_replace(ownership);
    }

    pub(crate) fn set_expiry_scope(&self, scope: Arc<ScopeConfig>) {
        self.expiry_scope.send_replace(scope);
    }

    pub fn shutdown(&self) {
        self.shutdown_tx.send_replace(true);
        tracing::info!("database shutdown signal sent");
    }

    pub async fn close(self) {
        self.shutdown_tx.send_replace(true);
        let handles: Vec<_> = self
            .background_handles
            .lock()
            .map(|mut guard| guard.drain(..).collect())
            .unwrap_or_default();
        for handle in handles {
            if let Err(e) = handle.await {
                tracing::warn!(%e, "database background task ended abnormally");
            }
        }
    }

    #[must_use]
    pub fn path(&self) -> &std::path::Path {
        &self.config.path
    }

    #[must_use]
    pub fn num_partitions(&self) -> u8 {
        self.config.shared_subscription.num_partitions
    }

    #[must_use]
    pub fn event_receiver(
        &self,
    ) -> tokio::sync::broadcast::Receiver<mqdb_core::events::ChangeEvent> {
        self.dispatcher.subscribe()
    }

    pub async fn entity_names(&self) -> Vec<String> {
        let names = self.entity_names.read().await;
        let mut result: Vec<String> = names.iter().cloned().collect();
        result.sort();
        result
    }

    pub async fn register_entity_name(&self, name: &str) {
        if !name.starts_with('_') {
            let mut names = self.entity_names.write().await;
            if names.insert(name.to_string())
                && let Ok(bytes) = serde_json::to_vec(&*names)
                && let Err(e) = self.storage.insert(ENTITY_NAMES_KEY, &bytes)
            {
                tracing::warn!("failed to persist entity names: {e}");
            }
        }
    }

    #[must_use]
    pub fn entity_record_count(&self, entity_name: &str) -> usize {
        let prefix = format!("data/{entity_name}/");
        self.storage.prefix_count(prefix.as_bytes()).unwrap_or(0)
    }

    pub async fn all_schemas(&self) -> Vec<mqdb_core::schema::Schema> {
        let registry = self.schema_registry.read().await;
        let names = registry.entity_names();
        names
            .iter()
            .filter_map(|name| registry.get_schema(name).cloned())
            .collect()
    }

    pub async fn all_constraints(
        &self,
    ) -> std::collections::HashMap<String, Vec<mqdb_core::constraint::Constraint>> {
        let manager = self.constraint_manager.read().await;
        manager.all_constraints().clone()
    }
}

impl Drop for Database {
    fn drop(&mut self) {
        self.shutdown_tx.send_replace(true);
        let handles: Vec<_> = self
            .background_handles
            .lock()
            .map(|mut guard| guard.drain(..).collect())
            .unwrap_or_default();
        for handle in handles {
            handle.abort();
        }
    }
}

#[cfg(test)]
mod tests {
    use mqdb_core::types::Filter;

    #[test]
    fn test_glob_match() {
        assert!(Filter::glob_match("Alice", "*li*"));
        assert!(Filter::glob_match("Charlie", "*li*"));
        assert!(!Filter::glob_match("Bob", "*li*"));
        assert!(!Filter::glob_match("David", "*li*"));

        assert!(Filter::glob_match("test@example.com", "*@example.com"));
        assert!(Filter::glob_match("a@example.com", "*@example.com"));

        assert!(Filter::glob_match("Charlie", "*lie"));
        assert!(!Filter::glob_match("Alice", "*lie"));
    }
}
