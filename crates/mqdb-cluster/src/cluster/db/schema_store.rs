// Copyright 2025-2026 LabOverWire. All rights reserved.
// SPDX-License-Identifier: AGPL-3.0-only

use super::partition::schema_partition;
use crate::cluster::protocol::Operation;
use crate::cluster::{NodeId, PartitionId};
use bebytes::BeBytes;
use mqdb_core::schema::Schema;
use std::collections::HashMap;
use std::sync::RwLock;

#[derive(Debug, Clone, PartialEq, Eq, BeBytes)]
pub struct ClusterSchema {
    pub version: u8,
    pub entity_len: u16,
    #[FromField(entity_len)]
    pub entity: Vec<u8>,
    pub schema_version: u64,
    pub state: u8,
    pub data_len: u32,
    #[FromField(data_len)]
    pub data: Vec<u8>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum SchemaState {
    Active = 0,
    PendingAdd = 1,
    PendingDrop = 2,
    Dropped = 3,
}

impl From<u8> for SchemaState {
    fn from(v: u8) -> Self {
        match v {
            1 => Self::PendingAdd,
            2 => Self::PendingDrop,
            3 => Self::Dropped,
            _ => Self::Active,
        }
    }
}

impl ClusterSchema {
    /// # Errors
    /// Returns `TooLarge` if the entity name does not fit in a `u16` length or
    /// the schema data does not fit in a `u32` length.
    pub fn create(
        entity: &str,
        schema_version: u64,
        state: SchemaState,
        data: &[u8],
    ) -> Result<Self, SchemaStoreError> {
        let too_large = |_| SchemaStoreError::TooLarge;
        Ok(Self {
            version: 1,
            entity_len: u16::try_from(entity.len()).map_err(too_large)?,
            entity: entity.as_bytes().to_vec(),
            schema_version,
            state: state as u8,
            data_len: u32::try_from(data.len()).map_err(too_large)?,
            data: data.to_vec(),
        })
    }

    #[must_use]
    pub fn entity_str(&self) -> &str {
        std::str::from_utf8(&self.entity).unwrap_or("")
    }

    #[must_use]
    pub fn state(&self) -> SchemaState {
        SchemaState::from(self.state)
    }

    #[must_use]
    pub fn partition(&self) -> PartitionId {
        schema_partition(self.entity_str())
    }

    /// # Errors
    /// Returns `UnreadableSchema` if the stored bytes are neither a schema nor
    /// a field map that agent mode would accept.
    pub fn parsed(&self) -> Result<Schema, UnreadableSchema> {
        let entity = self.entity_str();
        let from_field_map = || {
            serde_json::from_slice::<serde_json::Value>(&self.data)
                .and_then(|payload| Schema::from_field_map(entity, payload))
        };
        serde_json::from_slice::<Schema>(&self.data)
            .map(|schema| Schema {
                entity: entity.to_string(),
                ..schema
            })
            .or_else(|_| from_field_map())
            .map_err(|parse_error| UnreadableSchema {
                entity: entity.to_string(),
                reason: parse_error.to_string(),
            })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnreadableSchema {
    entity: String,
    reason: String,
}

impl UnreadableSchema {
    pub const CODE: u16 = 500;
}

impl std::fmt::Display for UnreadableSchema {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "stored schema for '{}' cannot be read ({}); set the schema again",
            self.entity, self.reason
        )
    }
}

impl std::error::Error for UnreadableSchema {}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SchemaStoreError {
    NotFound,
    AlreadyExists,
    SerializationError,
    InvalidState,
    StoreFailed,
    TooLarge,
}

impl std::fmt::Display for SchemaStoreError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotFound => write!(f, "schema not found"),
            Self::AlreadyExists => write!(f, "schema already exists"),
            Self::SerializationError => write!(f, "serialization error"),
            Self::InvalidState => write!(f, "invalid schema state"),
            Self::StoreFailed => write!(f, "the schema could not be stored"),
            Self::TooLarge => write!(f, "the schema or its entity name is too large to store"),
        }
    }
}

impl std::error::Error for SchemaStoreError {}

/// Cluster-wide schema catalog.
///
/// Schemas are broadcast state: every node holds the full catalog and every
/// partition snapshot ships all entries. There is intentionally no
/// per-partition clearing API — a partition wipe must not drop catalog
/// entries that every node is supposed to hold.
pub struct SchemaStore {
    node_id: NodeId,
    schemas: RwLock<HashMap<String, ClusterSchema>>,
}

impl SchemaStore {
    #[must_use]
    pub fn new(node_id: NodeId) -> Self {
        Self {
            node_id,
            schemas: RwLock::new(HashMap::new()),
        }
    }

    /// # Panics
    /// Panics if the internal lock is poisoned.
    ///
    /// # Errors
    /// Returns `AlreadyExists` if the schema already exists.
    pub fn prepare_register(
        &self,
        entity: &str,
        schema_data: &[u8],
    ) -> Result<ClusterSchema, SchemaStoreError> {
        if self.schemas.read().unwrap().contains_key(entity) {
            return Err(SchemaStoreError::AlreadyExists);
        }
        ClusterSchema::create(entity, 1, SchemaState::Active, schema_data)
    }

    /// # Panics
    /// Panics if the internal lock is poisoned.
    #[must_use]
    pub fn get(&self, entity: &str) -> Option<ClusterSchema> {
        self.schemas.read().unwrap().get(entity).cloned()
    }

    /// # Panics
    /// Panics if the internal lock is poisoned.
    ///
    /// # Errors
    /// Returns `NotFound` if the schema does not exist.
    pub fn prepare_update(
        &self,
        entity: &str,
        schema_data: &[u8],
    ) -> Result<ClusterSchema, SchemaStoreError> {
        let schemas = self.schemas.read().unwrap();
        let existing = schemas.get(entity).ok_or(SchemaStoreError::NotFound)?;
        ClusterSchema::create(
            entity,
            existing.schema_version + 1,
            SchemaState::Active,
            schema_data,
        )
    }

    /// # Panics
    /// Panics if the internal lock is poisoned.
    ///
    /// # Errors
    /// Returns `NotFound` if the schema does not exist.
    pub fn drop_schema(&self, entity: &str) -> Result<ClusterSchema, SchemaStoreError> {
        let mut schemas = self.schemas.write().unwrap();
        let existing = schemas.get(entity).ok_or(SchemaStoreError::NotFound)?;
        let schema = ClusterSchema {
            state: SchemaState::Dropped as u8,
            ..existing.clone()
        };
        schemas.insert(entity.to_string(), schema.clone());
        Ok(schema)
    }

    /// # Panics
    /// Panics if the internal lock is poisoned.
    #[must_use]
    pub fn list(&self) -> Vec<ClusterSchema> {
        self.schemas
            .read()
            .unwrap()
            .values()
            .filter(|s| s.state() == SchemaState::Active)
            .cloned()
            .collect()
    }

    /// # Panics
    /// Panics if the internal lock is poisoned.
    #[must_use]
    pub fn count(&self) -> usize {
        self.schemas.read().unwrap().len()
    }

    #[must_use]
    pub fn serialize(schema: &ClusterSchema) -> Vec<u8> {
        schema.to_be_bytes()
    }

    #[must_use]
    pub fn deserialize(bytes: &[u8]) -> Option<ClusterSchema> {
        ClusterSchema::try_from_be_bytes(bytes).ok().map(|(s, _)| s)
    }

    /// # Panics
    /// Panics if the internal lock is poisoned.
    ///
    /// # Errors
    /// Returns `SerializationError` if deserialization fails.
    pub fn apply_replicated(
        &self,
        operation: Operation,
        id: &str,
        data: &[u8],
    ) -> Result<(), SchemaStoreError> {
        match operation {
            Operation::Insert | Operation::Update => {
                let schema = Self::deserialize(data).ok_or(SchemaStoreError::SerializationError)?;
                self.schemas.write().unwrap().insert(id.to_string(), schema);
                Ok(())
            }
            Operation::Delete => {
                self.schemas.write().unwrap().remove(id);
                Ok(())
            }
        }
    }

    /// # Panics
    /// Panics if the internal lock is poisoned.
    #[must_use]
    pub fn is_valid_for_write(&self, entity: &str) -> bool {
        self.schemas
            .read()
            .unwrap()
            .get(entity)
            .is_some_and(|s| s.state() == SchemaState::Active)
    }

    /// # Panics
    /// Panics if the internal lock is poisoned.
    ///
    /// # Errors
    /// Returns `TooLarge` if a length does not fit its field in the export.
    pub fn export_for_partition(
        &self,
        partition: PartitionId,
    ) -> Result<Vec<u8>, SchemaStoreError> {
        let schemas = self.schemas.read().unwrap();
        let iter = schemas.iter().filter(|(_, s)| s.partition() == partition);
        Self::serialize_entries(iter)
    }

    /// Exports every schema regardless of partition.
    ///
    /// Schemas are cluster-wide broadcast state — every node needs the full
    /// catalog to validate writes locally. Per-partition snapshots use this so
    /// a joining node receives the complete schema set, not only the schemas
    /// whose `schema_partition(entity)` happens to land on a partition it owns.
    ///
    /// # Panics
    /// Panics if the internal lock is poisoned.
    ///
    /// # Errors
    /// Returns `TooLarge` if a length does not fit its field in the export.
    pub fn export_all(&self) -> Result<Vec<u8>, SchemaStoreError> {
        let schemas = self.schemas.read().unwrap();
        Self::serialize_entries(schemas.iter())
    }

    fn serialize_entries<'a, I>(iter: I) -> Result<Vec<u8>, SchemaStoreError>
    where
        I: Iterator<Item = (&'a String, &'a ClusterSchema)>,
    {
        let too_large = |_| SchemaStoreError::TooLarge;
        let entries: Vec<_> = iter.collect();
        let mut buf = Vec::new();
        buf.extend_from_slice(
            &u32::try_from(entries.len())
                .map_err(too_large)?
                .to_be_bytes(),
        );

        for (key, schema) in entries {
            let key_bytes = key.as_bytes();
            buf.extend_from_slice(
                &u16::try_from(key_bytes.len())
                    .map_err(too_large)?
                    .to_be_bytes(),
            );
            buf.extend_from_slice(key_bytes);

            let data = Self::serialize(schema);
            buf.extend_from_slice(&u32::try_from(data.len()).map_err(too_large)?.to_be_bytes());
            buf.extend_from_slice(&data);
        }

        Ok(buf)
    }

    /// # Panics
    /// Panics if the internal lock is poisoned.
    ///
    /// # Errors
    /// Returns `SerializationError` if a key fails UTF-8 parsing or a schema
    /// fails to deserialize.
    pub fn import_schemas(&self, data: &[u8]) -> Result<usize, SchemaStoreError> {
        if data.len() < 4 {
            return Ok(0);
        }

        let count = u32::from_be_bytes([data[0], data[1], data[2], data[3]]) as usize;
        let mut offset = 4;
        let mut imported = 0;

        for _ in 0..count {
            if offset + 2 > data.len() {
                break;
            }
            let key_len = u16::from_be_bytes([data[offset], data[offset + 1]]) as usize;
            offset += 2;

            if offset + key_len > data.len() {
                break;
            }
            let key = std::str::from_utf8(&data[offset..offset + key_len])
                .map_err(|_| SchemaStoreError::SerializationError)?;
            offset += key_len;

            if offset + 4 > data.len() {
                break;
            }
            let data_len = u32::from_be_bytes([
                data[offset],
                data[offset + 1],
                data[offset + 2],
                data[offset + 3],
            ]) as usize;
            offset += 4;

            if offset + data_len > data.len() {
                break;
            }
            let schema_bytes = &data[offset..offset + data_len];
            offset += data_len;

            let schema =
                Self::deserialize(schema_bytes).ok_or(SchemaStoreError::SerializationError)?;
            self.schemas
                .write()
                .unwrap()
                .insert(key.to_string(), schema);
            imported += 1;
        }

        Ok(imported)
    }
}

impl std::fmt::Debug for SchemaStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SchemaStore")
            .field("node_id", &self.node_id)
            .field("schema_count", &self.count())
            .finish_non_exhaustive()
    }
}

#[must_use]
pub fn schema_key(entity: &str) -> String {
    let partition = schema_partition(entity);
    format!("_db_schema/p{}/{entity}", partition.get())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::test_support::register_schema;

    fn node(id: u16) -> NodeId {
        NodeId::validated(id).unwrap()
    }

    #[test]
    fn prepared_schemas_leave_the_catalog_unchanged() {
        let store = SchemaStore::new(node(1));

        store.prepare_register("users", b"{v1}").unwrap();
        assert!(store.get("users").is_none());

        register_schema(&store, "users", b"{v1}");
        store.prepare_update("users", b"{v2}").unwrap();
        let kept = store.get("users").unwrap();
        assert_eq!(
            (kept.schema_version, kept.data.as_slice()),
            (1, &b"{v1}"[..])
        );
    }

    #[test]
    fn cluster_schema_bebytes_roundtrip() {
        let schema =
            ClusterSchema::create("users", 1, SchemaState::Active, b"{\"fields\":[]}").unwrap();
        let bytes = SchemaStore::serialize(&schema);
        let parsed = SchemaStore::deserialize(&bytes).unwrap();

        assert_eq!(schema.entity, parsed.entity);
        assert_eq!(schema.schema_version, parsed.schema_version);
        assert_eq!(schema.data, parsed.data);
    }

    #[test]
    fn register_and_get() {
        let store = SchemaStore::new(node(1));

        register_schema(&store, "users", b"{\"fields\":[]}");
        let schema = store.get("users").unwrap();

        assert_eq!(schema.entity_str(), "users");
        assert_eq!(schema.schema_version, 1);
        assert_eq!(schema.state(), SchemaState::Active);
    }

    #[test]
    fn register_duplicate_fails() {
        let store = SchemaStore::new(node(1));

        register_schema(&store, "users", b"{}");
        let result = store.prepare_register("users", b"{}");

        assert_eq!(result, Err(SchemaStoreError::AlreadyExists));
    }

    #[test]
    fn update_increments_version() {
        let store = SchemaStore::new(node(1));

        register_schema(&store, "users", b"{v1}");
        let updated = store.prepare_update("users", b"{v2}").unwrap();

        assert_eq!(updated.schema_version, 2);
        assert_eq!(updated.data, b"{v2}");
    }

    #[test]
    fn drop_marks_as_dropped() {
        let store = SchemaStore::new(node(1));

        register_schema(&store, "users", b"{}");
        let dropped = store.drop_schema("users").unwrap();

        assert_eq!(dropped.state(), SchemaState::Dropped);

        let list = store.list();
        assert!(list.is_empty());
    }

    #[test]
    fn is_valid_for_write_checks_state() {
        let store = SchemaStore::new(node(1));

        assert!(!store.is_valid_for_write("users"));

        register_schema(&store, "users", b"{}");
        assert!(store.is_valid_for_write("users"));

        store.drop_schema("users").unwrap();
        assert!(!store.is_valid_for_write("users"));
    }

    #[test]
    fn apply_replicated_insert() {
        let store = SchemaStore::new(node(1));
        let schema = ClusterSchema::create("orders", 1, SchemaState::Active, b"{}").unwrap();
        let data = SchemaStore::serialize(&schema);

        store
            .apply_replicated(Operation::Insert, "orders", &data)
            .unwrap();

        assert!(store.get("orders").is_some());
    }

    #[test]
    fn export_import_roundtrip_preserves_partition() {
        let src = SchemaStore::new(node(1));
        let dst = SchemaStore::new(node(2));

        register_schema(&src, "alpha", b"{}");
        register_schema(&src, "beta", b"{}");
        register_schema(&src, "gamma", b"{}");

        let target_partition = src.get("alpha").unwrap().partition();

        let other_partition_count = src
            .list()
            .iter()
            .filter(|s| s.partition() != target_partition)
            .count();
        assert!(
            other_partition_count > 0,
            "test prerequisite: schemas must span more than one partition"
        );

        let payload = src.export_for_partition(target_partition).unwrap();
        assert!(!payload.is_empty());

        let imported = dst.import_schemas(&payload).unwrap();
        assert!(imported >= 1);

        for schema in src.list() {
            if schema.partition() == target_partition {
                let copy = dst.get(schema.entity_str()).expect("imported schema");
                assert_eq!(copy.data, schema.data);
            } else {
                assert!(
                    dst.get(schema.entity_str()).is_none(),
                    "schema {:?} from a different partition leaked into snapshot",
                    schema.entity_str()
                );
            }
        }
    }

    #[test]
    fn export_all_carries_every_schema_regardless_of_partition() {
        let src = SchemaStore::new(node(1));
        let dst = SchemaStore::new(node(2));

        let entities = ["alpha", "beta", "gamma", "delta", "epsilon"];
        for entity in &entities {
            register_schema(&src, entity, b"{}");
        }

        let partitions: std::collections::HashSet<_> =
            src.list().iter().map(ClusterSchema::partition).collect();
        assert!(
            partitions.len() > 1,
            "test prerequisite: schemas must span more than one partition"
        );

        let payload = src.export_all().unwrap();
        let imported = dst.import_schemas(&payload).unwrap();
        assert_eq!(imported, entities.len());

        for entity in &entities {
            assert!(
                dst.get(entity).is_some(),
                "every schema must arrive via export_all, regardless of partition: {entity}"
            );
        }
    }
}
