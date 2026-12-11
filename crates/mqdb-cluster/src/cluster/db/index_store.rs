// Copyright 2025-2026 LabOverWire. All rights reserved.
// SPDX-License-Identifier: AGPL-3.0-only

use super::partition::index_partition;
use crate::cluster::protocol::Operation;
use crate::cluster::{NodeId, PartitionId};
use bebytes::BeBytes;
use std::collections::{BTreeMap, HashMap};
use std::sync::{PoisonError, RwLock};

#[derive(Debug, Clone, PartialEq, Eq, BeBytes)]
pub struct IndexEntry {
    pub version: u8,
    pub entity_len: u16,
    #[FromField(entity_len)]
    pub entity: Vec<u8>,
    pub field_len: u16,
    #[FromField(field_len)]
    pub field: Vec<u8>,
    pub value_len: u32,
    #[FromField(value_len)]
    pub value: Vec<u8>,
    pub data_partition: u16,
    pub record_id_len: u16,
    #[FromField(record_id_len)]
    pub record_id: Vec<u8>,
}

const HEX_DIGITS: &[u8; 16] = b"0123456789abcdef";

fn encode_hex(bytes: &[u8]) -> String {
    bytes
        .iter()
        .flat_map(|b| {
            [
                char::from(HEX_DIGITS[usize::from(b >> 4)]),
                char::from(HEX_DIGITS[usize::from(b & 0x0f)]),
            ]
        })
        .collect()
}

fn hex_digit(digit: u8) -> Option<u8> {
    char::from(digit)
        .to_digit(16)
        .and_then(|value| u8::try_from(value).ok())
}

fn decode_hex(s: &str) -> Option<Vec<u8>> {
    let bytes = s.as_bytes();
    if !bytes.len().is_multiple_of(2) {
        return None;
    }
    bytes
        .chunks(2)
        .map(|pair| Some((hex_digit(pair[0])? << 4) | hex_digit(pair[1])?))
        .collect()
}

impl IndexEntry {
    #[must_use]
    pub fn create(
        entity: &str,
        field: &str,
        value: &[u8],
        data_partition: PartitionId,
        record_id: &str,
    ) -> Option<Self> {
        Some(Self {
            version: 1,
            entity_len: u16::try_from(entity.len()).ok()?,
            entity: entity.as_bytes().to_vec(),
            field_len: u16::try_from(field.len()).ok()?,
            field: field.as_bytes().to_vec(),
            value_len: u32::try_from(value.len()).ok()?,
            value: value.to_vec(),
            data_partition: data_partition.get(),
            record_id_len: u16::try_from(record_id.len()).ok()?,
            record_id: record_id.as_bytes().to_vec(),
        })
    }

    #[must_use]
    pub fn entity_str(&self) -> &str {
        std::str::from_utf8(&self.entity).unwrap_or("")
    }

    #[must_use]
    pub fn field_str(&self) -> &str {
        std::str::from_utf8(&self.field).unwrap_or("")
    }

    #[must_use]
    pub fn record_id_str(&self) -> &str {
        std::str::from_utf8(&self.record_id).unwrap_or("")
    }

    #[must_use]
    pub fn data_partition(&self) -> PartitionId {
        PartitionId::new(self.data_partition).unwrap_or(PartitionId::ZERO)
    }

    #[must_use]
    pub fn index_partition(&self) -> PartitionId {
        index_partition(self.entity_str(), self.field_str(), &self.value)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IndexStoreError {
    NotFound,
    AlreadyExists,
    SerializationError,
}

impl std::fmt::Display for IndexStoreError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotFound => write!(f, "index entry not found"),
            Self::AlreadyExists => write!(f, "index entry already exists"),
            Self::SerializationError => write!(f, "serialization error"),
        }
    }
}

impl std::error::Error for IndexStoreError {}

pub struct IndexStore {
    node_id: NodeId,
    entries: RwLock<HashMap<String, BTreeMap<String, IndexEntry>>>,
}

impl IndexStore {
    #[must_use]
    pub fn new(node_id: NodeId) -> Self {
        Self {
            node_id,
            entries: RwLock::new(HashMap::new()),
        }
    }

    /// # Errors
    /// Returns `AlreadyExists` if the index entry already exists.
    pub fn add_entry(&self, entry: IndexEntry) -> Result<(), IndexStoreError> {
        let prefix = Self::prefix_key(entry.entity_str(), entry.field_str(), &entry.value);
        let suffix = Self::suffix_key(entry.data_partition(), entry.record_id_str());

        let mut entries = self.entries.write().unwrap_or_else(PoisonError::into_inner);
        let inner = entries.entry(prefix).or_default();

        if inner.contains_key(&suffix) {
            return Err(IndexStoreError::AlreadyExists);
        }

        inner.insert(suffix, entry);
        Ok(())
    }

    /// # Errors
    /// Returns `NotFound` if the index entry does not exist.
    pub fn remove_entry(
        &self,
        entity: &str,
        field: &str,
        value: &[u8],
        data_partition: PartitionId,
        record_id: &str,
    ) -> Result<IndexEntry, IndexStoreError> {
        let prefix = Self::prefix_key(entity, field, value);
        let suffix = Self::suffix_key(data_partition, record_id);

        let mut entries = self.entries.write().unwrap_or_else(PoisonError::into_inner);
        let inner = entries.get_mut(&prefix).ok_or(IndexStoreError::NotFound)?;

        let entry = inner.remove(&suffix).ok_or(IndexStoreError::NotFound)?;

        if inner.is_empty() {
            entries.remove(&prefix);
        }

        Ok(entry)
    }

    #[must_use]
    pub fn lookup(&self, entity: &str, field: &str, value: &[u8]) -> Vec<IndexEntry> {
        let prefix = Self::prefix_key(entity, field, value);
        let entries = self.entries.read().unwrap_or_else(PoisonError::into_inner);

        entries
            .get(&prefix)
            .map(|inner| inner.values().cloned().collect())
            .unwrap_or_default()
    }

    #[must_use]
    pub fn count(&self) -> usize {
        self.entries
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .values()
            .map(BTreeMap::len)
            .sum()
    }

    #[must_use]
    pub fn serialize(entry: &IndexEntry) -> Vec<u8> {
        entry.to_be_bytes()
    }

    #[must_use]
    pub fn deserialize(bytes: &[u8]) -> Option<IndexEntry> {
        IndexEntry::try_from_be_bytes(bytes).ok().map(|(e, _)| e)
    }

    /// # Errors
    /// Returns `SerializationError` if deserialization fails.
    pub fn apply_replicated(
        &self,
        operation: Operation,
        id: &str,
        data: &[u8],
    ) -> Result<(), IndexStoreError> {
        match operation {
            Operation::Insert => {
                let entry = Self::deserialize(data).ok_or(IndexStoreError::SerializationError)?;
                self.add_entry(entry).or(Ok(()))
            }
            Operation::Delete => {
                if let Some(key) = ParsedIndexKey::parse(id) {
                    self.remove_entry(
                        key.entity,
                        key.field,
                        &key.value,
                        key.data_partition,
                        key.record_id,
                    )
                    .ok();
                }
                Ok(())
            }
            Operation::Update => {
                let entry = Self::deserialize(data).ok_or(IndexStoreError::SerializationError)?;
                let _ = self.remove_entry(
                    entry.entity_str(),
                    entry.field_str(),
                    &entry.value,
                    entry.data_partition(),
                    entry.record_id_str(),
                );
                self.add_entry(entry).or(Ok(()))
            }
        }
    }

    fn prefix_key(entity: &str, field: &str, value: &[u8]) -> String {
        format!("gidx/{entity}/{field}/{}", encode_hex(value))
    }

    fn suffix_key(data_partition: PartitionId, record_id: &str) -> String {
        format!("p{}/{record_id}", data_partition.get())
    }

    #[must_use]
    pub fn export_for_partition(&self, partition: PartitionId) -> Vec<u8> {
        let entries = self.entries.read().unwrap_or_else(PoisonError::into_inner);
        let encoded: Vec<Vec<u8>> = entries
            .values()
            .flat_map(BTreeMap::values)
            .filter(|e| e.index_partition() == partition)
            .filter_map(|entry| {
                let data = Self::serialize(entry);
                let data_len = u32::try_from(data.len()).ok();
                if data_len.is_none() {
                    tracing::warn!(
                        data_len = data.len(),
                        "index entry too large for snapshot, skipped"
                    );
                }
                data_len.map(|len| [len.to_be_bytes().as_slice(), &data].concat())
            })
            .collect();
        super::data_store::join_snapshot_entries(&encoded)
    }

    /// # Errors
    /// Returns `SerializationError` if an entry fails to deserialize.
    /// Entries that already exist on the destination are silently ignored
    /// (idempotent snapshot replay) and not counted.
    pub fn import_entries(&self, data: &[u8]) -> Result<usize, IndexStoreError> {
        if data.len() < 4 {
            return Ok(0);
        }

        let count = u32::from_be_bytes([data[0], data[1], data[2], data[3]]) as usize;
        let mut offset = 4;
        let mut imported = 0;

        for _ in 0..count {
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
            let entry_bytes = &data[offset..offset + data_len];
            offset += data_len;

            let entry =
                Self::deserialize(entry_bytes).ok_or(IndexStoreError::SerializationError)?;
            match self.add_entry(entry) {
                Ok(()) => imported += 1,
                Err(IndexStoreError::AlreadyExists) => {}
                Err(e) => return Err(e),
            }
        }

        Ok(imported)
    }

    pub fn clear_partition(&self, partition: PartitionId) -> usize {
        let mut entries = self.entries.write().unwrap_or_else(PoisonError::into_inner);
        let mut removed = 0;
        entries.retain(|_, inner| {
            let before = inner.len();
            inner.retain(|_, e| e.index_partition() != partition);
            removed += before - inner.len();
            !inner.is_empty()
        });
        removed
    }
}

impl std::fmt::Debug for IndexStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IndexStore")
            .field("node_id", &self.node_id)
            .field("entry_count", &self.count())
            .finish_non_exhaustive()
    }
}

struct ParsedIndexKey<'k> {
    entity: &'k str,
    field: &'k str,
    value: Vec<u8>,
    data_partition: PartitionId,
    record_id: &'k str,
}

impl<'k> ParsedIndexKey<'k> {
    fn parse(key: &'k str) -> Option<Self> {
        let mut parts = key.strip_prefix("gidx/").unwrap_or(key).splitn(5, '/');
        let entity = parts.next()?;
        let field = parts.next()?;
        let value_hex = parts.next()?;
        let partition = parts.next()?;
        let record_id = parts.next()?;
        let data_partition = PartitionId::new(
            partition
                .strip_prefix('p')
                .unwrap_or(partition)
                .parse::<u16>()
                .ok()?,
        )?;
        Some(Self {
            entity,
            field,
            value: decode_hex(value_hex)?,
            data_partition,
            record_id,
        })
    }
}

#[must_use]
pub fn index_key(entry: &IndexEntry) -> String {
    format!(
        "gidx/{}/{}/{}/p{}/{}",
        entry.entity_str(),
        entry.field_str(),
        encode_hex(&entry.value),
        entry.data_partition,
        entry.record_id_str()
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn node(id: u16) -> NodeId {
        NodeId::validated(id).unwrap()
    }

    fn partition(id: u16) -> PartitionId {
        PartitionId::new(id).unwrap()
    }

    #[test]
    fn index_entry_bebytes_roundtrip() {
        let entry = IndexEntry::create(
            "users",
            "email",
            b"alice@example.com",
            partition(42),
            "user123",
        )
        .unwrap();
        let bytes = IndexStore::serialize(&entry);
        let parsed = IndexStore::deserialize(&bytes).unwrap();

        assert_eq!(entry.entity, parsed.entity);
        assert_eq!(entry.field, parsed.field);
        assert_eq!(entry.value, parsed.value);
        assert_eq!(entry.data_partition, parsed.data_partition);
        assert_eq!(entry.record_id, parsed.record_id);
    }

    #[test]
    fn add_and_lookup() {
        let store = IndexStore::new(node(1));
        let entry = IndexEntry::create(
            "users",
            "email",
            b"alice@example.com",
            partition(42),
            "user123",
        )
        .unwrap();

        store.add_entry(entry.clone()).unwrap();

        let results = store.lookup("users", "email", b"alice@example.com");
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].record_id_str(), "user123");
    }

    #[test]
    fn add_duplicate_fails() {
        let store = IndexStore::new(node(1));
        let entry = IndexEntry::create(
            "users",
            "email",
            b"alice@example.com",
            partition(42),
            "user123",
        )
        .unwrap();

        store.add_entry(entry.clone()).unwrap();
        let result = store.add_entry(entry);

        assert_eq!(result, Err(IndexStoreError::AlreadyExists));
    }

    #[test]
    fn remove_entry_succeeds() {
        let store = IndexStore::new(node(1));
        let entry = IndexEntry::create(
            "users",
            "email",
            b"alice@example.com",
            partition(42),
            "user123",
        )
        .unwrap();

        store.add_entry(entry).unwrap();

        let removed = store
            .remove_entry(
                "users",
                "email",
                b"alice@example.com",
                partition(42),
                "user123",
            )
            .unwrap();
        assert_eq!(removed.record_id_str(), "user123");

        let results = store.lookup("users", "email", b"alice@example.com");
        assert!(results.is_empty());
    }

    #[test]
    fn multiple_entries_same_value() {
        let store = IndexStore::new(node(1));

        store
            .add_entry(
                IndexEntry::create(
                    "products",
                    "category",
                    b"electronics",
                    partition(10),
                    "prod1",
                )
                .unwrap(),
            )
            .unwrap();

        store
            .add_entry(
                IndexEntry::create(
                    "products",
                    "category",
                    b"electronics",
                    partition(20),
                    "prod2",
                )
                .unwrap(),
            )
            .unwrap();

        let results = store.lookup("products", "category", b"electronics");
        assert_eq!(results.len(), 2);
    }

    #[test]
    fn apply_replicated_insert() {
        let store = IndexStore::new(node(1));
        let entry = IndexEntry::create(
            "users",
            "email",
            b"bob@example.com",
            partition(5),
            "user456",
        )
        .unwrap();
        let data = IndexStore::serialize(&entry);

        store
            .apply_replicated(Operation::Insert, "", &data)
            .unwrap();

        let results = store.lookup("users", "email", b"bob@example.com");
        assert_eq!(results.len(), 1);
    }

    #[test]
    fn index_key_format() {
        let entry = IndexEntry::create(
            "users",
            "email",
            b"test@example.com",
            partition(42),
            "user789",
        )
        .unwrap();
        let key = index_key(&entry);

        assert!(key.starts_with("gidx/users/email/"));
        assert!(key.contains("/p42/user789"));
    }

    #[test]
    fn export_import_roundtrip_preserves_partition() {
        let src = IndexStore::new(node(1));
        let dst = IndexStore::new(node(2));

        let mut entries = Vec::new();
        for i in 0_u16..16 {
            let entry = IndexEntry::create(
                "users",
                "email",
                format!("user{i}@example.com").as_bytes(),
                partition(i),
                &format!("u{i}"),
            )
            .unwrap();
            src.add_entry(entry.clone()).unwrap();
            entries.push(entry);
        }

        let target = entries[0].index_partition();
        let target_count = entries
            .iter()
            .filter(|e| e.index_partition() == target)
            .count();
        assert!(target_count >= 1);

        let payload = src.export_for_partition(target);
        let imported = dst.import_entries(&payload).unwrap();
        assert_eq!(imported, target_count);

        for entry in &entries {
            let results = dst.lookup(entry.entity_str(), entry.field_str(), &entry.value);
            if entry.index_partition() == target {
                assert_eq!(
                    results.len(),
                    1,
                    "expected entry for partition {} in destination",
                    target.get()
                );
            } else {
                assert!(
                    results.is_empty(),
                    "entry from partition {} leaked into snapshot",
                    entry.index_partition().get()
                );
            }
        }
    }

    #[test]
    fn clear_partition_removes_only_target() {
        let store = IndexStore::new(node(1));
        let mut entries = Vec::new();
        for i in 0_u16..8 {
            let entry = IndexEntry::create(
                "users",
                "email",
                format!("u{i}").as_bytes(),
                partition(i),
                &format!("rec{i}"),
            )
            .unwrap();
            store.add_entry(entry.clone()).unwrap();
            entries.push(entry);
        }

        let target = entries[0].index_partition();
        let removed = store.clear_partition(target);
        assert!(removed >= 1);

        for entry in &entries {
            let results = store.lookup(entry.entity_str(), entry.field_str(), &entry.value);
            if entry.index_partition() == target {
                assert!(results.is_empty());
            } else {
                assert_eq!(results.len(), 1);
            }
        }
    }

    #[test]
    fn a_replicated_delete_by_index_key_removes_the_entry() {
        let store = IndexStore::new(node(1));
        let entry = IndexEntry::create("users", "email", b"a@x.com", partition(3), "u1").unwrap();
        store.add_entry(entry.clone()).unwrap();

        store
            .apply_replicated(Operation::Delete, &index_key(&entry), &[])
            .unwrap();

        assert!(store.lookup("users", "email", b"a@x.com").is_empty());
    }

    #[test]
    fn a_replicated_delete_removes_the_entry_of_an_id_with_a_slash() {
        let store = IndexStore::new(node(1));
        let entry = IndexEntry::create("users", "email", b"a@x.com", partition(3), "a/b").unwrap();
        store.add_entry(entry.clone()).unwrap();

        store
            .apply_replicated(Operation::Delete, &index_key(&entry), &[])
            .unwrap();

        assert!(store.lookup("users", "email", b"a@x.com").is_empty());
    }

    #[test]
    fn a_replicated_delete_with_an_invalid_hex_value_removes_nothing() {
        let store = IndexStore::new(node(1));
        let entry = IndexEntry::create("users", "email", b"", partition(3), "u1").unwrap();
        store.add_entry(entry).unwrap();

        store
            .apply_replicated(Operation::Delete, "gidx/users/email/zz/p3/u1", &[])
            .unwrap();

        assert_eq!(store.lookup("users", "email", b"").len(), 1);
    }

    #[test]
    fn a_replicated_delete_of_a_key_with_non_ascii_after_a_slashed_field_does_not_panic() {
        let store = IndexStore::new(node(1));
        let entry = IndexEntry::create("e", "f/a\u{e9}b", b"v", partition(3), "x").unwrap();
        store.add_entry(entry.clone()).unwrap();

        assert!(
            store
                .apply_replicated(Operation::Delete, &index_key(&entry), &[])
                .is_ok()
        );
    }

    #[test]
    fn import_entries_is_idempotent_on_replay() {
        let src = IndexStore::new(node(1));
        let dst = IndexStore::new(node(2));

        for i in 0_u16..4 {
            src.add_entry(
                IndexEntry::create(
                    "users",
                    "email",
                    format!("u{i}@x.com").as_bytes(),
                    partition(i),
                    &format!("u{i}"),
                )
                .unwrap(),
            )
            .unwrap();
        }

        let target = src
            .lookup("users", "email", b"u0@x.com")
            .first()
            .map(IndexEntry::index_partition)
            .unwrap();
        let target_count = (0_u16..4)
            .filter(|i| {
                src.lookup("users", "email", format!("u{i}@x.com").as_bytes())
                    .first()
                    .map(IndexEntry::index_partition)
                    == Some(target)
            })
            .count();

        let payload = src.export_for_partition(target);
        let first = dst.import_entries(&payload).unwrap();
        let second = dst.import_entries(&payload).unwrap();

        assert_eq!(first, target_count);
        assert_eq!(second, 0);
    }
}
