// Copyright 2027 LabOverWire. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

use mqdb_agent::Database;
use mqdb_agent::database::CallerContext;
use mqdb_core::config::DatabaseConfig;
use mqdb_core::keys;
use mqdb_core::storage::{MemoryBackend, StorageBackend};
use mqdb_core::types::{OwnershipConfig, ScopeConfig};
use mqdb_core::{Error, OnDeleteAction, Result};
use serde_json::{Value, json};
use std::path::PathBuf;
use std::sync::Arc;

async fn open(backend: &Arc<MemoryBackend>) -> Database {
    let config = DatabaseConfig::new(PathBuf::from("mem")).without_background_tasks();
    Database::open_with_backend(Arc::clone(backend) as Arc<dyn StorageBackend>, config)
        .await
        .unwrap()
}

async fn open_with_pair(backend: &Arc<MemoryBackend>) -> Database {
    let db = open(backend).await;
    db.add_unique_constraint("items".into(), vec!["a".into(), "b".into()])
        .await
        .unwrap();
    db
}

async fn create(db: &Database, data: Value) -> Result<Value> {
    db.create(
        "items".into(),
        data,
        None,
        None,
        None,
        &ScopeConfig::default(),
    )
    .await
}

async fn update(db: &Database, id: &str, data: Value) -> Result<Value> {
    let scope = ScopeConfig::default();
    let caller = CallerContext {
        sender: None,
        client_id: None,
        scope_config: &scope,
    };
    db.update("items".into(), id.into(), data, None, &caller)
        .await
}

async fn delete(db: &Database, id: &str) -> Result<()> {
    db.delete(
        "items".into(),
        id.into(),
        None,
        None,
        &ScopeConfig::default(),
        &OwnershipConfig::default(),
    )
    .await
}

fn is_unique_violation(result: &Result<Value>) -> bool {
    matches!(result, Err(Error::UniqueViolation { .. }))
}

#[tokio::test]
async fn a_pair_constraint_refuses_only_the_same_pair() {
    let backend = Arc::new(MemoryBackend::new());
    let db = open_with_pair(&backend).await;

    let first = create(&db, json!({"id": "1", "a": 1, "b": 1})).await;
    let second = create(&db, json!({"id": "2", "a": 1, "b": 2})).await;
    let third = create(&db, json!({"id": "3", "a": 1, "b": 1})).await;

    assert!(first.is_ok(), "first: {first:?}");
    assert!(
        second.is_ok(),
        "same a, other b must be accepted: {second:?}"
    );
    assert!(
        is_unique_violation(&third),
        "same pair must be refused: {third:?}"
    );
}

#[tokio::test]
async fn an_update_into_a_taken_pair_is_refused_and_into_a_new_pair_accepted() {
    let backend = Arc::new(MemoryBackend::new());
    let db = open_with_pair(&backend).await;
    create(&db, json!({"id": "1", "a": 1, "b": 1}))
        .await
        .unwrap();
    create(&db, json!({"id": "2", "a": 2, "b": 2}))
        .await
        .unwrap();

    let into_taken = update(&db, "2", json!({"a": 1, "b": 1})).await;
    let into_new = update(&db, "2", json!({"b": 1})).await;
    let back_into_freed = create(&db, json!({"id": "3", "a": 2, "b": 2})).await;
    let into_moved = create(&db, json!({"id": "4", "a": 2, "b": 1})).await;

    assert!(
        is_unique_violation(&into_taken),
        "moving into an existing pair must be refused: {into_taken:?}"
    );
    assert!(into_new.is_ok(), "moving into a new pair: {into_new:?}");
    assert!(
        back_into_freed.is_ok(),
        "the pair left behind must be free: {back_into_freed:?}"
    );
    assert!(
        is_unique_violation(&into_moved),
        "the pair moved into must be held: {into_moved:?}"
    );
}

#[tokio::test]
async fn deleting_a_record_releases_its_pair() {
    let backend = Arc::new(MemoryBackend::new());
    let db = open_with_pair(&backend).await;
    create(&db, json!({"id": "1", "a": 1, "b": 1}))
        .await
        .unwrap();
    create(&db, json!({"id": "2", "a": 1, "b": 2}))
        .await
        .unwrap();

    delete(&db, "1").await.unwrap();

    let reused = create(&db, json!({"id": "3", "a": 1, "b": 1})).await;
    let still_held = create(&db, json!({"id": "4", "a": 1, "b": 2})).await;
    assert!(reused.is_ok(), "deleted pair must be reusable: {reused:?}");
    assert!(
        is_unique_violation(&still_held),
        "the other pair stays held: {still_held:?}"
    );
}

#[tokio::test]
async fn adding_a_pair_constraint_checks_pairs_not_single_values() {
    let backend = Arc::new(MemoryBackend::new());
    let db = open(&backend).await;
    create(&db, json!({"id": "1", "a": 1, "b": 1}))
        .await
        .unwrap();
    create(&db, json!({"id": "2", "a": 1, "b": 2}))
        .await
        .unwrap();
    create(&db, json!({"id": "3", "c": 5, "d": 6}))
        .await
        .unwrap();
    create(&db, json!({"id": "4", "c": 5, "d": 6}))
        .await
        .unwrap();

    let distinct_pairs = db
        .add_unique_constraint("items".into(), vec!["a".into(), "b".into()])
        .await;
    let duplicate_pairs = db
        .add_unique_constraint("items".into(), vec!["c".into(), "d".into()])
        .await;

    assert!(
        distinct_pairs.is_ok(),
        "pairs sharing one value are distinct: {distinct_pairs:?}"
    );
    assert!(
        matches!(duplicate_pairs, Err(Error::UniqueViolation { .. })),
        "a duplicate pair must refuse the constraint: {duplicate_pairs:?}"
    );
    let taken = create(&db, json!({"id": "5", "a": 1, "b": 2})).await;
    assert!(
        is_unique_violation(&taken),
        "backfilled pairs must be held: {taken:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn concurrent_creates_of_one_pair_have_one_winner() {
    let backend = Arc::new(MemoryBackend::new());
    let db = Arc::new(open_with_pair(&backend).await);
    let barrier = Arc::new(tokio::sync::Barrier::new(16));

    let handles: Vec<_> = (0..16)
        .map(|n| {
            let db = Arc::clone(&db);
            let barrier = Arc::clone(&barrier);
            tokio::spawn(async move {
                barrier.wait().await;
                let b = if n % 2 == 0 { 0 } else { n };
                create(&db, json!({"id": format!("r{n}"), "a": 1, "b": b}))
                    .await
                    .is_ok()
            })
        })
        .collect();

    let mut winners = 0;
    for handle in handles {
        if handle.await.unwrap() {
            winners += 1;
        }
    }
    assert_eq!(
        winners, 9,
        "8 distinct pairs (1, odd) plus one winner of (1, 0)"
    );
}

fn encoded(value: &Value) -> Vec<u8> {
    keys::encode_value_for_index(value).unwrap()
}

fn legacy_guard(field: &str, value: &Value) -> Vec<u8> {
    keys::encode_unique_guard_key("items", field, &encoded(value))
}

fn rewrite_as_legacy_layout(backend: &MemoryBackend, records: &[(&str, Value)]) {
    for (key, _) in backend.prefix_scan(b"uniq").unwrap() {
        backend.remove(&key).unwrap();
    }
    backend
        .remove(&keys::encode_meta_key("composite_unique_guards"))
        .unwrap();
    for (id, data) in records {
        for field in ["a", "b", "c"] {
            backend
                .insert(&legacy_guard(field, &data[field]), id.as_bytes())
                .unwrap();
        }
    }
}

#[tokio::test]
async fn per_field_guards_of_an_older_database_are_migrated_to_pair_guards() {
    let backend = Arc::new(MemoryBackend::new());
    let records = [
        ("1", json!({"id": "1", "a": 1, "b": 1, "c": "x"})),
        ("2", json!({"id": "2", "a": 2, "b": 2, "c": "y"})),
    ];
    {
        let db = open_with_pair(&backend).await;
        db.add_unique_constraint("items".into(), vec!["c".into()])
            .await
            .unwrap();
        for (_, data) in &records {
            create(&db, data.clone()).await.unwrap();
        }
    }
    rewrite_as_legacy_layout(&backend, &records);

    let db = open(&backend).await;

    let mut pair_holders: Vec<Vec<u8>> = backend
        .prefix_scan(b"uniqc/")
        .unwrap()
        .into_iter()
        .map(|(_, holder)| holder)
        .collect();
    pair_holders.sort();
    assert_eq!(
        pair_holders,
        vec![b"1".to_vec(), b"2".to_vec()],
        "one pair guard per record"
    );

    let stale = [("a", json!(1)), ("b", json!(1)), ("a", json!(2))];
    for (field, value) in &stale {
        assert_eq!(
            backend.get(&legacy_guard(field, value)).unwrap(),
            None,
            "stale per-field guard {field}={value} must be removed"
        );
    }
    assert_eq!(
        backend.get(&legacy_guard("c", &json!("x"))).unwrap(),
        Some(b"1".to_vec()),
        "a single-field constraint keeps its guard"
    );

    let new_pair = create(&db, json!({"id": "3", "a": 1, "b": 2, "c": "z"})).await;
    let same_pair = create(&db, json!({"id": "4", "a": 2, "b": 2, "c": "w"})).await;
    let same_single = create(&db, json!({"id": "5", "a": 9, "b": 9, "c": "x"})).await;
    assert!(new_pair.is_ok(), "a new pair after migration: {new_pair:?}");
    assert!(
        is_unique_violation(&same_pair),
        "an existing pair after migration: {same_pair:?}"
    );
    assert!(
        is_unique_violation(&same_single),
        "the single-field constraint still holds: {same_single:?}"
    );

    delete(&db, "2").await.unwrap();
    let freed = create(&db, json!({"id": "6", "a": 2, "b": 2, "c": "v"})).await;
    assert!(
        freed.is_ok(),
        "a migrated pair guard is released by delete: {freed:?}"
    );
}

#[tokio::test]
async fn a_set_null_cascade_releases_the_pair_of_the_nulled_record() {
    let backend = Arc::new(MemoryBackend::new());
    let db = open(&backend).await;
    db.add_unique_constraint("items".into(), vec!["owner".into(), "slug".into()])
        .await
        .unwrap();
    db.add_foreign_key(
        "items".into(),
        "owner".into(),
        "owners".into(),
        "id".into(),
        OnDeleteAction::SetNull,
    )
    .await
    .unwrap();
    let scope = ScopeConfig::default();
    let create_owner = || {
        db.create(
            "owners".into(),
            json!({"id": "o1"}),
            None,
            None,
            None,
            &scope,
        )
    };
    create_owner().await.unwrap();
    create(&db, json!({"id": "1", "owner": "o1", "slug": "s"}))
        .await
        .unwrap();

    db.delete(
        "owners".into(),
        "o1".into(),
        None,
        None,
        &scope,
        &OwnershipConfig::default(),
    )
    .await
    .unwrap();
    create_owner().await.unwrap();

    let reclaimed = create(&db, json!({"id": "2", "owner": "o1", "slug": "s"})).await;
    assert!(
        reclaimed.is_ok(),
        "the pair of a nulled record must be free: {reclaimed:?}"
    );
}
