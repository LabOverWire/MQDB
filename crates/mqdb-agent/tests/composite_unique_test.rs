// Copyright 2027 LabOverWire. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

use mqdb_agent::Database;
use mqdb_agent::database::CallerContext;
use mqdb_core::config::{DatabaseConfig, DurabilityMode};
use mqdb_core::constraint::{Constraint, UniqueConstraint};
use mqdb_core::keys;
use mqdb_core::storage::{FjallBackend, MemoryBackend, StorageBackend};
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

fn unique_meta(fields: &[&str]) -> (Vec<u8>, Vec<u8>) {
    let constraint = Constraint::Unique(UniqueConstraint::new(
        "items",
        fields.iter().map(|f| (*f).to_string()).collect(),
    ));
    (
        keys::encode_constraint_key("unique", "items", constraint.name()),
        serde_json::to_vec(&constraint).unwrap(),
    )
}

fn seed_old_constraints(backend: &dyn StorageBackend, constraints: &[&[&str]]) {
    for fields in constraints {
        let (key, value) = unique_meta(fields);
        backend.insert(&key, &value).unwrap();
    }
    backend
        .remove(&keys::encode_meta_key("composite_unique_guards"))
        .unwrap();
}

fn seed_old_guards(backend: &dyn StorageBackend, holder: &str, guards: &[(&str, Value)]) {
    for (field, value) in guards {
        backend
            .insert(&legacy_guard(field, value), holder.as_bytes())
            .unwrap();
    }
}

async fn index_fields(db: &Database, fields: &[&str]) {
    db.add_index(
        "items".into(),
        fields.iter().map(|f| (*f).to_string()).collect(),
    )
    .await
    .unwrap();
}

fn pair_guard_count(backend: &MemoryBackend) -> usize {
    backend.prefix_scan(b"uniqc/").unwrap().len()
}

#[tokio::test]
async fn a_pair_too_large_for_one_storage_key_is_still_guarded() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open_without_background_tasks(dir.path())
        .await
        .unwrap();
    db.add_unique_constraint("items".into(), vec!["a".into(), "b".into()])
        .await
        .unwrap();
    let a = "x".repeat(30_000);
    let b = "y".repeat(40_000);

    let first = create(&db, json!({"id": "1", "a": a, "b": b})).await;
    let same = create(&db, json!({"id": "2", "a": a, "b": b})).await;
    let other = create(&db, json!({"id": "3", "a": a, "b": "z"})).await;

    assert!(first.is_ok(), "a 30k and a 40k value: {first:?}");
    assert!(
        matches!(&same, Err(Error::UniqueViolation { field, .. }) if field == "a, b"),
        "the same large pair: {same:?}"
    );
    assert!(
        other.is_ok(),
        "a new pair sharing the large value: {other:?}"
    );
}

#[tokio::test]
async fn an_old_database_holding_a_pair_too_large_for_one_storage_key_opens() {
    let dir = tempfile::tempdir().unwrap();
    let a = "x".repeat(30_000);
    let b = "y".repeat(40_000);
    {
        let db = Database::open_without_background_tasks(dir.path())
            .await
            .unwrap();
        create(&db, json!({"id": "1", "a": a, "b": b}))
            .await
            .unwrap();
    }
    {
        let backend = FjallBackend::open(dir.path(), DurabilityMode::Immediate).unwrap();
        seed_old_constraints(&backend, &[&["a", "b"]]);
        seed_old_guards(&backend, "1", &[("a", json!(a)), ("b", json!(b))]);
        backend.flush().unwrap();
    }

    let reopened = Database::open_without_background_tasks(dir.path()).await;
    let db = reopened.unwrap();
    let same = create(&db, json!({"id": "2", "a": a, "b": b})).await;
    let other = create(&db, json!({"id": "3", "a": a, "b": "z"})).await;
    assert!(is_unique_violation(&same), "migrated large pair: {same:?}");
    assert!(other.is_ok(), "new pair after migration: {other:?}");
}

#[tokio::test]
async fn an_old_guard_shared_with_a_nested_field_reserves_no_pair() {
    let backend = Arc::new(MemoryBackend::new());
    {
        let db = open(&backend).await;
        create(&db, json!({"id": "r", "a": "b/x", "c": 1, "d": 1}))
            .await
            .unwrap();
    }
    seed_old_constraints(backend.as_ref(), &[&["a", "c"], &["a/b", "d"]]);
    seed_old_guards(
        backend.as_ref(),
        "r",
        &[("a", json!("b/x")), ("c", json!(1)), ("d", json!(1))],
    );

    let db = open(&backend).await;
    index_fields(&db, &["a", "c", "a/b", "d"]).await;
    let migrated_pairs = pair_guard_count(&backend);

    let unheld = create(&db, json!({"id": "s", "a/b": "x", "d": 1})).await;
    let held = create(&db, json!({"id": "t", "a": "b/x", "c": 1})).await;
    assert!(unheld.is_ok(), "(a/b=x, d=1) is held by nobody: {unheld:?}");
    assert!(
        is_unique_violation(&held),
        "r's real pair is still refused by the index check: {held:?}"
    );
    assert_eq!(migrated_pairs, 0, "no pair is invented");
}

#[tokio::test]
async fn an_old_guard_a_single_field_constraint_may_own_is_kept() {
    let backend = Arc::new(MemoryBackend::new());
    {
        let db = open(&backend).await;
        create(&db, json!({"id": "r", "a": "b/x", "c": 1}))
            .await
            .unwrap();
    }
    seed_old_constraints(backend.as_ref(), &[&["a", "c"], &["a/b"]]);
    seed_old_guards(
        backend.as_ref(),
        "r",
        &[("a", json!("b/x")), ("c", json!(1))],
    );

    let db = open(&backend).await;
    index_fields(&db, &["a", "c"]).await;

    assert_eq!(pair_guard_count(&backend), 0, "no pair is invented");
    assert_eq!(
        backend.get(&legacy_guard("a", &json!("b/x"))).unwrap(),
        Some(b"r".to_vec()),
        "a key the single-field a/b constraint may own stays"
    );
    assert_eq!(backend.get(&legacy_guard("c", &json!(1))).unwrap(), None);
    let held = create(&db, json!({"id": "t", "a": "b/x", "c": 1})).await;
    let new_pair = create(&db, json!({"id": "u", "a": "b/x", "c": 2})).await;
    assert!(is_unique_violation(&held), "r's pair: {held:?}");
    assert!(new_pair.is_ok(), "a new pair: {new_pair:?}");
}

#[tokio::test]
async fn an_id_holding_two_old_guards_on_one_field_reserves_no_pair() {
    let backend = Arc::new(MemoryBackend::new());
    {
        let db = open(&backend).await;
        create(&db, json!({"id": "r", "a": "m", "b": "w"}))
            .await
            .unwrap();
    }
    seed_old_constraints(backend.as_ref(), &[&["a", "b"]]);
    seed_old_guards(
        backend.as_ref(),
        "r",
        &[("a", json!("m")), ("b", json!("w")), ("a", json!("z"))],
    );

    let db = open(&backend).await;
    index_fields(&db, &["a", "b"]).await;
    let migrated_pairs = pair_guard_count(&backend);

    let stale = create(&db, json!({"id": "s", "a": "z", "b": "w"})).await;
    let held = create(&db, json!({"id": "t", "a": "m", "b": "w"})).await;
    assert!(stale.is_ok(), "(z, w) is held by nobody: {stale:?}");
    assert!(
        is_unique_violation(&held),
        "r's real pair is still refused by the index check: {held:?}"
    );
    assert_eq!(migrated_pairs, 0, "no pair is invented");
}
