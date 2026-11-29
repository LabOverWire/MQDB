use mqdb_agent::Database;
use mqdb_core::types::ScopeConfig;
use serde_json::json;
use tempfile::TempDir;

async fn create_user(db: &Database, id: &str) {
    db.create(
        "users".into(),
        json!({"id": id, "name": id}),
        None,
        None,
        None,
        &ScopeConfig::default(),
    )
    .await
    .unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn a_failed_backup_over_an_existing_name_keeps_the_previous_backup_restorable() {
    use std::os::unix::fs::PermissionsExt;

    let tmp = TempDir::new().unwrap();
    let db_path = tmp.path().join("db");
    let snap = db_path.join("backups").join("snap");
    let db = Database::open_without_background_tasks(&db_path)
        .await
        .unwrap();
    create_user(&db, "alice").await;
    db.backup(&snap).unwrap();

    create_user(&db, "carol").await;
    let unreadable = db_path.join("unreadable_file");
    std::fs::write(&unreadable, b"x").unwrap();
    std::fs::set_permissions(&unreadable, std::fs::Permissions::from_mode(0o000)).unwrap();
    let second_backup_failed = db.backup(&snap).is_err();
    drop(db);
    std::fs::set_permissions(&unreadable, std::fs::Permissions::from_mode(0o644)).unwrap();
    std::fs::remove_file(&unreadable).unwrap();

    Database::restore_backup(&db_path, "snap").unwrap();
    let db = Database::open_without_background_tasks(&db_path)
        .await
        .unwrap();
    let alice = db
        .read("users".into(), "alice".into(), vec![], None)
        .await
        .is_ok();
    let carol = db
        .read("users".into(), "carol".into(), vec![], None)
        .await
        .is_ok();

    assert_eq!(
        (second_backup_failed, alice, carol),
        (true, true, false),
        "second backup failed, restored backup holds alice, holds carol"
    );
}
