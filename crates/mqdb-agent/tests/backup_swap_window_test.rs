use mqdb_agent::Database;
use mqdb_core::types::ScopeConfig;
use serde_json::json;
use std::path::Path;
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

async fn user_exists(db: &Database, id: &str) -> bool {
    db.read("users".into(), id.into(), vec![], None)
        .await
        .is_ok()
}

async fn database_stopped_between_the_backup_renames(db_path: &Path) -> Database {
    let backups = db_path.join("backups");
    let db = Database::open_without_background_tasks(db_path)
        .await
        .unwrap();
    create_user(&db, "alice").await;
    db.backup(backups.join("snap")).unwrap();
    create_user(&db, "carol").await;
    db.backup(backups.join("staged")).unwrap();
    std::fs::rename(backups.join("snap"), backups.join(".snap.replaced")).unwrap();
    std::fs::rename(backups.join("staged"), backups.join(".snap.partial")).unwrap();
    db
}

#[tokio::test]
async fn a_backup_stopped_between_its_renames_is_still_restorable() {
    let tmp = TempDir::new().unwrap();
    let db_path = tmp.path().join("db");
    drop(database_stopped_between_the_backup_renames(&db_path).await);

    let restored = Database::restore_backup(&db_path, "snap");
    assert!(
        restored.is_ok(),
        "a complete copy of snap sits in backups/.snap.replaced, restore said: {:?}",
        restored.err().map(|e| e.to_string())
    );
}

#[cfg(unix)]
#[tokio::test]
async fn a_failed_backup_after_one_stopped_between_its_renames_keeps_a_restorable_copy() {
    use std::os::unix::fs::PermissionsExt;

    let tmp = TempDir::new().unwrap();
    let db_path = tmp.path().join("db");
    let db = database_stopped_between_the_backup_renames(&db_path).await;

    let unreadable = db_path.join("unreadable_file");
    std::fs::write(&unreadable, b"x").unwrap();
    std::fs::set_permissions(&unreadable, std::fs::Permissions::from_mode(0o000)).unwrap();
    let second_backup_failed = db.backup(db_path.join("backups").join("snap")).is_err();
    drop(db);
    std::fs::set_permissions(&unreadable, std::fs::Permissions::from_mode(0o644)).unwrap();
    std::fs::remove_file(&unreadable).unwrap();

    let leftovers = [".snap.replaced", ".snap.partial"]
        .map(|name| db_path.join("backups").join(name).join("version").is_file());
    let restored = Database::restore_backup(&db_path, "snap").map_err(|e| e.to_string());
    let alice = match restored {
        Ok(_) => {
            let db = Database::open_without_background_tasks(&db_path)
                .await
                .unwrap();
            user_exists(&db, "alice").await
        }
        Err(_) => false,
    };
    assert_eq!(
        (second_backup_failed, alice),
        (true, true),
        "second backup failed, restore of snap brings back alice; restore said {restored:?}, \
         complete copies left in .snap.replaced/.snap.partial: {leftovers:?}"
    );
}
