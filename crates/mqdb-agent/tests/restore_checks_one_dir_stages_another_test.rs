use mqdb_agent::Database;
use mqdb_core::types::ScopeConfig;
use serde_json::json;
use tempfile::TempDir;

fn copy_dir(src: &std::path::Path, dst: &std::path::Path) {
    std::fs::create_dir_all(dst).unwrap();
    for entry in std::fs::read_dir(src).unwrap() {
        let entry = entry.unwrap();
        let target = dst.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_dir(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).unwrap();
        }
    }
}

#[tokio::test]
async fn restore_refuses_a_backup_without_version_even_when_the_replaced_copy_is_valid() {
    let tmp = TempDir::new().unwrap();
    let db_path = tmp.path().join("db");
    let backups = db_path.join("backups");
    let db = Database::open_without_background_tasks(&db_path)
        .await
        .unwrap();
    db.create(
        "users".into(),
        json!({"id": "alice", "name": "alice"}),
        None,
        None,
        None,
        &ScopeConfig::default(),
    )
    .await
    .unwrap();
    db.backup(backups.join("snap")).unwrap();
    drop(db);
    copy_dir(&backups.join("snap"), &backups.join(".snap.replaced"));
    std::fs::remove_file(backups.join("snap").join("version")).unwrap();

    let restored = Database::restore_backup(&db_path, "snap");
    let alice = match restored {
        Ok(_) => {
            let db = Database::open_without_background_tasks(&db_path)
                .await
                .unwrap();
            db.read("users".into(), "alice".into(), vec![], None)
                .await
                .is_ok()
        }
        Err(_) => true,
    };
    assert!(
        alice,
        "restore accepted backups/snap on the strength of .snap.replaced/version, then restored backups/snap (no version) and the database came back empty"
    );
}
