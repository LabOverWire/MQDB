use mqdb_agent::Database;
use mqdb_core::types::ScopeConfig;
use serde_json::json;
use tempfile::TempDir;

#[cfg(unix)]
#[tokio::test]
async fn a_backup_into_a_symlinked_backups_dir_succeeds_without_copying_it() {
    let tmp = TempDir::new().unwrap();
    let db_path = tmp.path().join("db");
    let elsewhere = tmp.path().join("elsewhere");
    std::fs::create_dir_all(&elsewhere).unwrap();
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
    std::os::unix::fs::symlink(&elsewhere, db_path.join("backups")).unwrap();

    let result = db
        .backup(db_path.join("backups").join("snap"))
        .map_err(|e| e.to_string());

    assert!(result.is_ok(), "{result:?}");
    assert!(elsewhere.join("snap").join("version").is_file());
    assert!(!elsewhere.join("snap").join("backups").exists());
}
