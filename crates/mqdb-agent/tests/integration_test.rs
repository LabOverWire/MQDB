// Copyright 2027 LabOverWire. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

use mqdb_agent::Database;
use mqdb_agent::database::{CallerContext, GranteeIdentity, ShareActor};
use mqdb_core::config::DatabaseConfig;
use mqdb_core::schema::{FieldDefinition, FieldType, Schema};
use mqdb_core::types::{OwnershipConfig, Pagination, ScopeConfig};
use mqdb_core::{Filter, FilterOp, SortDirection, SortOrder};
use serde_json::{Value, json};
use tempfile::TempDir;

#[tokio::test]
async fn test_crud_operations() {
    let tmp = TempDir::new().unwrap();
    let db = Database::open_without_background_tasks(tmp.path())
        .await
        .unwrap();

    let user = json!({
        "name": "Alice",
        "email": "alice@example.com",
        "status": "active"
    });

    let created = db
        .create(
            "users".into(),
            user,
            None,
            None,
            None,
            &ScopeConfig::default(),
        )
        .await
        .unwrap();
    assert_eq!(created["name"], "Alice");
    assert!(created.get("id").is_some());

    let id = created["id"].as_str().unwrap().to_string();

    let retrieved = db
        .read("users".into(), id.clone(), vec![], None)
        .await
        .unwrap();
    assert_eq!(retrieved["name"], "Alice");
    assert_eq!(retrieved["email"], "alice@example.com");

    let updates = json!({
        "name": "Alice Smith"
    });

    let updated_user = db
        .update(
            "users".into(),
            id.clone(),
            updates,
            None,
            &CallerContext {
                sender: None,
                client_id: None,
                scope_config: &ScopeConfig::default(),
            },
        )
        .await
        .unwrap();
    assert_eq!(updated_user["name"], "Alice Smith");
    assert_eq!(updated_user["email"], "alice@example.com");

    db.delete(
        "users".into(),
        id.clone(),
        None,
        None,
        &ScopeConfig::default(),
        &OwnershipConfig::default(),
    )
    .await
    .unwrap();

    let result = db.read("users".into(), id, vec![], None).await;
    assert!(result.is_err());
}

#[tokio::test]
async fn test_list_operations() {
    let tmp = TempDir::new().unwrap();
    let db = Database::open_without_background_tasks(tmp.path())
        .await
        .unwrap();

    db.add_index("users".into(), vec!["status".into()])
        .await
        .unwrap();

    let users = vec![
        json!({"name": "Alice", "email": "alice@example.com", "status": "active"}),
        json!({"name": "Bob", "email": "bob@example.com", "status": "active"}),
        json!({"name": "Charlie", "email": "charlie@example.com", "status": "inactive"}),
    ];

    for user in users {
        db.create(
            "users".into(),
            user,
            None,
            None,
            None,
            &ScopeConfig::default(),
        )
        .await
        .unwrap();
    }

    let all_users = db
        .list("users".into(), vec![], vec![], None, vec![], None)
        .await
        .unwrap();
    assert_eq!(all_users.len(), 3);

    let active_filter = Filter::new("status".into(), FilterOp::Eq, json!("active"));
    let active_users = db
        .list(
            "users".into(),
            vec![active_filter],
            vec![],
            None,
            vec![],
            None,
        )
        .await
        .unwrap();
    assert_eq!(active_users.len(), 2);

    for user in active_users {
        assert_eq!(user["status"], "active");
    }

    let neq_filter = Filter::new("status".into(), FilterOp::Neq, json!("inactive"));
    let not_inactive_users = db
        .list("users".into(), vec![neq_filter], vec![], None, vec![], None)
        .await
        .unwrap();
    assert_eq!(
        not_inactive_users.len(),
        2,
        "Neq filter should return 2 active users"
    );
    for user in not_inactive_users {
        assert_ne!(user["status"], "inactive");
    }
}

#[tokio::test]
async fn test_reactive_subscriptions() {
    let tmp = TempDir::new().unwrap();
    let db = Database::open_without_background_tasks(tmp.path())
        .await
        .unwrap();

    let mut receiver = db.event_receiver();

    let sub_id = db
        .subscribe("users/#".into(), Some("users".into()), None)
        .await
        .unwrap();

    let user = json!({"name": "Test User", "email": "test@example.com"});
    let created = db
        .create(
            "users".into(),
            user,
            None,
            None,
            None,
            &ScopeConfig::default(),
        )
        .await
        .unwrap();
    let id = created["id"].as_str().unwrap().to_string();

    let event = tokio::time::timeout(tokio::time::Duration::from_millis(100), receiver.recv())
        .await
        .unwrap()
        .unwrap();

    assert_eq!(event.entity, "users");
    assert_eq!(event.id, id);

    db.unsubscribe(&sub_id, None, &OwnershipConfig::default())
        .await
        .unwrap();
}

#[tokio::test]
async fn test_subscription_persistence() {
    let tmp = TempDir::new().unwrap();

    {
        let db = Database::open_without_background_tasks(tmp.path())
            .await
            .unwrap();
        db.subscribe("users/#".into(), Some("users".into()), None)
            .await
            .unwrap();
    }

    {
        let db = Database::open_without_background_tasks(tmp.path())
            .await
            .unwrap();
        let mut receiver = db.event_receiver();

        let user = json!({"name": "Persisted Test", "email": "test@example.com"});
        db.create(
            "users".into(),
            user,
            None,
            None,
            None,
            &ScopeConfig::default(),
        )
        .await
        .unwrap();

        let event = tokio::time::timeout(tokio::time::Duration::from_millis(100), receiver.recv())
            .await
            .unwrap()
            .unwrap();

        assert_eq!(event.entity, "users");
    }
}

#[tokio::test]
async fn test_wildcard_subscriptions() {
    let tmp = TempDir::new().unwrap();
    let db = Database::open_without_background_tasks(tmp.path())
        .await
        .unwrap();

    let mut receiver = db.event_receiver();

    db.subscribe("users/+".into(), Some("users".into()), None)
        .await
        .unwrap();
    db.subscribe("posts/#".into(), Some("posts".into()), None)
        .await
        .unwrap();

    let user = json!({"name": "User 1"});
    db.create(
        "users".into(),
        user,
        None,
        None,
        None,
        &ScopeConfig::default(),
    )
    .await
    .unwrap();

    let post = json!({"title": "Post 1"});
    db.create(
        "posts".into(),
        post,
        None,
        None,
        None,
        &ScopeConfig::default(),
    )
    .await
    .unwrap();

    let event1 = tokio::time::timeout(tokio::time::Duration::from_millis(100), receiver.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(event1.entity, "users");

    let event2 = tokio::time::timeout(tokio::time::Duration::from_millis(100), receiver.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(event2.entity, "posts");
}

#[tokio::test]
async fn test_extended_filter_operators() {
    let tmp = TempDir::new().unwrap();
    let db = Database::open_without_background_tasks(tmp.path())
        .await
        .unwrap();

    db.add_index("users".into(), vec!["status".into(), "role".into()])
        .await
        .unwrap();

    let users = vec![
        json!({"name": "Alice", "email": "alice@example.com", "status": "active", "role": "admin", "age": 30}),
        json!({"name": "Bob", "email": "bob@example.com", "status": "active", "role": "user", "age": 25}),
        json!({"name": "Charlie", "email": "charlie@example.com", "status": "inactive", "role": "user", "age": 35}),
        json!({"name": "David", "email": "david@example.com", "status": "pending", "role": null, "age": 28}),
    ];

    for user in users {
        db.create(
            "users".into(),
            user,
            None,
            None,
            None,
            &ScopeConfig::default(),
        )
        .await
        .unwrap();
    }

    let in_filter = Filter::new("status".into(), FilterOp::In, json!(["active", "pending"]));
    let in_results = db
        .list("users".into(), vec![in_filter], vec![], None, vec![], None)
        .await
        .unwrap();
    assert_eq!(in_results.len(), 3);
    for user in &in_results {
        let status = user["status"].as_str().unwrap();
        assert!(status == "active" || status == "pending");
    }

    let like_filter = Filter::new("email".into(), FilterOp::Like, json!("*@example.com"));
    let like_results = db
        .list(
            "users".into(),
            vec![like_filter],
            vec![],
            None,
            vec![],
            None,
        )
        .await
        .unwrap();
    assert_eq!(like_results.len(), 4);

    let like_prefix = Filter::new("name".into(), FilterOp::Like, json!("*li*"));
    let like_prefix_results = db
        .list(
            "users".into(),
            vec![like_prefix],
            vec![],
            None,
            vec![],
            None,
        )
        .await
        .unwrap();
    assert_eq!(like_prefix_results.len(), 2);

    let is_null_filter = Filter::new("role".into(), FilterOp::IsNull, json!(null));
    let is_null_results = db
        .list(
            "users".into(),
            vec![is_null_filter],
            vec![],
            None,
            vec![],
            None,
        )
        .await
        .unwrap();
    assert_eq!(is_null_results.len(), 1);
    assert_eq!(is_null_results[0]["name"], "David");

    let is_not_null_filter = Filter::new("role".into(), FilterOp::IsNotNull, json!(null));
    let is_not_null_results = db
        .list(
            "users".into(),
            vec![is_not_null_filter],
            vec![],
            None,
            vec![],
            None,
        )
        .await
        .unwrap();
    assert_eq!(is_not_null_results.len(), 3);
}

#[tokio::test]
async fn test_sorting_and_pagination() {
    use mqdb_core::Pagination;

    let tmp = TempDir::new().unwrap();
    let db = Database::open_without_background_tasks(tmp.path())
        .await
        .unwrap();

    for i in 0..10 {
        let user = json!({
            "name": format!("User{}", 10 - i),
            "age": 20 + i,
            "score": (i * 3) % 10,
        });
        db.create(
            "users".into(),
            user,
            None,
            None,
            None,
            &ScopeConfig::default(),
        )
        .await
        .unwrap();
    }

    let all_users = db
        .list("users".into(), vec![], vec![], None, vec![], None)
        .await
        .unwrap();
    assert_eq!(all_users.len(), 10);

    let sorted_by_age_asc = db
        .list(
            "users".into(),
            vec![],
            vec![SortOrder::asc("age".into())],
            None,
            vec![],
            None,
        )
        .await
        .unwrap();
    assert_eq!(sorted_by_age_asc[0]["age"], 20);
    assert_eq!(sorted_by_age_asc[9]["age"], 29);

    let sorted_by_age_desc = db
        .list(
            "users".into(),
            vec![],
            vec![SortOrder::desc("age".into())],
            None,
            vec![],
            None,
        )
        .await
        .unwrap();
    assert_eq!(sorted_by_age_desc[0]["age"], 29);
    assert_eq!(sorted_by_age_desc[9]["age"], 20);

    let multi_sort = db
        .list(
            "users".into(),
            vec![],
            vec![
                SortOrder::asc("score".into()),
                SortOrder::desc("age".into()),
            ],
            None,
            vec![],
            None,
        )
        .await
        .unwrap();
    assert_eq!(multi_sort.len(), 10);

    let paginated_page1 = db
        .list(
            "users".into(),
            vec![],
            vec![SortOrder::asc("age".into())],
            Some(Pagination::new(3, 0)),
            vec![],
            None,
        )
        .await
        .unwrap();
    assert_eq!(paginated_page1.len(), 3);
    assert_eq!(paginated_page1[0]["age"], 20);
    assert_eq!(paginated_page1[2]["age"], 22);

    let paginated_page2 = db
        .list(
            "users".into(),
            vec![],
            vec![SortOrder::asc("age".into())],
            Some(Pagination::new(3, 3)),
            vec![],
            None,
        )
        .await
        .unwrap();
    assert_eq!(paginated_page2.len(), 3);
    assert_eq!(paginated_page2[0]["age"], 23);
    assert_eq!(paginated_page2[2]["age"], 25);

    let paginated_last = db
        .list(
            "users".into(),
            vec![],
            vec![SortOrder::asc("age".into())],
            Some(Pagination::new(3, 9)),
            vec![],
            None,
        )
        .await
        .unwrap();
    assert_eq!(paginated_last.len(), 1);
    assert_eq!(paginated_last[0]["age"], 29);

    let empty_page = db
        .list(
            "users".into(),
            vec![],
            vec![],
            Some(Pagination::new(5, 20)),
            vec![],
            None,
        )
        .await
        .unwrap();
    assert_eq!(empty_page.len(), 0);
}

#[tokio::test]
async fn test_relationships_and_includes() {
    let tmp = TempDir::new().unwrap();
    let db = Database::open_without_background_tasks(tmp.path())
        .await
        .unwrap();

    db.add_relationship("posts".into(), "author".into(), "users".into())
        .await;
    db.add_relationship("comments".into(), "post".into(), "posts".into())
        .await;

    let author = json!({
        "name": "Alice",
        "email": "alice@example.com"
    });
    let created_author = db
        .create(
            "users".into(),
            author,
            None,
            None,
            None,
            &ScopeConfig::default(),
        )
        .await
        .unwrap();
    let author_id = created_author["id"].as_str().unwrap().to_string();

    let post = json!({
        "title": "My First Post",
        "content": "Hello World!",
        "author_id": author_id.clone()
    });
    let created_post = db
        .create(
            "posts".into(),
            post,
            None,
            None,
            None,
            &ScopeConfig::default(),
        )
        .await
        .unwrap();
    let post_id = created_post["id"].as_str().unwrap().to_string();

    let comment = json!({
        "text": "Great post!",
        "post_id": post_id.clone()
    });
    let created_comment = db
        .create(
            "comments".into(),
            comment,
            None,
            None,
            None,
            &ScopeConfig::default(),
        )
        .await
        .unwrap();
    let comment_id = created_comment["id"].as_str().unwrap().to_string();

    let post_with_author = db
        .read("posts".into(), post_id.clone(), vec!["author".into()], None)
        .await
        .unwrap();
    assert_eq!(post_with_author["title"], "My First Post");
    assert_eq!(post_with_author["author"]["name"], "Alice");
    assert_eq!(post_with_author["author"]["email"], "alice@example.com");
    assert_eq!(post_with_author["author"]["id"], author_id);

    let comment_with_post = db
        .read("comments".into(), comment_id, vec!["post".into()], None)
        .await
        .unwrap();
    assert_eq!(comment_with_post["text"], "Great post!");
    assert_eq!(comment_with_post["post"]["title"], "My First Post");
    assert_eq!(comment_with_post["post"]["id"], post_id);

    let posts = db
        .list(
            "posts".into(),
            vec![],
            vec![],
            None,
            vec!["author".into()],
            None,
        )
        .await
        .unwrap();
    assert_eq!(posts.len(), 1);
    assert_eq!(posts[0]["author"]["name"], "Alice");
}

#[tokio::test]
async fn test_ttl_expiration() {
    let tmp = TempDir::new().unwrap();
    let config = DatabaseConfig::new(tmp.path()).with_ttl_cleanup_interval(Some(1));
    let db = Database::open_with_config(config).await.unwrap();

    let mut receiver = db.event_receiver();

    db.subscribe("temp/#".into(), Some("temp".into()), None)
        .await
        .unwrap();

    let short_lived = json!({
        "name": "Temporary Entity",
        "ttl_secs": 2
    });

    let created = db
        .create(
            "temp".into(),
            short_lived,
            None,
            None,
            None,
            &ScopeConfig::default(),
        )
        .await
        .unwrap();
    let id = created["id"].as_str().unwrap().to_string();

    assert!(created.get("_expires_at").is_some());
    assert!(created.get("ttl_secs").is_none());

    let retrieved = db
        .read("temp".into(), id.clone(), vec![], None)
        .await
        .unwrap();
    assert_eq!(retrieved["name"], "Temporary Entity");

    tokio::time::sleep(tokio::time::Duration::from_secs(3)).await;

    let result = db.read("temp".into(), id.clone(), vec![], None).await;
    assert!(result.is_err());

    let create_event =
        tokio::time::timeout(tokio::time::Duration::from_millis(100), receiver.recv())
            .await
            .unwrap()
            .unwrap();
    assert_eq!(create_event.entity, "temp");

    let delete_event = tokio::time::timeout(tokio::time::Duration::from_secs(2), receiver.recv())
        .await
        .unwrap()
        .unwrap();

    assert_eq!(delete_event.entity, "temp");
    assert_eq!(delete_event.id, id);
}

#[tokio::test]
async fn test_ttl_disabled() {
    let tmp = TempDir::new().unwrap();
    let config = DatabaseConfig::new(tmp.path()).with_ttl_cleanup_interval(None);
    let db = Database::open_with_config(config).await.unwrap();

    let entity = json!({
        "name": "Should Persist",
        "ttl_secs": 1
    });

    let created = db
        .create(
            "items".into(),
            entity,
            None,
            None,
            None,
            &ScopeConfig::default(),
        )
        .await
        .unwrap();
    let id = created["id"].as_str().unwrap().to_string();

    assert!(created.get("_expires_at").is_some());

    tokio::time::sleep(tokio::time::Duration::from_secs(2)).await;

    let retrieved = db.read("items".into(), id, vec![], None).await.unwrap();
    assert_eq!(retrieved["name"], "Should Persist");
}

#[tokio::test]
async fn test_ttl_with_indexes() {
    let tmp = TempDir::new().unwrap();
    let config = DatabaseConfig::new(tmp.path()).with_ttl_cleanup_interval(Some(1));
    let db = Database::open_with_config(config).await.unwrap();

    db.add_index("sessions".into(), vec!["user_id".into()])
        .await
        .unwrap();

    let session = json!({
        "user_id": "user123",
        "token": "abc123",
        "ttl_secs": 2
    });

    db.create(
        "sessions".into(),
        session,
        None,
        None,
        None,
        &ScopeConfig::default(),
    )
    .await
    .unwrap();

    let filter = Filter::new("user_id".into(), FilterOp::Eq, json!("user123"));
    let results = db
        .list(
            "sessions".into(),
            vec![filter.clone()],
            vec![],
            None,
            vec![],
            None,
        )
        .await
        .unwrap();
    assert_eq!(results.len(), 1);

    tokio::time::sleep(tokio::time::Duration::from_secs(3)).await;

    let results_after = db
        .list("sessions".into(), vec![filter], vec![], None, vec![], None)
        .await
        .unwrap();
    assert_eq!(results_after.len(), 0);
}

#[tokio::test]
async fn test_cursor_api() {
    let tmp = TempDir::new().unwrap();
    let db = Database::open_without_background_tasks(tmp.path())
        .await
        .unwrap();

    for i in 0..50 {
        let user = json!({
            "name": format!("User {}", i),
            "age": 20 + (i % 30),
            "status": if i % 2 == 0 { "active" } else { "inactive" }
        });
        db.create(
            "users".into(),
            user,
            None,
            None,
            None,
            &ScopeConfig::default(),
        )
        .await
        .unwrap();
    }

    let mut cursor = db.cursor("users".into(), vec![], vec![]).await.unwrap();

    let mut count = 0;
    while let Some(_user) = cursor.next().unwrap() {
        count += 1;
    }
    assert_eq!(count, 50);

    let filter = Filter::new("status".into(), FilterOp::Eq, json!("active"));
    let mut filtered_cursor = db
        .cursor("users".into(), vec![filter], vec![])
        .await
        .unwrap();

    let mut active_count = 0;
    while let Some(user) = filtered_cursor.next().unwrap() {
        assert_eq!(user["status"], "active");
        active_count += 1;
    }
    assert_eq!(active_count, 25);

    let age_filter = Filter::new("age".into(), FilterOp::Gt, json!(30));
    let mut age_cursor = db
        .cursor("users".into(), vec![age_filter], vec![])
        .await
        .unwrap();

    let batch = age_cursor.next_batch(10).unwrap();
    assert!(!batch.is_empty());
    for user in batch {
        let age = user["age"].as_u64().unwrap();
        assert!(age > 30);
    }
}

#[tokio::test]
async fn test_cursor_with_sorting() {
    let tmp = TempDir::new().unwrap();
    let db = Database::open_without_background_tasks(tmp.path())
        .await
        .unwrap();

    for i in 0..20 {
        let user = json!({
            "name": format!("User {}", i),
            "age": 50 - i,
            "score": (i * 3) % 10,
        });
        db.create(
            "users".into(),
            user,
            None,
            None,
            None,
            &ScopeConfig::default(),
        )
        .await
        .unwrap();
    }

    let sort_by_age_asc = vec![SortOrder::new("age".into(), SortDirection::Asc)];
    let mut cursor = db
        .cursor("users".into(), vec![], sort_by_age_asc)
        .await
        .unwrap();

    let mut prev_age = 0;
    let mut count = 0;
    while let Some(user) = cursor.next().unwrap() {
        let age = user["age"].as_u64().unwrap();
        assert!(age >= prev_age, "ages should be in ascending order");
        prev_age = age;
        count += 1;
    }
    assert_eq!(count, 20);

    let sort_by_age_desc = vec![SortOrder::new("age".into(), SortDirection::Desc)];
    let mut desc_cursor = db
        .cursor("users".into(), vec![], sort_by_age_desc)
        .await
        .unwrap();

    let mut prev_age = u64::MAX;
    while let Some(user) = desc_cursor.next().unwrap() {
        let age = user["age"].as_u64().unwrap();
        assert!(age <= prev_age, "ages should be in descending order");
        prev_age = age;
    }

    let multi_sort = vec![
        SortOrder::new("score".into(), SortDirection::Asc),
        SortOrder::new("age".into(), SortDirection::Desc),
    ];
    let mut multi_cursor = db.cursor("users".into(), vec![], multi_sort).await.unwrap();

    let mut results = vec![];
    while let Some(user) = multi_cursor.next().unwrap() {
        results.push((
            user["score"].as_u64().unwrap(),
            user["age"].as_u64().unwrap(),
        ));
    }

    for i in 1..results.len() {
        let (prev_score, prev_age) = results[i - 1];
        let (curr_score, curr_age) = results[i];
        if prev_score == curr_score {
            assert!(
                curr_age <= prev_age,
                "when scores are equal, ages should be descending"
            );
        } else {
            assert!(curr_score >= prev_score, "scores should be ascending");
        }
    }
}

#[tokio::test]
async fn test_physical_backup_and_restore() {
    let tmp = TempDir::new().unwrap();
    let db_path = tmp.path().join("db");
    let backup_path = tmp.path().join("backup");

    let db = Database::open_without_background_tasks(&db_path)
        .await
        .unwrap();

    for i in 0..10 {
        let user = json!({
            "name": format!("User {}", i),
            "email": format!("user{}@example.com", i),
        });
        db.create(
            "users".into(),
            user,
            None,
            None,
            None,
            &ScopeConfig::default(),
        )
        .await
        .unwrap();
    }

    db.backup_physical(&backup_path).unwrap();

    drop(db);

    let restored_db = Database::open_without_background_tasks(&backup_path)
        .await
        .unwrap();
    let users = restored_db
        .list("users".into(), vec![], vec![], None, vec![], None)
        .await
        .unwrap();

    assert_eq!(users.len(), 10);
}

#[tokio::test]
async fn test_logical_backup_and_restore() {
    let tmp = TempDir::new().unwrap();
    let db_path = tmp.path().join("db");
    let backup_file = tmp.path().join("backup.jsonl");

    let db = Database::open_without_background_tasks(&db_path)
        .await
        .unwrap();

    for i in 0..20 {
        let product = json!({
            "name": format!("Product {}", i),
            "price": 10.0 + f64::from(i),
            "stock": 100 - i,
        });
        db.create(
            "products".into(),
            product,
            None,
            None,
            None,
            &ScopeConfig::default(),
        )
        .await
        .unwrap();
    }

    db.backup_logical(&backup_file).unwrap();

    let new_db_path = tmp.path().join("restored_db");
    let new_db = Database::open_without_background_tasks(&new_db_path)
        .await
        .unwrap();

    let count = new_db.restore_logical(&backup_file).await.unwrap();
    assert_eq!(count, 20);

    let products = new_db
        .list("products".into(), vec![], vec![], None, vec![], None)
        .await
        .unwrap();

    assert_eq!(products.len(), 20);

    for product in &products {
        assert!(product["name"].as_str().unwrap().starts_with("Product"));
        assert!(product["price"].as_f64().unwrap() >= 10.0);
    }
}

#[tokio::test]
async fn test_backup_fails_if_destination_exists() {
    let tmp = TempDir::new().unwrap();
    let db_path = tmp.path().join("db");
    let backup_path = tmp.path().join("backup");

    let db = Database::open_without_background_tasks(&db_path)
        .await
        .unwrap();

    db.create(
        "users".into(),
        json!({"name": "Test"}),
        None,
        None,
        None,
        &ScopeConfig::default(),
    )
    .await
    .unwrap();

    std::fs::create_dir(&backup_path).unwrap();

    let result = db.backup_physical(&backup_path);
    assert!(result.is_err());
    assert!(result.unwrap_err().to_string().contains("already exists"));
}

#[tokio::test]
async fn test_restore_fails_if_source_not_found() {
    let tmp = TempDir::new().unwrap();
    let db_path = tmp.path().join("db");
    let missing_backup = tmp.path().join("missing.jsonl");

    let db = Database::open_without_background_tasks(&db_path)
        .await
        .unwrap();

    let result = db.restore_logical(&missing_backup).await;
    assert!(result.is_err());
    assert!(result.unwrap_err().to_string().contains("not found"));
}

#[tokio::test]
async fn test_list_rejects_too_many_filters() {
    let tmp = TempDir::new().unwrap();
    let db = Database::open_without_background_tasks(tmp.path())
        .await
        .unwrap();

    let filters: Vec<Filter> = (0..17)
        .map(|i| Filter::new(format!("field{i}"), FilterOp::Eq, json!("x")))
        .collect();

    let result = db
        .list("users".into(), filters, vec![], None, vec![], None)
        .await;
    assert!(result.is_err());
    let err = result.unwrap_err().to_string();
    assert!(
        err.contains("too many filters"),
        "expected 'too many filters' error, got: {err}"
    );
}

#[tokio::test]
async fn test_list_rejects_too_many_sort_fields() {
    let tmp = TempDir::new().unwrap();
    let db = Database::open_without_background_tasks(tmp.path())
        .await
        .unwrap();

    let sorts: Vec<SortOrder> = (0..5)
        .map(|i| SortOrder::new(format!("field{i}"), SortDirection::Asc))
        .collect();

    let result = db
        .list("users".into(), vec![], sorts, None, vec![], None)
        .await;
    assert!(result.is_err());
    let err = result.unwrap_err().to_string();
    assert!(
        err.contains("too many sort fields"),
        "expected 'too many sort fields' error, got: {err}"
    );
}

#[tokio::test]
async fn test_list_accepts_max_filters_and_sorts() {
    let tmp = TempDir::new().unwrap();
    let db = Database::open_without_background_tasks(tmp.path())
        .await
        .unwrap();

    let filters: Vec<Filter> = (0..16)
        .map(|i| Filter::new(format!("field{i}"), FilterOp::Eq, json!("x")))
        .collect();
    let result = db
        .list("users".into(), filters, vec![], None, vec![], None)
        .await;
    assert!(result.is_ok(), "16 filters should be accepted");

    let sorts: Vec<SortOrder> = (0..4)
        .map(|i| SortOrder::new(format!("field{i}"), SortDirection::Asc))
        .collect();
    let result = db
        .list("users".into(), vec![], sorts, None, vec![], None)
        .await;
    assert!(result.is_ok(), "4 sort fields should be accepted");
}

#[tokio::test]
async fn test_list_truncates_at_max_list_results() {
    let tmp = TempDir::new().unwrap();
    let config = DatabaseConfig::new(tmp.path())
        .without_background_tasks()
        .with_max_list_results(Some(50));
    let db = Database::open_with_config(config).await.unwrap();

    for i in 0..100 {
        db.create(
            "items".into(),
            json!({"name": format!("item-{i}"), "idx": i}),
            None,
            None,
            None,
            &ScopeConfig::default(),
        )
        .await
        .unwrap();
    }

    let all = db
        .list("items".into(), vec![], vec![], None, vec![], None)
        .await
        .unwrap();
    assert_eq!(all.len(), 50, "list should truncate to max_list_results");

    let sorted = db
        .list(
            "items".into(),
            vec![],
            vec![SortOrder::new("idx".into(), SortDirection::Desc)],
            None,
            vec![],
            None,
        )
        .await
        .unwrap();
    assert_eq!(sorted.len(), 50, "sorted list should also truncate");

    let filtered = db
        .list(
            "items".into(),
            vec![Filter::new("idx".into(), FilterOp::Gte, json!(0))],
            vec![],
            None,
            vec![],
            None,
        )
        .await
        .unwrap();
    assert!(
        filtered.len() <= 50,
        "filtered list should respect max_list_results, got {}",
        filtered.len()
    );
}

const PAGINATION_ROWS: usize = 120;

#[derive(Clone, Copy, Debug)]
struct ListShape {
    sorted: bool,
    filtered: bool,
}

fn expected_page(
    shape: ListShape,
    max_list_results: usize,
    max_sort_buffer: usize,
    pagination: &Pagination,
) -> Vec<usize> {
    let ordered: Vec<usize> = if shape.sorted {
        (0..PAGINATION_ROWS).rev().collect()
    } else {
        (0..PAGINATION_ROWS).collect()
    };
    if !shape.sorted && !shape.filtered {
        return ordered
            .into_iter()
            .skip(pagination.offset)
            .take(pagination.limit.min(max_list_results))
            .collect();
    }
    let window = if shape.sorted && !shape.filtered {
        max_list_results.min(max_sort_buffer)
    } else {
        max_list_results
    };
    ordered
        .into_iter()
        .take(window)
        .skip(pagination.offset)
        .take(pagination.limit)
        .collect()
}

#[tokio::test]
async fn test_list_pagination_past_max_list_results_returns_empty_page() {
    let shapes = [
        ListShape {
            sorted: true,
            filtered: false,
        },
        ListShape {
            sorted: true,
            filtered: true,
        },
        ListShape {
            sorted: false,
            filtered: true,
        },
        ListShape {
            sorted: false,
            filtered: false,
        },
    ];
    let limits = [1, 5, 1000, usize::MAX];

    for max_list_results in [10, 50] {
        for max_sort_buffer in [30, 60, 200] {
            let tmp = TempDir::new().unwrap();
            let mut config = DatabaseConfig::new(tmp.path())
                .without_background_tasks()
                .with_max_list_results(Some(max_list_results));
            config.max_sort_buffer = max_sort_buffer;
            let db = Database::open_with_config(config).await.unwrap();

            for idx in 0..PAGINATION_ROWS {
                db.create(
                    "items".into(),
                    json!({"id": format!("item-{idx:03}"), "idx": idx}),
                    None,
                    None,
                    None,
                    &ScopeConfig::default(),
                )
                .await
                .unwrap();
            }

            let offsets = [
                0,
                max_list_results - 1,
                max_list_results,
                max_list_results + 1,
                max_sort_buffer.min(PAGINATION_ROWS) - 1,
                PAGINATION_ROWS - 1,
                PAGINATION_ROWS,
                PAGINATION_ROWS + 10,
                usize::MAX,
            ];

            for shape in shapes {
                for offset in offsets {
                    for limit in limits {
                        let pagination = Pagination::new(limit, offset);
                        let sort = if shape.sorted {
                            vec![SortOrder::new("idx".into(), SortDirection::Desc)]
                        } else {
                            vec![]
                        };
                        let filters = if shape.filtered {
                            vec![Filter::new("idx".into(), FilterOp::Gte, json!(0))]
                        } else {
                            vec![]
                        };
                        let page = db
                            .list(
                                "items".into(),
                                filters,
                                sort,
                                Some(pagination.clone()),
                                vec![],
                                None,
                            )
                            .await
                            .unwrap();
                        let got: Vec<usize> = page
                            .iter()
                            .map(|row| usize::try_from(row["idx"].as_u64().unwrap()).unwrap())
                            .collect();
                        assert_eq!(
                            got,
                            expected_page(shape, max_list_results, max_sort_buffer, &pagination),
                            "{shape:?} max_list_results={max_list_results} max_sort_buffer={max_sort_buffer} offset={offset} limit={limit}"
                        );
                    }
                }
            }
        }
    }
}

async fn open_seeded_items(
    rows: usize,
    max_list_results: Option<usize>,
    max_sort_buffer: usize,
    indexed: bool,
) -> (TempDir, Database) {
    let tmp = TempDir::new().unwrap();
    let mut config = DatabaseConfig::new(tmp.path())
        .without_background_tasks()
        .with_max_list_results(max_list_results);
    config.max_sort_buffer = max_sort_buffer;
    let db = Database::open_with_config(config).await.unwrap();
    if indexed {
        db.add_index("items".into(), vec!["idx".into()])
            .await
            .unwrap();
    }
    for idx in 0..rows {
        db.create(
            "items".into(),
            json!({"id": format!("item-{idx:03}"), "idx": idx, "group": idx % 4}),
            None,
            None,
            None,
            &ScopeConfig::default(),
        )
        .await
        .unwrap();
    }
    (tmp, db)
}

async fn top_idx_desc(db: &Database, filters: Vec<Filter>) -> Value {
    let page = db
        .list(
            "items".into(),
            filters,
            vec![SortOrder::new("idx".into(), SortDirection::Desc)],
            Some(Pagination::new(1, 0)),
            vec![],
            None,
        )
        .await
        .unwrap();
    page[0]["idx"].clone()
}

#[tokio::test]
async fn test_sorted_list_sorts_past_max_sort_buffer() {
    let (_tmp, db) = open_seeded_items(40, None, 30, false).await;
    assert_eq!(top_idx_desc(&db, vec![]).await, json!(39));
}

#[tokio::test]
async fn test_sorted_filtered_list_sorts_past_max_list_results() {
    let (_tmp, db) = open_seeded_items(40, Some(10), 10_000, false).await;
    let filters = vec![Filter::new("idx".into(), FilterOp::Gte, json!(0))];
    assert_eq!(top_idx_desc(&db, filters).await, json!(39));
}

#[tokio::test]
async fn test_sorted_index_filtered_list_sorts_past_max_list_results() {
    let (_tmp, db) = open_seeded_items(40, Some(10), 10_000, true).await;
    let filters = vec![Filter::new("idx".into(), FilterOp::Gte, json!(0))];
    assert_eq!(top_idx_desc(&db, filters).await, json!(39));
}

#[tokio::test]
async fn test_sorted_list_keeps_scan_order_for_equal_keys() {
    let rows = 40;
    for (max_list_results, max_sort_buffer) in [(None, 10_000), (Some(12), 30), (Some(50), 7)] {
        let (_tmp, db) = open_seeded_items(rows, max_list_results, max_sort_buffer, false).await;
        for direction in [SortDirection::Asc, SortDirection::Desc] {
            let mut reference: Vec<usize> = (0..rows).collect();
            match direction {
                SortDirection::Asc => reference.sort_by_key(|idx| idx % 4),
                SortDirection::Desc => reference.sort_by_key(|idx| std::cmp::Reverse(idx % 4)),
            }
            let window = max_list_results.unwrap_or(usize::MAX).min(max_sort_buffer);
            for (offset, limit) in [(0, 5), (0, 12), (3, 9), (8, 100)] {
                let expected: Vec<usize> = reference
                    .iter()
                    .copied()
                    .take(window)
                    .skip(offset)
                    .take(limit)
                    .collect();
                let page = db
                    .list(
                        "items".into(),
                        vec![],
                        vec![SortOrder::new("group".into(), direction.clone())],
                        Some(Pagination::new(limit, offset)),
                        vec![],
                        None,
                    )
                    .await
                    .unwrap();
                let got: Vec<usize> = page
                    .iter()
                    .map(|row| usize::try_from(row["idx"].as_u64().unwrap()).unwrap())
                    .collect();
                assert_eq!(
                    got, expected,
                    "{direction:?} max_list_results={max_list_results:?} max_sort_buffer={max_sort_buffer} offset={offset} limit={limit}"
                );
            }
        }
    }
}

async fn open_with_sort_values(values: &[Value]) -> (TempDir, Database) {
    let tmp = TempDir::new().unwrap();
    let config = DatabaseConfig::new(tmp.path()).without_background_tasks();
    let db = Database::open_with_config(config).await.unwrap();
    for (pos, value) in values.iter().enumerate() {
        db.create(
            "items".into(),
            json!({"id": format!("r{pos}"), "v": value}),
            None,
            None,
            None,
            &ScopeConfig::default(),
        )
        .await
        .unwrap();
    }
    (tmp, db)
}

async fn ids_sorted_by_v(
    db: &Database,
    direction: SortDirection,
    pagination: Option<Pagination>,
) -> Vec<String> {
    db.list(
        "items".into(),
        vec![],
        vec![SortOrder::new("v".into(), direction)],
        pagination,
        vec![],
        None,
    )
    .await
    .unwrap()
    .iter()
    .map(|row| row["id"].as_str().unwrap().to_string())
    .collect()
}

#[tokio::test]
async fn test_paging_one_by_one_visits_each_row_once_with_null_sort_key() {
    let values = [json!(5), Value::Null, json!(3)];
    let (_tmp, db) = open_with_sort_values(&values).await;
    let whole = ids_sorted_by_v(&db, SortDirection::Asc, None).await;
    let mut paged = Vec::new();
    for offset in 0..values.len() {
        paged.extend(
            ids_sorted_by_v(&db, SortDirection::Asc, Some(Pagination::new(1, offset))).await,
        );
    }
    assert_eq!(paged, whole, "pages of one row vs one unpaginated list");
}

#[tokio::test]
async fn test_paging_one_by_one_visits_each_row_once_with_mixed_type_sort_key() {
    let values = [json!(5), json!("x"), json!(3)];
    let (_tmp, db) = open_with_sort_values(&values).await;
    let whole = ids_sorted_by_v(&db, SortDirection::Asc, None).await;
    let mut paged = Vec::new();
    for offset in 0..values.len() {
        paged.extend(
            ids_sorted_by_v(&db, SortDirection::Asc, Some(Pagination::new(1, offset))).await,
        );
    }
    assert_eq!(paged, whole, "pages of one row vs one unpaginated list");
}

#[tokio::test]
async fn test_list_with_gt_filter_uses_index() {
    let tmp = TempDir::new().unwrap();
    let db = Database::open_without_background_tasks(tmp.path())
        .await
        .unwrap();

    db.add_index("products".into(), vec!["price".into()])
        .await
        .unwrap();

    let prices = [10, 20, 30, 40, 50];
    for (i, price) in prices.iter().enumerate() {
        db.create(
            "products".into(),
            json!({"name": format!("p{i}"), "price": price}),
            None,
            None,
            None,
            &ScopeConfig::default(),
        )
        .await
        .unwrap();
    }

    let gt_filter = Filter::new("price".into(), FilterOp::Gt, json!(30));
    let results = db
        .list(
            "products".into(),
            vec![gt_filter],
            vec![],
            None,
            vec![],
            None,
        )
        .await
        .unwrap();

    assert_eq!(results.len(), 2);
    for r in &results {
        assert!(r["price"].as_i64().unwrap() > 30);
    }
}

#[tokio::test]
async fn indexed_string_range_filters_keep_values_that_continue_the_bound() {
    let tmp = TempDir::new().unwrap();
    let db = Database::open_without_background_tasks(tmp.path())
        .await
        .unwrap();
    db.add_index("items".into(), vec!["tag".into()])
        .await
        .unwrap();

    let tags = ["x", "x2", "x-1", "x/y", "x y", "y"];
    for (i, tag) in tags.iter().enumerate() {
        db.create(
            "items".into(),
            json!({ "id": format!("r{i}"), "tag": tag }),
            None,
            None,
            None,
            &ScopeConfig::default(),
        )
        .await
        .unwrap();
    }

    let checks = [
        (FilterOp::Gt, "x"),
        (FilterOp::Gte, "x"),
        (FilterOp::Lt, "x-1"),
        (FilterOp::Lte, "x-1"),
        (FilterOp::Lt, "x/y"),
        (FilterOp::Lte, "x y"),
    ];
    for (op, bound) in checks {
        let rows = db
            .list(
                "items".into(),
                vec![Filter::new("tag".into(), op.clone(), json!(bound))],
                vec![],
                None,
                vec![],
                None,
            )
            .await
            .unwrap();
        let mut listed: Vec<&str> = rows.iter().filter_map(|row| row["tag"].as_str()).collect();
        listed.sort_unstable();
        let mut expected: Vec<&str> = tags
            .into_iter()
            .filter(|tag| match op {
                FilterOp::Gt => *tag > bound,
                FilterOp::Gte => *tag >= bound,
                FilterOp::Lt => *tag < bound,
                FilterOp::Lte => *tag <= bound,
                _ => false,
            })
            .collect();
        expected.sort_unstable();
        assert_eq!(listed, expected, "tag {op:?} {bound:?}");
    }

    let disjoint = db
        .list(
            "items".into(),
            vec![
                Filter::new("tag".into(), FilterOp::Gt, json!("y")),
                Filter::new("tag".into(), FilterOp::Lt, json!("x")),
            ],
            vec![],
            None,
            vec![],
            None,
        )
        .await
        .unwrap();
    assert!(disjoint.is_empty(), "y < tag < x listed {disjoint:?}");
}

#[tokio::test]
async fn indexed_string_range_filter_lists_each_record_once() {
    let tmp = TempDir::new().unwrap();
    let db = Database::open_without_background_tasks(tmp.path())
        .await
        .unwrap();
    db.add_index("items".into(), vec!["tag".into()])
        .await
        .unwrap();
    db.create(
        "items".into(),
        json!({ "id": "r1", "tag": "x/y" }),
        None,
        None,
        None,
        &ScopeConfig::default(),
    )
    .await
    .unwrap();

    let rows = db
        .list(
            "items".into(),
            vec![Filter::new("tag".into(), FilterOp::Lte, json!("x/y z"))],
            vec![],
            None,
            vec![],
            None,
        )
        .await
        .unwrap();

    let ids: Vec<&str> = rows.iter().filter_map(|row| row["id"].as_str()).collect();
    assert_eq!(ids, vec!["r1"]);
}

#[tokio::test]
async fn test_list_with_combined_range_filters() {
    let tmp = TempDir::new().unwrap();
    let db = Database::open_without_background_tasks(tmp.path())
        .await
        .unwrap();

    db.add_index("products".into(), vec!["price".into()])
        .await
        .unwrap();

    for i in 1..=10 {
        db.create(
            "products".into(),
            json!({"name": format!("p{i}"), "price": i * 10}),
            None,
            None,
            None,
            &ScopeConfig::default(),
        )
        .await
        .unwrap();
    }

    let gte_filter = Filter::new("price".into(), FilterOp::Gte, json!(30));
    let lte_filter = Filter::new("price".into(), FilterOp::Lte, json!(70));
    let results = db
        .list(
            "products".into(),
            vec![gte_filter, lte_filter],
            vec![],
            None,
            vec![],
            None,
        )
        .await
        .unwrap();

    assert_eq!(results.len(), 5);
    for r in &results {
        let price = r["price"].as_i64().unwrap();
        assert!((30..=70).contains(&price), "price {price} out of range");
    }
}

#[tokio::test]
async fn test_list_with_range_and_non_indexed_filter() {
    let tmp = TempDir::new().unwrap();
    let db = Database::open_without_background_tasks(tmp.path())
        .await
        .unwrap();

    db.add_index("products".into(), vec!["price".into()])
        .await
        .unwrap();

    let items = [
        json!({"name": "widget", "price": 10, "category": "A"}),
        json!({"name": "gadget", "price": 20, "category": "B"}),
        json!({"name": "doohickey", "price": 30, "category": "A"}),
        json!({"name": "thingamajig", "price": 40, "category": "B"}),
        json!({"name": "whatchamacallit", "price": 50, "category": "A"}),
    ];

    for item in items {
        db.create(
            "products".into(),
            item,
            None,
            None,
            None,
            &ScopeConfig::default(),
        )
        .await
        .unwrap();
    }

    let gte_filter = Filter::new("price".into(), FilterOp::Gte, json!(20));
    let cat_filter = Filter::new("category".into(), FilterOp::Eq, json!("A"));
    let results = db
        .list(
            "products".into(),
            vec![gte_filter, cat_filter],
            vec![],
            None,
            vec![],
            None,
        )
        .await
        .unwrap();

    assert_eq!(results.len(), 2);
    for r in &results {
        assert!(r["price"].as_i64().unwrap() >= 20);
        assert_eq!(r["category"], "A");
    }
}

#[tokio::test]
async fn test_read_with_projection() {
    let tmp = TempDir::new().unwrap();
    let db = Database::open_without_background_tasks(tmp.path())
        .await
        .unwrap();

    let user = json!({
        "name": "Alice",
        "email": "alice@example.com",
        "age": 30
    });

    let created = db
        .create(
            "users".into(),
            user,
            None,
            None,
            None,
            &ScopeConfig::default(),
        )
        .await
        .unwrap();
    let id = created["id"].as_str().unwrap().to_string();

    let result = db
        .read("users".into(), id, vec![], Some(vec!["name".into()]))
        .await
        .unwrap();

    assert_eq!(result["name"], "Alice");
    assert!(result.get("id").is_some());
    assert!(result.get("email").is_none());
    assert!(result.get("age").is_none());
}

#[tokio::test]
async fn test_read_projection_always_includes_id() {
    let tmp = TempDir::new().unwrap();
    let db = Database::open_without_background_tasks(tmp.path())
        .await
        .unwrap();

    let user = json!({
        "name": "Bob",
        "email": "bob@example.com"
    });

    let created = db
        .create(
            "users".into(),
            user,
            None,
            None,
            None,
            &ScopeConfig::default(),
        )
        .await
        .unwrap();
    let id = created["id"].as_str().unwrap().to_string();

    let result = db
        .read(
            "users".into(),
            id.clone(),
            vec![],
            Some(vec!["email".into()]),
        )
        .await
        .unwrap();

    assert_eq!(result["id"], id);
    assert_eq!(result["email"], "bob@example.com");
    assert!(result.get("name").is_none());
}

#[tokio::test]
async fn test_list_with_projection() {
    let tmp = TempDir::new().unwrap();
    let db = Database::open_without_background_tasks(tmp.path())
        .await
        .unwrap();

    for i in 0..3 {
        let user = json!({
            "name": format!("user_{i}"),
            "email": format!("user_{i}@example.com"),
            "age": 20 + i
        });
        db.create(
            "users".into(),
            user,
            None,
            None,
            None,
            &ScopeConfig::default(),
        )
        .await
        .unwrap();
    }

    let results = db
        .list(
            "users".into(),
            vec![],
            vec![],
            None,
            vec![],
            Some(vec!["name".into()]),
        )
        .await
        .unwrap();

    assert_eq!(results.len(), 3);
    for r in &results {
        assert!(r.get("id").is_some());
        assert!(r.get("name").is_some());
        assert!(r.get("email").is_none());
        assert!(r.get("age").is_none());
    }
}

#[tokio::test]
async fn test_list_with_projection_and_filter() {
    let tmp = TempDir::new().unwrap();
    let db = Database::open_without_background_tasks(tmp.path())
        .await
        .unwrap();

    for (name, city) in [("Alice", "NYC"), ("Bob", "LA"), ("Charlie", "NYC")] {
        let user = json!({ "name": name, "email": format!("{name}@example.com"), "city": city });
        db.create(
            "users".into(),
            user,
            None,
            None,
            None,
            &ScopeConfig::default(),
        )
        .await
        .unwrap();
    }

    let filter = Filter::new("city".into(), FilterOp::Eq, json!("NYC"));
    let results = db
        .list(
            "users".into(),
            vec![filter],
            vec![],
            None,
            vec![],
            Some(vec!["name".into()]),
        )
        .await
        .unwrap();

    assert_eq!(results.len(), 2);
    for r in &results {
        assert!(r.get("id").is_some());
        assert!(r.get("name").is_some());
        assert!(r.get("email").is_none());
        assert!(r.get("city").is_none());
    }
    let names: Vec<&str> = results.iter().filter_map(|r| r["name"].as_str()).collect();
    assert!(names.contains(&"Alice"));
    assert!(names.contains(&"Charlie"));
}

#[tokio::test]
async fn test_read_projection_validates_against_schema() {
    let tmp = TempDir::new().unwrap();
    let db = Database::open_without_background_tasks(tmp.path())
        .await
        .unwrap();

    let schema = Schema::new("users")
        .add_field(FieldDefinition::new("name", FieldType::String))
        .add_field(FieldDefinition::new("email", FieldType::String));
    db.add_schema(schema).await.unwrap();

    let user = json!({
        "name": "Charlie",
        "email": "charlie@example.com"
    });

    let created = db
        .create(
            "users".into(),
            user,
            None,
            None,
            None,
            &ScopeConfig::default(),
        )
        .await
        .unwrap();
    let id = created["id"].as_str().unwrap().to_string();

    let result = db
        .read("users".into(), id, vec![], Some(vec!["nonexistent".into()]))
        .await;

    assert!(result.is_err());
}

#[tokio::test]
async fn test_index_backfill_on_add_index() {
    let tmp = TempDir::new().unwrap();
    let db = Database::open_without_background_tasks(tmp.path())
        .await
        .unwrap();

    let users = vec![
        json!({"name": "Alice", "status": "active"}),
        json!({"name": "Bob", "status": "active"}),
        json!({"name": "Charlie", "status": "inactive"}),
    ];

    for user in users {
        db.create(
            "users".into(),
            user,
            None,
            None,
            None,
            &ScopeConfig::default(),
        )
        .await
        .unwrap();
    }

    db.add_index("users".into(), vec!["status".into()])
        .await
        .unwrap();

    let active_filter = Filter::new("status".into(), FilterOp::Eq, json!("active"));
    let active_users = db
        .list(
            "users".into(),
            vec![active_filter],
            vec![],
            None,
            vec![],
            None,
        )
        .await
        .unwrap();
    assert_eq!(active_users.len(), 2);

    let inactive_filter = Filter::new("status".into(), FilterOp::Eq, json!("inactive"));
    let inactive_users = db
        .list(
            "users".into(),
            vec![inactive_filter],
            vec![],
            None,
            vec![],
            None,
        )
        .await
        .unwrap();
    assert_eq!(inactive_users.len(), 1);
    assert_eq!(inactive_users[0]["name"], "Charlie");
}

#[tokio::test]
async fn test_list_filter_eq_returns_only_matching_records() {
    let tmp = TempDir::new().unwrap();
    let db = Database::open_without_background_tasks(tmp.path())
        .await
        .unwrap();

    db.create(
        "_identity_links".into(),
        json!({"email": "alice@example.com", "canonical_id": "canon-aaa"}),
        None,
        None,
        None,
        &ScopeConfig::default(),
    )
    .await
    .unwrap();

    db.create(
        "_identity_links".into(),
        json!({"email": "bob@example.com", "canonical_id": "canon-bbb"}),
        None,
        None,
        None,
        &ScopeConfig::default(),
    )
    .await
    .unwrap();

    let filter = Filter::new("email".into(), FilterOp::Eq, json!("alice@example.com"));
    let results = db
        .list(
            "_identity_links".into(),
            vec![filter],
            vec![],
            None,
            vec![],
            None,
        )
        .await
        .unwrap();

    assert_eq!(results.len(), 1);
    assert_eq!(results[0]["canonical_id"], "canon-aaa");
    assert_eq!(results[0]["email"], "alice@example.com");
}

#[tokio::test]
async fn test_ownership_isolates_user_data_on_list() {
    use mqdb_core::{Request, Response};

    let tmp = TempDir::new().unwrap();
    let db = Database::open_without_background_tasks(tmp.path())
        .await
        .unwrap();

    let ownership = OwnershipConfig::parse("diagrams=userId").unwrap();

    db.execute(Request::Create {
        entity: "diagrams".into(),
        data: json!({"userId": "user-aaa", "title": "Alice Diagram"}),
    })
    .await;

    db.execute(Request::Create {
        entity: "diagrams".into(),
        data: json!({"userId": "user-bbb", "title": "Bob Diagram"}),
    })
    .await;

    let resp_aaa = db
        .execute_with_sender(
            Request::List {
                entity: "diagrams".into(),
                filters: vec![],
                sort: vec![],
                pagination: None,
                includes: vec![],
                projection: None,
            },
            Some("user-aaa"),
            None,
            &ownership,
            &ScopeConfig::default(),
            None,
        )
        .await;

    match resp_aaa {
        Response::Ok { data } => {
            let items = data.as_array().unwrap();
            assert_eq!(items.len(), 1);
            assert_eq!(items[0]["userId"], "user-aaa");
            assert_eq!(items[0]["title"], "Alice Diagram");
        }
        Response::Error { code, message } => {
            panic!("expected ok for user-aaa, got {code}: {message}")
        }
    }

    let resp_bbb = db
        .execute_with_sender(
            Request::List {
                entity: "diagrams".into(),
                filters: vec![],
                sort: vec![],
                pagination: None,
                includes: vec![],
                projection: None,
            },
            Some("user-bbb"),
            None,
            &ownership,
            &ScopeConfig::default(),
            None,
        )
        .await;

    match resp_bbb {
        Response::Ok { data } => {
            let items = data.as_array().unwrap();
            assert_eq!(items.len(), 1);
            assert_eq!(items[0]["userId"], "user-bbb");
            assert_eq!(items[0]["title"], "Bob Diagram");
        }
        Response::Error { code, message } => {
            panic!("expected ok for user-bbb, got {code}: {message}")
        }
    }
}

#[tokio::test]
async fn test_share_grant_gates_read_update_delete() {
    use mqdb_core::{Request, Response};

    let tmp = TempDir::new().unwrap();
    let db = Database::open_without_background_tasks(tmp.path())
        .await
        .unwrap();
    let ownership = OwnershipConfig::parse("diagrams=userId").unwrap();
    let scope = ScopeConfig::default();

    let created = db
        .execute(Request::Create {
            entity: "diagrams".into(),
            data: json!({"userId": "alice", "title": "Alice Diagram"}),
        })
        .await;
    let diagram_id = match created {
        Response::Ok { data } => data["id"].as_str().unwrap().to_string(),
        Response::Error { code, message } => panic!("create failed {code}: {message}"),
    };

    let read_diagram = async |sender: &str| {
        db.execute_with_sender(
            Request::Read {
                entity: "diagrams".into(),
                id: diagram_id.clone(),
                includes: vec![],
                projection: None,
            },
            Some(sender),
            None,
            &ownership,
            &scope,
            None,
        )
        .await
    };
    let update_diagram = async |sender: &str, title: &str| {
        db.execute_with_sender(
            Request::Update {
                entity: "diagrams".into(),
                id: diagram_id.clone(),
                fields: json!({ "title": title }),
                expected_version: None,
            },
            Some(sender),
            None,
            &ownership,
            &scope,
            None,
        )
        .await
    };
    let grant = async |permission: &str| {
        db.execute_with_sender(
            Request::Share {
                entity: "diagrams".into(),
                id: diagram_id.clone(),
                grantee: "bob".into(),
                grantee_key: None,
                grantee_email: None,
                permission: permission.into(),
                cascade: false,
            },
            Some("alice"),
            None,
            &ownership,
            &scope,
            None,
        )
        .await
    };

    assert!(
        matches!(read_diagram("bob").await, Response::Error { code: 403, .. }),
        "non-grantee read should be forbidden"
    );

    grant("view").await;
    assert!(
        matches!(read_diagram("bob").await, Response::Ok { .. }),
        "view grantee read should succeed"
    );
    assert!(
        matches!(
            update_diagram("bob", "hacked").await,
            Response::Error { code: 403, .. }
        ),
        "view grantee update should be forbidden"
    );

    grant("edit").await;
    assert!(
        matches!(update_diagram("bob", "by bob").await, Response::Ok { .. }),
        "edit grantee update should succeed"
    );

    assert!(
        matches!(
            db.execute_with_sender(
                Request::Delete {
                    entity: "diagrams".into(),
                    id: diagram_id.clone(),
                    expected_version: None,
                },
                Some("bob"),
                None,
                &ownership,
                &scope,
                None,
            )
            .await,
            Response::Error { code: 403, .. }
        ),
        "edit grantee delete should be forbidden (owner-only)"
    );
    assert!(
        matches!(
            db.execute_with_sender(
                Request::Delete {
                    entity: "diagrams".into(),
                    id: diagram_id.clone(),
                    expected_version: None,
                },
                Some("alice"),
                None,
                &ownership,
                &scope,
                None,
            )
            .await,
            Response::Ok { .. }
        ),
        "owner delete should succeed"
    );
}

#[tokio::test]
async fn test_share_endpoints_and_protection() {
    use mqdb_core::{Request, Response};

    let tmp = TempDir::new().unwrap();
    let db = Database::open_without_background_tasks(tmp.path())
        .await
        .unwrap();
    let ownership = OwnershipConfig::parse("diagrams=userId").unwrap();
    let scope = ScopeConfig::default();

    let created = db
        .execute(Request::Create {
            entity: "diagrams".into(),
            data: json!({"userId": "alice", "title": "Alice Diagram"}),
        })
        .await;
    let diagram_id = match created {
        Response::Ok { data } => data["id"].as_str().unwrap().to_string(),
        Response::Error { code, message } => panic!("create failed {code}: {message}"),
    };

    let share = async |sender: &str, grantee: &str, permission: &str| {
        db.execute_with_sender(
            Request::Share {
                entity: "diagrams".into(),
                id: diagram_id.clone(),
                grantee: grantee.into(),
                grantee_key: None,
                grantee_email: None,
                permission: permission.into(),
                cascade: false,
            },
            Some(sender),
            None,
            &ownership,
            &scope,
            None,
        )
        .await
    };
    let list_shares = async |sender: &str| {
        db.execute_with_sender(
            Request::Shares {
                entity: "diagrams".into(),
                id: diagram_id.clone(),
            },
            Some(sender),
            None,
            &ownership,
            &scope,
            None,
        )
        .await
    };
    let shared_with = async |sender: &str| {
        db.execute_with_sender(
            Request::Shared {
                entity: "diagrams".into(),
            },
            Some(sender),
            None,
            &ownership,
            &scope,
            None,
        )
        .await
    };

    assert!(
        matches!(
            share("carol", "mallory", "edit").await,
            Response::Error { code: 403, .. }
        ),
        "non-owner share must be forbidden"
    );
    assert!(
        matches!(share("alice", "bob", "view").await, Response::Ok { .. }),
        "owner share should succeed"
    );

    match list_shares("alice").await {
        Response::Ok { data } => {
            let items = data.as_array().unwrap();
            assert_eq!(items.len(), 1);
            assert_eq!(items[0]["grantee"], "bob");
            assert_eq!(items[0]["permission"], "view");
        }
        Response::Error { code, message } => panic!("shares list failed {code}: {message}"),
    }

    share("alice", "bob", "edit").await;
    if let Response::Ok { data } = list_shares("alice").await {
        let items = data.as_array().unwrap();
        assert_eq!(
            items.len(),
            1,
            "direct re-share must replace, not duplicate"
        );
        assert_eq!(items[0]["permission"], "edit");
    } else {
        panic!("shares list failed after re-share");
    }

    match shared_with("bob").await {
        Response::Ok { data } => {
            let items = data.as_array().unwrap();
            assert_eq!(items.len(), 1);
            assert_eq!(items[0]["id"], diagram_id);
        }
        Response::Error { code, message } => panic!("shared list failed {code}: {message}"),
    }

    assert!(
        matches!(list_shares("bob").await, Response::Error { code: 403, .. }),
        "non-owner shares list must be forbidden"
    );

    db.execute_with_sender(
        Request::Unshare {
            entity: "diagrams".into(),
            id: diagram_id.clone(),
            grantee: "bob".into(),
            grantee_key: None,
            cascade: false,
        },
        Some("alice"),
        None,
        &ownership,
        &scope,
        None,
    )
    .await;
    if let Response::Ok { data } = shared_with("bob").await {
        assert!(
            data.as_array().unwrap().is_empty(),
            "unshare should remove discovery"
        );
    } else {
        panic!("shared list failed after unshare");
    }

    assert!(
        matches!(
            db.execute(Request::List {
                entity: "_shares".into(),
                filters: vec![],
                sort: vec![],
                pagination: None,
                includes: vec![],
                projection: None,
            })
            .await,
            Response::Error { code: 403, .. }
        ),
        "direct _shares list must be forbidden"
    );
    assert!(
        matches!(
            db.execute(Request::Create {
                entity: "_shares".into(),
                data: json!({"x": 1}),
            })
            .await,
            Response::Error { code: 403, .. }
        ),
        "direct _shares create must be forbidden"
    );
}

#[tokio::test]
async fn test_share_cascade_follows_references() {
    use mqdb_core::{Request, Response};

    let tmp = TempDir::new().unwrap();
    let db = Database::open_without_background_tasks(tmp.path())
        .await
        .unwrap();
    let ownership = OwnershipConfig::parse("diagrams=userId").unwrap();
    let scope = ScopeConfig::default();

    db.add_relationship("diagrams".into(), "parent".into(), "diagrams".into())
        .await;

    let make_diagram = async |title: &str, parent: Option<&str>| {
        let data = match parent {
            Some(p) => json!({"userId": "alice", "title": title, "parent_id": p}),
            None => json!({"userId": "alice", "title": title}),
        };
        match db
            .execute(Request::Create {
                entity: "diagrams".into(),
                data,
            })
            .await
        {
            Response::Ok { data } => data["id"].as_str().unwrap().to_string(),
            Response::Error { code, message } => panic!("create failed {code}: {message}"),
        }
    };
    let c = make_diagram("C", None).await;
    let b = make_diagram("B", Some(&c)).await;
    let a = make_diagram("A", Some(&b)).await;

    let read_as = async |sender: &str, id: &str| {
        db.execute_with_sender(
            Request::Read {
                entity: "diagrams".into(),
                id: id.to_string(),
                includes: vec![],
                projection: None,
            },
            Some(sender),
            None,
            &ownership,
            &scope,
            None,
        )
        .await
    };

    let shared = db
        .execute_with_sender(
            Request::Share {
                entity: "diagrams".into(),
                id: a.clone(),
                grantee: "bob".into(),
                grantee_key: None,
                grantee_email: None,
                permission: "edit".into(),
                cascade: true,
            },
            Some("alice"),
            None,
            &ownership,
            &scope,
            None,
        )
        .await;
    assert!(
        matches!(shared, Response::Ok { .. }),
        "cascade share should succeed"
    );

    for id in [&a, &b, &c] {
        assert!(
            matches!(read_as("bob", id).await, Response::Ok { .. }),
            "bob should read every diagram in the closure"
        );
    }

    if let Response::Ok { data } = db
        .execute_with_sender(
            Request::Shared {
                entity: "diagrams".into(),
            },
            Some("bob"),
            None,
            &ownership,
            &scope,
            None,
        )
        .await
    {
        assert_eq!(
            data.as_array().unwrap().len(),
            3,
            "discovery should list the full closure"
        );
    } else {
        panic!("shared discovery failed");
    }

    db.execute_with_sender(
        Request::Unshare {
            entity: "diagrams".into(),
            id: a.clone(),
            grantee: "bob".into(),
            grantee_key: None,
            cascade: true,
        },
        Some("alice"),
        None,
        &ownership,
        &scope,
        None,
    )
    .await;

    for id in [&a, &b, &c] {
        assert!(
            matches!(read_as("bob", id).await, Response::Error { code: 403, .. }),
            "cascade unshare should revoke access across the closure"
        );
    }
}

#[tokio::test]
async fn test_shares_index_path_correct_and_idempotent() {
    use mqdb_core::{Request, Response};

    let tmp = TempDir::new().unwrap();
    let db = Database::open_without_background_tasks(tmp.path())
        .await
        .unwrap();
    let ownership = OwnershipConfig::parse("diagrams=userId").unwrap();
    let scope = ScopeConfig::default();

    db.ensure_index(
        "_shares".into(),
        vec!["resource_id".into(), "grantee".into()],
    )
    .await
    .unwrap();
    db.ensure_index(
        "_shares".into(),
        vec!["resource_id".into(), "grantee".into()],
    )
    .await
    .unwrap();

    let created = db
        .execute(Request::Create {
            entity: "diagrams".into(),
            data: json!({"userId": "alice", "title": "D"}),
        })
        .await;
    let id = match created {
        Response::Ok { data } => data["id"].as_str().unwrap().to_string(),
        Response::Error { code, message } => panic!("create failed {code}: {message}"),
    };

    let shared = db
        .execute_with_sender(
            Request::Share {
                entity: "diagrams".into(),
                id: id.clone(),
                grantee: "bob".into(),
                grantee_key: None,
                grantee_email: None,
                permission: "view".into(),
                cascade: false,
            },
            Some("alice"),
            None,
            &ownership,
            &scope,
            None,
        )
        .await;
    assert!(matches!(shared, Response::Ok { .. }));

    let read = db
        .execute_with_sender(
            Request::Read {
                entity: "diagrams".into(),
                id: id.clone(),
                includes: vec![],
                projection: None,
            },
            Some("bob"),
            None,
            &ownership,
            &scope,
            None,
        )
        .await;
    assert!(
        matches!(read, Response::Ok { .. }),
        "indexed share_level lookup should authorize the read"
    );

    if let Response::Ok { data } = db
        .execute_with_sender(
            Request::Shared {
                entity: "diagrams".into(),
            },
            Some("bob"),
            None,
            &ownership,
            &scope,
            None,
        )
        .await
    {
        assert_eq!(data.as_array().unwrap().len(), 1);
    } else {
        panic!("indexed discovery failed");
    }
}

#[tokio::test]
async fn test_delete_clears_shares_no_inheritance() {
    use mqdb_core::{Request, Response};

    let tmp = TempDir::new().unwrap();
    let db = Database::open_without_background_tasks(tmp.path())
        .await
        .unwrap();
    let ownership = OwnershipConfig::parse("diagrams=userId").unwrap();
    let scope = ScopeConfig::default();

    let created = db
        .execute(Request::Create {
            entity: "diagrams".into(),
            data: json!({"userId": "alice", "title": "D"}),
        })
        .await;
    let id = match created {
        Response::Ok { data } => data["id"].as_str().unwrap().to_string(),
        Response::Error { code, message } => panic!("create failed {code}: {message}"),
    };

    let read_as_bob = async |diagram_id: &str| {
        db.execute_with_sender(
            Request::Read {
                entity: "diagrams".into(),
                id: diagram_id.to_string(),
                includes: vec![],
                projection: None,
            },
            Some("bob"),
            None,
            &ownership,
            &scope,
            None,
        )
        .await
    };

    db.execute_with_sender(
        Request::Share {
            entity: "diagrams".into(),
            id: id.clone(),
            grantee: "bob".into(),
            grantee_key: None,
            grantee_email: None,
            permission: "view".into(),
            cascade: false,
        },
        Some("alice"),
        None,
        &ownership,
        &scope,
        None,
    )
    .await;
    assert!(
        matches!(read_as_bob(&id).await, Response::Ok { .. }),
        "bob should read while the grant exists"
    );

    db.execute_with_sender(
        Request::Delete {
            entity: "diagrams".into(),
            id: id.clone(),
            expected_version: None,
        },
        Some("alice"),
        None,
        &ownership,
        &scope,
        None,
    )
    .await;

    let recreated = db
        .execute(Request::Create {
            entity: "diagrams".into(),
            data: json!({"id": id, "userId": "alice", "title": "D2"}),
        })
        .await;
    assert!(
        matches!(recreated, Response::Ok { .. }),
        "recreate with the same id should succeed"
    );

    assert!(
        matches!(read_as_bob(&id).await, Response::Error { code: 403, .. }),
        "stale grant must not be inherited by a record reusing the id"
    );
}

#[tokio::test]
async fn test_child_enforcement_derives_from_parent() {
    use mqdb_core::{Request, Response};

    let tmp = TempDir::new().unwrap();
    let db = Database::open_without_background_tasks(tmp.path())
        .await
        .unwrap();
    let ownership = OwnershipConfig::parse("diagrams=userId")
        .unwrap()
        .with_derivations("nodes=diagramId>diagrams")
        .unwrap();
    let scope = ScopeConfig::default();

    let diagram_id = match db
        .execute(Request::Create {
            entity: "diagrams".into(),
            data: json!({"userId": "alice", "title": "D"}),
        })
        .await
    {
        Response::Ok { data } => data["id"].as_str().unwrap().to_string(),
        Response::Error { code, message } => panic!("create diagram failed {code}: {message}"),
    };

    let create_node = async |sender: &str, diagram: &str| {
        db.execute_with_sender(
            Request::Create {
                entity: "nodes".into(),
                data: json!({"diagramId": diagram, "label": "n"}),
            },
            Some(sender),
            None,
            &ownership,
            &scope,
            None,
        )
        .await
    };
    let node_id = match create_node("alice", &diagram_id).await {
        Response::Ok { data } => data["id"].as_str().unwrap().to_string(),
        Response::Error { code, message } => panic!("owner create node failed {code}: {message}"),
    };

    let read_node = async |sender: &str| {
        db.execute_with_sender(
            Request::Read {
                entity: "nodes".into(),
                id: node_id.clone(),
                includes: vec![],
                projection: None,
            },
            Some(sender),
            None,
            &ownership,
            &scope,
            None,
        )
        .await
    };
    let update_node = async |sender: &str| {
        db.execute_with_sender(
            Request::Update {
                entity: "nodes".into(),
                id: node_id.clone(),
                fields: json!({"label": "edited"}),
                expected_version: None,
            },
            Some(sender),
            None,
            &ownership,
            &scope,
            None,
        )
        .await
    };
    let delete_node = async |sender: &str| {
        db.execute_with_sender(
            Request::Delete {
                entity: "nodes".into(),
                id: node_id.clone(),
                expected_version: None,
            },
            Some(sender),
            None,
            &ownership,
            &scope,
            None,
        )
        .await
    };
    let share = async |permission: &str| {
        db.execute_with_sender(
            Request::Share {
                entity: "diagrams".into(),
                id: diagram_id.clone(),
                grantee: "bob".into(),
                grantee_key: None,
                grantee_email: None,
                permission: permission.into(),
                cascade: false,
            },
            Some("alice"),
            None,
            &ownership,
            &scope,
            None,
        )
        .await
    };

    assert!(
        matches!(read_node("bob").await, Response::Error { code: 403, .. }),
        "stranger cannot read a child"
    );
    assert!(
        matches!(update_node("bob").await, Response::Error { code: 403, .. }),
        "stranger cannot update a child"
    );
    assert!(
        matches!(
            create_node("bob", &diagram_id).await,
            Response::Error { code: 403, .. }
        ),
        "stranger cannot create a child"
    );
    assert!(
        matches!(delete_node("bob").await, Response::Error { code: 403, .. }),
        "stranger cannot delete a child"
    );

    share("view").await;
    assert!(
        matches!(read_node("bob").await, Response::Ok { .. }),
        "view grantee reads the child"
    );
    assert!(
        matches!(update_node("bob").await, Response::Error { code: 403, .. }),
        "view grantee cannot update the child"
    );
    assert!(
        matches!(
            create_node("bob", &diagram_id).await,
            Response::Error { code: 403, .. }
        ),
        "view grantee cannot create a child"
    );
    assert!(
        matches!(delete_node("bob").await, Response::Error { code: 403, .. }),
        "view grantee cannot delete the child"
    );

    share("edit").await;
    assert!(
        matches!(read_node("bob").await, Response::Ok { .. }),
        "edit grantee reads the child"
    );
    assert!(
        matches!(update_node("bob").await, Response::Ok { .. }),
        "edit grantee updates the child"
    );
    assert!(
        matches!(create_node("bob", &diagram_id).await, Response::Ok { .. }),
        "edit grantee creates a child"
    );
    assert!(
        matches!(delete_node("bob").await, Response::Ok { .. }),
        "edit grantee deletes the child"
    );
}

#[tokio::test]
async fn test_child_reparent_blocked() {
    use mqdb_core::{Request, Response};

    let tmp = TempDir::new().unwrap();
    let db = Database::open_without_background_tasks(tmp.path())
        .await
        .unwrap();
    let ownership = OwnershipConfig::parse("diagrams=userId")
        .unwrap()
        .with_derivations("nodes=diagramId>diagrams")
        .unwrap();
    let scope = ScopeConfig::default();

    let mk_diagram = async |user: &str| match db
        .execute(Request::Create {
            entity: "diagrams".into(),
            data: json!({"userId": user, "title": "d"}),
        })
        .await
    {
        Response::Ok { data } => data["id"].as_str().unwrap().to_string(),
        Response::Error { code, message } => panic!("create diagram failed {code}: {message}"),
    };
    let d1 = mk_diagram("alice").await;
    let d2 = mk_diagram("carol").await;

    let node_id = match db
        .execute_with_sender(
            Request::Create {
                entity: "nodes".into(),
                data: json!({"diagramId": d1, "label": "n"}),
            },
            Some("alice"),
            None,
            &ownership,
            &scope,
            None,
        )
        .await
    {
        Response::Ok { data } => data["id"].as_str().unwrap().to_string(),
        Response::Error { code, message } => panic!("create node failed {code}: {message}"),
    };

    db.execute_with_sender(
        Request::Share {
            entity: "diagrams".into(),
            id: d1.clone(),
            grantee: "bob".into(),
            grantee_key: None,
            grantee_email: None,
            permission: "edit".into(),
            cascade: false,
        },
        Some("alice"),
        None,
        &ownership,
        &scope,
        None,
    )
    .await;

    let updated = db
        .execute_with_sender(
            Request::Update {
                entity: "nodes".into(),
                id: node_id.clone(),
                fields: json!({"diagramId": d2, "label": "moved"}),
                expected_version: None,
            },
            Some("bob"),
            None,
            &ownership,
            &scope,
            None,
        )
        .await;
    match updated {
        Response::Error { code, message } => {
            assert_eq!(code, 403);
            assert_eq!(
                message,
                "the derived parent field 'diagramId' cannot be changed"
            );
        }
        Response::Ok { data } => panic!("reparent answered ok: {data}"),
    }

    match db
        .execute_with_sender(
            Request::Read {
                entity: "nodes".into(),
                id: node_id.clone(),
                includes: vec![],
                projection: None,
            },
            Some("alice"),
            None,
            &ownership,
            &scope,
            None,
        )
        .await
    {
        Response::Ok { data } => {
            assert_eq!(
                data["diagramId"], d1,
                "parent reference must stay d1 (reparent blocked)"
            );
            assert_eq!(data["label"], "n", "a refused reparent applies nothing");
            assert_eq!(data["_version"], 1);
        }
        Response::Error { code, message } => panic!("read failed {code}: {message}"),
    }
}

#[tokio::test]
async fn test_unconfigured_child_unrestricted() {
    use mqdb_core::{Request, Response};

    let tmp = TempDir::new().unwrap();
    let db = Database::open_without_background_tasks(tmp.path())
        .await
        .unwrap();
    let ownership = OwnershipConfig::parse("diagrams=userId").unwrap();
    let scope = ScopeConfig::default();

    let widget_id = match db
        .execute(Request::Create {
            entity: "widgets".into(),
            data: json!({"k": "v"}),
        })
        .await
    {
        Response::Ok { data } => data["id"].as_str().unwrap().to_string(),
        Response::Error { code, message } => panic!("create widget failed {code}: {message}"),
    };

    assert!(
        matches!(
            db.execute_with_sender(
                Request::Read {
                    entity: "widgets".into(),
                    id: widget_id.clone(),
                    includes: vec![],
                    projection: None,
                },
                Some("bob"),
                None,
                &ownership,
                &scope,
                None,
            )
            .await,
            Response::Ok { .. }
        ),
        "unconfigured entity read is unrestricted"
    );
    assert!(
        matches!(
            db.execute_with_sender(
                Request::Update {
                    entity: "widgets".into(),
                    id: widget_id.clone(),
                    fields: json!({"k": "v2"}),
                    expected_version: None,
                },
                Some("bob"),
                None,
                &ownership,
                &scope,
                None,
            )
            .await,
            Response::Ok { .. }
        ),
        "unconfigured entity update is unrestricted"
    );
}

#[tokio::test]
async fn test_event_recipients_owner_grantees_and_global() {
    use mqdb_core::{Request, Response};

    let tmp = TempDir::new().unwrap();
    let db = Database::open_without_background_tasks(tmp.path())
        .await
        .unwrap();
    let ownership = OwnershipConfig::parse("diagrams=userId")
        .unwrap()
        .with_derivations("nodes=diagramId>diagrams")
        .unwrap();
    let scope = ScopeConfig::default();

    let diagram_id = match db
        .execute(Request::Create {
            entity: "diagrams".into(),
            data: json!({"userId": "alice", "title": "D"}),
        })
        .await
    {
        Response::Ok { data } => data["id"].as_str().unwrap().to_string(),
        Response::Error { code, message } => panic!("create diagram failed {code}: {message}"),
    };

    db.execute_with_sender(
        Request::Share {
            entity: "diagrams".into(),
            id: diagram_id.clone(),
            grantee: "bob".into(),
            grantee_key: None,
            grantee_email: None,
            permission: "view".into(),
            cascade: false,
        },
        Some("alice"),
        None,
        &ownership,
        &scope,
        None,
    )
    .await;

    let mut owned = db
        .event_recipients(
            &ownership,
            "diagrams",
            &diagram_id,
            Some(&json!({"userId": "alice"})),
            None,
        )
        .await
        .unwrap()
        .expect("ownership entity yields recipients");
    owned.sort();
    assert_eq!(owned, vec!["alice".to_string(), "bob".to_string()]);

    let mut derived = db
        .event_recipients(
            &ownership,
            "nodes",
            "n1",
            Some(&json!({"diagramId": diagram_id})),
            None,
        )
        .await
        .unwrap()
        .expect("derived entity resolves recipients via parent");
    derived.sort();
    assert_eq!(derived, vec!["alice".to_string(), "bob".to_string()]);

    let global = db
        .event_recipients(&ownership, "widgets", "w1", Some(&json!({"k": "v"})), None)
        .await
        .unwrap();
    assert!(
        global.is_none(),
        "global entity broadcasts (no recipient scope)"
    );
}

#[tokio::test]
async fn test_share_events_route_to_grantee_namespace() {
    let tmp = TempDir::new().unwrap();
    let db = Database::open_without_background_tasks(tmp.path())
        .await
        .unwrap();
    let ownership = OwnershipConfig::parse("diagrams=userId").unwrap();

    let recipients = db
        .event_recipients(
            &ownership,
            mqdb_core::types::SHARES_ENTITY,
            "share-1",
            Some(&json!({
                "resource_entity": "diagrams",
                "resource_id": "d1",
                "grantee": "bob",
                "permission": "view",
            })),
            None,
        )
        .await
        .unwrap()
        .expect("a share grant/revoke is scoped to its grantee");
    assert_eq!(
        recipients,
        vec!["bob".to_string()],
        "share event must reach only the grantee's per-user namespace"
    );

    let pending = db
        .event_recipients(
            &ownership,
            mqdb_core::types::SHARES_ENTITY,
            "share-2",
            Some(&json!({"resource_entity": "diagrams", "resource_id": "d1", "grantee": ""})),
            None,
        )
        .await
        .unwrap();
    assert_eq!(
        pending,
        Some(vec![]),
        "a share with no resolved grantee has no recipients and is not broadcast"
    );
}

#[tokio::test]
async fn test_share_events_notify_owner_when_admin_shares() {
    let tmp = TempDir::new().unwrap();
    let db = Database::open_without_background_tasks(tmp.path())
        .await
        .unwrap();
    let ownership = OwnershipConfig::parse("diagrams=userId").unwrap();

    db.create(
        "diagrams".into(),
        json!({"id": "d1", "userId": "alice", "title": "D"}),
        None,
        None,
        None,
        &ScopeConfig::default(),
    )
    .await
    .unwrap();

    let mut recipients = db
        .event_recipients(
            &ownership,
            mqdb_core::types::SHARES_ENTITY,
            "share-1",
            Some(&json!({
                "resource_entity": "diagrams",
                "resource_id": "d1",
                "grantee": "bob",
                "granted_by": "admin",
                "permission": "view",
            })),
            None,
        )
        .await
        .unwrap()
        .expect("recipients");
    recipients.sort();
    assert_eq!(
        recipients,
        vec!["alice".to_string(), "bob".to_string()],
        "an admin-initiated share must notify both the grantee and the resource owner"
    );
}

#[tokio::test]
async fn test_share_events_skip_owner_self_notification() {
    let tmp = TempDir::new().unwrap();
    let db = Database::open_without_background_tasks(tmp.path())
        .await
        .unwrap();
    let ownership = OwnershipConfig::parse("diagrams=userId").unwrap();

    db.create(
        "diagrams".into(),
        json!({"id": "d1", "userId": "alice", "title": "D"}),
        None,
        None,
        None,
        &ScopeConfig::default(),
    )
    .await
    .unwrap();

    let recipients = db
        .event_recipients(
            &ownership,
            mqdb_core::types::SHARES_ENTITY,
            "share-1",
            Some(&json!({
                "resource_entity": "diagrams",
                "resource_id": "d1",
                "grantee": "bob",
                "granted_by": "alice",
                "permission": "view",
            })),
            None,
        )
        .await
        .unwrap()
        .expect("recipients");
    assert_eq!(
        recipients,
        vec!["bob".to_string()],
        "an owner-initiated share must notify only the grantee (no self-notification)"
    );
}

#[tokio::test]
async fn test_unshare_by_admin_notifies_owner() {
    use mqdb_core::Request;
    use std::collections::HashSet;

    let tmp = TempDir::new().unwrap();
    let db = Database::open_without_background_tasks(tmp.path())
        .await
        .unwrap();
    let ownership = OwnershipConfig::parse("diagrams=userId")
        .unwrap()
        .with_admin_users(HashSet::from(["admin".to_string()]));
    let scope = ScopeConfig::default();

    db.create(
        "diagrams".into(),
        json!({"id": "d1", "userId": "alice", "title": "D"}),
        None,
        None,
        None,
        &scope,
    )
    .await
    .unwrap();

    db.execute_with_sender(
        Request::Share {
            entity: "diagrams".into(),
            id: "d1".into(),
            grantee: "bob".into(),
            grantee_key: None,
            grantee_email: None,
            permission: "view".into(),
            cascade: false,
        },
        Some("admin"),
        None,
        &ownership,
        &scope,
        None,
    )
    .await;

    let mut receiver = db.event_receiver();

    db.execute_with_sender(
        Request::Unshare {
            entity: "diagrams".into(),
            id: "d1".into(),
            grantee: "bob".into(),
            grantee_key: None,
            cascade: false,
        },
        Some("admin"),
        None,
        &ownership,
        &scope,
        None,
    )
    .await;

    let mut recipients = loop {
        let Ok(Ok(event)) =
            tokio::time::timeout(tokio::time::Duration::from_millis(500), receiver.recv()).await
        else {
            panic!("unshare did not emit a shares delete event");
        };
        if event.entity == mqdb_core::types::SHARES_ENTITY {
            break event
                .recipients
                .expect("shares delete event missing recipients");
        }
    };
    recipients.sort();
    assert_eq!(
        recipients,
        vec!["alice".to_string(), "bob".to_string()],
        "an admin-initiated unshare must notify both the owner and the grantee"
    );
}

async fn unshare_delete_recipients(
    db: &Database,
    ownership: &OwnershipConfig,
    scope: &ScopeConfig,
    share_by: &str,
    unshare_by: &str,
) -> Vec<String> {
    use mqdb_core::Request;

    db.create(
        "diagrams".into(),
        json!({"id": "d1", "userId": "alice", "title": "D"}),
        None,
        None,
        None,
        scope,
    )
    .await
    .unwrap();
    db.execute_with_sender(
        Request::Share {
            entity: "diagrams".into(),
            id: "d1".into(),
            grantee: "bob".into(),
            grantee_key: None,
            grantee_email: None,
            permission: "view".into(),
            cascade: false,
        },
        Some(share_by),
        None,
        ownership,
        scope,
        None,
    )
    .await;

    let mut receiver = db.event_receiver();
    db.execute_with_sender(
        Request::Unshare {
            entity: "diagrams".into(),
            id: "d1".into(),
            grantee: "bob".into(),
            grantee_key: None,
            cascade: false,
        },
        Some(unshare_by),
        None,
        ownership,
        scope,
        None,
    )
    .await;

    let mut recipients = loop {
        let Ok(Ok(event)) =
            tokio::time::timeout(tokio::time::Duration::from_millis(500), receiver.recv()).await
        else {
            panic!("unshare did not emit a shares delete event");
        };
        if event.entity == mqdb_core::types::SHARES_ENTITY {
            break event
                .recipients
                .expect("shares delete event missing recipients");
        }
    };
    recipients.sort();
    recipients
}

#[tokio::test]
async fn test_owner_notified_when_admin_unshares_self_shared_grant() {
    use std::collections::HashSet;

    let tmp = TempDir::new().unwrap();
    let db = Database::open_without_background_tasks(tmp.path())
        .await
        .unwrap();
    let ownership = OwnershipConfig::parse("diagrams=userId")
        .unwrap()
        .with_admin_users(HashSet::from(["admin".to_string()]));
    let scope = ScopeConfig::default();

    let recipients = unshare_delete_recipients(&db, &ownership, &scope, "alice", "admin").await;
    assert_eq!(
        recipients,
        vec!["alice".to_string(), "bob".to_string()],
        "owner is notified when a different actor unshares a grant the owner created"
    );
}

#[tokio::test]
async fn test_owner_not_notified_for_own_unshare() {
    let tmp = TempDir::new().unwrap();
    let db = Database::open_without_background_tasks(tmp.path())
        .await
        .unwrap();
    let ownership = OwnershipConfig::parse("diagrams=userId").unwrap();
    let scope = ScopeConfig::default();

    let recipients = unshare_delete_recipients(&db, &ownership, &scope, "alice", "alice").await;
    assert_eq!(
        recipients,
        vec!["bob".to_string()],
        "the owner is not self-notified for their own unshare"
    );
}

#[tokio::test]
async fn test_cascade_unshare_notifies_per_record_owner() {
    use mqdb_core::{Request, Response};
    use std::collections::{HashMap, HashSet};

    let tmp = TempDir::new().unwrap();
    let db = Database::open_without_background_tasks(tmp.path())
        .await
        .unwrap();
    let ownership = OwnershipConfig::parse("diagrams=userId")
        .unwrap()
        .with_admin_users(HashSet::from(["admin".to_string()]));
    let scope = ScopeConfig::default();

    db.add_relationship("diagrams".into(), "parent".into(), "diagrams".into())
        .await;

    let make = async |title: &str, owner: &str, parent: Option<&str>| match db
        .execute(Request::Create {
            entity: "diagrams".into(),
            data: match parent {
                Some(p) => json!({"userId": owner, "title": title, "parent_id": p}),
                None => json!({"userId": owner, "title": title}),
            },
        })
        .await
    {
        Response::Ok { data } => data["id"].as_str().unwrap().to_string(),
        Response::Error { code, message } => panic!("create failed {code}: {message}"),
    };
    let d2 = make("D2", "carol", None).await;
    let d1 = make("D1", "alice", Some(&d2)).await;

    db.execute_with_sender(
        Request::Share {
            entity: "diagrams".into(),
            id: d1.clone(),
            grantee: "bob".into(),
            grantee_key: None,
            grantee_email: None,
            permission: "view".into(),
            cascade: true,
        },
        Some("admin"),
        None,
        &ownership,
        &scope,
        None,
    )
    .await;

    let mut receiver = db.event_receiver();

    db.execute_with_sender(
        Request::Unshare {
            entity: "diagrams".into(),
            id: d1.clone(),
            grantee: "bob".into(),
            grantee_key: None,
            cascade: true,
        },
        Some("admin"),
        None,
        &ownership,
        &scope,
        None,
    )
    .await;

    let mut by_owner: HashMap<String, Vec<String>> = HashMap::new();
    while by_owner.len() < 2 {
        let Ok(Ok(event)) =
            tokio::time::timeout(tokio::time::Duration::from_millis(500), receiver.recv()).await
        else {
            break;
        };
        if event.entity == mqdb_core::types::SHARES_ENTITY {
            let res_id = event
                .data
                .as_ref()
                .and_then(|d| d.get("resource_id"))
                .and_then(serde_json::Value::as_str)
                .unwrap()
                .to_string();
            let mut r = event.recipients.expect("recipients");
            r.sort();
            by_owner.insert(res_id, r);
        }
    }
    assert_eq!(
        by_owner.get(&d1),
        Some(&vec!["alice".to_string(), "bob".to_string()]),
        "d1 unshare notifies its owner alice + grantee bob"
    );
    assert_eq!(
        by_owner.get(&d2),
        Some(&vec!["bob".to_string(), "carol".to_string()]),
        "d2 unshare notifies its own owner carol (not root owner) + grantee bob"
    );
}

fn gi<'a>(key: &'a str, resolved: Option<&'a str>) -> GranteeIdentity<'a> {
    GranteeIdentity {
        key,
        resolved,
        display: None,
    }
}

async fn read_as(
    db: &Database,
    ownership: &OwnershipConfig,
    sender: &str,
    id: &str,
) -> mqdb_core::Response {
    use mqdb_core::Request;
    db.execute_with_sender(
        Request::Read {
            entity: "diagrams".into(),
            id: id.to_string(),
            includes: vec![],
            projection: None,
        },
        Some(sender),
        None,
        ownership,
        &ScopeConfig::default(),
        None,
    )
    .await
}

#[tokio::test]
async fn test_pending_grant_inert_then_swept() {
    use mqdb_agent::vault_backend::DbAccess;
    use mqdb_core::Response;

    let tmp = TempDir::new().unwrap();
    let db = Database::open_without_background_tasks(tmp.path())
        .await
        .unwrap();
    let ownership = OwnershipConfig::parse("diagrams=userId").unwrap();
    let scope = ScopeConfig::default();
    db.create(
        "diagrams".into(),
        json!({"id": "d1", "userId": "owner1", "title": "D"}),
        None,
        None,
        None,
        &scope,
    )
    .await
    .unwrap();

    let resp = db
        .share_grant(
            "diagrams",
            "d1",
            gi("alice@x.com", None),
            "view",
            ShareActor {
                sender: Some("owner1"),
                ownership: &ownership,
            },
            false,
        )
        .await
        .unwrap();
    assert_eq!(
        resp["status"], "pending",
        "unregistered email is stored pending, not 404"
    );

    let grants = db
        .list_resource_shares("diagrams", "d1", Some("owner1"), &ownership)
        .await
        .unwrap();
    assert_eq!(grants.len(), 1);
    assert!(
        grants[0]
            .get("grantee")
            .is_none_or(serde_json::Value::is_null),
        "pending grant has null grantee"
    );
    assert_eq!(grants[0]["grantee_key"], "alice@x.com");

    assert!(
        matches!(
            read_as(&db, &ownership, "cid-alice", "d1").await,
            Response::Error { code: 403, .. }
        ),
        "pending grant is inert: the eventual canonical id has no access yet"
    );
    assert!(
        db.list_shared_with("diagrams", Some("cid-alice"))
            .await
            .unwrap()
            .is_empty()
    );

    let filled = DbAccess::resolve_pending_grants(&db, "alice@x.com", "cid-alice")
        .await
        .unwrap();
    assert_eq!(filled, 1);

    let swept = db
        .list_resource_shares("diagrams", "d1", Some("owner1"), &ownership)
        .await
        .unwrap();
    assert_eq!(swept.len(), 1);
    assert_eq!(swept[0]["grantee"], "cid-alice", "sweep fills the grantee");
    assert_eq!(
        swept[0]["grantee_key"], "alice@x.com",
        "the sweep's partial update preserves grantee_key"
    );
    assert_eq!(
        swept[0]["permission"], "view",
        "the sweep's partial update preserves permission"
    );

    assert!(
        matches!(
            read_as(&db, &ownership, "cid-alice", "d1").await,
            Response::Ok { .. }
        ),
        "after sweep the filled grantee has access"
    );
    assert_eq!(
        db.list_shared_with("diagrams", Some("cid-alice"))
            .await
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        DbAccess::resolve_pending_grants(&db, "alice@x.com", "cid-alice")
            .await
            .unwrap(),
        0,
        "sweep is idempotent"
    );
}

#[tokio::test]
async fn test_unshare_pending_by_email_and_legacy_dual_key() {
    let tmp = TempDir::new().unwrap();
    let db = Database::open_without_background_tasks(tmp.path())
        .await
        .unwrap();
    let ownership = OwnershipConfig::parse("diagrams=userId").unwrap();
    let scope = ScopeConfig::default();
    db.create(
        "diagrams".into(),
        json!({"id": "d1", "userId": "owner1", "title": "D"}),
        None,
        None,
        None,
        &scope,
    )
    .await
    .unwrap();

    db.share_grant(
        "diagrams",
        "d1",
        gi("alice@x.com", None),
        "view",
        ShareActor {
            sender: Some("owner1"),
            ownership: &ownership,
        },
        false,
    )
    .await
    .unwrap();
    db.share_revoke(
        "diagrams",
        "d1",
        gi("alice@x.com", None),
        ShareActor {
            sender: Some("owner1"),
            ownership: &ownership,
        },
        false,
    )
    .await
    .unwrap();
    assert!(
        db.list_resource_shares("diagrams", "d1", Some("owner1"), &ownership)
            .await
            .unwrap()
            .is_empty(),
        "unshare-by-email removes a pending grant"
    );

    db.share_grant(
        "diagrams",
        "d1",
        gi("cid-bob", Some("cid-bob")),
        "view",
        ShareActor {
            sender: Some("owner1"),
            ownership: &ownership,
        },
        false,
    )
    .await
    .unwrap();
    db.share_revoke(
        "diagrams",
        "d1",
        gi("bob@x.com", Some("cid-bob")),
        ShareActor {
            sender: Some("owner1"),
            ownership: &ownership,
        },
        false,
    )
    .await
    .unwrap();
    assert!(
        db.list_resource_shares("diagrams", "d1", Some("owner1"), &ownership)
            .await
            .unwrap()
            .is_empty(),
        "dual-key unshare removes a legacy grant keyed by canonical id"
    );
}

#[tokio::test]
async fn test_reshare_legacy_grant_no_duplicate_and_demotes() {
    use mqdb_core::{Request, Response};

    let tmp = TempDir::new().unwrap();
    let db = Database::open_without_background_tasks(tmp.path())
        .await
        .unwrap();
    let ownership = OwnershipConfig::parse("diagrams=userId").unwrap();
    let scope = ScopeConfig::default();
    db.create(
        "diagrams".into(),
        json!({"id": "d1", "userId": "owner1", "title": "D"}),
        None,
        None,
        None,
        &scope,
    )
    .await
    .unwrap();

    db.share_grant(
        "diagrams",
        "d1",
        gi("cid-bob", Some("cid-bob")),
        "edit",
        ShareActor {
            sender: Some("owner1"),
            ownership: &ownership,
        },
        false,
    )
    .await
    .unwrap();

    db.share_grant(
        "diagrams",
        "d1",
        gi("bob@x.com", Some("cid-bob")),
        "view",
        ShareActor {
            sender: Some("owner1"),
            ownership: &ownership,
        },
        false,
    )
    .await
    .unwrap();

    let grants = db
        .list_resource_shares("diagrams", "d1", Some("owner1"), &ownership)
        .await
        .unwrap();
    assert_eq!(
        grants.len(),
        1,
        "re-share dual-clears the legacy canonical-keyed row (no duplicate)"
    );
    assert_eq!(
        grants[0]["permission"], "view",
        "the demotion takes effect (no stale higher-level row wins the MAX)"
    );

    assert!(
        matches!(
            read_as(&db, &ownership, "cid-bob", "d1").await,
            Response::Ok { .. }
        ),
        "view access still works after demotion"
    );
    let update = db
        .execute_with_sender(
            Request::Update {
                entity: "diagrams".into(),
                id: "d1".into(),
                fields: json!({"title": "hijack"}),
                expected_version: None,
            },
            Some("cid-bob"),
            None,
            &ownership,
            &scope,
            None,
        )
        .await;
    assert!(
        matches!(update, Response::Error { code: 403, .. }),
        "demotion to view revokes edit: the stale edit grant no longer applies"
    );
}

#[tokio::test]
async fn test_reshare_pending_updates_in_place_and_password_mode_active() {
    use mqdb_core::Response;

    let tmp = TempDir::new().unwrap();
    let db = Database::open_without_background_tasks(tmp.path())
        .await
        .unwrap();
    let ownership = OwnershipConfig::parse("diagrams=userId").unwrap();
    let scope = ScopeConfig::default();
    db.create(
        "diagrams".into(),
        json!({"id": "d1", "userId": "owner1", "title": "D"}),
        None,
        None,
        None,
        &scope,
    )
    .await
    .unwrap();

    db.share_grant(
        "diagrams",
        "d1",
        gi("alice@x.com", None),
        "view",
        ShareActor {
            sender: Some("owner1"),
            ownership: &ownership,
        },
        false,
    )
    .await
    .unwrap();
    db.share_grant(
        "diagrams",
        "d1",
        gi("alice@x.com", None),
        "edit",
        ShareActor {
            sender: Some("owner1"),
            ownership: &ownership,
        },
        false,
    )
    .await
    .unwrap();
    let grants = db
        .list_resource_shares("diagrams", "d1", Some("owner1"), &ownership)
        .await
        .unwrap();
    assert_eq!(grants.len(), 1, "re-share updates in place");
    assert_eq!(grants[0]["permission"], "edit");
    assert!(
        grants[0]
            .get("grantee")
            .is_none_or(serde_json::Value::is_null)
    );

    db.share_grant(
        "diagrams",
        "d1",
        gi("bob", Some("bob")),
        "view",
        ShareActor {
            sender: Some("owner1"),
            ownership: &ownership,
        },
        false,
    )
    .await
    .unwrap();
    assert!(
        matches!(
            read_as(&db, &ownership, "bob", "d1").await,
            Response::Ok { .. }
        ),
        "password-mode grant (grantee == grantee_key) is immediately active"
    );
}

#[tokio::test]
async fn test_cascade_pending_sweep_fills_closure() {
    use mqdb_agent::vault_backend::DbAccess;
    use mqdb_core::Response;

    let tmp = TempDir::new().unwrap();
    let db = Database::open_without_background_tasks(tmp.path())
        .await
        .unwrap();
    let ownership = OwnershipConfig::parse("diagrams=userId").unwrap();
    let scope = ScopeConfig::default();
    db.add_relationship("diagrams".into(), "parent".into(), "diagrams".into())
        .await;
    db.create(
        "diagrams".into(),
        json!({"id": "d2", "userId": "owner1", "title": "D2"}),
        None,
        None,
        None,
        &scope,
    )
    .await
    .unwrap();
    db.create(
        "diagrams".into(),
        json!({"id": "d1", "userId": "owner1", "title": "D1", "parent_id": "d2"}),
        None,
        None,
        None,
        &scope,
    )
    .await
    .unwrap();

    db.share_grant(
        "diagrams",
        "d1",
        gi("alice@x.com", None),
        "view",
        ShareActor {
            sender: Some("owner1"),
            ownership: &ownership,
        },
        true,
    )
    .await
    .unwrap();
    for id in ["d1", "d2"] {
        assert!(
            matches!(
                read_as(&db, &ownership, "cid-alice", id).await,
                Response::Error { code: 403, .. }
            ),
            "pending cascade grant is inert across the closure"
        );
    }

    let filled = DbAccess::resolve_pending_grants(&db, "alice@x.com", "cid-alice")
        .await
        .unwrap();
    assert_eq!(
        filled, 2,
        "one sweep fills every pending grant in the closure"
    );
    for id in ["d1", "d2"] {
        assert!(
            matches!(
                read_as(&db, &ownership, "cid-alice", id).await,
                Response::Ok { .. }
            ),
            "after sweep the grantee reaches the whole closure"
        );
    }
}

#[tokio::test]
async fn test_cascade_delete_events_carry_recipients() {
    use mqdb_core::{OnDeleteAction, Request, Response};
    use std::collections::HashMap;

    let tmp = TempDir::new().unwrap();
    let db = Database::open_without_background_tasks(tmp.path())
        .await
        .unwrap();
    let ownership = OwnershipConfig::parse("diagrams=userId")
        .unwrap()
        .with_derivations("nodes=diagramId>diagrams")
        .unwrap();
    let scope = ScopeConfig::default();

    db.add_foreign_key(
        "nodes".into(),
        "diagramId".into(),
        "diagrams".into(),
        "id".into(),
        OnDeleteAction::Cascade,
    )
    .await
    .unwrap();

    let diagram_id = match db
        .execute(Request::Create {
            entity: "diagrams".into(),
            data: json!({"userId": "alice", "title": "D"}),
        })
        .await
    {
        Response::Ok { data } => data["id"].as_str().unwrap().to_string(),
        Response::Error { code, message } => panic!("create diagram failed {code}: {message}"),
    };

    let node_id = match db
        .execute(Request::Create {
            entity: "nodes".into(),
            data: json!({"diagramId": diagram_id, "label": "N"}),
        })
        .await
    {
        Response::Ok { data } => data["id"].as_str().unwrap().to_string(),
        Response::Error { code, message } => panic!("create node failed {code}: {message}"),
    };

    db.execute_with_sender(
        Request::Share {
            entity: "diagrams".into(),
            id: diagram_id.clone(),
            grantee: "bob".into(),
            grantee_key: None,
            grantee_email: None,
            permission: "view".into(),
            cascade: false,
        },
        Some("alice"),
        None,
        &ownership,
        &scope,
        None,
    )
    .await;

    let mut receiver = db.event_receiver();

    db.execute_with_sender(
        Request::Delete {
            entity: "diagrams".into(),
            id: diagram_id.clone(),
            expected_version: None,
        },
        Some("alice"),
        None,
        &ownership,
        &scope,
        None,
    )
    .await;

    let mut recipients_by_entity: HashMap<String, Vec<String>> = HashMap::new();
    while recipients_by_entity.len() < 2 {
        let Ok(Ok(event)) =
            tokio::time::timeout(tokio::time::Duration::from_millis(500), receiver.recv()).await
        else {
            break;
        };
        if event.entity == "diagrams" || event.entity == "nodes" {
            let mut recipients = event
                .recipients
                .unwrap_or_else(|| panic!("{} delete event missing recipients", event.entity));
            recipients.sort();
            recipients_by_entity.insert(event.entity, recipients);
        }
    }

    let expected = vec!["alice".to_string(), "bob".to_string()];
    assert_eq!(
        recipients_by_entity.get("diagrams"),
        Some(&expected),
        "parent delete event reaches owner and grantee"
    );
    assert_eq!(
        recipients_by_entity.get("nodes"),
        Some(&expected),
        "cascade child delete event resolves recipients via parent (id {node_id})"
    );
}

#[tokio::test]
async fn test_ownership_list_with_additional_filter() {
    use mqdb_core::{Request, Response};

    let tmp = TempDir::new().unwrap();
    let db = Database::open_without_background_tasks(tmp.path())
        .await
        .unwrap();

    let ownership = OwnershipConfig::parse("diagrams=userId").unwrap();

    db.execute(Request::Create {
        entity: "diagrams".into(),
        data: json!({"userId": "user-aaa", "title": "Draft"}),
    })
    .await;

    db.execute(Request::Create {
        entity: "diagrams".into(),
        data: json!({"userId": "user-aaa", "title": "Published"}),
    })
    .await;

    db.execute(Request::Create {
        entity: "diagrams".into(),
        data: json!({"userId": "user-bbb", "title": "Draft"}),
    })
    .await;

    let resp = db
        .execute_with_sender(
            Request::List {
                entity: "diagrams".into(),
                filters: vec![Filter::new("title".into(), FilterOp::Eq, json!("Draft"))],
                sort: vec![],
                pagination: None,
                includes: vec![],
                projection: None,
            },
            Some("user-aaa"),
            None,
            &ownership,
            &ScopeConfig::default(),
            None,
        )
        .await;

    match resp {
        Response::Ok { data } => {
            let items = data.as_array().unwrap();
            assert_eq!(items.len(), 1);
            assert_eq!(items[0]["userId"], "user-aaa");
            assert_eq!(items[0]["title"], "Draft");
        }
        Response::Error { code, message } => panic!("expected ok, got {code}: {message}"),
    }
}

#[tokio::test]
async fn create_refuses_an_id_longer_than_the_record_id_limit() {
    use mqdb_core::{Request, Response};

    let tmp = TempDir::new().unwrap();
    let db = Database::open_without_background_tasks(tmp.path())
        .await
        .unwrap();
    let limit = mqdb_core::protocol::MAX_RECORD_ID_LEN;

    for long_id in ["L".repeat(70_000), "m".repeat(limit + 1)] {
        let response = db
            .execute(Request::Create {
                entity: "items".into(),
                data: json!({"id": long_id, "v": 1}),
            })
            .await;
        match response {
            Response::Error { code, .. } => assert_eq!(code, 400, "id of {} bytes", long_id.len()),
            Response::Ok { data } => panic!("id of {} bytes was created: {data}", long_id.len()),
        }
    }

    let at_limit = "k".repeat(limit);
    let response = db
        .execute(Request::Create {
            entity: "items".into(),
            data: json!({"id": at_limit, "v": 1}),
        })
        .await;
    assert!(response.is_ok());
    let read = db
        .read("items".into(), at_limit.clone(), vec![], None)
        .await
        .unwrap();
    assert_eq!(read["id"], at_limit);
}

#[tokio::test]
async fn create_refuses_unique_and_indexed_values_too_large_to_store() {
    use mqdb_core::{Request, Response};

    let tmp = TempDir::new().unwrap();
    let db = Database::open_without_background_tasks(tmp.path())
        .await
        .unwrap();
    db.add_unique_constraint("users".into(), vec!["code".into()])
        .await
        .unwrap();
    db.add_index("items".into(), vec!["tag".into()])
        .await
        .unwrap();

    for (entity, body) in [
        ("users", json!({"id": "u1", "code": "c".repeat(70_000)})),
        ("items", json!({"id": "i1", "tag": "t".repeat(70_000)})),
    ] {
        let response = db
            .execute(Request::Create {
                entity: entity.into(),
                data: body,
            })
            .await;
        match response {
            Response::Error { code, .. } => assert_eq!(code, 400, "{entity}"),
            Response::Ok { data } => panic!("{entity} created: {data}"),
        }
    }

    for (entity, body) in [
        ("users", json!({"id": "u2", "code": "short"})),
        ("items", json!({"id": "i2", "tag": "short"})),
    ] {
        let response = db
            .execute(Request::Create {
                entity: entity.into(),
                data: body,
            })
            .await;
        assert!(response.is_ok(), "{entity}");
    }
}

#[tokio::test]
async fn restore_keeps_records_whose_ids_exceed_the_create_limit() {
    let tmp = TempDir::new().unwrap();
    let db = Database::open_without_background_tasks(tmp.path().join("db"))
        .await
        .unwrap();
    let long_id = "k".repeat(600);
    let backup_file = tmp.path().join("backup.jsonl");
    let lines = [
        json!({"_entity": "items", "_data": {"id": "a1", "v": 1}}),
        json!({"_entity": "items", "_data": {"id": long_id, "v": 2}}),
        json!({"_entity": "items", "_data": {"id": "z9", "v": 3}}),
    ];
    let content: Vec<String> = lines.iter().map(ToString::to_string).collect();
    std::fs::write(&backup_file, content.join("\n")).unwrap();

    let count = db.restore_logical(&backup_file).await.unwrap();

    assert_eq!(count, 3);
    let read = db
        .read("items".into(), long_id.clone(), vec![], None)
        .await
        .unwrap();
    assert_eq!(read["id"], long_id);
}

#[tokio::test]
async fn restore_keeps_a_record_whose_id_is_reserved_for_new_creates() {
    let tmp = TempDir::new().unwrap();
    let db = Database::open_without_background_tasks(tmp.path().join("db"))
        .await
        .unwrap();
    let backup_file = tmp.path().join("backup.jsonl");
    let lines = [
        json!({"_entity": "items", "_data": {"id": "a1", "v": 1}}),
        json!({"_entity": "items", "_data": {"id": "events", "v": 2}}),
        json!({"_entity": "items", "_data": {"id": "z9", "v": 3}}),
    ];
    let content: Vec<String> = lines.iter().map(ToString::to_string).collect();
    std::fs::write(&backup_file, content.join("\n")).unwrap();

    let count = db.restore_logical(&backup_file).await.unwrap();

    assert_eq!(count, 3);
    let read = db
        .read("items".into(), "events".into(), vec![], None)
        .await
        .unwrap();
    assert_eq!(read["v"], 2);
}
