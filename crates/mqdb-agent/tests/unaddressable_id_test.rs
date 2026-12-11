// Copyright 2025-2026 LabOverWire. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

mod running_agent;

use mqdb_agent::{Database, MqdbAgent};
use mqdb_core::config::DatabaseConfig;
use mqtt5::QoS;
use mqtt5::client::MqttClient;
use mqtt5::types::{PublishOptions, PublishProperties};
use running_agent::RunningAgent;
use serde_json::{Value, json};
use std::time::Duration;
use tempfile::TempDir;

const REPLY_TIMEOUT: Duration = Duration::from_secs(3);

const UNADDRESSABLE_IDS: [(&str, &str); 7] = [
    ("", "empty"),
    ("a/b", "'/'"),
    ("a+b", "'+'"),
    ("a#b", "'#'"),
    ("create", "reserved"),
    ("list", "reserved"),
    ("shared", "reserved"),
];

async fn start_agent() -> (RunningAgent, Database) {
    let tmp = TempDir::new().unwrap();
    let config = DatabaseConfig::new(tmp.path().join("agent")).without_background_tasks();
    let db = Database::open_with_config(config).await.unwrap();
    let agent = MqdbAgent::new(db.clone()).with_anonymous(true);
    (RunningAgent::start(agent, tmp).await, db)
}

async fn connect(port: u16, name: &str) -> MqttClient {
    let client = MqttClient::new(name);
    client
        .connect(&format!("mqtt://127.0.0.1:{port}"))
        .await
        .unwrap();
    client
}

async fn request(client: &MqttClient, topic: &str, payload: &Value) -> Value {
    let response_topic = format!("resp/{}", uuid::Uuid::new_v4());
    let (tx, rx) = flume::bounded::<Vec<u8>>(1);
    client
        .subscribe(&response_topic, move |msg| {
            if let Err(e) = tx.try_send(msg.payload.clone()) {
                tracing::warn!(error = %e, "test subscriber could not queue a message");
            }
        })
        .await
        .unwrap();
    let options = PublishOptions {
        qos: QoS::AtLeastOnce,
        properties: PublishProperties {
            response_topic: Some(response_topic),
            ..Default::default()
        },
        ..Default::default()
    };
    client
        .publish_with_options(topic, serde_json::to_vec(payload).unwrap(), options)
        .await
        .unwrap();
    let reply = tokio::time::timeout(REPLY_TIMEOUT, rx.recv_async())
        .await
        .unwrap_or_else(|_| panic!("no reply to {topic}"))
        .unwrap();
    serde_json::from_slice(&reply).unwrap()
}

fn listed_ids(listed: &Value) -> Vec<&str> {
    listed["data"]
        .as_array()
        .unwrap_or_else(|| panic!("list did not answer with records: {listed}"))
        .iter()
        .filter_map(|record| record["id"].as_str())
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn create_refuses_ids_no_topic_can_address() {
    let (agent, db) = start_agent().await;
    let client = connect(agent.port, "unaddressable-create").await;

    for (id, reason) in UNADDRESSABLE_IDS {
        let refused = request(&client, "$DB/notes/create", &json!({"id": id, "v": 1})).await;
        assert_eq!(refused["status"], "error", "{id:?}: {refused}");
        assert_eq!(refused["code"], 400, "{id:?}: {refused}");
        assert!(
            refused["message"]
                .as_str()
                .unwrap_or_default()
                .contains(reason),
            "{id:?}: {refused}"
        );
        let stored = db
            .read("notes".to_string(), id.to_string(), vec![], None)
            .await;
        assert!(stored.is_err(), "{id:?} was stored: {stored:?}");
    }

    let listed = request(&client, "$DB/notes/list", &json!({})).await;
    assert_eq!(listed["status"], "ok", "{listed}");
    assert_eq!(listed["data"], json!([]), "{listed}");

    for id in ["update", "delete", "shares", "Create", "a.b"] {
        let created = request(&client, "$DB/notes/create", &json!({"id": id})).await;
        assert_eq!(created["status"], "ok", "{id:?}: {created}");
    }

    client.disconnect().await.unwrap();
    drop(db);
    agent.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn list_returns_every_record_when_one_id_holds_a_slash() {
    let (agent, db) = start_agent().await;
    let client = connect(agent.port, "slash-list").await;
    let backups = TempDir::new().unwrap();

    let created = request(&client, "$DB/notes/create", &json!({"id": "ok1", "v": 1})).await;
    assert_eq!(created["status"], "ok", "{created}");

    let backup = backups.path().join("notes.jsonl");
    let line = json!({"_entity": "notes", "_data": {"id": "a/b", "v": 2}}).to_string();
    std::fs::write(&backup, line).unwrap();
    assert_eq!(db.restore_logical(&backup).await.unwrap(), 1);

    let listed = request(&client, "$DB/notes/list", &json!({})).await;
    assert_eq!(listed["status"], "ok", "{listed}");
    let mut ids = listed_ids(&listed);
    ids.sort_unstable();
    assert_eq!(ids, ["a/b", "ok1"], "{listed}");

    let read = request(&client, "$DB/notes/ok1", &json!({})).await;
    assert_eq!(read["data"]["v"], 1, "{read}");

    client.disconnect().await.unwrap();
    drop(db);
    agent.stop().await;
}

#[tokio::test]
async fn library_create_refuses_an_entity_name_with_a_slash() {
    let tmp = tempfile::TempDir::new().expect("temp dir");
    let db = mqdb_agent::Database::open_without_background_tasks(tmp.path())
        .await
        .expect("open database");
    let scope = mqdb_core::types::ScopeConfig::default();

    let refused = db
        .create(
            "a/b".to_string(),
            serde_json::json!({"id": "c", "v": 1}),
            None,
            None,
            None,
            &scope,
        )
        .await;
    assert!(
        matches!(&refused, Err(mqdb_core::error::Error::Validation(message)) if message.contains("'/'")),
        "{refused:?}"
    );

    db.create(
        "a".to_string(),
        serde_json::json!({"id": "x", "v": 1}),
        None,
        None,
        None,
        &scope,
    )
    .await
    .expect("plain create");
}

#[tokio::test]
async fn restore_refuses_an_entity_name_with_a_slash() {
    let tmp = TempDir::new().unwrap();
    let db = Database::open_without_background_tasks(tmp.path().join("db"))
        .await
        .unwrap();
    let scope = mqdb_core::types::ScopeConfig::default();
    db.create(
        "a".to_string(),
        json!({"id": "x", "v": 1}),
        None,
        None,
        None,
        &scope,
    )
    .await
    .unwrap();

    let backup = tmp.path().join("slash-entity.jsonl");
    let line = json!({"_entity": "a/b", "_data": {"id": "c", "v": 2}}).to_string();
    std::fs::write(&backup, line).unwrap();

    let refused = db.restore_logical(&backup).await;
    assert!(
        matches!(&refused, Err(mqdb_core::error::Error::Validation(message)) if message.contains("'/'")),
        "{refused:?}"
    );

    let listed = db
        .list("a".to_string(), vec![], vec![], None, vec![], None)
        .await
        .unwrap();
    let ids: Vec<&str> = listed
        .iter()
        .filter_map(|record| record["id"].as_str())
        .collect();
    assert_eq!(ids, ["x"], "{listed:?}");
}
