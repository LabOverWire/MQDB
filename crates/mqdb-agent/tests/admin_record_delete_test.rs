// Copyright 2025-2026 LabOverWire. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

mod running_agent;

use mqdb_agent::{Database, MqdbAgent};
use mqdb_core::config::DatabaseConfig;
use mqdb_core::types::{Filter, FilterOp};
use mqtt5::QoS;
use mqtt5::client::MqttClient;
use mqtt5::types::{ConnectOptions, PublishOptions, PublishProperties};
use running_agent::RunningAgent;
use serde_json::{Value, json};
use std::collections::HashSet;
use std::time::Duration;
use tempfile::TempDir;

const REPLY_TIMEOUT: Duration = Duration::from_secs(3);
const REFUSAL_WAIT: Duration = Duration::from_millis(500);
const DELETE_TOPIC: &str = "$DB/_admin/record/notes/delete";
const ADMIN: &str = "root";

const UNADDRESSABLE_IDS: [&str; 6] = ["", "a/b", "a+b", "a#b", "a\0b", "events"];

async fn start_agent() -> (RunningAgent, Database, TempDir) {
    let tmp = TempDir::new().unwrap();
    let config = DatabaseConfig::new(tmp.path().join("agent")).without_background_tasks();
    let db = Database::open_with_config(config).await.unwrap();
    let agent = MqdbAgent::new(db.clone())
        .with_anonymous(true)
        .with_admin_users(HashSet::from([ADMIN.to_string()]));
    let backups = TempDir::new().unwrap();
    (RunningAgent::start(agent, tmp).await, db, backups)
}

async fn connect_as(port: u16, user: &str) -> MqttClient {
    let client_id = format!("record-delete-{user}");
    let client = MqttClient::new(&client_id);
    let options = ConnectOptions::new(&client_id).with_credentials(user, "");
    Box::pin(client.connect_with_options(&format!("mqtt://127.0.0.1:{port}"), options))
        .await
        .unwrap();
    client
}

async fn send(client: &MqttClient, topic: &str, payload: Vec<u8>, wait: Duration) -> Option<Value> {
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
    if client
        .publish_with_options(topic, payload, options)
        .await
        .is_err()
    {
        return None;
    }
    let reply = tokio::time::timeout(wait, rx.recv_async())
        .await
        .ok()?
        .ok()?;
    Some(serde_json::from_slice(&reply).unwrap())
}

async fn request(client: &MqttClient, topic: &str, payload: Vec<u8>) -> Value {
    send(client, topic, payload, REPLY_TIMEOUT)
        .await
        .unwrap_or_else(|| panic!("no reply to {topic}"))
}

async fn delete_by_id(client: &MqttClient, id: &str) -> Value {
    request(
        client,
        DELETE_TOPIC,
        serde_json::to_vec(&json!({ "id": id })).unwrap(),
    )
    .await
}

async fn restore(db: &Database, backups: &TempDir, records: &[Value]) {
    let backup = backups.path().join("notes.jsonl");
    let lines: Vec<String> = records
        .iter()
        .map(|data| json!({ "_entity": "notes", "_data": data }).to_string())
        .collect();
    std::fs::write(&backup, lines.join("\n")).unwrap();
    assert_eq!(db.restore_logical(&backup).await.unwrap(), records.len());
}

async fn ids(db: &Database, filters: Vec<Filter>) -> Vec<String> {
    let rows = db
        .list("notes".into(), filters, vec![], None, vec![], None)
        .await
        .unwrap();
    let mut ids: Vec<String> = rows
        .iter()
        .filter_map(|row| row["id"].as_str().map(String::from))
        .collect();
    ids.sort();
    ids
}

async fn stored(db: &Database, id: &str) -> bool {
    db.read("notes".to_string(), id.to_string(), vec![], None)
        .await
        .is_ok()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn admin_record_delete_removes_records_no_topic_can_address_for_admins_only() {
    let (agent, db, backups) = start_agent().await;
    db.add_index("notes".into(), vec!["tag".into()])
        .await
        .unwrap();
    db.add_unique_constraint("notes".into(), vec!["code".into()])
        .await
        .unwrap();
    let mut records: Vec<Value> = UNADDRESSABLE_IDS
        .iter()
        .enumerate()
        .map(|(position, id)| json!({ "id": id, "tag": "x", "code": format!("c{position}") }))
        .collect();
    records.push(json!({ "id": "ok1", "tag": "x", "code": "keep" }));
    restore(&db, &backups, &records).await;
    let outsider = connect_as(agent.port, "bob").await;
    let refused = send(
        &outsider,
        DELETE_TOPIC,
        serde_json::to_vec(&json!({ "id": "a/b" })).unwrap(),
        REFUSAL_WAIT,
    )
    .await;
    assert_eq!(refused, None, "a non-admin got an answer");
    assert!(stored(&db, "a/b").await, "a non-admin deleted the record");
    outsider.disconnect().await.unwrap();

    let client = connect_as(agent.port, ADMIN).await;

    for id in UNADDRESSABLE_IDS {
        let deleted = delete_by_id(&client, id).await;
        assert_eq!(
            deleted,
            json!({ "status": "ok", "data": { "deleted": true, "id": id } }),
            "{id:?}"
        );
        assert!(!stored(&db, id).await, "{id:?} is still stored");
    }

    assert_eq!(ids(&db, vec![]).await, ["ok1"]);
    let tagged = vec![Filter::new("tag".into(), FilterOp::Eq, json!("x"))];
    assert_eq!(ids(&db, tagged).await, ["ok1"]);

    let reused = request(
        &client,
        "$DB/notes/create",
        serde_json::to_vec(&json!({ "id": "fresh", "code": "c1" })).unwrap(),
    )
    .await;
    assert_eq!(
        reused["status"], "ok",
        "unique value not released: {reused}"
    );

    let missing = delete_by_id(&client, "a/b").await;
    assert_eq!(missing["status"], "error", "{missing}");
    assert_eq!(missing["code"], 404, "{missing}");

    client.disconnect().await.unwrap();
    drop(db);
    agent.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn admin_record_delete_refuses_a_payload_without_a_string_id() {
    let (agent, db, backups) = start_agent().await;
    restore(&db, &backups, &[json!({ "id": "a/b", "v": 1 })]).await;
    let client = connect_as(agent.port, ADMIN).await;

    for payload in [
        b"".to_vec(),
        b"{".to_vec(),
        b"{}".to_vec(),
        b"[]".to_vec(),
        b"\"a/b\"".to_vec(),
        b"{\"id\":null}".to_vec(),
        b"{\"id\":5}".to_vec(),
        b"{\"id\":[\"a/b\"]}".to_vec(),
    ] {
        let label = String::from_utf8_lossy(&payload).into_owned();
        let refused = request(&client, DELETE_TOPIC, payload).await;
        assert_eq!(refused["status"], "error", "{label}: {refused}");
        assert_eq!(refused["code"], 400, "{label}: {refused}");
    }
    assert!(stored(&db, "a/b").await);

    client.disconnect().await.unwrap();
    drop(db);
    agent.stop().await;
}

const EVENT_WAIT: Duration = Duration::from_secs(5);

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn change_events_are_published_only_for_ids_that_are_valid_topic_levels() {
    let (agent, db, backups) = start_agent().await;
    let mut records: Vec<Value> = UNADDRESSABLE_IDS
        .iter()
        .map(|id| json!({ "id": id, "v": 1 }))
        .collect();
    records.push(json!({ "id": "after", "v": 1 }));
    restore(&db, &backups, &records).await;
    let client = connect_as(agent.port, ADMIN).await;
    let (tx, rx) = flume::unbounded::<(String, Value)>();
    client
        .subscribe("$DB/notes/events/#", move |msg| {
            let event: Value = serde_json::from_slice(&msg.payload).unwrap_or(Value::Null);
            if let Err(e) = tx.send((msg.topic.clone(), event)) {
                tracing::warn!(error = %e, "test subscriber could not queue an event");
            }
        })
        .await
        .unwrap();

    for id in UNADDRESSABLE_IDS.into_iter().chain(["after"]) {
        let deleted = delete_by_id(&client, id).await;
        assert_eq!(deleted["status"], "ok", "{id:?}: {deleted}");
    }

    let mut deleted_ids = Vec::new();
    while !deleted_ids.iter().any(|id| id == "after") {
        let (topic, event) = tokio::time::timeout(EVENT_WAIT, rx.recv_async())
            .await
            .unwrap_or_else(|_| panic!("events stopped after {deleted_ids:?}"))
            .unwrap();
        assert!(
            !topic.contains(['+', '#', '\0']),
            "event published on {topic:?}"
        );
        if event["operation"] == "Delete" {
            deleted_ids.push(event["id"].as_str().unwrap_or_default().to_string());
        }
    }
    assert_eq!(deleted_ids, ["", "a/b", "events", "after"]);

    client.disconnect().await.unwrap();
    drop(db);
    agent.stop().await;
}
