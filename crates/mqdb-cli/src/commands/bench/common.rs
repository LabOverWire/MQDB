// Copyright 2025-2026 LabOverWire. All rights reserved.
// SPDX-License-Identifier: AGPL-3.0-only

use std::time::Duration;

use mqtt5::client::MqttClient;
use mqtt5::types::{PublishOptions, PublishProperties};
use serde_json::{Value, json};

use crate::cli_types::{ConnectionArgs, OutputFormat};
use crate::common::connect_with_timeout;

pub(crate) struct BenchDbArgs {
    pub(crate) operations: u64,
    pub(crate) entity: String,
    pub(crate) op: String,
    pub(crate) concurrency: usize,
    pub(crate) fields: usize,
    pub(crate) field_size: usize,
    pub(crate) warmup: u64,
    pub(crate) cleanup: bool,
    pub(crate) seed: u64,
    pub(crate) no_latency: bool,
    pub(crate) async_mode: bool,
    pub(crate) qos: u8,
    pub(crate) duration: Option<u64>,
    pub(crate) conn: ConnectionArgs,
    pub(crate) format: OutputFormat,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum DbOp {
    Insert,
    Get,
    Update,
    Delete,
    List,
    Mixed,
}

impl DbOp {
    pub(super) fn from_str(s: &str) -> Option<Self> {
        match s.to_lowercase().as_str() {
            "insert" => Some(Self::Insert),
            "get" => Some(Self::Get),
            "update" => Some(Self::Update),
            "delete" => Some(Self::Delete),
            "list" => Some(Self::List),
            "mixed" => Some(Self::Mixed),
            _ => None,
        }
    }

    pub(super) fn as_str(self) -> &'static str {
        match self {
            Self::Insert => "insert",
            Self::Get => "get",
            Self::Update => "update",
            Self::Delete => "delete",
            Self::List => "list",
            Self::Mixed => "mixed",
        }
    }

    pub(super) fn needs_existing_records(self) -> bool {
        matches!(self, Self::Get | Self::Update | Self::Delete)
    }
}

pub(crate) fn generate_record(fields: usize, field_size: usize, id: u64) -> Value {
    let mut record = serde_json::Map::new();
    let value_template: String = (0..field_size).map(|_| 'x').collect();
    for i in 0..fields {
        record.insert(
            format!("field_{i}"),
            json!(format!("{value_template}_{id}")),
        );
    }
    Value::Object(record)
}

async fn broker_reports_ready(client: &MqttClient) -> bool {
    let response_topic = format!("bench-ready/{}", uuid::Uuid::new_v4());
    let (payload_tx, payload_rx) = flume::bounded::<Vec<u8>>(1);

    if let Err(e) = client
        .subscribe(&response_topic, move |msg| {
            if let Err(e) = payload_tx.try_send(msg.payload.clone()) {
                tracing::debug!(error = %e, "drop an extra health reply");
            }
        })
        .await
    {
        tracing::debug!(error = %e, "subscribe for the health reply");
        return false;
    }

    let opts = PublishOptions {
        properties: PublishProperties {
            response_topic: Some(response_topic),
            ..Default::default()
        },
        ..Default::default()
    };
    if let Err(e) = client
        .publish_with_options("$DB/_health", b"{}".to_vec(), opts)
        .await
    {
        tracing::debug!(error = %e, "publish the health request");
        return false;
    }

    tokio::time::timeout(Duration::from_secs(2), payload_rx.recv_async())
        .await
        .ok()
        .and_then(Result::ok)
        .and_then(|payload| serde_json::from_slice::<Value>(&payload).ok())
        .and_then(|json| json.get("data")?.get("ready")?.as_bool())
        .unwrap_or(false)
}

pub(crate) async fn wait_for_broker_ready(
    conn: &ConnectionArgs,
    timeout_secs: u64,
) -> Result<(), Box<dyn std::error::Error>> {
    use std::time::Instant;

    let start = Instant::now();
    let timeout = Duration::from_secs(timeout_secs);

    print!("Waiting for broker...");
    std::io::Write::flush(&mut std::io::stdout())?;

    loop {
        if start.elapsed() > timeout {
            println!(" timeout!");
            return Err(format!("Broker not ready after {timeout_secs}s").into());
        }

        let client_id = format!("bench-ready-{}", uuid::Uuid::new_v4());
        let client = MqttClient::new(&client_id);
        if connect_with_timeout(&client, &client_id, conn)
            .await
            .is_ok()
        {
            let ready = broker_reports_ready(&client).await;
            if let Err(e) = client.disconnect().await {
                tracing::debug!(error = %e, "disconnect the readiness probe");
            }
            if ready {
                println!(" ready!");
                return Ok(());
            }
        }

        print!(".");
        std::io::Write::flush(&mut std::io::stdout())?;
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}
