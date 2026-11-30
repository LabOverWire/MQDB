// Copyright 2025-2026 LabOverWire. All rights reserved.
// SPDX-License-Identifier: AGPL-3.0-only

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use mqdb_core::Response;
use mqtt5::client::MqttClient;
use mqtt5::types::{PublishOptions, PublishProperties};
use serde_json::json;

use super::DevBenchResult;
use super::helpers::{BenchMetrics, chrono_timestamp};
use crate::cli_types::{ConnectionArgs, DevDbOp};

use crate::common::connect_with_timeout;

const ENTITY: &str = "dev_bench_entity";
const REPLY_TIMEOUT: Duration = Duration::from_secs(5);
const REPLY_BUFFER: usize = 16;
const MIXED_CYCLE: u64 = 5;

struct Reply {
    correlation: Option<Vec<u8>>,
    payload: Vec<u8>,
}

struct Requester {
    client: MqttClient,
    client_id: String,
    response_topic: String,
    replies: flume::Receiver<Reply>,
    next_correlation: u64,
}

impl Requester {
    async fn connect(conn: &ConnectionArgs, client_id: String) -> Result<Self, String> {
        let client = MqttClient::new(&client_id);
        connect_with_timeout(&client, &client_id, conn)
            .await
            .map_err(|e| format!("{client_id}: {e}"))?;
        let response_topic = format!("dev-bench/{client_id}/resp");
        let (tx, replies) = flume::bounded(REPLY_BUFFER);
        client
            .subscribe(&response_topic, move |msg| {
                let reply = Reply {
                    correlation: msg.properties.correlation_data.clone(),
                    payload: msg.payload.clone(),
                };
                if let Err(e) = tx.try_send(reply) {
                    tracing::debug!(error = %e, "drop a dev bench reply");
                }
            })
            .await
            .map_err(|e| format!("{client_id}: subscribe {response_topic}: {e}"))?;
        Ok(Self {
            client,
            client_id,
            response_topic,
            replies,
            next_correlation: 0,
        })
    }

    async fn request(&mut self, topic: &str, payload: &serde_json::Value) -> Result<(), String> {
        let correlation = self.next_correlation.to_be_bytes().to_vec();
        self.next_correlation = self.next_correlation.wrapping_add(1);
        let opts = PublishOptions {
            properties: PublishProperties {
                response_topic: Some(self.response_topic.clone()),
                correlation_data: Some(correlation.clone()),
                ..Default::default()
            },
            ..Default::default()
        };
        let body = serde_json::to_vec(payload).map_err(|e| format!("{topic}: encode: {e}"))?;
        self.client
            .publish_with_options(topic, body, opts)
            .await
            .map_err(|e| format!("{topic}: publish: {e}"))?;

        let deadline = tokio::time::Instant::now() + REPLY_TIMEOUT;
        loop {
            let reply = tokio::time::timeout_at(deadline, self.replies.recv_async())
                .await
                .map_err(|_| format!("{topic}: no reply within {}s", REPLY_TIMEOUT.as_secs()))?
                .map_err(|e| format!("{topic}: reply channel closed: {e}"))?;
            if reply.correlation.as_deref() == Some(correlation.as_slice()) {
                return reply_outcome(topic, &reply.payload);
            }
            tracing::debug!(topic, "skip a late reply to an earlier request");
        }
    }

    async fn disconnect(self) {
        if let Err(e) = self.client.disconnect().await {
            tracing::debug!(client = %self.client_id, error = %e, "dev bench disconnect failed");
        }
    }
}

fn reply_outcome(topic: &str, payload: &[u8]) -> Result<(), String> {
    match serde_json::from_slice::<Response>(payload) {
        Ok(Response::Ok { .. }) => Ok(()),
        Ok(Response::Error { code, message }) => Err(format!("{topic}: {code} {message}")),
        Err(e) => Err(format!(
            "{topic}: unreadable reply ({e}): {}",
            String::from_utf8_lossy(payload)
        )),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Step {
    Create(u64),
    Read(u64),
    Update(u64),
    Delete(u64),
    List,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum BenchOp {
    Insert,
    Get,
    Update,
    Delete,
    List,
    Mixed,
}

impl BenchOp {
    pub(super) fn for_dev_bench(op: DevDbOp) -> Result<Self, String> {
        match op {
            DevDbOp::Insert => Ok(Self::Insert),
            DevDbOp::Get => Ok(Self::Get),
            DevDbOp::Update => Ok(Self::Update),
            DevDbOp::Delete => Ok(Self::Delete),
            DevDbOp::List => Ok(Self::List),
            DevDbOp::Mixed => Ok(Self::Mixed),
            DevDbOp::Changefeed | DevDbOp::Unique | DevDbOp::Cascade => Err(format!(
                "dev bench db does not run --op {}; use dev profile or mqdb bench db",
                op.as_str()
            )),
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::Insert => "insert",
            Self::Get => "get",
            Self::Update => "update",
            Self::Delete => "delete",
            Self::List => "list",
            Self::Mixed => "mixed",
        }
    }
}

fn step(op: BenchOp, i: u64) -> Step {
    match op {
        BenchOp::Insert => Step::Create(i),
        BenchOp::Get => Step::Read(i),
        BenchOp::Update => Step::Update(i),
        BenchOp::Delete => Step::Delete(i),
        BenchOp::List => Step::List,
        BenchOp::Mixed => {
            let record = i / MIXED_CYCLE;
            match i % MIXED_CYCLE {
                0 => Step::Create(record),
                1 => Step::Read(record),
                2 => Step::Update(record),
                3 => Step::List,
                _ => Step::Delete(record),
            }
        }
    }
}

fn needs_existing_records(op: BenchOp) -> bool {
    matches!(op, BenchOp::Get | BenchOp::Update | BenchOp::Delete)
}

fn ops_for_client(operations: u64, concurrency: u64, client: u64) -> u64 {
    operations / concurrency + u64::from(client < operations % concurrency)
}

struct BenchClient {
    requester: Requester,
    prefix: String,
    ops: u64,
}

impl BenchClient {
    fn record_id(&self, record: u64) -> String {
        format!("{}-{record}", self.prefix)
    }

    async fn run_step(&mut self, step: Step) -> Result<(), String> {
        match step {
            Step::Create(record) => {
                let id = self.record_id(record);
                let data = json!({"id": id, "field": "value", "num": record});
                self.requester
                    .request(&format!("$DB/{ENTITY}/create"), &data)
                    .await
            }
            Step::Read(record) => {
                let topic = format!("$DB/{ENTITY}/{}", self.record_id(record));
                self.requester.request(&topic, &json!({})).await
            }
            Step::Update(record) => {
                let topic = format!("$DB/{ENTITY}/{}/update", self.record_id(record));
                let data = json!({"field": "updated", "num": record});
                self.requester.request(&topic, &data).await
            }
            Step::Delete(record) => {
                let topic = format!("$DB/{ENTITY}/{}/delete", self.record_id(record));
                self.requester.request(&topic, &json!({})).await
            }
            Step::List => {
                let topic = format!("$DB/{ENTITY}/list");
                self.requester.request(&topic, &json!({"limit": 10})).await
            }
        }
    }

    async fn seed(&mut self) -> Result<(), String> {
        for record in 0..self.ops {
            self.run_step(Step::Create(record)).await?;
        }
        Ok(())
    }

    async fn run(mut self, op: BenchOp, metrics: Arc<BenchMetrics>) {
        for i in 0..self.ops {
            let started = Instant::now();
            match self.run_step(step(op, i)).await {
                Ok(()) => {
                    metrics.messages_sent.fetch_add(1, Ordering::Relaxed);
                    metrics.record_latency(elapsed_ns(started));
                }
                Err(e) => {
                    tracing::debug!(error = %e, "dev bench operation failed");
                    metrics.record_error(e);
                }
            }
        }
        self.requester.disconnect().await;
    }
}

fn elapsed_ns(started: Instant) -> u64 {
    u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX)
}

async fn prepare_client(
    conn: ConnectionArgs,
    run: String,
    client: u64,
    ops: u64,
    op: BenchOp,
) -> Result<BenchClient, String> {
    let client_id = format!("dev-bench-db-{run}-{client}");
    let requester = Requester::connect(&conn, client_id).await?;
    let mut bench_client = BenchClient {
        requester,
        prefix: format!("{run}-{client}"),
        ops,
    };
    if needs_existing_records(op)
        && let Err(e) = bench_client.seed().await
    {
        bench_client.requester.disconnect().await;
        return Err(format!("seeding records for {}: {e}", op.as_str()));
    }
    Ok(bench_client)
}

async fn prepare_clients(
    conn: &ConnectionArgs,
    operations: u64,
    concurrency: u64,
    op: BenchOp,
) -> Result<Vec<BenchClient>, Box<dyn std::error::Error>> {
    let run = uuid::Uuid::new_v4().simple().to_string();
    let handles: Vec<_> = (0..concurrency)
        .map(|client| {
            let ops = ops_for_client(operations, concurrency, client);
            tokio::spawn(prepare_client(conn.clone(), run.clone(), client, ops, op))
        })
        .collect();
    let mut clients = Vec::with_capacity(handles.len());
    let mut first_error = None;
    for handle in handles {
        match handle.await {
            Ok(Ok(client)) => clients.push(client),
            Ok(Err(e)) => {
                first_error.get_or_insert(e);
            }
            Err(e) => {
                first_error.get_or_insert(format!("bench client setup failed: {e}"));
            }
        }
    }
    match first_error {
        None => Ok(clients),
        Some(e) => {
            for client in clients {
                client.requester.disconnect().await;
            }
            Err(e.into())
        }
    }
}

pub(super) async fn run_db_benchmark(
    conn: &ConnectionArgs,
    operations: u64,
    concurrency: u64,
    op: BenchOp,
) -> Result<DevBenchResult, Box<dyn std::error::Error>> {
    let op_name = op.as_str();
    println!("\nRunning DB benchmark: {operations} ops, {concurrency} concurrency, op={op_name}");

    if needs_existing_records(op) {
        println!("Creating {operations} records for {op_name} before the timed run...");
    }
    let clients = prepare_clients(conn, operations, concurrency, op).await?;

    let metrics = Arc::new(BenchMetrics::default());
    let start_time = Instant::now();
    let handles: Vec<_> = clients
        .into_iter()
        .map(|client| tokio::spawn(client.run(op, Arc::clone(&metrics))))
        .collect();
    for handle in handles {
        handle
            .await
            .map_err(|e| format!("bench client failed: {e}"))?;
    }
    let elapsed = start_time.elapsed();

    let completed = metrics.messages_sent.load(Ordering::Relaxed);
    let errors = metrics.errors.load(Ordering::Relaxed);
    let first_error = metrics.first_error();
    if completed == 0 {
        return Err(format!(
            "no {op_name} operation succeeded ({errors} errors); first error: {}",
            first_error.as_deref().unwrap_or("none")
        )
        .into());
    }

    Ok(DevBenchResult {
        scenario: "db".to_string(),
        timestamp: chrono_timestamp(),
        throughput: super::runners::per_second(completed, elapsed),
        latency_p50_us: metrics.calculate_percentile(50) / 1000,
        latency_p95_us: metrics.calculate_percentile(95) / 1000,
        latency_p99_us: metrics.calculate_percentile(99) / 1000,
        completed,
        errors,
        first_error,
        config: json!({
            "operations": operations,
            "concurrency": concurrency,
            "op": op_name
        }),
    })
}

#[cfg(test)]
mod tests {
    use super::{BenchOp, Step, ops_for_client, reply_outcome, step};

    #[test]
    fn error_replies_are_failures() {
        assert!(reply_outcome("t", br#"{"status":"ok","data":{"id":"a"}}"#).is_ok());
        let error = reply_outcome(
            "t",
            br#"{"status":"error","code":404,"message":"not found"}"#,
        );
        assert_eq!(error, Err("t: 404 not found".to_string()));
        assert!(reply_outcome("t", b"not json").is_err());
    }

    #[test]
    fn mixed_cycles_through_every_operation_on_one_record() {
        let steps: Vec<Step> = (0..10).map(|i| step(BenchOp::Mixed, i)).collect();
        assert_eq!(
            steps,
            [
                Step::Create(0),
                Step::Read(0),
                Step::Update(0),
                Step::List,
                Step::Delete(0),
                Step::Create(1),
                Step::Read(1),
                Step::Update(1),
                Step::List,
                Step::Delete(1),
            ]
        );
    }

    #[test]
    fn every_operation_is_assigned_to_a_client() {
        let shares: Vec<u64> = (0..4).map(|client| ops_for_client(10, 4, client)).collect();
        assert_eq!(shares, [3, 3, 2, 2]);
        assert_eq!(ops_for_client(3, 4, 3), 0);
    }
}
