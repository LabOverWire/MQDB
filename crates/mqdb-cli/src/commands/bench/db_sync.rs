// Copyright 2025-2026 LabOverWire. All rights reserved.
// SPDX-License-Identifier: AGPL-3.0-only

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use mqdb_core::Response;
use mqtt5::client::MqttClient;
use mqtt5::types::{Message, PublishOptions, PublishProperties};
use serde_json::{Value, json};

use super::common::{BenchDbArgs, DbOp, generate_record, wait_for_broker_ready};
use super::db_async::cmd_bench_db_async;
use crate::cli_types::{ConnectionArgs, OutputFormat};
use crate::common::connect_with_timeout;

const REPLY_TIMEOUT: Duration = Duration::from_secs(5);
const MIXED_CYCLE: u64 = 5;
const SEED_PROGRESS_EVERY: u64 = 1000;

type PendingMap = Arc<Mutex<HashMap<u64, flume::Sender<Vec<u8>>>>>;

struct ResponseRouter {
    pending: PendingMap,
    counter: AtomicU64,
    response_topic: String,
}

impl ResponseRouter {
    fn new(client_id: &str) -> Self {
        Self {
            pending: Arc::new(Mutex::new(HashMap::new())),
            counter: AtomicU64::new(0),
            response_topic: format!("{client_id}/resp"),
        }
    }

    fn register(&self) -> Result<(u64, flume::Receiver<Vec<u8>>), String> {
        let corr_id = self.counter.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = flume::bounded(1);
        self.pending
            .lock()
            .map_err(|e| format!("pending replies: {e}"))?
            .insert(corr_id, tx);
        Ok((corr_id, rx))
    }

    fn remove(&self, corr_id: u64) {
        if let Ok(mut map) = self.pending.lock() {
            map.remove(&corr_id);
        }
    }

    fn make_callback(&self) -> impl Fn(Message) + Send + Sync + 'static {
        let pending = Arc::clone(&self.pending);
        move |msg: Message| {
            let Some(corr_id) = correlation_id(msg.properties.correlation_data.as_deref()) else {
                tracing::debug!(topic = %msg.topic, "skip a reply without a bench correlation id");
                return;
            };
            let Some(tx) = pending.lock().ok().and_then(|mut map| map.remove(&corr_id)) else {
                tracing::debug!(corr_id, "skip a late reply");
                return;
            };
            if let Err(e) = tx.send(msg.payload.clone()) {
                tracing::debug!(corr_id, error = %e, "drop a reply nobody waits for");
            }
        }
    }

    fn publish_opts(&self, corr_id: u64) -> PublishOptions {
        PublishOptions {
            properties: PublishProperties {
                response_topic: Some(self.response_topic.clone()),
                correlation_data: Some(corr_id.to_be_bytes().to_vec()),
                ..Default::default()
            },
            ..Default::default()
        }
    }
}

fn correlation_id(bytes: Option<&[u8]>) -> Option<u64> {
    let bytes: [u8; 8] = bytes?.try_into().ok()?;
    Some(u64::from_be_bytes(bytes))
}

fn reply_data(topic: &str, payload: &[u8]) -> Result<Value, String> {
    match serde_json::from_slice::<Response>(payload) {
        Ok(Response::Ok { data }) => Ok(data),
        Ok(Response::Error { code, message }) => Err(format!("{topic}: {code} {message}")),
        Err(e) => Err(format!(
            "{topic}: unreadable reply ({e}): {}",
            String::from_utf8_lossy(payload)
        )),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Step {
    Insert,
    Get,
    Update,
    Delete,
    List,
}

impl Step {
    const ALL: [Self; 5] = [
        Self::Insert,
        Self::Get,
        Self::Update,
        Self::Delete,
        Self::List,
    ];

    fn as_str(self) -> &'static str {
        match self {
            Self::Insert => "insert",
            Self::Get => "get",
            Self::Update => "update",
            Self::Delete => "delete",
            Self::List => "list",
        }
    }
}

fn step(op: DbOp, i: u64) -> Step {
    match op {
        DbOp::Insert => Step::Insert,
        DbOp::Get => Step::Get,
        DbOp::Update => Step::Update,
        DbOp::Delete => Step::Delete,
        DbOp::List => Step::List,
        DbOp::Mixed => match i % MIXED_CYCLE {
            1 => Step::Get,
            2 => Step::Update,
            3 => Step::List,
            4 => Step::Delete,
            _ => Step::Insert,
        },
    }
}

fn pick(ids: &[String], i: u64) -> Option<String> {
    let len = u64::try_from(ids.len()).ok()?;
    let index = usize::try_from(i.checked_rem(len)?).ok()?;
    ids.get(index).cloned()
}

fn ops_for_client(operations: u64, clients: u64, client: u64) -> u64 {
    operations / clients + u64::from(client < operations % clients)
}

fn elapsed_ns(started: Instant) -> u64 {
    u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX)
}

fn per_second(count: u64, elapsed: Duration) -> f64 {
    let high = u32::try_from(count >> 32).unwrap_or(u32::MAX);
    let low = u32::try_from(count & u64::from(u32::MAX)).unwrap_or(u32::MAX);
    (f64::from(high) * 4_294_967_296.0 + f64::from(low)) / elapsed.as_secs_f64()
}

#[derive(Default)]
struct Metrics {
    inserts: AtomicU64,
    gets: AtomicU64,
    updates: AtomicU64,
    deletes: AtomicU64,
    lists: AtomicU64,
    errors: AtomicU64,
    latencies_ns: Mutex<Vec<u64>>,
    first_error: Mutex<Option<String>>,
}

impl Metrics {
    fn completed(&self, step: Step) -> &AtomicU64 {
        match step {
            Step::Insert => &self.inserts,
            Step::Get => &self.gets,
            Step::Update => &self.updates,
            Step::Delete => &self.deletes,
            Step::List => &self.lists,
        }
    }

    fn record_success(&self, step: Step, latency_ns: Option<u64>) {
        self.completed(step).fetch_add(1, Ordering::Relaxed);
        if let Some(ns) = latency_ns
            && let Ok(mut latencies) = self.latencies_ns.lock()
        {
            latencies.push(ns);
        }
    }

    fn record_errors(&self, count: u64, error: String) {
        self.errors.fetch_add(count, Ordering::Relaxed);
        if let Ok(mut first) = self.first_error.lock() {
            first.get_or_insert(error);
        }
    }

    fn first_error(&self) -> Option<String> {
        self.first_error.lock().ok().and_then(|first| first.clone())
    }

    fn errors(&self) -> u64 {
        self.errors.load(Ordering::Relaxed)
    }

    fn count(&self, step: Step) -> u64 {
        self.completed(step).load(Ordering::Relaxed)
    }

    fn total(&self) -> u64 {
        Step::ALL.into_iter().map(|step| self.count(step)).sum()
    }

    fn percentile_us(&self, percent: usize) -> u64 {
        self.latencies_ns.lock().map_or(0, |mut latencies| {
            latencies.sort_unstable();
            let idx = latencies.len() * percent / 100;
            latencies
                .get(idx.min(latencies.len().saturating_sub(1)))
                .copied()
                .unwrap_or(0)
                / 1000
        })
    }
}

#[derive(Clone)]
struct Workload {
    conn: ConnectionArgs,
    entity: String,
    fields: usize,
    field_size: usize,
    ids: Arc<Mutex<Vec<String>>>,
    next_record: Arc<AtomicU64>,
}

impl Workload {
    fn with_ids<T>(&self, f: impl FnOnce(&mut Vec<String>) -> T) -> Result<T, String> {
        self.ids
            .lock()
            .map(|mut ids| f(&mut ids))
            .map_err(|e| format!("stored record ids: {e}"))
    }

    fn stored(&self) -> usize {
        self.with_ids(|ids| ids.len()).unwrap_or(0)
    }

    fn next_record(&self) -> Value {
        let id = self.next_record.fetch_add(1, Ordering::Relaxed);
        generate_record(self.fields, self.field_size, id)
    }

    fn target(&self, step: Step, i: u64) -> Result<String, String> {
        let id = match step {
            Step::Delete => self.with_ids(Vec::pop)?,
            _ => self.with_ids(|ids| pick(ids, i))?,
        };
        id.ok_or_else(|| format!("no stored record to {}", step.as_str()))
    }
}

struct SyncClient {
    client: MqttClient,
    client_id: String,
    router: ResponseRouter,
    workload: Workload,
}

impl SyncClient {
    async fn connect(workload: Workload, client_id: String) -> Result<Self, String> {
        let client = MqttClient::new(client_id.clone());
        connect_with_timeout(&client, &client_id, &workload.conn)
            .await
            .map_err(|e| format!("{client_id}: connect: {e}"))?;
        let router = ResponseRouter::new(&client_id);
        if let Err(e) = client
            .subscribe(&router.response_topic, router.make_callback())
            .await
        {
            if let Err(disconnect) = client.disconnect().await {
                tracing::debug!(client = %client_id, error = %disconnect, "bench disconnect failed");
            }
            return Err(format!(
                "{client_id}: subscribe {}: {e}",
                router.response_topic
            ));
        }
        Ok(Self {
            client,
            client_id,
            router,
            workload,
        })
    }

    async fn request(&self, topic: &str, payload: &Value) -> Result<Value, String> {
        let body = serde_json::to_vec(payload).map_err(|e| format!("{topic}: encode: {e}"))?;
        let (corr_id, rx) = self.router.register()?;
        if let Err(e) = self
            .client
            .publish_with_options(topic, body, self.router.publish_opts(corr_id))
            .await
        {
            self.router.remove(corr_id);
            return Err(format!("{topic}: publish: {e}"));
        }
        let reply = tokio::time::timeout(REPLY_TIMEOUT, rx.recv_async()).await;
        self.router.remove(corr_id);
        match reply {
            Ok(Ok(payload)) => reply_data(topic, &payload),
            Ok(Err(e)) => Err(format!("{topic}: reply channel closed: {e}")),
            Err(_) => Err(format!(
                "{topic}: no reply within {}s",
                REPLY_TIMEOUT.as_secs()
            )),
        }
    }

    async fn run_step(&self, step: Step, i: u64) -> Result<(), String> {
        let entity = &self.workload.entity;
        match step {
            Step::Insert => {
                let topic = format!("$DB/{entity}/create");
                let data = self.request(&topic, &self.workload.next_record()).await?;
                if let Some(id) = data.get("id").and_then(Value::as_str) {
                    self.workload.with_ids(|ids| ids.push(id.to_string()))?;
                }
                Ok(())
            }
            Step::Get => {
                let id = self.workload.target(step, i)?;
                self.request(&format!("$DB/{entity}/{id}"), &json!({}))
                    .await
                    .map(drop)
            }
            Step::Update => {
                let id = self.workload.target(step, i)?;
                let record = generate_record(self.workload.fields, self.workload.field_size, i);
                self.request(&format!("$DB/{entity}/{id}/update"), &record)
                    .await
                    .map(drop)
            }
            Step::Delete => {
                let id = self.workload.target(step, i)?;
                self.request(&format!("$DB/{entity}/{id}/delete"), &json!({}))
                    .await
                    .map(drop)
            }
            Step::List => self
                .request(&format!("$DB/{entity}/list"), &json!({"limit": 10}))
                .await
                .map(drop),
        }
    }

    async fn disconnect(self) {
        if let Err(e) = self.client.unsubscribe(&self.router.response_topic).await {
            tracing::debug!(client = %self.client_id, error = %e, "bench unsubscribe failed");
        }
        if let Err(e) = self.client.disconnect().await {
            tracing::debug!(client = %self.client_id, error = %e, "bench disconnect failed");
        }
    }
}

struct ClientPlan {
    index: u64,
    warmup: u64,
    ops: u64,
}

async fn run_client(
    workload: Workload,
    plan: ClientPlan,
    op: DbOp,
    no_latency: bool,
    metrics: Arc<Metrics>,
) {
    if plan.warmup + plan.ops == 0 {
        return;
    }
    let client = match SyncClient::connect(workload, format!("bench-db-{}", plan.index)).await {
        Ok(client) => client,
        Err(e) => {
            eprintln!("Client {} failed: {e}", plan.index);
            metrics.record_errors(plan.ops, e);
            return;
        }
    };
    for i in 0..plan.warmup + plan.ops {
        let current = step(op, i);
        let started = (!no_latency).then(Instant::now);
        let outcome = client.run_step(current, i).await;
        if i < plan.warmup {
            if let Err(e) = outcome {
                tracing::debug!(error = %e, "bench warmup operation failed");
            }
            continue;
        }
        match outcome {
            Ok(()) => metrics.record_success(current, started.map(elapsed_ns)),
            Err(e) => {
                tracing::debug!(error = %e, "bench operation failed");
                metrics.record_errors(1, e);
            }
        }
    }
    client.disconnect().await;
}

async fn run_clients(args: &BenchDbArgs, op: DbOp, workload: &Workload, metrics: &Arc<Metrics>) {
    let clients = u64::try_from(args.concurrency).unwrap_or(u64::MAX);
    let handles: Vec<_> = (0..clients)
        .map(|index| {
            let plan = ClientPlan {
                index,
                warmup: ops_for_client(args.warmup, clients, index),
                ops: ops_for_client(args.operations, clients, index),
            };
            tokio::spawn(run_client(
                workload.clone(),
                plan,
                op,
                args.no_latency,
                Arc::clone(metrics),
            ))
        })
        .collect();
    for handle in handles {
        if let Err(e) = handle.await {
            metrics.record_errors(1, format!("bench client failed: {e}"));
        }
    }
}

async fn seed(seed: u64, workload: &Workload) -> Result<Option<String>, String> {
    println!("Seeding {seed} records...");
    let client = SyncClient::connect(workload.clone(), "bench-db-seeder".to_string()).await?;
    let mut first_error = None;
    for i in 0..seed {
        if let Err(e) = client.run_step(Step::Insert, i).await {
            first_error.get_or_insert(e);
        }
        if (i + 1) % SEED_PROGRESS_EVERY == 0 {
            println!("  Seeded {} records...", i + 1);
        }
    }
    client.disconnect().await;
    println!(
        "Seeding complete. {} of {seed} records ready.",
        workload.stored()
    );
    if let Some(e) = &first_error {
        eprintln!("First seeding error: {e}");
    }
    Ok(first_error)
}

async fn cleanup(workload: &Workload) {
    let ids = workload.with_ids(std::mem::take).unwrap_or_default();
    if ids.is_empty() {
        return;
    }
    let cleanup_id = "bench-cleanup".to_string();
    let client = MqttClient::new(cleanup_id.clone());
    if let Err(e) = connect_with_timeout(&client, &cleanup_id, &workload.conn).await {
        tracing::warn!(error = %e, "connect for cleanup failed");
        return;
    }
    for id in &ids {
        let topic = format!("$DB/{}/{id}/delete", workload.entity);
        if let Err(e) = client.publish(&topic, b"{}".to_vec()).await {
            tracing::warn!(topic, error = %e, "cleanup delete failed");
        }
    }
    if let Err(e) = client.disconnect().await {
        tracing::debug!(error = %e, "cleanup disconnect failed");
    }
}

fn refuse_unrunnable(args: &BenchDbArgs, op: DbOp) -> Result<(), String> {
    if args.operations == 0 {
        return Err("--operations must be at least 1".to_string());
    }
    if args.concurrency == 0 {
        return Err("--concurrency must be at least 1".to_string());
    }
    if op.needs_existing_records() && args.seed == 0 {
        return Err(format!(
            "--op {} needs existing records; pass --seed N to create them before the run",
            op.as_str()
        ));
    }
    Ok(())
}

fn print_results(
    args: &BenchDbArgs,
    metrics: &Metrics,
    elapsed: Duration,
) -> Result<(), serde_json::Error> {
    let total = metrics.total();
    let inserts = metrics.count(Step::Insert);
    let gets = metrics.count(Step::Get);
    let updates = metrics.count(Step::Update);
    let deletes = metrics.count(Step::Delete);
    let lists = metrics.count(Step::List);
    let errors = metrics.errors();
    let first_error = metrics.first_error();
    let elapsed_secs = elapsed.as_secs_f64();
    let throughput = per_second(total, elapsed);
    let p50_us = metrics.percentile_us(50);
    let p95_us = metrics.percentile_us(95);
    let p99_us = metrics.percentile_us(99);

    if let OutputFormat::Json = args.format {
        let result = json!({
            "total_ops": total,
            "inserts": inserts,
            "gets": gets,
            "updates": updates,
            "deletes": deletes,
            "lists": lists,
            "errors": errors,
            "first_error": first_error,
            "duration_secs": elapsed_secs,
            "throughput_ops_sec": throughput,
            "latency_p50_us": p50_us,
            "latency_p95_us": p95_us,
            "latency_p99_us": p99_us,
            "config": {
                "operations": args.operations,
                "concurrency": args.concurrency,
                "op": args.op,
                "fields": args.fields,
                "field_size": args.field_size,
                "record_size_approx": args.fields * (args.field_size + 20)
            }
        });
        println!("{}", serde_json::to_string_pretty(&result)?);
        return Ok(());
    }

    println!("\n┌───────────────────────────────────────────┐");
    println!("│           DB BENCHMARK RESULTS            │");
    println!("├───────────────────────────────────────────┤");
    println!("│ Total operations:   {total:>20} │");
    println!("│   Inserts:          {inserts:>20} │");
    println!("│   Gets:             {gets:>20} │");
    println!("│   Updates:          {updates:>20} │");
    println!("│   Deletes:          {deletes:>20} │");
    println!("│   Lists:            {lists:>20} │");
    println!("│ Errors:             {errors:>20} │");
    println!("│ Duration:           {elapsed_secs:>17.2} s │");
    println!("├───────────────────────────────────────────┤");
    println!("│ Throughput:       {throughput:>16.0} ops/s │");
    println!("├───────────────────────────────────────────┤");
    println!("│ Latency p50:        {p50_us:>17} µs │");
    println!("│ Latency p95:        {p95_us:>17} µs │");
    println!("│ Latency p99:        {p99_us:>17} µs │");
    println!("└───────────────────────────────────────────┘");
    if let Some(e) = first_error {
        println!("First error: {e}");
    }
    Ok(())
}

pub(crate) async fn cmd_bench_db(args: BenchDbArgs) -> Result<(), Box<dyn std::error::Error>> {
    let op = DbOp::from_str(&args.op).ok_or_else(|| {
        format!(
            "Invalid operation '{}'. Use: insert, get, update, delete, list, mixed",
            args.op
        )
    })?;

    if args.async_mode {
        wait_for_broker_ready(&args.conn, 30).await?;
        return cmd_bench_db_async(&args, op).await;
    }

    refuse_unrunnable(&args, op)?;
    wait_for_broker_ready(&args.conn, 30).await?;

    let latency_mode = if args.no_latency {
        " (throughput only)"
    } else {
        ""
    };
    println!(
        "DB Benchmark: {} ops, {} concurrent, op={op:?}, ~{} bytes/record{latency_mode}",
        args.operations,
        args.concurrency,
        args.fields * (args.field_size + 20)
    );

    let workload = Workload {
        conn: args.conn.clone(),
        entity: args.entity.clone(),
        fields: args.fields,
        field_size: args.field_size,
        ids: Arc::new(Mutex::new(Vec::new())),
        next_record: Arc::new(AtomicU64::new(0)),
    };

    if args.seed > 0 {
        let seed_error = seed(args.seed, &workload).await?;
        if op.needs_existing_records() && workload.stored() == 0 {
            return Err(format!(
                "seeding stored none of the {} records, so --op {} has nothing to act on; first error: {}",
                args.seed,
                op.as_str(),
                seed_error.as_deref().unwrap_or("none")
            )
            .into());
        }
    }

    let metrics = Arc::new(Metrics::default());
    let started = Instant::now();
    run_clients(&args, op, &workload, &metrics).await;
    let elapsed = started.elapsed();

    if args.cleanup {
        println!("Cleaning up test entity...");
        cleanup(&workload).await;
    }

    print_results(&args, &metrics, elapsed)?;

    if metrics.total() == 0 {
        return Err(format!(
            "no {} operation succeeded ({} errors); first error: {}",
            op.as_str(),
            metrics.errors(),
            metrics.first_error().as_deref().unwrap_or("none")
        )
        .into());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{DbOp, Metrics, Step, correlation_id, ops_for_client, pick, reply_data, step};

    #[test]
    fn error_and_unreadable_replies_are_failures() {
        assert_eq!(
            reply_data("t", br#"{"status":"ok","data":{"id":"a"}}"#),
            Ok(serde_json::json!({"id": "a"}))
        );
        assert_eq!(
            reply_data(
                "t",
                br#"{"status":"error","code":400,"message":"missing field"}"#
            ),
            Err("t: 400 missing field".to_string())
        );
        assert!(reply_data("t", b"not json").is_err());
        assert!(reply_data("t", br#"{"id":"a"}"#).is_err());
    }

    #[test]
    fn mixed_cycles_through_every_operation() {
        let steps: Vec<Step> = (0..5).map(|i| step(DbOp::Mixed, i)).collect();
        assert_eq!(
            steps,
            [
                Step::Insert,
                Step::Get,
                Step::Update,
                Step::List,
                Step::Delete
            ]
        );
    }

    #[test]
    fn nothing_is_picked_from_an_empty_store() {
        assert_eq!(pick(&[], 3), None);
        let ids = ["a".to_string(), "b".to_string()];
        assert_eq!(pick(&ids, 3).as_deref(), Some("b"));
    }

    #[test]
    fn only_eight_byte_correlation_data_is_ours() {
        assert_eq!(correlation_id(Some(&7u64.to_be_bytes())), Some(7));
        assert_eq!(correlation_id(Some(b"short")), None);
        assert_eq!(correlation_id(None), None);
    }

    #[test]
    fn every_operation_is_assigned_to_a_client() {
        let shares: Vec<u64> = (0..4).map(|client| ops_for_client(10, 4, client)).collect();
        assert_eq!(shares, [3, 3, 2, 2]);
    }

    #[test]
    fn metrics_count_every_error_and_keep_the_first() {
        let metrics = Metrics::default();
        metrics.record_errors(2, "first".to_string());
        metrics.record_errors(1, "second".to_string());
        metrics.record_success(Step::List, Some(4000));
        assert_eq!(metrics.first_error().as_deref(), Some("first"));
        assert_eq!(metrics.errors(), 3);
        assert_eq!(metrics.total(), 1);
        assert_eq!(metrics.percentile_us(50), 4);
    }
}
