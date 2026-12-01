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
use tokio::sync::{oneshot, watch};

use super::common::{BenchDbArgs, DbOp, generate_record, wait_for_broker_ready};
use super::db_async::cmd_bench_db_async;
use super::reply::refuse_cleanup;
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
        if count == 0 {
            return;
        }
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

type IdPool = Arc<Mutex<Vec<String>>>;

fn locked<T>(pool: &IdPool, f: impl FnOnce(&mut Vec<String>) -> T) -> Result<T, String> {
    pool.lock()
        .map(|mut ids| f(&mut ids))
        .map_err(|e| format!("stored record ids: {e}"))
}

fn new_pool(ids: Vec<String>) -> IdPool {
    Arc::new(Mutex::new(ids))
}

fn client_pools(op: DbOp, clients: u64, seeded: Vec<String>) -> Vec<IdPool> {
    if op != DbOp::Mixed {
        let shared = new_pool(seeded);
        return (0..clients).map(|_| Arc::clone(&shared)).collect();
    }
    let total = u64::try_from(seeded.len()).unwrap_or(u64::MAX);
    let mut seeded = seeded.into_iter();
    (0..clients)
        .map(|client| {
            let share = usize::try_from(ops_for_client(total, clients, client)).unwrap_or(0);
            new_pool(seeded.by_ref().take(share).collect())
        })
        .collect()
}

#[derive(Clone)]
struct Workload {
    conn: ConnectionArgs,
    entity: String,
    fields: usize,
    field_size: usize,
    ids: IdPool,
    undeleted: IdPool,
    next_record: Arc<AtomicU64>,
}

impl Workload {
    fn with_pool(&self, ids: IdPool) -> Self {
        Self {
            ids,
            ..self.clone()
        }
    }

    fn next_record(&self) -> Value {
        let id = self.next_record.fetch_add(1, Ordering::Relaxed);
        generate_record(self.fields, self.field_size, id)
    }

    fn target(&self, step: Step, i: u64) -> Result<String, String> {
        let id = match step {
            Step::Delete => locked(&self.ids, Vec::pop)?,
            _ => locked(&self.ids, |ids| pick(ids, i))?,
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

    async fn delete(&self, id: &str) -> Result<(), String> {
        let topic = format!("$DB/{}/{id}/delete", self.workload.entity);
        self.request(&topic, &json!({})).await.map(drop)
    }

    async fn run_step(&self, step: Step, i: u64) -> Result<(), String> {
        let entity = &self.workload.entity;
        match step {
            Step::Insert => {
                let topic = format!("$DB/{entity}/create");
                let data = self.request(&topic, &self.workload.next_record()).await?;
                if let Some(id) = data.get("id").and_then(Value::as_str) {
                    locked(&self.workload.ids, |ids| ids.push(id.to_string()))?;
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
                let outcome = self.delete(&id).await;
                if outcome.is_err() {
                    locked(&self.workload.undeleted, |ids| ids.push(id))?;
                }
                outcome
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

struct StartGate {
    warmed_up: oneshot::Sender<()>,
    start: watch::Receiver<bool>,
    measured: oneshot::Sender<()>,
}

async fn run_client(
    workload: Workload,
    plan: ClientPlan,
    op: DbOp,
    no_latency: bool,
    metrics: Arc<Metrics>,
    gate: StartGate,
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
    for i in 0..plan.warmup {
        if let Err(e) = client.run_step(step(op, i), i).await {
            tracing::debug!(error = %e, "bench warmup operation failed");
        }
    }
    if gate.warmed_up.send(()).is_err() {
        tracing::debug!(client = plan.index, "nobody waits for the bench warmup");
    }
    let mut start = gate.start;
    if let Err(e) = start.wait_for(|started| *started).await {
        tracing::debug!(client = plan.index, error = %e, "bench start signal lost");
    }
    for i in plan.warmup..plan.warmup + plan.ops {
        let current = step(op, i);
        let started = (!no_latency).then(Instant::now);
        match client.run_step(current, i).await {
            Ok(()) => metrics.record_success(current, started.map(elapsed_ns)),
            Err(e) => {
                tracing::debug!(error = %e, "bench operation failed");
                metrics.record_errors(1, e);
            }
        }
    }
    if gate.measured.send(()).is_err() {
        tracing::debug!(client = plan.index, "nobody times the bench run");
    }
    client.disconnect().await;
}

async fn run_clients(
    args: &BenchDbArgs,
    op: DbOp,
    workload: &Workload,
    pools: &[IdPool],
    metrics: &Arc<Metrics>,
) -> Duration {
    let clients = u64::try_from(pools.len()).unwrap_or(u64::MAX);
    let (start_tx, start_rx) = watch::channel(false);
    let (handles, phases): (Vec<_>, Vec<_>) = (0..clients)
        .zip(pools)
        .map(|(index, pool)| {
            let plan = ClientPlan {
                index,
                warmup: ops_for_client(args.warmup, clients, index),
                ops: ops_for_client(args.operations, clients, index),
            };
            let (warmed_up, warmup_done) = oneshot::channel();
            let (measured, measured_done) = oneshot::channel();
            let gate = StartGate {
                warmed_up,
                start: start_rx.clone(),
                measured,
            };
            let handle = tokio::spawn(run_client(
                workload.with_pool(Arc::clone(pool)),
                plan,
                op,
                args.no_latency,
                Arc::clone(metrics),
                gate,
            ));
            (handle, (warmup_done, measured_done))
        })
        .unzip();
    let (warmups, measured): (Vec<_>, Vec<_>) = phases.into_iter().unzip();
    for warmup_done in warmups {
        if warmup_done.await.is_err() {
            tracing::debug!("a bench client has no measured phase");
        }
    }
    let started = Instant::now();
    start_tx.send_replace(true);
    for measured_done in measured {
        if measured_done.await.is_err() {
            tracing::debug!("a bench client stopped before its measured phase ended");
        }
    }
    let elapsed = started.elapsed();
    for handle in handles {
        if let Err(e) = handle.await {
            metrics.record_errors(1, format!("bench client failed: {e}"));
        }
    }
    elapsed
}

struct Seeded {
    ids: Vec<String>,
    first_error: Option<String>,
}

async fn seed(count: u64, workload: &Workload) -> Result<Seeded, String> {
    println!("Seeding {count} records...");
    let pool = new_pool(Vec::new());
    let client = SyncClient::connect(
        workload.with_pool(Arc::clone(&pool)),
        "bench-db-seeder".to_string(),
    )
    .await?;
    let mut first_error = None;
    for i in 0..count {
        if let Err(e) = client.run_step(Step::Insert, i).await {
            first_error.get_or_insert(e);
        }
        if (i + 1) % SEED_PROGRESS_EVERY == 0 {
            println!("  Seeded {} records...", i + 1);
        }
    }
    client.disconnect().await;
    let ids = locked(&pool, std::mem::take)?;
    println!("Seeding complete. {} of {count} records ready.", ids.len());
    if let Some(e) = &first_error {
        eprintln!("First seeding error: {e}");
    }
    Ok(Seeded { ids, first_error })
}

struct CleanupReport {
    attempted: usize,
    deleted: usize,
    first_error: Option<String>,
}

async fn cleanup(workload: &Workload, pools: &[IdPool]) -> Result<CleanupReport, String> {
    let mut ids = locked(&workload.undeleted, std::mem::take)?;
    for pool in pools {
        ids.extend(locked(pool, std::mem::take)?);
    }
    let mut report = CleanupReport {
        attempted: ids.len(),
        deleted: 0,
        first_error: None,
    };
    if ids.is_empty() {
        return Ok(report);
    }
    let client = SyncClient::connect(workload.clone(), "bench-db-cleanup".to_string()).await?;
    for id in &ids {
        match client.delete(id).await {
            Ok(()) => report.deleted += 1,
            Err(e) => {
                tracing::debug!(error = %e, "cleanup delete failed");
                report.first_error.get_or_insert(e);
            }
        }
    }
    client.disconnect().await;
    if report.deleted == 0 {
        return Err(format!(
            "deleted none of {} records; first error: {}",
            report.attempted,
            report.first_error.as_deref().unwrap_or("none")
        ));
    }
    Ok(report)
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
        refuse_cleanup(&args, "--async")?;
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
        ids: new_pool(Vec::new()),
        undeleted: new_pool(Vec::new()),
        next_record: Arc::new(AtomicU64::new(0)),
    };

    let seed_count = records_to_seed(&args, op);
    let seeded = if seed_count > 0 {
        let seeded = seed(seed_count, &workload).await?;
        if op.needs_existing_records() && seeded.ids.is_empty() {
            return Err(format!(
                "seeding stored none of the {seed_count} records, so --op {} has nothing to act on; first error: {}",
                op.as_str(),
                seeded.first_error.as_deref().unwrap_or("none")
            )
            .into());
        }
        seeded.ids
    } else {
        Vec::new()
    };

    let clients = u64::try_from(args.concurrency).unwrap_or(u64::MAX);
    let pools = client_pools(op, clients, seeded);
    let metrics = Arc::new(Metrics::default());
    let elapsed = run_clients(&args, op, &workload, &pools, &metrics).await;

    let cleanup_failure = if args.cleanup {
        println!("Cleaning up the records left by the run...");
        match cleanup(&workload, &pools).await {
            Ok(report) => {
                println!(
                    "Cleanup deleted {} of {} records.",
                    report.deleted, report.attempted
                );
                if let Some(e) = report.first_error {
                    eprintln!(
                        "Cleanup failed for {} records; first error: {e}",
                        report.attempted - report.deleted
                    );
                }
                None
            }
            Err(e) => {
                eprintln!("Cleanup failed: {e}");
                Some(e)
            }
        }
    } else {
        None
    };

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
    if let Some(e) = cleanup_failure {
        return Err(format!("cleanup failed: {e}").into());
    }
    Ok(())
}

fn records_to_seed(args: &BenchDbArgs, op: DbOp) -> u64 {
    match op {
        DbOp::Delete => args.seed.saturating_add(args.warmup),
        _ => args.seed,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::{
        DbOp, Metrics, Step, client_pools, correlation_id, locked, ops_for_client, pick,
        reply_data, step,
    };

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

    #[test]
    fn errors_with_no_count_leave_no_first_error() {
        let metrics = Metrics::default();
        metrics.record_errors(0, "idle client failed".to_string());
        assert_eq!(metrics.errors(), 0);
        assert_eq!(metrics.first_error(), None);
    }

    #[test]
    fn mixed_clients_never_share_a_record() {
        let seeded: Vec<String> = (0..7).map(|i| format!("r{i}")).collect();
        let pools = client_pools(DbOp::Mixed, 3, seeded);
        assert_eq!(pools.len(), 3);
        let shares: Vec<Vec<String>> = pools
            .iter()
            .map(|pool| locked(pool, |ids| ids.clone()).expect("pool"))
            .collect();
        assert_eq!(
            shares,
            [
                vec!["r0".to_string(), "r1".to_string(), "r2".to_string()],
                vec!["r3".to_string(), "r4".to_string()],
                vec!["r5".to_string(), "r6".to_string()],
            ]
        );
        locked(&pools[0], |ids| ids.push("own".to_string())).expect("pool");
        assert!(
            pools
                .iter()
                .skip(1)
                .all(|pool| !Arc::ptr_eq(pool, &pools[0]))
        );
        assert_eq!(locked(&pools[1], |ids| ids.len()).expect("pool"), 2);
    }

    #[test]
    fn single_op_clients_share_one_pool() {
        let pools = client_pools(DbOp::Delete, 3, vec!["a".to_string(), "b".to_string()]);
        assert!(pools.iter().all(|pool| Arc::ptr_eq(pool, &pools[0])));
        assert_eq!(locked(&pools[2], |ids| ids.len()).expect("pool"), 2);
    }
}
