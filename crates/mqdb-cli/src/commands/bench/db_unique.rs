// Copyright 2025-2026 LabOverWire. All rights reserved.
// SPDX-License-Identifier: AGPL-3.0-only

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use mqtt5::client::MqttClient;
use serde_json::json;

use super::common::{BenchDbArgs, wait_for_broker_ready};
use super::reply::{
    FirstError, add_constraint, as_f64, disconnect, percentiles_us, refuse_cleanup, request_timed,
};
use crate::cli_types::{ConnectionArgs, OutputFormat};
use crate::common::connect_with_timeout;

const UNIQUE_FIELD_NAME: &str = "bench_unique_field";
const UNIQUE_FIELD_VALUE: &str = "contested-value";
const REPLY_TIMEOUT: Duration = Duration::from_secs(10);
const ADMIN_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Default)]
struct Tally {
    successes: AtomicU64,
    conflicts: AtomicU64,
    errors: AtomicU64,
    success_latencies_ns: Mutex<Vec<u64>>,
    conflict_latencies_ns: Mutex<Vec<u64>>,
    first_error: FirstError,
}

impl Tally {
    fn record(counter: &AtomicU64, latencies: &Mutex<Vec<u64>>, latency: Duration) {
        counter.fetch_add(1, Ordering::Relaxed);
        if let Ok(mut latencies) = latencies.lock() {
            latencies.push(u64::try_from(latency.as_nanos()).unwrap_or(u64::MAX));
        }
    }

    fn record_errors(&self, count: u64, error: String) {
        self.errors.fetch_add(count, Ordering::Relaxed);
        self.first_error.record(error);
    }

    fn successes(&self) -> u64 {
        self.successes.load(Ordering::Relaxed)
    }

    fn conflicts(&self) -> u64 {
        self.conflicts.load(Ordering::Relaxed)
    }

    fn errors(&self) -> u64 {
        self.errors.load(Ordering::Relaxed)
    }
}

struct Contender {
    conn: ConnectionArgs,
    entity: String,
    index: usize,
    attempts: u64,
    tally: Arc<Tally>,
}

impl Contender {
    async fn run(self) {
        let client_id = format!("bench-unique-{}-{}", self.index, uuid::Uuid::new_v4());
        let client = MqttClient::new(client_id.clone());
        if let Err(e) = connect_with_timeout(&client, &client_id, &self.conn).await {
            self.tally
                .record_errors(self.attempts, format!("{client_id}: connect: {e}"));
            return;
        }
        let topic = format!("$DB/{}/create", self.entity);
        for attempt in 0..self.attempts {
            let record = json!({
                UNIQUE_FIELD_NAME: UNIQUE_FIELD_VALUE,
                "attempt": attempt,
                "client_idx": self.index,
            });
            let (outcome, latency) = request_timed(&client, &topic, &record, REPLY_TIMEOUT).await;
            match outcome {
                Ok(_) => Tally::record(
                    &self.tally.successes,
                    &self.tally.success_latencies_ns,
                    latency,
                ),
                Err(e) if e.is_unique_violation() => Tally::record(
                    &self.tally.conflicts,
                    &self.tally.conflict_latencies_ns,
                    latency,
                ),
                Err(e) => self.tally.record_errors(1, format!("{topic}: {e}")),
            }
        }
        disconnect(&client).await;
    }
}

fn refuse_unrunnable(args: &BenchDbArgs, attempts_per_client: u64) -> Result<(), String> {
    refuse_cleanup(args, "--op unique")?;
    if args.concurrency == 0 {
        return Err("--concurrency must be at least 1".to_string());
    }
    if attempts_per_client == 0 {
        return Err("--attempts-per-client must be at least 1".to_string());
    }
    Ok(())
}

pub(crate) async fn cmd_bench_db_unique(
    args: BenchDbArgs,
    attempts_per_client: u64,
) -> Result<(), Box<dyn std::error::Error>> {
    refuse_unrunnable(&args, attempts_per_client)?;
    wait_for_broker_ready(&args.conn, 30).await?;

    println!(
        "Unique-contention benchmark: concurrency={}, attempts/client={}, entity={}",
        args.concurrency, attempts_per_client, args.entity
    );

    register_unique_constraint(&args).await?;

    let tally = Arc::new(Tally::default());
    let start = Instant::now();
    let handles: Vec<_> = (0..args.concurrency)
        .map(|index| {
            tokio::spawn(
                Contender {
                    conn: args.conn.clone(),
                    entity: args.entity.clone(),
                    index,
                    attempts: attempts_per_client,
                    tally: Arc::clone(&tally),
                }
                .run(),
            )
        })
        .collect();
    for handle in handles {
        if let Err(e) = handle.await {
            tally.record_errors(1, format!("bench client failed: {e}"));
        }
    }
    let elapsed = start.elapsed().as_secs_f64();

    print_results(&args, attempts_per_client, &tally, elapsed)?;

    if tally.successes() == 0 {
        let cause = tally.first_error.get().unwrap_or_else(|| {
            format!(
                "every attempt was a unique conflict, so {UNIQUE_FIELD_VALUE} already exists in {}",
                args.entity
            )
        });
        return Err(format!(
            "no unique create succeeded ({} conflicts, {} errors); first error: {cause}",
            tally.conflicts(),
            tally.errors()
        )
        .into());
    }
    Ok(())
}

fn print_results(
    args: &BenchDbArgs,
    attempts_per_client: u64,
    tally: &Tally,
    elapsed: f64,
) -> Result<(), serde_json::Error> {
    let successes_total = tally.successes();
    let conflicts_total = tally.conflicts();
    let errors_total = tally.errors();
    let attempts_total = successes_total + conflicts_total + errors_total;
    let first_error = tally.first_error.get();
    let [sp50, sp95, sp99] = percentiles_us(&tally.success_latencies_ns);
    let [cp50, cp95, cp99] = percentiles_us(&tally.conflict_latencies_ns);

    if matches!(args.format, OutputFormat::Json) {
        let result = json!({
            "op": "unique",
            "attempts_total": attempts_total,
            "successes_total": successes_total,
            "conflicts_total": conflicts_total,
            "errors_total": errors_total,
            "first_error": first_error,
            "duration_secs": elapsed,
            "throughput_ops_sec": as_f64(attempts_total) / elapsed,
            "latency_success_p50_us": sp50,
            "latency_success_p95_us": sp95,
            "latency_success_p99_us": sp99,
            "latency_conflict_p50_us": cp50,
            "latency_conflict_p95_us": cp95,
            "latency_conflict_p99_us": cp99,
            "config": {
                "operations": attempts_total,
                "concurrency": args.concurrency,
                "op": "unique",
                "attempts_per_client": attempts_per_client,
            }
        });
        println!("{}", serde_json::to_string_pretty(&result)?);
        return Ok(());
    }

    println!("\n┌───────────────────────────────────────────┐");
    println!("│        UNIQUE-CONTENTION BENCHMARK        │");
    println!("├───────────────────────────────────────────┤");
    println!("│ Attempts:           {attempts_total:>20} │");
    println!("│ Successes:          {successes_total:>20} │");
    println!("│ Conflicts:          {conflicts_total:>20} │");
    println!("│ Errors:             {errors_total:>20} │");
    println!("├───────────────────────────────────────────┤");
    println!("│ Success p50:        {sp50:>17} µs │");
    println!("│ Conflict p50:       {cp50:>17} µs │");
    println!("└───────────────────────────────────────────┘");
    if let Some(e) = first_error {
        println!("First error: {e}");
    }
    Ok(())
}

async fn register_unique_constraint(args: &BenchDbArgs) -> Result<(), Box<dyn std::error::Error>> {
    let client_id = format!("bench-unique-admin-{}", uuid::Uuid::new_v4());
    let client = MqttClient::new(client_id.clone());
    connect_with_timeout(&client, &client_id, &args.conn).await?;
    let definition = json!({
        "type": "unique",
        "name": format!("unique_{}_{UNIQUE_FIELD_NAME}", args.entity),
        "fields": [UNIQUE_FIELD_NAME],
    });
    let outcome = add_constraint(&client, &args.entity, &definition, ADMIN_TIMEOUT).await;
    disconnect(&client).await;
    Ok(outcome?)
}
