// Copyright 2025-2026 LabOverWire. All rights reserved.
// SPDX-License-Identifier: AGPL-3.0-only

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use mqtt5::QoS;
use mqtt5::client::MqttClient;
use mqtt5::types::{Message, PublishOptions, PublishProperties};
use serde_json::{Value, json};

use crate::cli_types::OutputFormat;
use crate::common::connect_with_timeout;

use super::common::{BenchDbArgs, DbOp, generate_record};
use super::reply::{FirstError, as_f64, disconnect, parse_reply, percentile_of_sorted, request};

const RAMP_INITIAL_RATE: u64 = 500;
const RAMP_INITIAL_STEP_PERMILLE: u64 = 500;
const RAMP_MIN_STEP_PERMILLE: u64 = 50;
const RAMP_MIN_STEP: u64 = 50;
const RAMP_INTERVAL_MS: u64 = 2000;
const RAMP_THROUGHPUT_PERMILLE: u64 = 900;
const RAMP_LATENCY_SLOWDOWN_FACTOR: f64 = 1.5;
const BACKLOG_LIMIT_SECS: u64 = 2;
const OVERLOAD_STEPS: u32 = 2;
const STABILIZATION_SECS: u64 = 3;
const DEFAULT_DURATION_SECS: u64 = 30;
const SEED_MINIMUM: u64 = 1000;
const SEED_PROGRESS_EVERY: u64 = 500;
const SEED_TIMEOUT: Duration = Duration::from_secs(5);
const RESPONSE_WAIT: Duration = Duration::from_secs(10);

fn op_name(op: DbOp) -> String {
    format!("{op:?}").to_lowercase()
}

struct Pending {
    sent_at: Instant,
    topic: String,
}

#[derive(Default)]
struct Responses {
    ok: AtomicU64,
    errors: AtomicU64,
    replies: AtomicU64,
    pending: Mutex<HashMap<u64, Pending>>,
    latencies_ms: Mutex<Vec<f64>>,
    first_error: FirstError,
}

impl Responses {
    fn record_error(&self, error: String) {
        self.errors.fetch_add(1, Ordering::Relaxed);
        self.first_error.record(error);
    }

    fn on_reply(&self, msg: &Message) {
        let corr_id = msg
            .topic
            .rsplit('/')
            .next()
            .and_then(|s| s.parse::<u64>().ok());
        let Some(pending) =
            corr_id.and_then(|id| self.pending.lock().ok().and_then(|mut s| s.remove(&id)))
        else {
            tracing::debug!(topic = %msg.topic, "skip a late, duplicate or unknown bench reply");
            return;
        };
        self.replies.fetch_add(1, Ordering::Relaxed);
        match parse_reply(&msg.payload) {
            Ok(_) => {
                if let Ok(mut latencies) = self.latencies_ms.lock() {
                    latencies.push(pending.sent_at.elapsed().as_secs_f64() * 1000.0);
                }
                self.ok.fetch_add(1, Ordering::Relaxed);
            }
            Err(e) => self.record_error(format!("{}: {e}", pending.topic)),
        }
    }

    fn ok(&self) -> u64 {
        self.ok.load(Ordering::Relaxed)
    }

    fn errors(&self) -> u64 {
        self.errors.load(Ordering::Relaxed)
    }

    fn replies(&self) -> u64 {
        self.replies.load(Ordering::Relaxed)
    }

    fn interval_latencies(&self, from: usize) -> (usize, f64, f64) {
        let Ok(latencies) = self.latencies_ms.lock() else {
            return (from, 0.0, 0.0);
        };
        let mut interval: Vec<f64> = latencies.get(from..).unwrap_or_default().to_vec();
        if interval.is_empty() {
            return (from, 0.0, 0.0);
        }
        interval.sort_by(f64::total_cmp);
        (
            latencies.len(),
            percentile_of_sorted(&interval, 50),
            percentile_of_sorted(&interval, 95),
        )
    }

    fn summary_latencies(&self) -> [f64; 5] {
        self.latencies_ms.lock().map_or([0.0; 5], |mut latencies| {
            latencies.sort_by(f64::total_cmp);
            [
                latencies.first().copied().unwrap_or_default(),
                percentile_of_sorted(&latencies, 50),
                percentile_of_sorted(&latencies, 95),
                percentile_of_sorted(&latencies, 99),
                latencies.last().copied().unwrap_or_default(),
            ]
        })
    }
}

struct Publisher {
    client: MqttClient,
    client_id: String,
    entity: String,
    fields: usize,
    field_size: usize,
    qos: QoS,
    op: DbOp,
    seeded: Arc<Vec<String>>,
    stop: Arc<AtomicBool>,
    published: Arc<AtomicU64>,
    target_rate: Arc<AtomicU64>,
    responses: Arc<Responses>,
}

impl Publisher {
    fn seeded_id(&self, i: u64) -> Option<&String> {
        let len = u64::try_from(self.seeded.len()).ok()?;
        let index = usize::try_from(i.checked_rem(len)?).ok()?;
        self.seeded.get(index)
    }

    fn next_request(&self, i: u64) -> Option<(String, Value)> {
        let entity = &self.entity;
        match self.op {
            DbOp::Insert => Some((
                format!("$DB/{entity}/create"),
                generate_record(self.fields, self.field_size, i),
            )),
            DbOp::Get => Some((format!("$DB/{entity}/{}", self.seeded_id(i)?), json!({}))),
            DbOp::Update => Some((
                format!("$DB/{entity}/{}/update", self.seeded_id(i)?),
                generate_record(self.fields, self.field_size, i),
            )),
            DbOp::Delete => {
                let id = self.seeded.get(usize::try_from(i).ok()?)?;
                Some((format!("$DB/{entity}/{id}/delete"), json!({})))
            }
            DbOp::List => Some((format!("$DB/{entity}/list"), json!({"limit": 10}))),
            DbOp::Mixed => None,
        }
    }

    async fn publish(&self, i: u64, topic: &str, payload: &Value) {
        let body = match serde_json::to_vec(payload) {
            Ok(body) => body,
            Err(e) => {
                self.responses.record_error(format!("{topic}: encode: {e}"));
                return;
            }
        };
        let correlation_id = i.to_string();
        let opts = PublishOptions {
            qos: self.qos,
            properties: PublishProperties {
                response_topic: Some(format!("{}/responses/{correlation_id}", self.client_id)),
                correlation_data: Some(correlation_id.into_bytes()),
                ..Default::default()
            },
            ..Default::default()
        };
        if let Ok(mut pending) = self.responses.pending.lock() {
            pending.insert(
                i,
                Pending {
                    sent_at: Instant::now(),
                    topic: topic.to_string(),
                },
            );
        }
        match self.client.publish_with_options(topic, body, opts).await {
            Ok(_) => {
                self.published.fetch_add(1, Ordering::Relaxed);
            }
            Err(e) => {
                if let Ok(mut pending) = self.responses.pending.lock() {
                    pending.remove(&i);
                }
                self.responses
                    .record_error(format!("{topic}: publish: {e}"));
            }
        }
    }

    async fn run(self) {
        let mut i = 0u64;
        let mut interval_start = Instant::now();
        let mut ops_this_interval = 0u64;

        while !self.stop.load(Ordering::Relaxed) {
            let current_rate = self.target_rate.load(Ordering::Relaxed);
            let interval_elapsed_ms =
                u64::try_from(interval_start.elapsed().as_millis()).unwrap_or(u64::MAX);
            let expected_ops = current_rate.saturating_mul(interval_elapsed_ms) / 1000;

            if ops_this_interval < expected_ops {
                let Some((topic, payload)) = self.next_request(i) else {
                    break;
                };
                self.publish(i, &topic, &payload).await;
                ops_this_interval += 1;
                i += 1;
            } else {
                tokio::time::sleep(Duration::from_micros(100)).await;
            }

            if interval_elapsed_ms >= 1000 {
                interval_start = Instant::now();
                ops_this_interval = 0;
            }
        }
    }
}

struct Ramp {
    current_rate: u64,
    step_permille: u64,
    saturation: Option<u64>,
    overload_remaining: u32,
    peak_rate: u64,
    baseline_p50: Option<f64>,
    last_ok: u64,
    last_latency_count: usize,
}

impl Ramp {
    fn new() -> Self {
        Self {
            current_rate: RAMP_INITIAL_RATE,
            step_permille: RAMP_INITIAL_STEP_PERMILLE,
            saturation: None,
            overload_remaining: 0,
            peak_rate: 0,
            baseline_p50: None,
            last_ok: 0,
            last_latency_count: 0,
        }
    }

    fn raise(&mut self, permille: u64) {
        let step = (self.current_rate.saturating_mul(permille) / 1000).max(RAMP_MIN_STEP);
        self.current_rate = self.current_rate.saturating_add(step);
    }

    fn phase(&self) -> &'static str {
        match (self.saturation, self.overload_remaining) {
            (None, _) => "ramp",
            (Some(_), 0) => "stable",
            (Some(_), _) => "overload",
        }
    }

    fn climb(&mut self, interval_ok: u64, backlog: u64, interval_p50: f64) {
        let interval_throughput = interval_ok.saturating_mul(1000) / RAMP_INTERVAL_MS;
        let throughput_ok = interval_ok.saturating_mul(1000 * 1000)
            >= self
                .current_rate
                .saturating_mul(RAMP_THROUGHPUT_PERMILLE)
                .saturating_mul(RAMP_INTERVAL_MS);
        let backlog_ok = backlog < self.current_rate.saturating_mul(BACKLOG_LIMIT_SECS);
        let latency_ok = self
            .baseline_p50
            .is_none_or(|base| interval_p50 < base * RAMP_LATENCY_SLOWDOWN_FACTOR);

        if throughput_ok && backlog_ok && latency_ok {
            self.raise(self.step_permille);
        } else if throughput_ok && backlog_ok {
            self.step_permille = (self.step_permille / 2).max(RAMP_MIN_STEP_PERMILLE);
            self.raise(self.step_permille);
            println!(
                "  Latency increasing, reducing step to {}%",
                self.step_permille / 10
            );
        } else {
            let reason = if throughput_ok {
                "backlog growth"
            } else {
                "throughput drop"
            };
            self.saturation = Some(interval_throughput);
            println!("Saturation detected ({reason}) at {interval_throughput} ops/s");
            self.overload_remaining = OVERLOAD_STEPS;
            self.raise(RAMP_MIN_STEP_PERMILLE);
            println!("Entering overload phase at {} ops/s...", self.current_rate);
        }
    }

    fn overload(&mut self, interval_throughput: u64) {
        self.overload_remaining -= 1;
        if self.overload_remaining > 0 {
            self.raise(RAMP_MIN_STEP_PERMILLE);
            return;
        }
        self.peak_rate = self.current_rate;
        self.current_rate = self.saturation.unwrap_or(interval_throughput);
        println!(
            "Overload complete (peak {}), stabilizing at {} ops/s...",
            self.peak_rate, self.current_rate
        );
    }

    fn step(&mut self, published: u64, responses: &Responses) -> bool {
        let ok = responses.ok();
        let backlog = published.saturating_sub(ok);
        let interval_ok = ok.saturating_sub(self.last_ok);
        let interval_throughput = interval_ok.saturating_mul(1000) / RAMP_INTERVAL_MS;
        let (latency_count, p50, p95) = responses.interval_latencies(self.last_latency_count);
        self.last_latency_count = latency_count;
        if self.baseline_p50.is_none() && p50 > 0.0 {
            self.baseline_p50 = Some(p50);
        }

        println!(
            "  [{}] Rate: {} target, {interval_throughput} actual, backlog: {backlog}, p50: {p50:.1}ms, p95: {p95:.1}ms",
            self.phase(),
            self.current_rate
        );

        if self.saturation.is_none() {
            self.climb(interval_ok, backlog, p50);
        } else if self.overload_remaining > 0 {
            self.overload(interval_throughput);
        }
        self.last_ok = ok;
        self.saturation.is_some() && self.overload_remaining == 0
    }
}

async fn seed(
    client: &MqttClient,
    args: &BenchDbArgs,
    op: DbOp,
) -> Result<Arc<Vec<String>>, String> {
    if !matches!(op, DbOp::Get | DbOp::Update | DbOp::Delete) {
        return Ok(Arc::new(Vec::new()));
    }
    let seed_count = args.seed.max(SEED_MINIMUM);
    println!("Seeding {seed_count} records for {op:?} benchmark...");
    let topic = format!("$DB/{}/create", args.entity);
    let mut ids = Vec::new();
    let mut first_error = None;
    for i in 0..seed_count {
        let record = generate_record(args.fields, args.field_size, i);
        match request(client, &topic, &record, SEED_TIMEOUT).await {
            Ok(data) => {
                if let Some(id) = data.get("id").and_then(Value::as_str) {
                    ids.push(id.to_string());
                }
            }
            Err(e) => {
                first_error.get_or_insert(format!("{topic}: {e}"));
            }
        }
        if (i + 1) % SEED_PROGRESS_EVERY == 0 {
            println!("  Seeded {} records...", i + 1);
        }
    }
    println!("Seeding complete. {} records ready.", ids.len());
    if ids.is_empty() {
        return Err(format!(
            "seeding stored none of the {seed_count} records, so --op {} has nothing to act on; first error: {}",
            op_name(op),
            first_error.as_deref().unwrap_or("none")
        ));
    }
    Ok(Arc::new(ids))
}

fn qos_level(qos: u8) -> QoS {
    match qos {
        0 => QoS::AtMostOnce,
        1 => QoS::AtLeastOnce,
        _ => QoS::ExactlyOnce,
    }
}

async fn wait_for_replies(published: u64, responses: &Responses) {
    let wait_start = Instant::now();
    while responses.replies() < published {
        if wait_start.elapsed() > RESPONSE_WAIT {
            println!(
                "Timeout: {}/{published} responses received",
                responses.replies()
            );
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

pub(super) async fn cmd_bench_db_async(
    args: &BenchDbArgs,
    op: DbOp,
) -> Result<(), Box<dyn std::error::Error>> {
    if op == DbOp::Mixed {
        return Err("Async mode does not support mixed operations".into());
    }

    let duration_secs = args.duration.unwrap_or(DEFAULT_DURATION_SECS);
    let qos = qos_level(args.qos);
    println!(
        "DB Benchmark (ASYNC): {duration_secs}s duration, op={op:?}, ~{} bytes/record, QoS {}",
        args.fields * (args.field_size + 20),
        args.qos.min(2)
    );

    let client_id = format!("bench-db-async-{}", uuid::Uuid::new_v4());
    let client = MqttClient::new(client_id.clone());
    connect_with_timeout(&client, &client_id, &args.conn).await?;

    let seeded = match seed(&client, args, op).await {
        Ok(seeded) => seeded,
        Err(e) => {
            disconnect(&client).await;
            return Err(e.into());
        }
    };

    let responses = Arc::new(Responses::default());
    let response_topic = format!("{client_id}/responses/#");
    let reply_sink = Arc::clone(&responses);
    client
        .subscribe(&response_topic, move |msg| reply_sink.on_reply(&msg))
        .await?;

    println!("Ramping up from {RAMP_INITIAL_RATE} ops/s...");

    let stop = Arc::new(AtomicBool::new(false));
    let published = Arc::new(AtomicU64::new(0));
    let target_rate = Arc::new(AtomicU64::new(RAMP_INITIAL_RATE));
    let publisher = tokio::spawn(
        Publisher {
            client: client.clone(),
            client_id: client_id.clone(),
            entity: args.entity.clone(),
            fields: args.fields,
            field_size: args.field_size,
            qos,
            op,
            seeded,
            stop: Arc::clone(&stop),
            published: Arc::clone(&published),
            target_rate: Arc::clone(&target_rate),
            responses: Arc::clone(&responses),
        }
        .run(),
    );

    let start_time = Instant::now();
    let ramp = drive_with_rate(&published, &responses, &target_rate, duration_secs).await;

    stop.store(true, Ordering::Relaxed);
    if let Err(e) = publisher.await {
        responses.record_error(format!("async publisher failed: {e}"));
    }

    let published = published.load(Ordering::Relaxed);
    println!("Published {published} operations, waiting for responses...");
    wait_for_replies(published, &responses).await;
    let elapsed = start_time.elapsed();

    if let Err(e) = client.unsubscribe(&response_topic).await {
        tracing::debug!(error = %e, "unsubscribe from async bench replies");
    }
    disconnect(&client).await;

    let summary = Summary {
        published,
        elapsed,
        ramp: &ramp,
        responses: &responses,
    };
    summary.print(args)?;

    if responses.ok() == 0 {
        return Err(format!(
            "no async {} operation succeeded ({} errors, {} unanswered); first error: {}",
            op_name(op),
            responses.errors(),
            summary.unanswered(),
            responses.first_error.get().as_deref().unwrap_or("none")
        )
        .into());
    }
    Ok(())
}

async fn drive_with_rate(
    published: &AtomicU64,
    responses: &Responses,
    target_rate: &AtomicU64,
    duration_secs: u64,
) -> Ramp {
    let start = Instant::now();
    let target = Duration::from_secs(duration_secs);
    let mut ramp = Ramp::new();
    while start.elapsed() < target {
        tokio::time::sleep(Duration::from_millis(RAMP_INTERVAL_MS)).await;
        let settled = ramp.step(published.load(Ordering::Relaxed), responses);
        target_rate.store(ramp.current_rate, Ordering::Relaxed);
        if settled {
            tokio::time::sleep(Duration::from_secs(STABILIZATION_SECS)).await;
            break;
        }
    }
    ramp
}

struct Summary<'a> {
    published: u64,
    elapsed: Duration,
    ramp: &'a Ramp,
    responses: &'a Responses,
}

impl Summary<'_> {
    fn unanswered(&self) -> u64 {
        self.published.saturating_sub(self.responses.replies())
    }

    fn print(&self, args: &BenchDbArgs) -> Result<(), serde_json::Error> {
        let published = self.published;
        let received = self.responses.ok();
        let errors = self.responses.errors();
        let unanswered = self.unanswered();
        let first_error = self.responses.first_error.get();
        let duration = self.elapsed.as_secs_f64();
        let throughput = as_f64(received) / duration;
        let saturation = self.ramp.saturation.map_or(throughput, as_f64);
        let peak_rate = self.ramp.peak_rate;
        let [lat_min, lat_p50, lat_p95, lat_p99, lat_max] = self.responses.summary_latencies();

        if let OutputFormat::Json = args.format {
            let result = json!({
                "mode": "async",
                "duration_secs": duration,
                "published": published,
                "successful": received,
                "errors": errors,
                "unanswered": unanswered,
                "first_error": first_error,
                "saturation_ops_sec": saturation,
                "throughput_ops_sec": throughput,
                "latency_min_ms": lat_min,
                "latency_p50_ms": lat_p50,
                "latency_p95_ms": lat_p95,
                "latency_p99_ms": lat_p99,
                "latency_max_ms": lat_max,
                "config": {
                    "op": args.op,
                    "qos": args.qos,
                    "fields": args.fields,
                    "field_size": args.field_size,
                    "record_size_approx": args.fields * (args.field_size + 20)
                }
            });
            println!("{}", serde_json::to_string_pretty(&result)?);
            return Ok(());
        }

        println!("\n┌───────────────────────────────────────────┐");
        println!("│           DB Benchmark Results            │");
        println!("├───────────────────────────────────────────┤");
        println!("│ Mode:                              ASYNC  │");
        println!("│ Duration:              {duration:>10.2} s      │");
        println!("│ Published:             {published:>10}         │");
        println!("│ Successful:            {received:>10}         │");
        println!("│ Errors:                {errors:>10}         │");
        println!("│ Unanswered:            {unanswered:>10}         │");
        println!("│ Saturation Point:      {saturation:>10.0} ops/s  │");
        if peak_rate > 0 {
            println!("│ Peak Rate Tested:      {peak_rate:>10} ops/s  │");
        }
        println!("│ Throughput:            {throughput:>10.0} ops/s  │");
        println!("├───────────────────────────────────────────┤");
        println!("│ Latency (ms):                             │");
        println!("│   Min:                 {lat_min:>10.2} ms      │");
        println!("│   p50:                 {lat_p50:>10.2} ms      │");
        println!("│   p95:                 {lat_p95:>10.2} ms      │");
        println!("│   p99:                 {lat_p99:>10.2} ms      │");
        println!("│   Max:                 {lat_max:>10.2} ms      │");
        println!("└───────────────────────────────────────────┘");
        if let Some(e) = first_error {
            println!("First error: {e}");
        }
        Ok(())
    }
}
