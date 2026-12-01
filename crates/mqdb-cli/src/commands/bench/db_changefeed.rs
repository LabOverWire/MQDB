// Copyright 2025-2026 LabOverWire. All rights reserved.
// SPDX-License-Identifier: AGPL-3.0-only

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use mqtt5::client::MqttClient;
use mqtt5::types::{Message, PublishOptions, PublishProperties};
use serde_json::{Value, json};

use super::common::{BenchDbArgs, generate_record, wait_for_broker_ready};
use super::reply::{
    FirstError, as_f64, disconnect, extract_event_id, nanos_since, parse_reply, percentiles_us,
    refuse_cleanup,
};
use crate::cli_types::OutputFormat;
use crate::common::connect_with_timeout;

const SUBSCRIBE_SETTLE: Duration = Duration::from_millis(200);
const DRAIN: Duration = Duration::from_secs(2);

#[derive(Default)]
struct Feed {
    sent_ns: Mutex<HashMap<String, u64>>,
    awaiting_reply: Mutex<HashSet<String>>,
    accepted: Mutex<HashSet<String>>,
    delivered: Mutex<HashSet<String>>,
    latencies_ns: Mutex<Vec<u64>>,
    events_received: AtomicU64,
    writes_sent: AtomicU64,
    writes_ok: AtomicU64,
    write_errors: AtomicU64,
    first_error: FirstError,
}

impl Feed {
    fn forget(&self, id: &str) {
        if let Ok(mut sent) = self.sent_ns.lock() {
            sent.remove(id);
        }
        if let Ok(mut awaiting) = self.awaiting_reply.lock() {
            awaiting.remove(id);
        }
    }

    fn record_error(&self, count: u64, error: String) {
        self.write_errors.fetch_add(count, Ordering::Relaxed);
        self.first_error.record(error);
    }

    fn on_event(&self, msg: &Message, recv_ns: u64) {
        let Ok(payload) = serde_json::from_slice::<Value>(&msg.payload) else {
            return;
        };
        let Some(id) = extract_event_id(&payload) else {
            return;
        };
        let Some(sent_ns) = self.sent_ns.lock().ok().and_then(|mut map| map.remove(&id)) else {
            return;
        };
        if let Ok(mut latencies) = self.latencies_ns.lock() {
            latencies.push(recv_ns.saturating_sub(sent_ns));
        }
        if let Ok(mut delivered) = self.delivered.lock() {
            delivered.insert(id);
        }
        self.events_received.fetch_add(1, Ordering::Relaxed);
    }

    fn on_reply(&self, msg: &Message) {
        let Some(id) = msg
            .properties
            .correlation_data
            .as_deref()
            .and_then(|bytes| std::str::from_utf8(bytes).ok())
            .map(String::from)
        else {
            tracing::debug!(topic = %msg.topic, "skip a write reply without correlation data");
            return;
        };
        let awaited = self
            .awaiting_reply
            .lock()
            .is_ok_and(|mut awaiting| awaiting.remove(&id));
        if !awaited {
            tracing::debug!(id, "skip a late or duplicate write reply");
            return;
        }
        match parse_reply(&msg.payload) {
            Ok(_) => {
                if let Ok(mut accepted) = self.accepted.lock() {
                    accepted.insert(id);
                }
                self.writes_ok.fetch_add(1, Ordering::Relaxed);
            }
            Err(e) => {
                if let Ok(mut sent) = self.sent_ns.lock() {
                    sent.remove(&id);
                }
                self.record_error(1, format!("create {id}: {e}"));
            }
        }
    }

    fn unanswered(&self) -> u64 {
        self.awaiting_reply.lock().map_or(0, |awaiting| {
            u64::try_from(awaiting.len()).unwrap_or(u64::MAX)
        })
    }

    fn accepted_without_event(&self) -> u64 {
        let (Ok(accepted), Ok(delivered)) = (self.accepted.lock(), self.delivered.lock()) else {
            return 0;
        };
        u64::try_from(accepted.difference(&delivered).count()).unwrap_or(u64::MAX)
    }

    fn count(counter: &AtomicU64) -> u64 {
        counter.load(Ordering::Relaxed)
    }
}

struct Writer {
    client: MqttClient,
    reply_topic: String,
    entity: String,
    fields: usize,
    field_size: usize,
    writes: u64,
    interval_ns: u64,
    bench_start: Instant,
    feed: Arc<Feed>,
}

impl Writer {
    async fn run(self) {
        let topic = format!("$DB/{}/create", self.entity);
        let loop_start = Instant::now();
        for i in 0..self.writes {
            let target = Duration::from_nanos(self.interval_ns.saturating_mul(i));
            if let Some(wait) = target.checked_sub(loop_start.elapsed()) {
                tokio::time::sleep(wait).await;
            }
            self.write(&topic, i).await;
        }
    }

    async fn write(&self, topic: &str, i: u64) {
        let id = uuid::Uuid::now_v7().to_string();
        let mut record = generate_record(self.fields, self.field_size, i);
        if let Value::Object(map) = &mut record {
            map.insert("id".to_string(), json!(id));
        }
        let body = match serde_json::to_vec(&record) {
            Ok(body) => body,
            Err(e) => {
                self.feed.record_error(1, format!("{topic}: encode: {e}"));
                return;
            }
        };
        let opts = PublishOptions {
            properties: PublishProperties {
                response_topic: Some(self.reply_topic.clone()),
                correlation_data: Some(id.clone().into_bytes()),
                ..Default::default()
            },
            ..Default::default()
        };
        if let Ok(mut awaiting) = self.feed.awaiting_reply.lock() {
            awaiting.insert(id.clone());
        }
        if let Ok(mut sent) = self.feed.sent_ns.lock() {
            sent.insert(id.clone(), nanos_since(self.bench_start));
        }
        match self.client.publish_with_options(topic, body, opts).await {
            Ok(_) => {
                self.feed.writes_sent.fetch_add(1, Ordering::Relaxed);
            }
            Err(e) => {
                self.feed.forget(&id);
                self.feed.record_error(1, format!("{topic}: publish: {e}"));
            }
        }
    }
}

async fn connect(prefix: &str, args: &BenchDbArgs) -> Result<MqttClient, String> {
    let client_id = format!("{prefix}-{}", uuid::Uuid::new_v4());
    let client = MqttClient::new(client_id.clone());
    connect_with_timeout(&client, &client_id, &args.conn)
        .await
        .map_err(|e| format!("{client_id}: connect: {e}"))?;
    Ok(client)
}

pub(crate) async fn cmd_bench_db_changefeed(
    args: BenchDbArgs,
    write_rate: u64,
    duration_secs: u64,
) -> Result<(), Box<dyn std::error::Error>> {
    refuse_cleanup(&args, "--op changefeed")?;
    if write_rate == 0 || duration_secs == 0 {
        return Err("--write-rate and --duration must both be at least 1".into());
    }
    wait_for_broker_ready(&args.conn, 30).await?;

    println!(
        "Change-feed benchmark: {} writes/s for {}s, entity={}",
        write_rate, duration_secs, args.entity
    );

    let sub_client = connect("bench-changefeed-sub", &args).await?;
    let pub_client = connect("bench-changefeed-pub", &args).await?;
    let reply_topic = format!("bench-changefeed-reply/{}", uuid::Uuid::new_v4());

    let feed = Arc::new(Feed::default());
    let bench_start = Instant::now();
    let events_topic = format!("$DB/{}/events/#", args.entity);
    let event_feed = Arc::clone(&feed);
    sub_client
        .subscribe(&events_topic, move |msg| {
            event_feed.on_event(&msg, nanos_since(bench_start));
        })
        .await?;
    let reply_feed = Arc::clone(&feed);
    pub_client
        .subscribe(&reply_topic, move |msg| reply_feed.on_reply(&msg))
        .await?;

    tokio::time::sleep(SUBSCRIBE_SETTLE).await;

    let writes_planned = write_rate.saturating_mul(duration_secs);
    let writer = Writer {
        client: pub_client.clone(),
        reply_topic,
        entity: args.entity.clone(),
        fields: args.fields,
        field_size: args.field_size,
        writes: writes_planned,
        interval_ns: 1_000_000_000 / write_rate,
        bench_start,
        feed: Arc::clone(&feed),
    };
    if let Err(e) = tokio::spawn(writer.run()).await {
        feed.record_error(1, format!("changefeed writer failed: {e}"));
    }
    tokio::time::sleep(DRAIN).await;

    disconnect(&sub_client).await;
    disconnect(&pub_client).await;

    let unanswered = feed.unanswered();
    if unanswered > 0 {
        feed.first_error.record(format!(
            "{unanswered} writes got no reply within {}s of the last write",
            DRAIN.as_secs()
        ));
    }

    print_results(&args, write_rate, duration_secs, unanswered, &feed)?;

    if Feed::count(&feed.writes_ok) == 0 {
        return Err(format!(
            "no changefeed write succeeded ({} errors, {unanswered} unanswered); first error: {}",
            Feed::count(&feed.write_errors),
            feed.first_error.get().as_deref().unwrap_or("none")
        )
        .into());
    }
    Ok(())
}

fn print_results(
    args: &BenchDbArgs,
    write_rate: u64,
    duration_secs: u64,
    unanswered: u64,
    feed: &Feed,
) -> Result<(), serde_json::Error> {
    let writes_planned = write_rate.saturating_mul(duration_secs);
    let writes_sent_total = Feed::count(&feed.writes_sent);
    let writes_ok_total = Feed::count(&feed.writes_ok);
    let write_errors_total = Feed::count(&feed.write_errors);
    let events_total = Feed::count(&feed.events_received);
    let missing = feed.accepted_without_event();
    let first_error = feed.first_error.get();
    let [p50, p95, p99] = percentiles_us(&feed.latencies_ns);

    if matches!(args.format, OutputFormat::Json) {
        let result = json!({
            "op": "changefeed",
            "writes_planned": writes_planned,
            "writes_sent": writes_sent_total,
            "writes_ok": writes_ok_total,
            "write_errors": write_errors_total,
            "writes_unanswered": unanswered,
            "first_error": first_error,
            "events_received": events_total,
            "events_missing": missing,
            "duration_secs": as_f64(duration_secs),
            "write_rate_target": write_rate,
            "latency_p50_us": p50,
            "latency_p95_us": p95,
            "latency_p99_us": p99,
            "throughput_ops_sec": as_f64(events_total) / as_f64(duration_secs),
            "config": {
                "operations": writes_planned,
                "concurrency": 1,
                "op": "changefeed",
                "fields": args.fields,
                "field_size": args.field_size,
                "write_rate": write_rate,
                "duration_secs": duration_secs
            }
        });
        println!("{}", serde_json::to_string_pretty(&result)?);
        return Ok(());
    }

    println!("\n┌───────────────────────────────────────────┐");
    println!("│        CHANGE-FEED BENCHMARK              │");
    println!("├───────────────────────────────────────────┤");
    println!("│ Writes sent:        {writes_sent_total:>20} │");
    println!("│ Writes ok:          {writes_ok_total:>20} │");
    println!("│ Write errors:       {write_errors_total:>20} │");
    println!("│ Writes unanswered:  {unanswered:>20} │");
    println!("│ Events received:    {events_total:>20} │");
    println!("│ Events missing:     {missing:>20} │");
    println!("├───────────────────────────────────────────┤");
    println!("│ Delivery p50:       {p50:>17} µs │");
    println!("│ Delivery p95:       {p95:>17} µs │");
    println!("│ Delivery p99:       {p99:>17} µs │");
    println!("└───────────────────────────────────────────┘");
    if let Some(e) = first_error {
        println!("First error: {e}");
    }
    Ok(())
}
