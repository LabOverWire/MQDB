// Copyright 2025-2026 LabOverWire. All rights reserved.
// SPDX-License-Identifier: AGPL-3.0-only

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use mqtt5::QoS;
use mqtt5::client::MqttClient;
use mqtt5::types::SubscribeOptions;

use super::DevBenchResult;
use super::helpers::{BenchMetrics, chrono_timestamp};
use crate::cli_types::{ConnectionArgs, DevBenchScenario, DevDbOp};
use crate::common::connect_with_timeout;

const PUBSUB_TOPIC: &str = "bench/test";
const TIMESTAMP_BYTES: usize = 8;

pub(super) struct PubsubRun {
    pub(super) publishers: usize,
    pub(super) subscribers: usize,
    pub(super) duration: u64,
    pub(super) size: usize,
    pub(super) qos: QoS,
}

pub(super) fn per_second(count: u64, elapsed: Duration) -> f64 {
    let high = u32::try_from(count >> 32).unwrap_or(u32::MAX);
    let low = u32::try_from(count & u64::from(u32::MAX)).unwrap_or(u32::MAX);
    (f64::from(high) * 4_294_967_296.0 + f64::from(low)) / elapsed.as_secs_f64()
}

fn unix_nanos() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |since| {
            u64::try_from(since.as_nanos()).unwrap_or(u64::MAX)
        })
}

fn stamped_payload(size: usize, sent_ns: u64) -> Vec<u8> {
    let mut payload = vec![0u8; size];
    if let Some(stamp) = payload.get_mut(..TIMESTAMP_BYTES) {
        stamp.copy_from_slice(&sent_ns.to_be_bytes());
    }
    payload
}

fn sent_at(payload: &[u8]) -> Option<u64> {
    payload
        .get(..TIMESTAMP_BYTES)
        .and_then(|stamp| stamp.try_into().ok())
        .map(u64::from_be_bytes)
}

async fn disconnect(client: &MqttClient, client_id: &str) {
    if let Err(e) = client.disconnect().await {
        tracing::debug!(client = client_id, error = %e, "dev bench disconnect failed");
    }
}

async fn run_subscriber(
    conn: ConnectionArgs,
    sub_id: usize,
    qos: QoS,
    metrics: Arc<BenchMetrics>,
    running: Arc<AtomicBool>,
) {
    let client_id = format!("dev-bench-sub-{sub_id}");
    let client = MqttClient::new(&client_id);
    if let Err(e) = connect_with_timeout(&client, &client_id, &conn).await {
        tracing::warn!(client = %client_id, error = %e, "dev bench subscriber could not connect");
        return;
    }

    let options = SubscribeOptions {
        qos,
        ..Default::default()
    };
    let received = Arc::clone(&metrics);
    let subscribed = client
        .subscribe_with_options(PUBSUB_TOPIC, options, move |msg| {
            if let Some(sent_ns) = sent_at(&msg.payload) {
                let now = unix_nanos();
                if now > sent_ns {
                    received.record_latency(now - sent_ns);
                }
            }
            received.messages_received.fetch_add(1, Ordering::Relaxed);
        })
        .await;
    if let Err(e) = subscribed {
        tracing::warn!(client = %client_id, error = %e, "dev bench subscriber could not subscribe");
        disconnect(&client, &client_id).await;
        return;
    }

    while running.load(Ordering::Relaxed) {
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    disconnect(&client, &client_id).await;
}

async fn run_publisher(
    conn: ConnectionArgs,
    pub_id: usize,
    size: usize,
    qos: QoS,
    metrics: Arc<BenchMetrics>,
    running: Arc<AtomicBool>,
) {
    let client_id = format!("dev-bench-pub-{pub_id}");
    let client = MqttClient::new(&client_id);
    if let Err(e) = connect_with_timeout(&client, &client_id, &conn).await {
        tracing::warn!(client = %client_id, error = %e, "dev bench publisher could not connect");
        metrics.record_error(format!("{client_id}: connect: {e}"));
        return;
    }

    while running.load(Ordering::Relaxed) {
        let payload = stamped_payload(size, unix_nanos());
        match client.publish_qos(PUBSUB_TOPIC, payload, qos).await {
            Ok(_) => {
                metrics.messages_sent.fetch_add(1, Ordering::Relaxed);
            }
            Err(e) => {
                tracing::debug!(client = %client_id, error = %e, "dev bench publish failed");
                metrics.record_error(format!("{client_id}: publish: {e}"));
            }
        }
    }
    disconnect(&client, &client_id).await;
}

pub(super) async fn run_pubsub_benchmark(
    conn: &ConnectionArgs,
    run: &PubsubRun,
) -> Result<DevBenchResult, Box<dyn std::error::Error>> {
    let PubsubRun {
        publishers,
        subscribers,
        duration,
        size,
        qos,
    } = *run;
    if size < TIMESTAMP_BYTES {
        return Err(format!("--size must be at least {TIMESTAMP_BYTES} bytes, got {size}").into());
    }
    let qos_level = u8::from(qos);

    let metrics = Arc::new(BenchMetrics::default());
    let running = Arc::new(AtomicBool::new(true));

    println!(
        "\nRunning pub/sub benchmark: {publishers} pubs, {subscribers} subs, {duration}s, {size} bytes, QoS {qos_level}"
    );

    let sub_handles: Vec<_> = (0..subscribers)
        .map(|sub_id| {
            tokio::spawn(run_subscriber(
                conn.clone(),
                sub_id,
                qos,
                Arc::clone(&metrics),
                Arc::clone(&running),
            ))
        })
        .collect();

    tokio::time::sleep(Duration::from_millis(500)).await;

    let start_time = Instant::now();
    let pub_handles: Vec<_> = (0..publishers)
        .map(|pub_id| {
            tokio::spawn(run_publisher(
                conn.clone(),
                pub_id,
                size,
                qos,
                Arc::clone(&metrics),
                Arc::clone(&running),
            ))
        })
        .collect();

    tokio::time::sleep(Duration::from_secs(duration)).await;

    running.store(false, Ordering::Relaxed);
    tokio::time::sleep(Duration::from_millis(200)).await;

    for handle in pub_handles.iter().chain(&sub_handles) {
        handle.abort();
    }

    let elapsed = start_time.elapsed();
    let sent = metrics.messages_sent.load(Ordering::Relaxed);
    let errors = metrics.errors.load(Ordering::Relaxed);
    let first_error = metrics.first_error();
    if sent == 0 {
        return Err(format!(
            "no message was published ({errors} errors); first error: {}",
            first_error.as_deref().unwrap_or("none")
        )
        .into());
    }

    Ok(DevBenchResult {
        scenario: "pubsub".to_string(),
        timestamp: chrono_timestamp(),
        throughput: per_second(sent, elapsed),
        latency_p50_us: metrics.calculate_percentile(50) / 1000,
        latency_p95_us: metrics.calculate_percentile(95) / 1000,
        latency_p99_us: metrics.calculate_percentile(99) / 1000,
        completed: sent,
        errors,
        first_error,
        config: serde_json::json!({
            "publishers": publishers,
            "subscribers": subscribers,
            "duration_secs": duration,
            "size": size,
            "qos": qos_level
        }),
    })
}

pub(super) fn print_bench_result(result: &DevBenchResult) {
    println!("\n┌───────────────────────────────────────────┐");
    println!(
        "│        DEV BENCH RESULTS ({:>6})        │",
        result.scenario.to_uppercase()
    );
    println!("├───────────────────────────────────────────┤");
    println!("│ Completed:        {:>16} ops   │", result.completed);
    println!("│ Errors:           {:>16} ops   │", result.errors);
    println!("│ Throughput:       {:>16.0} ops/s │", result.throughput);
    println!("├───────────────────────────────────────────┤");
    println!("│ Latency p50:        {:>17} µs │", result.latency_p50_us);
    println!("│ Latency p95:        {:>17} µs │", result.latency_p95_us);
    println!("│ Latency p99:        {:>17} µs │", result.latency_p99_us);
    println!("└───────────────────────────────────────────┘");
    if let Some(first_error) = &result.first_error {
        println!("First error: {first_error}");
    }
}

pub(super) fn compare_with_baseline(
    current: &DevBenchResult,
    baseline_path: &std::path::Path,
) -> Result<(), Box<dyn std::error::Error>> {
    let baseline_json = std::fs::read_to_string(baseline_path)?;
    let baseline: DevBenchResult = serde_json::from_str(&baseline_json)?;

    let p50_delta = i128::from(current.latency_p50_us) - i128::from(baseline.latency_p50_us);
    let p95_delta = i128::from(current.latency_p95_us) - i128::from(baseline.latency_p95_us);
    let p99_delta = i128::from(current.latency_p99_us) - i128::from(baseline.latency_p99_us);

    println!("\n┌───────────────────────────────────────────┐");
    println!("│           COMPARISON TO BASELINE          │");
    println!("├───────────────────────────────────────────┤");
    if baseline.throughput > 0.0 {
        let throughput_delta =
            (current.throughput - baseline.throughput) / baseline.throughput * 100.0;
        println!("│ Throughput:          {throughput_delta:>+16.1}%  │");
    } else {
        println!("│ Throughput:     baseline had 0 ops/s, n/a │");
    }
    println!("│ Latency p50:         {p50_delta:>+16} µs │");
    println!("│ Latency p95:         {p95_delta:>+16} µs │");
    println!("│ Latency p99:         {p99_delta:>+16} µs │");
    println!("└───────────────────────────────────────────┘");

    Ok(())
}

pub(super) fn build_bench_args(scenario: &DevBenchScenario) -> Vec<String> {
    match scenario {
        DevBenchScenario::Pubsub {
            publishers,
            subscribers,
            duration,
            size,
            qos,
        } => vec![
            "bench".to_string(),
            "pubsub".to_string(),
            "--publishers".to_string(),
            publishers.to_string(),
            "--subscribers".to_string(),
            subscribers.to_string(),
            "--duration".to_string(),
            duration.to_string(),
            "--size".to_string(),
            size.to_string(),
            "--qos".to_string(),
            qos.to_string(),
        ],
        DevBenchScenario::Db {
            operations,
            concurrency,
            op,
        } => {
            let mut args = vec![
                "bench".to_string(),
                "db".to_string(),
                "--operations".to_string(),
                operations.to_string(),
                "--concurrency".to_string(),
                concurrency.to_string(),
                "--op".to_string(),
                op.as_str().to_string(),
            ];
            if matches!(op, DevDbOp::Get | DevDbOp::Update | DevDbOp::Delete) {
                args.extend(["--seed".to_string(), operations.to_string()]);
            }
            args
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{build_bench_args, per_second, sent_at, stamped_payload};
    use crate::cli_types::{DevBenchScenario, DevDbOp};
    use std::time::Duration;

    fn profile_db_args(op: DevDbOp) -> Vec<String> {
        build_bench_args(&DevBenchScenario::Db {
            operations: 40,
            concurrency: 2,
            op,
        })
    }

    #[test]
    fn profiled_reads_updates_and_deletes_seed_the_records_they_touch() {
        for op in [DevDbOp::Get, DevDbOp::Update, DevDbOp::Delete] {
            let args = profile_db_args(op);
            assert!(
                args.windows(2).any(|pair| pair == ["--seed", "40"]),
                "{args:?}"
            );
        }
        for op in [
            DevDbOp::Insert,
            DevDbOp::List,
            DevDbOp::Mixed,
            DevDbOp::Changefeed,
        ] {
            assert!(!profile_db_args(op).contains(&"--seed".to_string()));
        }
    }

    #[test]
    fn throughput_counts_beyond_u32() {
        let rate = per_second(5_000_000_000, Duration::from_secs(1));
        assert!((rate - 5_000_000_000.0).abs() < 1.0, "{rate}");
    }

    #[test]
    fn the_send_time_round_trips_through_the_payload() {
        let payload = stamped_payload(64, 1_234_567);
        assert_eq!(payload.len(), 64);
        assert_eq!(sent_at(&payload), Some(1_234_567));
        assert_eq!(sent_at(&payload[..4]), None);
    }
}
