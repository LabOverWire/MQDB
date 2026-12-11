// Copyright 2025-2026 LabOverWire. All rights reserved.
// SPDX-License-Identifier: AGPL-3.0-only

use std::collections::HashSet;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use mqtt5::client::MqttClient;
use serde_json::{Value, json};

use super::common::{BenchDbArgs, wait_for_broker_ready};
use super::reply::{
    add_constraint, as_f64, disconnect, extract_event_id, nanos_since, percentiles_us,
    refuse_cleanup, request,
};
use crate::cli_types::{ConnectionArgs, OutputFormat};
use crate::common::connect_with_timeout;

const CREATE_TIMEOUT: Duration = Duration::from_secs(5);
const DELETE_TIMEOUT: Duration = Duration::from_secs(30);
const ADMIN_TIMEOUT: Duration = Duration::from_secs(5);
const CASCADE_WAIT: Duration = Duration::from_mins(1);
const DELETE: &str = "delete";
const SUBSCRIBE_SETTLE: Duration = Duration::from_millis(200);

#[derive(Default)]
struct Totals {
    delete_latencies_ns: Mutex<Vec<u64>>,
    propagation_latencies_ns: Mutex<Vec<u64>>,
    events_received: AtomicU64,
    events_missing: AtomicU64,
}

struct Cascade {
    conn: ConnectionArgs,
    parent_entity: String,
    child_entity: String,
    children: u64,
    setup: MqttClient,
    bench_start: Instant,
    totals: Arc<Totals>,
}

struct Watch {
    pending: Arc<Mutex<HashSet<String>>>,
    delete_sent_ns: Arc<Mutex<Option<u64>>>,
    done: flume::Receiver<()>,
}

impl Cascade {
    async fn create(&self, entity: &str, record: &Value) -> Result<(), String> {
        let topic = format!("$DB/{entity}/create");
        request(&self.setup, &topic, record, CREATE_TIMEOUT)
            .await
            .map(drop)
            .map_err(|e| format!("setup create on {entity}: {e}"))
    }

    async fn delete_parent(&self, parent_id: &str) -> Result<(), String> {
        let topic = format!("$DB/{}/{parent_id}/delete", self.parent_entity);
        request(&self.setup, &topic, &json!({}), DELETE_TIMEOUT)
            .await
            .map(drop)
            .map_err(|e| format!("delete {}/{parent_id}: {e}", self.parent_entity))
    }

    async fn create_family(&self, run: u64) -> Result<(String, Vec<String>), String> {
        let parent_id = format!("parent-{run}-{}", uuid::Uuid::new_v4());
        self.create(&self.parent_entity, &json!({ "id": parent_id }))
            .await?;
        let mut child_ids = Vec::new();
        for seq in 0..self.children {
            let child_id = format!("child-{run}-{seq}-{}", uuid::Uuid::new_v4());
            let record = json!({
                "id": child_id,
                "parent_id": parent_id,
                "seq": seq,
            });
            self.create(&self.child_entity, &record).await?;
            child_ids.push(child_id);
        }
        Ok((parent_id, child_ids))
    }

    async fn watch(
        &self,
        subscriber: &MqttClient,
        events_topic: &str,
        child_ids: Vec<String>,
    ) -> Result<Watch, String> {
        let pending = Arc::new(Mutex::new(child_ids.into_iter().collect::<HashSet<_>>()));
        let delete_sent_ns = Arc::new(Mutex::new(None));
        let (done_tx, done) = flume::bounded::<()>(1);
        let pending_sub = Arc::clone(&pending);
        let delete_sent_sub = Arc::clone(&delete_sent_ns);
        let totals = Arc::clone(&self.totals);
        let bench_start = self.bench_start;
        subscriber
            .subscribe(events_topic, move |msg| {
                let recv_ns = nanos_since(bench_start);
                let Ok(payload) = serde_json::from_slice::<Value>(&msg.payload) else {
                    return;
                };
                if !is_delete_event(&payload) {
                    return;
                }
                let Some(id) = extract_event_id(&payload) else {
                    return;
                };
                let Some(remaining) = pending_sub
                    .lock()
                    .ok()
                    .and_then(|mut set| set.remove(&id).then_some(set.len()))
                else {
                    return;
                };
                if let Some(sent_ns) = delete_sent_sub.lock().ok().and_then(|guard| *guard)
                    && let Ok(mut latencies) = totals.propagation_latencies_ns.lock()
                {
                    latencies.push(recv_ns.saturating_sub(sent_ns));
                }
                totals.events_received.fetch_add(1, Ordering::Relaxed);
                if remaining == 0
                    && let Err(e) = done_tx.try_send(())
                {
                    tracing::debug!(error = %e, "cascade completion already signalled");
                }
            })
            .await
            .map_err(|e| format!("subscribe {events_topic}: {e}"))?;
        Ok(Watch {
            pending,
            delete_sent_ns,
            done,
        })
    }

    async fn run_once(&self, run: u64) -> Result<(), String> {
        let (parent_id, child_ids) = self.create_family(run).await?;

        let subscriber_id = format!("bench-cascade-sub-{run}-{}", uuid::Uuid::new_v4());
        let subscriber = MqttClient::new(subscriber_id.clone());
        connect_with_timeout(&subscriber, &subscriber_id, &self.conn)
            .await
            .map_err(|e| format!("{subscriber_id}: connect: {e}"))?;
        let events_topic = format!("$DB/{}/events/#", self.child_entity);
        let outcome = self
            .measure_delete(&subscriber, &events_topic, &parent_id, child_ids)
            .await;
        if let Err(e) = subscriber.unsubscribe(&events_topic).await {
            tracing::debug!(error = %e, "unsubscribe from cascade events");
        }
        disconnect(&subscriber).await;
        outcome
    }

    async fn measure_delete(
        &self,
        subscriber: &MqttClient,
        events_topic: &str,
        parent_id: &str,
        child_ids: Vec<String>,
    ) -> Result<(), String> {
        let watch = self.watch(subscriber, events_topic, child_ids).await?;
        tokio::time::sleep(SUBSCRIBE_SETTLE).await;

        let delete_start = Instant::now();
        if let Ok(mut sent) = watch.delete_sent_ns.lock() {
            *sent = Some(nanos_since(self.bench_start));
        }
        self.delete_parent(parent_id).await?;
        let delete_ns = nanos_since(delete_start);
        if let Ok(mut latencies) = self.totals.delete_latencies_ns.lock() {
            latencies.push(delete_ns);
        }

        if tokio::time::timeout(CASCADE_WAIT, watch.done.recv_async())
            .await
            .is_err()
        {
            let remaining = watch
                .pending
                .lock()
                .map_or(0, |mut set| std::mem::take(&mut *set).len());
            self.totals.events_missing.fetch_add(
                u64::try_from(remaining).unwrap_or(u64::MAX),
                Ordering::Relaxed,
            );
        }
        Ok(())
    }
}

pub(crate) async fn cmd_bench_db_cascade(
    args: BenchDbArgs,
    children: u64,
    runs: u64,
) -> Result<(), Box<dyn std::error::Error>> {
    refuse_cleanup(&args, "--op cascade")?;
    if runs == 0 {
        return Err("--runs must be at least 1".into());
    }
    if children == 0 {
        return Err("--children must be at least 1".into());
    }
    wait_for_broker_ready(&args.conn, 30).await?;

    let parent_entity = format!("{}_parent", args.entity);
    let child_entity = format!("{}_child", args.entity);

    println!(
        "Cascade benchmark: children={children}, runs={runs}, parent={parent_entity}, child={child_entity}"
    );

    register_fk_cascade(&args.conn, &parent_entity, &child_entity).await?;

    let setup_id = format!("bench-cascade-setup-{}", uuid::Uuid::new_v4());
    let setup = MqttClient::new(setup_id.clone());
    connect_with_timeout(&setup, &setup_id, &args.conn).await?;

    let cascade = Cascade {
        conn: args.conn.clone(),
        parent_entity,
        child_entity,
        children,
        setup,
        bench_start: Instant::now(),
        totals: Arc::new(Totals::default()),
    };

    let mut outcome = Ok(());
    for run in 0..runs {
        outcome = cascade.run_once(run).await;
        if outcome.is_err() {
            break;
        }
    }
    disconnect(&cascade.setup).await;
    outcome?;

    print_results(&args, children, runs, &cascade)?;
    Ok(())
}

fn print_results(
    args: &BenchDbArgs,
    children: u64,
    runs: u64,
    cascade: &Cascade,
) -> Result<(), serde_json::Error> {
    let elapsed = cascade.bench_start.elapsed().as_secs_f64();
    let totals = &cascade.totals;
    let events_total = totals.events_received.load(Ordering::Relaxed);
    let missing_total = totals.events_missing.load(Ordering::Relaxed);
    let expected_events = runs.saturating_mul(children);
    let [dp50, dp95, dp99] = percentiles_us(&totals.delete_latencies_ns);
    let [pp50, pp95, pp99] = percentiles_us(&totals.propagation_latencies_ns);

    if matches!(args.format, OutputFormat::Json) {
        let result = json!({
            "op": "cascade",
            "runs": runs,
            "children_per_run": children,
            "expected_events": expected_events,
            "events_received": events_total,
            "events_missing": missing_total,
            "duration_secs": elapsed,
            "delete_latency_p50_us": dp50,
            "delete_latency_p95_us": dp95,
            "delete_latency_p99_us": dp99,
            "propagation_latency_p50_us": pp50,
            "propagation_latency_p95_us": pp95,
            "propagation_latency_p99_us": pp99,
            "throughput_events_sec": as_f64(events_total) / elapsed,
            "config": {
                "operations": expected_events,
                "concurrency": 1,
                "op": "cascade",
                "children": children,
                "runs": runs,
            }
        });
        println!("{}", serde_json::to_string_pretty(&result)?);
        return Ok(());
    }

    println!("\n┌───────────────────────────────────────────┐");
    println!("│          CASCADE BENCHMARK                │");
    println!("├───────────────────────────────────────────┤");
    println!("│ Runs:               {runs:>20} │");
    println!("│ Children/run:       {children:>20} │");
    println!("│ Events received:    {events_total:>20} │");
    println!("│ Events missing:     {missing_total:>20} │");
    println!("├───────────────────────────────────────────┤");
    println!("│ Delete p50:         {dp50:>17} µs │");
    println!("│ Delete p95:         {dp95:>17} µs │");
    println!("│ Propagation p50:    {pp50:>17} µs │");
    println!("│ Propagation p95:    {pp95:>17} µs │");
    println!("└───────────────────────────────────────────┘");
    Ok(())
}

async fn register_fk_cascade(
    conn: &ConnectionArgs,
    parent_entity: &str,
    child_entity: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    let client_id = format!("bench-cascade-admin-{}", uuid::Uuid::new_v4());
    let client = MqttClient::new(client_id.clone());
    connect_with_timeout(&client, &client_id, conn).await?;
    let definition = json!({
        "type": "foreign_key",
        "name": format!("fk_{child_entity}_parent_id"),
        "field": "parent_id",
        "target_entity": parent_entity,
        "target_field": "id",
        "on_delete": "cascade"
    });
    let outcome = add_constraint(&client, child_entity, &definition, ADMIN_TIMEOUT).await;
    disconnect(&client).await;
    Ok(outcome?)
}

fn is_delete_event(payload: &Value) -> bool {
    payload
        .get("operation")
        .and_then(Value::as_str)
        .is_some_and(|operation| operation.eq_ignore_ascii_case(DELETE))
}

#[cfg(test)]
mod tests {
    use super::is_delete_event;

    #[test]
    fn delete_events_are_recognised_from_mqdb_and_the_baseline_bridge() {
        assert!(is_delete_event(
            &serde_json::json!({"operation": "Delete", "id": "c1"})
        ));
        assert!(is_delete_event(
            &serde_json::json!({"operation": "delete", "id": "c1"})
        ));
        assert!(!is_delete_event(
            &serde_json::json!({"operation": "Create", "id": "c1"})
        ));
        assert!(!is_delete_event(&serde_json::json!({"id": "c1"})));
    }
}
