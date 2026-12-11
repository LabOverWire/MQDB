// Copyright 2025-2026 LabOverWire. All rights reserved.
// SPDX-License-Identifier: AGPL-3.0-only

use std::fmt;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use mqdb_core::Response;
use mqtt5::client::MqttClient;
use mqtt5::types::{PublishOptions, PublishProperties};
use serde_json::Value;

use super::common::BenchDbArgs;

const CONFLICT: u16 = 409;
const UNIQUE_VIOLATION: &str = "unique constraint violation";
const CONSTRAINT_EXISTS: &str = "constraint already exists";

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum ReplyError {
    Rejected { code: u16, message: String },
    Failed(String),
}

impl ReplyError {
    pub(super) fn is_unique_violation(&self) -> bool {
        matches!(self, Self::Rejected { message, .. } if message.starts_with(UNIQUE_VIOLATION))
    }

    pub(super) fn is_existing_constraint(&self) -> bool {
        matches!(self, Self::Rejected { code: CONFLICT, message } if message == CONSTRAINT_EXISTS)
    }
}

impl fmt::Display for ReplyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Rejected { code, message } => write!(f, "{code} {message}"),
            Self::Failed(message) => f.write_str(message),
        }
    }
}

pub(super) fn parse_reply(payload: &[u8]) -> Result<Value, ReplyError> {
    match serde_json::from_slice::<Response>(payload) {
        Ok(Response::Ok { data }) => Ok(data),
        Ok(Response::Error { code, message }) => Err(ReplyError::Rejected { code, message }),
        Err(e) => Err(ReplyError::Failed(format!(
            "unreadable reply ({e}): {}",
            String::from_utf8_lossy(payload)
        ))),
    }
}

pub(super) async fn request_timed(
    client: &MqttClient,
    topic: &str,
    payload: &Value,
    timeout: Duration,
) -> (Result<Value, ReplyError>, Duration) {
    let response_topic = format!("bench-reply/{}", uuid::Uuid::new_v4());
    let (tx, rx) = flume::bounded::<Vec<u8>>(1);
    if let Err(e) = client
        .subscribe(&response_topic, move |msg| {
            if let Err(e) = tx.try_send(msg.payload.clone()) {
                tracing::debug!(error = %e, "drop an extra bench reply");
            }
        })
        .await
    {
        return (
            Err(ReplyError::Failed(format!(
                "{topic}: subscribe for the reply: {e}"
            ))),
            Duration::ZERO,
        );
    }
    let opts = PublishOptions {
        properties: PublishProperties {
            response_topic: Some(response_topic.clone()),
            ..Default::default()
        },
        ..Default::default()
    };
    let started = Instant::now();
    let outcome = match serde_json::to_vec(payload) {
        Err(e) => Err(ReplyError::Failed(format!("{topic}: encode: {e}"))),
        Ok(body) => match client.publish_with_options(topic, body, opts).await {
            Err(e) => Err(ReplyError::Failed(format!("{topic}: publish: {e}"))),
            Ok(_) => match tokio::time::timeout(timeout, rx.recv_async()).await {
                Ok(Ok(reply)) => parse_reply(&reply),
                Ok(Err(e)) => Err(ReplyError::Failed(format!("{topic}: reply channel: {e}"))),
                Err(_) => Err(ReplyError::Failed(format!(
                    "{topic}: no reply within {}s",
                    timeout.as_secs()
                ))),
            },
        },
    };
    let elapsed = started.elapsed();
    if let Err(e) = client.unsubscribe(&response_topic).await {
        tracing::debug!(error = %e, "unsubscribe from the bench reply topic");
    }
    (outcome, elapsed)
}

pub(super) async fn request(
    client: &MqttClient,
    topic: &str,
    payload: &Value,
    timeout: Duration,
) -> Result<Value, ReplyError> {
    request_timed(client, topic, payload, timeout).await.0
}

pub(super) async fn add_constraint(
    client: &MqttClient,
    entity: &str,
    definition: &Value,
    timeout: Duration,
) -> Result<(), String> {
    let topic = format!("$DB/_admin/constraint/{entity}/add");
    match request(client, &topic, definition, timeout).await {
        Ok(_) => Ok(()),
        Err(e) if e.is_existing_constraint() => Ok(()),
        Err(e) => Err(format!("add the constraint on {entity}: {e}")),
    }
}

pub(super) async fn disconnect(client: &MqttClient) {
    if let Err(e) = client.disconnect().await {
        tracing::debug!(error = %e, "bench disconnect failed");
    }
}

pub(super) fn refuse_cleanup(args: &BenchDbArgs, mode: &str) -> Result<(), String> {
    if args.cleanup {
        return Err(format!(
            "--cleanup is not supported by {mode}; run it against a fresh database or entity instead"
        ));
    }
    Ok(())
}

#[derive(Default)]
pub(super) struct FirstError(Mutex<Option<String>>);

impl FirstError {
    pub(super) fn record(&self, error: String) {
        if let Ok(mut first) = self.0.lock() {
            first.get_or_insert(error);
        }
    }

    pub(super) fn get(&self) -> Option<String> {
        self.0.lock().ok().and_then(|first| first.clone())
    }
}

pub(super) fn extract_event_id(payload: &Value) -> Option<String> {
    payload
        .get("id")
        .and_then(Value::as_str)
        .or_else(|| payload.get("data")?.get("id")?.as_str())
        .or_else(|| payload.get("record_id")?.as_str())
        .map(String::from)
}

pub(super) fn nanos_since(start: Instant) -> u64 {
    u64::try_from(start.elapsed().as_nanos()).unwrap_or(u64::MAX)
}

pub(super) fn as_f64(count: u64) -> f64 {
    let high = u32::try_from(count >> 32).unwrap_or(u32::MAX);
    let low = u32::try_from(count & u64::from(u32::MAX)).unwrap_or(u32::MAX);
    f64::from(high) * 4_294_967_296.0 + f64::from(low)
}

pub(super) fn percentile_of_sorted<T: Copy + Default>(sorted: &[T], percent: usize) -> T {
    let idx = sorted.len() * percent / 100;
    sorted
        .get(idx.min(sorted.len().saturating_sub(1)))
        .copied()
        .unwrap_or_default()
}

pub(super) fn percentiles_us(latencies_ns: &Mutex<Vec<u64>>) -> [u64; 3] {
    latencies_ns.lock().map_or([0; 3], |mut latencies| {
        latencies.sort_unstable();
        [50, 95, 99].map(|percent| percentile_of_sorted(&latencies, percent) / 1000)
    })
}

#[cfg(test)]
mod tests {
    use super::{ReplyError, as_f64, parse_reply, percentile_of_sorted};

    #[test]
    fn a_unique_reply_is_a_unique_violation_whatever_its_code() {
        let agent = parse_reply(
            br#"{"status":"error","code":409,"message":"unique constraint violation: e.f"}"#,
        );
        let cluster = parse_reply(
            br#"{"status":"error","code":409,"message":"unique constraint violation on field 'f'"}"#,
        );
        let baseline_bridge = parse_reply(
            br#"{"status":"error","code":500,"message":"unique constraint violation"}"#,
        );
        let foreign_key =
            parse_reply(br#"{"status":"error","code":409,"message":"foreign key violation: e.f"}"#);
        let schema = parse_reply(
            br#"{"status":"error","code":400,"message":"schema validation failed: missing - required"}"#,
        );
        assert!(agent.is_err_and(|e| e.is_unique_violation()));
        assert!(cluster.is_err_and(|e| e.is_unique_violation()));
        assert!(baseline_bridge.is_err_and(|e| e.is_unique_violation()));
        assert!(foreign_key.is_err_and(|e| !e.is_unique_violation()));
        assert!(schema.is_err_and(|e| !e.is_unique_violation()));
    }

    #[test]
    fn ok_replies_carry_their_data_and_others_are_errors() {
        assert_eq!(
            parse_reply(br#"{"status":"ok","data":{"id":"a"}}"#),
            Ok(serde_json::json!({"id": "a"}))
        );
        assert!(matches!(
            parse_reply(b"not json"),
            Err(ReplyError::Failed(_))
        ));
        assert!(
            parse_reply(br#"{"status":"error","code":409,"message":"constraint already exists"}"#)
                .is_err_and(|e| e.is_existing_constraint())
        );
    }

    #[test]
    fn percentiles_and_counts_need_no_casts() {
        assert_eq!(percentile_of_sorted::<u64>(&[], 50), 0);
        assert_eq!(percentile_of_sorted(&[1u64, 2, 3, 4], 50), 3);
        assert_eq!(percentile_of_sorted(&[1u64, 2, 3, 4], 99), 4);
        assert!((as_f64(u64::from(u32::MAX) + 2) - 4_294_967_297.0).abs() < f64::EPSILON);
    }
}
