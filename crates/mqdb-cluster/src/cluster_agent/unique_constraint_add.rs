// Copyright 2025-2026 LabOverWire. All rights reserved.
// SPDX-License-Identifier: AGPL-3.0-only

use super::{ClusterTransportKind, ClusteredAgent};
use crate::cluster::db::ClusterConstraint;
use crate::cluster::node_controller::NodeController;
use crate::cluster::node_controller::unique_scan::{
    UNIQUE_SCAN_TIMEOUT_MS, UniqueScan, UniqueScanFailure,
};
use mqdb_agent::response_limit::{ReplyKind, publish_reply};
use mqdb_core::transport::{ErrorCode, Response};
use mqdb_core::types::MAX_LIST_RESULTS;
use serde_json::Value;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::RwLock;

pub(super) enum AdminReply {
    Ready(Response),
    AfterScan(PendingUniqueAdd),
}

pub(super) struct PendingUniqueAdd {
    controller: Arc<RwLock<NodeController<ClusterTransportKind>>>,
    constraint: ClusterConstraint,
    scan: UniqueScan,
}

impl PendingUniqueAdd {
    pub(super) fn new(
        controller: Arc<RwLock<NodeController<ClusterTransportKind>>>,
        constraint: ClusterConstraint,
        scan: UniqueScan,
    ) -> Self {
        Self {
            controller,
            constraint,
            scan,
        }
    }

    pub(super) async fn finish(self) -> Response {
        let scanned = tokio::time::timeout(
            Duration::from_millis(UNIQUE_SCAN_TIMEOUT_MS),
            self.scan.result,
        )
        .await;
        let result = match scanned {
            Ok(Ok(result)) => result,
            Ok(Err(_)) => Err(UniqueScanFailure::TimedOut),
            Err(_) => {
                self.controller
                    .write()
                    .await
                    .abandon_unique_scan(self.scan.id);
                Err(UniqueScanFailure::TimedOut)
            }
        };
        match result {
            Ok(None) => {
                let mut ctrl = self.controller.write().await;
                ClusteredAgent::constraint_add_response(
                    ctrl.constraint_add(&self.constraint).await,
                    "constraint added",
                )
            }
            Ok(Some(value)) => duplicate_response(&self.constraint, &value),
            Err(failure) => scan_failure_response(&self.constraint, &failure),
        }
    }
}

fn duplicate_response(constraint: &ClusterConstraint, value: &Value) -> Response {
    let value = match value {
        Value::String(text) => text.clone(),
        other => other.to_string(),
    };
    let violation = mqdb_core::Error::UniqueViolation {
        entity: constraint.entity_str().to_string(),
        field: constraint.field_str().to_string(),
        value,
    };
    Response::error(ErrorCode::BadRequest, violation.to_string())
}

fn scan_failure_response(constraint: &ClusterConstraint, failure: &UniqueScanFailure) -> Response {
    let entity = constraint.entity_str();
    match failure {
        UniqueScanFailure::TooManyRecords => Response::error(
            ErrorCode::PayloadTooLarge,
            format!(
                "cannot check {entity} for duplicate values: a node holds {MAX_LIST_RESULTS} or more records"
            ),
        ),
        UniqueScanFailure::Refused(payload) => {
            let refusal: Value = serde_json::from_slice(payload).unwrap_or(Value::Null);
            let code = match refusal.get("code").and_then(Value::as_u64) {
                Some(413) => ErrorCode::PayloadTooLarge,
                _ => ErrorCode::Internal,
            };
            let reason = refusal
                .get("message")
                .and_then(Value::as_str)
                .unwrap_or("unreadable reply");
            Response::error(
                code,
                format!("cannot check {entity} for duplicate values: a node refused ({reason})"),
            )
        }
        UniqueScanFailure::Unreachable(node) => Response::error(
            ErrorCode::Internal,
            format!(
                "cannot check {entity} for duplicate values: node {} is unreachable",
                node.get()
            ),
        ),
        UniqueScanFailure::Unanswered(partition) => Response::error(
            ErrorCode::Internal,
            format!(
                "cannot check {entity} for duplicate values: no node answered as primary of partition {}",
                partition.get()
            ),
        ),
        UniqueScanFailure::TimedOut => Response::error(
            ErrorCode::Internal,
            format!("cannot check {entity} for duplicate values: a node did not answer in time"),
        ),
    }
}

pub(super) async fn publish_admin_reply(
    client: &mqtt5::client::MqttClient,
    response_topic: &str,
    correlation_data: Option<Vec<u8>>,
    kind: ReplyKind,
    response: &Response,
) {
    let payload = serde_json::to_vec(response).unwrap_or_default();
    let options = mqtt5::PublishOptions {
        properties: mqtt5::types::PublishProperties {
            correlation_data,
            ..Default::default()
        },
        ..Default::default()
    };
    publish_reply(client, response_topic, payload, options, kind).await;
}
