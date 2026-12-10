// Copyright 2025-2026 LabOverWire. All rights reserved.
// SPDX-License-Identifier: AGPL-3.0-only

use super::protocol::{JsonDbOp, JsonDbRequest};
use super::{ClusterMessage, ClusterTransport, NodeController, NodeId, PartitionId};
use mqdb_core::types::MAX_LIST_RESULTS;
use std::collections::{BTreeSet, HashMap};
use tokio::sync::oneshot;

pub(crate) const UNIQUE_SCAN_TIMEOUT_MS: u64 = 10_000;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UniqueScanFailure {
    TooManyRecords,
    Refused(Vec<u8>),
    Unreachable(NodeId),
    TimedOut,
}

pub type UniqueScanResult = Result<Option<serde_json::Value>, UniqueScanFailure>;

pub(crate) struct PendingUniqueScan {
    field: String,
    awaiting: BTreeSet<NodeId>,
    started_at_ms: u64,
    holders: HashMap<Vec<u8>, String>,
    reply: oneshot::Sender<UniqueScanResult>,
}

#[derive(Default)]
pub(crate) struct UniqueScans {
    next_id: u64,
    pending: HashMap<u64, PendingUniqueScan>,
}

enum ScanProgress {
    Continue(PendingUniqueScan),
    Done(PendingUniqueScan, UniqueScanResult),
}

impl PendingUniqueScan {
    fn absorb(mut self, payload: &[u8]) -> ScanProgress {
        let Some(items) = serde_json::from_slice::<serde_json::Value>(payload)
            .ok()
            .and_then(|parsed| parsed.get("data").and_then(|d| d.as_array()).cloned())
        else {
            return ScanProgress::Done(self, Err(UniqueScanFailure::Refused(payload.to_vec())));
        };
        if items.len() >= MAX_LIST_RESULTS {
            return ScanProgress::Done(self, Err(UniqueScanFailure::TooManyRecords));
        }
        for item in &items {
            let (Some(id), Some(value)) = (
                item.get("id").and_then(serde_json::Value::as_str),
                item.get("data").and_then(|data| data.get(&self.field)),
            ) else {
                continue;
            };
            let encoded = serde_json::to_vec(value).unwrap_or_default();
            match self.holders.get(&encoded) {
                Some(holder) if holder != id => {
                    let duplicate = value.clone();
                    return ScanProgress::Done(self, Ok(Some(duplicate)));
                }
                Some(_) => {}
                None => {
                    self.holders.insert(encoded, id.to_string());
                }
            }
        }
        if self.awaiting.is_empty() {
            ScanProgress::Done(self, Ok(None))
        } else {
            ScanProgress::Continue(self)
        }
    }

    fn finish(self, result: UniqueScanResult) {
        if self.reply.send(result).is_err() {
            tracing::debug!(field = %self.field, "unique scan finished after its caller left");
        }
    }
}

impl UniqueScans {
    fn allocate_id(&mut self) -> u64 {
        self.next_id += 1;
        self.next_id
    }

    fn expire(&mut self, now_ms: u64) {
        let stale: Vec<u64> = self
            .pending
            .iter()
            .filter(|(_, scan)| now_ms.saturating_sub(scan.started_at_ms) > UNIQUE_SCAN_TIMEOUT_MS)
            .map(|(id, _)| *id)
            .collect();
        for id in stale {
            if let Some(scan) = self.pending.remove(&id) {
                tracing::warn!(
                    scan_id = id,
                    field = %scan.field,
                    awaiting = scan.awaiting.len(),
                    "unique scan timed out"
                );
                scan.finish(Err(UniqueScanFailure::TimedOut));
            }
        }
    }
}

impl<T: ClusterTransport> NodeController<T> {
    fn unique_scan_topic_prefix(&self) -> String {
        format!("_mqdb/unique_scan/{}/", self.node_id.get())
    }

    fn unique_scan_targets(&self) -> BTreeSet<NodeId> {
        PartitionId::all()
            .filter_map(|partition| self.partition_map.primary(partition))
            .chain(self.heartbeat.alive_nodes())
            .filter(|node| *node != self.node_id)
            .collect()
    }

    pub(crate) async fn start_unique_scan(
        &mut self,
        entity: &str,
        field: &str,
    ) -> oneshot::Receiver<UniqueScanResult> {
        let now_ms = Self::current_time_ms();
        self.unique_scans.expire(now_ms);
        let (reply, receiver) = oneshot::channel();
        let scan = PendingUniqueScan {
            field: field.to_string(),
            awaiting: self.unique_scan_targets(),
            started_at_ms: now_ms,
            holders: HashMap::new(),
            reply,
        };
        let scan = match scan.absorb(&self.handle_json_list_local(entity, b"")) {
            ScanProgress::Continue(scan) => scan,
            ScanProgress::Done(scan, result) => {
                scan.finish(result);
                return receiver;
            }
        };
        let scan_id = self.unique_scans.allocate_id();
        let response_topic = format!("{}{scan_id}", self.unique_scan_topic_prefix());
        let targets: Vec<NodeId> = scan.awaiting.iter().copied().collect();
        self.unique_scans.pending.insert(scan_id, scan);
        for target in targets {
            let request = JsonDbRequest {
                request_id: scan_id,
                op: JsonDbOp::List,
                entity: entity.to_string(),
                id: None,
                payload: Vec::new(),
                response_topic: response_topic.clone(),
                correlation_data: None,
                sender: None,
                client_id: None,
                requested_owner: None,
            };
            let message = ClusterMessage::JsonDbRequest {
                partition: PartitionId::ZERO,
                request,
            };
            if let Err(error) = self.transport.send(target, message).await {
                tracing::warn!(to = target.get(), %error, "unique scan request not sent");
                if let Some(scan) = self.unique_scans.pending.remove(&scan_id) {
                    scan.finish(Err(UniqueScanFailure::Unreachable(target)));
                }
                break;
            }
        }
        receiver
    }

    pub(crate) fn handle_unique_scan_response(
        &mut self,
        from: NodeId,
        response_topic: &str,
        payload: &[u8],
    ) -> bool {
        let Some(scan_id) = response_topic
            .strip_prefix(&self.unique_scan_topic_prefix())
            .and_then(|id| id.parse::<u64>().ok())
        else {
            return false;
        };
        let Some(mut scan) = self.unique_scans.pending.remove(&scan_id) else {
            tracing::debug!(scan_id, "unique scan response for a finished scan");
            return true;
        };
        if !scan.awaiting.remove(&from) {
            self.unique_scans.pending.insert(scan_id, scan);
            return true;
        }
        match scan.absorb(payload) {
            ScanProgress::Continue(scan) => {
                self.unique_scans.pending.insert(scan_id, scan);
            }
            ScanProgress::Done(scan, result) => scan.finish(result),
        }
        true
    }
}
