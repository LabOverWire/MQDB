// Copyright 2025-2026 LabOverWire. All rights reserved.
// SPDX-License-Identifier: AGPL-3.0-only

use super::protocol::{JsonDbOp, JsonDbRequest};
use super::{ClusterMessage, ClusterTransport, NodeController, NodeId, PartitionId};
use mqdb_core::partition::NUM_PARTITIONS;
use mqdb_core::types::MAX_LIST_RESULTS;
use std::collections::{BTreeSet, HashMap};
use tokio::sync::oneshot;

pub(crate) const UNIQUE_SCAN_TIMEOUT_MS: u64 = 10_000;
pub(crate) const PRIMARY_ONLY_LIST: &[u8] = br#"{"primary_only":true}"#;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UniqueScanFailure {
    TooManyRecords,
    Unreachable(NodeId),
    Unanswered(PartitionId),
    TimedOut,
}

pub type UniqueScanResult = Result<Option<serde_json::Value>, UniqueScanFailure>;

pub(crate) struct UniqueScan {
    pub(crate) id: u64,
    pub(crate) result: oneshot::Receiver<UniqueScanResult>,
}

pub(crate) struct PendingUniqueScan {
    field: String,
    awaiting: BTreeSet<NodeId>,
    answered: [bool; NUM_PARTITIONS as usize],
    holders: HashMap<Vec<u8>, String>,
    reply: oneshot::Sender<UniqueScanResult>,
}

#[derive(Default)]
pub(crate) struct UniqueScans {
    next_id: u64,
    pub(super) pending: HashMap<u64, PendingUniqueScan>,
}

enum ScanProgress {
    Continue(PendingUniqueScan),
    Done(PendingUniqueScan, UniqueScanResult),
}

struct PrimaryOnlyList {
    items: Vec<serde_json::Value>,
    partitions: Vec<serde_json::Value>,
}

impl PrimaryOnlyList {
    fn parse(payload: &[u8]) -> Option<Self> {
        let serde_json::Value::Object(mut reply) = serde_json::from_slice(payload).ok()? else {
            return None;
        };
        match (reply.remove("data"), reply.remove("primary_partitions")) {
            (Some(serde_json::Value::Array(items)), Some(serde_json::Value::Array(partitions))) => {
                Some(Self { items, partitions })
            }
            _ => None,
        }
    }
}

impl PendingUniqueScan {
    fn absorb(mut self, reply: &PrimaryOnlyList) -> ScanProgress {
        if reply.items.len() >= MAX_LIST_RESULTS {
            return ScanProgress::Done(self, Err(UniqueScanFailure::TooManyRecords));
        }
        let partitions = reply
            .partitions
            .iter()
            .filter_map(serde_json::Value::as_u64);
        for partition in partitions {
            if let Some(answered) = usize::try_from(partition)
                .ok()
                .and_then(|index| self.answered.get_mut(index))
            {
                *answered = true;
            }
        }
        for item in &reply.items {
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
        if !self.awaiting.is_empty() {
            return ScanProgress::Continue(self);
        }
        let unanswered =
            PartitionId::all().find(|partition| !self.answered[usize::from(partition.get())]);
        match unanswered {
            Some(partition) => {
                ScanProgress::Done(self, Err(UniqueScanFailure::Unanswered(partition)))
            }
            None => ScanProgress::Done(self, Ok(None)),
        }
    }

    fn finish(self, result: UniqueScanResult) {
        if self.reply.send(result).is_err() {
            tracing::debug!(field = %self.field, "unique scan finished after its caller left");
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

    pub(crate) async fn start_unique_scan(&mut self, entity: &str, field: &str) -> UniqueScan {
        self.unique_scans.next_id += 1;
        let scan_id = self.unique_scans.next_id;
        let (reply, result) = oneshot::channel();
        let scan = PendingUniqueScan {
            field: field.to_string(),
            awaiting: self.unique_scan_targets(),
            answered: [false; NUM_PARTITIONS as usize],
            holders: HashMap::new(),
            reply,
        };
        let local = PrimaryOnlyList::parse(&self.handle_json_list_local(entity, PRIMARY_ONLY_LIST))
            .unwrap_or(PrimaryOnlyList {
                items: Vec::new(),
                partitions: Vec::new(),
            });
        let scan = match scan.absorb(&local) {
            ScanProgress::Continue(scan) => scan,
            ScanProgress::Done(scan, outcome) => {
                scan.finish(outcome);
                return UniqueScan {
                    id: scan_id,
                    result,
                };
            }
        };
        let response_topic = format!("{}{scan_id}", self.unique_scan_topic_prefix());
        let targets: Vec<NodeId> = scan.awaiting.iter().copied().collect();
        self.unique_scans.pending.insert(scan_id, scan);
        for target in targets {
            let request = JsonDbRequest {
                request_id: scan_id,
                op: JsonDbOp::List,
                entity: entity.to_string(),
                id: None,
                payload: PRIMARY_ONLY_LIST.to_vec(),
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
        UniqueScan {
            id: scan_id,
            result,
        }
    }

    pub(crate) fn abandon_unique_scan(&mut self, scan_id: u64) {
        if let Some(scan) = self.unique_scans.pending.remove(&scan_id) {
            tracing::warn!(
                scan_id,
                field = %scan.field,
                awaiting = scan.awaiting.len(),
                "unique scan timed out"
            );
        }
    }

    pub(crate) fn handle_unique_scan_response(
        &mut self,
        from: NodeId,
        response_topic: &str,
        payload: &[u8],
    ) -> bool {
        let Some(scan_id) = response_topic.strip_prefix(&self.unique_scan_topic_prefix()) else {
            return false;
        };
        let answer = scan_id.parse::<u64>().ok().and_then(|scan_id| {
            let awaited = self
                .unique_scans
                .pending
                .get(&scan_id)
                .is_some_and(|scan| scan.awaiting.contains(&from));
            awaited
                .then(|| PrimaryOnlyList::parse(payload))
                .flatten()
                .map(|reply| (scan_id, reply))
        });
        match answer {
            Some((scan_id, reply)) => self.absorb_scan_answer(scan_id, from, &reply),
            None => tracing::debug!(
                from = ?from,
                response_topic,
                "dropped a reply on a unique scan topic that answers no pending scan"
            ),
        }
        true
    }

    fn absorb_scan_answer(&mut self, scan_id: u64, from: NodeId, reply: &PrimaryOnlyList) {
        let Some(mut scan) = self.unique_scans.pending.remove(&scan_id) else {
            return;
        };
        scan.awaiting.remove(&from);
        match scan.absorb(reply) {
            ScanProgress::Continue(scan) => {
                self.unique_scans.pending.insert(scan_id, scan);
            }
            ScanProgress::Done(scan, result) => scan.finish(result),
        }
    }
}
