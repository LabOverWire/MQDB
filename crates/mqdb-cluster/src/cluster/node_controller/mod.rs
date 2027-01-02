// Copyright 2025-2026 LabOverWire. All rights reserved.
// SPDX-License-Identifier: AGPL-3.0-only

mod broadcast;
mod catchup;
mod change_events;
pub(crate) mod db_ops;
pub(crate) mod fk;
pub(crate) mod pending;
pub(crate) mod pending_update;
mod query;
mod replication_ops;
mod retained;
pub(crate) mod scope_check;
mod session_ops;
mod sharing;
mod snapshot;
mod subscription_resync;
pub(crate) mod unique;
pub(crate) mod unique_scan;

#[cfg(test)]
mod tests;

use super::entity;
use super::heartbeat::{HeartbeatManager, NodeStatus};
use super::migration::{MigrationManager, MigrationPhase};
use super::protocol::{
    BatchReadRequest, CatchupRequest, ForwardTarget, ForwardedPublish, JsonDbOp, JsonDbRequest,
    JsonDbResponse, QueryRequest, QueryResponse, ReplicationWrite, UniqueCommitRequest,
    UniqueCommitResponse, UniqueReassertRequest, UniqueReleaseRequest, UniqueReleaseResponse,
    UniqueReserveRequest, UniqueReserveResponse, UniqueReserveStatus, UniqueSealRequest,
    UniqueSealResponse,
};
use super::query_coordinator::QueryCoordinator;
use super::quorum::PendingWrites;
use super::raft::{
    AppendEntriesRequest, AppendEntriesResponse, InstallSnapshotRequest, RequestVoteRequest,
    RequestVoteResponse,
};
use super::raft_task::RaftEvent;
use super::replication::{ReplicaRole, ReplicaState};
use super::store_manager::StoreManager;
use super::transport::{
    ClusterMessage, ClusterTransport, InboundMessage, RoutedPublish, TransportConfig,
};
use super::write_log::PartitionWriteLog;
use super::{Epoch, NodeId, PartitionId, PartitionMap};
use db_ops::EventOrigin;
use mqdb_core::storage::StorageBackend;
use mqdb_core::types::{MAX_LIST_RESULTS, OwnershipConfig, ScopeConfig};
use mqdb_vault::VaultKeyStore;
pub use pending_update::PendingUpdate;
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use tokio::sync::oneshot;

use super::SessionData;
use super::db;
use super::protocol;
use super::query_coordinator;
use super::replication;
use super::topic_partition;

static WRITE_COUNTER: AtomicU64 = AtomicU64::new(0);
static WRITE_REQUEST_SENT: AtomicU64 = AtomicU64::new(0);
static WRITE_RECEIVED: AtomicU64 = AtomicU64::new(0);

const FORWARD_DEDUP_CAPACITY: usize = 1000;
const HELD_WRITE_CAPACITY: usize = 1024;
pub(crate) const RETAINED_QUERY_TIMEOUT_MS: u32 = 5_000;
const FIRST_RETAINED_QUERY_ID: u64 = 1 << 63;
const HELD_WRITE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

pub(super) struct HeldWrite {
    pub(super) from: NodeId,
    pub(super) write: ReplicationWrite,
    pub(super) since: std::time::Instant,
}

#[derive(Default)]
pub struct TickOutput {
    pub heartbeat: Option<ClusterMessage>,
    pub catchup_requests: Vec<(NodeId, ClusterMessage)>,
    pub seal_requests: Vec<(NodeId, ClusterMessage)>,
    pub local_publishes: Vec<(String, Vec<u8>, Option<Vec<u8>>)>,
}

pub struct PendingVaultDecrypt {
    pub entity: String,
    pub sender: String,
    pub op: String,
    pub created_at_ms: u64,
}

pub struct PendingScatterRequest {
    pub expected_count: usize,
    pub received: Vec<serde_json::Value>,
    pub client_response_topic: String,
    pub correlation_data: Option<Vec<u8>>,
    pub created_at_ms: u64,
    pub filters: Vec<mqdb_core::Filter>,
    pub sorts: Vec<mqdb_core::SortOrder>,
    pub projection: Option<Vec<String>>,
    pub pagination: Option<mqdb_core::Pagination>,
    pub entity: String,
    pub vault_sender: Option<String>,
    #[cfg(feature = "http-api")]
    pub continuation: Option<ShareResolveContinuation>,
}

#[cfg(feature = "http-api")]
pub struct ShareResolveContinuation {
    pub email_hash: String,
    pub entity: String,
    pub id: String,
    pub grantee_key: String,
    pub grantee_email: String,
    pub permission: String,
    pub cascade: bool,
    pub granted_by: String,
    pub response_topic: String,
    pub correlation_data: Option<Vec<u8>>,
    pub invalidated: bool,
}

struct UniqueReservationParams<'a> {
    entity: &'a str,
    field: &'a str,
    value: &'a [u8],
    id: &'a str,
    request_id: &'a str,
    partition: PartitionId,
    now_ms: u64,
}

pub struct PendingUniqueReserve {
    pub field: String,
    pub value: Vec<u8>,
    pub target_node: NodeId,
    pub receiver: oneshot::Receiver<UniqueReserveStatus>,
}

pub(crate) struct UniqueClaimId {
    pub entity: String,
    pub field: String,
    pub value: Vec<u8>,
    pub idempotency_key: String,
}

pub(super) enum UniqueQuorumCompletion {
    Local(oneshot::Sender<bool>),
    RemoteReserve {
        from: NodeId,
        response_request_id: u64,
        claim: UniqueClaimId,
    },
}

pub(super) struct UniqueQuorumTracker {
    pub acks: HashSet<NodeId>,
    pub needed: usize,
    pub deadline_ms: u64,
    pub completion: UniqueQuorumCompletion,
}

pub(super) struct UniqueSealTracker {
    pub partition: PartitionId,
    pub epoch: Epoch,
    pub responses: HashSet<NodeId>,
    pub needed: usize,
    pub deadline_ms: u64,
}

pub struct UniqueCheckPhase1Result {
    pub local_reserved: Vec<(String, Vec<u8>)>,
    pub pending_remote: Vec<PendingUniqueReserve>,
    pub pending_quorum: Vec<(String, oneshot::Receiver<bool>)>,
}

pub enum ReserveFailure {
    Conflict(String),
    NotDurable(String),
    TooLarge(String),
}

impl ReserveFailure {
    #[must_use]
    pub fn field(&self) -> &str {
        match self {
            Self::Conflict(f) | Self::NotDurable(f) | Self::TooLarge(f) => f,
        }
    }

    #[must_use]
    pub fn http_code(&self) -> u16 {
        match self {
            Self::Conflict(_) => 409,
            Self::NotDurable(_) => 503,
            Self::TooLarge(_) => 400,
        }
    }

    #[must_use]
    pub fn message(&self) -> String {
        match self {
            Self::Conflict(f) => format!("unique constraint violation on field '{f}'"),
            Self::NotDurable(f) => {
                format!("unique reservation for field '{f}' is not yet durable; retry")
            }
            Self::TooLarge(f) => format!("value of unique field '{f}' is too large"),
        }
    }
}

pub struct PendingUniqueWork {
    pub phase1: UniqueCheckPhase1Result,
    pub continuation: UniqueCheckContinuation,
}

pub enum FkThenUniqueOutcome {
    Done,
    NeedUnique(Box<PendingUniqueWork>),
}

pub struct PendingFkCheck {
    pub target_entity: String,
    pub target_id: String,
    pub receiver: oneshot::Receiver<bool>,
}

pub struct FkReverseLookupReply {
    pub owned: Vec<String>,
    pub cross_owned: Vec<String>,
}

pub struct PendingFkReverseLookup {
    pub constraint_name: String,
    pub source_entity: String,
    pub source_field: String,
    pub on_delete: super::db::OnDeleteAction,
    pub target_id: String,
    pub receiver: oneshot::Receiver<FkReverseLookupReply>,
}

pub struct PendingFkWork {
    pub pending_checks: Vec<PendingFkCheck>,
    pub continuation: FkCheckContinuation,
}

pub struct PendingFkDeleteWork {
    pub local_results: Vec<super::node_controller::fk::FkReverseLookupResult>,
    pub pending_lookups: Vec<PendingFkReverseLookup>,
    pub continuation: FkDeleteContinuation,
}

pub enum FkDeleteContinuation {
    DeleteFromDbHandler {
        entity: String,
        id: String,
        expected_version: Option<u64>,
        sender: Option<String>,
        client_id: Option<String>,
        response_topic: String,
        correlation_data: Option<Vec<u8>>,
    },
    DeleteFromNodeController {
        from: NodeId,
        response_request_id: u64,
        entity: String,
        id: String,
        expected_version: Option<u64>,
        sender: Option<String>,
        client_id: Option<String>,
        response_topic: String,
        correlation_data: Option<Vec<u8>>,
    },
}

impl FkDeleteContinuation {
    pub fn entity_id(&self) -> (&str, &str) {
        match self {
            Self::DeleteFromDbHandler { entity, id, .. }
            | Self::DeleteFromNodeController { entity, id, .. } => (entity, id),
        }
    }

    pub fn expected_version(&self) -> Option<u64> {
        match self {
            Self::DeleteFromDbHandler {
                expected_version, ..
            }
            | Self::DeleteFromNodeController {
                expected_version, ..
            } => *expected_version,
        }
    }

    pub fn sender_ref(&self) -> Option<&str> {
        match self {
            Self::DeleteFromDbHandler { sender, .. }
            | Self::DeleteFromNodeController { sender, .. } => sender.as_deref(),
        }
    }
}

pub enum PendingConstraintWork {
    Unique(PendingUniqueWork),
    Fk(PendingFkWork),
    FkDelete(PendingFkDeleteWork),
}

pub enum FkCheckContinuation {
    CreateFromDbHandler {
        entity: String,
        id: String,
        data: serde_json::Value,
        partition: PartitionId,
        request_id: String,
        sender: Option<String>,
        client_id: Option<String>,
        response_topic: String,
        correlation_data: Option<Vec<u8>>,
    },
    UpdateFromDbHandler {
        entity: String,
        id: String,
        update: PendingUpdate,
        partition: PartitionId,
        request_id: String,
        new_diff: serde_json::Value,
        old_diff: serde_json::Value,
        sender: Option<String>,
        client_id: Option<String>,
        response_topic: String,
        correlation_data: Option<Vec<u8>>,
    },
    CreateFromNodeController {
        from: NodeId,
        response_request_id: u64,
        entity: String,
        id: String,
        data: serde_json::Value,
        partition: PartitionId,
        request_id: String,
        sender: Option<String>,
        client_id: Option<String>,
        response_topic: String,
        correlation_data: Option<Vec<u8>>,
    },
    UpdateFromNodeController {
        from: NodeId,
        response_request_id: u64,
        entity: String,
        id: String,
        update: PendingUpdate,
        partition: PartitionId,
        request_id: String,
        new_diff: serde_json::Value,
        old_diff: serde_json::Value,
        sender: Option<String>,
        client_id: Option<String>,
        response_topic: String,
        correlation_data: Option<Vec<u8>>,
    },
}

pub enum UniqueCheckContinuation {
    CreateFromDbHandler {
        entity: String,
        id: String,
        data: serde_json::Value,
        constraint_data: serde_json::Value,
        request_id: String,
        now_ms: u64,
        sender: Option<String>,
        client_id: Option<String>,
        response_topic: String,
        correlation_data: Option<Vec<u8>>,
    },
    UpdateFromDbHandler {
        entity: String,
        id: String,
        update: PendingUpdate,
        partition: PartitionId,
        request_id: String,
        now_ms: u64,
        new_diff: serde_json::Value,
        old_diff: serde_json::Value,
        sender: Option<String>,
        client_id: Option<String>,
        response_topic: String,
        correlation_data: Option<Vec<u8>>,
    },
    CreateFromNodeController {
        from: NodeId,
        response_request_id: u64,
        entity: String,
        id: String,
        data: serde_json::Value,
        data_bytes: Vec<u8>,
        request_id: String,
        now_ms: u64,
        sender: Option<String>,
        client_id: Option<String>,
        response_topic: String,
        correlation_data: Option<Vec<u8>>,
    },
    UpdateFromNodeController {
        from: NodeId,
        response_request_id: u64,
        entity: String,
        id: String,
        update: PendingUpdate,
        partition: PartitionId,
        request_id: String,
        now_ms: u64,
        new_diff: serde_json::Value,
        old_diff: serde_json::Value,
        sender: Option<String>,
        client_id: Option<String>,
        response_topic: String,
        correlation_data: Option<Vec<u8>>,
    },
}

#[derive(Debug)]
pub enum RaftMessage {
    RequestVote {
        from: NodeId,
        request: RequestVoteRequest,
    },
    RequestVoteResponse {
        from: NodeId,
        response: RequestVoteResponse,
    },
    AppendEntries {
        from: NodeId,
        request: AppendEntriesRequest,
    },
    AppendEntriesResponse {
        from: NodeId,
        response: AppendEntriesResponse,
    },
    InstallSnapshot {
        from: NodeId,
        request: Box<InstallSnapshotRequest>,
    },
}

pub struct NodeController<T: ClusterTransport> {
    pub(super) node_id: NodeId,
    pub(super) transport: T,
    pub(super) heartbeat: HeartbeatManager,
    pub(super) replicas: HashMap<u16, ReplicaState>,
    pub(super) unique_promised: HashMap<u16, Epoch>,
    pub(super) unique_sealed: HashMap<u16, Epoch>,
    pub(super) pending_seal_queue: Vec<(PartitionId, Epoch)>,
    pub(super) pending_unique_seals: HashMap<u64, UniqueSealTracker>,
    pub(super) pending_unique_quorum: HashMap<u64, UniqueQuorumTracker>,
    pub(super) unique_quorum_counter: u64,
    pub(super) last_voter_change_ms: u64,
    pub(super) pending: PendingWrites,
    pub(super) partition_map: PartitionMap,
    pub(super) current_time: u64,
    pub(super) stores: StoreManager,
    pub(super) write_log: PartitionWriteLog,
    pub(super) forward_dedup: HashSet<u64>,
    pub(super) forward_dedup_order: VecDeque<u64>,
    pub(super) held_writes: VecDeque<HeldWrite>,
    pub(super) event_delivery: super::event_delivery::EventDelivery,
    pub(super) tx_raft_messages: flume::Sender<RaftMessage>,
    pub(super) tx_raft_events: flume::Sender<RaftEvent>,
    pub(super) dead_nodes_for_session_update: VecDeque<NodeId>,
    pub(super) migration_manager: MigrationManager,
    pub(super) incoming_snapshots: HashMap<PartitionId, snapshot::IncomingSnapshot>,
    pub(super) deferred_snapshot_requests: VecDeque<(NodeId, PartitionId)>,
    pub(super) primary_taken_after_wait: bool,
    pub(super) pending_resync_requests: HashMap<NodeId, bool>,
    pub(super) resync_rounds: HashMap<NodeId, subscription_resync::ResyncRound>,
    pub(super) next_resync_round: u64,
    pub(super) resync_progress:
        HashMap<NodeId, std::collections::BTreeMap<u64, subscription_resync::RoundProgress>>,
    pub(super) next_anti_entropy_ms: Option<u64>,
    pub(super) silent_peers: HashSet<NodeId>,
    pub(super) answered_peers: HashSet<NodeId>,
    pub(super) boot_window: subscription_resync::BootWindow,
    pub(super) held_primaries: Option<super::store_manager::HeldPrimaries>,
    pub(super) outgoing_snapshots: VecDeque<snapshot::OutgoingSnapshot>,
    pub(super) snapshot_clock_ms: u64,
    pub(super) draining: bool,
    pub(super) query_coordinator: QueryCoordinator,
    pub(super) pending_retained_queries: BTreeMap<u64, retained::PendingRetainedQuery>,
    pub(super) next_retained_query_id: u64,
    pub(super) pending_scatter_requests: HashMap<u64, PendingScatterRequest>,
    pub(super) unique_scans: unique_scan::UniqueScans,
    pub(super) pending_vault_decrypts: HashMap<u64, PendingVaultDecrypt>,
    pub(super) pending_constraints: Arc<pending::PendingConstraintState>,
    pub(super) ownership: Arc<OwnershipConfig>,
    pub(super) scope_config: Arc<ScopeConfig>,
    pub(super) presence: bool,
    pub(super) vault_key_store: Arc<VaultKeyStore>,
    #[cfg(feature = "http-api")]
    pub(super) identity_crypto: Option<Arc<mqdb_agent::http::IdentityCrypto>>,
    #[cfg(all(test, feature = "http-api"))]
    pub(super) fail_grantee_email_encryption: bool,
}

impl<T: ClusterTransport> std::fmt::Debug for NodeController<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NodeController")
            .field("node_id", &self.node_id)
            .finish_non_exhaustive()
    }
}

impl<T: ClusterTransport> NodeController<T> {
    #[must_use]
    pub fn new(
        node_id: NodeId,
        transport: T,
        config: TransportConfig,
        tx_raft_messages: flume::Sender<RaftMessage>,
        tx_raft_events: flume::Sender<RaftEvent>,
    ) -> Self {
        Self::new_with_storage(
            node_id,
            transport,
            config,
            None,
            tx_raft_messages,
            tx_raft_events,
        )
    }

    #[must_use]
    pub fn new_with_storage(
        node_id: NodeId,
        transport: T,
        config: TransportConfig,
        storage: Option<Arc<dyn StorageBackend>>,
        tx_raft_messages: flume::Sender<RaftMessage>,
        tx_raft_events: flume::Sender<RaftEvent>,
    ) -> Self {
        Self {
            node_id,
            heartbeat: HeartbeatManager::new(node_id, config),
            transport,
            replicas: HashMap::new(),
            unique_promised: HashMap::new(),
            unique_sealed: HashMap::new(),
            pending_seal_queue: Vec::new(),
            pending_unique_seals: HashMap::new(),
            pending_unique_quorum: HashMap::new(),
            unique_quorum_counter: 0,
            last_voter_change_ms: 0,
            pending: PendingWrites::new(1000),
            partition_map: PartitionMap::default(),
            current_time: 0,
            stores: StoreManager::new_with_storage(node_id, storage),
            write_log: PartitionWriteLog::new(),
            forward_dedup: HashSet::with_capacity(FORWARD_DEDUP_CAPACITY),
            forward_dedup_order: VecDeque::with_capacity(FORWARD_DEDUP_CAPACITY),
            held_writes: VecDeque::with_capacity(HELD_WRITE_CAPACITY),
            event_delivery: super::event_delivery::EventDelivery::default(),
            tx_raft_messages,
            tx_raft_events,
            dead_nodes_for_session_update: VecDeque::new(),
            migration_manager: MigrationManager::new(node_id),
            incoming_snapshots: HashMap::new(),
            deferred_snapshot_requests: VecDeque::new(),
            primary_taken_after_wait: false,
            pending_resync_requests: HashMap::new(),
            resync_rounds: HashMap::new(),
            next_resync_round: subscription_resync::first_resync_round(),
            resync_progress: HashMap::new(),
            next_anti_entropy_ms: None,
            silent_peers: HashSet::new(),
            answered_peers: HashSet::new(),
            boot_window: subscription_resync::BootWindow::default(),
            held_primaries: None,
            outgoing_snapshots: VecDeque::new(),
            snapshot_clock_ms: 0,
            draining: false,
            query_coordinator: QueryCoordinator::new(node_id),
            pending_retained_queries: BTreeMap::new(),
            next_retained_query_id: FIRST_RETAINED_QUERY_ID,
            pending_scatter_requests: HashMap::new(),
            unique_scans: unique_scan::UniqueScans::default(),
            pending_vault_decrypts: HashMap::new(),
            pending_constraints: Arc::new(pending::PendingConstraintState::new()),
            ownership: Arc::new(OwnershipConfig::default()),
            scope_config: Arc::new(ScopeConfig::default()),
            presence: false,
            vault_key_store: Arc::new(VaultKeyStore::new()),
            #[cfg(feature = "http-api")]
            identity_crypto: None,
            #[cfg(all(test, feature = "http-api"))]
            fail_grantee_email_encryption: false,
        }
    }

    pub fn set_ownership(&mut self, ownership: Arc<OwnershipConfig>) {
        self.ownership = ownership;
    }

    pub fn set_scope_config(&mut self, scope_config: Arc<ScopeConfig>) {
        self.scope_config = scope_config;
    }

    pub fn set_presence(&mut self, enabled: bool) {
        self.presence = enabled;
    }

    pub fn set_vault_key_store(&mut self, store: Arc<VaultKeyStore>) {
        self.vault_key_store = store;
    }

    #[cfg(feature = "http-api")]
    pub fn set_identity_crypto(&mut self, crypto: Option<Arc<mqdb_agent::http::IdentityCrypto>>) {
        self.identity_crypto = crypto;
    }

    #[cfg(feature = "http-api")]
    #[must_use]
    pub(crate) fn identity_crypto(&self) -> Option<&Arc<mqdb_agent::http::IdentityCrypto>> {
        self.identity_crypto.as_ref()
    }

    #[cfg(feature = "http-api")]
    #[must_use]
    pub(crate) fn has_remote_nodes(&self) -> bool {
        self.heartbeat
            .alive_nodes()
            .into_iter()
            .any(|n| n != self.node_id)
    }

    #[must_use]
    pub fn pending_constraints(&self) -> &Arc<pending::PendingConstraintState> {
        &self.pending_constraints
    }

    #[must_use]
    pub fn stores(&self) -> &StoreManager {
        &self.stores
    }

    #[must_use]
    pub fn write_log(&self) -> &PartitionWriteLog {
        &self.write_log
    }

    #[must_use]
    pub fn node_id(&self) -> NodeId {
        self.node_id
    }

    #[must_use]
    pub fn transport(&self) -> &T {
        &self.transport
    }

    #[must_use]
    pub fn is_primary_for_partition(&self, partition: PartitionId) -> bool {
        if self.partition_map.primary(partition) == Some(self.node_id) {
            return true;
        }
        self.replicas
            .get(&partition.get())
            .is_some_and(|s| s.role() == ReplicaRole::Primary)
    }

    #[must_use]
    pub fn can_serve_reads(&self, partition: PartitionId) -> bool {
        match self.role(partition) {
            ReplicaRole::Primary => true,
            ReplicaRole::Replica => self
                .partition_map
                .replicas(partition)
                .contains(&self.node_id),
            ReplicaRole::None | ReplicaRole::AwaitingSnapshot => false,
        }
    }

    /// Pick a local partition for creating new entities (round-robin).
    #[must_use]
    pub fn pick_partition_for_create(&self) -> PartitionId {
        use std::sync::atomic::{AtomicU16, Ordering};
        static COUNTER: AtomicU16 = AtomicU16::new(0);

        for _ in 0..super::NUM_PARTITIONS {
            let idx = COUNTER.fetch_add(1, Ordering::Relaxed) % super::NUM_PARTITIONS;
            if let Some(partition) = PartitionId::new(idx)
                && self.role(partition) == ReplicaRole::Primary
            {
                return partition;
            }
        }
        PartitionId::ZERO
    }

    pub fn register_peer(&mut self, peer: NodeId) {
        self.heartbeat.register_node(peer);
    }

    pub fn alive_nodes(&self) -> Vec<NodeId> {
        self.heartbeat.alive_nodes()
    }

    pub fn dead_nodes(&self) -> Vec<NodeId> {
        self.heartbeat.dead_nodes()
    }

    pub fn alive_or_suspected_nodes(&self) -> Vec<NodeId> {
        self.heartbeat.alive_or_suspected_nodes()
    }

    pub fn known_members(&self) -> Vec<NodeId> {
        let mut members: std::collections::BTreeSet<NodeId> =
            self.partition_map().all_nodes().into_iter().collect();
        members.extend(self.heartbeat.voters().iter().copied());
        members.remove(&self.node_id);
        members.into_iter().collect()
    }

    pub async fn unlinked_nodes(&self) -> Vec<NodeId> {
        self.unlinked_from(&self.known_members()).await
    }

    pub async fn unlinked_from(&self, members: &[NodeId]) -> Vec<NodeId> {
        let Some(linked) = self.transport().direct_peers().await else {
            return Vec::new();
        };
        members
            .iter()
            .copied()
            .filter(|node| !linked.contains(node))
            .collect()
    }

    pub fn become_primary(&mut self, partition: PartitionId, epoch: Epoch) {
        let state = self
            .replicas
            .entry(partition.get())
            .or_insert_with(|| ReplicaState::new(partition, self.node_id));
        state.become_primary(epoch);
        self.incoming_snapshots.remove(&partition);
        self.stores.close_transfer_window(partition);
        if let Err(e) = self.stores.record_held_primary(partition, epoch) {
            tracing::warn!(?partition, ?e, "failed to persist the held primary marker");
        }
        self.seal_or_queue_unique(partition, epoch);
        self.start_sending_change_events(partition);
    }

    pub fn become_replica(&mut self, partition: PartitionId, epoch: Epoch, sequence: u64) {
        let state = self
            .replicas
            .entry(partition.get())
            .or_insert_with(|| ReplicaState::new(partition, self.node_id));
        state.become_replica(epoch, sequence);
        self.abandon_snapshot_request(partition);
        self.stores.close_transfer_window(partition);
        self.stop_sending_change_events(partition);
    }

    pub async fn become_replica_with_snapshot(
        &mut self,
        partition: PartitionId,
        epoch: Epoch,
        primary: NodeId,
    ) {
        self.await_snapshot(partition, epoch, primary, false).await;
    }

    pub fn step_down(&mut self, partition: PartitionId) {
        if let Some(state) = self.replicas.get_mut(&partition.get()) {
            state.step_down();
        }
        self.incoming_snapshots.remove(&partition);
        self.stores.close_transfer_window(partition);
        self.stop_sending_change_events(partition);
    }

    #[must_use]
    pub fn role(&self, partition: PartitionId) -> ReplicaRole {
        self.replicas
            .get(&partition.get())
            .map_or(ReplicaRole::None, super::replication::ReplicaState::role)
    }

    pub fn update_partition_map(&mut self, map: PartitionMap) {
        self.partition_map = map.clone();
        self.heartbeat.update_partition_map(map);
    }

    pub fn tick(&mut self, now: u64) -> TickOutput {
        let start = std::time::Instant::now();

        self.current_time = now;
        let mut output = TickOutput::default();

        if self.heartbeat.should_send(now) {
            output.heartbeat = Some(self.heartbeat.create_heartbeat(now));
        }

        let dead = self.heartbeat.check_timeouts(now);
        for node in dead {
            self.handle_node_death(node);
        }

        self.collect_catchup_requests(now, &mut output);
        self.collect_pending_seals(&mut output);
        self.collect_stale_scatter_responses(now, &mut output);
        self.collect_stale_vault_decrypts(now);

        let elapsed = start.elapsed();
        if elapsed.as_micros() > 1000 {
            tracing::warn!(
                elapsed_us = elapsed.as_micros(),
                replicas = self.replicas.len(),
                "slow node_controller tick"
            );
        }

        output
    }

    pub async fn send_tick_output(&self, output: TickOutput) {
        if let Some(hb) = output.heartbeat
            && let Err(error) = self.transport.broadcast(hb).await
        {
            tracing::debug!(%error, "heartbeat broadcast failed");
        }
        for (target, msg) in output.catchup_requests {
            if let Err(error) = self.transport.send(target, msg).await {
                tracing::debug!(?target, %error, "catchup request send failed");
            }
        }
        for (target, msg) in output.seal_requests {
            if let Err(error) = self.transport.send(target, msg).await {
                tracing::debug!(?target, %error, "seal request send failed");
            }
        }
        for (topic, payload, correlation_data) in output.local_publishes {
            self.transport
                .queue_local_response(topic, payload, 0, correlation_data)
                .await;
        }
    }

    fn collect_stale_scatter_responses(&mut self, now: u64, output: &mut TickOutput) {
        const SCATTER_TIMEOUT_MS: u64 = 10_000;
        let stale_threshold = now.saturating_sub(SCATTER_TIMEOUT_MS);

        let stale_ids: Vec<u64> = self
            .pending_scatter_requests
            .iter()
            .filter(|(_, req)| req.created_at_ms < stale_threshold)
            .map(|(id, _)| *id)
            .collect();

        for id in stale_ids {
            if let Some(pending) = self.pending_scatter_requests.remove(&id) {
                #[cfg(feature = "http-api")]
                if let Some(cont) = pending.continuation {
                    tracing::warn!(
                        request_id = id,
                        entity = %cont.entity,
                        "grantee resolution timed out; asking client to retry"
                    );
                    output.local_publishes.push((
                        cont.response_topic,
                        Self::json_error(504, "grantee resolution timed out"),
                        cont.correlation_data,
                    ));
                    continue;
                }
                tracing::warn!(
                    request_id = id,
                    expected = pending.expected_count,
                    received = pending.received.len(),
                    "scatter request timed out, sending partial results"
                );

                let mut seen_ids = std::collections::HashSet::new();
                let deduped: Vec<serde_json::Value> = pending
                    .received
                    .into_iter()
                    .filter(|item| {
                        if let Some(id) = item.get("id").and_then(|v| v.as_str()) {
                            seen_ids.insert(id.to_string())
                        } else {
                            true
                        }
                    })
                    .collect();

                let mut filtered: Vec<serde_json::Value> = deduped
                    .into_iter()
                    .filter(|item| {
                        if let Some(data) = item.get("data") {
                            Self::matches_filters(data, &pending.filters)
                        } else {
                            false
                        }
                    })
                    .collect();
                filtered.truncate(MAX_LIST_RESULTS);

                let projected =
                    Self::apply_list_projection(filtered, pending.projection.as_deref());
                let flattened = crate::cluster::db_handler::helpers::flatten_list_items(projected);

                let result = serde_json::json!({
                    "status": "ok",
                    "data": flattened,
                    "partial": true
                });
                let payload = serde_json::to_vec(&result).unwrap_or_default();

                output.local_publishes.push((
                    pending.client_response_topic,
                    payload,
                    pending.correlation_data,
                ));
            }
        }
    }

    fn collect_stale_vault_decrypts(&mut self, now: u64) {
        const VAULT_DECRYPT_TIMEOUT_MS: u64 = 30_000;
        let stale_threshold = now.saturating_sub(VAULT_DECRYPT_TIMEOUT_MS);

        let stale_ids: Vec<u64> = self
            .pending_vault_decrypts
            .iter()
            .filter(|(_, pending)| pending.created_at_ms < stale_threshold)
            .map(|(id, _)| *id)
            .collect();

        for id in stale_ids {
            if let Some(pending) = self.pending_vault_decrypts.remove(&id) {
                tracing::warn!(
                    request_id = id,
                    entity = %pending.entity,
                    sender = %pending.sender,
                    op = %pending.op,
                    "vault decrypt request timed out, removing stale entry"
                );
            }
        }
    }

    fn collect_catchup_requests(&mut self, now: u64, output: &mut TickOutput) {
        for (&partition_id, state) in &mut self.replicas {
            if !state.needs_catchup_request(now) {
                continue;
            }

            let Some((from_seq, to_seq)) = state.gap_range() else {
                continue;
            };

            let Some(partition) = PartitionId::new(partition_id) else {
                continue;
            };

            let assignment = self.partition_map.get(partition);
            let Some(primary) = assignment.primary else {
                continue;
            };

            tracing::info!(
                ?partition,
                from_seq,
                to_seq,
                ?primary,
                current_seq = state.sequence(),
                epoch = state.epoch().get(),
                pending_writes = state.pending_count(),
                "requesting catchup"
            );

            let req = CatchupRequest::create(partition, from_seq, to_seq, self.node_id);
            output
                .catchup_requests
                .push((primary, ClusterMessage::CatchupRequest(req)));

            state.mark_catchup_requested(now);
        }
    }

    fn handle_death_notice_message(&mut self, node: NodeId) {
        self.heartbeat.handle_death_notice(node);
        self.handle_node_death(node);
        if self
            .tx_raft_events
            .try_send(RaftEvent::NodeDead(node))
            .is_err()
        {
            tracing::warn!(?node, "raft event queue is full, dropping a death notice");
        }
    }

    fn handle_node_death(&mut self, dead_node: NodeId) {
        let start = std::time::Instant::now();

        tracing::warn!(?dead_node, "node death detected");
        self.forget_resync_peer(dead_node);
        self.stores.client_locations.mark_down(dead_node);
        self.dead_nodes_for_session_update.push_back(dead_node);
        self.change_events_node_gone(dead_node);
        self.snapshots_node_gone(dead_node);

        for partition in super::PartitionId::all() {
            let assignment = self.partition_map.get(partition);

            if assignment.primary == Some(dead_node) && assignment.replicas.contains(&self.node_id)
            {
                tracing::info!(
                    ?partition,
                    "primary died, this node is replica - awaiting failover"
                );
            }

            if assignment.replicas.contains(&dead_node) && assignment.primary == Some(self.node_id)
            {
                tracing::info!(
                    ?partition,
                    "replica died, this node is primary - replication factor reduced"
                );
            }
        }

        let elapsed = start.elapsed();
        if elapsed.as_micros() > 500 {
            tracing::warn!(
                elapsed_us = elapsed.as_micros(),
                dead_node = dead_node.get(),
                "slow handle_node_death"
            );
        }
    }

    pub async fn process_messages(&mut self) {
        const BATCH_SIZE: u32 = 8;
        let queue_depth_start = self.transport.pending_count();
        let start = std::time::Instant::now();
        let mut count = 0u32;
        let mut heartbeat_count = 0u32;
        let mut write_count = 0u32;
        let mut ack_count = 0u32;
        let mut raft_count = 0u32;
        let mut other_count = 0u32;

        while let Some(msg) = self.transport.recv() {
            match &msg.message {
                ClusterMessage::Heartbeat(_) => heartbeat_count += 1,
                ClusterMessage::Write(_) | ClusterMessage::WriteRequest(_) => write_count += 1,
                ClusterMessage::Ack(_) => ack_count += 1,
                ClusterMessage::RequestVote(_)
                | ClusterMessage::RequestVoteResponse(_)
                | ClusterMessage::AppendEntries(_)
                | ClusterMessage::AppendEntriesResponse(_)
                | ClusterMessage::InstallSnapshot(_) => raft_count += 1,
                _ => other_count += 1,
            }
            self.handle_message(msg).await;
            count += 1;
            if count.is_multiple_of(BATCH_SIZE) {
                tokio::task::yield_now().await;
            }
        }
        if count > 0 {
            let elapsed_us = elapsed_micros(start);
            tracing::info!(
                node = self.node_id.get(),
                msg_count = count,
                queue_depth_start,
                heartbeat_count,
                write_count,
                ack_count,
                raft_count,
                other_count,
                elapsed_us,
                "process_messages_timing"
            );
        }
    }

    pub fn drain_dead_nodes_for_session_update(&mut self) -> impl Iterator<Item = NodeId> + '_ {
        self.dead_nodes_for_session_update.drain(..)
    }

    pub fn apply_dead_nodes(&mut self, dead_nodes: &[NodeId]) {
        for &node in dead_nodes {
            self.heartbeat.handle_death_notice(node);
            self.handle_node_death(node);
        }
    }

    pub fn apply_heartbeat_updates(
        &mut self,
        updates: &[super::message_processor::HeartbeatUpdate],
    ) {
        for update in updates {
            self.receive_peer_heartbeat(update.from, &update.heartbeat, update.received_at);
        }
    }

    pub async fn handle_filtered_message(
        &mut self,
        msg: InboundMessage,
    ) -> Option<PendingConstraintWork> {
        match msg.message {
            ClusterMessage::Heartbeat(_)
            | ClusterMessage::RequestVote(_)
            | ClusterMessage::RequestVoteResponse(_)
            | ClusterMessage::AppendEntries(_)
            | ClusterMessage::AppendEntriesResponse(_)
            | ClusterMessage::InstallSnapshot(_) => None,

            ClusterMessage::Write(ref write) => {
                self.handle_write(msg.from, write).await;
                None
            }
            ClusterMessage::WriteRequest(write) => {
                self.handle_write_request(msg.from, write).await;
                None
            }
            ClusterMessage::Ack(ack) => {
                self.handle_ack(ack).await;
                None
            }
            ClusterMessage::DeathNotice { node_id } => {
                self.handle_death_notice_message(node_id);
                None
            }
            ClusterMessage::DrainNotification { node_id } => {
                tracing::info!(?node_id, "received drain notification");
                if let Err(error) = self
                    .tx_raft_events
                    .send(RaftEvent::DrainNotification(node_id))
                {
                    tracing::warn!(?node_id, %error, "raft event channel closed");
                }
                None
            }
            ClusterMessage::CatchupRequest(req) => {
                self.handle_catchup_request(
                    msg.from,
                    req.partition(),
                    req.from_sequence(),
                    req.to_sequence(),
                )
                .await;
                None
            }
            ClusterMessage::CatchupResponse(resp) => {
                self.handle_catchup_response(resp).await;
                None
            }
            ClusterMessage::ForwardedPublish(ref fwd) => {
                self.handle_forwarded_publish_no_dedup(msg.from, fwd).await;
                None
            }
            ref data_plane => self.dispatch_data_plane_message(msg.from, data_plane).await,
        }
    }

    fn handle_query_response_received(&mut self, response: &QueryResponse) {
        if self
            .pending_retained_queries
            .contains_key(&response.query_id)
        {
            let results = Self::parse_retained_query_response(response);
            self.complete_retained_query(response.query_id, results);
        } else if let Some(result) = self.query_coordinator.receive_response(response.clone()) {
            tracing::debug!(
                query_id = result.query_id,
                partial = result.partial,
                "query completed"
            );
        }
    }

    async fn handle_query_request_and_respond(
        &mut self,
        from: NodeId,
        partition: PartitionId,
        request: &QueryRequest,
    ) {
        let response = self.handle_query_request(partition, request);
        let response_msg = ClusterMessage::QueryResponse(response);
        if let Err(error) = self.transport.send(from, response_msg).await {
            tracing::debug!(?from, %error, "query response send failed");
        }
    }

    async fn handle_batch_read_and_respond(&mut self, from: NodeId, request: &BatchReadRequest) {
        let response = self.handle_batch_read_request(request);
        let response_msg = ClusterMessage::BatchReadResponse(response);
        if let Err(error) = self.transport.send(from, response_msg).await {
            tracing::debug!(?from, %error, "batch read response send failed");
        }
    }

    async fn handle_forwarded_publish_no_dedup(&mut self, from: NodeId, fwd: &ForwardedPublish) {
        tracing::debug!(
            local_node = ?self.node_id,
            origin = ?fwd.origin_node,
            topic = %fwd.topic,
            qos = fwd.qos,
            retain = fwd.retain,
            payload_len = fwd.payload.len(),
            target_count = fwd.targets.len(),
            ?from,
            "received forwarded publish (processor mode)"
        );

        self.transport
            .queue_routed_publish(routed_from_forwarded(fwd))
            .await;
    }

    async fn handle_message(&mut self, msg: InboundMessage) {
        match msg.message {
            ClusterMessage::Heartbeat(hb) => {
                self.receive_peer_heartbeat(msg.from, &hb, msg.received_at);
                self.request_subscription_resyncs().await;
            }
            ClusterMessage::Write(ref write) => {
                self.handle_write(msg.from, write).await;
            }
            ClusterMessage::WriteRequest(write) => {
                self.handle_write_request(msg.from, write).await;
            }
            ClusterMessage::Ack(ack) => {
                self.handle_ack(ack).await;
            }
            ClusterMessage::DeathNotice { node_id } => {
                self.handle_death_notice_message(node_id);
            }
            ClusterMessage::DrainNotification { node_id } => {
                tracing::info!(?node_id, "received drain notification");
                if let Err(error) = self
                    .tx_raft_events
                    .try_send(RaftEvent::DrainNotification(node_id))
                {
                    tracing::warn!(?node_id, %error, "drain notification not forwarded to raft");
                }
            }
            ClusterMessage::RequestVote(req) => {
                self.forward_raft_vote(msg.from, req);
            }
            ClusterMessage::RequestVoteResponse(resp) => {
                self.forward_raft_vote_response(msg.from, resp);
            }
            ClusterMessage::AppendEntries(req) => {
                self.forward_raft_append(msg.from, req);
            }
            ClusterMessage::AppendEntriesResponse(resp) => {
                self.forward_raft_append_response(msg.from, resp);
            }
            ClusterMessage::InstallSnapshot(request) => {
                self.forward_raft_message(RaftMessage::InstallSnapshot {
                    from: msg.from,
                    request,
                });
            }
            ClusterMessage::CatchupRequest(req) => {
                self.handle_catchup_request(
                    msg.from,
                    req.partition(),
                    req.from_sequence(),
                    req.to_sequence(),
                )
                .await;
            }
            ClusterMessage::CatchupResponse(resp) => {
                self.handle_catchup_response(resp).await;
            }
            ClusterMessage::ForwardedPublish(ref fwd) => {
                self.handle_forwarded_publish(msg.from, fwd).await;
            }
            ref data_plane => {
                self.dispatch_data_plane_message(msg.from, data_plane).await;
            }
        }
    }

    fn forward_raft_vote(&self, from: NodeId, request: super::raft::RequestVoteRequest) {
        self.forward_raft_message(RaftMessage::RequestVote { from, request });
    }

    fn forward_raft_vote_response(&self, from: NodeId, response: super::raft::RequestVoteResponse) {
        self.forward_raft_message(RaftMessage::RequestVoteResponse { from, response });
    }

    fn forward_raft_append(&self, from: NodeId, request: super::raft::AppendEntriesRequest) {
        self.forward_raft_message(RaftMessage::AppendEntries { from, request });
    }

    fn forward_raft_append_response(
        &self,
        from: NodeId,
        response: super::raft::AppendEntriesResponse,
    ) {
        self.forward_raft_message(RaftMessage::AppendEntriesResponse { from, response });
    }

    fn forward_raft_message(&self, message: RaftMessage) {
        if let Err(error) = self.tx_raft_messages.try_send(message) {
            tracing::debug!(%error, "raft message not forwarded");
        }
    }

    async fn dispatch_data_plane_message(
        &mut self,
        from: NodeId,
        message: &ClusterMessage,
    ) -> Option<PendingConstraintWork> {
        match message {
            ClusterMessage::ChangeEvent(delivery) => {
                self.handle_change_event(from, delivery.clone()).await;
            }
            ClusterMessage::ChangeEventAck(mark) => {
                self.handle_change_event_ack(from, *mark).await;
            }
            ClusterMessage::ChangeEventPrune(mark) => {
                self.handle_change_event_prune(*mark);
            }
            ClusterMessage::SnapshotRequest(req) => {
                self.handle_snapshot_request(from, req).await;
            }
            ClusterMessage::SnapshotChunk(chunk) => {
                self.handle_snapshot_chunk(from, chunk).await;
            }
            ClusterMessage::SnapshotComplete(complete) => {
                self.handle_snapshot_complete(from, complete);
            }
            ClusterMessage::QueryRequest { partition, request } => {
                self.handle_query_request_and_respond(from, *partition, request)
                    .await;
            }
            ClusterMessage::QueryResponse(response) => {
                self.handle_query_response_received(response);
            }
            ClusterMessage::BatchReadRequest(request) => {
                self.handle_batch_read_and_respond(from, request).await;
            }
            ClusterMessage::PresenceBroadcast(broadcast) => {
                self.handle_presence_broadcast(from, broadcast).await;
            }
            ClusterMessage::WildcardBroadcast(broadcast) => {
                self.handle_wildcard_broadcast(from, broadcast);
            }
            ClusterMessage::TopicSubscriptionBroadcast(broadcast) => {
                self.handle_topic_subscription_broadcast(from, broadcast);
            }
            ClusterMessage::SubscriptionResyncRequest(request) => {
                self.handle_subscription_resync_request(from, *request)
                    .await;
            }
            ClusterMessage::SubscriptionResync(resync) => {
                self.handle_subscription_resync(from, resync);
                self.rerank_boot_connects().await;
            }
            ClusterMessage::PartitionUpdate(update) => {
                tracing::debug!(
                    from = from.get(),
                    partition = update.partition,
                    "ignoring partition update copy, the raft log is applied locally"
                );
            }
            ClusterMessage::JsonDbRequest { partition, request } => {
                if matches!(request.op, JsonDbOp::Read) && !self.can_serve_reads(*partition) {
                    self.refuse_unready_read(from, request).await;
                    return None;
                }
                return self.handle_json_db_request(from, *partition, request).await;
            }
            ClusterMessage::JsonDbResponse(response) => {
                if !self.handle_unique_scan_response(
                    from,
                    &response.response_topic,
                    &response.payload,
                ) {
                    self.handle_json_db_response(response).await;
                }
            }
            ClusterMessage::UniqueReserveRequest(req) => {
                self.handle_unique_reserve_request(from, req).await;
            }
            ClusterMessage::UniqueReserveResponse(resp) => {
                self.pending_constraints.resolve_unique(resp);
            }
            ClusterMessage::UniqueCommitRequest(req) => {
                self.handle_unique_commit_request(from, req).await;
            }
            ClusterMessage::UniqueCommitResponse(resp) if resp.success == 0 => {
                tracing::warn!(
                    request_id = resp.request_id,
                    "unique commit not acknowledged; reconciler will repair"
                );
            }
            ClusterMessage::UniqueReleaseRequest(req) => {
                self.handle_unique_release_request(from, req).await;
            }
            ClusterMessage::UniqueReassertRequest(req) => {
                self.handle_unique_reassert_request(req).await;
            }
            ClusterMessage::UniqueReplicate { request_id, write } => {
                self.handle_unique_replicate(from, *request_id, write).await;
            }
            ClusterMessage::UniqueReplicateAck(ack) => {
                self.record_unique_quorum_ack(from, ack.request_id).await;
            }
            ClusterMessage::UniqueSealRequest(req) => {
                self.handle_unique_seal_request(from, req).await;
            }
            ClusterMessage::UniqueSealResponse(resp) => {
                self.handle_unique_seal_response(from, resp);
            }
            ClusterMessage::FkCheckRequest(req) => {
                self.handle_fk_check_request(from, req).await;
            }
            ClusterMessage::FkCheckResponse(resp) => {
                self.pending_constraints.resolve_fk_check(resp);
            }
            ClusterMessage::FkReverseLookupRequest(req) => {
                self.handle_fk_reverse_lookup_request(from, req).await;
            }
            ClusterMessage::FkReverseLookupResponse(resp) => {
                self.pending_constraints.resolve_fk_lookup(resp);
            }
            _ => {}
        }
        None
    }

    pub(crate) fn connected_node(&self, client_id: &str) -> Option<NodeId> {
        let claimants = self.stores.client_locations.claimants(client_id);
        if claimants.contains(&self.node_id) {
            return Some(self.node_id);
        }
        claimants.last().copied().or_else(|| {
            self.stores
                .sessions
                .get(client_id)
                .filter(|s| s.connected == 1)
                .and_then(|s| NodeId::validated(s.connected_node))
        })
    }

    pub(crate) fn connected_nodes(&self, client_id: &str) -> Vec<NodeId> {
        let claimed = self.stores.client_locations.claimants(client_id);
        if claimed.is_empty() {
            self.connected_node(client_id).into_iter().collect()
        } else {
            claimed
        }
    }

    pub(crate) fn remote_targets(
        &self,
        targets: impl IntoIterator<Item = ForwardTarget>,
    ) -> HashMap<NodeId, Vec<ForwardTarget>> {
        let mut remote_nodes: HashMap<NodeId, Vec<ForwardTarget>> = HashMap::new();
        for target in targets {
            for target_node in self.connected_nodes(&target.client_id) {
                if target_node != self.node_id {
                    remote_nodes
                        .entry(target_node)
                        .or_default()
                        .push(target.clone());
                }
            }
        }
        remote_nodes
    }

    async fn handle_forwarded_publish(&mut self, from: NodeId, fwd: &ForwardedPublish) {
        let fingerprint = Self::forward_fingerprint(fwd);

        if self.forward_dedup.contains(&fingerprint) {
            tracing::trace!(
                ?from,
                topic = %fwd.topic,
                "deduplicated forwarded publish"
            );
            return;
        }

        if self.forward_dedup.len() >= FORWARD_DEDUP_CAPACITY
            && let Some(old) = self.forward_dedup_order.pop_front()
        {
            self.forward_dedup.remove(&old);
        }
        self.forward_dedup.insert(fingerprint);
        self.forward_dedup_order.push_back(fingerprint);

        tracing::debug!(
            local_node = ?self.node_id,
            origin = ?fwd.origin_node,
            topic = %fwd.topic,
            qos = fwd.qos,
            retain = fwd.retain,
            payload_len = fwd.payload.len(),
            target_count = fwd.targets.len(),
            ?from,
            "received forwarded publish"
        );

        self.transport
            .queue_routed_publish(routed_from_forwarded(fwd))
            .await;
    }

    fn forward_fingerprint(fwd: &ForwardedPublish) -> u64 {
        use std::collections::hash_map::DefaultHasher;
        use std::hash::{Hash, Hasher};

        let mut hasher = DefaultHasher::new();
        fwd.origin_node.hash(&mut hasher);
        fwd.timestamp_us.hash(&mut hasher);
        fwd.topic.hash(&mut hasher);
        fwd.payload.hash(&mut hasher);
        hasher.finish()
    }

    pub async fn start_partition_migration(
        &mut self,
        partition: PartitionId,
        old_primary: NodeId,
        new_primary: NodeId,
        epoch: Epoch,
    ) {
        self.migration_manager.start_migration(
            partition,
            old_primary,
            new_primary,
            epoch,
            self.current_time,
        );

        if new_primary == self.node_id {
            self.request_snapshot(partition, old_primary).await;
        }
    }

    #[must_use]
    pub fn is_migrating(&self, partition: PartitionId) -> bool {
        self.migration_manager.is_migrating(partition)
    }

    #[must_use]
    pub fn migration_phase(&self, partition: PartitionId) -> Option<MigrationPhase> {
        self.migration_manager.get_phase(partition)
    }

    pub fn complete_migration(&mut self, partition: PartitionId) {
        if let Some(state) = self.migration_manager.complete_migration(partition) {
            tracing::info!(
                ?partition,
                old_primary = state.old_primary.get(),
                new_primary = state.new_primary.get(),
                "migration completed"
            );
        }
    }

    #[must_use]
    pub fn migration_manager(&self) -> &MigrationManager {
        &self.migration_manager
    }

    pub async fn set_draining(&mut self, draining: bool) {
        self.draining = draining;
        if draining {
            tracing::info!(node_id = self.node_id.get(), "node entering draining mode");
            let msg = ClusterMessage::DrainNotification {
                node_id: self.node_id,
            };
            if let Err(error) = self.transport.broadcast(msg).await {
                tracing::warn!(%error, "drain notification broadcast failed");
            }
        } else {
            tracing::info!(node_id = self.node_id.get(), "node exiting draining mode");
        }
    }

    #[must_use]
    pub fn is_draining(&self) -> bool {
        self.draining
    }

    #[must_use]
    pub fn pending_writes_empty(&self) -> bool {
        self.pending.is_empty()
    }

    #[must_use]
    pub fn pending_write_count(&self) -> usize {
        self.pending.len()
    }

    #[must_use]
    pub fn can_shutdown_safely(&self) -> bool {
        self.draining && self.pending.is_empty() && self.outgoing_snapshots.is_empty()
    }

    #[must_use]
    pub fn active_migrations_count(&self) -> usize {
        self.migration_manager.migration_count()
    }

    pub async fn complete_pending_unique_work(
        &mut self,
        local_reserved: Vec<(String, Vec<u8>)>,
        remote_results: RemoteReserveResult,
        continuation: UniqueCheckContinuation,
    ) {
        match continuation {
            UniqueCheckContinuation::CreateFromNodeController {
                from,
                response_request_id,
                entity,
                id,
                data,
                data_bytes,
                request_id,
                now_ms,
                sender,
                client_id,
                response_topic,
                correlation_data,
            } => {
                let origin = EventOrigin::new(sender.as_deref(), client_id.as_deref());
                let response_payload = match remote_results {
                    Err((failure, confirmed)) => {
                        self.release_unique_check_reservations(
                            &entity,
                            &request_id,
                            &local_reserved,
                            &confirmed,
                        )
                        .await;
                        Self::json_error(failure.http_code(), &failure.message())
                    }
                    Ok(confirmed_remotes) => {
                        match self
                            .db_create_with_event(
                                &entity,
                                &id,
                                &data_bytes,
                                data.clone(),
                                now_ms,
                                origin,
                            )
                            .await
                        {
                            Ok(db_entity) => {
                                self.commit_unique_constraints(&entity, &data, &request_id)
                                    .await;
                                crate::cluster::db_handler::helpers::json_ok_with_id(
                                    db_entity.id_str(),
                                    &data,
                                )
                            }
                            Err(error) => {
                                self.release_unique_check_reservations(
                                    &entity,
                                    &request_id,
                                    &local_reserved,
                                    &confirmed_remotes,
                                )
                                .await;
                                crate::cluster::db_handler::helpers::json_record_write_failure(
                                    &entity, &id, error,
                                )
                            }
                        }
                    }
                };

                self.send_json_db_reply(
                    from,
                    JsonDbResponse::new(
                        response_request_id,
                        response_payload,
                        response_topic,
                        correlation_data,
                    ),
                )
                .await;
            }
            UniqueCheckContinuation::UpdateFromNodeController {
                from,
                response_request_id,
                entity,
                id,
                update,
                partition,
                request_id,
                now_ms,
                new_diff,
                old_diff,
                sender,
                client_id,
                response_topic,
                correlation_data,
            } => {
                let origin = EventOrigin::new(sender.as_deref(), client_id.as_deref());
                let response_payload = match remote_results.map(|confirmed| {
                    let merged = self.rebased_update(&entity, &id, &update);
                    (confirmed, merged)
                }) {
                    Err((failure, confirmed)) => {
                        self.release_unique_check_reservations(
                            &entity,
                            &request_id,
                            &local_reserved,
                            &confirmed,
                        )
                        .await;
                        Self::json_error(failure.http_code(), &failure.message())
                    }
                    Ok((confirmed_remotes, Err(refusal))) => {
                        self.release_unique_check_reservations(
                            &entity,
                            &request_id,
                            &local_reserved,
                            &confirmed_remotes,
                        )
                        .await;
                        refusal
                    }
                    Ok((confirmed_remotes, Ok(merged_data))) => {
                        let data_bytes = serde_json::to_vec(&merged_data).unwrap_or_default();
                        match self
                            .db_update_with_event(
                                &entity,
                                &id,
                                &data_bytes,
                                merged_data.clone(),
                                now_ms,
                                origin,
                            )
                            .await
                        {
                            Ok(db_entity) => {
                                self.commit_unique_constraints(&entity, &new_diff, &request_id)
                                    .await;
                                self.release_unique_constraints(
                                    &entity, &id, &old_diff, partition, &id, now_ms,
                                )
                                .await;
                                crate::cluster::db_handler::helpers::json_ok_with_id(
                                    db_entity.id_str(),
                                    &merged_data,
                                )
                            }
                            Err(error) => {
                                self.release_unique_check_reservations(
                                    &entity,
                                    &request_id,
                                    &local_reserved,
                                    &confirmed_remotes,
                                )
                                .await;
                                crate::cluster::db_handler::helpers::json_record_write_failure(
                                    &entity, &id, error,
                                )
                            }
                        }
                    }
                };

                self.send_json_db_reply(
                    from,
                    JsonDbResponse::new(
                        response_request_id,
                        response_payload,
                        response_topic,
                        correlation_data,
                    ),
                )
                .await;
            }
            UniqueCheckContinuation::CreateFromDbHandler { .. }
            | UniqueCheckContinuation::UpdateFromDbHandler { .. } => {}
        }
    }
}

pub(crate) fn elapsed_micros(start: std::time::Instant) -> u64 {
    u64::try_from(start.elapsed().as_micros()).unwrap_or(u64::MAX)
}

pub(crate) type RemoteReservations = Vec<(String, Vec<u8>, NodeId)>;
pub(crate) type RemoteReserveResult =
    Result<RemoteReservations, (ReserveFailure, RemoteReservations)>;

pub(crate) struct RefusedWrite {
    pub(crate) error: ReplicationError,
    pub(crate) event: Option<crate::cluster::protocol::ChangeEventRecord>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReplicationError {
    NotPrimary,
    TooManyPending,
    QuorumFailed,
    Timeout,
    StoreFailed,
    TooLarge { frame_size: usize },
}

impl std::fmt::Display for ReplicationError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotPrimary => write!(f, "not primary for partition"),
            Self::TooManyPending => write!(f, "too many pending writes"),
            Self::QuorumFailed => write!(f, "quorum failed"),
            Self::Timeout => write!(f, "replication timeout"),
            Self::StoreFailed => write!(f, "failed to apply write to the local store"),
            Self::TooLarge { frame_size } => write!(
                f,
                "the replication write needs {frame_size} bytes, over the {} byte cluster frame limit",
                crate::cluster::quic_transport::MAX_MESSAGE_SIZE
            ),
        }
    }
}

impl std::error::Error for ReplicationError {}

fn routed_from_forwarded(fwd: &ForwardedPublish) -> RoutedPublish {
    RoutedPublish {
        topic: fwd.topic.clone(),
        payload: fwd.payload.clone(),
        qos: fwd.qos,
        user_properties: fwd.user_properties.clone(),
        order_key: fwd.order_key.clone(),
        share_groups: fwd.share_groups().map(<[String]>::to_vec),
        properties: fwd.properties().cloned().unwrap_or_default(),
    }
}
