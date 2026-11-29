// Copyright 2025-2026 LabOverWire. All rights reserved.
// SPDX-License-Identifier: AGPL-3.0-only

use super::protocol::{
    BatchReadRequest, BatchReadResponse, CatchupRequest, CatchupResponse, ChangeEventDelivery,
    ChangeEventMark, FkCheckRequest, FkCheckResponse, FkReverseLookupRequest,
    FkReverseLookupResponse, ForwardedPublish, Heartbeat, JsonDbRequest, JsonDbResponse,
    PresenceBroadcast, QueryRequest, QueryResponse, ReplicationAck, ReplicationWrite,
    ResyncRequest, SubscriptionResync, TopicSubscriptionBroadcast, UniqueCommitRequest,
    UniqueCommitResponse, UniqueReassertRequest, UniqueReleaseRequest, UniqueReleaseResponse,
    UniqueReplicateAck, UniqueReserveRequest, UniqueReserveResponse, UniqueSealRequest,
    UniqueSealResponse, WildcardBroadcast,
};
use super::raft::{
    AppendEntriesRequest, AppendEntriesResponse, InstallSnapshotRequest, PartitionUpdate,
    RequestVoteRequest, RequestVoteResponse,
};
use super::snapshot::{SnapshotChunk, SnapshotComplete, SnapshotRequest};
use super::{NodeId, PartitionId};
use bebytes::BeBytes;
use std::fmt::Debug;

#[derive(Debug, Clone)]
pub enum ClusterMessage {
    Heartbeat(Heartbeat),
    Write(ReplicationWrite),
    WriteRequest(ReplicationWrite),
    Ack(ReplicationAck),
    DeathNotice {
        node_id: NodeId,
    },
    DrainNotification {
        node_id: NodeId,
    },
    RequestVote(RequestVoteRequest),
    RequestVoteResponse(RequestVoteResponse),
    AppendEntries(AppendEntriesRequest),
    AppendEntriesResponse(AppendEntriesResponse),
    InstallSnapshot(Box<InstallSnapshotRequest>),
    CatchupRequest(CatchupRequest),
    CatchupResponse(CatchupResponse),
    ForwardedPublish(ForwardedPublish),
    ChangeEvent(ChangeEventDelivery),
    ChangeEventAck(ChangeEventMark),
    ChangeEventPrune(ChangeEventMark),
    SnapshotRequest(SnapshotRequest),
    SnapshotChunk(SnapshotChunk),
    SnapshotComplete(SnapshotComplete),
    QueryRequest {
        partition: PartitionId,
        request: QueryRequest,
    },
    QueryResponse(QueryResponse),
    BatchReadRequest(BatchReadRequest),
    BatchReadResponse(BatchReadResponse),
    PresenceBroadcast(PresenceBroadcast),
    WildcardBroadcast(WildcardBroadcast),
    TopicSubscriptionBroadcast(TopicSubscriptionBroadcast),
    SubscriptionResyncRequest(ResyncRequest),
    SubscriptionResync(SubscriptionResync),
    PartitionUpdate(PartitionUpdate),
    JsonDbRequest {
        partition: PartitionId,
        request: JsonDbRequest,
    },
    JsonDbResponse(JsonDbResponse),
    UniqueReserveRequest(UniqueReserveRequest),
    UniqueReserveResponse(UniqueReserveResponse),
    UniqueCommitRequest(UniqueCommitRequest),
    UniqueCommitResponse(UniqueCommitResponse),
    UniqueReleaseRequest(UniqueReleaseRequest),
    UniqueReleaseResponse(UniqueReleaseResponse),
    UniqueReassertRequest(UniqueReassertRequest),
    UniqueReplicate {
        request_id: u64,
        write: ReplicationWrite,
    },
    UniqueReplicateAck(UniqueReplicateAck),
    UniqueSealRequest(UniqueSealRequest),
    UniqueSealResponse(UniqueSealResponse),
    FkCheckRequest(FkCheckRequest),
    FkCheckResponse(FkCheckResponse),
    FkReverseLookupRequest(FkReverseLookupRequest),
    FkReverseLookupResponse(FkReverseLookupResponse),
}

impl ClusterMessage {
    #[must_use]
    pub fn starts_snapshot_transfer(&self) -> bool {
        matches!(self, Self::SnapshotChunk(chunk) if chunk.chunk_index == 0)
    }

    #[must_use]
    pub fn is_snapshot_transfer(&self) -> bool {
        matches!(self, Self::SnapshotChunk(_))
    }

    #[must_use]
    pub fn is_control_plane(&self) -> bool {
        matches!(
            self,
            Self::Heartbeat(_)
                | Self::DeathNotice { .. }
                | Self::DrainNotification { .. }
                | Self::RequestVote(_)
                | Self::RequestVoteResponse(_)
                | Self::AppendEntries(_)
                | Self::AppendEntriesResponse(_)
                | Self::InstallSnapshot(_)
                | Self::PartitionUpdate(_)
        )
    }

    #[must_use]
    pub fn message_type(&self) -> u8 {
        match self {
            Self::Heartbeat(_) => 0,
            Self::Write(_) => 10,
            Self::WriteRequest(_) => 15,
            Self::Ack(_) => 11,
            Self::DeathNotice { .. } => 2,
            Self::DrainNotification { .. } => 3,
            Self::RequestVote(_) => 20,
            Self::RequestVoteResponse(_) => 21,
            Self::AppendEntries(_) => 22,
            Self::AppendEntriesResponse(_) => 23,
            Self::InstallSnapshot(_) => 24,
            Self::CatchupRequest(_) => 12,
            Self::CatchupResponse(_) => 13,
            Self::ForwardedPublish(_) => 30,
            Self::ChangeEvent(_) => 31,
            Self::ChangeEventAck(_) => 32,
            Self::ChangeEventPrune(_) => 33,
            Self::SnapshotRequest(_) => 40,
            Self::SnapshotChunk(_) => 41,
            Self::SnapshotComplete(_) => 42,
            Self::QueryRequest { .. } => 50,
            Self::QueryResponse(_) => 51,
            Self::BatchReadRequest(_) => 52,
            Self::BatchReadResponse(_) => 53,
            Self::PresenceBroadcast(_) => 62,
            Self::WildcardBroadcast(_) => 60,
            Self::TopicSubscriptionBroadcast(_) => 61,
            Self::SubscriptionResyncRequest(_) => 63,
            Self::SubscriptionResync(_) => 64,
            Self::PartitionUpdate(_) => 70,
            Self::JsonDbRequest { .. } => 54,
            Self::JsonDbResponse(_) => 55,
            Self::UniqueReserveRequest(_) => 80,
            Self::UniqueReserveResponse(_) => 81,
            Self::UniqueCommitRequest(_) => 82,
            Self::UniqueCommitResponse(_) => 83,
            Self::UniqueReleaseRequest(_) => 84,
            Self::UniqueReleaseResponse(_) => 85,
            Self::UniqueReassertRequest(_) => 86,
            Self::UniqueReplicate { .. } => 87,
            Self::UniqueReplicateAck(_) => 88,
            Self::UniqueSealRequest(_) => 89,
            Self::UniqueSealResponse(_) => 94,
            Self::FkCheckRequest(_) => 90,
            Self::FkCheckResponse(_) => 91,
            Self::FkReverseLookupRequest(_) => 92,
            Self::FkReverseLookupResponse(_) => 93,
        }
    }

    #[must_use]
    pub fn type_name(&self) -> &'static str {
        match self {
            Self::Heartbeat(_) => "Heartbeat",
            Self::Write(_) => "Write",
            Self::WriteRequest(_) => "WriteRequest",
            Self::Ack(_) => "Ack",
            Self::DeathNotice { .. } => "DeathNotice",
            Self::DrainNotification { .. } => "DrainNotification",
            Self::RequestVote(_) => "RequestVote",
            Self::RequestVoteResponse(_) => "RequestVoteResponse",
            Self::AppendEntries(_) => "AppendEntries",
            Self::AppendEntriesResponse(_) => "AppendEntriesResponse",
            Self::InstallSnapshot(_) => "InstallSnapshot",
            Self::CatchupRequest(_) => "CatchupRequest",
            Self::CatchupResponse(_) => "CatchupResponse",
            Self::ForwardedPublish(_) => "ForwardedPublish",
            Self::ChangeEvent(_) => "ChangeEvent",
            Self::ChangeEventAck(_) => "ChangeEventAck",
            Self::ChangeEventPrune(_) => "ChangeEventPrune",
            Self::SnapshotRequest(_) => "SnapshotRequest",
            Self::SnapshotChunk(_) => "SnapshotChunk",
            Self::SnapshotComplete(_) => "SnapshotComplete",
            Self::QueryRequest { .. } => "QueryRequest",
            Self::QueryResponse(_) => "QueryResponse",
            Self::BatchReadRequest(_) => "BatchReadRequest",
            Self::BatchReadResponse(_) => "BatchReadResponse",
            Self::PresenceBroadcast(_) => "PresenceBroadcast",
            Self::WildcardBroadcast(_) => "WildcardBroadcast",
            Self::TopicSubscriptionBroadcast(_) => "TopicSubscriptionBroadcast",
            Self::SubscriptionResyncRequest(_) => "SubscriptionResyncRequest",
            Self::SubscriptionResync(_) => "SubscriptionResync",
            Self::PartitionUpdate(_) => "PartitionUpdate",
            Self::JsonDbRequest { .. } => "JsonDbRequest",
            Self::JsonDbResponse(_) => "JsonDbResponse",
            Self::UniqueReserveRequest(_) => "UniqueReserveRequest",
            Self::UniqueReserveResponse(_) => "UniqueReserveResponse",
            Self::UniqueCommitRequest(_) => "UniqueCommitRequest",
            Self::UniqueCommitResponse(_) => "UniqueCommitResponse",
            Self::UniqueReleaseRequest(_) => "UniqueReleaseRequest",
            Self::UniqueReleaseResponse(_) => "UniqueReleaseResponse",
            Self::UniqueReassertRequest(_) => "UniqueReassertRequest",
            Self::UniqueReplicate { .. } => "UniqueReplicate",
            Self::UniqueReplicateAck(_) => "UniqueReplicateAck",
            Self::UniqueSealRequest(_) => "UniqueSealRequest",
            Self::UniqueSealResponse(_) => "UniqueSealResponse",
            Self::FkCheckRequest(_) => "FkCheckRequest",
            Self::FkCheckResponse(_) => "FkCheckResponse",
            Self::FkReverseLookupRequest(_) => "FkReverseLookupRequest",
            Self::FkReverseLookupResponse(_) => "FkReverseLookupResponse",
        }
    }

    pub fn encode_payload(&self, buf: &mut Vec<u8>) {
        match self {
            Self::Heartbeat(hb) => buf.extend_from_slice(&hb.to_be_bytes()),
            Self::Write(w) | Self::WriteRequest(w) => match w.to_bytes() {
                Some(bytes) => buf.extend_from_slice(&bytes),
                None => tracing::warn!(
                    entity = w.entity,
                    sequence = w.sequence,
                    "replication write too long to encode"
                ),
            },
            Self::Ack(ack) => buf.extend_from_slice(&ack.to_be_bytes()),
            Self::DeathNotice { node_id } | Self::DrainNotification { node_id } => {
                buf.extend_from_slice(&node_id.get().to_be_bytes());
            }
            Self::RequestVote(req) => buf.extend_from_slice(&req.to_be_bytes()),
            Self::RequestVoteResponse(resp) => buf.extend_from_slice(&resp.to_be_bytes()),
            Self::AppendEntries(req) => buf.extend_from_slice(&req.to_bytes()),
            Self::AppendEntriesResponse(resp) => buf.extend_from_slice(&resp.to_be_bytes()),
            Self::InstallSnapshot(req) => buf.extend_from_slice(&req.to_bytes()),
            Self::CatchupRequest(req) => buf.extend_from_slice(&req.to_be_bytes()),
            Self::CatchupResponse(resp) => match resp.to_bytes() {
                Some(bytes) => buf.extend_from_slice(&bytes),
                None => tracing::warn!(
                    partition = resp.partition.get(),
                    "catchup response too long to encode"
                ),
            },
            Self::ForwardedPublish(fwd) => buf.extend_from_slice(&fwd.to_bytes()),
            Self::ChangeEvent(delivery) => match delivery.to_bytes() {
                Some(bytes) => buf.extend_from_slice(&bytes),
                None => tracing::warn!(
                    partition = delivery.partition.get(),
                    topic = %delivery.record.topic,
                    "change event too long to encode"
                ),
            },
            Self::ChangeEventAck(mark) | Self::ChangeEventPrune(mark) => {
                buf.extend_from_slice(&mark.to_bytes());
            }
            Self::SnapshotRequest(req) => buf.extend_from_slice(&req.to_be_bytes()),
            Self::SnapshotChunk(chunk) => buf.extend_from_slice(&chunk.to_bytes()),
            Self::SnapshotComplete(complete) => buf.extend_from_slice(&complete.to_be_bytes()),
            Self::QueryRequest { partition, request } => {
                buf.extend_from_slice(&partition.get().to_be_bytes());
                buf.extend_from_slice(&request.to_bytes());
            }
            Self::QueryResponse(resp) => buf.extend_from_slice(&resp.to_bytes()),
            Self::BatchReadRequest(req) => buf.extend_from_slice(&req.to_bytes()),
            Self::BatchReadResponse(resp) => buf.extend_from_slice(&resp.to_bytes()),
            Self::PresenceBroadcast(b) => buf.extend_from_slice(&b.to_be_bytes()),
            Self::WildcardBroadcast(b) => buf.extend_from_slice(&b.to_be_bytes()),
            Self::TopicSubscriptionBroadcast(b) => buf.extend_from_slice(&b.to_be_bytes()),
            Self::SubscriptionResyncRequest(request) => buf.extend_from_slice(&request.to_bytes()),
            Self::SubscriptionResync(resync) => match resync.to_bytes() {
                Some(bytes) => buf.extend_from_slice(&bytes),
                None => tracing::warn!(
                    clients = resync.clients.len(),
                    "subscription resync too long to encode"
                ),
            },
            Self::PartitionUpdate(u) => buf.extend_from_slice(&u.to_be_bytes()),
            Self::JsonDbRequest { partition, request } => {
                buf.extend_from_slice(&partition.get().to_be_bytes());
                match request.to_bytes() {
                    Some(bytes) => buf.extend_from_slice(&bytes),
                    None => tracing::warn!(
                        request_id = request.request_id,
                        entity = request.entity,
                        "json db request field too long to encode"
                    ),
                }
            }
            Self::JsonDbResponse(resp) => match resp.to_bytes() {
                Some(bytes) => buf.extend_from_slice(&bytes),
                None => tracing::warn!(
                    request_id = resp.request_id,
                    "json db response field too long to encode"
                ),
            },
            constraint @ (Self::UniqueReserveRequest(_)
            | Self::UniqueReserveResponse(_)
            | Self::UniqueCommitRequest(_)
            | Self::UniqueCommitResponse(_)
            | Self::UniqueReleaseRequest(_)
            | Self::UniqueReleaseResponse(_)
            | Self::UniqueReassertRequest(_)
            | Self::UniqueReplicate { .. }
            | Self::UniqueReplicateAck(_)
            | Self::UniqueSealRequest(_)
            | Self::UniqueSealResponse(_)
            | Self::FkCheckRequest(_)
            | Self::FkCheckResponse(_)
            | Self::FkReverseLookupRequest(_)
            | Self::FkReverseLookupResponse(_)) => constraint.encode_constraint_payload(buf),
        }
    }

    fn encode_constraint_payload(&self, buf: &mut Vec<u8>) {
        match self {
            Self::UniqueReserveRequest(req) => buf.extend_from_slice(&req.to_be_bytes()),
            Self::UniqueReserveResponse(resp) => buf.extend_from_slice(&resp.to_be_bytes()),
            Self::UniqueCommitRequest(req) => buf.extend_from_slice(&req.to_be_bytes()),
            Self::UniqueCommitResponse(resp) => buf.extend_from_slice(&resp.to_be_bytes()),
            Self::UniqueReleaseRequest(req) => buf.extend_from_slice(&req.to_be_bytes()),
            Self::UniqueReleaseResponse(resp) => buf.extend_from_slice(&resp.to_be_bytes()),
            Self::UniqueReassertRequest(req) => buf.extend_from_slice(&req.to_be_bytes()),
            Self::UniqueReplicate { request_id, write } => {
                buf.extend_from_slice(&request_id.to_be_bytes());
                match write.to_bytes() {
                    Some(bytes) => buf.extend_from_slice(&bytes),
                    None => tracing::warn!(
                        request_id,
                        entity = write.entity,
                        "unique replicate write too long to encode"
                    ),
                }
            }
            Self::UniqueReplicateAck(ack) => buf.extend_from_slice(&ack.to_be_bytes()),
            Self::UniqueSealRequest(req) => buf.extend_from_slice(&req.to_be_bytes()),
            Self::UniqueSealResponse(resp) => buf.extend_from_slice(&resp.to_be_bytes()),
            Self::FkCheckRequest(req) => buf.extend_from_slice(&req.to_be_bytes()),
            Self::FkCheckResponse(resp) => buf.extend_from_slice(&resp.to_be_bytes()),
            Self::FkReverseLookupRequest(req) => buf.extend_from_slice(&req.to_be_bytes()),
            Self::FkReverseLookupResponse(resp) => buf.extend_from_slice(&resp.to_be_bytes()),
            _ => {}
        }
    }
}

impl ClusterMessage {
    #[must_use]
    pub fn decode_from_wire(msg_type: u8, data: &[u8]) -> Option<Self> {
        match msg_type {
            0 => {
                let (hb, _) = Heartbeat::try_from_be_bytes(data).ok()?;
                Some(Self::Heartbeat(hb))
            }
            2 => Self::decode_node_id_message(data, |n| Self::DeathNotice { node_id: n }),
            3 => Self::decode_node_id_message(data, |n| Self::DrainNotification { node_id: n }),
            10 => Some(Self::Write(ReplicationWrite::from_bytes(data)?)),
            11 => {
                let (ack, _) = ReplicationAck::try_from_be_bytes(data).ok()?;
                Some(Self::Ack(ack))
            }
            12 => {
                let (req, _) = CatchupRequest::try_from_be_bytes(data).ok()?;
                Some(Self::CatchupRequest(req))
            }
            13 => Some(Self::CatchupResponse(CatchupResponse::from_bytes(data)?)),
            15 => Some(Self::WriteRequest(ReplicationWrite::from_bytes(data)?)),
            20 => {
                let (req, _) = RequestVoteRequest::try_from_be_bytes(data).ok()?;
                Some(Self::RequestVote(req))
            }
            21 => {
                let (resp, _) = RequestVoteResponse::try_from_be_bytes(data).ok()?;
                Some(Self::RequestVoteResponse(resp))
            }
            22 => Some(Self::AppendEntries(AppendEntriesRequest::from_bytes(data)?)),
            23 => {
                let (resp, _) = AppendEntriesResponse::try_from_be_bytes(data).ok()?;
                Some(Self::AppendEntriesResponse(resp))
            }
            24 => Some(Self::InstallSnapshot(Box::new(
                InstallSnapshotRequest::from_bytes(data)?,
            ))),
            30 => Some(Self::ForwardedPublish(ForwardedPublish::from_bytes(data)?)),
            31 => Some(Self::ChangeEvent(ChangeEventDelivery::from_bytes(data)?)),
            32 => Some(Self::ChangeEventAck(ChangeEventMark::from_bytes(data)?)),
            33 => Some(Self::ChangeEventPrune(ChangeEventMark::from_bytes(data)?)),
            40 => {
                let (req, _) = SnapshotRequest::try_from_be_bytes(data).ok()?;
                Some(Self::SnapshotRequest(req))
            }
            41 => Some(Self::SnapshotChunk(SnapshotChunk::from_bytes(data)?)),
            42 => {
                let (complete, _) = SnapshotComplete::try_from_be_bytes(data).ok()?;
                Some(Self::SnapshotComplete(complete))
            }
            50 => Self::decode_partitioned_request(data, |p, d| {
                QueryRequest::from_bytes(d).map(|r| Self::QueryRequest {
                    partition: p,
                    request: r,
                })
            }),
            51 => Some(Self::QueryResponse(QueryResponse::from_bytes(data)?)),
            52 => Some(Self::BatchReadRequest(BatchReadRequest::from_bytes(data)?)),
            53 => Some(Self::BatchReadResponse(BatchReadResponse::from_bytes(
                data,
            )?)),
            54 => Self::decode_partitioned_request(data, |p, d| {
                JsonDbRequest::from_bytes(d).map(|r| Self::JsonDbRequest {
                    partition: p,
                    request: r,
                })
            }),
            55 => Some(Self::JsonDbResponse(JsonDbResponse::from_bytes(data)?)),
            60 => {
                let (broadcast, _) = WildcardBroadcast::try_from_be_bytes(data).ok()?;
                Some(Self::WildcardBroadcast(broadcast))
            }
            61 => {
                let (broadcast, _) = TopicSubscriptionBroadcast::try_from_be_bytes(data).ok()?;
                Some(Self::TopicSubscriptionBroadcast(broadcast))
            }
            62 => {
                let (broadcast, _) = PresenceBroadcast::try_from_be_bytes(data).ok()?;
                Some(Self::PresenceBroadcast(broadcast))
            }
            63 => Some(Self::SubscriptionResyncRequest(ResyncRequest::from_bytes(
                data,
            )?)),
            64 => Some(Self::SubscriptionResync(SubscriptionResync::from_bytes(
                data,
            )?)),
            70 => {
                let (update, _) = PartitionUpdate::try_from_be_bytes(data).ok()?;
                Some(Self::PartitionUpdate(update))
            }
            80..=94 => Self::decode_constraint_message(msg_type, data),
            _ => None,
        }
    }

    fn decode_constraint_message(msg_type: u8, data: &[u8]) -> Option<Self> {
        match msg_type {
            80 => {
                let (req, _) = UniqueReserveRequest::try_from_be_bytes(data).ok()?;
                Some(Self::UniqueReserveRequest(req))
            }
            81 => {
                let (resp, _) = UniqueReserveResponse::try_from_be_bytes(data).ok()?;
                Some(Self::UniqueReserveResponse(resp))
            }
            82 => {
                let (req, _) = UniqueCommitRequest::try_from_be_bytes(data).ok()?;
                Some(Self::UniqueCommitRequest(req))
            }
            83 => {
                let (resp, _) = UniqueCommitResponse::try_from_be_bytes(data).ok()?;
                Some(Self::UniqueCommitResponse(resp))
            }
            84 => {
                let req = UniqueReleaseRequest::decode_compat(data)?;
                Some(Self::UniqueReleaseRequest(req))
            }
            85 => {
                let (resp, _) = UniqueReleaseResponse::try_from_be_bytes(data).ok()?;
                Some(Self::UniqueReleaseResponse(resp))
            }
            86 => {
                let req = UniqueReassertRequest::decode_compat(data)?;
                Some(Self::UniqueReassertRequest(req))
            }
            87 => {
                if data.len() < 8 {
                    return None;
                }
                let request_id = u64::from_be_bytes(data[..8].try_into().ok()?);
                let write = ReplicationWrite::from_bytes(&data[8..])?;
                Some(Self::UniqueReplicate { request_id, write })
            }
            88 => {
                let (ack, _) = UniqueReplicateAck::try_from_be_bytes(data).ok()?;
                Some(Self::UniqueReplicateAck(ack))
            }
            89 => {
                let (req, _) = UniqueSealRequest::try_from_be_bytes(data).ok()?;
                Some(Self::UniqueSealRequest(req))
            }
            94 => {
                let (resp, _) = UniqueSealResponse::try_from_be_bytes(data).ok()?;
                Some(Self::UniqueSealResponse(resp))
            }
            90 => {
                let (req, _) = FkCheckRequest::try_from_be_bytes(data).ok()?;
                if req.version != FkCheckRequest::VERSION {
                    tracing::warn!(
                        expected = FkCheckRequest::VERSION,
                        got = req.version,
                        "FK check request version mismatch"
                    );
                    return None;
                }
                Some(Self::FkCheckRequest(req))
            }
            91 => {
                let (resp, _) = FkCheckResponse::try_from_be_bytes(data).ok()?;
                if resp.version != FkCheckResponse::VERSION {
                    tracing::warn!(
                        expected = FkCheckResponse::VERSION,
                        got = resp.version,
                        "FK check response version mismatch"
                    );
                    return None;
                }
                Some(Self::FkCheckResponse(resp))
            }
            92 => {
                let (req, _) = FkReverseLookupRequest::try_from_be_bytes(data).ok()?;
                if req.version != FkReverseLookupRequest::VERSION {
                    tracing::warn!(
                        expected = FkReverseLookupRequest::VERSION,
                        got = req.version,
                        "FK reverse lookup request version mismatch"
                    );
                    return None;
                }
                Some(Self::FkReverseLookupRequest(req))
            }
            93 => {
                let (resp, _) = FkReverseLookupResponse::try_from_be_bytes(data).ok()?;
                if resp.version != FkReverseLookupResponse::VERSION {
                    tracing::warn!(
                        expected = FkReverseLookupResponse::VERSION,
                        got = resp.version,
                        "FK reverse lookup response version mismatch"
                    );
                    return None;
                }
                Some(Self::FkReverseLookupResponse(resp))
            }
            _ => None,
        }
    }

    fn decode_node_id_message(data: &[u8], f: fn(NodeId) -> Self) -> Option<Self> {
        if data.len() < 2 {
            return None;
        }
        let id = u16::from_be_bytes([data[0], data[1]]);
        NodeId::validated(id).map(f)
    }

    fn decode_partitioned_request(
        data: &[u8],
        f: impl FnOnce(PartitionId, &[u8]) -> Option<Self>,
    ) -> Option<Self> {
        if data.len() < 2 {
            return None;
        }
        let partition_id = u16::from_be_bytes([data[0], data[1]]);
        let partition = PartitionId::new(partition_id)?;
        f(partition, &data[2..])
    }
}

#[derive(Debug, Clone)]
pub struct InboundMessage {
    pub from: NodeId,
    pub message: ClusterMessage,
    pub received_at: u64,
}

impl InboundMessage {
    #[must_use]
    pub fn parse_from_payload(payload: &[u8], local_node: NodeId) -> Option<Self> {
        if payload.len() < 3 {
            return None;
        }

        let from_id = u16::from_be_bytes([payload[0], payload[1]]);
        let from = NodeId::validated(from_id)?;

        if from == local_node {
            return None;
        }

        let msg_type = payload[2];
        let data = &payload[3..];
        let message = ClusterMessage::decode_from_wire(msg_type, data)?;

        let received_at = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX));

        Some(Self {
            from,
            message,
            received_at,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RoutedPublish {
    pub topic: String,
    pub payload: Vec<u8>,
    pub qos: u8,
    pub user_properties: Vec<(String, String)>,
    pub order_key: Option<String>,
    pub share_groups: Option<Vec<String>>,
    pub properties: super::PublishProperties,
}

pub trait ClusterTransport: Send + Sync + Debug + Clone {
    fn local_node(&self) -> NodeId;

    fn send(
        &self,
        to: NodeId,
        message: ClusterMessage,
    ) -> impl std::future::Future<Output = Result<(), TransportError>> + Send;

    fn broadcast(
        &self,
        message: ClusterMessage,
    ) -> impl std::future::Future<Output = Result<(), TransportError>> + Send;

    fn send_to_partition_primary(
        &self,
        partition: PartitionId,
        message: ClusterMessage,
    ) -> impl std::future::Future<Output = Result<(), TransportError>> + Send;

    /// Node ids this transport can deliver to directly, or `None` when the transport is
    /// broker-mediated and has no notion of a direct peer.
    fn direct_peers(&self) -> impl std::future::Future<Output = Option<Vec<NodeId>>> + Send;

    fn recv(&self) -> Option<InboundMessage>;

    fn pending_count(&self) -> usize;

    fn try_recv_timeout(&self, timeout_ms: u64) -> Option<InboundMessage>;

    fn requeue(&self, msg: InboundMessage);

    fn queue_local_publish(
        &self,
        topic: String,
        payload: Vec<u8>,
        qos: u8,
    ) -> impl std::future::Future<Output = ()> + Send;

    fn queue_local_response(
        &self,
        topic: String,
        payload: Vec<u8>,
        qos: u8,
        correlation_data: Option<Vec<u8>>,
    ) -> impl std::future::Future<Output = ()> + Send;

    fn queue_routed_publish(
        &self,
        publish: RoutedPublish,
    ) -> impl std::future::Future<Output = ()> + Send {
        self.queue_local_publish_with_properties(
            publish.topic,
            publish.payload,
            publish.qos,
            publish.user_properties,
        )
    }

    fn deliver_routed_publish(
        &self,
        publish: RoutedPublish,
    ) -> impl std::future::Future<Output = bool> + Send {
        async {
            self.queue_routed_publish(publish).await;
            true
        }
    }

    fn queue_local_publish_retained(
        &self,
        topic: String,
        payload: Vec<u8>,
        qos: u8,
    ) -> impl std::future::Future<Output = ()> + Send;

    fn queue_retained_refresh(&self, topic: String)
    -> impl std::future::Future<Output = ()> + Send;

    fn queue_local_publish_with_properties(
        &self,
        topic: String,
        payload: Vec<u8>,
        qos: u8,
        user_properties: Vec<(String, String)>,
    ) -> impl std::future::Future<Output = ()> + Send;
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TransportError {
    NodeNotFound(NodeId),
    PartitionNotFound(PartitionId),
    NetworkPartitioned,
    SendFailed(String),
    ReceiveFailed(String),
    SendQueueFull(NodeId),
    NotConnected,
    MessageTooLarge { size: usize, max: usize },
    Setup(String),
}

impl std::fmt::Display for TransportError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NodeNotFound(id) => write!(f, "node {} not found", id.get()),
            Self::PartitionNotFound(id) => write!(f, "partition {} not found", id.get()),
            Self::NetworkPartitioned => write!(f, "network partitioned"),
            Self::SendFailed(msg) => write!(f, "send failed: {msg}"),
            Self::ReceiveFailed(msg) => write!(f, "receive failed: {msg}"),
            Self::SendQueueFull(id) => write!(f, "send queue full for node {}", id.get()),
            Self::NotConnected => write!(f, "not connected"),
            Self::MessageTooLarge { size, max } => {
                write!(f, "message of {size} bytes is over the {max} byte limit")
            }
            Self::Setup(msg) => f.write_str(msg),
        }
    }
}

impl std::error::Error for TransportError {}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TransportConfig {
    pub heartbeat_interval_ms: u64,
    pub heartbeat_timeout_ms: u64,
    pub ack_timeout_ms: u64,
}

impl Default for TransportConfig {
    fn default() -> Self {
        Self {
            heartbeat_interval_ms: 1000,
            heartbeat_timeout_ms: 15000,
            ack_timeout_ms: 500,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::Epoch;
    use crate::cluster::protocol::Operation;

    #[test]
    fn transport_error_display() {
        let err = TransportError::NodeNotFound(NodeId::validated(5).unwrap());
        assert_eq!(err.to_string(), "node 5 not found");

        let err = TransportError::NetworkPartitioned;
        assert_eq!(err.to_string(), "network partitioned");
    }

    #[test]
    fn replicated_record_with_a_long_id_arrives_intact() {
        let id = "k".repeat(300);
        let record = crate::cluster::db::DbEntity::create("item", &id, b"{\"v\":1}", 1000).unwrap();
        let write = ReplicationWrite::new(
            record.partition(),
            Operation::Insert,
            Epoch::new(1),
            9,
            crate::cluster::entity::DB_DATA.to_string(),
            record.key(),
            crate::cluster::db::DbDataStore::serialize(&record),
        );
        let message = ClusterMessage::Write(write);
        let mut payload = NodeId::validated(1).unwrap().get().to_be_bytes().to_vec();
        payload.push(message.message_type());
        message.encode_payload(&mut payload);

        let inbound = InboundMessage::parse_from_payload(&payload, NodeId::validated(2).unwrap())
            .expect("write decodes");
        let ClusterMessage::Write(received) = inbound.message else {
            panic!("expected a write");
        };
        assert_eq!(received.id, format!("item/{id}"));
        let replicated =
            crate::cluster::db::DbDataStore::deserialize(&received.data).expect("record decodes");
        assert_eq!(replicated.id_str(), id);
        assert_eq!(replicated.data, b"{\"v\":1}");
    }

    #[test]
    fn record_with_a_length_past_its_end_is_rejected_without_panicking() {
        let record =
            crate::cluster::db::DbEntity::create("item", "abc", b"{\"v\":1}", 1000).unwrap();
        let mut bytes = crate::cluster::db::DbDataStore::serialize(&record);
        bytes[1..3].copy_from_slice(&u16::MAX.to_be_bytes());
        assert!(crate::cluster::db::DbDataStore::deserialize(&bytes).is_none());
    }

    #[test]
    fn message_type_values() {
        let hb = ClusterMessage::Heartbeat(Heartbeat::create(NodeId::validated(1).unwrap(), 1000));
        assert_eq!(hb.message_type(), 0);

        let death = ClusterMessage::DeathNotice {
            node_id: NodeId::validated(1).unwrap(),
        };
        assert_eq!(death.message_type(), 2);
    }
}
