// Copyright 2025-2026 LabOverWire. All rights reserved.
// SPDX-License-Identifier: AGPL-3.0-only

use super::*;
use crate::cluster::{Epoch, NodeId, PartitionId};
use bebytes::BeBytes;

#[test]
fn heartbeat_bitmap_operations() {
    let node = NodeId::validated(1).unwrap();
    let mut hb = Heartbeat::create(node, 1000);

    let p0 = PartitionId::ZERO;
    let p5 = PartitionId::new(5).unwrap();
    let p63 = PartitionId::new(63).unwrap();

    hb.set_primary(p0);
    hb.set_primary(p63);
    hb.set_replica(p5);

    assert!(hb.is_primary(p0));
    assert!(hb.is_primary(p63));
    assert!(!hb.is_primary(p5));
    assert!(hb.is_replica(p5));
    assert!(!hb.is_replica(p0));
}

#[test]
fn heartbeat_bebytes_roundtrip() {
    let node = NodeId::validated(42).unwrap();
    let mut hb = Heartbeat::create(node, 123_456);
    hb.set_primary(PartitionId::new(10).unwrap());

    let bytes = hb.to_be_bytes();
    let (decoded, _) = Heartbeat::try_from_be_bytes(&bytes).unwrap();

    assert_eq!(decoded.node_id(), 42);
    assert_eq!(decoded.timestamp_ms(), 123_456);
    assert!(decoded.is_primary(PartitionId::new(10).unwrap()));
}

#[test]
fn replication_write_roundtrip() {
    let partition = PartitionId::new(5).unwrap();
    let epoch = Epoch::new(10);
    let write = ReplicationWrite::new(
        partition,
        Operation::Insert,
        epoch,
        100,
        "users".to_string(),
        "123".to_string(),
        b"{\"name\":\"Alice\"}".to_vec(),
    );

    let bytes = write.to_bytes().unwrap();
    let decoded = ReplicationWrite::from_bytes(&bytes).unwrap();

    assert_eq!(decoded.partition, partition);
    assert_eq!(decoded.operation, Operation::Insert);
    assert_eq!(decoded.epoch, epoch);
    assert_eq!(decoded.sequence, 100);
    assert_eq!(decoded.entity, "users");
    assert_eq!(decoded.id, "123");
    assert_eq!(decoded.data, b"{\"name\":\"Alice\"}");
}

fn write_with(entity_len: usize, id_len: usize) -> ReplicationWrite {
    ReplicationWrite::new(
        PartitionId::new(7).unwrap(),
        Operation::Update,
        Epoch::new(3),
        42,
        "e".repeat(entity_len),
        "k".repeat(id_len),
        b"{\"v\":1}".to_vec(),
    )
}

#[test]
fn replication_write_with_long_entity_or_id_round_trips() {
    for (entity_len, id_len, version) in [
        (8, 255, ReplicationWrite::VERSION),
        (8, 256, ReplicationWrite::WIDE_VERSION),
        (8, 300, ReplicationWrite::WIDE_VERSION),
        (300, 8, ReplicationWrite::WIDE_VERSION),
        (8, 70_000, ReplicationWrite::WIDE_VERSION),
    ] {
        let write = write_with(entity_len, id_len);
        let bytes = write.to_bytes().unwrap();
        assert_eq!(bytes[0], version, "entity {entity_len} id {id_len}");

        let decoded = ReplicationWrite::from_bytes(&bytes).unwrap();
        assert_eq!(decoded.partition, write.partition);
        assert_eq!(decoded.operation, Operation::Update);
        assert_eq!(decoded.epoch, write.epoch);
        assert_eq!(decoded.sequence, 42);
        assert_eq!(decoded.entity, write.entity);
        assert_eq!(decoded.id, write.id);
        assert_eq!(decoded.data, write.data);
    }
}

#[test]
fn short_replication_write_keeps_the_version_1_layout() {
    let bytes = write_with(5, 3).to_bytes().unwrap();
    assert_eq!(bytes[0], 1);
    assert_eq!(&bytes[16..18], &[5, 3]);
    assert_eq!(&bytes[18..22], &7u32.to_be_bytes());
    assert_eq!(&bytes[22..30], b"eeeeekkk");
    assert_eq!(bytes.len(), 37);
}

#[test]
fn truncated_replication_write_is_rejected() {
    for write in [write_with(5, 3), write_with(8, 300)] {
        let bytes = write.to_bytes().unwrap();
        for len in 0..bytes.len() {
            assert!(
                ReplicationWrite::from_bytes(&bytes[..len]).is_none(),
                "prefix of {len} bytes decoded"
            );
        }
    }
}

#[test]
fn catchup_response_with_long_ids_round_trips() {
    let partition = PartitionId::new(7).unwrap();
    let responder = NodeId::validated(2).unwrap();
    let writes = vec![write_with(8, 300), write_with(5, 3)];
    let bytes = CatchupResponse::create(partition, responder, writes)
        .to_bytes()
        .unwrap();

    let decoded = CatchupResponse::from_bytes(&bytes).unwrap();
    assert_eq!(decoded.writes.len(), 2);
    assert_eq!(decoded.writes[0].id, "k".repeat(300));
    assert_eq!(decoded.writes[1].id, "kkk");
}

#[test]
fn replication_ack_statuses() {
    let partition = PartitionId::ZERO;
    let epoch = Epoch::new(5);
    let node = NodeId::validated(1).unwrap();

    let ok = ReplicationAck::ok(partition, epoch, 100, node);
    assert!(ok.is_ok());
    assert_eq!(ok.status(), Some(AckStatus::Ok));

    let stale = ReplicationAck::stale_epoch(partition, epoch, 7, node);
    assert!(!stale.is_ok());
    assert_eq!(stale.status(), Some(AckStatus::StaleEpoch));
    assert_eq!(stale.sequence(), 7);

    let not_replica = ReplicationAck::not_replica(partition, 8, node);
    assert_eq!(not_replica.status(), Some(AckStatus::NotReplica));
    assert_eq!(not_replica.sequence(), 8);

    let gap = ReplicationAck::sequence_gap(partition, epoch, 50, node);
    assert_eq!(gap.status(), Some(AckStatus::SequenceGap));
    assert_eq!(gap.sequence(), 50);
}

#[test]
fn replication_ack_bebytes_roundtrip() {
    let partition = PartitionId::new(7).unwrap();
    let epoch = Epoch::new(3);
    let node = NodeId::validated(2).unwrap();

    let ack = ReplicationAck::ok(partition, epoch, 42, node);
    let bytes = ack.to_be_bytes();
    let (decoded, _) = ReplicationAck::try_from_be_bytes(&bytes).unwrap();

    assert_eq!(decoded.partition(), partition);
    assert!(decoded.is_ok());
    assert_eq!(decoded.epoch(), epoch);
    assert_eq!(decoded.sequence(), 42);
    assert_eq!(decoded.node_id(), 2);
}

#[test]
fn catchup_request_bebytes_roundtrip() {
    let partition = PartitionId::new(10).unwrap();
    let requester = NodeId::validated(5).unwrap();
    let req = CatchupRequest::create(partition, 100, 200, requester);

    let bytes = req.to_be_bytes();
    let (decoded, _) = CatchupRequest::try_from_be_bytes(&bytes).unwrap();

    assert_eq!(decoded.partition(), partition);
    assert_eq!(decoded.from_sequence(), 100);
    assert_eq!(decoded.to_sequence(), 200);
    assert_eq!(decoded.requester_id(), 5);
}

#[test]
fn catchup_response_roundtrip() {
    let partition = PartitionId::new(7).unwrap();
    let responder = NodeId::validated(3).unwrap();
    let epoch = Epoch::new(5);

    let writes = vec![
        ReplicationWrite::new(
            partition,
            Operation::Insert,
            epoch,
            1,
            "_sessions".to_string(),
            "client1".to_string(),
            b"data1".to_vec(),
        ),
        ReplicationWrite::new(
            partition,
            Operation::Update,
            epoch,
            2,
            "_sessions".to_string(),
            "client2".to_string(),
            b"data2".to_vec(),
        ),
    ];

    let resp = CatchupResponse::create(partition, responder, writes);
    let bytes = resp.to_bytes().unwrap();
    let decoded = CatchupResponse::from_bytes(&bytes).unwrap();

    assert_eq!(decoded.partition, partition);
    assert_eq!(decoded.responder_id, responder);
    assert_eq!(decoded.writes.len(), 2);
    assert_eq!(decoded.writes[0].sequence, 1);
    assert_eq!(decoded.writes[0].id, "client1");
    assert_eq!(decoded.writes[1].sequence, 2);
    assert_eq!(decoded.writes[1].id, "client2");
}

#[test]
fn catchup_response_empty() {
    let partition = PartitionId::ZERO;
    let responder = NodeId::validated(1).unwrap();

    let resp = CatchupResponse::empty(partition, responder);
    let bytes = resp.to_bytes().unwrap();
    let decoded = CatchupResponse::from_bytes(&bytes).unwrap();

    assert!(decoded.writes.is_empty());
}

#[test]
fn forwarded_publish_roundtrip() {
    let origin = NodeId::validated(2).unwrap();
    let targets = vec![
        ForwardTarget::new("client-a".to_string(), 1),
        ForwardTarget::new("client-b".to_string(), 2),
    ];

    let fwd = ForwardedPublish::new(
        origin,
        "sensors/temp".to_string(),
        1,
        false,
        b"25.5".to_vec(),
        targets,
    );

    let bytes = fwd.to_bytes();
    let decoded = ForwardedPublish::from_bytes(&bytes).unwrap();

    assert_eq!(decoded.origin_node, origin);
    assert_eq!(decoded.topic, "sensors/temp");
    assert_eq!(decoded.qos, 1);
    assert!(!decoded.retain);
    assert_eq!(decoded.payload, b"25.5");
    assert_eq!(decoded.targets.len(), 2);
    assert_eq!(decoded.targets[0].client_id, "client-a");
    assert_eq!(decoded.targets[0].qos, 1);
    assert_eq!(decoded.targets[1].client_id, "client-b");
    assert_eq!(decoded.targets[1].qos, 2);
}

#[test]
fn forwarded_publish_carries_user_properties_and_order_key() {
    let origin = NodeId::validated(2).unwrap();
    let fwd = ForwardedPublish::new(
        origin,
        "$DB/ev/events/r1".to_string(),
        1,
        false,
        b"{}".to_vec(),
        vec![ForwardTarget::new("watcher".to_string(), 1)],
    )
    .with_user_properties(vec![
        ("x-origin-client-id".to_string(), "editor-1".to_string()),
        ("trace".to_string(), String::new()),
    ])
    .with_order_key(Some("ev/r1".to_string()));

    let decoded = ForwardedPublish::from_bytes(&fwd.to_bytes()).unwrap();

    assert_eq!(
        decoded.user_properties,
        vec![
            ("x-origin-client-id".to_string(), "editor-1".to_string()),
            ("trace".to_string(), String::new()),
        ]
    );
    assert_eq!(decoded.order_key.as_deref(), Some("ev/r1"));
    assert_eq!(decoded.targets.len(), 1);
}

#[test]
fn forwarded_publish_from_a_node_without_the_trailer_decodes_with_no_properties() {
    let origin = NodeId::validated(2).unwrap();
    let fwd = ForwardedPublish::new(
        origin,
        "sensors/temp".to_string(),
        1,
        false,
        b"25.5".to_vec(),
        vec![ForwardTarget::new("client-a".to_string(), 1)],
    );
    let bytes = fwd.to_bytes();
    let without_trailer = &bytes[..bytes.len() - 4];

    let decoded = ForwardedPublish::from_bytes(without_trailer).unwrap();

    assert_eq!(decoded.payload, b"25.5");
    assert_eq!(decoded.targets.len(), 1);
    assert!(decoded.user_properties.is_empty());
    assert_eq!(decoded.order_key, None);
}

#[test]
fn forwarded_publish_carries_its_assigned_share_groups() {
    let origin = NodeId::validated(2).unwrap();
    let fwd = ForwardedPublish::new(
        origin,
        "sh/x".to_string(),
        1,
        false,
        b"m".to_vec(),
        vec![ForwardTarget::new("plain-a".to_string(), 1)],
    )
    .with_user_properties(vec![("trace".to_string(), "1".to_string())])
    .with_share(
        vec!["g".to_string(), "h".to_string()],
        PublishProperties::default(),
    );

    let decoded = ForwardedPublish::from_bytes(&fwd.to_bytes()).unwrap();

    assert_eq!(
        decoded.share_groups(),
        Some(&["g".to_string(), "h".to_string()][..])
    );
    assert_eq!(
        decoded.user_properties,
        vec![("trace".to_string(), "1".to_string())]
    );
    assert_eq!(decoded.targets.len(), 1);
}

#[test]
fn forwarded_publish_with_no_assigned_groups_is_told_to_serve_none() {
    let origin = NodeId::validated(2).unwrap();
    let fwd = ForwardedPublish::new(origin, "sh/x".to_string(), 1, false, b"m".to_vec(), vec![])
        .with_share(Vec::new(), PublishProperties::default());

    let decoded = ForwardedPublish::from_bytes(&fwd.to_bytes()).unwrap();

    assert_eq!(decoded.share_groups(), Some(&[][..]));
}

#[test]
fn forwarded_publish_from_a_node_without_share_groups_serves_every_group() {
    let origin = NodeId::validated(2).unwrap();
    let fwd = ForwardedPublish::new(origin, "sh/x".to_string(), 1, false, b"m".to_vec(), vec![])
        .with_user_properties(vec![("trace".to_string(), "1".to_string())]);

    let decoded = ForwardedPublish::from_bytes(&fwd.to_bytes()).unwrap();

    assert_eq!(decoded.share_groups(), None);
    assert_eq!(
        decoded.user_properties,
        vec![("trace".to_string(), "1".to_string())]
    );
}

#[test]
fn forwarded_publish_with_an_unreadable_share_trailer_still_decodes() {
    let origin = NodeId::validated(2).unwrap();
    let fwd = ForwardedPublish::new(origin, "sh/x".to_string(), 1, false, b"m".to_vec(), vec![])
        .with_user_properties(vec![("trace".to_string(), "1".to_string())]);
    let mut bytes = fwd.to_bytes();
    bytes.extend_from_slice(&[0, 3, 0, 9, b'g']);

    let decoded = ForwardedPublish::from_bytes(&bytes).unwrap();

    assert_eq!(decoded.share_groups(), None);
    assert_eq!(decoded.payload, b"m");
}

#[test]
fn forwarded_publish_with_more_targets_than_fit_keeps_its_properties() {
    let origin = NodeId::validated(2).unwrap();
    let targets = (0..300)
        .map(|n| ForwardTarget::new(format!("watcher-{n}"), 1))
        .collect();
    let fwd = ForwardedPublish::new(
        origin,
        "$DB/ev/events/r1".to_string(),
        1,
        false,
        b"{}".to_vec(),
        targets,
    )
    .with_user_properties(vec![(
        "x-origin-client-id".to_string(),
        "editor-1".to_string(),
    )]);

    let decoded = ForwardedPublish::from_bytes(&fwd.to_bytes()).unwrap();

    assert_eq!(decoded.targets.len(), 255);
    assert_eq!(
        decoded.user_properties,
        vec![("x-origin-client-id".to_string(), "editor-1".to_string())]
    );
}

#[test]
fn forwarded_publish_carries_its_publish_properties() {
    let origin = NodeId::validated(2).unwrap();
    let properties = PublishProperties {
        payload_format_indicator: Some(false),
        message_expiry_interval: Some(120),
        content_type: Some("text/x-will".to_string()),
        response_topic: Some("replies/holder".to_string()),
        correlation_data: Some(b"corr-1".to_vec()),
    };
    let fwd = ForwardedPublish::new(
        origin,
        "status/holder".to_string(),
        1,
        false,
        b"gone".to_vec(),
        vec![],
    )
    .with_user_properties(vec![("origin".to_string(), "will-test".to_string())])
    .with_share(vec!["g".to_string()], properties.clone());

    let decoded = ForwardedPublish::from_bytes(&fwd.to_bytes()).unwrap();

    assert_eq!(decoded.properties(), Some(&properties));
    assert_eq!(decoded.share_groups(), Some(&["g".to_string()][..]));
    assert_eq!(
        decoded.user_properties,
        vec![("origin".to_string(), "will-test".to_string())]
    );
}

#[test]
fn forwarded_publish_with_truncated_publish_properties_keeps_its_share_groups() {
    let origin = NodeId::validated(2).unwrap();
    let fwd = ForwardedPublish::new(
        origin,
        "status/holder".to_string(),
        1,
        false,
        b"gone".to_vec(),
        vec![],
    )
    .with_share(
        vec!["g".to_string()],
        PublishProperties {
            content_type: Some("text/x-will".to_string()),
            ..PublishProperties::default()
        },
    );
    let bytes = fwd.to_bytes();

    let decoded = ForwardedPublish::from_bytes(&bytes[..bytes.len() - 3]).unwrap();

    assert_eq!(decoded.properties(), Some(&PublishProperties::default()));
    assert_eq!(decoded.share_groups(), Some(&["g".to_string()][..]));
}

#[test]
fn publish_properties_follow_the_share_groups_a_node_on_main_reads() {
    let origin = NodeId::validated(2).unwrap();
    let plain = ForwardedPublish::new(
        origin,
        "status/holder".to_string(),
        1,
        false,
        b"gone".to_vec(),
        vec![ForwardTarget::new("watcher".to_string(), 1)],
    )
    .with_user_properties(vec![("origin".to_string(), "will-test".to_string())]);
    let without_properties = plain
        .clone()
        .with_share(vec!["g".to_string()], PublishProperties::default())
        .to_bytes();
    let with_properties = plain
        .with_share(
            vec!["g".to_string()],
            PublishProperties {
                content_type: Some("text/x-will".to_string()),
                ..PublishProperties::default()
            },
        )
        .to_bytes();

    assert!(with_properties.len() > without_properties.len());
    assert!(with_properties.starts_with(&without_properties));
    let read_by_main = ForwardedPublish::from_bytes(&without_properties).unwrap();
    assert_eq!(read_by_main.share_groups(), Some(&["g".to_string()][..]));
}

#[test]
fn forwarded_publish_empty_targets() {
    let origin = NodeId::validated(1).unwrap();
    let fwd = ForwardedPublish::new(origin, "test/topic".to_string(), 0, true, vec![], vec![]);

    let bytes = fwd.to_bytes();
    let decoded = ForwardedPublish::from_bytes(&bytes).unwrap();

    assert!(decoded.retain);
    assert!(decoded.payload.is_empty());
    assert!(decoded.targets.is_empty());
}

#[test]
fn query_request_roundtrip() {
    let req = QueryRequest::new(
        12345,
        5000,
        "users".to_string(),
        Some("age > 30".to_string()),
        100,
        Some(b"cursor-data".to_vec()),
    );

    let bytes = req.to_bytes();
    let decoded = QueryRequest::from_bytes(&bytes).unwrap();

    assert_eq!(decoded.query_id, 12345);
    assert_eq!(decoded.timeout_ms, 5000);
    assert_eq!(decoded.entity, "users");
    assert_eq!(decoded.filter, Some("age > 30".to_string()));
    assert_eq!(decoded.limit, 100);
    assert_eq!(decoded.cursor, Some(b"cursor-data".to_vec()));
}

#[test]
fn query_request_no_filter_no_cursor() {
    let req = QueryRequest::new(1, 1000, "sessions".to_string(), None, 50, None);

    let bytes = req.to_bytes();
    let decoded = QueryRequest::from_bytes(&bytes).unwrap();

    assert_eq!(decoded.query_id, 1);
    assert_eq!(decoded.entity, "sessions");
    assert!(decoded.filter.is_none());
    assert!(decoded.cursor.is_none());
}

#[test]
fn query_response_roundtrip() {
    let partition = PartitionId::new(17).unwrap();
    let resp = QueryResponse::ok(
        999,
        partition,
        b"result-data".to_vec(),
        true,
        Some(b"next-cursor".to_vec()),
    );

    let bytes = resp.to_bytes();
    let decoded = QueryResponse::from_bytes(&bytes).unwrap();

    assert_eq!(decoded.query_id, 999);
    assert_eq!(decoded.partition, partition);
    assert!(decoded.status.is_ok());
    assert_eq!(decoded.results, b"result-data");
    assert!(decoded.has_more);
    assert_eq!(decoded.cursor, Some(b"next-cursor".to_vec()));
}

#[test]
fn query_response_error() {
    let partition = PartitionId::new(5).unwrap();
    let resp = QueryResponse::error(123, partition, QueryStatus::Timeout);

    let bytes = resp.to_bytes();
    let decoded = QueryResponse::from_bytes(&bytes).unwrap();

    assert_eq!(decoded.query_id, 123);
    assert_eq!(decoded.status, QueryStatus::Timeout);
    assert!(decoded.results.is_empty());
    assert!(!decoded.has_more);
}

#[test]
fn batch_read_request_roundtrip() {
    let partition = PartitionId::new(10).unwrap();
    let req = BatchReadRequest::new(
        555,
        partition,
        "users".to_string(),
        vec!["id1".to_string(), "id2".to_string(), "id3".to_string()],
    );

    let bytes = req.to_bytes();
    let decoded = BatchReadRequest::from_bytes(&bytes).unwrap();

    assert_eq!(decoded.request_id, 555);
    assert_eq!(decoded.partition, partition);
    assert_eq!(decoded.entity, "users");
    assert_eq!(decoded.ids.len(), 3);
    assert_eq!(decoded.ids[0], "id1");
    assert_eq!(decoded.ids[1], "id2");
    assert_eq!(decoded.ids[2], "id3");
}

#[test]
fn batch_read_response_roundtrip() {
    let partition = PartitionId::new(20).unwrap();
    let results = vec![
        ("id1".to_string(), Some(b"data1".to_vec())),
        ("id2".to_string(), None),
        ("id3".to_string(), Some(b"data3".to_vec())),
    ];
    let resp = BatchReadResponse::new(777, partition, results);

    let bytes = resp.to_bytes();
    let decoded = BatchReadResponse::from_bytes(&bytes).unwrap();

    assert_eq!(decoded.request_id, 777);
    assert_eq!(decoded.partition, partition);
    assert_eq!(decoded.results.len(), 3);
    assert_eq!(
        decoded.results[0],
        ("id1".to_string(), Some(b"data1".to_vec()))
    );
    assert_eq!(decoded.results[1], ("id2".to_string(), None));
    assert_eq!(
        decoded.results[2],
        ("id3".to_string(), Some(b"data3".to_vec()))
    );
}

#[test]
fn query_status_from_u8() {
    assert_eq!(QueryStatus::from_u8(0), Some(QueryStatus::Ok));
    assert_eq!(QueryStatus::from_u8(1), Some(QueryStatus::Timeout));
    assert_eq!(QueryStatus::from_u8(2), Some(QueryStatus::Error));
    assert_eq!(QueryStatus::from_u8(3), Some(QueryStatus::NotPrimary));
    assert_eq!(QueryStatus::from_u8(255), None);
}

#[test]
fn unique_reserve_request_roundtrip() {
    let partition = PartitionId::new(10).unwrap();
    let req = UniqueReserveRequest::create(
        12345,
        "users",
        "email",
        b"test@example.com",
        "user-123",
        "req-abc",
        partition,
        30_000,
    );

    let bytes = req.to_be_bytes();
    let (decoded, _) = UniqueReserveRequest::try_from_be_bytes(&bytes).unwrap();

    assert_eq!(decoded.request_id, 12345);
    assert_eq!(decoded.entity_str(), "users");
    assert_eq!(decoded.field_str(), "email");
    assert_eq!(decoded.value, b"test@example.com");
    assert_eq!(decoded.record_id_str(), "user-123");
    assert_eq!(decoded.idempotency_key_str(), "req-abc");
    assert_eq!(decoded.data_partition(), Some(partition));
    assert_eq!(decoded.ttl_ms, 30_000);
}

#[test]
fn unique_reserve_response_roundtrip() {
    let resp = UniqueReserveResponse::create(12345, UniqueReserveStatus::Reserved);

    let bytes = resp.to_be_bytes();
    let (decoded, _) = UniqueReserveResponse::try_from_be_bytes(&bytes).unwrap();

    assert_eq!(decoded.request_id, 12345);
    assert_eq!(decoded.status(), UniqueReserveStatus::Reserved);
    assert!(decoded.status().is_ok());
}

#[test]
fn unique_commit_request_roundtrip() {
    let req = UniqueCommitRequest::create(999, "users", "email", b"test@example.com", "req-abc");

    let bytes = req.to_be_bytes();
    let (decoded, _) = UniqueCommitRequest::try_from_be_bytes(&bytes).unwrap();

    assert_eq!(decoded.request_id, 999);
    assert_eq!(decoded.entity_str(), "users");
    assert_eq!(decoded.field_str(), "email");
    assert_eq!(decoded.value, b"test@example.com");
    assert_eq!(decoded.idempotency_key_str(), "req-abc");
}

#[test]
fn unique_commit_response_roundtrip() {
    let resp = UniqueCommitResponse::create(999, true);

    let bytes = resp.to_be_bytes();
    let (decoded, _) = UniqueCommitResponse::try_from_be_bytes(&bytes).unwrap();

    assert_eq!(decoded.request_id, 999);
    assert!(decoded.is_success());
}

#[test]
fn unique_release_request_roundtrip() {
    let req = UniqueReleaseRequest::create(
        777,
        "orders",
        "order_id",
        b"ORD-001",
        "req-xyz",
        PartitionId::new(11).unwrap(),
        4,
    );

    let bytes = req.to_be_bytes();
    let (decoded, _) = UniqueReleaseRequest::try_from_be_bytes(&bytes).unwrap();

    assert_eq!(decoded.request_id, 777);
    assert_eq!(decoded.entity_str(), "orders");
    assert_eq!(decoded.field_str(), "order_id");
    assert_eq!(decoded.value, b"ORD-001");
    assert_eq!(decoded.idempotency_key_str(), "req-xyz");
    assert_eq!(decoded.data_partition(), PartitionId::new(11));
    assert_eq!(decoded.data_partition_epoch, 4);
}

#[test]
fn unique_release_response_roundtrip() {
    let resp = UniqueReleaseResponse::create(777, false);

    let bytes = resp.to_be_bytes();
    let (decoded, _) = UniqueReleaseResponse::try_from_be_bytes(&bytes).unwrap();

    assert_eq!(decoded.request_id, 777);
    assert!(!decoded.is_success());
}

#[test]
fn unique_seal_request_roundtrip() {
    let req = UniqueSealRequest::create(7, PartitionId::new(9).unwrap(), 3);
    let bytes = req.to_be_bytes();
    let (decoded, _) = UniqueSealRequest::try_from_be_bytes(&bytes).unwrap();
    assert_eq!(decoded.request_id, 7);
    assert_eq!(decoded.partition_id(), PartitionId::new(9));
    assert_eq!(decoded.epoch, 3);
}

#[test]
fn unique_seal_response_roundtrip() {
    let resp = UniqueSealResponse::create(7, PartitionId::new(9).unwrap(), 3, true, vec![1, 2, 3]);
    let bytes = resp.to_be_bytes();
    let (decoded, _) = UniqueSealResponse::try_from_be_bytes(&bytes).unwrap();
    assert_eq!(decoded.request_id, 7);
    assert_eq!(decoded.partition_id(), PartitionId::new(9));
    assert_eq!(decoded.epoch, 3);
    assert!(decoded.is_accepted());
    assert_eq!(decoded.reservations, vec![1, 2, 3]);
}

#[test]
fn unique_reassert_request_roundtrip() {
    let req = UniqueReassertRequest::create(
        555,
        "users",
        "email",
        b"a@x.com",
        "u1",
        PartitionId::new(7).unwrap(),
        6,
    );

    let bytes = req.to_be_bytes();
    let (decoded, _) = UniqueReassertRequest::try_from_be_bytes(&bytes).unwrap();

    assert_eq!(decoded.request_id, 555);
    assert_eq!(decoded.entity_str(), "users");
    assert_eq!(decoded.field_str(), "email");
    assert_eq!(decoded.value, b"a@x.com");
    assert_eq!(decoded.record_id_str(), "u1");
    assert_eq!(decoded.data_partition_epoch, 6);
    assert_eq!(decoded.data_partition(), PartitionId::new(7));
}

#[test]
fn unique_release_request_decode_compat_reads_v1() {
    let v2 = UniqueReleaseRequest::create(
        9,
        "users",
        "email",
        b"a@x.com",
        "req-1",
        PartitionId::new(3).unwrap(),
        7,
    );

    // A version-1 sender's bytes are the version-2 layout minus the trailing data_partition + epoch.
    let mut v1 = v2.to_be_bytes();
    v1.truncate(v1.len() - 10);
    v1[0] = 1;

    let decoded =
        UniqueReleaseRequest::decode_compat(&v1).expect("a v1 release must decode, not drop");
    assert_eq!(decoded.entity_str(), "users");
    assert_eq!(decoded.field_str(), "email");
    assert_eq!(decoded.value, b"a@x.com");
    assert_eq!(decoded.idempotency_key_str(), "req-1");
    assert_eq!(
        decoded.data_partition_epoch, 0,
        "a v1 sender is treated as unfenced"
    );
    assert_eq!(decoded.data_partition, 0);

    // A version-2 message still decodes with its fields intact.
    let d2 = UniqueReleaseRequest::decode_compat(&v2.to_be_bytes()).unwrap();
    assert_eq!(d2.data_partition_epoch, 7);
    assert_eq!(d2.data_partition, 3);
}

#[test]
fn unique_reassert_request_decode_compat_reads_v1() {
    let v2 = UniqueReassertRequest::create(
        5,
        "users",
        "email",
        b"a@x.com",
        "u1",
        PartitionId::new(4).unwrap(),
        6,
    );

    // A version-1 reassert already carried data_partition; only the trailing epoch is missing.
    let mut v1 = v2.to_be_bytes();
    v1.truncate(v1.len() - 8);
    v1[0] = 1;

    let decoded =
        UniqueReassertRequest::decode_compat(&v1).expect("a v1 reassert must decode, not drop");
    assert_eq!(decoded.entity_str(), "users");
    assert_eq!(decoded.record_id_str(), "u1");
    assert_eq!(
        decoded.data_partition(),
        PartitionId::new(4),
        "a v1 sender's data_partition is preserved"
    );
    assert_eq!(
        decoded.data_partition_epoch, 0,
        "a v1 sender is treated as unfenced"
    );
}

fn sample_event() -> ChangeEventRecord {
    ChangeEventRecord {
        topic: "$DB/item/events/k".to_string(),
        payload: b"{\"id\":\"k\"}".to_vec(),
        user_properties: vec![("x-origin-client-id".to_string(), "editor-1".to_string())],
        order_key: "item/k".to_string(),
    }
}

#[test]
fn replication_write_carries_its_change_event() {
    for id_len in [8, 300] {
        let write = write_with(8, id_len).with_event(Some(sample_event()));
        let decoded = ReplicationWrite::from_bytes(&write.to_bytes().unwrap()).unwrap();
        assert_eq!(decoded.event, Some(sample_event()));
        assert_eq!(decoded.data, write.data);
    }
}

#[test]
fn the_change_event_trailer_leaves_the_bytes_older_nodes_read_unchanged() {
    for id_len in [8, 300] {
        let plain = write_with(8, id_len).to_bytes().unwrap();
        let with_event = write_with(8, id_len)
            .with_event(Some(sample_event()))
            .to_bytes()
            .unwrap();
        assert!(with_event.len() > plain.len());
        assert_eq!(&with_event[..plain.len()], plain.as_slice());
        assert!(
            ReplicationWrite::from_bytes(&plain)
                .unwrap()
                .event
                .is_none()
        );
    }
}

#[test]
fn a_truncated_change_event_trailer_is_rejected() {
    let bytes = write_with(8, 8)
        .with_event(Some(sample_event()))
        .to_bytes()
        .unwrap();
    assert!(ReplicationWrite::from_bytes(&bytes[..bytes.len() - 1]).is_none());
}

#[test]
fn catchup_response_carries_change_events() {
    let writes = vec![
        write_with(8, 8).with_event(Some(sample_event())),
        write_with(8, 300),
    ];
    let response = CatchupResponse::create(
        PartitionId::new(7).unwrap(),
        NodeId::validated(2).unwrap(),
        writes,
    );
    let decoded = CatchupResponse::from_bytes(&response.to_bytes().unwrap()).unwrap();
    assert_eq!(decoded.writes[0].event, Some(sample_event()));
    assert!(decoded.writes[1].event.is_none());
}

#[test]
fn change_event_messages_round_trip_and_reject_trailing_bytes() {
    let delivery = ChangeEventDelivery {
        partition: PartitionId::new(9).unwrap(),
        id: EventId::new(2, 77),
        record: sample_event(),
    };
    let bytes = delivery.to_bytes().unwrap();
    assert_eq!(ChangeEventDelivery::from_bytes(&bytes), Some(delivery));
    let mut longer = bytes.clone();
    longer.push(0);
    assert!(ChangeEventDelivery::from_bytes(&longer).is_none());
    assert!(ChangeEventDelivery::from_bytes(&bytes[..bytes.len() - 1]).is_none());

    let mark = ChangeEventMark::new(PartitionId::new(9).unwrap(), EventId::new(2, 77));
    let bytes = mark.to_bytes();
    assert_eq!(ChangeEventMark::from_bytes(&bytes), Some(mark));
    assert!(ChangeEventMark::from_bytes(&bytes[..bytes.len() - 1]).is_none());
}

#[test]
fn a_version_4_heartbeat_advertises_acked_events_and_keeps_its_voters() {
    let node = NodeId::validated(3).unwrap();
    let mut hb = Heartbeat::create(node, 1000);
    hb.set_primary(PartitionId::new(200).unwrap());
    hb.set_voters(5, 9, &[NodeId::validated(1).unwrap(), node]);

    let (decoded, consumed) = Heartbeat::try_from_be_bytes(&hb.to_be_bytes()).unwrap();
    assert!(decoded.delivers_acked_events());
    assert!(decoded.carries_voters());
    assert!(decoded.is_primary(PartitionId::new(200).unwrap()));
    assert_eq!((decoded.voter_term(), decoded.voter_seq()), (5, 9));
    assert_eq!(decoded.voters(), vec![NodeId::validated(1).unwrap(), node]);
    assert_eq!(consumed, hb.to_be_bytes().len());

    let mut older = hb.to_be_bytes();
    older[0] = 3;
    let (decoded, _) = Heartbeat::try_from_be_bytes(&older).unwrap();
    assert!(!decoded.delivers_acked_events());
    assert_eq!(decoded.voters().len(), 2);
}

#[test]
fn a_heartbeat_shorter_than_version_2_is_rejected() {
    let bytes = Heartbeat::create(NodeId::validated(3).unwrap(), 1).to_be_bytes();
    assert!(Heartbeat::try_from_be_bytes(&bytes[..10]).is_err());
}
