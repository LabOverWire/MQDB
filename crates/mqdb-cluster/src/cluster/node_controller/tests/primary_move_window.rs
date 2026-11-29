use super::*;
use crate::cluster::db::data_partition;
use crate::cluster::{PartitionAssignment, PartitionMap};

const ENTITY: &str = "item";
const ID: &str = "n3-25";
const OLD: u16 = 3;
const NEW: u16 = 4;

fn node(id: u16) -> NodeId {
    NodeId::validated(id).unwrap()
}

fn controller(id: u16) -> NodeController<MockTransport> {
    create_test_controller(node(id), MockTransport::new(node(id)))
}

fn map_with(partition: PartitionId, primary: u16, replica: u16, epoch: u64) -> PartitionMap {
    let mut map = PartitionMap::default();
    map.set(
        partition,
        PartitionAssignment::new(node(primary), vec![node(replica)], Epoch::new(epoch)),
    );
    map
}

fn another_id_in(partition: PartitionId) -> String {
    (0u32..)
        .map(|n| format!("other-{n}"))
        .find(|id| id != ID && data_partition(ENTITY, id) == partition)
        .expect("some id hashes to the partition")
}

async fn deliver(
    from: &mut NodeController<MockTransport>,
    from_id: u16,
    to: &mut NodeController<MockTransport>,
    to_id: u16,
) -> usize {
    let messages: Vec<ClusterMessage> = from
        .transport
        .take_sent()
        .into_iter()
        .filter_map(|(target, message)| (target == node(to_id)).then_some(message))
        .collect();
    let count = messages.len();
    for message in messages {
        to.transport.inject_message(node(from_id), message);
    }
    Box::pin(to.process_messages()).await;
    count
}

async fn apply_moved_map(ctrl: &mut NodeController<MockTransport>, partition: PartitionId) {
    Box::pin(ctrl.apply_raft_partition_map(map_with(partition, NEW, OLD, 2))).await;
}

async fn create(ctrl: &mut NodeController<MockTransport>, id: &str, data: &[u8]) {
    Box::pin(ctrl.db_create(ENTITY, id, data, 1000))
        .await
        .unwrap();
}

async fn settle(old: &mut NodeController<MockTransport>, new: &mut NodeController<MockTransport>) {
    for _ in 0..32 {
        let to_new = deliver(old, OLD, new, NEW).await;
        let to_old = deliver(new, NEW, old, OLD).await;
        if to_new == 0 && to_old == 0 {
            return;
        }
    }
    panic!("the two nodes kept exchanging messages");
}

async fn pair_in_epoch_one(
    partition: PartitionId,
) -> (NodeController<MockTransport>, NodeController<MockTransport>) {
    let mut old = controller(OLD);
    old.become_primary(partition, Epoch::new(1));
    Box::pin(old.apply_raft_partition_map(map_with(partition, OLD, NEW, 1))).await;
    let mut new = controller(NEW);
    new.become_replica(partition, Epoch::new(1), 0);
    new.update_partition_map(map_with(partition, OLD, NEW, 1));
    old.transport.take_sent();
    (old, new)
}

async fn create_on_old_after_the_new_primary_switched(
    partition: PartitionId,
) -> (NodeController<MockTransport>, NodeController<MockTransport>) {
    let (mut old, mut new) = pair_in_epoch_one(partition).await;
    apply_moved_map(&mut new, partition).await;
    create(&mut old, ID, br#"{"n":1}"#).await;
    deliver(&mut old, OLD, &mut new, NEW).await;
    (old, new)
}

#[tokio::test]
async fn a_create_the_old_primary_acked_reaches_a_new_primary_that_switched_first() {
    let partition = data_partition(ENTITY, ID);
    let (mut old, mut new) = create_on_old_after_the_new_primary_switched(partition).await;

    deliver(&mut new, NEW, &mut old, OLD).await;
    apply_moved_map(&mut old, partition).await;
    settle(&mut old, &mut new).await;

    assert_eq!(
        (
            new.stores().db_get(ENTITY, ID).is_some(),
            old.stores().db_get(ENTITY, ID).is_some()
        ),
        (true, true),
        "new primary, old primary"
    );
}

#[tokio::test]
async fn a_refusal_that_arrives_after_the_old_primary_moved_still_forwards_the_create() {
    let partition = data_partition(ENTITY, ID);
    let (mut old, mut new) = create_on_old_after_the_new_primary_switched(partition).await;

    apply_moved_map(&mut old, partition).await;
    settle(&mut old, &mut new).await;

    assert_eq!(
        (
            new.stores().db_get(ENTITY, ID).is_some(),
            old.stores().db_get(ENTITY, ID).is_some()
        ),
        (true, true),
        "new primary, old primary"
    );
}

#[tokio::test]
async fn a_primary_does_not_apply_a_replication_write_from_a_newer_primary() {
    let partition = data_partition(ENTITY, ID);
    let (mut old, mut new) = pair_in_epoch_one(partition).await;
    apply_moved_map(&mut new, partition).await;
    create(&mut new, ID, br#"{"n":2}"#).await;

    deliver(&mut new, NEW, &mut old, OLD).await;

    assert_eq!(
        (
            old.stores().db_get(ENTITY, ID).is_some(),
            old.epoch(partition),
            old.role(partition)
        ),
        (false, Some(Epoch::new(1)), ReplicaRole::Primary)
    );
}

#[tokio::test]
async fn both_primaries_writing_in_the_window_end_with_the_same_records() {
    let partition = data_partition(ENTITY, ID);
    let second = another_id_in(partition);
    let (mut old, mut new) = pair_in_epoch_one(partition).await;
    apply_moved_map(&mut new, partition).await;

    create(&mut old, ID, br#"{"n":1}"#).await;
    create(&mut new, &second, br#"{"n":2}"#).await;
    deliver(&mut old, OLD, &mut new, NEW).await;
    deliver(&mut new, NEW, &mut old, OLD).await;
    apply_moved_map(&mut old, partition).await;
    settle(&mut old, &mut new).await;

    let holds = |ctrl: &NodeController<MockTransport>| {
        (
            ctrl.stores().db_get(ENTITY, ID).is_some(),
            ctrl.stores().db_get(ENTITY, &second).is_some(),
        )
    };
    assert_eq!(
        (holds(&new), holds(&old), old.role(partition)),
        ((true, true), (true, true), ReplicaRole::Replica),
        "new primary, old primary, old primary's role"
    );
}

#[tokio::test]
async fn a_demoted_primary_stores_the_new_primarys_first_write() {
    let partition = data_partition(ENTITY, ID);
    let (mut old, mut new) = create_on_old_after_the_new_primary_switched(partition).await;
    deliver(&mut new, NEW, &mut old, OLD).await;
    apply_moved_map(&mut old, partition).await;
    settle(&mut old, &mut new).await;

    let second = another_id_in(partition);
    create(&mut new, &second, br#"{"n":2}"#).await;
    settle(&mut old, &mut new).await;

    assert_eq!(
        (
            new.stores().db_get(ENTITY, &second).is_some(),
            old.stores().db_get(ENTITY, &second).is_some()
        ),
        (true, true),
        "new primary, demoted primary"
    );
}

#[tokio::test]
async fn a_create_refused_after_the_new_primarys_write_replaced_it_in_the_log_survives() {
    let partition = data_partition(ENTITY, ID);
    let second = another_id_in(partition);
    let (mut old, mut new) = pair_in_epoch_one(partition).await;
    apply_moved_map(&mut new, partition).await;
    create(&mut old, ID, br#"{"n":1}"#).await;
    create(&mut new, &second, br#"{"n":2}"#).await;
    apply_moved_map(&mut old, partition).await;
    deliver(&mut new, NEW, &mut old, OLD).await;
    deliver(&mut old, OLD, &mut new, NEW).await;
    settle(&mut old, &mut new).await;

    assert_eq!(
        (
            new.stores().db_get(ENTITY, ID).is_some(),
            old.stores().db_get(ENTITY, ID).is_some()
        ),
        (true, true),
        "new primary, old primary"
    );
}

#[tokio::test]
async fn writes_a_replica_heals_by_catchup_are_no_longer_unanswered() {
    let partition = data_partition(ENTITY, ID);
    let second = another_id_in(partition);
    let (mut old, mut new) = pair_in_epoch_one(partition).await;
    create(&mut old, ID, br#"{"n":1}"#).await;
    old.transport.take_sent();
    create(&mut old, &second, br#"{"n":2}"#).await;
    settle(&mut old, &mut new).await;

    assert_eq!(
        (
            new.stores().db_get(ENTITY, ID).is_some(),
            old.holds_unanswered(partition)
        ),
        (true, false),
        "replica healed the gap, primary still waits for an answer"
    );
}

#[tokio::test]
async fn a_write_held_for_a_gap_when_the_replica_becomes_primary_survives() {
    let partition = data_partition(ENTITY, ID);
    let second = another_id_in(partition);
    let (mut old, mut new) = pair_in_epoch_one(partition).await;
    create(&mut old, ID, br#"{"n":1}"#).await;
    create(&mut old, &second, br#"{"n":2}"#).await;
    let mut writes: Vec<ClusterMessage> = old
        .transport
        .take_sent()
        .into_iter()
        .filter_map(|(target, message)| (target == node(NEW)).then_some(message))
        .collect();
    let later = writes.pop().expect("second write sent");
    let earlier = writes.pop().expect("first write sent");

    new.transport.inject_message(node(OLD), later);
    Box::pin(new.process_messages()).await;
    deliver(&mut new, NEW, &mut old, OLD).await;
    apply_moved_map(&mut new, partition).await;
    new.transport.inject_message(node(OLD), earlier);
    Box::pin(new.process_messages()).await;
    apply_moved_map(&mut old, partition).await;
    settle(&mut old, &mut new).await;

    assert_eq!(
        (
            new.stores().db_get(ENTITY, ID).is_some(),
            new.stores().db_get(ENTITY, &second).is_some()
        ),
        (true, true),
        "new primary holds the first write, the write it held for the gap"
    );
}

#[tokio::test]
async fn a_held_write_survives_when_the_old_primary_moves_before_the_gap_ack() {
    let partition = data_partition(ENTITY, ID);
    let second = another_id_in(partition);
    let (mut old, mut new) = pair_in_epoch_one(partition).await;
    create(&mut old, ID, br#"{"n":1}"#).await;
    create(&mut old, &second, br#"{"n":2}"#).await;
    let mut writes: Vec<ClusterMessage> = old
        .transport
        .take_sent()
        .into_iter()
        .filter_map(|(target, message)| (target == node(NEW)).then_some(message))
        .collect();
    let later = writes.pop().expect("second write sent");
    let earlier = writes.pop().expect("first write sent");

    new.transport.inject_message(node(OLD), later);
    Box::pin(new.process_messages()).await;
    let gap_ack = new.transport.take_sent();
    apply_moved_map(&mut new, partition).await;
    apply_moved_map(&mut old, partition).await;
    for (target, message) in gap_ack {
        if target == node(OLD) {
            old.transport.inject_message(node(NEW), message);
        }
    }
    Box::pin(old.process_messages()).await;
    new.transport.inject_message(node(OLD), earlier);
    Box::pin(new.process_messages()).await;
    settle(&mut old, &mut new).await;

    assert_eq!(
        (
            new.stores().db_get(ENTITY, ID).is_some(),
            new.stores().db_get(ENTITY, &second).is_some()
        ),
        (true, true),
        "new primary holds the first write, the write it held for the gap"
    );
}

#[tokio::test]
async fn a_dropped_write_survives_when_its_catch_up_reaches_the_new_primary() {
    let partition = data_partition(ENTITY, ID);
    let second = another_id_in(partition);
    let (mut old, mut new) = pair_in_epoch_one(partition).await;
    create(&mut old, ID, br#"{"n":1}"#).await;
    create(&mut old, &second, br#"{"n":2}"#).await;
    let later = old
        .transport
        .take_sent()
        .into_iter()
        .filter_map(|(target, message)| (target == node(NEW)).then_some(message))
        .next_back()
        .expect("second write sent");

    new.transport.inject_message(node(OLD), later);
    Box::pin(new.process_messages()).await;
    deliver(&mut new, NEW, &mut old, OLD).await;
    apply_moved_map(&mut new, partition).await;
    apply_moved_map(&mut old, partition).await;
    settle(&mut old, &mut new).await;

    assert_eq!(
        (
            new.stores().db_get(ENTITY, ID).is_some(),
            new.stores().db_get(ENTITY, &second).is_some()
        ),
        (true, true),
        "new primary holds the dropped write, the write it held for the gap"
    );
}

fn sent_to(ctrl: &mut NodeController<MockTransport>, to_id: u16) -> Vec<ClusterMessage> {
    ctrl.transport
        .take_sent()
        .into_iter()
        .filter_map(|(target, message)| (target == node(to_id)).then_some(message))
        .collect()
}

#[tokio::test]
async fn a_held_write_survives_a_takeover_after_many_answered_writes() {
    let partition = data_partition(ENTITY, ID);
    let second = another_id_in(partition);
    let busy_ids: Vec<String> = (0u32..)
        .map(|n| format!("busy-{n}"))
        .filter(|id| data_partition(ENTITY, id) != partition)
        .take(1)
        .collect();
    let busy = data_partition(ENTITY, &busy_ids[0]);
    let busy_ids: Vec<String> = (0u32..)
        .map(|n| format!("busy-{n}"))
        .filter(|id| data_partition(ENTITY, id) == busy)
        .take(1100)
        .collect();
    let mut both = map_with(partition, OLD, NEW, 1);
    both.set(
        busy,
        PartitionAssignment::new(node(OLD), vec![node(NEW)], Epoch::new(1)),
    );
    let mut old = controller(OLD);
    old.become_primary(partition, Epoch::new(1));
    old.become_primary(busy, Epoch::new(1));
    Box::pin(old.apply_raft_partition_map(both.clone())).await;
    let mut new = controller(NEW);
    new.become_replica(partition, Epoch::new(1), 0);
    new.become_replica(busy, Epoch::new(1), 0);
    new.update_partition_map(both);
    old.transport.take_sent();

    create(&mut old, ID, br#"{"n":1}"#).await;
    create(&mut old, &second, br#"{"n":2}"#).await;
    let mut writes = sent_to(&mut old, NEW);
    let later = writes.pop().expect("second write sent");
    let earlier = writes.pop().expect("first write sent");
    for id in &busy_ids {
        create(&mut old, id, br#"{"n":0}"#).await;
        settle(&mut old, &mut new).await;
    }

    new.transport.inject_message(node(OLD), later);
    Box::pin(new.process_messages()).await;
    deliver(&mut new, NEW, &mut old, OLD).await;
    apply_moved_map(&mut new, partition).await;
    new.transport.inject_message(node(OLD), earlier);
    Box::pin(new.process_messages()).await;
    apply_moved_map(&mut old, partition).await;
    settle(&mut old, &mut new).await;

    assert_eq!(
        (
            new.stores().db_get(ENTITY, ID).is_some(),
            new.stores().db_get(ENTITY, &second).is_some()
        ),
        (true, true),
        "new primary holds the first write, the write it held for the gap"
    );
}

#[tokio::test]
async fn writes_a_replica_dropped_for_a_snapshot_do_not_hold_back_later_refusals() {
    let partition = data_partition(ENTITY, ID);
    let second = another_id_in(partition);
    let third = (0u32..)
        .map(|n| format!("third-{n}"))
        .find(|id| data_partition(ENTITY, id) == partition)
        .expect("some id hashes to the partition");
    let (mut old, mut new) = pair_in_epoch_one(partition).await;
    create(&mut old, ID, br#"{"n":1}"#).await;
    create(&mut old, &second, br#"{"n":2}"#).await;
    let later = sent_to(&mut old, NEW).pop().expect("second write sent");
    new.transport.inject_message(node(OLD), later);
    Box::pin(new.process_messages()).await;
    new.transport.take_sent();
    Box::pin(new.await_snapshot(partition, Epoch::new(1), node(OLD), false)).await;
    settle(&mut old, &mut new).await;

    create(&mut old, &third, br#"{"n":3}"#).await;
    apply_moved_map(&mut new, partition).await;
    deliver(&mut old, OLD, &mut new, NEW).await;
    deliver(&mut new, NEW, &mut old, OLD).await;
    apply_moved_map(&mut old, partition).await;
    settle(&mut old, &mut new).await;

    assert_eq!(
        (
            new.stores().db_get(ENTITY, &second).is_some(),
            new.stores().db_get(ENTITY, &third).is_some()
        ),
        (true, true),
        "new primary holds the write from the snapshot, the write refused after the move"
    );
}

#[tokio::test]
async fn a_write_refused_while_the_replica_awaits_a_snapshot_survives_a_move() {
    let partition = data_partition(ENTITY, ID);
    let (mut old, mut new) = pair_in_epoch_one(partition).await;
    let second = another_id_in(partition);
    create(&mut old, &second, br#"{"n":0}"#).await;
    settle(&mut old, &mut new).await;
    Box::pin(new.await_snapshot(partition, Epoch::new(1), node(OLD), false)).await;
    deliver(&mut new, NEW, &mut old, OLD).await;
    let snapshot = sent_to(&mut old, NEW);

    create(&mut old, ID, br#"{"n":1}"#).await;
    deliver(&mut old, OLD, &mut new, NEW).await;
    deliver(&mut new, NEW, &mut old, OLD).await;
    for message in snapshot {
        new.transport.inject_message(node(OLD), message);
    }
    Box::pin(new.process_messages()).await;
    deliver(&mut new, NEW, &mut old, OLD).await;
    apply_moved_map(&mut new, partition).await;
    deliver(&mut old, OLD, &mut new, NEW).await;
    apply_moved_map(&mut old, partition).await;
    settle(&mut old, &mut new).await;

    assert_eq!(
        (
            new.role(partition),
            new.stores().db_get(ENTITY, ID).is_some(),
            old.stores().db_get(ENTITY, ID).is_some()
        ),
        (ReplicaRole::Primary, true, true),
        "new primary's role, new primary, old primary hold the write"
    );
}

#[tokio::test]
async fn a_later_write_forwarded_by_the_old_primary_is_not_overtaken() {
    let partition = crate::cluster::session::session_partition("c1");
    let (mut old, mut new) = pair_in_epoch_one(partition).await;
    let (_, created) = old.stores().create_session_replicated("c1").unwrap();
    Box::pin(old.write_or_forward(created)).await;
    apply_moved_map(&mut new, partition).await;
    apply_moved_map(&mut old, partition).await;
    let (_, removed) = old.stores().remove_session_replicated("c1").unwrap();
    Box::pin(old.write_or_forward(removed)).await;
    settle(&mut old, &mut new).await;

    assert_eq!(
        (
            new.stores().sessions.get("c1").is_some(),
            old.stores().sessions.get("c1").is_some()
        ),
        (false, false),
        "new primary, old primary hold the session removed after it was created"
    );
}

#[tokio::test]
async fn writes_a_replica_takes_the_primary_with_are_no_longer_unanswered() {
    let partition = data_partition(ENTITY, ID);
    let second = another_id_in(partition);
    let (mut old, mut new) = pair_in_epoch_one(partition).await;
    Box::pin(new.await_snapshot(partition, Epoch::new(1), node(OLD), false)).await;
    create(&mut old, ID, br#"{"n":1}"#).await;
    deliver(&mut old, OLD, &mut new, NEW).await;
    deliver(&mut new, NEW, &mut old, OLD).await;
    create(&mut old, &second, br#"{"n":2}"#).await;
    let snapshot_and_write = sent_to(&mut old, NEW);
    let (write, snapshot): (Vec<ClusterMessage>, Vec<ClusterMessage>) = snapshot_and_write
        .into_iter()
        .partition(|message| matches!(message, ClusterMessage::Write(_)));
    for message in write {
        new.transport.inject_message(node(OLD), message);
    }
    Box::pin(new.process_messages()).await;
    deliver(&mut new, NEW, &mut old, OLD).await;
    apply_moved_map(&mut new, partition).await;
    apply_moved_map(&mut old, partition).await;
    for message in snapshot {
        new.transport.inject_message(node(OLD), message);
    }
    Box::pin(new.process_messages()).await;
    settle(&mut old, &mut new).await;

    assert_eq!(
        (
            new.role(partition),
            new.stores().db_get(ENTITY, ID).is_some(),
            new.stores().db_get(ENTITY, &second).is_some(),
            old.holds_unanswered(partition)
        ),
        (ReplicaRole::Primary, true, true, false),
        "new primary's role, its first and second write, old primary still waiting"
    );
}

#[tokio::test]
async fn a_write_refused_by_a_replica_that_left_is_settled_once_the_map_drops_it() {
    let partition = data_partition(ENTITY, ID);
    let (mut old, mut new) = pair_in_epoch_one(partition).await;
    let without_new = map_with(partition, 5, OLD, 2);
    Box::pin(new.apply_raft_partition_map(without_new.clone())).await;
    create(&mut old, ID, br#"{"n":1}"#).await;
    deliver(&mut old, OLD, &mut new, NEW).await;
    deliver(&mut new, NEW, &mut old, OLD).await;
    let waiting_before_the_map = old.holds_unanswered(partition);
    Box::pin(old.apply_raft_partition_map(without_new)).await;

    assert_eq!(
        (waiting_before_the_map, old.holds_unanswered(partition)),
        (true, false),
        "waiting on the departed replica before and after the map drops it"
    );
}

#[tokio::test]
async fn an_update_held_for_a_gap_is_forwarded_after_the_create_it_follows() {
    let partition = data_partition(ENTITY, ID);
    let (mut old, mut new) = pair_in_epoch_one(partition).await;
    create(&mut old, ID, br#"{"n":1}"#).await;
    Box::pin(old.db_update(ENTITY, ID, br#"{"n":2}"#, 2000))
        .await
        .unwrap();
    let mut writes: Vec<ClusterMessage> = old
        .transport
        .take_sent()
        .into_iter()
        .filter_map(|(target, message)| (target == node(NEW)).then_some(message))
        .collect();
    let later = writes.pop().expect("update sent");
    let earlier = writes.pop().expect("create sent");

    new.transport.inject_message(node(OLD), later);
    Box::pin(new.process_messages()).await;
    deliver(&mut new, NEW, &mut old, OLD).await;
    apply_moved_map(&mut new, partition).await;
    new.transport.inject_message(node(OLD), earlier);
    Box::pin(new.process_messages()).await;
    apply_moved_map(&mut old, partition).await;
    settle(&mut old, &mut new).await;

    let stored = |ctrl: &NodeController<MockTransport>| {
        ctrl.stores()
            .db_get(ENTITY, ID)
            .map(|entity| String::from_utf8_lossy(&entity.data).contains(r#""n":2"#))
    };
    assert_eq!(
        (stored(&new), stored(&old)),
        (Some(true), Some(true)),
        "new primary, old primary hold the acked update"
    );
}

#[tokio::test]
async fn a_session_removed_behind_a_write_settled_by_snapshot_stays_removed() {
    let partition = crate::cluster::session::session_partition("c1");
    let (mut old, mut new) = pair_in_epoch_one(partition).await;
    Box::pin(new.await_snapshot(partition, Epoch::new(1), node(OLD), false)).await;
    let (_, created) = old.stores().create_session_replicated("c1").unwrap();
    Box::pin(old.write_or_forward(created)).await;
    deliver(&mut old, OLD, &mut new, NEW).await;
    deliver(&mut new, NEW, &mut old, OLD).await;
    let waiting_after_refusal = old.holds_unanswered(partition);
    apply_moved_map(&mut old, partition).await;
    let (_, removed) = old.stores().remove_session_replicated("c1").unwrap();
    Box::pin(old.write_or_forward(removed)).await;
    let queued = old.forwards_waiting.len();
    apply_moved_map(&mut new, partition).await;
    settle(&mut old, &mut new).await;

    assert_eq!(
        (
            waiting_after_refusal,
            queued,
            new.role(partition),
            old.holds_unanswered(partition),
            old.forwards_waiting.len(),
            new.stores().sessions.get("c1").is_some()
        ),
        (true, 1, ReplicaRole::Primary, false, 0, false),
        "waiting before the move, removal queued, role, still waiting, still queued, new primary holds the session"
    );
}

#[tokio::test]
async fn a_session_created_while_taking_the_primary_back_is_not_removed_by_an_older_forward() {
    let partition = crate::cluster::session::session_partition("c1");
    let (mut old, mut new) = pair_in_epoch_one(partition).await;
    let (_, created) = old.stores().create_session_replicated("c1").unwrap();
    Box::pin(old.write_or_forward(created)).await;
    old.transport.take_sent();
    apply_moved_map(&mut new, partition).await;
    apply_moved_map(&mut old, partition).await;
    let (_, removed) = old.stores().remove_session_replicated("c1").unwrap();
    Box::pin(old.write_or_forward(removed)).await;
    let queued = old.forwards_waiting.len();
    old.update_partition_map(map_with(partition, OLD, NEW, 3));
    Box::pin(old.await_snapshot(partition, Epoch::new(3), node(NEW), true)).await;
    let waiting = old.waits_for_primary_data(partition);
    let (_, recreated) = old.stores().create_session_replicated("c1").unwrap();
    Box::pin(old.write_or_forward(recreated)).await;
    Box::pin(old.take_role_after_catchup(partition)).await;
    Box::pin(new.apply_raft_partition_map(map_with(partition, OLD, NEW, 3))).await;
    settle(&mut old, &mut new).await;

    assert_eq!(
        (
            queued,
            waiting,
            old.role(partition),
            old.forwards_waiting.len(),
            old.stores().sessions.get("c1").is_some(),
            new.stores().sessions.get("c1").is_some()
        ),
        (1, true, ReplicaRole::Primary, 0, true, true),
        "removal queued, waiting to take, role, still queued, primary and replica hold the re-created session"
    );
}
