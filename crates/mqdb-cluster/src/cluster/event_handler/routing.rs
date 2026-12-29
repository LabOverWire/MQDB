// Copyright 2025-2026 LabOverWire. All rights reserved.
// SPDX-License-Identifier: AGPL-3.0-only

use super::super::node_controller::{
    NodeController, PendingFkDeleteWork, PendingFkWork, PendingUniqueWork,
};
use super::super::protocol::PresenceBroadcast;
use super::super::transport::{ClusterMessage, ClusterTransport};
use super::super::{
    ForwardTarget, ForwardedPublish, NodeId, PublishRouter, SubscriptionType,
    TopicSubscriptionBroadcast, WildcardBroadcast,
};
use super::{
    ClusterEventHandler, LocalConnection, broadcast_or_warn, handle_clean_session_cleanup,
    qos_to_u8,
};
use crate::cluster::{LocalShare, PublishProperties, RemoteForward, remote_forwards};
use mqdb_agent::response_limit::{ReplyKind, fit_write_reply};
use mqtt5::broker::events::ClientPublishEvent;
use mqtt5::broker::storage::ClientSession;
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::RwLockWriteGuard;
use tracing::{debug, trace, warn};

pub(super) struct OutgoingPublish<'a> {
    pub(super) topic: &'a str,
    pub(super) qos: u8,
    pub(super) retain: bool,
    pub(super) payload: &'a [u8],
    pub(super) user_properties: Vec<(String, String)>,
    pub(super) properties: PublishProperties,
}

impl<T: ClusterTransport + 'static> ClusterEventHandler<T> {
    pub(super) async fn client_is_live_elsewhere(&self, client_id: &str) -> bool {
        let ctrl = self.controller.read().await;
        ctrl.connected_nodes(client_id)
            .into_iter()
            .any(|node| node != self.node_id)
    }

    pub(super) async fn emit_presence(&self, presence: &mqdb_agent::presence::PresenceEvent) {
        if mqdb_agent::presence::is_internal_client(&presence.client_id)
            || !mqdb_agent::presence::is_publishable_client_id(&presence.client_id)
        {
            return;
        }
        let payload = match presence.payload() {
            Ok(payload) => payload,
            Err(e) => {
                warn!(error = %e, "failed to serialize presence event");
                return;
            }
        };
        let topic = presence.topic();

        let transport = {
            let ctrl = self.controller.read().await;
            ctrl.transport().clone()
        };

        transport
            .queue_local_publish_retained(topic.clone(), payload.clone(), 0)
            .await;

        let Some(broadcast) = PresenceBroadcast::try_new(&topic, &payload) else {
            warn!(topic, "presence message too large to broadcast");
            return;
        };
        broadcast_or_warn(&transport, ClusterMessage::PresenceBroadcast(broadcast)).await;
    }

    pub(super) async fn broadcast_topic_subscription(
        ctrl: &NodeController<T>,
        broadcast: TopicSubscriptionBroadcast,
    ) {
        let msg = ClusterMessage::TopicSubscriptionBroadcast(broadcast);
        broadcast_or_warn(ctrl.transport(), msg).await;
    }

    pub(super) async fn forward_publish_to_remotes(
        transport: &T,
        origin: NodeId,
        publish: &OutgoingPublish<'_>,
        forwards: HashMap<NodeId, RemoteForward>,
    ) {
        for (target_node, forward) in forwards {
            let fwd = ForwardedPublish::new(
                origin,
                publish.topic.to_string(),
                publish.qos,
                publish.retain,
                publish.payload.to_vec(),
                forward.targets,
            )
            .with_user_properties(publish.user_properties.clone())
            .with_share(forward.share_groups, publish.properties.clone());
            let fwd_msg = ClusterMessage::ForwardedPublish(fwd);
            if let Err(e) = transport.send(target_node, fwd_msg).await {
                warn!(target = target_node.get(), error = %e, "failed to forward publish");
            } else {
                debug!(
                    target = target_node.get(),
                    topic = publish.topic,
                    "forwarded publish to node"
                );
            }
        }
    }

    pub(super) async fn handle_wildcard_subscribe(
        ctrl: &mut NodeController<T>,
        topic: &str,
        client_id: &str,
        qos: u8,
    ) {
        let client_partition = crate::cluster::session_partition(client_id);
        let result = ctrl.stores_mut().subscribe_wildcard_replicated(
            topic,
            client_id,
            client_partition,
            qos,
            SubscriptionType::Mqtt,
        );
        if result.is_ok() {
            let broadcast = WildcardBroadcast::subscribe(
                topic,
                client_id,
                client_partition,
                qos,
                SubscriptionType::Mqtt as u8,
            );
            let msg = ClusterMessage::WildcardBroadcast(broadcast);
            broadcast_or_warn(ctrl.transport(), msg).await;
            debug!(
                topic,
                client_id, "broadcast wildcard subscription to cluster"
            );
        }
    }

    pub(super) async fn handle_topic_subscribe(
        ctrl: &mut NodeController<T>,
        topic: &str,
        client_id: &str,
        qos: u8,
    ) {
        let client_partition = crate::cluster::session_partition(client_id);
        let topic_partition = crate::cluster::topic_partition(topic);
        debug!(
            client_id,
            topic,
            ?topic_partition,
            ?client_partition,
            "adding topic subscription"
        );
        if let Err(error) = ctrl
            .stores()
            .topics
            .subscribe(topic, client_id, client_partition, qos)
        {
            warn!(topic, client_id, %error, "failed to index topic subscription");
        }
        let is_response_topic = crate::cluster::is_response_topic(topic);
        if is_response_topic {
            trace!(topic, client_id, "skipping broadcast for response topic");
        } else {
            let broadcast =
                TopicSubscriptionBroadcast::subscribe(topic, client_id, client_partition, qos);
            Self::broadcast_topic_subscription(ctrl, broadcast).await;
            debug!(topic, client_id, "broadcast topic subscription to cluster");
        }
    }

    async fn may_publish(&self, client_id: &str, user_id: Option<&str>, topic: &str) -> bool {
        match self.publish_authorizer.get() {
            Some(authorizer) => {
                authorizer
                    .authorize_publish(client_id, user_id, topic)
                    .await
            }
            None => true,
        }
    }

    pub(super) async fn handle_db_publish(&self, node_id: NodeId, event: &ClientPublishEvent) {
        use super::super::db_handler::{DbPublishResult, MqttRequestContext};

        debug!(topic = %event.topic, "handling $DB/ request");
        if let Some(response_topic) = event.response_topic.as_deref()
            && !self
                .may_publish(&event.client_id, event.user_id.as_deref(), response_topic)
                .await
        {
            warn!(
                topic = %event.topic,
                response_topic,
                client_id = %event.client_id,
                "request refused: the sender may not publish to its response topic"
            );
            return;
        }
        let start = std::time::Instant::now();
        let mut ctrl = self.controller.write().await;
        let t_lock = crate::cluster::node_controller::elapsed_micros(start);
        let ctx = MqttRequestContext {
            response_topic: event.response_topic.as_deref(),
            correlation_data: event.correlation_data.as_deref(),
            sender: event.user_id.as_deref(),
            client_id: Some(event.client_id.as_ref()),
        };
        let result = self
            .db_handler
            .handle_publish(&mut ctrl, event.topic.as_ref(), &event.payload, &ctx)
            .await;
        let qos = qos_to_u8(event.qos);

        match result {
            DbPublishResult::Response(response) => {
                let t_handle = crate::cluster::node_controller::elapsed_micros(start);
                let kind = db_reply_kind(event.topic.as_ref());
                let payload = match kind {
                    ReplyKind::Write => fit_write_reply(
                        response.payload,
                        &response.topic,
                        response.correlation_data.as_deref(),
                    ),
                    ReplyKind::Read => response.payload,
                };
                ctrl.transport()
                    .queue_local_response(response.topic, payload, qos, response.correlation_data)
                    .await;
                let t_queue = crate::cluster::node_controller::elapsed_micros(start);
                tracing::info!(
                    node = node_id.get(),
                    t_lock,
                    t_handle,
                    t_queue,
                    "db_event_timing"
                );
            }
            DbPublishResult::NoResponse => {}
            DbPublishResult::PendingUniqueCheck(pending) => {
                self.finish_unique_check(ctrl, *pending, qos).await;
            }
            DbPublishResult::PendingFkCheck(pending) => {
                self.finish_fk_check(ctrl, *pending, qos).await;
            }
            DbPublishResult::PendingFkDelete(pending) => {
                self.finish_fk_delete(ctrl, *pending, qos).await;
            }
        }
    }

    async fn finish_unique_check(
        &self,
        ctrl: RwLockWriteGuard<'_, NodeController<T>>,
        pending: PendingUniqueWork,
        qos: u8,
    ) {
        let PendingUniqueWork {
            phase1,
            continuation,
        } = pending;
        drop(ctrl);
        let remote_results = super::super::node_controller::unique::await_unique_phase1(
            phase1.pending_remote,
            phase1.pending_quorum,
        )
        .await;
        let mut ctrl = self.controller.write().await;
        if let Some(response) = self
            .db_handler
            .complete_pending_unique_check(
                &mut ctrl,
                phase1.local_reserved,
                remote_results,
                continuation,
            )
            .await
        {
            let payload = fit_write_reply(
                response.payload,
                &response.topic,
                response.correlation_data.as_deref(),
            );
            ctrl.transport()
                .queue_local_response(response.topic, payload, qos, response.correlation_data)
                .await;
        }
    }

    async fn finish_fk_check(
        &self,
        ctrl: RwLockWriteGuard<'_, NodeController<T>>,
        pending: PendingFkWork,
        qos: u8,
    ) {
        use super::super::db_handler::FkCheckCompletion;
        use super::super::node_controller::fk::await_fk_checks;

        drop(ctrl);
        let fk_result = await_fk_checks(pending.pending_checks).await;
        let mut ctrl = self.controller.write().await;
        let (fk_ok, fk_error) = match fk_result {
            Ok(()) => (true, None),
            Err(msg) => (false, Some(msg)),
        };
        match self
            .db_handler
            .complete_pending_fk_check(&mut ctrl, fk_ok, fk_error, pending.continuation)
            .await
        {
            FkCheckCompletion::Done(Some(response)) => {
                let payload = fit_write_reply(
                    response.payload,
                    &response.topic,
                    response.correlation_data.as_deref(),
                );
                ctrl.transport()
                    .queue_local_response(response.topic, payload, qos, response.correlation_data)
                    .await;
            }
            FkCheckCompletion::NeedUniqueCheck(unique) => {
                self.finish_unique_check(ctrl, *unique, qos).await;
            }
            FkCheckCompletion::Done(None) => {}
        }
    }

    async fn finish_fk_delete(
        &self,
        ctrl: RwLockWriteGuard<'_, NodeController<T>>,
        pending: PendingFkDeleteWork,
        qos: u8,
    ) {
        let PendingFkDeleteWork {
            local_results,
            pending_lookups,
            continuation,
        } = pending;
        let (del_entity, del_id) = continuation.entity_id();
        let (del_entity, del_id) = (del_entity.to_string(), del_id.to_string());
        let sender_owned = continuation.sender_ref().map(String::from);
        drop(ctrl);
        let (restrict_error, side_effects) =
            super::super::node_controller::fk::collect_recursive_cascade(
                &self.controller,
                &del_entity,
                &del_id,
                local_results,
                pending_lookups,
                sender_owned.as_deref(),
            )
            .await;
        let mut ctrl = self.controller.write().await;
        if let Some(response) = self
            .db_handler
            .complete_pending_fk_delete(&mut ctrl, restrict_error, side_effects, continuation)
            .await
        {
            let payload = fit_write_reply(
                response.payload,
                &response.topic,
                response.correlation_data.as_deref(),
            );
            ctrl.transport()
                .queue_local_response(response.topic, payload, qos, response.correlation_data)
                .await;
        }
    }

    pub(super) async fn route_and_forward_publish(
        &self,
        node_id: NodeId,
        event: &ClientPublishEvent,
    ) {
        let held = self.held_local_shares(event.topic.as_ref()).await;
        let (ctrl, try_read_success) = match self.controller.try_read() {
            Ok(guard) => (guard, true),
            Err(_) => (self.controller.read().await, false),
        };
        tracing::debug!(try_read_success, "publish_routing_lock");
        let topic = event.topic.as_ref();

        let wildcards = ctrl.stores().wildcards.match_topic(topic);
        let router = PublishRouter::new(&ctrl.stores().topics);
        let targets = router.route_targets(topic, &wildcards);

        debug!(
            topic,
            target_count = targets.len(),
            wildcard_matches = wildcards.len(),
            "routing publish"
        );

        let remote_nodes = ctrl.remote_targets(
            targets
                .into_iter()
                .map(|target| ForwardTarget::new(target.client_id, target.qos)),
        );
        let share_nodes = self.share_assignment(&ctrl, topic, &held);

        if remote_nodes.is_empty() && share_nodes.is_empty() {
            drop(ctrl);
        } else {
            let transport = ctrl.transport().clone();
            drop(ctrl);

            Self::forward_publish_to_remotes(
                &transport,
                node_id,
                &OutgoingPublish {
                    topic,
                    qos: qos_to_u8(event.qos),
                    retain: event.retain,
                    payload: &event.payload,
                    user_properties: Vec::new(),
                    properties: PublishProperties::default(),
                },
                remote_forwards(remote_nodes, share_nodes),
            )
            .await;
        }
    }

    pub(super) async fn stored_session(&self, client_id: &str) -> Option<ClientSession> {
        let view = self.broker_view.get()?;
        match view.stored_session(client_id).await {
            Ok(session) => session,
            Err(error) => {
                warn!(client_id, %error, "stored session unreadable, a will is forwarded without its properties");
                None
            }
        }
    }

    pub(super) async fn publish_will(
        &self,
        ctrl: RwLockWriteGuard<'_, NodeController<T>>,
        client_id: &str,
        connection: Option<&Arc<LocalConnection>>,
        held: &[LocalShare],
    ) {
        self.forward_will(ctrl, client_id, connection, held).await;

        let mut ctrl = self.controller.write().await;
        if !self.connections.is_current(client_id, connection) {
            debug!(
                client_id,
                "client reconnected while its will was sent, keeping its session"
            );
            return;
        }
        self.connections.close(client_id);
        let moved = ctrl
            .stores()
            .sessions
            .get(client_id)
            .is_some_and(|session| session.connected_node != self.node_id.get());
        if moved {
            debug!(
                client_id,
                "client connected to another node while its will was sent, keeping its session"
            );
            return;
        }
        handle_clean_session_cleanup(&mut ctrl, client_id).await;
    }

    pub(super) async fn forward_will(
        &self,
        ctrl: RwLockWriteGuard<'_, NodeController<T>>,
        client_id: &str,
        connection: Option<&Arc<LocalConnection>>,
        held: &[LocalShare],
    ) {
        let Some((will, user_id)) = connection
            .and_then(|departed| Some((departed.will.as_ref()?, departed.user_id.as_deref())))
        else {
            return;
        };

        debug!(client_id, topic = %will.topic, qos = will.qos, "routing will to subscribers");
        let wildcards = ctrl.stores().wildcards.match_topic(&will.topic);
        let route =
            PublishRouter::new(&ctrl.stores().topics).route_with_wildcards(&will.topic, &wildcards);
        let remote_nodes = ctrl.remote_targets(
            route
                .targets
                .into_iter()
                .map(|target| ForwardTarget::new(target.client_id, target.qos)),
        );
        let share_nodes = self.share_assignment(&ctrl, &will.topic, held);
        let transport = ctrl.transport().clone();
        drop(ctrl);

        if self.may_publish(client_id, user_id, &will.topic).await {
            Self::forward_publish_to_remotes(
                &transport,
                self.node_id,
                &OutgoingPublish {
                    topic: &will.topic,
                    qos: will.qos,
                    retain: will.retain,
                    payload: &will.payload,
                    user_properties: will.user_properties(client_id, user_id),
                    properties: will.publish_properties(),
                },
                remote_forwards(remote_nodes, share_nodes),
            )
            .await;
        } else {
            warn!(
                client_id,
                topic = %will.topic,
                "will not forwarded: the client may not publish to its topic"
            );
        }
    }
}

fn db_reply_kind(topic: &str) -> ReplyKind {
    use crate::cluster::db_topic::{DbTopicOperation, ParsedDbTopic};
    if let Some(admin_op) = mqdb_core::protocol::parse_admin_topic(topic) {
        return ReplyKind::from(&admin_op);
    }
    match ParsedDbTopic::parse(topic).map(|parsed| parsed.operation) {
        Some(
            DbTopicOperation::JsonCreate { .. }
            | DbTopicOperation::JsonUpdate { .. }
            | DbTopicOperation::JsonDelete { .. }
            | DbTopicOperation::JsonShare { .. }
            | DbTopicOperation::JsonUnshare { .. }
            | DbTopicOperation::Create { .. }
            | DbTopicOperation::Update { .. }
            | DbTopicOperation::Delete { .. },
        ) => ReplyKind::Write,
        _ => ReplyKind::Read,
    }
}

#[cfg(test)]
mod tests {
    use super::super::super::db::data_partition;
    use super::super::super::node_controller::{
        FkCheckContinuation, FkDeleteContinuation, PendingFkDeleteWork, PendingFkWork,
        PendingUniqueWork, UniqueCheckContinuation, UniqueCheckPhase1Result,
    };
    use super::*;
    use crate::cluster::db_handler::tests::{
        LocalResponses, MockTransport, setup_controller_all_partitions,
    };
    use mqtt5::broker::events::BrokerEventHandler;
    use std::sync::Arc;
    use tokio::sync::RwLock;

    const RESPONSE_TOPIC: &str = "resp/t";

    type Harness = (
        ClusterEventHandler<MockTransport>,
        Arc<RwLock<NodeController<MockTransport>>>,
        LocalResponses,
    );

    fn harness() -> Harness {
        let ctrl = setup_controller_all_partitions();
        let responses = Arc::clone(&ctrl.transport().local_responses);
        let node = ctrl.node_id();
        let ctrl = Arc::new(RwLock::new(ctrl));
        let handler = ClusterEventHandler::new(node, Arc::clone(&ctrl));
        (handler, ctrl, responses)
    }

    async fn request(
        handler: &ClusterEventHandler<MockTransport>,
        topic: &str,
        payload: &serde_json::Value,
        correlation: &[u8],
    ) {
        handler
            .on_client_publish(ClientPublishEvent {
                client_id: "client-1".into(),
                user_id: None,
                topic: topic.into(),
                payload: serde_json::to_vec(payload).unwrap().into(),
                qos: mqtt5::QoS::AtLeastOnce,
                retain: false,
                packet_id: Some(1),
                response_topic: Some(RESPONSE_TOPIC.into()),
                correlation_data: Some(correlation.to_vec().into()),
            })
            .await;
    }

    fn take(responses: &LocalResponses) -> Vec<(String, Option<Vec<u8>>)> {
        std::mem::take(&mut *responses.lock().unwrap())
    }

    fn expect_one(responses: &LocalResponses, correlation: &[u8]) {
        assert_eq!(
            take(responses),
            vec![(RESPONSE_TOPIC.to_string(), Some(correlation.to_vec()))]
        );
    }

    #[tokio::test]
    async fn internal_replies_pass_through_to_the_broker() {
        let (handler, _, responses) = harness();
        let mut actions = Vec::new();
        for suffix in ["http/abc", "abc"] {
            let action = handler
                .on_client_publish(ClientPublishEvent {
                    client_id: "mqdb-admin-1".into(),
                    user_id: None,
                    topic: format!("{}{suffix}", mqdb_core::protocol::INTERNAL_REPLY_PREFIX).into(),
                    payload: b"{\"status\":\"ok\"}".to_vec().into(),
                    qos: mqtt5::QoS::AtLeastOnce,
                    retain: false,
                    packet_id: Some(1),
                    response_topic: None,
                    correlation_data: None,
                })
                .await;
            actions.push(matches!(
                action,
                mqtt5::broker::events::PublishAction::Continue
            ));
        }

        assert_eq!(actions, vec![true, true]);
        assert!(take(&responses).is_empty());
    }

    fn protected_harness() -> Harness {
        let ctrl = setup_controller_all_partitions();
        let responses = Arc::clone(&ctrl.transport().local_responses);
        let node = ctrl.node_id();
        let ctrl = Arc::new(RwLock::new(ctrl));
        let authorizer: crate::cluster::PublishAuthorizer = Arc::new(std::sync::OnceLock::new());
        let protection = mqdb_agent::topic_protection::TopicProtectionAuthProvider::new(
            Arc::new(mqtt5::broker::auth::AllowAllAuthProvider),
            std::collections::HashSet::new(),
        );
        assert!(authorizer.set(Arc::new(protection)).is_ok());
        let handler =
            ClusterEventHandler::new(node, Arc::clone(&ctrl)).with_publish_authorizer(authorizer);
        (handler, ctrl, responses)
    }

    async fn create_replying_on(
        handler: &ClusterEventHandler<MockTransport>,
        id: &str,
        response_topic: &str,
    ) {
        handler
            .on_client_publish(ClientPublishEvent {
                client_id: "client-1".into(),
                user_id: Some("alice".into()),
                topic: "$DB/item/create".into(),
                payload: serde_json::to_vec(&serde_json::json!({"id": id}))
                    .unwrap()
                    .into(),
                qos: mqtt5::QoS::AtLeastOnce,
                retain: false,
                packet_id: Some(1),
                response_topic: Some(response_topic.into()),
                correlation_data: None,
            })
            .await;
    }

    #[tokio::test]
    async fn a_request_whose_response_topic_the_sender_may_not_publish_to_is_refused() {
        let (handler, ctrl, responses) = protected_harness();

        create_replying_on(&handler, "x1", "$DB/_presence/bob").await;
        create_replying_on(&handler, "x2", "_mqdb/cascade_ack/1/1").await;
        create_replying_on(&handler, "x3", "_mqdb/scatter/1/1").await;
        create_replying_on(&handler, "x4", RESPONSE_TOPIC).await;

        let ctrl = ctrl.read().await;
        assert_eq!(
            ["x1", "x2", "x3", "x4"].map(|id| ctrl.db_get("item", id).is_some()),
            [false, false, false, true]
        );
        assert_eq!(take(&responses), vec![(RESPONSE_TOPIC.to_string(), None)]);
    }

    async fn delete_sent_by(
        handler: &ClusterEventHandler<MockTransport>,
        client_id: &str,
        id: &str,
    ) {
        handler
            .on_client_publish(ClientPublishEvent {
                client_id: client_id.into(),
                user_id: Some("mqdb-internal-svc".into()),
                topic: format!("$DB/item/{id}/delete").into(),
                payload: br#"{"status":"ok","data":{"ready":true}}"#.to_vec().into(),
                qos: mqtt5::QoS::AtLeastOnce,
                retain: false,
                packet_id: Some(1),
                response_topic: None,
                correlation_data: None,
            })
            .await;
    }

    #[tokio::test]
    async fn a_reply_published_by_the_node_on_a_request_topic_is_not_run_as_a_request() {
        let (handler, ctrl, _) = harness();
        request(
            &handler,
            "$DB/item/create",
            &serde_json::json!({"id": "kept"}),
            b"c1",
        )
        .await;
        request(
            &handler,
            "$DB/item/create",
            &serde_json::json!({"id": "held"}),
            b"c2",
        )
        .await;
        request(
            &handler,
            "$DB/item/create",
            &serde_json::json!({"id": "gone"}),
            b"c3",
        )
        .await;

        delete_sent_by(&handler, "mqdb-admin-1", "kept").await;
        delete_sent_by(&handler, "mqdb-node-1", "held").await;
        delete_sent_by(&handler, "client-1", "gone").await;

        let ctrl = ctrl.read().await;
        assert_eq!(
            ["kept", "held", "gone"].map(|id| ctrl.db_get("item", id).is_some()),
            [true, true, false]
        );
    }

    #[tokio::test]
    async fn crud_replies_carry_the_request_correlation_data() {
        let (handler, _, responses) = harness();
        let record = serde_json::json!({"id": "x1", "n": 1});
        let empty = serde_json::json!({});

        request(&handler, "$DB/item/create", &record, b"create-1").await;
        expect_one(&responses, b"create-1");

        request(&handler, "$DB/item/x1", &empty, b"read-2").await;
        expect_one(&responses, b"read-2");

        request(
            &handler,
            "$DB/item/x1/update",
            &serde_json::json!({"n": 2}),
            b"update-3",
        )
        .await;
        expect_one(&responses, b"update-3");

        request(&handler, "$DB/item/list", &empty, b"list-4").await;
        expect_one(&responses, b"list-4");

        request(&handler, "$DB/item/x1/delete", &empty, b"delete-5").await;
        expect_one(&responses, b"delete-5");
    }

    #[tokio::test]
    async fn a_reply_without_request_correlation_data_carries_none() {
        let (handler, _, responses) = harness();
        handler
            .on_client_publish(ClientPublishEvent {
                client_id: "client-1".into(),
                user_id: None,
                topic: "$DB/item/create".into(),
                payload: serde_json::to_vec(&serde_json::json!({"id": "x1"}))
                    .unwrap()
                    .into(),
                qos: mqtt5::QoS::AtLeastOnce,
                retain: false,
                packet_id: Some(1),
                response_topic: Some(RESPONSE_TOPIC.into()),
                correlation_data: None,
            })
            .await;
        assert_eq!(take(&responses), vec![(RESPONSE_TOPIC.to_string(), None)]);
    }

    #[tokio::test]
    async fn the_unique_check_continuation_reply_carries_the_correlation_data() {
        let (handler, ctrl, responses) = harness();
        let data = serde_json::json!({"id": "u1", "email": "a@b.c"});
        let pending = PendingUniqueWork {
            phase1: UniqueCheckPhase1Result {
                local_reserved: Vec::new(),
                pending_remote: Vec::new(),
                pending_quorum: Vec::new(),
            },
            continuation: UniqueCheckContinuation::CreateFromDbHandler {
                entity: "user".to_string(),
                id: "u1".to_string(),
                data: data.clone(),
                constraint_data: data,
                request_id: "req-1".to_string(),
                now_ms: 1000,
                sender: None,
                client_id: None,
                response_topic: RESPONSE_TOPIC.to_string(),
                correlation_data: Some(b"unique-1".to_vec()),
            },
        };

        let guard = ctrl.write().await;
        handler.finish_unique_check(guard, pending, 1).await;

        expect_one(&responses, b"unique-1");
    }

    #[tokio::test]
    async fn the_fk_check_continuation_reply_carries_the_correlation_data() {
        let (handler, ctrl, responses) = harness();
        let pending = PendingFkWork {
            pending_checks: Vec::new(),
            continuation: FkCheckContinuation::CreateFromDbHandler {
                entity: "post".to_string(),
                id: "p1".to_string(),
                data: serde_json::json!({"id": "p1", "title": "t"}),
                partition: data_partition("post", "p1"),
                request_id: "req-2".to_string(),
                sender: None,
                client_id: None,
                response_topic: RESPONSE_TOPIC.to_string(),
                correlation_data: Some(b"fk-1".to_vec()),
            },
        };

        let guard = ctrl.write().await;
        handler.finish_fk_check(guard, pending, 1).await;

        expect_one(&responses, b"fk-1");
    }

    #[tokio::test]
    async fn the_fk_delete_continuation_reply_carries_the_correlation_data() {
        let (handler, ctrl, responses) = harness();
        ctrl.write()
            .await
            .db_create("user", "u1", br#"{"name":"a"}"#, 1000)
            .await
            .unwrap();
        let pending = PendingFkDeleteWork {
            local_results: Vec::new(),
            pending_lookups: Vec::new(),
            continuation: FkDeleteContinuation::DeleteFromDbHandler {
                entity: "user".to_string(),
                id: "u1".to_string(),
                expected_version: None,
                sender: None,
                client_id: None,
                response_topic: RESPONSE_TOPIC.to_string(),
                correlation_data: Some(b"fk-del-1".to_vec()),
            },
        };

        let guard = ctrl.write().await;
        handler.finish_fk_delete(guard, pending, 1).await;

        expect_one(&responses, b"fk-del-1");
    }

    #[tokio::test]
    async fn a_forwarded_reply_carries_the_correlation_data_of_the_original_request() {
        let (_, ctrl, responses) = harness();
        let response = super::super::super::protocol::JsonDbResponse::new(
            7,
            br#"{"status":"ok"}"#.to_vec(),
            RESPONSE_TOPIC.to_string(),
            Some(b"fwd-1".to_vec()),
        );

        ctrl.write().await.handle_json_db_response(&response).await;

        expect_one(&responses, b"fwd-1");
    }

    #[test]
    fn write_replies_are_classified_by_the_cluster_topic_parser() {
        let kinds: Vec<ReplyKind> = [
            "$DB/big.docs/create",
            "$DB/big.docs/k/update",
            "$DB/big.docs/k/delete",
            "$DB/big.docs/k",
            "$DB/big.docs/list",
            "$DB/bigdocs/k/update",
        ]
        .iter()
        .map(|topic| super::db_reply_kind(topic))
        .collect();
        assert_eq!(
            kinds,
            vec![
                ReplyKind::Write,
                ReplyKind::Write,
                ReplyKind::Write,
                ReplyKind::Read,
                ReplyKind::Read,
                ReplyKind::Write,
            ]
        );
    }

    async fn admin_publish(
        handler: &ClusterEventHandler<MockTransport>,
        topic: &str,
        payload: &serde_json::Value,
    ) -> mqtt5::broker::events::PublishAction {
        handler
            .on_client_publish(ClientPublishEvent {
                client_id: "root-client".into(),
                user_id: Some("root".into()),
                topic: topic.into(),
                payload: serde_json::to_vec(payload).unwrap().into(),
                qos: mqtt5::QoS::AtLeastOnce,
                retain: false,
                packet_id: Some(1),
                response_topic: Some(RESPONSE_TOPIC.into()),
                correlation_data: Some(b"admin-1".to_vec().into()),
            })
            .await
    }

    #[tokio::test]
    async fn an_admin_record_delete_is_run_by_the_node_and_not_passed_to_the_broker() {
        let (handler, ctrl, responses) = harness();
        ctrl.write()
            .await
            .db_create("items", "a/b", br#"{"v":1}"#, 1000)
            .await
            .unwrap();

        let action = admin_publish(
            &handler,
            "$DB/_admin/record/items/delete",
            &serde_json::json!({"id": "a/b"}),
        )
        .await;

        assert!(matches!(
            action,
            mqtt5::broker::events::PublishAction::Handled
        ));
        assert!(ctrl.read().await.db_get("items", "a/b").is_none());
        expect_one(&responses, b"admin-1");

        let other = admin_publish(&handler, "$DB/_admin/catalog", &serde_json::json!({})).await;
        assert!(matches!(
            other,
            mqtt5::broker::events::PublishAction::Continue
        ));
        assert!(take(&responses).is_empty());
        assert_eq!(
            super::db_reply_kind("$DB/_admin/record/items/delete"),
            ReplyKind::Write
        );
    }
}
