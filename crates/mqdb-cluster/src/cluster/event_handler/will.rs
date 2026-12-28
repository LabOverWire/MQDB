// Copyright 2025-2026 LabOverWire. All rights reserved.
// SPDX-License-Identifier: AGPL-3.0-only

use super::super::PublishProperties;
use super::qos_to_u8;
use mqtt5::broker::events::ClientConnectEvent;
use mqtt5::broker::storage::ClientSession;
use mqtt5::{QoS, WillProperties};

const SENDER_PROPERTY: &str = "x-mqtt-sender";
const CLIENT_ID_PROPERTY: &str = "x-mqtt-client-id";

#[derive(Debug)]
pub(super) struct ConnectedWill {
    pub(super) topic: String,
    pub(super) payload: Vec<u8>,
    pub(super) qos: u8,
    pub(super) retain: bool,
    properties: WillProperties,
}

impl ConnectedWill {
    pub(super) fn of(event: &ClientConnectEvent, stored: Option<&ClientSession>) -> Option<Self> {
        let topic = event.will_topic.as_ref()?.to_string();
        let payload = event
            .will_payload
            .as_ref()
            .map(|payload| payload.to_vec())
            .unwrap_or_default();
        let properties = stored
            .and_then(|session| session.will_message.as_ref())
            .filter(|will| will.topic == topic && will.payload == payload)
            .map(|will| will.properties.clone())
            .unwrap_or_default();
        Some(Self {
            topic,
            payload,
            qos: qos_to_u8(event.will_qos.unwrap_or(QoS::AtMostOnce)),
            retain: event.will_retain.unwrap_or(false),
            properties,
        })
    }

    pub(super) fn publish_properties(&self) -> PublishProperties {
        let properties = &self.properties;
        PublishProperties {
            payload_format_indicator: properties.payload_format_indicator,
            message_expiry_interval: properties.message_expiry_interval,
            content_type: properties.content_type.clone(),
            response_topic: properties.response_topic.clone(),
            correlation_data: properties.correlation_data.clone(),
        }
    }

    pub(super) fn user_properties(
        &self,
        client_id: &str,
        user_id: Option<&str>,
    ) -> Vec<(String, String)> {
        self.properties
            .user_properties
            .iter()
            .filter(|(key, _)| key != SENDER_PROPERTY && key != CLIENT_ID_PROPERTY)
            .cloned()
            .chain(user_id.map(|user_id| (SENDER_PROPERTY.to_string(), user_id.to_string())))
            .chain(std::iter::once((
                CLIENT_ID_PROPERTY.to_string(),
                client_id.to_string(),
            )))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::super::ClusterEventHandler;
    use crate::cluster::db_handler::tests::{MockTransport, create_test_controller};
    use crate::cluster::share_routing::BrokerView;
    use crate::cluster::transport::ClusterMessage;
    use crate::cluster::{ForwardedPublish, NodeId, PartitionId};
    use mqtt5::broker::acl::{AclManager, AclRule, Permission};
    use mqtt5::broker::auth::{AuthProvider, ComprehensiveAuthProvider, PasswordAuthProvider};
    use mqtt5::broker::events::{
        BrokerEventHandler, ClientConnectEvent, ClientDisconnectEvent, ClientSubscribeEvent,
        SubAckReasonCode, SubscriptionInfo,
    };
    use mqtt5::broker::router::MessageRouter;
    use mqtt5::broker::storage::{ClientSession, DynamicStorage, MemoryBackend, StorageBackend};
    use mqtt5::{QoS, WillMessage, WillProperties};
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::{Arc, Mutex, OnceLock};
    use std::task::Poll;

    const HOLDER: &str = "holder";
    const WILL_TOPIC: &str = "allowed/will-b";

    type Outbox = Arc<Mutex<Vec<(NodeId, ClusterMessage)>>>;

    struct Harness {
        handler: ClusterEventHandler<MockTransport>,
        outbox: Outbox,
        storage: Arc<DynamicStorage>,
    }

    fn node(id: u16) -> NodeId {
        NodeId::validated(id).unwrap()
    }

    fn harness() -> Harness {
        let transport = MockTransport::new(node(1));
        let outbox = Arc::clone(&transport.outbox);
        let ctrl = create_test_controller(node(1), transport);
        ctrl.stores()
            .topics
            .subscribe(WILL_TOPIC, "watcher", PartitionId::ZERO, 1)
            .unwrap();
        ctrl.stores()
            .client_locations
            .claim("watcher", node(2), None);
        let storage = Arc::new(DynamicStorage::Memory(MemoryBackend::new()));
        let view = Arc::new(OnceLock::new());
        assert!(
            view.set(BrokerView::new(
                Arc::new(MessageRouter::new()),
                Some(Arc::clone(&storage))
            ))
            .is_ok()
        );
        let handler = ClusterEventHandler::new(node(1), Arc::new(tokio::sync::RwLock::new(ctrl)))
            .with_broker_view(view);
        Harness {
            handler,
            outbox,
            storage,
        }
    }

    fn will() -> WillMessage {
        WillMessage {
            topic: WILL_TOPIC.to_string(),
            payload: b"gone".to_vec(),
            qos: QoS::AtLeastOnce,
            retain: false,
            properties: WillProperties {
                will_delay_interval: None,
                payload_format_indicator: Some(true),
                message_expiry_interval: Some(120),
                content_type: Some("text/x-will".to_string()),
                response_topic: Some("replies/holder".to_string()),
                correlation_data: Some(b"corr-1".to_vec()),
                user_properties: vec![
                    ("origin".to_string(), "will-test".to_string()),
                    ("x-mqtt-sender".to_string(), "mallory".to_string()),
                    ("x-mqtt-client-id".to_string(), "someone-else".to_string()),
                ],
            },
        }
    }

    async fn connect(harness: &Harness, user: &str) {
        harness
            .storage
            .store_session(ClientSession::new_with_will(
                HOLDER,
                true,
                Some(300),
                Some(will()),
            ))
            .await
            .unwrap();
        harness
            .handler
            .on_client_connect(ClientConnectEvent {
                client_id: HOLDER.into(),
                user_id: Some(user.into()),
                clean_start: false,
                session_expiry_interval: 300,
                will_topic: Some(WILL_TOPIC.into()),
                will_payload: Some(b"gone".to_vec().into()),
                will_qos: Some(QoS::AtLeastOnce),
                will_retain: Some(false),
            })
            .await;
    }

    async fn drop_connection(harness: &Harness, user: &str) {
        harness
            .handler
            .on_client_disconnect(ClientDisconnectEvent {
                client_id: HOLDER.into(),
                user_id: Some(user.into()),
                reason: mqtt5::types::ReasonCode::UnspecifiedError,
                unexpected: true,
            })
            .await;
    }

    fn forwarded_wills(outbox: &Outbox) -> Vec<(NodeId, ForwardedPublish)> {
        outbox
            .lock()
            .unwrap()
            .iter()
            .filter_map(|(to, message)| match message {
                ClusterMessage::ForwardedPublish(fwd) if fwd.topic == WILL_TOPIC => {
                    Some((*to, fwd.clone()))
                }
                _ => None,
            })
            .collect()
    }

    #[tokio::test]
    async fn a_will_forwarded_to_another_node_keeps_its_properties_and_sender() {
        let harness = harness();
        connect(&harness, "alice").await;
        drop_connection(&harness, "alice").await;

        let forwarded = forwarded_wills(&harness.outbox);
        assert_eq!(forwarded.len(), 1, "{forwarded:?}");
        let (to, fwd) = &forwarded[0];
        assert_eq!(*to, node(2));
        assert_eq!(fwd.payload, b"gone");
        assert_eq!(
            fwd.properties(),
            Some(&crate::cluster::PublishProperties {
                payload_format_indicator: Some(true),
                message_expiry_interval: Some(120),
                content_type: Some("text/x-will".to_string()),
                response_topic: Some("replies/holder".to_string()),
                correlation_data: Some(b"corr-1".to_vec()),
            })
        );
        assert_eq!(
            fwd.user_properties,
            vec![
                ("origin".to_string(), "will-test".to_string()),
                ("x-mqtt-sender".to_string(), "alice".to_string()),
                ("x-mqtt-client-id".to_string(), HOLDER.to_string()),
            ]
        );
        let decoded = ForwardedPublish::from_bytes(&fwd.to_bytes()).unwrap();
        assert_eq!(decoded.properties(), fwd.properties());
        assert_eq!(decoded.user_properties, fwd.user_properties);
    }

    fn clean_connect(user: &str, payload: &'static [u8]) -> ClientConnectEvent {
        ClientConnectEvent {
            client_id: HOLDER.into(),
            user_id: Some(user.into()),
            clean_start: true,
            session_expiry_interval: 0,
            will_topic: Some(WILL_TOPIC.into()),
            will_payload: Some(payload.into()),
            will_qos: Some(QoS::AtLeastOnce),
            will_retain: Some(false),
        }
    }

    fn unexpected_drop(user: &str) -> ClientDisconnectEvent {
        ClientDisconnectEvent {
            client_id: HOLDER.into(),
            user_id: Some(user.into()),
            reason: mqtt5::types::ReasonCode::UnspecifiedError,
            unexpected: true,
        }
    }

    async fn queues_on_the_lock<F: Future + ?Sized>(future: &mut Pin<Box<F>>) -> bool {
        std::future::poll_fn(|context| Poll::Ready(future.as_mut().poll(context).is_pending()))
            .await
    }

    async fn held_session(harness: &Harness) -> Option<(bool, Vec<u8>)> {
        let ctrl = harness.handler.controller.read().await;
        let session = ctrl.stores().sessions.get(HOLDER)?;
        Some((session.is_connected(), session.will_payload.clone()))
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_client_that_reconnects_while_its_will_is_sent_keeps_its_new_session() {
        let harness = harness();
        let handler = &harness.handler;
        handler
            .on_client_connect(clean_connect("alice", b"first"))
            .await;
        let connection = handler.connections.current(HOLDER);

        let mut ctrl = handler.controller.write().await;
        ctrl.stores().sessions.mark_disconnected(HOLDER, 1).unwrap();
        ctrl.stores().client_locations.disconnect_here(HOLDER);
        ctrl.forget_local_connect(HOLDER);
        let mut reconnect = handler.on_client_connect(clean_connect("alice", b"second"));
        let queued = queues_on_the_lock(&mut reconnect).await;
        tokio::join!(
            handler.publish_will(ctrl, HOLDER, connection.as_ref(), &[]),
            reconnect
        );

        assert_eq!(
            (
                queued,
                forwarded_wills(&harness.outbox).len(),
                held_session(&harness).await,
            ),
            (true, 1, Some((true, b"second".to_vec())))
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_client_that_reconnects_and_drops_while_its_will_is_sent_keeps_its_stored_session() {
        let harness = harness();
        let handler = &harness.handler;
        handler
            .on_client_connect(clean_connect("alice", b"first"))
            .await;
        let connection = handler.connections.current(HOLDER);

        let mut ctrl = handler.controller.write().await;
        ctrl.stores().sessions.mark_disconnected(HOLDER, 1).unwrap();
        ctrl.stores().client_locations.disconnect_here(HOLDER);
        ctrl.forget_local_connect(HOLDER);
        let mut persistent = handler.on_client_connect(ClientConnectEvent {
            session_expiry_interval: 300,
            ..clean_connect("alice", b"second")
        });
        let reconnect_queued = queues_on_the_lock(&mut persistent).await;
        let mut second_drop: Pin<Box<dyn Future<Output = ()> + '_>> = Box::pin(async {
            let mut ctrl = handler.controller.write().await;
            ctrl.stores().sessions.mark_disconnected(HOLDER, 2).unwrap();
            ctrl.stores().client_locations.disconnect_here(HOLDER);
            ctrl.forget_local_connect(HOLDER);
        });
        let drop_queued = queues_on_the_lock(&mut second_drop).await;
        tokio::join!(
            handler.publish_will(ctrl, HOLDER, connection.as_ref(), &[]),
            persistent,
            second_drop
        );

        assert_eq!(
            (reconnect_queued, drop_queued, held_session(&harness).await,),
            (true, true, Some((false, b"second".to_vec())))
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_late_disconnect_leaves_the_will_of_the_next_connection_alone() {
        let mut harness = harness();
        let authorizer = Arc::new(OnceLock::new());
        assert!(
            authorizer
                .set(only_alice_may_publish_the_will().await)
                .is_ok()
        );
        harness.handler = harness.handler.with_publish_authorizer(authorizer);
        let handler = &harness.handler;
        handler
            .on_client_connect(clean_connect("alice", b"first"))
            .await;

        let guard = handler.controller.write().await;
        let mut late = handler.on_client_disconnect(unexpected_drop("alice"));
        let late_queued = queues_on_the_lock(&mut late).await;
        let mut next = handler.on_client_connect(clean_connect("bob", b"second"));
        let next_queued = queues_on_the_lock(&mut next).await;
        drop(guard);
        tokio::join!(next, late);

        assert_eq!(
            (
                late_queued,
                next_queued,
                forwarded_wills(&harness.outbox)
                    .into_iter()
                    .filter(|(_, will)| will.payload == b"second")
                    .count(),
                held_session(&harness).await,
            ),
            (true, true, 0, Some((true, b"second".to_vec())))
        );
    }

    #[tokio::test]
    async fn a_will_is_checked_and_sent_for_the_user_of_the_connection_that_set_it() {
        let mut senders = Vec::new();
        for (first, second) in [("alice", "bob"), ("bob", "alice")] {
            let mut harness = harness();
            let authorizer = Arc::new(OnceLock::new());
            assert!(
                authorizer
                    .set(only_alice_may_publish_the_will().await)
                    .is_ok()
            );
            harness.handler = harness.handler.with_publish_authorizer(authorizer);
            connect(&harness, first).await;
            connect(&harness, second).await;
            drop_connection(&harness, second).await;
            drop_connection(&harness, first).await;
            senders.push(
                forwarded_wills(&harness.outbox)
                    .into_iter()
                    .flat_map(|(_, will)| will.user_properties)
                    .filter(|(key, _)| key == "x-mqtt-sender")
                    .map(|(_, sender)| sender)
                    .collect::<Vec<_>>(),
            );
        }
        assert_eq!(senders, vec![Vec::new(), vec!["alice".to_string()]]);
    }

    #[tokio::test]
    async fn a_connection_sends_its_own_will_whatever_another_node_wrote_to_the_session() {
        let mut sent = Vec::new();
        for replaced_will in [None, Some(b"other".as_slice())] {
            let harness = harness();
            connect(&harness, "alice").await;
            harness
                .handler
                .controller
                .write()
                .await
                .stores()
                .sessions
                .update(HOLDER, |session| {
                    session.set_connected(false, node(2), 1);
                    if let Some(payload) = replaced_will {
                        session.set_will(1, false, WILL_TOPIC, payload);
                    }
                })
                .unwrap();
            drop_connection(&harness, "alice").await;
            sent.push(
                forwarded_wills(&harness.outbox)
                    .into_iter()
                    .map(|(_, will)| will.payload)
                    .collect::<Vec<_>>(),
            );
        }
        assert_eq!(sent, vec![vec![b"gone".to_vec()], vec![b"gone".to_vec()]]);
    }

    #[tokio::test]
    async fn each_new_will_of_a_resumed_session_is_forwarded() {
        let harness = harness();
        for payload in [b"first".as_slice(), b"second"] {
            harness
                .handler
                .on_client_connect(ClientConnectEvent {
                    clean_start: false,
                    session_expiry_interval: 300,
                    ..clean_connect("alice", payload)
                })
                .await;
            drop_connection(&harness, "alice").await;
        }
        assert_eq!(
            forwarded_wills(&harness.outbox)
                .into_iter()
                .map(|(_, will)| will.payload)
                .collect::<Vec<_>>(),
            vec![b"first".to_vec(), b"second".to_vec()]
        );
    }

    #[tokio::test]
    async fn a_session_that_ends_is_removed_and_only_an_unexpected_end_sends_its_will() {
        let mut outcomes = Vec::new();
        for unexpected in [false, true] {
            let harness = harness();
            harness
                .handler
                .on_client_connect(clean_connect("alice", b"gone"))
                .await;
            harness
                .handler
                .on_client_disconnect(ClientDisconnectEvent {
                    unexpected,
                    ..unexpected_drop("alice")
                })
                .await;
            outcomes.push((
                forwarded_wills(&harness.outbox).len(),
                held_session(&harness).await,
                harness.handler.connections.current(HOLDER).is_none(),
            ));
        }
        assert_eq!(outcomes, vec![(0, None, true), (1, None, true)]);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_client_that_connects_to_another_node_while_its_will_is_sent_keeps_its_session() {
        let harness = harness();
        let handler = &harness.handler;
        handler
            .on_client_connect(clean_connect("alice", b"first"))
            .await;
        let connection = handler.connections.current(HOLDER);

        let ctrl = handler.controller.write().await;
        ctrl.stores().sessions.mark_disconnected(HOLDER, 1).unwrap();
        let mut moved: Pin<Box<dyn Future<Output = ()> + '_>> = Box::pin(async {
            let ctrl = handler.controller.write().await;
            ctrl.stores()
                .sessions
                .update(HOLDER, |session| {
                    session.set_connected(true, node(2), 2);
                    session.set_will(1, false, WILL_TOPIC, b"second");
                })
                .unwrap();
        });
        let queued = queues_on_the_lock(&mut moved).await;
        tokio::join!(
            handler.publish_will(ctrl, HOLDER, connection.as_ref(), &[]),
            moved
        );

        assert_eq!(
            (queued, held_session(&harness).await),
            (true, Some((true, b"second".to_vec())))
        );
    }

    async fn subscriptions_after_reconnecting(session_held_by: NodeId) -> usize {
        let harness = harness();
        let handler = &harness.handler;
        handler
            .on_client_connect(clean_connect("alice", b"first"))
            .await;
        handler
            .on_client_subscribe(ClientSubscribeEvent {
                client_id: HOLDER.into(),
                subscriptions: vec![SubscriptionInfo {
                    topic_filter: "news/a".into(),
                    qos: QoS::AtLeastOnce,
                    result: SubAckReasonCode::GrantedQoS1,
                }],
            })
            .await;
        handler
            .controller
            .write()
            .await
            .stores()
            .sessions
            .update(HOLDER, |session| {
                session.set_connected(false, session_held_by, 1);
            })
            .unwrap();
        handler
            .on_client_connect(ClientConnectEvent {
                clean_start: false,
                session_expiry_interval: 300,
                ..clean_connect("alice", b"second")
            })
            .await;
        let ctrl = handler.controller.read().await;
        ctrl.stores().topics.get_subscribers("news/a").len()
    }

    #[tokio::test]
    async fn only_a_session_that_ended_on_this_node_loses_its_subscriptions_on_reconnect() {
        assert_eq!(
            (
                subscriptions_after_reconnecting(node(1)).await,
                subscriptions_after_reconnecting(node(2)).await,
            ),
            (0, 1)
        );
    }

    async fn only_alice_may_publish_the_will() -> Arc<dyn AuthProvider> {
        let acl = AclManager::new();
        acl.add_rule(AclRule::new(
            "alice".to_string(),
            WILL_TOPIC.to_string(),
            Permission::Write,
        ))
        .await;
        Arc::new(ComprehensiveAuthProvider::with_providers(
            PasswordAuthProvider::new(),
            acl,
        ))
    }

    #[tokio::test]
    async fn a_will_is_forwarded_only_when_its_client_may_publish_to_the_topic() {
        let mut outcomes = Vec::new();
        for user in ["alice", "bob"] {
            let mut harness = harness();
            let authorizer = Arc::new(OnceLock::new());
            assert!(
                authorizer
                    .set(only_alice_may_publish_the_will().await)
                    .is_ok()
            );
            harness.handler = harness.handler.with_publish_authorizer(authorizer);
            connect(&harness, user).await;
            drop_connection(&harness, user).await;
            outcomes.push((user, forwarded_wills(&harness.outbox).len()));
        }
        assert_eq!(outcomes, vec![("alice", 1), ("bob", 0)]);
    }
}

#[cfg(test)]
mod takeover_race {
    use super::super::ClusterEventHandler;
    use crate::cluster::db_handler::tests::{MockTransport, create_test_controller};
    use crate::cluster::share_routing::BrokerView;
    use crate::cluster::transport::ClusterMessage;
    use crate::cluster::{ForwardedPublish, NodeId, PartitionId};
    use mqtt5::broker::events::{BrokerEventHandler, ClientConnectEvent, ClientDisconnectEvent};
    use mqtt5::broker::router::MessageRouter;
    use mqtt5::broker::storage::{ClientSession, DynamicStorage, MemoryBackend, StorageBackend};
    use mqtt5::{QoS, WillMessage, WillProperties};
    use std::future::Future;
    use std::sync::{Arc, Mutex, OnceLock};
    use std::task::Poll;

    const HOLDER: &str = "holder";
    const WILL_TOPIC: &str = "allowed/will-b";
    type Outbox = Arc<Mutex<Vec<(NodeId, ClusterMessage)>>>;

    fn node(id: u16) -> NodeId {
        NodeId::validated(id).unwrap()
    }

    fn will(tag: &str) -> WillMessage {
        WillMessage {
            topic: WILL_TOPIC.to_string(),
            payload: format!("payload-{tag}").into_bytes(),
            qos: QoS::AtLeastOnce,
            retain: false,
            properties: WillProperties {
                content_type: Some(format!("ct-{tag}")),
                ..WillProperties::default()
            },
        }
    }

    fn connect_event(tag: &str) -> ClientConnectEvent {
        ClientConnectEvent {
            client_id: HOLDER.into(),
            user_id: Some("alice".into()),
            clean_start: true,
            session_expiry_interval: 0,
            will_topic: Some(WILL_TOPIC.into()),
            will_payload: Some(format!("payload-{tag}").into_bytes().into()),
            will_qos: Some(QoS::AtLeastOnce),
            will_retain: Some(false),
        }
    }

    fn drop_event() -> ClientDisconnectEvent {
        ClientDisconnectEvent {
            client_id: HOLDER.into(),
            user_id: Some("alice".into()),
            reason: mqtt5::types::ReasonCode::UnspecifiedError,
            unexpected: true,
        }
    }

    fn forwarded(outbox: &Outbox) -> Vec<ForwardedPublish> {
        outbox
            .lock()
            .unwrap()
            .iter()
            .filter_map(|(_, m)| match m {
                ClusterMessage::ForwardedPublish(f) if f.topic == WILL_TOPIC => Some(f.clone()),
                _ => None,
            })
            .collect()
    }

    fn setup() -> (
        ClusterEventHandler<MockTransport>,
        Outbox,
        Arc<DynamicStorage>,
    ) {
        let transport = MockTransport::new(node(1));
        let outbox = Arc::clone(&transport.outbox);
        let ctrl = create_test_controller(node(1), transport);
        ctrl.stores()
            .topics
            .subscribe(WILL_TOPIC, "watcher", PartitionId::ZERO, 1)
            .unwrap();
        ctrl.stores()
            .client_locations
            .claim("watcher", node(2), None);
        let storage = Arc::new(DynamicStorage::Memory(MemoryBackend::new()));
        let view = Arc::new(OnceLock::new());
        assert!(
            view.set(BrokerView::new(
                Arc::new(MessageRouter::new()),
                Some(Arc::clone(&storage))
            ))
            .is_ok()
        );
        let handler = ClusterEventHandler::new(node(1), Arc::new(tokio::sync::RwLock::new(ctrl)))
            .with_broker_view(view)
            .with_presence(true);
        (handler, outbox, storage)
    }

    async fn store(storage: &DynamicStorage, tag: &str) {
        let mut session = ClientSession::new_with_will(HOLDER, true, Some(0), Some(will(tag)));
        session.mark_connected(1);
        storage.store_session(session).await.unwrap();
    }

    async fn poll_once<F: Future + ?Sized>(fut: &mut std::pin::Pin<Box<F>>) -> bool {
        std::future::poll_fn(|cx| Poll::Ready(fut.as_mut().poll(cx).is_ready())).await
    }

    fn cached(handler: &ClusterEventHandler<MockTransport>) -> Option<String> {
        handler
            .connections
            .current(HOLDER)?
            .will
            .as_ref()?
            .properties
            .content_type
            .clone()
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_reconnect_during_the_last_disconnect_keeps_each_will_its_own_properties() {
        let (handler, outbox, storage) = setup();
        store(&storage, "w1").await;
        handler.on_client_connect(connect_event("w1")).await;

        let guard = handler.controller.write().await;
        let mut old = handler.on_client_disconnect(drop_event());
        let old_done = poll_once(&mut old).await;
        store(&storage, "w2").await;
        let mut new = handler.on_client_connect(connect_event("w2"));
        let new_done = poll_once(&mut new).await;
        drop(guard);
        tokio::join!(old, new);

        let old_will_type = forwarded(&outbox)
            .first()
            .and_then(|f| f.properties().and_then(|p| p.content_type.clone()));
        assert_eq!(
            (old_done, new_done, old_will_type, cached(&handler)),
            (
                false,
                false,
                Some("ct-w1".to_string()),
                Some("ct-w2".to_string())
            )
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_late_disconnect_sends_its_own_will_and_not_that_of_the_connection_that_replaced_it()
    {
        let (handler, outbox, storage) = setup();
        store(&storage, "w1").await;
        handler.on_client_connect(connect_event("w1")).await;

        let guard = handler.controller.write().await;
        let mut old = handler.on_client_disconnect(drop_event());
        let old_done = poll_once(&mut old).await;
        store(&storage, "w2").await;
        let mut new = handler.on_client_connect(connect_event("w2"));
        let new_done = poll_once(&mut new).await;
        drop(guard);
        let mut done = (false, false);
        for _ in 0..64 {
            if !done.0 {
                done.0 = poll_once(&mut new).await;
            }
            if !done.1 {
                done.1 = poll_once(&mut old).await;
            }
            tokio::task::yield_now().await;
        }

        assert_eq!(
            (
                old_done,
                new_done,
                done,
                forwarded(&outbox)
                    .into_iter()
                    .map(|will| will.payload)
                    .collect::<Vec<_>>()
            ),
            (false, false, (true, true), vec![b"payload-w1".to_vec()])
        );
    }

    #[test]
    fn a_will_takes_the_stored_properties_only_of_its_own_topic_and_payload() {
        let session = ClientSession::new_with_will(HOLDER, true, Some(0), Some(will("w1")));
        let content_type = |event: &ClientConnectEvent| {
            super::ConnectedWill::of(event, Some(&session))
                .and_then(|will| will.properties.content_type)
        };
        let other_topic = ClientConnectEvent {
            will_topic: Some("other/topic".into()),
            ..connect_event("w1")
        };
        assert_eq!(
            (
                content_type(&connect_event("w1")),
                content_type(&other_topic),
                content_type(&connect_event("w2")),
            ),
            (Some("ct-w1".to_string()), None, None)
        );
    }
}
