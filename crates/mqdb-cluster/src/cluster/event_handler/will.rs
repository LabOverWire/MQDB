// Copyright 2025-2026 LabOverWire. All rights reserved.
// SPDX-License-Identifier: AGPL-3.0-only

use super::super::PublishProperties;
use mqtt5::WillProperties;
use mqtt5::broker::storage::ClientSession;
use std::collections::HashMap;
use std::sync::{Mutex, PoisonError};

const SENDER_PROPERTY: &str = "x-mqtt-sender";
const CLIENT_ID_PROPERTY: &str = "x-mqtt-client-id";

#[derive(Debug, Clone)]
pub(super) struct ConnectedWill {
    topic: String,
    payload: Vec<u8>,
    properties: WillProperties,
}

impl ConnectedWill {
    pub(super) fn from_session(session: &ClientSession) -> Option<Self> {
        let will = session.will_message.as_ref()?;
        Some(Self {
            topic: will.topic.clone(),
            payload: will.payload.clone(),
            properties: will.properties.clone(),
        })
    }

    pub(super) fn is_for(&self, topic: &str, payload: &[u8]) -> bool {
        self.topic == topic && self.payload == payload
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

#[derive(Debug, Default)]
pub(super) struct LocalWills {
    connected: Mutex<HashMap<String, ConnectedWill>>,
}

impl LocalWills {
    pub(super) fn connected(&self, client_id: &str, will: Option<ConnectedWill>) {
        let mut connected = self
            .connected
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        match will {
            Some(will) => connected.insert(client_id.to_string(), will),
            None => connected.remove(client_id),
        };
    }

    pub(super) fn disconnected(&self, client_id: &str) -> Option<ConnectedWill> {
        self.connected
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(client_id)
    }
}

#[cfg(test)]
mod tests {
    use super::super::ClusterEventHandler;
    use crate::cluster::db_handler::tests::{MockTransport, create_test_controller};
    use crate::cluster::share_routing::BrokerView;
    use crate::cluster::transport::ClusterMessage;
    use crate::cluster::{ForwardedPublish, NodeId, PartitionId};
    use mqtt5::broker::events::{BrokerEventHandler, ClientConnectEvent, ClientDisconnectEvent};
    use mqtt5::broker::router::MessageRouter;
    use mqtt5::broker::storage::{ClientSession, DynamicStorage, MemoryBackend, StorageBackend};
    use mqtt5::{QoS, WillMessage, WillProperties};
    use std::sync::{Arc, Mutex, OnceLock};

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

    async fn connect(harness: &Harness) {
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
                user_id: Some("alice".into()),
                clean_start: false,
                session_expiry_interval: 300,
                will_topic: Some(WILL_TOPIC.into()),
                will_payload: Some(b"gone".to_vec().into()),
                will_qos: Some(QoS::AtLeastOnce),
                will_retain: Some(false),
            })
            .await;
    }

    async fn drop_connection(harness: &Harness) {
        harness
            .handler
            .on_client_disconnect(ClientDisconnectEvent {
                client_id: HOLDER.into(),
                user_id: Some("alice".into()),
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
        connect(&harness).await;
        drop_connection(&harness).await;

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
            .wills
            .connected
            .lock()
            .unwrap()
            .get(HOLDER)
            .and_then(|w| w.properties.content_type.clone())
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
    async fn a_will_replaced_by_a_reconnect_never_carries_the_old_wills_properties() {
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

        let carried_old_properties = forwarded(&outbox).iter().any(|f| {
            f.properties()
                .and_then(|p| p.content_type.clone())
                .as_deref()
                == Some("ct-w1")
        });
        assert_eq!(
            (
                old_done,
                new_done,
                done,
                forwarded(&outbox).len(),
                carried_old_properties
            ),
            (false, false, (true, true), 1, false)
        );
    }

    #[test]
    fn a_cached_will_belongs_only_to_its_own_topic_and_payload() {
        let mut session = ClientSession::new_with_will(HOLDER, true, Some(0), Some(will("w1")));
        session.mark_connected(1);
        let cached = super::ConnectedWill::from_session(&session).unwrap();
        assert_eq!(
            (
                cached.is_for(WILL_TOPIC, b"payload-w1"),
                cached.is_for("other/topic", b"payload-w1"),
                cached.is_for(WILL_TOPIC, b"payload-w2"),
            ),
            (true, false, false)
        );
    }
}
