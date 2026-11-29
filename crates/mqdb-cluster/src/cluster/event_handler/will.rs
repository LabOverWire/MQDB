// Copyright 2025-2026 LabOverWire. All rights reserved.
// SPDX-License-Identifier: AGPL-3.0-only

use super::super::PublishProperties;
use mqtt5::WillProperties;
use mqtt5::broker::storage::ClientSession;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, PoisonError};
use std::time::Duration;
use tokio::sync::oneshot;

const SENDER_PROPERTY: &str = "x-mqtt-sender";
const CLIENT_ID_PROPERTY: &str = "x-mqtt-client-id";

#[derive(Debug, Clone)]
pub(super) struct ConnectedWill {
    properties: WillProperties,
    publish_delay: u32,
}

impl ConnectedWill {
    pub(super) fn from_session(session: &ClientSession) -> Option<Self> {
        Some(Self {
            publish_delay: session.will_publish_delay()?,
            properties: session.will_message.as_ref()?.properties.clone(),
        })
    }

    pub(super) fn publish_delay(&self) -> Option<Duration> {
        (self.publish_delay > 0).then(|| Duration::from_secs(u64::from(self.publish_delay)))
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

pub(super) struct DelayedWill {
    pub(super) generation: u64,
    pub(super) cancelled: oneshot::Receiver<()>,
}

#[derive(Debug, Default)]
pub(super) struct LocalWills {
    connected: Mutex<HashMap<String, ConnectedWill>>,
    delayed: Mutex<HashMap<String, (u64, oneshot::Sender<()>)>>,
    generations: AtomicU64,
}

impl LocalWills {
    pub(super) fn connected(&self, client_id: &str, will: Option<ConnectedWill>) {
        self.cancel_delayed(client_id);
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

    pub(super) fn delay(&self, client_id: &str) -> DelayedWill {
        let (cancel, cancelled) = oneshot::channel();
        let generation = self.generations.fetch_add(1, Ordering::Relaxed);
        let replaced = self
            .delayed
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(client_id.to_string(), (generation, cancel));
        if let Some((_, replaced)) = replaced {
            cancel_delay(replaced);
        }
        DelayedWill {
            generation,
            cancelled,
        }
    }

    pub(super) fn finish_delay(&self, client_id: &str, generation: u64) {
        let mut delayed = self.delayed.lock().unwrap_or_else(PoisonError::into_inner);
        if delayed
            .get(client_id)
            .is_some_and(|(pending, _)| *pending == generation)
        {
            delayed.remove(client_id);
        }
    }

    fn cancel_delayed(&self, client_id: &str) {
        let pending = self
            .delayed
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(client_id);
        if let Some((_, pending)) = pending {
            cancel_delay(pending);
        }
    }

    #[cfg(test)]
    fn delayed_count(&self) -> usize {
        self.delayed
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .len()
    }
}

fn cancel_delay(cancel: oneshot::Sender<()>) {
    if cancel.send(()).is_err() {
        tracing::trace!("delayed will already finished");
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
    use std::time::Duration;

    const HOLDER: &str = "holder";
    const WILL_TOPIC: &str = "allowed/will-b";

    type Outbox = Arc<Mutex<Vec<(NodeId, ClusterMessage)>>>;

    struct Harness {
        handler: Arc<ClusterEventHandler<MockTransport>>,
        outbox: Outbox,
        storage: Arc<DynamicStorage>,
        router: Arc<MessageRouter>,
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
        let router = Arc::new(MessageRouter::new());
        let view = Arc::new(OnceLock::new());
        assert!(
            view.set(BrokerView::new(
                Arc::clone(&router),
                Some(Arc::clone(&storage))
            ))
            .is_ok()
        );
        let handler = ClusterEventHandler::new(node(1), Arc::new(tokio::sync::RwLock::new(ctrl)))
            .with_broker_view(view)
            .into_shared();
        Harness {
            handler,
            outbox,
            storage,
            router,
        }
    }

    fn will(delay: Option<u32>) -> WillMessage {
        WillMessage {
            topic: WILL_TOPIC.to_string(),
            payload: b"gone".to_vec(),
            qos: QoS::AtLeastOnce,
            retain: false,
            properties: WillProperties {
                will_delay_interval: delay,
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

    async fn connect(harness: &Harness, delay: Option<u32>) {
        harness
            .storage
            .store_session(ClientSession::new_with_will(
                HOLDER,
                true,
                Some(300),
                Some(will(delay)),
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

    async fn settle() {
        for _ in 0..16 {
            tokio::task::yield_now().await;
        }
    }

    #[tokio::test]
    async fn a_will_forwarded_to_another_node_keeps_its_properties_and_sender() {
        let harness = harness();
        connect(&harness, None).await;
        drop_connection(&harness).await;

        let forwarded = forwarded_wills(&harness.outbox);
        assert_eq!(forwarded.len(), 1, "{forwarded:?}");
        let (to, fwd) = &forwarded[0];
        assert_eq!(*to, node(2));
        assert_eq!(fwd.payload, b"gone");
        assert_eq!(
            fwd.properties,
            crate::cluster::PublishProperties {
                payload_format_indicator: Some(true),
                message_expiry_interval: Some(120),
                content_type: Some("text/x-will".to_string()),
                response_topic: Some("replies/holder".to_string()),
                correlation_data: Some(b"corr-1".to_vec()),
            }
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
        assert_eq!(decoded.properties, fwd.properties);
        assert_eq!(decoded.user_properties, fwd.user_properties);
    }

    #[tokio::test(start_paused = true)]
    async fn a_delayed_will_reaches_other_nodes_only_after_the_delay() {
        let harness = harness();
        connect(&harness, Some(30)).await;
        drop_connection(&harness).await;
        settle().await;
        assert!(
            forwarded_wills(&harness.outbox).is_empty(),
            "the will must not leave the node before its delay"
        );

        tokio::time::advance(Duration::from_secs(29)).await;
        settle().await;
        assert!(forwarded_wills(&harness.outbox).is_empty());

        tokio::time::advance(Duration::from_secs(2)).await;
        settle().await;
        let forwarded = forwarded_wills(&harness.outbox);
        assert_eq!(forwarded.len(), 1, "{forwarded:?}");
        assert_eq!(forwarded[0].0, node(2));
        assert_eq!(harness.handler.wills.delayed_count(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn a_reconnect_within_the_delay_cancels_the_forwarded_will() {
        let harness = harness();
        connect(&harness, Some(30)).await;
        drop_connection(&harness).await;
        settle().await;

        tokio::time::advance(Duration::from_secs(5)).await;
        connect(&harness, Some(30)).await;
        tokio::time::advance(Duration::from_secs(60)).await;
        settle().await;

        assert!(
            forwarded_wills(&harness.outbox).is_empty(),
            "a reconnect within the delay must cancel the will on every node"
        );
        assert_eq!(harness.handler.wills.delayed_count(), 0);
    }

    async fn arm_local_will(router: &MessageRouter) -> tokio::sync::oneshot::Receiver<()> {
        let (lanes, _receivers) = mqtt5::broker::router::DeliveryLanes::channel(8);
        let registration = router
            .register_client(
                HOLDER.to_string(),
                lanes,
                router.queue_handle(HOLDER),
                tokio::sync::oneshot::channel().0,
            )
            .await;
        let armed = router
            .arm_will(HOLDER, registration.generation)
            .await
            .expect("the holder's connection arms its will");
        router
            .release_client(HOLDER, registration.generation, true)
            .await;
        armed
    }

    #[tokio::test(start_paused = true)]
    async fn a_reconnect_on_another_node_within_the_delay_cancels_the_forwarded_will() {
        let harness = harness();
        connect(&harness, Some(30)).await;
        let mut local_will = arm_local_will(&harness.router).await;
        drop_connection(&harness).await;
        settle().await;

        tokio::time::advance(Duration::from_secs(5)).await;
        harness
            .handler
            .controller
            .read()
            .await
            .stores()
            .client_locations
            .claim(HOLDER, node(3), None);
        tokio::time::advance(Duration::from_secs(60)).await;
        settle().await;

        assert!(
            forwarded_wills(&harness.outbox).is_empty(),
            "a reconnect on another node within the delay must cancel the will"
        );
        assert_eq!(harness.handler.wills.delayed_count(), 0);
        assert!(
            matches!(local_will.try_recv(), Ok(())),
            "the will this node's broker holds must be cancelled too"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_session_resumed_and_dropped_on_another_node_within_the_delay_cancels_the_will() {
        let harness = harness();
        connect(&harness, Some(30)).await;
        drop_connection(&harness).await;
        settle().await;

        tokio::time::advance(Duration::from_secs(5)).await;
        settle().await;
        harness
            .handler
            .controller
            .read()
            .await
            .stores()
            .client_locations
            .claim(HOLDER, node(3), None);
        tokio::time::advance(Duration::from_secs(5)).await;
        settle().await;
        harness
            .handler
            .controller
            .read()
            .await
            .stores()
            .client_locations
            .release(HOLDER, node(3));
        tokio::time::advance(Duration::from_secs(60)).await;
        settle().await;

        assert!(
            forwarded_wills(&harness.outbox).is_empty(),
            "a connection made elsewhere within the delay replaces the will, even after it drops"
        );
        assert_eq!(harness.handler.wills.delayed_count(), 0);
    }
}
