// Copyright 2025-2026 LabOverWire. All rights reserved.
// SPDX-License-Identifier: AGPL-3.0-only

use super::super::Epoch;
use super::super::client_location::{ClientLocationEntry, client_location_key};
use super::super::db_handler::is_record_delete_topic;
use super::super::entity;
use super::super::protocol::{Operation, ReplicationWrite};
use super::super::session::session_partition;
use super::super::transport::ClusterTransport;
use super::will::ConnectedWill;
use super::{
    ClusterEventHandler, LocalConnection, RETAINED_SET_PROCESSED, RETAINED_SET_SKIPPED,
    RETAINED_SET_TOTAL, SubAckReasonCodeExt, broadcast_or_warn, clear_client_subscriptions,
    collect_pending_retained, current_time_ms, deliver_retained_messages,
    handle_clean_session_cleanup, qos_to_u8, remove_session, unsubscribe_topic,
};
use bebytes::BeBytes;
use mqdb_agent::topic_protection::is_reserved_client_id;
use mqtt5::QoS;
use mqtt5::broker::events::{
    BrokerEventHandler, ClientConnectEvent, ClientDisconnectEvent, ClientPublishEvent,
    ClientSubscribeEvent, ClientUnsubscribeEvent, MessageDeliveredEvent, PublishAction,
    RetainedSetEvent,
};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::Ordering as AtomicOrdering;
use tracing::{debug, trace, warn};

impl<T: ClusterTransport + 'static> BrokerEventHandler for ClusterEventHandler<T> {
    fn on_client_connect<'a>(
        &'a self,
        event: ClientConnectEvent,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        Box::pin(async move {
            if is_reserved_client_id(&event.client_id) {
                trace!("skipping internal client connect");
                return;
            }

            self.live_connections.register(&event.client_id);
            let stored = self.stored_session(&event.client_id).await;
            let connection = Arc::new(LocalConnection {
                user_id: event.user_id.clone(),
                will: ConnectedWill::of(&event, stored.as_ref()),
            });
            self.update_local_shares(|shares| {
                shares.connected(&event.client_id, event.clean_start);
            });
            if !event.clean_start {
                self.reconcile_local_shares(&event.client_id, true).await;
            }
            if self.presence {
                self.emit_presence(&mqdb_agent::presence::PresenceEvent::connect(
                    &event.client_id,
                    event.user_id.as_deref(),
                ))
                .await;
            }

            debug!(
                client_id = %event.client_id,
                clean_start = event.clean_start,
                session_expiry_interval = event.session_expiry_interval,
                has_will_topic = event.will_topic.is_some(),
                "client connected"
            );

            let mut ctrl = self.controller.write().await;
            let client_id = event.client_id.as_ref();
            self.connections.opened(client_id, Arc::clone(&connection));

            if ctrl
                .stores()
                .sessions
                .get(client_id)
                .is_some_and(|session| {
                    event.clean_start
                        || (session.is_clean_session()
                            && session.connected_node == self.node_id.get())
                })
            {
                debug!(
                    client_id,
                    clean_start = event.clean_start,
                    "clearing old session state"
                );
                clear_client_subscriptions(&mut ctrl, client_id).await;
                remove_session(&ctrl, client_id);
            }

            if ctrl.stores().sessions.get(client_id).is_none()
                && let Err(error) = ctrl.stores_mut().create_session_replicated(client_id)
            {
                warn!(client_id, error = %error, "failed to create session");
                return;
            }

            let connected_at = current_time_ms();
            let result = ctrl
                .stores_mut()
                .update_session_replicated(client_id, |session| {
                    session.set_connected(true, self.node_id, connected_at);
                    session.set_clean_session(event.session_expiry_interval == 0);
                    match &connection.will {
                        Some(will) => {
                            session.set_will(will.qos, will.retain, &will.topic, &will.payload)
                        }
                        None => session.clear_will(),
                    }
                });
            match result {
                Ok((_, write)) => ctrl.write_or_forward(write).await,
                Err(error) => warn!(client_id, error = ?error, "failed to update session"),
            }

            let order = ctrl.stores().client_locations.connect_here(client_id);
            ctrl.note_local_connect(client_id);
            let location_entry = ClientLocationEntry::create(client_id, self.node_id);
            let location_write = ReplicationWrite::new(
                session_partition(client_id),
                Operation::Insert,
                Epoch::new(0),
                0,
                entity::CLIENT_LOCATIONS.to_string(),
                client_location_key(client_id),
                location_entry.encode_ordered(order),
            );
            ctrl.write_or_forward(location_write).await;
            if !event.clean_start {
                ctrl.announce_resumed_client(client_id).await;
            }
        })
    }

    fn on_client_disconnect<'a>(
        &'a self,
        event: ClientDisconnectEvent,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        let node_id = self.node_id;
        Box::pin(async move {
            if is_reserved_client_id(&event.client_id) {
                trace!("skipping internal client disconnect");
                return;
            }

            let connection = self.connections.current(&event.client_id);
            let last_connection = self.live_connections.is_last(&event.client_id);
            if self.presence
                && last_connection
                && !self.client_is_live_elsewhere(&event.client_id).await
            {
                self.emit_presence(&mqdb_agent::presence::PresenceEvent::disconnect(
                    &event.client_id,
                    event.user_id.as_deref(),
                    event.unexpected,
                ))
                .await;
            }

            debug!(
                client_id = %event.client_id,
                reason = ?event.reason,
                unexpected = event.unexpected,
                "client disconnected"
            );

            if !last_connection {
                debug!(client_id = %event.client_id, "connection was taken over, keeping session");
                return;
            }

            self.reconcile_local_shares(&event.client_id, false).await;

            let will = connection
                .as_ref()
                .and_then(|connection| connection.will.as_ref())
                .filter(|_| event.unexpected);
            let will_shares = match will {
                Some(will) => self.held_local_shares(&will.topic).await,
                None => Vec::new(),
            };

            let mut ctrl = self.controller.write().await;
            let client_id = event.client_id.as_ref();
            if !self.connections.is_current(client_id, connection.as_ref()) {
                debug!(client_id, "client already reconnected, keeping its session");
                if event.unexpected {
                    self.forward_will(ctrl, client_id, connection.as_ref(), &will_shares)
                        .await;
                }
                return;
            }
            let timestamp = current_time_ms();

            let result = ctrl
                .stores_mut()
                .update_session_replicated(client_id, |session| {
                    session.set_connected(false, node_id, timestamp);
                });
            if let Ok((_, write)) = result {
                ctrl.write_or_forward(write).await;
            }

            let order = ctrl.stores().client_locations.stamp_of(client_id, node_id);
            ctrl.stores().client_locations.disconnect_here(client_id);
            ctrl.forget_local_connect(client_id);
            let location_entry = ClientLocationEntry::create(client_id, node_id);
            let location_delete = ReplicationWrite::new(
                session_partition(client_id),
                Operation::Delete,
                Epoch::new(0),
                0,
                entity::CLIENT_LOCATIONS.to_string(),
                client_location_key(client_id),
                order.map_or_else(
                    || location_entry.to_be_bytes(),
                    |order| location_entry.encode_ordered(order),
                ),
            );
            ctrl.write_or_forward(location_delete).await;

            if !event.unexpected {
                handle_clean_session_cleanup(&mut ctrl, client_id).await;
                self.connections.close(client_id);
                return;
            }

            self.publish_will(ctrl, client_id, connection.as_ref(), &will_shares)
                .await;
        })
    }

    fn on_client_subscribe<'a>(
        &'a self,
        event: ClientSubscribeEvent,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        Box::pin(async move {
            if is_reserved_client_id(&event.client_id) {
                trace!("skipping internal client subscription");
                return;
            }
            self.update_local_shares(|shares| {
                for sub in event
                    .subscriptions
                    .iter()
                    .filter(|sub| sub.result.is_success())
                {
                    shares.subscribed(&event.client_id, &sub.topic_filter);
                }
            });

            debug!(
                client_id = %event.client_id,
                subscriptions = event.subscriptions.len(),
                "client subscribed"
            );

            let mut pending_queries: Vec<(
                String,
                tokio::sync::oneshot::Receiver<Vec<super::super::retained_store::RetainedMessage>>,
            )> = Vec::new();

            {
                let mut ctrl = self.controller.write().await;
                let client_id = event.client_id.as_ref();

                for sub in &event.subscriptions {
                    let topic = sub.topic_filter.as_ref();
                    if topic.starts_with("_mqdb/")
                        || topic.starts_with("$SYS/")
                        || topic.starts_with(mqdb_core::protocol::INTERNAL_REPLY_PREFIX)
                    {
                        trace!(topic, "skipping internal topic subscription");
                        continue;
                    }
                    if !sub.result.is_success() {
                        continue;
                    }

                    let qos = qos_to_u8(sub.qos);
                    let is_wildcard = topic.contains('+') || topic.contains('#');
                    let is_response_topic = crate::cluster::is_response_topic(topic);

                    if !is_response_topic {
                        if is_wildcard {
                            let receivers = ctrl.start_async_retained_wildcard_query(topic).await;
                            if !receivers.is_empty() {
                                debug!(
                                    topic,
                                    count = receivers.len(),
                                    "started remote retained wildcard queries"
                                );
                                for rx in receivers {
                                    pending_queries.push((topic.to_string(), rx));
                                }
                            }
                        } else {
                            trace!(topic, "broker handles local retained delivery natively");
                            if let Some(rx) = ctrl.start_async_retained_query(topic).await {
                                debug!(topic, "started remote retained query");
                                pending_queries.push((topic.to_string(), rx));
                            }
                        }
                    }

                    match ctrl
                        .stores_mut()
                        .add_subscription_replicated(client_id, topic, qos)
                    {
                        Ok(write) => ctrl.write_or_forward(write).await,
                        Err(error) => {
                            warn!(client_id, topic, error = %error, "subscription not recorded");
                            continue;
                        }
                    }

                    if is_wildcard {
                        Self::handle_wildcard_subscribe(&mut ctrl, topic, client_id, qos).await;
                    } else {
                        Self::handle_topic_subscribe(&mut ctrl, topic, client_id, qos).await;
                    }
                }
            }

            let retained_to_deliver = collect_pending_retained(pending_queries).await;

            if !retained_to_deliver.is_empty() {
                let ctrl = self.controller.read().await;
                let remote_only: Vec<_> = retained_to_deliver
                    .into_iter()
                    .filter(|msg| ctrl.query_local_retained_exact(msg.topic_str()).is_none())
                    .collect();
                let transport = ctrl.transport().clone();
                drop(ctrl);

                if !remote_only.is_empty() {
                    deliver_retained_messages(&transport, remote_only).await;
                }
            }
        })
    }

    fn on_client_unsubscribe<'a>(
        &'a self,
        event: ClientUnsubscribeEvent,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        Box::pin(async move {
            if is_reserved_client_id(&event.client_id) {
                trace!("skipping internal client unsubscribe");
                return;
            }
            self.update_local_shares(|shares| {
                for topic_filter in &event.topic_filters {
                    shares.unsubscribed(&event.client_id, topic_filter);
                }
            });

            debug!(
                client_id = %event.client_id,
                topics = event.topic_filters.len(),
                "client unsubscribed"
            );

            let mut ctrl = self.controller.write().await;
            let client_id = event.client_id.as_ref();

            for topic_filter in &event.topic_filters {
                let topic = topic_filter.as_ref();
                if topic.starts_with("_mqdb/")
                    || topic.starts_with("$SYS/")
                    || topic.starts_with(mqdb_core::protocol::INTERNAL_REPLY_PREFIX)
                {
                    trace!(topic, "skipping internal topic unsubscribe");
                    continue;
                }

                let result = ctrl
                    .stores_mut()
                    .remove_subscription_replicated(client_id, topic);

                if let Ok((_, write)) = result {
                    ctrl.write_or_forward(write).await;
                }

                let is_wildcard = topic.contains('+') || topic.contains('#');
                if is_wildcard {
                    let result = ctrl
                        .stores_mut()
                        .unsubscribe_wildcard_replicated(topic, client_id);
                    if result.is_ok() {
                        let broadcast = super::WildcardBroadcast::unsubscribe(topic, client_id);
                        let msg =
                            super::super::transport::ClusterMessage::WildcardBroadcast(broadcast);
                        broadcast_or_warn(ctrl.transport(), msg).await;
                        debug!(
                            topic,
                            client_id, "broadcast wildcard unsubscription to cluster"
                        );
                    }
                } else {
                    unsubscribe_topic(&ctrl, topic, client_id);
                    let is_response_topic = crate::cluster::is_response_topic(topic);
                    if is_response_topic {
                        trace!(
                            topic,
                            client_id, "skipping broadcast for response topic unsubscribe"
                        );
                    } else {
                        let broadcast =
                            super::TopicSubscriptionBroadcast::unsubscribe(topic, client_id);
                        Self::broadcast_topic_subscription(&ctrl, broadcast).await;
                        debug!(
                            topic,
                            client_id, "broadcast topic unsubscription to cluster"
                        );
                    }
                }
            }
        })
    }

    fn on_client_publish<'a>(
        &'a self,
        event: ClientPublishEvent,
    ) -> Pin<Box<dyn Future<Output = PublishAction> + Send + 'a>> {
        let node_id = self.node_id;
        Box::pin(async move {
            debug!(
                client_id = %event.client_id,
                topic = %event.topic,
                qos = ?event.qos,
                retain = event.retain,
                "client published"
            );

            if event.client_id.starts_with("mqdb-forward-") {
                trace!("skipping forwarded publish from internal client");
                return PublishAction::Continue;
            }

            if event.topic.starts_with("_mqdb/") {
                trace!("skipping internal cluster topic");
                return PublishAction::Continue;
            }

            if event.topic.starts_with("$DB/") {
                let rest = &event.topic.as_ref()[4..];
                let first_segment = rest.split('/').next().unwrap_or("");
                if matches!(
                    first_segment,
                    "_health" | "_admin" | "_sub" | "_resp" | "_reply" | "_presence"
                ) && !is_record_delete_topic(&event.topic)
                {
                    return PublishAction::Continue;
                }
                if event.client_id.starts_with("mqdb-admin-")
                    || event.client_id.starts_with("mqdb-node-")
                {
                    trace!("skipping a reply published by the node's own client");
                    return PublishAction::Handled;
                }
                if let Some(uid) = event.user_id.as_deref() {
                    self.vault_key_store.read_fence(uid).await;
                }
                self.handle_db_publish(node_id, &event).await;
                return PublishAction::Handled;
            }

            self.route_and_forward_publish(node_id, &event).await;

            if event.qos == QoS::ExactlyOnce
                && let Some(packet_id) = event.packet_id
            {
                let mut ctrl = self.controller.write().await;
                let client_id = event.client_id.as_ref();
                let topic = event.topic.as_ref();
                let payload = event.payload.to_vec();
                let timestamp = current_time_ms();

                let result = ctrl.stores_mut().start_qos2_inbound_replicated(
                    client_id, packet_id, topic, &payload, timestamp,
                );

                if let Ok((_, write)) = result {
                    ctrl.write_or_forward(write).await;
                }
            }

            PublishAction::Continue
        })
    }

    fn on_retained_set<'a>(
        &'a self,
        event: RetainedSetEvent,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        let node_id = self.node_id;
        Box::pin(async move {
            let total = RETAINED_SET_TOTAL.fetch_add(1, AtomicOrdering::Relaxed);
            if total.is_multiple_of(10000) {
                let skipped = RETAINED_SET_SKIPPED.load(AtomicOrdering::Relaxed);
                let processed = RETAINED_SET_PROCESSED.load(AtomicOrdering::Relaxed);
                tracing::debug!(
                    node = node_id.get(),
                    total,
                    skipped,
                    processed,
                    topic = %event.topic,
                    "RETAINED_SET_COUNTER milestone"
                );
            }

            if self
                .retained_echoes
                .consume(event.topic.as_ref(), &event.payload)
            {
                RETAINED_SET_SKIPPED.fetch_add(1, AtomicOrdering::Relaxed);
                trace!(topic = %event.topic, "skipping echo of a local retained sync");
                return;
            }

            if event.topic.starts_with("$SYS/")
                || event.topic.starts_with("_mqdb/")
                || event
                    .topic
                    .starts_with(mqdb_agent::presence::PRESENCE_TOPIC_PREFIX)
            {
                trace!("skipping internal retained message");
                return;
            }

            RETAINED_SET_PROCESSED.fetch_add(1, AtomicOrdering::Relaxed);
            debug!(
                topic = %event.topic,
                cleared = event.cleared,
                qos = ?event.qos,
                "retained message set"
            );

            let mut ctrl = self.controller.write().await;
            let topic = event.topic.as_ref();
            let payload = event.payload.to_vec();
            let timestamp = current_time_ms();
            let qos = qos_to_u8(event.qos);

            let (_, write) = ctrl
                .stores_mut()
                .set_retained_replicated(topic, qos, &payload, timestamp);

            ctrl.write_or_forward(write).await;
            ctrl.transport()
                .queue_retained_refresh(topic.to_string())
                .await;
        })
    }

    fn on_message_delivered<'a>(
        &'a self,
        event: MessageDeliveredEvent,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        Box::pin(async move {
            if is_reserved_client_id(&event.client_id) {
                trace!("skipping internal client message delivered");
                return;
            }

            debug!(
                client_id = %event.client_id,
                packet_id = event.packet_id,
                qos = ?event.qos,
                "message delivered"
            );

            let mut ctrl = self.controller.write().await;
            let client_id = event.client_id.as_ref();

            match event.qos {
                QoS::AtLeastOnce => {
                    let result = ctrl
                        .stores_mut()
                        .acknowledge_inflight_replicated(client_id, event.packet_id);

                    if let Ok((_, write)) = result {
                        ctrl.write_or_forward(write).await;
                    }
                }
                QoS::ExactlyOnce => {
                    let result = ctrl
                        .stores_mut()
                        .complete_qos2_replicated(client_id, event.packet_id);

                    if let Ok((_, write)) = result {
                        ctrl.write_or_forward(write).await;
                    }
                }
                QoS::AtMostOnce => {}
            }
        })
    }
}
