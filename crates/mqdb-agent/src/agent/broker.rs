// Copyright 2025-2026 LabOverWire. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

use super::MqdbAgent;
use super::websocket::WebSocketListener;
use crate::auth_config::{
    AuthAssemblyConfig, AuthProviders, AuthRateLimit, assemble_auth_providers, rate_limited,
};
use crate::broker_defaults::{
    BROKER_MAX_CLIENTS, BROKER_MAX_PACKET_SIZE, BROKER_SYS_RETAINED_TOPICS, SESSION_EXPIRY_SECS,
};
use crate::presence::{
    PRESENCE_CHANNEL_CAPACITY, PRESENCE_TOPIC_PREFIX, PresenceEvent, PresenceEventHandler,
};
use crate::sparkplug::{CERTIFICATES_PREFIX, CertificateStore};
use crate::topic_protection::{ScopeAccess, TopicProtectionAuthProvider};
use mqtt5::broker::config::{
    AuthMethod, ChangeOnlyDeliveryConfig, FederatedJwtConfig, QuicConfig, StorageBackend,
    StorageConfig,
};
use mqtt5::broker::events::{
    BrokerEventHandler, ClientConnectEvent, ClientDisconnectEvent, ClientPublishEvent,
    PublishAction,
};
use mqtt5::broker::{BrokerConfig, MqttBroker};
use mqtt5::time::Duration;
use std::collections::HashSet;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use tracing::{info, warn};

pub(super) struct AuthProviderConfig<'a> {
    pub needs_composite: bool,
    pub auth_method: AuthMethod,
    pub service_username: Option<&'a String>,
    pub service_password: Option<&'a String>,
    pub password_file: Option<&'a std::path::Path>,
    pub acl_file: Option<&'a std::path::Path>,
    pub federated_jwt_config: Option<&'a FederatedJwtConfig>,
    pub admin_users: &'a HashSet<String>,
    pub allow_anonymous: bool,
    pub scoped_events: bool,
    pub event_scope_entity: &'a str,
    pub scope_access: ScopeAccess,
    pub sparkplug_aware: bool,
    pub rate_limit: Option<AuthRateLimit>,
}

struct AgentEventHandler {
    presence: Option<PresenceEventHandler>,
    certificates: Option<Arc<CertificateStore>>,
}

impl BrokerEventHandler for AgentEventHandler {
    fn on_client_connect<'a>(
        &'a self,
        event: ClientConnectEvent,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        Box::pin(async move {
            if let Some(presence) = &self.presence {
                presence.on_client_connect(event).await;
            }
        })
    }

    fn on_client_disconnect<'a>(
        &'a self,
        event: ClientDisconnectEvent,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        Box::pin(async move {
            if let Some(presence) = &self.presence {
                presence.on_client_disconnect(event).await;
            }
        })
    }

    fn on_client_publish<'a>(
        &'a self,
        event: ClientPublishEvent,
    ) -> Pin<Box<dyn Future<Output = PublishAction> + Send + 'a>> {
        Box::pin(async move {
            if let Some(certificates) = &self.certificates {
                certificates.observe(&event.topic, &event.payload).await;
            }
            PublishAction::Continue
        })
    }
}

impl MqdbAgent {
    async fn register_share_indexes(&self) {
        if self.ownership_config.is_empty() {
            return;
        }
        let index_sets = [
            vec!["resource_id".to_string(), "grantee".to_string()],
            vec!["grantee_key".to_string()],
            vec!["resource_id".to_string(), "grantee_key".to_string()],
        ];
        for fields in index_sets {
            if let Err(e) = self
                .db
                .ensure_index(mqdb_core::types::SHARES_ENTITY.to_string(), fields)
                .await
            {
                tracing::warn!(error = %e, "failed to register _shares indexes");
            }
        }
    }

    pub(super) async fn build_broker_config(
        &self,
    ) -> Result<
        (
            BrokerConfig,
            Option<String>,
            Option<String>,
            bool,
            HashSet<String>,
        ),
        Box<dyn std::error::Error + Send + Sync>,
    > {
        self.register_share_indexes().await;
        if self.max_retained_messages > 0
            && self.max_retained_messages <= BROKER_SYS_RETAINED_TOPICS
        {
            warn!(
                limit = self.max_retained_messages,
                sys_topics = BROKER_SYS_RETAINED_TOPICS,
                "max retained messages is not above the broker's own retained $SYS topics, client retained publishes to new topics will be refused"
            );
        }
        let mqtt_storage_dir = self.db.path().join("mqtt_storage");
        let mut config = BrokerConfig {
            bind_addresses: vec![self.bind_address],
            max_clients: BROKER_MAX_CLIENTS,
            max_packet_size: BROKER_MAX_PACKET_SIZE,
            session_expiry_interval: Duration::from_secs(SESSION_EXPIRY_SECS),
            maximum_qos: 2,
            retain_available: true,
            max_retained_messages: self.max_retained_messages,
            max_retained_message_size: self.max_retained_message_size,
            wildcard_subscription_available: true,
            subscription_identifier_available: true,
            shared_subscription_available: true,
            topic_alias_maximum: 100,
            change_only_delivery_config: ChangeOnlyDeliveryConfig {
                enabled: true,
                topic_patterns: vec![
                    "$DB/+/events/#".to_string(),
                    "$DB/+/+/events/#".to_string(),
                    "$DB/+/+/+/events/#".to_string(),
                ],
            },
            storage_config: StorageConfig::new()
                .with_backend(StorageBackend::File)
                .with_base_dir(mqtt_storage_dir),
            ..Default::default()
        };

        let (service_username, service_password, needs_composite, admin_users) =
            if self.service_username.is_some() {
                (
                    self.service_username.clone(),
                    self.service_password.clone(),
                    false,
                    self.auth_setup.admin_users.clone(),
                )
            } else {
                let result = crate::auth_config::configure_broker_auth(
                    &self.auth_setup,
                    &mut config.auth_config,
                )
                .await?;
                (
                    result.service_username,
                    result.service_password,
                    result.needs_composite,
                    result.admin_users,
                )
            };

        #[cfg(feature = "opentelemetry")]
        if let Some(ref otel_config) = self.telemetry_config {
            config = config.with_opentelemetry(otel_config.clone());
        }

        Ok((
            config,
            service_username,
            service_password,
            needs_composite,
            admin_users,
        ))
    }

    pub(super) fn apply_event_handlers(
        &self,
        config: &mut BrokerConfig,
    ) -> (
        Option<flume::Receiver<PresenceEvent>>,
        Option<Arc<CertificateStore>>,
    ) {
        let (presence, presence_rx) = if self.presence {
            let (sender, receiver) = flume::bounded(PRESENCE_CHANNEL_CAPACITY);
            info!("presence feed enabled on {PRESENCE_TOPIC_PREFIX}<client_id>");
            (Some(PresenceEventHandler::new(sender)), Some(receiver))
        } else {
            (None, None)
        };
        let certificates = self.sparkplug_aware.then(|| {
            info!("Sparkplug aware: storing birth certificates on {CERTIFICATES_PREFIX}");
            Arc::new(CertificateStore::new().with_max_payload_size(self.max_retained_message_size))
        });
        if presence.is_some() || certificates.is_some() {
            config.event_handler = Some(Arc::new(AgentEventHandler {
                presence,
                certificates: certificates.clone(),
            }));
        }
        (presence_rx, certificates)
    }

    pub(super) fn apply_transport_config(&self, config: &mut BrokerConfig) {
        if let (Some(cert_file), Some(key_file)) = (&self.quic_cert_file, &self.quic_key_file) {
            let quic_config = QuicConfig::new(cert_file.clone(), key_file.clone())
                .with_bind_address(self.bind_address);
            *config = std::mem::take(config).with_quic(quic_config);
            info!(quic_bind = %self.bind_address, "QUIC listener configured");
        }
    }

    pub(super) fn spawn_websocket_task(
        &self,
        listener: Option<WebSocketListener>,
        broker: &MqttBroker,
        agent_ready_rx: Option<tokio::sync::watch::Receiver<bool>>,
    ) -> Option<tokio::task::JoinHandle<()>> {
        let (listener, agent_ready_rx) = listener.zip(agent_ready_rx)?;
        Some(listener.spawn(broker, self.shutdown_tx.clone(), agent_ready_rx))
    }

    pub(super) async fn bind_websocket(
        &self,
        config: &BrokerConfig,
    ) -> std::io::Result<Option<WebSocketListener>> {
        match self.ws_bind_address {
            Some(addr) => WebSocketListener::bind(addr, config).await.map(Some),
            None => Ok(None),
        }
    }

    pub(super) async fn apply_auth_providers(
        mut broker: MqttBroker,
        config: AuthProviderConfig<'_>,
    ) -> Result<(MqttBroker, Option<Arc<AuthProviders>>), Box<dyn std::error::Error + Send + Sync>>
    {
        let assembled = assemble_auth_providers(
            broker.auth_provider(),
            &AuthAssemblyConfig {
                auth_method: config.auth_method,
                needs_composite: config.needs_composite,
                password_file: config.password_file,
                acl_file: config.acl_file,
                federated_jwt_config: config.federated_jwt_config,
                service_username: config.service_username,
                service_password: config.service_password,
            },
        )
        .await?;
        if let Some(provider) = assembled.provider {
            broker = broker.with_auth_provider(provider);
        }

        let current_provider = rate_limited(
            broker.auth_provider(),
            config.rate_limit,
            config.service_username,
        );
        let protected_provider =
            TopicProtectionAuthProvider::new(current_provider, config.admin_users.clone())
                .with_internal_service_username(config.service_username.cloned())
                .with_all_users_admin(config.allow_anonymous && config.admin_users.is_empty())
                .with_scoped_events(config.scoped_events)
                .with_event_scope_entity(Some(config.event_scope_entity.to_string()))
                .with_ownership(Arc::clone(&config.scope_access.ownership))
                .with_acl_configured(config.acl_file.is_some())
                .with_scope_access(config.scope_access)
                .with_sparkplug_aware(config.sparkplug_aware);
        broker = broker.with_auth_provider(Arc::new(protected_provider));
        if config.admin_users.is_empty() {
            info!("topic protection enabled (no admin users configured)");
        } else {
            info!(
                admin_users = ?config.admin_users,
                "topic protection enabled with admin users"
            );
        }

        Ok((broker, assembled.providers))
    }
}
