// Copyright 2025-2026 LabOverWire. All rights reserved.
// SPDX-License-Identifier: AGPL-3.0-only

use std::net::SocketAddr;
#[cfg(feature = "http-api")]
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;

use mqdb_agent::{Database, MqdbAgent};

use crate::cli_types::{AuthArgs, ConnectionArgs, DurabilityArg, JwtAlgorithmArg, OAuthArgs};
use crate::commands::env_secret::{
    resolve_federated_jwt_content, resolve_passphrase, resolve_path_or_data,
};
use crate::common::connect_client;

pub(crate) struct AgentStartArgs {
    pub(crate) bind: SocketAddr,
    pub(crate) db_path: PathBuf,
    pub(crate) memory_backend: bool,
    pub(crate) auth: AuthArgs,
    pub(crate) durability: DurabilityArg,
    pub(crate) durability_ms: u64,
    pub(crate) quic_cert: Option<PathBuf>,
    pub(crate) quic_key: Option<PathBuf>,
    pub(crate) quic_cert_data: Option<String>,
    pub(crate) quic_key_data: Option<String>,
    pub(crate) ws_bind: Option<SocketAddr>,
    pub(crate) oauth: OAuthArgs,
    pub(crate) ownership: Option<String>,
    pub(crate) ownership_derive: Option<String>,
    pub(crate) scoped_events: bool,
    pub(crate) presence: bool,
    pub(crate) sparkplug_aware: bool,
    pub(crate) max_retained_messages: usize,
    pub(crate) max_retained_message_size: usize,
    pub(crate) event_scope: Option<String>,
    pub(crate) passphrase_file: Option<PathBuf>,
    pub(crate) passphrase_data: Option<String>,
    pub(crate) license: Option<PathBuf>,
    pub(crate) license_data: Option<String>,
    pub(crate) vault_min_passphrase_length: usize,
    pub(crate) otlp_endpoint: Option<String>,
    pub(crate) otel_service_name: String,
    pub(crate) otel_sampling_ratio: f64,
}

pub(crate) async fn cmd_agent_start(
    args: AgentStartArgs,
) -> Result<(), Box<dyn std::error::Error>> {
    init_agent_tracing(&args);

    let passphrase = resolve_passphrase(
        args.passphrase_file.as_ref(),
        args.passphrase_data.as_deref(),
    )?;
    let db = open_database(&args, passphrase.as_ref()).await?;

    let license_info =
        verify_and_log_license(args.license.as_deref(), args.license_data.as_deref());
    crate::license::enforce_license(license_info.as_ref(), passphrase.is_some(), false)
        .map_err(|e| -> Box<dyn std::error::Error> { e.into() })?;

    let federated_content = resolve_federated_jwt_content(
        args.auth.federated_jwt_config_data.as_deref(),
        args.auth.federated_jwt_config.as_ref(),
    );
    let auth_setup = build_auth_setup_config(&args.auth, federated_content.as_deref())?;
    let agent = MqdbAgent::new(db)
        .with_bind_address(args.bind)
        .with_auth_setup(auth_setup);
    let agent = configure_license(agent, license_info.as_ref(), &args);
    let agent = configure_transports(agent, &args)?;
    let agent = configure_data_access(agent, &args)?;
    let agent = configure_telemetry(agent, &args);
    #[cfg(feature = "http-api")]
    let agent = configure_http(agent, &args, federated_content.as_deref())?;
    #[cfg(not(feature = "http-api"))]
    let agent = ignore_http_bind(agent, &args);

    let agent = Arc::new(agent);
    let signal_agent = Arc::clone(&agent);
    let signal_task = tokio::spawn(async move {
        crate::commands::wait_for_shutdown_signal().await;
        tracing::info!("shutdown signal received, stopping agent");
        signal_agent.shutdown();
    });

    let run_result = agent.run().await;
    signal_task.abort();
    crate::commands::env_secret::cleanup();
    run_result.map_err(|e| e.to_string())?;

    Ok(())
}

fn init_agent_tracing(args: &AgentStartArgs) {
    let telemetry_owns_tracing = cfg!(feature = "opentelemetry") && args.otlp_endpoint.is_some();
    if !telemetry_owns_tracing {
        tracing_subscriber::fmt()
            .with_env_filter(crate::logging::env_filter(
                crate::logging::BROKER_DEFAULT_LEVEL,
            ))
            .init();
    }
}

async fn open_database(
    args: &AgentStartArgs,
    passphrase: Option<&String>,
) -> Result<Database, Box<dyn std::error::Error>> {
    use mqdb_core::config::{DatabaseConfig, DurabilityMode};

    let durability_mode = match args.durability {
        DurabilityArg::Immediate => DurabilityMode::Immediate,
        DurabilityArg::Periodic => DurabilityMode::PeriodicMs(args.durability_ms),
        DurabilityArg::None => DurabilityMode::None,
    };

    let config = DatabaseConfig::new(&args.db_path).with_durability(durability_mode);
    let config = match passphrase {
        Some(pp) => config.with_passphrase(pp.clone()),
        None => config,
    };
    if !args.memory_backend {
        return Ok(Database::open_with_config(config).await?);
    }
    if passphrase.is_some() {
        return Err(
            "--memory-backend is incompatible with a passphrase (vault requires persistent storage)"
                .into(),
        );
    }
    let backend: Arc<dyn mqdb_core::storage::StorageBackend> =
        Arc::new(mqdb_core::MemoryBackend::new());
    Ok(Database::open_with_backend(backend, config).await?)
}

fn configure_license(
    agent: MqdbAgent,
    license_info: Option<&mqdb_core::license::LicenseInfo>,
    args: &AgentStartArgs,
) -> MqdbAgent {
    let Some(info) = license_info else {
        return agent;
    };
    let agent = agent.with_license_expiry(info.expires_at);
    if !info.features.vault {
        return agent;
    }
    let unlock_rate_limit = if args.auth.no_rate_limit { u32::MAX } else { 5 };
    let vault_backend = Arc::new(mqdb_vault::VaultBackendImpl::new(
        mqdb_vault::VaultBackendConfig {
            min_passphrase_length: args.vault_min_passphrase_length,
            unlock_rate_limit,
            key_store: None,
        },
    ));
    agent.with_vault_backend(vault_backend)
}

fn configure_transports(
    agent: MqdbAgent,
    args: &AgentStartArgs,
) -> Result<MqdbAgent, Box<dyn std::error::Error>> {
    let quic_cert = resolve_path_or_data(
        args.quic_cert.clone(),
        args.quic_cert_data.as_deref(),
        "quic_cert.pem",
    )?;
    let quic_key = resolve_path_or_data(
        args.quic_key.clone(),
        args.quic_key_data.as_deref(),
        "quic_key.pem",
    )?;
    let agent = match (quic_cert, quic_key) {
        (Some(cert), Some(key)) => agent.with_quic_certs(cert, key),
        _ => agent,
    };
    Ok(match args.ws_bind {
        Some(ws_addr) => agent.with_ws_bind_address(ws_addr),
        None => agent,
    })
}

fn configure_data_access(
    agent: MqdbAgent,
    args: &AgentStartArgs,
) -> Result<MqdbAgent, Box<dyn std::error::Error>> {
    let agent = if args.ownership.is_some() || args.ownership_derive.is_some() {
        let admin_set = args.auth.admin_users.iter().cloned().collect();
        let ownership = match &args.ownership {
            Some(spec) => mqdb_core::types::OwnershipConfig::parse(spec)
                .map_err(|e| format!("invalid --ownership: {e}"))?,
            None => mqdb_core::types::OwnershipConfig::default(),
        };
        let ownership = match &args.ownership_derive {
            Some(derive_spec) => ownership
                .with_derivations(derive_spec)
                .map_err(|e| format!("invalid --ownership-derive: {e}"))?,
            None => ownership,
        };
        agent.with_ownership_config(ownership.with_admin_users(admin_set))
    } else {
        agent
    };

    let agent = match &args.event_scope {
        Some(event_scope_spec) => {
            let scope_config = mqdb_core::types::ScopeConfig::parse(event_scope_spec)
                .map_err(|e| format!("invalid --event-scope: {e}"))?;
            agent.with_scope_config(scope_config)
        }
        None => agent,
    };

    Ok(agent
        .with_scoped_events(args.scoped_events)
        .with_presence(args.presence)
        .with_sparkplug_aware(args.sparkplug_aware)
        .with_max_retained_messages(args.max_retained_messages)
        .with_max_retained_message_size(args.max_retained_message_size))
}

#[cfg(feature = "opentelemetry")]
fn configure_telemetry(agent: MqdbAgent, args: &AgentStartArgs) -> MqdbAgent {
    match &args.otlp_endpoint {
        Some(endpoint) => {
            let telemetry_config = mqtt5::telemetry::TelemetryConfig::new(&args.otel_service_name)
                .with_endpoint(endpoint)
                .with_sampling_ratio(args.otel_sampling_ratio);
            agent.with_telemetry_config(telemetry_config)
        }
        None => agent,
    }
}

#[cfg(not(feature = "opentelemetry"))]
fn configure_telemetry(agent: MqdbAgent, args: &AgentStartArgs) -> MqdbAgent {
    if let Some(endpoint) = &args.otlp_endpoint {
        tracing::warn!(
            endpoint,
            service_name = %args.otel_service_name,
            sampling_ratio = args.otel_sampling_ratio,
            "--otlp-endpoint ignored: build with --features opentelemetry to enable OTel tracing"
        );
    }
    agent
}

#[cfg(feature = "http-api")]
fn configure_http(
    agent: MqdbAgent,
    args: &AgentStartArgs,
    federated_content: Option<&str>,
) -> Result<MqdbAgent, Box<dyn std::error::Error>> {
    let Some(http_bind) = args.oauth.http_bind else {
        return Ok(agent);
    };
    let http_config = build_http_config(
        http_bind,
        &args.auth,
        &args.oauth,
        federated_content,
        agent.ownership_config_arc(),
        &args.db_path,
    )?;
    if !http_config.cookie_secure {
        tracing::warn!(
            "session cookies will be sent without Secure flag — use --cookie-secure in production"
        );
    }
    Ok(agent.with_http_config(http_config))
}

#[cfg(not(feature = "http-api"))]
fn ignore_http_bind(agent: MqdbAgent, args: &AgentStartArgs) -> MqdbAgent {
    if let Some(http_bind) = args.oauth.http_bind {
        tracing::warn!(
            %http_bind,
            "--http-bind ignored: build with --features http-api to enable the HTTP server"
        );
    }
    agent
}

pub(crate) async fn cmd_agent_status(
    conn: ConnectionArgs,
) -> Result<(), Box<dyn std::error::Error>> {
    let client = Box::pin(connect_client(&conn)).await?;
    println!("Connected to broker at {}", conn.broker);
    client.disconnect().await?;
    Ok(())
}

fn build_jwt_config(
    auth: &AuthArgs,
    jwt_key_path: Option<PathBuf>,
) -> Result<Option<mqtt5::broker::config::JwtConfig>, Box<dyn std::error::Error>> {
    use mqtt5::broker::config::{JwtAlgorithm, JwtConfig};

    let Some(alg) = auth.jwt_algorithm else {
        return Ok(None);
    };
    let key_path = jwt_key_path.ok_or("--jwt-key is required when --jwt-algorithm is set")?;
    let algorithm = match alg {
        JwtAlgorithmArg::Hs256 => JwtAlgorithm::HS256,
        JwtAlgorithmArg::Rs256 => JwtAlgorithm::RS256,
        JwtAlgorithmArg::Es256 => JwtAlgorithm::ES256,
    };
    if matches!(algorithm, JwtAlgorithm::HS256) {
        let key_bytes = std::fs::read(&key_path)
            .map_err(|e| format!("failed to read JWT key file '{}': {e}", key_path.display()))?;
        if key_bytes.len() < 32 {
            return Err(format!(
                "JWT HMAC key must be at least 32 bytes (got {})",
                key_bytes.len()
            )
            .into());
        }
    }
    let cfg = JwtConfig::new(algorithm, key_path).with_clock_skew(auth.jwt_clock_skew);
    let cfg = match &auth.jwt_issuer {
        Some(issuer) => cfg.with_issuer(issuer),
        None => cfg,
    };
    let cfg = match &auth.jwt_audience {
        Some(audience) => cfg.with_audience(audience),
        None => cfg,
    };
    Ok(Some(cfg))
}

pub(crate) fn build_auth_setup_config(
    auth: &AuthArgs,
    federated_content: Option<&str>,
) -> Result<mqdb_agent::auth_config::AuthSetupConfig, Box<dyn std::error::Error>> {
    use mqtt5::broker::config::RateLimitConfig;

    let passwd_path =
        resolve_path_or_data(auth.passwd.clone(), auth.passwd_data.as_deref(), "passwd")?;
    let acl_path = resolve_path_or_data(auth.acl.clone(), auth.acl_data.as_deref(), "acl")?;
    let scram_path =
        resolve_path_or_data(auth.scram_file.clone(), auth.scram_data.as_deref(), "scram")?;
    let cert_auth_path = resolve_path_or_data(
        auth.cert_auth_file.clone(),
        auth.cert_auth_data.as_deref(),
        "cert_auth",
    )?;
    let jwt_key_path = resolve_path_or_data(
        auth.jwt_key.clone(),
        auth.jwt_key_data.as_deref(),
        "jwt_key",
    )?;
    let jwt_config = build_jwt_config(auth, jwt_key_path)?;

    let federated_jwt_config = if let Some(content) = federated_content {
        let config: mqtt5::broker::config::FederatedJwtConfig = serde_json::from_str(content)?;
        Some(config)
    } else {
        None
    };

    let rate_limit = if auth.no_rate_limit {
        None
    } else {
        Some(RateLimitConfig {
            enabled: true,
            max_attempts: auth.rate_limit_max_attempts,
            window_secs: auth.rate_limit_window_secs,
            lockout_secs: auth.rate_limit_lockout_secs,
        })
    };

    #[cfg(feature = "dev-insecure")]
    let allow_anonymous = auth.anonymous;
    #[cfg(not(feature = "dev-insecure"))]
    let allow_anonymous = false;

    if !auth.admin_users.is_empty()
        && passwd_path.is_none()
        && scram_path.is_none()
        && jwt_config.is_none()
        && federated_jwt_config.is_none()
        && cert_auth_path.is_none()
    {
        return Err(
            "--admin-users requires an authentication method (--passwd, --scram-file, --jwt-algorithm, --federated-jwt-config, or --cert-auth-file)".into()
        );
    }

    Ok(mqdb_agent::auth_config::AuthSetupConfig {
        password_file: passwd_path,
        acl_file: acl_path,
        allow_anonymous,
        scram_file: scram_path,
        jwt_config,
        federated_jwt_config,
        cert_auth_file: cert_auth_path,
        rate_limit,
        no_rate_limit: auth.no_rate_limit,
        admin_users: auth.admin_users.iter().cloned().collect(),
    })
}

#[cfg(feature = "http-api")]
pub(crate) fn build_http_config(
    http_bind: SocketAddr,
    auth: &AuthArgs,
    oauth: &OAuthArgs,
    federated_content: Option<&str>,
    ownership_config: std::sync::Arc<mqdb_core::types::OwnershipConfig>,
    db_path: &Path,
) -> Result<mqdb_agent::http::HttpServerConfig, Box<dyn std::error::Error>> {
    let jwt_key_content = if let Some(ref data) = auth.jwt_key_data {
        data.trim().to_string()
    } else if let Some(ref path) = auth.jwt_key {
        std::fs::read_to_string(path)?.trim().to_string()
    } else {
        return Err("--jwt-key is required for OAuth JWT signing".into());
    };
    let jwt_key_bytes = jwt_key_content.as_bytes().to_vec();

    if jwt_key_bytes.len() < 32 {
        return Err(format!(
            "JWT signing key is too short ({} bytes) — minimum 32 bytes required",
            jwt_key_bytes.len()
        )
        .into());
    }

    let mut registry = mqdb_agent::http::ProviderRegistry::new();

    let google_secret_content = if let Some(ref data) = oauth.oauth_client_secret_data {
        Some(data.trim().to_string())
    } else if let Some(ref path) = oauth.oauth_client_secret {
        Some(std::fs::read_to_string(path)?.trim().to_string())
    } else {
        None
    };

    let client_id = if let Some(content) = federated_content {
        let config: serde_json::Value = serde_json::from_str(content)?;
        Some(
            config
                .get("providers")
                .and_then(|p| p.as_array())
                .and_then(|arr| arr.first())
                .and_then(|p| p.get("audience"))
                .and_then(|a| a.as_str())
                .map(String::from)
                .ok_or(
                    "federated JWT config must have providers[0].audience for OAuth client_id",
                )?,
        )
    } else if let Some(ref aud) = auth.jwt_audience {
        Some(aud.clone())
    } else if google_secret_content.is_some() {
        return Err("--jwt-audience or --federated-jwt-config required for OAuth client_id".into());
    } else if oauth.email_auth {
        None
    } else {
        return Err(
            "--oauth-client-secret or --email-auth is required when --http-bind is set".into(),
        );
    };

    if let Some(ref secret) = google_secret_content {
        let redirect_uri = oauth.oauth_redirect_uri.as_ref().map_or_else(
            || format!("http://localhost:{}/oauth/callback", http_bind.port()),
            String::from,
        );
        registry.register(mqdb_agent::http::Provider::Google(
            mqdb_agent::http::GoogleProvider::new(mqdb_agent::http::ProviderConfig {
                client_id: client_id.clone().unwrap_or_default(),
                client_secret: secret.clone(),
                redirect_uri,
            }),
        ));
    }

    let issuer = auth
        .jwt_issuer
        .clone()
        .unwrap_or_else(|| "mqdb".to_string());
    let audience = auth.jwt_audience.clone().or(client_id);

    let identity_crypto = build_identity_crypto(oauth, db_path)?.map(std::sync::Arc::new);

    Ok(mqdb_agent::http::HttpServerConfig {
        bind_address: http_bind,
        provider_registry: registry,
        jwt_config: mqdb_agent::http::JwtSigningConfig {
            algorithm: mqdb_agent::http::JwtSigningAlgorithm::HS256,
            key_bytes: jwt_key_bytes,
            issuer,
            audience,
            expiry_secs: 3600,
        },
        frontend_redirect_uri: oauth.oauth_frontend_redirect.clone(),
        ticket_expiry_secs: oauth.ticket_expiry_secs,
        cookie_secure: oauth.cookie_secure,
        cors_origin: oauth.cors_origin.clone(),
        ticket_rate_limit: oauth.ticket_rate_limit,
        trust_proxy: oauth.trust_proxy,
        identity_crypto,
        ownership_config,
        db_access: std::sync::Arc::new(mqdb_agent::vault_backend::NoopDbAccess),
        vault_backend: None,
        no_rate_limit: auth.no_rate_limit,
        email_auth: oauth.email_auth,
        session_store: std::sync::Arc::new(mqdb_agent::http::SessionStore::new()),
        jti_revocation: std::sync::Arc::new(mqdb_agent::http::JtiRevocationStore::new()),
    })
}

#[cfg(feature = "http-api")]
fn build_identity_crypto(
    oauth: &OAuthArgs,
    db_path: &Path,
) -> Result<Option<mqdb_agent::http::IdentityCrypto>, Box<dyn std::error::Error>> {
    if cfg!(feature = "dev-insecure") {
        tracing::info!("dev-insecure: identity encryption disabled");
        return Ok(None);
    }

    if let Some(ref data) = oauth.identity_key_data {
        let key_bytes = data.as_bytes();
        let crypto = mqdb_agent::http::IdentityCrypto::from_external_key(key_bytes)
            .map_err(|e| format!("invalid identity key: {e}"))?;
        tracing::info!("identity encryption enabled (external key via env)");
        return Ok(Some(crypto));
    }

    if let Some(ref key_path) = oauth.identity_key_file {
        let key_bytes = std::fs::read(key_path).map_err(|e| {
            format!(
                "failed to read identity key file '{}': {e}",
                key_path.display()
            )
        })?;
        let crypto = mqdb_agent::http::IdentityCrypto::from_external_key(&key_bytes)
            .map_err(|e| format!("invalid identity key: {e}"))?;
        tracing::info!("identity encryption enabled (external key)");
        Ok(Some(crypto))
    } else {
        let stored_key_path = db_path.join(".identity_key");
        if stored_key_path.exists() {
            let data = std::fs::read(&stored_key_path).map_err(|e| {
                format!(
                    "failed to read stored identity key '{}': {e}",
                    stored_key_path.display()
                )
            })?;
            let (salt, wrapped_key) = deserialize_key_material(&data)?;
            let crypto = mqdb_agent::http::IdentityCrypto::from_stored(salt, wrapped_key)
                .map_err(|e| format!("failed to load stored identity key: {e}"))?;
            tracing::info!("identity encryption enabled (loaded stored key)");
            Ok(Some(crypto))
        } else {
            let (crypto, material) = mqdb_agent::http::IdentityCrypto::generate()
                .map_err(|e| format!("identity key generation failed: {e}"))?;
            let serialized = serialize_key_material(&material.salt, &material.wrapped_key)?;
            std::fs::create_dir_all(db_path).map_err(|e| {
                format!(
                    "failed to create database directory '{}': {e}",
                    db_path.display()
                )
            })?;
            std::fs::write(&stored_key_path, &serialized).map_err(|e| {
                format!(
                    "failed to persist identity key to '{}': {e}",
                    stored_key_path.display()
                )
            })?;
            tracing::info!("identity encryption enabled (generated and persisted key)");
            Ok(Some(crypto))
        }
    }
}

fn verify_and_log_license(
    path: Option<&std::path::Path>,
    data: Option<&str>,
) -> Option<mqdb_core::license::LicenseInfo> {
    let result = if let Some(content) = data {
        crate::license::verify_license_token(content.trim())
    } else {
        let p = path?;
        crate::license::verify_license_file(p)
    };

    match result {
        Ok(info) => {
            tracing::info!(
                customer = %info.customer,
                tier = %info.tier,
                trial = info.trial,
                days_remaining = info.days_remaining(),
                "license validated"
            );
            Some(info)
        }
        Err(e) => {
            tracing::warn!("license validation failed: {e} — running in free tier");
            None
        }
    }
}

#[cfg(feature = "http-api")]
fn serialize_key_material(salt: &[u8], wrapped_key: &[u8]) -> Result<Vec<u8>, String> {
    let salt_len = u32::try_from(salt.len())
        .map_err(|e| format!("identity key salt length {} too large: {e}", salt.len()))?;
    let mut out = Vec::with_capacity(4 + salt.len() + wrapped_key.len());
    out.extend_from_slice(&salt_len.to_le_bytes());
    out.extend_from_slice(salt);
    out.extend_from_slice(wrapped_key);
    Ok(out)
}

#[cfg(feature = "http-api")]
fn deserialize_key_material(data: &[u8]) -> Result<(&[u8], &[u8]), String> {
    if data.len() < 4 {
        return Err("identity key file too short".into());
    }
    let salt_len = u32::from_le_bytes([data[0], data[1], data[2], data[3]]) as usize;
    if data.len() < 4 + salt_len {
        return Err("identity key file truncated".into());
    }
    let salt = &data[4..4 + salt_len];
    let wrapped_key = &data[4 + salt_len..];
    Ok((salt, wrapped_key))
}

#[cfg(all(test, feature = "http-api"))]
mod tests {
    use super::build_http_config;
    use crate::cli_types::{AgentAction, Cli, Commands};
    use clap::{CommandFactory, FromArgMatches};
    use std::error::Error;

    fn http_config(extra: &[&str]) -> Result<mqdb_agent::http::HttpServerConfig, Box<dyn Error>> {
        let db = tempfile::tempdir()?;
        http_config_in(extra, db.path())
    }

    fn http_config_in(
        extra: &[&str],
        db_path: &std::path::Path,
    ) -> Result<mqdb_agent::http::HttpServerConfig, Box<dyn Error>> {
        let args = [
            "mqdb",
            "agent",
            "start",
            "--memory-backend",
            "--jwt-key-data",
            "0123456789abcdef0123456789abcdef",
            "--email-auth",
        ];
        let command = Cli::command().mut_subcommand("agent", |agent| {
            agent.mut_subcommand("start", |start| start.mut_args(|arg| arg.env(None)))
        });
        let matches = command.try_get_matches_from(args.iter().chain(extra))?;
        let Commands::Agent {
            action: AgentAction::Start(fields),
        } = Cli::from_arg_matches(&matches)?.command
        else {
            return Err("expected agent start".into());
        };
        build_http_config(
            "127.0.0.1:0".parse()?,
            &fields.auth,
            &fields.oauth,
            None,
            std::sync::Arc::new(mqdb_core::types::OwnershipConfig::default()),
            db_path,
        )
    }

    #[cfg(not(feature = "dev-insecure"))]
    #[test]
    fn identity_key_is_persisted_when_the_db_folder_does_not_exist() -> Result<(), Box<dyn Error>> {
        let root = tempfile::tempdir()?;
        let db_path = root.path().join("missing").join("db");
        let config = http_config_in(&[], &db_path)?;
        assert!(config.identity_crypto.is_some());
        assert!(db_path.join(".identity_key").is_file());
        Ok(())
    }

    #[test]
    fn rate_limit_flags_reach_the_http_config() -> Result<(), Box<dyn Error>> {
        let default = http_config(&[])?;
        assert!(!default.no_rate_limit);
        assert_eq!(default.ticket_rate_limit, 10);
        assert_eq!(
            http_config(&["--ticket-rate-limit", "50"])?.ticket_rate_limit,
            50
        );
        assert!(http_config(&["--no-rate-limit"])?.no_rate_limit);
        Ok(())
    }
}
