// Copyright 2025-2026 LabOverWire. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

use base64::Engine;
use mqdb_agent::auth_config::{AuthSetupConfig, configure_broker_auth};
use mqtt5::broker::config::{
    FederatedAuthMode, FederatedJwtConfig, JwtAlgorithm, JwtIssuerConfig, JwtKeySource,
};
use mqtt5::broker::{BrokerConfig, MqttBroker};

fn token(secret: &[u8]) -> String {
    let encode = |b: &[u8]| base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(b);
    let exp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock")
        .as_secs()
        + 3600;
    let header = encode(br#"{"alg":"HS256","typ":"JWT"}"#);
    let claims = encode(
        serde_json::json!({"iss":"https://idp.test","sub":"alice","exp":exp,"roles":["writer"]})
            .to_string()
            .as_bytes(),
    );
    let msg = format!("{header}.{claims}");
    let key = ring::hmac::Key::new(ring::hmac::HMAC_SHA256, secret);
    let sig = encode(ring::hmac::sign(&key, msg.as_bytes()).as_ref());
    format!("{msg}.{sig}")
}

#[tokio::test]
async fn a_broker_built_from_configure_broker_auth_accepts_federated_tokens() {
    let secret = b"federated-test-secret";
    let dir = tempfile::TempDir::new().expect("dir");
    let key_path = dir.path().join("hs256.key");
    std::fs::write(&key_path, secret).expect("key");
    let setup = AuthSetupConfig {
        federated_jwt_config: Some(FederatedJwtConfig {
            issuers: vec![
                JwtIssuerConfig::new(
                    "idp",
                    "https://idp.test",
                    JwtKeySource::StaticFile {
                        algorithm: JwtAlgorithm::HS256,
                        path: key_path,
                    },
                )
                .with_auth_mode(FederatedAuthMode::TrustedRoles)
                .with_issuer_prefix("idp"),
            ],
            clock_skew_secs: 60,
        }),
        allow_anonymous: false,
        no_rate_limit: true,
        ..AuthSetupConfig::default()
    };
    let mut config = BrokerConfig::default().with_bind_address(([127, 0, 0, 1], 0));
    configure_broker_auth(&setup, &mut config.auth_config)
        .await
        .expect("configure");
    let broker = MqttBroker::with_config(config).await.expect("broker");
    let result = broker
        .auth_provider()
        .authenticate_enhanced("JWT", Some(token(secret).as_bytes()), "c1")
        .await
        .expect("authenticate");
    assert_eq!(result.user_id.as_deref(), Some("idp:alice"), "{result:?}");
}
