#![cfg(feature = "integration")]
mod common;

use common::profile;
use kafka_explorer_core::{Cluster, Error, Profile, SaslMechanism, Security};

/// Учётные данные локального тестового брокера из `docker-compose.yml`.
fn sasl_profile() -> Profile {
    let mut p = profile();
    p.bootstrap_servers =
        std::env::var("KAFKA_SASL_BOOTSTRAP").unwrap_or_else(|_| "localhost:9093".to_string());
    p.security = Security::SaslPlaintext;
    p.sasl_mechanism = Some(SaslMechanism::Plain);
    p.username = Some("explorer".into());
    p
}

#[tokio::test]
async fn sasl_plain_connects() {
    let c = Cluster::connect(&sasl_profile(), Some("explorer-secret"))
        .await
        .unwrap();
    c.topics(false).await.unwrap();
}

#[tokio::test]
async fn wrong_password_is_auth_error() {
    let started = std::time::Instant::now();
    let r = Cluster::connect(&sasl_profile(), Some("wrong")).await;
    assert!(matches!(r, Err(Error::Auth { .. })), "got {r:?}");
    // The rejection is reported as soon as it arrives, not after OP_TIMEOUT.
    let took = started.elapsed();
    assert!(took < std::time::Duration::from_secs(3), "took {took:?}");
}
