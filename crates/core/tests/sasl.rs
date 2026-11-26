#![cfg(feature = "integration")]
mod common;

use common::profile;
use kafka_explorer_core::{Cluster, Error, Profile, SaslMechanism, Security};

/// Учётные данные локального тестового брокера из `docker-compose.yml`.
fn sasl_profile() -> Profile {
    let mut p = profile();
    p.bootstrap_servers = "localhost:9093".into();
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
    let r = Cluster::connect(&sasl_profile(), Some("wrong")).await;
    assert!(matches!(r, Err(Error::Auth { .. })), "got {r:?}");
}
