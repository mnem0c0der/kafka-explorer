#![cfg(feature = "integration")]

mod common;

use common::*;
use kafka_explorer_core::{Cluster, Error, PartitionBounds, TopicSummary};

#[tokio::test]
async fn lists_topics_with_partition_counts() {
    let t = unique("topics");
    create_topic(&t, 3).await;
    let topics = cluster().await.topics(false).await.unwrap();
    assert_eq!(
        topics.iter().find(|x| x.name == t),
        Some(&TopicSummary {
            name: t.clone(),
            partitions: 3,
            internal: false
        })
    );
    assert!(topics.windows(2).all(|w| w[0].name <= w[1].name));
    assert!(topics.iter().all(|x| !x.name.starts_with("__")));
}

#[tokio::test]
async fn internal_topics_only_on_request() {
    let g = unique("g");
    let t = unique("t");
    create_topic(&t, 1).await;
    commit(&g, &t, &[(0, 0)]);
    assert!(
        cluster()
            .await
            .topics(true)
            .await
            .unwrap()
            .iter()
            .any(|x| x.name == "__consumer_offsets" && x.internal)
    );
}

#[tokio::test]
async fn bounds_per_partition() {
    let t = unique("bounds");
    create_topic(&t, 2).await;
    for i in 0..5u8 {
        produce(&t, 0, None, Some(&[i]), None);
    }
    flush();
    assert_eq!(
        cluster().await.partition_bounds(&t).await.unwrap(),
        vec![
            PartitionBounds {
                partition: 0,
                low: 0,
                high: 5
            },
            PartitionBounds {
                partition: 1,
                low: 0,
                high: 0
            }
        ]
    );
}

#[tokio::test]
async fn unknown_topic_is_not_found() {
    let c = cluster().await;
    assert!(matches!(
        c.partition_bounds("no-such-topic-xyz").await,
        Err(Error::NotFound { .. })
    ));
    // Запрос не должен создавать топик в кластере.
    assert!(
        !c.topics(true)
            .await
            .unwrap()
            .iter()
            .any(|x| x.name == "no-such-topic-xyz")
    );
}

#[tokio::test]
async fn unreachable_broker_fails_within_timeout() {
    let mut p = profile();
    p.bootstrap_servers = "127.0.0.1:1".into();
    let started = std::time::Instant::now();
    assert!(matches!(
        Cluster::connect(&p, None).await,
        Err(Error::Connect { .. } | Error::Timeout { .. })
    ));
    assert!(started.elapsed() < std::time::Duration::from_secs(15));
}

#[tokio::test]
async fn dropping_cluster_returns_immediately() {
    let c = cluster().await;
    let c2 = c.clone();
    drop(c);
    let started = std::time::Instant::now();
    drop(c2);
    let took = started.elapsed();
    assert!(
        took < std::time::Duration::from_millis(200),
        "drop занял {took:?}"
    );
}
