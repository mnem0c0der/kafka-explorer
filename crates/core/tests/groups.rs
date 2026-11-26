#![cfg(feature = "integration")]

mod common;

use common::*;
use kafka_explorer_core::{PartitionLag, total_lag};

#[tokio::test]
async fn lag_per_partition() {
    let t = unique("lag");
    let g = unique("grp");
    create_topic(&t, 2).await;
    for _ in 0..10 {
        produce(&t, 0, None, Some(b"x"), None);
    }
    for _ in 0..4 {
        produce(&t, 1, None, Some(b"x"), None);
    }
    flush();
    commit(&g, &t, &[(0, 7), (1, 4)]);
    let c = cluster().await;
    assert!(c.groups().await.unwrap().iter().any(|x| x.name == g));
    let lag = c.group_lag(&g).await.unwrap();
    assert_eq!(
        lag,
        vec![
            PartitionLag {
                topic: t.clone(),
                partition: 0,
                committed: 7,
                end: 10,
                lag: 3
            },
            PartitionLag {
                topic: t.clone(),
                partition: 1,
                committed: 4,
                end: 4,
                lag: 0
            },
        ]
    );
    assert_eq!(total_lag(&lag), 3);
}

#[tokio::test]
async fn group_without_commits_has_no_rows() {
    assert_eq!(
        cluster().await.group_lag(&unique("nobody")).await.unwrap(),
        vec![]
    );
}
