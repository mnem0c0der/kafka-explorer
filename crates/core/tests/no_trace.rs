#![cfg(feature = "integration")]

mod common;

use common::*;
use kafka_explorer_core::{Decoder, GroupSummary, ReadRequest, StartAt};

#[tokio::test]
async fn browsing_leaves_no_trace() {
    let t = unique("trace");
    let g = unique("tracegrp");
    create_topic(&t, 2).await;
    for i in 0..20u8 {
        produce(&t, (i % 2) as i32, None, Some(&[i]), None);
    }
    flush();
    commit(&g, &t, &[(0, 3), (1, 5)]);
    let c = cluster().await;
    let names = |v: Vec<GroupSummary>| {
        v.into_iter()
            .map(|x| x.name)
            .collect::<std::collections::BTreeSet<_>>()
    };
    let groups_before = names(c.groups().await.unwrap());
    let lag_before = c.group_lag(&g).await.unwrap();

    c.topics(true).await.unwrap();
    c.partition_bounds(&t).await.unwrap();
    for start in [StartAt::Beginning, StartAt::LastN(3), StartAt::Timestamp(0)] {
        let mut req = ReadRequest::new(&t);
        req.start = start;
        collect(c.read(req, Decoder::Auto)).await;
    }
    c.group_lag(&g).await.unwrap();
    tokio::time::sleep(std::time::Duration::from_secs(2)).await;

    let groups_after = names(c.groups().await.unwrap());
    assert_eq!(groups_after, groups_before);
    assert!(!groups_after.contains("kafka-explorer-reader"));
    assert_eq!(c.group_lag(&g).await.unwrap(), lag_before);
}
