#![cfg(feature = "integration")]

mod common;

use common::*;
use kafka_explorer_core::{Error, GroupOffsets, GroupSummary, PartitionOffset};

fn po(topic: &str, partition: i32, offset: i64) -> PartitionOffset {
    PartitionOffset {
        topic: topic.to_string(),
        partition,
        offset,
    }
}

#[tokio::test]
async fn end_offsets_equal_the_high_watermarks() {
    let t = unique("ends");
    create_topic(&t, 3).await;
    for (partition, count) in [(0, 5), (1, 2)] {
        for _ in 0..count {
            produce(&t, partition, None, Some(b"x"), None);
        }
    }
    flush();
    let c = cluster().await;
    let ends = c
        .end_offsets(Some(vec!["no-such-topic-ends".into(), t.clone()]))
        .await
        .unwrap();
    assert_eq!(ends, vec![po(&t, 0, 5), po(&t, 1, 2), po(&t, 2, 0)]);
    // `partition_bounds` asks `fetch_watermarks` one partition at a time.
    let highs: Vec<PartitionOffset> = c
        .partition_bounds(&t)
        .await
        .unwrap()
        .into_iter()
        .map(|b| po(&t, b.partition, b.high))
        .collect();
    assert_eq!(ends, highs);
    assert_eq!(c.end_offsets(Some(Vec::new())).await.unwrap(), vec![]);
}

#[tokio::test]
async fn end_offsets_of_all_topics_include_a_new_topic() {
    let t = unique("allends");
    create_topic(&t, 2).await;
    produce(&t, 1, None, Some(b"x"), None);
    flush();
    let all = cluster().await.end_offsets(None).await.unwrap();
    let mine: Vec<&PartitionOffset> = all.iter().filter(|p| p.topic == t).collect();
    assert_eq!(mine, vec![&po(&t, 0, 0), &po(&t, 1, 1)]);
    assert!(all.iter().all(|p| !p.topic.starts_with("__")));
    assert!(
        all.windows(2)
            .all(|w| (&w[0].topic, w[0].partition) < (&w[1].topic, w[1].partition))
    );
}

#[tokio::test]
async fn offsets_at_times_follow_message_timestamps() {
    let t = unique("attimes");
    create_topic(&t, 2).await;
    for ts in [1000, 2000, 3000, 4000] {
        produce(&t, 0, None, Some(b"a"), Some(ts));
    }
    for ts in [2500, 5000] {
        produce(&t, 1, None, Some(b"b"), Some(ts));
    }
    flush();
    // Partition 0 now starts at offset 1 (time 2000).
    delete_records(&t, 0, 1).await;
    let c = cluster().await;
    let times = vec![0, 1000, 1500, 2500, 3000, 4500, 6000, -5];
    let got = c.offsets_at_times(&t, times.clone()).await.unwrap();
    let expected: Vec<Vec<PartitionOffset>> = [
        (1, 0), // before every message: the log start of each partition
        (1, 0),
        (1, 0),
        (2, 0),
        (2, 1),
        (4, 1), // partition 0 has nothing at or after 4500: its end
        (4, 2), // after every message: the end offsets
        (1, 0), // a negative time counts as 0
    ]
    .iter()
    .map(|&(p0, p1)| vec![po(&t, 0, p0), po(&t, 1, p1)])
    .collect();
    assert_eq!(got, expected);
    let bounds = c.partition_bounds(&t).await.unwrap();
    assert_eq!(
        got[0],
        bounds
            .iter()
            .map(|b| po(&t, b.partition, b.low))
            .collect::<Vec<_>>()
    );
    assert_eq!(
        got[6],
        bounds
            .iter()
            .map(|b| po(&t, b.partition, b.high))
            .collect::<Vec<_>>()
    );
    assert!(c.offsets_at_times(&t, Vec::new()).await.unwrap().is_empty());
    assert!(matches!(
        c.offsets_at_times("no-such-topic-attimes", vec![0]).await,
        Err(Error::NotFound { .. })
    ));
}

#[tokio::test]
async fn committed_offsets_per_group_in_input_order() {
    let t = unique("committed");
    let u = unique("committed");
    create_topic(&t, 2).await;
    create_topic(&u, 1).await;
    for p in 0..2 {
        for _ in 0..10 {
            produce(&t, p, None, Some(b"x"), None);
        }
    }
    produce(&u, 0, None, Some(b"x"), None);
    flush();
    let (g1, g2, none) = (unique("cg1"), unique("cg2"), unique("cgnone"));
    commit(&g1, &t, &[(1, 4), (0, 7)]);
    commit(&g1, &u, &[(0, 1)]);
    commit(&g2, &t, &[(1, 9)]);
    let c = cluster().await;
    let got = c
        .committed_offsets(vec![g2.clone(), none.clone(), g1.clone()])
        .await
        .unwrap();
    let mut g1_rows = vec![po(&t, 0, 7), po(&t, 1, 4), po(&u, 0, 1)];
    g1_rows.sort_by(|a, b| (&a.topic, a.partition).cmp(&(&b.topic, b.partition)));
    assert_eq!(
        got,
        vec![
            GroupOffsets {
                group: g2.clone(),
                offsets: vec![po(&t, 1, 9)]
            },
            GroupOffsets {
                group: none.clone(),
                offsets: vec![]
            },
            GroupOffsets {
                group: g1.clone(),
                offsets: g1_rows
            },
        ]
    );
    assert_eq!(c.committed_offsets(Vec::new()).await.unwrap(), vec![]);
}

#[tokio::test]
async fn committed_offsets_do_not_join_the_group() {
    let t = unique("nojoin");
    let g = unique("nojoingrp");
    let never = unique("nojoinnever");
    create_topic(&t, 1).await;
    produce(&t, 0, None, Some(b"x"), None);
    flush();
    commit(&g, &t, &[(0, 1)]);
    let c = cluster().await;
    let find = |groups: Vec<GroupSummary>, name: &str| groups.into_iter().find(|x| x.name == name);
    let before = find(c.groups().await.unwrap(), &g).expect("group listed");
    assert_eq!((before.state.as_str(), before.members), ("Empty", 0));

    for _ in 0..3 {
        let got = c
            .committed_offsets(vec![g.clone(), never.clone()])
            .await
            .unwrap();
        assert_eq!(got[0].offsets, vec![po(&t, 0, 1)]);
        assert!(got[1].offsets.is_empty());
    }
    tokio::time::sleep(std::time::Duration::from_secs(1)).await;

    let groups = c.groups().await.unwrap();
    assert_eq!(find(groups.clone(), &g), Some(before));
    // Asking about an unknown group does not create it.
    assert_eq!(find(groups, &never), None);
}

#[tokio::test]
async fn unreachable_broker_fails_within_the_deadline() {
    let mut p = profile();
    p.bootstrap_servers = "127.0.0.1:1".into();
    let c = kafka_explorer_core::Cluster::offline(&p).unwrap();
    let started = std::time::Instant::now();
    let (ends, committed) = tokio::join!(
        c.end_offsets(None),
        c.committed_offsets(vec![unique("offline")])
    );
    assert!(matches!(
        ends,
        Err(Error::Connect { .. } | Error::Timeout { .. })
    ));
    assert!(matches!(
        committed,
        Err(Error::Connect { .. } | Error::Timeout { .. })
    ));
    assert!(started.elapsed() < std::time::Duration::from_secs(15));
}
