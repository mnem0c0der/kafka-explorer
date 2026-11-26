#![cfg(feature = "integration")]

mod common;

use std::time::{Duration, Instant};

use common::*;
use kafka_explorer_core::{
    Decoded, Decoder, Error, Partitions, ReadEvent, ReadRequest, StartAt, active_readers,
};

#[tokio::test]
async fn beginning_reads_everything_then_finishes() {
    let t = unique("read");
    create_topic(&t, 3).await;
    for i in 0..30u8 {
        produce(&t, (i % 3) as i32, Some(b"k"), Some(&[b'v', i]), None);
    }
    flush();
    let ev = collect(cluster().await.read(ReadRequest::new(&t), Decoder::Auto)).await;
    assert_eq!(records(&ev).len(), 30);
    assert_eq!(
        ev.last(),
        Some(&ReadEvent::Finished {
            scanned: 30,
            matched: 30
        })
    );
    for p in 0..3 {
        let offs: Vec<i64> = records(&ev)
            .iter()
            .filter(|r| r.partition == p)
            .map(|r| r.offset)
            .collect();
        assert_eq!(offs, (0..10).collect::<Vec<i64>>());
    }
}

#[tokio::test]
async fn pages_resume_without_gaps_or_duplicates() {
    let t = unique("page");
    create_topic(&t, 3).await;
    for i in 0..30u8 {
        produce(&t, (i % 3) as i32, None, Some(&[i]), None);
    }
    flush();
    let c = cluster().await;
    let mut seen = std::collections::BTreeSet::new();
    let mut req = ReadRequest::new(&t);
    req.page_size = 10;
    loop {
        let ev = collect(c.read(req.clone(), Decoder::Auto)).await;
        for r in records(&ev) {
            assert!(seen.insert((r.partition, r.offset)));
        }
        match ev.last().unwrap() {
            ReadEvent::PageEnd { next, .. } => {
                assert_eq!(records(&ev).len(), 10);
                req.start = StartAt::Positions(next.clone());
            }
            ReadEvent::Finished { .. } => break,
            other => panic!("{other:?}"),
        }
    }
    assert_eq!(seen.len(), 30);
}

#[tokio::test]
async fn empty_topic_finishes_immediately() {
    let t = unique("empty");
    create_topic(&t, 2).await;
    let started = Instant::now();
    let ev = collect(cluster().await.read(ReadRequest::new(&t), Decoder::Auto)).await;
    assert_eq!(
        ev,
        vec![ReadEvent::Finished {
            scanned: 0,
            matched: 0
        }]
    );
    assert!(started.elapsed() < Duration::from_secs(5));
}

#[tokio::test]
async fn null_key_and_tombstone_are_records() {
    let t = unique("null");
    create_topic(&t, 1).await;
    let ts = now_ms() - 1000; // свежее время: старые метки попадают под срок хранения
    produce(&t, 0, None, None, None);
    produce(&t, 0, Some(b"k"), Some(b"v"), Some(ts));
    flush();
    let ev = collect(cluster().await.read(ReadRequest::new(&t), Decoder::Auto)).await;
    let r = records(&ev);
    assert_eq!(
        (r[0].key.clone(), r[0].value.clone(), r[0].value_size),
        (None, Decoded::Null, 0)
    );
    assert_eq!(
        (r[1].key.clone(), r[1].value.clone(), r[1].timestamp_ms),
        (Some(b"k".to_vec()), Decoded::Text("v".into()), Some(ts))
    );
}

#[tokio::test]
async fn one_partition_only() {
    let t = unique("one");
    create_topic(&t, 2).await;
    for p in 0..2 {
        for i in 0..4u8 {
            produce(&t, p, None, Some(&[i]), None);
        }
    }
    flush();
    let mut req = ReadRequest::new(&t);
    req.partitions = Partitions::One(1);
    let ev = collect(cluster().await.read(req, Decoder::Auto)).await;
    assert!(records(&ev).iter().all(|r| r.partition == 1));
    assert_eq!(
        ev.last(),
        Some(&ReadEvent::Finished {
            scanned: 4,
            matched: 4
        })
    );
}

#[tokio::test]
async fn dropping_stream_stops_reader() {
    let t = unique("drop");
    create_topic(&t, 1).await;
    for i in 0..2000u32 {
        produce(&t, 0, None, Some(&i.to_be_bytes()), None);
    }
    flush();
    let mut req = ReadRequest::new(&t);
    req.page_size = 100_000;
    let c = cluster().await;
    let before = active_readers();
    let mut s = c.read(req, Decoder::Auto);
    assert!(matches!(next(&mut s).await, Some(ReadEvent::Record(_))));
    drop(s); // тест не должен повиснуть на выходе
    let deadline = Instant::now() + Duration::from_secs(3);
    // Счётчик общий для процесса: параллельные тесты могут завершить свои потоки,
    // поэтому ждём «не больше, чем было» (при `--test-threads=1` это равенство).
    while active_readers() > before {
        assert!(
            Instant::now() < deadline,
            "поток чтения не завершился за 3 с"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test]
async fn unknown_topic_yields_error_event() {
    let ev = collect(
        cluster()
            .await
            .read(ReadRequest::new("no-such-topic-xyz"), Decoder::Auto),
    )
    .await;
    assert!(matches!(
        ev.as_slice(),
        [ReadEvent::Error(Error::NotFound { .. })]
    ));
}
