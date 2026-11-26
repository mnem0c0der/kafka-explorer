#![cfg(feature = "integration")]

mod common;

use std::time::{Duration, Instant};

use common::*;
use kafka_explorer_core::{
    Decoded, Decoder, DecoderChoice, Error, Partitions, ReadEvent, ReadRequest, SchemaSet, StartAt,
    active_readers,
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

fn offsets(ev: &[ReadEvent]) -> Vec<i64> {
    records(ev).iter().map(|r| r.offset).collect()
}

async fn run(t: &str, f: impl FnOnce(&mut ReadRequest)) -> Vec<ReadEvent> {
    let mut req = ReadRequest::new(t);
    f(&mut req);
    collect(cluster().await.read(req, Decoder::Auto)).await
}

#[tokio::test]
async fn last_n() {
    let t = unique("lastn");
    seed_100(&t).await;
    assert_eq!(
        offsets(&run(&t, |r| r.start = StartAt::LastN(5)).await),
        vec![95, 96, 97, 98, 99]
    );
    assert_eq!(
        offsets(&run(&t, |r| r.start = StartAt::LastN(1000)).await).len(),
        100
    );
    assert_eq!(
        run(&t, |r| r.start = StartAt::LastN(0)).await,
        vec![ReadEvent::Finished {
            scanned: 0,
            matched: 0
        }]
    );
}

#[tokio::test]
async fn last_n_is_per_partition() {
    let t = unique("lastn3");
    create_topic(&t, 3).await;
    for i in 0..30u8 {
        produce(&t, (i % 3) as i32, None, Some(&[i]), None);
    }
    flush();
    let ev = run(&t, |r| r.start = StartAt::LastN(2)).await;
    assert_eq!(records(&ev).len(), 6);
    assert!(records(&ev).iter().all(|r| r.offset >= 8));
}

#[tokio::test]
async fn from_offset_and_out_of_range() {
    let t = unique("off");
    seed_100(&t).await;
    assert_eq!(
        offsets(
            &run(&t, |r| r.start = StartAt::Offset {
                partition: 0,
                offset: 90
            })
            .await
        ),
        (90..100).collect::<Vec<_>>()
    );
    assert_eq!(
        run(&t, |r| r.start = StartAt::Offset {
            partition: 0,
            offset: 10_000
        })
        .await,
        vec![ReadEvent::Finished {
            scanned: 0,
            matched: 0
        }]
    );
    assert_eq!(
        offsets(
            &run(&t, |r| r.start = StartAt::Offset {
                partition: 0,
                offset: -5
            })
            .await
        )
        .len(),
        100
    );
    assert!(matches!(
        run(&t, |r| r.start = StartAt::Offset {
            partition: 7,
            offset: 0
        })
        .await
        .as_slice(),
        [ReadEvent::Error(Error::NotFound { .. })]
    ));
}

#[tokio::test]
async fn from_timestamp_and_future() {
    let t = unique("ts");
    let base = seed_100(&t).await;
    assert_eq!(
        offsets(&run(&t, |r| r.start = StartAt::Timestamp(base + 50_000)).await).first(),
        Some(&49)
    );
    assert_eq!(
        offsets(&run(&t, |r| r.start = StartAt::Timestamp(0)).await).len(),
        100
    );
    assert_eq!(
        run(&t, |r| r.start = StartAt::Timestamp(i64::MAX / 2)).await,
        vec![ReadEvent::Finished {
            scanned: 0,
            matched: 0
        }]
    );
}

#[tokio::test]
async fn filter_scans_and_counts() {
    let t = unique("flt");
    seed_100(&t).await;
    let ev = run(&t, |r| r.filter = Some("beta".into())).await;
    assert_eq!(records(&ev).len(), 50);
    assert!(records(&ev).iter().all(|r| r.offset % 2 == 1));
    assert_eq!(
        ev.last(),
        Some(&ReadEvent::Finished {
            scanned: 100,
            matched: 50
        })
    );
}

#[tokio::test]
async fn filter_pages_by_matches() {
    let t = unique("fltp");
    seed_100(&t).await;
    let ev = run(&t, |r| {
        r.filter = Some("beta".into());
        r.page_size = 10;
    })
    .await;
    assert_eq!(records(&ev).len(), 10);
    assert!(matches!(
        ev.last(),
        Some(ReadEvent::PageEnd {
            matched: 10,
            scanned: 20,
            ..
        })
    ));
}

#[tokio::test]
async fn follow_delivers_new_messages_after_catch_up() {
    let t = unique("follow");
    seed_100(&t).await;
    let mut req = ReadRequest::new(&t);
    req.start = StartAt::LastN(1);
    req.follow = true;
    let mut s = cluster().await.read(req, Decoder::Auto);
    assert!(matches!(next(&mut s).await, Some(ReadEvent::Record(r)) if r.offset == 99));
    assert_eq!(next(&mut s).await, Some(ReadEvent::CaughtUp));
    produce(&t, 0, None, Some(b"fresh"), None);
    flush();
    assert!(matches!(next(&mut s).await, Some(ReadEvent::Record(r)) if r.offset == 100));
}

#[tokio::test]
async fn protobuf_topic_is_decoded_and_filterable() {
    // 3 сообщения shop.v1.Order с customer = user-1..3
    let t = unique("pb");
    seed_orders(&t).await;
    let s = SchemaSet::load(&[fixtures().join("proto")]).unwrap();
    let d = s
        .decoder_for(&DecoderChoice::Protobuf {
            message_type: "shop.v1.Order".into(),
        })
        .unwrap();
    let mut req = ReadRequest::new(&t);
    req.filter = Some("USER-2".into());
    let ev = collect(cluster().await.read(req, d)).await;
    assert_eq!(records(&ev).len(), 1);
    assert!(matches!(&records(&ev)[0].value, Decoded::Json(v) if v["customer"] == "user-2"));
    assert_eq!(
        ev.last(),
        Some(&ReadEvent::Finished {
            scanned: 3,
            matched: 1
        })
    );
}

// Исправления задачи 8.

#[tokio::test]
async fn transaction_marker_at_end_still_finishes() {
    let t = unique("txn");
    create_topic(&t, 1).await;
    produce_transactional(&t, 0, &[b"a", b"b", b"c"]);
    let started = Instant::now();
    let ev = run(&t, |_| {}).await;
    assert_eq!(offsets(&ev), vec![0, 1, 2]);
    assert_eq!(
        ev.last(),
        Some(&ReadEvent::Finished {
            scanned: 3,
            matched: 3
        })
    );
    assert!(started.elapsed() < Duration::from_secs(5));
}

#[tokio::test]
async fn page_end_reports_real_next_of_finished_partition() {
    // Партиция 0 кончается маркером транзакции и дочитывается по EOF:
    // её `next` — смещение после последней записи, а не верхняя граница.
    // Партиция 1 занимает несколько выборок по 1 МБ, так что EOF партиции 0
    // приходит раньше, чем заполнится первая страница.
    let t = unique("txnpage");
    create_topic(&t, 2).await;
    produce_transactional(&t, 0, &[b"a", b"b", b"c"]);
    let value = vec![b'y'; 1024];
    for _ in 0..3000 {
        produce(&t, 1, None, Some(&value), None);
    }
    flush();
    let c = cluster().await;
    let mut req = ReadRequest::new(&t);
    req.page_size = 2500;
    let mut seen = std::collections::BTreeSet::new();
    loop {
        let ev = collect(c.read(req.clone(), Decoder::Auto)).await;
        for r in records(&ev) {
            assert!(seen.insert((r.partition, r.offset)), "повтор {r:?}");
        }
        match ev.last().unwrap() {
            ReadEvent::PageEnd { next, .. } => {
                for &(p, o) in next {
                    let last = seen
                        .iter()
                        .filter(|(sp, _)| *sp == p)
                        .map(|(_, so)| *so)
                        .max();
                    assert_eq!(o, last.map_or(0, |l| l + 1), "partition {p}: {next:?}");
                }
                req.start = StartAt::Positions(next.clone());
            }
            ReadEvent::Finished { .. } => break,
            other => panic!("{other:?}"),
        }
    }
    assert_eq!(seen.len(), 3003);
}

#[tokio::test]
async fn position_below_log_start_continues_from_new_start() {
    // Пока читатель стоит на заполненном канале, начало журнала уходит вперёд:
    // чтение продолжается с нового начала, а не прыгает в конец.
    let t = unique("trunc");
    create_topic(&t, 1).await;
    let value = vec![b'x'; 10 * 1024];
    for _ in 0..3000 {
        produce(&t, 0, None, Some(&value), None);
    }
    flush();
    let mut req = ReadRequest::new(&t);
    req.page_size = 100_000;
    let mut s = cluster().await.read(req, Decoder::Auto);
    assert!(matches!(next(&mut s).await, Some(ReadEvent::Record(r)) if r.offset == 0));
    tokio::time::sleep(Duration::from_secs(1)).await;
    delete_records(&t, 0, 2500).await;
    let ev = collect(s).await;
    let offs = offsets(&ev);
    assert!(offs.windows(2).all(|w| w[0] < w[1]));
    assert!(offs.contains(&2500), "нет записи 2500");
    assert_eq!(offs.last(), Some(&2999));
    assert!(
        matches!(ev.last(), Some(ReadEvent::Finished { .. })),
        "{:?}",
        ev.last()
    );
}

#[tokio::test]
async fn zero_page_size_is_one() {
    let t = unique("page0");
    seed_100(&t).await;
    let ev = run(&t, |r| r.page_size = 0).await;
    assert_eq!(offsets(&ev), vec![0]);
    assert_eq!(
        ev.last(),
        Some(&ReadEvent::PageEnd {
            next: vec![(0, 1)],
            scanned: 1,
            matched: 1
        })
    );
}

#[tokio::test]
async fn filtered_pages_resume_without_gaps_or_duplicates() {
    let t = unique("fltres");
    seed_100(&t).await;
    let c = cluster().await;
    let mut req = ReadRequest::new(&t);
    req.filter = Some("beta".into());
    req.page_size = 10;
    let mut seen = Vec::new();
    let mut pages = 0;
    loop {
        let ev = collect(c.read(req.clone(), Decoder::Auto)).await;
        seen.extend(offsets(&ev));
        pages += 1;
        match ev.last().unwrap() {
            ReadEvent::PageEnd {
                next,
                scanned,
                matched,
            } => {
                assert_eq!((*scanned, *matched), (20, 10));
                assert_eq!(next, &vec![(0, 20 * pages)]);
                req.start = StartAt::Positions(next.clone());
            }
            ReadEvent::Finished { scanned, matched } => {
                assert_eq!((*scanned, *matched), (20, 10));
                break;
            }
            other => panic!("{other:?}"),
        }
    }
    assert_eq!(pages, 5);
    assert_eq!(seen, (0..100).filter(|o| o % 2 == 1).collect::<Vec<i64>>());
}

#[tokio::test]
async fn whitespace_filter_is_no_filter() {
    let t = unique("fltws");
    seed_100(&t).await;
    let ev = run(&t, |r| r.filter = Some("  \t ".into())).await;
    assert_eq!(records(&ev).len(), 100);
    assert_eq!(
        ev.last(),
        Some(&ReadEvent::Finished {
            scanned: 100,
            matched: 100
        })
    );
}

#[tokio::test]
async fn missing_partition_yields_not_found() {
    let t = unique("nopart");
    create_topic(&t, 2).await;
    let ev = run(&t, |r| r.partitions = Partitions::One(5)).await;
    assert!(matches!(
        ev.as_slice(),
        [ReadEvent::Error(Error::NotFound { .. })]
    ));
}

#[tokio::test]
async fn positions_outside_request_are_ignored() {
    let t = unique("posign");
    create_topic(&t, 2).await;
    for p in 0..2 {
        for i in 0..4u8 {
            produce(&t, p, None, Some(&[i]), None);
        }
    }
    flush();
    let ev = run(&t, |r| {
        r.partitions = Partitions::One(1);
        r.start = StartAt::Positions(vec![(0, 0), (1, 2), (9, 0)]);
    })
    .await;
    let got: Vec<(i32, i64)> = records(&ev)
        .iter()
        .map(|r| (r.partition, r.offset))
        .collect();
    assert_eq!(got, vec![(1, 2), (1, 3)]);
    assert_eq!(
        ev.last(),
        Some(&ReadEvent::Finished {
            scanned: 2,
            matched: 2
        })
    );
}

#[tokio::test]
async fn dropping_following_stream_stops_reader() {
    let t = unique("followdrop");
    seed_100(&t).await;
    let c = cluster().await;
    let before = active_readers();
    let mut req = ReadRequest::new(&t);
    req.start = StartAt::LastN(1);
    req.follow = true;
    let mut s = c.read(req, Decoder::Auto);
    assert!(matches!(next(&mut s).await, Some(ReadEvent::Record(_))));
    assert_eq!(next(&mut s).await, Some(ReadEvent::CaughtUp));
    drop(s);
    let deadline = Instant::now() + Duration::from_secs(3);
    while active_readers() > before {
        assert!(
            Instant::now() < deadline,
            "поток слежения не завершился за 3 с"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

// Финальное исправление 1: ошибка одного брокера не обрывает чтение.

/// Кластер, в списке адресов которого первым стоит мёртвый адрес.
async fn cluster_with_dead_bootstrap() -> kafka_explorer_core::Cluster {
    let mut p = profile();
    p.bootstrap_servers = format!("127.0.0.1:1,{}", bootstrap());
    kafka_explorer_core::Cluster::connect(&p, None)
        .await
        .expect("подключение через живой адрес")
}

#[tokio::test]
async fn dead_bootstrap_entry_does_not_end_reads() {
    let t = unique("deadbs");
    create_topic(&t, 3).await;
    for i in 0..30u8 {
        produce(&t, (i % 3) as i32, None, Some(&[i]), None);
    }
    flush();
    let c = cluster_with_dead_bootstrap().await;
    for round in 0..10 {
        let ev = collect(c.read(ReadRequest::new(&t), Decoder::Auto)).await;
        assert_eq!(
            ev.last(),
            Some(&ReadEvent::Finished {
                scanned: 30,
                matched: 30
            }),
            "чтение {round}"
        );
        assert_eq!(records(&ev).len(), 30, "чтение {round}");
    }
}

#[tokio::test]
async fn dead_bootstrap_entry_does_not_end_follow() {
    let t = unique("deadbsf");
    seed_100(&t).await;
    let c = cluster_with_dead_bootstrap().await;
    let mut req = ReadRequest::new(&t);
    req.start = StartAt::LastN(1);
    req.follow = true;
    let mut s = c.read(req, Decoder::Auto);
    assert!(matches!(next(&mut s).await, Some(ReadEvent::Record(r)) if r.offset == 99));
    assert_eq!(next(&mut s).await, Some(ReadEvent::CaughtUp));
    // Дать мёртвому адресу время сообщить об ошибке соединения.
    tokio::time::sleep(Duration::from_secs(2)).await;
    produce(&t, 0, None, Some(b"fresh"), None);
    flush();
    assert!(
        matches!(next(&mut s).await, Some(ReadEvent::Record(r)) if r.offset == 100),
        "свежее сообщение после CaughtUp"
    );
}
