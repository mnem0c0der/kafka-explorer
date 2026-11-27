#![cfg(feature = "integration")]
//! Остановка читателя при уничтожении потока событий. Счётчик потоков чтения
//! общий для процесса, поэтому эти тесты живут в отдельном бинаре и идут
//! строго по одному: другие читатели в этом процессе не запускаются.

mod common;

use std::time::{Duration, Instant};

use common::*;
use kafka_explorer_core::{Decoder, ReadEvent, ReadRequest, StartAt, active_readers};

/// Тесты бинаря выполняются по одному.
static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

#[tokio::test]
async fn dropping_stream_stops_reader() {
    let _serial = SERIAL.lock().await;
    let before = active_readers();
    assert_eq!(before, 0, "в этом бинаре других читателей нет");
    let t = unique("drop");
    create_topic(&t, 1).await;
    for i in 0..2000u32 {
        produce(&t, 0, None, Some(&i.to_be_bytes()), None);
    }
    flush();
    let mut req = ReadRequest::new(&t);
    req.page_size = 100_000;
    let c = cluster().await;
    let mut s = c.read(req, Decoder::Auto);
    assert!(matches!(next(&mut s).await, Some(ReadEvent::Record(_))));
    drop(s); // тест не должен повиснуть на выходе
    let deadline = Instant::now() + Duration::from_secs(3);
    while active_readers() > before {
        assert!(
            Instant::now() < deadline,
            "поток чтения не завершился за 3 с"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test]
async fn dropping_following_stream_stops_reader() {
    let _serial = SERIAL.lock().await;
    let before = active_readers();
    assert_eq!(before, 0, "в этом бинаре других читателей нет");
    let t = unique("followdrop");
    seed_100(&t).await;
    let c = cluster().await;
    let mut req = ReadRequest::new(&t);
    req.start = StartAt::LastN(1);
    req.follow = true;
    let mut s = c.read(req, Decoder::Auto);
    assert!(matches!(
        next_data(&mut s).await,
        Some(ReadEvent::Record(_))
    ));
    assert_eq!(next_data(&mut s).await, Some(ReadEvent::CaughtUp));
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
