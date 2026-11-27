#![cfg(feature = "integration")]
//! Stopping the reader when the event stream is dropped. The reader-thread counter
//! is process-wide, so these tests live in a separate binary and run
//! strictly one at a time: no other readers are started in this process.

mod common;

use std::time::{Duration, Instant};

use common::*;
use kafka_explorer_core::{Decoder, ReadEvent, ReadRequest, StartAt, active_readers};

/// The binary's tests run one at a time.
static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

#[tokio::test]
async fn dropping_stream_stops_reader() {
    let _serial = SERIAL.lock().await;
    let before = active_readers();
    assert_eq!(before, 0, "no other readers in this binary");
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
    drop(s); // the test must not hang on exit
    let deadline = Instant::now() + Duration::from_secs(3);
    while active_readers() > before {
        assert!(
            Instant::now() < deadline,
            "the reader thread did not finish within 3 s"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test]
async fn dropping_following_stream_stops_reader() {
    let _serial = SERIAL.lock().await;
    let before = active_readers();
    assert_eq!(before, 0, "no other readers in this binary");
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
            "the follow thread did not finish within 3 s"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}
