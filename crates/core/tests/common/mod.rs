//! Shared helpers of the integration tests. Only here (and in `examples`)
//! are the producer, `AdminClient` and offset commits allowed.
#![allow(dead_code)]

use std::path::{Path, PathBuf};
use std::sync::OnceLock;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use kafka_explorer_core::{Cluster, Profile, ReadEvent, Record, Security};
use prost_reflect::prost::Message;
use prost_reflect::{DescriptorPool, DynamicMessage};
use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
use rdkafka::client::DefaultClientContext;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, CommitMode, Consumer};
use rdkafka::producer::{BaseProducer, BaseRecord, Producer};
use rdkafka::{Offset, TopicPartitionList};
use tokio_stream::{Stream, StreamExt};

pub fn bootstrap() -> String {
    std::env::var("KAFKA_BOOTSTRAP").unwrap_or_else(|_| "localhost:9092".to_string())
}

pub fn profile() -> Profile {
    Profile {
        name: "test".into(),
        bootstrap_servers: bootstrap(),
        security: Security::Plaintext,
        sasl_mechanism: None,
        username: None,
        ca_file: None,
        extra: Default::default(),
        topic_decoders: Default::default(),
    }
}

pub async fn cluster() -> Cluster {
    Cluster::connect(&profile(), None)
        .await
        .expect("broker unavailable: run `docker compose up -d --wait`")
}

pub fn unique(prefix: &str) -> String {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    format!("{prefix}-{:x}-{:x}-{n}", std::process::id(), nanos)
}

pub fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}

fn base_config() -> ClientConfig {
    let mut c = ClientConfig::new();
    c.set("bootstrap.servers", bootstrap());
    c
}

pub async fn create_topic(name: &str, partitions: i32) {
    let admin: AdminClient<DefaultClientContext> = base_config().create().unwrap();
    let topic = NewTopic::new(name, partitions, TopicReplication::Fixed(1));
    let opts = AdminOptions::new().request_timeout(Some(Duration::from_secs(10)));
    let results = admin.create_topics([&topic], &opts).await.unwrap();
    for r in results {
        r.unwrap_or_else(|(t, e)| panic!("could not create topic {t}: {e}"));
    }
    // Wait for the topic to appear in the metadata.
    let name = name.to_string();
    tokio::task::spawn_blocking(move || {
        let c: BaseConsumer = base_config().create().unwrap();
        for _ in 0..50 {
            if let Ok(md) = c.fetch_metadata(Some(&name), Duration::from_secs(5))
                && md.topics().iter().any(|t| {
                    t.name() == name
                        && t.error().is_none()
                        && t.partitions().len() as i32 == partitions
                })
            {
                return;
            }
            std::thread::sleep(Duration::from_millis(100));
        }
        panic!("topic {name} did not appear in the metadata");
    })
    .await
    .unwrap();
}

fn producer() -> &'static BaseProducer {
    static P: OnceLock<BaseProducer> = OnceLock::new();
    P.get_or_init(|| {
        let mut c = base_config();
        c.set("linger.ms", "0");
        c.create().unwrap()
    })
}

pub fn produce(
    topic: &str,
    partition: i32,
    key: Option<&[u8]>,
    value: Option<&[u8]>,
    timestamp_ms: Option<i64>,
) {
    let mut record: BaseRecord<[u8], [u8]> = BaseRecord::to(topic).partition(partition);
    if let Some(k) = key {
        record = record.key(k);
    }
    if let Some(v) = value {
        record = record.payload(v);
    }
    if let Some(ts) = timestamp_ms {
        record = record.timestamp(ts);
    }
    let p = producer();
    p.send(record).map_err(|(e, _)| e).expect("send");
    p.poll(Duration::ZERO);
}

pub fn flush() {
    producer()
        .flush(Duration::from_secs(10))
        .expect("producer flush");
}

/// Writes values to a partition in one committed transaction: the last
/// offset of the partition becomes the commit marker, not a record.
pub fn produce_transactional(topic: &str, partition: i32, values: &[&[u8]]) {
    let mut c = base_config();
    c.set("transactional.id", unique("tx"));
    let p: BaseProducer = c.create().unwrap();
    let timeout = Duration::from_secs(10);
    p.init_transactions(timeout).expect("init_transactions");
    p.begin_transaction().expect("begin_transaction");
    for v in values {
        let record: BaseRecord<[u8], [u8]> = BaseRecord::to(topic).partition(partition).payload(v);
        p.send(record).map_err(|(e, _)| e).expect("send");
    }
    p.commit_transaction(timeout).expect("commit_transaction");
}

/// Deletes the partition's records below `before`: the log start moves forward.
pub async fn delete_records(topic: &str, partition: i32, before: i64) {
    let admin: AdminClient<DefaultClientContext> = base_config().create().unwrap();
    let mut tpl = TopicPartitionList::new();
    tpl.add_partition_offset(topic, partition, Offset::Offset(before))
        .unwrap();
    let opts = AdminOptions::new().request_timeout(Some(Duration::from_secs(10)));
    let result = admin
        .delete_records(&tpl, &opts)
        .await
        .expect("delete_records");
    for e in result.elements() {
        e.error().expect("partition delete_records");
    }
}

/// A topic with one partition and 100 messages: `alpha-{i}` for even `i`,
/// `BETA-{i}` for odd `i`, time `base + 1000 * (i + 1)`. Returns `base`.
pub async fn seed_100(topic: &str) -> i64 {
    create_topic(topic, 1).await;
    let base = now_ms() - 200_000;
    for i in 0..100i64 {
        let value = if i % 2 == 0 {
            format!("alpha-{i}")
        } else {
            format!("BETA-{i}")
        };
        produce(
            topic,
            0,
            None,
            Some(value.as_bytes()),
            Some(base + 1000 * (i + 1)),
        );
    }
    flush();
    base
}

pub fn fixtures() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures")
}

/// A topic with one partition and three `shop.v1.Order`s with `customer` = `user-1..3`.
pub async fn seed_orders(topic: &str) {
    create_topic(topic, 1).await;
    let mut compiler = protox::Compiler::new([fixtures().join("proto")]).unwrap();
    compiler.include_imports(true);
    compiler
        .open_files(["shop/order.proto"])
        .expect("compiling fixtures/proto");
    let pool: DescriptorPool = compiler.descriptor_pool();
    let desc = pool.get_message_by_name("shop.v1.Order").unwrap();
    for i in 1..=3 {
        let json = format!(
            r#"{{"id":{i},"customer":"user-{i}","status":"STATUS_PAID",
              "total":{{"currency":"RUB","units":{}}}}}"#,
            100 * i
        );
        let mut de = serde_json::Deserializer::from_str(&json);
        let bytes = DynamicMessage::deserialize(desc.clone(), &mut de)
            .unwrap()
            .encode_to_vec();
        produce(topic, 0, None, Some(&bytes), None);
    }
    flush();
}

pub fn commit(group: &str, topic: &str, offsets: &[(i32, i64)]) {
    let mut c = base_config();
    c.set("group.id", group);
    c.set("enable.auto.commit", "false");
    let consumer: BaseConsumer = c.create().unwrap();
    let mut tpl = TopicPartitionList::new();
    for (p, o) in offsets {
        tpl.add_partition_offset(topic, *p, Offset::Offset(*o))
            .unwrap();
    }
    consumer.commit(&tpl, CommitMode::Sync).expect("commit");
}

/// The stream's next event; panics if there is none for over 10 s.
pub async fn next<S: Stream<Item = ReadEvent> + Unpin>(stream: &mut S) -> Option<ReadEvent> {
    tokio::time::timeout(Duration::from_secs(10), stream.next())
        .await
        .expect("no event for over 10 s")
}

/// As `next`, skipping `Progress`: for tests about records and the read's
/// stages, where counts may come in between (in follow mode they are sent
/// before `CaughtUp` and whenever the stream goes quiet).
pub async fn next_data<S: Stream<Item = ReadEvent> + Unpin>(stream: &mut S) -> Option<ReadEvent> {
    loop {
        match next(stream).await {
            Some(ReadEvent::Progress { .. }) => continue,
            other => return other,
        }
    }
}

/// Events up to and including `PageEnd`, `Finished` or `Error` (or to the end of the stream);
/// overall timeout 20 s.
pub async fn collect<S: Stream<Item = ReadEvent> + Unpin>(mut stream: S) -> Vec<ReadEvent> {
    let run = async {
        let mut events = Vec::new();
        while let Some(ev) = stream.next().await {
            let last = matches!(
                ev,
                ReadEvent::PageEnd { .. } | ReadEvent::Finished { .. } | ReadEvent::Error(_)
            );
            events.push(ev);
            if last {
                break;
            }
        }
        events
    };
    tokio::time::timeout(Duration::from_secs(20), run)
        .await
        .expect("read did not finish within 20 s")
}

/// Records among the events, in order.
pub fn records(events: &[ReadEvent]) -> Vec<&Record> {
    events
        .iter()
        .filter_map(|e| match e {
            ReadEvent::Record(r) => Some(r),
            _ => None,
        })
        .collect()
}
