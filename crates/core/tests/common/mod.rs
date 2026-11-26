//! Общие помощники интеграционных тестов. Только здесь (и в `examples`)
//! разрешены продюсер, `AdminClient` и фиксация смещений.
#![allow(dead_code)]

use std::sync::OnceLock;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use kafka_explorer_core::{Cluster, Profile, Security};
use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
use rdkafka::client::DefaultClientContext;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, CommitMode, Consumer};
use rdkafka::producer::{BaseProducer, BaseRecord, Producer};
use rdkafka::{Offset, TopicPartitionList};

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
        .expect("брокер недоступен: запустите `docker compose up -d --wait`")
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
        r.unwrap_or_else(|(t, e)| panic!("не удалось создать топик {t}: {e}"));
    }
    // Дождаться появления топика в метаданных.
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
        panic!("топик {name} не появился в метаданных");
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
        .expect("flush продюсера");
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
