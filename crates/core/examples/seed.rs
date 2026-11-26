//! Demo data for trying the application by hand:
//! `cargo run -p kafka-explorer-core --example seed -- [bootstrap]`.
//!
//! Creates, when missing, and fills:
//! - `demo-json`: 3 partitions, 1 000 JSON orders with keys and headers;
//! - `demo-orders`: 1 partition, 100 `shop.v1.Order` (schemas in `tests/fixtures/proto`);
//! - `demo-big`: 3 partitions, 1 000 000 messages of about 200 bytes;
//! - `demo-huge`: 1 partition, two large JSON values: 15 000 small objects
//!   with Cyrillic strings (about 620 KiB, for the tree and paging) and one
//!   object with a 200 000-character string (one long line, about 195 KiB);
//! - `demo-wide`: 40 empty partitions (the partitions table scrolls).
//!
//! Then commits offsets of the group `demo-group` on `demo-json`. A topic that
//! already exists is not filled again; `demo-json` gets one more message
//! instead, so a second run shows up in a followed read.
//!
//! Only examples and tests may produce, administer topics or commit offsets.

use std::path::Path;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use prost_reflect::prost::Message as _;
use prost_reflect::{DescriptorPool, DynamicMessage};
use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
use rdkafka::client::DefaultClientContext;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, CommitMode, Consumer};
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::message::{Header, OwnedHeaders};
use rdkafka::producer::{BaseProducer, BaseRecord, Producer};
use rdkafka::{Offset, TopicPartitionList};

const TIMEOUT: Duration = Duration::from_secs(10);
const JSON_COUNT: i64 = 1_000;
const ORDER_COUNT: i64 = 100;
const BIG_COUNT: i64 = 1_000_000;
const HUGE_TOPIC: &str = "demo-huge";
/// Objects in the first value of `demo-huge`.
const HUGE_ROWS: i64 = 15_000;
/// Characters of the string in the second value of `demo-huge`.
const HUGE_BLOB_CHARS: usize = 200_000;
const WIDE_TOPIC: &str = "demo-wide";
const WIDE_PARTITIONS: i32 = 40;
const GROUP: &str = "demo-group";
/// Committed offset of `demo-group` in every partition of `demo-json`.
const GROUP_OFFSET: i64 = 200;

fn config(bootstrap: &str) -> ClientConfig {
    let mut c = ClientConfig::new();
    c.set("bootstrap.servers", bootstrap);
    c
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as i64)
}

/// Creates `name` unless it exists; `true` when it was created now.
async fn ensure_topic(admin: &AdminClient<DefaultClientContext>, name: &str, parts: i32) -> bool {
    let topic = NewTopic::new(name, parts, TopicReplication::Fixed(1));
    let opts = AdminOptions::new().request_timeout(Some(TIMEOUT));
    let results = admin
        .create_topics([&topic], &opts)
        .await
        .expect("create_topics");
    match results.into_iter().next().expect("one result") {
        Ok(_) => true,
        Err((_, RDKafkaErrorCode::TopicAlreadyExists)) => false,
        Err((t, e)) => panic!("cannot create {t}: {e}"),
    }
}

/// Sends, waiting for room in the producer queue when it is full.
fn send(p: &BaseProducer, mut record: BaseRecord<'_, str, [u8]>) {
    loop {
        match p.send(record) {
            Ok(()) => return,
            Err((KafkaError::MessageProduction(RDKafkaErrorCode::QueueFull), r)) => {
                record = r;
                p.poll(Duration::from_millis(50));
            }
            Err((e, _)) => panic!("send: {e}"),
        }
    }
}

fn json_order(i: i64) -> String {
    let status = ["new", "paid", "shipped"][(i % 3) as usize];
    let note = if i == 777 {
        r#","note":"needle: позвонить перед доставкой""#
    } else {
        ""
    };
    format!(
        r#"{{"id":{i},"customer":"user-{}","status":"{status}","amount":{{"currency":"RUB","units":{}}},"items":[{{"sku":"SKU-{}","qty":{}}}],"created_at":"2026-11-26T10:{:02}:{:02}Z"{note}}}"#,
        i % 50,
        100 + i * 7 % 900,
        i % 30,
        1 + i % 4,
        i / 60 % 60,
        i % 60,
    )
}

fn fill_json(p: &BaseProducer, from: i64, to: i64) {
    for i in from..to {
        let key = format!("order-{i}");
        let value = json_order(i);
        let headers = OwnedHeaders::new()
            .insert(Header {
                key: "source",
                value: Some("seed"),
            })
            .insert(Header {
                key: "trace-id",
                value: Some(&format!("{:016x}", i * 7919)),
            });
        send(
            p,
            BaseRecord::to("demo-json")
                .partition((i % 3) as i32)
                .key(key.as_str())
                .payload(value.as_bytes())
                .headers(headers),
        );
    }
}

fn fill_orders(p: &BaseProducer) {
    let proto = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/proto");
    let mut compiler = protox::Compiler::new([proto]).expect("proto folder");
    compiler.include_imports(true);
    compiler
        .open_files(["shop/order.proto"])
        .expect("compile shop/order.proto");
    let pool: DescriptorPool = compiler.descriptor_pool();
    let desc = pool
        .get_message_by_name("shop.v1.Order")
        .expect("shop.v1.Order");
    let base_s = now_ms() / 1000 - 3600;
    for i in 1..=ORDER_COUNT {
        let status = if i % 2 == 0 {
            "STATUS_PAID"
        } else {
            "STATUS_UNSPECIFIED"
        };
        let json = format!(
            r#"{{"id":{i},"customer":"user-{i}","status":"{status}",
               "total":{{"currency":"RUB","units":{}}},
               "created_at":"{}","blob":"AAEC"}}"#,
            100 * i,
            chrono_like(base_s + i * 30)
        );
        let mut de = serde_json::Deserializer::from_str(&json);
        let bytes = DynamicMessage::deserialize(desc.clone(), &mut de)
            .expect("order json")
            .encode_to_vec();
        let key = format!("order-{i}");
        send(
            p,
            BaseRecord::to("demo-orders")
                .partition(0)
                .key(key.as_str())
                .payload(bytes.as_slice()),
        );
    }
}

/// RFC 3339 UTC time for whole seconds since the epoch.
fn chrono_like(secs: i64) -> String {
    let days = secs.div_euclid(86_400);
    let rem = secs.rem_euclid(86_400);
    // Civil date from days since 1970-01-01 (H. Hinnant's algorithm).
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + i64::from(m <= 2);
    format!(
        "{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}Z",
        rem / 3600,
        rem / 60 % 60,
        rem % 60
    )
}

fn fill_big(p: &BaseProducer) {
    let pad = "x".repeat(160);
    for i in 0..BIG_COUNT {
        let value = format!(r#"{{"n":{i:08},"pad":"{pad}"}}"#);
        let key = format!("k{}", i % 1000);
        send(
            p,
            BaseRecord::to("demo-big")
                .partition((i % 3) as i32)
                .key(key.as_str())
                .payload(value.as_bytes()),
        );
        if i % 100_000 == 0 {
            println!("demo-big: {i}");
        }
    }
}

/// The values of `demo-huge`, in order.
fn huge_values() -> [String; 2] {
    let rows: Vec<String> = (0..HUGE_ROWS)
        .map(|n| format!(r#"{{"n": {n}, "text": "строка {n}"}}"#))
        .collect();
    let many = format!(r#"{{"id": 1, "rows": [{}]}}"#, rows.join(", "));
    let blob = format!(
        r#"{{"id": 1, "blob": "{}", "end": "END"}}"#,
        "x".repeat(HUGE_BLOB_CHARS)
    );
    [many, blob]
}

fn fill_huge(p: &BaseProducer) {
    for value in huge_values() {
        send(
            p,
            BaseRecord::to(HUGE_TOPIC)
                .partition(0)
                .payload(value.as_bytes()),
        );
    }
}

fn commit_group(bootstrap: &str) {
    let mut c = config(bootstrap);
    c.set("group.id", GROUP);
    c.set("enable.auto.commit", "false");
    let consumer: BaseConsumer = c.create().expect("consumer");
    let mut tpl = TopicPartitionList::new();
    for p in 0..3 {
        tpl.add_partition_offset("demo-json", p, Offset::Offset(GROUP_OFFSET))
            .expect("offset");
    }
    consumer.commit(&tpl, CommitMode::Sync).expect("commit");
}

#[tokio::main]
async fn main() {
    let bootstrap = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "localhost:9092".to_string());
    let admin: AdminClient<DefaultClientContext> = config(&bootstrap).create().expect("admin");
    let mut pc = config(&bootstrap);
    pc.set("linger.ms", "20");
    pc.set("queue.buffering.max.messages", "200000");
    let producer: BaseProducer = pc.create().expect("producer");

    if ensure_topic(&admin, "demo-json", 3).await {
        fill_json(&producer, 0, JSON_COUNT);
        println!("demo-json: {JSON_COUNT} messages");
    } else {
        let i = JSON_COUNT + now_ms() % 1_000_000;
        fill_json(&producer, i, i + 1);
        println!("demo-json exists: one more message, order-{i}");
    }
    if ensure_topic(&admin, "demo-orders", 1).await {
        fill_orders(&producer);
        println!("demo-orders: {ORDER_COUNT} messages");
    }
    if ensure_topic(&admin, "demo-big", 3).await {
        fill_big(&producer);
        println!("demo-big: {BIG_COUNT} messages");
    }
    if ensure_topic(&admin, HUGE_TOPIC, 1).await {
        fill_huge(&producer);
        println!("{HUGE_TOPIC}: 2 messages");
    }
    if ensure_topic(&admin, WIDE_TOPIC, WIDE_PARTITIONS).await {
        println!("{WIDE_TOPIC}: {WIDE_PARTITIONS} empty partitions");
    }
    producer
        .flush(Duration::from_secs(120))
        .expect("flush producer");
    commit_group(&bootstrap);
    println!("{GROUP}: committed offset {GROUP_OFFSET} on demo-json");
}
