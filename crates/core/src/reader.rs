//! Чтение топика потоком событий: с заданной позиции, страницами, с остановкой.
//! Потребитель работает только через `assign`: ни подписок, ни фиксации смещений.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::error::KafkaError;
use rdkafka::message::{BorrowedMessage, Headers, Message};
use rdkafka::{Offset, TopicPartitionList};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;

use crate::cluster::{Cluster, READER_GROUP, partition_ids};
use crate::decode::{Decoded, Decoder, matches_filter};
use crate::error::{Error, OP_TIMEOUT, Result};

/// Ёмкость канала событий: больше этого читатель не держит в памяти.
const CHANNEL_CAPACITY: usize = 256;
/// Таймаут одного `poll`.
const POLL_INTERVAL: Duration = Duration::from_millis(100);
/// Как часто (в просмотренных сообщениях) отправляется `Progress`.
const PROGRESS_EVERY: u64 = 1000;
/// Размер страницы по умолчанию.
const DEFAULT_PAGE_SIZE: usize = 500;

/// Число работающих потоков чтения.
pub(crate) static ACTIVE_READERS: AtomicUsize = AtomicUsize::new(0);

/// Число работающих потоков чтения (для тестов).
#[doc(hidden)]
pub fn active_readers() -> usize {
    ACTIVE_READERS.load(Ordering::SeqCst)
}

/// Учитывает поток в `ACTIVE_READERS` до его выхода, в том числе при панике.
struct ActiveGuard;

impl ActiveGuard {
    fn enter() -> Self {
        ACTIVE_READERS.fetch_add(1, Ordering::SeqCst);
        ActiveGuard
    }
}

impl Drop for ActiveGuard {
    fn drop(&mut self) {
        ACTIVE_READERS.fetch_sub(1, Ordering::SeqCst);
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum StartAt {
    Beginning,
    LastN(u64),
    Offset {
        partition: i32,
        offset: i64,
    },
    /// Миллисекунды Unix.
    Timestamp(i64),
    /// Продолжение: (партиция, следующее смещение).
    Positions(Vec<(i32, i64)>),
}

#[derive(Debug, Clone, PartialEq)]
pub enum Partitions {
    All,
    One(i32),
}

#[derive(Debug, Clone, PartialEq)]
pub struct ReadRequest {
    pub topic: String,
    pub start: StartAt,
    pub partitions: Partitions,
    pub page_size: usize,
    pub filter: Option<String>,
    pub follow: bool,
}

impl ReadRequest {
    pub fn new(topic: impl Into<String>) -> Self {
        ReadRequest {
            topic: topic.into(),
            start: StartAt::Beginning,
            partitions: Partitions::All,
            page_size: DEFAULT_PAGE_SIZE,
            filter: None,
            follow: false,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct Record {
    pub partition: i32,
    pub offset: i64,
    pub timestamp_ms: Option<i64>,
    pub key: Option<Vec<u8>>,
    pub headers: Vec<(String, Vec<u8>)>,
    pub value_size: usize,
    pub value: Decoded,
}

impl Record {
    /// Оценка занимаемой памяти: сама запись, ключ, заголовки и значение.
    pub fn approx_bytes(&self) -> usize {
        let key = self.key.as_ref().map_or(0, Vec::len);
        let headers: usize = self
            .headers
            .iter()
            .map(|(k, v)| std::mem::size_of::<(String, Vec<u8>)>() + k.len() + v.len())
            .sum();
        std::mem::size_of::<Record>() - std::mem::size_of::<Decoded>()
            + key
            + headers
            + self.value.approx_bytes()
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum ReadEvent {
    Record(Record),
    Progress {
        scanned: u64,
        matched: u64,
    },
    PageEnd {
        next: Vec<(i32, i64)>,
        scanned: u64,
        matched: u64,
    },
    CaughtUp,
    Finished {
        scanned: u64,
        matched: u64,
    },
    Error(Error),
}

impl Cluster {
    /// Читает топик в отдельном потоке. Уничтожение потока событий останавливает чтение.
    pub fn read(&self, req: ReadRequest, decoder: Decoder) -> ReceiverStream<ReadEvent> {
        let (tx, rx) = mpsc::channel(CHANNEL_CAPACITY);
        let cluster = self.clone();
        std::thread::spawn(move || {
            let _active = ActiveGuard::enter();
            let mut reader = match Reader::open(&cluster, &req) {
                Ok(reader) => reader,
                Err(e) => {
                    let _ = tx.blocking_send(ReadEvent::Error(e));
                    return;
                }
            };
            reader.run(&req, &decoder, &tx);
        });
        ReceiverStream::new(rx)
    }
}

/// Состояние одной партиции запроса.
struct PartitionState {
    id: i32,
    /// Верхняя граница, зафиксированная при открытии.
    end: i64,
    /// Следующее смещение к чтению.
    next: i64,
    done: bool,
}

struct Reader {
    consumer: BaseConsumer,
    topic: String,
    scan: Scan,
}

/// Позиции партиций запроса и счётчики.
struct Scan {
    parts: Vec<PartitionState>,
    scanned: u64,
    matched: u64,
}

/// Получатель событий уничтожен: чтение прекращается.
struct Stop;

impl Reader {
    /// Создаёт потребителя, вычисляет границы и назначает недочитанные партиции.
    fn open(cluster: &Cluster, req: &ReadRequest) -> Result<Reader> {
        if !matches!(req.start, StartAt::Beginning | StartAt::Positions(_)) {
            return Err(Error::Other {
                detail: "not implemented".into(),
            });
        }
        let consumer = cluster.consumer(
            READER_GROUP,
            &[
                ("queued.max.messages.kbytes", "8192"),
                ("queued.min.messages", "1000"),
            ],
        )?;
        let topic = req.topic.as_str();
        let ids = partition_ids(&consumer, topic)?;
        let ids = match req.partitions {
            Partitions::All => ids,
            Partitions::One(p) if ids.contains(&p) => vec![p],
            Partitions::One(p) => {
                return Err(Error::NotFound {
                    what: format!("партиция {p} топика {topic}"),
                });
            }
        };
        let mut parts = Vec::with_capacity(ids.len());
        let mut assignment = TopicPartitionList::new();
        for id in ids {
            let (low, high) = consumer.fetch_watermarks(topic, id, OP_TIMEOUT)?;
            let start = match &req.start {
                StartAt::Positions(v) => v
                    .iter()
                    .find(|(p, _)| *p == id)
                    .map_or(high, |&(_, o)| o.clamp(low, high)),
                _ => low,
            };
            let done = start >= high;
            if !done {
                assignment.add_partition_offset(topic, id, Offset::Offset(start))?;
            }
            parts.push(PartitionState {
                id,
                end: high,
                next: start,
                done,
            });
        }
        if assignment.count() > 0 {
            consumer.assign(&assignment)?;
        }
        Ok(Reader {
            consumer,
            topic: req.topic.clone(),
            scan: Scan {
                parts,
                scanned: 0,
                matched: 0,
            },
        })
    }

    fn run(&mut self, req: &ReadRequest, decoder: &Decoder, tx: &mpsc::Sender<ReadEvent>) {
        if let Ok(last) = self.pump(req, decoder, tx) {
            let _ = tx.blocking_send(last);
        }
    }

    /// Читает до последнего события (`PageEnd`, `Finished`, `Error`) и возвращает его;
    /// `Err(Stop)` — получатель уничтожен.
    fn pump(
        &mut self,
        req: &ReadRequest,
        decoder: &Decoder,
        tx: &mpsc::Sender<ReadEvent>,
    ) -> std::result::Result<ReadEvent, Stop> {
        let filter = req.filter.as_deref().filter(|f| !f.trim().is_empty());
        let mut last_message = Instant::now();
        loop {
            let scan = &self.scan;
            if scan.parts.iter().all(|p| p.done) {
                return Ok(ReadEvent::Finished {
                    scanned: scan.scanned,
                    matched: scan.matched,
                });
            }
            if scan.matched >= req.page_size as u64 {
                return Ok(scan.page_end());
            }
            if tx.is_closed() {
                return Err(Stop);
            }
            match self.consumer.poll(POLL_INTERVAL) {
                None | Some(Err(KafkaError::PartitionEOF(_))) => {
                    if last_message.elapsed() >= OP_TIMEOUT {
                        let detail = format!("нет сообщений {} с", OP_TIMEOUT.as_secs());
                        return Ok(ReadEvent::Error(Error::Timeout { detail }));
                    }
                }
                Some(Err(e)) => return Ok(ReadEvent::Error(e.into())),
                Some(Ok(message)) => {
                    last_message = Instant::now();
                    let Some(taken) = self.scan.take(&message, filter, decoder) else {
                        continue;
                    };
                    drop(message);
                    if let Some(record) = taken.record {
                        send(tx, ReadEvent::Record(record))?;
                    }
                    if let Some(id) = taken.finished
                        && let Err(e) = self.unassign(id)
                    {
                        return Ok(ReadEvent::Error(e.into()));
                    }
                    if self.scan.scanned % PROGRESS_EVERY == 0 {
                        send(
                            tx,
                            ReadEvent::Progress {
                                scanned: self.scan.scanned,
                                matched: self.scan.matched,
                            },
                        )?;
                    }
                }
            }
        }
    }

    /// Снимает дочитанную партицию с назначения.
    fn unassign(&self, id: i32) -> rdkafka::error::KafkaResult<()> {
        let mut tpl = TopicPartitionList::new();
        tpl.add_partition(&self.topic, id);
        self.consumer.incremental_unassign(&tpl)
    }
}

impl Scan {
    /// Учитывает сообщение недочитанной партиции запроса; прочие пропускаются.
    fn take(
        &mut self,
        message: &BorrowedMessage<'_>,
        filter: Option<&str>,
        decoder: &Decoder,
    ) -> Option<Taken> {
        let part = self
            .parts
            .iter_mut()
            .find(|p| p.id == message.partition() && !p.done)?;
        self.scanned += 1;
        part.next = message.offset() + 1;
        part.done = part.next >= part.end;
        let finished = part.done.then_some(part.id);
        let key = message.key();
        let payload = message.payload();
        let value = decoder.decode(payload);
        if let Some(f) = filter
            && !matches_filter(f, key, &value)
        {
            return Some(Taken {
                record: None,
                finished,
            });
        }
        self.matched += 1;
        let headers = message
            .headers()
            .map(|h| {
                h.iter()
                    .map(|h| {
                        (
                            h.key.to_string(),
                            h.value.map(<[u8]>::to_vec).unwrap_or_default(),
                        )
                    })
                    .collect()
            })
            .unwrap_or_default();
        Some(Taken {
            record: Some(Record {
                partition: message.partition(),
                offset: message.offset(),
                timestamp_ms: message.timestamp().to_millis(),
                key: key.map(<[u8]>::to_vec),
                headers,
                value_size: payload.map_or(0, <[u8]>::len),
                value,
            }),
            finished,
        })
    }

    fn page_end(&self) -> ReadEvent {
        ReadEvent::PageEnd {
            next: self
                .parts
                .iter()
                .map(|p| (p.id, if p.done { p.end } else { p.next }))
                .collect(),
            scanned: self.scanned,
            matched: self.matched,
        }
    }
}

/// Результат учёта одного сообщения.
struct Taken {
    /// Запись, если она совпала с фильтром.
    record: Option<Record>,
    /// Партиция, дочитанная этим сообщением.
    finished: Option<i32>,
}

/// Отправка с ожиданием места в канале; уничтоженный получатель останавливает чтение.
fn send(tx: &mpsc::Sender<ReadEvent>, event: ReadEvent) -> std::result::Result<(), Stop> {
    tx.blocking_send(event).map_err(|_| Stop)
}
