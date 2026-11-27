//! Reading a topic as an event stream: from a given position, in pages, with a stop.
//! The consumer works only through `assign`: no subscriptions, no offset commits.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::message::{BorrowedMessage, Headers, Message};
use rdkafka::{Offset, TopicPartitionList};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;

use crate::cluster::{Cluster, READER_GROUP, partition_ids, remaining};
use crate::decode::{Decoded, Decoder, matches_filter};
use crate::error::{Error, OP_TIMEOUT, Result};
use crate::text;

/// Capacity of the event channel: the reader holds no more than this in memory.
const CHANNEL_CAPACITY: usize = 256;
/// Timeout of one `poll`.
const POLL_INTERVAL: Duration = Duration::from_millis(100);
/// How often (in scanned messages) `Progress` is sent.
const PROGRESS_EVERY: u64 = 1000;
/// Default page size.
const DEFAULT_PAGE_SIZE: usize = 500;

/// Number of running reader threads.
pub(crate) static ACTIVE_READERS: AtomicUsize = AtomicUsize::new(0);

/// Number of running reader threads (for tests).
#[doc(hidden)]
pub fn active_readers() -> usize {
    ACTIVE_READERS.load(Ordering::SeqCst)
}

/// Counts the thread in `ACTIVE_READERS` until it exits, including on panic.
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
    /// Unix milliseconds.
    Timestamp(i64),
    /// Continuation: (partition, next offset).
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
    /// Estimate of the memory taken: the record itself, key, headers and value.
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
    /// Reads a topic on a separate thread. Dropping the event stream stops the read.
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

/// State of one partition of the request.
struct PartitionState {
    id: i32,
    /// Upper bound, fixed at open time.
    end: i64,
    /// Next offset to read.
    next: i64,
    done: bool,
}

struct Reader {
    consumer: BaseConsumer,
    topic: String,
    /// Follow mode: partitions that are fully read stay assigned.
    follow: bool,
    scan: Scan,
}

/// Partition positions of the request and counters.
struct Scan {
    parts: Vec<PartitionState>,
    scanned: u64,
    matched: u64,
}

/// The event receiver is dropped: reading stops.
struct Stop;

impl Reader {
    /// Creates the consumer, computes the bounds and start positions, and assigns the partitions:
    /// the not yet fully read ones, or all of them in follow mode.
    fn open(cluster: &Cluster, req: &ReadRequest) -> Result<Reader> {
        let consumer = cluster.consumer(
            READER_GROUP,
            &[
                ("queued.max.messages.kbytes", "8192"),
                ("queued.min.messages", "1000"),
                // The end of a partition is visible even when the last offsets are not
                // records (transaction markers, aborted batches).
                ("enable.partition.eof", "true"),
                // A position below the log start continues from the new start.
                ("auto.offset.reset", "earliest"),
            ],
        )?;
        let topic = req.topic.as_str();
        let ids = partition_ids(&consumer, topic)?;
        let wanted = match (&req.start, &req.partitions) {
            (StartAt::Offset { partition, .. }, _) | (_, Partitions::One(partition)) => {
                Some(*partition)
            }
            (_, Partitions::All) => None,
        };
        let ids = match wanted {
            None => ids,
            Some(p) if ids.contains(&p) => vec![p],
            Some(p) => {
                return Err(Error::NotFound {
                    what: text::partition_of_topic(p, topic),
                });
            }
        };
        // One overall deadline for the bounds of all partitions and the time lookup.
        let deadline = Instant::now() + OP_TIMEOUT;
        let mut bounds = Vec::with_capacity(ids.len());
        for &id in &ids {
            let left = remaining(deadline, text::OP_PARTITION_BOUNDS)?;
            let (low, high) = consumer.fetch_watermarks(topic, id, left)?;
            bounds.push((id, low, high));
        }
        let by_time = match req.start {
            StartAt::Timestamp(ms) if ms > 0 => {
                let left = remaining(deadline, text::OP_OFFSETS_FOR_TIME)?;
                Some(offsets_for_time(&consumer, topic, &ids, ms, left)?)
            }
            _ => None,
        };
        let mut parts = Vec::with_capacity(ids.len());
        let mut assignment = TopicPartitionList::new();
        for (id, low, high) in bounds {
            let start = match &req.start {
                StartAt::Beginning => low,
                StartAt::LastN(n) => high.saturating_sub(i64::try_from(*n).unwrap_or(i64::MAX)),
                StartAt::Offset { offset, .. } => *offset,
                // A time of zero or less means from the start; a partition without an offset, from the end.
                StartAt::Timestamp(_) => by_time.as_ref().map_or(low, |found| {
                    found
                        .iter()
                        .find(|(p, _)| *p == id)
                        .map_or(high, |&(_, o)| o)
                }),
                StartAt::Positions(v) => v.iter().find(|(p, _)| *p == id).map_or(high, |&(_, o)| o),
            }
            .clamp(low, high);
            let done = start >= high;
            if req.follow || !done {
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
            follow: req.follow,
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

    /// Reads up to the last event (`PageEnd`, `Finished`, `Error`) and returns it;
    /// `Err(Stop)` means the receiver is dropped. In follow mode after `CaughtUp`
    /// the page and idle limits are lifted and reading goes on until stopped.
    fn pump(
        &mut self,
        req: &ReadRequest,
        decoder: &Decoder,
        tx: &mpsc::Sender<ReadEvent>,
    ) -> std::result::Result<ReadEvent, Stop> {
        let filter = req.filter.as_deref().filter(|f| !f.trim().is_empty());
        let page_size = req.page_size.max(1) as u64;
        let mut caught_up = false;
        let mut last_message = Instant::now();
        // The last non-fatal error: goes into the timeout text.
        let mut last_error: Option<KafkaError> = None;
        // The scanned counter the app already knows about: in follow
        // mode new numbers are sent as soon as the stream goes quiet.
        let mut reported: u64 = 0;
        loop {
            if !caught_up {
                let scan = &self.scan;
                if scan.parts.iter().all(|p| p.done) {
                    if !self.follow {
                        return Ok(ReadEvent::Finished {
                            scanned: scan.scanned,
                            matched: scan.matched,
                        });
                    }
                    // The numbers as of "caught up": there will be no more pages or page ends.
                    send(tx, scan.progress())?;
                    reported = scan.scanned;
                    send(tx, ReadEvent::CaughtUp)?;
                    caught_up = true;
                    continue;
                }
                if scan.matched >= page_size {
                    return Ok(scan.page_end());
                }
            }
            if tx.is_closed() {
                return Err(Stop);
            }
            match self.consumer.poll(POLL_INTERVAL) {
                None => {
                    // Following: the stream went quiet after new messages, so send the numbers.
                    if caught_up && self.scan.scanned != reported {
                        send(tx, self.scan.progress())?;
                        reported = self.scan.scanned;
                    }
                    if !caught_up && last_message.elapsed() >= OP_TIMEOUT {
                        let mut detail = text::no_messages_for(OP_TIMEOUT.as_secs());
                        if let Some(e) = &last_error {
                            detail.push_str(&text::last_error_suffix(e));
                        }
                        return Ok(ReadEvent::Error(Error::Timeout { detail }));
                    }
                }
                Some(Err(KafkaError::PartitionEOF(id))) => {
                    // The bound was fixed before reading began: a partition end means it is reached.
                    if self.scan.reached_end(id)
                        && let Err(e) = self.finish(id)
                    {
                        return Ok(ReadEvent::Error(e.into()));
                    }
                }
                Some(Err(e)) if is_terminal(&e) => return Ok(ReadEvent::Error(e.into())),
                Some(Err(e)) => {
                    // A non-fatal error (unreachable broker, group coordinator, timeout):
                    // librdkafka reconnects by itself and reading goes on.
                    if caught_up
                        && e.rdkafka_error_code() == Some(RDKafkaErrorCode::AllBrokersDown)
                        && self
                            .consumer
                            .fetch_metadata(Some(&self.topic), OP_TIMEOUT)
                            .is_err()
                    {
                        return Ok(ReadEvent::Error(e.into()));
                    }
                    last_error = Some(e);
                }
                Some(Ok(message)) => {
                    last_message = Instant::now();
                    let Some(taken) = self.scan.take(&message, filter, decoder, self.follow) else {
                        continue;
                    };
                    drop(message);
                    if let Some(record) = taken.record {
                        send(tx, ReadEvent::Record(record))?;
                    }
                    if let Some(id) = taken.finished
                        && let Err(e) = self.finish(id)
                    {
                        return Ok(ReadEvent::Error(e.into()));
                    }
                    if self.scan.scanned.is_multiple_of(PROGRESS_EVERY) {
                        send(tx, self.scan.progress())?;
                        reported = self.scan.scanned;
                    }
                }
            }
        }
    }

    /// A fully read partition is unassigned; in follow mode it stays.
    fn finish(&self, id: i32) -> rdkafka::error::KafkaResult<()> {
        if self.follow {
            return Ok(());
        }
        let mut tpl = TopicPartitionList::new();
        tpl.add_partition(&self.topic, id);
        // For a consumer without a subscription (rebalance protocol NONE) librdkafka
        // allows incremental_unassign outside the rebalance handler.
        self.consumer.incremental_unassign(&tpl)
    }
}

/// An error from `poll` after which reading cannot continue: a fatal client
/// error, a missing topic or partition, a denied access to the topic, or a login refusal.
/// librdkafka survives the other errors itself (reconnect, request retry).
fn is_terminal(e: &KafkaError) -> bool {
    match e {
        KafkaError::MessageConsumptionFatal(_) => true,
        KafkaError::MessageConsumption(code) => matches!(
            code,
            RDKafkaErrorCode::UnknownTopicOrPartition
                | RDKafkaErrorCode::UnknownTopic
                | RDKafkaErrorCode::UnknownPartition
                | RDKafkaErrorCode::TopicAuthorizationFailed
                | RDKafkaErrorCode::Authentication
                | RDKafkaErrorCode::SaslAuthenticationFailed
        ),
        _ => false,
    }
}

/// For each partition that has one, the first offset with a time not earlier than `ms`.
fn offsets_for_time(
    consumer: &BaseConsumer,
    topic: &str,
    ids: &[i32],
    ms: i64,
    timeout: Duration,
) -> Result<Vec<(i32, i64)>> {
    let mut query = TopicPartitionList::new();
    for &id in ids {
        query.add_partition_offset(topic, id, Offset::Offset(ms))?;
    }
    let found = consumer.offsets_for_times(query, timeout)?;
    Ok(found
        .elements_for_topic(topic)
        .iter()
        .filter_map(|e| match (e.error(), e.offset()) {
            (Ok(()), Offset::Offset(o)) => Some((e.partition(), o)),
            _ => None,
        })
        .collect())
}

impl Scan {
    /// Marks a partition end; `true` if it has only now been fully read.
    fn reached_end(&mut self, id: i32) -> bool {
        match self.parts.iter_mut().find(|p| p.id == id && !p.done) {
            Some(part) => {
                part.done = true;
                true
            }
            None => false,
        }
    }

    /// Accounts for a message of a request partition (in follow mode any one,
    /// otherwise a not fully read one); the rest are skipped.
    fn take(
        &mut self,
        message: &BorrowedMessage<'_>,
        filter: Option<&str>,
        decoder: &Decoder,
        follow: bool,
    ) -> Option<Taken> {
        let part = self
            .parts
            .iter_mut()
            .find(|p| p.id == message.partition() && (follow || !p.done))?;
        self.scanned += 1;
        part.next = message.offset() + 1;
        let finished = (!part.done && part.next >= part.end).then_some(part.id);
        part.done |= finished.is_some();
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

    fn progress(&self) -> ReadEvent {
        ReadEvent::Progress {
            scanned: self.scanned,
            matched: self.matched,
        }
    }

    fn page_end(&self) -> ReadEvent {
        ReadEvent::PageEnd {
            next: self.parts.iter().map(|p| (p.id, p.next)).collect(),
            scanned: self.scanned,
            matched: self.matched,
        }
    }
}

/// Result of accounting for one message.
struct Taken {
    /// The record, if it matched the filter.
    record: Option<Record>,
    /// The partition fully read by this message.
    finished: Option<i32>,
}

/// Sends, waiting for room in the channel; a dropped receiver stops the read.
fn send(tx: &mpsc::Sender<ReadEvent>, event: ReadEvent) -> std::result::Result<(), Stop> {
    tx.blocking_send(event).map_err(|_| Stop)
}

#[cfg(test)]
mod tests {
    use super::is_terminal;
    use rdkafka::error::{KafkaError, RDKafkaErrorCode as C};

    #[test]
    fn only_fatal_missing_and_denied_errors_end_a_read() {
        let consumption = |c| is_terminal(&KafkaError::MessageConsumption(c));
        for c in [
            C::UnknownTopicOrPartition,
            C::UnknownTopic,
            C::UnknownPartition,
            C::TopicAuthorizationFailed,
            C::Authentication,
            C::SaslAuthenticationFailed,
        ] {
            assert!(consumption(c), "{c:?}");
        }
        for c in [
            C::BrokerTransportFailure,
            C::AllBrokersDown,
            C::Resolve,
            C::GroupAuthorizationFailed,
            C::NotCoordinator,
            C::CoordinatorNotAvailable,
            C::OperationTimedOut,
            C::RequestTimedOut,
        ] {
            assert!(!consumption(c), "{c:?}");
        }
        assert!(is_terminal(&KafkaError::MessageConsumptionFatal(
            C::BrokerTransportFailure
        )));
    }
}
