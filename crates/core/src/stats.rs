//! Offsets for throughput charts and the cluster overview: the end offsets of
//! many partitions in one batched request, the offsets of a topic at past
//! moments and the committed offsets of consumer groups.
//!
//! Read-only: `end_offsets` and `offsets_at_times` only send ListOffsets
//! requests (`offsets_for_times` on the metadata client, which has no
//! `group.id`, no assignment and no subscription); `committed_offsets` only
//! sends OffsetFetch requests through the admin API
//! (`rd_kafka_ListConsumerGroupOffsets`), which reads a group's commits from
//! its coordinator without joining the group. Nothing here subscribes,
//! commits or produces.

use std::collections::{HashMap, HashSet};
use std::time::{Duration, Instant};

use rdkafka::TopicPartitionList;
use rdkafka::consumer::Consumer;
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::topic_partition_list::Offset;

use crate::cluster::{Cluster, MetaConsumer, join_err, partition_ids_within, remaining};
use crate::error::{Error, OP_TIMEOUT, Result};
use crate::text;

/// One partition's offset at a moment.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionOffset {
    pub topic: String,
    pub partition: i32,
    pub offset: i64,
}

/// Committed offsets of one consumer group.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GroupOffsets {
    pub group: String,
    pub offsets: Vec<PartitionOffset>,
}

impl Cluster {
    /// End offset (high watermark) of every partition of `topics`, or of every
    /// non-internal topic (name not starting with "__") when `None`. Sorted by
    /// (topic, partition). Unknown topic names are skipped.
    ///
    /// One metadata request plus one batched ListOffsets round (librdkafka
    /// sends one request per partition leader), whatever the partition count.
    /// The offsets follow the profile's `isolation.level` exactly as
    /// `partition_bounds` does (read_committed by default: the last stable
    /// offset, which differs from the high watermark only while a
    /// transaction is open).
    pub async fn end_offsets(&self, topics: Option<Vec<String>>) -> Result<Vec<PartitionOffset>> {
        if topics.as_ref().is_some_and(|t| t.is_empty()) {
            return Ok(Vec::new());
        }
        let meta = self.meta();
        tokio::task::spawn_blocking(move || {
            // Metadata and offsets share one overall deadline.
            let deadline = Instant::now() + OP_TIMEOUT;
            let md = meta.fetch_metadata(None, remaining(deadline, text::OP_METADATA)?)?;
            let wanted: Option<HashSet<&str>> = topics
                .as_ref()
                .map(|t| t.iter().map(String::as_str).collect());
            let parts = select_partitions(
                md.topics()
                    .iter()
                    // A topic the broker reports with an error has no usable partitions.
                    .filter(|t| t.error().is_none())
                    .map(|t| (t.name(), t.partitions().iter().map(|p| p.id()).collect())),
                wanted.as_ref(),
            );
            let left = remaining(deadline, text::OP_END_OFFSETS)?;
            Ok(known(list_offsets(&meta, &parts, Offset::End, left)?))
        })
        .await
        .map_err(join_err)?
    }

    /// For each time in `times_ms` (Unix ms), the offset of every partition of
    /// `topic` at that time: the offset of the first message with timestamp
    /// `>=` the time; a partition with no such message gets its current end
    /// offset. Result: one Vec per input time, in input order, each sorted by
    /// partition. Used to rebuild a topic's incoming-rate history.
    ///
    /// One batched ListOffsets round per time, plus one end-offsets round
    /// when some partition has no message at or after a time. A negative time
    /// is treated as 0 (the first message). An unknown topic is `NotFound`.
    pub async fn offsets_at_times(
        &self,
        topic: &str,
        times_ms: Vec<i64>,
    ) -> Result<Vec<Vec<PartitionOffset>>> {
        let meta = self.meta();
        let topic = topic.to_string();
        tokio::task::spawn_blocking(move || {
            // Metadata and every lookup share one overall deadline.
            let deadline = Instant::now() + OP_TIMEOUT;
            let ids = partition_ids_within(&meta, &topic, remaining(deadline, text::OP_METADATA)?)?;
            if times_ms.is_empty() {
                return Ok(Vec::new());
            }
            let parts: Vec<(String, i32)> = ids.into_iter().map(|p| (topic.clone(), p)).collect();
            let mut found = Vec::with_capacity(times_ms.len());
            for &ms in &times_ms {
                let left = remaining(deadline, text::OP_OFFSETS_FOR_TIME)?;
                // `Offset::Offset(t)` is passed to ListOffsets as the timestamp `t`;
                // the negative values -1 and -2 would mean "latest" and "earliest".
                found.push(list_offsets(
                    &meta,
                    &parts,
                    Offset::Offset(ms.max(0)),
                    left,
                )?);
            }
            let ends = if found.iter().flatten().any(|(_, _, o)| o.is_none()) {
                let left = remaining(deadline, text::OP_END_OFFSETS)?;
                known(list_offsets(&meta, &parts, Offset::End, left)?)
            } else {
                Vec::new()
            };
            Ok(found.into_iter().map(|rows| or_end(rows, &ends)).collect())
        })
        .await
        .map_err(join_err)?
    }

    /// Committed offsets of each group in `groups`, in input order, each sorted
    /// by (topic, partition); a group with no commits (or unknown) gets an empty
    /// list. Must not join any group.
    ///
    /// One OffsetFetch request per distinct group, all in flight at once,
    /// under one overall deadline. Any failure (a group's error, a
    /// partition's error, the deadline) fails the whole call.
    pub async fn committed_offsets(&self, groups: Vec<String>) -> Result<Vec<GroupOffsets>> {
        if groups.is_empty() {
            return Ok(Vec::new());
        }
        let meta = self.meta();
        tokio::task::spawn_blocking(move || {
            let deadline = Instant::now() + OP_TIMEOUT;
            let distinct = distinct_in_order(&groups);
            let found = admin::list_group_offsets(&meta, &distinct, deadline)?;
            Ok(in_input_order(groups, found))
        })
        .await
        .map_err(join_err)?
    }
}

/// One entry per requested name, in input order (a repeated name gets the
/// same rows again), each sorted by (topic, partition); a name without
/// results gets an empty list.
fn in_input_order(
    groups: Vec<String>,
    found: HashMap<String, Vec<PartitionOffset>>,
) -> Vec<GroupOffsets> {
    groups
        .into_iter()
        .map(|group| {
            let mut offsets = found.get(&group).cloned().unwrap_or_default();
            offsets.sort_by(|a, b| (&a.topic, a.partition).cmp(&(&b.topic, b.partition)));
            GroupOffsets { group, offsets }
        })
        .collect()
}

/// `(topic, partition)` pairs to query, sorted: the topics named in `wanted`
/// (unknown names drop out), or every non-internal topic when `None`.
fn select_partitions<'a>(
    topics: impl IntoIterator<Item = (&'a str, Vec<i32>)>,
    wanted: Option<&HashSet<&str>>,
) -> Vec<(String, i32)> {
    let mut parts: Vec<(String, i32)> = topics
        .into_iter()
        .filter(|(name, _)| match wanted {
            Some(set) => set.contains(name),
            None => !name.starts_with("__"),
        })
        .flat_map(|(name, ids)| ids.into_iter().map(move |p| (name.to_string(), p)))
        .collect();
    parts.sort();
    parts.dedup();
    parts
}

/// One batched ListOffsets round: every partition is queried at `at` (a
/// timestamp in ms, or `Offset::End` for the latest offset); librdkafka groups
/// the partitions by leader and sends one request per broker. `None` for a
/// partition the broker has no offset for (no message at or after the time).
/// Sorted by (topic, partition); a partition error fails the call.
fn list_offsets(
    meta: &MetaConsumer,
    parts: &[(String, i32)],
    at: Offset,
    timeout: Duration,
) -> Result<Vec<(String, i32, Option<i64>)>> {
    if parts.is_empty() {
        // librdkafka rejects an empty list with INVALID_ARG.
        return Ok(Vec::new());
    }
    let mut query = TopicPartitionList::with_capacity(parts.len());
    for (topic, partition) in parts {
        query.add_partition_offset(topic, *partition, at)?;
    }
    let found = meta.offsets_for_times(query, timeout)?;
    let mut rows = Vec::with_capacity(found.count());
    for e in found.elements() {
        e.error()?;
        let offset = match e.offset() {
            Offset::Offset(o) => Some(o),
            _ => None,
        };
        rows.push((e.topic().to_string(), e.partition(), offset));
    }
    rows.sort();
    Ok(rows)
}

/// The rows that have an offset.
fn known(rows: Vec<(String, i32, Option<i64>)>) -> Vec<PartitionOffset> {
    rows.into_iter()
        .filter_map(|(topic, partition, offset)| {
            offset.map(|offset| PartitionOffset {
                topic,
                partition,
                offset,
            })
        })
        .collect()
}

/// The rows with a missing offset filled from `ends`; a partition missing
/// from `ends` too drops out.
fn or_end(rows: Vec<(String, i32, Option<i64>)>, ends: &[PartitionOffset]) -> Vec<PartitionOffset> {
    rows.into_iter()
        .filter_map(|(topic, partition, offset)| {
            let offset = offset.or_else(|| {
                ends.iter()
                    .find(|e| e.topic == topic && e.partition == partition)
                    .map(|e| e.offset)
            })?;
            Some(PartitionOffset {
                topic,
                partition,
                offset,
            })
        })
        .collect()
}

/// The names without repeats, in first-seen order.
fn distinct_in_order(names: &[String]) -> Vec<String> {
    let mut seen = HashSet::new();
    names
        .iter()
        .filter(|n| seen.insert(n.as_str()))
        .cloned()
        .collect()
}

/// An error with the category librdkafka's code maps to and our own detail.
/// (`KafkaError::AdminOp` carries no code for the mapping; `OffsetFetch` does,
/// and OffsetFetch is the request behind these errors.)
fn kafka_error(code: RDKafkaErrorCode, detail: String) -> Error {
    match Error::from(KafkaError::OffsetFetch(code)) {
        Error::Connect { .. } => Error::Connect { detail },
        Error::Auth { .. } => Error::Auth { detail },
        Error::Timeout { .. } => Error::Timeout { detail },
        Error::NotFound { .. } => Error::NotFound { what: detail },
        _ => Error::Other { detail },
    }
}

/// The only unsafe code of the crate: `rd_kafka_ListConsumerGroupOffsets`
/// through the raw bindings, which the safe `rdkafka` wrapper does not offer.
///
/// Ownership: every object librdkafka allocates for us (the result queue, the
/// admin options, each request object, each polled event) is held by a guard
/// whose `Drop` frees it exactly once, so an early return (`?`) leaks
/// nothing. Request objects and options are copied by librdkafka when the
/// request is enqueued, so they are freed right after; events go before the
/// queue (declared later, dropped first); the queue goes before the client,
/// which the caller's `&MetaConsumer` keeps alive for the whole call. A
/// result that arrives after the queue was destroyed (deadline passed) is
/// discarded by librdkafka.
mod admin {
    use std::collections::HashMap;
    use std::ffi::{CStr, CString, c_char, c_int};
    use std::ptr;
    use std::time::{Duration, Instant};

    use rdkafka::bindings as rd;
    use rdkafka::consumer::Consumer;
    use rdkafka::error::RDKafkaErrorCode;

    use super::{PartitionOffset, kafka_error};
    use crate::cluster::{MetaConsumer, remaining};
    use crate::error::{Error, Result};
    use crate::text;

    /// Result queue of the requests.
    struct Queue(*mut rd::rd_kafka_queue_t);

    impl Drop for Queue {
        fn drop(&mut self) {
            // SAFETY: the pointer came from `rd_kafka_queue_new`, is non-null
            // (`non_null` on creation) and is destroyed only here.
            unsafe { rd::rd_kafka_queue_destroy(self.0) }
        }
    }

    /// Options shared by all requests (librdkafka copies them per request).
    struct Options(*mut rd::rd_kafka_AdminOptions_t);

    impl Drop for Options {
        fn drop(&mut self) {
            // SAFETY: from `rd_kafka_AdminOptions_new`, non-null, destroyed only here.
            unsafe { rd::rd_kafka_AdminOptions_destroy(self.0) }
        }
    }

    /// One group's request object (librdkafka copies it when enqueuing).
    struct Request(*mut rd::rd_kafka_ListConsumerGroupOffsets_t);

    impl Drop for Request {
        fn drop(&mut self) {
            // SAFETY: from `rd_kafka_ListConsumerGroupOffsets_new`, non-null,
            // destroyed only here.
            unsafe { rd::rd_kafka_ListConsumerGroupOffsets_destroy(self.0) }
        }
    }

    /// A polled event; everything read from it lives as long as it does.
    struct Event(*mut rd::rd_kafka_event_t);

    impl Drop for Event {
        fn drop(&mut self) {
            // SAFETY: from `rd_kafka_queue_poll`, non-null, destroyed only here.
            unsafe { rd::rd_kafka_event_destroy(self.0) }
        }
    }

    /// A C string owned by librdkafka as an owned Rust string (lossy); "" for null.
    ///
    /// # Safety
    /// `p` is null or points to a NUL-terminated string that is valid for the call.
    unsafe fn owned(p: *const c_char) -> String {
        if p.is_null() {
            return String::new();
        }
        // SAFETY: non-null and NUL-terminated per this function's contract.
        unsafe { CStr::from_ptr(p) }.to_string_lossy().into_owned()
    }

    /// A freshly allocated librdkafka object, or an error if allocation failed;
    /// checked before a guard takes it, so no guard ever holds null.
    fn non_null<T>(p: *mut T) -> Result<*mut T> {
        if p.is_null() {
            Err(Error::Other {
                detail: text::ADMIN_REQUEST_NOT_CREATED.into(),
            })
        } else {
            Ok(p)
        }
    }

    fn millis(d: Duration) -> c_int {
        c_int::try_from(d.as_millis()).unwrap_or(c_int::MAX).max(1)
    }

    /// Committed offsets of each group in `groups` (distinct names), by group
    /// name; a group with no commits maps to an empty list. Partitions without
    /// a commit (offset < 0) are left out.
    pub(super) fn list_group_offsets(
        meta: &MetaConsumer,
        groups: &[String],
        deadline: Instant,
    ) -> Result<HashMap<String, Vec<PartitionOffset>>> {
        let rk = meta.client().native_ptr();

        // SAFETY: `rk` is a live client handle: `meta` is borrowed for this
        // whole function, and every guard below is dropped before it returns.
        let queue = Queue(non_null(unsafe { rd::rd_kafka_queue_new(rk) })?);

        // SAFETY: `rk` is live (see above); the admin op is a valid enum value.
        let options = Options(non_null(unsafe {
            rd::rd_kafka_AdminOptions_new(
                rk,
                rd::rd_kafka_admin_op_t::RD_KAFKA_ADMIN_OP_LISTCONSUMERGROUPOFFSETS,
            )
        })?);
        let left = remaining(deadline, text::OP_COMMITTED_OFFSETS)?;
        let mut errstr: [c_char; 512] = [0; 512];
        // SAFETY: `options.0` is live; `errstr` is a writable buffer of the
        // given size, which librdkafka NUL-terminates.
        let err = unsafe {
            rd::rd_kafka_AdminOptions_set_request_timeout(
                options.0,
                millis(left),
                errstr.as_mut_ptr(),
                errstr.len(),
            )
        };
        if err != rd::rd_kafka_resp_err_t::RD_KAFKA_RESP_ERR_NO_ERROR {
            // SAFETY: `errstr` is NUL-terminated (zero-filled and written by librdkafka).
            let detail = unsafe { owned(errstr.as_ptr()) };
            return Err(Error::Other {
                detail: text::admin_timeout_rejected(&detail),
            });
        }

        for group in groups {
            let name = CString::new(group.as_str()).map_err(|_| Error::Other {
                detail: text::group_name_invalid(group),
            })?;
            // SAFETY: `name` is a valid C string for the call (librdkafka
            // copies it); null partitions mean "every partition of the group".
            let request = Request(non_null(unsafe {
                rd::rd_kafka_ListConsumerGroupOffsets_new(name.as_ptr(), ptr::null())
            })?);
            let mut one = [request.0];
            // SAFETY: `rk`, `options.0` and `queue.0` are live; the array holds
            // exactly one request, as librdkafka requires. librdkafka copies the
            // request and the options before returning, so `request` may be
            // freed at the end of this iteration; the result goes to `queue`.
            unsafe {
                rd::rd_kafka_ListConsumerGroupOffsets(rk, one.as_mut_ptr(), 1, options.0, queue.0)
            };
        }

        let mut found = HashMap::with_capacity(groups.len());
        let mut pending = groups.len();
        while pending > 0 {
            let left = remaining(deadline, text::OP_COMMITTED_OFFSETS)?;
            // SAFETY: `queue.0` is live.
            let raw = unsafe { rd::rd_kafka_queue_poll(queue.0, millis(left)) };
            if raw.is_null() {
                continue;
            }
            let event = Event(raw);
            // SAFETY: `event.0` is a live event.
            let kind = unsafe { rd::rd_kafka_event_type(event.0) };
            if kind != rd::RD_KAFKA_EVENT_LISTCONSUMERGROUPOFFSETS_RESULT {
                continue;
            }
            pending -= 1;
            for (group, offsets) in read_event(&event)? {
                found.insert(group, offsets);
            }
        }
        Ok(found)
    }

    /// The groups of one ListConsumerGroupOffsets result event.
    fn read_event(event: &Event) -> Result<Vec<(String, Vec<PartitionOffset>)>> {
        // SAFETY: `event.0` is live for the whole function; every pointer read
        // below belongs to the event and is copied into owned values before
        // the event is destroyed by its guard.
        unsafe {
            let code = rd::rd_kafka_event_error(event.0);
            if code != rd::rd_kafka_resp_err_t::RD_KAFKA_RESP_ERR_NO_ERROR {
                let detail = text::in_context(
                    text::OP_COMMITTED_OFFSETS,
                    &owned(rd::rd_kafka_event_error_string(event.0)),
                );
                return Err(kafka_error(RDKafkaErrorCode::from(code), detail));
            }
            let result = rd::rd_kafka_event_ListConsumerGroupOffsets_result(event.0);
            if result.is_null() {
                return Ok(Vec::new());
            }
            let mut count = 0usize;
            let list = rd::rd_kafka_ListConsumerGroupOffsets_result_groups(result, &mut count);
            let mut out = Vec::with_capacity(count);
            for i in 0..count {
                let group = *list.add(i);
                let name = owned(rd::rd_kafka_group_result_name(group));
                let error = rd::rd_kafka_group_result_error(group);
                if !error.is_null() {
                    let code = RDKafkaErrorCode::from(rd::rd_kafka_error_code(error));
                    // A group the coordinator does not know has no commits.
                    if code == RDKafkaErrorCode::GroupIdNotFound {
                        out.push((name, Vec::new()));
                        continue;
                    }
                    let detail = text::in_context(
                        &text::group_named(&name),
                        &owned(rd::rd_kafka_error_string(error)),
                    );
                    return Err(kafka_error(code, detail));
                }
                let offsets = read_partitions(&name, rd::rd_kafka_group_result_partitions(group))?;
                out.push((name, offsets));
            }
            Ok(out)
        }
    }

    /// The committed partitions of `list` (offset < 0 means no commit and is
    /// left out); a partition error fails with the group and partition named.
    ///
    /// # Safety
    /// `list` is null or a valid partition list that outlives the call.
    pub(super) unsafe fn read_partitions(
        group: &str,
        list: *const rd::rd_kafka_topic_partition_list_t,
    ) -> Result<Vec<PartitionOffset>> {
        if list.is_null() {
            return Ok(Vec::new());
        }
        // SAFETY: `list` is valid per the contract; `elems` holds `cnt`
        // initialised elements whose topic strings are NUL-terminated.
        unsafe {
            let list = &*list;
            let count = usize::try_from(list.cnt).unwrap_or(0);
            let mut out = Vec::with_capacity(count);
            for i in 0..count {
                let e = &*list.elems.add(i);
                let topic = owned(e.topic);
                if e.err != rd::rd_kafka_resp_err_t::RD_KAFKA_RESP_ERR_NO_ERROR {
                    let code = RDKafkaErrorCode::from(e.err);
                    let detail = text::in_context(
                        &text::group_partition(group, e.partition, &topic),
                        &owned(rd::rd_kafka_err2str(e.err)),
                    );
                    return Err(kafka_error(code, detail));
                }
                if e.offset >= 0 {
                    out.push(PartitionOffset {
                        topic,
                        partition: e.partition,
                        offset: e.offset,
                    });
                }
            }
            Ok(out)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rdkafka::TopicPartitionList;

    fn po(topic: &str, partition: i32, offset: i64) -> PartitionOffset {
        PartitionOffset {
            topic: topic.into(),
            partition,
            offset,
        }
    }

    #[test]
    fn selects_non_internal_topics_sorted_by_default() {
        let topics = vec![
            ("b", vec![1, 0]),
            ("__consumer_offsets", vec![0, 1]),
            ("a", vec![0]),
        ];
        assert_eq!(
            select_partitions(topics, None),
            vec![("a".into(), 0), ("b".into(), 0), ("b".into(), 1)]
        );
    }

    #[test]
    fn selects_only_named_topics_and_skips_unknown_names() {
        let topics = vec![
            ("b", vec![0]),
            ("__consumer_offsets", vec![0]),
            ("a", vec![0]),
        ];
        let wanted: HashSet<&str> = ["__consumer_offsets", "missing", "b"].into();
        assert_eq!(
            select_partitions(topics, Some(&wanted)),
            vec![("__consumer_offsets".into(), 0), ("b".into(), 0)]
        );
        assert!(select_partitions(Vec::new(), Some(&wanted)).is_empty());
    }

    #[test]
    fn missing_offsets_come_from_the_end_offsets() {
        let rows = vec![
            ("t".into(), 0, Some(5)),
            ("t".into(), 1, None),
            ("t".into(), 2, None),
        ];
        // Partition 2 has no end offset either: it drops out.
        let ends = [po("t", 0, 9), po("t", 1, 7)];
        assert_eq!(or_end(rows, &ends), vec![po("t", 0, 5), po("t", 1, 7)]);
        assert_eq!(
            known(vec![("t".into(), 0, None), ("t".into(), 1, Some(3))]),
            vec![po("t", 1, 3)]
        );
    }

    #[test]
    fn distinct_names_keep_first_seen_order() {
        let names: Vec<String> = ["b", "a", "b", "c", "a"].map(String::from).into();
        assert_eq!(distinct_in_order(&names), ["b", "a", "c"]);
    }

    #[test]
    fn groups_come_back_in_input_order_with_sorted_offsets() {
        let found = HashMap::from([(
            "g1".to_string(),
            vec![po("t", 1, 4), po("s", 0, 1), po("t", 0, 2)],
        )]);
        let groups: Vec<String> = ["g2", "g1", "g2"].map(String::from).into();
        let out = in_input_order(groups, found);
        let names: Vec<&str> = out.iter().map(|g| g.group.as_str()).collect();
        assert_eq!(names, ["g2", "g1", "g2"]);
        assert!(out[0].offsets.is_empty() && out[2].offsets.is_empty());
        assert_eq!(
            out[1].offsets,
            vec![po("s", 0, 1), po("t", 0, 2), po("t", 1, 4)]
        );
    }

    #[test]
    fn librdkafka_codes_keep_their_category() {
        let e = |c| kafka_error(c, "d".into());
        assert_eq!(
            e(RDKafkaErrorCode::OperationTimedOut),
            Error::Timeout { detail: "d".into() }
        );
        assert_eq!(
            e(RDKafkaErrorCode::BrokerTransportFailure),
            Error::Connect { detail: "d".into() }
        );
        assert_eq!(
            e(RDKafkaErrorCode::GroupAuthorizationFailed),
            Error::Other { detail: "d".into() }
        );
    }

    #[test]
    fn partition_list_skips_partitions_without_a_commit() {
        let mut tpl = TopicPartitionList::new();
        tpl.add_partition_offset("t", 1, Offset::Offset(4)).unwrap();
        tpl.add_partition_offset("t", 0, Offset::Invalid).unwrap();
        tpl.add_partition_offset("u", 2, Offset::Offset(0)).unwrap();
        // SAFETY: `tpl` is a valid list that outlives the call.
        let rows = unsafe { admin::read_partitions("g", tpl.ptr()) }.unwrap();
        assert_eq!(rows, vec![po("t", 1, 4), po("u", 2, 0)]);
        // SAFETY: a null list is allowed.
        assert!(
            unsafe { admin::read_partitions("g", std::ptr::null()) }
                .unwrap()
                .is_empty()
        );
    }
}
