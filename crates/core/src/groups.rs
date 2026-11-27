//! Consumer groups and lag. Read-only: the consumer behind
//! `group_lag` neither subscribes nor commits offsets, so it does not
//! join the group and does not trigger a rebalance.

use std::time::Instant;

use rdkafka::TopicPartitionList;
use rdkafka::consumer::Consumer;
use rdkafka::topic_partition_list::Offset;

use crate::cluster::{Cluster, remaining};
use crate::error::{Error, OP_TIMEOUT, Result};
use crate::text;

#[derive(Debug, Clone, PartialEq)]
pub struct GroupSummary {
    pub name: String,
    pub state: String,
    pub members: usize,
}

#[derive(Debug, Clone, PartialEq)]
pub struct PartitionLag {
    pub topic: String,
    pub partition: i32,
    pub committed: i64,
    pub end: i64,
    pub lag: i64,
}

/// Total lag over the rows.
pub fn total_lag(rows: &[PartitionLag]) -> i64 {
    rows.iter().map(|r| r.lag).sum()
}

fn join_err(e: tokio::task::JoinError) -> Error {
    Error::Other {
        detail: e.to_string(),
    }
}

impl Cluster {
    /// Groups by name. State: librdkafka 2.16 (`rdkafka.c`,
    /// `rd_kafka_DescribeGroups_resp_cb`) fills `state` through
    /// `RD_KAFKAP_STR_DUP`, so it is always a non-null pointer (an empty
    /// string for the protocol's null string), and on a parse error
    /// `rd_kafka_list_groups` returns an error, not a list with nulls.
    /// So `state()` is safe. Groups of the new protocol may lack state and
    /// members: then the state is empty and the member count is 0.
    pub async fn groups(&self) -> Result<Vec<GroupSummary>> {
        let meta = self.meta();
        let list = tokio::task::spawn_blocking(move || {
            meta.fetch_group_list(None, OP_TIMEOUT).map(|l| {
                l.groups()
                    .iter()
                    .map(|g| GroupSummary {
                        name: g.name().to_string(),
                        state: g.state().to_string(),
                        members: g.members().len(),
                    })
                    .collect::<Vec<_>>()
            })
        })
        .await
        .map_err(join_err)??;
        let mut list = list;
        list.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(list)
    }

    /// Lag of a group over the partitions with a committed offset,
    /// by (topic, partition). A nonexistent group gives an empty list.
    pub async fn group_lag(&self, group: &str) -> Result<Vec<PartitionLag>> {
        let meta = self.meta();
        let consumer = self.consumer(group, &[])?;
        tokio::task::spawn_blocking(move || {
            // Metadata and committed offsets share one overall deadline.
            let deadline = Instant::now() + OP_TIMEOUT;
            let md = meta.fetch_metadata(None, remaining(deadline, text::OP_METADATA)?)?;
            let mut tpl = TopicPartitionList::new();
            for t in md.topics() {
                for p in t.partitions() {
                    tpl.add_partition(t.name(), p.id());
                }
            }
            let left = remaining(deadline, text::OP_COMMITTED_OFFSETS)?;
            let committed = consumer.committed_offsets(tpl, left)?;
            let mut rows: Vec<(String, i32, i64)> = Vec::new();
            for e in committed.elements() {
                // A partition error is not "no commits": return it.
                e.error()?;
                if let Offset::Offset(o) = e.offset() {
                    rows.push((e.topic().to_string(), e.partition(), o));
                }
            }
            rows.sort();
            // One overall deadline for all bounds requests.
            let deadline = Instant::now() + OP_TIMEOUT;
            rows.into_iter()
                .map(|(topic, partition, committed)| {
                    let left = remaining(deadline, text::OP_GROUP_LAG)?;
                    let (_, end) = consumer.fetch_watermarks(&topic, partition, left)?;
                    Ok(PartitionLag {
                        topic,
                        partition,
                        committed,
                        end,
                        lag: (end - committed).max(0),
                    })
                })
                .collect()
        })
        .await
        .map_err(join_err)?
    }
}
