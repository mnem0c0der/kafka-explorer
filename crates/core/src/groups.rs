//! Группы потребителей и отставание. Только чтение: потребитель для
//! `group_lag` не подписывается и не фиксирует смещения, поэтому в группу
//! не входит и ребалансировку не вызывает.

use std::time::Instant;

use rdkafka::TopicPartitionList;
use rdkafka::consumer::Consumer;
use rdkafka::topic_partition_list::Offset;

use crate::cluster::{Cluster, remaining};
use crate::error::{Error, OP_TIMEOUT, Result};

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

/// Суммарное отставание по строкам.
pub fn total_lag(rows: &[PartitionLag]) -> i64 {
    rows.iter().map(|r| r.lag).sum()
}

fn join_err(e: tokio::task::JoinError) -> Error {
    Error::Other {
        detail: e.to_string(),
    }
}

impl Cluster {
    /// Группы по имени. У групп нового протокола состояние и участники могут
    /// отсутствовать: тогда состояние пустое, участников 0.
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

    /// Отставание группы по партициям с зафиксированным смещением,
    /// по (топик, партиция). Несуществующая группа даёт пустой список.
    pub async fn group_lag(&self, group: &str) -> Result<Vec<PartitionLag>> {
        let meta = self.meta();
        let consumer = self.consumer(group, &[])?;
        tokio::task::spawn_blocking(move || {
            let md = meta.fetch_metadata(None, OP_TIMEOUT)?;
            let mut tpl = TopicPartitionList::new();
            for t in md.topics() {
                for p in t.partitions() {
                    tpl.add_partition(t.name(), p.id());
                }
            }
            let committed = consumer.committed_offsets(tpl, OP_TIMEOUT)?;
            let mut rows: Vec<(String, i32, i64)> = committed
                .elements()
                .iter()
                .filter_map(|e| match e.offset() {
                    Offset::Offset(o) => Some((e.topic().to_string(), e.partition(), o)),
                    _ => None,
                })
                .collect();
            rows.sort();
            // Один общий срок на все запросы границ.
            let deadline = Instant::now() + OP_TIMEOUT;
            rows.into_iter()
                .map(|(topic, partition, committed)| {
                    let left = remaining(deadline, "отставание группы")?;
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
