//! Подключение к кластеру: метаданные топиков и границы партиций.
//! Модуль только читает: ни фиксации смещений, ни подписок, ни продюсера.

use std::fmt;
use std::sync::Arc;

use rdkafka::ClientConfig;
use rdkafka::config::FromClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::error::{KafkaError, RDKafkaErrorCode};

use crate::error::{Error, OP_TIMEOUT, Result};
use crate::profile::Profile;

/// Группа, под которой читатель создаёт потребителя. Смещения в неё не пишутся.
#[allow(dead_code)] // используется читателем (задача 8)
pub(crate) const READER_GROUP: &str = "kafka-explorer-reader";

#[derive(Debug, Clone, PartialEq)]
pub struct TopicSummary {
    pub name: String,
    pub partitions: i32,
    pub internal: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct PartitionBounds {
    pub partition: i32,
    pub low: i64,
    pub high: i64,
}

struct Inner {
    /// Содержит пароль: наружу не отдаётся и в `Debug` не попадает.
    config: ClientConfig,
    meta: Arc<BaseConsumer>,
}

/// Дешёвый в клонировании дескриптор подключения к кластеру.
#[derive(Clone)]
pub struct Cluster {
    inner: Arc<Inner>,
}

impl fmt::Debug for Cluster {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Cluster(..)")
    }
}

fn join_err(e: tokio::task::JoinError) -> Error {
    Error::Other {
        detail: e.to_string(),
    }
}

fn build(config: &ClientConfig) -> Result<BaseConsumer> {
    Ok(BaseConsumer::from_config(config)?)
}

impl Cluster {
    /// Создаёт клиента и запрашивает метаданные кластера: это и есть проверка связи.
    pub async fn connect(profile: &Profile, password: Option<&str>) -> Result<Cluster> {
        let mut config = profile.client_config(password)?;
        // Запрос метаданных не должен создавать топики в кластере.
        config.set("allow.auto.create.topics", "false");
        let meta = Arc::new(build(&config)?);
        let probe = meta.clone();
        tokio::task::spawn_blocking(move || probe.fetch_metadata(None, OP_TIMEOUT).map(|_| ()))
            .await
            .map_err(join_err)??;
        Ok(Cluster {
            inner: Arc::new(Inner { config, meta }),
        })
    }

    /// Топики по имени, по возрастанию. Внутренние (`__*`) только по запросу.
    pub async fn topics(&self, include_internal: bool) -> Result<Vec<TopicSummary>> {
        let meta = self.inner.meta.clone();
        let md = tokio::task::spawn_blocking(move || meta.fetch_metadata(None, OP_TIMEOUT))
            .await
            .map_err(join_err)??;
        let mut topics: Vec<TopicSummary> = md
            .topics()
            .iter()
            .map(|t| TopicSummary {
                name: t.name().to_string(),
                partitions: t.partitions().len() as i32,
                internal: t.name().starts_with("__"),
            })
            .filter(|t| include_internal || !t.internal)
            .collect();
        topics.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(topics)
    }

    /// Границы всех партиций топика, по номеру партиции.
    pub async fn partition_bounds(&self, topic: &str) -> Result<Vec<PartitionBounds>> {
        let meta = self.inner.meta.clone();
        let topic = topic.to_string();
        tokio::task::spawn_blocking(move || {
            let not_found = || Error::NotFound {
                what: format!("топик {topic}"),
            };
            let md = meta.fetch_metadata(Some(&topic), OP_TIMEOUT)?;
            let t = md
                .topics()
                .iter()
                .find(|t| t.name() == topic)
                .ok_or_else(not_found)?;
            if let Some(code) = t.error() {
                return Err(match RDKafkaErrorCode::from(code) {
                    RDKafkaErrorCode::UnknownTopicOrPartition => not_found(),
                    c => Error::from(KafkaError::MetadataFetch(c)),
                });
            }
            let mut ids: Vec<i32> = t.partitions().iter().map(|p| p.id()).collect();
            ids.sort_unstable();
            ids.into_iter()
                .map(|partition| {
                    let (low, high) = meta.fetch_watermarks(&topic, partition, OP_TIMEOUT)?;
                    Ok(PartitionBounds {
                        partition,
                        low,
                        high,
                    })
                })
                .collect()
        })
        .await
        .map_err(join_err)?
    }

    /// Новый потребитель: конфигурация профиля, затем `group.id`, затем переопределения.
    #[allow(dead_code)] // используется читателем и потребителями групп (задачи 8 и 10)
    pub(crate) fn consumer(
        &self,
        group_id: &str,
        overrides: &[(&str, &str)],
    ) -> Result<BaseConsumer> {
        let mut config = self.inner.config.clone();
        config.set("group.id", group_id);
        for (k, v) in overrides {
            config.set(*k, *v);
        }
        build(&config)
    }
}
