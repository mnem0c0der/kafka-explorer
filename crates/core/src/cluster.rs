//! Подключение к кластеру: метаданные топиков и границы партиций.
//! Модуль только читает: ни фиксации смещений, ни подписок, ни продюсера.

use std::fmt;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use rdkafka::ClientConfig;
use rdkafka::client::ClientContext;
use rdkafka::config::{FromClientConfig, FromClientConfigAndContext};
use rdkafka::consumer::{BaseConsumer, Consumer, ConsumerContext};
use rdkafka::error::{KafkaError, RDKafkaErrorCode};

use crate::error::{Error, OP_TIMEOUT, Result};
use crate::profile::Profile;

/// Группа, под которой читатель создаёт потребителя. Смещения в неё не пишутся.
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

/// Запоминает глобальную ошибку входа. Брокер отвергает неверный пароль
/// закрытием соединения, поэтому `fetch_metadata` видит лишь
/// `BrokerTransportFailure`; настоящая причина приходит только в `error`.
#[derive(Clone, Default)]
pub(crate) struct AuthWatch {
    rejected: Arc<Mutex<Option<String>>>,
}

impl ClientContext for AuthWatch {
    fn error(&self, error: KafkaError, reason: &str) {
        if matches!(
            error.rdkafka_error_code(),
            Some(RDKafkaErrorCode::Authentication | RDKafkaErrorCode::SaslAuthenticationFailed)
        ) && let Ok(mut slot) = self.rejected.lock()
        {
            *slot = Some(format!("{error}: {reason}"));
        }
    }
}

impl ConsumerContext for AuthWatch {}

/// Клиент метаданных: обычный потребитель с учётом отказа во входе.
pub(crate) type MetaConsumer = BaseConsumer<AuthWatch>;

struct Inner {
    /// Содержит пароль: наружу не отдаётся и в `Debug` не попадает.
    config: ClientConfig,
    /// `None` только внутри `Drop`.
    meta: Option<Arc<MetaConsumer>>,
}

impl Inner {
    fn meta(&self) -> Arc<MetaConsumer> {
        self.meta
            .clone()
            .expect("клиент метаданных уже передан на уничтожение")
    }
}

impl Drop for Inner {
    /// Уничтожение клиента librdkafka может блокировать поток: отдаём его
    /// отдельному потоку, чтобы `drop(Cluster)` (в приложении — в потоке
    /// интерфейса) возвращался сразу.
    fn drop(&mut self) {
        if let Some(meta) = self.meta.take() {
            destroy_off_thread(meta);
        }
    }
}

/// Уничтожает значение в отдельном потоке; вызывающий не ждёт.
fn destroy_off_thread<T: Send + 'static>(value: T) {
    let _ = std::thread::Builder::new()
        .name("kafka-client-drop".into())
        .spawn(move || drop(value));
}

/// Оставшееся до общего срока время; по истечении — `Error::Timeout`.
pub(crate) fn remaining(deadline: Instant, what: &str) -> Result<std::time::Duration> {
    let left = deadline.saturating_duration_since(Instant::now());
    if left.is_zero() {
        Err(Error::Timeout {
            detail: format!("{what}: время ожидания {} с истекло", OP_TIMEOUT.as_secs()),
        })
    } else {
        Ok(left)
    }
}

/// Длина одного запроса метаданных при проверке связи: между запросами
/// разбираются события клиента, и отказ во входе виден сразу.
const PROBE_SLICE: Duration = Duration::from_millis(500);
/// Ожидание одного события при разборе.
const PROBE_POLL: Duration = Duration::from_millis(100);
/// Больше событий за один разбор не читается.
const PROBE_EVENTS: usize = 100;

/// Проверка связи: запрос метаданных короткими отрезками до общего срока
/// `OP_TIMEOUT`. Отказ во входе возвращается как `Error::Auth`, как только
/// он пришёл.
fn probe_connection(meta: &MetaConsumer, watch: &AuthWatch) -> Result<()> {
    let deadline = Instant::now() + OP_TIMEOUT;
    loop {
        let left = deadline.saturating_duration_since(Instant::now());
        let err = match meta.fetch_metadata(None, left.min(PROBE_SLICE)) {
            Ok(_) => return Ok(()),
            Err(e) => e,
        };
        // Колбэк ошибки вызывается из `poll`, а не из `fetch_metadata`.
        // `poll` с нулевым таймаутом событий ошибки не отдаёт (проверено на
        // тестовом брокере): ждём каждое не дольше `PROBE_POLL`.
        for _ in 0..PROBE_EVENTS {
            if meta.poll(PROBE_POLL).is_none() {
                break;
            }
        }
        if let Some(detail) = watch.rejected.lock().ok().and_then(|s| s.clone()) {
            return Err(Error::Auth { detail });
        }
        if Instant::now() >= deadline {
            return Err(err.into());
        }
    }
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

/// Номера партиций топика по возрастанию; неизвестный топик — `NotFound`.
pub(crate) fn partition_ids<C: ConsumerContext>(
    consumer: &BaseConsumer<C>,
    topic: &str,
) -> Result<Vec<i32>> {
    let not_found = || Error::NotFound {
        what: format!("топик {topic}"),
    };
    let md = consumer.fetch_metadata(Some(topic), OP_TIMEOUT)?;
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
    Ok(ids)
}

impl Cluster {
    /// Создаёт клиента и запрашивает метаданные кластера: это и есть проверка связи.
    pub async fn connect(profile: &Profile, password: Option<&str>) -> Result<Cluster> {
        let mut config = profile.client_config(password)?;
        // Запрос метаданных не должен создавать топики в кластере.
        config.set("allow.auto.create.topics", "false");
        let watch = AuthWatch::default();
        let meta = Arc::new(MetaConsumer::from_config_and_context(
            &config,
            watch.clone(),
        )?);
        let probe = meta.clone();
        let probe_watch = watch.clone();
        tokio::task::spawn_blocking(move || probe_connection(&probe, &probe_watch))
            .await
            .map_err(join_err)??;
        Ok(Cluster {
            inner: Arc::new(Inner {
                config,
                meta: Some(meta),
            }),
        })
    }

    /// Дескриптор без проверки связи: клиент создаётся, но ни один запрос
    /// к брокеру не отправляется. Для тестов приложения.
    #[doc(hidden)]
    pub fn offline(profile: &Profile) -> Result<Cluster> {
        let mut config = profile.client_config(None)?;
        config.set("allow.auto.create.topics", "false");
        let meta = Arc::new(MetaConsumer::from_config_and_context(
            &config,
            AuthWatch::default(),
        )?);
        Ok(Cluster {
            inner: Arc::new(Inner {
                config,
                meta: Some(meta),
            }),
        })
    }

    /// Топики по имени, по возрастанию. Внутренние (`__*`) только по запросу.
    pub async fn topics(&self, include_internal: bool) -> Result<Vec<TopicSummary>> {
        let meta = self.inner.meta();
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
        let meta = self.inner.meta();
        let topic = topic.to_string();
        tokio::task::spawn_blocking(move || {
            let ids = partition_ids(&meta, &topic)?;
            // Один общий срок на все запросы границ.
            let deadline = Instant::now() + OP_TIMEOUT;
            ids.into_iter()
                .map(|partition| {
                    let left = remaining(deadline, "границы партиций")?;
                    let (low, high) = meta.fetch_watermarks(&topic, partition, left)?;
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

    /// Клиент метаданных: на нём выполняются запросы списка групп.
    pub(crate) fn meta(&self) -> Arc<MetaConsumer> {
        self.inner.meta()
    }

    /// Новый потребитель: конфигурация профиля, затем `group.id`, затем переопределения.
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

#[cfg(test)]
mod tests {
    use super::{AuthWatch, destroy_off_thread};
    use rdkafka::client::ClientContext;
    use rdkafka::error::{KafkaError, RDKafkaErrorCode};
    use std::sync::mpsc;
    use std::time::{Duration, Instant};

    struct SlowDrop(mpsc::Sender<std::thread::ThreadId>);

    impl Drop for SlowDrop {
        fn drop(&mut self) {
            std::thread::sleep(Duration::from_millis(500));
            let _ = self.0.send(std::thread::current().id());
        }
    }

    #[test]
    fn slow_destruction_does_not_block_the_caller() {
        let (tx, rx) = mpsc::channel();
        let started = Instant::now();
        destroy_off_thread(SlowDrop(tx));
        assert!(started.elapsed() < Duration::from_millis(250));
        let id = rx
            .recv_timeout(Duration::from_secs(5))
            .expect("значение не уничтожено");
        assert_ne!(id, std::thread::current().id());
    }

    #[test]
    fn offline_cluster_is_built_without_a_broker() {
        // Nothing listens on port 1: a metadata request would fail or wait.
        let profile = crate::profile::Profile {
            name: "offline".into(),
            bootstrap_servers: "127.0.0.1:1".into(),
            security: crate::profile::Security::Plaintext,
            sasl_mechanism: None,
            username: None,
            ca_file: None,
            extra: Default::default(),
            topic_decoders: Default::default(),
        };
        let started = Instant::now();
        let cluster = super::Cluster::offline(&profile).expect("offline cluster");
        assert!(started.elapsed() < Duration::from_millis(500));
        assert_eq!(format!("{cluster:?}"), "Cluster(..)");
        let invalid = crate::profile::Profile {
            bootstrap_servers: " ".into(),
            ..profile
        };
        assert!(super::Cluster::offline(&invalid).is_err());
    }

    #[test]
    fn auth_watch_records_only_login_rejections() {
        let w = AuthWatch::default();
        w.error(KafkaError::Global(RDKafkaErrorCode::AllBrokersDown), "down");
        assert!(w.rejected.lock().unwrap().is_none());
        w.error(
            KafkaError::Global(RDKafkaErrorCode::Authentication),
            "bad login",
        );
        assert!(
            w.rejected
                .lock()
                .unwrap()
                .as_deref()
                .unwrap()
                .contains("bad login")
        );
    }
}
