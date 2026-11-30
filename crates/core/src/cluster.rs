//! Connecting to a cluster: topic metadata and partition bounds.
//! The module only reads: no offset commits, no subscriptions, no producer.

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
use crate::text;

/// The group the reader creates its consumer under. No offsets are written to it.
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

/// Remembers the global login error. The broker rejects a wrong password
/// by closing the connection, so `fetch_metadata` only sees
/// `BrokerTransportFailure`; the real cause arrives only in `error`.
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

/// Metadata client: a plain consumer that tracks login refusals.
pub(crate) type MetaConsumer = BaseConsumer<AuthWatch>;

struct Inner {
    /// Holds the password: never handed out and kept out of `Debug`.
    config: ClientConfig,
    /// `None` only inside `Drop`.
    meta: Option<Arc<MetaConsumer>>,
}

impl Inner {
    fn meta(&self) -> Arc<MetaConsumer> {
        self.meta.clone().expect(text::METADATA_CLIENT_TAKEN)
    }
}

impl Drop for Inner {
    /// Destroying a librdkafka client may block the thread: it is handed
    /// to a separate thread so that `drop(Cluster)` (in the app, on the
    /// UI thread) returns at once.
    fn drop(&mut self) {
        if let Some(meta) = self.meta.take() {
            destroy_off_thread(meta);
        }
    }
}

/// Destroys the value on a separate thread; the caller does not wait.
fn destroy_off_thread<T: Send + 'static>(value: T) {
    let _ = std::thread::Builder::new()
        .name("kafka-client-drop".into())
        .spawn(move || drop(value));
}

/// Time left until the overall deadline; once it has passed, `Error::Timeout`.
pub(crate) fn remaining(deadline: Instant, what: &str) -> Result<std::time::Duration> {
    let left = deadline.saturating_duration_since(Instant::now());
    if left.is_zero() {
        Err(Error::Timeout {
            detail: text::deadline_expired(what, OP_TIMEOUT.as_secs()),
        })
    } else {
        Ok(left)
    }
}

/// Length of one metadata request during the connection check: between requests
/// the client's events are processed, so a login refusal shows at once.
const PROBE_SLICE: Duration = Duration::from_millis(500);
/// Wait for one event while processing.
const PROBE_POLL: Duration = Duration::from_millis(100);
/// No more events are read in one pass.
const PROBE_EVENTS: usize = 100;

/// Connection check: a metadata request in short slices up to the overall deadline
/// `OP_TIMEOUT`. A login refusal is returned as `Error::Auth` as soon as
/// it arrives.
fn probe_connection(meta: &MetaConsumer, watch: &AuthWatch) -> Result<()> {
    let deadline = Instant::now() + OP_TIMEOUT;
    loop {
        let left = deadline.saturating_duration_since(Instant::now());
        let err = match meta.fetch_metadata(None, left.min(PROBE_SLICE)) {
            Ok(_) => return Ok(()),
            Err(e) => e,
        };
        // The error callback is invoked from `poll`, not from `fetch_metadata`.
        // `poll` with a zero timeout does not deliver error events (checked on
        // the test broker): wait for each for no longer than `PROBE_POLL`.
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

/// A cheap-to-clone handle to a cluster connection.
#[derive(Clone)]
pub struct Cluster {
    inner: Arc<Inner>,
}

impl fmt::Debug for Cluster {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Cluster(..)")
    }
}

pub(crate) fn join_err(e: tokio::task::JoinError) -> Error {
    Error::Other {
        detail: e.to_string(),
    }
}

fn build(config: &ClientConfig) -> Result<BaseConsumer> {
    Ok(BaseConsumer::from_config(config)?)
}

/// Partition numbers of a topic in ascending order; an unknown topic is `NotFound`.
pub(crate) fn partition_ids<C: ConsumerContext>(
    consumer: &BaseConsumer<C>,
    topic: &str,
) -> Result<Vec<i32>> {
    partition_ids_within(consumer, topic, OP_TIMEOUT)
}

/// As `partition_ids`, with the metadata request limited to `timeout`.
pub(crate) fn partition_ids_within<C: ConsumerContext>(
    consumer: &BaseConsumer<C>,
    topic: &str,
    timeout: Duration,
) -> Result<Vec<i32>> {
    let not_found = || Error::NotFound {
        what: text::topic_named(topic),
    };
    let md = consumer.fetch_metadata(Some(topic), timeout)?;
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
    /// Creates the client and requests the cluster metadata: that is the connection check.
    pub async fn connect(profile: &Profile, password: Option<&str>) -> Result<Cluster> {
        let mut config = profile.client_config(password)?;
        // A metadata request must not create topics in the cluster.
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

    /// A handle without a connection check: the client is created but no request
    /// is sent to the broker. For the app's tests.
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

    /// Topics by name, ascending. Internal ones (`__*`) only on request.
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

    /// Bounds of all partitions of a topic, by partition number.
    pub async fn partition_bounds(&self, topic: &str) -> Result<Vec<PartitionBounds>> {
        let meta = self.inner.meta();
        let topic = topic.to_string();
        tokio::task::spawn_blocking(move || {
            let ids = partition_ids(&meta, &topic)?;
            // One overall deadline for all bounds requests.
            let deadline = Instant::now() + OP_TIMEOUT;
            ids.into_iter()
                .map(|partition| {
                    let left = remaining(deadline, text::OP_PARTITION_BOUNDS)?;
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

    /// Metadata client: the group-list requests run on it.
    pub(crate) fn meta(&self) -> Arc<MetaConsumer> {
        self.inner.meta()
    }

    /// A new consumer: the profile's configuration, then `group.id`, then the overrides.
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
            .expect("value not destroyed");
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
