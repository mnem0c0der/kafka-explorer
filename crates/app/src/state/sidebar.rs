//! Sidebar state: one `ClusterState` per profile, and the current selection.

use std::fmt;

use iced::Task;
use kafka_explorer_core::{Cluster, Error, GroupSummary, Security, TopicSummary};

use super::secrets::SecretOp;
use crate::app::{App, Message};

/// A list fetched from the cluster.
#[derive(Debug, Clone, PartialEq)]
pub enum Load<T> {
    Idle,
    Loading,
    Ready(T),
    Failed(String),
}

/// `Debug` is written by hand so the typed password is never printed.
pub enum Connection {
    Disconnected,
    /// The profile uses SASL and no password is stored; `input` is the field's text.
    NeedsPassword {
        input: String,
    },
    Connecting,
    Connected(Cluster),
    Failed(String),
}

impl fmt::Debug for Connection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Connection::Disconnected => f.write_str("Disconnected"),
            Connection::NeedsPassword { .. } => f
                .debug_struct("NeedsPassword")
                .field("input", &Masked)
                .finish(),
            Connection::Connecting => f.write_str("Connecting"),
            Connection::Connected(c) => f.debug_tuple("Connected").field(c).finish(),
            Connection::Failed(m) => f.debug_tuple("Failed").field(m).finish(),
        }
    }
}

/// Stands in for a secret in `Debug` output.
pub struct Masked;

impl fmt::Debug for Masked {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("***")
    }
}

/// Which virtualised list of a profile a scroll event belongs to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ListKind {
    Topics,
    Groups,
}

#[derive(Debug)]
pub struct ClusterState {
    pub connection: Connection,
    /// Id of the latest connect attempt; results of any other are stale.
    pub attempt: u64,
    pub expanded: bool,
    pub topics: Load<Vec<TopicSummary>>,
    pub groups: Load<Vec<GroupSummary>>,
    pub topic_search: String,
    pub show_internal: bool,
    /// Vertical scroll offsets of the topic and group lists, for `visible_range`.
    pub topics_scroll: f32,
    pub groups_scroll: f32,
}

impl ClusterState {
    pub fn new() -> ClusterState {
        ClusterState {
            connection: Connection::Disconnected,
            attempt: 0,
            expanded: false,
            topics: Load::Idle,
            groups: Load::Idle,
            topic_search: String::new(),
            show_internal: false,
            topics_scroll: 0.0,
            groups_scroll: 0.0,
        }
    }

    /// Loaded topics whose name contains the search text (case-insensitive);
    /// internal topics only when `show_internal` is on.
    pub fn visible_topics(&self) -> Vec<&TopicSummary> {
        let Load::Ready(topics) = &self.topics else {
            return Vec::new();
        };
        let needle = self.topic_search.trim().to_lowercase();
        topics
            .iter()
            .filter(|t| self.show_internal || !t.internal)
            .filter(|t| needle.is_empty() || t.name.to_lowercase().contains(&needle))
            .collect()
    }

    /// The topic and group lists were replaced by another widget (hidden, or
    /// a status line while loading): their scrollables come back at the top,
    /// so the stored offsets must too, or `visible_range` would draw rows the
    /// widget does not show.
    pub fn lists_rebuilt(&mut self) {
        self.topics_scroll = 0.0;
        self.groups_scroll = 0.0;
    }

    /// After the search text or the internal-topics switch changed: a filter
    /// that leaves no topic replaces the list with "Empty", so its offset
    /// starts again at the top. A non-empty result keeps the scrollable, which
    /// clamps the offset the same way the view does.
    pub fn topic_filter_changed(&mut self) {
        if self.visible_topics().is_empty() {
            self.topics_scroll = 0.0;
        }
    }

    /// Forgets the cluster and everything loaded from it.
    pub fn reset(&mut self) {
        self.connection = Connection::Disconnected;
        self.topics = Load::Idle;
        self.groups = Load::Idle;
        self.lists_rebuilt();
    }
}

/// Connecting and the profile's lists; `App::update` dispatches to them.
impl App {
    /// Starts connecting `name` under a new attempt id. `password` is used as
    /// given; otherwise a SASL profile's password is read from the store in
    /// the background first (the profile shows as connecting meanwhile).
    pub(crate) fn connect(&mut self, name: String, password: Option<String>) -> Task<Message> {
        let Some(profile) = self.settings.profiles.iter().find(|p| p.name == name) else {
            return Task::none();
        };
        let sasl = matches!(
            profile.security,
            Security::SaslPlaintext | Security::SaslSsl
        );
        if self.clusters.get(&name).is_none_or(|s| {
            matches!(
                s.connection,
                Connection::Connecting | Connection::Connected(_)
            )
        }) {
            return Task::none();
        }
        let attempt = self.next_run_id();
        let Some(state) = self.clusters.get_mut(&name) else {
            return Task::none();
        };
        state.connection = Connection::Connecting;
        state.attempt = attempt;
        self.cancel_pending(&name);
        if sasl && password.is_none() {
            let (task, handle) = self
                .secret_task_as(
                    attempt,
                    SecretOp::Get {
                        profile: name.clone(),
                    },
                )
                .abortable();
            self.pending.entry(name).or_default().push(handle);
            return task;
        }
        self.start_connect(name, attempt, password)
    }

    /// Connects `name` (already `Connecting` under `attempt`) with `password`.
    pub(crate) fn start_connect(
        &mut self,
        name: String,
        attempt: u64,
        password: Option<String>,
    ) -> Task<Message> {
        let Some(profile) = self.settings.profiles.iter().find(|p| p.name == name) else {
            return Task::none();
        };
        let profile = profile.clone();
        let reply = name.clone();
        let (task, handle) = Task::perform(
            async move { Cluster::connect(&profile, password.as_deref()).await },
            move |r| Message::Connected(reply, attempt, r),
        )
        .abortable();
        self.cancel_pending(&name);
        self.pending.entry(name).or_default().push(handle);
        task
    }

    pub(crate) fn connected(
        &mut self,
        name: String,
        attempt: u64,
        result: Result<Cluster, Error>,
    ) -> Task<Message> {
        let Some(state) = self.clusters.get_mut(&name) else {
            return Task::none();
        };
        // A result of a cancelled or superseded attempt is stale.
        if !matches!(state.connection, Connection::Connecting) || state.attempt != attempt {
            return Task::none();
        }
        match result {
            Ok(cluster) => {
                state.connection = Connection::Connected(cluster);
                state.expanded = true;
                self.load_lists(name)
            }
            Err(e) => {
                let auth = matches!(e, Error::Auth { .. });
                state.connection = Connection::Failed(e.to_string());
                if auth {
                    // The stored password was refused: the next attempt asks.
                    self.secret_task(SecretOp::Delete { profile: name })
                } else {
                    Task::none()
                }
            }
        }
    }

    /// (Re)loads the topic and group lists of a connected profile.
    pub(crate) fn load_lists(&mut self, name: String) -> Task<Message> {
        let Some(state) = self.clusters.get_mut(&name) else {
            return Task::none();
        };
        let Connection::Connected(cluster) = &state.connection else {
            return Task::none();
        };
        let cluster = cluster.clone();
        state.topics = Load::Loading;
        state.groups = Load::Loading;
        state.lists_rebuilt();
        let (c, reply) = (cluster.clone(), name.clone());
        let (topics, topics_handle) =
            Task::perform(async move { c.topics(true).await }, move |r| {
                Message::TopicsLoaded(reply, r)
            })
            .abortable();
        let (c, reply) = (cluster.clone(), name.clone());
        let (groups, groups_handle) = Task::perform(async move { c.groups().await }, move |r| {
            Message::GroupsLoaded(reply, r)
        })
        .abortable();
        self.cancel_pending(&name);
        self.pending
            .insert(name, vec![topics_handle, groups_handle]);
        Task::batch([topics, groups])
    }

    pub(crate) fn cancel_pending(&mut self, name: &str) {
        for handle in self.pending.remove(name).unwrap_or_default() {
            handle.abort();
        }
    }

    /// Stops loading the topic and group lists of `name`; both show as not
    /// loaded, with the refresh button beside them. Late results are dropped:
    /// a list takes a result only while it is loading.
    pub(crate) fn cancel_lists(&mut self, name: &str) {
        let Some(state) = self.clusters.get(name) else {
            return;
        };
        if state.topics != Load::Loading && state.groups != Load::Loading {
            return;
        }
        // While connected, the profile's running tasks are its list loads.
        self.cancel_pending(name);
        if let Some(state) = self.clusters.get_mut(name) {
            if state.topics == Load::Loading {
                state.topics = Load::Idle;
            }
            if state.groups == Load::Loading {
                state.groups = Load::Idle;
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum Selection {
    None,
    Topic {
        profile: String,
        topic: String,
    },
    Group {
        profile: String,
        group: String,
    },
    /// The cluster overview of a connected profile.
    Overview {
        profile: String,
    },
}

impl Selection {
    /// The profile the selected object belongs to.
    pub fn profile(&self) -> Option<&str> {
        match self {
            Selection::None => None,
            Selection::Topic { profile, .. }
            | Selection::Group { profile, .. }
            | Selection::Overview { profile } => Some(profile),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn topic(name: &str) -> TopicSummary {
        TopicSummary {
            name: name.into(),
            partitions: 1,
            internal: name.starts_with("__"),
        }
    }

    /// A list whose scrollable is replaced (profile collapsed, lists
    /// reloading, a filter that leaves nothing) comes back at the top, and so
    /// must its stored offset; a filter that still lists topics keeps it.
    #[test]
    fn list_offsets_restart_when_the_lists_are_rebuilt() {
        use crate::app::Message;
        use crate::state::ListKind;
        let mut a = crate::app::test_support::connected_app("local");
        let topics = (0..100).map(|i| topic(&format!("t{i}"))).collect();
        let _ = a.update(Message::TopicsLoaded("local".into(), Ok(topics)));
        let _ = a.update(Message::GroupsLoaded("local".into(), Ok(vec![])));
        let scroll = |a: &mut crate::app::test_support::TestApp| {
            for kind in [ListKind::Topics, ListKind::Groups] {
                let _ = a.update(Message::ListScrolled("local".into(), kind, 500.0));
            }
        };
        let offsets = |a: &App| {
            let c = &a.clusters["local"];
            (c.topics_scroll, c.groups_scroll)
        };
        scroll(&mut a);
        let _ = a.update(Message::ToggleProfile("local".into()));
        assert_eq!(offsets(&a), (0.0, 0.0), "collapsed");
        let _ = a.update(Message::ToggleProfile("local".into()));
        scroll(&mut a);
        let _ = a.update(Message::Refresh("local".into()));
        assert_eq!(offsets(&a), (0.0, 0.0), "reload");
        let topics = (0..100).map(|i| topic(&format!("t{i}"))).collect();
        let _ = a.update(Message::TopicsLoaded("local".into(), Ok(topics)));
        scroll(&mut a);
        let _ = a.update(Message::TopicSearch("local".into(), "t1".into()));
        assert_eq!(offsets(&a), (500.0, 500.0), "the list stayed");
        let _ = a.update(Message::TopicSearch("local".into(), "no such topic".into()));
        assert_eq!(offsets(&a).0, 0.0, "\"Empty\" instead of the list");
    }

    #[test]
    fn debug_hides_typed_password() {
        let mut s = ClusterState::new();
        s.connection = Connection::NeedsPassword {
            input: "s3cret".into(),
        };
        let out = format!("{s:?}");
        assert!(!out.contains("s3cret"), "{out}");
        assert!(out.contains("NeedsPassword"), "{out}");
    }

    #[test]
    fn visible_topics_empty_until_loaded() {
        let mut s = ClusterState::new();
        assert!(s.visible_topics().is_empty());
        s.topics = Load::Ready(vec![topic("Orders"), topic("__schemas")]);
        s.topic_search = "orD".into();
        assert_eq!(s.visible_topics().len(), 1);
        s.topic_search = "schem".into();
        assert!(s.visible_topics().is_empty());
        s.show_internal = true;
        assert_eq!(s.visible_topics()[0].name, "__schemas");
    }
}
