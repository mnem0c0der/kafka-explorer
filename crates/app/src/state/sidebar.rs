//! Sidebar state: one `ClusterState` per profile, and the current selection.

use kafka_explorer_core::{Cluster, GroupSummary, TopicSummary};

/// A list fetched from the cluster.
#[derive(Debug, Clone, PartialEq)]
pub enum Load<T> {
    Idle,
    Loading,
    Ready(T),
    Failed(String),
}

#[derive(Debug)]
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

/// Which virtualised list of a profile a scroll event belongs to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ListKind {
    Topics,
    Groups,
}

#[derive(Debug)]
pub struct ClusterState {
    pub connection: Connection,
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

    /// Forgets the cluster and everything loaded from it.
    pub fn reset(&mut self) {
        self.connection = Connection::Disconnected;
        self.topics = Load::Idle;
        self.groups = Load::Idle;
        self.topics_scroll = 0.0;
        self.groups_scroll = 0.0;
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum Selection {
    None,
    Topic { profile: String, topic: String },
    Group { profile: String, group: String },
}

impl Selection {
    /// The profile the selected object belongs to.
    pub fn profile(&self) -> Option<&str> {
        match self {
            Selection::None => None,
            Selection::Topic { profile, .. } | Selection::Group { profile, .. } => Some(profile),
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
