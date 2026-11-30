//! Throughput statistics: the charts of a topic and of a consumer group and
//! the cluster overview. Nothing is polled until one of them is open, and
//! polling stops when it is left: on connect the cluster sees no extra load.
//!
//! Every sample is a set of offsets (end offsets of partitions, committed
//! offsets of groups); `metrics` turns their sums into rates.

use std::collections::{BTreeMap, HashMap};
use std::time::Duration;

use iced::Task;
use kafka_explorer_core::{GroupOffsets, GroupSummary, PartitionOffset, TopicSummary};

use super::Selection;
use super::metrics::{ChartWindow, Counter, Gauge};
use crate::app::{App, Message};
use crate::strings;

/// How often a topic's or a group's charts are sampled.
pub const SAMPLE_EVERY: Duration = Duration::from_secs(5);
/// How often the overview is sampled: it reads every topic and group.
pub const OVERVIEW_EVERY: Duration = Duration::from_secs(10);
/// A topic's history is rebuilt from message timestamps for this long…
const HISTORY_SPAN_MS: i64 = 60 * 60 * 1000;
/// …one point a minute, and over the last five minutes (the short window)
/// one every 15 s: 75 batched requests in all.
const HISTORY_STEP_MS: i64 = 60 * 1000;
const RECENT_SPAN_MS: i64 = 5 * 60 * 1000;
const RECENT_STEP_MS: i64 = 15 * 1000;

/// The times a topic's history is read at, oldest first, all before `now_ms`.
fn history_times(now_ms: i64) -> Vec<i64> {
    let recent_from = now_ms - RECENT_SPAN_MS;
    let older = (0..)
        .map(|i| now_ms - HISTORY_SPAN_MS + i * HISTORY_STEP_MS)
        .take_while(|&t| t < recent_from);
    let recent = (0..RECENT_SPAN_MS / RECENT_STEP_MS).map(|i| recent_from + i * RECENT_STEP_MS);
    older.chain(recent).collect()
}
/// Rates over pauses longer than this are not drawn.
pub const MAX_GAP_MS: i64 = 3 * 60 * 1000;

/// What a monitor watches.
#[derive(Debug, Clone, PartialEq)]
pub enum Target {
    Topic(String),
    Group(String),
    Overview,
}

/// The statistics being collected for the open topic, group or overview.
#[derive(Debug)]
pub struct Monitor {
    pub profile: String,
    pub target: Target,
    pub window: ChartWindow,
    /// Id of the request whose answer is awaited; any other is stale.
    pub request_id: u64,
    pub in_flight: bool,
    /// A topic's history is still being read; live samples wait for it.
    pub loading_history: bool,
    /// The last request's error, cleared by the next success.
    pub error: Option<String>,
    pub data: Data,
}

#[derive(Debug)]
pub enum Data {
    Topic(TopicStats),
    Group(GroupStats),
    Overview(Box<OverviewStats>),
}

#[derive(Debug, Default)]
pub struct TopicStats {
    /// Sum of the end offsets: messages in.
    pub total: Counter,
    pub partitions: BTreeMap<i32, Counter>,
    /// One line per partition instead of the total.
    pub by_partition: bool,
}

#[derive(Debug, Default)]
pub struct GroupStats {
    /// Sum of the committed offsets: messages the group has processed.
    pub consumed: Counter,
    /// Sum of the end offsets of the same partitions: messages in.
    pub incoming: Counter,
    pub lag: Gauge,
}

#[derive(Debug, Default)]
pub struct OverviewStats {
    pub incoming: Counter,
    pub consumed: Counter,
    pub lag: Gauge,
    pub topics: BTreeMap<String, TopicRow>,
    pub groups: BTreeMap<String, GroupRow>,
    pub partitions: usize,
    /// A sample has arrived: until then the tiles show "…".
    pub sampled: bool,
}

#[derive(Debug, Default)]
pub struct TopicRow {
    pub partitions: i32,
    pub end: Counter,
}

#[derive(Debug, Default)]
pub struct GroupRow {
    pub state: String,
    pub members: usize,
    pub consumed: Counter,
    pub lag: Gauge,
}

/// How a group copes with its incoming messages, judged by its lag.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Health {
    /// Fewer than two samples so far.
    Unknown,
    KeepingUp,
    CatchingUp,
    FallingBehind,
}

/// Judges a lag that changed by `change` to reach `lag`: a change within 2 %
/// of the lag (at least 10 messages, as groups commit in batches) is noise.
pub fn health(change: Option<i64>, lag: i64) -> Health {
    let Some(change) = change else {
        return Health::Unknown;
    };
    let noise = (lag / 50).max(10);
    if change > noise {
        Health::FallingBehind
    } else if change < -noise {
        Health::CatchingUp
    } else {
        Health::KeepingUp
    }
}

/// One answer from the cluster.
#[derive(Debug, Clone)]
pub enum Sample {
    Topic(Vec<PartitionOffset>),
    Group {
        committed: Vec<PartitionOffset>,
        ends: Vec<PartitionOffset>,
    },
    Overview {
        topics: Vec<TopicSummary>,
        ends: Vec<PartitionOffset>,
        groups: Vec<GroupSummary>,
        committed: Vec<GroupOffsets>,
        /// The committed offsets could not be read; the groups' figures pause.
        groups_error: Option<String>,
    },
}

fn sum(offsets: &[PartitionOffset]) -> i64 {
    offsets.iter().map(|o| o.offset.max(0)).sum()
}

/// Lag of committed offsets against the end offsets in `ends`; partitions
/// without a known end are left out.
fn lag_of(committed: &[PartitionOffset], ends: &HashMap<(&str, i32), i64>) -> i64 {
    committed
        .iter()
        .filter_map(|c| {
            ends.get(&(c.topic.as_str(), c.partition))
                .map(|end| (end - c.offset).max(0))
        })
        .sum()
}

fn end_map(ends: &[PartitionOffset]) -> HashMap<(&str, i32), i64> {
    ends.iter()
        .map(|e| ((e.topic.as_str(), e.partition), e.offset))
        .collect()
}

impl TopicStats {
    pub fn add(&mut self, at_ms: i64, ends: &[PartitionOffset]) {
        self.total.push(at_ms, sum(ends));
        for e in ends {
            self.partitions
                .entry(e.partition)
                .or_default()
                .push(at_ms, e.offset);
        }
    }
}

impl GroupStats {
    pub fn add(&mut self, at_ms: i64, committed: &[PartitionOffset], ends: &[PartitionOffset]) {
        let ends = end_map(ends);
        let incoming: i64 = committed
            .iter()
            .filter_map(|c| ends.get(&(c.topic.as_str(), c.partition)))
            .sum();
        self.consumed.push(at_ms, sum(committed));
        self.incoming.push(at_ms, incoming);
        self.lag.push(at_ms, lag_of(committed, &ends));
    }
}

impl OverviewStats {
    /// A full sample: topics, groups and their committed offsets.
    pub fn add(
        &mut self,
        at_ms: i64,
        topics: &[TopicSummary],
        ends: &[PartitionOffset],
        groups: &[GroupSummary],
        committed: &[GroupOffsets],
    ) {
        self.add_topics(at_ms, topics, ends, groups);
        let end_by_partition = end_map(ends);
        let (mut consumed, mut lag) = (0, 0);
        for g in committed {
            let row = self.groups.entry(g.group.clone()).or_default();
            let group_lag = lag_of(&g.offsets, &end_by_partition);
            row.consumed.push(at_ms, sum(&g.offsets));
            row.lag.push(at_ms, group_lag);
            consumed += sum(&g.offsets);
            lag += group_lag;
        }
        self.consumed.push(at_ms, consumed);
        self.lag.push(at_ms, lag);
    }

    /// The topics' end offsets and the group list, without committed offsets
    /// (they could not be read): the groups' figures keep their last values.
    pub fn add_topics(
        &mut self,
        at_ms: i64,
        topics: &[TopicSummary],
        ends: &[PartitionOffset],
        groups: &[GroupSummary],
    ) {
        let mut end_by_topic: HashMap<&str, i64> = HashMap::new();
        for e in ends {
            *end_by_topic.entry(e.topic.as_str()).or_default() += e.offset.max(0);
        }
        // Topics and groups that are gone leave the tables.
        self.topics
            .retain(|name, _| topics.iter().any(|t| &t.name == name));
        self.groups
            .retain(|name, _| groups.iter().any(|g| &g.name == name));
        self.partitions = 0;
        for t in topics.iter().filter(|t| !t.internal) {
            let row = self.topics.entry(t.name.clone()).or_default();
            row.partitions = t.partitions;
            self.partitions += usize::try_from(t.partitions).unwrap_or(0);
            if let Some(&end) = end_by_topic.get(t.name.as_str()) {
                row.end.push(at_ms, end);
            }
        }
        for g in groups {
            let row = self.groups.entry(g.name.clone()).or_default();
            row.state = g.state.clone();
            row.members = g.members;
        }
        self.incoming.push(at_ms, end_by_topic.values().sum());
        self.sampled = true;
    }
}

fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

impl Monitor {
    fn new(profile: String, target: Target) -> Monitor {
        let data = match &target {
            Target::Topic(_) => Data::Topic(TopicStats::default()),
            Target::Group(_) => Data::Group(GroupStats::default()),
            Target::Overview => Data::Overview(Box::default()),
        };
        Monitor {
            profile,
            target,
            window: ChartWindow::default(),
            request_id: 0,
            in_flight: false,
            loading_history: false,
            error: None,
            data,
        }
    }

    pub fn interval(&self) -> Duration {
        match self.target {
            Target::Overview => OVERVIEW_EVERY,
            _ => SAMPLE_EVERY,
        }
    }
}

impl App {
    /// Whether the monitor is on screen: the overview, or the charts tab of
    /// the open topic or group. Only then is the cluster polled.
    pub(crate) fn monitor_visible(&self) -> bool {
        match &self.monitor {
            // The profile form covers the right pane: nothing to poll for.
            Some(_) if self.form.is_some() => false,
            Some(m) => m.target == Target::Overview || self.charts_open,
            None => false,
        }
    }

    /// Ticks while the monitor is on screen.
    pub(crate) fn monitor_subscription(&self) -> iced::Subscription<Message> {
        match &self.monitor {
            Some(m) if self.monitor_visible() => {
                iced::time::every(m.interval()).map(|_| Message::MonitorTick)
            }
            _ => iced::Subscription::none(),
        }
    }

    /// Stops polling and forgets the statistics.
    pub(crate) fn close_monitor(&mut self) {
        if let Some(handle) = self.monitor_handle.take() {
            handle.abort();
        }
        self.monitor = None;
        self.charts_open = false;
    }

    /// Opens the cluster overview of `profile` in the right pane.
    pub(crate) fn open_overview(&mut self, profile: String) -> Task<Message> {
        self.close_form();
        self.close_reading();
        self.close_group_view();
        self.selection = Selection::Overview {
            profile: profile.clone(),
        };
        self.monitor = Some(Monitor::new(profile, Target::Overview));
        self.request_sample()
    }

    /// Shows the charts (`true`) or the messages / lag table of the open topic
    /// or group. Statistics already collected for it are kept while it stays
    /// selected; polling runs only while the charts are shown.
    pub(crate) fn show_charts(&mut self, on: bool) -> Task<Message> {
        if !on {
            self.charts_open = false;
            if let Some(handle) = self.monitor_handle.take() {
                handle.abort();
            }
            if let Some(m) = &mut self.monitor {
                m.in_flight = false;
                m.loading_history = false;
            }
            return Task::none();
        }
        let (profile, target) = match (&self.reading, &self.group_view) {
            (Some(r), _) => (r.profile.clone(), Target::Topic(r.topic.clone())),
            (None, Some(g)) => (g.profile.clone(), Target::Group(g.group.clone())),
            (None, None) => return Task::none(),
        };
        self.charts_open = true;
        let fresh = self
            .monitor
            .as_ref()
            .is_none_or(|m| m.profile != profile || m.target != target);
        if fresh {
            self.monitor = Some(Monitor::new(profile, target.clone()));
        }
        match target {
            Target::Topic(_) if fresh => self.request_history(),
            _ => self.request_sample(),
        }
    }

    pub(crate) fn chart_window(&mut self, window: ChartWindow) {
        if let Some(m) = &mut self.monitor {
            m.window = window;
        }
    }

    pub(crate) fn chart_by_partition(&mut self, on: bool) {
        if let Some(Monitor {
            data: Data::Topic(t),
            ..
        }) = &mut self.monitor
        {
            t.by_partition = on;
        }
    }

    pub(crate) fn monitor_tick(&mut self) -> Task<Message> {
        match &self.monitor {
            Some(m) if self.monitor_visible() && !m.in_flight && !m.loading_history => {
                self.request_sample()
            }
            _ => Task::none(),
        }
    }

    /// Reads a topic's offsets at past times, so its chart opens with the
    /// last hour already drawn.
    fn request_history(&mut self) -> Task<Message> {
        let id = self.next_run_id();
        let Some(profile) = self.monitor.as_ref().map(|m| m.profile.clone()) else {
            return Task::none();
        };
        let cluster = self.cluster_of(&profile);
        let Some(m) = &mut self.monitor else {
            return Task::none();
        };
        let Target::Topic(topic) = m.target.clone() else {
            return Task::none();
        };
        let Some(cluster) = cluster else {
            m.error = Some(strings::NOT_CONNECTED.to_string());
            return Task::none();
        };
        m.request_id = id;
        m.loading_history = true;
        let times = history_times(now_ms());
        let (task, handle) = Task::perform(
            async move {
                let offsets = cluster.offsets_at_times(&topic, times.clone()).await?;
                Ok(times.into_iter().zip(offsets).collect())
            },
            move |r| Message::MonitorHistory(id, r),
        )
        .abortable();
        self.monitor_handle = Some(handle);
        task
    }

    pub(crate) fn monitor_history(
        &mut self,
        id: u64,
        result: Result<Vec<(i64, Vec<PartitionOffset>)>, kafka_explorer_core::Error>,
    ) -> Task<Message> {
        let Some(m) = &mut self.monitor else {
            return Task::none();
        };
        if m.request_id != id {
            return Task::none();
        }
        self.monitor_handle = None;
        m.loading_history = false;
        match result {
            Ok(points) => {
                if let Data::Topic(t) = &mut m.data {
                    for (at, offsets) in points {
                        t.add(at, &offsets);
                    }
                }
            }
            // Without history the chart still fills from live samples.
            Err(e) => m.error = Some(e.to_string()),
        }
        self.request_sample()
    }

    /// Asks the cluster for the offsets the monitor's target needs.
    fn request_sample(&mut self) -> Task<Message> {
        let id = self.next_run_id();
        let Some(profile) = self.monitor.as_ref().map(|m| m.profile.clone()) else {
            return Task::none();
        };
        let cluster = self.cluster_of(&profile);
        let Some(m) = &mut self.monitor else {
            return Task::none();
        };
        let Some(cluster) = cluster else {
            m.error = Some(strings::NOT_CONNECTED.to_string());
            return Task::none();
        };
        m.request_id = id;
        m.in_flight = true;
        let target = m.target.clone();
        let (task, handle) = Task::perform(
            async move {
                let at = now_ms();
                let sample = match target {
                    Target::Topic(topic) => {
                        Sample::Topic(cluster.end_offsets(Some(vec![topic])).await?)
                    }
                    Target::Group(group) => {
                        let committed = cluster
                            .committed_offsets(vec![group])
                            .await?
                            .pop()
                            .map(|g| g.offsets)
                            .unwrap_or_default();
                        let mut topics: Vec<String> =
                            committed.iter().map(|c| c.topic.clone()).collect();
                        topics.dedup();
                        let ends = if topics.is_empty() {
                            Vec::new()
                        } else {
                            cluster.end_offsets(Some(topics)).await?
                        };
                        Sample::Group { committed, ends }
                    }
                    Target::Overview => {
                        let topics = cluster.topics(false).await?;
                        let ends = cluster.end_offsets(None).await?;
                        let groups = cluster.groups().await?;
                        let names = groups.iter().map(|g| g.name.clone()).collect();
                        // One group the profile may not read (no ACL) must not
                        // hide the topics: its error is shown, the rest stays.
                        let (committed, groups_error) = match cluster.committed_offsets(names).await
                        {
                            Ok(c) => (c, None),
                            Err(e) => (Vec::new(), Some(e.to_string())),
                        };
                        Sample::Overview {
                            topics,
                            ends,
                            groups,
                            committed,
                            groups_error,
                        }
                    }
                };
                Ok((at, sample))
            },
            move |r| Message::MonitorSampled(id, r),
        )
        .abortable();
        self.monitor_handle = Some(handle);
        task
    }

    pub(crate) fn monitor_sampled(
        &mut self,
        id: u64,
        result: Result<(i64, Sample), kafka_explorer_core::Error>,
    ) {
        let Some(m) = &mut self.monitor else {
            return;
        };
        if m.request_id != id {
            return;
        }
        self.monitor_handle = None;
        m.in_flight = false;
        let (at, sample) = match result {
            Ok(ok) => ok,
            Err(e) => {
                m.error = Some(e.to_string());
                return;
            }
        };
        m.error = match &sample {
            Sample::Overview { groups_error, .. } => groups_error.clone(),
            _ => None,
        };
        match (&mut m.data, sample) {
            (Data::Topic(t), Sample::Topic(ends)) => t.add(at, &ends),
            (Data::Group(g), Sample::Group { committed, ends }) => g.add(at, &committed, &ends),
            (
                Data::Overview(o),
                Sample::Overview {
                    topics,
                    ends,
                    groups,
                    committed,
                    groups_error,
                },
            ) => {
                // Without committed offsets the groups' sums would drop to 0.
                if groups_error.is_none() {
                    o.add(at, &topics, &ends, &groups, &committed);
                } else {
                    o.add_topics(at, &topics, &ends, &groups);
                }
            }
            _ => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn po(topic: &str, partition: i32, offset: i64) -> PartitionOffset {
        PartitionOffset {
            topic: topic.into(),
            partition,
            offset,
        }
    }

    #[test]
    fn history_is_finer_over_the_last_five_minutes() {
        let now = 10 * HISTORY_SPAN_MS;
        let times = history_times(now);
        assert_eq!(times.len(), 75);
        assert_eq!(times[0], now - HISTORY_SPAN_MS);
        assert!(times.windows(2).all(|w| w[0] < w[1]));
        assert_eq!(times[55], now - RECENT_SPAN_MS);
        assert_eq!(times[55] - times[54], 60_000);
        assert_eq!(times[56] - times[55], 15_000);
        assert!(*times.last().unwrap() < now);
    }

    #[test]
    fn health_ignores_batch_noise() {
        assert_eq!(health(None, 100), Health::Unknown);
        assert_eq!(health(Some(5), 0), Health::KeepingUp);
        assert_eq!(health(Some(11), 0), Health::FallingBehind);
        assert_eq!(health(Some(-11), 100), Health::CatchingUp);
        // 2 % of a lag of 10 000 is 200.
        assert_eq!(health(Some(150), 10_000), Health::KeepingUp);
        assert_eq!(health(Some(250), 10_000), Health::FallingBehind);
    }

    #[test]
    fn topic_rate_comes_from_end_offsets() {
        let mut t = TopicStats::default();
        t.add(0, &[po("a", 0, 100), po("a", 1, 50)]);
        t.add(5_000, &[po("a", 0, 150), po("a", 1, 100)]);
        assert_eq!(t.total.latest_rate(), Some(20.0));
        assert_eq!(t.partitions[&0].latest_rate(), Some(10.0));
        assert_eq!(t.partitions.len(), 2);
    }

    #[test]
    fn group_compares_consumed_with_incoming() {
        let mut g = GroupStats::default();
        g.add(0, &[po("a", 0, 10)], &[po("a", 0, 100), po("b", 0, 7)]);
        g.add(10_000, &[po("a", 0, 60)], &[po("a", 0, 200), po("b", 0, 9)]);
        assert_eq!(g.consumed.latest_rate(), Some(5.0));
        assert_eq!(g.incoming.latest_rate(), Some(10.0), "only its partitions");
        assert_eq!(g.lag.last(), Some(140));
        assert_eq!(health(g.lag.change_since(0), 140), Health::FallingBehind);
    }

    #[test]
    fn overview_sums_topics_and_groups() {
        let topics = vec![
            TopicSummary {
                name: "a".into(),
                partitions: 2,
                internal: false,
            },
            TopicSummary {
                name: "b".into(),
                partitions: 1,
                internal: false,
            },
        ];
        let groups = vec![GroupSummary {
            name: "g".into(),
            state: "Stable".into(),
            members: 2,
        }];
        let mut o = OverviewStats::default();
        let committed = |n| {
            vec![GroupOffsets {
                group: "g".into(),
                offsets: vec![po("a", 0, n)],
            }]
        };
        o.add(
            0,
            &topics,
            &[po("a", 0, 10), po("a", 1, 10), po("b", 0, 5)],
            &groups,
            &committed(4),
        );
        o.add(
            10_000,
            &topics,
            &[po("a", 0, 60), po("a", 1, 10), po("b", 0, 55)],
            &groups,
            &committed(24),
        );
        assert!(o.sampled);
        assert_eq!(o.partitions, 3);
        assert_eq!(o.incoming.latest_rate(), Some(10.0));
        assert_eq!(o.consumed.latest_rate(), Some(2.0));
        assert_eq!(o.topics["a"].end.latest_rate(), Some(5.0));
        assert_eq!(o.groups["g"].lag.last(), Some(36));
        assert_eq!(o.groups["g"].members, 2);
        assert_eq!(o.lag.last(), Some(36));

        // A topic that disappears leaves the table.
        o.add(
            20_000,
            &topics[..1],
            &[po("a", 0, 70)],
            &groups,
            &committed(30),
        );
        assert!(!o.topics.contains_key("b"));
    }

    mod app {
        use super::po;
        use crate::app::test_support::*;
        use crate::app::{App, Message};
        use crate::state::Selection;
        use crate::state::metrics::ChartWindow;
        use crate::state::monitor::{Data, Sample, Target};

        fn target(a: &App) -> Option<Target> {
            a.monitor.as_ref().map(|m| m.target.clone())
        }

        #[test]
        fn connecting_polls_nothing() {
            let a = connected_app("local");
            assert!(a.monitor.is_none());
            assert!(!a.monitor_visible());
        }

        #[test]
        fn overview_polls_while_open_and_stops_when_left() {
            let mut a = connected_app("local");
            let _ = a.update(Message::OpenOverview("local".into()));
            assert_eq!(
                a.selection,
                Selection::Overview {
                    profile: "local".into()
                }
            );
            assert_eq!(target(&a), Some(Target::Overview));
            assert!(a.monitor_visible());
            assert!(
                a.monitor.as_ref().unwrap().in_flight,
                "first sample at once"
            );
            let _ = a.update(Message::SelectTopic("local".into(), "orders".into()));
            assert!(a.monitor.is_none(), "leaving the overview stops it");
            assert!(!a.monitor_visible());
        }

        #[test]
        fn the_profile_form_pauses_the_overview() {
            let mut a = connected_app("local");
            let _ = a.update(Message::OpenOverview("local".into()));
            let _ = a.update(Message::NewProfile);
            assert!(!a.monitor_visible());
        }

        #[test]
        fn disconnect_closes_the_overview() {
            let mut a = connected_app("local");
            let _ = a.update(Message::OpenOverview("local".into()));
            let _ = a.update(Message::Disconnect("local".into()));
            assert!(a.monitor.is_none());
            assert_eq!(a.selection, Selection::None);
        }

        #[test]
        fn topic_charts_read_history_first_and_poll_only_while_shown() {
            let mut a = connected_app("local");
            let _ = a.update(Message::SelectTopic("local".into(), "orders".into()));
            assert!(a.monitor.is_none(), "messages tab: nothing polled");
            let _ = a.update(Message::ShowCharts(true));
            assert!(a.charts_open);
            assert_eq!(target(&a), Some(Target::Topic("orders".into())));
            let m = a.monitor.as_ref().unwrap();
            assert!(m.loading_history && !m.in_flight);
            // Ticks wait for the history.
            let _ = a.update(Message::MonitorTick);
            assert!(!a.monitor.as_ref().unwrap().in_flight);

            let _ = a.update(Message::ShowCharts(false));
            assert!(!a.monitor_visible());
            assert!(a.monitor.is_some(), "kept while the topic stays selected");
            let _ = a.update(Message::MonitorTick);
            assert!(
                !a.monitor.as_ref().unwrap().in_flight,
                "no polling on the messages tab"
            );
        }

        #[test]
        fn group_charts_sample_and_keep_their_history_between_tabs() {
            let mut a = connected_app("local");
            let _ = a.update(Message::SelectGroup("local".into(), "billing".into()));
            let _ = a.update(Message::ShowCharts(true));
            assert_eq!(target(&a), Some(Target::Group("billing".into())));
            let id = a.monitor.as_ref().unwrap().request_id;
            let sample = |n: i64| {
                Ok((
                    n * 5_000,
                    Sample::Group {
                        committed: vec![po("t", 0, n * 10)],
                        ends: vec![po("t", 0, n * 30)],
                    },
                ))
            };
            let _ = a.update(Message::MonitorSampled(id, sample(1)));
            assert!(!a.monitor.as_ref().unwrap().in_flight);
            let _ = a.update(Message::MonitorTick);
            let id = a.monitor.as_ref().unwrap().request_id;
            let _ = a.update(Message::MonitorSampled(id, sample(2)));
            let Some(Data::Group(g)) = a.monitor.as_ref().map(|m| &m.data) else {
                panic!("group data");
            };
            assert_eq!(g.consumed.latest_rate(), Some(2.0));
            assert_eq!(g.lag.last(), Some(40));

            let _ = a.update(Message::ShowCharts(false));
            let _ = a.update(Message::ShowCharts(true));
            let Some(Data::Group(g)) = a.monitor.as_ref().map(|m| &m.data) else {
                panic!("group data");
            };
            assert_eq!(g.consumed.len(), 2, "history kept");
        }

        #[test]
        fn stale_answers_are_dropped() {
            let mut a = connected_app("local");
            let _ = a.update(Message::OpenOverview("local".into()));
            let id = a.monitor.as_ref().unwrap().request_id;
            let _ = a.update(Message::MonitorSampled(
                id + 100,
                Ok((1, Sample::Topic(vec![]))),
            ));
            assert!(a.monitor.as_ref().unwrap().in_flight);
        }

        #[test]
        fn errors_are_shown_and_cleared() {
            let mut a = connected_app("local");
            let _ = a.update(Message::OpenOverview("local".into()));
            let id = a.monitor.as_ref().unwrap().request_id;
            let _ = a.update(Message::MonitorSampled(
                id,
                Err(kafka_explorer_core::Error::Other {
                    detail: "boom".into(),
                }),
            ));
            assert!(a.monitor.as_ref().unwrap().error.is_some());
            let _ = a.update(Message::MonitorTick);
            let id = a.monitor.as_ref().unwrap().request_id;
            let _ = a.update(Message::MonitorSampled(
                id,
                Ok((
                    1,
                    Sample::Overview {
                        topics: vec![],
                        ends: vec![],
                        groups: vec![],
                        committed: vec![],
                        groups_error: None,
                    },
                )),
            ));
            assert!(a.monitor.as_ref().unwrap().error.is_none());
        }

        #[test]
        fn window_and_partition_switches_apply() {
            let mut a = connected_app("local");
            let _ = a.update(Message::SelectTopic("local".into(), "orders".into()));
            let _ = a.update(Message::ShowCharts(true));
            let _ = a.update(Message::ChartWindow(ChartWindow::OneHour));
            let _ = a.update(Message::ChartByPartition(true));
            let m = a.monitor.as_ref().unwrap();
            assert_eq!(m.window, ChartWindow::OneHour);
            assert!(matches!(&m.data, Data::Topic(t) if t.by_partition));
        }
    }
}
