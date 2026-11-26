//! The reading panel's state: the form fields, the record window, the
//! selection and the status of the running read.

use std::fmt;
use std::time::Duration;

use iced::Task;
use iced::futures::{Stream, StreamExt};
use iced::widget::{combo_box, pane_grid, text_editor};
use kafka_explorer_core::{
    DecoderChoice, PartitionBounds, Partitions, ReadEvent, ReadRequest, Record, SchemaSet, StartAt,
    Window,
};

use super::{Connection, Load, Selection};
use crate::app::{App, Message};
use crate::{format, strings};

/// Messages per page outside the "last N" mode.
pub const PAGE_SIZE: usize = 500;
/// Events are handed to `update` in batches gathered for at most this long:
/// every message rebuilds the visible rows, so a message per record (or per
/// channel-full of 256) held a burst to a few thousand rows a second.
const BATCH_WINDOW: Duration = Duration::from_millis(50);
/// Most events in one batch; the window keeps no more records than this anyway.
const BATCH_MAX: usize = 5_000;
/// Default of the "last N" field.
const DEFAULT_LAST_N: &str = "100";
/// Most text the detail view holds; a longer value is cut in the view only.
/// The editor lays out its whole text when it is created: 64 KiB take about
/// 50 ms in a release build, 256 KiB about 200 ms (measured with
/// `text_editor::Content::with_text`).
pub const DETAIL_MAX_BYTES: usize = 64 * 1024;

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum StartChoice {
    Beginning,
    LastN,
    Offset,
    Timestamp,
}

#[derive(Debug, Clone, PartialEq)]
pub enum ReadStatus {
    Idle,
    Running,
    PageEnd,
    Following,
    Finished,
    Failed(String),
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum DetailTab {
    Value,
    Key,
    Headers,
}

/// One edited field of the reading panel.
#[derive(Debug, Clone, PartialEq)]
pub enum ReadField {
    Start(StartChoice),
    LastN(String),
    Offset(String),
    Timestamp(String),
    Partition(Option<i32>),
    Filter(String),
    Follow(bool),
}

pub struct Reading {
    pub profile: String,
    pub topic: String,
    pub bounds: Load<Vec<PartitionBounds>>,
    /// Id of the bounds load whose result is awaited; any other is stale.
    pub bounds_request: u64,
    pub start: StartChoice,
    pub last_n: String,
    pub offset: String,
    pub timestamp: String,
    /// `None` — all partitions.
    pub partition: Option<i32>,
    pub filter: String,
    pub follow: bool,
    pub decoder: DecoderChoice,
    pub window: Window,
    pub selected: Option<(i32, i64)>,
    pub tab: DetailTab,
    pub status: ReadStatus,
    pub next: Option<Vec<(i32, i64)>>,
    /// The first page's request of the current read: «Ещё» continues it,
    /// whatever the form fields say now.
    pub active: Option<ReadRequest>,
    pub scanned: u64,
    pub matched: u64,
    pub evicted: u64,
    pub input_error: Option<String>,
    pub run_id: u64,
    /// Counts of the earlier pages of this read: the reader counts each page from zero.
    pub page_base: (u64, u64),
    /// Vertical offset of the message table, for `visible_range`.
    pub scroll_y: f32,
    /// The detail view's text for the selected record and tab (read-only editor).
    pub detail: text_editor::Content,
    /// The detail text was cut at `DETAIL_MAX_BYTES`.
    pub detail_cut: bool,
}

impl Reading {
    pub fn new(profile: &str, topic: &str, decoder: DecoderChoice) -> Reading {
        Reading {
            profile: profile.to_string(),
            topic: topic.to_string(),
            bounds: Load::Idle,
            bounds_request: 0,
            start: StartChoice::LastN,
            last_n: DEFAULT_LAST_N.to_string(),
            offset: String::new(),
            timestamp: String::new(),
            partition: None,
            filter: String::new(),
            follow: false,
            decoder,
            window: Window::default(),
            selected: None,
            tab: DetailTab::Value,
            status: ReadStatus::Idle,
            next: None,
            active: None,
            scanned: 0,
            matched: 0,
            evicted: 0,
            input_error: None,
            run_id: 0,
            page_base: (0, 0),
            scroll_y: 0.0,
            detail: text_editor::Content::new(),
            detail_cut: false,
        }
    }

    /// The first page's request from the form fields, or what is wrong with them.
    pub fn request(&self) -> Result<ReadRequest, String> {
        let start = match self.start {
            StartChoice::Beginning => StartAt::Beginning,
            StartChoice::LastN => match self.last_n.trim().parse::<u64>() {
                Ok(n) if n > 0 => StartAt::LastN(n),
                _ => return Err(strings::LAST_N_INVALID.to_string()),
            },
            StartChoice::Offset => {
                let partition = self
                    .partition
                    .ok_or_else(|| strings::OFFSET_NEEDS_PARTITION.to_string())?;
                match self.offset.trim().parse::<i64>() {
                    Ok(offset) if offset >= 0 => StartAt::Offset { partition, offset },
                    _ => return Err(strings::OFFSET_INVALID.to_string()),
                }
            }
            StartChoice::Timestamp => format::parse_timestamp(&self.timestamp)
                .map(StartAt::Timestamp)
                .ok_or_else(|| strings::TIMESTAMP_INVALID.to_string())?,
        };
        let filter = self.filter.trim();
        Ok(ReadRequest {
            topic: self.topic.clone(),
            start,
            partitions: match self.partition {
                None => Partitions::All,
                Some(p) => Partitions::One(p),
            },
            // "Last N" reads to the end of every partition: a page limit would
            // cut the tail with no way to read on. The window bounds memory.
            page_size: if self.start == StartChoice::LastN {
                usize::MAX
            } else {
                PAGE_SIZE
            },
            filter: (!filter.is_empty()).then(|| filter.to_string()),
            follow: self.follow,
        })
    }

    /// The next page's request; `Some` only after a page ended.
    pub fn more_request(&self) -> Option<ReadRequest> {
        if !self.can_more() {
            return None;
        }
        let mut req = self.active.clone()?;
        req.start = StartAt::Positions(self.next.clone()?);
        Some(req)
    }

    pub fn can_more(&self) -> bool {
        self.status == ReadStatus::PageEnd
            && self
                .active
                .as_ref()
                .is_some_and(|q| !matches!(q.start, StartAt::LastN(_)))
    }

    /// Takes one event of run `run_id`; events of a superseded run are ignored.
    pub fn apply(&mut self, run_id: u64, event: ReadEvent) {
        if run_id != self.run_id {
            return;
        }
        match event {
            ReadEvent::Record(record) => {
                let evicted = self.window.push(record);
                if evicted > 0 {
                    self.evicted += evicted as u64;
                    if let Some((p, o)) = self.selected
                        && self.window.find(p, o).is_none()
                    {
                        self.selected = None;
                        self.refresh_detail();
                    }
                }
            }
            ReadEvent::Progress { scanned, matched } => {
                self.count(scanned, matched);
            }
            ReadEvent::PageEnd {
                next,
                scanned,
                matched,
            } => {
                self.count(scanned, matched);
                self.next = Some(next);
                self.status = ReadStatus::PageEnd;
            }
            ReadEvent::CaughtUp => self.status = ReadStatus::Following,
            ReadEvent::Finished { scanned, matched } => {
                self.count(scanned, matched);
                self.next = None;
                self.status = ReadStatus::Finished;
            }
            ReadEvent::Error(e) => self.status = ReadStatus::Failed(e.to_string()),
        }
    }

    fn count(&mut self, scanned: u64, matched: u64) {
        self.scanned = self.page_base.0 + scanned;
        self.matched = self.page_base.1 + matched;
    }

    pub fn is_reading(&self) -> bool {
        matches!(self.status, ReadStatus::Running | ReadStatus::Following)
    }

    pub fn selected_record(&self) -> Option<&Record> {
        let (p, o) = self.selected?;
        self.window.find(p, o)
    }

    fn set(&mut self, field: ReadField) {
        match field {
            ReadField::Start(v) => self.start = v,
            ReadField::LastN(v) => self.last_n = v,
            ReadField::Offset(v) => self.offset = v,
            ReadField::Timestamp(v) => self.timestamp = v,
            ReadField::Partition(v) => self.partition = v,
            ReadField::Filter(v) => self.filter = v,
            ReadField::Follow(v) => self.follow = v,
        }
        self.input_error = None;
    }

    /// Empties the window and the counters before a new first page.
    fn reset_results(&mut self) {
        self.window.clear();
        self.selected = None;
        self.next = None;
        self.active = None;
        (self.scanned, self.matched, self.evicted) = (0, 0, 0);
        self.page_base = (0, 0);
        self.scroll_y = 0.0;
        self.refresh_detail();
    }

    /// The whole text of the selected record's current tab, uncut (for
    /// «Копировать целиком»); built only when asked for.
    pub fn full_detail_text(&self) -> Option<String> {
        let r = self.selected_record()?;
        Some(match self.tab {
            DetailTab::Value => format::detail_text(&r.value),
            DetailTab::Key => format::key_text_capped(r.key.as_deref(), usize::MAX).0,
            DetailTab::Headers => headers_text(&r.headers, usize::MAX).0,
        })
    }

    /// Rebuilds the detail text for the selected record and tab.
    fn refresh_detail(&mut self) {
        let (text, cut) = match self.selected_record() {
            None => (String::new(), false),
            Some(r) => match self.tab {
                DetailTab::Value => format::detail_text_capped(&r.value, DETAIL_MAX_BYTES),
                DetailTab::Key => {
                    let (text, cut) = format::key_text_capped(r.key.as_deref(), DETAIL_MAX_BYTES);
                    format::cut_at(text, DETAIL_MAX_BYTES, cut)
                }
                DetailTab::Headers => headers_text(&r.headers, DETAIL_MAX_BYTES),
            },
        };
        self.detail = text_editor::Content::with_text(&text);
        self.detail_cut = cut;
    }
}

/// Longest header name shown, in characters; longer names are cut.
const HEADER_NAME_CHARS: usize = 256;

/// Width of the name column of the headers table, in characters.
fn header_name_width(headers: &[(String, Vec<u8>)]) -> usize {
    headers
        .iter()
        .map(|(k, _)| k.chars().count().min(HEADER_NAME_CHARS))
        .chain(std::iter::once(strings::HEADER_NAME.chars().count()))
        .max()
        .unwrap_or(0)
}

/// Headers as two aligned columns, name then value (as `key_text_capped`), at most
/// `max_bytes` long, and whether something was cut. Each value is formatted
/// only up to the room left, so a huge header costs no more than a small one.
fn headers_text(headers: &[(String, Vec<u8>)], max_bytes: usize) -> (String, bool) {
    let width = header_name_width(headers);
    let mut out = String::new();
    let mut cut = false;
    for (name, value) in headers {
        if out.len() >= max_bytes {
            cut = true;
            break;
        }
        if !out.is_empty() {
            out.push('\n');
        }
        let shown: String = name.chars().take(HEADER_NAME_CHARS).collect();
        cut |= shown.len() < name.len();
        out.push_str(&format!("{shown:<width$}  "));
        let room = max_bytes.saturating_sub(out.len());
        let (text, value_cut) = format::key_text_capped(Some(value), room);
        cut |= value_cut;
        out.push_str(&text);
    }
    let (out, over) = format::cut_at(out, max_bytes, false);
    (out, cut || over)
}

/// The column titles above `headers_text`, aligned with it.
pub fn headers_title(headers: &[(String, Vec<u8>)]) -> String {
    let width = header_name_width(headers);
    format!(
        "{:<width$}  {}",
        strings::HEADER_NAME,
        strings::HEADER_VALUE
    )
}

/// Groups `events` into batches: a batch starts with the next event and takes
/// whatever follows within `window`, up to `max` events. Ends with `events`.
fn batched<S>(events: S, window: Duration, max: usize) -> impl Stream<Item = Vec<ReadEvent>>
where
    S: Stream<Item = ReadEvent> + Unpin,
{
    iced::futures::stream::unfold(Some(events), move |state| async move {
        let mut events = state?;
        let first = events.next().await?;
        let mut batch = vec![first];
        let deadline = tokio::time::Instant::now() + window;
        while batch.len() < max {
            match tokio::time::timeout_at(deadline, events.next()).await {
                Ok(Some(event)) => batch.push(event),
                // The stream has ended: hand over what is left, then stop.
                Ok(None) => return Some((batch, None)),
                Err(_elapsed) => break,
            }
        }
        Some((batch, Some(events)))
    })
}

/// Scrolls the message table back to the first row (its offset lives in the widget).
fn snap_table_to_top() -> Task<Message> {
    iced::widget::operation::snap_to(
        crate::view::messages::TABLE_ID,
        iced::widget::operation::RelativeOffset::START,
    )
}

/// The two areas of the panel's resizable split.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Pane {
    Table,
    Detail,
}

/// The table above the detail view, the table taking 60 %.
pub fn panes() -> pane_grid::State<Pane> {
    pane_grid::State::with_configuration(pane_grid::Configuration::Split {
        axis: pane_grid::Axis::Horizontal,
        ratio: 0.6,
        a: Box::new(pane_grid::Configuration::Pane(Pane::Table)),
        b: Box::new(pane_grid::Configuration::Pane(Pane::Detail)),
    })
}

/// An entry of the decoder list.
#[derive(Debug, Clone, PartialEq)]
pub struct DecoderOption(pub DecoderChoice);

impl fmt::Display for DecoderOption {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.0 {
            DecoderChoice::Auto => f.write_str(strings::DECODER_AUTO),
            DecoderChoice::ProtobufRaw => f.write_str(strings::DECODER_RAW),
            DecoderChoice::Protobuf { message_type } => f.write_str(message_type),
        }
    }
}

/// "Auto", "Protobuf without schema", then every message type of `schemas`.
pub fn decoder_options(schemas: &SchemaSet) -> combo_box::State<DecoderOption> {
    let fixed = [DecoderChoice::Auto, DecoderChoice::ProtobufRaw];
    let types = schemas
        .message_types()
        .into_iter()
        .map(|message_type| DecoderChoice::Protobuf { message_type });
    combo_box::State::new(fixed.into_iter().chain(types).map(DecoderOption).collect())
}

impl App {
    /// The cluster of a connected profile.
    pub(crate) fn cluster_of(&self, profile: &str) -> Option<kafka_explorer_core::Cluster> {
        match &self.clusters.get(profile)?.connection {
            Connection::Connected(c) => Some(c.clone()),
            _ => None,
        }
    }

    /// Aborts the running read, if any; dropping its stream stops the reader thread.
    /// Its batches already yielded may still arrive: the panel moves to a fresh
    /// run id, so `apply` ignores them.
    fn abort_read(&mut self) {
        if let Some(handle) = self.read_handle.take() {
            handle.abort();
        }
        let id = self.next_run_id();
        if let Some(r) = &mut self.reading {
            r.run_id = id;
        }
    }

    /// A run id never used before in this app, across topics and panels.
    pub(crate) fn next_run_id(&mut self) -> u64 {
        self.run_counter += 1;
        self.run_counter
    }

    /// Closes the reading panel (another selection, disconnect, profile change).
    pub(crate) fn close_reading(&mut self) {
        self.abort_read();
        if let Some(handle) = self.bounds_task.take() {
            handle.abort();
        }
        self.reading = None;
    }

    /// Opens the panel for `topic` with its saved decoder and loads its bounds.
    pub(crate) fn open_topic(&mut self, profile: String, topic: String) -> Task<Message> {
        // The form takes the right pane over everything: a selection closes it.
        self.close_form();
        self.close_group_view();
        self.selection = Selection::Topic {
            profile: profile.clone(),
            topic: topic.clone(),
        };
        if self
            .reading
            .as_ref()
            .is_some_and(|r| r.profile == profile && r.topic == topic)
        {
            return Task::none();
        }
        self.close_reading();
        let decoder = self
            .settings
            .profiles
            .iter()
            .find(|p| p.name == profile)
            .and_then(|p| p.topic_decoders.get(&topic).cloned())
            .unwrap_or_default();
        let mut reading = Reading::new(&profile, &topic, decoder);
        // Events still in flight from the previous topic's reads never match.
        reading.run_id = self.next_run_id();
        let id = reading.run_id;
        self.reading = Some(reading);
        Task::batch([self.load_bounds_as(id), snap_table_to_top()])
    }

    /// (Re)loads the panel's partition bounds under a new id; a running load
    /// is replaced and its answer becomes stale.
    pub(crate) fn load_bounds(&mut self) -> Task<Message> {
        let id = self.next_run_id();
        self.load_bounds_as(id)
    }

    /// As `load_bounds`, under `id`. A load started with a read (or with the
    /// panel) shares the read's id: both come from `next_run_id`, and each
    /// answer is matched only against its own field.
    fn load_bounds_as(&mut self, id: u64) -> Task<Message> {
        let Some(reading) = &self.reading else {
            return Task::none();
        };
        let Some(cluster) = self.cluster_of(&reading.profile) else {
            return Task::none();
        };
        if let Some(handle) = self.bounds_task.take() {
            handle.abort();
        }
        let Some(reading) = &mut self.reading else {
            return Task::none();
        };
        reading.bounds = Load::Loading;
        reading.bounds_request = id;
        let topic = reading.topic.clone();
        let (task, handle) = Task::perform(
            async move { cluster.partition_bounds(&topic).await },
            move |r| Message::BoundsLoaded(id, r),
        )
        .abortable();
        self.bounds_task = Some(handle);
        task
    }

    /// Stops loading the bounds; they show as not loaded, with «Обновить».
    /// The load moves to a fresh id, so its late answer is dropped.
    pub(crate) fn cancel_bounds(&mut self) {
        if self
            .reading
            .as_ref()
            .is_none_or(|r| r.bounds != Load::Loading)
        {
            return;
        }
        if let Some(handle) = self.bounds_task.take() {
            handle.abort();
        }
        let id = self.next_run_id();
        if let Some(r) = &mut self.reading {
            r.bounds_request = id;
            r.bounds = Load::Idle;
        }
    }

    /// Bounds of the load `id`; any other load's answer (an earlier one, a
    /// cancelled one, another topic's) is dropped.
    pub(crate) fn bounds_loaded(
        &mut self,
        id: u64,
        result: Result<Vec<PartitionBounds>, kafka_explorer_core::Error>,
    ) {
        if let Some(r) = &mut self.reading
            && r.bounds_request == id
            && r.bounds == Load::Loading
        {
            self.bounds_task = None;
            r.bounds = match result {
                Ok(b) => Load::Ready(b),
                Err(e) => Load::Failed(e.to_string()),
            };
        }
    }

    pub(crate) fn read_field(&mut self, field: ReadField) {
        if let Some(r) = &mut self.reading {
            r.set(field);
        }
    }

    /// Starts the first page (`more == false`) or the next one.
    pub(crate) fn read_start(&mut self, more: bool) -> Task<Message> {
        let Some(reading) = &self.reading else {
            return Task::none();
        };
        let cluster = self.cluster_of(&reading.profile);
        // A schema type is looked up only once the schemas have loaded.
        let decoder = if self.schemas_loading()
            && matches!(reading.decoder, DecoderChoice::Protobuf { .. })
        {
            Err(strings::SCHEMAS_LOADING_WAIT.to_string())
        } else {
            self.schemas
                .decoder_for(&reading.decoder)
                .map_err(|e| e.to_string())
        };
        let Some(reading) = &mut self.reading else {
            return Task::none();
        };
        let request = if more {
            match reading.more_request() {
                Some(req) => req,
                None => return Task::none(),
            }
        } else {
            match reading.request() {
                Ok(req) => req,
                Err(e) => {
                    reading.input_error = Some(e);
                    return Task::none();
                }
            }
        };
        reading.input_error = None;
        let decoder = match decoder {
            Ok(d) => d,
            Err(e) => {
                reading.status = ReadStatus::Failed(e);
                return Task::none();
            }
        };
        let Some(cluster) = cluster else {
            reading.status = ReadStatus::Failed(strings::NOT_CONNECTED.to_string());
            return Task::none();
        };
        // A field, not `abort_read`: `reading` still borrows `self.reading`.
        if let Some(previous) = self.read_handle.take() {
            previous.abort();
        }
        if more {
            reading.page_base = (reading.scanned, reading.matched);
        } else {
            reading.reset_results();
            reading.active = Some(request.clone());
        }
        // Fields, not `next_run_id`: `reading` still borrows `self.reading`.
        self.run_counter += 1;
        reading.run_id = self.run_counter;
        reading.status = ReadStatus::Running;
        let run_id = reading.run_id;
        // The reader starts when the task is first polled, never inside `update`;
        // dropping the task drops the stream, which stops the reader thread.
        let events =
            iced::futures::stream::once(async move { cluster.read(request, decoder) }).flatten();
        let batches = batched(Box::pin(events), BATCH_WINDOW, BATCH_MAX);
        let (task, handle) =
            Task::run(batches, move |events| Message::ReadEvents(run_id, events)).abortable();
        self.read_handle = Some(handle);
        if more {
            task
        } else {
            // «Читать» also refreshes the bounds line, under the read's id.
            Task::batch([task, snap_table_to_top(), self.load_bounds_as(run_id)])
        }
    }

    pub(crate) fn read_stop(&mut self) {
        self.abort_read();
        if let Some(r) = &mut self.reading {
            r.status = ReadStatus::Idle;
            r.active = None;
        }
    }

    pub(crate) fn read_events(&mut self, run_id: u64, events: Vec<ReadEvent>) {
        let Some(r) = &mut self.reading else {
            return;
        };
        for event in events {
            r.apply(run_id, event);
        }
        if run_id == r.run_id && !r.is_reading() {
            // The stream has ended on its own.
            self.read_handle = None;
        }
    }

    pub(crate) fn select_record(&mut self, partition: i32, offset: i64) {
        if let Some(r) = &mut self.reading
            && r.window.find(partition, offset).is_some()
        {
            r.selected = Some((partition, offset));
            r.refresh_detail();
        }
    }

    pub(crate) fn detail_tab(&mut self, tab: DetailTab) {
        if let Some(r) = &mut self.reading {
            r.tab = tab;
            r.refresh_detail();
        }
    }

    /// Writes the whole text of the detail tab to the clipboard.
    pub(crate) fn copy_detail(&self) -> Task<Message> {
        match self.reading.as_ref().and_then(Reading::full_detail_text) {
            Some(text) => iced::clipboard::write(text),
            None => Task::none(),
        }
    }

    /// Selection, scrolling and copying in the detail text; edits are dropped.
    pub(crate) fn detail_action(&mut self, action: text_editor::Action) {
        if let Some(r) = &mut self.reading
            && !action.is_edit()
        {
            r.detail.perform(action);
        }
    }

    /// Remembers the topic's decoder (`Auto` is the default and is not stored)
    /// and empties the window, which was decoded with the previous one.
    pub(crate) fn decoder_chosen(&mut self, choice: DecoderChoice) -> Task<Message> {
        let Some(reading) = &self.reading else {
            return Task::none();
        };
        let (profile, topic) = (reading.profile.clone(), reading.topic.clone());
        let mut settings = self.settings.clone();
        if let Some(p) = settings.profiles.iter_mut().find(|p| p.name == profile) {
            match &choice {
                DecoderChoice::Auto => {
                    p.topic_decoders.remove(&topic);
                }
                other => {
                    p.topic_decoders.insert(topic, other.clone());
                }
            }
        }
        if settings != self.settings
            && let Err(e) = self.save_settings(settings)
        {
            self.notice = Some(e);
        }
        self.abort_read();
        if let Some(r) = &mut self.reading {
            r.decoder = choice;
            r.reset_results();
            r.status = ReadStatus::Idle;
        }
        snap_table_to_top()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::app::test_support::rec;
    use kafka_explorer_core::{DecoderChoice, Error, Partitions, ReadEvent, StartAt, Window};

    fn r() -> Reading {
        Reading::new("local", "orders", DecoderChoice::Auto)
    }

    #[test]
    fn default_request_is_last_100_all_partitions_unpaged() {
        let q = r().request().unwrap();
        assert_eq!(
            (q.start, q.partitions, q.page_size, q.filter, q.follow),
            (
                StartAt::LastN(100),
                Partitions::All,
                usize::MAX,
                None,
                false
            )
        );
        let mut x = r();
        x.start = StartChoice::Beginning;
        assert_eq!(x.request().unwrap().page_size, 500);
    }

    #[test]
    fn request_from_fields() {
        let mut x = r();
        x.start = StartChoice::Offset;
        x.partition = Some(2);
        x.offset = "42".into();
        x.filter = " paid ".into();
        let q = x.request().unwrap();
        assert_eq!(
            q.start,
            StartAt::Offset {
                partition: 2,
                offset: 42
            }
        );
        assert_eq!(q.filter.as_deref(), Some("paid"));
        x.start = StartChoice::Timestamp;
        x.timestamp = "2026-11-26 10:00".into();
        assert!(matches!(x.request().unwrap().start, StartAt::Timestamp(_)));
        x.start = StartChoice::Beginning;
        x.partition = Some(1);
        assert_eq!(x.request().unwrap().partitions, Partitions::One(1));
    }

    #[test]
    fn invalid_input_is_reported_not_sent() {
        let mut x = r();
        x.last_n = "много".into();
        assert!(x.request().is_err());
        x.start = StartChoice::Offset;
        x.partition = None;
        x.offset = "1".into();
        assert!(x.request().is_err()); // нужна партиция
        x.partition = Some(0);
        x.offset = "abc".into();
        assert!(x.request().is_err());
        x.start = StartChoice::Timestamp;
        x.timestamp = "вчера".into();
        assert!(x.request().is_err());
    }

    #[test]
    fn events_drive_status_and_counters() {
        let mut x = r();
        // The brief's test uses the default start (LastN), which contradicts
        // `last_n_mode_never_offers_more`; paging is a property of the other modes.
        x.start = StartChoice::Beginning;
        // «Ещё» continues the started read: `read_start` stores its request.
        x.active = Some(x.request().unwrap());
        x.status = ReadStatus::Running;
        x.run_id = 1;
        x.apply(1, ReadEvent::Record(rec(0, 5)));
        x.apply(
            1,
            ReadEvent::Progress {
                scanned: 9,
                matched: 1,
            },
        );
        assert_eq!((x.window.len(), x.scanned, x.matched), (1, 9, 1));
        x.apply(
            1,
            ReadEvent::PageEnd {
                next: vec![(0, 6)],
                scanned: 10,
                matched: 1,
            },
        );
        assert_eq!(x.status, ReadStatus::PageEnd);
        assert!(x.can_more());
        assert_eq!(
            x.more_request().unwrap().start,
            StartAt::Positions(vec![(0, 6)])
        );
        x.status = ReadStatus::Running;
        x.apply(
            1,
            ReadEvent::Finished {
                scanned: 12,
                matched: 2,
            },
        );
        assert_eq!(x.status, ReadStatus::Finished);
        assert!(!x.can_more());
        assert!(x.more_request().is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn events_are_batched_by_time_and_count() {
        use iced::futures::{StreamExt, stream};
        let progress = |n| ReadEvent::Progress {
            scanned: n,
            matched: n,
        };
        // Five ready events, a cap of two: 2 + 2 + 1, then the end.
        let sizes: Vec<usize> = batched(stream::iter((0..5).map(progress)), BATCH_WINDOW, 2)
            .map(|b| b.len())
            .collect()
            .await;
        assert_eq!(sizes, vec![2, 2, 1]);
        // An event arriving after the window starts the next batch.
        let late = stream::iter([progress(1)]).chain(stream::once(async {
            tokio::time::sleep(BATCH_WINDOW * 2).await;
            progress(2)
        }));
        let sizes: Vec<usize> = batched(Box::pin(late), BATCH_WINDOW, 100)
            .map(|b| b.len())
            .collect()
            .await;
        assert_eq!(sizes, vec![1, 1]);
    }

    #[test]
    fn key_and_headers_detail_are_capped() {
        let mut x = r();
        let mut big = rec(0, 0);
        big.key = Some(vec![0xff; 3_000_000]);
        big.headers = vec![
            ("small".into(), b"v".to_vec()),
            ("blob".into(), vec![0xfe; 3_000_000]),
        ];
        x.window.push(big);
        x.selected = Some((0, 0));
        for tab in [DetailTab::Key, DetailTab::Headers] {
            x.tab = tab;
            x.refresh_detail();
            let text = x.detail.text();
            assert!(x.detail_cut, "{tab:?}");
            assert!(
                text.len() <= DETAIL_MAX_BYTES + 2,
                "{tab:?}: {}",
                text.len()
            );
        }
        assert!(x.detail.text().starts_with("small"));
        x.tab = DetailTab::Value;
        x.refresh_detail();
        assert!(!x.detail_cut);
    }

    #[test]
    fn counters_add_up_over_pages() {
        let mut a = crate::app::test_support::connected_app("local");
        let _ = a.update(crate::app::Message::SelectTopic("local".into(), "t".into()));
        let _ = a.update(crate::app::Message::ReadField(ReadField::Start(
            StartChoice::Beginning,
        )));
        let _ = a.update(crate::app::Message::ReadStart);
        let id = a.reading.as_ref().unwrap().run_id;
        let page_end = ReadEvent::PageEnd {
            next: vec![(0, 500)],
            scanned: 600,
            matched: 500,
        };
        let _ = a.update(crate::app::Message::ReadEvents(id, vec![page_end]));
        let _ = a.update(crate::app::Message::ReadMore);
        let x = a.reading.as_ref().unwrap();
        assert_eq!((x.status.clone(), x.run_id), (ReadStatus::Running, id + 1));
        let id = x.run_id;
        let _ = a.update(crate::app::Message::ReadEvents(
            id,
            vec![ReadEvent::Finished {
                scanned: 10,
                matched: 4,
            }],
        ));
        let x = a.reading.as_ref().unwrap();
        assert_eq!((x.scanned, x.matched), (610, 504));
        let _ = a.update(crate::app::Message::ReadStart);
        let x = a.reading.as_ref().unwrap();
        assert_eq!((x.scanned, x.matched, x.page_base), (0, 0, (0, 0)));
    }

    #[test]
    fn read_reloads_partition_bounds() {
        let mut a = crate::app::test_support::connected_app("local");
        let _ = a.update(crate::app::Message::SelectTopic("local".into(), "t".into()));
        let bounds = vec![PartitionBounds {
            partition: 0,
            low: 0,
            high: 5,
        }];
        let id = a.reading.as_ref().unwrap().bounds_request;
        let _ = a.update(crate::app::Message::BoundsLoaded(id, Ok(bounds)));
        assert!(matches!(a.reading.as_ref().unwrap().bounds, Load::Ready(_)));
        let _ = a.update(crate::app::Message::ReadStart);
        assert_eq!(a.reading.as_ref().unwrap().bounds, Load::Loading);
        let fresh = vec![PartitionBounds {
            partition: 0,
            low: 0,
            high: 9,
        }];
        let id = a.reading.as_ref().unwrap().bounds_request;
        let _ = a.update(crate::app::Message::BoundsLoaded(id, Ok(fresh.clone())));
        assert_eq!(a.reading.as_ref().unwrap().bounds, Load::Ready(fresh));
    }

    #[test]
    fn full_detail_text_is_not_capped() {
        let mut x = r();
        let mut big = rec(0, 0);
        big.value = kafka_explorer_core::Decoded::Text("v".repeat(3 * DETAIL_MAX_BYTES));
        big.key = Some(vec![b'k'; 2 * DETAIL_MAX_BYTES]);
        big.headers = vec![("h".into(), vec![b'x'; 2 * DETAIL_MAX_BYTES])];
        x.window.push(big);
        assert_eq!(x.full_detail_text(), None);
        x.selected = Some((0, 0));
        x.tab = DetailTab::Value;
        assert_eq!(x.full_detail_text().unwrap().len(), 3 * DETAIL_MAX_BYTES);
        x.tab = DetailTab::Key;
        assert_eq!(x.full_detail_text().unwrap().len(), 2 * DETAIL_MAX_BYTES);
        x.tab = DetailTab::Headers;
        let headers = x.full_detail_text().unwrap();
        assert!(headers.starts_with("h"), "{}", &headers[..20]);
        assert!(headers.ends_with(&"x".repeat(2 * DETAIL_MAX_BYTES)));
    }

    #[test]
    fn last_n_mode_never_offers_more() {
        let mut x = r();
        x.status = ReadStatus::Running;
        x.run_id = 1; // start = LastN по умолчанию
        x.active = Some(x.request().unwrap());
        x.apply(
            1,
            ReadEvent::PageEnd {
                next: vec![(0, 6)],
                scanned: 500,
                matched: 500,
            },
        );
        assert!(!x.can_more());
    }

    #[test]
    fn more_keeps_the_started_request_when_fields_change() {
        let mut a = crate::app::test_support::connected_app("local");
        let _ = a.update(crate::app::Message::SelectTopic("local".into(), "t".into()));
        for field in [
            ReadField::Start(StartChoice::Beginning),
            ReadField::Filter("paid".into()),
            ReadField::Partition(Some(1)),
        ] {
            let _ = a.update(crate::app::Message::ReadField(field));
        }
        let _ = a.update(crate::app::Message::ReadStart);
        let id = a.reading.as_ref().unwrap().run_id;
        let page_end = ReadEvent::PageEnd {
            next: vec![(1, 500)],
            scanned: 600,
            matched: 500,
        };
        let _ = a.update(crate::app::Message::ReadEvents(id, vec![page_end]));
        for field in [
            ReadField::Filter("other".into()),
            ReadField::Partition(None),
            ReadField::Start(StartChoice::Offset),
            ReadField::Offset("not a number".into()),
            ReadField::Follow(true),
        ] {
            let _ = a.update(crate::app::Message::ReadField(field));
        }
        let x = a.reading.as_ref().unwrap();
        assert!(x.can_more());
        let q = x.more_request().expect("«Ещё» по начатому запросу");
        assert_eq!(q.filter.as_deref(), Some("paid"));
        assert_eq!(q.partitions, Partitions::One(1));
        assert!(!q.follow);
        assert_eq!(q.start, StartAt::Positions(vec![(1, 500)]));
    }

    #[test]
    fn caught_up_and_error() {
        let mut x = r();
        x.status = ReadStatus::Running;
        x.run_id = 1;
        x.follow = true;
        x.apply(1, ReadEvent::CaughtUp);
        assert_eq!(x.status, ReadStatus::Following);
        x.apply(1, ReadEvent::Error(Error::Timeout { detail: "t".into() }));
        assert!(matches!(&x.status, ReadStatus::Failed(m) if m.contains('t')));
        assert_eq!(x.window.len(), 0);
    }

    #[test]
    fn stale_run_events_are_ignored() {
        let mut x = r();
        x.status = ReadStatus::Running;
        x.run_id = 2;
        x.apply(1, ReadEvent::Record(rec(0, 1)));
        assert_eq!(x.window.len(), 0);
    }

    #[test]
    fn eviction_is_counted_and_selection_dropped() {
        let mut x = r();
        x.window = Window::new(2, usize::MAX);
        x.status = ReadStatus::Running;
        x.run_id = 1;
        x.apply(1, ReadEvent::Record(rec(0, 0)));
        x.selected = Some((0, 0));
        x.apply(1, ReadEvent::Record(rec(0, 1)));
        x.apply(1, ReadEvent::Record(rec(0, 2)));
        assert_eq!(x.evicted, 1);
        assert_eq!(x.selected, None);
    }
}
