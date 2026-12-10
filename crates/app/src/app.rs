//! Application state, `update` and top-level view composition.

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::path::PathBuf;
use std::sync::Arc;

use iced::task::Handle;
use iced::widget::{column, combo_box, container, pane_grid, row, text, text_editor};
use iced::{Element, Length, Task};
use kafka_explorer_core::{
    Cluster, DecoderChoice, Error, GroupSummary, PartitionBounds, PartitionLag, ReadEvent, Release,
    SchemaSet, SecretStore, Settings, TopicSummary,
};

use crate::state::reading::{DecoderOption, decoder_options};
use crate::state::secrets::{SecretOp, SecretOutcome, SecretQueue};
use crate::state::tree::NodeId;
use crate::state::{
    ClusterState, Connection, DetailMode, DetailTab, FormField, GroupView, ListKind, Load, Masked,
    Pane, ProfileForm, ReadField, Reading, Selection,
};
use crate::{strings, view};

pub struct App {
    pub settings: Settings,
    pub settings_path: PathBuf,
    /// Set when the settings file could not be read; while set, settings are never saved.
    pub settings_error: Option<String>,
    pub secrets: Arc<dyn SecretStore>,
    pub schemas: SchemaSet,
    pub schema_error: Option<String>,
    /// Number of message types in `schemas`, counted once per load.
    pub schema_types: usize,
    /// The running schema load (off the UI thread); see `schemas_loading`.
    schema_task: Option<Handle>,
    /// Id of the schema load whose result is awaited; any other id is stale.
    pub(crate) schema_request: u64,
    pub clusters: BTreeMap<String, ClusterState>,
    pub selection: Selection,
    /// The profile form in the right pane, while a profile is created or edited.
    pub form: Option<ProfileForm>,
    /// The profile whose delete button was pressed once; the next press deletes it.
    pub delete_armed: Option<String>,
    /// The last failed action (e.g. a blocked save); cleared by the next user action.
    pub notice: Option<String>,
    /// Abort handles of each profile's running tasks (password read, connect, list loads).
    pub(crate) pending: HashMap<String, Vec<Handle>>,
    /// Password store operations whose results are awaited, by id, held
    /// `redacted` (without passwords).
    pub pending_secret_ops: BTreeMap<u64, SecretOp>,
    /// The worker that runs the store operations in order.
    pub(crate) secret_queue: SecretQueue,
    /// The form's running connection check.
    pub(crate) form_test: Option<Handle>,
    /// Id of the connection check whose result is awaited; any other is stale.
    pub(crate) form_test_id: u64,
    /// The queued read of the stored password for that check, while it may
    /// still be waiting in the store's queue: cancelled with the check.
    pub(crate) form_test_lookup: Option<u64>,
    /// The reading panel of the selected topic.
    pub reading: Option<Reading>,
    /// The consumer group screen; never open together with `reading`.
    pub group_view: Option<GroupView>,
    /// The running lag request of `group_view`.
    pub(crate) lag_handle: Option<Handle>,
    /// The running read of `reading`.
    pub read_handle: Option<Handle>,
    /// The running load of `reading`'s partition bounds.
    pub(crate) bounds_task: Option<Handle>,
    /// The last run id handed out; every read and every abort takes a new one.
    pub(crate) run_counter: u64,
    /// The decoder list: "Auto", "Protobuf without schema", the schemas' types.
    pub(crate) decoder_options: combo_box::State<DecoderOption>,
    /// The message table above, the detail view below; the split is draggable.
    pub(crate) panes: pane_grid::State<Pane>,
    /// Tree or text for JSON values: the last choice, kept while the app runs.
    pub(crate) detail_mode: DetailMode,
    /// Width of the left column; the user drags it (see `state::layout`).
    pub(crate) sidebar_width: f32,
    /// The divider between the left column and the right side is held.
    pub(crate) sidebar_drag: bool,
    /// Widths of the message table's columns (see `state::columns`).
    pub(crate) column_widths: [f32; crate::state::columns::COLUMNS],
    /// A separator in the table's header is held.
    pub(crate) column_drag: Option<crate::state::columns::ColumnDrag>,
    /// The window's current width, which limits how wide the column may get.
    pub(crate) window_width: f32,
    /// The window's current height: an upper bound for the left column's
    /// list viewports before they report their own.
    pub(crate) window_height: f32,
    /// Throughput statistics of the open topic, group or cluster overview.
    pub(crate) monitor: Option<crate::state::monitor::Monitor>,
    /// The monitor's request in flight, aborted when it is left.
    pub(crate) monitor_handle: Option<Handle>,
    /// The open topic or group shows its charts instead of its table.
    pub(crate) charts_open: bool,
    /// The check for a newer version (see `state::updates`).
    pub(crate) updates: crate::state::updates::Updates,
}

/// `Debug` is written by hand so the typed password is never printed.
#[derive(Clone)]
pub enum Message {
    ToggleProfile(String),
    Connect(String),
    PasswordInput(String, String),
    PasswordSubmit(String),
    /// The result of the profile's connect attempt with this id.
    Connected(String, u64, Result<Cluster, Error>),
    Disconnect(String),
    TopicsLoaded(String, Result<Vec<TopicSummary>, Error>),
    GroupsLoaded(String, Result<Vec<GroupSummary>, Error>),
    Refresh(String),
    /// Stops loading the profile's topic and group lists.
    CancelLists(String),
    /// The password store operation with this id has finished. The operation
    /// comes back `redacted`; `Debug` masks the outcome's password.
    SecretDone(u64, SecretOp, SecretOutcome),
    TopicSearch(String, String),
    ShowInternal(String, bool),
    SelectTopic(String, String),
    SelectGroup(String, String),
    /// A profile's topic or group list was scrolled to this vertical offset.
    ListScrolled(String, ListKind, f32),
    NewProfile,
    EditProfile(String),
    /// First press of the delete button; `DeleteProfile` is the confirmation.
    ArmDelete(String),
    DeleteProfile(String),
    FormChanged(FormField),
    /// An action of the form's extra-parameters editor.
    FormExtraAction(text_editor::Action),
    FormTest,
    /// The result of the form's connection check with this id.
    FormTested(u64, Result<(), Error>),
    FormTestCancel,
    FormSave,
    FormCancel,
    AddProtoDir,
    ProtoDirPicked(Option<PathBuf>),
    RemoveProtoDir(PathBuf),
    ReloadSchemas,
    CancelSchemas,
    /// The result of the schema load with this id: the types that compiled
    /// and the files that failed.
    SchemasLoaded(u64, Result<(SchemaSet, Vec<Error>), Error>),
    /// Partition bounds of the load with this id.
    BoundsLoaded(u64, Result<Vec<PartitionBounds>, Error>),
    RefreshBounds,
    CancelBounds,
    /// The bounds load with this id is still running after a short while.
    BoundsSlow(u64),
    /// Periodic while following: reload the bounds if records arrived.
    FollowTick,
    /// Shows or hides the table of partition bounds.
    ToggleBounds,
    /// The partitions table's vertical offset.
    BoundsScrolled(f32),
    ReadField(ReadField),
    ReadStart,
    ReadMore,
    ReadStop,
    /// Events of the read with this run id, in order (batched; see `state::reading`).
    ReadEvents(u64, Vec<ReadEvent>),
    SelectRecord(i32, i64),
    DetailTab(DetailTab),
    /// Selection, scrolling or copying in the read-only detail text.
    DetailAction(text_editor::Action),
    /// "Copy all": the whole text of the detail tab to the clipboard.
    CopyDetail,
    /// Tree or text for a JSON value.
    DetailMode(DetailMode),
    /// Opens or closes an object or array of the tree.
    TreeToggle(NodeId),
    /// The next children in place of the tree's "More" row with this id.
    TreeShowMore(NodeId),
    TreeExpandAll,
    TreeCollapseAll,
    /// The tree's vertical offset and viewport height.
    TreeScrolled(f32, f32),
    /// Turns the detail text to this page (from zero).
    DetailPage(usize),
    DecoderChosen(DecoderChoice),
    /// The message table's vertical offset and viewport height.
    TableScrolled(f32, f32),
    /// The lag of the group view's request with this id.
    LagLoaded(u64, Result<Vec<PartitionLag>, Error>),
    RefreshLag,
    CancelLag,
    /// The lag table's vertical offset.
    LagScrolled(f32),
    /// The split between the table and the detail view was dragged.
    PaneResized(pane_grid::ResizeEvent),
    /// The divider between the left column and the right side was pressed.
    SidebarDragStart,
    /// The cursor moved to this x (window coordinates) with the divider held.
    SidebarDragged(f32),
    /// The divider was let go.
    SidebarDragEnd,
    /// Double click on the divider: the left column's default width again.
    SidebarReset,
    /// The separator that sets this table column's width was pressed.
    ColumnDragStart(usize),
    /// The cursor moved to this x (window coordinates) with a separator held.
    ColumnDragged(f32),
    /// The separator was let go.
    ColumnDragEnd,
    /// Double click on a separator: that column's default width again.
    ColumnReset(usize),
    /// The window's new width and height.
    WindowResized(f32, f32),
    /// "Overview" of a connected profile: the cluster's statistics.
    OpenOverview(String),
    /// The "Charts" tab (`true`) or the table of the open topic or group.
    ShowCharts(bool),
    ChartWindow(crate::state::metrics::ChartWindow),
    ChartByPartition(bool),
    /// Time to sample the statistics on screen.
    MonitorTick,
    /// A topic's offsets at past times: (time, offsets) pairs.
    MonitorHistory(
        u64,
        Result<Vec<(i64, Vec<kafka_explorer_core::PartitionOffset>)>, Error>,
    ),
    /// A sample of the statistics: its time and the offsets read.
    MonitorSampled(u64, Result<(i64, crate::state::monitor::Sample), Error>),
    /// "Check for updates".
    CheckUpdates,
    /// The versions newer than this one.
    UpdatesChecked(Result<Vec<Release>, String>),
    /// Shows or hides what is new in them.
    UpdateNotes,
    /// Closes the notice of a newer version.
    DismissUpdate,
    /// Opens the newer version's page in the browser.
    OpenRelease,
    /// The browser was started, or the address it could not be started with.
    ReleaseOpened(Result<(), String>),
}

impl fmt::Debug for Message {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Message::PasswordInput(p, _) => f
                .debug_tuple("PasswordInput")
                .field(p)
                .field(&Masked)
                .finish(),
            Message::ToggleProfile(p) => f.debug_tuple("ToggleProfile").field(p).finish(),
            Message::Connect(p) => f.debug_tuple("Connect").field(p).finish(),
            Message::PasswordSubmit(p) => f.debug_tuple("PasswordSubmit").field(p).finish(),
            Message::Connected(p, id, r) => f
                .debug_tuple("Connected")
                .field(p)
                .field(id)
                .field(r)
                .finish(),
            Message::Disconnect(p) => f.debug_tuple("Disconnect").field(p).finish(),
            Message::TopicsLoaded(p, r) => f.debug_tuple("TopicsLoaded").field(p).field(r).finish(),
            Message::GroupsLoaded(p, r) => f.debug_tuple("GroupsLoaded").field(p).field(r).finish(),
            Message::Refresh(p) => f.debug_tuple("Refresh").field(p).finish(),
            Message::CancelLists(p) => f.debug_tuple("CancelLists").field(p).finish(),
            // Both have hand-written `Debug`s that print passwords as `***`.
            Message::SecretDone(id, op, outcome) => f
                .debug_tuple("SecretDone")
                .field(id)
                .field(op)
                .field(outcome)
                .finish(),
            Message::TopicSearch(p, v) => f.debug_tuple("TopicSearch").field(p).field(v).finish(),
            Message::ShowInternal(p, v) => f.debug_tuple("ShowInternal").field(p).field(v).finish(),
            Message::SelectTopic(p, v) => f.debug_tuple("SelectTopic").field(p).field(v).finish(),
            Message::SelectGroup(p, v) => f.debug_tuple("SelectGroup").field(p).field(v).finish(),
            Message::ListScrolled(p, k, y) => f
                .debug_tuple("ListScrolled")
                .field(p)
                .field(k)
                .field(y)
                .finish(),
            // `FormField`'s own `Debug` masks the password.
            Message::FormChanged(v) => f.debug_tuple("FormChanged").field(v).finish(),
            Message::NewProfile => f.write_str("NewProfile"),
            Message::EditProfile(p) => f.debug_tuple("EditProfile").field(p).finish(),
            Message::ArmDelete(p) => f.debug_tuple("ArmDelete").field(p).finish(),
            Message::DeleteProfile(p) => f.debug_tuple("DeleteProfile").field(p).finish(),
            Message::FormExtraAction(a) => f.debug_tuple("FormExtraAction").field(a).finish(),
            Message::FormTest => f.write_str("FormTest"),
            Message::FormTested(id, r) => f.debug_tuple("FormTested").field(id).field(r).finish(),
            Message::FormTestCancel => f.write_str("FormTestCancel"),
            Message::FormSave => f.write_str("FormSave"),
            Message::FormCancel => f.write_str("FormCancel"),
            Message::AddProtoDir => f.write_str("AddProtoDir"),
            Message::ProtoDirPicked(d) => f.debug_tuple("ProtoDirPicked").field(d).finish(),
            Message::RemoveProtoDir(d) => f.debug_tuple("RemoveProtoDir").field(d).finish(),
            Message::ReloadSchemas => f.write_str("ReloadSchemas"),
            Message::CancelSchemas => f.write_str("CancelSchemas"),
            Message::SchemasLoaded(id, r) => f
                .debug_tuple("SchemasLoaded")
                .field(id)
                .field(
                    &r.as_ref()
                        .map(|(s, failed)| (s.message_types().len(), failed.len())),
                )
                .finish(),
            Message::BoundsLoaded(id, r) => {
                f.debug_tuple("BoundsLoaded").field(id).field(r).finish()
            }
            Message::RefreshBounds => f.write_str("RefreshBounds"),
            Message::CancelBounds => f.write_str("CancelBounds"),
            Message::BoundsSlow(id) => f.debug_tuple("BoundsSlow").field(id).finish(),
            Message::FollowTick => f.write_str("FollowTick"),
            Message::ToggleBounds => f.write_str("ToggleBounds"),
            Message::BoundsScrolled(y) => f.debug_tuple("BoundsScrolled").field(y).finish(),
            Message::ReadField(v) => f.debug_tuple("ReadField").field(v).finish(),
            Message::ReadStart => f.write_str("ReadStart"),
            Message::ReadMore => f.write_str("ReadMore"),
            Message::ReadStop => f.write_str("ReadStop"),
            Message::ReadEvents(id, e) => f.debug_tuple("ReadEvents").field(id).field(e).finish(),
            Message::SelectRecord(p, o) => f.debug_tuple("SelectRecord").field(p).field(o).finish(),
            Message::DetailTab(t) => f.debug_tuple("DetailTab").field(t).finish(),
            Message::DetailAction(a) => f.debug_tuple("DetailAction").field(a).finish(),
            Message::CopyDetail => f.write_str("CopyDetail"),
            Message::DetailMode(m) => f.debug_tuple("DetailMode").field(m).finish(),
            Message::TreeToggle(id) => f.debug_tuple("TreeToggle").field(id).finish(),
            Message::TreeShowMore(id) => f.debug_tuple("TreeShowMore").field(id).finish(),
            Message::TreeExpandAll => f.write_str("TreeExpandAll"),
            Message::TreeCollapseAll => f.write_str("TreeCollapseAll"),
            Message::TreeScrolled(y, h) => f.debug_tuple("TreeScrolled").field(y).field(h).finish(),
            Message::DetailPage(n) => f.debug_tuple("DetailPage").field(n).finish(),
            Message::DecoderChosen(d) => f.debug_tuple("DecoderChosen").field(d).finish(),
            Message::TableScrolled(y, h) => {
                f.debug_tuple("TableScrolled").field(y).field(h).finish()
            }
            Message::PaneResized(e) => f.debug_tuple("PaneResized").field(e).finish(),
            Message::SidebarDragStart => f.write_str("SidebarDragStart"),
            Message::SidebarDragged(x) => f.debug_tuple("SidebarDragged").field(x).finish(),
            Message::SidebarDragEnd => f.write_str("SidebarDragEnd"),
            Message::SidebarReset => f.write_str("SidebarReset"),
            Message::ColumnDragStart(c) => f.debug_tuple("ColumnDragStart").field(c).finish(),
            Message::ColumnDragged(x) => f.debug_tuple("ColumnDragged").field(x).finish(),
            Message::ColumnDragEnd => f.write_str("ColumnDragEnd"),
            Message::ColumnReset(c) => f.debug_tuple("ColumnReset").field(c).finish(),
            Message::OpenOverview(p) => f.debug_tuple("OpenOverview").field(p).finish(),
            Message::ShowCharts(on) => f.debug_tuple("ShowCharts").field(on).finish(),
            Message::ChartWindow(w) => f.debug_tuple("ChartWindow").field(w).finish(),
            Message::ChartByPartition(on) => f.debug_tuple("ChartByPartition").field(on).finish(),
            Message::MonitorTick => f.write_str("MonitorTick"),
            Message::MonitorHistory(id, r) => f
                .debug_tuple("MonitorHistory")
                .field(id)
                .field(&r.as_ref().map(Vec::len))
                .finish(),
            Message::MonitorSampled(id, r) => f
                .debug_tuple("MonitorSampled")
                .field(id)
                .field(&r.as_ref().map(|(at, _)| at))
                .finish(),
            Message::CheckUpdates => f.write_str("CheckUpdates"),
            Message::UpdatesChecked(r) => f
                .debug_tuple("UpdatesChecked")
                .field(&r.as_ref().map(Vec::len))
                .finish(),
            Message::UpdateNotes => f.write_str("UpdateNotes"),
            Message::DismissUpdate => f.write_str("DismissUpdate"),
            Message::OpenRelease => f.write_str("OpenRelease"),
            Message::ReleaseOpened(r) => f.debug_tuple("ReleaseOpened").field(r).finish(),
            Message::WindowResized(w, h) => {
                f.debug_tuple("WindowResized").field(w).field(h).finish()
            }
            Message::LagLoaded(id, r) => f.debug_tuple("LagLoaded").field(id).field(r).finish(),
            Message::RefreshLag => f.write_str("RefreshLag"),
            Message::CancelLag => f.write_str("CancelLag"),
            Message::LagScrolled(y) => f.debug_tuple("LagScrolled").field(y).finish(),
        }
    }
}

impl Message {
    /// Results of background work, as opposed to something the user did.
    pub(crate) fn is_background(&self) -> bool {
        matches!(
            self,
            Message::Connected(..)
                | Message::TopicsLoaded(..)
                | Message::GroupsLoaded(..)
                | Message::ListScrolled(..)
                | Message::FormTested(..)
                | Message::ProtoDirPicked(_)
                | Message::SchemasLoaded(..)
                | Message::BoundsLoaded(..)
                | Message::BoundsSlow(_)
                | Message::FollowTick
                | Message::BoundsScrolled(_)
                | Message::ReadEvents(..)
                | Message::TableScrolled(..)
                | Message::TreeScrolled(..)
                | Message::LagLoaded(..)
                | Message::LagScrolled(_)
                | Message::SecretDone(..)
                | Message::SidebarDragged(_)
                | Message::SidebarDragEnd
                | Message::ColumnDragged(_)
                | Message::ColumnDragEnd
                | Message::WindowResized(..)
                | Message::MonitorTick
                | Message::MonitorHistory(..)
                | Message::MonitorSampled(..)
                | Message::UpdatesChecked(_)
                | Message::ReleaseOpened(_)
        )
    }
}

impl App {
    /// Reads the settings from disk; makes no network calls. The schemas are
    /// loaded by the task `load_schemas` returns, which `boot` starts.
    pub fn new(settings_path: PathBuf, secrets: Arc<dyn SecretStore>) -> App {
        let (settings, settings_error) = match Settings::load(&settings_path) {
            Ok(s) => (s, None),
            Err(e) => (Settings::default(), Some(e.to_string())),
        };
        let clusters = settings
            .profiles
            .iter()
            .map(|p| (p.name.clone(), ClusterState::new()))
            .collect();
        let schemas = SchemaSet::empty();
        let decoder_options = decoder_options(&schemas);
        let sidebar_width = crate::state::layout::initial_sidebar_width(&settings);
        let column_widths = crate::state::columns::initial_column_widths(&settings);
        App {
            settings,
            settings_path,
            settings_error,
            secrets,
            schemas,
            schema_error: None,
            schema_types: 0,
            schema_task: None,
            schema_request: 0,
            clusters,
            selection: Selection::None,
            form: None,
            delete_armed: None,
            notice: None,
            pending: HashMap::new(),
            pending_secret_ops: BTreeMap::new(),
            secret_queue: SecretQueue::default(),
            form_test: None,
            form_test_id: 0,
            form_test_lookup: None,
            reading: None,
            group_view: None,
            lag_handle: None,
            read_handle: None,
            bounds_task: None,
            run_counter: 0,
            decoder_options,
            panes: crate::state::reading::panes(),
            detail_mode: DetailMode::Tree,
            sidebar_width,
            sidebar_drag: false,
            column_widths,
            column_drag: None,
            window_width: crate::state::layout::INITIAL_WINDOW_WIDTH,
            window_height: crate::state::layout::INITIAL_WINDOW_HEIGHT,
            monitor: None,
            monitor_handle: None,
            charts_open: false,
            updates: crate::state::updates::Updates::new(),
        }
    }

    pub fn update(&mut self, message: Message) -> Task<Message> {
        if !message.is_background() {
            self.notice = None;
            if !matches!(message, Message::ArmDelete(_) | Message::DeleteProfile(_)) {
                self.delete_armed = None;
            }
        }
        match message {
            Message::ToggleProfile(name) => {
                if let Some(c) = self.clusters.get_mut(&name) {
                    c.expanded = !c.expanded;
                    // Hidden lists lose their scrollables; shown again, they start at the top.
                    c.lists_rebuilt();
                }
                Task::none()
            }
            Message::Connect(name) => self.connect(name, None),
            Message::PasswordInput(name, value) => {
                if let Some(ClusterState {
                    connection: Connection::NeedsPassword { input },
                    ..
                }) = self.clusters.get_mut(&name)
                {
                    *input = value;
                }
                Task::none()
            }
            Message::PasswordSubmit(name) => {
                let Some(ClusterState {
                    connection: Connection::NeedsPassword { input },
                    ..
                }) = self.clusters.get_mut(&name)
                else {
                    return Task::none();
                };
                if input.is_empty() {
                    return Task::none();
                }
                // Taken out of the field: only the connect task and the store
                // write hold it from here on.
                let password = std::mem::take(input);
                // If the store refuses the password, this connection still uses
                // it (the notice says so); the next one asks again.
                let store = self.secret_task(SecretOp::Set {
                    profile: name.clone(),
                    password: password.clone(),
                });
                Task::batch([store, self.connect(name, Some(password))])
            }
            Message::Connected(name, attempt, result) => self.connected(name, attempt, result),
            Message::Disconnect(name) => {
                self.cancel_pending(&name);
                self.drop_password_fetch(&name);
                if let Some(c) = self.clusters.get_mut(&name) {
                    c.reset();
                }
                if self.selection.profile() == Some(name.as_str()) {
                    self.selection = Selection::None;
                    self.close_reading();
                    self.close_group_view();
                }
                Task::none()
            }
            Message::TopicsLoaded(name, result) => {
                // A list whose load was cancelled (or never started) stays as it is.
                if let Some(c) = self.clusters.get_mut(&name)
                    && c.topics == Load::Loading
                {
                    c.topics = loaded(result);
                }
                Task::none()
            }
            Message::GroupsLoaded(name, result) => {
                if let Some(c) = self.clusters.get_mut(&name)
                    && c.groups == Load::Loading
                {
                    c.groups = loaded(result);
                }
                Task::none()
            }
            Message::Refresh(name) => self.load_lists(name),
            Message::CancelLists(name) => {
                self.cancel_lists(&name);
                Task::none()
            }
            Message::SecretDone(id, op, outcome) => self.secret_done(id, op, outcome),
            Message::TopicSearch(name, value) => {
                if let Some(c) = self.clusters.get_mut(&name) {
                    c.topic_search = value;
                    c.topic_filter_changed();
                }
                Task::none()
            }
            Message::ShowInternal(name, on) => {
                if let Some(c) = self.clusters.get_mut(&name) {
                    c.show_internal = on;
                    c.topic_filter_changed();
                }
                Task::none()
            }
            Message::SelectTopic(profile, topic) => self.open_topic(profile, topic),
            Message::SelectGroup(profile, group) => self.open_group(profile, group),
            Message::ListScrolled(name, kind, offset) => {
                if let Some(c) = self.clusters.get_mut(&name) {
                    match kind {
                        ListKind::Topics => c.topics_scroll = offset,
                        ListKind::Groups => c.groups_scroll = offset,
                    }
                }
                Task::none()
            }
            Message::NewProfile => {
                self.open_form(ProfileForm::new());
                Task::none()
            }
            Message::EditProfile(name) => {
                if let Some(p) = self.settings.profiles.iter().find(|p| p.name == name) {
                    self.open_form(ProfileForm::edit(p));
                }
                Task::none()
            }
            Message::ArmDelete(name) => {
                self.delete_armed = Some(name);
                Task::none()
            }
            Message::DeleteProfile(name) => self.delete_profile(name),
            Message::FormChanged(field) => {
                self.edit_form(|f| f.apply(field));
                Task::none()
            }
            Message::FormExtraAction(action) => {
                self.edit_form(|f| f.edit_extra(action));
                Task::none()
            }
            Message::FormTest => self.form_test(),
            Message::FormTested(id, result) => {
                if id == self.form_test_id {
                    // Its read has finished: nothing left to cancel.
                    self.form_test_lookup = None;
                }
                if let Some(form) = &mut self.form
                    && form.test == Load::Loading
                    && id == self.form_test_id
                {
                    form.test = loaded(result);
                }
                Task::none()
            }
            Message::FormTestCancel => {
                self.form_test_cancel();
                Task::none()
            }
            Message::FormSave => self.form_save(),
            Message::FormCancel => {
                self.close_form();
                Task::none()
            }
            Message::AddProtoDir => Task::perform(
                async {
                    rfd::AsyncFileDialog::new()
                        .set_title(strings::PICK_PROTO_DIR)
                        .pick_folder()
                        .await
                        .map(|h| h.path().to_path_buf())
                },
                Message::ProtoDirPicked,
            ),
            Message::ProtoDirPicked(Some(dir)) => {
                if self.settings.proto_dirs.contains(&dir) {
                    return Task::none();
                }
                let mut dirs = self.settings.proto_dirs.clone();
                dirs.push(dir);
                self.set_proto_dirs(dirs)
            }
            Message::ProtoDirPicked(None) => Task::none(),
            Message::RemoveProtoDir(dir) => {
                let mut dirs = self.settings.proto_dirs.clone();
                dirs.retain(|d| *d != dir);
                self.set_proto_dirs(dirs)
            }
            Message::ReloadSchemas => self.load_schemas(),
            Message::CancelSchemas => {
                self.cancel_schemas();
                Task::none()
            }
            Message::SchemasLoaded(id, result) => {
                self.schemas_loaded(id, result);
                Task::none()
            }
            Message::BoundsLoaded(id, result) => {
                self.bounds_loaded(id, result);
                Task::none()
            }
            Message::RefreshBounds => self.load_bounds(),
            Message::BoundsSlow(id) => {
                self.bounds_slow(id);
                Task::none()
            }
            Message::FollowTick => self.follow_tick(),
            Message::CancelBounds => {
                self.cancel_bounds();
                Task::none()
            }
            Message::ToggleBounds => {
                self.toggle_bounds();
                Task::none()
            }
            Message::BoundsScrolled(y) => {
                self.bounds_scrolled(y);
                Task::none()
            }
            Message::ReadField(field) => {
                self.read_field(field);
                Task::none()
            }
            Message::ReadStart => self.read_start(false),
            Message::ReadMore => self.read_start(true),
            Message::ReadStop => {
                self.read_stop();
                Task::none()
            }
            Message::ReadEvents(run_id, events) => self.read_events(run_id, events),
            Message::SelectRecord(partition, offset) => self.select_record(partition, offset),
            Message::DetailTab(tab) => self.detail_tab(tab),
            Message::DetailMode(mode) => self.detail_mode(mode),
            Message::TreeToggle(id) => {
                self.tree_toggle(id);
                Task::none()
            }
            Message::TreeShowMore(id) => {
                self.tree_show_more(id);
                Task::none()
            }
            Message::TreeExpandAll => {
                self.tree_expand_all();
                Task::none()
            }
            Message::TreeCollapseAll => {
                self.tree_collapse_all();
                Task::none()
            }
            Message::TreeScrolled(y, _height) => {
                self.tree_scrolled(y);
                Task::none()
            }
            Message::DetailPage(index) => {
                self.detail_page(index);
                Task::none()
            }
            Message::DetailAction(action) => {
                self.detail_action(action);
                Task::none()
            }
            Message::CopyDetail => self.copy_detail(),
            Message::DecoderChosen(choice) => self.decoder_chosen(choice),
            Message::TableScrolled(y, height) => {
                self.table_scrolled(y, height);
                Task::none()
            }
            Message::PaneResized(pane_grid::ResizeEvent { split, ratio }) => {
                self.panes.resize(split, ratio);
                Task::none()
            }
            Message::SidebarDragStart => {
                self.sidebar_drag_start();
                Task::none()
            }
            Message::SidebarDragged(x) => {
                self.sidebar_dragged(x);
                Task::none()
            }
            Message::SidebarDragEnd => {
                self.sidebar_drag_end();
                Task::none()
            }
            Message::SidebarReset => {
                self.sidebar_reset();
                Task::none()
            }
            Message::ColumnDragStart(column) => {
                self.column_drag_start(column);
                Task::none()
            }
            Message::ColumnDragged(x) => {
                self.column_dragged(x);
                Task::none()
            }
            Message::ColumnDragEnd => {
                self.column_drag_end();
                Task::none()
            }
            Message::ColumnReset(column) => {
                self.column_reset(column);
                Task::none()
            }
            Message::OpenOverview(profile) => self.open_overview(profile),
            Message::ShowCharts(on) => self.show_charts(on),
            Message::ChartWindow(window) => {
                self.chart_window(window);
                Task::none()
            }
            Message::ChartByPartition(on) => {
                self.chart_by_partition(on);
                Task::none()
            }
            Message::MonitorTick => self.monitor_tick(),
            Message::MonitorHistory(id, result) => self.monitor_history(id, result),
            Message::MonitorSampled(id, result) => {
                self.monitor_sampled(id, result);
                Task::none()
            }
            Message::CheckUpdates => self.check_updates(),
            Message::UpdatesChecked(result) => {
                self.updates_checked(result);
                Task::none()
            }
            Message::UpdateNotes => {
                self.update_notes();
                Task::none()
            }
            Message::DismissUpdate => {
                self.dismiss_update();
                Task::none()
            }
            Message::OpenRelease => self.open_release(),
            Message::ReleaseOpened(result) => {
                self.release_opened(result);
                Task::none()
            }
            Message::WindowResized(width, height) => {
                self.window_resized(width, height);
                Task::none()
            }
            Message::LagLoaded(id, result) => {
                self.lag_loaded(id, result);
                Task::none()
            }
            Message::RefreshLag => self.refresh_lag(),
            Message::CancelLag => {
                self.cancel_lag();
                Task::none()
            }
            Message::LagScrolled(y) => {
                self.lag_scrolled(y);
                Task::none()
            }
        }
    }

    pub fn view(&self) -> Element<'_, Message> {
        let right: Element<'_, Message> = match (&self.form, &self.reading, &self.group_view) {
            (Some(form), ..) => view::profile_form::view(self, form),
            (None, Some(reading), _) => view::messages::view(self, reading),
            (None, None, Some(group)) => view::groups::view(self, group),
            (None, None, None) if matches!(self.selection, Selection::Overview { .. }) => {
                view::overview::view(self)
            }
            (None, None, None) => container(text(strings::NOTHING_SELECTED))
                .center(Length::Fill)
                .into(),
        };
        let main = row![
            view::sidebar::view(self),
            view::sidebar_divider(),
            container(right).width(Length::Fill),
        ]
        .height(Length::Fill);
        let bars: Vec<Element<'_, Message>> =
            [&self.settings_error, &self.schema_error, &self.notice]
                .into_iter()
                .flatten()
                .map(|e| view::error_bar(e))
                .chain(view::updates::notice(self))
                .collect();
        // The bars sit in a column of their own, so `main` stays the second
        // child whether there are bars or not: Iced matches widget state by
        // position, and a shifted `main` would lose every scroll offset.
        column![column(bars), main].into()
    }

    /// Drops a profile's connection, running tasks and selection.
    pub(crate) fn forget_cluster(&mut self, name: &str) {
        self.cancel_pending(name);
        self.drop_password_fetch(name);
        self.clusters.remove(name);
        if self.selection.profile() == Some(name) {
            self.selection = Selection::None;
            self.close_reading();
            self.close_group_view();
        }
    }

    /// Writes `settings` and adopts them, unless the file could not be read at start.
    pub(crate) fn save_settings(&mut self, settings: Settings) -> Result<(), String> {
        if self.settings_error.is_some() {
            return Err(strings::SETTINGS_READ_ONLY.to_string());
        }
        settings
            .save(&self.settings_path)
            .map_err(|e| e.to_string())?;
        self.settings = settings;
        Ok(())
    }

    /// Saves the folder list and reloads the schemas from it.
    fn set_proto_dirs(&mut self, proto_dirs: Vec<PathBuf>) -> Task<Message> {
        let settings = Settings {
            proto_dirs,
            ..self.settings.clone()
        };
        match self.save_settings(settings) {
            Ok(()) => self.load_schemas(),
            Err(e) => {
                self.notice = Some(e);
                Task::none()
            }
        }
    }

    /// Starts loading the schemas of the saved folders on a blocking thread:
    /// walking and compiling a proto tree can take seconds. A result of an
    /// earlier load is dropped when it arrives.
    pub fn load_schemas(&mut self) -> Task<Message> {
        if let Some(handle) = self.schema_task.take() {
            handle.abort();
        }
        let id = self.next_run_id();
        self.schema_request = id;
        let dirs = self.settings.proto_dirs.clone();
        let (task, handle) = Task::perform(
            async move {
                tokio::task::spawn_blocking(move || SchemaSet::load_lenient(&dirs))
                    .await
                    .map_err(|e| Error::Other {
                        detail: e.to_string(),
                    })
            },
            move |r| Message::SchemasLoaded(id, r),
        )
        .abortable();
        self.schema_task = Some(handle);
        task
    }

    /// A schema load is running.
    pub fn schemas_loading(&self) -> bool {
        self.schema_task.is_some()
    }

    /// Stops the running schema load; the schemas loaded before stay. The
    /// compile already under way finishes on its thread and is dropped.
    fn cancel_schemas(&mut self) {
        if let Some(handle) = self.schema_task.take() {
            handle.abort();
            self.schema_request = self.next_run_id();
        }
    }

    /// The types that compile are used; the files that failed are shown.
    /// If the load itself broke down, the previous schemas stay.
    fn schemas_loaded(&mut self, id: u64, result: Result<(SchemaSet, Vec<Error>), Error>) {
        if id != self.schema_request {
            return;
        }
        self.schema_task = None;
        match result {
            Ok((schemas, failures)) => {
                self.decoder_options = decoder_options(&schemas);
                self.schema_types = schemas.message_types().len();
                self.schemas = schemas;
                self.schema_error = schema_failures_text(&failures);
            }
            Err(e) => self.schema_error = Some(e.to_string()),
        }
    }
}

fn loaded<T>(result: Result<T, Error>) -> Load<T> {
    match result {
        Ok(v) => Load::Ready(v),
        Err(e) => Load::Failed(e.to_string()),
    }
}

/// The first schema failure in full, then how many more there are.
fn schema_failures_text(failures: &[Error]) -> Option<String> {
    let first = schema_error_text(failures.first()?);
    Some(match failures.len() - 1 {
        0 => first,
        more => format!("{first}; {} {more}", strings::AND_MORE),
    })
}

/// A schema error with the file and line it points to, when known.
fn schema_error_text(e: &Error) -> String {
    match e {
        Error::Schema {
            file: Some(file),
            line,
            ..
        } => {
            let at = match line {
                Some(l) => format!("{}:{l}", file.display()),
                None => file.display().to_string(),
            };
            format!("{at}: {e}")
        }
        _ => e.to_string(),
    }
}

#[cfg(test)]
pub mod test_support {
    use std::collections::BTreeMap;
    use std::ops::{Deref, DerefMut};
    use std::sync::{Arc, mpsc};

    use kafka_explorer_core::{
        Cluster, Decoded, MemoryStore, Profile, Record, SaslMechanism, SecretStore, Security,
        Settings,
    };

    use super::{App, Message};
    use crate::state::Connection;
    use crate::state::secrets::{SecretJob, run_secret_op};

    /// Runs the queued password store operations as the store's worker would:
    /// one at a time, in the order queued, skipping cancelled ones. Each result
    /// goes to `update` (or, for a lookup the app does not track, to its
    /// reply), until the queue is empty.
    pub fn settle(a: &mut TestApp) {
        while let Ok(job) = a.secret_jobs.try_recv() {
            let SecretJob { id, op, reply } = job;
            if a.app.secret_queue.cancelled.take(id) {
                continue;
            }
            let outcome = run_secret_op(&*a.app.secrets, &op);
            if a.app.pending_secret_ops.contains_key(&id) {
                let _ = a
                    .app
                    .update(Message::SecretDone(id, op.redacted(), outcome));
                assert!(
                    !a.app.pending_secret_ops.contains_key(&id),
                    "the result of operation {id} was not taken"
                );
            } else {
                let _ = reply.send(outcome);
            }
        }
    }

    /// The id of `profile`'s latest connect attempt.
    pub fn attempt(a: &App, profile: &str) -> u64 {
        a.clusters[profile].attempt
    }

    /// Fills the open form with a plaintext profile `name` at localhost:9092.
    pub fn fill_plain_form(a: &mut App, name: &str) {
        let f = a.form.as_mut().expect("the form is open");
        f.name = name.into();
        f.bootstrap_servers = "localhost:9092".into();
    }

    /// Creates the SASL profile `name` with `password` through the form.
    pub fn save_new_sasl_profile(a: &mut App, name: &str, password: &str) {
        let _ = a.update(Message::NewProfile);
        fill_plain_form(a, name);
        let f = a.form.as_mut().unwrap();
        f.security = Security::SaslPlaintext;
        f.username = "u".into();
        f.password = password.into();
        let _ = a.update(Message::FormSave);
        assert!(a.form.is_none(), "the form was saved");
    }

    /// An `App` together with the temporary folder holding its settings file;
    /// the folder is removed when the test drops it.
    pub struct TestApp {
        app: App,
        /// The other end of the app's store queue: `settle` runs these jobs.
        secret_jobs: mpsc::Receiver<SecretJob>,
        _dir: tempfile::TempDir,
    }

    impl Deref for TestApp {
        type Target = App;
        fn deref(&self) -> &App {
            &self.app
        }
    }

    impl DerefMut for TestApp {
        fn deref_mut(&mut self) -> &mut App {
            &mut self.app
        }
    }

    /// Writes `profiles` to a settings file in a fresh temporary folder and opens
    /// an `App` over it with an in-memory secret store.
    pub fn app_with(profiles: Vec<Profile>) -> TestApp {
        app_with_store(profiles, Arc::new(MemoryStore::default()))
    }

    /// As `app_with`, over the given secret store.
    pub fn app_with_store(profiles: Vec<Profile>, store: Arc<dyn SecretStore>) -> TestApp {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("settings.toml");
        Settings {
            profiles,
            ..Settings::default()
        }
        .save(&path)
        .unwrap();
        let mut app = App::new(path, store);
        let (sender, secret_jobs) = mpsc::channel();
        app.secret_queue.sender = Some(sender);
        TestApp {
            app,
            secret_jobs,
            _dir: dir,
        }
    }

    pub fn plain(name: &str) -> Profile {
        Profile {
            name: name.into(),
            bootstrap_servers: "localhost:9092".into(),
            security: Security::Plaintext,
            sasl_mechanism: None,
            username: None,
            ca_file: None,
            extra: BTreeMap::new(),
            topic_decoders: BTreeMap::new(),
        }
    }

    pub fn sasl(name: &str) -> Profile {
        Profile {
            security: Security::SaslPlaintext,
            sasl_mechanism: Some(SaslMechanism::Plain),
            username: Some("u".into()),
            ..plain(name)
        }
    }

    /// An app with one plaintext profile that counts as connected; its
    /// `Cluster` was built without contacting a broker.
    pub fn connected_app(name: &str) -> TestApp {
        connected_app_with(plain(name))
    }

    /// An app with `profile` only, shown as connected over an offline cluster.
    pub fn connected_app_with(profile: Profile) -> TestApp {
        let name = profile.name.clone();
        let cluster = Cluster::offline(&profile).unwrap();
        let mut a = app_with(vec![profile]);
        if let Some(c) = a.clusters.get_mut(&name) {
            c.connection = Connection::Connected(cluster);
        }
        a
    }

    /// A store over `MemoryStore` whose `get`, `set` or `delete` fail, as a
    /// locked or denied keychain would.
    #[derive(Default)]
    pub struct Failing<const GET: bool, const SET: bool, const DELETE: bool> {
        inner: MemoryStore,
    }

    pub type FailingGet = Failing<true, false, false>;
    pub type FailingSet = Failing<false, true, false>;
    pub type FailingDelete = Failing<false, false, true>;

    impl<const GET: bool, const SET: bool, const DELETE: bool> Failing<GET, SET, DELETE> {
        /// The store with `password` already stored for `profile`.
        pub fn with(profile: &str, password: &str) -> Self {
            let s = Self::default();
            s.inner.set(profile, password).unwrap();
            s
        }

        /// What is really stored, whatever fails.
        pub fn stored(&self, profile: &str) -> Option<String> {
            self.inner.get(profile).unwrap()
        }
    }

    fn refused(what: &str) -> kafka_explorer_core::Error {
        kafka_explorer_core::Error::Other {
            detail: what.into(),
        }
    }

    impl<const GET: bool, const SET: bool, const DELETE: bool> SecretStore
        for Failing<GET, SET, DELETE>
    {
        fn get(&self, profile: &str) -> kafka_explorer_core::Result<Option<String>> {
            if GET {
                return Err(refused("locked"));
            }
            self.inner.get(profile)
        }
        fn set(&self, profile: &str, password: &str) -> kafka_explorer_core::Result<()> {
            if SET {
                return Err(refused("denied"));
            }
            self.inner.set(profile, password)
        }
        fn delete(&self, profile: &str) -> kafka_explorer_core::Result<()> {
            if DELETE {
                return Err(refused("denied"));
            }
            self.inner.delete(profile)
        }
        fn persistent(&self) -> bool {
            false
        }
    }

    /// A `MemoryStore` that records the profiles its `get` was called for:
    /// which reads really ran.
    #[derive(Default)]
    pub struct RecordingGets {
        inner: MemoryStore,
        reads: std::sync::Mutex<Vec<String>>,
    }

    impl RecordingGets {
        /// The store with these `(profile, password)` pairs already stored.
        pub fn with(stored: &[(&str, &str)]) -> Self {
            let s = Self::default();
            for (profile, password) in stored {
                s.inner.set(profile, password).unwrap();
            }
            s
        }

        /// The profiles read so far, in order.
        pub fn reads(&self) -> Vec<String> {
            self.reads.lock().unwrap().clone()
        }
    }

    impl SecretStore for RecordingGets {
        fn get(&self, profile: &str) -> kafka_explorer_core::Result<Option<String>> {
            self.reads.lock().unwrap().push(profile.to_string());
            self.inner.get(profile)
        }
        fn set(&self, profile: &str, password: &str) -> kafka_explorer_core::Result<()> {
            self.inner.set(profile, password)
        }
        fn delete(&self, profile: &str) -> kafka_explorer_core::Result<()> {
            self.inner.delete(profile)
        }
        fn persistent(&self) -> bool {
            false
        }
    }

    /// A record at `partition`/`offset` with a JSON-shaped value.
    pub fn json_rec(partition: i32, offset: i64, value: serde_json::Value) -> Record {
        Record {
            value: Decoded::Json(value),
            ..rec(partition, offset)
        }
    }

    /// A record at `partition`/`offset` with a text value.
    pub fn text_rec(partition: i32, offset: i64, text: &str) -> Record {
        Record {
            value_size: text.len(),
            value: Decoded::Text(text.to_string()),
            ..rec(partition, offset)
        }
    }

    /// A connected app with topic `t` open and `records` in its window.
    pub fn reading_app_with(records: Vec<Record>) -> TestApp {
        reading_app_with_window(usize::MAX, records)
    }

    /// As `reading_app_with`, with a window of at most `max_records` records.
    pub fn reading_app_with_window(max_records: usize, records: Vec<Record>) -> TestApp {
        let mut a = connected_app("local");
        let _ = a.update(Message::SelectTopic("local".into(), "t".into()));
        let r = a.reading.as_mut().expect("the topic is open");
        r.window = kafka_explorer_core::Window::new(max_records, usize::MAX);
        for record in records {
            r.window.push(record);
        }
        a
    }

    /// Hands `records` to the panel as its running read would.
    pub fn deliver(a: &mut App, records: Vec<Record>) {
        let run_id = a.reading.as_ref().expect("the topic is open").run_id;
        let events = records
            .into_iter()
            .map(kafka_explorer_core::ReadEvent::Record)
            .collect();
        let _ = a.update(Message::ReadEvents(run_id, events));
    }

    /// A text record at `partition`/`offset`.
    pub fn rec(partition: i32, offset: i64) -> Record {
        Record {
            partition,
            offset,
            timestamp_ms: Some(1_700_000_000_000),
            key: Some(format!("k{offset}").into_bytes()),
            headers: vec![],
            value_size: 5,
            value: Decoded::Text(format!("v{offset}")),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use std::path::{Path, PathBuf};

    use kafka_explorer_core::{
        DecoderChoice, Error, MemoryStore, ReadEvent, Security, TopicSummary,
    };

    use super::test_support::{
        FailingDelete, FailingGet, FailingSet, RecordingGets, TestApp, app_with, app_with_store,
        attempt, connected_app, deliver, fill_plain_form, json_rec, plain, reading_app_with,
        reading_app_with_window, rec, sasl, save_new_sasl_profile, settle, text_rec,
    };
    use super::{App, Message};
    use crate::state::secrets::{SecretOp, SecretOutcome};
    use crate::state::{
        Connection, DetailMode, DetailTab, FormField, Load, ReadField, ReadStatus, Selection,
        StartChoice,
    };

    fn core_fixtures() -> PathBuf {
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../core/tests/fixtures")
    }

    #[test]
    fn message_debug_hides_password() {
        let out = format!("{:?}", Message::PasswordInput("p".into(), "s3cret".into()));
        assert!(!out.contains("s3cret"), "{out}");
        assert!(out.contains("PasswordInput"), "{out}");
    }

    #[test]
    fn connect_plaintext_goes_connecting() {
        let mut a = app_with(vec![plain("local")]);
        let _ = a.update(Message::Connect("local".into()));
        assert!(matches!(
            a.clusters["local"].connection,
            Connection::Connecting
        ));
    }

    #[test]
    fn connecting_can_be_cancelled_and_late_result_is_ignored() {
        let mut a = app_with(vec![plain("local")]);
        let _ = a.update(Message::Connect("local".into()));
        let id = attempt(&a, "local");
        let _ = a.update(Message::Disconnect("local".into()));
        assert!(matches!(
            a.clusters["local"].connection,
            Connection::Disconnected
        ));
        let _ = a.update(Message::Connected(
            "local".into(),
            id,
            Err(Error::Timeout {
                detail: "late".into(),
            }),
        ));
        assert!(matches!(
            a.clusters["local"].connection,
            Connection::Disconnected
        ));
    }

    #[test]
    fn sasl_without_stored_password_asks_for_it() {
        let mut a = app_with(vec![sasl("stage")]);
        let _ = a.update(Message::Connect("stage".into()));
        settle(&mut a);
        assert!(matches!(
            a.clusters["stage"].connection,
            Connection::NeedsPassword { .. }
        ));
        let _ = a.update(Message::PasswordInput("stage".into(), "pw".into()));
        let _ = a.update(Message::PasswordSubmit("stage".into()));
        assert!(matches!(
            a.clusters["stage"].connection,
            Connection::Connecting
        ));
    }

    #[test]
    fn stored_password_connects_and_auth_failure_forgets_it() {
        let mut a = app_with(vec![sasl("stage")]);
        a.secrets.set("stage", "pw").unwrap();
        let _ = a.update(Message::Connect("stage".into()));
        settle(&mut a);
        assert!(matches!(
            a.clusters["stage"].connection,
            Connection::Connecting
        ));
        let id = attempt(&a, "stage");
        let _ = a.update(Message::Connected(
            "stage".into(),
            id,
            Err(Error::Auth {
                detail: "bad".into(),
            }),
        ));
        assert!(matches!(
            a.clusters["stage"].connection,
            Connection::Failed(_)
        ));
        settle(&mut a);
        assert_eq!(a.secrets.get("stage").unwrap(), None);
        let _ = a.update(Message::Connect("stage".into()));
        settle(&mut a);
        assert!(matches!(
            a.clusters["stage"].connection,
            Connection::NeedsPassword { .. }
        ));
    }

    #[test]
    fn failed_connection_keeps_message_and_ui_usable() {
        let mut a = app_with(vec![plain("local")]);
        let _ = a.update(Message::Connect("local".into()));
        let id = attempt(&a, "local");
        let _ = a.update(Message::Connected(
            "local".into(),
            id,
            Err(Error::Connect {
                detail: "refused".into(),
            }),
        ));
        assert!(
            matches!(&a.clusters["local"].connection, Connection::Failed(m) if m.contains("refused"))
        );
        let _ = a.update(Message::Connect("local".into()));
        assert!(matches!(
            a.clusters["local"].connection,
            Connection::Connecting
        ));
    }

    #[test]
    fn topics_loaded_and_filtered() {
        // A list takes a result only while it loads (a cancelled load drops it).
        let mut a = connected_app("local");
        let _ = a.update(Message::Refresh("local".into()));
        let t = |n: &str| TopicSummary {
            name: n.into(),
            partitions: 1,
            internal: n.starts_with("__"),
        };
        let _ = a.update(Message::TopicsLoaded(
            "local".into(),
            Ok(vec![t("__consumer_offsets"), t("orders"), t("payments")]),
        ));
        let names = |a: &App| {
            a.clusters["local"]
                .visible_topics()
                .iter()
                .map(|x| x.name.clone())
                .collect::<Vec<_>>()
        };
        assert_eq!(names(&a), vec!["orders", "payments"]);
        let _ = a.update(Message::TopicSearch("local".into(), "ORD".into()));
        assert_eq!(names(&a), vec!["orders"]);
        let _ = a.update(Message::TopicSearch("local".into(), "".into()));
        let _ = a.update(Message::ShowInternal("local".into(), true));
        assert_eq!(names(&a).len(), 3);
    }

    #[test]
    fn disconnect_clears_lists_and_selection() {
        let mut a = app_with(vec![plain("local")]);
        let _ = a.update(Message::TopicsLoaded("local".into(), Ok(vec![])));
        let _ = a.update(Message::SelectTopic("local".into(), "orders".into()));
        let _ = a.update(Message::Disconnect("local".into()));
        assert!(matches!(
            a.clusters["local"].connection,
            Connection::Disconnected
        ));
        assert_eq!(a.clusters["local"].topics, Load::Idle);
        assert_eq!(a.selection, Selection::None);
    }

    #[test]
    fn corrupted_settings_show_error_and_are_not_overwritten() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("settings.toml");
        std::fs::write(&p, "profiles = [[[").unwrap();
        let a = App::new(p.clone(), Arc::new(MemoryStore::default()));
        assert!(a.settings_error.is_some());
        assert!(a.settings.profiles.is_empty());
        assert_eq!(std::fs::read_to_string(&p).unwrap(), "profiles = [[[");
    }

    #[test]
    fn message_debug_hides_form_password() {
        let m = Message::FormChanged(FormField::Password("s3cret".into()));
        let out = format!("{m:?}");
        assert!(!out.contains("s3cret"), "{out}");
        assert!(out.contains("FormChanged"), "{out}");
    }

    #[test]
    fn save_writes_settings_and_password_but_not_password_to_file() {
        let mut a = app_with(vec![]);
        let _ = a.update(Message::NewProfile);
        let f = a.form.as_mut().unwrap();
        f.name = "stage".into();
        f.bootstrap_servers = "h:9093".into();
        f.security = Security::SaslPlaintext;
        f.username = "u".into();
        f.password = "s3cret".into();
        let _ = a.update(Message::FormSave);
        settle(&mut a);
        assert!(a.form.is_none());
        assert_eq!(a.settings.profiles[0].name, "stage");
        assert_eq!(a.secrets.get("stage").unwrap(), Some("s3cret".into()));
        assert!(
            !std::fs::read_to_string(&a.settings_path)
                .unwrap()
                .contains("s3cret")
        );
    }

    #[test]
    fn invalid_form_keeps_form_open_with_error() {
        let mut a = app_with(vec![]);
        let _ = a.update(Message::NewProfile);
        let _ = a.update(Message::FormSave);
        assert!(a.form.as_ref().unwrap().error.is_some());
        assert!(a.settings.profiles.is_empty());
    }

    #[test]
    fn selecting_a_topic_or_group_closes_the_profile_form() {
        let mut a = connected_app("local");
        let _ = a.update(Message::SelectTopic("local".into(), "orders".into()));
        let _ = a.update(Message::EditProfile("local".into()));
        assert!(a.form.is_some());
        // The same topic again: the panel is kept, the form still closes.
        let _ = a.update(Message::SelectTopic("local".into(), "orders".into()));
        assert!(a.form.is_none());
        assert!(a.reading.is_some());
        let _ = a.update(Message::EditProfile("local".into()));
        let _ = a.update(Message::SelectGroup("local".into(), "g".into()));
        assert!(a.form.is_none());
        assert!(a.group_view.is_some());
    }

    #[test]
    fn rename_moves_password_and_topic_decoders_survive() {
        let mut p = sasl("old");
        p.topic_decoders
            .insert("orders".into(), DecoderChoice::ProtobufRaw);
        let mut a = app_with(vec![p]);
        a.secrets.set("old", "pw").unwrap();
        let _ = a.update(Message::EditProfile("old".into()));
        a.form.as_mut().unwrap().name = "new".into();
        let _ = a.update(Message::FormSave);
        settle(&mut a);
        assert_eq!(a.secrets.get("old").unwrap(), None);
        assert_eq!(a.secrets.get("new").unwrap(), Some("pw".into()));
        assert_eq!(a.settings.profiles[0].topic_decoders.len(), 1);
    }

    #[test]
    fn saving_an_edited_profile_disconnects_it() {
        let mut a = app_with(vec![plain("local")]);
        let _ = a.update(Message::Connect("local".into()));
        let _ = a.update(Message::SelectTopic("local".into(), "orders".into()));
        let _ = a.update(Message::EditProfile("local".into()));
        a.form.as_mut().unwrap().bootstrap_servers = "other:9092".into();
        let _ = a.update(Message::FormSave);
        assert!(matches!(
            a.clusters["local"].connection,
            Connection::Disconnected
        ));
        assert_eq!(a.selection, Selection::None);
        assert_eq!(a.settings.profiles[0].bootstrap_servers, "other:9092");
    }

    #[test]
    fn delete_removes_profile_password_and_connection() {
        let mut a = app_with(vec![sasl("stage")]);
        a.secrets.set("stage", "pw").unwrap();
        let _ = a.update(Message::DeleteProfile("stage".into()));
        settle(&mut a);
        assert!(a.settings.profiles.is_empty());
        assert!(!a.clusters.contains_key("stage"));
        assert_eq!(a.secrets.get("stage").unwrap(), None);
        let on_disk = kafka_explorer_core::Settings::load(&a.settings_path).unwrap();
        assert!(on_disk.profiles.is_empty());
    }

    #[test]
    fn delete_must_be_armed_and_other_actions_disarm() {
        let mut a = app_with(vec![plain("local")]);
        let _ = a.update(Message::EditProfile("local".into()));
        let _ = a.update(Message::ArmDelete("local".into()));
        assert_eq!(a.delete_armed.as_deref(), Some("local"));
        let _ = a.update(Message::FormChanged(FormField::Name("x".into())));
        assert_eq!(a.delete_armed, None);
        let _ = a.update(Message::ArmDelete("local".into()));
        let _ = a.update(Message::ToggleProfile("local".into()));
        assert_eq!(a.delete_armed, None);
        assert_eq!(a.settings.profiles.len(), 1);
        let _ = a.update(Message::ArmDelete("local".into()));
        let _ = a.update(Message::DeleteProfile("local".into()));
        assert!(a.settings.profiles.is_empty());
        assert!(a.form.is_none());
        assert_eq!(a.delete_armed, None);
    }

    #[test]
    fn nothing_is_written_while_settings_are_unreadable() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("settings.toml");
        std::fs::write(&p, "profiles = [[[").unwrap();
        let mut a = App::new(p.clone(), Arc::new(MemoryStore::default()));
        let _ = a.update(Message::NewProfile);
        let f = a.form.as_mut().unwrap();
        f.name = "local".into();
        f.bootstrap_servers = "h:1".into();
        let _ = a.update(Message::FormSave);
        assert!(a.form.as_ref().unwrap().error.is_some());
        assert!(a.settings.profiles.is_empty());
        let _ = a.update(Message::FormCancel);
        let _ = a.update(Message::ProtoDirPicked(Some(core_fixtures().join("proto"))));
        assert!(a.settings.proto_dirs.is_empty());
        assert!(a.notice.is_some());
        let _ = a.update(Message::DeleteProfile("local".into()));
        assert!(a.notice.is_some());
        assert_eq!(std::fs::read_to_string(&p).unwrap(), "profiles = [[[");
    }

    /// Delivers the result of the running schema load, as its task would:
    /// the load runs off the UI thread, so `update` only starts it.
    fn finish_schema_load(a: &mut App) {
        assert!(a.schemas_loading(), "no schema load running");
        let loaded = kafka_explorer_core::SchemaSet::load_lenient(&a.settings.proto_dirs);
        let _ = a.update(Message::SchemasLoaded(a.schema_request, Ok(loaded)));
    }

    #[test]
    fn schemas_load_off_the_ui_thread_and_stale_results_are_dropped() {
        let mut a = app_with(vec![]);
        let _ = a.update(Message::ProtoDirPicked(Some(core_fixtures().join("proto"))));
        // `update` only starts the load.
        assert!(a.schemas_loading());
        assert!(a.schemas.message_types().is_empty());
        let first = a.schema_request;
        let early = kafka_explorer_core::SchemaSet::load_lenient(&a.settings.proto_dirs);
        let _ = a.update(Message::ReloadSchemas);
        // The first request's answer is superseded by the reload.
        let _ = a.update(Message::SchemasLoaded(first, Ok(early)));
        assert!(a.schemas_loading());
        assert!(a.schemas.message_types().is_empty());
        finish_schema_load(&mut a);
        assert!(!a.schemas_loading());
        assert_eq!(a.schemas.message_types().len(), 2);
        assert_eq!(a.schema_types, 2);
    }

    #[test]
    fn protobuf_read_while_schemas_load_says_so() {
        let mut p = plain("local");
        p.topic_decoders.insert(
            "orders".into(),
            DecoderChoice::Protobuf {
                message_type: "shop.v1.Order".into(),
            },
        );
        let mut a = super::test_support::connected_app_with(p);
        let _ = a.update(Message::SelectTopic("local".into(), "orders".into()));
        let _ = a.update(Message::ProtoDirPicked(Some(core_fixtures().join("proto"))));
        let _ = a.update(Message::ReadStart);
        assert_eq!(
            a.reading.as_ref().unwrap().status,
            ReadStatus::Failed(crate::strings::SCHEMAS_LOADING_WAIT.to_string())
        );
        finish_schema_load(&mut a);
        let _ = a.update(Message::ReadStart);
        assert_eq!(a.reading.as_ref().unwrap().status, ReadStatus::Running);
    }

    #[test]
    fn schema_error_is_shown_and_previous_schemas_kept() {
        let mut a = app_with(vec![]);
        let _ = a.update(Message::ProtoDirPicked(Some(core_fixtures().join("proto"))));
        finish_schema_load(&mut a);
        assert_eq!(a.schemas.message_types().len(), 2);
        assert!(a.schema_error.is_none());
        let _ = a.update(Message::ProtoDirPicked(Some(core_fixtures().join("bad"))));
        finish_schema_load(&mut a);
        assert!(a.schema_error.as_deref().unwrap().contains("broken.proto"));
        assert_eq!(a.schemas.message_types().len(), 2);
        assert_eq!(a.settings.proto_dirs.len(), 2);
        let _ = a.update(Message::RemoveProtoDir(core_fixtures().join("bad")));
        finish_schema_load(&mut a);
        assert!(a.schema_error.is_none());
        assert_eq!(a.settings.proto_dirs.len(), 1);
        let on_disk = kafka_explorer_core::Settings::load(&a.settings_path).unwrap();
        assert_eq!(on_disk.proto_dirs, vec![core_fixtures().join("proto")]);
    }

    #[test]
    fn schema_failures_keep_the_types_that_compile() {
        let broken = tempfile::tempdir().unwrap();
        for name in ["a.proto", "b.proto", "c.proto"] {
            std::fs::write(
                broken.path().join(name),
                "syntax = \"proto3\";\nmessage {\n",
            )
            .unwrap();
        }
        let mut a = app_with(vec![]);
        let _ = a.update(Message::ProtoDirPicked(Some(core_fixtures().join("proto"))));
        let _ = a.update(Message::ProtoDirPicked(Some(broken.path().to_path_buf())));
        finish_schema_load(&mut a);
        // The good folder's types are usable next to the broken folder.
        assert_eq!(a.schemas.message_types().len(), 2);
        let error = a.schema_error.as_deref().unwrap();
        assert!(error.contains("a.proto"), "{error}");
        assert!(
            error.contains(&format!("{} 2", crate::strings::AND_MORE)),
            "{error}"
        );
        assert!(!error.contains("b.proto"), "{error}");
    }

    #[test]
    fn selecting_topic_uses_saved_decoder_and_choice_is_persisted() {
        let mut p = plain("local");
        p.topic_decoders
            .insert("orders".into(), DecoderChoice::ProtobufRaw);
        let mut a = app_with(vec![p]);
        let _ = a.update(Message::SelectTopic("local".into(), "orders".into()));
        assert_eq!(
            a.reading.as_ref().unwrap().decoder,
            DecoderChoice::ProtobufRaw
        );
        let _ = a.update(Message::DecoderChosen(DecoderChoice::Auto));
        assert!(!a.settings.profiles[0].topic_decoders.contains_key("orders"));
        assert!(
            !std::fs::read_to_string(&a.settings_path)
                .unwrap()
                .contains("orders")
        );
    }

    #[test]
    fn start_clears_window_and_bumps_run_id() {
        let mut a = connected_app("local");
        let _ = a.update(Message::SelectTopic("local".into(), "orders".into()));
        a.reading.as_mut().unwrap().window.push(rec(0, 1));
        let before = a.reading.as_ref().unwrap().run_id;
        let _ = a.update(Message::ReadStart);
        let x = a.reading.as_ref().unwrap();
        assert_eq!(
            (x.window.len(), x.status.clone(), x.run_id),
            (0, ReadStatus::Running, before + 1)
        );
    }

    #[test]
    fn stop_sets_idle() {
        let mut a = connected_app("local");
        let _ = a.update(Message::SelectTopic("local".into(), "orders".into()));
        let _ = a.update(Message::ReadStart);
        let _ = a.update(Message::ReadStop);
        assert_eq!(a.reading.as_ref().unwrap().status, ReadStatus::Idle);
        assert!(a.read_handle.is_none());
    }

    fn stale_batch(a: &mut App, run_id: u64) {
        let _ = a.update(Message::ReadEvents(
            run_id,
            vec![
                ReadEvent::Record(rec(0, 1)),
                ReadEvent::PageEnd {
                    next: vec![(0, 2)],
                    scanned: 1,
                    matched: 1,
                },
            ],
        ));
    }

    #[test]
    fn batch_of_a_stopped_read_is_ignored() {
        let mut a = connected_app("local");
        let _ = a.update(Message::SelectTopic("local".into(), "orders".into()));
        let _ = a.update(Message::ReadField(ReadField::Start(StartChoice::Beginning)));
        let _ = a.update(Message::ReadStart);
        let old = a.reading.as_ref().unwrap().run_id;
        let _ = a.update(Message::ReadStop);
        stale_batch(&mut a, old);
        let x = a.reading.as_ref().unwrap();
        assert_eq!((x.window.len(), x.status.clone()), (0, ReadStatus::Idle));
        assert!(!x.can_more());
    }

    #[test]
    fn batch_decoded_with_the_previous_decoder_is_ignored() {
        let mut a = connected_app("local");
        let _ = a.update(Message::SelectTopic("local".into(), "orders".into()));
        let _ = a.update(Message::ReadField(ReadField::Start(StartChoice::Beginning)));
        let _ = a.update(Message::ReadStart);
        let old = a.reading.as_ref().unwrap().run_id;
        let _ = a.update(Message::DecoderChosen(DecoderChoice::ProtobufRaw));
        stale_batch(&mut a, old);
        let x = a.reading.as_ref().unwrap();
        assert_eq!((x.window.len(), x.status.clone()), (0, ReadStatus::Idle));
        assert!(!x.can_more());
    }

    #[test]
    fn batch_of_another_topic_is_ignored() {
        let mut a = connected_app("local");
        let _ = a.update(Message::SelectTopic("local".into(), "a".into()));
        let _ = a.update(Message::ReadStart);
        let a_id = a.reading.as_ref().unwrap().run_id;
        let _ = a.update(Message::SelectTopic("local".into(), "b".into()));
        let _ = a.update(Message::ReadStart);
        stale_batch(&mut a, a_id);
        let x = a.reading.as_ref().unwrap();
        assert_eq!(x.topic, "b");
        assert_eq!((x.window.len(), x.status.clone()), (0, ReadStatus::Running));
    }

    #[test]
    fn connect_with_stored_password_goes_through_a_background_fetch() {
        let mut a = app_with(vec![sasl("stage")]);
        a.secrets.set("stage", "pw").unwrap();
        let _ = a.update(Message::Connect("stage".into()));
        // `update` did not read the store.
        assert!(matches!(
            a.clusters["stage"].connection,
            Connection::Connecting
        ));
        assert_eq!(a.pending_secret_ops.len(), 1);
        settle(&mut a);
        // The password was found: connecting goes on.
        assert!(matches!(
            a.clusters["stage"].connection,
            Connection::Connecting
        ));
    }

    #[test]
    fn connect_without_stored_password_asks_after_the_fetch() {
        let mut a = app_with(vec![sasl("stage")]);
        let _ = a.update(Message::Connect("stage".into()));
        settle(&mut a);
        assert!(matches!(
            a.clusters["stage"].connection,
            Connection::NeedsPassword { .. }
        ));
    }

    #[test]
    fn unreadable_store_asks_for_the_password() {
        let mut a = app_with_store(vec![sasl("stage")], Arc::new(FailingGet::default()));
        let _ = a.update(Message::Connect("stage".into()));
        settle(&mut a);
        assert!(matches!(
            a.clusters["stage"].connection,
            Connection::NeedsPassword { .. }
        ));
    }

    #[test]
    fn cancelled_connect_ignores_a_late_fetch() {
        let mut a = app_with(vec![sasl("stage")]);
        a.secrets.set("stage", "pw").unwrap();
        let _ = a.update(Message::Connect("stage".into()));
        let _ = a.update(Message::Disconnect("stage".into()));
        settle(&mut a);
        assert!(matches!(
            a.clusters["stage"].connection,
            Connection::Disconnected
        ));
    }

    #[test]
    fn late_fetch_of_a_cancelled_connect_is_dropped_when_it_arrives() {
        let mut a = app_with(vec![sasl("stage")]);
        let _ = a.update(Message::Connect("stage".into()));
        let id = attempt(&a, "stage");
        let _ = a.update(Message::Disconnect("stage".into()));
        assert!(a.pending_secret_ops.is_empty());
        // The read on the store's worker finished anyway and its result arrives.
        let _ = a.update(Message::SecretDone(
            id,
            SecretOp::Get {
                profile: "stage".into(),
            },
            SecretOutcome::Fetched(None),
        ));
        assert!(matches!(
            a.clusters["stage"].connection,
            Connection::Disconnected
        ));
    }

    #[test]
    fn result_of_a_superseded_connect_attempt_is_ignored() {
        let mut a = app_with(vec![plain("local")]);
        let _ = a.update(Message::Connect("local".into()));
        let first = attempt(&a, "local");
        let _ = a.update(Message::Disconnect("local".into()));
        let _ = a.update(Message::Connect("local".into()));
        assert_ne!(attempt(&a, "local"), first);
        let _ = a.update(Message::Connected(
            "local".into(),
            first,
            Err(Error::Connect {
                detail: "late".into(),
            }),
        ));
        assert!(matches!(
            a.clusters["local"].connection,
            Connection::Connecting
        ));
    }

    #[test]
    fn typed_password_is_handed_over_and_not_kept() {
        let mut a = app_with(vec![sasl("stage")]);
        let _ = a.update(Message::Connect("stage".into()));
        settle(&mut a);
        let _ = a.update(Message::PasswordInput("stage".into(), "s3cret".into()));
        let _ = a.update(Message::PasswordSubmit("stage".into()));
        // Connecting with the typed password; the field's text is gone.
        assert!(matches!(
            a.clusters["stage"].connection,
            Connection::Connecting
        ));
        // The write is queued, but the app keeps it without the password.
        assert_eq!(a.pending_secret_ops.len(), 1);
        assert!(a.pending_secret_ops.values().all(|op| *op == op.redacted()));
        settle(&mut a);
        assert_eq!(a.secrets.get("stage").unwrap(), Some("s3cret".into()));
    }

    #[test]
    fn failed_password_write_on_submit_shows_a_notice_and_connects() {
        let mut a = app_with_store(vec![sasl("stage")], Arc::new(FailingSet::default()));
        let _ = a.update(Message::Connect("stage".into()));
        settle(&mut a);
        let _ = a.update(Message::PasswordInput("stage".into(), "pw".into()));
        let _ = a.update(Message::PasswordSubmit("stage".into()));
        settle(&mut a);
        let notice = a.notice.as_deref().expect("notice");
        assert!(
            notice.contains(crate::strings::PASSWORD_SAVE_FAILED),
            "{notice}"
        );
        assert!(matches!(
            a.clusters["stage"].connection,
            Connection::Connecting
        ));
    }

    #[test]
    fn message_debug_masks_secret_done() {
        let m = Message::SecretDone(
            1,
            SecretOp::Set {
                profile: "p".into(),
                password: "s3cret".into(),
            },
            SecretOutcome::Fetched(Some("t0ps3cret".into())),
        );
        let out = format!("{m:?}");
        assert!(!out.contains("s3cret"), "{out}");
        assert!(out.contains("SecretDone"), "{out}");
        let rename = SecretOp::Rename {
            from: "a".into(),
            to: "b".into(),
            new_password: Some("s3cret".into()),
        };
        assert!(!format!("{rename:?}").contains("s3cret"));
    }

    #[test]
    fn failed_store_write_keeps_the_profile_and_shows_a_notice() {
        let mut a = app_with_store(vec![], Arc::new(FailingSet::default()));
        save_new_sasl_profile(&mut a, "stage", "pw");
        settle(&mut a);
        assert_eq!(a.settings.profiles.len(), 1);
        assert!(a.notice.is_some());
    }

    #[test]
    fn failed_store_delete_on_profile_removal_shows_a_notice() {
        let store = Arc::new(FailingDelete::with("stage", "pw"));
        let mut a = app_with_store(vec![sasl("stage")], store.clone());
        let _ = a.update(Message::DeleteProfile("stage".into()));
        settle(&mut a);
        assert!(a.settings.profiles.is_empty());
        let notice = a.notice.as_deref().expect("notice");
        assert!(
            notice.contains(crate::strings::PASSWORD_DELETE_FAILED),
            "{notice}"
        );
        assert_eq!(store.stored("stage"), Some("pw".into()));
    }

    #[test]
    fn cancel_lists_returns_to_idle_and_ignores_late_results() {
        let mut a = connected_app("local");
        let _ = a.update(Message::Refresh("local".into()));
        assert_eq!(a.clusters["local"].topics, Load::Loading);
        let _ = a.update(Message::CancelLists("local".into()));
        assert_eq!(
            (
                a.clusters["local"].topics.clone(),
                a.clusters["local"].groups.clone()
            ),
            (Load::Idle, Load::Idle)
        );
        let _ = a.update(Message::TopicsLoaded("local".into(), Ok(vec![])));
        assert_eq!(a.clusters["local"].topics, Load::Idle);
    }

    #[test]
    fn cancel_bounds_lag_schemas_and_form_test() {
        let mut a = connected_app("local");
        let _ = a.update(Message::SelectTopic("local".into(), "orders".into()));
        let _ = a.update(Message::CancelBounds);
        assert_eq!(a.reading.as_ref().unwrap().bounds, Load::Idle);
        let _ = a.update(Message::SelectGroup("local".into(), "g".into()));
        let _ = a.update(Message::CancelLag);
        assert_eq!(a.group_view.as_ref().unwrap().lag, Load::Idle);
        let _ = a.update(Message::ReloadSchemas);
        let _ = a.update(Message::CancelSchemas);
        assert!(!a.schemas_loading());
        let _ = a.update(Message::NewProfile);
        fill_plain_form(&mut a, "x");
        let _ = a.update(Message::FormTest);
        let _ = a.update(Message::FormTestCancel);
        assert_eq!(a.form.as_ref().unwrap().test, Load::Idle);
    }

    #[test]
    fn cancelled_loads_drop_their_late_results() {
        let mut a = connected_app("local");
        let _ = a.update(Message::SelectTopic("local".into(), "orders".into()));
        let id = a.reading.as_ref().unwrap().bounds_request;
        let _ = a.update(Message::CancelBounds);
        let _ = a.update(Message::BoundsLoaded(id, Ok(vec![])));
        assert_eq!(a.reading.as_ref().unwrap().bounds, Load::Idle);
        // "Refresh" next to "not loaded" loads them again.
        let _ = a.update(Message::RefreshBounds);
        assert_eq!(a.reading.as_ref().unwrap().bounds, Load::Loading);

        let _ = a.update(Message::SelectGroup("local".into(), "g".into()));
        let id = a.group_view.as_ref().unwrap().request_id;
        let _ = a.update(Message::CancelLag);
        let _ = a.update(Message::LagLoaded(id, Ok(vec![])));
        assert_eq!(a.group_view.as_ref().unwrap().lag, Load::Idle);

        let _ = a.update(Message::ReloadSchemas);
        let id = a.schema_request;
        let _ = a.update(Message::CancelSchemas);
        let loaded = kafka_explorer_core::SchemaSet::load_lenient(&[core_fixtures().join("proto")]);
        let _ = a.update(Message::SchemasLoaded(id, Ok(loaded)));
        assert!(a.schemas.message_types().is_empty());

        let _ = a.update(Message::NewProfile);
        fill_plain_form(&mut a, "x");
        let _ = a.update(Message::FormTest);
        let id = a.form_test_id;
        let _ = a.update(Message::FormTestCancel);
        let _ = a.update(Message::FormTested(id, Ok(())));
        assert_eq!(a.form.as_ref().unwrap().test, Load::Idle);
    }

    #[test]
    fn delete_then_recreate_keeps_the_new_password() {
        let mut a = app_with(vec![sasl("stage")]);
        a.secrets.set("stage", "old").unwrap();
        let _ = a.update(Message::DeleteProfile("stage".into()));
        save_new_sasl_profile(&mut a, "stage", "new");
        settle(&mut a);
        assert_eq!(a.secrets.get("stage").unwrap(), Some("new".into()));
    }

    #[test]
    fn submitted_password_is_moved_by_a_rename_queued_after_it() {
        let mut a = app_with(vec![sasl("stage")]);
        let _ = a.update(Message::Connect("stage".into()));
        settle(&mut a);
        let _ = a.update(Message::PasswordInput("stage".into(), "pw".into()));
        let _ = a.update(Message::PasswordSubmit("stage".into()));
        let _ = a.update(Message::EditProfile("stage".into()));
        a.form.as_mut().unwrap().name = "prod".into();
        let _ = a.update(Message::FormSave);
        settle(&mut a);
        assert_eq!(a.secrets.get("stage").unwrap(), None);
        assert_eq!(a.secrets.get("prod").unwrap(), Some("pw".into()));
    }

    #[test]
    fn connect_right_after_saving_finds_the_new_password() {
        let mut a = app_with(vec![]);
        save_new_sasl_profile(&mut a, "stage", "pw");
        let _ = a.update(Message::Connect("stage".into()));
        settle(&mut a);
        assert!(matches!(
            a.clusters["stage"].connection,
            Connection::Connecting
        ));
    }

    #[test]
    fn cancelled_password_read_does_not_hold_up_the_writes_behind_it() {
        let mut a = app_with(vec![sasl("stage")]);
        let _ = a.update(Message::Connect("stage".into()));
        let _ = a.update(Message::Disconnect("stage".into()));
        save_new_sasl_profile(&mut a, "other", "pw");
        settle(&mut a);
        assert_eq!(a.secrets.get("other").unwrap(), Some("pw".into()));
        assert!(matches!(
            a.clusters["stage"].connection,
            Connection::Disconnected
        ));
        assert!(a.pending_secret_ops.is_empty());
    }

    #[test]
    fn bounds_of_a_cancelled_load_are_dropped_after_a_new_load() {
        let mut a = connected_app("local");
        let _ = a.update(Message::SelectTopic("local".into(), "orders".into()));
        let first = a.reading.as_ref().unwrap().bounds_request;
        let _ = a.update(Message::CancelBounds);
        let _ = a.update(Message::RefreshBounds);
        assert_ne!(a.reading.as_ref().unwrap().bounds_request, first);
        let _ = a.update(Message::BoundsLoaded(first, Ok(vec![])));
        assert_eq!(a.reading.as_ref().unwrap().bounds, Load::Loading);
        let current = a.reading.as_ref().unwrap().bounds_request;
        let _ = a.update(Message::BoundsLoaded(current, Ok(vec![])));
        assert_eq!(a.reading.as_ref().unwrap().bounds, Load::Ready(vec![]));
    }

    #[test]
    fn result_of_a_cancelled_form_check_is_dropped_after_a_new_check() {
        let mut a = app_with(vec![]);
        let _ = a.update(Message::NewProfile);
        fill_plain_form(&mut a, "x");
        let _ = a.update(Message::FormTest);
        let first = a.form_test_id;
        let _ = a.update(Message::FormTestCancel);
        let _ = a.update(Message::FormTest);
        assert_ne!(a.form_test_id, first);
        let _ = a.update(Message::FormTested(first, Ok(())));
        assert_eq!(a.form.as_ref().unwrap().test, Load::Loading);
        let current = a.form_test_id;
        let _ = a.update(Message::FormTested(current, Ok(())));
        assert_eq!(a.form.as_ref().unwrap().test, Load::Ready(()));
    }

    /// Starts the form's check on the saved SASL profile "stage" with the
    /// password field empty (so the check reads the stored password), ends
    /// it with `end`, then connects "other", whose read is queued behind the
    /// check's. Returns the profiles the store was really asked for.
    fn form_check_read_after(end: impl FnOnce(&mut TestApp)) -> (TestApp, Vec<String>) {
        let store = Arc::new(RecordingGets::with(&[("stage", "pw"), ("other", "pw2")]));
        let mut a = app_with_store(vec![sasl("stage"), sasl("other")], store.clone());
        let _ = a.update(Message::EditProfile("stage".into()));
        let _ = a.update(Message::FormTest);
        assert_eq!(a.form.as_ref().unwrap().test, Load::Loading);
        end(&mut a);
        let _ = a.update(Message::Connect("other".into()));
        settle(&mut a);
        // The read queued behind the check's still ran: "other" found its
        // password and goes on connecting.
        assert!(matches!(
            a.clusters["other"].connection,
            Connection::Connecting
        ));
        (a, store.reads())
    }

    #[test]
    fn cancelled_form_check_does_not_read_the_stored_password() {
        let (a, reads) = form_check_read_after(|a| {
            let _ = a.update(Message::FormTestCancel);
        });
        assert_eq!(reads, ["other"]);
        assert_eq!(a.form.as_ref().unwrap().test, Load::Idle);
    }

    #[test]
    fn closing_the_form_drops_its_checks_password_read() {
        let (a, reads) = form_check_read_after(|a| {
            let _ = a.update(Message::FormCancel);
        });
        assert_eq!(reads, ["other"]);
        assert!(a.form.is_none());
    }

    #[test]
    fn editing_a_field_drops_the_checks_password_read() {
        let (a, reads) = form_check_read_after(|a| {
            let _ = a.update(Message::FormChanged(FormField::Username("v".into())));
        });
        assert_eq!(reads, ["other"]);
        assert_eq!(a.form.as_ref().unwrap().test, Load::Idle);
    }

    #[test]
    fn repeated_form_check_reads_the_stored_password_once() {
        let (_, reads) = form_check_read_after(|a| {
            let _ = a.update(Message::FormTestCancel);
            let _ = a.update(Message::FormTest);
        });
        assert_eq!(reads, ["stage", "other"]);
        let (_, reads) = form_check_read_after(|a| {
            let _ = a.update(Message::FormTest);
        });
        assert_eq!(reads, ["stage", "other"]);
    }

    #[test]
    fn finished_form_check_forgets_its_read_without_cancelling_it() {
        let store = Arc::new(RecordingGets::with(&[("stage", "pw")]));
        let mut a = app_with_store(vec![sasl("stage")], store.clone());
        let _ = a.update(Message::EditProfile("stage".into()));
        let _ = a.update(Message::FormTest);
        settle(&mut a);
        assert_eq!(store.reads(), ["stage"]);
        let id = a.form_test_id;
        let _ = a.update(Message::FormTested(id, Ok(())));
        assert_eq!(a.form_test_lookup, None);
        // Nothing was marked cancelled for the finished read.
        assert!(a.secret_queue.cancelled.is_empty());
    }

    #[test]
    fn unknown_protobuf_type_fails_before_reading() {
        let mut a = connected_app("local");
        let _ = a.update(Message::SelectTopic("local".into(), "orders".into()));
        let _ = a.update(Message::DecoderChosen(DecoderChoice::Protobuf {
            message_type: "nope.X".into(),
        }));
        let _ = a.update(Message::ReadStart);
        assert!(matches!(
            a.reading.as_ref().unwrap().status,
            ReadStatus::Failed(_)
        ));
    }

    #[test]
    fn json_record_opens_as_a_tree_and_text_record_as_text() {
        let mut a = reading_app_with(vec![
            json_rec(0, 1, serde_json::json!({"a": 1})),
            text_rec(0, 2, "plain"),
        ]);
        let _ = a.update(Message::SelectRecord(0, 1));
        let r = a.reading.as_ref().unwrap();
        assert_eq!(r.detail_mode(), DetailMode::Tree);
        assert!(r.tree.is_some());
        let _ = a.update(Message::SelectRecord(0, 2));
        let r = a.reading.as_ref().unwrap();
        assert_eq!(r.detail_mode(), DetailMode::Text);
        assert!(r.tree.is_none());
    }

    #[test]
    fn tree_state_does_not_leak_between_records() {
        let mut a = reading_app_with(vec![
            json_rec(0, 1, serde_json::json!({"a": {"b": 1}})),
            json_rec(0, 2, serde_json::json!({"a": {"b": 1}})),
        ]);
        let _ = a.update(Message::SelectRecord(0, 1));
        let _ = a.update(Message::TreeCollapseAll);
        let _ = a.update(Message::SelectRecord(0, 2));
        assert_eq!(
            a.reading
                .as_ref()
                .unwrap()
                .tree
                .as_ref()
                .unwrap()
                .rows()
                .len(),
            3
        );
    }

    #[test]
    fn mode_switch_is_remembered_for_the_next_json_record() {
        let mut a = reading_app_with(vec![
            json_rec(0, 1, serde_json::json!({})),
            json_rec(0, 2, serde_json::json!({})),
        ]);
        let _ = a.update(Message::SelectRecord(0, 1));
        let _ = a.update(Message::DetailMode(DetailMode::Text));
        let _ = a.update(Message::SelectRecord(0, 2));
        assert_eq!(a.reading.as_ref().unwrap().detail_mode(), DetailMode::Text);
    }

    #[test]
    fn paging_moves_forward_and_resets_on_tab_or_record_change() {
        let mut a = reading_app_with(vec![
            text_rec(0, 1, &"x".repeat(200_000)),
            text_rec(0, 2, "small"),
        ]);
        let _ = a.update(Message::SelectRecord(0, 1));
        assert!(a.reading.as_ref().unwrap().page_has_more);
        let _ = a.update(Message::DetailPage(1));
        assert_eq!(a.reading.as_ref().unwrap().page_index, 1);
        let _ = a.update(Message::DetailTab(DetailTab::Key));
        assert_eq!(a.reading.as_ref().unwrap().page_index, 0);
        let _ = a.update(Message::DetailTab(DetailTab::Value));
        let _ = a.update(Message::DetailPage(1));
        let _ = a.update(Message::SelectRecord(0, 2));
        assert_eq!(
            (
                a.reading.as_ref().unwrap().page_index,
                a.reading.as_ref().unwrap().page_has_more
            ),
            (0, false)
        );
    }

    #[test]
    fn evicted_selection_drops_tree_and_page() {
        let mut a = reading_app_with_window(2, vec![json_rec(0, 0, serde_json::json!({"a": 1}))]);
        let _ = a.update(Message::SelectRecord(0, 0));
        deliver(
            &mut a,
            vec![
                json_rec(0, 1, serde_json::json!(1)),
                json_rec(0, 2, serde_json::json!(2)),
            ],
        );
        let r = a.reading.as_ref().unwrap();
        assert!(r.selected.is_none() && r.tree.is_none());
    }

    /// A value built like `demo-huge`'s first record: 15 000 small objects
    /// with non-ASCII strings, about 620 KiB of JSON.
    fn many_rows() -> serde_json::Value {
        let rows: Vec<_> = (0..15_000)
            .map(|n| serde_json::json!({"n": n, "text": format!("ünïcödé {n}")}))
            .collect();
        serde_json::json!({"id": 1, "rows": rows})
    }

    #[test]
    fn next_page_of_a_large_json_value_shows_the_following_text() {
        let mut a = reading_app_with(vec![json_rec(0, 0, many_rows())]);
        let _ = a.update(Message::SelectRecord(0, 0));
        let _ = a.update(Message::DetailMode(DetailMode::Text));
        let r = a.reading.as_ref().unwrap();
        assert!(r.page_has_more);
        let first = r.detail.text();
        let _ = a.update(Message::DetailPage(1));
        let r = a.reading.as_ref().unwrap();
        assert_eq!(r.page_index, 1);
        let second = r.detail.text();
        assert!(!second.trim().is_empty());
        assert_ne!(first, second);
    }

    /// A large JSON record selected, shown as text and turned to page 2:
    /// both a tree and a turned page are held.
    fn json_detail_on_page_two() -> super::test_support::TestApp {
        let mut a = reading_app_with(vec![json_rec(0, 0, many_rows())]);
        let _ = a.update(Message::SelectRecord(0, 0));
        let _ = a.update(Message::DetailMode(DetailMode::Text));
        let _ = a.update(Message::DetailPage(1));
        let r = a.reading.as_ref().unwrap();
        assert!(r.tree.is_some());
        assert_eq!(r.page_index, 1);
        assert!(!r.detail.text().trim().is_empty());
        a
    }

    fn assert_detail_dropped(a: &App) {
        let r = a.reading.as_ref().unwrap();
        assert!(r.selected.is_none());
        assert!(r.tree.is_none());
        assert_eq!((r.page_index, r.page_has_more), (0, false));
        assert!(r.detail.text().trim().is_empty(), "{:?}", r.detail.text());
    }

    #[test]
    fn another_decoder_drops_the_tree_and_the_page() {
        let mut a = json_detail_on_page_two();
        let _ = a.update(Message::DecoderChosen(DecoderChoice::ProtobufRaw));
        assert_detail_dropped(&a);
    }

    #[test]
    fn a_new_read_drops_the_tree_and_the_page() {
        let mut a = json_detail_on_page_two();
        let _ = a.update(Message::ReadStart);
        assert_eq!(a.reading.as_ref().unwrap().status, ReadStatus::Running);
        assert_detail_dropped(&a);
    }

    /// Iced keeps widget state (scroll offsets among it) by position: the
    /// window content must stay the same child whether error bars are shown
    /// or not, or a notice would reset every list while the stored offsets
    /// stay.
    #[test]
    fn error_bars_do_not_move_the_window_content() {
        let mut a = connected_app("local");
        let tags = |a: &App| {
            let view = a.view();
            view.as_widget()
                .children()
                .iter()
                .map(|t| t.tag)
                .collect::<Vec<_>>()
        };
        let without = tags(&a);
        a.notice = Some("error".into());
        a.schema_error = Some("another error".into());
        let with = tags(&a);
        assert_eq!(without.len(), 2);
        assert_eq!(without, with);
    }

    /// The form takes the right pane: the reading panel's and the group
    /// view's scrollables are dropped and come back at the top when it closes.
    #[test]
    fn opening_the_form_restarts_the_panel_offsets() {
        let mut a = reading_app_with((0..50).map(|o| rec(0, o)).collect());
        let _ = a.update(Message::TableScrolled(600.0, 200.0));
        let _ = a.update(Message::TreeScrolled(300.0, 200.0));
        let _ = a.update(Message::BoundsScrolled(100.0));
        let _ = a.update(Message::EditProfile("local".into()));
        let r = a.reading.as_ref().unwrap();
        assert_eq!(
            (r.scroll_y, r.tree_scroll_y, r.bounds_scroll_y),
            (0.0, 0.0, 0.0)
        );

        let mut a = connected_app("local");
        let _ = a.update(Message::SelectGroup("local".into(), "g".into()));
        let _ = a.update(Message::LagScrolled(400.0));
        assert_eq!(a.group_view.as_ref().unwrap().scroll_y, 400.0);
        let _ = a.update(Message::NewProfile);
        assert_eq!(a.group_view.as_ref().unwrap().scroll_y, 0.0);
    }
}
