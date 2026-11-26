//! Application state, `update` and top-level view composition.

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::path::PathBuf;
use std::sync::Arc;

use iced::task::Handle;
use iced::widget::{column, container, row, rule, text};
use iced::{Element, Length, Task};
use kafka_explorer_core::{
    Cluster, Error, GroupSummary, SchemaSet, SecretStore, Security, Settings, TopicSummary,
};

use crate::state::{ClusterState, Connection, ListKind, Load, Masked, Selection};
use crate::{strings, view};

pub struct App {
    pub settings: Settings,
    #[allow(dead_code)] // Saved to by the profile form (Task 14).
    pub settings_path: PathBuf,
    /// Set when the settings file could not be read; while set, settings are never saved.
    pub settings_error: Option<String>,
    pub secrets: Arc<dyn SecretStore>,
    #[allow(dead_code)] // Used by the reading panel's decoders (Task 15).
    pub schemas: SchemaSet,
    pub schema_error: Option<String>,
    pub clusters: BTreeMap<String, ClusterState>,
    pub selection: Selection,
    /// Abort handles of each profile's running network tasks (connect, list loads).
    pending: HashMap<String, Vec<Handle>>,
}

/// `Debug` is written by hand so the typed password is never printed.
#[derive(Clone)]
pub enum Message {
    ToggleProfile(String),
    Connect(String),
    PasswordInput(String, String),
    PasswordSubmit(String),
    Connected(String, Result<Cluster, Error>),
    Disconnect(String),
    TopicsLoaded(String, Result<Vec<TopicSummary>, Error>),
    GroupsLoaded(String, Result<Vec<GroupSummary>, Error>),
    Refresh(String),
    TopicSearch(String, String),
    ShowInternal(String, bool),
    SelectTopic(String, String),
    SelectGroup(String, String),
    /// A profile's topic or group list was scrolled to this vertical offset.
    ListScrolled(String, ListKind, f32),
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
            Message::Connected(p, r) => f.debug_tuple("Connected").field(p).field(r).finish(),
            Message::Disconnect(p) => f.debug_tuple("Disconnect").field(p).finish(),
            Message::TopicsLoaded(p, r) => f.debug_tuple("TopicsLoaded").field(p).field(r).finish(),
            Message::GroupsLoaded(p, r) => f.debug_tuple("GroupsLoaded").field(p).field(r).finish(),
            Message::Refresh(p) => f.debug_tuple("Refresh").field(p).finish(),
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
        }
    }
}

impl App {
    /// Reads settings and schemas from disk; makes no network calls.
    pub fn new(settings_path: PathBuf, secrets: Arc<dyn SecretStore>) -> App {
        let (settings, settings_error) = match Settings::load(&settings_path) {
            Ok(s) => (s, None),
            Err(e) => (Settings::default(), Some(e.to_string())),
        };
        let (schemas, schema_error) = match SchemaSet::load(&settings.proto_dirs) {
            Ok(s) => (s, None),
            Err(e) => (SchemaSet::empty(), Some(e.to_string())),
        };
        let clusters = settings
            .profiles
            .iter()
            .map(|p| (p.name.clone(), ClusterState::new()))
            .collect();
        App {
            settings,
            settings_path,
            settings_error,
            secrets,
            schemas,
            schema_error,
            clusters,
            selection: Selection::None,
            pending: HashMap::new(),
        }
    }

    pub fn update(&mut self, message: Message) -> Task<Message> {
        match message {
            Message::ToggleProfile(name) => {
                if let Some(c) = self.clusters.get_mut(&name) {
                    c.expanded = !c.expanded;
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
                }) = self.clusters.get(&name)
                else {
                    return Task::none();
                };
                if input.is_empty() {
                    return Task::none();
                }
                let password = input.clone();
                // If the store refuses the password, this connection still uses it;
                // the next one asks again.
                let _ = self.secrets.set(&name, &password);
                self.connect(name, Some(password))
            }
            Message::Connected(name, result) => self.connected(name, result),
            Message::Disconnect(name) => {
                self.cancel_pending(&name);
                if let Some(c) = self.clusters.get_mut(&name) {
                    c.reset();
                }
                if self.selection.profile() == Some(name.as_str()) {
                    self.selection = Selection::None;
                }
                Task::none()
            }
            Message::TopicsLoaded(name, result) => {
                if let Some(c) = self.clusters.get_mut(&name) {
                    c.topics = loaded(result);
                }
                Task::none()
            }
            Message::GroupsLoaded(name, result) => {
                if let Some(c) = self.clusters.get_mut(&name) {
                    c.groups = loaded(result);
                }
                Task::none()
            }
            Message::Refresh(name) => self.load_lists(name),
            Message::TopicSearch(name, value) => {
                if let Some(c) = self.clusters.get_mut(&name) {
                    c.topic_search = value;
                }
                Task::none()
            }
            Message::ShowInternal(name, on) => {
                if let Some(c) = self.clusters.get_mut(&name) {
                    c.show_internal = on;
                }
                Task::none()
            }
            Message::SelectTopic(profile, topic) => {
                self.selection = Selection::Topic { profile, topic };
                Task::none()
            }
            Message::SelectGroup(profile, group) => {
                self.selection = Selection::Group { profile, group };
                Task::none()
            }
            Message::ListScrolled(name, kind, offset) => {
                if let Some(c) = self.clusters.get_mut(&name) {
                    match kind {
                        ListKind::Topics => c.topics_scroll = offset,
                        ListKind::Groups => c.groups_scroll = offset,
                    }
                }
                Task::none()
            }
        }
    }

    pub fn view(&self) -> Element<'_, Message> {
        let main = row![
            view::sidebar::view(self),
            rule::vertical(1),
            container(text(strings::NOTHING_SELECTED))
                .center(Length::Fill)
                .width(Length::Fill),
        ]
        .height(Length::Fill);
        let errors: Vec<Element<'_, Message>> = [&self.settings_error, &self.schema_error]
            .into_iter()
            .flatten()
            .map(|e| view::error_bar(e))
            .collect();
        column(errors).push(main).into()
    }

    /// Starts connecting `name`. `password` is used as given; otherwise SASL
    /// profiles take it from the secret store or ask for it.
    fn connect(&mut self, name: String, password: Option<String>) -> Task<Message> {
        let Some(profile) = self.settings.profiles.iter().find(|p| p.name == name) else {
            return Task::none();
        };
        let Some(state) = self.clusters.get_mut(&name) else {
            return Task::none();
        };
        if matches!(
            state.connection,
            Connection::Connecting | Connection::Connected(_)
        ) {
            return Task::none();
        }
        let sasl = matches!(
            profile.security,
            Security::SaslPlaintext | Security::SaslSsl
        );
        let password = match password {
            Some(p) => Some(p),
            None if sasl => match self.secrets.get(&name) {
                Ok(Some(p)) => Some(p),
                // A store that cannot be read is treated like a missing password.
                Ok(None) | Err(_) => {
                    state.connection = Connection::NeedsPassword {
                        input: String::new(),
                    };
                    return Task::none();
                }
            },
            None => None,
        };
        state.connection = Connection::Connecting;
        let profile = profile.clone();
        let reply = name.clone();
        let (task, handle) = Task::perform(
            async move { Cluster::connect(&profile, password.as_deref()).await },
            move |r| Message::Connected(reply, r),
        )
        .abortable();
        self.cancel_pending(&name);
        self.pending.entry(name).or_default().push(handle);
        task
    }

    fn connected(&mut self, name: String, result: Result<Cluster, Error>) -> Task<Message> {
        let Some(state) = self.clusters.get_mut(&name) else {
            return Task::none();
        };
        // A result arriving after the attempt was cancelled is stale.
        if !matches!(state.connection, Connection::Connecting) {
            return Task::none();
        }
        match result {
            Ok(cluster) => {
                state.connection = Connection::Connected(cluster);
                state.expanded = true;
                self.load_lists(name)
            }
            Err(e) => {
                if matches!(e, Error::Auth { .. }) {
                    let _ = self.secrets.delete(&name);
                }
                state.connection = Connection::Failed(e.to_string());
                Task::none()
            }
        }
    }

    /// (Re)loads the topic and group lists of a connected profile.
    fn load_lists(&mut self, name: String) -> Task<Message> {
        let Some(state) = self.clusters.get_mut(&name) else {
            return Task::none();
        };
        let Connection::Connected(cluster) = &state.connection else {
            return Task::none();
        };
        state.topics = Load::Loading;
        state.groups = Load::Loading;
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

    fn cancel_pending(&mut self, name: &str) {
        for handle in self.pending.remove(name).unwrap_or_default() {
            handle.abort();
        }
    }
}

fn loaded<T>(result: Result<T, Error>) -> Load<T> {
    match result {
        Ok(v) => Load::Ready(v),
        Err(e) => Load::Failed(e.to_string()),
    }
}

#[cfg(test)]
pub mod test_support {
    use std::collections::BTreeMap;
    use std::ops::{Deref, DerefMut};
    use std::sync::Arc;

    use kafka_explorer_core::{MemoryStore, Profile, SaslMechanism, Security, Settings};

    use super::App;

    /// An `App` together with the temporary folder holding its settings file;
    /// the folder is removed when the test drops it.
    pub struct TestApp {
        app: App,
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
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("settings.toml");
        Settings {
            proto_dirs: vec![],
            profiles,
        }
        .save(&path)
        .unwrap();
        TestApp {
            app: App::new(path, Arc::new(MemoryStore::default())),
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
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use kafka_explorer_core::{Error, MemoryStore, TopicSummary};

    use super::test_support::{app_with, plain, sasl};
    use super::{App, Message};
    use crate::state::{Connection, Load, Selection};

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
        let _ = a.update(Message::Disconnect("local".into()));
        assert!(matches!(
            a.clusters["local"].connection,
            Connection::Disconnected
        ));
        let _ = a.update(Message::Connected(
            "local".into(),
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
        assert!(matches!(
            a.clusters["stage"].connection,
            Connection::Connecting
        ));
        let _ = a.update(Message::Connected(
            "stage".into(),
            Err(Error::Auth {
                detail: "bad".into(),
            }),
        ));
        assert!(matches!(
            a.clusters["stage"].connection,
            Connection::Failed(_)
        ));
        assert_eq!(a.secrets.get("stage").unwrap(), None);
        let _ = a.update(Message::Connect("stage".into()));
        assert!(matches!(
            a.clusters["stage"].connection,
            Connection::NeedsPassword { .. }
        ));
    }

    #[test]
    fn failed_connection_keeps_message_and_ui_usable() {
        let mut a = app_with(vec![plain("local")]);
        let _ = a.update(Message::Connect("local".into()));
        let _ = a.update(Message::Connected(
            "local".into(),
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
        let mut a = app_with(vec![plain("local")]);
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
}
