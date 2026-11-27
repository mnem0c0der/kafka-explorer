//! The profile form: field values while a profile is created or edited.

use std::collections::BTreeMap;
use std::fmt;
use std::path::PathBuf;

use iced::Task;
use iced::widget::text_editor;
use kafka_explorer_core::{Cluster, Profile, SaslMechanism, Security};

use super::secrets::SecretOp;
use super::{ClusterState, Load, Masked};
use crate::app::{App, Message};
use crate::strings;

/// librdkafka keys that carry a password; the form points to its password field.
const PASSWORD_KEYS: [&str; 3] = ["sasl.password", "ssl.key.password", "ssl.keystore.password"];

/// No `Debug`: the struct holds the typed password.
pub struct ProfileForm {
    /// `None` for a new profile.
    pub original_name: Option<String>,
    pub name: String,
    pub bootstrap_servers: String,
    pub security: Security,
    pub sasl_mechanism: SaslMechanism,
    pub username: String,
    /// Empty when editing means "keep the stored password".
    pub password: String,
    pub ca_file: String,
    /// `key=value` lines.
    pub extra: String,
    pub error: Option<String>,
    pub test: Load<()>,
    /// The multi-line editor's content; its text is copied to `extra` on every edit.
    pub extra_editor: text_editor::Content,
}

/// One edited field of the form.
#[derive(Clone)]
pub enum FormField {
    Name(String),
    Servers(String),
    Security(Security),
    Mechanism(SaslMechanism),
    Username(String),
    Password(String),
    CaFile(String),
    /// The extra parameters' text. The editor widget itself changes through
    /// `edit_extra`, which reports its new text with this field.
    Extra(String),
}

/// Written by hand so the typed password is never printed.
impl fmt::Debug for FormField {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            FormField::Name(v) => f.debug_tuple("Name").field(v).finish(),
            FormField::Servers(v) => f.debug_tuple("Servers").field(v).finish(),
            FormField::Security(v) => f.debug_tuple("Security").field(v).finish(),
            FormField::Mechanism(v) => f.debug_tuple("Mechanism").field(v).finish(),
            FormField::Username(v) => f.debug_tuple("Username").field(v).finish(),
            FormField::Password(_) => f.debug_tuple("Password").field(&Masked).finish(),
            FormField::CaFile(v) => f.debug_tuple("CaFile").field(v).finish(),
            FormField::Extra(v) => f.debug_tuple("Extra").field(v).finish(),
        }
    }
}

fn uses_sasl(security: &Security) -> bool {
    matches!(security, Security::SaslPlaintext | Security::SaslSsl)
}

fn uses_ssl(security: &Security) -> bool {
    matches!(security, Security::Ssl | Security::SaslSsl)
}

impl ProfileForm {
    /// An empty form for a new profile: no encryption, SCRAM-SHA-512.
    pub fn new() -> Self {
        ProfileForm {
            original_name: None,
            name: String::new(),
            bootstrap_servers: String::new(),
            security: Security::Plaintext,
            sasl_mechanism: SaslMechanism::ScramSha512,
            username: String::new(),
            password: String::new(),
            ca_file: String::new(),
            extra: String::new(),
            error: None,
            test: Load::Idle,
            extra_editor: text_editor::Content::new(),
        }
    }

    /// A form over an existing profile. The password stays empty: "do not change".
    pub fn edit(profile: &Profile) -> Self {
        let extra: String = profile
            .extra
            .iter()
            .map(|(k, v)| format!("{k}={v}\n"))
            .collect();
        ProfileForm {
            original_name: Some(profile.name.clone()),
            name: profile.name.clone(),
            bootstrap_servers: profile.bootstrap_servers.clone(),
            security: profile.security.clone(),
            sasl_mechanism: profile
                .sasl_mechanism
                .clone()
                .unwrap_or(SaslMechanism::ScramSha512),
            username: profile.username.clone().unwrap_or_default(),
            password: String::new(),
            ca_file: profile
                .ca_file
                .as_ref()
                .map(|p| p.display().to_string())
                .unwrap_or_default(),
            extra_editor: text_editor::Content::with_text(&extra),
            extra,
            error: None,
            test: Load::Idle,
        }
    }

    pub fn uses_sasl(&self) -> bool {
        uses_sasl(&self.security)
    }

    pub fn uses_ssl(&self) -> bool {
        uses_ssl(&self.security)
    }

    /// Applies an edit. The last check result and error no longer describe the form.
    pub fn apply(&mut self, field: FormField) {
        match field {
            FormField::Name(v) => self.name = v,
            FormField::Servers(v) => self.bootstrap_servers = v,
            FormField::Security(v) => self.security = v,
            FormField::Mechanism(v) => self.sasl_mechanism = v,
            FormField::Username(v) => self.username = v,
            FormField::Password(v) => self.password = v,
            FormField::CaFile(v) => self.ca_file = v,
            FormField::Extra(v) => self.extra = v,
        }
        self.error = None;
        self.test = Load::Idle;
    }

    /// Applies an action of the extra-parameters editor (typing, cursor, scrolling).
    pub fn edit_extra(&mut self, action: text_editor::Action) {
        let is_edit = action.is_edit();
        self.extra_editor.perform(action);
        if is_edit {
            self.apply(FormField::Extra(self.extra_editor.text()));
        }
    }

    /// The profile the form describes, validated. `existing` are the saved
    /// profiles: the name must not clash with another one, and an edited
    /// profile keeps its per-topic decoder choices.
    pub fn to_profile(&self, existing: &[Profile]) -> Result<Profile, String> {
        let name = self.name.trim().to_string();
        let original = self.original_name.as_deref();
        if existing
            .iter()
            .any(|p| p.name == name && Some(p.name.as_str()) != original)
        {
            return Err(format!("{} \"{name}\"", strings::NAME_TAKEN));
        }
        let extra = parse_extra(&self.extra)?;
        let sasl = self.uses_sasl();
        let username = self.username.trim();
        let ca_file = self.ca_file.trim();
        let profile = Profile {
            name,
            bootstrap_servers: self.bootstrap_servers.trim().to_string(),
            security: self.security.clone(),
            sasl_mechanism: sasl.then(|| self.sasl_mechanism.clone()),
            username: (sasl && !username.is_empty()).then(|| username.to_string()),
            ca_file: (self.uses_ssl() && !ca_file.is_empty()).then(|| PathBuf::from(ca_file)),
            extra,
            topic_decoders: existing
                .iter()
                .find(|p| Some(p.name.as_str()) == original)
                .map(|p| p.topic_decoders.clone())
                .unwrap_or_default(),
        };
        profile.validate().map_err(|e| e.to_string())?;
        Ok(profile)
    }
}

/// `key=value` per line; blank lines are skipped, spaces around both parts trimmed.
fn parse_extra(text: &str) -> Result<BTreeMap<String, String>, String> {
    let mut extra = BTreeMap::new();
    for (i, line) in text.lines().enumerate() {
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        let line_no = i + 1;
        let Some((key, value)) = line.split_once('=') else {
            return Err(format!(
                "{} {line_no}: {}",
                strings::EXTRA_LINE,
                strings::EXTRA_EXPECTED
            ));
        };
        let key = key.trim();
        if key.is_empty() {
            return Err(format!(
                "{} {line_no}: {}",
                strings::EXTRA_LINE,
                strings::EXTRA_EXPECTED
            ));
        }
        if PASSWORD_KEYS.contains(&key) {
            return Err(format!("{key}: {}", strings::EXTRA_PASSWORD));
        }
        extra.insert(key.to_string(), value.trim().to_string());
    }
    Ok(extra)
}

/// The form's update handlers; `App::update` dispatches to them.
impl App {
    pub(crate) fn open_form(&mut self, form: ProfileForm) {
        self.close_form();
        self.form = Some(form);
        // The form takes the right pane: the reading panel's or group view's
        // scrollables are dropped and come back at the top when it closes.
        if let Some(r) = &mut self.reading {
            r.scroll_y = 0.0;
            r.tree_scroll_y = 0.0;
            r.bounds_scroll_y = 0.0;
        }
        if let Some(g) = &mut self.group_view {
            g.scroll_y = 0.0;
        }
    }

    pub(crate) fn close_form(&mut self) {
        if let Some(handle) = self.form_test.take() {
            handle.abort();
        }
        self.drop_form_lookup();
        self.form = None;
    }

    /// The form's check no longer wants its stored-password read: one still
    /// queued is skipped, so it neither asks the keychain nor holds up the
    /// operations behind it.
    fn drop_form_lookup(&mut self) {
        if let Some(id) = self.form_test_lookup.take() {
            self.secret_queue.cancel(id);
        }
    }

    /// Applies `change` to the open form; a check it made stale is aborted.
    pub(crate) fn edit_form(&mut self, change: impl FnOnce(&mut ProfileForm)) {
        let Some(form) = &mut self.form else {
            return;
        };
        change(form);
        if form.test != Load::Loading
            && let Some(handle) = self.form_test.take()
        {
            handle.abort();
            self.drop_form_lookup();
        }
    }

    /// Connects with the form's profile and password (or the stored one when
    /// the field is empty, read inside the check's task) and reports the
    /// result in `form.test`.
    pub(crate) fn form_test(&mut self) -> Task<Message> {
        let Some(form) = &mut self.form else {
            return Task::none();
        };
        let profile = match form.to_profile(&self.settings.profiles) {
            Ok(p) => p,
            Err(e) => {
                form.test = Load::Failed(e);
                return Task::none();
            }
        };
        let typed = (form.uses_sasl() && !form.password.is_empty()).then(|| form.password.clone());
        let stored = form
            .original_name
            .clone()
            .filter(|_| form.uses_sasl() && typed.is_none());
        form.test = Load::Loading;
        // A read queued by an earlier check is not wanted any more.
        self.drop_form_lookup();
        let lookup = stored.map(|name| {
            let (id, lookup) = self.password_lookup(name);
            self.form_test_lookup = Some(id);
            lookup
        });
        let id = self.next_run_id();
        self.form_test_id = id;
        let (task, handle) = Task::perform(
            async move {
                let password = match lookup {
                    Some(lookup) => lookup.await,
                    None => typed,
                };
                Cluster::connect(&profile, password.as_deref())
                    .await
                    .map(drop)
            },
            move |r| Message::FormTested(id, r),
        )
        .abortable();
        if let Some(old) = self.form_test.replace(handle) {
            old.abort();
        }
        task
    }

    /// Stops the running connection check; the form shows no result. The
    /// check moves to a fresh id, so its late answer is dropped.
    pub(crate) fn form_test_cancel(&mut self) {
        if self.form.as_ref().is_none_or(|f| f.test != Load::Loading) {
            return;
        }
        if let Some(handle) = self.form_test.take() {
            handle.abort();
        }
        self.drop_form_lookup();
        self.form_test_id = self.next_run_id();
        if let Some(form) = &mut self.form {
            form.test = Load::Idle;
        }
    }

    /// Saves the form's profile and closes the form; on an error of the
    /// profile or the settings file the form stays open with the message.
    /// The password is then stored in the background; a failure there is a
    /// notice and leaves the saved profile as it is.
    pub(crate) fn form_save(&mut self) -> Task<Message> {
        let Some(mut form) = self.form.take() else {
            return Task::none();
        };
        let profile = match form.to_profile(&self.settings.profiles) {
            Ok(p) => p,
            Err(e) => {
                form.error = Some(e);
                self.form = Some(form);
                return Task::none();
            }
        };
        let mut settings = self.settings.clone();
        let original = form.original_name.as_deref();
        match settings
            .profiles
            .iter()
            .position(|p| Some(p.name.as_str()) == original)
        {
            Some(i) => settings.profiles[i] = profile.clone(),
            None => settings.profiles.push(profile.clone()),
        }
        if let Err(e) = self.save_settings(settings) {
            form.error = Some(e);
            self.form = Some(form);
            return Task::none();
        }
        self.close_form();

        let password = Some(form.password).filter(|p| !p.is_empty());
        if let Some(old) = &form.original_name {
            self.forget_cluster(old);
        }
        let renamed_from = form.original_name.filter(|old| *old != profile.name);
        self.clusters
            .insert(profile.name.clone(), ClusterState::new());
        let name = profile.name;
        let ops = if !uses_sasl(&profile.security) {
            // No password any more, under either name.
            std::iter::once(SecretOp::Delete { profile: name })
                .chain(renamed_from.map(|old| SecretOp::Delete { profile: old }))
                .collect()
        } else if let Some(from) = renamed_from {
            // The old entry is removed only once the new one is stored.
            vec![SecretOp::Rename {
                from,
                to: name,
                new_password: password,
            }]
        } else if let Some(password) = password {
            vec![SecretOp::Set {
                profile: name,
                password,
            }]
        } else {
            vec![]
        };
        Task::batch(
            ops.into_iter()
                .map(|op| self.secret_task(op))
                .collect::<Vec<_>>(),
        )
    }

    /// Deletes a profile with its password and connection (the confirmed action).
    /// The password is deleted in the background; a failure there is a notice.
    pub(crate) fn delete_profile(&mut self, name: String) -> Task<Message> {
        self.delete_armed = None;
        let mut settings = self.settings.clone();
        settings.profiles.retain(|p| p.name != name);
        if let Err(e) = self.save_settings(settings) {
            match &mut self.form {
                Some(form) => form.error = Some(e),
                None => self.notice = Some(e),
            }
            return Task::none();
        }
        self.forget_cluster(&name);
        if self
            .form
            .as_ref()
            .is_some_and(|f| f.original_name.as_deref() == Some(name.as_str()))
        {
            self.close_form();
        }
        self.secret_task(SecretOp::Delete { profile: name })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::app::test_support::plain;

    #[test]
    fn to_profile_parses_extra_and_validates() {
        let mut f = ProfileForm::new();
        f.name = "local".into();
        f.bootstrap_servers = "localhost:9092".into();
        f.extra = "socket.timeout.ms=5000\n\n  a.b = c ".into();
        let p = f.to_profile(&[]).unwrap();
        assert_eq!(
            p.extra.get("socket.timeout.ms").map(String::as_str),
            Some("5000")
        );
        assert_eq!(p.extra.get("a.b").map(String::as_str), Some("c"));
        f.extra = "no equals sign".into();
        assert!(f.to_profile(&[]).is_err());
        f.extra = "group.id=x".into();
        assert!(f.to_profile(&[]).is_err());
    }

    #[test]
    fn duplicate_name_rejected_but_own_name_allowed() {
        let existing = vec![plain("local")];
        let mut f = ProfileForm::new();
        f.name = "local".into();
        f.bootstrap_servers = "h:1".into();
        assert!(f.to_profile(&existing).is_err());
        let f = ProfileForm::edit(&existing[0]);
        assert!(f.to_profile(&existing).is_ok());
    }

    #[test]
    fn password_in_extra_points_to_password_field() {
        let mut f = ProfileForm::new();
        f.name = "local".into();
        f.bootstrap_servers = "h:1".into();
        for key in ["sasl.password", "ssl.key.password", "ssl.keystore.password"] {
            f.extra = format!("{key}=s3cret");
            let err = f.to_profile(&[]).unwrap_err();
            assert!(err.contains(crate::strings::PASSWORD), "{err}");
            assert!(!err.contains("s3cret"), "{err}");
        }
    }

    #[test]
    fn sasl_and_ssl_fields_only_kept_for_their_modes() {
        let mut f = ProfileForm::new();
        f.name = "x".into();
        f.bootstrap_servers = "h:1".into();
        f.username = "u".into();
        f.ca_file = "/ca.pem".into();
        let p = f.to_profile(&[]).unwrap();
        assert_eq!(
            (p.sasl_mechanism, p.username, p.ca_file),
            (None, None, None)
        );
        f.security = Security::SaslSsl;
        let p = f.to_profile(&[]).unwrap();
        assert_eq!(p.sasl_mechanism, Some(SaslMechanism::ScramSha512));
        assert_eq!(p.username.as_deref(), Some("u"));
        assert_eq!(p.ca_file, Some("/ca.pem".into()));
    }

    #[test]
    fn edit_keeps_fields_but_not_password() {
        let mut p = crate::app::test_support::sasl("stage");
        p.extra.insert("a".into(), "b".into());
        let f = ProfileForm::edit(&p);
        assert_eq!(f.original_name.as_deref(), Some("stage"));
        assert_eq!(f.username, "u");
        assert_eq!(f.sasl_mechanism, SaslMechanism::Plain);
        assert!(f.password.is_empty());
        assert_eq!(f.to_profile(&[p.clone()]).unwrap(), p);
    }

    use kafka_explorer_core::SecretStore as _;

    /// A store over `MemoryStore` whose `get` or `set` can be made to fail.
    #[derive(Default)]
    struct FailingStore {
        inner: kafka_explorer_core::MemoryStore,
        fail_get: bool,
        fail_set: bool,
    }

    impl kafka_explorer_core::SecretStore for FailingStore {
        fn get(&self, profile: &str) -> kafka_explorer_core::Result<Option<String>> {
            if self.fail_get {
                return Err(kafka_explorer_core::Error::Other {
                    detail: "locked".into(),
                });
            }
            self.inner.get(profile)
        }
        fn set(&self, profile: &str, password: &str) -> kafka_explorer_core::Result<()> {
            if self.fail_set {
                return Err(kafka_explorer_core::Error::Other {
                    detail: "denied".into(),
                });
            }
            self.inner.set(profile, password)
        }
        fn delete(&self, profile: &str) -> kafka_explorer_core::Result<()> {
            self.inner.delete(profile)
        }
        fn persistent(&self) -> bool {
            false
        }
    }

    /// Renames the SASL profile "old" (password "pw") to "new" over `store`.
    fn rename_with(
        store: FailingStore,
    ) -> (
        crate::app::test_support::TestApp,
        std::sync::Arc<FailingStore>,
    ) {
        use crate::app::Message;
        let store = std::sync::Arc::new(store);
        store.inner.set("old", "pw").unwrap();
        let mut a = crate::app::test_support::app_with(vec![crate::app::test_support::sasl("old")]);
        a.secrets = store.clone();
        let _ = a.update(Message::EditProfile("old".into()));
        a.form.as_mut().unwrap().name = "new".into();
        let _ = a.update(Message::FormSave);
        crate::app::test_support::settle(&mut a);
        (a, store)
    }

    #[test]
    fn rename_keeps_old_password_when_storing_the_new_one_fails() {
        let (a, store) = rename_with(FailingStore {
            fail_set: true,
            ..Default::default()
        });
        assert_eq!(a.secrets.get("old").unwrap(), Some("pw".into()));
        assert_eq!(store.inner.get("new").unwrap(), None);
        let notice = a.notice.as_deref().expect("notice");
        assert!(
            notice.contains(crate::strings::PASSWORD_SAVE_FAILED),
            "{notice}"
        );
        assert!(!notice.contains("pw "), "{notice}");
    }

    #[test]
    fn rename_keeps_old_password_when_reading_it_fails() {
        let (a, store) = rename_with(FailingStore {
            fail_get: true,
            ..Default::default()
        });
        // `get` fails for every name in this store: look at the inner map.
        assert_eq!(store.inner.get("old").unwrap(), Some("pw".into()));
        let notice = a.notice.as_deref().expect("notice");
        assert!(
            notice.contains(crate::strings::PASSWORD_SAVE_FAILED),
            "{notice}"
        );
    }

    #[test]
    fn form_field_debug_hides_password() {
        let out = format!("{:?}", FormField::Password("s3cret".into()));
        assert!(!out.contains("s3cret"), "{out}");
        assert!(out.contains("Password"), "{out}");
    }
}
