//! The check for a newer version: at start (quietly) and on request.

use iced::Task;
use kafka_explorer_core::{Release, Settings, Version, updates};

use crate::app::{App, Message};
use crate::strings;

/// What the last check the user asked for came to; shown beside its button.
#[derive(Debug, Clone, PartialEq)]
pub enum CheckOutcome {
    UpToDate,
    Failed(String),
}

#[derive(Debug, Clone, PartialEq)]
pub struct Updates {
    pub current: Version,
    /// Newer versions, the newest first.
    pub newer: Vec<Release>,
    pub checking: bool,
    /// The running check was asked for by the user: its outcome is shown.
    asked: bool,
    pub outcome: Option<CheckOutcome>,
    /// The user closed the notice.
    dismissed: bool,
    /// The list of changes under the notice is shown.
    pub notes_open: bool,
}

impl Updates {
    pub fn new() -> Updates {
        Updates {
            current: Version::parse(env!("CARGO_PKG_VERSION"))
                .expect("the package version is x.y.z"),
            newer: Vec::new(),
            checking: false,
            asked: false,
            outcome: None,
            dismissed: false,
            notes_open: false,
        }
    }

    /// The version to announce, unless there is none or its notice was closed.
    pub fn notice(&self) -> Option<&Release> {
        self.newer.first().filter(|_| !self.dismissed)
    }
}

/// Where the list of versions is. Debug builds ask nowhere by themselves:
/// `KAFKA_EXPLORER_VERSIONS_URL` names a test list.
fn versions_url() -> Option<String> {
    #[cfg(debug_assertions)]
    return std::env::var("KAFKA_EXPLORER_VERSIONS_URL")
        .ok()
        .filter(|u| !u.is_empty());
    #[cfg(not(debug_assertions))]
    Some(updates::VERSIONS_URL.to_string())
}

impl App {
    /// The check at start. Not made if the user turned it off, or if the
    /// settings could not be read: they may say so.
    pub(crate) fn check_updates_at_start(&mut self) -> Task<Message> {
        if self.settings_error.is_some() || self.settings.check_for_updates == Some(false) {
            return Task::none();
        }
        match versions_url() {
            Some(url) => self.start_check(url),
            None => Task::none(),
        }
    }

    /// "Check for updates".
    pub(crate) fn check_updates(&mut self) -> Task<Message> {
        self.updates.asked = true;
        self.updates.outcome = None;
        let url = versions_url().unwrap_or_else(|| updates::VERSIONS_URL.to_string());
        self.start_check(url)
    }

    fn start_check(&mut self, url: String) -> Task<Message> {
        if self.updates.checking {
            return Task::none();
        }
        self.updates.checking = true;
        Task::perform(
            updates::check(url, self.updates.current),
            Message::UpdatesChecked,
        )
    }

    /// A check at start that fails says nothing: many clusters are watched
    /// from networks without internet access.
    pub(crate) fn updates_checked(&mut self, result: Result<Vec<Release>, String>) {
        let dismissed = self.settings.dismissed_update.clone();
        let u = &mut self.updates;
        u.checking = false;
        let asked = std::mem::take(&mut u.asked);
        match result {
            Ok(newer) => {
                // Asked for, a closed notice comes back.
                u.dismissed = !asked
                    && newer
                        .first()
                        .is_some_and(|r| Some(r.version.to_string()) == dismissed);
                u.outcome = (asked && newer.is_empty()).then_some(CheckOutcome::UpToDate);
                u.newer = newer;
            }
            Err(e) if asked => u.outcome = Some(CheckOutcome::Failed(e)),
            Err(_) => {}
        }
    }

    pub(crate) fn update_notes(&mut self) {
        self.updates.notes_open = !self.updates.notes_open;
    }

    /// Closes the notice until a still newer version comes out.
    pub(crate) fn dismiss_update(&mut self) {
        let Some(release) = self.updates.newer.first() else {
            return;
        };
        let settings = Settings {
            dismissed_update: Some(release.version.to_string()),
            ..self.settings.clone()
        };
        self.updates.dismissed = true;
        self.updates.notes_open = false;
        // If it cannot be saved, the notice is closed until the next start.
        if let Err(e) = self.save_settings(settings) {
            self.notice = Some(e);
        }
    }

    /// Opens the newest version's page in the browser; the app itself
    /// downloads nothing.
    pub(crate) fn open_release(&self) -> Task<Message> {
        let Some(release) = self.updates.newer.first() else {
            return Task::none();
        };
        let url = release.version.release_page();
        Task::perform(
            async move { open::that_detached(&url).map_err(|_| url) },
            Message::ReleaseOpened,
        )
    }

    /// Without a browser the address is shown, to be opened by hand.
    pub(crate) fn release_opened(&mut self, result: Result<(), String>) {
        if let Err(url) = result {
            self.notice = Some(strings::browser_failed(&url));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::app::test_support::{TestApp, app_with};

    fn release(version: &str) -> Release {
        Release {
            version: Version::parse(version).unwrap(),
            date: "2026-12-20".into(),
            sections: vec![],
        }
    }

    fn found(a: &mut TestApp, versions: &[&str]) {
        let newer = versions.iter().map(|v| release(v)).collect();
        let _ = a.update(Message::UpdatesChecked(Ok(newer)));
    }

    fn failed(a: &mut TestApp) {
        let _ = a.update(Message::UpdatesChecked(Err("offline".into())));
    }

    fn announced(a: &TestApp) -> Option<String> {
        a.updates.notice().map(|r| r.version.to_string())
    }

    #[test]
    fn a_newer_version_is_announced() {
        let mut a = app_with(vec![]);
        assert_eq!(announced(&a), None);
        found(&mut a, &["9.1.0", "9.0.0"]);
        assert_eq!(announced(&a), Some("9.1.0".into()));
        assert_eq!(a.updates.outcome, None);
    }

    #[test]
    fn the_check_at_start_is_silent_about_failures() {
        let mut a = app_with(vec![]);
        failed(&mut a);
        assert_eq!((&a.updates.outcome, &a.notice), (&None, &None));
        found(&mut a, &[]);
        assert_eq!((announced(&a), &a.updates.outcome), (None, &None));
    }

    #[test]
    fn a_check_on_request_says_what_came_of_it() {
        let mut a = app_with(vec![]);
        let _ = a.update(Message::CheckUpdates);
        assert!(a.updates.checking);
        failed(&mut a);
        assert!(!a.updates.checking);
        assert_eq!(
            a.updates.outcome,
            Some(CheckOutcome::Failed("offline".into()))
        );
        let _ = a.update(Message::CheckUpdates);
        assert_eq!(a.updates.outcome, None, "the old outcome is gone");
        found(&mut a, &[]);
        assert_eq!(a.updates.outcome, Some(CheckOutcome::UpToDate));
        let _ = a.update(Message::CheckUpdates);
        found(&mut a, &["9.0.0"]);
        assert_eq!(a.updates.outcome, None);
        assert_eq!(announced(&a), Some("9.0.0".into()));
    }

    #[test]
    fn a_failed_check_keeps_the_version_found_before() {
        let mut a = app_with(vec![]);
        found(&mut a, &["9.0.0"]);
        let _ = a.update(Message::CheckUpdates);
        failed(&mut a);
        assert_eq!(announced(&a), Some("9.0.0".into()));
    }

    #[test]
    fn a_closed_notice_stays_closed_until_a_newer_version() {
        let mut a = app_with(vec![]);
        found(&mut a, &["9.0.0"]);
        let _ = a.update(Message::UpdateNotes);
        assert!(a.updates.notes_open);
        let _ = a.update(Message::DismissUpdate);
        assert_eq!(announced(&a), None);
        assert!(!a.updates.notes_open);
        // As after a restart: the choice is read from the settings file.
        a.updates = Updates::new();
        a.settings = Settings::load(&a.settings_path).unwrap();
        found(&mut a, &["9.0.0"]);
        assert_eq!(announced(&a), None);
        found(&mut a, &["9.0.1", "9.0.0"]);
        assert_eq!(announced(&a), Some("9.0.1".into()));
    }

    #[test]
    fn a_check_on_request_brings_a_closed_notice_back() {
        let mut a = app_with(vec![]);
        found(&mut a, &["9.0.0"]);
        let _ = a.update(Message::DismissUpdate);
        let _ = a.update(Message::CheckUpdates);
        found(&mut a, &["9.0.0"]);
        assert_eq!(announced(&a), Some("9.0.0".into()));
    }

    #[test]
    fn unreadable_settings_still_let_the_notice_be_closed() {
        let mut a = app_with(vec![]);
        a.settings_error = Some("broken".into());
        found(&mut a, &["9.0.0"]);
        let _ = a.update(Message::DismissUpdate);
        assert_eq!(announced(&a), None);
    }

    #[test]
    fn without_a_browser_the_address_is_shown() {
        let mut a = app_with(vec![]);
        let _ = a.update(Message::ReleaseOpened(Err("https://x/v9".into())));
        assert!(a.notice.as_ref().unwrap().contains("https://x/v9"));
        let _ = a.update(Message::ReleaseOpened(Ok(())));
    }

    #[test]
    fn background_results_do_not_clear_a_message_on_screen() {
        let mut a = app_with(vec![]);
        a.notice = Some("something failed".into());
        found(&mut a, &["9.0.0"]);
        let _ = a.update(Message::ReleaseOpened(Ok(())));
        assert!(a.notice.is_some());
    }
}
