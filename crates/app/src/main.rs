mod app;
#[cfg(debug_assertions)]
mod dev;
mod format;
mod state;
mod strings;
mod view;
mod virtual_list;

use std::path::PathBuf;

use app::{App, Message};
use iced::Task;
use kafka_explorer_core::{Settings, default_store};
use state::layout::{INITIAL_WINDOW_HEIGHT, INITIAL_WINDOW_WIDTH};

/// When set and non-empty, the settings file to use instead of the default one.
const SETTINGS_ENV: &str = "KAFKA_EXPLORER_SETTINGS";

fn boot() -> (App, Task<Message>) {
    let (path, path_error) = match std::env::var_os(SETTINGS_ENV) {
        Some(p) if !p.is_empty() => (PathBuf::from(p), None),
        _ => match Settings::default_path() {
            Ok(p) => (p, None),
            Err(e) => (PathBuf::new(), Some(e.to_string())),
        },
    };
    let mut app = App::new(path, default_store());
    if path_error.is_some() {
        // Without a settings path nothing may be saved; `settings_error` blocks it.
        app.settings_error = path_error;
    }
    // Before the first frame only the settings are read; schemas load in the background.
    let schemas = app.load_schemas();
    #[cfg(debug_assertions)]
    let script = dev::script_task();
    #[cfg(not(debug_assertions))]
    let script = Task::none();
    (app, Task::batch([schemas, script]))
}

fn main() -> iced::Result {
    // No `.theme(..)` in release: Iced then follows the system appearance.
    let app = iced::application(boot, App::update, App::view)
        .title(strings::APP_TITLE)
        .subscription(App::subscription)
        .window_size((INITIAL_WINDOW_WIDTH, INITIAL_WINDOW_HEIGHT));
    // Debug builds only: `KAFKA_EXPLORER_DEV_THEME` may force a theme for
    // captures; unset, `dev::theme` returns `None`, which keeps the system's.
    #[cfg(debug_assertions)]
    let app = app.theme(dev::theme);
    app.run()
}
