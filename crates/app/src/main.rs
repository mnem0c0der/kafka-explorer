mod app;
#[cfg(debug_assertions)]
mod dev;
// Every helper here serves the reading panel (Task 15); remove once it uses them.
#[allow(dead_code)]
mod format;
mod state;
mod strings;
mod view;
mod virtual_list;

use std::path::PathBuf;

use app::{App, Message};
use iced::Task;
use kafka_explorer_core::{Settings, default_store};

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
    #[cfg(debug_assertions)]
    let task = dev::script_task();
    #[cfg(not(debug_assertions))]
    let task = Task::none();
    (app, task)
}

fn main() -> iced::Result {
    iced::application(boot, App::update, App::view)
        .title(strings::APP_TITLE)
        .window_size((1200.0, 760.0))
        .run()
}
