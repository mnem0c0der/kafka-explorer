// Release builds on Windows open no console window next to the app's.
#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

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
    // Before the first frame only the settings are read; schemas load and
    // updates are looked for in the background.
    let schemas = app.load_schemas();
    let updates = app.check_updates_at_start();
    #[cfg(debug_assertions)]
    let script = dev::script_task();
    #[cfg(not(debug_assertions))]
    let script = Task::none();
    (app, Task::batch([schemas, updates, script]))
}

/// The window's icon (Windows and Linux; macOS takes the bundle's): 64×64
/// RGBA pixels drawn from `assets/icon.svg`.
fn window_icon() -> Option<iced::window::Icon> {
    const SIZE: u32 = 64;
    let rgba = include_bytes!("../../../assets/icon-64.rgba");
    iced::window::icon::from_rgba(rgba.to_vec(), SIZE, SIZE).ok()
}

fn main() -> iced::Result {
    // No `.theme(..)` in release: Iced then follows the system appearance.
    let app = iced::application(boot, App::update, App::view)
        .title(strings::APP_TITLE)
        .subscription(App::subscription)
        .window(iced::window::Settings {
            size: iced::Size::new(INITIAL_WINDOW_WIDTH, INITIAL_WINDOW_HEIGHT),
            icon: window_icon(),
            ..iced::window::Settings::default()
        });
    // Debug builds only: `KAFKA_EXPLORER_DEV_THEME` may force a theme for
    // captures; unset, `dev::theme` returns `None`, which keeps the system's.
    #[cfg(debug_assertions)]
    let app = app.theme(dev::theme);
    app.run()
}
