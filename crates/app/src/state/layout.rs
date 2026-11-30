//! Window layout the user controls: the width of the left column, dragged
//! by the divider between it and the right side, and kept between launches.

use iced::event::{self, Event};
use iced::{Subscription, mouse, window};
use kafka_explorer_core::Settings;

use crate::app::{App, Message};

/// The left column's width before the user drags it, and after a reset.
pub const DEFAULT_SIDEBAR_WIDTH: f32 = 260.0;
/// Narrowest the left column may get: its buttons still fit.
pub const MIN_SIDEBAR_WIDTH: f32 = 200.0;
/// Room always left for the right side: the message table's fixed columns
/// and a little of the value column still fit.
pub const MIN_RIGHT_WIDTH: f32 = 480.0;
/// What the reading controls take besides the filter field and the start
/// field (start list, "Partition" and its list, "Follow", three buttons, the
/// spacing between them and the panel's padding), measured on captures.
pub const READ_CONTROLS_WIDTH: f32 = 600.0;
/// Narrowest the filter field may get in the controls' line; below it the
/// field takes a line of its own.
pub const MIN_FILTER_WIDTH: f32 = 200.0;
/// The window's width at start; `main` opens the window with it.
pub const INITIAL_WINDOW_WIDTH: f32 = 1200.0;
pub const INITIAL_WINDOW_HEIGHT: f32 = 760.0;
/// Width of the grab area around the divider line.
pub const DIVIDER_GRIP: f32 = 7.0;

/// `width` limited to what the window allows: at least `MIN_SIDEBAR_WIDTH`,
/// and never so wide that the right side gets less than `MIN_RIGHT_WIDTH`.
/// A width that is not a number gives the default.
pub fn clamp_sidebar(width: f32, window_width: f32) -> f32 {
    let width = if width.is_finite() {
        width
    } else {
        DEFAULT_SIDEBAR_WIDTH
    };
    let max = if window_width.is_finite() {
        (window_width - MIN_RIGHT_WIDTH - DIVIDER_GRIP).max(MIN_SIDEBAR_WIDTH)
    } else {
        MIN_SIDEBAR_WIDTH
    };
    width.clamp(MIN_SIDEBAR_WIDTH, max)
}

/// Whether the filter field still gets `MIN_FILTER_WIDTH` in one line with
/// the other reading controls, given the right side's width and the width
/// the start field takes (0 when there is none).
pub fn filter_fits_in_line(right_width: f32, start_field_width: f32) -> bool {
    right_width >= READ_CONTROLS_WIDTH + start_field_width + MIN_FILTER_WIDTH
}

/// The left column's width to start with: the saved one, if any.
pub fn initial_sidebar_width(settings: &Settings) -> f32 {
    clamp_sidebar(
        settings.sidebar_width.unwrap_or(DEFAULT_SIDEBAR_WIDTH),
        INITIAL_WINDOW_WIDTH,
    )
}

/// While the divider is held, every cursor move and the button's release
/// matter wherever the cursor is, so they are listened to window-wide.
fn drag_event(event: Event, _status: event::Status, _window: window::Id) -> Option<Message> {
    match event {
        Event::Mouse(mouse::Event::CursorMoved { position }) => {
            Some(Message::SidebarDragged(position.x))
        }
        Event::Mouse(mouse::Event::ButtonReleased(mouse::Button::Left)) => {
            Some(Message::SidebarDragEnd)
        }
        _ => None,
    }
}

impl App {
    /// Window size changes always; cursor moves only while the divider or a
    /// column separator is held.
    pub fn subscription(&self) -> Subscription<Message> {
        let resize = window::resize_events()
            .map(|(_id, size)| Message::WindowResized(size.width, size.height));
        let follow = self.follow_subscription();
        let mut all = vec![resize, follow, self.monitor_subscription()];
        if self.sidebar_drag {
            all.push(event::listen_with(drag_event));
        }
        if self.column_drag.is_some() {
            all.push(event::listen_with(crate::state::columns::drag_event));
        }
        Subscription::batch(all)
    }

    /// A connected profile is open in the left column: its topic and group
    /// lists then share the column's height and scroll on their own, and the
    /// column itself does not scroll (no second scrollbar around them).
    pub(crate) fn sidebar_fills_height(&self) -> bool {
        self.clusters
            .values()
            .any(|c| c.expanded && matches!(c.connection, crate::state::Connection::Connected(_)))
    }

    /// Width the right side gets: the window less the column and the divider.
    pub(crate) fn right_width(&self) -> f32 {
        (self.window_width - self.sidebar_width - DIVIDER_GRIP).max(0.0)
    }

    pub(crate) fn sidebar_drag_start(&mut self) {
        self.sidebar_drag = true;
    }

    /// The cursor is at `x` (window coordinates) with the divider held; the
    /// column ends where the divider's middle is.
    pub(crate) fn sidebar_dragged(&mut self, x: f32) {
        if self.sidebar_drag {
            self.sidebar_width = clamp_sidebar(x - DIVIDER_GRIP / 2.0, self.window_width);
        }
    }

    pub(crate) fn sidebar_drag_end(&mut self) {
        if std::mem::take(&mut self.sidebar_drag) {
            self.remember_sidebar_width();
        }
    }

    /// Double click on the divider: back to the default width.
    pub(crate) fn sidebar_reset(&mut self) {
        self.sidebar_drag = false;
        self.sidebar_width = clamp_sidebar(DEFAULT_SIDEBAR_WIDTH, self.window_width);
        self.remember_sidebar_width();
    }

    /// A narrower window narrows the column for now; the saved width stays,
    /// so a wider window later does not need a new drag.
    pub(crate) fn window_resized(&mut self, width: f32, height: f32) {
        self.window_width = width;
        self.window_height = height;
        self.sidebar_width = clamp_sidebar(self.sidebar_width, width);
    }

    /// Saves the current width, rounded to a whole pixel. A layout preference
    /// is not worth a notice: when the settings cannot be written (or were
    /// unreadable at start, so writing is refused) the width just stays for
    /// this session.
    fn remember_sidebar_width(&mut self) {
        let width = self.sidebar_width.round();
        if self.settings.sidebar_width == Some(width) {
            return;
        }
        let settings = Settings {
            sidebar_width: Some(width),
            ..self.settings.clone()
        };
        let _ = self.save_settings(settings);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::app::test_support::*;

    fn saved_width(a: &App) -> Option<f32> {
        Settings::load(&a.settings_path).unwrap().sidebar_width
    }

    #[test]
    fn clamp_keeps_the_column_and_the_right_side_usable() {
        assert_eq!(clamp_sidebar(420.0, 1200.0), 420.0);
        assert_eq!(clamp_sidebar(50.0, 1200.0), MIN_SIDEBAR_WIDTH);
        assert_eq!(
            clamp_sidebar(5_000.0, 1200.0),
            1200.0 - MIN_RIGHT_WIDTH - DIVIDER_GRIP
        );
        // A window too small for both: the column keeps its minimum.
        assert_eq!(clamp_sidebar(400.0, 300.0), MIN_SIDEBAR_WIDTH);
        assert_eq!(clamp_sidebar(f32::NAN, 1200.0), DEFAULT_SIDEBAR_WIDTH);
        assert_eq!(clamp_sidebar(f32::INFINITY, 1200.0), DEFAULT_SIDEBAR_WIDTH);
        assert_eq!(clamp_sidebar(400.0, f32::NAN), MIN_SIDEBAR_WIDTH);
    }

    #[test]
    fn starts_with_the_default_width_and_nothing_saved() {
        let a = app_with(vec![plain("local")]);
        assert_eq!(a.sidebar_width, DEFAULT_SIDEBAR_WIDTH);
        assert_eq!(saved_width(&a), None);
    }

    #[test]
    fn dragging_sets_the_width_and_release_saves_it() {
        let mut a = app_with(vec![plain("local")]);
        let _ = a.update(Message::SidebarDragStart);
        let _ = a.update(Message::SidebarDragged(400.0));
        let _ = a.update(Message::SidebarDragged(420.0 + DIVIDER_GRIP / 2.0));
        assert_eq!(a.sidebar_width, 420.0);
        assert_eq!(saved_width(&a), None, "nothing is written while dragging");
        let _ = a.update(Message::SidebarDragEnd);
        assert!(!a.sidebar_drag);
        assert_eq!(saved_width(&a), Some(420.0));
    }

    #[test]
    fn cursor_moves_without_a_held_divider_change_nothing() {
        let mut a = app_with(vec![plain("local")]);
        let _ = a.update(Message::SidebarDragged(600.0));
        let _ = a.update(Message::SidebarDragEnd);
        assert_eq!(a.sidebar_width, DEFAULT_SIDEBAR_WIDTH);
        assert_eq!(saved_width(&a), None);
    }

    #[test]
    fn dragging_stops_at_the_limits() {
        let mut a = app_with(vec![plain("local")]);
        let _ = a.update(Message::SidebarDragStart);
        let _ = a.update(Message::SidebarDragged(10.0));
        assert_eq!(a.sidebar_width, MIN_SIDEBAR_WIDTH);
        let _ = a.update(Message::SidebarDragged(5_000.0));
        assert_eq!(
            a.sidebar_width,
            INITIAL_WINDOW_WIDTH - MIN_RIGHT_WIDTH - DIVIDER_GRIP
        );
    }

    #[test]
    fn saved_width_is_used_at_the_next_start() {
        let mut a = app_with(vec![plain("local")]);
        let _ = a.update(Message::SidebarDragStart);
        let _ = a.update(Message::SidebarDragged(350.0 + DIVIDER_GRIP / 2.0));
        let _ = a.update(Message::SidebarDragEnd);
        let again = App::new(a.settings_path.clone(), a.secrets.clone());
        assert_eq!(again.sidebar_width, 350.0);
        // Profiles and everything else in the file survive the width's save.
        assert_eq!(again.settings.profiles.len(), 1);
    }

    #[test]
    fn a_narrower_window_narrows_the_column_but_keeps_the_saved_width() {
        let mut a = app_with(vec![plain("local")]);
        let _ = a.update(Message::SidebarDragStart);
        let _ = a.update(Message::SidebarDragged(700.0 + DIVIDER_GRIP / 2.0));
        let _ = a.update(Message::SidebarDragEnd);
        let _ = a.update(Message::WindowResized(800.0, 600.0));
        assert_eq!(a.sidebar_width, 800.0 - MIN_RIGHT_WIDTH - DIVIDER_GRIP);
        assert_eq!(saved_width(&a), Some(700.0));
    }

    #[test]
    fn double_click_restores_the_default_and_saves_it() {
        let mut a = app_with(vec![plain("local")]);
        let _ = a.update(Message::SidebarDragStart);
        let _ = a.update(Message::SidebarDragged(500.0));
        let _ = a.update(Message::SidebarDragEnd);
        let _ = a.update(Message::SidebarReset);
        assert_eq!(a.sidebar_width, DEFAULT_SIDEBAR_WIDTH);
        assert_eq!(saved_width(&a), Some(DEFAULT_SIDEBAR_WIDTH));
    }

    #[test]
    fn unreadable_settings_are_not_overwritten_by_a_drag() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("settings.toml");
        std::fs::write(&path, "profiles = [[[").unwrap();
        let mut a = App::new(
            path.clone(),
            std::sync::Arc::new(kafka_explorer_core::MemoryStore::default()),
        );
        let _ = a.update(Message::SidebarDragStart);
        let _ = a.update(Message::SidebarDragged(400.0));
        let _ = a.update(Message::SidebarDragEnd);
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "profiles = [[[");
        assert!(a.notice.is_none(), "a layout preference raises no notice");
        assert!(
            a.sidebar_width > DEFAULT_SIDEBAR_WIDTH,
            "the width still applies for this session"
        );
    }

    #[test]
    fn filter_moves_to_its_own_line_when_the_right_side_is_narrow() {
        let mut a = app_with(vec![plain("local")]);
        // Default layout, "Last N" (an 80 px field plus spacing): one line.
        assert!(filter_fits_in_line(a.right_width(), 88.0));
        // The widest start field (time) does not fit at the default width.
        assert!(!filter_fits_in_line(a.right_width(), 198.0));
        let _ = a.update(Message::SidebarDragStart);
        let _ = a.update(Message::SidebarDragged(520.0 + DIVIDER_GRIP / 2.0));
        assert_eq!(a.right_width(), INITIAL_WINDOW_WIDTH - 520.0 - DIVIDER_GRIP);
        assert!(!filter_fits_in_line(a.right_width(), 88.0));
        assert!(!filter_fits_in_line(a.right_width(), 0.0));
    }

    #[test]
    fn only_an_open_connected_profile_makes_the_lists_fill_the_column() {
        let mut a = app_with(vec![plain("a"), plain("b")]);
        assert!(!a.sidebar_fills_height(), "nothing connected");
        let _ = a.update(Message::ToggleProfile("a".into()));
        assert!(!a.sidebar_fills_height(), "open, but not connected");

        let mut c = connected_app("local");
        assert!(!c.sidebar_fills_height(), "connected, but closed");
        let _ = c.update(Message::ToggleProfile("local".into()));
        assert!(c.sidebar_fills_height());
        let _ = c.update(Message::ToggleProfile("local".into()));
        assert!(!c.sidebar_fills_height(), "closed again");
    }

    #[test]
    fn window_height_follows_resizes() {
        let mut a = app_with(vec![plain("local")]);
        assert_eq!(a.window_height, INITIAL_WINDOW_HEIGHT);
        let _ = a.update(Message::WindowResized(1000.0, 900.0));
        assert_eq!((a.window_width, a.window_height), (1000.0, 900.0));
    }

    #[test]
    fn layout_messages_print_in_debug() {
        assert_eq!(
            format!("{:?}", Message::SidebarDragged(1.0)),
            "SidebarDragged(1.0)"
        );
        assert_eq!(
            format!("{:?}", Message::WindowResized(2.0, 3.0)),
            "WindowResized(2.0, 3.0)"
        );
    }
}
