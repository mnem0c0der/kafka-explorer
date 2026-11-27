//! Widths of the message table's columns, which the user drags by the
//! separators in the table's header and which are kept between launches.
//! «Значение» has no width of its own: it takes what the others leave.

use iced::event::{self, Event};
use iced::{mouse, window};
use kafka_explorer_core::Settings;

use crate::app::{App, Message};

/// The columns with a width of their own, left to right; «Значение» sits
/// between `KEY` and `SIZE`.
pub const PARTITION: usize = 0;
pub const OFFSET: usize = 1;
pub const TIME: usize = 2;
pub const KEY: usize = 3;
pub const SIZE: usize = 4;
pub const COLUMNS: usize = 5;

/// Widths before the user drags anything, and after a double click.
pub const DEFAULT_COLUMN_WIDTHS: [f32; COLUMNS] = [48.0, 84.0, 176.0, 150.0, 72.0];
/// Narrowest a column may get: two or three characters of it still show.
pub const MIN_COLUMN_WIDTH: f32 = 36.0;
/// Widest a saved width is taken as; anything wider in the file is cut to it.
pub const MAX_COLUMN_WIDTH: f32 = 1200.0;
/// Room a drag always leaves for «Значение».
pub const MIN_VALUE_WIDTH: f32 = 120.0;
/// The gap between two columns; its separator is grabbed there.
pub const COLUMN_GAP: f32 = 8.0;
/// What the right side spends around the columns: its padding (8 + 8), the
/// table's outline with its padding ((1 + 4) * 2), the row's padding (6 + 6)
/// and the scrollbar (12).
pub const TABLE_CHROME: f32 = 16.0 + 10.0 + 12.0 + 12.0;

/// A separator held in the table's header.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ColumnDrag {
    /// The column whose width the separator sets.
    pub column: usize,
    /// The cursor's x at the first move and the column's width then: the
    /// width follows the cursor from there.
    pub anchor: Option<(f32, f32)>,
}

/// The widths to start with: the saved ones when there are as many as
/// columns and all are numbers, the defaults otherwise.
pub fn initial_column_widths(settings: &Settings) -> [f32; COLUMNS] {
    let Some(saved) = settings.column_widths.as_deref() else {
        return DEFAULT_COLUMN_WIDTHS;
    };
    let Ok(saved) = <[f32; COLUMNS]>::try_from(saved) else {
        return DEFAULT_COLUMN_WIDTHS;
    };
    if saved.iter().any(|w| !w.is_finite()) {
        return DEFAULT_COLUMN_WIDTHS;
    }
    saved.map(|w| w.clamp(MIN_COLUMN_WIDTH, MAX_COLUMN_WIDTH))
}

/// While a separator is held, every cursor move and the button's release
/// matter wherever the cursor is, so they are listened to window-wide.
pub(crate) fn drag_event(
    event: Event,
    _status: event::Status,
    _window: window::Id,
) -> Option<Message> {
    match event {
        Event::Mouse(mouse::Event::CursorMoved { position }) => {
            Some(Message::ColumnDragged(position.x))
        }
        Event::Mouse(mouse::Event::ButtonReleased(mouse::Button::Left)) => {
            Some(Message::ColumnDragEnd)
        }
        _ => None,
    }
}

impl App {
    /// Widest `column` may get now: the others and «Значение» at its minimum
    /// still fit in the right side. Never below `MIN_COLUMN_WIDTH`.
    pub(crate) fn max_column_width(&self, column: usize) -> f32 {
        let others: f32 = (0..COLUMNS)
            .filter(|&i| i != column)
            .map(|i| self.column_widths[i])
            .sum();
        let room = self.right_width() - TABLE_CHROME - COLUMNS as f32 * COLUMN_GAP;
        (room - MIN_VALUE_WIDTH - others).clamp(MIN_COLUMN_WIDTH, MAX_COLUMN_WIDTH)
    }

    pub(crate) fn column_drag_start(&mut self, column: usize) {
        if column < COLUMNS {
            self.column_drag = Some(ColumnDrag {
                column,
                anchor: None,
            });
        }
    }

    /// The cursor is at `x` (window coordinates) with a separator held. The
    /// separator left of «Размер» is that column's left edge, so moving it
    /// right narrows the column.
    pub(crate) fn column_dragged(&mut self, x: f32) {
        let Some(drag) = self.column_drag.as_mut() else {
            return;
        };
        let column = drag.column;
        let (anchor_x, anchor_width) = *drag.anchor.get_or_insert((x, self.column_widths[column]));
        let delta = if column == SIZE {
            anchor_x - x
        } else {
            x - anchor_x
        };
        let max = self.max_column_width(column);
        self.column_widths[column] = (anchor_width + delta).clamp(MIN_COLUMN_WIDTH, max);
    }

    pub(crate) fn column_drag_end(&mut self) {
        if self.column_drag.take().is_some() {
            self.remember_column_widths();
        }
    }

    /// Double click on a separator: that column's default width again.
    pub(crate) fn column_reset(&mut self, column: usize) {
        self.column_drag = None;
        if column < COLUMNS {
            self.column_widths[column] = DEFAULT_COLUMN_WIDTHS[column];
            self.remember_column_widths();
        }
    }

    /// Saves the widths rounded to whole pixels; as with the left column, a
    /// failed write raises no notice and the widths stay for this session.
    fn remember_column_widths(&mut self) {
        let widths: Vec<f32> = self.column_widths.iter().map(|w| w.round()).collect();
        if self.settings.column_widths.as_ref() == Some(&widths) {
            return;
        }
        let settings = Settings {
            column_widths: Some(widths),
            ..self.settings.clone()
        };
        let _ = self.save_settings(settings);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::app::test_support::*;

    fn saved(a: &App) -> Option<Vec<f32>> {
        Settings::load(&a.settings_path).unwrap().column_widths
    }

    fn drag(a: &mut App, column: usize, from: f32, to: f32) {
        let _ = a.update(Message::ColumnDragStart(column));
        let _ = a.update(Message::ColumnDragged(from));
        let _ = a.update(Message::ColumnDragged(to));
        let _ = a.update(Message::ColumnDragEnd);
    }

    #[test]
    fn starts_with_the_default_widths_and_nothing_saved() {
        let a = app_with(vec![plain("local")]);
        assert_eq!(a.column_widths, DEFAULT_COLUMN_WIDTHS);
        assert_eq!(saved(&a), None);
    }

    #[test]
    fn dragging_follows_the_cursor_and_release_saves() {
        let mut a = app_with(vec![plain("local")]);
        let _ = a.update(Message::ColumnDragStart(KEY));
        let _ = a.update(Message::ColumnDragged(700.0));
        let _ = a.update(Message::ColumnDragged(760.0));
        assert_eq!(a.column_widths[KEY], 210.0);
        assert_eq!(saved(&a), None, "nothing is written while dragging");
        let _ = a.update(Message::ColumnDragEnd);
        assert!(a.column_drag.is_none());
        let mut expected = DEFAULT_COLUMN_WIDTHS.to_vec();
        expected[KEY] = 210.0;
        assert_eq!(saved(&a), Some(expected));
    }

    #[test]
    fn the_separator_left_of_size_widens_it_when_moved_left() {
        let mut a = app_with(vec![plain("local")]);
        drag(&mut a, SIZE, 900.0, 860.0);
        assert_eq!(a.column_widths[SIZE], DEFAULT_COLUMN_WIDTHS[SIZE] + 40.0);
        drag(&mut a, SIZE, 900.0, 960.0);
        assert_eq!(a.column_widths[SIZE], DEFAULT_COLUMN_WIDTHS[SIZE] - 20.0);
    }

    #[test]
    fn a_column_stays_wider_than_the_minimum() {
        let mut a = app_with(vec![plain("local")]);
        drag(&mut a, TIME, 500.0, 0.0);
        assert_eq!(a.column_widths[TIME], MIN_COLUMN_WIDTH);
    }

    #[test]
    fn a_column_always_leaves_room_for_the_value() {
        let mut a = app_with(vec![plain("local")]);
        drag(&mut a, KEY, 500.0, 5_000.0);
        let others: f32 = DEFAULT_COLUMN_WIDTHS.iter().sum::<f32>() - DEFAULT_COLUMN_WIDTHS[KEY];
        let value = a.right_width()
            - TABLE_CHROME
            - COLUMNS as f32 * COLUMN_GAP
            - others
            - a.column_widths[KEY];
        assert_eq!(value, MIN_VALUE_WIDTH);
    }

    #[test]
    fn only_the_held_column_changes() {
        let mut a = app_with(vec![plain("local")]);
        drag(&mut a, OFFSET, 300.0, 330.0);
        for i in (0..COLUMNS).filter(|&i| i != OFFSET) {
            assert_eq!(a.column_widths[i], DEFAULT_COLUMN_WIDTHS[i]);
        }
        assert_eq!(
            a.column_widths[OFFSET],
            DEFAULT_COLUMN_WIDTHS[OFFSET] + 30.0
        );
    }

    #[test]
    fn cursor_moves_without_a_held_separator_change_nothing() {
        let mut a = app_with(vec![plain("local")]);
        let _ = a.update(Message::ColumnDragged(600.0));
        let _ = a.update(Message::ColumnDragged(900.0));
        let _ = a.update(Message::ColumnDragEnd);
        assert_eq!(a.column_widths, DEFAULT_COLUMN_WIDTHS);
        assert_eq!(saved(&a), None);
    }

    #[test]
    fn a_column_drag_leaves_the_left_column_alone() {
        let mut a = app_with(vec![plain("local")]);
        let sidebar = a.sidebar_width;
        drag(&mut a, PARTITION, 400.0, 450.0);
        assert_eq!(a.sidebar_width, sidebar);
        assert_eq!(
            a.column_widths[PARTITION],
            DEFAULT_COLUMN_WIDTHS[PARTITION] + 50.0
        );
    }

    #[test]
    fn double_click_restores_that_column_only() {
        let mut a = app_with(vec![plain("local")]);
        drag(&mut a, TIME, 500.0, 540.0);
        drag(&mut a, KEY, 700.0, 760.0);
        // A double click starts a drag with its first press.
        let _ = a.update(Message::ColumnDragStart(KEY));
        let _ = a.update(Message::ColumnReset(KEY));
        assert!(a.column_drag.is_none());
        assert_eq!(a.column_widths[KEY], DEFAULT_COLUMN_WIDTHS[KEY]);
        assert_eq!(a.column_widths[TIME], DEFAULT_COLUMN_WIDTHS[TIME] + 40.0);
        assert_eq!(saved(&a).unwrap()[KEY], DEFAULT_COLUMN_WIDTHS[KEY]);
    }

    #[test]
    fn saved_widths_are_used_at_the_next_start() {
        let mut a = app_with(vec![plain("local")]);
        drag(&mut a, KEY, 700.0, 750.5);
        let again = App::new(a.settings_path.clone(), a.secrets.clone());
        assert_eq!(again.column_widths[KEY], 201.0, "saved rounded");
        assert_eq!(again.settings.profiles.len(), 1);
    }

    #[test]
    fn odd_saved_widths_fall_back_or_are_limited() {
        let with = |widths: Vec<f32>| Settings {
            column_widths: Some(widths),
            ..Settings::default()
        };
        assert_eq!(
            initial_column_widths(&with(vec![60.0, 90.0])),
            DEFAULT_COLUMN_WIDTHS,
            "a different number of columns"
        );
        assert_eq!(
            initial_column_widths(&with(vec![60.0, f32::NAN, 1.0, 1.0, 1.0])),
            DEFAULT_COLUMN_WIDTHS
        );
        assert_eq!(
            initial_column_widths(&with(vec![1.0, 90.0, 9_999.0, 200.0, 80.0])),
            [MIN_COLUMN_WIDTH, 90.0, MAX_COLUMN_WIDTH, 200.0, 80.0]
        );
    }

    #[test]
    fn unreadable_settings_are_not_overwritten_by_a_column_drag() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("settings.toml");
        std::fs::write(&path, "profiles = [[[").unwrap();
        let mut a = App::new(
            path.clone(),
            std::sync::Arc::new(kafka_explorer_core::MemoryStore::default()),
        );
        drag(&mut a, KEY, 700.0, 760.0);
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "profiles = [[[");
        assert!(a.notice.is_none());
        assert_eq!(a.column_widths[KEY], DEFAULT_COLUMN_WIDTHS[KEY] + 60.0);
    }

    #[test]
    fn column_messages_print_in_debug() {
        assert_eq!(
            format!("{:?}", Message::ColumnDragStart(3)),
            "ColumnDragStart(3)"
        );
        assert_eq!(
            format!("{:?}", Message::ColumnDragged(1.5)),
            "ColumnDragged(1.5)"
        );
        assert_eq!(format!("{:?}", Message::ColumnReset(4)), "ColumnReset(4)");
        assert!(Message::ColumnDragged(1.0).is_background());
        assert!(Message::ColumnDragEnd.is_background());
        assert!(!Message::ColumnDragStart(0).is_background());
    }
}
