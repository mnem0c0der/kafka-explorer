//! Drawing code. State lives in `crate::state` and `crate::app`.

pub mod chart;
pub mod charts;
pub mod detail;
pub mod groups;
mod json_highlight;
pub mod messages;
pub mod overview;
pub mod profile_form;
pub mod sidebar;
pub mod tree;
pub mod updates;

use iced::widget::{button, container, mouse_area, rule, text, text_editor};
use iced::{Element, Length, Theme, mouse};

use crate::app::Message;
use crate::state::columns::COLUMN_GAP;
use crate::state::layout::DIVIDER_GRIP;

/// A thin, rounded outline in the theme's own border shade (the one Iced's
/// bordered boxes use), without a fill: the list's rows keep their colours.
pub fn list_outline(theme: &Theme) -> container::Style {
    container::Style {
        border: iced::Border {
            color: theme.extended_palette().background.weak.color,
            width: 1.0,
            radius: 5.0.into(),
        },
        ..container::Style::default()
    }
}

/// The message text in the detail view: the same thin rounded outline as the
/// lists, also under the mouse; focused (the cursor in it, e.g. to select and
/// copy), the theme's primary colour as Iced draws it.
pub fn detail_editor(theme: &Theme, status: text_editor::Status) -> text_editor::Style {
    let mut style = text_editor::default(theme, status);
    style.border.radius = 5.0.into();
    if matches!(
        status,
        text_editor::Status::Active | text_editor::Status::Hovered
    ) {
        style.border.color = theme.extended_palette().background.weak.color;
    }
    style
}

/// The line between the left column and the right side, with a grab area a
/// few pixels wide around it: drag to resize the column, double click for
/// its default width. The cursor shows the resize arrows over it.
pub fn sidebar_divider<'a>() -> Element<'a, Message> {
    mouse_area(
        container(rule::vertical(1))
            .center_x(DIVIDER_GRIP)
            .height(Length::Fill),
    )
    .on_press(Message::SidebarDragStart)
    .on_double_click(Message::SidebarReset)
    .interaction(mouse::Interaction::ResizingHorizontally)
    .into()
}

/// The separator in the message table's header that sets `column`'s width:
/// a line in the gap between two titles, grabbed anywhere in the gap.
pub fn column_grip<'a>(column: usize) -> Element<'a, Message> {
    mouse_area(
        container(rule::vertical(1))
            .center_x(COLUMN_GAP)
            .height(Length::Fill),
    )
    .on_press(Message::ColumnDragStart(column))
    .on_double_click(Message::ColumnReset(column))
    .interaction(mouse::Interaction::ResizingHorizontally)
    .into()
}

/// The faint line between two cells of a table row, under the header's
/// separator.
pub fn column_line<'a>() -> Element<'a, Message> {
    container(rule::vertical(1).style(rule::weak))
        .center_x(COLUMN_GAP)
        .height(Length::Fill)
        .into()
}

/// A full-width strip with an error message, shown above the window content.
pub fn error_bar(message: &str) -> Element<'_, Message> {
    container(text(message).size(13))
        .padding([6, 12])
        .width(Length::Fill)
        .style(container::danger)
        .into()
}

/// An action button: the theme's primary colour (the blue of "Read") while it
/// can be pressed, the neutral disabled look when it cannot. Tabs and switches
/// keep primary for the chosen option and secondary for the others, "Stop"
/// stays red, and link-like text buttons stay plain.
pub fn action(theme: &Theme, status: button::Status) -> button::Style {
    neutral_when_disabled(button::primary)(theme, status)
}

/// A button that stops or undoes something ("Stop", "Disconnect", "Cancel"):
/// red while it can be pressed, the neutral disabled look when it cannot.
pub fn stop(theme: &Theme, status: button::Status) -> button::Style {
    neutral_when_disabled(button::danger)(theme, status)
}

/// `style` while the button can be pressed; disabled, the theme's disabled
/// secondary look. Iced dims a disabled button by halving the alpha of its
/// colours, which leaves a red or blue button saturated on a dark background
/// and looking pressable; the grey of a disabled secondary button does not.
pub fn neutral_when_disabled(
    style: fn(&Theme, button::Status) -> button::Style,
) -> impl Fn(&Theme, button::Status) -> button::Style {
    move |theme, status| match status {
        button::Status::Disabled => button::secondary(theme, status),
        _ => style(theme, status),
    }
}
