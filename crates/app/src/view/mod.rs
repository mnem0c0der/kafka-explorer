//! Drawing code. State lives in `crate::state` and `crate::app`.

pub mod detail;
pub mod groups;
mod json_highlight;
pub mod messages;
pub mod profile_form;
pub mod sidebar;
pub mod tree;

use iced::widget::{button, container, text};
use iced::{Element, Length, Theme};

use crate::app::Message;

/// A full-width strip with an error message, shown above the window content.
pub fn error_bar(message: &str) -> Element<'_, Message> {
    container(text(message).size(13))
        .padding([6, 12])
        .width(Length::Fill)
        .style(container::danger)
        .into()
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
