//! Drawing code. State lives in `crate::state` and `crate::app`.

pub mod detail;
pub mod groups;
mod json_highlight;
pub mod messages;
pub mod profile_form;
pub mod sidebar;
pub mod tree;

use iced::widget::{container, text};
use iced::{Element, Length};

use crate::app::Message;

/// A full-width strip with an error message, shown above the window content.
pub fn error_bar(message: &str) -> Element<'_, Message> {
    container(text(message).size(13))
        .padding([6, 12])
        .width(Length::Fill)
        .style(container::danger)
        .into()
}
