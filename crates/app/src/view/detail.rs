//! The detail view of the selected record: value, key and headers in a
//! read-only editor, so the text can be selected and copied.

use iced::widget::text::Wrapping;
use iced::widget::{button, column, container, row, space, text, text_editor};
use iced::{Alignment, Element, Font, Length};
use kafka_explorer_core::Decoded;

use super::json_highlight::{self, JsonHighlighter};
use crate::app::Message;
use crate::state::{DetailTab, Reading};
use crate::{format, strings};

const TEXT_SIZE: f32 = 13.0;

pub fn view(r: &Reading) -> Element<'_, Message> {
    let Some(record) = r.selected_record() else {
        return container(text(strings::NO_RECORD_SELECTED).style(text::secondary))
            .center(Length::Fill)
            .into();
    };
    let tab = |label: &'static str, which: DetailTab| {
        button(text(label).size(TEXT_SIZE))
            .on_press(Message::DetailTab(which))
            .style(if r.tab == which {
                button::primary
            } else {
                button::secondary
            })
    };
    let top = row![
        tab(strings::TAB_VALUE, DetailTab::Value),
        tab(strings::TAB_KEY, DetailTab::Key),
        tab(strings::TAB_HEADERS, DetailTab::Headers),
        button(text(strings::COPY_ALL).size(TEXT_SIZE))
            .on_press(Message::CopyDetail)
            .style(button::secondary),
        space::horizontal(),
        text(format!(
            "{} {} · {} {} · {}",
            strings::COL_PARTITION,
            record.partition,
            strings::COL_OFFSET,
            record.offset,
            format::timestamp(record.timestamp_ms)
        ))
        .size(TEXT_SIZE)
        .style(text::secondary),
    ]
    .spacing(6)
    .align_y(Alignment::Center);

    let mut body = column![top].spacing(6);
    if r.detail_cut {
        body = body.push(
            text(strings::DETAIL_TRUNCATED)
                .size(TEXT_SIZE)
                .style(text::warning),
        );
    }
    if r.tab == DetailTab::Headers {
        if record.headers.is_empty() {
            return body
                .push(text(strings::NO_HEADERS).style(text::secondary))
                .into();
        }
        body = body.push(
            text(crate::state::reading::headers_title(&record.headers))
                .font(Font::MONOSPACE)
                .size(TEXT_SIZE)
                .wrapping(Wrapping::None)
                .style(text::secondary),
        );
    }
    let editor = text_editor(&r.detail)
        .on_action(Message::DetailAction)
        .font(Font::MONOSPACE)
        .size(TEXT_SIZE)
        .height(Length::Fill);
    let editor: Element<'_, Message> =
        if r.tab == DetailTab::Value && matches!(record.value, Decoded::Json(_)) {
            editor
                .highlight_with::<JsonHighlighter>((), json_highlight::format)
                .into()
        } else {
            editor.into()
        };
    body.push(editor).into()
}
