//! The detail view of the selected record: a JSON-shaped value as a tree of
//! fields or as text; value, key and headers as text in a read-only editor,
//! so it can be selected and copied, a page at a time.

use iced::widget::text::Wrapping;
use iced::widget::{button, column, container, row, space, text, text_editor};
use iced::{Alignment, Element, Font, Length};
use kafka_explorer_core::Decoded;

use super::json_highlight::{self, JsonHighlighter};
use crate::app::Message;
use crate::state::{DetailMode, DetailTab, Reading};
use crate::{format, strings, view};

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
            .style(crate::view::action),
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
    // The switch only where there is a tree to switch to.
    if r.tab == DetailTab::Value && r.tree.is_some() {
        body = body.push(mode_bar(r));
    }
    if let (DetailMode::Tree, Some(tree)) = (r.detail_mode(), &r.tree) {
        // The same thin outline as the lists; the padding keeps the rows and
        // the scrollbar clear of its rounded corners.
        return body
            .push(
                container(view::tree::view(tree, r.tree_scroll_y))
                    .padding(4)
                    .style(view::list_outline)
                    .height(Length::Fill),
            )
            .into();
    }
    if r.tab == DetailTab::Headers {
        if record.headers.is_empty() {
            return body
                .push(text(strings::NO_HEADERS).style(text::secondary))
                .into();
        }
        body = body.push(
            text(crate::state::pager::headers_title(&record.headers))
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
        .height(Length::Fill)
        .style(view::detail_editor);
    let editor: Element<'_, Message> =
        if r.tab == DetailTab::Value && matches!(record.value, Decoded::Json(_)) {
            editor
                .highlight_with::<JsonHighlighter>((), json_highlight::format)
                .into()
        } else {
            editor.into()
        };
    body = body.push(editor);
    if r.page_index > 0 || r.page_has_more {
        body = body.push(pager_bar(r));
    }
    body.into()
}

/// «Дерево» / «Текст», and in the tree «Развернуть всё» / «Свернуть всё».
fn mode_bar(r: &Reading) -> Element<'_, Message> {
    let mode = r.detail_mode();
    let choice = |label: &'static str, which: DetailMode| {
        button(text(label).size(TEXT_SIZE))
            .on_press(Message::DetailMode(which))
            .style(if mode == which {
                button::primary
            } else {
                button::secondary
            })
            .padding([2, 10])
    };
    let mut bar = row![
        choice(strings::MODE_TREE, DetailMode::Tree),
        choice(strings::MODE_TEXT, DetailMode::Text),
    ]
    .spacing(2)
    .align_y(Alignment::Center);
    if mode == DetailMode::Tree {
        let action = |label: &'static str, message: Message| {
            button(text(label).size(TEXT_SIZE))
                .on_press(message)
                .style(button::text)
                .padding([2, 8])
        };
        bar = bar
            .push(space().width(12))
            .push(action(strings::EXPAND_ALL, Message::TreeExpandAll))
            .push(action(strings::COLLAPSE_ALL, Message::TreeCollapseAll));
    }
    bar.into()
}

/// «‹ Назад», the page number, «Дальше ›»; shown only for a text of several pages.
fn pager_bar(r: &Reading) -> Element<'_, Message> {
    let index = r.page_index;
    row![
        button(text(strings::PAGE_PREV).size(TEXT_SIZE))
            .on_press_maybe(index.checked_sub(1).map(Message::DetailPage))
            .style(crate::view::action)
            .padding([2, 10]),
        text(strings::page_number(index + 1)).size(TEXT_SIZE),
        button(text(strings::PAGE_NEXT).size(TEXT_SIZE))
            .on_press_maybe(r.page_has_more.then_some(Message::DetailPage(index + 1)))
            .style(crate::view::action)
            .padding([2, 10]),
    ]
    .spacing(10)
    .align_y(Alignment::Center)
    .into()
}
