//! Right pane for a selected consumer group: its state, the total lag and
//! the virtualised table of lag per topic partition.

use iced::widget::text::Wrapping;
use iced::widget::{Id, button, column, container, responsive, row, scrollable, space, text};
use iced::{Alignment, Element, Length};
use kafka_explorer_core::{PartitionLag, total_lag};

use crate::app::{App, Message};
use crate::state::{GroupView, Load};
use crate::virtual_list::{ROW_HEIGHT, visible_range};
use crate::{format, strings};

/// The lag table's scrollable.
pub const TABLE_ID: &str = "lag-table";
const TEXT_SIZE: f32 = 13.0;
const SMALL_SIZE: f32 = 12.0;
const COL_PARTITION_W: f32 = 56.0;
const COL_NUMBER_W: f32 = 110.0;
const COL_SPACING: f32 = 8.0;
/// Width the table's scrollbar takes beside the rows; the header leaves it free.
const SCROLLBAR_W: f32 = 12.0;

pub fn view<'a>(app: &'a App, g: &'a GroupView) -> Element<'a, Message> {
    let body: Element<'a, Message> = match &g.lag {
        Load::Idle => status(
            strings::NOT_LOADED,
            strings::REFRESH,
            Message::RefreshLag,
            crate::view::action,
        ),
        Load::Loading => status(
            strings::LOADING,
            strings::CANCEL,
            Message::CancelLag,
            crate::view::stop,
        ),
        Load::Failed(e) => container(
            column![
                text(e.as_str()).style(text::danger),
                button(text(strings::RETRY)).on_press(Message::RefreshLag),
            ]
            .spacing(8)
            .align_x(Alignment::Center),
        )
        .center(Length::Fill)
        .into(),
        Load::Ready(rows) if rows.is_empty() => {
            container(text(strings::GROUP_NO_OFFSETS).style(text::secondary))
                .center(Length::Fill)
                .into()
        }
        Load::Ready(rows) => column![
            total(rows),
            header_row(),
            responsive(move |size| table(g, rows, size.height)),
        ]
        .spacing(6)
        .height(Length::Fill)
        .into(),
    };
    let body = if app.charts_open {
        crate::view::charts::view(app)
    } else {
        body
    };
    column![header(app, g), body]
        .spacing(10)
        .padding(8)
        .height(Length::Fill)
        .into()
}

/// A centred status line with the button that acts on it.
fn status<'a>(
    line: &'a str,
    label: &'a str,
    on_press: Message,
    style: fn(&iced::Theme, button::Status) -> button::Style,
) -> Element<'a, Message> {
    container(
        column![
            text(line).style(text::secondary),
            button(text(label)).on_press(on_press).style(style),
        ]
        .spacing(8)
        .align_x(Alignment::Center),
    )
    .center(Length::Fill)
    .into()
}

/// The group's name, its state and member count, and the refresh button.
fn header<'a>(app: &'a App, g: &'a GroupView) -> Element<'a, Message> {
    let mut title = column![
        container(text(g.group.as_str()).size(18).wrapping(Wrapping::None))
            .width(Length::Fill)
            .clip(true)
    ]
    .spacing(2);
    if let Some(s) = app.group_summary(g) {
        let state = if s.state.is_empty() {
            strings::NO_VALUE
        } else {
            s.state.as_str()
        };
        title = title.push(
            text(format!(
                "{} {}  ·  {} {}",
                strings::GROUP_STATE,
                state,
                strings::GROUP_MEMBERS,
                s.members
            ))
            .size(SMALL_SIZE)
            .style(text::secondary),
        );
    }
    let tabs = row![
        crate::view::charts::segment(
            strings::TAB_LAG,
            !app.charts_open,
            Message::ShowCharts(false)
        ),
        crate::view::charts::segment(
            strings::TAB_CHARTS,
            app.charts_open,
            Message::ShowCharts(true)
        ),
    ]
    .spacing(2);
    let mut line = row![title.width(Length::Fill), tabs]
        .spacing(8)
        .align_y(Alignment::Center);
    if !app.charts_open {
        line = line.push(
            button(text(strings::REFRESH).size(TEXT_SIZE))
                .style(crate::view::neutral_when_disabled(button::primary))
                .on_press_maybe((g.lag != Load::Loading).then_some(Message::RefreshLag)),
        );
    }
    line.into()
}

/// The total lag, large, with its caption.
fn total(rows: &[PartitionLag]) -> Element<'_, Message> {
    column![
        text(strings::TOTAL_LAG)
            .size(SMALL_SIZE)
            .style(text::secondary),
        text(format::thousands(total_lag(rows))).size(32),
    ]
    .into()
}

fn cell<'a>(content: String, width: impl Into<Length>, right: bool) -> Element<'a, Message> {
    let c = container(text(content).size(TEXT_SIZE).wrapping(Wrapping::None)).clip(true);
    if right {
        c.align_right(width).into()
    } else {
        c.width(width).into()
    }
}

fn header_row<'a>() -> Element<'a, Message> {
    container(
        row![
            cell(strings::COL_TOPIC.into(), Length::Fill, false),
            cell(strings::COL_PARTITION.into(), COL_PARTITION_W, true),
            cell(strings::COL_COMMITTED.into(), COL_NUMBER_W, true),
            cell(strings::COL_END.into(), COL_NUMBER_W, true),
            cell(strings::COL_LAG.into(), COL_NUMBER_W, true),
        ]
        .spacing(COL_SPACING),
    )
    .padding(iced::Padding {
        top: 4.0,
        bottom: 4.0,
        left: 6.0,
        right: 6.0 + SCROLLBAR_W,
    })
    .width(Length::Fill)
    .style(container::secondary)
    .into()
}

/// The rows near the viewport of a table `height` tall; spacers keep the
/// content height exact.
fn table<'a>(g: &'a GroupView, rows: &'a [PartitionLag], height: f32) -> Element<'a, Message> {
    let total = rows.len();
    let content_h = total as f32 * ROW_HEIGHT;
    let scroll_y = g.scroll_y.min((content_h - height).max(0.0)).max(0.0);
    let range = visible_range(scroll_y, height, total);
    let above = range.start as f32 * ROW_HEIGHT;
    let below = (total - range.end) as f32 * ROW_HEIGHT;
    let content = column![space().height(above)]
        .extend(rows[range].iter().map(lag_row))
        .push(space().height(below));
    scrollable(content)
        .id(Id::new(TABLE_ID))
        .spacing(2)
        .height(Length::Fill)
        .on_scroll(|v| Message::LagScrolled(v.absolute_offset().y))
        .into()
}

fn lag_row(r: &PartitionLag) -> Element<'_, Message> {
    container(
        row![
            cell(r.topic.clone(), Length::Fill, false),
            cell(r.partition.to_string(), COL_PARTITION_W, true),
            cell(format::thousands(r.committed), COL_NUMBER_W, true),
            cell(format::thousands(r.end), COL_NUMBER_W, true),
            cell(format::thousands(r.lag), COL_NUMBER_W, true),
        ]
        .spacing(COL_SPACING)
        .align_y(Alignment::Center),
    )
    .height(ROW_HEIGHT)
    .padding([0, 6])
    .align_y(Alignment::Center)
    .into()
}
